"""Task Forest's read-only execution view and queue capability check (stdlib only)."""

from contextlib import closing
from datetime import datetime
import hashlib
import importlib.util
import json
import math
import os
from pathlib import Path
import re
import sqlite3
import stat
import time

import task_forest_completion as completion


ACTIVE = {"queued", "reserved", "launching", "running", "attention"}


def terminal_timestamp(value):
    return value if type(value) in (int, float) and math.isfinite(value) and value > 0 else None


def read_json(path):
    return json.loads(Path(path).read_text(encoding="utf-8-sig"))


def sha256(path):
    h = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for block in iter(lambda: stream.read(65536), b""):
            h.update(block)
    return h.hexdigest()


def repository(path):
    path = Path(path).resolve()
    for root in (path, *path.parents):
        git = root / ".git"
        if git.is_file():
            raw = git.read_text(encoding="utf-8").strip()
            if not raw.startswith("gitdir: "):
                continue
            git = (root / raw[8:]).resolve()
        if git.is_dir():
            common = git / "commondir"
            return str((git / common.read_text().strip()).resolve() if common.exists() else git.resolve()).casefold()
    return str(path).casefold()


def registry_path():
    return Path(os.environ.get("TASK_FOREST_WORKFLOW_REGISTRY") or
                Path(os.environ.get("LOCALAPPDATA") or Path.home()) / "TaskForest" / "workflows.json")


def route_for(workspace):
    path = registry_path()
    if not path.exists():
        return None
    routes = read_json(path)["routes"]
    key = repository(workspace)
    return next((r for r in routes if r["repository"] == key), None)


def connection(state):
    path = Path(state).resolve() / "queue.sqlite3"
    conn = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=5)
    conn.row_factory = sqlite3.Row
    return conn


def task_id(job):
    if job.get("taskId"):
        return job["taskId"]
    argv = job.get("argv") or []
    if "--task-id" in argv:
        index = argv.index("--task-id") + 1
        if index < len(argv):
            return argv[index]
    # Legacy owners and job IDs already carry these explicit task references.
    match = re.search(r"(?i)\bTF-?(\d{4,})\b", job.get("owner", "") + " " + job.get("id", ""))
    return "TF-" + match[1] if match else None


def verify_reconciled_timeout_settlement(receipt, job, control, resource_path):
    try:
        settlement = receipt.get("settlement") or {}
        recovery = settlement.get("taskForestRecovery") or {}
        original = settlement.get("originalReceipt") or {}
        run_id = settlement.get("taskForestRunId")
        receipt_path = Path(job.get("receiptPath", "")).resolve()
        kind = settlement.get("kind")
        if kind == "elapsed_budget_exceeded":
            expected_settlement = resource_path.with_name("resource-timeout-settlement.json")
            expected_budget = True
            verified_reason = "verified_reconciled_timeout_settlement"
            recovery_source = "resource-timeout-settlement+resource-db"
        elif kind == "forced_termination_reconciled":
            expected_settlement = resource_path.with_name("forced-termination-settlement.json")
            expected_budget = False
            verified_reason = "verified_reconciled_forced_termination_settlement"
            recovery_source = "forced-termination-settlement+resource-db"
        else:
            return {"verified": False, "reason": "timeout_settlement_mismatch", "waitReasons": []}
        expected_original = resource_path.with_name("receipt.json")
        identity_ok = (
            job.get("status") == receipt.get("status") == "failed"
            and job.get("attentionReason") == kind
            and receipt.get("jobId") == job.get("id")
            and receipt.get("commandDigest") == job.get("commandDigest")
            and receipt.get("actor") == job.get("owner")
            and receipt.get("driven_by") == "agent"
            and receipt.get("commandStarted") is True
            and receipt.get("treeExited") is True
            and receipt.get("budgetExceeded") is expected_budget
            and receipt.get("exitCode") == job.get("exitCode")
            and receipt.get("endedAt") == settlement.get("settledAt")
            and settlement.get("outcome") == "failed"
            and settlement.get("notAcceptance") is True
            and settlement.get("missingArtifact") == "resource-receipt.json"
            and isinstance(settlement.get("forceTerminatedPids"), list)
            and bool(settlement["forceTerminatedPids"])
            and recovery.get("status") == "reconciled"
            and recovery.get("process_reclaimed") is True
            and recovery.get("scratch_reclaimed") is True
            and recovery.get("reclamation_verified") is True
            and receipt_path == expected_settlement.resolve()
            and Path(original.get("path", "")).resolve() == expected_original.resolve()
            and control.get("sessionId") == job.get("executionSessionId", job.get("threadId"))
            and control.get("taskId") == task_id(job)
            and Path(control.get("resourceDb", "")).is_file()
            and sha256(receipt_path) == job.get("receiptSha256")
            and sha256(expected_original) == original.get("sha256")
        )
        if not identity_ok:
            return {"verified": False, "reason": "timeout_settlement_mismatch", "waitReasons": []}
        original_receipt = read_json(expected_original)
        original_ok = (
            original_receipt.get("jobId") == job.get("id")
            and original_receipt.get("commandDigest") == job.get("commandDigest")
            and original_receipt.get("actor") == job.get("owner")
            and original_receipt.get("driven_by") == "agent"
            and original_receipt.get("status") == "attention"
            and original_receipt.get("exitCode") == receipt.get("exitCode")
            and original_receipt.get("commandStarted") is True
            and original_receipt.get("treeExited") is True
        )
        if not original_ok:
            return {"verified": False, "reason": "original_queue_receipt_mismatch", "waitReasons": []}
        with closing(sqlite3.connect(Path(control["resourceDb"]).resolve().as_uri() + "?mode=ro", uri=True, timeout=5)) as conn:
            conn.row_factory = sqlite3.Row
            row = conn.execute("SELECT * FROM runs WHERE run_id=?", (run_id,)).fetchone()
            if row is None:
                return {"verified": False, "reason": "reconciled_resource_run_missing", "waitReasons": []}
            details = json.loads(row["details_json"] or "{}")
            verified = (
                row["status"] == "reconciled"
                and row["session_id"] == control["sessionId"]
                and row["task_id"] == control["taskId"]
                and row["requested_memory_mib"] == control["memoryMiB"]
                and Path(row["worktree"]).resolve() == Path(job["cwd"]).resolve()
                and row["process_reclaimed"] == 1
                and row["scratch_reclaimed"] == 1
                and row["ended_at"] is not None
                and details.get("verified") is True
                and details.get("process_reclaimed") is True
                and details.get("scratch_reclaimed") is True
            )
        if not verified:
            return {"verified": False, "reason": "reconciled_resource_run_mismatch", "waitReasons": []}
        return {"verified": True, "noExecutionVerified": False,
                "reason": verified_reason,
                "recoverySource": recovery_source, "waitReasons": [],
                "runId": run_id, "exitCode": receipt.get("exitCode"), "status": "reconciled",
                "memoryMiB": control["memoryMiB"], "peakMiB": row["peak_job_memory_mib"],
                "path": str(resource_path), "resourceReceiptPresent": False}
    except (OSError, ValueError, KeyError, TypeError, sqlite3.Error) as error:
        return {"verified": False, "reason": "timeout_settlement_unverified", "detail": str(error), "waitReasons": []}

def verify_resource_receipt(receipt, job):
    control = job.get("resourceControl")
    if not control:
        return {"verified": False, "reason": "legacy_execution_without_tf_receipt"}
    path = Path(control["receiptPath"])
    if not path.exists():
        return verify_reconciled_timeout_settlement(receipt, job, control, path)
    if receipt.get("resourceReceiptSha256") != sha256(path):
        return {"verified": False, "reason": "resource_receipt_changed"}
    data = read_json(path)
    no_execution = False
    wait_reasons = []
    verified = (data.get("reclamation_verified") is True and data.get("process_reclaimed") is True
                and data.get("scratch_reclaimed") is True and bool(data.get("run_id"))
                and data.get("session_id") == control["sessionId"] and data.get("task_id") == control.get("taskId")
                and Path(data.get("worktree", "")).resolve() == Path(job["cwd"]).resolve()
                and data.get("queue_job_id") == job["id"]
                and data.get("requested_memory_mib") == control["memoryMiB"])
    with closing(sqlite3.connect(Path(control["resourceDb"]).resolve().as_uri() + "?mode=ro", uri=True, timeout=5)) as conn:
        conn.row_factory = sqlite3.Row
        row = conn.execute("SELECT * FROM runs WHERE run_id=?", (data.get("run_id"),)).fetchone()
        if row is None:
            verified = False
        else:
            details = json.loads(row["details_json"] or "{}")
            no_execution = (data.get("status") == row["status"] == "rejected" and row["child_pid"] is None
                and row["ended_at"] is not None and data.get("exit_code") is None
                and row["session_id"] == data.get("session_id") == control["sessionId"]
                and row["task_id"] == data.get("task_id") == control.get("taskId")
                and row["requested_memory_mib"] == data.get("requested_memory_mib") == control["memoryMiB"]
                and Path(row["worktree"]).resolve() == Path(job["cwd"]).resolve()
                and data.get("queue_job_id") == job["id"])
            if no_execution:
                rejection = conn.execute("SELECT details_json FROM events WHERE run_id=? AND event='resource_rejected' ORDER BY id DESC LIMIT 1",
                    (data.get("run_id"),)).fetchone()
                details = json.loads(rejection[0]) if rejection else {}
                requested, active, budget = (details.get("requested_memory_mib"), details.get("active_reserved_mib"),
                    details.get("budget_mib"))
                event_matches = (details.get("session_id") == control["sessionId"]
                    and details.get("task_id") == control.get("taskId")
                    and type(requested) is int and requested == control["memoryMiB"])
                if event_matches and type(active) is int and type(budget) is int and requested + active > budget:
                    wait_reasons.append({"code": "task_forest_memory", "availableMiB": max(0, budget - active),
                        "requiredMiB": requested})
                elif event_matches:
                    floor = control.get("minFreeDiskMiB", 1024)
                    for volume, free in (details.get("disk_free_mib") or {}).items():
                        if type(free) is int and free < floor:
                            wait_reasons.append({"code": "disk_space", "volume": volume,
                                "availableMiB": free, "requiredMiB": floor})
                if not wait_reasons:
                    reason = (details.get("reason") if event_matches else None) or data.get("error")
                    if reason:
                        wait_reasons.append({"code": "resource_admission_rejected", "detail": reason})
            verified &= (row["session_id"] == control["sessionId"] and row["task_id"] == control.get("taskId")
                and row["requested_memory_mib"] == control["memoryMiB"]
                and row["process_reclaimed"] == 1 and row["scratch_reclaimed"] == 1
                and details.get("verified") is True and details.get("exit_code") == data.get("exit_code")
                and row["status"] == data.get("status") and data.get("queue_job_id") == job["id"])
            recovery = receipt.get("failedRunSettlement")
            if recovery:
                from failed_run_recovery import verify_settlement
                verified = verify_settlement(job, receipt, data, row)
                if verified:
                    data["status"] = row["status"]
    return {"verified": verified, "noExecutionVerified": no_execution,
            "reason": None if verified or no_execution else "resource_receipt_mismatch",
            "waitReasons": wait_reasons,
            "runId": data.get("run_id"), "exitCode": data.get("exit_code"),
            "status": data.get("status"), "memoryMiB": data.get("requested_memory_mib"),
            "peakMiB": data.get("peak_job_memory_mib"), "path": str(path)}


def attempt_facts(job):
    records = job.get("attemptReceipts", [])
    if not isinstance(records, list):
        return [{"receiptVerified": False, "receiptError": "attempt history is missing"}]
    prelaunch_attempts = job.get("prelaunchAttempts", 0)
    refusal_count = sum(1 for record in records
        if isinstance(record, dict) and record.get("kind") == "prelaunch_refusal")
    if type(prelaunch_attempts) is not int or prelaunch_attempts < 0 or refusal_count != prelaunch_attempts:
        return [{"receiptVerified": False, "receiptError": "prelaunch attempt count mismatch"}]
    facts = []
    for number, record in enumerate(records, 1):
        fact = {"number": number, "receiptVerified": False, "noExecutionVerified": False}
        try:
            fact.update(kind=record["kind"], receiptPath=record["path"], receiptSha256=record["sha256"])
            receipt = read_json(record["path"])
            verified = (sha256(record["path"]) == record["sha256"]
                and receipt.get("jobId") == job["id"] and receipt.get("commandDigest") == job["commandDigest"]
                and receipt.get("actor") == job["owner"] and receipt.get("driven_by") == "agent"
                and receipt.get("treeExited") is True and receipt.get("attemptNumber") == number
                and receipt.get("attemptKind") == record["kind"] and record["number"] == number
                and receipt.get("leaseToken") == record.get("leaseToken")
                and receipt.get("status") == record["status"] and receipt.get("exitCode") == record.get("exitCode")
                and receipt.get("endedAt") == record["endedAt"] and terminal_timestamp(record["endedAt"]) is not None
                and type(receipt.get("commandStarted")) is bool)
            if record.get("resourceReceiptPath"):
                verified &= (sha256(record["resourceReceiptPath"]) == record["resourceReceiptSha256"]
                    and receipt.get("resourceReceiptSha256") == record["resourceReceiptSha256"])
            fact.update(status=receipt.get("status"), commandStarted=receipt.get("commandStarted"),
                endedAt=receipt.get("endedAt"), reasons=receipt.get("reasons", []), receiptVerified=bool(verified))
            fact["noExecutionVerified"] = bool(verified and receipt["commandStarted"] is False
                and not receipt.get("startedAt") and not receipt.get("root") and not receipt.get("processes"))
        except (OSError, ValueError, KeyError, TypeError) as error:
            fact["receiptError"] = str(error)
        facts.append(fact)
    return facts


def _job_object_process_pids(row, resource_script):
    if not isinstance(resource_script, (str, Path)) or not str(resource_script):
        raise ImportError("registered task_forest_resources is unavailable")
    resource_path = Path(resource_script)
    try:
        resource_stat = resource_path.lstat()
    except OSError as error:
        raise ImportError("registered task_forest_resources is unavailable") from error
    if (not stat.S_ISREG(resource_stat.st_mode) or resource_path.is_symlink()
        or getattr(resource_stat, "st_file_attributes", 0) & 0x400):
        raise ImportError("registered task_forest_resources is unavailable")
    resources = completion.load_script(resource_path, "interruption_resources_")
    handle = resources.open_job(row["job_name"], resources.JOB_OBJECT_QUERY)
    if handle is None:
        return []
    try:
        pids = resources.job_pids(handle)
        if (not isinstance(pids, list)
            or any(type(pid) is not int or pid <= 0 for pid in pids)):
            raise ValueError("job_object_process_identity_unverifiable")
        return pids
    finally:
        resources.close_handle(handle)


LEGACY_INTERRUPTION_CUTOFF = 1797724800  # 2026-12-20T00:00:00Z (before v1 interruption schema rollout)


def _interruption_snapshot(db, original):
    """Replay only committed, versioned recipient changes after the interruption."""
    meta = db.execute("SELECT key,data FROM meta WHERE key IN ('snapshot','workflow')").fetchall()
    events = db.execute("SELECT seq,at,kind,data FROM events WHERE subject=? ORDER BY seq",
                        (original["id"],)).fetchall()
    expected = dict(original)
    if original.get("claimEpoch") is None or not events:
        return meta, events, expected

    # claim_continuity.reassign routes terminal jobs too. Its intent, task event
    # and both claims must agree; execution identity never follows the recipient.
    from claim_continuity import identity
    task = original["taskId"]
    current = [original.get("recipientSessionId", original["threadId"]),
               original.get("recipientClaimWorktree", original["claimWorktree"]),
               original.get("recipientClaimEpoch", original["claimEpoch"])]
    for (data,) in db.execute("""SELECT data FROM events WHERE subject=?
            AND kind='claim_transferred' AND seq>? ORDER BY seq""", (task, events[-1][0])):
        event = json.loads(data)
        row = db.execute("SELECT data FROM claim_transfers WHERE task=? AND id=? AND pending=0",
                         (task, event["operationId"])).fetchone()
        intent = json.loads(row[0]) if row else None
        new = event["new"]
        if (not intent or intent["request"] != event or event["taskId"] != task
            or event["driven_by"] != "agent" or event["old"] != current
            or identity(intent["oldClaim"]) != current or identity(intent["target"]) != new
            or type(current[2]) is not int or current[2] < 1
            or type(new[2]) is not int or new[2] != current[2] + 1
            or new[:2] == current[:2] or not all(isinstance(v, str) and v for v in new[:2])):
            raise ValueError("Invalid interruption handoff")
        expected.update(recipientSessionId=new[0], recipientClaimWorktree=new[1], recipientClaimEpoch=new[2])
        current = new
    return meta, events, expected


def interrupted_without_receipt_fact(job, route, snapshot, queue_connection=None):
    """Project a fully reclaimed, proof-bound run as interrupted, never successful."""
    if (not route or job.get("status") != "failed" or job.get("exitCode") is not None
        or job.get("attentionReason") != "supervisor_exited_without_receipt"
        or job.get("receiptPath") or job.get("receiptSha256")
        or job.get("completionIntent")
        or not isinstance(job.get("threadId"), str) or not job.get("threadId")
        or not isinstance(job.get("taskId"), str) or not job.get("taskId")
        or task_id(job) != job.get("taskId")):
        return None
    proof_path = Path(job.get("interruptionProof") or "")
    try:
        state = Path(route["state"]).resolve()
        runs_root = state / "runs"
        runs_stat = runs_root.lstat()
        run_dir = runs_root / job["id"]
        run_dir_stat = run_dir.lstat()
        legacy_proof = proof_path.name == "interruption.json"
        if (not stat.S_ISDIR(runs_stat.st_mode) or runs_root.is_symlink()
            or getattr(runs_stat, "st_file_attributes", 0) & 0x400
            or not stat.S_ISDIR(run_dir_stat.st_mode) or run_dir.is_symlink()
            or getattr(run_dir_stat, "st_file_attributes", 0) & 0x400
            or run_dir.parent.resolve() != runs_root.resolve()
            or proof_path.parent.resolve() != run_dir.resolve()
            or not (legacy_proof or proof_path.name.endswith("-interruption.json"))):
            return None
        proof_stat = proof_path.lstat()
        if (not stat.S_ISREG(proof_stat.st_mode) or proof_path.is_symlink()
            or getattr(proof_stat, "st_file_attributes", 0) & 0x400
            or sha256(proof_path) != job.get("interruptionProofSha256")):
            return None
        proof = read_json(proof_path)
        original = proof.get("original")
        if legacy_proof:
            observed_at = proof.get("observedAt")
            if (not isinstance(original, dict)
                or proof.get("schemaVersion") is not None
                or proof.get("driven_by") != "agent"
                or proof.get("actor") != "resource-queue"
                or proof.get("jobId") != job.get("id")
                or proof.get("outcome") != "interrupted_without_receipts"
                or proof.get("exitCode") is not None
                or "exit_code" in proof
                or proof.get("receiptVerified") is not False
                or proof.get("eligibleForAcceptance") is not False
                or not isinstance(observed_at, (int, float))
                or isinstance(observed_at, bool)
                or observed_at != job.get("endedAt")
                or observed_at >= LEGACY_INTERRUPTION_CUTOFF
                or "exitCode" in original
                or "exit_code" in original
                or original.get("status") != "attention"
                or original.get("attentionReason") != "supervisor_exited_without_receipt"
                or original.get("commandDigest") != job.get("commandDigest")):
                return None
        elif (not isinstance(original, dict)
              or proof.get("schemaVersion") != 1
              or proof.get("driven_by") != "agent"
              or proof.get("actor") != job.get("owner")
              or proof.get("jobId") != job.get("id")
              or proof.get("outcome") != "interrupted_without_receipts"
              or "exitCode" in proof
              or "exit_code" in proof
              or proof.get("receiptVerified") is not False
              or proof.get("eligibleForAcceptance") is not False
              or proof.get("commandDigest") != job.get("commandDigest")
              or "exitCode" in original
              or "exit_code" in original
              or original.get("status") != "attention"
              or original.get("attentionReason") != "supervisor_exited_without_receipt"
              or original.get("commandDigest") != job.get("commandDigest")):
            return None

        if original.get("id") != job["id"] or original.get("taskId") != job["taskId"]:
            return None

        control = job.get("resourceControl") or {}
        run_id = proof.get("resourceRunId")
        if (not isinstance(run_id, str) or proof.get("resource", {}).get("run_id") != run_id
            or control.get("taskId") != job.get("taskId")
            or control.get("sessionId") != job.get("threadId")):
            return None

        queue_db = state / "queue.sqlite3"
        if queue_connection is None:
            if not queue_db.is_file() or queue_db.is_symlink():
                return None
            with closing(sqlite3.connect(queue_db.as_uri() + "?mode=ro", uri=True, timeout=5)) as queue:
                queue.execute("BEGIN")
                meta_rows, event_rows, expected = _interruption_snapshot(queue, original)
        else:
            meta_rows, event_rows, expected = _interruption_snapshot(queue_connection, original)
        mutable = {"status", "updatedAt", "endedAt", "exitCode", "leaseToken", "interruptionProof",
                   "interruptionProofSha256"}
        if ({key: value for key, value in job.items() if key not in mutable}
            != {key: value for key, value in expected.items() if key not in mutable}):
            return None
        meta = {row[0]: json.loads(row[1]) for row in meta_rows}
        events = [{"seq": row[0], "at": row[1], "kind": row[2], "data": row[3]}
                  for row in event_rows]
        queue_snapshot = meta.get("snapshot") or {}
        if snapshot.get("recoverySource") != queue_snapshot.get("recoverySource"):
            return None
        workflow = meta.get("workflow") or {}
        resource_db = Path(control.get("resourceDb", "")).resolve()
        if Path(workflow.get("resourceDb", "")).resolve() != resource_db:
            return None

        queue_receipt = run_dir / "receipt.json"
        resource_receipt = Path(control.get("receiptPath", ""))
        expected_resource_receipt = run_dir / "resource-receipt.json"
        if (resource_receipt.resolve() != expected_resource_receipt.resolve()
            or queue_receipt.exists() or queue_receipt.is_symlink()
            or resource_receipt.exists() or resource_receipt.is_symlink()):
            return None

        recovery_source = queue_snapshot.get("recoverySource") or {}
        recovery_path = Path(recovery_source.get("path", ""))
        expected_recovery_path = Path(route["queueScript"]).resolve().with_name("failed_run_recovery.py")
        if (recovery_path.resolve() != expected_recovery_path or not recovery_path.is_file()
            or recovery_path.is_symlink() or sha256(recovery_path) != recovery_source.get("sha256")):
            return None
        spec = importlib.util.spec_from_file_location("_task_forest_interruption_recovery", recovery_path)
        if spec is None or spec.loader is None:
            return None
        recovery = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(recovery)

        resource_stat = resource_db.lstat()
        if (not stat.S_ISREG(resource_stat.st_mode) or resource_db.is_symlink()
            or getattr(resource_stat, "st_file_attributes", 0) & 0x400):
            return None
        with closing(sqlite3.connect(resource_db.as_uri() + "?mode=ro", uri=True, timeout=5)) as resources:
            resources.row_factory = sqlite3.Row
            rows = resources.execute("SELECT * FROM runs WHERE run_id=?", (run_id,)).fetchall()
            resource_events = [dict(row) for row in resources.execute(
                "SELECT event,at,details_json FROM events WHERE run_id=? ORDER BY id", (run_id,))]
        if len(rows) != 1:
            return None
        resource = dict(rows[0])
        if (resource != proof.get("resource")
            or resource.get("status") != "reconciled"
            or resource.get("process_reclaimed") != 1
            or resource.get("scratch_reclaimed") != 1
            or ("exit_code" in resource and resource["exit_code"] is not None)
            or resource.get("session_id") != control.get("sessionId")
            or resource.get("task_id") != job.get("taskId")
            or resource.get("requested_memory_mib") != control.get("memoryMiB")
            or os.path.normcase(os.path.realpath(resource.get("worktree", "")))
                != os.path.normcase(os.path.realpath(job.get("cwd", "")))):
            return None
        resource_details = json.loads(resource.get("details_json") or "{}")
        if (not isinstance(resource_details, dict)
            or resource_details.get("verified") is not True
            or resource_details.get("process_reclaimed") is not True
            or resource_details.get("scratch_reclaimed") is not True
            or ("exit_code" in resource_details and resource_details["exit_code"] is not None)
            or "exitCode" in resource_details):
            return None
        if (resource.get("controller_pid") != (original.get("root") or {}).get("pid")
            or not recovery._filetime_matches(resource.get("controller_created"),
                                              (original.get("root") or {}).get("createdAt"))):
            return None
        try:
            if queue_connection is None:
                with closing(sqlite3.connect(queue_db.as_uri() + "?mode=ro", uri=True, timeout=5)) as qconn:
                    recovery._verify_interrupted_resource_events(
                        resources, rows[0], resource_details, queue_conn=qconn,
                    )
            else:
                recovery._verify_interrupted_resource_events(
                    resources, rows[0], resource_details, queue_conn=queue_connection,
                )
        except (OSError, ValueError, KeyError, TypeError, IndexError, AttributeError,
                sqlite3.Error):
            return None
        if legacy_proof:
            log_hashes = proof.get("logs")
            if not isinstance(log_hashes, dict) or set(log_hashes) != {"stderr.log", "stdout.log"}:
                return None
            for name, entry in log_hashes.items():
                if not isinstance(entry, dict):
                    return None
                path = run_dir / name
                try:
                    if Path(entry.get("path", "")).resolve() != path.resolve():
                        return None
                    log_stat = path.lstat()
                except OSError:
                    return None
                if (not stat.S_ISREG(log_stat.st_mode) or path.is_symlink()
                    or getattr(log_stat, "st_file_attributes", 0) & 0x400
                    or sha256(path) != entry.get("sha256")):
                    return None
            terminal_kind = "interrupted_without_receipts"
        else:
            if not proof_path.name.endswith("-interruption.json"):
                return None
            recovery_evidence_path = proof_path.with_name(
                proof_path.name.replace("-interruption.json", "-resource-recovery.json"))
            try:
                recovery_stat = recovery_evidence_path.lstat()
            except OSError:
                return None
            if (not stat.S_ISREG(recovery_stat.st_mode) or recovery_evidence_path.is_symlink()
                or getattr(recovery_stat, "st_file_attributes", 0) & 0x400
                or sha256(recovery_evidence_path) != proof.get("recoverySha256")):
                return None
            recovery_evidence = read_json(recovery_evidence_path)
            verified_cleanup = proof.get("verifiedCleanup")
            if (not isinstance(verified_cleanup, dict)
                or set(verified_cleanup) != {"run_id", "verified", "process_reclaimed", "scratch_reclaimed"}
                or verified_cleanup.get("run_id") != run_id
                or verified_cleanup.get("verified") is not True
                or verified_cleanup.get("process_reclaimed") is not True
                or verified_cleanup.get("scratch_reclaimed") is not True):
                return None
            if (recovery_evidence.get("recovered") != [proof.get("verifiedCleanup")]
                or recovery_evidence.get("schemaVersion") != 1
                or recovery_evidence.get("driven_by") != "agent"
                or recovery_evidence.get("actor") != job.get("owner")
                or recovery_evidence.get("jobId") != job.get("id")
                or "exitCode" in recovery_evidence
                or "exit_code" in recovery_evidence):
                return None

            log_hashes = proof.get("logs")
            if not isinstance(log_hashes, dict) or set(log_hashes) != {"stderr.log", "stdout.log", "supervisor.log"}:
                return None
            for name, expected in log_hashes.items():
                path = run_dir / name
                try:
                    log_stat = path.lstat()
                except OSError:
                    return None
                if (not stat.S_ISREG(log_stat.st_mode) or path.is_symlink()
                    or getattr(log_stat, "st_file_attributes", 0) & 0x400
                    or sha256(path) != expected):
                    return None
            terminal_kind = "interrupted_execution_reclaimed"

        required_events = ("enqueued", "reserved", "command_started", "attention",
                           terminal_kind)
        event_positions = {}
        for kind in required_events:
            matches = [index for index, event in enumerate(events) if event["kind"] == kind]
            if not matches or (kind == terminal_kind and len(matches) != 1):
                return None
            event_positions[kind] = matches[-1]
        if not all(event_positions[left] < event_positions[right]
                   for left, right in zip(required_events, required_events[1:])):
            return None
        if (event_positions["attention"] >= event_positions[terminal_kind]
            or event_positions[terminal_kind] != len(events) - 1):
            return None
        blocked_events = events[event_positions["attention"] + 1:
                                event_positions[terminal_kind]]
        for event in blocked_events:
            if event["kind"] != "failed_run_settlement_blocked":
                return None
            try:
                blocked = json.loads(event["data"])
            except (ValueError, TypeError):
                return None
            if (not isinstance(blocked, dict)
                    or blocked.get("reason") not in {
                        "resource_receipt_missing_or_invalid",
                        "queue_receipt_missing_with_conflicting_history",
                    }
                    or blocked.get("driven_by") != "agent"
                    or blocked.get("actor") != "resource-queue"
                    or set(blocked) != {"reason", "driven_by", "actor"}):
                return None
        parsed_events = {kind: json.loads(events[event_positions[kind]]["data"])
                         for kind in required_events}
        if (parsed_events["enqueued"].get("commandDigest") != job.get("commandDigest")
            or parsed_events["command_started"].get("root") != original.get("root")
            or parsed_events["attention"].get("reason") != "supervisor_exited_without_receipt"):
            return None
        interrupted = parsed_events[terminal_kind]
        if legacy_proof:
            if (interrupted.get("runId") != run_id
                or interrupted.get("sha256") != job.get("interruptionProofSha256")
                or interrupted.get("eligibleForAcceptance") is not False
                or interrupted.get("actor") != "resource-queue"
                or "exitCode" in interrupted
                or "exit_code" in interrupted
                or interrupted.get("driven_by") != "agent"):
                return None
        elif (interrupted.get("proof") != str(proof_path.resolve())
              or interrupted.get("sha256") != job.get("interruptionProofSha256")
              or interrupted.get("resourceRunId") != run_id
              or interrupted.get("actor") != "resource-queue"
              or "exitCode" in interrupted
              or "exit_code" in interrupted
              or interrupted.get("receiptVerified") is not False
              or interrupted.get("driven_by") != "agent"):
            return None

        recovery._verify_scratch_binding(control, rows[0], run_id)
        scratch_path, marker = recovery._scratch_identity(rows[0], run_id)
        if marker is not None or scratch_path.exists():
            return None
        process_tree = _job_object_process_pids(rows[0], workflow.get("resourceScript"))
        if recovery._verify_process_reclamation(original, rows[0], process_tree) is not None:
            return None
        return {"proofPath": str(proof_path.resolve()),
                "proofSha256": job["interruptionProofSha256"],
                "resourceRunId": run_id, "exitCode": None,
                "receiptVerified": False, "eligibleForAcceptance": False,
                "processReclaimed": True, "scratchReclaimed": True}
    except (OSError, ValueError, KeyError, TypeError, IndexError, AttributeError,
            ImportError, RuntimeError, sqlite3.Error):
        return None


PRELAUNCH_LEGACY_EVENT_KINDS = {"enqueued", "admission_changed", "reserved", "unstarted_return"}


def legacy_prelaunch_refusal_before_activation(job, enabled_at, route):
    activation = terminal_timestamp(enabled_at)
    updated_at = terminal_timestamp(job.get("updatedAt"))
    attempts = job.get("attemptReceipts")
    if (job.get("status") != "failed"
        or job.get("attentionReason") != "prelaunch_admission_changed"
        or job.get("startedAt") is not None
        or job.get("endedAt") is not None
        or job.get("exitCode") is not None
        or job.get("receiptPath") is not None
        or job.get("receiptSha256") is not None
        or job.get("resourceControl") is not None
        or job.get("completionIntent") is not None
        or (attempts is not None and attempts != [])
        or activation is None or updated_at is None or updated_at >= activation
        or not isinstance(route, dict) or not route.get("state")
        or not isinstance(job.get("id"), str) or not job["id"]):
        return False
    try:
        state_dir = Path(route["state"])
        state_stat = state_dir.lstat()
        if (not stat.S_ISDIR(state_stat.st_mode) or state_dir.is_symlink()
            or getattr(state_stat, "st_file_attributes", 0) & 0x400):
            return False
        db_path = state_dir.resolve() / "queue.sqlite3"
        db_stat = db_path.lstat()
        if (not stat.S_ISREG(db_stat.st_mode) or db_path.is_symlink()
            or getattr(db_stat, "st_file_attributes", 0) & 0x400):
            return False
        with closing(sqlite3.connect(db_path.as_uri() + "?mode=ro", uri=True, timeout=5)) as conn:
            conn.row_factory = sqlite3.Row
            events = conn.execute(
                "SELECT seq, at, kind, data FROM events WHERE subject=? ORDER BY seq",
                (job["id"],),
            ).fetchall()
        if not events:
            return False
        prev_at = None
        for idx, event in enumerate(events):
            kind = event["kind"]
            if not isinstance(kind, str) or kind not in PRELAUNCH_LEGACY_EVENT_KINDS:
                return False
            event_at = terminal_timestamp(event["at"])
            if event_at is None or event_at >= activation:
                return False
            if prev_at is not None and event_at <= prev_at:
                return False
            prev_at = event_at
            raw_data = event["data"]
            if not isinstance(raw_data, str) or not isinstance(json.loads(raw_data), dict):
                return False
            is_last = idx == len(events) - 1
            if kind == "unstarted_return" and not is_last:
                return False
            if is_last and kind != "unstarted_return":
                return False
        return True
    except (OSError, ValueError, KeyError, TypeError, sqlite3.Error):
        return False


def _managed_success(fact):
    control = fact.get("resourceControl") or {}
    return (fact["status"] == "completed" and fact["receiptVerified"] and fact["exitCode"] == 0
            and control.get("verified") is True and control.get("exitCode") == 0
            and control.get("status") in {"released", "reconciled"})


def execution_fact(job, enabled_at=0, route=None, snapshot=None, *, lightweight=False):
    terminal_at = terminal_timestamp(job.get("endedAt"))
    fact = {"jobId": job["id"], "taskId": task_id(job), "sessionId": job.get("threadId"),
            "status": job["status"], "title": job.get("title"), "worktree": job.get("cwd"),
            "commandDigest": job.get("commandDigest"), "updatedAt": job.get("updatedAt"),
            "startedAt": job.get("startedAt"), "endedAt": job.get("endedAt"),
            "waitReasons": job.get("waitReasons", []),
            "receiptPath": job.get("receiptPath"), "exitCode": job.get("exitCode"),
            "receiptVerified": False, "resourceControl": None}
    fact["claimVersioned"] = job.get("claimEpoch") is not None
    fact["submittedBy"] = job.get("threadId")
    fact["executedBy"] = (job.get("resourceControl") or {}).get("sessionId") if job.get("startedAt") else None
    for key in ("claimEpoch", "executionClaimEpoch", "recipientSessionId", "recipientClaimEpoch",
                "supersedes", "supersededBy", "settlementError", "requestedResources", "effectiveResources",
                "resourceAdjustment", "maxQueueSeconds", "timeoutNotifiedAt", "stopRequestedAt"):
        if key in job:
            fact[key] = job[key]
    if isinstance(job.get("launchIntent"), dict):
        fact["launchIntent"] = {k: v for k, v in job["launchIntent"].items() if k in ("at", "workerPid", "workerCreatedAt")}
    attempts = attempt_facts(job)
    history_verified = all(attempt["receiptVerified"] for attempt in attempts)
    if fact["receiptPath"]:
        try:
            receipt = read_json(fact["receiptPath"])
            resource_control = verify_resource_receipt(receipt, job)
            if (job.get("attemptReceipts") is None
                and resource_control.get("recoverySource") == "resource-timeout-settlement+resource-db"):
                # Old queue records lack attempt history; the hash-bound settlement and resource DB are the terminal proof.
                attempts = []
                history_verified = True
            if resource_control.get("verified") and receipt.get("failedRunSettlement"):
                proof = receipt["failedRunSettlement"]
                fact["failedRunSettlement"] = {k: proof.get(k) for k in
                    ("runId", "exitCode", "settledAt", "queueReceiptMissing", "attemptHistoryMissing", "evidenceSource")}
            fact["resourceControl"] = resource_control
            fact["receiptVerified"] = (sha256(fact["receiptPath"]) == job.get("receiptSha256")
                and receipt.get("jobId") == job["id"] and receipt.get("commandDigest") == job["commandDigest"]
                and receipt.get("actor") == job["owner"] and receipt.get("driven_by") == "agent"
                and receipt.get("treeExited") is True and receipt.get("status") == job["status"]
                and receipt.get("exitCode") == job.get("exitCode") and history_verified
                and (receipt.get("attemptNumber") is None or receipt["attemptNumber"] == len(job.get("attemptReceipts", []))))
            receipt_end = terminal_timestamp(receipt.get("endedAt"))
            if fact["receiptVerified"] and receipt_end is not None:
                terminal_at = max(terminal_at, receipt_end) if terminal_at is not None else receipt_end
            if job["status"] == "completed":
                fact["receiptVerified"] &= (receipt.get("exitCode") == 0 and receipt.get("commandStarted") is True
                    and receipt.get("sourceUnchanged") is True and not receipt.get("budgetExceeded") and not receipt.get("error"))
            if job.get("resourceControl") and not (fact["resourceControl"]["verified"] or
                (job["status"] == "failed" and fact["resourceControl"].get("noExecutionVerified"))):
                fact["receiptVerified"] = False
            elif fact["resourceControl"].get("noExecutionVerified"):
                fact["waitReasons"] = fact["resourceControl"].get("waitReasons") or fact["waitReasons"]
            elif (not job.get("resourceControl") and job["status"] in {"failed", "cancelled", "superseded"} and fact["receiptVerified"]
                  and receipt.get("commandStarted") is False):
                fact["resourceControl"] = {"verified": False, "noExecutionVerified": True,
                    "reason": "queue_prelaunch_refusal", "waitReasons": receipt.get("reasons", [])}
                fact["waitReasons"] = receipt.get("reasons", []) or fact["waitReasons"]
        except (OSError, ValueError, KeyError, TypeError, AttributeError, sqlite3.Error) as error:
            fact["receiptVerified"] = False
            fact["receiptError"] = str(error)
    if attempts:
        fact.update(attempts=attempts, attemptsVerified=history_verified,
            prelaunchAttempts=job.get("prelaunchAttempts", 0), retryAfter=job.get("retryAfter"),
            prelaunchDeadline=job.get("prelaunchDeadline"))
    fact["endedAt"] = terminal_at
    if job.get("completionIntent"):
        fact["completionIntent"] = job["completionIntent"]
        if job["status"] == "completed" and not lightweight:
            historical_receipt = receipt if _managed_success(fact) else None
            fact["completionOutcome"] = completion.verify_outcome(
                job, job["completionIntent"]["policy"], historical_receipt=historical_receipt)
            fact["receiptVerified"] &= fact["completionOutcome"]["verified"]
            if fact["receiptVerified"] and fact["completionOutcome"].get("historicalOnly"):
                fact["status"] = "historical_completed"
    if (job["status"] in {"completed", "failed"} or (job["status"] in {"cancelled", "superseded"} and attempts)) and not fact["receiptVerified"]:
        fact["status"] = "unverified"
        if (terminal_timestamp(enabled_at) is not None and terminal_at is not None
            and terminal_at < enabled_at and not job.get("resourceControl")):
            fact["status"] = "legacy_unverified"
        elif legacy_prelaunch_refusal_before_activation(job, enabled_at, route):
            fact["status"] = "legacy_unverified"
    if fact["status"] == "unverified" and route:
        interruption = interrupted_without_receipt_fact(job, route, snapshot or {})
        if interruption:
            fact["status"] = "interrupted"
            fact["interruptedWithoutReceipts"] = interruption
    fact["managedExecutionVerified"] = bool(fact["receiptVerified"] and (fact["resourceControl"] or {}).get("verified"))
    if job["status"] == "completed" and fact["receiptVerified"] and not job.get("resourceControl"):
        fact["status"] = "legacy_completed"
    fact["nextAction"] = ({"queued": "等待调度；按 waitReasons 处理失效绑定或失败前置，避免重复提交。",
        "running": "等待此作业回执。", "reserved": "等待调度器启动。", "launching": "等待调度器启动。",
        "attention": "核对进程身份与缺失回执，保留资源占用。", "failed": "读取失败回执；修复后用新作业 ID 提交。",
        "completed": "消费此候选的回执，继续独立验收或后续依赖。",
        "historical_completed": "原受管完成已核验，任务后来正式重开；不能作为本轮完成或验收依据。",
        "legacy_completed": "旧队列回执已核验；此执行未提供 TF 内存和回收回执，按原证据范围消费。",
        "legacy_unverified": "旧执行记录的回执链不完整；保留历史缺口，按任务原验收合同核对所需候选。",
        "unverified": "回执缺失或失配，先恢复证据。", "interrupted": "作业已中断，资源回收已核验，未计作成功。",
        "cancelled": "使用替代作业或重新评估待办。",
        "superseded": "读取关联的替代请求。"}.get(fact["status"], "核对作业状态。"))
    if fact["status"] == "queued" and job.get("prelaunchAttempts"):
        fact["nextAction"] = "保留原排队请求；调度器在既有时间预算内等待容量恢复。"
    return fact


def selected_jobs(conn, session_id, task, tasks, limit, include_events):
    """Query the job_index projection; never scan all jobs.data payloads."""
    has_index = conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='job_index'").fetchone()
    wanted = {task} if task else tasks
    if wanted is not None and not wanted:
        return [], set()
    raw = []
    if not has_index:
        # Minimal fixture databases without the sidecar still work.
        predicates, params = [], []
        if session_id:
            predicates.append("coalesce(nullif(json_extract(data,'$.recipientSessionId'),''),json_extract(data,'$.threadId'))=?")
            params.append(session_id)
        sql = ("SELECT id,status,created,json_extract(data,'$.taskId') AS taskId,"
               "json_extract(data,'$.owner') AS owner,json_extract(data,'$.argv') AS argv FROM jobs")
        if predicates:
            sql += " WHERE " + " AND ".join(predicates)
        for jid, status, created, tid, owner, argv in conn.execute(sql, params):
            if not tid:
                tid = task_id({"argv": json.loads(argv or "[]"), "owner": owner or "", "id": jid}) or ""
            raw.append((jid, tid, status, created))
    else:
        # Chunk task lists to stay well below SQLite variable limits.
        tchunks = [None]
        if task:
            tchunks = [[task]]
        elif tasks is not None:
            tlist = sorted(wanted)
            tchunks = [tlist[i:i+900] for i in range(0, len(tlist), 900)]
        for tchunk in tchunks:
            predicates, params = [], []
            if session_id:
                predicates.append("session_id=?")
                params.append(session_id)
            if tchunk is not None:
                predicates.append("task_id IN (" + ",".join("?" for _ in tchunk) + ")")
                params.extend(tchunk)
            sql = "SELECT job_id,task_id,status,created FROM job_index"
            if predicates:
                sql += " WHERE " + " AND ".join(predicates)
            raw.extend(conn.execute(sql, params).fetchall())
    raw.sort(key=lambda r: (r[3], r[0]), reverse=True)
    normalized = [(r[0], r[1], r[2]) for r in raw]
    return _collect_visible(conn, normalized, task, tasks, limit, include_events)


def _collect_visible(conn, normalized, task, tasks, limit, include_events):
    active, history, counts, subjects = [], [], {}, set()
    for jid, key, status in normalized:
        key = key or ""
        if (task and key != task) or (tasks is not None and key not in tasks):
            continue
        if include_events:
            subjects.add(jid)
            if key:
                subjects.add(key)
        group = key if tasks is not None else None
        if status in ACTIVE:
            active.append(jid)
        elif counts.get(group, 0) < limit:
            history.append(jid)
            counts[group] = counts.get(group, 0) + 1
    visible = active + history
    values = {}
    for i in range(0, len(visible), 400):
        chunk = visible[i:i+400]
        values.update({r[0]: r[1] for r in conn.execute(
            "SELECT id,data FROM jobs WHERE id IN (" + ",".join("?" for _ in chunk) + ")", chunk)})
    return [json.loads(values[k]) for k in visible if k in values], subjects


def _task_events(conn, ids, after):
    ordered = sorted(ids)
    collected = []
    for i in range(0, len(ordered), 400):
        chunk = ordered[i:i+400]
        placeholders = ",".join("?" for _ in chunk)
        rows = conn.execute(
            "SELECT seq,at,kind,subject,data FROM events WHERE seq>? AND subject IN (" + placeholders + ") ORDER BY seq LIMIT 201",
            (after, *chunk)).fetchall()
        collected.extend(dict(r) for r in rows)
        if len(collected) > 400:
            collected.sort(key=lambda e: e["seq"])
            collected = collected[:401]
    collected.sort(key=lambda e: e["seq"])
    has_more = len(collected) > 200
    return collected[:200], has_more


def view(route, session_id=None, task=None, after=0, limit=20, tasks=None, *, include_events=True, lightweight=False):
    from claim_continuity import checkpoints, pending
    with closing(connection(route["state"])) as conn:
        conn.execute("BEGIN")
        records = [record for record in (checkpoints(conn) if include_events else [])
                   if (not session_id or record["sessionId"] == session_id)
                   and (not task or record["taskId"] == task)
                   and (tasks is None or record["taskId"] in tasks)]
        from continuation_checkpoint import summaries, visible_batch
        continuations = summaries(conn, records)
        batches = []
        if records and conn.execute("SELECT 1 FROM sqlite_master WHERE name='continuation_batches'").fetchone():
            for record in records:
                batch_ref = record.get("batch")
                batch = batch_ref if isinstance(batch_ref, dict) else None
                batch_id = batch_ref.get("id") if isinstance(batch_ref, dict) else batch_ref
                if isinstance(batch_id, str) and batch_id:
                    row = conn.execute("SELECT data FROM continuation_batches WHERE id=? AND task=?",
                                       (batch_id, record["taskId"])).fetchone()
                    if row:
                        batch = json.loads(row[0])
                if batch is not None and visible_batch(batch, record):
                    batches.append(batch)
        transfers = [intent["request"] for intent in (pending(conn) if include_events else [])
                     if (not session_id or session_id in {intent["request"]["old"][0], intent["request"]["new"][0]})
                     and (not task or intent["request"]["taskId"] == task)
                     and (tasks is None or intent["request"]["taskId"] in tasks)]
        visible, ids = selected_jobs(conn, session_id, task, tasks, limit, include_events)
        ids.update(record["taskId"] for record in records)
        ids.update(request["taskId"] for request in transfers)
        if task:
            ids.add(task)
        cursor = conn.execute("SELECT COALESCE(MAX(seq),0) FROM events").fetchone()[0]
        has_more = False
        events = []
        if ids and include_events:
            events, has_more = _task_events(conn, ids, after)
            if has_more:
                cursor = events[-1]["seq"]
        meta = conn.execute("SELECT data FROM meta WHERE key='snapshot'").fetchone()
        snapshot = json.loads(meta[0]) if meta else {}
        policy = conn.execute("SELECT data FROM meta WHERE key='workflow'").fetchone()
        enabled_at = json.loads(policy[0]).get("enabledAt", 0) if policy else 0
    return {"schemaVersion": 1, "driven_by": "agent", "source": str(Path(route["state"]) / "queue.sqlite3"),
            "observedAt": time.time(), "cursor": cursor, "sessionId": session_id, "taskId": task,
            "monitorFresh": snapshot.get("validUntil", 0) >= time.time(),
            "monitorObservedAt": snapshot.get("observedAt"),
            "jobs": [execution_fact(j, enabled_at, route, snapshot, lightweight=lightweight) for j in visible],
            "checkpoints": records, "continuations": continuations,
            "continuationBatches": batches, "pendingClaimTransfers": transfers,
            "events": [{**e, "data": json.loads(e["data"])} for e in events], "hasMore": has_more,
            "unmanagedHeavyProcesses": snapshot.get("workflow", {}).get("unmanagedHeavyProcesses", [])}


def annotate(items, workspace):
    route = route_for(workspace)
    if not route:
        return items
    try:
        shared = view(route, tasks={item["id"] for item in items}, limit=5, include_events=False, lightweight=True)
        by_task = {}
        for fact in shared["jobs"]:
            by_task.setdefault(fact["taskId"], []).append(fact)
        for item in items:
            jobs = by_task.get(item["id"], [])
            if not jobs:
                continue
            # A receipt newer than the narrative is visible even when the owner forgets to update it.
            narrative_at = item.get("narrative_updated_at")
            updated = datetime.fromisoformat((narrative_at or "1970-01-01T00:00:00Z").replace("Z", "+00:00")).timestamp()
            newer = any((j.get("endedAt") or j.get("startedAt") or 0) > updated for j in jobs)
            # A closed node keeps its execution history for audit. Terminal,
            # verified history must not reopen the node's continuation prompt.
            # Still surface the refresh when a closed node has an active or
            # unverified execution fact, because that indicates an invalid
            # closeout that needs attention.
            closed = item.get("status") in {"done", "deprecated", "archived"}
            unsettled = any(j.get("status") in ACTIVE | {"unverified", "legacy_unverified"} for j in jobs)
            if closed and not unsettled:
                newer = False
            item["execution"] = {"jobs": jobs, "cursor": shared["cursor"], "monitorFresh": shared["monitorFresh"],
                                 "narrativeNeedsRefresh": newer, "narrativeUpdatedAt": narrative_at,
                                 "source": shared["source"]}
            if newer:
                item["reported_next_action"] = item.get("next_action")
                item["next_action"] = "执行记录比摘要更新；先消费 execution.jobs 中的回执和等待原因。"
    except (OSError, sqlite3.Error, ValueError, KeyError, TypeError) as error:
        for item in items:
            item["execution"] = {"available": False, "error": str(error)}
    return items


def guard_close(workspace, task, session_id=None, proposal=None, nodes=None, completing=False):
    route = route_for(workspace)
    if not route:
        return
    authorized = completion.authorize_completion(route, task, session_id, proposal, nodes)
    if authorized and nodes[task].get("delivery_design"):
        from task_forest_delivery import project
        target = dict(nodes[task])
        project(workspace, {task: target}, sources=nodes)
        if not target["delivery_evidence"]["ready"]:
            raise ValueError("尚缺当前候选的交付证据或独立验收")
        authorized["deliveryEvidence"] = target["delivery_evidence"]
    current_control = authorized["jobId"] if authorized else None
    facts = view(route, task=task, limit=10000)
    pending = [j["jobId"] for j in facts["jobs"] if j["status"] in ACTIVE | {"unverified"} and j["jobId"] != current_control]
    if session_id:
        owner_facts = view(route, session_id=session_id, limit=0)
        pending += [j["jobId"] for j in owner_facts["jobs"] if not j["taskId"] and j["status"] in ACTIVE and j["jobId"] != current_control]
    if pending:
        raise ValueError("任务仍有未结算或未验证执行：" + ", ".join(pending) + "；先运行 task_forest.py work --task-id " + task)
    # Failures stay in history. A new attempt can supersede them, but an all-failed
    # execution set cannot be used as a machine-verified closeout.
    current = [j for j in facts["jobs"] if j["status"] not in {"legacy_unverified", "superseded"}
               and not j.get("completionIntent")]
    if current and not any(j["status"] in {"completed", "legacy_completed"} and j["receiptVerified"] for j in current):
        raise ValueError("当前任务没有已核验的成功执行回执。")
    proposes_done = any(change.get("status") == "done" or (change.get("fields") or {}).get("status") == "done"
                        for change in (proposal or {}).get("changes", []))
    # The previous round's successful command is not a check for this round.
    reopens = [datetime.fromisoformat(j["completionOutcome"]["reopenedAt"].replace("Z", "+00:00")).timestamp()
               for j in facts["jobs"] if j["status"] == "historical_completed" and j.get("managedExecutionVerified")
               and (j.get("completionOutcome") or {}).get("historicalOnly")]
    if reopens and (completing or proposes_done):
        since = max(reopens)
        if not any(_managed_success(j) and (terminal_timestamp(j.get("startedAt")) or 0) > since for j in current):
            raise ValueError("重开任务需要新一轮已核验的受管成功执行。")
    if not authorized and (completing or proposes_done):
        raise ValueError("已注册工作区通过 resource_queue.py submit --complete-proposal <id> 应用完成提案。")
    return authorized


def authorize_run(args):
    """Only a live queue worker may launch commands in a registered workspace."""
    route = route_for(args.worktree)
    state = os.environ.get("RESOURCE_QUEUE_STATE")
    job_id = os.environ.get("RESOURCE_QUEUE_JOB_ID")
    token = os.environ.get("RESOURCE_QUEUE_LEASE_TOKEN")
    if state and job_id and token:
        with closing(connection(state)) as conn:
            row = conn.execute("SELECT data FROM jobs WHERE id=?", (job_id,)).fetchone()
            if not row:
                raise ValueError("资源队列作业不存在。")
            job = json.loads(row[0])
        control = job.get("resourceControl", {})
        if (job.get("leaseToken") != token or job.get("status") not in {"launching", "running"}
            or control.get("sessionId") != args.session_id or control.get("taskId") != args.task_id
            or Path(job["cwd"]).resolve() != Path(args.worktree).resolve()
            or control.get("memoryMiB") != args.memory_mib or control.get("command") != args.command
            or (route and Path(route["state"]).resolve() != Path(state).resolve())):
            raise ValueError("资源队列租约或命令身份不匹配。")
        if job.get("timeoutGraceSeconds") and job.get("startedAt") and not job.get("completionIntent"):
            args.queue_deadline = job["startedAt"] + job["maxSeconds"]
        return
    if route:
        raise ValueError("此工作区必须通过统一资源队列提交；使用 python " + route["queueScript"]
                         + " submit --session-id " + args.session_id + " --worktree " + str(args.worktree)
                         + (" --task-id " + args.task_id if args.task_id else " --untracked-reason <原因>")
                         + " --memory-mib " + str(args.memory_mib) + " -- <原命令>；通过 task_forest.py work 读取结果。")


def write_result(args, result):
    path = getattr(args, "receipt_file", None)
    if not path:
        return
    result.update(session_id=args.session_id, queue_job_id=os.environ.get("RESOURCE_QUEUE_JOB_ID"))
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    # A run receipt is append-only; a repeated invocation cannot replace prior evidence.
    with path.open("x", encoding="utf-8") as stream:
        json.dump(result, stream, ensure_ascii=False, indent=2)
        stream.flush()
        os.fsync(stream.fileno())


def cmd_work(args):
    route = route_for(args.workspace or os.getcwd())
    if not route:
        raise ValueError("工作区尚未接入资源队列。")
    deadline = time.monotonic() + min(60, max(0, args.wait_seconds))
    while True:
        result = view(route, args.session_id, args.task_id, args.after)
        if result["events"] or time.monotonic() >= deadline:
            break
        time.sleep(min(2, max(0, deadline - time.monotonic())))
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


def register_parser(sub, add_common):
    from continuation_checkpoint import register_parser as register_checkpoint
    register_checkpoint(sub, add_common)
    parser = sub.add_parser("work", help="读取共享执行回执、等待原因和会话状态变化")
    add_common(parser)
    parser.add_argument("--session-id")
    parser.add_argument("--task-id")
    parser.add_argument("--after", type=int, default=0)
    parser.add_argument("--wait-seconds", type=int, default=0)
    parser.set_defaults(func=cmd_work)

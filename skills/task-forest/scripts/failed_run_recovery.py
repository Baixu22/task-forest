"""Settle verified failed queue runs after Task Forest cleanup."""

from contextlib import closing
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path, PureWindowsPath
from types import SimpleNamespace
import stat
import time
import uuid
import sqlite3


FILETIME_EPOCH = 11644473600
FILETIME_TICKS = 10_000_000
REPARSE_POINT = 0x400
MARKER_NAME = ".taskforest-resource-run"
SETTLEMENT_NAME = "failed-run-settlement.json"
# task_forest_resources.cmd_run returns this after writing the command result.
RECLAMATION_FAILED_EXIT = 3
PROCESS_TIME_TOLERANCE_SECONDS = 0.001


def _object_without_duplicate_keys(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key: " + key)
        result[key] = value
    return result


def _read_json(path):
    value = json.loads(Path(path).read_text(encoding="utf-8-sig"), object_pairs_hook=_object_without_duplicate_keys)
    if not isinstance(value, dict):
        raise ValueError("JSON evidence must be an object")
    return value


def _same_json(left, right):
    # Python equality accepts True and 1.0 as the integer exit code 1.
    return json.dumps(left, sort_keys=True, allow_nan=False) == json.dumps(right, sort_keys=True, allow_nan=False)


def _digest(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for block in iter(lambda: stream.read(64 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def _same_path(left, right):
    return os.path.normcase(str(Path(left).resolve())) == os.path.normcase(str(Path(right).resolve()))


def _valid_number(value):
    return type(value) in (int, float) and math.isfinite(value)


def _timestamp_seconds(value):
    if _valid_number(value):
        return float(value)
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            return None
        result = parsed.timestamp()
        return result if math.isfinite(result) else None
    except (ValueError, OverflowError, OSError):
        return None


def _filetime_seconds(value):
    try:
        if type(value) is int:
            ticks = value
        elif isinstance(value, str) and value.isdecimal():
            ticks = int(value)
        else:
            return None
        result = ticks / FILETIME_TICKS - FILETIME_EPOCH
        return result if math.isfinite(result) else None
    except (ValueError, OverflowError, TypeError):
        return None


def _valid_timestamp(value):
    return _timestamp_seconds(value) is not None


def _filetime_matches(created, expected_seconds):
    try:
        return abs(int(created) / FILETIME_TICKS - FILETIME_EPOCH - expected_seconds) < PROCESS_TIME_TOLERANCE_SECONDS
    except (TypeError, ValueError, OverflowError):
        return False


def _record_process_observation(observations, pid, created, name):
    """Deduplicate one process across timestamp conversion jitter."""
    entries = observations.setdefault(pid, [])
    for known_created, known_name in entries:
        if abs(known_created - created) < PROCESS_TIME_TOLERANCE_SECONDS:
            if known_name != name:
                raise ValueError("resource_child_identity_mismatch")
            return True
    entries.append((created, name))
    return False


def _process_alive(pid, created, *, filetime=False):
    if type(pid) is not int or pid <= 0:
        return None
    import psutil
    try:
        process = psutil.Process(pid)
        actual_created = process.create_time()
        if filetime:
            expected_created = int(created) / FILETIME_TICKS - FILETIME_EPOCH
        elif _valid_number(created):
            expected_created = float(created)
        else:
            return None
        if abs(actual_created - expected_created) >= 0.001:
            return False
        return process.is_running() and process.status() != psutil.STATUS_ZOMBIE
    except psutil.NoSuchProcess:
        return False
    except psutil.AccessDenied:
        return True
    except (OSError, ValueError, TypeError, OverflowError):
        return None


def _is_reparse(path):
    try:
        info = Path(path).lstat()
    except FileNotFoundError:
        return False
    attrs = getattr(info, "st_file_attributes", 0)
    return stat.S_ISLNK(info.st_mode) or bool(attrs & REPARSE_POINT)


def _regular_file(path):
    try:
        info = Path(path).lstat()
    except OSError:
        return False
    return stat.S_ISREG(info.st_mode) and not _is_reparse(path)


def _verify_logs(run_dir, receipt):
    logs = receipt.get("logs")
    if not isinstance(logs, dict) or set(logs) != {"stdout.log", "stderr.log"}:
        return "failure_logs_missing_or_ambiguous"
    for name in ("stdout.log", "stderr.log"):
        entry = logs.get(name)
        expected = run_dir / name
        if not isinstance(entry, dict) or not isinstance(entry.get("path"), str):
            return "failure_log_identity_missing"
        if not _same_path(entry["path"], expected) or not _regular_file(expected):
            return "failure_log_path_mismatch"
        digest = entry.get("sha256")
        if not isinstance(digest, str) or len(digest) != 64 or _digest(expected) != digest.lower():
            return "failure_log_hash_mismatch"
    return None


def _capture_logs(run_dir):
    logs = {}
    for name in ("stdout.log", "stderr.log"):
        path = run_dir / name
        if not _regular_file(path):
            raise ValueError("failure_log_path_mismatch")
        logs[name] = {"path": str(path), "sha256": _digest(path)}
    return logs


def _verify_attempt_history(store, job, original, resource_sha256):
    records = job.get("attemptReceipts")
    if not isinstance(records, list) or not records:
        return "attempt_history_missing"
    attempts_dir = Path(store.path).resolve() / "runs" / job["id"] / "attempts"
    for record in records:
        if not isinstance(record, dict):
            return "attempt_history_unverified"
        attempt_path = Path(record.get("path", ""))
        if not _same_path(attempt_path.parent, attempts_dir) or not _regular_file(attempt_path):
            return "attempt_history_path_mismatch"
    try:
        from task_forest_workflow import attempt_facts
        facts = attempt_facts(job)
    except (ImportError, OSError, ValueError, KeyError, TypeError, sqlite3.Error):
        return "attempt_history_unreadable"
    if len(facts) != len(records) or not all(item.get("receiptVerified") for item in facts):
        return "attempt_history_unverified"
    if any(item.get("kind") != "prelaunch_refusal" or not item.get("noExecutionVerified")
           or item.get("status") != "failed" for item in facts[:-1]):
        return "attempt_history_conflicting_execution"
    latest = records[-1]
    try:
        attempt = _read_json(latest["path"])
        if (latest.get("number") != len(records) or latest.get("kind") != "execution"
            or latest.get("status") != "attention" or type(latest.get("exitCode")) is not int
            or latest.get("exitCode") != original.get("exitCode")
            or latest.get("leaseToken") != original.get("leaseToken")
            or latest.get("resourceReceiptSha256") != resource_sha256 or not _same_json(attempt, original)):
            return "attempt_history_does_not_match_execution"
    except (OSError, ValueError, KeyError, TypeError):
        return "attempt_history_unreadable"
    return None


def _verify_missing_attempt_history(store, job):
    records = job.get("attemptReceipts")
    if records not in (None, []):
        return "attempt_history_present_without_queue_receipt"
    if job.get("prelaunchAttempts") not in (None, 0):
        return "attempt_history_present_without_queue_receipt"
    attempts_dir = Path(store.path).resolve() / "runs" / job["id"] / "attempts"
    if _is_reparse(attempts_dir):
        return "attempt_history_path_mismatch"
    if attempts_dir.exists():
        if not attempts_dir.is_dir():
            return "attempt_history_path_mismatch"
        try:
            if any(attempts_dir.iterdir()):
                return "attempt_history_present_without_queue_receipt"
        except OSError:
            return "attempt_history_unreadable"
    return None


def _receipt_paths(store, job):
    job_id = job.get("id")
    if not isinstance(job_id, str) or not job_id or any(char in job_id for char in "/\\:"):
        raise ValueError("queue_job_identity_invalid")
    runs_dir = Path(store.path).resolve() / "runs"
    run_dir = runs_dir / job_id
    original_path = run_dir / "receipt.json"
    settlement_path = run_dir / SETTLEMENT_NAME
    if _is_reparse(runs_dir) or _is_reparse(run_dir):
        raise ValueError("queue_run_path_invalid")
    return run_dir, original_path, settlement_path


def _read_queue_evidence(store, job):
    run_dir, original_path, settlement_path = _receipt_paths(store, job)
    raw_current = job.get("receiptPath")
    current_path = Path(raw_current) if raw_current else None
    settled = None
    if job.get("status") == "attention":
        if not original_path.exists() and not original_path.is_symlink():
            records = job.get("attemptReceipts")
            if (raw_current not in (None, "", str(original_path))
                or job.get("receiptSha256") not in (None, "")
                or records not in (None, []) or job.get("exitCode") is not None):
                raise ValueError("queue_receipt_missing_with_conflicting_history")
            return run_dir, original_path, settlement_path, None, None
        if (current_path is None or not _same_path(current_path, original_path)
            or not _regular_file(original_path)):
            raise ValueError("queue_failure_receipt_path_mismatch")
        original = _read_json(original_path)
        if _digest(original_path) != job.get("receiptSha256"):
            raise ValueError("queue_failure_receipt_hash_mismatch")
    elif job.get("status") == "failed":
        if (current_path is None or not _same_path(current_path, settlement_path)
            or not _regular_file(settlement_path)):
            raise ValueError("settled_receipt_path_mismatch")
        settled = _read_json(settlement_path)
        if _digest(settlement_path) != job.get("receiptSha256"):
            raise ValueError("settled_receipt_hash_mismatch")
        proof = settled.get("failedRunSettlement")
        if not isinstance(proof, dict):
            raise ValueError("settlement_receipt_missing_proof")
        if proof.get("evidenceSource") == "resource_receipt_and_resource_db":
            if (proof.get("queueReceiptMissing") is not True or original_path.exists()
                or original_path.is_symlink() or proof.get("originalReceiptPath") is not None
                or proof.get("originalReceiptSha256") is not None):
                raise ValueError("settlement_missing_receipt_claim_mismatch")
            original = None
        else:
            if not _regular_file(original_path):
                raise ValueError("settled_receipt_path_mismatch")
            original = _read_json(original_path)
            if (proof.get("originalReceiptPath") != str(original_path)
                or proof.get("originalReceiptSha256") != _digest(original_path)):
                raise ValueError("settlement_original_receipt_mismatch")
    else:
        raise ValueError("queue_job_not_settleable")
    return run_dir, original_path, settlement_path, original, settled


def _verify_queue_failure(job, run_dir, original, control, *, missing_receipt=False):
    if (job.get("status") not in {"attention", "failed"}
        or original.get("status") != "attention"
        or original.get("jobId") != job.get("id")
        or original.get("commandDigest") != job.get("commandDigest")
        or not isinstance(job.get("commandDigest"), str) or not job["commandDigest"]
        or original.get("actor") != job.get("owner")
        or original.get("driven_by") != "agent"
        or original.get("leaseToken") != job.get("leaseToken")
        or not isinstance(original.get("leaseToken"), str) or not original["leaseToken"]
        or original.get("commandStarted") is not True
        or original.get("treeExited") is not True
        or (not missing_receipt and original.get("budgetExceeded") is not False)
        or (not missing_receipt and original.get("sourceUnchanged") is not True)
        or (not missing_receipt and original.get("bindingErrors") not in ([], None))
        or (not missing_receipt and original.get("error") not in (None, ""))
        or type(original.get("exitCode")) is not int
        or (original["exitCode"] == 0 and not (
            missing_receipt and not job.get("completionIntent")
            and isinstance(original.get("resourceControl"), dict)
            and original["resourceControl"].get("status") == "released"
        ))
        or (missing_receipt and (job.get("status") != "attention"
            or job.get("attentionReason") != "supervisor_exited_without_receipt"
            or job.get("exitCode") is not None))
        or (not missing_receipt and (type(job.get("exitCode")) is not int
                                     or job["exitCode"] != original["exitCode"]))
        or not _valid_timestamp(original.get("startedAt"))
        or not _valid_timestamp(original.get("endedAt"))):
        return "queue_receipt_is_not_a_genuine_nonzero_failure"
    root = job.get("root")
    if (not isinstance(root, dict) or type(root.get("pid")) is not int or root["pid"] <= 0
        or not _valid_number(root.get("createdAt")) or original.get("root") != root):
        return "queue_execution_identity_mismatch"
    processes = job.get("processes")
    recorded = original.get("processes")
    if not isinstance(processes, list) or not isinstance(recorded, list):
        return "queue_process_history_missing"
    known = {(item.get("pid"), item.get("createdAt")) for item in processes if isinstance(item, dict)}
    if any(not isinstance(item, dict) or (item.get("pid"), item.get("createdAt")) not in known for item in recorded):
        return "queue_process_history_mismatch"
    resource_fact = original.get("resourceControl")
    if (not isinstance(resource_fact, dict)
        or resource_fact.get("memoryMiB") != control.get("memoryMiB")
        or resource_fact.get("status") not in ({"cleanup_failed", "released"} if missing_receipt else {"cleanup_failed"})
        or type(resource_fact.get("exitCode")) is not int
        or (resource_fact["exitCode"] == 0 and not (
            missing_receipt and not job.get("completionIntent")
            and resource_fact.get("status") == "released"
        ))
        or (resource_fact["exitCode"] != original["exitCode"] and original["exitCode"] != RECLAMATION_FAILED_EXIT)
        or not resource_fact.get("runId")
        or job.get("executionSessionId", job.get("threadId")) != control.get("sessionId")
        or job.get("taskId") != control.get("taskId")
        or not _same_path(resource_fact.get("path", ""), control.get("receiptPath", ""))):
        return "queue_resource_control_identity_mismatch"
    log_error = _verify_logs(run_dir, original)
    if log_error:
        return log_error
    return None


def _resource_connection(control, queue_store):
    raw = control.get("resourceDb")
    if not isinstance(raw, str) or not raw:
        raise ValueError("resource_database_path_missing")
    raw_path = Path(raw)
    if _is_reparse(raw_path):
        raise ValueError("resource_database_path_is_reparse_point")
    path = raw_path.resolve()
    if not path.is_file() or _same_path(path, Path(queue_store.path) / "queue.sqlite3"):
        raise ValueError("resource_database_missing_or_ambiguous")
    conn = sqlite3.connect(path, timeout=5, isolation_level=None)
    conn.row_factory = sqlite3.Row
    return conn


def _load_resource_row(conn, run_id):
    rows = conn.execute("SELECT * FROM runs WHERE run_id=?", (run_id,)).fetchmany(2)
    if len(rows) != 1:
        raise ValueError("resource_run_missing_or_ambiguous")
    return rows[0]


def _verify_scratch_binding(control, row, run_id):
    # The wrapper resolves the root and creates exactly one run_id child.
    # Only wrapper flags preceding the separator describe that directory.
    root, path = Path(row["scratch_root"]), Path(row["scratch_path"])
    if (not root.is_absolute() or not path.is_absolute() or path.parent != root
            or path.name != run_id or root != root.resolve() or _is_reparse(root) or _is_reparse(path)):
        raise ValueError("scratch_path_identity_mismatch")
    if "launchArgv" not in control and "runner" not in control and "command" not in control:
        return  # Legacy controls have no recorded wrapper arguments.
    argv = control.get("launchArgv")
    if not isinstance(argv, list) or "--" not in argv:
        raise ValueError("scratch_launch_identity_missing")
    flags = argv[:argv.index("--")]
    if flags.count("--scratch-root") != 1 or flags[-1] == "--scratch-root":
        raise ValueError("scratch_launch_identity_missing")
    frozen = Path(flags[flags.index("--scratch-root") + 1])
    if not frozen.is_absolute() or frozen != root or _is_reparse(frozen):
        raise ValueError("scratch_launch_identity_mismatch")


def _resource_evidence(data, control, job, exit_code, row, *, allow_released_zero_exit=False):
    run_id = data.get("run_id")
    if not isinstance(run_id, str) or not run_id:
        return "resource_run_id_missing"
    released = data.get("status") == "released"
    if type(exit_code) is not int or (exit_code == 0 and not (allow_released_zero_exit and released)):
        return "resource_receipt_exit_code_missing_or_not_failure"
    if (type(data.get("exit_code")) is not int or data.get("exit_code") != exit_code
        or data.get("session_id") != control.get("sessionId")
        or data.get("task_id") != control.get("taskId")
        or data.get("queue_job_id") != job.get("id")
        or type(data.get("requested_memory_mib")) is not int
        or data.get("requested_memory_mib") != control.get("memoryMiB")
        or not _same_path(data.get("worktree", ""), job.get("cwd", ""))):
        return "resource_receipt_identity_or_failure_mismatch"
    if released:
        if (data.get("reclamation_verified") is not True
            or data.get("scratch_reclaimed") is not True
            or data.get("process_reclaimed") is not True
            or data.get("error") is not None):
            return "resource_released_state_unverified"
    elif (data.get("status") != "cleanup_failed"
          or data.get("reclamation_verified") is not False
          or data.get("scratch_reclaimed") is not False
          or data.get("process_reclaimed") is not True):
        return "resource_receipt_identity_or_failure_mismatch"
    if row["run_id"] != run_id:
        return "resource_run_identity_mismatch"
    _verify_scratch_binding(control, row, run_id)
    if (row["session_id"] != control.get("sessionId")
        or row["task_id"] != control.get("taskId")
        or row["requested_memory_mib"] != control.get("memoryMiB")
        or not _same_path(row["worktree"], job.get("cwd", ""))):
        return "resource_run_identity_mismatch"
    root = job.get("root") or {}
    if (row["controller_pid"] != root.get("pid")
        or not _filetime_matches(row["controller_created"], root.get("createdAt"))):
        return "resource_controller_identity_mismatch"
    if type(row["child_pid"]) is not int or row["child_pid"] <= 0 or not row["child_created"]:
        return "resource_child_identity_missing"
    started_at = _timestamp_seconds(row["started_at"])
    ended_at = _timestamp_seconds(row["ended_at"])
    if started_at is None or ended_at is None or ended_at < started_at:
        return "resource_run_timestamps_missing"
    if row["status"] not in ({"released"} if released else {"cleanup_failed", "reconciled"}):
        return "resource_run_status_mismatch"
    try:
        details = json.loads(row["details_json"] or "{}", object_pairs_hook=_object_without_duplicate_keys)
    except (ValueError, TypeError):
        return "resource_run_details_unreadable"
    if not isinstance(details, dict) or type(details.get("exit_code")) is not int or details["exit_code"] != exit_code:
        return "resource_run_exit_code_mismatch"
    if row["status"] == "released":
        if (row["process_reclaimed"] != 1 or row["scratch_reclaimed"] != 1
            or details.get("process_reclaimed") is not True
            or details.get("scratch_reclaimed") is not True
            or details.get("verified") is not True
            or details.get("error") is not None):
            return "resource_released_state_unverified"
    elif row["status"] == "cleanup_failed":
        if (row["process_reclaimed"] != 1 or row["scratch_reclaimed"] not in (0, None)
            or details.get("process_reclaimed") is not True
            or details.get("scratch_reclaimed") is not False
            or details.get("verified") is not False):
            return "resource_cleanup_state_ambiguous"
    elif (row["process_reclaimed"] != 1 or row["scratch_reclaimed"] != 1
          or details.get("process_reclaimed") is not True
          or details.get("scratch_reclaimed") is not True
          or details.get("verified") is not True):
        return "resource_reconciled_state_unverified"
    return None


LEGACY_RELEASED_SETTLEMENT_CUTOFF = 1797881400  # 2026-12-21T19:30:00Z (after retirement of final pre-upgrade monitor PID 26640)


def _verify_released_run_events(conn, row, settled_at_limit=None, expected_settlement=None, queue_conn=None):
    """Bind a clean release to its reservation and terminal resource event."""
    if row["status"] != "released" or row["process_reclaimed"] != 1 or row["scratch_reclaimed"] != 1:
        raise ValueError("resource_released_state_unverified")
    try:
        details = json.loads(row["details_json"] or "{}", object_pairs_hook=_object_without_duplicate_keys)
    except (ValueError, TypeError):
        raise ValueError("resource_run_details_unreadable") from None
    if not isinstance(details, dict):
        raise ValueError("resource_run_details_unreadable")
    started = _timestamp_seconds(row["started_at"])
    ended = _timestamp_seconds(row["ended_at"])
    child_at = _filetime_seconds(row["child_created"])
    if None in (started, ended, child_at) or not started <= child_at <= ended:
        raise ValueError("resource_release_event_time_conflict")
    events = conn.execute(
        "SELECT event,at,details_json,id FROM events WHERE run_id=? ORDER BY id", (row["run_id"],)
    ).fetchall()
    recovery = details.get("failed_run_settlement")
    bound_id = expected_settlement.get("resourceEventId") if isinstance(expected_settlement, dict) else None
    bound_at = expected_settlement.get("resourceEventAt") if isinstance(expected_settlement, dict) else None
    if not events:
        if bound_at is not None:
            _require_rotation(conn, bound_at, bound_id, queue_conn=queue_conn)
        elif isinstance(recovery, dict) and recovery.get("resourceEventAt"):
            _require_rotation(conn, recovery["resourceEventAt"], recovery.get("resourceEventId"), queue_conn=queue_conn)
        elif settled_at_limit is not None:
            _require_rotation(conn, settled_at_limit, queue_conn=queue_conn)
        else:
            _require_rotation(conn, row["ended_at"], queue_conn=queue_conn)
        return
    first_id, last_id = events[0][3], events[-1][3]
    if (first_id <= 0
        or conn.execute("SELECT count(*) FROM events WHERE id BETWEEN ? AND ?",
                        (first_id, last_id)).fetchone()[0] != last_id - first_id + 1):
        raise ValueError("resource_release_event_history_missing")
    if recovery is not None:
        if events[-1][0] != "failed_run_settled":
            raise ValueError("resource_release_settlement_event_missing")
        settled = events.pop()
        settled_ts = _timestamp_seconds(settled[1])
        upper = _timestamp_seconds(settled_at_limit) if settled_at_limit is not None else time.time()
        if (not isinstance(recovery, dict)
            or not _same_json(json.loads(settled[2], object_pairs_hook=_object_without_duplicate_keys), recovery)
            or settled_ts is None or upper is None
            or not ended <= settled_ts <= upper):
            raise ValueError("resource_release_settlement_event_conflict")
        if bound_id is not None or bound_at is not None:
            if (type(bound_id) is not int or bound_id <= 0
                or not _valid_timestamp(bound_at)
                or settled[3] != bound_id or settled[1] != bound_at
                or recovery.get("resourceEventId") != bound_id
                or recovery.get("resourceEventAt") != bound_at):
                raise ValueError("resource_release_settlement_event_conflict")
        elif "resourceEventId" in recovery or "resourceEventAt" in recovery:
            if (type(recovery.get("resourceEventId")) is not int
                or recovery["resourceEventId"] <= 0
                or not _valid_timestamp(recovery.get("resourceEventAt"))
                or settled[3] != recovery["resourceEventId"]
                or settled[1] != recovery["resourceEventAt"]):
                raise ValueError("resource_release_settlement_event_conflict")
        elif settled_at_limit is not None:
            # Unbound retained settlement events are permitted only for genuine pre-cutoff legacy records.
            if upper >= LEGACY_RELEASED_SETTLEMENT_CUTOFF:
                raise ValueError("resource_release_settlement_event_conflict")
        if not events:
            _require_rotation(conn, row["ended_at"], queue_conn=queue_conn)
            return
    elif events[-1][0] == "failed_run_settled":
        raise ValueError("resource_release_settlement_event_conflict")
    expected_reserved = {
        "requested_memory_mib": row["requested_memory_mib"],
        "session_id": row["session_id"],
        "task_id": row["task_id"],
    }
    expected_released = {
        key: details.get(key) for key in (
            "process_reclaimed", "scratch_reclaimed", "verified", "peak_job_memory_mib", "exit_code", "error"
        )
    }
    if len(events) == 1 and events[0][0] == "resource_released":
        _require_rotation(conn, row["started_at"], queue_conn=queue_conn)
        released = events[0]
        if not _same_json(json.loads(released[2], object_pairs_hook=_object_without_duplicate_keys), expected_released):
            raise ValueError("resource_release_event_conflict")
        released_at = _timestamp_seconds(released[1])
        if released_at is None or not ended <= released_at:
            raise ValueError("resource_release_event_time_conflict")
        return
    if len(events) != 2:
        raise ValueError("resource_release_event_history_missing")
    reserved, released = events[0], events[1]
    if (reserved[0] != "resource_reserved" or released[0] != "resource_released"
        or not _same_json(json.loads(reserved[2], object_pairs_hook=_object_without_duplicate_keys), expected_reserved)
        or not _same_json(json.loads(released[2], object_pairs_hook=_object_without_duplicate_keys), expected_released)):
        raise ValueError("resource_release_event_conflict")
    reserved_at = _timestamp_seconds(reserved[1])
    released_at = _timestamp_seconds(released[1])
    if (None in (reserved_at, released_at)
        or not started <= reserved_at <= child_at <= ended <= released_at):
        raise ValueError("resource_release_event_time_conflict")


def _verify_launch(store, job, run_dir, row):
    # Only the queue has the launcher. Readers use the control digest pinned by
    # this check, independent of the interpreter running the read-only CLI.
    from workflow_control import controls
    policy = store.get("workflow")
    if not isinstance(policy, dict) or not _same_path(policy["scratchRoot"], row["scratch_root"]):
        raise ValueError("split_exit_workflow_mismatch")
    try:
        expected = controls(job, policy, run_dir)
    except (IndexError, OverflowError) as error:
        raise ValueError("split_exit_launch_invalid") from error
    if not _same_json(job["resourceControl"], expected):
        raise ValueError("split_exit_launch_mismatch")


def _verify_command_child(job, original, row):
    # The queue records the exact child identity separately. Other descendants
    # may share its image, so bind the child by PID, creation time, and image.
    command = job["resourceControl"].get("command")
    supervisor = job.get("supervisor")
    if (not isinstance(command, list) or not command or not isinstance(command[0], str)
            or not isinstance(supervisor, dict) or type(supervisor.get("pid")) is not int
            or supervisor["pid"] <= 0 or supervisor["pid"] == row["controller_pid"]
            or not all(_valid_number(value) for value in (job.get("createdAt"), job.get("reservedAt"),
                                                          supervisor.get("createdAt")))
            or not 0 < job["createdAt"] <= job["reservedAt"] <= supervisor["createdAt"] <= job["root"]["createdAt"]
            or not _same_json(job["processes"], original["processes"])):
        raise ValueError("resource_child_identity_mismatch")
    executable = PureWindowsPath(command[0])
    image = executable.name.casefold() + ("" if executable.suffix else ".exe")
    exact_child = False
    observations = {}
    failed = _timestamp_seconds(row["heartbeat_at"])
    for process in original["processes"]:
        pid, name = process.get("pid"), process.get("name")
        if type(pid) is not int or pid <= 0 or not _valid_number(process.get("createdAt")):
            raise ValueError("queue_process_identity_unverifiable")
        created = process["createdAt"]
        if _record_process_observation(observations, pid, created, name):
            continue
        if pid == supervisor["pid"]:
            raise ValueError("supervisor_in_command_tree")
        if pid == row["controller_pid"]:
            if not _filetime_matches(row["controller_created"], created):
                raise ValueError("resource_controller_identity_mismatch")
            continue
        # The controller timestamp above comes from two Windows conversions.
        # Only the command tree is bounded by the runner's first cleanup attempt.
        if (failed is None or created >= failed + 1
                or not job["root"]["createdAt"] <= created <= _timestamp_seconds(original["endedAt"])):
            raise ValueError("queue_process_identity_unverifiable")
        if not isinstance(name, str) or not name.strip() or PureWindowsPath(name).name != name:
            raise ValueError("resource_child_image_unknown")
        if pid == row["child_pid"]:
            if (not _filetime_matches(row["child_created"], created)
                    or name.casefold() != image):
                raise ValueError("resource_child_identity_mismatch")
            exact_child = True
    if not executable.name or not exact_child:
        raise ValueError("resource_child_identity_mismatch")


def _verify_released_command_child(job, original, row):
    """Verify the released runner's exact child without rejecting recycled PIDs."""
    command = job["resourceControl"].get("command")
    supervisor, root = job.get("supervisor"), job.get("root")
    processes = original.get("processes")
    if (not isinstance(command, list) or not command or not isinstance(command[0], str)
            or not isinstance(supervisor, dict) or not isinstance(root, dict)
            or type(supervisor.get("pid")) is not int or type(root.get("pid")) is not int
            or supervisor["pid"] <= 0 or root["pid"] <= 0 or supervisor["pid"] == root["pid"]
            or not all(_valid_number(value) for value in (supervisor.get("createdAt"), root.get("createdAt"),
                                                          job.get("createdAt"), job.get("reservedAt")))
            or not job["createdAt"] <= job["reservedAt"] <= supervisor["createdAt"] <= root["createdAt"]
            or not isinstance(processes, list) or not _same_json(processes, job.get("processes"))):
        raise ValueError("resource_child_identity_mismatch")
    if (row["controller_pid"] != root["pid"]
            or not _filetime_matches(row["controller_created"], root["createdAt"])):
        raise ValueError("resource_controller_identity_mismatch")
    child_at = _filetime_seconds(row["child_created"])
    started, ended = _timestamp_seconds(original.get("startedAt")), _timestamp_seconds(original.get("endedAt"))
    if (child_at is None or started is None or ended is None
            or not started <= child_at <= ended or child_at < root["createdAt"]):
        raise ValueError("resource_child_identity_mismatch")
    executable = PureWindowsPath(command[0])
    image = executable.name.casefold() + ("" if executable.suffix else ".exe")
    observations = {}
    exact_child = False
    for process in processes:
        pid, created, name = process.get("pid"), process.get("createdAt"), process.get("name")
        if type(pid) is not int or pid <= 0 or not _valid_number(created):
            raise ValueError("queue_process_identity_unverifiable")
        if _record_process_observation(observations, pid, created, name):
            continue
        if pid == supervisor["pid"] and abs(created - supervisor["createdAt"]) < PROCESS_TIME_TOLERANCE_SECONDS:
            raise ValueError("supervisor_in_command_tree")
        if pid == row["child_pid"]:
            if (not _filetime_matches(row["child_created"], created)
                    or not isinstance(name, str) or not name.strip()
                    or PureWindowsPath(name).name != name or name.casefold() != image):
                raise ValueError("resource_child_image_mismatch")
            exact_child = True
    if not executable.name or not exact_child:
        raise ValueError("resource_child_identity_mismatch")
    if row["job_name"] != "Local\\TaskForestResource-" + row["run_id"]:
        raise ValueError("resource_child_identity_mismatch")


def _supervisor_evidence(job, original_sha):
    # launch() appends one public job snapshot per worker, including retries
    # that returned to the queue before starting the command.
    run_dir = Path(job["resourceControl"]["receiptPath"]).parent
    path = run_dir / "supervisor.log"
    if not path.exists() and not _is_reparse(path):
        return {}
    if not _regular_file(path):
        raise ValueError("supervisor_log_invalid")
    raw = path.read_bytes()
    lines = raw.decode("utf-8-sig").rstrip("\r\n").split("\n")
    if not lines or len(lines) != len(job["attemptReceipts"]):
        raise ValueError("supervisor_log_attempt_mismatch")
    for index, line in enumerate(lines):
        snapshot = json.loads(line, object_pairs_hook=_object_without_duplicate_keys)
        if (not isinstance(snapshot, dict) or snapshot.get("id") != job["id"]
                or not _same_json(snapshot.get("attemptReceipts"), job["attemptReceipts"][:index + 1])):
            raise ValueError("supervisor_log_attempt_mismatch")
        if index < len(lines) - 1 and (snapshot.get("status") != "queued" or snapshot.get("root")
                or snapshot.get("startedAt") or snapshot.get("processes") or snapshot.get("exitCode") is not None):
            raise ValueError("supervisor_log_execution_conflict")
    # Recipient and queue status can change after execution. Compare only
    # the frozen launch and its original result, even after publication.
    keys = ("owner", "threadId", "taskId", "sessionId", "claimEpoch", "claimWorktree", "executionSessionId",
            "executionClaimEpoch", "executionCandidate", "commandDigest", "argv", "cwd", "bindings", "resources",
            "resourceControl", "managed", "createdAt", "reservedAt", "supervisor", "root", "processes",
            "liveProcesses", "startedAt", "endedAt", "exitCode", "peaks")
    if (snapshot.get("status") != "attention" or snapshot.get("receiptSha256") != original_sha
            or not _same_path(snapshot.get("receiptPath", ""), run_dir / "receipt.json")
            or any(not _same_json(snapshot.get(key), job.get(key)) for key in keys)):
        raise ValueError("supervisor_log_execution_conflict")
    return {"supervisorLogSha256": hashlib.sha256(raw).hexdigest()}


def _resource_settlement(job, row, original_sha, resource_sha, codes):
    return {"queueJobId": job["id"], "runId": row["run_id"], **codes,
            "originalReceiptSha256": original_sha, "resourceReceiptSha256": resource_sha}


def _verify_historical_settlement(conn, job, row, original_sha, resource_sha, prior, queue_times):
    # Single-code settlements can predate the row annotation or retained event.
    # Check each independently before touching the row or the owned directory.
    expected = _resource_settlement(job, row, original_sha, resource_sha, {})
    details = json.loads(row["details_json"], object_pairs_hook=_object_without_duplicate_keys)
    # Legacy stores may have rotated events or omitted fields. Compare the
    # facts still present, including incomplete attempts before final recovery.
    history = conn.execute("SELECT event,details_json,at FROM events WHERE run_id=? AND event IN "
                           "('resource_reserved','reclamation_failed','orphan_reconciled') ORDER BY id",
                           (row["run_id"],)).fetchall()
    previous, rank = 0, -1
    for index, (kind, raw, at) in enumerate(history):
        position = ("resource_reserved", "reclamation_failed", "orphan_reconciled").index(kind)
        fields = json.loads(raw, object_pairs_hook=_object_without_duplicate_keys)
        moment = _timestamp_seconds(at)
        if (not isinstance(fields, dict) or moment is None or moment < previous or position < rank
                or (rank == position and position < 2)):
            raise ValueError("resource_recovery_sequence_conflict")
        previous, rank = moment, position
        if kind == "resource_reserved":
            facts = {key: row[key] for key in ("session_id", "task_id", "requested_memory_mib")}
        else:
            facts = {key: details[key] for key in ("exit_code", "error", "peak_job_memory_mib") if key in details}
            if kind == "reclamation_failed":
                facts.update(process_reclaimed=True, scratch_reclaimed=False, verified=False)
            elif index == len(history) - 1 and row["status"] == "reconciled":
                facts.update(process_reclaimed=True, scratch_reclaimed=True, verified=True)
            else:
                facts.update(verified=False)
        if any(key in fields and not _same_json(fields[key], value) for key, value in facts.items()):
            raise ValueError("resource_recovery_event_conflict")
    if "failed_run_settlement" in details and (row["status"] != "reconciled"
            or not _same_json(details["failed_run_settlement"], expected)):
        raise ValueError("resource_settlement_identity_mismatch")
    events = conn.execute("SELECT at,details_json FROM events WHERE run_id=? AND event='failed_run_settled' LIMIT 2",
                          (row["run_id"],)).fetchall()
    if events:
        at, raw = events[0]
        limit = _timestamp_seconds(prior["failedRunSettlement"]["settledAt"]) if prior else time.time()
        if (len(events) != 1 or row["status"] != "reconciled" or not _valid_timestamp(at)
                or not max(previous, queue_times[1], _timestamp_seconds(row["ended_at"])) <= _timestamp_seconds(at) <= limit
                or not _same_json(json.loads(raw, object_pairs_hook=_object_without_duplicate_keys), expected)):
            raise ValueError("resource_settlement_event_conflict")


def _reported_failure(job, original, data, row, original_sha, *, settled=False):
    """Bind the runner result to an independently verified command failure."""
    fact = original["resourceControl"]
    if (fact["runId"] != data.get("run_id") or fact["status"] != data.get("status")
            or fact["exitCode"] != data.get("exit_code")):
        raise ValueError("queue_resource_run_identity_mismatch")
    error = _resource_evidence(data, job["resourceControl"], job, fact["exitCode"], row)
    if error:
        raise ValueError(error)
    supervisor = _supervisor_evidence(job, original_sha)
    if (job.get("startedAt") != original["startedAt"] or job.get("endedAt") != original["endedAt"]
            or _timestamp_seconds(original["endedAt"]) < _timestamp_seconds(original["startedAt"])):
        raise ValueError("queue_execution_event_time_conflict")
    if original["exitCode"] == fact["exitCode"]:
        if original.get("processes") and job["resourceControl"].get("command") and row["child_pid"]:
            _verify_command_child(job, original, row)
        return {}  # Historical receipts share one code and their proof stays unchanged.

    # A split result can only consume a completed recovery. Never clean a directory
    # or turn an outstanding cleanup_failed reservation into proof of this case.
    details = json.loads(row["details_json"], object_pairs_hook=_object_without_duplicate_keys)
    if (original["exitCode"] != RECLAMATION_FAILED_EXIT or row["status"] != "reconciled"
        or fact.get("verified") is not False or fact.get("noExecutionVerified") is not False
        or fact.get("reason") != "resource_receipt_mismatch" or fact.get("waitReasons") not in (None, [])
        or data.get("error") is not None or details.get("error") is not None
        or job.get("managed") is not True or job.get("liveProcesses") != []
        or original.get("bindingErrors") != []
        or original.get("payloadStarted") is False or job.get("payloadStarted") is False
        or original.get("failedRunSettlement") is not None
        or _scratch_identity(row, data["run_id"])[1] is not None):
        raise ValueError("split_exit_recovery_unverified")
    from task_forest_completion import command_digest
    if (command_digest(job) != original["commandDigest"]
            or not _same_path(job["attemptReceipts"][-1]["resourceReceiptPath"], job["resourceControl"]["receiptPath"])):
        raise ValueError("split_exit_execution_identity_mismatch")
    peak = data.get("peak_job_memory_mib")
    if (type(peak) is not int or fact.get("peakMiB") != peak or row["peak_job_memory_mib"] != peak
            or details.get("peak_job_memory_mib") != peak):
        raise ValueError("resource_peak_memory_mismatch")
    child_pid, created = row["child_pid"], row["child_created"]
    _verify_command_child(job, original, row)
    if row["job_name"] != "Local\\TaskForestResource-" + data["run_id"]:
        raise ValueError("resource_child_identity_mismatch")
    child_at = int(created) / FILETIME_TICKS - FILETIME_EPOCH
    # The resource runner records whole seconds. The queue records fractional seconds.
    if (int(created) < int(row["controller_created"])
            or not _timestamp_seconds(original["startedAt"]) <= child_at <= _timestamp_seconds(original["endedAt"])
            or not _valid_timestamp(row["heartbeat_at"])
            or not _timestamp_seconds(row["started_at"]) <= child_at < _timestamp_seconds(row["heartbeat_at"]) + 1
            or _timestamp_seconds(row["heartbeat_at"]) > _timestamp_seconds(original["endedAt"])):
        raise ValueError("resource_child_identity_mismatch")
    launch = json.dumps(job["resourceControl"], sort_keys=True, allow_nan=False, separators=(",", ":"))
    codes = {"runnerExitCode": original["exitCode"], "commandExitCode": fact["exitCode"],
             "childPid": child_pid, "childCreated": created, **supervisor,
             "resourceControlSha256": hashlib.sha256(launch.encode()).hexdigest()}
    if settled or "failed_run_settlement" in details:
        recorded = details.get("failed_run_settlement")
        if (not isinstance(recorded, dict) or type(recorded.get("resourceEventId")) is not int
                or recorded["resourceEventId"] <= 0 or not _valid_timestamp(recorded.get("resourceEventAt"))
                or _timestamp_seconds(recorded["resourceEventAt"]) < _timestamp_seconds(row["ended_at"])):
            raise ValueError("resource_settlement_event_conflict")
        codes.update(resourceEventId=recorded["resourceEventId"], resourceEventAt=recorded["resourceEventAt"])
        expected = _resource_settlement(job, row, original_sha, original["resourceReceiptSha256"], codes)
        if not _same_json(details.get("failed_run_settlement"), expected):
            raise ValueError("resource_settlement_identity_mismatch")
    return codes


def _verify_queue_events(conn, job, row, original_sha, resource_sha, codes, *, proof=None, historical=False):
    events = conn.execute("SELECT kind,data,at FROM events WHERE subject=? AND kind IN "
                          "('enqueued','reserved','command_started','command_finished','failed_run_settled') "
                          "ORDER BY seq", (job["id"],)).fetchall()
    # A prelaunch refusal returns the job to the queue. Only the last reservation
    # belongs to the supervisor that actually started the command.
    reservations = sum(kind == "reserved" for kind, _, _ in events)
    attempts = job["attemptReceipts"]
    if reservations > len(attempts) or (not historical and reservations != len(attempts)):
        raise ValueError("queue_reservation_count_mismatch")
    expected = [("enqueued", {"owner": job["owner"], "commandDigest": job["commandDigest"]})]
    expected.extend(("reserved", {"owner": job["owner"], "resources": job["resources"]})
                    for _ in range(reservations))
    expected.extend([("command_started", {"root": job["root"], "commandDigest": job["commandDigest"]}),
                ("command_finished", {"status": "attention", "exitCode": job["exitCode"],
                                      "receiptSha256": original_sha})])
    if proof is not None:
        expected.append(("failed_run_settled", {"runId": row["run_id"], "exitCode": job["exitCode"], **codes,
                         "originalReceiptSha256": original_sha, "resourceReceiptSha256": resource_sha,
                         "receiptSha256": job["receiptSha256"]}))
    if historical:
        # Older single-code jobs may predate event capture. Only omit missing
        # events from the comparison. Duplicates and reordered events still fail.
        retained = {event[0] for event in events}
        expected = [event for event in expected if event[0] in retained]
    if len(events) != len(expected):
        raise ValueError("queue_execution_event_count_mismatch")
    times = {}
    previous = 0
    reservation_index = len(attempts) - reservations
    for (kind, raw, at), (name, fields) in zip(events, expected):
        event = json.loads(raw, object_pairs_hook=_object_without_duplicate_keys)
        if not isinstance(event, dict) or kind != name or not _valid_number(at) or at < previous:
            raise ValueError("queue_execution_event_conflict")
        if kind == "reserved":
            bypassed = event.pop("bypassed", None)
            if not isinstance(bypassed, list) or not all(isinstance(item, str) for item in bypassed):
                raise ValueError("queue_reservation_conflict")
            if reservation_index and at < _timestamp_seconds(attempts[reservation_index - 1]["endedAt"]):
                raise ValueError("queue_reservation_time_conflict")
            if reservation_index < len(attempts) - 1 and at > _timestamp_seconds(attempts[reservation_index]["endedAt"]):
                raise ValueError("queue_reservation_time_conflict")
            reservation_index += 1
        if at <= 0 or not _same_json(event, dict(fields, actor="resource-queue", driven_by="agent")):
            raise ValueError("queue_execution_event_conflict")
        times[kind] = previous = at
    if "enqueued" in times or "reserved" in times or "command_started" in times:
        created, root = job["createdAt"], job["root"]["createdAt"]
        supervisor = job["supervisor"]["createdAt"]
        enqueued = times.get("enqueued", created)
        reserved = job.get("reservedAt", enqueued)
        if (not all(_valid_number(t) for t in (created, reserved, supervisor))
                or not 0 < created <= enqueued <= reserved <= times.get("reserved", reserved) <= supervisor <= root):
            raise ValueError("queue_reservation_time_conflict")
    # The supervisor records command_started before resuming the runner, and
    # command_finished after writing the receipt. The runner truncates started_at.
    ended = _timestamp_seconds(job.get("endedAt"))
    if "command_started" in times:
        start = times["command_started"]
        child = int(row["child_created"]) / FILETIME_TICKS - FILETIME_EPOCH
        if (not job["root"]["createdAt"] <= _timestamp_seconds(job["startedAt"]) <= start <= child <= ended
                or start >= _timestamp_seconds(row["started_at"]) + 1):
            raise ValueError("queue_execution_event_time_conflict")
    now = datetime.now(timezone.utc).timestamp()
    limit = _timestamp_seconds(proof["settledAt"]) if proof is not None else now
    if not ended <= times.get("command_finished", ended) <= limit <= now:
        raise ValueError("queue_execution_event_time_conflict")
    if "failed_run_settled" in times and not limit <= times["failed_run_settled"] <= time.time():
        raise ValueError("queue_settlement_event_time_conflict")
    finished = times.get("command_finished", ended)
    # Observations can repeat, but cannot appear before the command they describe.
    previous = finished
    observations = conn.execute("SELECT at FROM events WHERE subject=? AND kind IN "
                                "('attention','failed_run_settlement_blocked') AND seq > COALESCE("
                                "(SELECT max(seq) FROM events WHERE subject=? AND kind='command_started'),0) "
                                "ORDER BY seq", (job["id"], job["id"]))
    for (at,) in observations:
        if not _valid_number(at) or not previous <= at <= times.get("failed_run_settled", time.time()):
            raise ValueError("queue_observation_time_conflict")
        previous = at
    return ended, finished


def _require_rotation(conn, since, missing_id=None, queue_conn=None):
    # Only a full global window can explain a missing prefix for one run.
    count, first, last = conn.execute("SELECT count(*),min(id),max(id) FROM events").fetchone()
    if (count < 500 or first <= 1 or last - first + 1 != count
            or (missing_id is not None and first <= missing_id)):
        raise ValueError("resource_recovery_history_missing")
    oldest = _timestamp_seconds(conn.execute("SELECT at FROM events WHERE id=?", (first,)).fetchone()[0])
    since_ts = _timestamp_seconds(since) if _valid_timestamp(since) else None
    if oldest is None or since_ts is None or oldest < math.floor(since_ts):
        raise ValueError("resource_recovery_history_missing")
    if queue_conn is not None:
        # Independently corroborate rotation from the separate queue database so a forged
        # 500-row window synthesized solely in the mutable resource DB cannot pass.
        queue_events = queue_conn.execute(
            "SELECT count(*) FROM events WHERE kind IN ('command_started','command_finished') AND at >= ?",
            (math.floor(since_ts),),
        ).fetchone()[0]
        if queue_events < 500:
            raise ValueError("resource_recovery_history_missing")


def _verify_recovery_events(conn, row, prior_settlement, queue_times, queue_conn=None):
    """Check the retained suffix of the runner's history, including incomplete retries."""
    final = json.loads(row["details_json"], object_pairs_hook=_object_without_duplicate_keys)
    recorded = final.pop("failed_run_settlement", None)
    if prior_settlement and not recorded:
        raise ValueError("resource_settlement_event_conflict")
    started, failed, ended = (_timestamp_seconds(row[key]) for key in ("started_at", "heartbeat_at", "ended_at"))
    now = datetime.now(timezone.utc).timestamp()
    limit = _timestamp_seconds(recorded["resourceEventAt"]) if recorded else now
    queue_ended, finished = queue_times
    if (None in (started, failed, ended, limit) or not started <= failed <= ended <= limit <= now
            or finished > limit):
        raise ValueError("resource_recovery_time_conflict")
    if prior_settlement:
        settled = _timestamp_seconds(prior_settlement["failedRunSettlement"]["settledAt"])
        if settled is None or not limit <= settled <= now:
            raise ValueError("resource_settlement_time_conflict")
    events = conn.execute("SELECT event,details_json,id,at FROM events WHERE run_id=? ORDER BY id",
                          (row["run_id"],)).fetchall()
    # task_forest_resources.event retains only the newest 500 events globally.
    if not events:
        # The queue receipt can be written long after the resource transaction on retry.
        if recorded:
            _require_rotation(conn, recorded["resourceEventAt"], recorded["resourceEventId"], queue_conn=queue_conn)
        else:
            _require_rotation(conn, row["ended_at"], queue_conn=queue_conn)
        return
    # Eviction removes a prefix only. Other runs can occupy IDs between our events.
    first, last = events[0][2], events[-1][2]
    count = conn.execute("SELECT count(*) FROM events WHERE id BETWEEN ? AND ?", (first, last)).fetchone()[0]
    if first <= 0 or count != last - first + 1:
        raise ValueError("resource_recovery_history_missing")
    if recorded:
        name, raw, event_id, at = events.pop()
        if (name != "failed_run_settled" or event_id != recorded["resourceEventId"]
                or at != recorded["resourceEventAt"]
                or not _same_json(json.loads(raw, object_pairs_hook=_object_without_duplicate_keys), recorded)):
            raise ValueError("resource_settlement_event_conflict")
        if not events:
            _require_rotation(conn, row["ended_at"], queue_conn=queue_conn)
            return
    if events[-1][0] != "orphan_reconciled":
        raise ValueError("resource_recovery_event_missing")
    if events[0][0] != "resource_reserved":
        _require_rotation(
            conn, row["started_at"] if events[0][0] == "reclamation_failed" else row["heartbeat_at"],
            queue_conn=queue_conn,
        )
    child = int(row["child_created"]) / FILETIME_TICKS - FILETIME_EPOCH
    previous = started
    for index, (name, raw, _, at) in enumerate(events):
        moment = _timestamp_seconds(at)
        # The runner takes started_at before waiting for the resource lock,
        # then commits the reservation before creating the command process.
        if (moment is None or not previous <= moment <= limit
                or (name == "resource_reserved" and moment > child)
                or (name == "reclamation_failed" and not failed <= moment <= min(failed + 1, queue_ended))
                or (index == len(events) - 1 and not ended <= moment <= ended + 1)
                or (name == "orphan_reconciled" and moment < failed)
                or (index < len(events) - 1 and moment > ended)):
            raise ValueError("resource_recovery_event_time_conflict")
        previous = moment
        evidence = json.loads(raw, object_pairs_hook=_object_without_duplicate_keys)
        if name == "resource_reserved" and index == 0 and events[1][0] == "reclamation_failed":
            expected = {key: row[key] for key in ("session_id", "task_id", "requested_memory_mib")}
        elif name == "reclamation_failed" and (index == 0 or events[index - 1][0] == "resource_reserved"):
            expected = dict(final, scratch_reclaimed=False, verified=False)
        elif name == "orphan_reconciled" and index == len(events) - 1:
            expected = final
        elif name == "orphan_reconciled" and isinstance(evidence, dict):
            process, scratch = evidence.get("process_reclaimed"), evidence.get("scratch_reclaimed")
            if type(process) is not bool or type(scratch) is not bool or (process and scratch):
                raise ValueError("resource_recovery_sequence_conflict")
            expected = dict(final, process_reclaimed=process, scratch_reclaimed=scratch, verified=False)
        else:
            raise ValueError("resource_recovery_sequence_conflict")
        if not _same_json(evidence, expected):
            raise ValueError("resource_recovery_event_conflict")


def _verify_process_reclamation(job, row, tree):
    if not isinstance(tree, list) or tree:
        return "process_tree_not_reclaimed"
    for name, identity in (("supervisor", job.get("supervisor")), ("runner", job.get("root"))):
        if (not isinstance(identity, dict) or type(identity.get("pid")) is not int
            or not _valid_number(identity.get("createdAt"))):
            return name + "_identity_missing"
        alive = _process_alive(identity["pid"], identity["createdAt"])
        if alive is None:
            return name + "_identity_unverifiable"
        if alive:
            return name + "_still_running"
    for item in job.get("processes", []):
        if not isinstance(item, dict) or type(item.get("pid")) is not int or not _valid_number(item.get("createdAt")):
            return "queue_process_identity_unverifiable"
        alive = _process_alive(item["pid"], item["createdAt"])
        if alive is None:
            return "queue_process_identity_unverifiable"
        if alive:
            return "queue_process_still_running"
    child_alive = _process_alive(row["child_pid"], row["child_created"], filetime=True)
    if child_alive is None:
        return "resource_child_identity_unverifiable"
    if child_alive:
        return "resource_child_still_running"
    return None


def _scratch_identity(row, run_id):
    raw_base = Path(row["scratch_root"])
    if _is_reparse(raw_base) or not raw_base.is_dir():
        raise ValueError("scratch_root_invalid")
    base = raw_base.resolve(strict=True)
    path = Path(row["scratch_path"])
    if path.name != run_id or not _same_path(path.parent, base):
        raise ValueError("scratch_path_identity_mismatch")
    if path.is_symlink() or _is_reparse(path):
        raise ValueError("scratch_path_is_reparse_point")
    if not path.exists():
        if row["status"] not in {"reconciled", "released"} or row["scratch_reclaimed"] != 1:
            raise ValueError("scratch_ownership_evidence_missing")
        return path, None
    if not path.is_dir():
        raise ValueError("scratch_path_is_not_directory")
    marker = path / MARKER_NAME
    if not marker.exists() or marker.is_symlink() or _is_reparse(marker):
        raise ValueError("scratch_ownership_marker_missing")
    if not _regular_file(marker):
        raise ValueError("scratch_ownership_marker_invalid")
    try:
        owner = marker.read_text(encoding="utf-8").strip()
    except (OSError, UnicodeError):
        raise ValueError("scratch_ownership_marker_unreadable") from None
    if owner != run_id:
        raise ValueError("scratch_ownership_marker_mismatch")
    return path, marker


def _verify_interrupted_resource_events(conn, row, details, queue_conn=None):
    """Validate the complete resource history for an unknown command result."""
    if (row["status"] != "reconciled" or row["process_reclaimed"] != 1
            or row["scratch_reclaimed"] != 1
            or ("exit_code" in row.keys() and row["exit_code"] is not None)
            or not isinstance(details, dict)
            or details.get("process_reclaimed") is not True
            or details.get("scratch_reclaimed") is not True
            or details.get("verified") is not True
            or ("exit_code" in details and details["exit_code"] is not None)
            or "exitCode" in details):
        raise ValueError("resource_reconciled_state_unverified")

    events = conn.execute(
        "SELECT id,event,at,details_json FROM events WHERE run_id=? ORDER BY id",
        (row["run_id"],),
    ).fetchall()
    started = _timestamp_seconds(row["started_at"])
    ended = _timestamp_seconds(row["ended_at"])
    if started is None or ended is None or started > ended:
        raise ValueError("resource_recovery_event_time_conflict")
    child = _filetime_seconds(row["child_created"])
    if (child is not None
            and not (started - PROCESS_TIME_TOLERANCE_SECONDS <= child <= ended + 1)):
        raise ValueError("resource_recovery_event_time_conflict")
    if not events:
        _require_rotation(conn, row["ended_at"], queue_conn=queue_conn)
        return
    first_id, last_id = events[0][0], events[-1][0]
    if (first_id <= 0
        or conn.execute("SELECT count(*) FROM events WHERE id BETWEEN ? AND ?",
                        (first_id, last_id)).fetchone()[0] != last_id - first_id + 1):
        raise ValueError("resource_recovery_event_missing")
    if events[-1][1] != "orphan_reconciled":
        raise ValueError("resource_recovery_event_missing")

    names = [event[1] for event in events]
    if any(name not in {"resource_reserved", "reclamation_failed", "orphan_reconciled"}
           for name in names):
        raise ValueError("resource_recovery_sequence_conflict")
    if names[0] == "resource_reserved":
        if len(events) < 2 or names.count("resource_reserved") != 1 or names.count("reclamation_failed") > 1:
            raise ValueError("resource_recovery_sequence_conflict")
        expected_names = ["resource_reserved"]
        if "reclamation_failed" in names:
            expected_names.append("reclamation_failed")
        expected_names.extend(["orphan_reconciled"] * (len(names) - len(expected_names)))
    else:
        if "resource_reserved" in names or names.count("reclamation_failed") > 1:
            raise ValueError("resource_recovery_sequence_conflict")
        _require_rotation(
            conn, row["started_at"] if names[0] == "reclamation_failed" else row["heartbeat_at"],
            queue_conn=queue_conn,
        )
        expected_names = []
        if "reclamation_failed" in names:
            expected_names.append("reclamation_failed")
        expected_names.extend(["orphan_reconciled"] * (len(names) - len(expected_names)))
    if names != expected_names:
        raise ValueError("resource_recovery_sequence_conflict")

    previous = started
    base = {key: value for key, value in details.items()
            if key not in {"process_reclaimed", "scratch_reclaimed", "verified"}}
    for index, (_, name, raw_at, raw_details) in enumerate(events):
        moment = _timestamp_seconds(raw_at)
        if (moment is None or moment < previous or moment < started - 1
                or moment > ended + 1 or moment > time.time() + 1
                or (name == "resource_reserved" and child is not None and moment > child + PROCESS_TIME_TOLERANCE_SECONDS)
                or (index == len(events) - 1 and moment + 1 < ended)):
            raise ValueError("resource_recovery_event_time_conflict")
        previous = moment
        try:
            fields = json.loads(raw_details, object_pairs_hook=_object_without_duplicate_keys)
        except (ValueError, TypeError):
            raise ValueError("resource_recovery_event_unreadable") from None
        if (not isinstance(fields, dict) or "exitCode" in fields
                or ("exit_code" in fields and fields["exit_code"] is not None)):
            raise ValueError("resource_recovery_event_conflict")
        if name == "resource_reserved":
            expected = {key: row[key] for key in
                        ("requested_memory_mib", "session_id", "task_id")}
        elif name == "reclamation_failed":
            expected = dict(base, process_reclaimed=True, scratch_reclaimed=False, verified=False)
        elif index == len(events) - 1:
            expected = details
        else:
            process, scratch = fields.get("process_reclaimed"), fields.get("scratch_reclaimed")
            if (type(process) is not bool or type(scratch) is not bool
                    or (process and scratch) or fields.get("verified") is not False):
                raise ValueError("resource_recovery_sequence_conflict")
            expected = dict(base, process_reclaimed=process, scratch_reclaimed=scratch, verified=False)
        if not _same_json(fields, expected):
            raise ValueError("resource_recovery_event_conflict")


def _win_final_path(handle):
    import ctypes
    from ctypes import wintypes

    get_final = ctypes.WinDLL("kernel32", use_last_error=True).GetFinalPathNameByHandleW
    get_final.argtypes = (wintypes.HANDLE, wintypes.LPWSTR, wintypes.DWORD, wintypes.DWORD)
    get_final.restype = wintypes.DWORD
    size = 1024
    while True:
        buf = ctypes.create_unicode_buffer(size)
        needed = get_final(handle, buf, size, 0)
        if needed == 0:
            raise ctypes.WinError(ctypes.get_last_error())
        if needed < size:
            return os.path.normcase(buf.value[:needed])
        size = needed + 1


def _open_pinned_dir(path, info, root, root_final=None):
    """Pin an owned Windows directory without FILE_SHARE_DELETE to block junction swaps."""
    import _winapi
    import ctypes
    from ctypes import wintypes

    class _ByHandleFileInfo(ctypes.Structure):
        _fields_ = [
            ("dwFileAttributes", wintypes.DWORD),
            ("ftCreationTime", wintypes.FILETIME),
            ("ftLastAccessTime", wintypes.FILETIME),
            ("ftLastWriteTime", wintypes.FILETIME),
            ("dwVolumeSerialNumber", wintypes.DWORD),
            ("nFileSizeHigh", wintypes.DWORD),
            ("nFileSizeLow", wintypes.DWORD),
            ("nNumberOfLinks", wintypes.DWORD),
            ("nFileIndexHigh", wintypes.DWORD),
            ("nFileIndexLow", wintypes.DWORD),
        ]

    # FILE_LIST_DIRECTORY | FILE_READ_ATTRIBUTES, FILE_SHARE_READ | FILE_SHARE_WRITE (no DELETE),
    # OPEN_EXISTING, FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT.
    handle = _winapi.CreateFile(str(path), 0x81, 3, 0, 3, 0x02200000, 0)
    try:
        fi = _ByHandleFileInfo()
        get_info = ctypes.WinDLL("kernel32", use_last_error=True).GetFileInformationByHandle
        get_info.argtypes = (wintypes.HANDLE, ctypes.POINTER(_ByHandleFileInfo))
        get_info.restype = wintypes.BOOL
        if not get_info(handle, ctypes.byref(fi)):
            raise ctypes.WinError(ctypes.get_last_error())
        ino = (fi.nFileIndexHigh << 32) | fi.nFileIndexLow
        if (not (fi.dwFileAttributes & stat.FILE_ATTRIBUTE_DIRECTORY)
                or (fi.dwFileAttributes & REPARSE_POINT)
                or ino != info.st_ino
                or fi.dwVolumeSerialNumber != info.st_dev):
            raise PermissionError("directory_reparse_or_identity_changed")
        final_path = _win_final_path(handle)
        if root_final is not None:
            prefix = root_final.rstrip("\\") + "\\"
            if final_path != root_final and not final_path.startswith(prefix):
                raise PermissionError("directory_outside_run_root")
        elif not path.resolve(strict=True).is_relative_to(root):
            raise PermissionError("directory_outside_run_root")
        return handle, final_path
    except BaseException:
        _winapi.CloseHandle(handle)
        raise


def _delete_readonly_file(path, root, error):
    """Delete a single Windows file without making it or any link writable."""
    if os.name != "nt" or getattr(error, "winerror", None) != 5:
        raise error
    import _winapi
    import ctypes
    import msvcrt
    from ctypes import wintypes

    info = path.lstat()
    if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
            or info.st_file_attributes & REPARSE_POINT
            or not info.st_file_attributes & stat.FILE_ATTRIBUTE_READONLY
            or not path.resolve(strict=True).is_relative_to(root)):
        raise error
    # DELETE | FILE_READ_ATTRIBUTES, FILE_SHARE_READ, OPEN_EXISTING,
    # FILE_FLAG_OPEN_REPARSE_POINT. Pin the identity until disposition is set.
    handle = _winapi.CreateFile(str(path), 0x10080, 1, 0, 3, 0x00200000, 0)
    try:
        fd = msvcrt.open_osfhandle(handle, os.O_RDONLY)
    except BaseException:
        _winapi.CloseHandle(handle)
        raise
    try:
        current = os.fstat(fd)
        if current.st_nlink != 1 or not os.path.samestat(info, current):
            raise error
        set_info = ctypes.WinDLL("kernel32", use_last_error=True).SetFileInformationByHandle
        set_info.argtypes = (wintypes.HANDLE, ctypes.c_int, wintypes.LPVOID, wintypes.DWORD)
        set_info.restype = wintypes.BOOL
        # FileDispositionInfoEx, DELETE | IGNORE_READONLY_ATTRIBUTE.
        flags = wintypes.DWORD(0x01 | 0x10)
        if not set_info(handle, 21, ctypes.byref(flags), ctypes.sizeof(flags)):
            raise ctypes.WinError(ctypes.get_last_error())
    finally:
        os.close(fd)


def _remove_entry(path, root, root_final=None):
    info = path.lstat()
    if stat.S_ISLNK(info.st_mode) or getattr(info, "st_file_attributes", 0) & REPARSE_POINT:
        if stat.S_ISDIR(info.st_mode) and not stat.S_ISLNK(info.st_mode):
            path.rmdir()
        else:
            path.unlink()
        return
    if stat.S_ISDIR(info.st_mode):
        if os.name == "nt":
            import _winapi

            handle, _ = _open_pinned_dir(path, info, root, root_final)
            try:
                for child in list(path.iterdir()):
                    _remove_entry(child, root, root_final)
            finally:
                _winapi.CloseHandle(handle)
        else:
            if not path.resolve(strict=True).is_relative_to(root):
                raise PermissionError("directory_outside_run_root")
            for child in list(path.iterdir()):
                _remove_entry(child, root, root_final)
        current = path.lstat()
        if (stat.S_ISLNK(current.st_mode)
                or getattr(current, "st_file_attributes", 0) & REPARSE_POINT
                or not os.path.samestat(info, current)):
            raise PermissionError("directory_changed_before_rmdir")
        path.rmdir()
    else:
        if not path.resolve(strict=True).is_relative_to(root):
            raise PermissionError("file_outside_run_root")
        try:
            path.unlink()
        except PermissionError as exc:
            _delete_readonly_file(path, root, exc)


def remove_run_scratch(path, run_id, base):
    """Runner and orphan reconciliation use the same marker and link checks."""
    try:
        if (not run_id or run_id in (".", "..") or path.name != run_id
                or _is_reparse(base) or _is_reparse(path.parent)
                or path.parent.resolve() != base.resolve()):
            return False
        try:
            path.lstat()
        except FileNotFoundError:
            return True
        return _remove_owned_scratch(path, path / MARKER_NAME, run_id)
    except (OSError, RuntimeError):
        return False


def _remove_owned_scratch(path, marker, run_id=None, marker_sha256=None):
    if marker is None:
        return not path.exists() and not _is_reparse(path)
    try:
        if (path.is_symlink() or _is_reparse(path) or not path.is_dir()
            or marker.parent != path or marker.name != MARKER_NAME
            or not _regular_file(marker) or marker.lstat().st_nlink != 1):
            return False
        marker_identity = marker.lstat()
        original = marker.read_bytes()
        owner = original.decode("utf-8").strip()
        if run_id is not None and owner != run_id:
            return False
        if marker_sha256 is not None and hashlib.sha256(original).hexdigest() != marker_sha256:
            return False
        root = path.resolve(strict=True)
        identity = path.lstat()
        root_handle = None
        root_final = None
        if os.name == "nt":
            root_handle, root_final = _open_pinned_dir(path, identity, root, None)
        try:
            for child in list(path.iterdir()):
                if child != marker:
                    _remove_entry(child, root, root_final)
            if (any(child != marker for child in path.iterdir()) or not _regular_file(marker)
                    or not os.path.samestat(marker_identity, marker.lstat()) or marker.lstat().st_nlink != 1
                    or marker.read_bytes() != original or not os.path.samestat(identity, path.lstat())):
                return False
            marker.unlink()
        finally:
            if root_handle is not None:
                import _winapi
                _winapi.CloseHandle(root_handle)
        if _is_reparse(path) or not os.path.samestat(identity, path.lstat()):
            return False
        try:
            path.rmdir()
        except OSError:
            if not _is_reparse(path) and os.path.samestat(identity, path.lstat()):
                with marker.open("xb") as restored:
                    restored.write(original)
            raise
        return not path.exists()
    except (OSError, UnicodeError, RuntimeError):
        return False


def _settlement_proof(run_id, exit_code, original_path, original_sha, resource_path, resource_sha,
                      settlement_path, settled_at, *, inferred_evidence=None):
    return {"kind": "failed_run_recovery", "runId": run_id, "exitCode": exit_code,
            "originalReceiptPath": None if inferred_evidence else str(original_path),
            "originalReceiptSha256": None if inferred_evidence else original_sha,
            "resourceReceiptPath": str(resource_path), "resourceReceiptSha256": resource_sha,
            "settlementReceiptPath": str(settlement_path), "processReclaimed": True,
            "scratchReclaimed": True, "settledAt": settled_at, **(inferred_evidence or {})}


def _existing_settlement(path, original, proof_identity):
    if not path.exists() and not path.is_symlink():
        return None
    if not _regular_file(path):
        raise ValueError("settlement_receipt_conflict")
    settled = _read_json(path)
    proof = settled.get("failedRunSettlement")
    if not isinstance(proof, dict):
        raise ValueError("settlement_receipt_conflict")
    if (not _valid_timestamp(proof.get("settledAt"))
            or not _same_json(proof, dict(proof_identity, settledAt=proof["settledAt"]))):
        raise ValueError("settlement_receipt_conflict")
    expected = dict(original)
    expected["status"] = "failed"
    expected["failedRunSettlement"] = proof
    if not _same_json(settled, expected):
        raise ValueError("settlement_receipt_conflict")
    return settled


def _write_settlement(path, original, proof):
    value = dict(original)
    value["status"] = "failed"
    value["failedRunSettlement"] = proof
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp-" + uuid.uuid4().hex)
    try:
        with temporary.open("x", encoding="utf-8", newline="\n") as stream:
            json.dump(value, stream, ensure_ascii=False, separators=(",", ":"))
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        try:
            os.link(temporary, path)
        except FileExistsError:
            existing = _read_json(path)
            if not _same_json(existing, value):
                raise ValueError("settlement_receipt_conflict") from None
    finally:
        if temporary.exists():
            temporary.unlink()
    return value


def _resource_event(conn, run_id, details):
    at = details.get("resourceEventAt") or datetime.now(timezone.utc).isoformat()
    cursor = conn.execute("INSERT INTO events(run_id,event,at,details_json) VALUES(?,?,?,?)",
                          (run_id, "failed_run_settled", at,
                           json.dumps(details, ensure_ascii=False, sort_keys=True, separators=(",", ":"))))
    if "resourceEventId" in details and details["resourceEventId"] != cursor.lastrowid:
        raise ValueError("resource_settlement_event_conflict")


def _record_blocked(store, job, reason):
    if job.get("settlementError") != reason:
        job["settlementError"] = reason
        store.save_job(job)
        # A clock rollback is recorded on the job. Appending a backwards event
        # would permanently invalidate the original execution on a later retry.
        last = store.db.execute("SELECT at FROM events WHERE subject=? ORDER BY seq DESC LIMIT 1",
                                (job.get("id"),)).fetchone()
        if last is None or (_valid_number(last[0]) and last[0] <= time.time()):
            store.event("failed_run_settlement_blocked", job.get("id"), reason=reason)
    return False


def _inferred_queue_receipt(job, run_dir, data, resource_sha, row):
    started_at = job.get("startedAt")
    ended_at = _timestamp_seconds(row["ended_at"])
    if (not _valid_timestamp(started_at) or ended_at is None
        or ended_at < _timestamp_seconds(started_at)):
        raise ValueError("resource_run_timestamps_conflict")
    processes = job.get("processes")
    if not isinstance(processes, list):
        raise ValueError("queue_process_history_missing")
    control = job.get("resourceControl") or {}
    exit_code = data.get("exit_code")
    run_id = data.get("run_id")
    return {
        "schemaVersion": 1,
        "jobId": job.get("id"),
        "actor": job.get("owner"),
        "driven_by": "agent",
        "leaseToken": job.get("leaseToken"),
        "commandDigest": job.get("commandDigest"),
        "commandStarted": True,
        "status": "attention",
        "startedAt": started_at,
        "endedAt": ended_at,
        "exitCode": exit_code,
        "treeExited": True,
        "root": job.get("root"),
        "processes": processes,
        "resourceReceiptSha256": resource_sha,
        "resourceControl": {
            "verified": False,
            "noExecutionVerified": False,
            "runId": run_id,
            "exitCode": exit_code,
            "status": data.get("status"),
            "memoryMiB": control.get("memoryMiB"),
            "path": control.get("receiptPath"),
        },
        "logs": _capture_logs(run_dir),
    }


def _missing_receipt_proof_context(job, control, row, run_id, logs, scratch_path, marker):
    marker_present = marker is not None
    if not marker_present and row["status"] in {"reconciled", "released"} and row["scratch_reclaimed"] == 1:
        try:
            details = json.loads(row["details_json"] or "{}", object_pairs_hook=_object_without_duplicate_keys)
        except (ValueError, TypeError):
            details = {}
        previous = details.get("failed_run_recovery_proof") if isinstance(details, dict) else None
        previous_scratch = previous.get("scratch") if isinstance(previous, dict) else None
        expected_queue = {
            "jobId": job.get("id"),
            "owner": job.get("owner"),
            "sessionId": job.get("threadId"),
            "taskId": job.get("taskId"),
            "worktree": job.get("cwd"),
            "commandDigest": job.get("commandDigest"),
            "leaseToken": job.get("leaseToken"),
        }
        recorded_event = details.get("failed_run_settlement")
        expected_event = {
            "queueJobId": job.get("id"),
            "runId": run_id,
            "resourceReceiptSha256": _digest(control["receiptPath"]),
            "evidenceSource": "resource_receipt_and_resource_db",
            "queueReceiptMissing": True,
        }
        if isinstance(recorded_event, dict) and (
            "resourceEventId" in recorded_event or "resourceEventAt" in recorded_event
        ):
            if (type(recorded_event.get("resourceEventId")) is not int
                or recorded_event["resourceEventId"] <= 0
                or not _valid_timestamp(recorded_event.get("resourceEventAt"))):
                raise ValueError("settlement_receipt_conflict")
            expected_event["resourceEventId"] = recorded_event["resourceEventId"]
            expected_event["resourceEventAt"] = recorded_event["resourceEventAt"]
        reconciled_marker = (
            row["status"] == "reconciled"
            and previous_scratch.get("markerPresent") is True
            and previous_scratch.get("markerOwner") == run_id
            and previous_scratch.get("ownershipSource") == "marker"
            and isinstance(previous_scratch.get("markerSha256"), str)
            and len(previous_scratch["markerSha256"]) == 64
        ) if isinstance(previous_scratch, dict) else False
        released_without_marker = (
            row["status"] == "released"
            and previous_scratch.get("markerPresent") is False
            and previous_scratch.get("markerOwner") is None
            and previous_scratch.get("markerSha256") is None
            and previous_scratch.get("ownershipSource") == "resource_db_release"
        ) if isinstance(previous_scratch, dict) else False
        if (isinstance(previous, dict) and isinstance(previous_scratch, dict)
            and previous.get("evidenceSource") == "resource_receipt_and_resource_db"
            and previous.get("queueReceiptMissing") is True
            and previous.get("attemptHistoryMissing") is True
            and previous.get("jobExitCodeMissing") is True
            and previous.get("resourceDbPath") == str(Path(control["resourceDb"]).resolve())
            and previous.get("queueIdentity") == expected_queue
            and previous.get("runnerIdentity") == job.get("root")
            and previous.get("supervisorIdentity") == job.get("supervisor")
            and previous.get("childIdentity") == {"pid": row["child_pid"], "createdAtFiletime": row["child_created"]}
            and previous.get("logs") == logs
            and _same_path(previous_scratch.get("path", ""), row["scratch_path"])
            and _same_path(previous_scratch.get("root", ""), row["scratch_root"])
            and previous_scratch.get("markerName") == MARKER_NAME
            and (reconciled_marker or released_without_marker)
            and previous_scratch.get("ownershipVerified") is True
            and previous_scratch.get("removed") is True
            and details.get("verified") is True
            and details.get("failed_run_settlement") == expected_event):
            return dict(previous)
        if details.get("failed_run_settlement") is not None:
            raise ValueError("settlement_receipt_conflict")
    return {
        "evidenceSource": "resource_receipt_and_resource_db",
        "queueReceiptMissing": True,
        "attemptHistoryMissing": True,
        "jobExitCodeMissing": True,
        "resourceDbPath": str(Path(control["resourceDb"]).resolve()),
        "queueIdentity": {
            "jobId": job["id"],
            "owner": job["owner"],
            "sessionId": job.get("threadId"),
            "taskId": job.get("taskId"),
            "worktree": job.get("cwd"),
            "commandDigest": job.get("commandDigest"),
            "leaseToken": job.get("leaseToken"),
        },
        "runnerIdentity": dict(job["root"]),
        "supervisorIdentity": dict(job["supervisor"]),
        "childIdentity": {"pid": row["child_pid"], "createdAtFiletime": row["child_created"]},
        "logs": logs,
        "scratch": {
            "path": str(scratch_path),
            "root": str(Path(row["scratch_root"]).resolve()),
            "markerName": MARKER_NAME,
            "markerPresent": marker_present,
            "markerOwner": run_id if marker_present else None,
            "markerSha256": _digest(marker) if marker_present else None,
            "ownershipSource": "marker" if marker_present else (
                "resource_db_release" if row["status"] == "released" else "resource_db_reconciliation"
            ),
            "ownershipVerified": True,
            "removed": True,
        },
    }


def _verify_inferred_settlement(store, job, tree, control, run_dir, resource_path,
                               resource_sha, settled, data, row):
    proof = settled.get("failedRunSettlement")
    if not isinstance(proof, dict):
        return "settlement_receipt_missing_proof"
    run_id = data.get("run_id")
    exit_code = data.get("exit_code")
    expected_queue = {
        "jobId": job.get("id"),
        "owner": job.get("owner"),
        "sessionId": job.get("threadId"),
        "taskId": job.get("taskId"),
        "worktree": job.get("cwd"),
        "commandDigest": job.get("commandDigest"),
        "leaseToken": job.get("leaseToken"),
    }
    expected_child = {"pid": row["child_pid"], "createdAtFiletime": row["child_created"]}
    expected_runner = job.get("root")
    expected_supervisor = job.get("supervisor")
    scratch = proof.get("scratch")
    try:
        details = json.loads(row["details_json"] or "{}", object_pairs_hook=_object_without_duplicate_keys)
    except (ValueError, TypeError):
        return "resource_run_details_unreadable"
    event = details.get("failed_run_settlement") if isinstance(details, dict) else None
    expected_event = {
        "queueJobId": job.get("id"),
        "runId": run_id,
        "resourceReceiptSha256": resource_sha,
        "evidenceSource": "resource_receipt_and_resource_db",
        "queueReceiptMissing": True,
    }
    proof_has_event_binding = "resourceEventId" in proof or "resourceEventAt" in proof
    settled_ts = _timestamp_seconds(proof.get("settledAt"))
    if row["status"] == "released" and (
        proof_has_event_binding
        or (settled_ts is not None and settled_ts >= LEGACY_RELEASED_SETTLEMENT_CUTOFF)
    ):
        if (type(proof.get("resourceEventId")) is not int
            or proof["resourceEventId"] <= 0
            or not _valid_timestamp(proof.get("resourceEventAt"))):
            return "settlement_receipt_conflict"
        expected_event["resourceEventId"] = proof["resourceEventId"]
        expected_event["resourceEventAt"] = proof["resourceEventAt"]
    elif isinstance(event, dict) and ("resourceEventId" in event or "resourceEventAt" in event):
        return "settlement_receipt_conflict"
    evidence_keys = (
        "evidenceSource", "queueReceiptMissing", "attemptHistoryMissing", "jobExitCodeMissing",
        "resourceDbPath", "queueIdentity", "runnerIdentity", "supervisorIdentity",
        "childIdentity", "logs", "scratch",
    )
    expected_evidence = {key: proof.get(key) for key in evidence_keys}
    allow_released_zero_exit = (
        row["status"] == "released"
        and data.get("status") == "released"
        and not job.get("completionIntent")
    )
    if (job.get("status") != "failed" or settled.get("status") != "failed"
        or settled.get("jobId") != job.get("id")
        or settled.get("actor") != job.get("owner")
        or settled.get("driven_by") != "agent"
        or settled.get("leaseToken") != job.get("leaseToken")
        or settled.get("commandDigest") != job.get("commandDigest")
        or settled.get("commandStarted") is not True or settled.get("treeExited") is not True
        or settled.get("exitCode") != exit_code or job.get("exitCode") != exit_code
        or settled.get("startedAt") != job.get("startedAt")
        or settled.get("endedAt") != job.get("endedAt")
        or type(exit_code) is not int or (exit_code == 0 and not allow_released_zero_exit)
        or settled.get("root") != expected_runner or settled.get("processes") != job.get("processes")
        or not _valid_timestamp(settled.get("startedAt"))
        or not _valid_timestamp(settled.get("endedAt"))
        or settled.get("resourceReceiptSha256") != resource_sha
        or proof.get("kind") != "failed_run_recovery"
        or proof.get("evidenceSource") != "resource_receipt_and_resource_db"
        or proof.get("queueReceiptMissing") is not True
        or proof.get("attemptHistoryMissing") is not True
        or proof.get("jobExitCodeMissing") is not True
        or proof.get("originalReceiptPath") is not None
        or proof.get("originalReceiptSha256") is not None
        or proof.get("runId") != run_id or proof.get("exitCode") != exit_code
        or proof.get("resourceReceiptPath") != str(resource_path)
        or proof.get("resourceReceiptSha256") != resource_sha
        or proof.get("settlementReceiptPath") != str(run_dir / SETTLEMENT_NAME)
        or not _valid_timestamp(proof.get("settledAt"))
        or proof.get("resourceDbPath") != str(Path(control.get("resourceDb", "")).resolve())
        or proof.get("queueIdentity") != expected_queue
        or proof.get("runnerIdentity") != expected_runner
        or proof.get("supervisorIdentity") != expected_supervisor
        or proof.get("childIdentity") != expected_child
        or proof.get("processReclaimed") is not True or proof.get("scratchReclaimed") is not True
        or not isinstance(scratch, dict)
        or not _same_path(scratch.get("path", ""), row["scratch_path"])
        or not _same_path(scratch.get("root", ""), row["scratch_root"])
        or scratch.get("markerName") != MARKER_NAME
        or scratch.get("ownershipVerified") is not True or scratch.get("removed") is not True
        or (scratch.get("markerPresent") is True and
            (scratch.get("markerOwner") != run_id
             or scratch.get("ownershipSource") != "marker"
             or not isinstance(scratch.get("markerSha256"), str)
             or len(scratch["markerSha256"]) != 64))
        or (scratch.get("markerPresent") is False and
            (scratch.get("ownershipSource") != ("resource_db_release" if row["status"] == "released" else "resource_db_reconciliation")
             or scratch.get("markerOwner") is not None or scratch.get("markerSha256") is not None
             or row["status"] not in {"reconciled", "released"} or row["scratch_reclaimed"] != 1))
        or proof.get("logs") != settled.get("logs") or event != expected_event
        or details.get("failed_run_recovery_proof") != expected_evidence):
        return "settlement_receipt_conflict"
    if (not _same_path(control.get("receiptPath", ""), resource_path)
        or not _same_path(resource_path, run_dir / "resource-receipt.json")
        or not _regular_file(resource_path) or _digest(resource_path) != resource_sha):
        return "resource_receipt_hash_mismatch"
    log_error = _verify_logs(run_dir, settled)
    if log_error:
        return log_error
    history_error = _verify_missing_attempt_history(store, job)
    if history_error:
        return history_error
    resource_error = _resource_evidence(
        data, control, job, exit_code, row, allow_released_zero_exit=allow_released_zero_exit
    )
    if resource_error:
        return resource_error
    if row["status"] == "released":
        try:
            conn = _resource_connection(control, store)
            try:
                queue_uri = (store.path / "queue.sqlite3").as_uri() + "?mode=ro"
                with closing(sqlite3.connect(queue_uri, uri=True, timeout=5)) as qconn:
                    _verify_released_run_events(
                        conn, row, settled_at_limit=proof.get("settledAt"),
                        expected_settlement=proof, queue_conn=qconn,
                    )
            finally:
                conn.close()
        except (OSError, ValueError, KeyError, TypeError, sqlite3.Error) as error:
            return str(error) or "resource_release_event_unverified"
    elif row["status"] != "reconciled":
        return "resource_run_not_reconciled"
    resource_control = settled.get("resourceControl")
    if (not isinstance(resource_control, dict)
        or resource_control.get("runId") != run_id
        or resource_control.get("status") != data.get("status")
        or resource_control.get("exitCode") != exit_code
        or resource_control.get("memoryMiB") != control.get("memoryMiB")
        or not _same_path(resource_control.get("path", ""), resource_path)):
        return "resource_receipt_identity_or_failure_mismatch"
    scratch_path, _ = _scratch_identity(row, run_id)
    if scratch_path.exists():
        return "scratch_cleanup_incomplete"
    return None if tree is None else _verify_process_reclamation(job, row, tree)


def verify_settlement(job, receipt, data, row):
    """Read back original receipts, process identities and logs without opening a writer."""
    try:
        if row is None or row["status"] not in {"reconciled", "released"}:
            return False
        control = job["resourceControl"]
        resource_path = Path(control["receiptPath"]).resolve()
        store = SimpleNamespace(path=resource_path.parents[2])
        run_dir, original_path, settlement_path, original, settled = _read_queue_evidence(store, job)
        if (not settled or not _same_json(settled, receipt) or receipt.get("status") != "failed"
                or resource_path != run_dir / "resource-receipt.json" or not _regular_file(resource_path)):
            return False
        resource_sha = _digest(resource_path)
        proof = settled["failedRunSettlement"]
        if (resource_sha != settled.get("resourceReceiptSha256") or resource_sha != proof.get("resourceReceiptSha256")
                or not _same_json(data, _read_json(resource_path)) or proof.get("runId") != data.get("run_id")
                or proof.get("exitCode") != job.get("exitCode") or Path(row["scratch_path"]).exists()):
            return False
        if original is None:
            return _verify_inferred_settlement(store, job, None, control, run_dir, resource_path,
                                               resource_sha, settled, data, row) is None
        if (_verify_queue_failure(job, run_dir, original, control)
                or _verify_attempt_history(store, job, original, resource_sha)):
            return False
        original_sha = _digest(original_path)
        codes = _reported_failure(job, original, data, row, original_sha, settled=True)
        queue_uri = (store.path / "queue.sqlite3").as_uri() + "?mode=ro"
        uri = Path(control["resourceDb"]).resolve().as_uri() + "?mode=ro"
        with closing(sqlite3.connect(queue_uri, uri=True, timeout=5)) as qconn:
            queue_times = _verify_queue_events(qconn, job, row, original_sha, resource_sha, codes,
                                               proof=proof, historical=not codes)
            with closing(sqlite3.connect(uri, uri=True, timeout=5)) as conn:
                conn.row_factory = sqlite3.Row
                conn.execute("BEGIN")
                current = _load_resource_row(conn, data["run_id"])
                if dict(current) != dict(row):
                    return False
                if codes:
                    _verify_recovery_events(conn, current, settled, queue_times, queue_conn=qconn)
                else:
                    _verify_historical_settlement(conn, job, current, original_sha, resource_sha, settled, queue_times)
        expected = _settlement_proof(data["run_id"], job["exitCode"], original_path, original_sha,
                                     resource_path, resource_sha, settlement_path, proof.get("settledAt"))
        expected.update(codes)
        return (_valid_timestamp(proof.get("settledAt"))
                and _same_json(settled, dict(original, status="failed", failedRunSettlement=expected)))
    except (OSError, ValueError, IndexError, KeyError, TypeError, sqlite3.Error):
        return False


def _already_settled(store, job, tree):
    try:
        control = job["resourceControl"]
        run_dir, _, _, _, settled = _read_queue_evidence(store, job)
        if not _same_path(control["receiptPath"], run_dir / "resource-receipt.json"):
            return False
        data = _read_json(control["receiptPath"])
        uri = Path(control["resourceDb"]).resolve().as_uri() + "?mode=ro"
        conn = sqlite3.connect(uri, uri=True, timeout=5)
        try:
            conn.row_factory = sqlite3.Row
            row = _load_resource_row(conn, data.get("run_id"))
            return verify_settlement(job, settled, data, row) and not _verify_process_reclamation(job, row, tree)
        finally:
            conn.close()
    except (OSError, ValueError, KeyError, TypeError, sqlite3.Error):
        return False


def _settle_missing_queue_receipt(store, job, tree, run_dir, original_path,
                                  settlement_path, control):
    try:
        if job.get("attentionReason") != "supervisor_exited_without_receipt":
            return _record_blocked(store, job, "queue_receipt_missing_outside_supervisor_exit")
        if job.get("exitCode") is not None:
            return _record_blocked(store, job, "queue_exit_code_conflicts_with_missing_receipt")
        history_error = _verify_missing_attempt_history(store, job)
        if history_error:
            return _record_blocked(store, job, history_error)

        resource_path = Path(control.get("receiptPath", "")).resolve()
        if not _same_path(resource_path, run_dir / "resource-receipt.json"):
            return _record_blocked(store, job, "resource_receipt_path_mismatch")
        if not _regular_file(resource_path):
            return _record_blocked(store, job, "resource_receipt_missing_or_invalid")
        resource_sha = _digest(resource_path)
        data = _read_json(resource_path)
        exit_code = data.get("exit_code")
        allow_released_zero_exit = (
            data.get("status") == "released" and not job.get("completionIntent")
        )
        if type(exit_code) is not int or (exit_code == 0 and not allow_released_zero_exit):
            return _record_blocked(store, job, "resource_receipt_exit_code_missing_or_not_failure")

        conn = _resource_connection(control, store)
        try:
            conn.execute("BEGIN IMMEDIATE")
            row = _load_resource_row(conn, data.get("run_id"))
            reason = _resource_evidence(
                data, control, job, exit_code, row,
                allow_released_zero_exit=allow_released_zero_exit and row["status"] == "released",
            )
            if reason:
                conn.execute("ROLLBACK")
                return _record_blocked(store, job, reason)
            if row["status"] == "released":
                _verify_launch(store, job, run_dir, row)
                _verify_released_run_events(conn, row, queue_conn=store.db)
            original = _inferred_queue_receipt(job, run_dir, data, resource_sha, row)
            if row["status"] == "released":
                _verify_released_command_child(job, original, row)
            reason = _verify_queue_failure(job, run_dir, original, control, missing_receipt=True)
            if reason:
                conn.execute("ROLLBACK")
                return _record_blocked(store, job, reason)
            reason = _verify_process_reclamation(job, row, tree)
            if reason:
                conn.execute("ROLLBACK")
                return _record_blocked(store, job, reason)
            scratch_path, marker = _scratch_identity(row, data["run_id"])
            evidence = _missing_receipt_proof_context(
                job, control, row, data["run_id"], original["logs"], scratch_path, marker)
            details = json.loads(row["details_json"] or "{}", object_pairs_hook=_object_without_duplicate_keys)
            details.update(process_reclaimed=True, scratch_reclaimed=True, verified=True,
                           exit_code=exit_code)
            event_details = {
                "queueJobId": job["id"],
                "runId": data["run_id"],
                "resourceReceiptSha256": resource_sha,
                "evidenceSource": "resource_receipt_and_resource_db",
                "queueReceiptMissing": True,
            }
            proof_event_binding = {}
            if row["status"] == "released":
                existing_events = conn.execute(
                    "SELECT id,at,details_json FROM events WHERE run_id=? AND event='failed_run_settled' ORDER BY id",
                    (data["run_id"],),
                ).fetchall()
                if len(existing_events) > 1:
                    conn.execute("ROLLBACK")
                    return _record_blocked(store, job, "resource_release_settlement_event_conflict")
                if existing_events:
                    ex_id, ex_at, ex_raw = existing_events[0]
                    existing_payload = json.loads(
                        ex_raw, object_pairs_hook=_object_without_duplicate_keys
                    )
                    base_existing = {k: v for k, v in existing_payload.items()
                                     if k not in ("resourceEventId", "resourceEventAt")}
                    if (not _same_json(base_existing, event_details)
                        or type(existing_payload.get("resourceEventId")) is not int
                        or existing_payload["resourceEventId"] != ex_id
                        or not _valid_timestamp(existing_payload.get("resourceEventAt"))
                        or existing_payload["resourceEventAt"] != ex_at):
                        conn.execute("ROLLBACK")
                        return _record_blocked(store, job, "resource_release_settlement_event_conflict")
                    event_details = existing_payload
                    proof_event_binding = {
                        "resourceEventId": ex_id,
                        "resourceEventAt": ex_at,
                    }
                else:
                    next_id = (conn.execute("SELECT COALESCE(MAX(id), 0) FROM events").fetchone()[0] or 0) + 1
                    event_at = datetime.now(timezone.utc).isoformat()
                    event_details = dict(event_details, resourceEventId=next_id, resourceEventAt=event_at)
                    proof_event_binding = {"resourceEventId": next_id, "resourceEventAt": event_at}
            proof_identity = {
                "kind": "failed_run_recovery",
                "runId": data["run_id"],
                "exitCode": exit_code,
                "originalReceiptPath": None,
                "originalReceiptSha256": None,
                "resourceReceiptPath": str(resource_path),
                "resourceReceiptSha256": resource_sha,
                "settlementReceiptPath": str(settlement_path),
                "processReclaimed": True,
                "scratchReclaimed": True,
                **evidence,
                **proof_event_binding,
            }
            prior_settlement = _existing_settlement(settlement_path, original, proof_identity)
            marker_sha = evidence["scratch"]["markerSha256"]
            if not _remove_owned_scratch(scratch_path, marker, data["run_id"], marker_sha):
                conn.execute("ROLLBACK")
                return _record_blocked(store, job, "scratch_cleanup_incomplete")

            details["failed_run_settlement"] = event_details
            details["failed_run_recovery_proof"] = evidence
            serialized_details = json.dumps(details, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
            if row["status"] == "cleanup_failed":
                conn.execute("UPDATE runs SET status='reconciled',process_reclaimed=1,scratch_reclaimed=1,ended_at=?,details_json=? WHERE run_id=? AND status='cleanup_failed'",
                             (datetime.now(timezone.utc).isoformat(), serialized_details, data["run_id"]))
                if conn.execute("SELECT changes()").fetchone()[0] != 1:
                    conn.execute("ROLLBACK")
                    return _record_blocked(store, job, "resource_run_changed_during_settlement")
                _resource_event(conn, data["run_id"], event_details)
            elif row["status"] == "released":
                conn.execute("UPDATE runs SET details_json=? WHERE run_id=? AND status='released' AND process_reclaimed=1 AND scratch_reclaimed=1",
                             (serialized_details, data["run_id"]))
                if conn.execute("SELECT changes()").fetchone()[0] != 1:
                    conn.execute("ROLLBACK")
                    return _record_blocked(store, job, "resource_run_changed_during_settlement")
                if not existing_events:
                    _resource_event(conn, data["run_id"], event_details)
            else:
                conn.execute("UPDATE runs SET details_json=? WHERE run_id=? AND status='reconciled'",
                             (serialized_details, data["run_id"]))
                existing_event = conn.execute(
                    "SELECT 1 FROM events WHERE run_id=? AND event='failed_run_settled' LIMIT 1",
                    (data["run_id"],)).fetchone()
                if not prior_settlement and not existing_event:
                    _resource_event(conn, data["run_id"], event_details)
            conn.execute("COMMIT")
        except BaseException:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

        if prior_settlement is None:
            proof = _settlement_proof(data["run_id"], exit_code, original_path, None,
                resource_path, resource_sha, settlement_path,
                datetime.now(timezone.utc).isoformat(),
                inferred_evidence={**evidence, **proof_event_binding})
            _write_settlement(settlement_path, original, proof)
        job.update(status="failed", receiptPath=str(settlement_path),
                   receiptSha256=_digest(settlement_path), exitCode=exit_code,
                   endedAt=original["endedAt"])
        job.pop("attentionReason", None)
        job.pop("settlementError", None)
        store.save_job(job)
        store.event("failed_run_settled", job["id"], runId=data["run_id"], exitCode=exit_code,
                    evidenceSource="resource_receipt_and_resource_db",
                    queueReceiptMissing=True, resourceReceiptSha256=resource_sha,
                    receiptSha256=job["receiptSha256"], **proof_event_binding)
        return True
    except (OSError, ValueError, KeyError, TypeError, sqlite3.Error) as error:
        reason = str(error) if str(error) else "failed_run_evidence_unreadable"
        return _record_blocked(store, job, reason)


def settle_failed_run(store, job, tree) -> bool:
    """Settle a verified nonzero failure without changing its attempt history."""
    if not isinstance(job, dict) or not job.get("resourceControl"):
        return False
    if job.get("status") == "failed":
        return _already_settled(store, job, tree)
    if job.get("status") != "attention":
        return False

    control = job["resourceControl"]
    try:
        run_dir, original_path, settlement_path, original, _ = _read_queue_evidence(store, job)
        if original is None:
            return _settle_missing_queue_receipt(
                store, job, tree, run_dir, original_path, settlement_path, control)
        resource_path = Path(control.get("receiptPath", "")).resolve()
        if not _same_path(resource_path, run_dir / "resource-receipt.json"):
            return _record_blocked(store, job, "resource_receipt_path_mismatch")
        if not _regular_file(resource_path):
            return _record_blocked(store, job, "resource_receipt_missing_or_invalid")
        resource_sha = _digest(resource_path)
        if original.get("resourceReceiptSha256") != resource_sha:
            return _record_blocked(store, job, "resource_receipt_hash_mismatch")
        data = _read_json(resource_path)
        reason = _verify_queue_failure(job, run_dir, original, control)
        if reason:
            return _record_blocked(store, job, reason)
        history_error = _verify_attempt_history(store, job, original, resource_sha)
        if history_error:
            return _record_blocked(store, job, history_error)
        run_id = data.get("run_id")
        original_sha = _digest(original_path)
        conn = _resource_connection(control, store)
        try:
            conn.execute("BEGIN IMMEDIATE")
            row = _load_resource_row(conn, run_id)
            codes = _reported_failure(job, original, data, row, original_sha)
            proof = _settlement_proof(run_id, original["exitCode"], original_path, original_sha,
                                      resource_path, resource_sha, settlement_path, None)
            proof.update(codes)
            prior_settlement = _existing_settlement(settlement_path, original, proof)
            queue_times = _verify_queue_events(store.db, job, row, original_sha, resource_sha, codes,
                                               historical=not codes)
            if codes:
                _verify_launch(store, job, run_dir, row)
                _verify_recovery_events(conn, row, prior_settlement, queue_times, queue_conn=store.db)
            else:
                _verify_historical_settlement(conn, job, row, original_sha, resource_sha, prior_settlement, queue_times)
            reason = _verify_process_reclamation(job, row, tree)
            if reason:
                conn.execute("ROLLBACK")
                return _record_blocked(store, job, reason)
            scratch_path, marker = _scratch_identity(row, run_id)
            if codes:
                if marker is not None or scratch_path.exists():
                    raise ValueError("scratch_cleanup_incomplete")
            else:
                marker_sha = _digest(marker) if marker is not None else None
                if not _remove_owned_scratch(scratch_path, marker, run_id, marker_sha):
                    raise ValueError("scratch_cleanup_incomplete")
            details = json.loads(row["details_json"] or "{}", object_pairs_hook=_object_without_duplicate_keys)
            already_recorded = "failed_run_settlement" in details
            if codes and not already_recorded:
                # BEGIN IMMEDIATE holds the writer lock until both the row and event commit.
                event_id = conn.execute("SELECT coalesce(max(id),0)+1 FROM events").fetchone()[0]
                codes.update(resourceEventId=event_id, resourceEventAt=datetime.now(timezone.utc).isoformat())
                proof.update(codes)
            details.update(process_reclaimed=True, scratch_reclaimed=True, verified=True,
                           failed_run_settlement=_resource_settlement(job, row, original_sha, resource_sha, codes))
            if row["status"] == "cleanup_failed":
                conn.execute("UPDATE runs SET status='reconciled',process_reclaimed=1,scratch_reclaimed=1,ended_at=?,details_json=? WHERE run_id=? AND status='cleanup_failed'",
                             (datetime.now(timezone.utc).isoformat(),
                              json.dumps(details, ensure_ascii=False, sort_keys=True, separators=(",", ":")), run_id))
                if conn.execute("SELECT changes()").fetchone()[0] != 1:
                    conn.execute("ROLLBACK")
                    return _record_blocked(store, job, "resource_run_changed_during_settlement")
                _resource_event(conn, run_id, details["failed_run_settlement"])
            else:
                conn.execute("UPDATE runs SET details_json=? WHERE run_id=? AND status='reconciled'",
                             (json.dumps(details, ensure_ascii=False, sort_keys=True, separators=(",", ":")), run_id))
                existing_event = conn.execute(
                    "SELECT 1 FROM events WHERE run_id=? AND event='failed_run_settled' LIMIT 1", (run_id,)).fetchone()
                if not prior_settlement and not existing_event and not already_recorded:
                    _resource_event(conn, run_id, details["failed_run_settlement"])
            if not prior_settlement:
                # Check the proposed receipt before committing either side of a new settlement.
                proof["settledAt"] = datetime.now(timezone.utc).isoformat()
                updated = _load_resource_row(conn, run_id)
                if not _same_json(codes, _reported_failure(job, original, data, updated, original_sha, settled=True)):
                    raise ValueError("resource_settlement_identity_mismatch")
                proposed = {"failedRunSettlement": proof}
                if codes:
                    _verify_recovery_events(conn, updated, proposed, queue_times, queue_conn=store.db)
                else:
                    _verify_historical_settlement(conn, job, updated, original_sha, resource_sha, proposed, queue_times)
            conn.execute("COMMIT")
        except BaseException:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

        if prior_settlement is None:
            _write_settlement(settlement_path, original, proof)
        published = dict(job, status="failed", receiptPath=str(settlement_path),
                         receiptSha256=_digest(settlement_path), exitCode=original["exitCode"])
        published.pop("attentionReason", None)
        published.pop("settlementError", None)
        # Store.event samples its own clock. Keep the job on attention if the
        # final timestamp conflicts, so a retry can reuse the immutable receipt.
        store.db.execute("SAVEPOINT publish_failure")
        try:
            store.save_job(published)
            store.event("failed_run_settled", published["id"], runId=run_id, exitCode=original["exitCode"],
                        originalReceiptSha256=original_sha, resourceReceiptSha256=resource_sha,
                        receiptSha256=published["receiptSha256"], **codes)
            actual = prior_settlement["failedRunSettlement"] if prior_settlement else proof
            _verify_queue_events(store.db, published, row, original_sha, resource_sha, codes,
                                 proof=actual, historical=not codes)
        except BaseException:
            store.db.execute("ROLLBACK TO publish_failure")
            raise
        finally:
            store.db.execute("RELEASE publish_failure")
        job.clear()
        job.update(published)
        return True
    except (OSError, ValueError, KeyError, TypeError, sqlite3.Error) as error:
        reason = str(error) if str(error) else "failed_run_evidence_unreadable"
        return _record_blocked(store, job, reason)

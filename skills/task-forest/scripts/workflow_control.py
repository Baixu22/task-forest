"""Queue integration with the installed Task Forest runner."""

from contextlib import closing
from datetime import datetime, timezone
import importlib.util
import json
import os
from pathlib import Path, PureWindowsPath
import sqlite3
import subprocess
import sys
import time

import queue_policy
import task_forest_completion as completion
from claim_continuity import pending
from task_forest_workflow import connection, repository, task_id, verify_resource_receipt


def load_module(path, name):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


_RUNNER_CACHE = {}


def runner_api(policy):
    """Load resourceScript once per file version from its own directory."""
    path = Path(policy["resourceScript"]).resolve()
    stat = path.stat()
    key = (str(path), stat.st_mtime_ns, stat.st_size)
    module = _RUNNER_CACHE.get(key)
    if module is not None:
        return module
    module = load_module(str(path), "reservation_runner_" + str(abs(hash(key))))
    if len(_RUNNER_CACHE) > 4:
        _RUNNER_CACHE.clear()
    _RUNNER_CACHE[key] = module
    return module


def forest_snapshot(policy):
    """Use the owning CLI's consistent read implementation; never edit canonical data."""
    script = Path(policy["forestScript"])
    if str(script.parent) not in sys.path:
        sys.path.insert(0, str(script.parent))
    forest = load_module(script, "workflow_forest")
    workspace = Path(policy["workspace"])
    store = forest.Store(workspace, forest.state_root(workspace, None))
    _, nodes, _ = store.load_readonly(allow_repair=False)
    return nodes


def inferred_task(job, nodes):
    task = task_id(job)
    session = job.get("recipientSessionId") or job.get("threadId")
    if not task and session:
        # A later claim must not reassign an already accepted temporary command.
        if (job.get("untrackedReason") and job.get("commandDigest") and job.get("sessionId") == session
                and "taskId" in job and job["taskId"] is None and "claimWorktree" in job
                and job["claimWorktree"] is None):
            return None
        matches = [n for n in nodes.values() if (n.get("claim") or {}).get("session_id") == session]
        if len(matches) == 1:
            task = matches[0]["id"]
    return task


def binding(job, policy, nodes=None):
    nodes = forest_snapshot(policy) if nodes is None else nodes
    task = inferred_task(job, nodes)
    session = job.get("recipientSessionId") or job.get("threadId")
    if not task:
        if job.get("untrackedReason") and session:
            if job.get("commandDigest") and completion.command_digest(job) != job["commandDigest"]:
                return None, [{"code": "command_digest_changed", "jobId": job["id"]}]
            return {"taskId": None, "sessionId": session, "claimWorktree": None}, []
        return None, [{"code": "task_binding_required", "jobId": job["id"]}]
    node = nodes.get(task, {})
    claim = node.get("claim") or {}
    epoch = job.get("recipientClaimEpoch", job.get("claimEpoch"))
    if claim.get("epoch") != epoch or (node.get("claim_epoch") is not None and node["claim_epoch"] != epoch):
        return None, [{"code": "claim_epoch_mismatch", "taskId": task}]
    # The old side of an epoch-zero handoff still has a null version.
    with closing(connection(policy["state"])) as db:
        if pending(db, task):
            return None, [{"code": "claim_transfer_pending", "taskId": task}]
    if not session or claim.get("session_id") != session:
        return None, [{"code": "claim_owner_mismatch", "taskId": task, "sessionId": session}]
    try:
        expires = datetime.fromisoformat(claim.get("lease_expires_at", "").replace("Z", "+00:00"))
        if expires <= datetime.now(timezone.utc):
            return None, [{"code": "claim_expired", "taskId": task}]
    except (ValueError, TypeError):
        return None, [{"code": "claim_invalid", "taskId": task}]
    expected = job.get("recipientClaimWorktree") or job.get("claimWorktree") or claim.get("worktree")
    if not expected or Path(expected).resolve() != Path(claim["worktree"]).resolve():
        return None, [{"code": "claim_worktree_mismatch", "taskId": task}]
    cwd, claimed = Path(job["cwd"]).resolve(), Path(claim["worktree"]).resolve()
    if cwd != claimed and not cwd.is_relative_to(claimed):
        candidate = job.get("executionCandidate") or {}
        if (candidate.get("claimWorktree") != str(claimed) or candidate.get("worktree") != str(cwd)
            or not candidate.get("commit") or repository(cwd) != repository(claimed)):
            return None, [{"code": "execution_worktree_unbound", "taskId": task, "cwd": str(cwd), "claimWorktree": str(claimed)}]
        try:
            head = subprocess.check_output(["git", "-C", str(cwd), "rev-parse", "HEAD"], text=True, timeout=10).strip()
            if head != candidate["commit"]:
                return None, [{"code": "execution_candidate_changed", "taskId": task}]
        except (OSError, subprocess.SubprocessError):
            return None, [{"code": "execution_candidate_unreadable", "taskId": task}]
    if node.get("status") in {"done", "archived", "deprecated"}:
        return None, [{"code": "task_already_closed", "taskId": task}]
    plan = node.get("delivery_plan") or {}
    if node.get("status") == "blocked" or plan.get("blocker"):
        return None, [{"code": "handoff_blocked", "taskId": task}]
    if plan and (epoch is not None or job.get("legacyTransfer")):
        from task_forest_plan import binding as plan_owner
        if plan.get("owner") != plan_owner(claim):
            return None, [{"code": "plan_adoption_required", "taskId": task}]
    if job.get("commandDigest") and completion.command_digest(job) != job["commandDigest"]:
        return None, [{"code": "command_digest_changed", "taskId": task}]
    if job.get("completionIntent"):
        try:
            completion.validate_intent(job, policy, nodes=nodes, require_claim=True)
        except (OSError, ValueError, KeyError, TypeError, sqlite3.Error, subprocess.SubprocessError) as error:
            return None, [{"code": "completion_intent_invalid", "taskId": task, "detail": str(error)}]
    owner = {"taskId": task, "sessionId": session, "claimWorktree": job.get("claimWorktree") or claim["worktree"],
             "executionSessionId": session, "executionClaimEpoch": epoch}
    design = node.get("delivery_design")
    if design and any(check["argv"] == job["argv"] for check in design["checks"]):
        from task_forest_plan import binding as plan_owner, delivery_candidate, matches_candidate
        # Unversioned claims must still be the same acquisition, not just a
        # second claim by a recycled session id. Transfers retain their own fence.
        if epoch is None and claim.get("claimed_at") and not job.get("recipientSessionId"):
            identity = plan_owner(claim)
            if not job.get("commandDigest"):
                owner["deliveryClaim"] = identity
            elif job.get("deliveryClaim") and job["deliveryClaim"] != identity:
                return None, [{"code": "claim_acquisition_changed", "taskId": task}]
        try:
            if job.get("commandDigest"):
                sha = job.get("deliveryCandidate")
                if not sha or not matches_candidate(cwd, sha):
                    return None, [{"code": "delivery_candidate_changed", "taskId": task}]
            else:
                from task_forest_delivery import inputs
                from task_forest_workflow import sha256
                sha = delivery_candidate(cwd)
                if not sha or (cwd != claimed and sha.startswith("index:")):
                    return None, [{"code": "delivery_candidate_unreadable", "taskId": task}]
                bound = {Path(item["path"]) for item in job["bindings"]}
                extra = [{"path": str(path), "sha256": sha256(path)} for path in inputs(cwd, design, sha)
                         if path not in bound]
                owner["bindings"] = [*job["bindings"], *extra]
            owner["deliveryCandidate"] = sha
        except (OSError, ValueError, subprocess.SubprocessError):
            return None, [{"code": "delivery_candidate_unreadable", "taskId": task}]
    return owner, []


def controls(job, policy, run_dir):
    """Preserve frozen argv; normalize an existing TF wrapper only for this launch."""
    argv = list(job["argv"] or [])
    memory = job["resources"]["memoryMiB"]
    disk_floor = 1024
    runner = Path(policy["resourceScript"]).resolve()
    embedded = next((i for i, value in enumerate(argv) if Path(value).name == "task_forest_resources.py"), None)
    if embedded is not None:
        if Path(argv[embedded]).resolve() != runner or "run" not in argv[embedded + 1:] or "--" not in argv:
            raise ValueError("unsupported embedded Task Forest resource runner")
        separator = argv.index("--", embedded)
        flags = argv[embedded + 1:separator]
        def flag(name, default=None):
            return flags[flags.index(name) + 1] if name in flags else default
        memory = int(flag("--memory-mib", memory))
        disk_floor = int(flag("--min-free-disk-mib", 1024))
        if flag("--session-id") != job["threadId"] or flag("--task-id") != job.get("taskId"):
            raise ValueError("embedded runner ownership does not match the queue job")
        if Path(flag("--worktree", "")).resolve() != Path(job["cwd"]).resolve():
            raise ValueError("embedded runner worktree does not match the queue job")
        argv = argv[separator + 1:]
    if memory <= 0 or memory > job["resources"]["memoryMiB"] or not argv:
        raise ValueError("runner memory must be positive and fit the queue reservation")
    receipt = Path(run_dir) / "resource-receipt.json"
    executor = job.get("executionSessionId") or job["threadId"]
    command = [sys.executable, "-X", "utf8", "-B", str(runner), "--db", policy["resourceDb"],
               "run", "--session-id", executor, "--worktree", job["cwd"],
               "--memory-mib", str(memory), "--min-free-disk-mib", str(disk_floor),
               "--scratch-root", policy["scratchRoot"], "--receipt-file", str(receipt), "--wait-for-tree"]
    if job.get("taskId"):
        command += ["--task-id", job["taskId"]]
    command += ["--", *argv]
    return {"sessionId": executor, "taskId": job.get("taskId"), "memoryMiB": memory,
            "minFreeDiskMiB": disk_floor,
            "command": argv, "receiptPath": str(receipt), "resourceDb": policy["resourceDb"],
            "launchArgv": command, "runner": str(runner)}


def snapshot(policy):
    nodes = forest_snapshot(policy)
    # Read reservations without recovery side effects; the runner owns recovery.
    path = Path(policy["resourceDb"])
    facts = {"reservedMiB": 0, "residualMiB": 0}
    if path.exists():
        api = runner_api(policy)
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=5)) as conn:
            facts = queue_policy.reservations(conn, api)
    return {"nodes": nodes, **facts}


def delivery_conflicts(job, active, nodes):
    """Serialize overlapping delivery paths under the queue's existing admission lock."""
    def outputs(item):
        design = nodes.get(inferred_task(item, nodes), {}).get("delivery_design") or {}
        return {PureWindowsPath(name.casefold()) for name in design.get("outputs", [])}

    requested = outputs(job)
    if not requested:
        return []
    conflicts = []
    for other in active:
        held = outputs(other)
        common = {path.as_posix() for path in requested
                  if any(path.is_relative_to(h) or h.is_relative_to(path) for h in held)}
        if common and inferred_task(other, nodes) != inferred_task(job, nodes):
            conflicts.append({"code": "delivery_conflict", "taskId": inferred_task(other, nodes),
                              "jobId": other["id"], "outputs": sorted(common)})
    return conflicts


def admission(job, policy, facts, memory):
    owner, errors = binding(job, policy, facts["nodes"])
    candidate = dict(job)
    if not errors:
        candidate.update(owner)
        try:
            control = controls(candidate, policy, Path(policy["state"]) / "runs" / job["id"])
        except (ValueError, OSError, IndexError, KeyError) as error:
            return [{"code": "resource_wrapper_invalid", "detail": str(error)}]
        available = int(memory["freeBytes"] // (1024 ** 2))
        total = int(memory.get("totalBytes") or memory["freeBytes"]) // (1024 ** 2)
        commit_free_raw = memory.get("commitFreeBytes")
        commit_free = int(commit_free_raw // (1024 ** 2)) if commit_free_raw is not None else None
        budget = queue_policy.remaining(total, available, facts, commit_free=commit_free)
        if control["memoryMiB"] > budget:
            errors.append({"code": "task_forest_memory", "availableMiB": budget, "requiredMiB": control["memoryMiB"],
                           "reservedMiB": facts["reservedMiB"], "residualMiB": facts.get("residualMiB")})
    return errors


def receipt_result(job, receipt, digest):
    path = job["resourceControl"]["receiptPath"]
    try:
        receipt["resourceReceiptSha256"] = digest(path)
        result = verify_resource_receipt(receipt, job)
    except (OSError, ValueError, KeyError, TypeError, sqlite3.Error) as error:
        result = {"verified": False, "reason": str(error)}
    receipt["resourceControl"] = result
    return result

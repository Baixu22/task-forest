"""Source-bound completion intents for the existing queue and Task Forest runner."""
from contextlib import closing
import ctypes
import hashlib
import importlib.util
import json
import os
import re
from pathlib import Path
import sqlite3
import subprocess
import sys
from datetime import datetime, timezone

SOURCE_KEYS = ("proposal_id", "session_id", "worktree", "driven_by", "changes", "base_graph_hash",
               "base_scope_version", "base_scope_hashes", "base_changes_hash")
COMPLETION_FIELDS = {"status", "progress", "progress_source", "confidence", "summary", "evidence",
                     "remaining_minutes_min", "remaining_minutes_max"}
POLICY_KEYS = ("workspace", "state", "forestScript", "resourceScript", "resourceDb", "scratchRoot", "enabledAt")
COMPLETION_NARRATIVE_FIELDS = {"next_action", "narrative_updated_at", "updated_at"}


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def load_script(path, prefix):
    path = Path(path).resolve()
    if str(path.parent) not in sys.path:
        sys.path.insert(0, str(path.parent))
    name = prefix + hashlib.sha256(str(path).encode()).hexdigest()[:12]
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def file_identity(path):
    value = Path(path).stat()
    return {"device": str(value.st_dev), "inode": str(value.st_ino)}


def command_digest(job):
    value = {key: job[key] for key in ("argv", "cwd", "bindings")}
    if job.get("deliveryCandidate"):
        value["deliveryCandidate"] = job["deliveryCandidate"]
    if job.get("completionIntent"):
        value["completionIntent"] = job["completionIntent"]
    if job.get("batchId"):
        value.update(batchId=job["batchId"], batchCandidate=job["batchCandidate"])
    return hashlib.sha256(json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode()).hexdigest()


def completion_fields_match(node, change):
    """Allow post-close narrative refreshes while preserving completion evidence."""
    fields = dict(change.get("fields") or {})
    for key, value in fields.items():
        if node.get(key) != value:
            return False
    return True


def has_audited_narrative_refresh(store, task_id, applied_at):
    """Accept only recorded next-action/timestamp edits after a completed close."""
    if not applied_at or not store.events_path.exists():
        return False
    try:
        close_at = datetime.fromisoformat(applied_at.replace("Z", "+00:00"))
        found = False
        with store.events_path.open("r", encoding="utf-8") as stream:
            for line in stream:
                if not line.strip():
                    continue
                event = json.loads(line)
                at = datetime.fromisoformat(str(event.get("created_at", "")).replace("Z", "+00:00"))
                if at <= close_at:
                    continue
                for change in event.get("changes") or []:
                    if str(change.get("node_id") or change.get("id") or "") != task_id:
                        continue
                    fields = change.get("fields") or {}
                    if (change.get("action") != "update_node" or not fields
                        or set(fields) - COMPLETION_NARRATIVE_FIELDS):
                        return False
                    found = True
        return found
    except (OSError, ValueError, TypeError, json.JSONDecodeError):
        return False


def apply_argv(policy, proposal_id, session, worktree, owner, epoch=None):
    argv = [sys.executable, "-X", "utf8", "-B", str(Path(policy["forestScript"]).resolve()),
            "proposal-apply", proposal_id, "--workspace", policy["workspace"], "--yes",
            "--session-id", session, "--worktree", worktree, "--actor", owner]
    if epoch is not None:
        argv += ["--claim-epoch", str(epoch)]
    return argv


def prepare_intent(policy, job, proposal_id, input_path):
    forest = load_script(policy["forestScript"], "completion_forest_")
    workspace = Path(policy["workspace"]).resolve()
    store = forest.Store(workspace, forest.state_root(workspace, None))
    _, proposal = forest.load_proposal(store, proposal_id)
    if proposal.get("status") != "proposed":
        raise ValueError("completion proposal must be an unapplied saved intent")
    input_path = Path(input_path).resolve()
    input_path.parent.mkdir(parents=True, exist_ok=True)
    with input_path.open("x", encoding="utf-8", newline="\n") as stream:
        json.dump(proposal, stream, ensure_ascii=False, indent=2)
        stream.write("\n")
    head = subprocess.check_output(["git", "-C", job["cwd"], "rev-parse", "HEAD"], text=True, timeout=10).strip()
    intent = {"schemaVersion": 1, "proposalId": proposal_id, "taskId": job["taskId"],
              "inputPath": str(input_path), "inputSha256": sha(input_path), "candidateCommit": head,
              "claimEpoch": job.get("claimEpoch"), "policy": {key: policy.get(key) for key in POLICY_KEYS},
              "resourceDbIdentity": file_identity(policy["resourceDb"])}
    job["completionIntent"] = intent
    job["argv"] = apply_argv(policy, proposal_id, job["threadId"], job.get("claimWorktree") or job["cwd"],
                             job["owner"], intent["claimEpoch"])
    runtime = [policy["forestScript"], policy["resourceScript"]]
    runtime += [str(Path(policy["forestScript"]).with_name(name)) for name in
                ("task_forest_workflow.py", "task_forest_completion.py", "task_forest_delivery.py",
                 "task_forest_plan.py")]
    if intent["claimEpoch"] is not None:
        runtime.append(str(Path(policy["forestScript"]).with_name("claim_continuity.py")))
    job["bindings"] = [*job.get("bindings", []), str(input_path), *runtime]
    validate_intent(job, policy, require_claim=True)
    return job


def validate_intent(job, policy, actual_proposal=None, nodes=None, require_claim=False):
    intent = job.get("completionIntent")
    keys = {"schemaVersion", "proposalId", "taskId", "inputPath", "inputSha256", "candidateCommit",
            "claimEpoch", "policy", "resourceDbIdentity"}
    if not isinstance(intent, dict) or set(intent) != keys or intent["schemaVersion"] != 1:
        raise ValueError("invalid completion intent")
    if intent["taskId"] != job.get("taskId") or not job.get("threadId") or not intent["candidateCommit"]:
        raise ValueError("completion intent must bind the actual task and session")
    expected = apply_argv(policy, intent["proposalId"], job["threadId"],
                          job.get("claimWorktree") or job["cwd"], job["owner"], intent["claimEpoch"])
    if job["argv"] != expected or not job["resources"]["heavy"] or job["resources"]["memoryMiB"] <= 0:
        raise ValueError("completion intent accepts only the bounded official proposal-apply entrypoint")
    if intent["policy"] != {key: policy.get(key) for key in POLICY_KEYS}:
        raise ValueError("completion registry or resource policy changed")
    if intent["resourceDbIdentity"] != file_identity(policy["resourceDb"]):
        raise ValueError("completion resource database identity changed")
    if sha(intent["inputPath"]) != intent["inputSha256"]:
        raise ValueError("completion input snapshot changed")
    snapshot = json.loads(Path(intent["inputPath"]).read_text(encoding="utf-8-sig"))
    changes = snapshot.get("changes")
    if (snapshot.get("proposal_id") != intent["proposalId"] or snapshot.get("session_id") != job["threadId"]
        or snapshot.get("driven_by") != "agent"
        or Path(snapshot.get("worktree", "")).resolve() != Path(job.get("claimWorktree") or job["cwd"]).resolve()
        or not isinstance(changes, list) or len(changes) != 1):
        raise ValueError("completion snapshot must bind one actual owner and target")
    change = changes[0]
    fields = change.get("fields") or {}
    if (change.get("action") != "update_node" or change.get("id") != job["taskId"]
        or fields.get("status") != "done" or set(fields) - COMPLETION_FIELDS
        or fields.get("progress", 100) != 100):
        raise ValueError("completion snapshot permits only one task's completion fields")
    forest = load_script(policy["forestScript"], "completion_forest_")
    if (snapshot.get("base_scope_version") != 1 or not snapshot.get("base_graph_hash")
        or snapshot.get("base_changes_hash") != forest.json_hash(changes)):
        raise ValueError("completion proposal lacks a valid frozen scope")
    if actual_proposal is None:
        workspace = Path(policy["workspace"]).resolve()
        store = forest.Store(workspace, forest.state_root(workspace, None))
        _, actual_proposal = forest.load_proposal(store, intent["proposalId"])
    if any(actual_proposal.get(key) != snapshot.get(key) for key in SOURCE_KEYS):
        raise ValueError("actual completion proposal differs from its frozen input")
    if require_claim:
        if actual_proposal.get("status") != "proposed":
            raise ValueError("completion intent is already consumed")
        if nodes is None:
            workspace = Path(policy["workspace"]).resolve()
            store = forest.Store(workspace, forest.state_root(workspace, None))
            _, nodes, _ = store.load_readonly(allow_repair=False)
        node = nodes.get(job["taskId"], {})
        claim = node.get("claim") or {}
        if (node.get("status") in {"done", "archived", "deprecated"} or claim.get("session_id") != job["threadId"]
            or Path(claim.get("worktree", "")).resolve() != Path(job.get("claimWorktree") or job["cwd"]).resolve()
            or claim.get("epoch") != intent["claimEpoch"]):
            raise ValueError("completion claim identity changed")
        expires = datetime.fromisoformat(claim.get("lease_expires_at", "").replace("Z", "+00:00"))
        if expires <= datetime.now(timezone.utc):
            raise ValueError("completion claim expired")
        head = subprocess.check_output(["git", "-C", job["cwd"], "rev-parse", "HEAD"], text=True, timeout=10).strip()
        if head != intent["candidateCommit"]:
            raise ValueError("completion candidate HEAD changed")
        for binding in job["bindings"]:
            if isinstance(binding, dict) and sha(binding["path"]) != binding["sha256"]:
                raise ValueError("completion source binding changed")
    return forest, snapshot, actual_proposal


def same_python_invocation(actual_pid, launched_pid):
    """Match a Windows venv redirector to its one direct interpreter child."""
    if actual_pid == launched_pid:
        return True
    if os.name != "nt":
        return False
    import psutil
    try:
        launcher = Path(sys.executable).resolve()
        interpreter = Path(sys._base_executable).resolve()
        if launcher == interpreter:
            return False
        actual, launched = psutil.Process(actual_pid), psutil.Process(launched_pid)
        return (actual.ppid() == launched.pid
                and Path(launched.exe()).resolve() == launcher
                and Path(actual.exe()).resolve() == interpreter
                and len(actual.cmdline()) > 1
                and actual.cmdline()[1:] == launched.cmdline()[1:]
                and actual.create_time() >= launched.create_time())
    except (psutil.Error, OSError):
        return False


def authorize_completion(route, task, session, proposal, nodes):
    """Only the actual admitted resource child may exclude its own control job."""
    state, job_id, token = (os.environ.get(name) for name in
                           ("RESOURCE_QUEUE_STATE", "RESOURCE_QUEUE_JOB_ID", "RESOURCE_QUEUE_LEASE_TOKEN"))
    if not state or not job_id or not token or proposal is None:
        return None
    if Path(state).resolve() != Path(route["state"]).resolve():
        return None
    with closing(sqlite3.connect(Path(state).resolve().joinpath("queue.sqlite3").as_uri() + "?mode=ro", uri=True)) as db:
        record = db.execute("SELECT data FROM jobs WHERE id=?", (job_id,)).fetchone()
        policy = json.loads(db.execute("SELECT data FROM meta WHERE key='workflow'").fetchone()[0])
    if not record:
        raise ValueError("completion queue job is missing")
    job = json.loads(record[0])
    if not job.get("completionIntent"):
        return None
    if (job["status"] != "running" or job.get("leaseToken") != token
        or job.get("taskId") != task or job.get("threadId") != session
        or job.get("commandDigest") != command_digest(job)):
        raise ValueError("completion execution identity is invalid")
    import psutil
    supervisor, root = job.get("supervisor") or {}, job.get("root") or {}
    try:
        for identity in (supervisor, root):
            if abs(psutil.Process(identity["pid"]).create_time() - identity["createdAt"]) >= 0.001:
                raise ValueError("completion supervisor or root identity changed")
    except (psutil.Error, KeyError, TypeError) as error:
        raise ValueError("completion process identity is unverifiable") from error
    forest, snapshot, _ = validate_intent(job, policy, proposal, nodes, require_claim=True)
    control = job.get("resourceControl") or {}
    if (control.get("sessionId") != session or control.get("taskId") != task
        or Path(control.get("resourceDb", "")).resolve() != Path(policy["resourceDb"]).resolve()
        or control.get("command") != job["argv"]):
        raise ValueError("completion resource control differs from the job")
    with closing(sqlite3.connect(Path(policy["resourceDb"]).resolve().as_uri() + "?mode=ro", uri=True)) as db:
        db.row_factory = sqlite3.Row
        rows = [dict(row) for row in db.execute(
            "SELECT * FROM runs WHERE status='running' AND session_id=? AND task_id=?",
            (session, task))
            if same_python_invocation(os.getpid(), row["child_pid"])
            and same_python_invocation(row["controller_pid"], root["pid"])]
    if len(rows) != 1:
        raise ValueError("completion caller is not the unique running resource child")
    row = rows[0]
    resources = load_script(policy["resourceScript"], "completion_resources_")
    if (row["requested_memory_mib"] != control["memoryMiB"]
        or Path(row["worktree"]).resolve() != Path(job["cwd"]).resolve()
        or not resources.same_process_alive(row["controller_pid"], row["controller_created"])
        or not resources.same_process_alive(row["child_pid"], row["child_created"])):
        raise ValueError("completion resource process identity changed")
    handle = resources.open_job(row["job_name"], resources.JOB_OBJECT_QUERY)
    if not handle:
        raise ValueError("completion memory Job Object is missing")
    try:
        if os.getpid() not in resources.job_pids(handle):
            raise ValueError("completion caller is outside the admitted Job Object")
        limits = resources.EXTENDED_LIMIT_INFORMATION()
        returned = resources.wintypes.DWORD()
        api = resources.kernel32()
        if not api.QueryInformationJobObject(handle, resources.JOB_OBJECT_EXTENDED_LIMIT_INFORMATION,
                ctypes.byref(limits), ctypes.sizeof(limits), ctypes.byref(returned)):
            raise ctypes.WinError(ctypes.get_last_error())
        expected_flags = resources.JOB_OBJECT_LIMIT_PROCESS_MEMORY | resources.JOB_OBJECT_LIMIT_JOB_MEMORY
        if (limits.BasicLimitInformation.LimitFlags & expected_flags != expected_flags
            or limits.JobMemoryLimit != control["memoryMiB"] * 1024 ** 2
            or limits.ProcessMemoryLimit != control["memoryMiB"] * 1024 ** 2):
            raise ValueError("completion memory limits differ from the admitted budget")
    finally:
        resources.close_handle(handle)
    return {"driven_by": "agent", "actor": job["owner"], "jobId": job_id, "sessionId": session, "taskId": task,
            "runId": row["run_id"], "childPid": row["child_pid"], "childCreated": row["child_created"],
            "controllerPid": row["controller_pid"], "controllerCreated": row["controller_created"],
            "jobName": row["job_name"], "memoryMiB": row["requested_memory_mib"],
            "inputSha256": job["completionIntent"]["inputSha256"],
            "candidateCommit": job["completionIntent"]["candidateCommit"],
            "leaseTokenSha256": hashlib.sha256(token.encode()).hexdigest()}


def _instant(value):
    if not isinstance(value, str):
        raise ValueError("missing proposal timestamp")
    stamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if stamp.utcoffset() is None:
        raise ValueError("missing proposal timezone")
    return stamp.timestamp()


def _applied_update(forest, store, name, task, digest):
    """Read a single canonical proposal, never a caller-supplied filesystem path."""
    if not isinstance(name, str) or not re.fullmatch(r"[a-zA-Z0-9_-][a-zA-Z0-9_.-]{0,159}", name):
        raise ValueError("invalid history proposal id")
    path = store.proposals_dir / (name + ".json")
    if path.resolve() != path or not path.is_file():
        raise ValueError("missing canonical history proposal")
    raw = path.read_bytes()
    if hashlib.sha256(raw).hexdigest() != digest:
        raise ValueError("history proposal changed")
    value = json.loads(raw)
    changes = value["changes"]
    scope = "node:" + task
    if (Path(value["base_summary"]["workspace_path"]) != store.workspace
        or value["proposal_id"] != name or value["status"] != "applied" or value["driven_by"] != "agent"
        or not isinstance(value["session_id"], str) or not value["session_id"].strip()
        or not Path(value["worktree"]).is_absolute() or value["base_scope_version"] != 1
        or not re.fullmatch("[0-9a-f]{64}", value["base_graph_hash"])
        or not re.fullmatch("[0-9a-f]{64}", value["base_scope_hashes"][scope])
        or not isinstance(changes, list) or len(changes) != 1 or value["base_changes_hash"] != forest.json_hash(changes)
        or changes[0]["action"] != "update_node" or changes[0]["id"] != task
        or not isinstance(changes[0]["fields"], dict) or _instant(value["created_at"]) > _instant(value["applied_at"])):
        raise ValueError("invalid applied history proposal")
    return value, changes[0]["fields"]


def _history_link(forest, store, node, job, proposal, receipt):
    """Require a committed, hash-pinned link and the actual subsequent reopen, not a mutable status."""
    task = job["taskId"]
    ref = node["historical_completions"][job["id"]]
    keys = {"linkProposalId", "linkSessionId", "linkWorktree", "linkSha256",
            "completionSha256", "reopenProposalId", "reopenSha256"}
    if not isinstance(ref, dict) or set(ref) != keys or node["id"] != task:
        raise ValueError("invalid completion history reference")
    original, _ = _applied_update(forest, store, proposal["proposal_id"], task, ref["completionSha256"])
    reopen, fields = _applied_update(forest, store, ref["reopenProposalId"], task, ref["reopenSha256"])
    # The committed graph pins the applied file in a later update: the link
    # cannot contain its own digest, or know its final applied_at in advance.
    link, linked = _applied_update(forest, store, ref["linkProposalId"], task, ref["linkSha256"])
    unsealed = {key: value for key, value in ref.items() if key != "linkSha256"}
    if (original != proposal or set(linked) != {"historical_completions"}
        or linked["historical_completions"][job["id"]] != unsealed
        or link["session_id"] != ref["linkSessionId"] or link["worktree"] != ref["linkWorktree"]
        or _instant(link["applied_at"]) > datetime.now(timezone.utc).timestamp()
        or "completion_execution" in reopen or "completion_execution" in link
        or "historical_completions" in fields
        or fields.get("status") not in {"ready", "in_progress", "review_needed", "blocked"}
        or not isinstance(fields.get("evidence"), list)
        or not (_instant(node["created_at"]) <= _instant(original["created_at"])
                <= job["startedAt"] <= _instant(original["applied_at"]) <= receipt["endedAt"]
                < _instant(reopen["created_at"]) <= _instant(reopen["applied_at"])
                < _instant(link["created_at"]) <= _instant(link["applied_at"]) <= _instant(node["updated_at"]))):
        raise ValueError("history does not follow the completed execution")
    # Do not resolve arbitrary evidence strings (including network paths) during readback.
    evidence = {Path(item) for item in fields["evidence"] if isinstance(item, str)}
    if not {Path(job["receiptPath"]), Path(job["resourceControl"]["receiptPath"])} <= evidence:
        raise ValueError("reopen does not cite the receipt pair")
    return reopen, link


def _historical_outcome(forest, store, node, job, proposal, receipt, outcome):
    """Projection only, after the workflow verified attempts, receipt and resource reclamation."""
    proof = proposal["completion_execution"]
    policy = job["completionIntent"]["policy"]
    control = job["resourceControl"]
    if (job["status"] != "completed" or job["managed"] is not True or job["driven_by"] != "agent"
        or job["commandDigest"] != command_digest(job) or job["argv"] != control["command"]
        or Path(control["resourceDb"]).resolve() != Path(policy["resourceDb"]).resolve()
        or job["threadId"] != proof["sessionId"] or job["taskId"] != proof["taskId"]
        or job["sessionId"] != proof["sessionId"] or control["sessionId"] != proof["sessionId"]
        or control["taskId"] != proof["taskId"] or control["memoryMiB"] != proof["memoryMiB"]
        or job.get("executionSessionId", job["threadId"]) != proof["sessionId"]
        or job.get("claimEpoch") != job["completionIntent"]["claimEpoch"]
        or not proof["jobName"] or not proof["controllerCreated"] or not proof["childCreated"]
        or not proof["controllerPid"] or not proof["childPid"]
        or job["owner"] != proof["actor"] or proof["driven_by"] != "agent"
        or not re.fullmatch("[0-9a-f]{64}", proof["nodeAfterSha256"])
        or receipt["root"] != job["root"] or job["root"]["pid"] != proof["controllerPid"]
        or job["resources"]["memoryMiB"] != proof["memoryMiB"]
        or receipt["leaseToken"] != job["leaseToken"] or receipt["bindingErrors"] != []
        or receipt["startedAt"] != job["startedAt"] or receipt["endedAt"] != job["endedAt"]
        or Path(receipt["resourceControl"]["path"]) != Path(control["receiptPath"])
        or receipt["resourceControl"]["memoryMiB"] != proof["memoryMiB"]
        or receipt["resourceControl"]["verified"] is not True or receipt["resourceControl"]["runId"] != proof["runId"]
        or receipt["resourceControl"]["exitCode"] != 0 or receipt["resourceControl"]["status"] not in {"released", "reconciled"}):
        raise ValueError("historical execution identity mismatch")
    if "completionOutcome" in receipt:
        # The independently hashed attempt is LF; atomic_json may write CRLF on Windows.
        if (receipt["completionOutcome"] != outcome or not job.get("attemptReceipts")
            or receipt.get("attemptKind") != "execution"
            or json.loads(Path(job["attemptReceipts"][-1]["path"]).read_bytes()) != receipt):
            raise ValueError("recorded completion outcome mismatch")
    elif ("attemptReceipts" in job or "prelaunchAttempts" in job
          or "attemptNumber" in receipt or "attemptKind" in receipt):
        raise ValueError("missing recorded completion outcome")
    reopen, link = _history_link(forest, store, node, job, proposal, receipt)
    # Older managed receipts do not embed completionOutcome. Verify the original
    # admitted controller and child against the same resource DB in either format.
    with closing(sqlite3.connect(Path(policy["resourceDb"]).resolve().as_uri() + "?mode=ro", uri=True)) as db:
        row = db.execute("SELECT controller_pid, controller_created, child_pid, child_created, job_name, "
                         "requested_memory_mib, session_id, task_id, status, worktree FROM runs WHERE run_id=?",
                         (proof["runId"],)).fetchone()
    expected = tuple(proof[key] for key in ("controllerPid", "controllerCreated", "childPid", "childCreated",
                                          "jobName", "memoryMiB", "sessionId", "taskId"))
    if (not row or row[:8] != expected or row[8] != receipt["resourceControl"]["status"]
        or Path(row[9]).resolve() != Path(job["cwd"]).resolve()):
        raise ValueError("historical resource execution mismatch")
    return dict(outcome, historicalOnly=True, graphConsistent=False, reopenProposalId=reopen["proposal_id"],
                reopenedAt=reopen["applied_at"], linkProposalId=link["proposal_id"])


def verify_outcome(job, policy, *, historical_receipt=None):
    """Read a consistent committed generation without repairing or replaying."""
    try:
        forest, snapshot, proposal = validate_intent(job, policy)
        workspace = Path(policy["workspace"]).resolve()
        store = forest.Store(workspace, forest.state_root(workspace, None))
        _, nodes, edges = store.load_readonly(attempts=1, delay=0, allow_repair=False)
        proof = proposal.get("completion_execution") or {}
        node = nodes.get(job["taskId"], {})
        resource_path = Path(job["resourceControl"]["receiptPath"])
        resource = json.loads(resource_path.read_text(encoding="utf-8-sig")) if resource_path.exists() else {}
        if (proposal.get("status") != "applied" or proof.get("jobId") != job["id"]
            or proof.get("runId") != resource.get("run_id")
            or proof.get("inputSha256") != job["completionIntent"]["inputSha256"]
            or proof.get("candidateCommit") != job["completionIntent"]["candidateCommit"]
            or proof.get("leaseTokenSha256") != hashlib.sha256(job["leaseToken"].encode()).hexdigest()):
            raise ValueError("completion execution proof mismatch")
        outcome = {"verified": True, "driven_by": "agent", "actor": job["owner"],
                   "proposalId": proposal["proposal_id"], "appliedAt": proposal.get("applied_at"),
                   "nodeAfterSha256": proof["nodeAfterSha256"], "graphConsistent": True,
                   "executionJobId": proof["jobId"], "resourceRunId": proof["runId"]}
        if job["id"] in (node.get("historical_completions") or {}):
            if historical_receipt is None:
                raise ValueError("a historical outcome cannot authorize current completion")
            return _historical_outcome(forest, store, node, job, proposal, historical_receipt, outcome)
        completion_change = next((change for change in proposal.get("changes", [])
                                  if change.get("action") == "update_node"
                                  and change.get("id") == job["taskId"]), None)
        node_identity_ok = (proof.get("nodeAfterSha256") == forest.json_hash(node)
            or (completion_change is not None and completion_fields_match(node, completion_change)
                and has_audited_narrative_refresh(store, job["taskId"], proposal.get("applied_at"))))
        if node.get("status") == "done" and node.get("claim") is None and node_identity_ok:
            return outcome
        raise ValueError("current completion not verified")
    except (OSError, ValueError, KeyError, TypeError, AttributeError, IndexError, OverflowError, sqlite3.Error) as error:
        return {"verified": False, "driven_by": "agent", "actor": job.get("owner"), "reason": "completion_outcome_unverified", "detail": str(error)}

"""Task Forest claim epochs and replayable queue ownership transfers."""

from contextlib import closing, contextmanager
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import re
import sqlite3
import subprocess
import sys
import time


def encode(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


@contextmanager
def writer(state):
    with closing(sqlite3.connect(Path(state) / "queue.sqlite3", timeout=15)) as db, db:
        db.execute("BEGIN IMMEDIATE")
        db.execute("""CREATE TABLE IF NOT EXISTS claim_transfers (
            id TEXT PRIMARY KEY, task TEXT NOT NULL, pending INTEGER NOT NULL, data TEXT NOT NULL)""")
        db.execute("""CREATE UNIQUE INDEX IF NOT EXISTS one_pending_claim_transfer
            ON claim_transfers(task) WHERE pending=1""")
        db.execute("""CREATE TABLE IF NOT EXISTS claim_checkpoints (task TEXT PRIMARY KEY, data TEXT NOT NULL)""")
        yield db


def transfers_exist(db):
    return db.execute("SELECT 1 FROM sqlite_master WHERE name='claim_transfers'").fetchone()


def pending(db, task=None):
    if not transfers_exist(db):
        return []
    query = "SELECT data FROM claim_transfers WHERE pending=1"
    rows = db.execute(query if task is None else query + " AND task=?", () if task is None else (task,))
    return [json.loads(row[0]) for row in rows]


def route_for(workspace):
    from task_forest_workflow import route_for as lookup
    return lookup(workspace)


@contextmanager
def claim_write(workspace, args):
    route = route_for(workspace)
    if route:
        with writer(route["state"]) as db:
            yield db
    else:
        yield


def require_epoch(workspace, node, epoch, session, worktree, *, acquiring=False):
    """Called with the Forest write lock for mutations, including proposal application."""
    route = route_for(workspace)
    version = node.get("claim_epoch")
    if version is None and epoch is None:
        if route:
            from task_forest_workflow import connection
            with closing(connection(route["state"])) as db:
                if acquiring and active_jobs(db, node["id"]) and not (
                        node.get("claim") and claim_is_live(node["claim"])):
                    raise ValueError("queued jobs require an atomic handoff, retry claim")
                if pending(db, node["id"]):
                    raise ValueError("claim transfer requires reconciliation for " + node["id"])
        return
    if not route or type(epoch) is not int or epoch != (version or 0):
        raise ValueError("missing or stale claim epoch for " + node["id"])
    from task_forest_workflow import connection
    with closing(connection(route["state"])) as db:
        if pending(db, node["id"]):
            raise ValueError("claim transfer requires reconciliation for " + node["id"])
        if version is None and acquiring and active_jobs(db, node["id"]):
            raise ValueError("queued jobs require an atomic handoff, retry claim")
    claim = node.get("claim") or {}
    if not claim and acquiring:
        return
    if (claim.get("session_id"), claim.get("worktree")) != (session, str(worktree)):
        raise ValueError("claim owner changed for " + node["id"])
    if version is not None and claim.get("epoch") != version:
        raise ValueError("inconsistent claim epoch for " + node["id"])
    if claim and not claim_is_live(claim):
        raise ValueError("claim expired; use reassign with the current epoch")


def can_reclaim_blocked(workspace, node, worktree):
    from task_forest_workflow import repository
    return (node.get("status") == "blocked" and bool(node.get("claim_epoch"))
            and node.get("claim") is None and bool((node.get("delivery_plan") or {}).get("blocker"))
            and repository(worktree) == repository(workspace))


def protect_claim_fields(fields):
    if "claim" in fields or "claim_epoch" in fields:
        raise ValueError("use Task Forest claim commands to change ownership")


def require_linked_task_epochs(workspace, nodes, args, endpoints):
    """Check every existing versioned endpoint before changing a relationship."""
    for task_id in dict.fromkeys(endpoints):
        node = nodes.get(task_id)
        if node and node.get("claim_epoch") is not None:
            worktree = Path(args.worktree).expanduser().resolve() if args.worktree else None
            require_epoch(workspace, node, args.claim_epoch, args.session_id, worktree)


def has_unsettled(db, task):
    return db is not None and (pending(db, task) or active_jobs(db, task))


def require_settled(workspace, node):
    route = route_for(workspace)
    if route:
        from task_forest_workflow import connection
        with closing(connection(route["state"])) as db:
            if has_unsettled(db, node["id"]):
                raise ValueError("settle jobs or reassign the claim before release")
    if node.get("claim_epoch") is not None:
        node["claim_epoch"] += 1


def set_claim_epoch(node, claim, expected, previous):
    if expected is not None:
        epoch = expected if previous and previous.get("epoch") == expected else expected + 1
        node["claim_epoch"] = claim["epoch"] = epoch


def identity(claim):
    return [claim.get("session_id"), claim.get("worktree"), claim.get("epoch")]


def claim_is_live(claim):
    expires = datetime.fromisoformat(claim["lease_expires_at"].replace("Z", "+00:00"))
    return expires > datetime.now(timezone.utc)


def checkpoints(db):
    if not db.execute("SELECT 1 FROM sqlite_master WHERE name='claim_checkpoints'").fetchone():
        return []
    records = [json.loads(row[0]) for row in db.execute("SELECT data FROM claim_checkpoints")]
    for record in records:
        record.setdefault("revision", 0 if record.get("automatic") else 1)
    return records


def active_jobs(db, task):
    return [json.loads(row[0]) for row in db.execute(
        """SELECT data FROM jobs WHERE json_extract(data,'$.taskId')=?
           AND status IN ('queued','reserved','starting','launching','running','attention') ORDER BY id""", (task,))]


def validate_legacy_job(job, session, tree, candidates=None):
    """Accept only frozen, never-attempted requests submitted for this checkout."""
    from task_forest_completion import command_digest
    from task_forest_plan import matches_candidate
    from task_forest_workflow import repository, sha256
    if (job.get("status") != "queued" or not session or job.get("threadId") != session
            or job.get("sessionId") != session or job.get("executionSessionId", session) != session
            or job.get("owner", "").rsplit("/", 1)[-1] != session
            or any(job.get(k) is not None for k in ("claimEpoch", "executionClaimEpoch", "recipientClaimEpoch",
                    "startedAt", "endedAt", "reservedAt", "leaseToken", "receiptPath", "receiptSha256",
                    "batchId", "completionIntent", "resourceControl", "supersedes", "prelaunchDeadline", "retryAfter"))
            or any(job.get(k) for k in ("attempts", "attemptHistory", "attemptReceipts", "processes", "root", "supervisor",
                                        "prelaunchSupervisor", "prelaunchAttempts", "bindingErrors"))
            or not job.get("argv") or not job.get("bindings") or not job.get("createdAt")
            or not job.get("cwd") or not Path(job["cwd"]).is_absolute()
            or not job.get("claimWorktree") or Path(job["claimWorktree"]).resolve() != tree
            or (job.get("recipientClaimWorktree") and Path(job["recipientClaimWorktree"]).resolve() != tree)
            or command_digest(job) != job.get("commandDigest")):
        raise ValueError("unsafe legacy job: " + job["id"])
    cwd = Path(job["cwd"]).resolve()
    candidate = job.get("executionCandidate")
    if candidate is not None or cwd != tree:
        if (not isinstance(candidate, dict) or candidate.get("claimWorktree") != str(tree)
                or candidate.get("worktree") != str(cwd) or repository(cwd) != repository(tree)
                or not re.fullmatch(r"[0-9a-f]{40}", candidate.get("commit") or "")):
            raise ValueError("legacy execution worktree unbound: " + job["id"])
        key = (cwd, candidate["commit"])
        if candidates is None or key not in candidates:
            if not matches_candidate(*key):
                raise ValueError("legacy execution candidate changed: " + job["id"])
            if candidates is not None:
                candidates.add(key)
    if job.get("deliveryCandidate") and not matches_candidate(cwd, job["deliveryCandidate"]):
        raise ValueError("legacy job candidate changed: " + job["id"])
    for item in job["bindings"]:
        path = Path(item["path"])
        if not path.is_absolute() or not path.is_file() or sha256(path) != item["sha256"]:
            raise ValueError("legacy job binding changed: " + job["id"])


def legacy_sources(node, jobs, tree, branch):
    """Recover a former submitter only from the same checkout's adopted plan."""
    claim = node["claim"]
    if any(isinstance(job.get("createdAt"), bool) or not isinstance(job.get("createdAt"), (float, int)) for job in jobs):
        raise ValueError("missing legacy creation time")
    plan = node.get("delivery_plan") or {}
    history = plan.get("history", [])
    sources = {j.get("threadId") for j in jobs}
    if len(sources) != 1 or not branch or branch != claim.get("branch") or claim.get("worktree") != str(tree):
        raise ValueError("ambiguous legacy queue owner or branch")
    source = sources.pop()
    at = min(j["createdAt"] for j in jobs)
    known = [claim]
    if source != claim["session_id"] or claim.get("epoch") is not None:
        from task_forest_plan import binding
        adopted = [i for i, event in enumerate(history) if event.get("action") == "adopt"
                   and event.get("owner") == binding(claim)]
        if not adopted or plan.get("owner") != binding(claim):
            raise ValueError("legacy owner adoption missing")
        known = [event["owner"] for event in history[:adopted[-1]] if event.get("owner")]
    if not any(c.get("session_id") == source and c.get("worktree") == str(tree) and c.get("branch") == branch
               and c.get("epoch") is None and c.get("claimed_at")
               and datetime.fromisoformat(c["claimed_at"].replace("Z", "+00:00")).timestamp() <= at for c in known):
        raise ValueError("legacy submitter has no matching claim history")
    result, candidates = {}, set()
    for job in jobs:
        validate_legacy_job(job, source, tree, candidates)
        previous = job.get("recipientSessionId") or source
        if previous not in {source, claim["session_id"]}:
            raise ValueError("legacy recipient changed")
        result[job["id"]] = frozen_request(job)
    return result


def frozen_request(job):
    # Compare the original JSON values in Python. SQLite JSON extraction can round fractional timestamps.
    fixed = {k: v for k, v in job.items() if k not in {"updatedAt", "waitReasons", "bindingErrors"}}
    return hashlib.sha256(json.dumps(fixed, sort_keys=True, ensure_ascii=False).encode()).hexdigest()


def route_legacy(db, task, jobs, recipient, operation):
    rows = active_jobs(db, task)
    if {j["id"]: frozen_request(j) for j in rows} != jobs:
        raise ValueError("legacy job changed during transfer: " + task)
    for job in rows:
        job.update(recipientSessionId=recipient[0], recipientClaimWorktree=recipient[1],
                   recipientClaimEpoch=recipient[2], legacyTransfer=operation)
        changed = db.execute("UPDATE jobs SET data=? WHERE id=? AND status='queued'",
                             (encode(job), job["id"])).rowcount
        if changed != 1:
            raise ValueError("legacy job no longer queued: " + job["id"])
    stamp = time.time()
    receipt = dict(operationId=operation, taskId=task, committedAt=stamp, new=recipient, driven_by="agent",
                   jobs=jobs, originals=[dict(id=j["id"], submittedBy=j["threadId"], createdAt=j["createdAt"],
                                             commandDigest=j["commandDigest"]) for j in rows])
    db.execute("INSERT INTO events(at,kind,subject,data) VALUES (?,?,?,?)",
               (stamp, "legacy_jobs_transferred", task, encode(receipt)))


def migration_receipt(db, operation):
    row = db.execute("""SELECT data FROM events WHERE kind='legacy_jobs_transferred'
                     AND json_extract(data,'$.operationId')=? ORDER BY seq DESC LIMIT 1""", (operation,)).fetchone()
    if not row:
        raise ValueError("no committed legacy transfer for " + operation)
    return json.loads(row[0])


def repair_adopted(db, node):
    """Repair legacy rows at an owner write boundary. Never mutate a claim from a read."""
    from task_forest_plan import binding
    claim = node.get("claim") or {}
    task = node["id"]
    plan = node.get("delivery_plan") or {}
    if (not claim or plan.get("owner") != binding(claim) or pending(db, task)
            or node.get("claim_epoch") != claim.get("epoch") or not claim_is_live(claim)
            or node.get("status") not in {"in_progress", "ready", "blocked"}):
        return
    rows = active_jobs(db, task)
    jobs = [j for j in rows if j.get("claimEpoch") is None and j.get("recipientClaimEpoch") is None
            and ((j.get("recipientSessionId") or j.get("threadId")) != claim["session_id"]
                 or claim.get("epoch") is not None)]
    if not jobs:
        return
    try:
        if len(rows) != len(jobs) or any(c.get("paused") for c in checkpoints(db) if c["taskId"] == task):
            raise ValueError("mixed or paused legacy job group")
        root = Path(claim["worktree"]).resolve()
        branch = subprocess.check_output(["git", "-C", str(root), "branch", "--show-current"],
                                         text=True, stderr=subprocess.PIPE, timeout=5).strip()
        manifest = legacy_sources(node, jobs, root, branch)
    except (OSError, ValueError, TypeError, KeyError, subprocess.SubprocessError) as error:
        db.execute("INSERT INTO events(at,kind,subject,data) VALUES (?,?,?,?)",
                   (time.time(), "legacy_transfer_blocked", task, encode({"reason": str(error)})))
        return
    recipient = identity(claim)
    operation = legacy_operation(task, recipient, manifest)
    route_legacy(db, task, manifest, recipient, operation)


def legacy_operation(task, recipient, inputs):
    return "legacy-" + hashlib.sha256(encode([task, recipient, inputs]).encode()).hexdigest()


def transfer_on_claim(forest, store, args, tree):
    """Use the replayable handoff when a normal claim would orphan an expired queue."""
    from task_forest_workflow import connection
    route = route_for(store.workspace)
    if not route or args.claim_epoch not in (None, 0):
        return False
    with closing(connection(route["state"])) as db:
        if not active_jobs(db, args.id):
            return False
    with store.lock(args.lock_timeout):
        config, nodes, edges = store.load(assume_locked=True)
        node = nodes[args.id]
        claim = node.get("claim") or {}
        if node.get("claim_epoch") is not None:
            return False
        if not claim:
            raise ValueError("legacy jobs have no claim, verify the original handoff first")
        if claim_is_live(claim) and (args.claim_epoch != 0 or claim["session_id"] != args.session_id.strip()):
            return False
        if (node["status"] not in {"ready", "in_progress"} or not forest.dependency_status(args.id, nodes, edges)[0]):
            raise ValueError("use reassign for a blocked handoff")
        args.operation_id = args.from_session_id = args.from_worktree = None
        args.claim_epoch = None
        return reassign(forest, store, config, nodes, edges, args, tree)


def reassign(forest, store, config, nodes, edges, args, worktree):
    """Persist intent, publish the Forest claim, then transfer queue routing."""
    route = route_for(store.workspace)
    node = nodes[args.id]
    claim = node.get("claim") or {}
    if not node.get("claim_epoch") and args.claim_epoch is None and not args.operation_id:
        if not route or not claim:
            return False
        from task_forest_workflow import connection
        with closing(connection(route["state"])) as db:
            if not active_jobs(db, args.id):
                return False
        args.claim_epoch = 0
        args.from_session_id, args.from_worktree = identity(claim)[:2]
        args.operation_id = legacy_operation(args.id, [args.session_id.strip(), str(worktree)], claim)
    legacy = args.claim_epoch == 0
    if (not route or not args.operation_id or not re.fullmatch(r"[A-Za-z0-9_.-]{1,120}", args.operation_id)
        or not args.from_session_id or not args.from_worktree or type(args.claim_epoch) is not int or args.claim_epoch < 0):
        raise ValueError("reassign requires operation-id, from-session-id, from-worktree and claim-epoch")
    # The old path is a persisted identity. A checkout may disappear after expiry.
    source = Path(args.from_worktree).expanduser().resolve()
    old = [args.from_session_id, str(source), args.claim_epoch or None]
    new = [args.session_id.strip(), str(worktree), args.claim_epoch + 1]
    from task_forest_workflow import repository
    if not worktree.is_dir() or repository(worktree) != repository(store.workspace):
        raise ValueError("replacement worktree must belong to the registered repository")
    lease = args.lease_minutes if args.lease_minutes is not None else forest.DEFAULT_CLAIM_LEASE_MINUTES
    if lease <= 0:
        raise ValueError("reassign lease must be positive")
    request = {"old": old, "new": new, "leaseMinutes": lease, "branch": args.branch,
               "taskId": args.id, "operationId": args.operation_id, "actor": args.actor, "driven_by": "agent"}
    consistent = config.get("graph_hash") == forest.graph_hash(nodes, edges)
    with writer(route["state"]) as db:
        row = db.execute("SELECT pending,data FROM claim_transfers WHERE id=?", (args.operation_id,)).fetchone()
        if row:
            intent = json.loads(row[1])
            if intent["request"] != request:
                raise ValueError("claim transfer operation identity changed")
            if not row[0]:
                return True
        else:
            if not consistent or pending(db, args.id) or identity(claim) != old or node.get("claim_epoch") != old[2]:
                raise ValueError("claim transfer compare-and-swap failed")
            if source.exists() or claim_is_live(claim):
                forest.normalize_worktree(args.from_worktree)
            if (not legacy and new[:2] == old[:2]) or node["status"] not in {"ready", "in_progress", "blocked"}:
                raise ValueError("reassign requires a different owner of an executable task")
            if db.execute("""SELECT 1 FROM jobs WHERE status IN ('reserved','starting','launching')
                    AND json_extract(data,'$.taskId')=? LIMIT 1""", (args.id,)).fetchone():
                raise ValueError("reassign after the reservation starts or settles")
            now = datetime.now(timezone.utc)
            updated = forest.now_iso()
            target = dict(claim, session_id=new[0], worktree=new[1], epoch=new[2],
                          branch=args.branch or forest.detect_git_branch(worktree),
                          claimed_at=updated, heartbeat_at=updated,
                          lease_expires_at=(now + timedelta(minutes=lease)).isoformat().replace("+00:00", "Z"))
            intent = {"request": request, "target": target, "oldGraphHash": config["graph_hash"],
                      "oldClaim": claim, "oldUpdatedAt": node["updated_at"], "updatedAt": updated}
            if legacy:
                rows = active_jobs(db, args.id)
                trees = {worktree, *(Path(row["cwd"]).resolve() for row in rows)}
                if any(key != args.id and other.get("claim") and claim_is_live(other["claim"])
                       and Path(other["claim"]["worktree"]).resolve() in trees for key, other in nodes.items()):
                    raise ValueError("legacy transfer worktree has another active owner")
                if new[1] != old[1] or (new[0] != old[0] and claim_is_live(claim)):
                    raise ValueError("legacy transfer requires an expired lease in the original worktree")
                if not rows or any(c.get("paused") for c in checkpoints(db) if c["taskId"] == args.id):
                    raise ValueError("legacy transfer requires unpaused queued jobs")
                branch = forest.detect_git_branch(worktree)
                if branch != target["branch"]:
                    raise ValueError("legacy branch changed")
                intent["legacyJobs"] = legacy_sources(node, rows, worktree, branch)
                intent["hadEpoch"] = "claim_epoch" in node
            db.execute("INSERT INTO claim_transfers VALUES (?,?,1,?)", (args.operation_id, args.id, encode(intent)))

    current = identity(claim)
    if current == old and node.get("claim_epoch") == old[2]:
        if not consistent:
            raise ValueError("inconsistent Forest generation before claim transfer")
        node.update(claim=intent["target"], claim_epoch=new[2], updated_at=intent["updatedAt"])
        store.save(config, nodes, edges)
    elif current == new and node.get("claim_epoch") == new[2] and claim == intent["target"]:
        if not consistent:
            # The nodes file may have been replaced just before the controller died.
            original = dict(node, claim=intent["oldClaim"], claim_epoch=old[2], updated_at=intent["oldUpdatedAt"])
            if not intent.get("hadEpoch", True):
                original.pop("claim_epoch")
            if (config.get("graph_hash") != intent["oldGraphHash"]
                or forest.graph_hash(dict(nodes, **{args.id: original}), edges) != intent["oldGraphHash"]):
                raise ValueError("inconsistent Forest generation outside the saved transfer")
            store.save(config, nodes, edges)
    else:
        raise ValueError("Forest claim diverged from the durable transfer intent")

    with writer(route["state"]) as db:
        if legacy:
            route_legacy(db, args.id, intent["legacyJobs"], new, args.operation_id)
            request = dict(request, migratedJobs=intent["legacyJobs"])
        else:
            db.execute("""UPDATE jobs SET data=json_set(data,'$.recipientSessionId',?,
                 '$.recipientClaimWorktree',?,'$.recipientClaimEpoch',?)
            WHERE json_extract(data,'$.taskId')=?
              AND COALESCE(json_extract(data,'$.recipientSessionId'),json_extract(data,'$.threadId'))=?
              AND COALESCE(json_extract(data,'$.recipientClaimEpoch'),json_extract(data,'$.claimEpoch'))=?""",
                (*new, args.id, old[0], old[2]))
        db.execute("""UPDATE claim_checkpoints SET data=json_set(data,'$.sessionId',?,
                    '$.worktree',?,'$.epoch',?,'$.execution',NULL,'$.handoffOperation',?)
                    WHERE task=? AND json_extract(data,'$.epoch') IS ? AND json_extract(data,'$.sessionId')=?
                      AND json_extract(data,'$.worktree')=?""",
                   (*new, args.operation_id, args.id, old[2], old[0], old[1]))
        db.execute("UPDATE claim_transfers SET pending=0 WHERE id=?", (args.operation_id,))
        from continuation_checkpoint import capture
        capture(db, node)
        db.execute("INSERT INTO events(at,kind,subject,data) VALUES (?,?,?,?)",
                   (time.time(), "claim_transferred", args.id, encode(request)))
    return True


def reconcile(db, policy):
    failures = []
    for intent in pending(db):
        request = intent.get("request") or {}
        try:
            replay(request, policy)
        except (KeyError, TypeError, ValueError, OSError, subprocess.SubprocessError) as error:
            failures.append({"operationId": request.get("operationId"), "detail": str(error)})
    return failures


def replay(request, policy):
    old, new = request["old"], request["new"]
    command = [sys.executable, "-X", "utf8", "-B", policy["forestScript"], "reassign", request["taskId"],
               "--workspace", policy["workspace"], "--operation-id", request["operationId"],
               "--session-id", new[0], "--worktree", new[1], "--from-session-id", old[0],
               "--from-worktree", old[1], "--claim-epoch", str(old[2] or 0),
               "--lease-minutes", str(request["leaseMinutes"]), "--actor", request["actor"]]
    if request["branch"]:
        command += ["--branch", request["branch"]]
    result = subprocess.run(command, capture_output=True, text=True, encoding="utf-8", timeout=30)
    if result.returncode:
        raise ValueError("claim transfer reconciliation failed: " + (result.stderr or result.stdout).strip())

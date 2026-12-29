"""Save a versioned task checkpoint and verify Codex execution ownership."""

from contextlib import closing, contextmanager
import hashlib
import importlib
import json
from pathlib import Path
import re
import subprocess
import sys
import time

from claim_continuity import claim_is_live, checkpoints, encode, identity, pending, require_epoch, writer
from task_forest_workflow import ACTIVE, connection, execution_fact, read_json, route_for, sha256


def git(worktree, *args):
    return subprocess.check_output(["git", "-C", worktree, *args], encoding="utf-8", timeout=10).strip()


def verify_candidate(candidate, worktree):
    if candidate.get("worktree") != worktree or candidate.get("commit") != git(worktree, "rev-parse", "HEAD"):
        raise ValueError("checkpoint candidate HEAD or worktree changed")
    root = Path(worktree).resolve()
    for relative, expected in candidate["dirtyFiles"].items():
        path = (root / relative).resolve()
        if not path.is_relative_to(root) or not re.fullmatch(r"[a-f0-9]{64}", expected) or sha256(path) != expected:
            raise ValueError("checkpoint candidate file changed: " + relative)


def verify_execution(binding, session, epoch, *, verify_artifacts=True):
    if (binding["mode"] not in {"desktop-attached", "headless-managed"}
        or binding["epoch"] != epoch or not binding["serverIdentity"] or not binding["threadId"]
        or binding["sessionId"] != session or not binding["binaryVersion"]
        or not Path(binding["binary"]).is_absolute()
        or not isinstance(binding["binarySha256"], str)
        or not re.fullmatch(r"[a-f0-9]{64}", binding["binarySha256"])
        or not Path(binding["schema"]).is_absolute()
        or not isinstance(binding["schemaSha256"], str)
        or not re.fullmatch(r"[a-f0-9]{64}", binding["schemaSha256"])
        or (verify_artifacts and (sha256(binding["binary"]) != binding["binarySha256"]
                                  or sha256(binding["schema"]) != binding["schemaSha256"]))):
        raise ValueError("invalid Codex server, executable, schema or claim binding")
    model = binding.get("modelBinding")
    if model is not None and (
        not isinstance(model, dict)
        or set(model) != {"provider", "model", "reasoningEffort"}
        or any(not isinstance(model[key], str) or not model[key].strip()
               for key in model)
    ):
        raise ValueError("invalid Codex model binding")


def check_connection(record, connected, *, verify_artifacts=True):
    """Use facts from the live adapter connection, not a persisted thread read."""
    if record.get("automatic") or record.get("paused") or not record.get("execution"):
        raise ValueError("checkpoint has no current execution authority")
    binding = record["execution"]
    verify_execution(binding, record["sessionId"], record["epoch"], verify_artifacts=verify_artifacts)
    if verify_artifacts:
        verify_candidate(record["candidate"], record["worktree"])
    for key in ("mode", "serverIdentity", "binarySha256", "binaryVersion", "schemaSha256"):
        if connected.get(key) != binding[key]:
            raise ValueError("Codex connection identity changed: " + key)
    if binding.get("modelBinding") is not None and connected.get("modelBinding") != binding["modelBinding"]:
        raise ValueError("Codex thread model binding changed")
    thread = binding["threadId"]
    if thread in connected.get("ownedLoadedThreads", []):
        return
    if (binding["mode"] == "headless-managed" and record.get("handoffOperation")
        and connected.get("reconciledHandoff") == record["handoffOperation"]):
        return
    raise ValueError("thread ownership unavailable on this Codex connection")


@contextmanager
def resume_authority(route, record, connected):
    """Fence a resume request against transfer and interruption through delivery."""
    with writer(route["state"]):
        current = current_records(route, record["sessionId"], Path(record["worktree"]))
        if record not in current:
            raise ValueError("checkpoint or claim changed before Codex resume")
        check_connection(record, connected)
        yield record["execution"]["threadId"]


def wake_input(record):
    if record.get("paused"):
        return f"{record['taskId']} is paused. Preserve its checkpoint until explicitly resumed."
    return (f"Continue {record['taskId']} at claim epoch {record['epoch']}. "
            f"Read its checkpoint with task_forest.py work --session-id {record['sessionId']} "
            f"--task-id {record['taskId']} before consuming receipts or writing.")


def candidate_snapshot(tree):
    """Bound time and bytes read during automatic capture. No execution authority."""
    candidate = dict(worktree=tree, commit=None, dirtyFiles={}, partial=False)
    root = Path(tree).resolve()
    try:
        candidate["commit"] = git(tree, "rev-parse", "HEAD")
        names = subprocess.check_output(
            ["git", "--no-optional-locks", "-C", tree, "status", "--porcelain", "-z", "--no-renames"],
            encoding="utf-8", stderr=subprocess.PIPE, timeout=3).split("\0")
        remaining = 4 * 1024 * 1024
        for item in names:
            if not item or item[3:].startswith((".agent-workbench/", "artifacts/")):
                continue
            name = item[3:]
            path = (root / name).resolve()
            if len(candidate["dirtyFiles"]) >= 32:
                candidate["partial"] = True
                break
            if not path.is_relative_to(root) or not path.is_file() or path.stat().st_size > remaining:
                candidate["partial"] = True
                continue
            remaining -= path.stat().st_size
            candidate["dirtyFiles"][name] = sha256(path)
    except (OSError, UnicodeError, RuntimeError, subprocess.SubprocessError):
        candidate["partial"] = True
    return candidate


def capture(db, node):
    """Called under both locks after publishing the claim, plan or transfer."""
    if db is None or not node.get("claim") or pending(db, node["id"]):
        return
    from claim_continuity import repair_adopted
    repair_adopted(db, node)
    claim = node["claim"]
    session, tree, epoch = identity(claim)
    task = node["id"]
    plan = node.get("delivery_plan") or {}
    steps = plan.get("steps", [])
    cursor = plan.get("cursor", 0)
    done = [step["task"] for step in steps[:cursor]]
    todo = [step["task"] for step in steps[cursor:]]
    blocker = plan.get("blocker") or ("节点受阻" if node.get("status") == "blocked" else None)
    adoption = bool(plan and any(claim.get(k) != value for k, value in plan["owner"].items()))
    action = ("核对上一任候选与作业后接续计划" if adoption else "等待解除阻塞 · " + blocker if blocker
              else todo[0] if todo else "核对验收与关闭回执" if plan else "登记节点计划")
    observed = candidate_snapshot(tree)
    snapshot = dict(planRevision=plan.get("revision", 0), completedSteps=done, remainingSteps=todo,
                    blocker=blocker, needsAdoption=adoption, planNextAction=action,
                    observedCandidate=observed, capturedAt=time.time(), claimedAt=claim.get("claimed_at"))
    row = db.execute("SELECT data FROM claim_checkpoints WHERE task=?", (task,)).fetchone()
    record = json.loads(row[0]) if row else {}
    if ([record.get(k) for k in ("sessionId", "worktree", "epoch")] != [session, tree, epoch]
            or (epoch is None and record.get("claimedAt") != claim.get("claimed_at"))):
        record = dict(taskId=task, sessionId=session, worktree=tree, epoch=epoch, revision=0,
                      claimedAt=claim.get("claimed_at"), automatic=True, paused=False, cursor=0,
                      execution=None, batch=None, consumedReceipts=[], preparedBy=session, preparedAtEpoch=epoch,
                      driven_by="agent", actor="codex/" + session)
    if record.get("automatic"):
        record.update(candidate=observed, nextAction=action, pendingGates=todo, updatedAt=snapshot["capturedAt"])
        db.execute("INSERT OR REPLACE INTO claim_checkpoints VALUES (?,?)", (task, encode(record)))
    # Keep the plan separate so its updates never rewrite an owner's execution binding or CAS reply.
    db.execute("CREATE TABLE IF NOT EXISTS claim_summaries(task TEXT PRIMARY KEY, data TEXT NOT NULL)")
    db.execute("INSERT OR REPLACE INTO claim_summaries VALUES (?,?)", (task, encode(snapshot)))


def capture_plan(store, workspace, task, timeout):
    route = route_for(workspace)
    if not route:
        return
    with store.lock(timeout):
        _, nodes, _ = store.load_readonly(allow_repair=False)
        with writer(route["state"]) as db:
            capture(db, nodes[task])


def belongs_to_claim(job, task, session, epoch):
    recipient = job.get("recipientSessionId") or job.get("threadId")
    bound_epoch = job.get("recipientClaimEpoch", job.get("claimEpoch"))
    return job.get("taskId") == task and recipient == session and bound_epoch == epoch


def visible_batch(batch, record):
    # Job batches can transfer. Subscriptions remain private to the original claim.
    identity = batch.get("identity") or {}
    return (not identity.get("subscription") or
            (batch.get("sealedBy"), batch.get("sealedEpoch"), identity.get("claimedAt")) ==
            (record["sessionId"], record["epoch"], record.get("claimedAt")))


def receipt_consumed(items, receipt):
    return any(item["jobId"] == receipt["jobId"] and item["sha256"] == receipt["sha256"] for item in items)


def restore_resource_digest(db, task, item):
    """Recover the optional digest from a previously acknowledged receipt pair."""
    if item.get("resourceReceiptSha256"):
        return item
    row = db.execute("SELECT data FROM jobs WHERE id=?", (item["jobId"],)).fetchone()
    if not row:
        return item
    job = json.loads(row[0])
    if (job.get("id") != item["jobId"] or job.get("taskId") != task
            or job.get("receiptSha256") != item["sha256"] or not job.get("resourceControl")):
        return item
    try:
        raw = Path(job["receiptPath"]).read_bytes()
        if hashlib.sha256(raw).hexdigest() != item["sha256"]:
            return item
        receipt = json.loads(raw)
        if (isinstance(receipt, dict) and receipt.get("jobId") == item["jobId"]
                and receipt.get("resourceReceiptSha256")
                and receipt["resourceReceiptSha256"] == sha256(job["resourceControl"]["receiptPath"])):
            return dict(item, resourceReceiptSha256=receipt["resourceReceiptSha256"])
    except (OSError, KeyError, ValueError, TypeError):
        pass
    return item


def summaries(db, records):
    """Join durable checkpoints and acknowledgements in the same read transaction as work."""
    if not records:
        return []
    result = {}
    tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    for record in records:
        task = record["taskId"]
        plan = {}
        if "claim_summaries" in tables:
            row = db.execute("SELECT data FROM claim_summaries WHERE task=?", (task,)).fetchone()
            if row:
                plan = json.loads(row[0])
        result[task] = {**plan, **{key: record.get(key) for key in (
            "taskId", "sessionId", "epoch", "worktree", "cursor", "revision", "candidate", "pendingGates",
            "nextAction", "paused", "handoffOperation", "updatedAt")}, "automatic": bool(record.get("automatic")),
            "consumedReceipts": list(record["consumedReceipts"]), "activeJobs": [], "unconsumedReceipts": []}
    if "continuation_batches" in tables:
        owners = {record["taskId"]: record for record in records}
        for task, data in db.execute("SELECT task,data FROM continuation_batches WHERE json_extract(data,'$.wake.status')='consumed'"):
            if task in result:
                batch = json.loads(data)
                if not visible_batch(batch, owners[task]):
                    continue
                for receipt in batch["wake"]["receipts"]:
                    item = {"jobId": receipt["id"], "sha256": receipt.get("sha256")}
                    if item["sha256"] and not receipt_consumed(result[task]["consumedReceipts"], item):
                        result[task]["consumedReceipts"].append(item)
    placeholders = ",".join("?" for _ in result)
    for row in db.execute(f"SELECT data FROM jobs WHERE json_extract(data,'$.taskId') IN ({placeholders}) ORDER BY created", tuple(result)):
        job = json.loads(row[0])
        item = result[job["taskId"]]
        if not belongs_to_claim(job, item["taskId"], item["sessionId"], item["epoch"]):
            continue
        receipt = {"jobId": job["id"], "sha256": job.get("receiptSha256")}
        if job["status"] in ACTIVE:
            item["activeJobs"].append(dict(jobId=job["id"], status=job["status"],
                                           waitReasons=job.get("waitReasons", [])))
        elif receipt["sha256"] and not receipt_consumed(item["consumedReceipts"], receipt):
            item["unconsumedReceipts"].append(dict(receipt, status=job["status"], path=job.get("receiptPath")))
    return list(result.values())


def save(route, node, payload):
    claim = node["claim"]
    session, tree, epoch = identity(claim)
    expected = payload.get("expectedRevision", 0)
    if type(expected) is not int or expected < 0 or type(payload.get("clearPause", False)) is not bool:
        raise ValueError("expectedRevision must be a nonnegative integer and clearPause a boolean")
    request = [session, tree, epoch, dict(payload, expectedRevision=expected)]
    digest = hashlib.sha256(json.dumps(request, sort_keys=True).encode()).hexdigest()
    candidate = payload["candidate"]
    if not isinstance(candidate["dirtyFiles"], dict):
        raise ValueError("candidate dirtyFiles must map paths to SHA256")
    for name in ("pendingGates", "consumedReceipts"):
        if not isinstance(payload[name], list):
            raise ValueError(name + " must be an array")
    if (not isinstance(payload["nextAction"], str) or not payload["nextAction"].strip()
        or type(payload["cursor"]) is not int or payload["cursor"] < 0):
        raise ValueError("checkpoint requires a valid cursor and next action")
    binding = payload.get("execution")
    with writer(route["state"]) as db:
        if pending(db, node["id"]):
            raise ValueError("claim transfer requires reconciliation")
        carried = next((row for row in checkpoints(db) if row["taskId"] == node["id"]), {})
        if carried and [carried[k] for k in ("sessionId", "worktree", "epoch")] != [session, tree, epoch]:
            raise ValueError("checkpoint owner or epoch changed")
        db.execute("""CREATE TABLE IF NOT EXISTS checkpoint_replies(
            task TEXT NOT NULL, request TEXT NOT NULL, data TEXT NOT NULL, PRIMARY KEY(task,request))""")
        replay = db.execute("SELECT data FROM checkpoint_replies WHERE task=? AND request=?",
                            (node["id"], digest)).fetchone()
        if replay:
            return json.loads(replay[0])
        if expected != carried.get("revision", 0):
            raise ValueError("checkpoint revision changed; read work and pass the current expectedRevision")
        if payload["cursor"] < carried.get("cursor", 0):
            raise ValueError("checkpoint cursor cannot move backwards")
        cursor = db.execute("SELECT COALESCE(MAX(seq),0) FROM events").fetchone()[0]
        if payload["cursor"] > cursor:
            raise ValueError("checkpoint cursor is ahead of the queue")
        verify_candidate(candidate, tree)
        if binding is not None:
            verify_execution(binding, session, epoch)
        consumed = {item["jobId"]: item for item in carried.get("consumedReceipts", [])}
        for receipt in payload["consumedReceipts"]:
            if not isinstance(receipt, dict) or not isinstance(receipt.get("jobId"), str):
                raise ValueError("invalid checkpoint receipt")
            row = db.execute("SELECT data FROM jobs WHERE id=?", (receipt["jobId"],)).fetchone()
            job = json.loads(row[0]) if row else {}
            if (not belongs_to_claim(job, node["id"], session, epoch)
                or not isinstance(receipt.get("sha256"), str) or job.get("receiptSha256") != receipt["sha256"]
                or consumed.get(receipt["jobId"], receipt)["sha256"] != receipt["sha256"]
                or not execution_fact(job)["receiptVerified"]):
                raise ValueError("checkpoint receipt is unverified or belongs to a different task")
            consumed.setdefault(receipt["jobId"], dict(jobId=receipt["jobId"], sha256=receipt["sha256"]))
        record = {key: payload[key] for key in ("candidate", "cursor", "pendingGates", "nextAction")}
        record.update(taskId=node["id"], sessionId=session, epoch=epoch, worktree=tree,
                      revision=expected + 1, automatic=False, claimedAt=claim.get("claimed_at"),
                      consumedReceipts=[restore_resource_digest(db, node["id"], item) for item in consumed.values()],
                      batch=payload.get("batch"), execution=binding, handoffOperation=carried.get("handoffOperation"),
                      paused=carried.get("paused", False) and not payload.get("clearPause"),
                      preparedBy=session, preparedAtEpoch=epoch, driven_by="agent", actor="codex/" + session,
                      updatedAt=time.time())
        db.execute("INSERT OR REPLACE INTO claim_checkpoints VALUES (?,?)", (node["id"], encode(record)))
        db.execute("INSERT INTO checkpoint_replies VALUES (?,?,?)", (node["id"], digest, encode(record)))
        db.execute("INSERT INTO events(at,kind,subject,data) VALUES (?,?,?,?)",
                   (record["updatedAt"], "checkpoint_saved", node["id"],
                    encode({"sessionId": session, "epoch": epoch, "driven_by": "agent", "actor": record["actor"],
                            "revision": record["revision"], "cursor": record["cursor"]})))
    return record


def cmd_checkpoint(args, forest=None):
    forest = forest or sys.modules["__main__"]
    workspace = forest.resolve_workspace(args.workspace)
    route = route_for(workspace)
    if not route:
        raise ValueError("checkpoint requires a registered workflow")
    store = forest.Store(workspace, forest.state_root(workspace, args.root))
    with store.lock(args.lock_timeout):
        _, nodes, _ = store.load_readonly(allow_repair=False)
        node = nodes[args.id]
        require_epoch(workspace, node, args.claim_epoch, args.session_id, forest.normalize_worktree(args.worktree))
        payload = read_json(args.file)
        if args.expected_revision is not None:
            if "expectedRevision" in payload and payload["expectedRevision"] != args.expected_revision:
                raise ValueError("conflicting checkpoint revisions")
            payload["expectedRevision"] = args.expected_revision
        record = save(route, node, payload)
    print(encode(record))
    return 0


def register_parser(sub, add_common):
    parser = sub.add_parser("checkpoint", help="Save the current claim's durable continuation record")
    add_common(parser)
    parser.add_argument("id")
    parser.add_argument("--session-id", required=True)
    parser.add_argument("--worktree", required=True)
    parser.add_argument("--claim-epoch", type=int, required=True)
    parser.add_argument("--file", required=True)
    parser.add_argument("--expected-revision", type=int, help="Current checkpoint revision from work (initially 0)")
    parser.set_defaults(func=cmd_checkpoint)


def current_records(route, session, cwd):
    with closing(connection(route["state"])) as db:
        policy = json.loads(db.execute("SELECT data FROM meta WHERE key='workflow'").fetchone()[0])
        records = [record for record in checkpoints(db)
                   if record["sessionId"] == session and cwd.is_relative_to(Path(record["worktree"]))
                   and not pending(db, record["taskId"])]
    if not records:
        return []
    scripts = str(Path(policy["forestScript"]).parent)
    if scripts not in sys.path:
        sys.path.insert(0, scripts)
    forest = importlib.import_module("task_forest")
    workspace = Path(policy["workspace"])
    _, nodes, _ = forest.Store(workspace, forest.state_root(workspace, None)).load_readonly(allow_repair=False)
    claims = {record["taskId"]: nodes.get(record["taskId"], {}).get("claim") or {} for record in records}
    return [record for record in records
            if identity(claims[record["taskId"]]) == [session, record["worktree"], record["epoch"]]
            and claim_is_live(claims[record["taskId"]])]

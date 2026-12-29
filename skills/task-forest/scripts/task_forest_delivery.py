"""Creation contracts, managed checks and evidence-based progress for Task Forest."""

from contextlib import closing
from datetime import datetime, timezone
import json
from pathlib import Path, PureWindowsPath
import sqlite3
import subprocess

from task_forest_completion import command_digest
from task_forest_plan import (CONFIG, binding, delivery_candidate, harness_file, matches_candidate,
                              review, settings, staged_predecessor)
from task_forest_workflow import connection, execution_fact, read_json, repository, route_for, sha256


def lines(value):
    return isinstance(value, list) and bool(value) and all(isinstance(v, str) and v.strip() for v in value)


def validate(node, root):
    design = node.get("delivery_design")
    if not isinstance(design, dict) or set(design) != {"outputs", "harness", "checks"}:
        raise ValueError("delivery_design 需要 outputs、harness、checks")
    criteria = node.get("acceptance_criteria")
    if not lines([node.get("purpose")]) or not lines(criteria) or len(set(criteria)) != len(criteria):
        raise ValueError("需要明确的 purpose 与不重复的验收标准 acceptance_criteria")
    files = design["outputs"]
    if not lines(files) or len({f.casefold() for f in files}) != len(files):
        raise ValueError("请列出不重复的交付文件 outputs")
    for name in files:
        path = PureWindowsPath(name)
        if (path.anchor or not path.parts or path.as_posix() != name or ":" in name or ".." in path.parts
                or path.parts[0].lower() in {".git", ".agent-workbench"}
                or not (root / name).resolve().is_relative_to(root)):
            raise ValueError("交付文件须为工作树内的相对路径")
    if harness_file(root, design["harness"])["path"] != design["harness"]:
        raise ValueError("harness 需要工作树内的规范相对路径")
    checks = design["checks"]
    if not isinstance(checks, list) or not checks:
        raise ValueError("需要可执行的 checks")
    covered, commands = set(), set()
    for check in checks:
        if (not isinstance(check, dict) or set(check) != {"criteria", "argv"}
                or not lines(check["criteria"]) or not lines(check["argv"])
                or tuple(check["argv"]) in commands):
            raise ValueError("每个检查需要对应的 criteria 和唯一的 argv")
        commands.add(tuple(check["argv"]))
        covered.update(check["criteria"])
    if covered != set(criteria):
        raise ValueError("checks 须覆盖全部验收标准且不能引用未知标准")


def creation(workspace, fields):
    if route_for(workspace):
        validate(fields, Path(workspace))
        fields["progress_source"] = "evidence"
        if (fields.get("progress", 0) != 0 or fields.get("status") in {"done", "archived", "deprecated"}
                or "delivery_plan" in fields or "delivery_evidence" in fields):
            raise ValueError("新节点不能预填交付进度、计划或终态")


def guard_update(node, fields, transition=None):
    if "delivery_design" in fields or "delivery_evidence" in fields:
        raise ValueError("交付设计在创建时登记，证据从队列读取")
    if not node.get("delivery_design"):
        return
    if "delivery_plan" in fields:
        plan = fields["delivery_plan"]
        if transition != (node["id"], plan):
            raise ValueError("请通过 plan 命令登记或推进交付计划")
        if (not isinstance(plan, dict) or not isinstance(plan.get("steps"), list)
                or plan.get("goal") != node["purpose"] or not node.get("claim")
                or plan.get("owner") != binding(node["claim"])
                or (plan.get("harness") or {}).get("path") != node["delivery_design"]["harness"]
                or not any(step.get("role") == "review" for step in plan["steps"])):
            raise ValueError("交付计划需要当前认领、匹配的目标和 Harness 及独立验收步骤")
    if any(k in fields and fields[k] != node.get(k) for k in ("purpose", "acceptance_criteria")):
        raise ValueError("目标与验收标准已绑定交付设计")
    if ("progress" in fields or "progress_source" in fields) and (fields.get("status") != "done"
            or fields.get("progress", 100) != 100 or fields.get("progress_source", "evidence") != "evidence"):
        raise ValueError("节点进度由交付证据计算")


def proposal(workspace, nodes, changes, transition=None):
    if not route_for(workspace):
        return
    added = set()
    for change in changes:
        action = change.get("action")
        if action == "add_node":
            node = change.get("node") or {}
            creation(workspace, node)
            added.update((node.get("id"), change.get("alias"), node.get("alias")))
        elif action in ("update_node", "set_status"):
            key = change.get("id")
            if action == "update_node" and "status" in change:
                raise ValueError("update_node 的 status 必须放在 fields 中")
            fields = change.get("fields") if action == "update_node" else change
            if key not in nodes or key in added:
                raise ValueError("创建与更新节点请分开提交")
            guard_update(nodes[key], fields or {}, transition)


def live(claim):
    expiry = datetime.fromisoformat(claim.get("lease_expires_at", "").replace("Z", "+00:00"))
    return expiry > datetime.now(timezone.utc)


def git(root, *args):
    return subprocess.check_output(["git", "--no-optional-locks", "-C", str(root), *args],
                                   stderr=subprocess.PIPE, timeout=15).decode().strip()


def inputs(root, design, sha):
    names = [design["harness"], *design["outputs"]]
    # Resolve tracked paths through Git, including detached HEADs and packed refs.
    paths = [root / name for name in names]
    if any(not path.is_file() or path.resolve() != path for path in paths):
        raise ValueError("交付输入必须为工作树中的常规文件")
    git(root, "--literal-pathspecs", "ls-files", "--error-unmatch", "--", *names)
    if not matches_candidate(root, sha):
        raise ValueError("验证需要匹配的干净提交或完整暂存的候选")
    return paths


def current_job(job, node, candidates, root, files):
    claim = node["claim"]
    start = datetime.fromisoformat(claim["claimed_at"].replace("Z", "+00:00")).timestamp()
    submitted = (job.get("threadId") == claim["session_id"] and job.get("claimEpoch") == claim.get("epoch")
                 and job["createdAt"] >= start)
    transferred = (job.get("recipientSessionId") == claim["session_id"]
                   and job.get("recipientClaimEpoch") == claim.get("epoch")
                   and job.get("recipientClaimWorktree") == claim["worktree"]
                   and (claim.get("epoch") is not None or job.get("legacyTransfer"))
                   and (job["status"] == "queued" or (
                       job.get("executionSessionId") == claim["session_id"]
                       and job.get("executionClaimEpoch") == claim.get("epoch")
                       and (job.get("startedAt") or job.get("reservedAt") or 0) >= start)))
    return (job.get("taskId") == node["id"] and (submitted or transferred)
            and Path(job["cwd"]).resolve() == root and not job.get("completionIntent")
            and job.get("recipientSessionId", claim["session_id"]) == claim["session_id"]
            and job.get("deliveryCandidate") in candidates
            and command_digest(job) == job["commandDigest"]
            and files.items() <= {Path(b["path"]).resolve(): b["sha256"] for b in job["bindings"]}.items())


def verified(job):
    if job.get("resourceAdjustment") or job.get("profile") == "preflight":
        return False
    fact = execution_fact(job)
    if not (fact["managedExecutionVerified"] and fact["status"] == "completed" and fact["exitCode"] == 0):
        return False
    receipt = read_json(job["receiptPath"])
    return receipt.get("sourceUnchanged") is True and receipt.get("bindingErrors") == []


def local_checks(db, node, root, sha, files):
    results = {}
    candidates = {sha}
    if not sha.startswith("index:"):
        staged = staged_predecessor(root, sha)
        if staged:
            candidates.add(staged)
    commands = {tuple(check["argv"]) for check in node["delivery_design"]["checks"]}
    for row in db.execute("SELECT data FROM jobs WHERE json_extract(data,'$.taskId')=? ORDER BY created DESC,id DESC",
                          (node["id"],)):
        if len(results) == len(commands):
            break
        job = json.loads(row[0])
        key = tuple(job.get("argv") or [])
        if key in commands and key not in results and current_job(job, node, candidates, root, files):
            results[key] = {"jobId": job["id"], "taskId": node["id"], "status": job["status"],
                            "receiptSha256": job.get("receiptSha256"), "verified": verified(job)}
    return results


def sharing_contract(db, nodes, identity, job):
    from claim_continuity import pending
    source, target = nodes[job["taskId"]], nodes[identity["taskId"]]
    if source["id"] == target["id"] or job["id"] != identity["subscription"]["source"]:
        raise ValueError("sharing requires another node's named job")
    sha = identity["candidate"]["commit"]
    owner = target.get("claim") or {}
    root = Path(owner["worktree"]).resolve()
    if identity["candidate"]["dirtyFiles"] or identity["candidate"]["worktree"] != str(root):
        raise ValueError("shared checks require a clean checkpoint")
    specs = []
    for node in (target, source):
        claim, plan, design = node.get("claim"), node.get("delivery_plan"), node.get("delivery_design")
        if (not design or not claim or not plan or plan["owner"] != binding(claim) or not live(claim)
                or node.get("claim_epoch") != claim.get("epoch") or pending(db, node["id"])):
            raise ValueError("shared check requires current claims and plans")
        tree = Path(claim["worktree"]).resolve()
        if (repository(root) != repository(tree) or not matches_candidate(tree, sha)
                or claim.get("branch") and git(tree, "branch", "--show-current") != claim["branch"]):
            raise ValueError("shared check candidate mismatch")
        check = next((item for item in design["checks"] if item["argv"] == job["argv"]), None)
        if not check or harness_file(tree, design["harness"]) != plan["harness"]:
            raise ValueError("shared check or harness mismatch")
        paths = inputs(tree, design, sha)
        files = {path.resolve(): sha256(path) for path in paths}
        if node is source and not current_job(job, node, {sha}, tree, files):
            raise ValueError("shared job bindings changed")
        specs.append({"check": check, "harness": plan["harness"],
                      "outputs": {name: files[(tree / name).resolve()] for name in design["outputs"]}})
    if specs[0] != specs[1]:
        raise ValueError("shared verification contracts differ")
    return dict(specs[0], source=source["id"], owner=binding(source["claim"]), recipient=binding(owner))


def shared_result(db, nodes, batch, job):
    contract = sharing_contract(db, nodes, batch["identity"], job)
    if contract != batch["contract"] or job["commandDigest"] != batch["commandDigest"]:
        raise ValueError("shared contract changed")
    source = nodes[contract["source"]]
    root = Path(source["claim"]["worktree"]).resolve()
    sha = batch["identity"]["candidate"]["commit"]
    files = {path.resolve(): sha256(path) for path in inputs(root, source["delivery_design"], sha)}
    latest = local_checks(db, source, root, sha, files)[tuple(job["argv"])]
    if latest["jobId"] != job["id"]:
        raise ValueError("a newer verification supersedes this job")
    if not latest["verified"]:
        raise ValueError("shared check requires a successful managed receipt")
    return dict(latest, sharedBatch=batch["id"])


def consumed_checks(db, nodes, node, sha, results):
    if not db.execute("SELECT 1 FROM sqlite_master WHERE name='continuation_batches'").fetchone():
        return
    rows = db.execute("""SELECT data FROM continuation_batches WHERE task=?
        AND json_extract(data,'$.wake.status')='consumed'
        AND json_extract(data,'$.identity.subscription.mode')='share'
        ORDER BY json_extract(data,'$.wake.consumedAt') DESC""", (node["id"],))
    for row in rows:
        batch = json.loads(row[0])
        wake, identity = batch["wake"], batch["identity"]
        claim = node["claim"]
        if (not wake.get("turnId") or not wake.get("submissionId") or identity["candidate"]["commit"] != sha
                or batch["contract"]["recipient"] != binding(claim) or wake["consumedBy"] != claim["session_id"]
                or batch["sealedEpoch"] != claim.get("epoch")):
            continue
        key = tuple(batch["contract"]["check"]["argv"])
        # The newest local attempt, even a failure or a pending check, takes precedence.
        if key in results:
            continue
        try:
            record = db.execute("SELECT data FROM jobs WHERE id=?", (identity["subscription"]["source"],)).fetchone()
            job = json.loads(record[0])
            current = shared_result(db, nodes, batch, job)
            if (current != wake["observation"] or len(wake["receipts"]) != 1
                    or wake["receipts"][0].get("sha256") != current["receiptSha256"]):
                raise ValueError("shared receipt changed")
            results[key] = current
        except (ValueError, KeyError, TypeError, OSError, IndexError, subprocess.SubprocessError):
            results[key] = {"verified": False, "sharedBatch": batch["id"], "status": "shared_evidence_changed"}


def calculate(db, node, workspace, nodes):
    result = {"percent": 0, "checks": [], "ready": False}
    if node["status"] == "done":
        return dict(result, percent=100, ready=True, reason="closed")
    claim, plan = node.get("claim"), node.get("delivery_plan")
    from claim_continuity import pending
    if (not claim or not plan or plan["owner"] != binding(claim) or not live(claim)
            or node.get("claim_epoch") != claim.get("epoch") or pending(db, node["id"])):
        return dict(result, reason="plan_or_owner_missing")
    root, design = Path(claim["worktree"]).resolve(), node["delivery_design"]
    if repository(root) != repository(workspace) or harness_file(root, design["harness"]) != plan["harness"]:
        return dict(result, reason="source_changed")
    if claim.get("branch") and git(root, "branch", "--show-current") != claim["branch"]:
        return dict(result, reason="branch_changed")
    validate(node, root)
    result.update(percent=10, reason="candidate_missing")
    sha = delivery_candidate(root)
    if not sha or not all((root / name).is_file() for name in design["outputs"]):
        return result
    files = {path.resolve(): sha256(path) for path in inputs(root, design, sha)}
    evidence = local_checks(db, node, root, sha, files)
    consumed_checks(db, nodes, node, sha, evidence)
    checks = [dict(criteria=c["criteria"], **evidence.get(tuple(c["argv"]), {"verified": False}))
              for c in design["checks"]]
    passed = sum(check["verified"] for check in checks)
    result.update(candidate=sha, checks=checks, percent=40 + 40 * passed // len(checks), reason="checks_pending")
    if passed == len(checks):
        record = plan.get("acceptance") or {}
        result.update(reason="review_pending")
        model = settings(Path(workspace) / CONFIG).get("reviewModel")
        if (record.get("verdict") == "PASS" and plan["reviews"] and record == plan["reviews"][-1]
                and (not model or record.get("model") == model)):
            try:
                proof = review(Path(record["path"]), plan, node["id"])
            except (OSError, ValueError):
                return dict(result, reason="review_unverified")
            if all(record.get(k) == v for k, v in proof.items()):
                if sha.startswith("index:"):
                    return dict(result, percent=95, reviewSha256=proof["sha256"], reason="commit_pending")
                ready = not plan["blocker"] and plan["cursor"] == len(plan["steps"]) and node["status"] == "in_progress"
                result.update(percent=95, reviewSha256=proof["sha256"], ready=ready,
                              reason="completion_pending" if ready else "plan_pending")
    return result


def project(workspace, nodes, *, sources=None):
    selected = [n for n in nodes.values() if n.get("delivery_design")]
    if not selected:
        return
    route = route_for(workspace)
    if not route:
        return
    with closing(connection(route["state"])) as db:
        db.execute("BEGIN")
        for node in selected:
            try:
                evidence = calculate(db, node, workspace, sources or nodes)
            except (OSError, subprocess.SubprocessError, sqlite3.Error, ValueError, KeyError, TypeError, IndexError):
                evidence = {"percent": 0, "ready": False, "reason": "unverified"}
            node.update(progress=evidence["percent"], progress_source="evidence", delivery_evidence=evidence)

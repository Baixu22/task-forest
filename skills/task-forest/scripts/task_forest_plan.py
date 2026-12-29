"""Persist claim-scoped milestones via the Task Forest proposal commands."""

import argparse
import copy
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import uuid

from task_forest_workflow import read_json, repository, route_for, sha256


CONFIG = Path("scripts/resource-queue/task-forest-activity.json")
ROLES = ("planning", "development", "verification", "review", "integration", "closeout")


def settings(path):
    policy = read_json(path) if path.exists() else {}
    if not isinstance(policy, dict) or policy.get("schemaVersion", 1) != 1:
        raise ValueError("活动配置版本无效")
    stages = policy.get("stages", [])
    if not isinstance(stages, list):
        raise ValueError("stages 必须是列表")
    roles = policy.get("roles", list(ROLES[:len(stages)]))
    minutes = policy.get("activityMinutes", 15)
    if (not all(isinstance(s, str) and s.strip() for s in stages)
            or len(set(stages)) != len(stages) or not isinstance(roles, list) or len(roles) != len(stages)
            or any(role not in ROLES for role in roles) or type(minutes) is not int or not 1 <= minutes <= 1440):
        raise ValueError("检查阶段名称、角色和活跃时间配置")
    return dict(policy, stages=stages, roles=roles, activityMinutes=minutes)


def binding(claim):
    return {k: claim.get(k) for k in ("session_id", "worktree", "branch", "epoch", "claimed_at")}


def claim_hint(workspace, node):
    if not (workspace / CONFIG).exists():
        return
    plan = node.get("delivery_plan")
    if not plan:
        print(f"待规划  tf plan {node['id']} --worktree \"{node['claim']['worktree']}\" --file PLAN.json")
    elif plan["owner"] != binding(node["claim"]):
        print(f"待接续  先查看 tf {node['id']}，核对后用 --revision {plan['revision']} --adopt 登记交接。")


def text(value, name):
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"缺少 {name}")
    return value.strip()


def harness_file(root, value):
    path = (root / text(value, "harness")).resolve()
    if (not path.is_relative_to(root / "harness/specs/tasks") or path.suffix != ".md" or not path.is_file()):
        raise ValueError("指定领取工作树中实际存在的 harness/specs/tasks/*.md")
    return {"path": path.relative_to(root).as_posix(), "sha256": sha256(path)}


def create(spec, policy, owner):
    steps = spec.get("steps") if isinstance(spec, dict) else None
    if not isinstance(steps, list) or not steps:
        raise ValueError("请列出计划步骤 steps")
    roles = dict(zip(policy["stages"], policy["roles"]))
    result = []
    for step in steps:
        if not isinstance(step, dict) or step.get("stage") not in roles:
            raise ValueError("计划阶段与项目配置不匹配")
        weight = step.get("weight", 1)
        if type(weight) is not int or not 1 <= weight <= 10000:
            raise ValueError("步骤权重须为 1 到 10000 的整数")
        result.append({"stage": step["stage"], "role": roles[step["stage"]], "weight": weight,
                       "task": text(step.get("task"), "task"), "exit": text(step.get("exit"), "exit")})
    resources = spec.get("resources", {})
    if (not isinstance(resources, dict) or set(resources) - {"memoryMiB", "diskMiB", "maxSeconds"}
            or any(type(v) is not int or v <= 0 for v in resources.values())):
        raise ValueError("计划资源须使用正整数 memoryMiB、diskMiB、maxSeconds")
    return {"schemaVersion": 1, "goal": text(spec.get("goal"), "goal"),
            "harness": harness_file(Path(owner["worktree"]), spec.get("harness")), "resources": resources,
            "owner": owner, "steps": result, "cursor": 0, "history": [], "reviews": [], "blocker": None}


def percent(plan):
    steps = plan["steps"]
    if plan["cursor"] == len(steps):
        return 100
    earned = sum(s["weight"] for s in steps[:plan["cursor"]])
    return min(99.9, round(100 * earned / sum(s["weight"] for s in steps), 1))


def current(plan):
    if plan and plan["cursor"] < len(plan["steps"]):
        return plan["steps"][plan["cursor"]]
    return None


def candidate(root):
    return subprocess.check_output(["git", "-C", str(root), "rev-parse", "HEAD"], text=True,
                                   stderr=subprocess.PIPE, timeout=10).strip()


def delivery_candidate(root):
    """Identify a clean commit or a complete index against a known base."""
    head = candidate(root)
    args = ["git", "--no-optional-locks", "-C", str(root)]
    status = subprocess.check_output([*args, "status", "--porcelain=v1", "-z", "--no-renames",
                                      "--untracked-files=normal", "--ignore-submodules=none"],
                                     stderr=subprocess.PIPE, timeout=20)
    if not status:
        return head
    if any(entry[:1] not in (b"A", b"M", b"D", b"T") or entry[1:3] != b"  "
           for entry in status.split(b"\0") if entry):
        return None
    tree = subprocess.check_output([*args, "write-tree"], text=True, stderr=subprocess.PIPE, timeout=15).strip()
    return f"index:{head}:{tree}"


def staged_predecessor(root, head):
    """Only a single-parent commit can carry forward staged evidence."""
    identity = subprocess.check_output(["git", "-C", str(root), "show", "-s", "--format=%P:%T", head],
                                       text=True, stderr=subprocess.PIPE, timeout=10).strip()
    if re.fullmatch(r"[0-9a-f]{40}:[0-9a-f]{40}", identity):
        return "index:" + identity
    return None


def matches_candidate(root, sha, *, committed=False):
    try:
        if not isinstance(sha, str) or not re.fullmatch(r"(?:index:[0-9a-f]{40}:)?[0-9a-f]{40}", sha):
            return False
        current_sha = delivery_candidate(root)
        if current_sha == sha:
            return True
        return bool(committed and sha.startswith("index:") and current_sha and not current_sha.startswith("index:")
                    and staged_predecessor(root, current_sha) == sha)
    except (OSError, subprocess.SubprocessError):
        return False


def review(path, plan, task):
    content = path.read_bytes()
    record = json.loads(content.decode("utf-8-sig"))
    if not isinstance(record, dict) or record.get("taskId") != task or record.get("verdict") not in {"PASS", "FAIL"}:
        raise ValueError("验收报告需要匹配的 taskId 和 PASS 或 FAIL 结论")
    fields = {k: text(record.get(k), k) for k in ("reviewer", "model", "candidate", "evidence", "verdict")}
    authors = {e["owner"]["session_id"] for e in plan["history"]} | {plan["owner"]["session_id"]}
    if fields["reviewer"] in authors:
        raise ValueError("独立验收须由开发会话以外的 reviewer 完成")
    root = Path(plan["owner"]["worktree"])
    if not matches_candidate(root, fields["candidate"], committed=True):
        raise ValueError("验收报告须对应当前提交或完整暂存的候选")
    return dict(fields, path=str(path.resolve()), sha256=hashlib.sha256(content).hexdigest())


def submit(route, task, plan, args):
    owner, budget = plan["owner"], plan["resources"]
    if not route or not budget.get("memoryMiB") or not current(plan) or plan["blocker"]:
        raise ValueError("资源申请需要已注册的队列、memoryMiB 和可执行的当前步骤")
    root = Path(owner["worktree"])
    script = Path(route["queueScript"])
    command = [sys.executable, "-B", str(script), "--state", route["state"], "submit"]
    flags = [*command, "--task-id", task,
             "--session-id", owner["session_id"], "--worktree", str(root), "--memory-mib", str(budget["memoryMiB"]),
             "--disk-mib", str(budget.get("diskMiB", 64)), "--max-seconds", str(budget.get("maxSeconds", 3600))]
    if owner["epoch"] is not None:
        # Older registered queues may accept the JSON field without enforcing it.
        try:
            probe = subprocess.run([*command, "--help"], cwd=root, capture_output=True, timeout=15)
        except subprocess.TimeoutExpired as exc:
            raise ValueError("检查队列版本超时，未提交作业") from exc
        if probe.returncode or b"--claim-epoch" not in probe.stdout:
            raise ValueError("已注册队列尚不支持 --claim-epoch，需升级队列后再申请。未提交作业。")
        flags += ["--claim-epoch", str(owner["epoch"])]
    for path in [plan["harness"]["path"], *args.bind]:
        flags += ["--bind", str((root / path).resolve())]
    argv = args.submit
    if not argv or not argv[0]:
        raise ValueError("--submit 后需要实际命令")
    return subprocess.run([*flags, "--", *argv], cwd=root).returncode


def mutate(node, owner, args, policy, stamp):
    plan = copy.deepcopy(node.get("delivery_plan"))
    if (plan or {}).get("revision", 0) != args.revision:
        raise ValueError("计划已更新，请重新读取节点和 revision")
    if args.file:
        if plan:
            raise ValueError("节点已有计划，请使用 --revise 保留历史")
        plan = create(read_json(args.file), policy, owner)
        action, detail = "plan", plan["goal"]
    elif not plan:
        raise ValueError("请先用 --file 登记计划")
    elif args.adopt is not None:
        if plan["owner"] == owner:
            raise ValueError("当前认领已绑定计划")
        action, detail = "adopt", text(args.adopt, "接续说明")
        plan["owner"] = owner
        if plan.pop("acceptance", None):
            plan["cursor"] = next((i for i, s in enumerate(plan["steps"][:plan["cursor"]])
                                   if s["role"] == "review"), plan["cursor"])
    elif plan["owner"] != owner:
        raise ValueError("认领已变化，请先用 --adopt 接续计划")
    elif args.revise:
        if plan["blocker"]:
            raise ValueError("先记录解除阻塞的依据再修订计划")
        replacement = create(read_json(args.revise), policy, owner)
        replacement["history"], replacement["reviews"] = plan["history"], plan["reviews"]
        plan = replacement
        action, detail = "revise", plan["goal"]
    elif args.block is not None:
        action, detail = "block", text(args.block, "解除条件")
        plan["blocker"] = detail
    elif args.resume is not None:
        if not plan["blocker"]:
            raise ValueError("计划当前没有阻塞")
        plan["blocker"] = None
        action, detail = "resume", text(args.resume, "解除依据")
    elif node["status"] == "blocked" or plan["blocker"] or not current(plan):
        raise ValueError("当前计划已完成或阻塞")
    elif args.review:
        if current(plan)["role"] != "review":
            raise ValueError("当前步骤不属于独立验收")
        record = review(args.review, plan, node["id"])
        plan["reviews"].append(dict(record, at=stamp))
        plan["acceptance"] = plan["reviews"][-1]
        action, detail = "review", record["evidence"]
        if record["verdict"] == "PASS":
            plan["cursor"] += 1
        else:
            plan["cursor"] = next((i for i in reversed(range(plan["cursor"]))
                                   if plan["steps"][i]["role"] == "development"), 0)
    else:
        action, detail = "advance", text(args.advance, "完成依据")
        if current(plan)["role"] == "review":
            raise ValueError("独立验收步骤需要 --review 报告")
        if (plan.get("acceptance", {}).get("verdict") == "PASS"
                and not matches_candidate(owner["worktree"], plan["acceptance"]["candidate"], committed=True)):
            raise ValueError("候选已变化，请修订计划并重新验收")
        plan["cursor"] += 1
    plan.update(revision=args.revision + 1, updatedAt=stamp)
    event = {"at": stamp, "owner": owner, "action": action, "detail": detail, "cursor": plan["cursor"]}
    if action in ("plan", "revise"):
        event["steps"] = plan["steps"]
        event["harness"], event["resources"] = plan["harness"], plan["resources"]
    plan["history"].append(event)
    return plan


def command(forest, args, config=None):
    workspace = forest.resolve_workspace(args.workspace)
    store = forest.Store(workspace, forest.state_root(workspace, args.root))
    _, nodes, edges = store.load_readonly(allow_repair=False)
    node = nodes.get(args.id, {})
    claim = node.get("claim") or {}
    if (not claim or node["status"] not in forest.OPEN_STATUSES or forest.claim_is_expired(claim)
            or not forest.claim_owner_matches(claim, args.session_id, str(forest.normalize_worktree(args.worktree)))
            or node.get("claim_epoch") != args.claim_epoch or claim.get("epoch") != args.claim_epoch):
        raise ValueError("需要当前有效的节点认领、会话、工作树和 epoch")
    owner = binding(claim)
    root = Path(owner["worktree"])
    if repository(root) != repository(workspace):
        raise ValueError("计划工作树属于其他仓库")
    if owner["branch"] and forest.detect_git_branch(root) != owner["branch"]:
        raise ValueError("工作树分支已改变，请核对认领")
    saved = node.get("delivery_plan")
    if saved and (args.advance or args.review or args.submit is not None) and (
            harness_file(root, saved["harness"]["path"]) != saved["harness"]):
        raise ValueError("Harness 规格已变化，请先修订计划")
    if (args.advance or args.review or args.submit is not None) and (
            node["status"] in {"blocked", "review_needed"} or not forest.dependency_status(args.id, nodes, edges)[0]):
        raise ValueError("节点或依赖仍在阻塞")
    if args.submit is not None:
        plan = node.get("delivery_plan") or {}
        if plan.get("revision") != args.revision or plan.get("owner") != owner:
            raise ValueError("请核对计划版本和当前认领")
        if args.claim_epoch is not None:
            from claim_continuity import require_epoch
            require_epoch(workspace, node, args.claim_epoch, args.session_id, root)
        return submit(route_for(workspace), args.id, plan, args)
    policy = settings(Path(config or workspace / CONFIG))
    plan = mutate(node, owner, args, policy, forest.now_iso())
    fields = {"delivery_plan": plan, "purpose": plan["goal"]}
    if node.get("delivery_design"):
        if plan["harness"]["path"] != node["delivery_design"]["harness"] or plan["goal"] != node["purpose"]:
            raise ValueError("计划目标及 Harness 应与交付设计匹配")
        if args.review and plan["acceptance"]["verdict"] == "PASS":
            from task_forest_delivery import project
            model = settings(workspace / CONFIG).get("reviewModel")
            if model and plan["acceptance"]["model"] != model:
                raise ValueError("验收报告未使用项目指定的独立验收模型")
            target = dict(node)
            project(workspace, {args.id: target}, sources=nodes)
            if (target.get("delivery_evidence") or {}).get("percent", 0) < 80:
                raise ValueError("独立验收通过前需要当前候选的全部受管检查回执")
    elif not forest.derived_views(nodes, edges)[0].get(args.id):
        fields.update(progress=percent(plan), progress_source="manual")
    if args.block is not None:
        fields["status"] = "blocked"
    elif args.resume is not None:
        if not forest.dependency_status(args.id, nodes, edges)[0]:
            raise ValueError("依赖尚未完成")
        fields["status"] = "in_progress"
    proposal = {"proposal_id": "TFP-plan-" + uuid.uuid4().hex, "driven_by": "agent", "worktree": str(root),
                "session_id": args.session_id, "base_graph_hash": forest.graph_hash(nodes, edges),
                "changes": [{"action": "update_node", "id": args.id, "fields": fields}]}
    # Freeze the generation used to calculate this transition. Apply checks ownership and scope again.
    common = ["--workspace", str(workspace), "--session-id", args.session_id, "--lock-timeout", str(args.lock_timeout)]
    if args.root:
        common += ["--root", args.root]
    parser = forest.build_parser()
    save = parser.parse_args(["proposal-save", *common, "--proposal-json", json.dumps(proposal, ensure_ascii=False)])
    apply = parser.parse_args(["proposal-apply", proposal["proposal_id"], "--yes", *common, "--worktree", str(root)])
    apply.claim_epoch = args.claim_epoch
    save.plan_transition = apply.plan_transition = (args.id, plan)
    forest.cmd_proposal_save(save)
    forest.cmd_proposal_apply(apply)
    from continuation_checkpoint import capture_plan
    capture_plan(store, workspace, args.id, args.lock_timeout)
    step = current(plan)
    print(f"{args.id}  v{plan['revision']}  计划 {percent(plan):g}%  {step['task'] if step else '计划步骤已完成'}")
    return 0


def options(parser):
    parser.add_argument("id")
    parser.add_argument("--worktree", required=True)
    parser.add_argument("--session-id", default=os.environ.get("CODEX_THREAD_ID") or os.environ.get("CODEX_SESSION_ID"))
    parser.add_argument("--claim-epoch", type=int)
    parser.add_argument("--revision", type=int, default=0, help="当前计划版本，首次登记为 0")
    parser.add_argument("--bind", action="append", default=[])
    actions = parser.add_mutually_exclusive_group(required=True)
    actions.add_argument("--file", type=Path, help="登记目标、Harness、分层步骤和资源预算")
    actions.add_argument("--advance", help="以完成依据推进当前步骤")
    actions.add_argument("--adopt", help="交接后的接续说明")
    actions.add_argument("--block", help="阻塞原因与解除条件")
    actions.add_argument("--resume", help="解除阻塞的依据")
    actions.add_argument("--revise", type=Path, help="保留历史，重新规划")
    actions.add_argument("--review", type=Path, help="登记当前候选独立验收报告")
    actions.add_argument("--submit", nargs=argparse.REMAINDER, help="按计划预算和当前认领向已有队列申请执行")

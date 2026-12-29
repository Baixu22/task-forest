"""Read-only session liveness and claim-scoped work evidence for one project."""

import argparse
from collections import Counter, defaultdict
from contextlib import closing
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys


from task_forest_plan import CONFIG, binding, candidate as head_commit, current, matches_candidate, percent, settings
from task_forest_workflow import execution_fact, route_for, sha256, view
EVIDENCE_LABELS = {"confirmed": "已核对开工依据", "worktree": "工作树有修改，归属待核对",
                   "planned": "已规划，暂无开工依据", "none": "暂无开工依据", "unknown": "开工情况待核对"}
LABELS = {"developing": "活跃·开发中", "planning": "活跃·规划中", "active": "活跃·开发待确认",
          "verification": "活跃·自检", "review": "活跃·验收阶段", "integration": "活跃·合入",
          "closeout": "活跃·收口", "stale": "运行中·近期无活动", "executing": "作业执行中", "waiting": "会话等待",
          "queued": "等待资源", "attention": "作业待核对", "stopped": "本轮异常结束",
          "idle": "本轮已结束", "unknown": "已领·运行待确认", "blocked": "已阻塞",
          "review_needed": "待复核", "expired": "租约过期", "unclaimed": "未领取", "closed": "已关闭"}
ACTIONS = {"file_change": "修改", "command_execution": "命令", "subagent": "子任务"}
RUN_LABELS = {"running": "运行中", "waiting": "等待中", "preparing": "准备中", "queued": "排队中",
              "starting": "启动中", "failed": "失败", "interrupted": "已中断", "cancelled": "已取消",
              "completed": "已结束", "rolled_back": "已回滚"}
JOB_LABELS = {"queued": "排队", "reserved": "已预留", "starting": "启动中", "launching": "启动中",
              "running": "执行中", "attention": "待核对"}
STEP_LABELS = {"completed": "已完成", "running": "进行中", "pending": "待开始",
               "failed": "失败", "cancelled": "已取消"}
READ_ERRORS = (OSError, sqlite3.Error, ValueError, TypeError, KeyError)


def path_key(value):
    return os.path.normcase(os.path.normpath(value)) if value else None


def instant(value):
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00")) if isinstance(value, str) else None
        return parsed if parsed and parsed.tzinfo else None
    except ValueError:
        return None


def read_db(path):
    db = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=0.5)
    db.row_factory = sqlite3.Row
    db.execute("BEGIN")
    return db


def run_progress(db, thread, run, stages, since, now):
    # Read only typed plan steps and action metadata. Never load command or message bodies.
    plan = db.execute("""SELECT json_extract(payload_json, '$.steps') AS steps, updated_at
        FROM orchestration_v2_projection_turn_items
        WHERE thread_id=? AND run_id=? AND type='todo_list'
          AND julianday(updated_at) BETWEEN julianday(?) AND julianday(?)
        ORDER BY ordinal DESC LIMIT 1""", (thread, run, since, now)).fetchone()
    steps = []
    if plan and isinstance(plan["steps"], str):
        for step in json.loads(plan["steps"]):
            if isinstance(step, dict) and isinstance(step.get("text"), str) and isinstance(step.get("status"), str):
                steps.append({"text": step["text"], "status": step.get("status")})
    current = next((s["text"] for s in steps if s["status"] == "running"), None)
    stage = next((s for s in stages if current and current.startswith(f"[{s}]")), None)
    actions = list(db.execute("""SELECT type, status, COUNT(*) AS n, MAX(updated_at) AS last
        FROM orchestration_v2_projection_turn_items WHERE thread_id=? AND run_id=?
        AND type IN ('file_change','command_execution','subagent')
        AND julianday(updated_at) BETWEEN julianday(?) AND julianday(?)
        GROUP BY type, status ORDER BY last DESC""", (thread, run, since, now)))
    counts = Counter()
    for action in actions:
        counts[action["type"]] += action["n"]
    return {"steps": steps, "completedSteps": sum(s["status"] == "completed" for s in steps),
            "totalSteps": len(steps), "planUpdatedAt": plan["updated_at"] if plan else None,
            "currentStep": current, "stage": stage,
            "stageIndex": stages.index(stage) + 1 if stage else None, "stageCount": len(stages),
            "actionCounts": dict(counts), "lastAction": actions[0]["type"] if actions else None,
            "lastActionAt": actions[0]["last"] if actions else None}


def claim_edits(db, row, claim, now):
    """Count completed file events across runs of the same provider. Never read diffs."""
    start = instant(claim.get("claimed_at"))
    if not start or start > now:
        raise ValueError("认领开始时间无效")
    tree = Path(claim["worktree"]).resolve()
    rows = db.execute("""SELECT i.run_id, i.updated_at, json_extract(r.payload_json,'$.startedAt') AS started,
            json_extract(i.payload_json, '$.fileName') AS filename,
            (SELECT json_group_array(json_extract(c.value, '$.path'))
             FROM json_each(i.payload_json, '$.changes') c WHERE c.type='object') AS paths
        FROM orchestration_v2_projection_turn_items i
        JOIN orchestration_v2_projection_runs r ON i.thread_id=r.thread_id AND i.run_id=r.run_id
        WHERE i.thread_id=? AND r.provider_thread_id=? AND r.status!='rolled_back'
          AND i.type='file_change' AND i.status='completed'
          AND julianday(i.updated_at) BETWEEN julianday(?) AND julianday(?)""",
        (row["thread_id"], row["provider"], start.isoformat(), now.isoformat()))
    edits = current_edits = other = 0
    latest = current_latest = None
    runs, files = set(), {}
    for item in rows:
        at, began = instant(item["updated_at"]), instant(item["started"])
        if not at or not began or not max(start, began) <= at <= now:
            continue
        matched = False
        for name in json.loads(item["paths"]) or [item["filename"]]:
            if not isinstance(name, str) or not name:
                continue
            path = Path(name)
            if not path.is_absolute():
                if path_key(row["tree"]) != path_key(claim["worktree"]):
                    continue
                path = tree / path
            path = path.resolve()
            if path != tree and path.is_relative_to(tree):
                files[path] = max(files.get(path, at), at)
                matched = True
        if not matched:
            other += 1
            continue
        edits += 1
        runs.add(item["run_id"])
        latest = max(latest or at, at)
        if item["run_id"] == row["run_id"]:
            current_edits += 1
            current_latest = max(current_latest or at, at)
    return {"claimEdits": edits, "currentRunEdits": current_edits, "editRuns": len(runs),
            "otherEdits": other, "fileCount": len(files), "lastEditAt": latest and latest.isoformat(),
            "lastCurrentEditAt": current_latest and current_latest.isoformat()}, files


def sessions(path, workspace, project, claims, stages, now):
    matches = defaultdict(list)
    with closing(read_db(path)) as db:
        projects = [r["project_id"] for r in db.execute("""SELECT project_id,workspace_root
            FROM projection_projects WHERE deleted_at IS NULL AND archived_at IS NULL""")
            if path_key(r["workspace_root"]) == path_key(workspace) and (not project or r["project_id"] == project)]
        if len(projects) != 1:
            raise ValueError("T3 项目与工作区未唯一匹配")
        rows = db.execute("""SELECT t.thread_id, t.active_provider_thread_id AS provider,
            json_extract(t.payload_json,'$.worktreePath') AS tree,
            json_extract(t.payload_json,'$.branch') AS branch,
            CASE WHEN json_extract(p.payload_json,'$.nativeThreadRef.strength')='strong'
                   AND json_extract(p.payload_json,'$.nativeThreadRef.driver')='codex'
                 THEN json_extract(p.payload_json,'$.nativeThreadRef.nativeId') END AS native,
            r.run_id, r.status, r.ordinal, r.completed_at, json_extract(r.payload_json,'$.startedAt') AS started
            FROM orchestration_v2_projection_threads t
            LEFT JOIN orchestration_v2_projection_provider_threads p ON p.provider_thread_id=t.active_provider_thread_id
            LEFT JOIN orchestration_v2_projection_runs r ON r.run_id=(
                SELECT run_id FROM orchestration_v2_projection_runs WHERE thread_id=t.thread_id ORDER BY ordinal DESC LIMIT 1)
            WHERE t.project_id=? AND t.archived_at IS NULL AND t.deleted_at IS NULL
              AND json_extract(t.payload_json,'$.lineage.parentThreadId') IS NULL
              AND json_extract(t.payload_json,'$.delegatedFrom') IS NULL
              AND json_extract(t.payload_json,'$.snoozedAt') IS NULL
              AND (r.run_id IS NULL OR r.provider_thread_id=t.active_provider_thread_id)""", projects)
        for row in rows:
            for key in {row["native"], row["thread_id"]} & claims.keys():
                matches[key].append(row)
        result, evidence = {}, {}
        for owner, candidates in matches.items():
            if len(candidates) != 1:
                continue
            r = candidates[0]
            info = {"threadId": r["thread_id"], "worktree": r["tree"], "branch": r["branch"],
                    "runId": r["run_id"], "ordinal": r["ordinal"], "status": r["status"],
                    "startedAt": r["started"], "completedAt": r["completed_at"]}
            if r["run_id"]:
                try:
                    claim = claims[owner]
                    info["progress"] = run_progress(db, r["thread_id"], r["run_id"], stages,
                                                    claim.get("claimed_at"), now.isoformat())
                    evidence[owner] = claim_edits(db, r, claim, now)
                    info["progress"]["lastEditAt"] = evidence[owner][0]["lastCurrentEditAt"]
                except READ_ERRORS:
                    info["progressUnavailable"] = True
            result[owner] = info
        return result, evidence


def verified_jobs(db, claims, now):
    """A worker starting alone cannot prove the managed payload was admitted."""
    found = {}
    rows = db.execute("""SELECT id,status,data FROM jobs WHERE status IN ('completed','failed')
        AND json_extract(data,'$.taskId') IN (SELECT value FROM json_each(?))
        ORDER BY json_extract(data,'$.endedAt') DESC""", (json.dumps(list(claims)),))
    for row in rows:
        job = json.loads(row["data"])
        task = job["taskId"]
        claim = claims[task]
        claimed = instant(claim.get("claimed_at"))
        if (task in found or row["id"] != job.get("id") or row["status"] != job.get("status")
                or not claimed or not claimed.timestamp() <= (job.get("startedAt") or 0) <= (job.get("endedAt") or 0) <= now
                or job.get("executionSessionId", job.get("threadId")) != claim["session_id"]
                or job.get("executionClaimEpoch", job.get("claimEpoch")) != claim.get("epoch")
                or not bound_jobs([job], claim) or job.get("completionIntent")
                or (job.get("resourceControl") or {}).get("sessionId") != claim["session_id"]):
            continue
        fact = execution_fact(job)
        if (fact["managedExecutionVerified"] and not fact["resourceControl"].get("noExecutionVerified")
                and fact["resourceControl"].get("exitCode") is not None):
            found[task] = {"jobId": job["id"], "jobEndedAt": job["endedAt"]}
    return found


def queue_window_source(queue_script=None):
    path = (Path(queue_script).resolve() if queue_script else
            Path(__file__).resolve().with_name("resource_queue.py"))
    try:
        return {"path": str(path), "sha256": sha256(path)}
    except OSError:
        return {"path": str(path), "sha256": None}


def queue_window(db, now, queue_script=None):
    def metadata(key):
        row = db.execute("SELECT data FROM meta WHERE key=?", (key,)).fetchone()
        return json.loads(row[0]) if row else {}

    snapshot, live = metadata("snapshot"), metadata("monitor")
    expected_source = queue_window_source(queue_script)
    recorded_source = live.get("resourceQueueSource")
    recorded_path = recorded_source.get("path") if isinstance(recorded_source, dict) else None
    recorded_sha = recorded_source.get("sha256") if isinstance(recorded_source, dict) else None
    if (not isinstance(recorded_path, str) or not recorded_path.strip()
            or not isinstance(recorded_sha, str) or not recorded_sha):
        source_status = "missing"
    elif not expected_source["sha256"]:
        source_status = "unavailable"
    elif (path_key(recorded_path) == path_key(expected_source["path"])
            and recorded_sha == expected_source["sha256"]):
        source_status = "match"
    else:
        source_status = "mismatch"
    fresh = (0 < snapshot.get("observedAt", 0) <= now <= snapshot.get("validUntil", 0)
             and live.get("status") == "running" and bool(live.get("generation"))
             and (snapshot.get("monitor") or {}).get("generation") == live["generation"])
    return live, fresh, expected_source, source_status


def unfinished_jobs(db):
    for row in db.execute("""SELECT id,status,data FROM jobs WHERE status IN
            ('queued','reserved','starting','launching','running','attention') ORDER BY id"""):
        job = json.loads(row["data"])
        if (row["status"] != job.get("status") or row["id"] != job.get("id")
                or (job.get("endedAt") and row["status"] != "attention")):
            raise ValueError(f"队列作业状态不一致 {row['id']}")
        yield job


def queue_snapshot(state, now, claims, *, queue_script=None):
    from claim_continuity import checkpoints, pending
    jobs = defaultdict(list)
    with closing(read_db(Path(state) / "queue.sqlite3")) as db:
        _, fresh, _, source_status = queue_window(db, now, queue_script)
        transfers = {i["request"]["taskId"] for i in pending(db)}
        records = {i["taskId"]: i for i in checkpoints(db) if i["taskId"] in claims}
        receipts = verified_jobs(db, claims, now)
        if not fresh or source_status != "match":
            return None, transfers, records, receipts, source_status
        for job in unfinished_jobs(db):
            jobs[job.get("taskId")].append(job)
    return jobs, transfers, records, receipts, source_status


def bound_jobs(jobs, claim):
    result = []
    for job in jobs:
        tree = job.get("recipientClaimWorktree") or job.get("claimWorktree") or job.get("cwd")
        start = instant(claim.get("claimed_at"))
        if ((job.get("recipientSessionId") or job.get("threadId")) != claim["session_id"]
                or (start and not job.get("recipientSessionId") and (job.get("createdAt") or 0) < start.timestamp())
                or job.get("recipientClaimEpoch", job.get("claimEpoch")) != claim.get("epoch")
                or path_key(tree) != path_key(claim["worktree"])):
            continue
        status = job["status"]
        if status == "running" and not job.get("startedAt"):
            status = "starting"
        result.append({"id": job["id"], "status": status, "startedAt": job.get("startedAt"),
                       "resources": job.get("resources", {}),
                       "waitReasons": [w["code"] for w in job.get("waitReasons") or []
                                       if isinstance(w, dict) and isinstance(w.get("code"), str)],
                       "attentionReason": job.get("attentionReason"), "settlementError": job.get("settlementError")})
    return result


def matches_checkpoint(record, claim, files, now):
    """Only a manually bound candidate can confirm the attribution of a file event."""
    candidate = record.get("candidate") or {}
    if (not files or record.get("automatic") or record.get("sessionId") != claim["session_id"]
            or record.get("epoch") != claim.get("epoch") or record.get("preparedBy") != claim["session_id"]
            or record.get("preparedAtEpoch") != claim.get("epoch") or record.get("worktree") != claim["worktree"]
            or candidate.get("worktree") != claim["worktree"] or not candidate.get("commit")
            or not isinstance(candidate.get("dirtyFiles"), dict)):
        return False
    for relative, digest in candidate.get("dirtyFiles", {}).items():
        try:
            path = (Path(claim["worktree"]) / relative).resolve()
            if (path in files and files[path].timestamp() <= (record.get("updatedAt") or 0) <= now.timestamp()
                    and path.is_file() and sha256(path) == digest):
                return head_commit(claim["worktree"]) == candidate["commit"]
        except subprocess.SubprocessError:
            return False
        except (OSError, ValueError):
            continue
    return False


def work_evidence(claim, run, plan, edits, record, receipt, now):
    detail, files = edits if run and edits else ({}, {})
    if receipt:
        return dict(detail, status="confirmed", source="managedReceipt", started=True, **receipt)
    if matches_checkpoint(record, claim, files, now):
        return dict(detail, status="confirmed", source="candidate", started=True,
                    candidate=record["candidate"]["commit"])
    if files:
        return dict(detail, status="worktree", source="file_change", started=None)
    if not detail:
        return {"status": "unknown", "source": None, "started": None}
    planned = bool(plan or run.get("progress", {}).get("planUpdatedAt"))
    return dict(detail, status="planned" if planned else "none", source="plan" if planned else None, started=False)


def classify(node, run, jobs, now, policy, blockers, plan):
    status = node["status"]
    live = (run or {}).get("progress", {})
    since = max(now - timedelta(minutes=policy["activityMinutes"]), instant(node["claim"].get("claimed_at")) or now,
                instant((run or {}).get("startedAt")) or now)
    def recent(value):
        at = instant(value)
        return at is not None and since <= at <= now

    phase = run.get("status") if run else None
    step = current(plan)
    active = phase == "running" and any(recent(t) for t in (
        run["startedAt"], live.get("lastActionAt"), live.get("lastEditAt"), live.get("planUpdatedAt"),
        (plan or {}).get("updatedAt")))
    if run:
        run["active"] = active
    if blockers or status == "blocked" or (plan or {}).get("blocker"):
        return "blocked"
    if status == "review_needed":
        return status
    if active:
        role = step["role"] if step else None
        if not role and live.get("stage") and recent(live["planUpdatedAt"]):
            role = policy["roles"][live["stageIndex"] - 1]
        if role and role != "development":
            return role
        if status == "in_progress" and recent(live.get("lastEditAt")):
            return "developing"
        return "active"
    states = {j["status"] for j in jobs}
    if "running" in states:
        return "executing"
    if "attention" in states:
        return "attention"
    if states:
        return "queued"
    if phase == "running":
        return "stale"
    if phase in {"waiting", "queued", "preparing", "starting"}:
        return "waiting"
    if phase in {"failed", "cancelled", "interrupted", "rolled_back"}:
        return "stopped"
    if phase == "completed":
        return "idle"
    return "unknown"


def project(forest, workspace, nodes, edges, *, now=None, config=None, t3=None):
    """Join a single Forest generation with bounded, read-only provider snapshots."""
    now = now or datetime.now(timezone.utc)
    facts, owners = {}, {}
    dependencies = forest.dependency_index(edges)
    for key, node in nodes.items():
        claim = node.get("claim")
        state = "closed" if node["status"] not in forest.OPEN_STATUSES else "unclaimed"
        if state != "closed" and claim:
            if not instant(claim.get("lease_expires_at")) or forest.claim_is_expired(claim, now):
                state = "expired"
            else:
                owners[key] = claim["session_id"]
        blockers = [d for d in dependencies.get(key, []) if nodes.get(d, {}).get("status") != "done"]
        if state == "unclaimed" and (blockers or node["status"] in ("blocked", "review_needed")):
            state = "blocked" if blockers else node["status"]
        facts[key] = {"claimed": key in owners, "state": state, "blockedBy": blockers}
    return project_claims(workspace, nodes, facts, owners, now, config=config, t3=t3)


def project_claims(workspace, nodes, facts, owners, now, *, config=None, t3=None):
    """Use the caller's Forest generation for both the project CLI and supervisor."""
    policy = {"activityMinutes": 15}
    warnings, runs, jobs, transfers = [], {}, {}, set()
    edits, records, receipts = {}, {}, {}
    transfer_unavailable = False
    if owners:
        claims = {k: nodes[k]["claim"] for k in owners}
        try:
            policy = settings(Path(config or workspace / CONFIG))
            db = t3 or Path.home() / ".t3/userdata/statev2.sqlite"
            runs, edits = sessions(db, workspace, policy.get("t3ProjectId"),
                                   {c["session_id"]: c for c in claims.values()}, policy["stages"], now)
        except READ_ERRORS as exc:
            warnings.append(f"T3 运行状态不可用（{exc}）")
        try:
            route = route_for(workspace)
            if route:
                jobs, transfers, records, receipts, monitor_source_status = queue_snapshot(
                    route["state"], now.timestamp(), claims, queue_script=route.get("queueScript"))
                if jobs is None:
                    jobs = {}
                    if monitor_source_status != "match":
                        warnings.append(f"队列监控脚本指纹{monitor_source_status}，暂不显示活动作业")
                    else:
                        warnings.append("队列监控快照已过期或停止，暂不显示活动作业")
        except READ_ERRORS as exc:
            transfer_unavailable = True
            warnings.append(f"队列状态不可用（{exc}）")
    uses = Counter(runs[s]["threadId"] for s in owners.values() if s in runs)
    for key, session in owners.items():
        node = nodes[key]
        claim = node["claim"]
        run = runs.get(session)
        reason = None
        if (key in transfers or node.get("claim_epoch") != claim.get("epoch")
                or (transfer_unavailable and claim.get("epoch") is not None)):
            facts[key].update(state="unknown", reason="认领交接待核对",
                              evidence={"status": "unknown", "source": None, "started": None})
            continue
        if not run:
            reason = "未唯一匹配当前会话"
        elif uses[run["threadId"]] > 1:
            run, reason = None, "同一会话持有多项认领"
        elif run["status"] == "running" and (not instant(run["startedAt"]) or instant(run["startedAt"]) > now
                                                or run["completedAt"]):
            run, reason = None, "运行时间与状态冲突"
        elif run["worktree"] and (path_key(run["worktree"]) != path_key(claim["worktree"])
                                  or (run["branch"] and run["branch"] != claim.get("branch"))):
            run, reason = None, "会话工作树或分支冲突"
        active = bound_jobs(jobs.get(key, []), claim)
        # A long-lived thread can claim a different task without starting a new run.
        if run:
            claimed = instant(claim.get("claimed_at"))
            live = run.get("progress", {})
            if claimed and (not instant(live.get("planUpdatedAt")) or instant(live.get("planUpdatedAt")) < claimed):
                live.update(steps=[], totalSteps=0, completedSteps=0, currentStep=None,
                            stage=None, stageIndex=None, planUpdatedAt=None)
            if claimed and run["status"] != "running" and (instant(run["completedAt"]) or
                    instant(run["startedAt"]) or claimed) < claimed:
                run, reason = None, "认领后暂无新一轮运行"
        plan = node.get("delivery_plan")
        if plan and plan.get("owner") != binding(claim):
            plan, reason = None, "原计划待接续"
        state = classify(node, run, active, now, policy, facts[key]["blockedBy"], plan)
        evidence = work_evidence(claim, run, plan, edits.get(session), records.get(key, {}), receipts.get(key), now)
        if run and run.get("progress") and not run["active"]:
            run["progress"].update(currentStep=None, stage=None, stageIndex=None)
        facts[key].update(state=state, run=run, jobs=active, reason=reason, evidence=evidence,
                          unmatchedJobs=len(jobs.get(key, [])) - len(active))
    return {"schemaVersion": 1, "observedAt": now.isoformat(), "warnings": warnings, "activity": facts}


def report(forest, workspace, nodes, edges, args, **sources):
    snapshot = project(forest, workspace, nodes, edges, **sources)
    facts = snapshot.pop("activity")
    from task_forest_delivery import project as project_delivery
    project_delivery(workspace, nodes)
    children, parents, progress = forest.derived_views(nodes, edges)
    rows = []
    if args.id and args.id not in nodes:
        raise ValueError(f"节点不存在 {args.id}")
    for key, fact in facts.items():
        node = nodes[key]
        claim = node.get("claim") or {}
        if (args.id and key != args.id) or (args.session_id and claim.get("session_id") != args.session_id):
            continue
        if not args.id and not args.state and not fact["claimed"] and not (args.include_expired and fact["state"] == "expired") and not (
                args.open and node["status"] in forest.OPEN_STATUSES):
            continue
        if not args.id and fact["state"] == "closed" and args.state != "closed":
            continue
        plan = node.get("delivery_plan") or {}
        owners = list(dict.fromkeys(event["owner"]["session_id"] for event in plan.get("history", [])))
        review = plan.get("acceptance")
        verdict = review["verdict"] if review else "pending" if plan else "unknown"
        needs_adoption = bool(plan and fact["claimed"] and plan.get("owner") != binding(claim))
        if review and node["status"] in forest.OPEN_STATUSES and (not fact["claimed"] or needs_adoption
                or not matches_candidate(claim["worktree"], review["candidate"], committed=True)):
            verdict = "historical"
        if (verdict == "PASS" and node.get("delivery_design") and node["status"] != "done"
                and not (node.get("delivery_evidence") or {}).get("reviewSha256")):
            verdict = "historical"
        rows.append({"id": key, "title": node["title"], "status": node["status"], "progress": progress[key],
                     "goal": node.get("purpose") or node.get("summary") or node["title"],
                     "criteria": node.get("acceptance_criteria", []), "contributors": owners,
                     "deliveryEvidence": node.get("delivery_evidence"), "deliveryDesign": node.get("delivery_design"),
                     "sourceSessions": node.get("source_sessions") or [],
                     "plan": plan or None, "reviewStatus": verdict, "nextAction": node.get("next_action"),
                     "planStatus": "adopt" if needs_adoption else "recorded" if plan else "missing",
                     "parent": parents.get(key), "childCount": len(children.get(key, [])),
                     "completedChildren": sum(nodes[k]["status"] == "done" for k in children.get(key, [])),
                     "claim": {k: claim.get(k) for k in ("session_id", "worktree", "branch", "epoch", "claimed_at",
                                                        "heartbeat_at", "lease_expires_at")} if claim else None,
                     "activity": fact})
    rows.sort(key=lambda r: (list(LABELS).index(r["activity"]["state"]), r["id"]))
    counts = Counter(row["activity"]["state"] for row in rows)
    evidence_counts = Counter(row["activity"]["evidence"]["status"] for row in rows if row["activity"]["claimed"])
    job_counts = Counter(j["status"] for r in rows for j in r["activity"].get("jobs", []))
    active = sum(bool((r["activity"].get("run") or {}).get("active")) for r in rows)
    selected = [r for r in rows if (not args.developing or r["activity"]["state"] == "developing")
                and (not args.needs_plan or (r["activity"]["claimed"] and r["planStatus"] != "recorded"))
                and (not args.active or (r["activity"].get("run") or {}).get("active"))
                and (not args.state or r["activity"]["state"] == args.state)]
    if (args.id or args.details) and selected:
        try:
            route = route_for(workspace)
            if route:
                # Reuse the workflow's receipt verifier. Keep history separate from live claim jobs.
                history = view(route, tasks={r["id"] for r in selected}, limit=5)["jobs"]
                for row in selected:
                    row["receipts"] = [{k: j.get(k) for k in ("jobId", "status", "sessionId", "exitCode",
                        "receiptVerified", "managedExecutionVerified", "receiptPath")} for j in history
                        if j["taskId"] == row["id"] and j.get("endedAt")]
        except READ_ERRORS as exc:
            snapshot["warnings"].append(f"历史回执不可用（{exc}）")
    return {**snapshot, "summary": {"claimed": sum(r["activity"]["claimed"] for r in rows),
            "active": active, "open": sum(n["status"] in forest.OPEN_STATUSES for n in nodes.values()),
            "developing": counts["developing"], "byState": dict(counts), "jobs": dict(job_counts),
            "byEvidence": dict(evidence_counts)},
            "nodes": [] if args.summary else selected}


def one_line(text):
    return " ".join(str(text).split())


def delivery_details(row):
    yield f"  目标 {one_line(row['goal'])}  ·  TF {row['status']}"
    if row["contributors"]:
        yield "  参与会话 " + "、".join(row["contributors"])
    elif row["sourceSessions"]:
        yield "  来源会话 " + "、".join(row["sourceSessions"])
    for item in row["criteria"]:
        yield f"  验收条件 {one_line(item)}"
    if row.get("deliveryDesign"):
        yield "  交付文件 " + "、".join(row["deliveryDesign"]["outputs"])
    evidence = row.get("deliveryEvidence")
    if evidence:
        yield f"  交付证据 {evidence['percent']}%  {evidence['reason']}  {evidence.get('candidate', '')}"
        for check in evidence.get("checks", []):
            state = "已核验" if check["verified"] else "待核验"
            yield f"  {state} {'、'.join(check['criteria'])}  {check.get('taskId', '')}  {check.get('jobId', '')}"
    plan = row["plan"]
    if plan:
        yield f"  节点计划 v{plan['revision']}  已完成 {plan['cursor']}/{len(plan['steps'])} 步  {percent(plan):g}%"
        for index, step in enumerate(plan["steps"]):
            label = "已完成" if index < plan["cursor"] else "当前" if index == plan["cursor"] else "待开始"
            if label == "当前" and row["planStatus"] == "adopt":
                label = "待接续"
            yield f"  [{label}] {step['stage']} · {one_line(step['task'])}  权重 {step['weight']}"
            yield f"    达成条件 {one_line(step['exit'])}"
        if plan.get("blocker"):
            yield f"  等待 {one_line(plan['blocker'])}"
        yield f"  Harness {plan['harness']['path']}  SHA256 {plan['harness']['sha256'][:12]}"
        if plan["resources"]:
            yield "  计划资源 " + "  ".join(f"{k}={v}" for k, v in plan["resources"].items())
        for e in plan["history"]:
            yield f"  {e['at']}  {e['owner']['session_id']}  {e['action']}  {one_line(e['detail'])}"
        for record in plan["reviews"]:
            yield f"  验收记录 {record['verdict']}  {record['reviewer']}  {record['model']}  {record['candidate']}"
            yield f"    {one_line(record['evidence'])}  {record['path']}"
    else:
        if row["activity"]["claimed"]:
            yield f"  待规划  tf plan {row['id']} --worktree \"{row['claim']['worktree']}\" --file PLAN.json"
        if row.get("nextAction"):
            yield f"  下一步 {one_line(row['nextAction'])}"
    for receipt in row.get("receipts", []):
        verified = "受管已核验" if receipt["managedExecutionVerified"] else "回执已核验" if receipt["receiptVerified"] else "未核验"
        yield f"  历史作业 {receipt['jobId']}  {receipt['status']}  {verified}"


def render(data, args):
    if args.json:
        return json.dumps(data, ensure_ascii=False, indent=2)
    summary = data["summary"]
    stamp = datetime.fromisoformat(data["observedAt"]).astimezone().strftime("%Y-%m-%d %H:%M:%S %z")
    lines = [f"全库未完成 {summary['open']}  ·  有效认领 {summary['claimed']}  ·  活跃 {summary['active']}  ·  开发中 {summary['developing']}  ·  {stamp}"]
    lines.extend(data["warnings"])
    if args.summary:
        lines.extend(f"{LABELS[k]} {v}" for k, v in summary["byState"].items() if k != "developing")
        lines.extend(f"作业{JOB_LABELS[k]} {v}" for k, v in summary["jobs"].items())
        lines.extend(f"{EVIDENCE_LABELS[k]} {v}" for k, v in summary["byEvidence"].items())
        return "\n".join(lines)
    for row in data["nodes"]:
        fact = row["activity"]
        claim, run = row["claim"] or {}, fact.get("run") or {}
        plan = run.get("progress") or {}
        owner = claim.get("session_id") or "—"
        if not claim and row["contributors"]:
            owner = "上次 " + row["plan"]["owner"]["session_id"]
        verdict = {"PASS": "已记录通过", "FAIL": "未通过", "unknown": "无记录", "pending": "待验收",
                   "historical": "历史记录"}[row["reviewStatus"]]
        lines.append(f"{row['id']}  {LABELS[fact['state']]}  节点 {row['progress']:g}%  验收 {verdict}  {owner[:13]}  {one_line(row['title'])}")
        parts = []
        delivery = row["plan"]
        if delivery:
            step = current(delivery)
            label = f"{step['stage']} · {one_line(step['task'])}" if step else "步骤已完成"
            prefix = "原计划" if row["planStatus"] == "adopt" else "节点"
            parts.append(f"{prefix} {delivery['cursor']}/{len(delivery['steps'])} 步 · {label}")
        elif fact["claimed"]:
            parts.append("未登记节点计划")
        if fact["blockedBy"]:
            parts.append("等待依赖 " + ", ".join(fact["blockedBy"]))
        if plan.get("totalSteps"):
            parts.append(f"本轮已完成 {plan['completedSteps']}/{plan['totalSteps']} 步")
            if run.get("active") and plan.get("currentStep"):
                if plan.get("stage"):
                    parts.append(f"阶段 {plan['stageIndex']}/{plan['stageCount']}")
                parts.append(one_line(plan["currentStep"]))
        elif plan.get("actionCounts"):
            parts.extend(f"{name} {plan['actionCounts'][k]}" for k, name in ACTIONS.items() if k in plan["actionCounts"])
        if run:
            label = RUN_LABELS.get(run["status"], "状态未知")
            parts.insert(0, f"第 {run['ordinal']} 轮 {label}" if run.get("ordinal") else "暂无运行")
            if run.get("progressUnavailable"):
                parts.append("本轮步骤不可用")
            elif not plan.get("totalSteps") and plan.get("lastActionAt"):
                last = instant(plan["lastActionAt"])
                if last:
                    parts.append(f"最近{ACTIONS[plan['lastAction']]} {last.astimezone():%H:%M:%S}")
        evidence = fact.get("evidence")
        if evidence:
            parts.append(EVIDENCE_LABELS[evidence["status"]])
            if evidence.get("claimEdits"):
                parts.append(f"工作树修改 本轮 {evidence['currentRunEdits']} 次，认领后 {evidence['claimEdits']} 次"
                             f"（{evidence['editRuns']} 轮，{evidence['fileCount']} 个文件）")
        if fact.get("reason"):
            parts.append(fact["reason"])
        jobs = fact.get("jobs", [])
        if jobs:
            parts.extend(f"作业{JOB_LABELS[k]} × {v}" for k, v in Counter(j['status'] for j in jobs).items())
        if fact.get("unmatchedJobs"):
            parts.append(f"归属不符的作业 × {fact['unmatchedJobs']}")
        if parts:
            lines.append("  " + " · ".join(parts))
        if args.id or args.details:
            lines.extend(delivery_details(row))
            if row["parent"]:
                lines.append(f"  父节点 {row['parent']}")
            if row["childCount"]:
                lines.append(f"  子节点已完成 {row['completedChildren']}/{row['childCount']}")
            if claim:
                lines.extend([f"  会话 {owner}  租约到期 {claim['lease_expires_at']}",
                              f"  领取 {claim['claimed_at']}  最近续租 {claim.get('heartbeat_at') or '—'}",
                              f"  工作树 {claim['worktree']}  分支 {claim['branch'] or '—'}  epoch {claim['epoch']}"])
            if evidence:
                if evidence.get("lastEditAt"):
                    lines.append(f"  认领后最近工作树修改 {evidence['lastEditAt']}")
                if evidence.get("otherEdits"):
                    lines.append(f"  未归入工作树的修改 {evidence['otherEdits']} 次")
                if evidence.get("jobId"):
                    lines.append(f"  受管执行回执 {evidence['jobId']}")
                if evidence.get("candidate"):
                    lines.append(f"  检查点文件与候选相符 {evidence['candidate']}")
            if run.get("startedAt"):
                lines.append(f"  本轮开始 {run['startedAt']}  结束 {run['completedAt'] or '—'}")
            for step in plan.get("steps", []):
                label = STEP_LABELS.get(step["status"], "未知")
                if step["status"] == "running" and not run.get("active"):
                    label = "上次进行到"
                lines.append(f"  [{label}] {one_line(step['text'])}")
            if plan.get("lastActionAt"):
                lines.append(f"  最近操作 {ACTIONS[plan['lastAction']]}  {plan['lastActionAt']}")
            for job in jobs:
                wait = job.get("settlementError") or job["attentionReason"] or ", ".join(dict.fromkeys(job["waitReasons"]))
                budget = job["resources"].get("memoryMiB", "—")
                lines.append(f"  {JOB_LABELS[job['status']]}  {job['id']}  内存 {budget} MiB  {wait}".rstrip())
    return "\n".join(lines)


def dispatch_queue(state, now, queue_script=None):
    """Read occupancy and ownership changes in one SQLite read transaction."""
    from claim_continuity import checkpoints, pending
    import psutil

    with closing(read_db(Path(state) / "queue.sqlite3")) as db:
        monitor, fresh, expected_source, source_status = queue_window(db, now, queue_script)
        try:
            live = (fresh and abs(psutil.Process(monitor["pid"]).create_time() - monitor["createdAt"]) < 0.001)
        except (KeyError, TypeError, ValueError, psutil.Error):
            live = False
        jobs, waiting = [], defaultdict(set)
        for job in unfinished_jobs(db):
            reasons = job.get("waitReasons") or []
            for reason in reasons:
                for holder in reason.get("activeJobs", []):
                    waiting[holder].add(job["id"])
            original = job.get("threadId") or job.get("sessionId")
            jobs.append(dict(id=job["id"], taskId=job.get("taskId"), status=job["status"],
                             owner=job.get("owner"), threadId=job.get("threadId"), sessionId=job.get("sessionId"),
                             executionSessionId=job.get("executionSessionId") or original,
                             executionClaimEpoch=job.get("executionClaimEpoch", job.get("claimEpoch")),
                             recipientSessionId=job.get("recipientSessionId") or original,
                             recipientClaimEpoch=job.get("recipientClaimEpoch", job.get("claimEpoch")),
                             recipientClaimWorktree=job.get("recipientClaimWorktree") or job.get("claimWorktree"),
                             reasons=[r["code"] for r in reasons], error=job.get("settlementError") or
                             job.get("attentionReason")))
        for job in jobs:
            if job["status"] != "queued":
                job["waitingJobs"] = sorted(waiting[job["id"]])
        return dict(monitor=monitor, monitorFresh=live,
                    expectedResourceQueueSource=expected_source, monitorSourceStatus=source_status,
                    monitorSourceMatches=source_status == "match",
                    dispatchEnabled=live and source_status == "match" and monitor.get("dispatch") is True,
                    jobs=jobs, transfers=sorted(i["request"]["taskId"] for i in pending(db)),
                    paused=sorted(c["taskId"] for c in checkpoints(db) if c.get("paused")))


def dispatch_report(forest, nodes, edges, queue, now):
    """Prioritize checks for the coordinator. This view cannot grant a claim."""
    children, _, progress = forest.derived_views(nodes, edges)
    todos = forest.build_todos(nodes, edges, progress)
    downstream, jobs = defaultdict(set), defaultdict(list)
    for item in todos:
        for dep in item["blocked_by"]:
            downstream[dep].add(item["id"])
    for job in queue["jobs"]:
        jobs[job["taskId"]].append(job)

    def impact(key):
        seen, todo = {key}, [key]
        while todo:
            for child in downstream[todo.pop()] - seen:
                seen.add(child)
                todo.append(child)
        return len(seen) - 1

    rows = []
    for item in todos:
        key = item["id"]
        node = nodes[key]
        claim = node.get("claim") or {}
        lease = instant(claim.get("lease_expires_at"))
        owner = ("none" if not claim else "invalid" if not lease else "expired" if lease <= now else "current")
        waiting = jobs[key]
        summary = node.get("summary") or ""
        if (key in queue["paused"] or "【用户暂缓】" in summary
                or (node.get("acceptance_deferral") or {}).get("status") == "deferred"):
            action = "paused"
        elif key in queue["transfers"] or owner == "invalid":
            action = "check_claim"
        elif any(j["status"] == "attention" for j in waiting):
            action = "settle"
        elif any(j["status"] != "queued" for j in waiting):
            action = "executing"
        elif waiting:
            action = "check_queue_owner" if owner != "current" or any(
                code.startswith("claim_") for j in waiting for code in j["reasons"]) else "queued"
        elif owner == "current":
            action = "follow_owner"
        elif item["blocked_by"]:
            action = "dependency"
        elif not item["ready"] or (node.get("delivery_plan") or {}).get("blocker"):
            action = "check_blocker"
        elif children.get(key):
            action = "check_parent" if all(nodes[c]["status"] == "done" for c in children[key]) else "children"
        elif item["status"] == "review_needed":
            action = "review"
        elif not queue["dispatchEnabled"]:
            action = "check_monitor"
        elif claim and (not claim.get("worktree") or not Path(claim["worktree"]).is_dir()):
            action = "check_worktree"
        else:
            action = "check_handoff" if claim else "check_new"
        rows.append(dict(id=key, title=item["title"], action=action, claim=owner, blockedBy=item["blocked_by"],
                         claimSessionId=claim.get("session_id"), claimEpoch=claim.get("epoch"),
                         claimWorktree=claim.get("worktree"),
                         downstream=impact(key), jobs=len(waiting)))
    rows.sort(key=lambda r: (-r["downstream"], r["id"]))
    return dict(schemaVersion=1, observedAt=now.isoformat(), queue=queue,
                actions=Counter(r["action"] for r in rows), nodes=rows)


def options(parser):
    parser.add_argument("id", nargs="?", help="展开一个节点的本轮计划和作业")
    parser.add_argument("--session-id")
    parser.add_argument("--include-expired", action="store_true")
    parser.add_argument("--open", action="store_true", help="包括尚未领取的全部未完成节点")
    view = parser.add_mutually_exclusive_group()
    view.add_argument("--developing", action="store_true", help="仅看本轮运行中的开发会话")
    view.add_argument("--summary", action="store_true", help="只看状态计数")
    view.add_argument("--dispatch", action="store_true", help="全库调度诊断，按下游依赖数排列，不执行派发")
    view.add_argument("--active", action="store_true", help="仅看有近期活动的运行会话")
    view.add_argument("--needs-plan", action="store_true", help="查看已领取且待登记或待接续计划的节点")
    view.add_argument("--state", choices=LABELS, help="按活动状态筛选")
    parser.add_argument("--details", action="store_true", help="展开每个节点")
    parser.add_argument("--json", action="store_true")


def command(forest, args, **sources):
    workspace = forest.resolve_workspace(args.workspace)
    store = forest.Store(workspace, forest.state_root(workspace, args.root))
    _, nodes, edges = store.load_readonly(allow_repair=False)
    if getattr(args, "dispatch", False):
        if args.id or args.session_id:
            raise ValueError("--dispatch 查看全库，请去掉节点和会话筛选")
        route = route_for(workspace)
        if not route:
            raise ValueError("当前工作区未注册共享队列")
        now = datetime.now(timezone.utc)
        queue = dispatch_queue(route["state"], now.timestamp(), queue_script=route.get("queueScript"))
        data = dispatch_report(forest, nodes, edges, queue, now)
        if args.json:
            print(json.dumps(data, ensure_ascii=False))
        else:
            print("调度监控可用" if queue["dispatchEnabled"] else "调度监控不可用，先核对进程与快照")
            for job in queue["jobs"]:
                if job["status"] != "queued":
                    print(job["taskId"], job["id"], job["status"], job["error"] or "",
                          "执行会话", job["executionSessionId"] or job["owner"] or "未知",
                          "接收会话", job["recipientSessionId"] or "未知", "等待作业", len(job["waitingJobs"]))
            for row in data["nodes"]:
                print(row["id"], row["action"], "下游", row["downstream"], "作业", row["jobs"], row["title"])
        return 0
    data = report(forest, workspace, nodes, edges, args, **sources)
    print(render(data, args))
    return 0


if __name__ == "__main__":
    # Resolve the CLI from this installed runtime.
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import task_forest
    import task_forest_plan
    if sys.argv[1:2] and sys.argv[1] in {"work", "checkpoint", "reassign"}:
        cli = task_forest.build_parser()
        args = cli.parse_args(sys.argv[1:])
        args.workspace = args.workspace or str(Path.cwd())
        try:
            if sys.argv[1] == "checkpoint":
                from continuation_checkpoint import cmd_checkpoint
                sys.exit(cmd_checkpoint(args, forest=task_forest))
            sys.exit(args.func(args))
        except READ_ERRORS as exc:
            cli.error(str(exc))
    if sys.argv[1:2] == ["claim"]:
        cli = task_forest.build_parser()
        args = cli.parse_args(sys.argv[1:])
        args.workspace = args.workspace or str(Path.cwd())
        try:
            args.skip_hint = True
            result = task_forest.cmd_claim(args)
        except READ_ERRORS as exc:
            cli.error(str(exc))
        try:
            root = task_forest.resolve_workspace(args.workspace)
            store = task_forest.Store(root, task_forest.state_root(root, args.root))
            if not getattr(args, "checkpoint_captured", False):
                from continuation_checkpoint import capture_plan
                capture_plan(store, root, args.id, args.lock_timeout)
            task_forest_plan.claim_hint(root, store.load_readonly(allow_repair=False)[1][args.id])
        except READ_ERRORS:
            print(f"已领取，接续记录待核对。请用 tf work --task-id {args.id} 查询。")
        sys.exit(result)
    planning = sys.argv[1:2] == ["plan"]
    parser = argparse.ArgumentParser(description="查看认领和进度。用 claim、plan、work、checkpoint、reassign 加 --help 查看接续命令。")
    task_forest.add_common(parser)
    (task_forest_plan.options if planning else options)(parser)
    parser.set_defaults(workspace=str(Path.cwd()))
    try:
        args = parser.parse_args(sys.argv[2:] if planning else sys.argv[1:])
        handler = task_forest_plan.command if planning else command
        sys.exit(handler(task_forest, args, config=Path(args.workspace) / CONFIG))
    except (OSError, sqlite3.Error, ValueError, TypeError, KeyError) as exc:
        parser.error(str(exc))

"""Isolated Forest generations, T3 sessions, queue snapshots and plan transitions."""

import argparse
from contextlib import closing
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import install_workflow
import task_forest_activity as activity
import task_forest_plan as plans


HERE = Path(__file__).resolve().parent
SKILL = Path(os.environ.get("TASK_FOREST_TEST_SKILL", Path(__file__).resolve().parents[1] / "skills/task-forest"))
POLICY = plans.settings(HERE / plans.CONFIG.name)
NOW = datetime(2026, 12, 13, 12, tzinfo=timezone.utc)
STAMP = NOW.isoformat()
OLD = (NOW - timedelta(hours=1)).isoformat()
SPEC = "harness/specs/tasks/isolated.md"


def write(path, data):
    path.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
    return path


class Fixture(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.config = self.root / plans.CONFIG
        self.config.parent.mkdir(parents=True)
        self.config.write_bytes((HERE / plans.CONFIG.name).read_bytes())
        (self.root / SPEC).parent.mkdir(parents=True)
        (self.root / SPEC).write_text("isolated", encoding="utf-8")
        self.claim = dict(session_id="owner", worktree=str(self.root), branch="dev", claimed_at=OLD,
                          lease_expires_at=(NOW + timedelta(minutes=1)).isoformat())
        self.node = dict(id="TF-0001", claim=self.claim, status="in_progress", title="开发")
        self.spec = dict(goal="测试计划", harness=SPEC, resources={"memoryMiB": 128}, steps=[
            dict(stage="开发", task="实现", exit="测试通过", weight=2),
            dict(stage="独立验收", task="复核", exit="PASS"),
            dict(stage="合入", task="核对 main", exit="回读提交")])
        self.file = write(self.root / "plan.json", self.spec)


class PlanTests(Fixture):
    def setUp(self):
        super().setUp()
        self.owner = plans.binding(self.claim)
        self.transition("--file", self.file)

    def transition(self, flag, value, revision=None):
        old = self.node.get("delivery_plan", {})
        parser = argparse.ArgumentParser()
        plans.options(parser)
        rev = old.get("revision", 0) if revision is None else revision
        args = parser.parse_args([self.node["id"], "--worktree", str(self.root), "--revision", str(rev), flag, str(value)])
        self.node["delivery_plan"] = plans.mutate(self.node, self.owner, args, POLICY, STAMP)
        return self.node["delivery_plan"]

    def test_revision_block_resume_and_transfer(self):
        self.transition("--block", "等待队列")
        for flag, value in [("--advance", "跳过"), ("--revise", self.file)]:
            with self.assertRaises(ValueError):
                self.transition(flag, value)
        self.transition("--resume", "队列已恢复")
        with self.assertRaises(ValueError):
            self.transition("--advance", "重复", 1)
        self.owner = dict(self.owner, session_id="next", epoch=2)
        with self.assertRaises(ValueError):
            self.transition("--advance", "未接续")
        self.transition("--adopt", "核对进度")
        plan = self.transition("--advance", "已通过")
        self.assertEqual(plans.percent(plan), 50)
        self.assertEqual([plan["history"][n]["owner"]["session_id"] for n in (0, -1)], ["owner", "next"])
        with self.assertRaises(ValueError):
            self.transition("--advance", "自验")
        self.assertEqual(plans.percent(self.transition("--revise", self.file)), 0)

    @patch.object(plans, "candidate", return_value="a" * 40)
    @patch.object(subprocess, "check_output", return_value=b"")
    def test_independent_review_and_rework(self, status, head):
        self.transition("--advance", "完成")
        report = dict(taskId="TF-0001", reviewer="owner", candidate="a" * 40, model="fixture", verdict="PASS", evidence="ok")
        def record(**values):
            return self.transition("--review", write(self.root / "review.json", dict(report, **values)))
        for invalid in [{}, dict(reviewer="peer", candidate="b" * 40), dict(reviewer="peer", taskId="TF-0002")]:
            with self.assertRaises(ValueError):
                record(**invalid)
        status.return_value = b" M file"
        with self.assertRaises(ValueError):
            record(reviewer="peer")
        status.return_value = b""
        self.assertEqual(record(reviewer="peer", verdict="FAIL")["cursor"], 0)
        self.transition("--advance", "修复")
        plan = record(reviewer="peer")
        self.assertEqual([r["verdict"] for r in plan["reviews"]], ["FAIL", "PASS"])
        head.return_value = "c" * 40
        with self.assertRaises(ValueError):
            self.transition("--advance", "错误候选")
        self.owner = dict(self.owner, session_id="next")
        adopted = self.transition("--adopt", "核对")
        self.assertNotIn("acceptance", adopted)
        self.assertEqual(plans.current(adopted)["role"], "review")

    def test_invalid_spec_and_resources(self):
        for override in [dict(harness="plan.json"), dict(resources={"memoryMiB": True}), dict(steps=[]),
                         dict(steps=[dict(self.spec["steps"][0], weight=0)])]:
            with self.assertRaises(ValueError):
                plans.create(dict(self.spec, **override), POLICY, self.owner)
        with self.assertRaises(ValueError):
            plans.settings(write(self.config, {"stages": ["开发", "开发"]}))

    @patch.object(subprocess, "run")
    def test_submit_uses_claim_and_budget(self, run):
        args = argparse.Namespace(bind=["plan.json"], submit=["python", "-V"])
        plan = self.node["delivery_plan"]
        plan["owner"]["epoch"] = 7
        run.return_value = subprocess.CompletedProcess([], 0, b"submit --session-id")
        with self.assertRaisesRegex(ValueError, "--claim-epoch"):
            plans.submit({"queueScript": "queue.py", "state": "db"}, self.node["id"], plan, args)
        self.assertEqual(run.call_count, 1)
        self.assertEqual(run.call_args.args[0][-2:], ["submit", "--help"])
        run.return_value = subprocess.CompletedProcess([], 0, b"submit --claim-epoch")
        plans.submit({"queueScript": "queue.py", "state": "db"}, self.node["id"], plan, args)
        argv = run.call_args.args[0]
        for key, value in [("--task-id", self.node["id"]), ("--claim-epoch", "7"), ("--session-id", "owner"),
                           ("--memory-mib", "128"), ("--worktree", str(self.root)), ("--bind", str(self.root / SPEC))]:
            self.assertEqual(argv[argv.index(key) + 1], value)
        self.assertEqual(argv[-3:], ["--", "python", "-V"])


class ProjectionTests(Fixture):
    def setUp(self):
        super().setUp()
        self.db = self.root / "t3.sqlite"
        with closing(sqlite3.connect(self.db)) as db, db:
            db.executescript("""
                CREATE TABLE projection_projects(project_id,workspace_root,archived_at,deleted_at);
                CREATE TABLE orchestration_v2_projection_threads(thread_id,project_id,active_provider_thread_id,
                    payload_json,archived_at,deleted_at);
                CREATE TABLE orchestration_v2_projection_provider_threads(provider_thread_id,payload_json);
                CREATE TABLE orchestration_v2_projection_runs(thread_id,run_id,provider_thread_id,ordinal,status,
                    completed_at,payload_json);
                CREATE TABLE orchestration_v2_projection_turn_items(thread_id,run_id,type,status,ordinal,updated_at,payload_json);
                INSERT INTO orchestration_v2_projection_threads VALUES ('t','p','a','{}',NULL,NULL);
                INSERT INTO orchestration_v2_projection_turn_items VALUES ('t','old','file_change','completed',1,'2026-12-13T12:00:00Z','{}');
            """)
            db.execute("INSERT INTO projection_projects VALUES ('p',?,NULL,NULL)", (str(self.root),))
            ref = dict(nativeThreadRef=dict(strength="strong", driver="codex", nativeId="owner"))
            db.execute("INSERT INTO orchestration_v2_projection_provider_threads VALUES ('a',?)", (json.dumps(ref),))
            db.execute("INSERT INTO orchestration_v2_projection_runs VALUES ('t','new','a',2,'running',NULL,?)",
                       (json.dumps(dict(startedAt=OLD)),))
        sys.path.append(str(SKILL / "scripts"))
        self.addCleanup(sys.path.pop)
        import task_forest
        self.forest = task_forest
        self.nodes = {self.node["id"]: self.node}
        self.edges = {}
        self.route = None

    def query(self):
        with patch.object(activity, "route_for", return_value=self.route):
            return activity.project(self.forest, self.root, self.nodes, self.edges, now=NOW, t3=self.db)

    def fact(self):
        return self.query()["activity"][self.node["id"]]

    def item(self, kind, data=None, at=STAMP):
        with closing(sqlite3.connect(self.db)) as db, db:
            db.execute("INSERT INTO orchestration_v2_projection_turn_items VALUES ('t','new',?,'completed',2,?,?)",
                       (kind, at, json.dumps(data or {})))

    def test_run_scope_liveness_stage_and_lease(self):
        self.assertEqual(self.fact()["state"], "stale")
        self.item("command_execution")
        self.assertEqual(self.fact()["state"], "active")
        self.item("file_change", {"fileName": str(self.file)})
        fact = self.fact()
        self.assertEqual(fact["state"], "developing")
        self.assertEqual(fact["evidence"]["status"], "worktree")
        self.assertIsNone(fact["evidence"]["started"])
        self.item("todo_list", {"steps": [{"status": "completed", "text": "开发"}, {"status": "running", "text": "[自检] 跑测试"}]})
        fact = self.fact()
        self.assertEqual(fact["state"], "verification")
        self.assertEqual(fact["run"]["progress"]["completedSteps"], 1)
        self.node["status"] = "blocked"
        self.assertEqual(self.fact()["state"], "blocked")
        self.claim["lease_expires_at"] = STAMP
        self.assertEqual(self.fact()["state"], "expired")
        self.node["status"] = "done"
        self.assertEqual(self.fact()["state"], "closed")

    def test_supervisor_and_project_agree_on_claim_evidence(self):
        import task_forest_dispatch as dispatch
        self.item("file_change", {"fileName": str(self.file)})
        snapshot = ({}, [dict(self.claim, id=self.node["id"])], [], [self.node])
        supervisor = argparse.Namespace(WORKSPACE=self.root, T3=self.db)
        result = dispatch.work_evidence(snapshot, supervisor, now=NOW)
        row = result["rows"][0]
        self.assertEqual(result["byStatus"], {"worktree": 1})
        self.assertEqual(row, dict(self.fact()["evidence"], taskId=self.node["id"], reason=None))

    def test_plan_and_heartbeat_are_not_development(self):
        self.claim["heartbeat_at"] = STAMP
        self.assertEqual(self.fact()["state"], "stale")
        self.item("todo_list", {"steps": [{"text": "[开发] 实现", "status": "running"}]})
        self.assertEqual(self.fact()["state"], "active")
        plan = plans.create(self.spec, POLICY, plans.binding(self.claim))
        plan["updatedAt"] = STAMP
        self.node["delivery_plan"] = plan
        fact = self.fact()
        self.assertEqual(fact["state"], "active")
        self.assertEqual(fact["evidence"]["status"], "planned")
        self.assertFalse(fact["evidence"]["started"])
        self.item("file_change", {"fileName": str(self.file)})
        self.assertEqual(self.fact()["state"], "developing")
        plan["steps"][0]["role"] = "planning"
        self.assertEqual(self.fact()["state"], "planning")
        self.assertEqual(self.fact()["evidence"]["currentRunEdits"], 1)

    def test_edits_are_scoped_to_claim_thread_provider_and_worktree(self):
        self.claim["claimed_at"] = (NOW - timedelta(minutes=30)).isoformat()
        self.item("file_change", {"fileName": str(self.file)}, OLD)
        self.item("file_change", {"fileName": str(self.file)}, (NOW + timedelta(hours=2)).isoformat())
        for path in (str(self.root / ".." / "external"), str(self.root) + "2/file", "relative.txt", None):
            self.item("file_change", {"fileName": path})
        with closing(sqlite3.connect(self.db)) as db, db:
            for run, provider, status in [("old", "a", "completed"), ("foreign", "b", "completed"),
                                          ("rollback", "a", "rolled_back")]:
                db.execute("INSERT INTO orchestration_v2_projection_runs VALUES ('t',?,?,1,?,?,?)",
                           (run, provider, status, STAMP, json.dumps(dict(startedAt=OLD))))
                data = dict(changes=[dict(path=str(self.file)), dict(path=str(self.root / "other.md"))])
                db.execute("INSERT INTO orchestration_v2_projection_turn_items VALUES "
                           "('t',?,'file_change','completed',3,?,?)", (run, STAMP, json.dumps(data)))
        fact = self.fact()
        self.assertEqual(fact["state"], "active")
        self.assertEqual(fact["run"]["progress"]["actionCounts"], {"file_change": 4})
        self.assertIsNone(fact["run"]["progress"]["lastEditAt"])
        proof = fact["evidence"]
        self.assertEqual((proof["currentRunEdits"], proof["claimEdits"], proof["fileCount"]), (0, 1, 2))
        self.assertEqual((proof["editRuns"], proof["lastEditAt"], proof["otherEdits"]), (1, STAMP, 5))
        self.item("file_change", {"fileName": str(self.file)})
        self.assertEqual(self.fact()["evidence"]["editRuns"], 2)
        self.claim["session_id"] = "owne"
        self.assertEqual(self.fact()["evidence"]["status"], "unknown")

    @patch.object(activity, "head_commit", return_value="a" * 40)
    def test_manual_checkpoint_can_confirm_matching_edits(self, head):
        self.item("file_change", {"fileName": str(self.file)})
        self.route = {"state": str(self.root)}
        record = dict(taskId="TF-0001", sessionId="owner", preparedBy="owner", epoch=1, preparedAtEpoch=1,
                      worktree=str(self.root), updatedAt=NOW.timestamp(),
                      candidate=dict(worktree=str(self.root), commit="a" * 40,
                                     dirtyFiles={self.file.name: activity.sha256(self.file)}))
        self.node["claim_epoch"] = self.claim["epoch"] = 1
        with closing(sqlite3.connect(self.root / "queue.sqlite3")) as db:
            db.executescript("CREATE TABLE meta(key,data); CREATE TABLE jobs(id,status,data);"
                             "CREATE TABLE claim_checkpoints(task PRIMARY KEY, data);")
            def proof(**override):
                with db:
                    db.execute("INSERT OR REPLACE INTO claim_checkpoints VALUES ('TF-0001',?)",
                               (json.dumps(dict(record, **override)),))
                return self.fact()["evidence"]
            for override in [dict(epoch=2), dict(preparedAtEpoch=0), dict(automatic=True),
                             dict(updatedAt=NOW.timestamp()-1), dict(preparedBy="original")]:
                self.assertEqual(proof(**override)["status"], "worktree")
            self.assertEqual(proof()["status"], "confirmed")
            self.assertTrue(proof()["started"])
            head.return_value = "b" * 40
            self.assertEqual(proof()["status"], "worktree")
            head.return_value = "a" * 40
            self.file.write_text("changed", encoding="utf-8")
            self.assertEqual(proof()["status"], "worktree")

    @patch.object(activity, "execution_fact")
    def test_only_managed_execution_for_current_claim_confirms_start(self, execution):
        self.route = {"state": str(self.root)}
        job = dict(id="job", taskId="TF-0001", status="failed", createdAt=NOW.timestamp(),
                   threadId="owner", cwd=str(self.root), resourceControl={"memoryMiB": 8, "sessionId": "owner"},
                   startedAt=NOW.timestamp(), endedAt=NOW.timestamp())
        with closing(sqlite3.connect(self.root / "queue.sqlite3")) as db, db:
            db.executescript("CREATE TABLE meta(key,data); CREATE TABLE jobs(id,status,data);")
            db.execute("INSERT INTO jobs VALUES ('job','failed',?)", (json.dumps(job),))
        execution.return_value = dict(managedExecutionVerified=True, resourceControl=dict(exitCode=1))
        self.assertEqual(self.fact()["evidence"]["jobId"], "job")
        execution.return_value["resourceControl"]["noExecutionVerified"] = True
        self.assertEqual(self.fact()["evidence"]["status"], "none")
        execution.return_value = dict(managedExecutionVerified=False)
        self.assertEqual(self.fact()["evidence"]["status"], "none")
        execution.reset_mock()
        self.node["claim_epoch"] = self.claim["epoch"] = 2
        self.assertEqual(self.fact()["evidence"]["status"], "none")
        execution.assert_not_called()

    def test_report_keeps_work_evidence_separate_from_liveness(self):
        self.item("file_change", {"fileName": str(self.file)})
        with closing(sqlite3.connect(self.db)) as db, db:
            db.execute("UPDATE orchestration_v2_projection_runs SET status='interrupted', completed_at=?", (STAMP,))
        parser = argparse.ArgumentParser()
        activity.options(parser)
        args = parser.parse_args(["--details"])
        with patch.object(activity, "route_for", return_value=None):
            data = activity.report(self.forest, self.root, self.nodes, self.edges, args, now=NOW, t3=self.db)
        self.assertEqual(data["summary"]["byEvidence"], {"worktree": 1})
        self.assertEqual(data["summary"]["developing"], 0)
        rendered = activity.render(data, args)
        self.assertIn("本轮异常结束", rendered)
        self.assertIn("认领后 1 次", rendered)
        self.assertIn("归属待核对", rendered)

    def test_ambiguous_stopped_and_missing(self):
        self.item("file_change")
        self.nodes["TF-0002"] = dict(self.node, id="TF-0002")
        self.assertEqual(self.fact()["state"], "unknown")
        del self.nodes["TF-0002"]
        with closing(sqlite3.connect(self.db)) as db, db:
            db.execute("UPDATE orchestration_v2_projection_runs SET status='interrupted'")
        self.assertEqual(self.fact()["state"], "stopped")
        self.db = self.root / "absent.sqlite"
        self.assertEqual(self.fact()["state"], "unknown")
        self.assertTrue(self.query()["warnings"])
        self.assertFalse(self.db.exists())

    def test_previous_claim_plan_and_dependencies(self):
        self.item("todo_list", {"steps": [{"status": "running", "text": "[开发] 之前的工作"}]}, OLD)
        self.item("command_execution")
        self.claim["claimed_at"] = (NOW - timedelta(minutes=2)).isoformat()
        self.assertEqual(self.fact()["run"]["progress"]["totalSteps"], 0)
        self.assertEqual(self.fact()["state"], "active")
        self.edges["edge"] = {"type": "depends_on", "from": "TF-0001", "to": "TF-0002"}
        self.nodes["TF-0002"] = dict(id="TF-0002", status="ready")
        self.assertEqual(self.fact()["blockedBy"], ["TF-0002"])
        self.assertEqual(self.fact()["state"], "blocked")
        self.nodes["TF-0002"]["status"] = "done"
        self.assertEqual(self.fact()["state"], "active")

    def test_monitor_and_jobs(self):
        self.route = {"state": str(self.root)}
        path = self.root / "queue.sqlite3"
        job = dict(id="one", threadId="owner", taskId=self.node["id"], cwd=str(self.root), status="queued",
                   createdAt=NOW.timestamp(), waitReasons=[{"code": "heavy_slot"}])
        with closing(sqlite3.connect(path)) as db, db:
            db.executescript("CREATE TABLE meta(key,data); CREATE TABLE jobs(id,status,data);")
            db.execute("INSERT INTO meta VALUES ('monitor',?)", (json.dumps(dict(status="running", generation="a",
                       resourceQueueSource=activity.queue_window_source())),))
            db.execute("INSERT INTO jobs VALUES ('one','queued',?)", (json.dumps(job),))
        self.assertTrue(self.query()["warnings"])
        self.assertEqual(self.fact()["state"], "stale")
        with closing(sqlite3.connect(path)) as db, db:
            snap = dict(observedAt=NOW.timestamp()-1, validUntil=NOW.timestamp()+1, monitor=dict(generation="a"))
            db.execute("INSERT INTO meta VALUES ('snapshot',?)", (json.dumps(snap),))
        self.assertEqual(self.fact()["state"], "queued")
        self.assertEqual(self.fact()["jobs"][0]["waitReasons"], ["heavy_slot"])
        for mismatch in [dict(threadId="prior"), dict(claimEpoch=9), dict(cwd="elsewhere"), dict(createdAt=1)]:
            self.assertFalse(activity.bound_jobs([dict(job, **mismatch)], self.claim))
        self.node["claim_epoch"] = 3
        self.assertEqual(self.fact()["state"], "unknown")

    def test_transfer_unavailable_and_owner_tree_mismatch(self):
        self.item("file_change")
        self.node["claim_epoch"] = self.claim["epoch"] = 4
        self.route = {"state": str(self.root / "missing")}
        self.assertEqual(self.fact()["state"], "unknown")
        self.assertTrue(self.query()["warnings"])
        self.route = None
        with closing(sqlite3.connect(self.db)) as db, db:
            db.execute("UPDATE orchestration_v2_projection_threads SET payload_json=?",
                       (json.dumps({"worktreePath": str(self.root / "other")}),))
        self.assertEqual(self.fact()["state"], "unknown")
        self.assertIn("工作树", self.fact()["reason"])


class InstalledTests(Fixture):
    def test_bundled_entry_ignores_an_older_home_skill(self):
        home = self.root / "home"
        scripts = home / ".codex/skills/task-forest/scripts"
        scripts.mkdir(parents=True)
        (scripts / "continuation_checkpoint.py").write_text("# older adapter without summaries", encoding="utf-8")
        (scripts / "task_forest.py").write_text(
            "from continuation_checkpoint import summaries\n"
            "import sys\n"
            "print(summaries.__module__)\n"
            "sys.exit(0)\n", encoding="utf-8")
        result = subprocess.run([sys.executable, "-B", str(SKILL / "scripts/task_forest_activity.py"), "--help"],
                                capture_output=True, encoding="utf-8", timeout=20, cwd=self.root,
                                env=dict(os.environ, USERPROFILE=str(home), HOME=str(home)))
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("checkpoint", result.stdout)
        self.assertNotEqual(result.stdout.strip(), "continuation_checkpoint")

    def test_cli_filters_plan_and_blocking(self):
        skill = self.root / "skill"
        (skill / "scripts").mkdir(parents=True)
        for source in (SKILL / "scripts").glob("task_forest*.py"):
            shutil.copy2(source, skill / "scripts" / source.name)
        install_workflow.install(skill, self.root / "backup")
        cli = skill / "scripts/task_forest.py"
        self.assertEqual(install_workflow.patched_sources(skill)["scripts/task_forest.py"], cli.read_text(encoding="utf-8"))
        env = dict(os.environ, TASK_FOREST_WORKFLOW_REGISTRY=str(self.root / "empty.json"))
        env.pop("TASK_FOREST_DIR", None)
        def invoke(*args, ok=True):
            result = subprocess.run([sys.executable, "-X", "utf8", "-B", str(cli), *args, "--workspace", str(self.root)],
                                    capture_output=True, encoding="utf-8", env=env, timeout=20)
            self.assertEqual(result.returncode == 0, ok, result.stdout + result.stderr)
            return result.stdout
        invoke("init")
        for title in ("开发", "待领取"):
            invoke("add-node", "--title", title, "--status", "ready")
        owner = ["--session-id", "owner", "--worktree", str(self.root)]
        self.assertIn("待规划", invoke("claim", "TF-0001", *owner))
        self.assertIn("TF-0001", invoke("activity", "--needs-plan"))
        for flag, task in [("--claimed", "TF-0001"), ("--unclaimed", "TF-0002")]:
            self.assertEqual([r["id"] for r in json.loads(invoke("list", flag, "--json"))], [task])
        prefix = ["plan", "TF-0001", *owner]
        invoke(*prefix, "--file", str(self.file))
        invoke(*prefix, "--revision", "1", "--block", "等待资源")
        invoke(*prefix, "--revision", "2", "--resume", "资源可用")
        invoke(*prefix, "--revision", "3", "--advance", "测试通过")
        invoke(*prefix, "--revision", "3", "--advance", "重复", ok=False)
        invoke(*prefix, "--revision", "4", "--advance", "跳过验收", ok=False)
        result = json.loads(invoke("activity", "--open", "--json"))
        self.assertEqual((result["summary"]["open"], result["summary"]["claimed"]), (2, 1))
        item = next(r for r in result["nodes"] if r["id"] == "TF-0001")
        self.assertEqual((item["progress"], item["plan"]["revision"]), (50, 4))
        self.assertIn("独立验收", invoke("activity", "TF-0001"))
        invoke("release", "TF-0001", *owner)
        next_owner = ["--session-id", "successor", "--worktree", str(self.root)]
        self.assertIn("待接续", invoke("claim", "TF-0001", *next_owner))
        invoke(*prefix, "--revision", "4", "--block", "原会话", ok=False)
        invoke("plan", "TF-0001", *next_owner, "--revision", "4", "--adopt", "已回读")
        self.assertEqual(json.loads(invoke("activity", "TF-0001", "--json"))["nodes"][0]["contributors"], ["owner", "successor"])
        invoke("validate")


if __name__ == "__main__":
    unittest.main(verbosity=2)

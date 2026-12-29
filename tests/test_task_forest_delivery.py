"""Exercise installed creation, projection and managed verification in a private queue."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import json
import os
from pathlib import Path
import subprocess
import sys
import unittest
from unittest.mock import Mock, patch

import continuation_batch as batches
from task_forest_coordination import subscribe

import install_workflow
import resource_queue as queue
import task_forest_delivery as delivery
import task_forest_workflow as workflow


class DeliveryTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import test_workflow
        cls.fixtures = test_workflow.WorkflowTests
        cls.fixtures.setUpClass()

    def setUp(self):
        fixture = self.fixtures("test_real_worker_runs_once_and_verifies_memory_receipt")
        fixture._testMethodName = self._testMethodName
        fixture.setUp()
        self.addCleanup(fixture.tearDown)
        self.fixture, self.root, self.store = fixture, fixture.root, fixture.store
        self.trees = {}
        self.git("init", "-q")
        self.harness = "harness/specs/tasks/fixture.md"
        spec = self.root / self.harness
        spec.parent.mkdir(parents=True)
        spec.write_text("fixture\n", encoding="utf-8")
        config = self.root / "scripts/resource-queue/task-forest-activity.json"
        config.parent.mkdir(parents=True)
        policy = json.loads(Path(__file__).with_name(config.name).read_text(encoding="utf-8"))
        policy["reviewModel"] = "fixture"
        config.write_text(json.dumps(policy), encoding="utf-8")
        (self.root / ".gitignore").write_text("*\n", encoding="utf-8")
        self.output = self.root / "check.py"
        self.output.write_text("print('real check')\n", encoding="utf-8")
        self.git("add", "-f", self.harness, "check.py", ".gitignore", str(config))
        self.git("commit", "-qm", "fixture")
        self.command = [sys.executable, "-B", "check.py"]
        self.design = {"outputs": ["check.py"], "harness": self.harness,
                       "checks": [{"criteria": ["runs"], "argv": self.command}]}
        self.fields = {"purpose": "test", "acceptance_criteria": ["runs"], "delivery_design": self.design}
        self.plan = {"goal": "test", "harness": self.harness, "resources": {"memoryMiB": 128, "diskMiB": 1},
                     "steps": [{"stage": stage, "task": "act", "exit": "record"} for stage in ["开发", "自检", "独立验收", "收口"]]}
        self.plan_file = self.root / "plan.json"
        self.plan_file.write_text(json.dumps(self.plan), encoding="utf-8")
        env = patch.dict(os.environ, {"TASK_FOREST_WORKFLOW_REGISTRY": str(self.root / "registry.json"),
                                      "TF_RESOURCE_SAFETY_MIB": "0"})
        env.start()
        self.addCleanup(env.stop)
        self.policy = install_workflow.activate(self.fixtures.skill, self.root, self.store.path,
                                                Path(queue.__file__), self.root / "scratch")

    def git(self, *args):
        return subprocess.check_output(["git", "-C", str(self.root), "-c", "user.name=Test Fixture",
            "-c", "user.email=test@invalid", "-c", "commit.gpgsign=false", *args], text=True).strip()

    def cli(self, *args, error=None):
        result = subprocess.run([sys.executable, "-X", "utf8", "-B", str(self.fixture.cli), *args,
                                 "--workspace", str(self.root)] if "--submit" not in args else
                                [sys.executable, "-X", "utf8", "-B", str(self.fixture.cli), args[0],
                                 "--workspace", str(self.root), *args[1:]],
                                capture_output=True, encoding="utf-8", timeout=40)
        if error:
            self.assertNotEqual(result.returncode, 0, result.stdout)
            self.assertIn(error, result.stderr)
        else:
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        return result.stdout

    def owner(self, session="dev"):
        return ["--session-id", session, "--worktree", str(self.trees.get(session, self.root))]

    def create(self, task="TF-0002", session="dev", versioned=False):
        self.cli("add-node", "--title", task, "--status", "ready", "--fields-json", json.dumps(self.fields))
        self.cli("claim", task, *self.owner(session), *(["--claim-epoch", "0"] if versioned else []))
        self.cli("plan", task, *self.owner(session), "--file", str(self.plan_file),
                 *(["--claim-epoch", "1"] if versioned else []))

    def show(self, task="TF-0002"):
        return json.loads(self.cli("show", task, "--json"))

    def run_check(self, task="TF-0002", session="dev", revision=1):
        submitted = json.loads(self.cli("plan", task, *self.owner(session), "--revision", str(revision),
                                        "--submit", *self.command))
        return self.launch(submitted["id"])

    def launch(self, name):
        job = self.fixture.run_private_job(name)
        self.assertEqual(job["status"], "completed", job.get("error"))
        self.assertTrue(workflow.execution_fact(job)["managedExecutionVerified"])
        return job

    def test_creation_paths_and_legacy(self):
        self.cli("add-node", "--title", "missing", error="delivery_design")
        proposal = {"changes": [{"action": "add_node", "node": {"title": "missing"}}]}
        self.cli("proposal-save", "--proposal-json", json.dumps(proposal), error="delivery_design")
        for change in [{"outputs": ["../out"]}, {"outputs": ["file", "FILE"]}, {"checks": []},
                       {"checks": [{"criteria": ["unrelated"], "argv": ["test"]}]}, {"harness": "check.py"}]:
            with self.assertRaises(ValueError):
                delivery.validate(dict(self.fields, delivery_design=dict(self.design, **change)), self.root)
        self.cli("update-node", "TF-0001", *self.owner("owner"), "--progress", "36")
        self.assertEqual(self.show("TF-0001")["derived_progress"], 36)
        self.create()
        manual = {"delivery_plan": self.show()["delivery_plan"]}
        manual["delivery_plan"]["cursor"] = 4
        self.cli("update-node", "TF-0002", *self.owner(), "--fields-json", json.dumps(manual), error="plan 命令")
        self.cli("proposal-save", "--proposal-json", json.dumps({"changes": [
            {"action": "update_node", "id": "TF-0002", "fields": manual}]}), error="plan 命令")
        self.cli("update-node", "TF-0002", *self.owner(), "--progress", "99", error="进度")
        self.cli("update-node", "TF-0002", *self.owner(), "--fields-json", '{"delivery_design":null}', error="交付设计")
        self.cli("plan", "TF-0002", *self.owner(), "--revision", "1", "--advance", "claimed done")
        self.assertEqual(self.show()["derived_progress"], 40)
        self.assertEqual(next(n for n in json.loads(self.cli("list", "--json")) if n["id"] == "TF-0002")["progress"], 40)
        self.cli("export")

    @unittest.skipUnless(os.name == "nt", "managed Windows runner")
    def test_current_candidate_receipt_and_review(self):
        self.create()
        self.git("pack-refs", "--all")
        self.assertEqual(self.show()["derived_progress"], 40)
        job = self.run_check()
        self.assertEqual(job["deliveryCandidate"], self.git("rev-parse", "HEAD"))
        evidence = self.show()["delivery_evidence"]
        self.assertEqual(evidence["percent"], 80, evidence)
        receipt = Path(job["receiptPath"])
        original = receipt.read_bytes()
        receipt.write_bytes(original + b" ")
        self.assertEqual(self.show()["progress"], 40)
        receipt.write_bytes(original)
        prefix = ["plan", "TF-0002", *self.owner()]
        for index in (1, 2):
            self.cli(*prefix, "--revision", str(index), "--advance", "checked")
        path = self.root / "mock-review.json"
        path.write_text(json.dumps({"taskId": "TF-0002", "verdict": "PASS", "model": "fixture",
            "reviewer": "simulated-reviewer", "evidence": "synthetic test", "candidate": self.git("rev-parse", "HEAD")}), encoding="utf-8")
        self.cli(*prefix, "--revision", "3", "--review", str(path))
        self.assertEqual(self.show()["progress"], 95)
        self.assertFalse(self.show()["delivery_evidence"]["ready"])
        self.cli(*prefix, "--revision", "4", "--advance", "ready")
        self.assertTrue(self.show()["delivery_evidence"]["ready"])
        self.output.write_text("print('new')\n", encoding="utf-8")
        self.assertEqual(self.show()["progress"], 10)
        self.git("commit", "-qam", "changed")
        self.assertEqual(self.show()["progress"], 40)

    def test_proposal_creation_and_apply_revalidation(self):
        proposal = {"proposal_id": "TFP-create", "changes": [{"action": "add_node", "alias": "child",
                    "node": dict(self.fields, title="proposed", status="ready")}]}
        self.cli("proposal-save", "--proposal-json", json.dumps(proposal))
        path = self.root / self.harness
        original = path.read_bytes()
        path.unlink()
        self.cli("proposal-apply", "TFP-create", "--yes", error="harness/specs/tasks")
        path.write_bytes(original)
        self.cli("proposal-apply", "TFP-create", "--yes")
        self.assertEqual(self.show()["delivery_design"], self.design)
        self.assertEqual(self.show()["progress_source"], "evidence")

    @unittest.skipUnless(os.name == "nt", "managed Windows runner")
    def test_native_completion_requires_review_and_receipt(self):
        self.create()
        self.run_check()
        prefix = ["plan", "TF-0002", *self.owner()]
        for index in (1, 2):
            self.cli(*prefix, "--revision", str(index), "--advance", "checked")
        report = self.root / "mock-review.json"
        value = {"taskId": "TF-0002", "verdict": "PASS", "model": "wrong", "reviewer": "simulated-reviewer",
                 "evidence": "synthetic", "candidate": self.git("rev-parse", "HEAD")}
        report.write_text(json.dumps(value), encoding="utf-8")
        self.cli(*prefix, "--revision", "3", "--review", str(report), error="验收模型")
        report.write_text(json.dumps(dict(value, model="fixture")), encoding="utf-8")
        self.cli(*prefix, "--revision", "3", "--review", str(report))
        self.cli(*prefix, "--revision", "4", "--advance", "ready")
        proposal = {"proposal_id": "TFP-verified", "session_id": "dev", "worktree": str(self.root),
                    "driven_by": "agent", "changes": [{"action": "update_node", "id": "TF-0002",
                    "fields": {"status": "done", "progress": 100}}]}
        self.cli("proposal-save", "--proposal-json", json.dumps(proposal), "--session-id", "dev")
        self.cli("proposal-apply", "TFP-verified", "--yes", *self.owner(), error="complete-proposal")
        original = report.read_bytes()
        report.write_bytes(original + b" ")
        self.assertFalse(self.show()["delivery_evidence"]["ready"])
        report.unlink()
        self.assertEqual(self.show()["progress"], 80)
        with patch.object(workflow.completion, "authorize_completion", return_value={"jobId": "fixture"}):
            with self.assertRaisesRegex(ValueError, "交付证据"):
                workflow.guard_close(self.root, "TF-0002", "dev", nodes={"TF-0002": self.show()})
        report.write_bytes(original)
        args = [sys.executable, "-B", str(Path(queue.__file__)), "--state", str(self.store.path), "submit",
                "--id", "control", *self.owner(), "--task-id", "TF-0002", "--memory-mib", "128",
                "--disk-mib", "1", "--max-seconds", "60", "--complete-proposal", "TFP-verified"]
        proc = subprocess.run(args, capture_output=True, encoding="utf-8", timeout=20)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        job = self.launch("control")
        self.assertTrue(workflow.execution_fact(job)["completionOutcome"]["verified"])
        closed = self.show()
        self.assertEqual(closed["status"], "done")
        self.assertEqual(closed["progress"], 100)
        self.assertIsNone(closed["claim"])

    def checkpoint(self, batch):
        self.create(versioned=True)
        execution = {"mode": "desktop-attached", "serverIdentity": "mock-server", "threadId": "mock-thread",
                     "sessionId": "dev", "epoch": 1, "binary": str(self.output), "binaryVersion": "mock",
                     "binarySha256": workflow.sha256(self.output), "schema": str(self.plan_file),
                     "schemaSha256": workflow.sha256(self.plan_file)}
        payload = {"candidate": {"worktree": str(self.root), "commit": self.git("rev-parse", "HEAD"), "dirtyFiles": {}},
                   "cursor": 0, "pendingGates": ["test"], "consumedReceipts": [], "nextAction": "Read event",
                   "batch": batch, "execution": execution}
        path = self.root / "checkpoint.json"
        path.write_text(json.dumps(payload), encoding="utf-8")
        self.cli("checkpoint", "TF-0002", *self.owner(), "--claim-epoch", "1", "--file", str(path))
        self.adapter = Mock()
        self.adapter.connection_facts.return_value = dict(execution, ownedLoadedThreads=["mock-thread"])
        self.adapter.ready.return_value = True
        self.adapter.deliver.side_effect = lambda thread, wake, message, client_user_message_id=None: {
            "threadId": thread, "wakeId": wake, "submissionId": "mock-submission",
            "clientUserMessageId": client_user_message_id or wake}
        self.adapter.reconcile.side_effect = lambda thread, wake, submission, observe=None: {
            "threadId": thread, "wakeId": wake["id"], "submissionId": submission, "turnId": "mock-turn",
            "clientUserMessageId": (wake.get("activeAttempt") or {}).get("clientUserMessageId", wake["id"])}

    def observe(self, batch):
        batches.reconcile_batches(self.store, queue.settle_unstarted_waits)
        return batches.get(self.store, batch)["wake"]

    def consume(self, batch, expected):
        wake = self.observe(batch)
        self.assertEqual(wake["status"], "pending")
        self.assertEqual(wake, self.observe(batch))
        sent = batches.run_delivery(self.store, batch, self.adapter)
        self.assertEqual(sent["wake"]["status"], "delivered")
        args = [self.store, batch, wake["id"], "dev", 1, "mock-turn"]
        with self.assertRaisesRegex(ValueError, "matching current-owner turn"):
            batches.receive(*args, expected)
        started = batches.run_delivery(self.store, batch, self.adapter)
        self.assertEqual(started["wake"]["status"], "turn_started")
        self.adapter.deliver.assert_called_once()
        with self.assertRaises(ValueError):
            batches.receive(*args, {"another": "invalid"})
        with self.assertRaises(ValueError):
            batches.receive(*args[:4], 2, "mock-turn", expected)
        self.assertEqual(self.show()["progress"], 40)
        consumed = batches.receive(*args, expected)
        self.assertEqual(consumed["wake"]["status"], "consumed")
        self.assertEqual(consumed, batches.receive(*args, expected))
        events = [e for e in self.store.events() if e["kind"] == "continuation_wake_consumed"]
        self.assertEqual(len(events), 1)
        work = json.loads(self.cli("work", "--task-id", "TF-0002", "--session-id", "dev"))
        self.assertEqual(work["continuationBatches"], [consumed])

    def test_subscribe_change_and_consume(self):
        self.checkpoint("change")
        args = [self.store, "change", "TF-0002", "dev", 1, "node", "TF-0001"]
        subscription = subscribe(*args)
        self.assertEqual(subscribe(*args), subscription)
        with self.assertRaises(ValueError):
            subscribe(*args[:3], "owner", *args[4:])
        with self.assertRaises(ValueError):
            subscribe(*args[:-1], "TF-0002")
        self.assertIsNone(self.observe("change"))
        self.cli("update-node", "TF-0001", *self.owner("owner"), "--summary", "changed")
        self.assertEqual(self.observe("change")["trigger"], "node_changed")
        self.consume("change", {})
        self.assertEqual(self.show()["progress"], 40)

    def test_reassign_retires_pending_subscription(self):
        self.checkpoint("handoff")
        command = [sys.executable, "-B", str(Path(queue.__file__)), "--state", str(self.store.path),
                   "batch", "subscribe", "handoff", "--session-id", "dev", "--claim-epoch", "1",
                   "--task-id", "TF-0002", "--mode", "node", "--source", "TF-0001"]
        proc = subprocess.run(command, capture_output=True, encoding="utf-8", timeout=20)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertEqual(json.loads(proc.stdout)["identity"]["subscription"]["source"], "TF-0001")
        self.cli("update-node", "TF-0001", *self.owner("owner"), "--summary", "changed")
        self.assertEqual(self.observe("handoff")["status"], "pending")
        self.cli("reassign", "TF-0002", *self.owner("next"), "--claim-epoch", "1", "--operation-id", "transfer",
                 "--from-session-id", "dev", "--from-worktree", str(self.root))
        self.assertEqual(self.show()["progress"], 0)
        with self.assertRaises(ValueError):
            batches.run_delivery(self.store, "handoff", self.adapter)
        self.adapter.deliver.assert_not_called()
        work = json.loads(self.cli("work", "--task-id", "TF-0002", "--session-id", "next"))
        self.assertEqual(work["continuationBatches"], [])
        self.cli("plan", "TF-0002", *self.owner("next"), "--claim-epoch", "2", "--revision", "1", "--adopt", "checked")
        self.assertEqual(self.show()["progress"], 40)

    def test_overlapping_reservations_serialize_across_connections(self):
        self.create()
        self.create("TF-0003", "other")
        queue.configure(self.store, {"maxRunning": 2, "cpuSlots": 2})
        self.fixture.add("one", taskId="TF-0002", threadId="dev")
        self.fixture.add("two", taskId="TF-0003", threadId="other")

        def reserve():
            with closing(queue.Store(self.store.path)) as connection:
                return queue.reserve(connection)

        with ThreadPoolExecutor(max_workers=2) as executor:
            results = [f.result() for f in [executor.submit(reserve), executor.submit(reserve)]]
        self.assertEqual(sum(r["reserved"] for r in results), 1, results)
        waiting = next(r["waiting"] for r in results if not r["reserved"])
        self.assertIn("delivery_conflict", {r["code"] for r in waiting[0]["reasons"]})

    def test_direct_queue_checks_freeze_design_inputs(self):
        self.create()
        self.fixture.add("direct", taskId="TF-0002", threadId="dev", argv=self.command)
        job = self.store.job("direct")
        self.assertEqual({Path(item["path"]) for item in job["bindings"]}, {self.output, self.root / self.harness})
        self.assertEqual(job["deliveryCandidate"], self.git("rev-parse", "HEAD"))
        self.assertEqual(self.show()["delivery_evidence"]["checks"][0]["jobId"], job["id"])

    def test_changed_commit_blocks_admission_before_execution(self):
        self.create()
        job = json.loads(self.cli("plan", "TF-0002", *self.owner(), "--revision", "1", "--submit", *self.command))
        self.git("commit", "--allow-empty", "-qm", "same files, different commit")
        result = queue.reserve(self.store, job["id"])
        self.assertFalse(result["reserved"])
        self.assertIn("delivery_candidate_changed", {r["code"] for r in result["waiting"][0]["reasons"]})
        self.assertEqual(self.show()["progress"], 40)

    def stage_output(self):
        self.output.write_text("print('staged')\n", encoding="utf-8")
        self.git("add", "check.py")
        return "index:" + self.git("rev-parse", "HEAD") + ":" + self.git("write-tree")

    def test_partial_index_and_new_commit_block_admission(self):
        self.create()
        staged = self.stage_output()
        self.assertEqual(self.show()["delivery_evidence"]["candidate"], staged)
        job = json.loads(self.cli("plan", "TF-0002", *self.owner(), "--revision", "1", "--submit", *self.command))
        self.assertEqual(job["deliveryCandidate"], staged)
        ignore = self.root / ".gitignore"
        ignore.write_text("*\n!extra.txt\n", encoding="utf-8")
        self.assertEqual(self.show()["progress"], 10)
        self.git("add", ".gitignore")
        (self.root / "extra.txt").write_text("untracked", encoding="utf-8")
        self.assertEqual(self.show()["progress"], 10)
        (self.root / "extra.txt").unlink()
        self.assertEqual(self.show()["progress"], 40)
        self.git("restore", "--staged", "--worktree", "--", ".gitignore")
        self.assertEqual(self.show()["delivery_evidence"]["candidate"], staged)
        self.git("commit", "-qm", "commit before launch")
        result = queue.reserve(self.store, job["id"])
        self.assertFalse(result["reserved"])
        self.assertIn("delivery_candidate_changed", {r["code"] for r in result["waiting"][0]["reasons"]})

    @unittest.skipUnless(os.name == "nt", "managed Windows runner")
    def test_staged_receipt_and_review_follow_only_matching_commit(self):
        self.create()
        staged = self.stage_output()
        job = self.run_check()
        self.assertEqual(job["deliveryCandidate"], staged)
        self.assertEqual(self.show()["progress"], 80)
        prefix = ["plan", "TF-0002", *self.owner()]
        for index in (1, 2):
            self.cli(*prefix, "--revision", str(index), "--advance", "checked")
        report = self.root / "mock-review.json"
        report.write_text(json.dumps(dict(taskId="TF-0002", verdict="PASS", model="fixture",
            reviewer="simulated-reviewer", evidence="synthetic", candidate=staged)), encoding="utf-8")
        self.cli(*prefix, "--revision", "3", "--review", str(report))
        self.cli(*prefix, "--revision", "4", "--advance", "fixture")
        evidence = self.show()["delivery_evidence"]
        self.assertEqual((evidence["percent"], evidence["ready"], evidence["reason"]), (95, False, "commit_pending"))
        extra = self.root / "another.txt"
        extra.write_text("outside declared outputs", encoding="utf-8")
        self.git("add", "-f", extra.name)
        self.assertEqual(self.show()["progress"], 40)
        self.git("restore", "--staged", "--", extra.name)
        extra.unlink()
        self.git("commit", "-qm", "approved tree")
        committed = self.show()["delivery_evidence"]
        self.assertEqual(committed["candidate"], self.git("rev-parse", "HEAD"))
        self.assertEqual(committed["percent"], 95)
        self.assertTrue(committed["ready"])
        self.assertEqual(committed["checks"][0]["jobId"], job["id"])
        self.git("commit", "--allow-empty", "-qm", "same tree, different parent")
        self.assertEqual(self.show()["progress"], 40)

    def test_reservation_wake_and_conflicting_outputs(self):
        self.checkpoint("admission")
        self.create("TF-0003", "other")
        self.fixture.add("first", taskId="TF-0002", threadId="dev", claimEpoch=1)
        self.fixture.add("second", taskId="TF-0003", threadId="other")
        args = [self.store, "admission", "TF-0002", "dev", 1, "resource"]
        with self.assertRaisesRegex(ValueError, "another claim"):
            subscribe(*args, "second")
        subscribe(*args, "first")
        self.assertIsNone(self.observe("admission"))
        first = queue.reserve(self.store, "first")
        self.assertTrue(first["reserved"], first)
        second = queue.reserve(self.store, "second")
        self.assertFalse(second["reserved"])
        reasons = second["waiting"][0]["reasons"]
        self.assertIn({"code": "delivery_conflict", "taskId": "TF-0002", "jobId": "first",
                       "outputs": ["check.py"]}, reasons)
        self.assertEqual(self.observe("admission")["trigger"], "resource_admitted")
        self.consume("admission", {})
        self.assertEqual(self.store.job("second")["status"], "queued")

    @unittest.skipUnless(os.name == "nt", "managed Windows runner")
    def test_share_rechecks_between_host_connection_and_delivery(self):
        self.checkpoint("stale")
        self.create("TF-0003", "other")
        job = self.run_check("TF-0003", "other")
        subscribe(self.store, "stale", "TF-0002", "dev", 1, "share", job["id"])
        self.assertEqual(self.observe("stale")["trigger"], "shared_verification")
        live = self.adapter.connection_facts.return_value

        def connection():
            if self.adapter.connection_facts.call_count == 2:
                self.fixture.add("newer", taskId="TF-0003", threadId="other", argv=self.command)
            return live

        self.adapter.connection_facts.side_effect = connection
        with self.assertRaisesRegex(ValueError, "newer verification"):
            batches.run_delivery(self.store, "stale", self.adapter)
        self.adapter.deliver.assert_not_called()
        self.assertEqual(self.show()["progress"], 40)

    @unittest.skipUnless(os.name == "nt", "managed Windows runner")
    def test_consumed_share_revalidates_managed_source(self):
        self.checkpoint("shared")
        tree = self.root.with_name("source")
        self.git("worktree", "add", "-q", "-b", "other", str(tree), "HEAD")
        self.trees["other"] = tree
        self.create("TF-0003", "other")
        job = self.run_check("TF-0003", "other")
        subscription = [self.store, "shared", "TF-0002", "dev", 1, "share", job["id"]]
        path = tree / "check.py"
        original = path.read_bytes()
        path.write_bytes(original + b"# dirty")
        with self.assertRaisesRegex(ValueError, "candidate mismatch"):
            subscribe(*subscription)
        path.write_bytes(original)
        subscribe(*subscription)
        self.assertEqual(self.observe("shared")["trigger"], "shared_verification")
        self.consume("shared", {job["id"]: job["receiptSha256"]})
        shown = self.show()
        self.assertEqual(shown["progress"], 80, shown["delivery_evidence"])
        self.assertEqual(shown["delivery_evidence"]["checks"][0]["taskId"], "TF-0003")
        receipt = Path(job["receiptPath"])
        original = receipt.read_bytes()
        receipt.write_bytes(original + b" ")
        self.assertEqual(self.show()["progress"], 40)
        receipt.write_bytes(original)
        self.assertEqual(self.show()["progress"], 80)
        self.fixture.add("local", taskId="TF-0002", threadId="dev", claimEpoch=1, argv=self.command)
        projection = self.show()
        self.assertEqual(projection["progress"], 40)
        self.assertEqual(projection["delivery_evidence"]["checks"][0]["jobId"], "local")
        self.assertEqual(len(self.store.jobs()), 2)
        work = json.loads(self.cli("work", "--task-id", "TF-0002", "--session-id", "dev"))
        self.assertEqual(work["continuations"][0]["consumedReceipts"],
                         [{"jobId": job["id"], "sha256": job["receiptSha256"]}])
        self.cli("reassign", "TF-0002", *self.owner("next"), "--claim-epoch", "1", "--operation-id", "changed",
                 "--from-session-id", "dev", "--from-worktree", str(self.root))
        work = json.loads(self.cli("work", "--task-id", "TF-0002", "--session-id", "next"))
        self.assertEqual(work["continuationBatches"], [])
        self.assertEqual(work["continuations"][0]["consumedReceipts"], [])

    @unittest.skipUnless(os.name == "nt", "managed Windows runner")
    def test_checked_in_review_model_accepts_configured_reviewer(self):
        checked_in = json.loads(Path(__file__).with_name("task-forest-activity.json").read_text(encoding="utf-8"))
        self.assertEqual(checked_in["reviewModel"], "fixture/reviewer")
        config = self.root / "scripts/resource-queue/task-forest-activity.json"
        config.write_text(json.dumps(checked_in), encoding="utf-8")
        self.git("add", "-f", str(config))
        self.git("commit", "-qm", "use checked-in reviewModel")
        self.create()
        self.run_check()
        self.cli("plan", "TF-0002", *self.owner(), "--revision", "1", "--advance", "dev")
        self.cli("plan", "TF-0002", *self.owner(), "--revision", "2", "--advance", "check")
        sha = self.git("rev-parse", "HEAD")
        wrong = self.root / "wrong-review.json"
        wrong.write_text(json.dumps({
            "taskId": "TF-0002", "reviewer": "rev-1", "model": "fixture/other-reviewer",
            "candidate": sha, "verdict": "PASS", "evidence": "stale model",
        }), encoding="utf-8")
        self.cli("plan", "TF-0002", *self.owner(), "--revision", "3", "--review", str(wrong),
                 error="未使用项目指定的独立验收模型")
        ok_report = self.root / "ok-review.json"
        ok_report.write_text(json.dumps({
            "taskId": "TF-0002", "reviewer": "rev-2", "model": "fixture/reviewer",
            "candidate": sha, "verdict": "PASS", "evidence": "configured model pass",
        }), encoding="utf-8")
        self.cli("plan", "TF-0002", *self.owner(), "--revision", "3", "--review", str(ok_report))
        self.cli("plan", "TF-0002", *self.owner(), "--revision", "4", "--advance", "close")
        shown = self.show()
        self.assertEqual(shown["progress"], 95, shown["delivery_evidence"])
        self.assertTrue(shown["delivery_evidence"]["ready"], shown["delivery_evidence"])


if __name__ == "__main__":
    unittest.main()

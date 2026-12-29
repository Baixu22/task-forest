"""Native checks for source-bound Task Forest completion controls."""
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

import install_workflow
import resource_queue as queue
import task_forest_completion as completion
import task_forest_workflow as workflow
import workflow_control

ROOT=Path(tempfile.mkdtemp(prefix="tf-completion-tests-",dir=None))


class CompletionControlTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import test_workflow as fixtures
        fixtures.WorkflowTests.setUpClass()
        cls.fixtures = fixtures

    def fixture(self):
        fixture=self.fixtures.WorkflowTests("test_real_worker_runs_once_and_verifies_memory_receipt")
        fixture._testMethodName = self._testMethodName
        fixture.setUp()
        subprocess.run(["git","-C",str(fixture.root),"init","-q"],check=True,capture_output=True)
        subprocess.run(["git","-C",str(fixture.root),"-c","user.name=Agent Fixture","-c","user.email=fixture@invalid",
                        "-c","commit.gpgsign=false","commit","--allow-empty","-m","fixture"],check=True,capture_output=True)
        return fixture

    @contextmanager
    def active_fixture(self):
        fixture = self.fixture()
        try:
            with patch.dict(os.environ, {"TASK_FOREST_WORKFLOW_REGISTRY": str(fixture.root / "registry.json")}):
                fixture.policy = install_workflow.activate(fixture.__class__.skill, fixture.root, fixture.store.path,
                    Path(queue.__file__), fixture.root / "scratch")
                fixture.add("source-gate")
                self.assertTrue(queue.launch(fixture.store, "source-gate")["reserved"])
                self.assertEqual(self.wait(fixture, "source-gate")["status"], "completed")
                yield fixture
        finally:
            fixture.tearDown()

    def wait(self, fixture, name, timeout=45):
        deadline=time.monotonic()+timeout
        while time.monotonic()<deadline:
            job=fixture.store.job(name)
            if job["status"] in queue.TERMINAL or job["status"]=="attention":
                return job
            time.sleep(0.1)
        self.fail("control did not settle: "+queue.json_text(fixture.store.job(name)))

    def saved_proposal(self, fixture, proposal_id="TFP-native-controlled-complete"):
        value={"proposal_id":proposal_id,"session_id":"owner","worktree":str(fixture.root),
               "driven_by":"agent","changes":[{"action":"update_node","id":"TF-0001",
               "fields":{"status":"done","progress":100,"progress_source":"manual","summary":"native control passed"}}]}
        path=fixture.root/"proposal-input.json"
        path.write_text(json.dumps(value),encoding="utf-8")
        fixture.run_cli("proposal-save","--proposal-file",str(path),"--session-id","owner")
        return proposal_id

    def control_spec(self, fixture, proposal_id, name="control"):
        spec={"id":name,"owner":"agent/owner","threadId":"owner","taskId":"TF-0001",
              "claimWorktree":str(fixture.root),"cwd":str(fixture.root),
              "resources":{"memoryMiB":128,"commitMiB":128,"cpuSlots":1,"diskMiB":1,"heavy":True,"exclusive":[]},
              "maxSeconds":60,"bindings":[]}
        return completion.prepare_intent(fixture.store.get("workflow"),spec,proposal_id,
                                         fixture.root/"controls"/name/"input.json")

    def test_native_completion_intent_closes_same_task_after_managed_apply(self):
        with self.active_fixture() as fixture:
            proposal_id=self.saved_proposal(fixture)
            result = subprocess.run([sys.executable, "-X", "utf8", "-B", str(Path(queue.__file__).resolve()),
                "--state", str(fixture.store.path), "submit", "--id", "control", "--session-id", "owner",
                "--task-id", "TF-0001", "--worktree", fixture.root.as_posix(), "--memory-mib", "128",
                "--disk-mib", "1", "--max-seconds", "60", "--complete-proposal", proposal_id],
                capture_output=True, encoding="utf-8", timeout=20)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            control = json.loads(result.stdout)
            self.assertEqual(control["commandDigest"], completion.command_digest(control))
            job = fixture.run_private_job(control["id"])
            self.assertEqual(job["status"],"completed",job)
            forest=completion.load_script(fixture.cli,"native_control_forest_")
            store=forest.Store(fixture.root,forest.state_root(fixture.root,None))
            _,nodes,_=store.load_readonly(allow_repair=False)
            self.assertEqual(nodes["TF-0001"]["status"],"done")
            self.assertIsNone(nodes["TF-0001"]["claim"])
            _,proposal=forest.load_proposal(store,proposal_id)
            self.assertEqual(proposal["completion_execution"]["jobId"],job["id"])
            fact=workflow.execution_fact(job)
            self.assertTrue(fact["managedExecutionVerified"],fact)
            self.assertTrue(fact["completionOutcome"]["verified"],fact)
            self.assertEqual(job["argv"][5],"proposal-apply")
            evidence={"driven_by":"agent","actor":"native-completion-fixture","fixtureRoot":str(fixture.root),
                      "job":job,"fact":fact,"proposal":proposal,"node":nodes["TF-0001"]}
            with (ROOT/"native-completion.json").open("x",encoding="utf-8") as stream:
                json.dump(evidence,stream,ensure_ascii=False,indent=2)
            print(json.dumps({"nativeCompletionReadback":str(ROOT/"native-completion.json")}),flush=True)

    def test_changed_completed_outcome_is_unverified_without_repair_or_replay(self):
        with self.active_fixture() as fixture:
            proposal_id = self.saved_proposal(fixture)
            queue.enqueue(fixture.store, self.control_spec(fixture, proposal_id))
            job = fixture.run_private_job("control")
            self.assertEqual(job["status"], "completed", job)
            missing_attempt = workflow.execution_fact(dict(job, attemptReceipts=[]))
            self.assertEqual(missing_attempt["status"], "unverified")
            forest = completion.load_script(fixture.cli, "native_changed_outcome_")
            store = forest.Store(fixture.root, forest.state_root(fixture.root, None))
            _, nodes, _ = store.load_readonly(allow_repair=False)
            changed = dict(nodes["TF-0001"], summary="changed after completion")
            with store.lock():
                config, current, edges = store.load(assume_locked=True)
                current["TF-0001"] = changed
                store.save(config, current, edges)
            before = {path: path.read_bytes() for path in store.root.rglob("*.json") if path.is_file()}
            altered = workflow.execution_fact(job)
            self.assertEqual(altered["status"], "unverified")
            self.assertFalse(altered["completionOutcome"]["verified"])
            self.assertEqual({path: path.read_bytes() for path in before}, before)
            with self.assertRaises(ValueError):
                queue.launch(fixture.store, "control")

    def test_closed_node_narrative_refresh_keeps_completion_verified(self):
        with self.active_fixture() as fixture:
            proposal_id = self.saved_proposal(fixture)
            queue.enqueue(fixture.store, self.control_spec(fixture, proposal_id))
            job = fixture.run_private_job("control")
            self.assertEqual(job["status"], "completed", job)
            forest = completion.load_script(fixture.cli, "narrative_refresh_")
            store = forest.Store(fixture.root, forest.state_root(fixture.root, None))
            with store.lock():
                config, nodes, edges = store.load(assume_locked=True)
                nodes["TF-0001"]["next_action"] = "已完成并关闭；保留历史回执供审计。"
                nodes["TF-0001"]["narrative_updated_at"] = "2026-12-18T11:13:40.612779Z"
                nodes["TF-0001"]["updated_at"] = "2026-12-18T11:13:40.612779Z"
                store.save(config, nodes, edges)
                store.record_event("update_node", "agent", {"node_id": "TF-0001", "fields": ["next_action"]},
                    [{"action": "update_node", "node_id": "TF-0001", "fields": {
                        "next_action": nodes["TF-0001"]["next_action"],
                        "narrative_updated_at": nodes["TF-0001"]["narrative_updated_at"],
                        "updated_at": nodes["TF-0001"]["updated_at"]}}])
            fact = workflow.execution_fact(job)
            self.assertTrue(fact["managedExecutionVerified"], fact)
            self.assertTrue(fact["completionOutcome"]["verified"], fact)

    def test_native_control_cannot_exclude_another_pending_job(self):
        with self.active_fixture() as fixture:
            proposal_id = self.saved_proposal(fixture)
            control = queue.enqueue(fixture.store, self.control_spec(fixture, proposal_id))
            fixture.add("pending-source-gate", priority=9)
            job = fixture.run_private_job(control["id"])
            self.assertEqual(job["status"], "failed")
            log = Path(job["receiptPath"]).with_name("stderr.log").read_text(encoding="utf-8")
            self.assertIn("pending-source-gate", log)
            self.assertNotEqual(workflow_control.forest_snapshot(fixture.policy)["TF-0001"]["status"], "done")
            self.assertTrue(workflow.execution_fact(job)["managedExecutionVerified"])

    def test_frozen_completion_input_change_prevents_launch(self):
        with self.active_fixture() as fixture:
            proposal_id = self.saved_proposal(fixture)
            control = queue.enqueue(fixture.store, self.control_spec(fixture, proposal_id))
            path = Path(control["completionIntent"]["inputPath"])
            snapshot = queue.read_json(path)
            snapshot["changes"][0]["fields"]["summary"] = "altered input"
            path.write_text(json.dumps(snapshot), encoding="utf-8")
            launch = queue.launch(fixture.store, control["id"])
            self.assertFalse(launch["reserved"], launch)
            reasons = [reason["code"] for wait in launch["waiting"] for reason in wait["reasons"]]
            self.assertIn("binding_changed", reasons)
            self.assertIsNone(fixture.store.job("control").get("startedAt"))
            self.assertNotEqual(workflow_control.forest_snapshot(fixture.policy)["TF-0001"]["status"], "done")

    def test_registered_completion_rejects_direct_and_ordinary_managed_apply(self):
        with self.active_fixture() as fixture:
            result = subprocess.run([sys.executable, "-X", "utf8", "-B", str(fixture.cli), "update-node",
                "TF-0001", "--status", "done", "--workspace", str(fixture.root),
                "--session-id", "owner", "--worktree", str(fixture.root)],
                capture_output=True, encoding="utf-8", timeout=20)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("--complete-proposal", result.stderr)
            proposal_id = self.saved_proposal(fixture)
            argv = completion.apply_argv(fixture.policy, proposal_id, "owner", str(fixture.root), "agent/owner")
            fixture.add("ordinary-apply", argv=argv)
            self.assertTrue(queue.launch(fixture.store, "ordinary-apply")["reserved"])
            self.assertEqual(self.wait(fixture, "ordinary-apply")["status"], "failed")
            self.assertNotEqual(workflow_control.forest_snapshot(fixture.policy)["TF-0001"]["status"], "done")

    def test_generated_adapter_reinstallation_preserves_runtime_bytes(self):
        skill = ROOT / "reinstallation/skill"
        shutil.copytree(self.fixtures.WorkflowTests.skill, skill)
        before = {path.relative_to(skill).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
                  for path in skill.rglob("*.py")}
        install_workflow.install(skill, ROOT / "reinstallation/backup")
        after = {path.relative_to(skill).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
                 for path in skill.rglob("*.py")}
        self.assertEqual(after, before)


if __name__=="__main__":
    print(json.dumps({"driven_by":"agent","fixtureRoot":str(ROOT)}),flush=True)
    unittest.main(verbosity=2)

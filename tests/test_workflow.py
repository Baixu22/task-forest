"""Workflow contract checks using isolated Task Forest/queue state and real workers."""

from datetime import datetime, timedelta, timezone
from concurrent.futures import ThreadPoolExecutor
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

import install_workflow
import claim_continuity
import continuation_batch
import continuation_checkpoint
from codex_wake_adapter import CodexWakeAdapter
import resource_queue as queue
import task_forest_workflow as workflow
import workflow_control


ROOT = Path(tempfile.mkdtemp(prefix="tf-workflow-tests-", dir=None))
SOURCE_SKILL = Path(os.environ.get("TASK_FOREST_TEST_SKILL", str(Path(__file__).resolve().parents[1] / "skills/task-forest")))


TEST_MODEL = {"provider": "mock-provider", "model": "fixture/mock-model", "reasoningEffort": "mock-effort"}


def thread_response(params, model):
    return {"thread": {"id": params["threadId"], "modelProvider": model["provider"],
                       "model": model["model"], "reasoningEffort": model["reasoningEffort"]}}


def failed_provider(status=503, variant="httpConnectionFailed"):
    return {"codexErrorInfo": {variant: {"httpStatusCode": status}}, "message": "upstream error"}


def user_turn(turn_id, params, status="inProgress"):
    return {"id": turn_id, "status": status, "itemsView": "full", "items": [
        {"type": "userMessage", "id": "user-" + turn_id,
         "clientId": params["clientUserMessageId"], "content": params["input"]}]}


def submission(submission_id, params):
    return {"id": submission_id, "clientUserMessageId": params["clientUserMessageId"], "input": params["input"]}


class WorkflowTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # The completion and prelaunch suites also instantiate this fixture during discovery.
        ROOT.mkdir(parents=True, exist_ok=True)
        cls.fixture_root = Path(tempfile.mkdtemp(prefix="workflow-", dir=ROOT))
        cls.skill = cls.fixture_root / "skill"
        (cls.skill / "scripts").mkdir(parents=True)
        for source in (SOURCE_SKILL / "scripts").glob("task_forest*.py"):
            shutil.copy2(source, cls.skill / "scripts" / source.name)
        install_workflow.install(cls.skill, cls.fixture_root / "install-backup")

    def setUp(self):
        # Git adds its own nested paths; keep Windows fixtures below MAX_PATH.
        name = hashlib.sha256(self._testMethodName.encode()).hexdigest()[:12]
        self.root = self.fixture_root / ("case-" + name)
        self.root.mkdir()
        self.cli = self.skill / "scripts/task_forest.py"
        self.run_cli("init")
        self.run_cli("add-node", "--title", "执行一个本地命令", "--status", "ready")
        self.run_cli("claim", "TF-0001", "--session-id", "owner", "--worktree", str(self.root))
        self.store = queue.Store(self.root / "queue")
        queue.configure(self.store, {"tempPath": str(self.root), "maxCpuPercent": 100,
            "minFreeMiB": 0, "minCommitFreeMiB": 0, "minDiskFreeMiB": 0})
        self.policy = {"workspace": str(self.root), "state": str(self.store.path),
            "forestScript": str(self.cli), "resourceScript": str(self.skill / "scripts/task_forest_resources.py"),
            "resourceDb": str(self.root / "resources.sqlite3"), "scratchRoot": str(self.root / "scratch")}
        self.store.put("workflow", self.policy)

    def tearDown(self):
        self.store.close()

    def run_cli(self, *args):
        result = subprocess.run([sys.executable, "-X", "utf8", "-B", str(self.cli), *args,
                                 "--workspace", str(self.root)], capture_output=True, encoding="utf-8", timeout=20)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        return result.stdout

    def add(self, name="one", **extra):
        spec = {"id": name, "owner": "agent/owner", "threadId": "owner", "taskId": "TF-0001",
                "cwd": str(self.root), "argv": [sys.executable, "-c", "print('managed result')"],
                "resources": {"memoryMiB": 128, "commitMiB": 128, "diskMiB": 1, "heavy": False}}
        spec.update(extra)
        return queue.enqueue(self.store, spec)

    def run_private_job(self, name):
        # The outer queue admits the test suite. Unrelated host builds must not
        # occupy this fixture's heavy slot during reservation or worker startup.
        probe = queue.managed_probe

        def private_probe(store, config):
            self.assertIs(store, self.store)
            snapshot = probe(store, config)
            for process in snapshot["_processes"].values():
                process["heavy"] = False
            return snapshot

        with patch.object(queue, "managed_probe", side_effect=private_probe):
            reservation = queue.reserve(self.store, name)
            self.assertTrue(reservation["reserved"], reservation)
            queue.worker(self.store, name, reservation["leaseToken"])
        return self.store.job(name)

    def epoch_environment(self):
        registry = self.root / "epoch-registry.json"
        registry.write_text(json.dumps({"routes": [{"repository": workflow.repository(self.root),
            "workspace": str(self.root), "state": str(self.store.path),
            "queueScript": str(Path(queue.__file__))}]}), encoding="utf-8")
        return dict(os.environ, TASK_FOREST_WORKFLOW_REGISTRY=str(registry))

    def epoch_cli(self, env, command, *args, session="owner", epoch=1, prelude=None):
        entry = [str(self.cli)] if prelude is None else ["-c", prelude, str(self.cli.parent)]
        return subprocess.run([sys.executable, "-X", "utf8", "-B", *entry, command, "TF-0001",
            "--workspace", str(self.root), "--session-id", session, "--worktree", str(self.root),
            "--claim-epoch", str(epoch), *args], env=env, capture_output=True, encoding="utf-8", timeout=35)

    def begin_epoch(self, env):
        result = self.epoch_cli(env, "claim", epoch=0)
        self.assertEqual(result.returncode, 0, result.stderr)

    def transfer(self, env, new, operation, prelude=None):
        return self.epoch_cli(env, "reassign", "--operation-id", operation, "--from-session-id", "owner",
                              "--from-worktree", str(self.root), session=new, prelude=prelude)

    def test_concurrent_takeover_fences_mutations_and_preserves_queue_order(self):
        env = self.epoch_environment()
        self.begin_epoch(env)
        original = self.add("one", claimEpoch=1)
        before = self.add("two", claimEpoch=1)
        with ThreadPoolExecutor(2) as executor:
            results = list(executor.map(lambda session: self.transfer(env, session, session),
                                        ("new-a", "new-b")))
        self.assertEqual(sorted(result.returncode for result in results), [0, 1], results)
        owner = ("new-a", "new-b")[bool(results[0].returncode)]
        self.assertEqual(self.transfer(env, owner, owner).returncode, 0)
        for command in ("claim", "heartbeat", "release"):
            self.assertNotEqual(self.epoch_cli(env, command).returncode, 0)
            self.assertNotEqual(self.epoch_cli(env, command, session=owner).returncode, 0)
        with self.assertRaisesRegex(ValueError, "claim_epoch_mismatch"):
            self.add("stale", threadId=owner, claimEpoch=1)
        with self.assertRaisesRegex(ValueError, "claim_owner_mismatch"):
            self.add("stale-owner", claimEpoch=2)
        for current, submitted in zip(self.store.jobs(), (original, before)):
            self.assertEqual(current["createdAt"], submitted["createdAt"])
            self.assertEqual(current["commandDigest"], submitted["commandDigest"])
            self.assertEqual(current["threadId"], "owner")
            self.assertEqual(current["recipientSessionId"], owner)
            self.assertEqual(current["recipientClaimEpoch"], 2)
        self.assertEqual(len(workflow.view({"state": self.store.path}, session_id=owner)["jobs"]), 2)
        self.assertEqual(workflow.view({"state": self.store.path}, session_id="owner")["jobs"], [])
        # Even the current session cannot apply a stale proposal epoch.
        proposal = self.root / "proposal.json"
        proposal.write_text(json.dumps({"proposal_id": "TFP-stale", "title": "update summary",
                                        "worktree": str(self.root), "changes": [
            {"action": "update_node", "id": "TF-0001", "fields": {"summary": "checked"}}
        ]}), encoding="utf-8")
        saved = subprocess.run([sys.executable, "-X", "utf8", "-B", str(self.cli), "proposal-save",
            "--workspace", str(self.root), "--proposal-file", str(proposal), "--session-id", owner],
            env=env, capture_output=True, encoding="utf-8", timeout=20)
        self.assertEqual(saved.returncode, 0, saved.stderr + saved.stdout)
        command = [sys.executable, "-X", "utf8", "-B", str(self.cli), "proposal-apply", "TFP-stale", "--yes",
                   "--workspace", str(self.root), "--session-id", owner, "--worktree", str(self.root)]
        rejected = subprocess.run([*command, "--claim-epoch", "1"], env=env, capture_output=True, encoding="utf-8")
        self.assertNotEqual(rejected.returncode, 0, rejected.stdout)
        self.assertIn("stale claim epoch", rejected.stderr + rejected.stdout)
        accepted = subprocess.run([*command, "--claim-epoch", "2"], env=env, capture_output=True, encoding="utf-8")
        self.assertEqual(accepted.returncode, 0, accepted.stderr + accepted.stdout)

    @unittest.skipUnless(os.name == "nt", "Windows managed execution")
    def test_transferred_queue_executes_once_under_new_claim(self):
        env = self.epoch_environment()
        self.begin_epoch(env)
        marker = self.root / "executions.txt"
        with self.assertRaisesRegex(ValueError, "claim_epoch_mismatch"):
            self.add("unbound")
        original = self.add(claimEpoch=1, argv=[sys.executable, "-c",
            "from pathlib import Path; import sys; Path(sys.argv[1]).open('a').write('x')", str(marker)])
        transfer = self.transfer(env, "new", "queued-handoff")
        self.assertEqual(transfer.returncode, 0, transfer.stderr)
        with patch.dict(os.environ, env, clear=True):
            result = queue.reserve(self.store, "one")
            self.assertTrue(result["reserved"], result)
            queue.worker(self.store, "one", result["leaseToken"])
            self.assertFalse(queue.reserve(self.store)["reserved"])
        final = self.store.job("one")
        for key in ("threadId", "claimEpoch", "createdAt", "commandDigest"):
            self.assertEqual(final[key], original[key])
        self.assertEqual((final["executionSessionId"], final["executionClaimEpoch"]), ("new", 2))
        self.assertEqual(marker.read_text(), "x")
        fact = workflow.execution_fact(final)
        self.assertEqual((fact["submittedBy"], fact["executedBy"]), ("owner", "new"))
        self.assertTrue(fact["managedExecutionVerified"], fact)
        self.assertEqual(len(workflow.view(self.policy, "new")["continuations"][0]["unconsumedReceipts"]), 1)

    def test_checkout_entry_claim_handoff_and_checkpoint_share_the_queue(self):
        # Run the project entry with the host CLI and the checkout's adapters.
        git = ["git", "-C", str(self.root)]
        subprocess.run([*git, "init", "-q"], check=True, capture_output=True)
        subprocess.run([*git, "-c", "user.name=fixture", "-c", "user.email=fixture@example.com",
                        "commit", "--allow-empty", "-qm", "fixture"], check=True, capture_output=True)
        env = self.epoch_environment()
        entry = str(Path(queue.__file__).with_name("task_forest_activity.py"))
        def invoke(command, *args, owner="new"):
            result = subprocess.run([sys.executable, "-X", "utf8", "-B", entry, command, *args,
                "--workspace", str(self.root), "--session-id", owner], env=env, capture_output=True,
                encoding="utf-8", timeout=20)
            self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
            return result.stdout
        task = ("TF-0001", "--worktree", str(self.root), "--claim-epoch")
        invoke("claim", *task, "0", owner="owner")
        def current(owner):
            return json.loads(invoke("work", "--task-id", "TF-0001", owner=owner))["continuations"][0]
        first = current("owner")
        self.assertTrue(first["automatic"])
        self.assertEqual(first["epoch"], 1)
        invoke("reassign", *task, "1", "--from-session-id", "owner", "--from-worktree", str(self.root),
               "--operation-id", "checkout-transfer")
        record = current("new")
        self.assertEqual(record["epoch"], 2)
        payload = dict(candidate=record["candidate"], cursor=0, nextAction="verify",
                       consumedReceipts=[], pendingGates=["tests"])
        source = self.root / "checkpoint.json"
        source.write_text(json.dumps(payload), encoding="utf-8")
        invoke("checkpoint", *task, "2", "--file", str(source), "--expected-revision", str(record["revision"]))
        updated = current("new")
        self.assertFalse(updated["automatic"])
        self.assertEqual((updated["revision"], updated["nextAction"]), (record["revision"] + 1, "verify"))

    def test_expired_blocked_claim_can_transfer_but_cannot_launch_before_resume(self):
        env = self.epoch_environment()
        self.begin_epoch(env)
        config = self.root / "scripts/resource-queue/task-forest-activity.json"
        config.parent.mkdir(parents=True)
        shutil.copy2(Path(queue.__file__).with_name(config.name), config)
        spec = self.root / "harness/specs/tasks/test.md"
        spec.parent.mkdir(parents=True)
        spec.write_text("isolated", encoding="utf-8")
        plan = self.root / "plan.json"
        queue.atomic_json(plan, dict(goal="resume", harness="harness/specs/tasks/test.md",
            steps=[dict(stage="开发", task="change", exit="check")]))
        def update(*args, **kwargs):
            result = self.epoch_cli(env, "plan", *args, **kwargs)
            self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
        update("--file", str(plan))
        self.add(claimEpoch=1)
        update("--revision", "1", "--block", "wait for input")
        future = """import sys
sys.path.insert(0, sys.argv[1])
import task_forest as forest
from datetime import datetime, timedelta, timezone
import claim_continuity as continuity
class Future(datetime):
    @classmethod
    def now(cls, tz=None):
        return datetime.now(tz) + timedelta(days=3)
forest.datetime = continuity.datetime = Future
raise SystemExit(forest.main(sys.argv[2:]))"""
        self.assertNotEqual(self.epoch_cli(env, "heartbeat", prelude=future).returncode, 0)
        result = self.transfer(env, "new", "blocked-takeover", prelude=future)
        self.assertEqual(result.returncode, 0, result.stderr)
        record = workflow.view(self.policy, "new")["continuations"][0]
        self.assertTrue(record["needsAdoption"])
        self.assertEqual(record["blocker"], "wait for input")
        for revision in (2, 3):
            result = queue.reserve(self.store, "one")
            self.assertIn("handoff_blocked", [r["code"] for r in result["waiting"][0]["reasons"]])
            update("--revision", str(revision), "--adopt" if revision == 2 else "--resume", "verified",
                   session="new", epoch=2)
        self.assertTrue(queue.reserve(self.store, "one")["reserved"])

    def test_changed_inputs_retain_original_job_until_explicit_supersession(self):
        env = self.epoch_environment()
        self.begin_epoch(env)
        source = self.root / "source.py"
        source.write_text("print('one')", encoding="utf-8")
        old = self.add("one", claimEpoch=1, bindings=[str(source)])
        self.assertEqual(self.transfer(env, "new", "changed").returncode, 0)
        with self.assertRaisesRegex(ValueError, "original queue position"):
            self.add("unchanged", threadId="new", claimEpoch=2, bindings=[str(source)], supersedes="one")
        source.write_text("print('two')", encoding="utf-8")
        reasons = queue.reserve(self.store, "one")["waiting"][0]["reasons"]
        self.assertIn("binding_changed", [reason["code"] for reason in reasons])
        result = self.add("replacement", threadId="new", claimEpoch=2, bindings=[str(source)], supersedes="one")
        self.assertEqual(result["supersedes"], "one")
        current = self.store.job("one")
        self.assertEqual((current["status"], current["supersededBy"]), ("superseded", "replacement"))
        self.assertEqual(current["commandDigest"], old["commandDigest"])

    def test_relation_mutations_require_current_epoch_before_and_after_recovery(self):
        self.run_cli("add-node", "--title", "Prerequisite", "--status", "done", "--progress", "100")
        self.run_cli("add-node", "--title", "Other work", "--status", "ready")
        relation = ("--from", "TF-0001", "--to", "TF-0002", "--type", "depends_on")
        self.run_cli("add-edge", *relation)
        existing = ("--id", "TFE-0001")
        harness = self.root / "harness/specs/tasks/check.md"
        harness.parent.mkdir(parents=True, exist_ok=True)
        harness.write_text("check", encoding="utf-8")
        fields = {"purpose": "exercise ownership", "acceptance_criteria": ["ownership"],
                  "delivery_design": {"outputs": ["check.py"], "harness": "harness/specs/tasks/check.md",
                                      "checks": [{"criteria": ["ownership"], "argv": ["python", "check.py"]}]}}
        env = self.epoch_environment()
        self.begin_epoch(env)
        original_graph = json.loads(self.run_cli("show", "TF-0001", "--json"))

        def mutate(*args, session=None, epoch=None):
            flags = [] if session is None else ["--session-id", session, "--worktree", str(self.root),
                                                 "--claim-epoch", str(epoch)]
            return subprocess.run([sys.executable, "-X", "utf8", "-B", str(self.cli), *args,
                                   "--workspace", str(self.root), *flags], env=env, capture_output=True,
                                  encoding="utf-8", timeout=20)

        def reject(*args, reason, **owner):
            result = mutate(*args, **owner)
            self.assertNotEqual(result.returncode, 0, result.stdout)
            self.assertIn(reason, result.stderr)

        incoming = ("--from", "TF-0003", "--to", "TF-0001", "--type", "related_to")
        reject("add-edge", *incoming, reason="missing or stale claim epoch")
        reject("remove-edge", *existing, reason="missing or stale claim epoch")
        reject("add-node", "--title", "Unowned new relation", "--parent", "TF-0001",
               reason="missing or stale claim epoch")
        prelude = """import os, sys
sys.path.insert(0, sys.argv[1])
import task_forest as forest
forest.Store.save = lambda *args: os._exit(77)
raise SystemExit(forest.main(sys.argv[2:]))
"""
        crashed = self.transfer(env, "new", "edge-crash", prelude=prelude)
        self.assertEqual(crashed.returncode, 77, crashed.stderr + crashed.stdout)
        self.assertEqual(len(claim_continuity.pending(self.store.db)), 1)
        for command in (("add-edge", *incoming), ("remove-edge", *existing),
                        ("remove-edge", *relation), ("add-node", "--title", "Pending child", "--parent", "TF-0001")):
            reject(*command, session="owner", epoch=1, reason="requires reconciliation")
        self.assertEqual(json.loads(self.run_cli("show", "TF-0001", "--json")), original_graph)

        with patch.dict(os.environ, env, clear=True):
            claim_continuity.reconcile(self.store.db, self.policy)
        for command in (("add-edge", *incoming), ("remove-edge", *existing),
                        ("remove-edge", *relation), ("add-node", "--title", "Old child", "--parent", "TF-0001")):
            reject(*command, session="owner", epoch=1, reason="missing or stale claim epoch")
            reject(*command, session="owner", epoch=2, reason="claim owner changed")
        for command in (("add-edge", *incoming), ("remove-edge", *incoming), ("remove-edge", *existing),
                        ("add-node", "--title", "Current child", "--parent", "TF-0001", "--fields-json", json.dumps(fields))):
            result = mutate(*command, session="new", epoch=2)
            self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
        legacy = mutate("add-edge", "--from", "TF-0003", "--to", "TF-0002", "--type", "related_to")
        self.assertEqual(legacy.returncode, 0, legacy.stderr + legacy.stdout)

    def test_takeover_recovers_all_durable_write_boundaries(self):
        env = self.epoch_environment()
        self.begin_epoch(env)
        self.add(claimEpoch=1)
        base = """import contextlib, os, sys
sys.path.insert(0, sys.argv[1])
import task_forest as forest
import claim_continuity as continuity
"""
        scenarios = [
            """forest.Store.save = lambda *args: os._exit(77)""",
            """write = forest.write_json_atomic
def interrupted(path, value):
    write(path, value)
    if path.name == 'nodes.json':
        os._exit(77)
forest.write_json_atomic = interrupted""",
            """writer, count = continuity.writer, 0
@contextlib.contextmanager
def interrupted(state):
    global count
    count += 1
    with writer(state) as db:
        yield db
        if count == 2:
            os._exit(77)
continuity.writer = interrupted""",
        ]
        owner = "owner"
        for index, injection in enumerate(scenarios, 1):
            target = "next-" + str(index)
            result = self.epoch_cli(env, "reassign", "--operation-id", target, "--from-session-id", owner,
                "--from-worktree", str(self.root), session=target, epoch=index,
                prelude=base + injection + "\nraise SystemExit(forest.main(sys.argv[2:]))")
            self.assertEqual(result.returncode, 77, result.stderr + result.stdout)
            self.assertEqual(len(claim_continuity.pending(self.store.db)), 1)
            with patch.dict(os.environ, env, clear=True):
                claim_continuity.reconcile(self.store.db, self.policy)
            self.assertEqual(claim_continuity.pending(self.store.db), [])
            self.assertEqual(self.store.job("one")["recipientSessionId"], target)
            self.assertEqual(self.store.job("one")["recipientClaimEpoch"], index + 1)
            self.assertEqual(self.store.job("one")["status"], "queued")
            owner = target

    def test_checkpoint_handoff_hook_and_codex_resume_guard(self):
        git = ["git", "-C", str(self.root)]
        subprocess.run([*git, "init", "-q"], check=True, capture_output=True)
        subprocess.run([*git, "-c", "user.name=fixture", "-c", "user.email=f@example.invalid",
                        "commit", "--allow-empty", "-qm", "fixture"], check=True, capture_output=True)
        env = self.epoch_environment()
        self.begin_epoch(env)
        schema = self.root / "schema.json"
        schema.write_text("{}", encoding="utf-8")
        fixture_binary = self.root / "fixture-binary"
        fixture_binary.write_bytes(b"fixture executable")
        execution = {"mode": "desktop-attached", "serverIdentity": "desktop-one", "threadId": "thread-one",
            "sessionId": "owner", "epoch": 1, "binary": str(fixture_binary), "binaryVersion": "fixture",
            "binarySha256": workflow.sha256(fixture_binary), "schema": str(schema), "schemaSha256": workflow.sha256(schema)}
        payload = {"candidate": {"worktree": str(self.root),
                                "commit": continuation_checkpoint.git(str(self.root), "rev-parse", "HEAD"),
                                "dirtyFiles": {"schema.json": workflow.sha256(schema)}},
                   "cursor": 0, "pendingGates": ["review"], "consumedReceipts": [],
                   "nextAction": "Read receipts", "batch": "batch-fixture", "execution": execution}
        checkpoint = self.root / "checkpoint.json"
        checkpoint.write_text(json.dumps(payload), encoding="utf-8")
        self.add("pending-check", claimEpoch=1)
        hook = self.skill / "scripts/codex_hooks.py"
        stop = {"hook_event_name": "Stop", "session_id": "owner", "cwd": str(self.root)}
        missing = subprocess.run([sys.executable, "-X", "utf8", "-B", str(hook)], env=env,
            input=json.dumps(stop), capture_output=True, encoding="utf-8", timeout=20)
        self.assertIn("Save a Task Forest checkpoint", json.loads(missing.stdout)["systemMessage"])
        saved = self.epoch_cli(env, "checkpoint", "--file", str(checkpoint))
        self.assertEqual(saved.returncode, 0, saved.stderr + saved.stdout)
        record = json.loads(saved.stdout)
        route = {"state": self.store.path}
        def resume(saved, connected):
            with continuation_checkpoint.resume_authority(route, saved, connected) as thread:
                return thread
        with patch.dict(os.environ, env, clear=True):
            with self.assertRaisesRegex(ValueError, "connection identity changed"):
                resume(record, {**execution, "serverIdentity": "other-server", "status": "notLoaded",
                                "ownedLoadedThreads": []})
            with self.assertRaisesRegex(ValueError, "thread ownership unavailable"):
                resume(record, {**execution, "ownedLoadedThreads": []})
            self.assertEqual(resume(record, {**execution, "ownedLoadedThreads": ["thread-one"]}), "thread-one")
        self.assertIn("task_forest.py work --session-id owner", continuation_checkpoint.wake_input(record))
        for event in ("SessionStart", "UserPromptSubmit", "Stop", "Interrupt"):
            data = {"hook_event_name": event, "session_id": "owner", "cwd": str(self.root)}
            result = subprocess.run([sys.executable, "-X", "utf8", "-B", str(hook)], env=env,
                input=json.dumps(data), capture_output=True, encoding="utf-8", timeout=20)
            self.assertEqual(result.returncode, 0, result.stderr)
            output = json.loads(result.stdout)
            if event in {"SessionStart", "UserPromptSubmit"}:
                self.assertIn("Read receipts", output["hookSpecificOutput"]["additionalContext"])
            else:
                self.assertEqual(output, {})
        self.assertTrue(workflow.view(route, session_id="owner")["checkpoints"][0]["paused"])
        self.assertEqual(self.transfer(env, "new", "checkpoint-transfer").returncode, 0)
        self.assertEqual(workflow.view(route, session_id="owner")["checkpoints"], [])
        carried = workflow.view(route, session_id="new")["checkpoints"][0]
        self.assertEqual((carried["epoch"], carried["preparedAtEpoch"], carried["execution"]), (2, 1, None))
        self.assertEqual(carried["batch"], "batch-fixture")
        self.assertNotEqual(self.epoch_cli(env, "checkpoint", "--file", str(checkpoint)).returncode, 0)
        with patch.dict(os.environ, env, clear=True):
            with self.assertRaisesRegex(ValueError, "claim changed"):
                resume(record, {**execution, "ownedLoadedThreads": ["thread-one"]})
            with self.assertRaisesRegex(ValueError, "no current execution authority"):
                resume(carried, execution)
        execution.update(mode="headless-managed", sessionId="new", epoch=2)
        payload["clearPause"] = True
        payload["expectedRevision"] = carried["revision"]
        checkpoint.write_text(json.dumps(payload), encoding="utf-8")
        saved = self.epoch_cli(env, "checkpoint", "--file", str(checkpoint), session="new", epoch=2)
        self.assertEqual(saved.returncode, 0, saved.stderr + saved.stdout)
        record = json.loads(saved.stdout)
        with patch.dict(os.environ, env, clear=True):
            with self.assertRaisesRegex(ValueError, "thread ownership unavailable"):
                resume(record, {**execution, "reconciledHandoff": "other-operation"})
            self.assertEqual(resume(record, {**execution, "reconciledHandoff": "checkpoint-transfer"}), "thread-one")
            schema.write_text('{"changed":true}', encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "schema or claim binding"):
                resume(record, {**execution, "reconciledHandoff": "checkpoint-transfer"})

    def batch_fixture(self):
        git = ["git", "-C", str(self.root)]
        subprocess.run([*git, "init", "-q"], check=True, capture_output=True)
        subprocess.run([*git, "-c", "user.name=fixture", "-c", "user.email=f@example.invalid",
                        "commit", "--allow-empty", "-qm", "fixture"], check=True, capture_output=True)
        env = self.epoch_environment()
        self.begin_epoch(env)
        binary = self.root / "codex.exe"
        schema = self.root / "schema.json"
        binary.write_bytes(b"fixture binary")
        schema.write_bytes(b"{}")
        execution = {"mode": "desktop-attached", "serverIdentity": "server-one", "threadId": "thread-one",
                     "sessionId": "owner", "epoch": 1, "binary": str(binary), "binaryVersion": "fixture",
                     "binarySha256": workflow.sha256(binary), "schema": str(schema), "schemaSha256": workflow.sha256(schema)}
        candidate = {"worktree": str(self.root), "commit": continuation_checkpoint.git(str(self.root), "rev-parse", "HEAD"),
                     "dirtyFiles": {}}
        payload = {"candidate": candidate, "cursor": 0, "pendingGates": ["one", "two"], "consumedReceipts": [],
                   "nextAction": "Read receipts", "batch": "batch-one", "execution": execution}
        checkpoint = self.root / "checkpoint.json"
        checkpoint.write_text(json.dumps(payload), encoding="utf-8")
        saved = self.epoch_cli(env, "checkpoint", "--file", str(checkpoint))
        self.assertEqual(saved.returncode, 0, saved.stderr)
        return env, execution, payload, checkpoint

    def model_recovery_fixture(self, batch_id="batch-one"):
        env, execution, payload, checkpoint = self.batch_fixture()
        server_id = "ws/123/100.0"
        model_binding = dict(TEST_MODEL)
        execution.update(mode="headless-managed", serverIdentity=server_id, modelBinding=model_binding)
        payload.update(batch=batch_id, execution=execution,
                       expectedRevision=workflow.view(self.policy, "owner")["checkpoints"][0]["revision"])
        checkpoint.write_text(json.dumps(payload), encoding="utf-8")
        saved = self.epoch_cli(env, "checkpoint", "--file", str(checkpoint))
        self.assertEqual(saved.returncode, 0, saved.stderr + saved.stdout)
        self.add("one", claimEpoch=1, batchId=batch_id)
        continuation_batch.seal(self.store, batch_id, "TF-0001", "owner", 1, ["one"], [])
        job = self.store.job("one")
        job["status"] = "completed"
        self.store.save_job(job)
        terminal = {"id": "one", "status": "completed", "sha256": "a" * 64}
        with patch.object(continuation_batch, "terminal_fact", return_value=terminal):
            continuation_batch.evaluate(self.store, batch_id, queue.settle_unstarted_waits)

        class Rpc:
            def __init__(self):
                self.turns = []
                self.messages = []
                self.queued = []
                self.model_reads = []
                self.model_binding = dict(model_binding)

            def request(self, method, params):
                if method == "thread/loaded/list":
                    return {"data": ["thread-one"]}
                if method == "thread/read":
                    self.model_reads.append(params["threadId"])
                    return thread_response(params, self.model_binding)
                if method == "thread/turns/list":
                    return {"data": self.turns}
                if method == "thread/queue/add":
                    self.messages.append(params)
                    number = len(self.messages)
                    self.turns.append(user_turn(f"turn-{number}", params))
                    return {"queuedSubmission": submission(f"submission-{number}", params)}
                if method == "thread/queue/list":
                    return {"data": self.queued}
                raise AssertionError(method)

        rpc = Rpc()
        adapter = CodexWakeAdapter(rpc, execution,
            {"thread/read", "thread/queue/add", "thread/queue/list"})
        return batch_id, execution, model_binding, rpc, adapter

    def test_resource_wait_checks_candidate_only_before_execution(self):
        self.batch_fixture()
        self.add("waiting", claimEpoch=1, batchId="batch-one")
        continuation_batch.seal(self.store, "batch-one", "TF-0001", "owner", 1, ["waiting"], [])
        job = self.store.job("waiting")
        config = self.store.get("config")
        config.update(minFreeMiB=1, minCommitFreeMiB=1)
        self.store.put("config", config)
        snapshot = queue.probe(config)
        snapshot["memory"].update(freeBytes=0, commitFreeBytes=0)
        with patch.object(queue, "probe", return_value=snapshot), \
             patch.object(queue, "legacy_state", return_value={"active": False, "errors": []}), \
             patch.object(queue, "frozen_errors", wraps=queue.frozen_errors) as verify_bindings, \
             patch.object(continuation_batch, "verify_candidate", wraps=continuation_batch.verify_candidate) as verify_source:
            result = queue.reserve(self.store, "waiting")
            self.assertFalse(result["reserved"])
            verify_bindings.assert_not_called()
            verify_source.assert_not_called()
        with patch.object(continuation_batch, "verify_candidate", wraps=continuation_batch.verify_candidate) as verify_source:
            self.assertEqual(queue.batch_admission(self.store, job, verify_source=True), [])
            verify_source.assert_called_once()

    def test_headless_first_send_requires_bound_and_observed_model(self):
        batch_id, execution, _, rpc, adapter = self.model_recovery_fixture()
        record = continuation_batch.current_checkpoint(self.store, "TF-0001")
        initial = continuation_batch.get(self.store, batch_id)["wake"]
        for model in (None, {}, {**TEST_MODEL, "model": " "}, {"provider": TEST_MODEL["provider"]}):
            missing = {**execution, "modelBinding": model}
            unbound = CodexWakeAdapter(rpc, missing, adapter.methods)
            with self.subTest(model=model), patch.object(continuation_batch, "current_checkpoint",
                    return_value={**record, "execution": missing}), self.assertRaisesRegex(ValueError, "model binding"):
                continuation_batch.run_delivery(self.store, batch_id, unbound)
        self.assertEqual(continuation_batch.get(self.store, batch_id)["wake"], initial)
        with patch.object(adapter, "methods", {"thread/queue/add", "thread/queue/list"}), \
                self.assertRaisesRegex(ValueError, "cannot verify"):
            continuation_batch.run_delivery(self.store, batch_id, adapter)
        rpc.model_binding["reasoningEffort"] = "low"
        with self.assertRaisesRegex(ValueError, "model binding changed"):
            continuation_batch.run_delivery(self.store, batch_id, adapter)
        self.assertEqual(rpc.messages, [])
        self.assertEqual(continuation_batch.get(self.store, batch_id)["wake"], initial)

    def test_checkpoint_refresh_restores_unsent_attempt_but_lost_reply_never_resends(self):
        batch_id, _, _, rpc, adapter = self.model_recovery_fixture()
        record = continuation_batch.current_checkpoint(self.store, "TF-0001")
        original = continuation_batch.get(self.store, batch_id)
        refreshed = {**record, "updatedAt": time.time() + 1}
        with patch.object(continuation_batch, "current_checkpoint", side_effect=[record, record, refreshed]):
            self.assertEqual(continuation_batch.run_delivery(self.store, batch_id, adapter), original)
        self.assertEqual(continuation_batch.get(self.store, batch_id), original)
        self.assertEqual(rpc.messages, [])
        request = rpc.request

        def lose_response(method, params):
            if method == "thread/queue/add":
                rpc.messages.append(params)
                raise OSError("lost reply")
            return request(method, params)

        with patch.object(rpc, "request", side_effect=lose_response), self.assertRaisesRegex(OSError, "lost reply"):
            continuation_batch.run_delivery(self.store, batch_id, adapter)
        for _ in range(2):
            uncertain = continuation_batch.run_delivery(self.store, batch_id, adapter)
            self.assertEqual(uncertain["wake"]["activeAttempt"]["status"], "intent")
        rpc.queued.append(submission("original", rpc.messages[0]))
        other_client = {**rpc.queued[0], "clientUserMessageId": "another-client"}
        rpc.turns.append(user_turn("turn-1", rpc.messages[0]))
        for first, second in ((rpc.queued[0], other_client), (other_client, rpc.queued[0])):
            def queue_pages(method, params):
                if method != "thread/queue/list":
                    return request(method, params)
                if "cursor" not in params:
                    return {"data": [first], "nextCursor": "next"}
                self.assertEqual(params["cursor"], "next")
                return {"data": [second]}

            with patch.object(rpc, "request", side_effect=queue_pages), self.assertRaisesRegex(
                    ValueError, "ambiguous Codex submission across clients"):
                continuation_batch.run_delivery(self.store, batch_id, adapter)
            wake = continuation_batch.get(self.store, batch_id)["wake"]
            self.assertEqual(wake["activeAttempt"]["status"], "intent")
            self.assertFalse(wake["activeAttempt"].get("submissionId"))
            self.assertIsNone(continuation_batch.consuming_attempt(wake))
        matched = continuation_batch.run_delivery(self.store, batch_id, adapter)["wake"]
        self.assertEqual(continuation_batch.consuming_attempt(matched)["turnId"], "turn-1")
        self.assertEqual(matched["lastSubmissionId"], "original")
        self.assertEqual(len(rpc.messages), 1)
        self.assertEqual(len([e for e in self.store.events() if e["kind"] == "continuation_delivery_not_sent"]), 1)

    def test_legacy_wakes_require_unique_history_and_consumed_reads_are_idempotent(self):
        batch_id, execution, _, rpc, adapter = self.model_recovery_fixture()
        record = continuation_batch.current_checkpoint(self.store, "TF-0001")
        legacy = continuation_batch.get(self.store, batch_id)
        wake = legacy["wake"]
        prompt = continuation_batch.delivery_input(record, legacy)
        wake.update(recipient={key: execution[key] for key in ("sessionId", "epoch", "threadId", "serverIdentity")},
                    submissionId="historic", promptSha256=hashlib.sha256(prompt.encode()).hexdigest(),
                    deliveryStartedAt=1, deliveredAt=2, status="delivered")
        params = {"clientUserMessageId": wake["id"], "input": [{"type": "text", "text": prompt}]}
        original = user_turn("historic-turn", params)

        def acknowledge():
            return continuation_batch.receive(self.store, batch_id, wake["id"], "owner", 1,
                                              "historic-turn", {"one": "a" * 64})

        with patch.object(continuation_batch, "terminal_fact", return_value=wake["receipts"][0]):
            for status in ("delivered", "turn_started"):
                if status == "turn_started":
                    wake.update(status=status, turnId="historic-turn", turnStartedAt=3)
                with self.store.transaction():
                    continuation_batch.save(self.store, legacy)
                rpc.turns[:] = [original, user_turn("duplicate", params)]
                with self.assertRaisesRegex(ValueError, "ambiguous"):
                    continuation_batch.run_delivery(self.store, batch_id, adapter)
                with self.assertRaisesRegex(ValueError, "matching current-owner turn"):
                    acknowledge()
                rpc.turns[:] = [original]
                restored = continuation_batch.run_delivery(self.store, batch_id, adapter)["wake"]
                self.assertEqual((restored["lastSubmissionId"], restored["turnId"]), ("historic", "historic-turn"))
                consumed = acknowledge()
                self.assertEqual(consumed["wake"]["consumedSubmissionId"], "historic")
                self.assertEqual(acknowledge(), consumed)
            wake.update(status="consumed", consumedAt=4, consumedBy="owner")
            with self.store.transaction():
                continuation_batch.save(self.store, legacy)
            before = self.store.events()
            self.assertEqual(acknowledge(), legacy)
            self.assertEqual(continuation_batch.get(self.store, batch_id), legacy)
            self.assertEqual(self.store.events(), before)
        self.assertEqual(rpc.messages, [])

    def start_registered_delivery(self, batch_id, execution, adapter):
        channel = {"pid": 123, "createdAt": 100.0, "serverIdentity": execution["serverIdentity"],
                   "endpoint": "ws://127.0.0.1:12345", "tokenFile": str(self.root / "token")}
        original = continuation_batch.bind_delivery(self.store, batch_id, "owner", 1, channel)["deliveryChannel"]
        continuation_batch.run_delivery(self.store, batch_id, adapter, original)
        return channel, original

    def transfer_registered_delivery(self, batch_id, execution, channel, adapter, original, operation):
        env = self.epoch_environment()
        handoff = self.transfer(env, "new", operation)
        self.assertEqual(handoff.returncode, 0, handoff.stderr)
        execution.update(sessionId="new", epoch=2)
        checkpoint = self.root / "checkpoint.json"
        payload = json.loads(checkpoint.read_text(encoding="utf-8"))
        payload["expectedRevision"] = workflow.view(self.policy, "new")["checkpoints"][0]["revision"]
        checkpoint.write_text(json.dumps({**payload, "execution": execution}), encoding="utf-8")
        saved = self.epoch_cli(env, "checkpoint", "--file", str(checkpoint), session="new", epoch=2)
        self.assertEqual(saved.returncode, 0, saved.stderr)
        bound = continuation_batch.bind_delivery(self.store, batch_id, "new", 2, channel)
        current = bound["deliveryChannel"]
        with self.assertRaisesRegex(ValueError, "registration changed"):
            continuation_batch.run_delivery(self.store, batch_id, adapter, original)
        return current

    def test_handoff_after_turn_start_needs_unique_history_to_consume(self):
        batch_id, execution, _, rpc, adapter = self.model_recovery_fixture()
        channel, original = self.start_registered_delivery(batch_id, execution, adapter)
        started = continuation_batch.run_delivery(self.store, batch_id, adapter, original)["wake"]
        self.assertEqual(started["status"], "turn_started")
        rpc.turns.append(user_turn("duplicate", rpc.messages[0]))
        with self.assertRaisesRegex(ValueError, "ambiguous"):
            continuation_batch.run_delivery(self.store, batch_id, adapter, original)
        self.assertTrue(continuation_batch.get(self.store, batch_id)["wake"]["reconcileRequired"])
        current = self.transfer_registered_delivery(batch_id, execution, channel, adapter, original,
                                                    "turn-started-transfer")

        def consume(session, epoch):
            return continuation_batch.receive(self.store, batch_id, started["id"], session, epoch,
                                              started["turnId"], {"one": "a" * 64})["wake"]

        with self.assertRaisesRegex(ValueError, "ambiguous"):
            continuation_batch.run_delivery(self.store, batch_id, adapter, current)
        self.assertEqual(continuation_batch.get(self.store, batch_id)["wake"]["recipient"], started["recipient"])
        with self.assertRaisesRegex(ValueError, "matching current-owner turn"):
            consume("new", 2)
        rpc.turns.pop()
        with patch.object(adapter, "deliver", side_effect=AssertionError("existing turn must not be sent again")):
            confirmed = continuation_batch.run_delivery(self.store, batch_id, adapter, current)["wake"]
        self.assertEqual(confirmed["previousRecipient"], started["recipient"])
        self.assertEqual((confirmed["recipient"]["sessionId"], confirmed["recipient"]["epoch"]), ("new", 2))
        self.assertNotIn("reconcileRequired", confirmed)
        for key in ("attempts", "turnId", "lastSubmissionId", "receipts"):
            self.assertEqual(confirmed[key], started[key])
        with patch.object(continuation_batch, "terminal_fact", return_value=started["receipts"][0]):
            with self.assertRaises(ValueError):
                consume("owner", 1)
            consumed = consume("new", 2)
            self.assertEqual(consume("new", 2), consumed)
        self.assertEqual((consumed["consumedAttempt"], consumed["consumedSubmissionId"]), (1, "submission-1"))
        self.assertEqual(len(rpc.messages), 1)

    def test_handoff_during_backoff_reconfirms_before_retrying_for_new_owner(self):
        batch_id, execution, model, rpc, adapter = self.model_recovery_fixture()
        channel, original = self.start_registered_delivery(batch_id, execution, adapter)
        rpc.turns[0].update(status="failed", error=failed_provider(503))
        pending = continuation_batch.run_delivery(self.store, batch_id, adapter, original)
        first = pending["wake"]["attempts"][0]
        with self.store.transaction():
            pending["wake"]["retryAfter"] = time.time() + 3600
            continuation_batch.save(self.store, pending)
        current = self.transfer_registered_delivery(batch_id, execution, channel, adapter, original,
                                                    "retry-backoff-transfer")
        self.assertEqual(continuation_batch.run_delivery(self.store, batch_id, adapter, current)["wake"], pending["wake"])
        with self.store.transaction():
            batch = continuation_batch.get(self.store, batch_id)
            batch["wake"]["retryAfter"] = 0
            continuation_batch.save(self.store, batch)
        rpc.turns[0]["error"] = failed_provider(502)
        with self.assertRaisesRegex(ValueError, "no longer confirmed"):
            continuation_batch.run_delivery(self.store, batch_id, adapter, current)
        self.assertEqual(len(rpc.messages), 1)
        rpc.turns[0]["error"] = failed_provider(503)
        retried = continuation_batch.run_delivery(self.store, batch_id, adapter, current)["wake"]
        self.assertEqual(retried["previousRecipient"], pending["wake"]["recipient"])
        self.assertEqual((retried["recipient"]["sessionId"], retried["recipient"]["epoch"]), ("new", 2))
        self.assertEqual(retried["attempts"][0], first)
        self.assertEqual(retried["activeAttempt"]["modelBinding"], model)
        self.assertEqual((retried["submissionId"], retried["lastSubmissionId"]), ("submission-1", "submission-2"))
        self.assertIn("claim epoch 2", rpc.messages[-1]["input"][0]["text"])
        started = continuation_batch.run_delivery(self.store, batch_id, adapter, current)["wake"]
        with patch.object(continuation_batch, "terminal_fact", return_value=started["receipts"][0]):
            consumed = continuation_batch.receive(self.store, batch_id, started["id"], "new", 2,
                                                  "turn-2", {"one": "a" * 64})
        self.assertEqual(consumed["wake"]["consumedAttempt"], 2)
        self.assertEqual(len(rpc.messages), 2)

    def test_provider_recovery_is_same_model_bounded_and_requires_no_effects(self):
        batch_id, execution, model_binding, rpc, adapter = self.model_recovery_fixture()
        delivered = continuation_batch.run_delivery(self.store, batch_id, adapter)
        self.assertEqual(delivered["wake"]["status"], "delivered")
        self.assertEqual(len(rpc.messages), 1)

        for index, code in enumerate(("502", "503", "429")):
            turn = rpc.turns[index]
            turn.update(status="failed", error=failed_provider(int(code)))
            result = continuation_batch.run_delivery(self.store, batch_id, adapter)
            if index < 2:
                self.assertEqual(result["wake"]["status"], "pending")
                self.assertEqual(result["wake"]["attempts"][-1]["providerErrorCode"], code)
                self.assertFalse(result["wake"]["attempts"][-1]["sideEffectsObserved"])
                self.assertEqual(len(rpc.messages), index + 1)
                with self.store.transaction():
                    current = continuation_batch.get(self.store, batch_id)
                    current["wake"]["retryAfter"] = 0
                    continuation_batch.save(self.store, current)
                result = continuation_batch.run_delivery(self.store, batch_id, adapter)
                self.assertEqual(result["wake"]["status"], "delivered")
            else:
                self.assertEqual(result["wake"]["status"], "recovery_exhausted")

        wake = continuation_batch.get(self.store, batch_id)["wake"]
        self.assertEqual(len(wake["attempts"]), 3)
        self.assertEqual([item["number"] for item in wake["attempts"]], [1, 2, 3])
        self.assertEqual([item["modelBinding"] for item in wake["attempts"]], [model_binding] * 3)
        self.assertEqual(len({item["clientUserMessageId"] for item in wake["attempts"]}), 3)
        self.assertTrue(rpc.model_reads)
        self.assertEqual(set(rpc.model_reads), {"thread-one"})

    def test_provider_recovery_stops_after_a_turn_effect(self):
        batch_id, _, _, rpc, adapter = self.model_recovery_fixture()
        continuation_batch.run_delivery(self.store, batch_id, adapter)
        rpc.turns[0].update(status="failed", error=failed_provider())
        rpc.turns[0]["items"].append({"type": "commandExecution", "command": "already started"})
        stopped = continuation_batch.run_delivery(self.store, batch_id, adapter)
        self.assertEqual(stopped["wake"]["status"], "recovery_blocked")
        self.assertEqual(stopped["wake"]["retryStoppedReason"], "turn_effects_may_have_started")
        self.assertEqual(len(rpc.messages), 1)
        self.assertEqual(len(stopped["wake"]["attempts"]), 1)

    def test_manual_pause_blocks_provider_error_recovery_retry(self):
        batch_id, _, model_binding, rpc, adapter = self.model_recovery_fixture()
        continuation_batch.run_delivery(self.store, batch_id, adapter)
        rpc.turns[0].update(status="failed", error=failed_provider(503))
        scheduled = continuation_batch.run_delivery(self.store, batch_id, adapter)
        self.assertEqual(scheduled["wake"]["status"], "pending")
        self.assertEqual(scheduled["wake"]["retryModelBinding"], model_binding)
        with self.store.transaction():
            current = continuation_batch.get(self.store, batch_id)
            current["wake"]["retryAfter"] = 0
            continuation_batch.save(self.store, current)
            record = continuation_batch.current_checkpoint(self.store, "TF-0001")
            record["paused"] = True
            record["revision"] += 1
            self.store.db.execute(
                "UPDATE claim_checkpoints SET data=? WHERE task=?",
                (json.dumps(record, ensure_ascii=False), "TF-0001"),
            )
        with self.assertRaisesRegex(ValueError, "unpaused checkpoint"):
            continuation_batch.run_delivery(self.store, batch_id, adapter)
        self.assertEqual(len(rpc.messages), 1)
        still_pending = continuation_batch.get(self.store, batch_id)["wake"]
        self.assertEqual(still_pending["status"], "pending")
        self.assertEqual(len(still_pending["attempts"]), 1)

    def test_unmaterialized_idle_thread_is_ready_and_reconciles_queued_submission(self):
        from codex_wake_adapter import CodexWakeAdapter, RpcError

        class UnmaterializedRpc:
            def __init__(self):
                self.status = "idle"
                self.queued = []

            def request(self, method, params):
                if method == "thread/turns/list":
                    raise RpcError(method, {"code": -32600, "message": "thread t1 is not materialized yet"})
                if method == "thread/read":
                    return {"thread": {"id": params["threadId"], "status": {"type": self.status}}}
                if method == "thread/queue/list":
                    return {"data": list(self.queued), "nextCursor": None}
                raise AssertionError(method)

        rpc = UnmaterializedRpc()
        adapter = CodexWakeAdapter(rpc, {"threadId": "t1"}, {"thread/read", "thread/queue/add", "thread/queue/list"})
        self.assertTrue(adapter.ready("t1"))
        rpc.status = "active"
        self.assertFalse(adapter.ready("t1"))
        text = "wake body"
        digest = hashlib.sha256(text.encode()).hexdigest()
        rpc.queued.append({"id": "sub-1", "clientUserMessageId": "cid-1", "input": [{"type": "text", "text": text}]})
        wake = {"id": "w1", "attempts": [{"number": 1, "clientUserMessageId": "cid-1", "promptSha256": digest, "submissionId": "sub-1"}],
                "activeAttempt": {"number": 1, "clientUserMessageId": "cid-1", "promptSha256": digest, "submissionId": "sub-1"}}
        reconciled = adapter.reconcile("t1", wake, "sub-1")
        self.assertEqual(reconciled["submissionId"], "sub-1")
        self.assertNotIn("turnId", reconciled)
        wake["activeAttempt"]["turnId"] = "turn-already-seen"
        with self.assertRaises(RpcError):
            adapter.reconcile("t1", wake, "sub-1")

    def test_unmaterialized_error_on_later_page_fails_closed(self):
        from codex_wake_adapter import CodexWakeAdapter, RpcError

        text = "wake body"
        digest = hashlib.sha256(text.encode()).hexdigest()
        matching = user_turn("turn-1", {"clientUserMessageId": "cid-1", "input": [{"type": "text", "text": text}]},
                             status="completed")

        for first_page_items in ([matching], []):
            with self.subTest(first_page_count=len(first_page_items)):
                class PaginatedErrorRpc:
                    def request(self, method, params):
                        if method == "thread/turns/list":
                            if "cursor" not in params:
                                return {"data": list(first_page_items), "nextCursor": "page-2"}
                            raise RpcError(method, {"code": -32600, "message": "thread t1 is not materialized yet"})
                        if method == "thread/read":
                            return {"thread": {"id": params["threadId"], "status": {"type": "idle"}}}
                        if method == "thread/queue/list":
                            return {"data": [], "nextCursor": None}
                        raise AssertionError(method)

                adapter = CodexWakeAdapter(
                    PaginatedErrorRpc(), {"threadId": "t1"},
                    {"thread/read", "thread/queue/add", "thread/queue/list"},
                )
                with self.assertRaises(RpcError):
                    adapter.ready("t1")
                wake = {
                    "id": "w1",
                    "attempts": [{"number": 1, "clientUserMessageId": "cid-1", "promptSha256": digest, "submissionId": "sub-1"}],
                    "activeAttempt": {"number": 1, "clientUserMessageId": "cid-1", "promptSha256": digest, "submissionId": "sub-1"},
                }
                with self.assertRaises(RpcError):
                    adapter.reconcile("t1", wake, "sub-1")

    def test_started_turn_terminal_provider_error_retries_on_same_model(self):
        batch_id, _, model_binding, rpc, adapter = self.model_recovery_fixture()
        continuation_batch.run_delivery(self.store, batch_id, adapter)
        started = continuation_batch.run_delivery(self.store, batch_id, adapter)
        self.assertEqual(started["wake"]["status"], "turn_started")

        rpc.turns[0].update(status="failed", error=failed_provider())
        failed = continuation_batch.run_delivery(self.store, batch_id, adapter)
        self.assertEqual(failed["wake"]["status"], "pending")
        self.assertEqual(failed["wake"]["attempts"][0]["status"], "failed")
        self.assertEqual(failed["wake"]["attempts"][0]["modelBinding"], model_binding)

        with self.store.transaction():
            current = continuation_batch.get(self.store, batch_id)
            current["wake"]["retryAfter"] = 0
            continuation_batch.save(self.store, current)
        retried = continuation_batch.run_delivery(self.store, batch_id, adapter)
        self.assertEqual(retried["wake"]["status"], "delivered")
        self.assertEqual(len(rpc.messages), 2)
        self.assertEqual([item["modelBinding"] for item in retried["wake"]["attempts"]],
                         [model_binding, model_binding])
        self.assertNotEqual(*[item["clientUserMessageId"] for item in retried["wake"]["attempts"]])

    def test_provider_recovery_rejects_changed_thread_model(self):
        batch_id, _, _, rpc, adapter = self.model_recovery_fixture()
        continuation_batch.run_delivery(self.store, batch_id, adapter)
        rpc.turns[0].update(status="failed", error=failed_provider(502))
        rpc.model_binding["model"] = "fixture/other-model"
        with self.assertRaisesRegex(ValueError, "model binding changed"):
            continuation_batch.run_delivery(self.store, batch_id, adapter)
        self.assertEqual(len(rpc.messages), 1)

    def test_retry_fences_joint_checkpoint_and_thread_drift_during_backoff(self):
        batch_id, execution, model, rpc, adapter = self.model_recovery_fixture()
        continuation_batch.run_delivery(self.store, batch_id, adapter)
        rpc.turns[0].update(status="failed", error=failed_provider(502, "responseTooManyFailedAttempts"))
        pending = continuation_batch.run_delivery(self.store, batch_id, adapter)
        self.assertEqual(pending["wake"]["retryModelBinding"], model)
        with self.store.transaction():
            pending["wake"]["retryAfter"] = 0
            continuation_batch.save(self.store, pending)
        for key, value in (("model", "another-model"), ("reasoningEffort", "low"), ("provider", "other")):
            with self.subTest(key=key):
                changed = {**model, key: value}
                rpc.model_binding = changed
                current = continuation_batch.current_checkpoint(self.store, "TF-0001")
                current["execution"]["modelBinding"] = changed
                with patch.object(continuation_batch, "current_checkpoint", return_value=current), \
                     self.assertRaisesRegex(ValueError, "first delivery model binding changed"):
                    continuation_batch.run_delivery(self.store, batch_id, adapter)
        rpc.model_binding = model
        with self.store.transaction():
            pending["wake"]["retryModelBinding"] = changed
            continuation_batch.save(self.store, pending)
        with self.assertRaisesRegex(ValueError, "first delivery model binding changed"):
            continuation_batch.run_delivery(self.store, batch_id, adapter)
        self.assertEqual(len(rpc.messages), 1)

    def test_unconfirmed_provider_errors_and_incomplete_turns_do_not_retry(self):
        batch_id, _, _, rpc, adapter = self.model_recovery_fixture()
        baseline = continuation_batch.run_delivery(self.store, batch_id, adapter)
        for error in ({"message": "temporarily unavailable, ticket 503"},
                      {"message": "HTTP 429", "codexErrorInfo": "unauthorized", "code": 429},
                      {**failed_provider(400), "message": "bad gateway 502"},
                      {**failed_provider(), "statusCode": 400}, failed_provider(None),
                      failed_provider(503, "unknownFailure")):
            with self.subTest(error=error):
                with self.store.transaction():
                    continuation_batch.save(self.store, baseline)
                rpc.turns[0].update(status="failed", error=error)
                result = continuation_batch.run_delivery(self.store, batch_id, adapter)
                self.assertEqual(result["wake"]["status"], "provider_failed", error)
                self.assertIsNone(result["wake"]["retryAfter"])
        with self.store.transaction():
            continuation_batch.save(self.store, baseline)
        rpc.turns[0].update(error=failed_provider())
        for view in ("summary", "notLoaded", None):
            rpc.turns[0]["itemsView"] = view
            with self.assertRaisesRegex(ValueError, "incomplete Codex turn history"):
                continuation_batch.run_delivery(self.store, batch_id, adapter)
        rpc.turns[0]["itemsView"] = "full"
        rpc.turns[0]["items"][0]["content"] = [{**rpc.messages[0]["input"][0], "mcpToolCall": {}}]
        blocked = continuation_batch.run_delivery(self.store, batch_id, adapter)
        self.assertEqual(blocked["wake"]["status"], "recovery_blocked")
        self.assertEqual(len(rpc.messages), 1)

    def test_duplicate_prompt_requires_unique_client_and_stable_turn(self):
        batch_id, _, _, rpc, adapter = self.model_recovery_fixture()
        continuation_batch.run_delivery(self.store, batch_id, adapter)
        correct = rpc.turns[0]
        wrong = user_turn("other", {**rpc.messages[0], "clientUserMessageId": "another-client"})
        wrong.update(status="failed", error=failed_provider())
        rpc.turns[:] = [wrong]
        self.assertEqual(continuation_batch.run_delivery(self.store, batch_id, adapter)["wake"]["status"], "delivered")
        duplicate = user_turn("duplicate", rpc.messages[0])
        rpc.turns[:] = [correct, duplicate]
        with self.assertRaisesRegex(ValueError, "ambiguous"):
            continuation_batch.run_delivery(self.store, batch_id, adapter)
        rpc.turns[:] = [correct, wrong]
        started = continuation_batch.run_delivery(self.store, batch_id, adapter)
        self.assertEqual(started["wake"]["turnId"], "turn-1")
        rpc.turns[:] = [duplicate]
        with self.assertRaisesRegex(ValueError, "changed Codex turn"):
            continuation_batch.run_delivery(self.store, batch_id, adapter)
        self.assertEqual(len(rpc.messages), 1)

    def test_ambiguous_queue_and_paginated_duplicate_turns_stay_unreconciled(self):
        batch_id, _, _, rpc, adapter = self.model_recovery_fixture()
        wake = continuation_batch.run_delivery(self.store, batch_id, adapter)["wake"]
        original = rpc.messages[0]
        pages = [{"data": []}, {"data": rpc.turns, "nextCursor": "older"}, {"data": [user_turn("duplicate", original)]}]
        with patch.object(rpc, "request", side_effect=pages) as read, self.assertRaisesRegex(ValueError, "ambiguous"):
            adapter.reconcile("thread-one", wake, "submission-1")
        self.assertEqual(read.call_args.args[1]["cursor"], "older")
        del wake["activeAttempt"]["submissionId"]
        queued = {"data": [submission("s1", original), submission("s2", original)]}
        with patch.object(rpc, "request", return_value=queued), self.assertRaisesRegex(ValueError, "ambiguous"):
            adapter.reconcile("thread-one", wake, None)
        self.assertEqual(len(rpc.messages), 1)

    def test_retry_waits_for_idle_and_rechecks_the_confirmed_failure(self):
        batch_id, _, _, rpc, adapter = self.model_recovery_fixture()
        continuation_batch.run_delivery(self.store, batch_id, adapter)
        turn = rpc.turns[0]
        turn.update(status="failed", error=failed_provider())
        turn["items"][0].update(startedAtMs=100, completedAtMs=None)
        turn["items"].append({"id": "r", "type": "reasoning", "summary": [], "content": [],
                              "startedAtMs": None, "completedAtMs": 103})
        pending = continuation_batch.run_delivery(self.store, batch_id, adapter)
        self.assertEqual(pending["wake"]["status"], "pending")
        with self.store.transaction():
            pending["wake"]["retryAfter"] = 0
            continuation_batch.save(self.store, pending)
        rpc.turns.append({"id": "busy", "itemsView": "full", "items": [], "status": "inProgress"})
        self.assertEqual(continuation_batch.run_delivery(self.store, batch_id, adapter), pending)
        self.assertEqual(continuation_batch.get(self.store, batch_id), pending)
        rpc.turns.pop()
        rpc.queued.append(submission("another-submission", rpc.messages[0]))
        with self.assertRaisesRegex(ValueError, "ambiguous"):
            continuation_batch.run_delivery(self.store, batch_id, adapter)
        rpc.queued.clear()
        for value in (True, "103", 2 ** 63):
            turn["items"][1]["completedAtMs"] = value
            with self.assertRaisesRegex(ValueError, "no longer confirmed"):
                continuation_batch.run_delivery(self.store, batch_id, adapter)
        turn["items"][1]["completedAtMs"] = 103
        self.assertEqual(len(rpc.messages), 1)
        self.assertEqual(continuation_batch.get(self.store, batch_id)["wake"], pending["wake"])
        retried = continuation_batch.run_delivery(self.store, batch_id, adapter)
        self.assertEqual(retried["wake"]["status"], "delivered")
        self.assertEqual(len(rpc.messages), 2)

    def start_provider_backoff(self, batch_id, rpc, adapter):
        continuation_batch.run_delivery(self.store, batch_id, adapter)
        rpc.turns[-1].update(status="failed", error=failed_provider())
        pending = continuation_batch.run_delivery(self.store, batch_id, adapter)
        self.assertEqual(pending["wake"]["status"], "pending")
        with self.store.transaction():
            pending["wake"]["retryAfter"] = 0
            continuation_batch.save(self.store, pending)
        return pending

    def test_bound_turn_without_client_keeps_command_veto_after_restart(self):
        batch_id, _, _, rpc, adapter = self.model_recovery_fixture()
        pending = self.start_provider_backoff(batch_id, rpc, adapter)
        turn = rpc.turns[0]
        self.assertEqual(turn["id"], pending["wake"]["activeAttempt"]["turnId"])
        user = turn["items"][0]
        client = user["clientId"]
        user["clientId"] = None
        turn["items"].append({"id": "late", "type": "commandExecution"})
        with self.assertRaisesRegex(ValueError, "ambiguous"):
            continuation_batch.run_delivery(self.store, batch_id, adapter)
        user["clientId"] = client
        turn["items"].pop()
        self.store.close()
        self.store = queue.Store(self.store.path)
        wake = continuation_batch.run_delivery(self.store, batch_id, adapter)["wake"]
        self.assertTrue(wake["attempts"][0]["sideEffectsObserved"])
        self.assertEqual(wake["status"], "recovery_blocked")
        self.assertIsNone(wake["retryAfter"])
        self.assertIsNone(continuation_batch.consuming_attempt(wake))
        self.assertEqual(len(rpc.messages), 1)

    def test_bound_turn_conflict_records_effect_without_granting_consumption(self):
        batch_id, _, _, rpc, adapter = self.model_recovery_fixture()
        continuation_batch.run_delivery(self.store, batch_id, adapter)
        started = continuation_batch.run_delivery(self.store, batch_id, adapter)["wake"]
        turn = rpc.turns[0]
        user = turn["items"].pop()
        turn["items"].append({"id": "tool", "type": "mcpToolCall"})
        with self.assertRaisesRegex(ValueError, "ambiguous"):
            continuation_batch.run_delivery(self.store, batch_id, adapter)
        suspended = continuation_batch.get(self.store, batch_id)["wake"]
        self.assertTrue(suspended["activeAttempt"]["sideEffectsObserved"])
        self.assertTrue(suspended["reconcileRequired"])
        with self.assertRaisesRegex(ValueError, "matching current-owner turn"):
            continuation_batch.receive(self.store, batch_id, started["id"], "owner", 1, "turn-1", {"one": "a" * 64})
        turn["items"] = [user]
        turn.update(status="failed", error=failed_provider())
        blocked = continuation_batch.run_delivery(self.store, batch_id, adapter)["wake"]
        self.assertEqual(blocked["status"], "recovery_blocked")
        self.assertEqual(len(rpc.messages), 1)

    def test_websocket_page_timeout_fences_consumption_until_full_scan(self):
        from websocket import WebSocketTimeoutException

        batch_id, _, _, rpc, adapter = self.model_recovery_fixture()
        continuation_batch.run_delivery(self.store, batch_id, adapter)
        started = continuation_batch.run_delivery(self.store, batch_id, adapter)["wake"]
        rpc.turns[0]["items"].append({"id": "tool", "type": "mcpToolCall"})
        request = rpc.request

        def timeout(method, params):
            if method != "thread/turns/list":
                return request(method, params)
            if "cursor" not in params:
                return {"data": rpc.turns, "nextCursor": "older"}
            self.assertFalse(self.store.db.in_transaction)
            self.assertIsNone(continuation_batch.consuming_attempt(continuation_batch.get(self.store, batch_id)["wake"]))
            raise WebSocketTimeoutException("page timed out")

        with patch.object(rpc, "request", side_effect=timeout), self.assertRaises(WebSocketTimeoutException):
            continuation_batch.run_delivery(self.store, batch_id, adapter)
        self.store.close()
        self.store = queue.Store(self.store.path)
        saved = continuation_batch.get(self.store, batch_id)
        self.assertEqual(saved["deliveryError"], "WebSocketTimeoutException")
        self.assertTrue(saved["wake"]["reconcileRequired"])
        self.assertTrue(saved["wake"]["activeAttempt"]["sideEffectsObserved"])
        with self.assertRaisesRegex(ValueError, "matching current-owner turn"):
            continuation_batch.receive(self.store, batch_id, started["id"], "owner", 1, "turn-1", {"one": "a" * 64})
        confirmed = continuation_batch.run_delivery(self.store, batch_id, adapter)
        self.assertNotIn("deliveryError", confirmed)
        self.assertNotIn("reconcileRequired", confirmed["wake"])
        with patch.object(continuation_batch, "terminal_fact", return_value=started["receipts"][0]):
            result = continuation_batch.receive(self.store, batch_id, started["id"], "owner", 1, "turn-1", {"one": "a" * 64})
        self.assertEqual(result["wake"]["status"], "consumed")
        self.assertEqual(len(rpc.messages), 1)

    def test_first_page_effect_survives_timeout_during_retry_and_restart(self):
        batch_id, _, _, rpc, adapter = self.model_recovery_fixture()
        self.start_provider_backoff(batch_id, rpc, adapter)
        rpc.turns[0]["items"].append({"id": "late", "type": "commandExecution"})
        request = rpc.request

        def timeout(method, params):
            if method != "thread/turns/list":
                return request(method, params)
            self.assertFalse(self.store.db.in_transaction)
            if "cursor" not in params:
                return {"data": rpc.turns, "nextCursor": "older"}
            saved = continuation_batch.get(self.store, batch_id)["wake"]
            self.assertTrue(saved["activeAttempt"]["sideEffectsObserved"])
            self.assertEqual(saved["status"], "recovery_blocked")
            raise TimeoutError("next page unavailable")

        with patch.object(rpc, "request", side_effect=timeout), self.assertRaisesRegex(TimeoutError, "next page"):
            continuation_batch.run_delivery(self.store, batch_id, adapter)
        rpc.turns[0]["items"].pop()
        self.store.close()
        self.store = queue.Store(self.store.path)
        blocked = continuation_batch.run_delivery(self.store, batch_id, adapter)["wake"]
        self.assertEqual(blocked["status"], "recovery_blocked")
        self.assertTrue(blocked["attempts"][0]["sideEffectsObserved"])
        self.assertIsNone(blocked["retryAfter"])
        self.assertEqual(len(rpc.messages), 1)

    def test_running_turn_latches_effect_before_repeated_cursor_and_defers_consumption(self):
        batch_id, _, _, rpc, adapter = self.model_recovery_fixture()
        continuation_batch.run_delivery(self.store, batch_id, adapter)
        started = continuation_batch.run_delivery(self.store, batch_id, adapter)["wake"]
        rpc.turns[0]["items"].append({"id": "tool", "type": "mcpToolCall"})
        request = rpc.request

        def repeated_cursor(method, params):
            if method != "thread/turns/list":
                return request(method, params)
            return {"data": [] if "cursor" in params else rpc.turns, "nextCursor": "cycle"}

        with patch.object(rpc, "request", side_effect=repeated_cursor), self.assertRaisesRegex(ValueError, "cursor"):
            continuation_batch.run_delivery(self.store, batch_id, adapter)
        suspended = continuation_batch.get(self.store, batch_id)["wake"]
        self.assertTrue(suspended["activeAttempt"]["sideEffectsObserved"])
        self.assertTrue(suspended["reconcileRequired"])
        self.assertEqual(suspended["turnId"], started["turnId"])
        self.assertIsNone(continuation_batch.consuming_attempt(suspended))
        rpc.turns[0]["items"].pop()
        rpc.turns[0].update(status="failed", error=failed_provider())
        blocked = continuation_batch.run_delivery(self.store, batch_id, adapter)["wake"]
        self.assertEqual(blocked["status"], "recovery_blocked")
        self.assertEqual(len(rpc.messages), 1)

    def test_late_first_attempt_command_blocks_third_delivery(self):
        batch_id, _, _, rpc, adapter = self.model_recovery_fixture()
        self.start_provider_backoff(batch_id, rpc, adapter)
        continuation_batch.run_delivery(self.store, batch_id, adapter)
        first, second = rpc.turns
        first["items"].append({"id": "late", "type": "commandExecution"})
        second.update(status="failed", error=failed_provider())
        request = rpc.request

        def newest_first(method, params):
            if method != "thread/turns/list":
                return request(method, params)
            if "cursor" not in params:
                return {"data": [second], "nextCursor": "older"}
            return {"data": [first]}

        with patch.object(rpc, "request", side_effect=newest_first):
            blocked = continuation_batch.run_delivery(self.store, batch_id, adapter)["wake"]
        self.assertEqual(blocked["status"], "recovery_blocked")
        self.assertEqual(blocked["retryStoppedReason"], "turn_effects_may_have_started")
        self.assertEqual([(a["turnId"], a["sideEffectsObserved"]) for a in blocked["attempts"]],
                         [("turn-1", True), ("turn-2", False)])
        self.assertEqual(blocked["activeAttempt"], blocked["attempts"][1])
        self.assertIsNone(blocked["retryAfter"])
        first["items"].pop()
        self.store.close()
        self.store = queue.Store(self.store.path)
        self.assertEqual(continuation_batch.run_delivery(self.store, batch_id, adapter)["wake"], blocked)
        self.assertEqual(len(rpc.messages), 2)

    def test_retry_rechecks_every_prior_turn_and_ignores_unrelated_effects(self):
        batch_id, _, _, rpc, adapter = self.model_recovery_fixture()
        self.start_provider_backoff(batch_id, rpc, adapter)
        self.start_provider_backoff(batch_id, rpc, adapter)
        first, second = rpc.turns
        unrelated = user_turn("unrelated", {**rpc.messages[0], "clientUserMessageId": "different"}, "completed")
        unrelated["items"].append({"id": "not-ours", "type": "commandExecution"})
        rpc.turns[:] = [unrelated, second]
        with self.assertRaisesRegex(ValueError, "missing"):
            continuation_batch.run_delivery(self.store, batch_id, adapter)
        rpc.turns.append(first)
        first["error"] = failed_provider(400)
        with self.assertRaisesRegex(ValueError, "no longer confirmed"):
            continuation_batch.run_delivery(self.store, batch_id, adapter)
        first["error"] = failed_provider()
        self.assertEqual(len(rpc.messages), 2)
        retried = continuation_batch.run_delivery(self.store, batch_id, adapter)["wake"]
        self.assertEqual(retried["status"], "delivered")
        self.assertEqual(len(rpc.messages), 3)

    def test_first_turn_id_must_have_one_client_across_pages_in_either_order(self):
        batch_id, _, _, rpc, adapter = self.model_recovery_fixture()
        wake = continuation_batch.run_delivery(self.store, batch_id, adapter)["wake"]
        original = rpc.turns[0]
        other = user_turn(original["id"], {**rpc.messages[0], "clientUserMessageId": "another-client"})
        request = rpc.request

        def acknowledge():
            return continuation_batch.receive(self.store, batch_id, wake["id"], "owner", 1, "turn-1", {"one": "a" * 64})

        for first, second in ((other, original), (original, other)):
            def pages(method, params):
                if method != "thread/turns/list":
                    return request(method, params)
                return {"data": [second]} if "cursor" in params else {"data": [first], "nextCursor": "older"}

            with patch.object(rpc, "request", side_effect=pages), self.assertRaisesRegex(ValueError, "ambiguous"):
                continuation_batch.run_delivery(self.store, batch_id, adapter)
            blocked = continuation_batch.get(self.store, batch_id)["wake"]
            self.assertNotIn("turnId", blocked)
            self.assertIsNone(continuation_batch.consuming_attempt(blocked))
            with self.assertRaisesRegex(ValueError, "matching current-owner turn"):
                acknowledge()
        continuation_batch.run_delivery(self.store, batch_id, adapter)
        with patch.object(continuation_batch, "terminal_fact", return_value=wake["receipts"][0]):
            self.assertEqual(acknowledge()["wake"]["status"], "consumed")
        self.assertEqual(len(rpc.messages), 1)

    def test_retry_stays_blocked_after_late_command_disappears_and_store_reopens(self):
        batch_id, _, _, rpc, adapter = self.model_recovery_fixture()
        continuation_batch.run_delivery(self.store, batch_id, adapter)
        turn = rpc.turns[0]
        turn.update(status="failed", error=failed_provider())
        pending = continuation_batch.run_delivery(self.store, batch_id, adapter)
        with self.store.transaction():
            pending["wake"]["retryAfter"] = 0
            continuation_batch.save(self.store, pending)
        turn["items"].append({"id": "changed", "type": "commandExecution"})
        record = continuation_batch.current_checkpoint(self.store, "TF-0001")
        refreshed = {**record, "updatedAt": record["updatedAt"] + 1}
        with patch.object(continuation_batch, "current_checkpoint", side_effect=[record, refreshed]):
            blocked = continuation_batch.run_delivery(self.store, batch_id, adapter)["wake"]
        self.assertEqual(blocked["status"], "recovery_blocked")
        self.assertEqual(blocked["retryStoppedReason"], "turn_effects_may_have_started")
        self.assertIsNone(blocked["retryAfter"])
        self.assertIsNone(blocked["retryModelBinding"])
        self.assertEqual(blocked["activeAttempt"], {**pending["wake"]["activeAttempt"], "sideEffectsObserved": True})
        self.assertEqual(blocked["attempts"], [blocked["activeAttempt"]])
        turn["items"].pop()
        self.store.close()
        self.store = queue.Store(self.store.path)
        with patch.object(adapter, "reconcile", side_effect=AssertionError("must remain blocked")):
            self.assertEqual(continuation_batch.run_delivery(self.store, batch_id, adapter)["wake"], blocked)
        events = [e for e in self.store.events() if e["kind"] == "continuation_provider_retry_stopped"]
        self.assertEqual([(e["attempt"], e["sideEffectsObserved"]) for e in events], [(1, True)])
        self.assertEqual(len(rpc.messages), 1)

    def test_running_turn_remembers_tool_call_when_failure_history_loses_it(self):
        batch_id, _, _, rpc, adapter = self.model_recovery_fixture()
        continuation_batch.run_delivery(self.store, batch_id, adapter)
        started = continuation_batch.run_delivery(self.store, batch_id, adapter)["wake"]
        turn = rpc.turns[0]
        turn["items"].append({"id": "tool", "type": "mcpToolCall"})
        observed = continuation_batch.run_delivery(self.store, batch_id, adapter)["wake"]
        self.assertEqual(observed["turnId"], started["turnId"])
        self.assertTrue(continuation_batch.consuming_attempt(observed)["sideEffectsObserved"])
        turn["items"].pop()
        turn.update(status="failed", error=failed_provider())
        blocked = continuation_batch.run_delivery(self.store, batch_id, adapter)["wake"]
        self.assertEqual(blocked["status"], "recovery_blocked")
        self.assertTrue(blocked["attempts"][0]["sideEffectsObserved"])
        self.assertIsNone(continuation_batch.consuming_attempt(blocked))
        self.assertEqual(len(rpc.messages), 1)

    def test_conflicts_suspend_consumption_until_unique_turn_is_confirmed(self):
        batch_id, _, _, rpc, adapter = self.model_recovery_fixture()
        continuation_batch.run_delivery(self.store, batch_id, adapter)
        rpc.queued.append(submission("other", rpc.messages[0]))
        with self.assertRaisesRegex(ValueError, "ambiguous"):
            continuation_batch.run_delivery(self.store, batch_id, adapter)
        rpc.queued.clear()
        wake = continuation_batch.run_delivery(self.store, batch_id, adapter)["wake"]
        self.assertEqual(wake["status"], "turn_started")
        rpc.turns.append(user_turn("conflict", rpc.messages[0]))
        with self.assertRaisesRegex(ValueError, "ambiguous"):
            continuation_batch.run_delivery(self.store, batch_id, adapter)
        blocked = continuation_batch.get(self.store, batch_id)
        self.assertTrue(blocked["wake"]["reconcileRequired"])
        self.assertIsNone(continuation_batch.consuming_attempt(blocked["wake"]))
        with self.assertRaisesRegex(ValueError, "matching current-owner turn"):
            continuation_batch.receive(self.store, batch_id, wake["id"], "owner", 1, "turn-1", {"one": "a" * 64})
        rpc.turns.pop()
        confirmed = continuation_batch.run_delivery(self.store, batch_id, adapter)
        self.assertNotIn("deliveryError", confirmed)
        self.assertEqual(confirmed["wake"], wake)
        self.assertEqual(len(rpc.messages), 1)

    def test_unusable_native_history_suspends_consumption_until_reconciled(self):
        batch_id, _, _, rpc, adapter = self.model_recovery_fixture()
        continuation_batch.run_delivery(self.store, batch_id, adapter)
        started = continuation_batch.run_delivery(self.store, batch_id, adapter)["wake"]
        request = rpc.request
        invalid = [("thread/queue/list", None), ("thread/queue/list", {"data": [None]}),
                   ("thread/queue/list", {"data": [{}]}), ("thread/turns/list", {"data": [None]}),
                   ("thread/turns/list", {"data": [{**rpc.turns[0], "status": "unknown"}]}),
                   ("thread/turns/list", {"data": [{**rpc.turns[0], "id": True}]}),
                   ("thread/read", {"thread": None}), ("thread/loaded/list", {"data": [None]})]
        for method, reply in invalid:
            with self.subTest(method=method, reply=reply):
                def malformed(name, params):
                    return reply if name == method else request(name, params)

                with patch.object(rpc, "request", side_effect=malformed), self.assertRaises(ValueError):
                    continuation_batch.run_delivery(self.store, batch_id, adapter)
                blocked = continuation_batch.get(self.store, batch_id)["wake"]
                self.assertTrue(blocked["reconcileRequired"])
                self.assertIsNone(continuation_batch.consuming_attempt(blocked))
                self.assertEqual(continuation_batch.run_delivery(self.store, batch_id, adapter)["wake"], started)
        self.assertEqual(len(rpc.messages), 1)

    def test_loaded_thread_ownership_uses_all_pages(self):
        batch_id, _, _, rpc, adapter = self.model_recovery_fixture()
        request = rpc.request

        def paginated(method, params):
            if method != "thread/loaded/list":
                return request(method, params)
            self.assertNotIn("threadId", params)
            if not params.get("cursor"):
                return {"data": [str(i) for i in range(100)], "nextCursor": "next"}
            self.assertEqual(params["cursor"], "next")
            return {"data": ["thread-one"]}

        with patch.object(rpc, "request", return_value={"data": [], "nextCursor": "loop"}), \
                self.assertRaisesRegex(ValueError, "cursor"):
            continuation_batch.run_delivery(self.store, batch_id, adapter)
        self.assertEqual(rpc.messages, [])
        with patch.object(rpc, "request", side_effect=paginated):
            delivered = continuation_batch.run_delivery(self.store, batch_id, adapter)
        self.assertEqual(delivered["wake"]["status"], "delivered")
        self.assertEqual(len(rpc.messages), 1)

    def test_long_history_checks_all_pages_without_holding_queue_lock(self):
        batch_id, _, _, rpc, adapter = self.model_recovery_fixture()
        continuation_batch.run_delivery(self.store, batch_id, adapter)
        turns = rpc.turns + [{"id": str(i), "itemsView": "full", "items": [], "status": "completed"}
                             for i in range(100)]
        request = rpc.request

        def paginated(method, params):
            if method != "thread/turns/list":
                return request(method, params)
            self.assertFalse(self.store.db.in_transaction)
            offset = int(params.get("cursor", 0))
            end = offset + params["limit"]
            return {"data": turns[offset:end], "nextCursor": str(end) if end < len(turns) else None}

        with patch.object(rpc, "request", side_effect=paginated):
            batch = continuation_batch.run_delivery(self.store, batch_id, adapter)
            self.assertEqual(batch["wake"]["turnId"], "turn-1")
            turns[100] = user_turn("duplicate", rpc.messages[0])
            with self.assertRaisesRegex(ValueError, "ambiguous"):
                continuation_batch.run_delivery(self.store, batch_id, adapter)
        page = {"data": [], "nextCursor": "same"}
        with patch.object(rpc, "request", return_value=page), self.assertRaisesRegex(ValueError, "cursor"):
            adapter.reconcile("thread-one", batch["wake"], "submission-1")
        self.assertEqual(len(rpc.messages), 1)

    @unittest.skipUnless(os.name == "nt", "Windows managed resource receipts")
    def test_generated_consumer_reads_the_sealed_fixture_store(self):
        from test_codex_r4_live import prepare_consumer, verify_consumption

        env, execution, _, _ = self.batch_fixture()
        consumer, forest_tools = prepare_consumer(self)
        policy = self.store.get("workflow")
        policy.update(forestScript=str(forest_tools / "task_forest.py"),
                      resourceScript=str(forest_tools / "task_forest_resources.py"))
        self.store.put("workflow", policy)
        self.add("one", claimEpoch=1, batchId="batch-one")
        continuation_batch.seal(self.store, "batch-one", "TF-0001", "owner", 1, ["one"], [])
        with patch.dict(os.environ, env, clear=True):
            reservation = queue.reserve(self.store, "one")
            self.assertTrue(reservation["reserved"], reservation)
            queue.worker(self.store, "one", reservation["leaseToken"])
        batch = continuation_batch.evaluate(self.store, "batch-one", queue.settle_unstarted_waits)
        self.assertEqual(batch["wake"]["receipts"][0]["exitCode"], 0)
        turns = []

        class Rpc:
            def request(self, method, params):
                if method == "thread/loaded/list":
                    return {"data": ["thread-one"]}
                if method == "thread/turns/list":
                    return {"data": turns}
                if method == "thread/queue/list":
                    return {"data": []}
                if method == "thread/queue/add":
                    turns.append(user_turn("turn-one", params))
                    return {"queuedSubmission": submission("submission-one", params)}
                raise AssertionError(method)

        adapter = CodexWakeAdapter(Rpc(), execution, {"thread/queue/add", "thread/queue/list"})
        continuation_batch.run_delivery(self.store, "batch-one", adapter)
        started = continuation_batch.run_delivery(self.store, "batch-one", adapter)
        client_id = started["wake"]["activeAttempt"]["clientUserMessageId"]
        result = subprocess.run([sys.executable, "-X", "utf8", "-B", str(consumer), "batch-one", client_id],
                                cwd=self.root, env=env, capture_output=True, encoding="utf-8", timeout=60)
        self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
        receipt = json.loads((self.root / "agent-consumer-result.json").read_text(encoding="utf-8"))
        consumed = continuation_batch.get(self.store, "batch-one")
        self.assertEqual(verify_consumption(consumed, receipt)["turnId"], "turn-one")
        self.assertEqual(receipt["receiptHashes"], {"one": self.store.job("one")["receiptSha256"]})
        self.assertEqual(json.loads(result.stdout), receipt)

    def test_retry_consumes_current_turn_once_and_preserves_first_submission(self):
        batch_id, _, _, rpc, adapter = self.model_recovery_fixture()
        continuation_batch.run_delivery(self.store, batch_id, adapter)
        rpc.turns[0].update(status="failed", error=failed_provider(429, "responseStreamConnectionFailed"))
        pending = continuation_batch.run_delivery(self.store, batch_id, adapter)
        with self.store.transaction():
            pending["wake"]["retryAfter"] = 0
            continuation_batch.save(self.store, pending)
        wake = continuation_batch.run_delivery(self.store, batch_id, adapter)["wake"]
        self.assertEqual(wake["status"], "delivered")
        self.assertNotIn("turnId", wake)
        self.assertIsNone(continuation_batch.consuming_attempt(wake))
        self.assertEqual((wake["submissionId"], wake["lastSubmissionId"]), ("submission-1", "submission-2"))
        wake = continuation_batch.run_delivery(self.store, batch_id, adapter)["wake"]
        self.assertEqual(continuation_batch.consuming_attempt(wake)["turnId"], "turn-2")

        def acknowledge(turn):
            return continuation_batch.receive(self.store, batch_id, wake["id"], "owner", 1, turn, {"one": "a" * 64})

        with self.assertRaisesRegex(ValueError, "matching current-owner turn"):
            acknowledge("turn-1")
        with patch.object(continuation_batch, "terminal_fact", return_value=wake["receipts"][0]):
            consumed = acknowledge("turn-2")["wake"]
            self.assertEqual(acknowledge("turn-2")["wake"], consumed)
        self.assertEqual((consumed["consumedAttempt"], consumed["consumedSubmissionId"]), (2, "submission-2"))
        self.assertEqual(len(rpc.messages), 2)

    def test_app_server_loss_and_restart_keep_ambiguous_wake_unreplayed(self):
        batch_id, execution, _, _, _ = self.model_recovery_fixture()
        token = self.root / "server.token"
        token.write_text("fixture-capability", encoding="utf-8")
        original = {"pid": 123, "createdAt": 100.0, "serverIdentity": execution["serverIdentity"],
                    "endpoint": "ws://127.0.0.1:12345", "tokenFile": str(token)}
        continuation_batch.bind_delivery(self.store, batch_id, "owner", 1, original)
        calls = []

        def server_down(*args):
            calls.append(args[-1]["serverIdentity"])
            raise OSError("injected App Server loss")

        with patch("codex_wake_adapter.deliver_on_loopback", side_effect=server_down):
            continuation_batch.dispatch_wakes(self.store)
        current = continuation_batch.get(self.store, batch_id)
        self.assertEqual(current["wake"]["status"], "pending")
        self.assertEqual(current["deliveryError"], "OSError")
        self.assertEqual(current["deliveryChannel"], {**original, "sessionId": "owner", "epoch": 1,
            "threadId": "thread-one"})

        restarted = {**original, "pid": 124, "createdAt": 200.0, "serverIdentity": "ws/124/200.0"}
        with self.assertRaisesRegex(ValueError, "does not bind the current owning App Server"):
            continuation_batch.bind_delivery(self.store, batch_id, "owner", 1, restarted)
        self.assertEqual(continuation_batch.get(self.store, batch_id)["deliveryChannel"], current["deliveryChannel"])
        self.assertEqual(calls, [original["serverIdentity"]])

    def test_sealed_batch_wakes_once_and_consumes_only_after_native_turn(self):
        env, execution, payload, checkpoint = self.batch_fixture()
        for job in ("one", "two"):
            self.add(job, claimEpoch=1, batchId="batch-one")
        evaluate = lambda: continuation_batch.evaluate(self.store, "batch-one", queue.settle_unstarted_waits)
        with self.assertRaisesRegex(ValueError, "include every submitted job"):
            continuation_batch.seal(self.store, "batch-one", "TF-0001", "owner", 1, ["one"], ["one"])
        continuation_batch.seal(self.store, "batch-one", "TF-0001", "owner", 1, ["one", "two"], ["one"])
        with patch.object(continuation_batch, "verify_candidate", wraps=continuation_batch.verify_candidate) as verify_source:
            self.assertIsNone(evaluate()["wake"])
            verify_source.assert_not_called()
        with self.assertRaisesRegex(ValueError, "no additional jobs"):
            self.add("late", claimEpoch=1, batchId="batch-one")
        with self.assertRaisesRegex(ValueError, "sealed batch inputs changed"):
            continuation_batch.seal(self.store, "batch-one", "TF-0001", "owner", 1, ["one"], ["one"])

        def settled(job):
            return {"id": job["id"], "status": "completed", "sha256": job["id"] * 3} if job["status"] == "completed" else None

        worker = patch.object(continuation_batch, "terminal_fact", side_effect=settled)
        source_hashes = patch.object(continuation_batch, "verify_candidate", wraps=continuation_batch.verify_candidate)
        artifact_hashes = patch.object(continuation_checkpoint, "sha256", wraps=continuation_checkpoint.sha256)
        with worker, source_hashes as verify_source, artifact_hashes as hash_artifact:
            for name in ("one", "two"):
                job = self.store.job(name)
                job["status"] = "completed"
                self.store.save_job(job)
                batch = evaluate()
                if name == "one":
                    self.assertIsNone(batch["wake"])
                    verify_source.assert_not_called()
                else:
                    self.assertEqual(verify_source.call_count, 1)
            self.assertEqual(evaluate(), batch)
            self.assertEqual(verify_source.call_count, 1)
            wake = batch["wake"]["id"]
            self.assertEqual(len([event for event in self.store.events() if event["kind"] == "continuation_wake_pending"]), 1)
            messages = []
            turns = []
            waiting = []
            drop_reply = [False]

            class Rpc:
                def request(self, method, params):
                    if method == "thread/loaded/list":
                        return {"data": ["thread-one"]}
                    if method == "thread/read":
                        return thread_response(params, TEST_MODEL)
                    if method == "thread/turns/list":
                        return {"data": turns}
                    if method == "thread/queue/list":
                        return {"data": waiting}
                    if method == "thread/queue/add":
                        messages.append(params)
                        if drop_reply[0]:
                            waiting.append(submission("submission-two", params))
                            drop_reply[0] = False
                            raise OSError("delivery result unknown")
                        native_id = "submission-one" if len(messages) == 1 else "submission-two"
                        return {"queuedSubmission": submission(native_id, params)}
                    raise AssertionError(method)

            methods = {"thread/read", "thread/queue/add", "thread/queue/list"}
            adapter = CodexWakeAdapter(Rpc(), execution, methods)
            turns.append({"id": "previous", "status": "inProgress", "items": []})
            self.assertEqual(continuation_batch.run_delivery(self.store, "batch-one", adapter), batch)
            self.assertEqual(messages, [])
            self.assertNotIn("recipient", batch["wake"])
            verify_source.assert_called_once()
            hash_artifact.assert_not_called()
            turns.clear()
            batch = continuation_batch.run_delivery(self.store, "batch-one", adapter)
            self.assertEqual(batch["wake"]["status"], "delivered")
            self.assertEqual(batch["wake"]["submissionId"], "submission-one")
            self.assertEqual(continuation_batch.run_delivery(self.store, "batch-one", adapter), batch)
            self.assertEqual(len(messages), 1)
            self.assertIn("task_forest.py work", messages[0]["input"][0]["text"])
            self.assertIn("resource_queue.py batch read batch-one", messages[0]["input"][0]["text"])
            self.assertEqual(verify_source.call_count, 2)
            hash_artifact.assert_not_called()
            expected = {"one": "one" * 3, "two": "two" * 3}
            with self.assertRaisesRegex(ValueError, "matching current-owner turn"):
                continuation_batch.receive(self.store, "batch-one", wake, "owner", 1, "turn-one", expected)
            turns.append({"id": "unrelated", "status": "completed", "itemsView": "full", "items": []})
            self.assertEqual(continuation_batch.run_delivery(self.store, "batch-one", adapter), batch)
            turns.append(user_turn("turn-one", messages[0]))
            resumed = continuation_batch.run_delivery(self.store, "batch-one", adapter)
            self.assertEqual(resumed["wake"]["status"], "turn_started")
            turn_started_count = sum(event["kind"] == "continuation_wake_turn_started"
                                     for event in self.store.events())
            self.assertEqual(continuation_batch.run_delivery(self.store, "batch-one", adapter), resumed)
            self.assertEqual(sum(event["kind"] == "continuation_wake_turn_started"
                                 for event in self.store.events()), turn_started_count)
            with self.assertRaisesRegex(ValueError, "receipt hashes"):
                continuation_batch.receive(self.store, "batch-one", wake, "owner", 1, "turn-one", {})
            consumed = continuation_batch.receive(self.store, "batch-one", wake, "owner", 1, "turn-one", expected)
            self.assertEqual(consumed["wake"]["status"], "consumed")
            self.assertEqual(continuation_batch.receive(self.store, "batch-one", wake, "owner", 1, "turn-one", expected),
                             consumed)
            self.assertEqual(verify_source.call_count, 3)
            self.assertEqual(len([event for event in self.store.events() if event["kind"] == "continuation_wake_consumed"]), 1)

            payload["expectedRevision"] = workflow.view(self.policy, "owner")["checkpoints"][0]["revision"]
            payload["batch"] = "batch-two"
            server_id = "ws/123/100.0"
            token = self.root / "token"
            token.write_text("fixture-capability", encoding="utf-8")
            channel = {"pid": 123, "createdAt": 100.0, "serverIdentity": server_id,
                       "endpoint": "ws://127.0.0.1:12345", "tokenFile": str(token)}
            execution.update(mode="headless-managed", serverIdentity=server_id, modelBinding=dict(TEST_MODEL))
            payload["execution"] = execution
            checkpoint.write_text(json.dumps(payload), encoding="utf-8")
            saved = self.epoch_cli(env, "checkpoint", "--file", str(checkpoint))
            self.assertEqual(saved.returncode, 0, saved.stderr)
            self.add("three", claimEpoch=1, batchId="batch-two")
            continuation_batch.seal(self.store, "batch-two", "TF-0001", "owner", 1, ["three"], [])
            old_channel = {**channel, "sessionId": "owner", "epoch": 1, "threadId": "thread-one"}
            continuation_batch.bind_delivery(self.store, "batch-two", "owner", 1, channel)
            job = self.store.job("three")
            job["status"] = "completed"
            self.store.save_job(job)
            continuation_batch.evaluate(self.store, "batch-two", queue.settle_unstarted_waits)
            turns.clear()
            drop_reply[0] = True
            with self.assertRaisesRegex(OSError, "delivery result unknown"):
                continuation_batch.run_delivery(self.store, "batch-two", adapter, old_channel)
            self.assertEqual(continuation_batch.get(self.store, "batch-two")["wake"]["status"], "pending")
            self.assertEqual(len(messages), 2)
            transferred = self.transfer(env, "new", "wake-uncertain-transfer")
            self.assertEqual(transferred.returncode, 0, transferred.stderr)
            with self.assertRaisesRegex(ValueError, "continuation owner or epoch changed"):
                continuation_batch.receive(self.store, "batch-two", messages[-1]["clientUserMessageId"],
                                           "owner", 1, "turn-two", {"three": "three" * 3})
            execution.update(sessionId="new", epoch=2)
            payload["expectedRevision"] = workflow.view(self.policy, "new")["checkpoints"][0]["revision"]
            checkpoint.write_text(json.dumps(payload), encoding="utf-8")
            saved = self.epoch_cli(env, "checkpoint", "--file", str(checkpoint), session="new", epoch=2)
            self.assertEqual(saved.returncode, 0, saved.stderr)
            new_channel = {**channel, "sessionId": "new", "epoch": 2, "threadId": "thread-one"}
            continuation_batch.bind_delivery(self.store, "batch-two", "new", 2, channel)
            current_adapter = CodexWakeAdapter(Rpc(), execution, methods)
            reconciled = continuation_batch.run_delivery(self.store, "batch-two", current_adapter, new_channel)
            self.assertEqual((reconciled["wake"]["status"], reconciled["wake"]["submissionId"]),
                             ("delivered", "submission-two"))
            self.assertEqual(reconciled["wake"]["previousRecipient"], {
                "sessionId": "owner", "epoch": 1, "threadId": "thread-one", "serverIdentity": server_id})
            self.assertEqual(reconciled["wake"]["recipient"]["sessionId"], "new")
            self.assertEqual(len(messages), 2)
            turns.append(user_turn("turn-two", messages[-1]))
            started = continuation_batch.run_delivery(self.store, "batch-two", current_adapter, new_channel)
            self.assertEqual(started["wake"]["status"], "turn_started")
            consumed = continuation_batch.receive(self.store, "batch-two", started["wake"]["id"],
                "new", 2, "turn-two", {"three": "three" * 3})
            self.assertEqual(consumed["wake"]["status"], "consumed")
            self.assertEqual(len(messages), 2)

    def test_ambiguous_delivery_requires_submission_id_before_turn_acceptance(self):
        _, execution, _, _ = self.batch_fixture()
        self.add("one", claimEpoch=1, batchId="batch-one")
        continuation_batch.seal(self.store, "batch-one", "TF-0001", "owner", 1, ["one"], [])
        job = self.store.job("one")
        job["status"] = "completed"
        self.store.save_job(job)
        with patch.object(continuation_batch, "terminal_fact",
                          return_value={"id": "one", "status": "completed", "sha256": "one" * 3}):
            continuation_batch.evaluate(self.store, "batch-one", queue.settle_unstarted_waits)

        messages = []
        turns = []

        class Rpc:
            def request(self, method, params):
                if method == "thread/loaded/list":
                    return {"data": ["thread-one"]}
                if method == "thread/queue/list":
                    return {"data": []}
                if method == "thread/turns/list":
                    return {"data": turns}
                if method == "thread/queue/add":
                    messages.append(params)
                    turns.append(user_turn("turn-one", params))
                    raise OSError("delivery result unknown")
                raise AssertionError(method)

        adapter = CodexWakeAdapter(Rpc(), execution, {"thread/queue/add", "thread/queue/list"})
        with self.assertRaisesRegex(OSError, "delivery result unknown"):
            continuation_batch.run_delivery(self.store, "batch-one", adapter)
        with self.assertRaisesRegex(ValueError, "no reconciled native queue submission identity"):
            continuation_batch.run_delivery(self.store, "batch-one", adapter)
        batch = continuation_batch.get(self.store, "batch-one")
        self.assertEqual(batch["wake"]["status"], "pending")
        self.assertNotIn("submissionId", batch["wake"])
        self.assertNotIn("turnId", batch["wake"])
        self.assertEqual(len(messages), 1)

    @unittest.skipUnless(os.name == "nt", "Windows managed execution")
    def test_sealed_batch_uses_managed_failure_receipts_and_settles_dependents(self):
        env, _, _, _ = self.batch_fixture()
        self.add("one", claimEpoch=1, batchId="batch-one", argv=[sys.executable, "-c", "raise SystemExit(7)"])
        self.add("two", claimEpoch=1, batchId="batch-one", dependsOn=["one"])
        self.add("three", claimEpoch=1, batchId="batch-one")
        rejected = queue.reserve(self.store, "one")
        self.assertFalse(rejected["reserved"])
        self.assertIn("batch_candidate_unavailable", [reason["code"] for reason in rejected["waiting"][0]["reasons"]])
        self.assertFalse((self.store.path / "runs" / "one" / "receipt.json").exists())
        continuation_batch.seal(self.store, "batch-one", "TF-0001", "owner", 1, ["three", "one", "two"], ["one"])
        self.assertIsNone(workflow.view({"state": self.store.path}, session_id="owner")["continuationBatches"][0]["wake"])
        with patch.dict(os.environ, env, clear=True):
            reservation = queue.reserve(self.store, "one")
            self.assertTrue(reservation["reserved"], reservation)
            queue.worker(self.store, "one", reservation["leaseToken"])
        first = continuation_batch.evaluate(self.store, "batch-one", queue.settle_unstarted_waits)
        wake = first["wake"]
        self.assertEqual(wake["trigger"], "critical_failure")
        self.assertEqual([(item["id"], item["status"], item["exitCode"]) for item in wake["receipts"]],
                         [("one", "failed", 7), ("two", "cancelled", None)])
        missing = self.store.job("three")
        self.assertEqual(missing["status"], "queued")
        self.assertFalse(missing.get("startedAt"))
        facts = workflow.view({"state": self.store.path}, session_id="owner")
        self.assertEqual(facts["continuationBatches"][0], first)
        self.assertEqual(workflow.view({"state": self.store.path}, session_id="different")["continuationBatches"], [])
        jobs = {item["jobId"]: item for item in facts["jobs"]}
        self.assertTrue(jobs["one"]["managedExecutionVerified"], jobs["one"])
        self.assertTrue(jobs["two"]["resourceControl"]["noExecutionVerified"], jobs["two"])
        self.assertEqual(continuation_batch.evaluate(self.store, "batch-one", queue.settle_unstarted_waits), first)

    @unittest.skipUnless(importlib.util.find_spec("websockets") and importlib.util.find_spec("websocket"),
                         "loopback WebSocket test dependencies")
    def test_dispatch_monitor_delivers_registered_wake_and_reconciles_without_resending(self):
        from websockets.sync.server import serve

        env, execution, payload, checkpoint = self.batch_fixture()
        env.update(http_proxy="http://127.0.0.1:1", HTTP_PROXY="http://127.0.0.1:1", no_proxy="", NO_PROXY="")
        requests = []
        turns = []
        model_reads = []
        delivery_errors = []
        original_record_error = continuation_batch.record_delivery_error

        def record_error(connection, batch, error):
            delivery_errors.append(str(error))
            return original_record_error(connection, batch, error)

        def handle(connection):
            self.assertEqual(connection.request.headers["Authorization"], "Bearer fixture-capability")
            for message in connection:
                rpc = json.loads(message)
                method, params = rpc["method"], rpc.get("params", {})
                if method == "initialize":
                    result = {"userAgent": "deterministic-test-peer"}
                elif method == "initialized":
                    continue
                elif method == "thread/loaded/list":
                    result = {"data": ["thread-one"]}
                elif method == "thread/read":
                    model_reads.append(params["threadId"])
                    result = thread_response(params, TEST_MODEL)
                elif method == "thread/turns/list":
                    result = {"data": turns}
                elif method == "thread/queue/list":
                    result = {"data": []}
                elif method == "thread/queue/add":
                    requests.append(params)
                    turns.append(user_turn("native-turn", params, "completed"))
                    result = {"queuedSubmission": submission("native-submission", params)}
                else:
                    raise AssertionError(method)
                connection.send(json.dumps({"id": rpc["id"], "result": result}))

        receipt = {"id": "one", "status": "completed", "sha256": "a" * 64}
        cycles = 0

        def check_monitor_cycle(_):
            nonlocal cycles
            cycles += 1
            if (continuation_batch.get(self.store, "batch-one")["wake"] or {}).get("status") == "turn_started":
                with self.store.transaction():
                    self.store.put("stopMonitor", self.store.get("monitor")["generation"])
            elif cycles > 3:
                raise AssertionError("dispatch monitor did not deliver the registered wake: " + json.dumps(delivery_errors))

        with serve(handle, "127.0.0.1", 0) as server:
            server_thread = threading.Thread(target=server.serve_forever, daemon=True)
            server_thread.start()
            try:
                owner_process = queue.identity(os.getpid())
                server_id = f"ws/{owner_process['pid']}/{owner_process['createdAt']}"
                token = self.root / "token"
                token.write_text("fixture-capability", encoding="utf-8")
                channel = {**owner_process, "serverIdentity": server_id,
                           "endpoint": f"ws://127.0.0.1:{server.socket.getsockname()[1]}", "tokenFile": str(token)}
                binary = Path(queue.psutil.Process(os.getpid()).exe()).resolve()
                execution.update(mode="headless-managed", serverIdentity=server_id, modelBinding=dict(TEST_MODEL),
                                 binary=str(binary), binarySha256=queue.digest(binary))
                payload["expectedRevision"] = 1
                checkpoint.write_text(json.dumps(payload), encoding="utf-8")
                self.assertEqual(self.epoch_cli(env, "checkpoint", "--file", str(checkpoint)).returncode, 0)
                channel_file = self.root / "channel.json"
                channel_file.write_text(json.dumps(channel), encoding="utf-8")
                argv = [sys.executable, "-X", "utf8", "-B", queue.__file__, "--state", str(self.store.path),
                        "batch", "bind-delivery", "batch-one", "--session-id", "owner", "--claim-epoch", "1",
                        "--channel", str(channel_file)]
                self.add("one", claimEpoch=1, batchId="batch-one")
                continuation_batch.seal(self.store, "batch-one", "TF-0001", "owner", 1, ["one"], [])
                registered = subprocess.run(argv, env=env, capture_output=True, encoding="utf-8", timeout=20)
                self.assertEqual(registered.returncode, 0, registered.stdout + registered.stderr)
                self.assertEqual(json.loads(registered.stdout)["deliveryChannel"]["threadId"], "thread-one")
                job = self.store.job("one")
                job["status"] = "completed"
                self.store.save_job(job)
                with patch.dict(os.environ, env, clear=True), patch.object(continuation_batch, "terminal_fact", return_value=receipt), \
                        patch.object(queue, "sample"), patch.object(queue, "launch", side_effect=check_monitor_cycle), \
                        patch.object(continuation_batch, "record_delivery_error", side_effect=record_error):
                    queue.watch(self.store, dispatch=True, interval=1)
            finally:
                server.shutdown()
                server_thread.join(5)
        wake = continuation_batch.get(self.store, "batch-one")["wake"]
        self.assertEqual((wake["submissionId"], wake["turnId"]), ("native-submission", "native-turn"))
        self.assertEqual(wake["activeAttempt"]["modelBinding"], TEST_MODEL)
        self.assertEqual(set(model_reads), {"thread-one"})
        self.assertEqual(len(requests), 1)
        self.assertEqual(self.store.get("monitor")["status"], "stopped")
        queue.atomic_json(self.root / "monitor-delivery-evidence.json", {
            "driven_by": "agent", "actor": "workflow-regression", "transport": "loopback WebSocket with deterministic RPC peer",
            "entryPoint": "resource_queue.watch(dispatch=True)", "modelTurnsStarted": 0,
            "wake": wake, "queueAddCount": len(requests), "modelReads": model_reads,
            "events": [event for event in self.store.events() if event["kind"].startswith("continuation_")],
        })

    @unittest.skipUnless(os.name == "nt", "Windows managed resource receipts")
    def test_stop_allows_shared_pool_release_before_test_admission(self):
        env, _, _, _ = self.batch_fixture()
        hook = self.skill / "scripts/codex_hooks.py"
        self.assertEqual(queue.digest(hook), queue.digest(Path(queue.__file__).with_name(hook.name)))
        release = self.root / "release-developer"
        stop_result = self.root / "stop.json"
        ready = self.root / "developer-running"
        worker = (
            "import json,os,subprocess,sys,time; from pathlib import Path\n"
            "hook,ready,release,result=map(Path,sys.argv[1:])\n"
            "ready.touch()\n"
            "deadline=time.monotonic()+25\n"
            "while not release.exists() and time.monotonic()<deadline: time.sleep(.05)\n"
            "assert release.exists()\n"
            "payload={'hook_event_name':'Stop','session_id':'owner','cwd':os.getcwd()}\n"
            "out=subprocess.check_output([sys.executable,'-B',str(hook)],input=json.dumps(payload),text=True,timeout=10)\n"
            "assert json.loads(out)=={}\n"
            "result.write_text(out,encoding='utf-8')\n"
        )
        self.add("developer", claimEpoch=1, argv=[sys.executable, "-B", "-c", worker,
                 str(hook), str(ready), str(release), str(stop_result)],
                 resources={"memoryMiB": 1024, "commitMiB": 1024, "diskMiB": 1, "heavy": False})
        self.add("test", claimEpoch=1, batchId="batch-one",
                 resources={"memoryMiB": 256, "commitMiB": 256, "diskMiB": 1, "heavy": False})
        continuation_batch.seal(self.store, "batch-one", "TF-0001", "owner", 1, ["test"], [])

        def command_finished(job_id):
            job = self.store.job(job_id)
            return job if job.get("receiptPath") else None

        def await_fact(read):
            deadline = time.monotonic() + 25
            while time.monotonic() < deadline:
                if result := read():
                    return result
                time.sleep(.05)
            self.fail("managed fixture event did not arrive")

        with patch.dict(os.environ, env, clear=True):
            launch = queue.launch(self.store, "developer")
            self.assertTrue(launch["reserved"], launch)
            try:
                await_fact(ready.exists)
                snapshot = queue.managed_probe(self.store, self.store.get("config"))
                self.assertEqual(snapshot["_workflow"]["facts"]["reservedMiB"], 1024)
                # Clamp only this scheduler observation. Both jobs use the native runner and a shared resource DB.
                snapshot["memory"]["totalBytes"] = 1646 * queue.MIB
                with patch.dict(os.environ, {"TF_RESOURCE_MAX_MEMORY_PERCENT": "70"}):
                    with patch.object(queue, "managed_probe", return_value=snapshot):
                        rejected = queue.reserve(self.store, "test")
                self.assertFalse(rejected["reserved"])
                refusal = next(reason for wait in rejected["waiting"] for reason in wait["reasons"]
                               if reason["code"] == "task_forest_memory")
                self.assertEqual(refusal["requiredMiB"], 256)
                self.assertGreaterEqual(refusal["availableMiB"], 0)
                self.assertLess(refusal["availableMiB"], 256)
                self.assertIsNone(self.store.job("test").get("startedAt"))
            finally:
                release.touch()
            developer = await_fact(lambda: command_finished("developer"))
            self.assertEqual(json.loads(stop_result.read_bytes()), {})
            self.assertTrue(workflow.execution_fact(developer)["managedExecutionVerified"])
            post = queue.managed_probe(self.store, self.store.get("config"))
            self.assertEqual(post["_workflow"]["facts"]["reservedMiB"], 0)
            reservation = queue.launch(self.store, "test")
            self.assertTrue(reservation["reserved"], reservation)
            test = await_fact(lambda: command_finished("test"))
            self.assertTrue(workflow.execution_fact(test)["managedExecutionVerified"])
        self.assertLess(developer["endedAt"], test["startedAt"])
        self.assertEqual(developer["resourceControl"]["resourceDb"], test["resourceControl"]["resourceDb"])
        entry = self.root / "shared-pool-evidence.json"
        queue.atomic_json(entry, {
            "driven_by": "agent", "actor": "workflow-regression", "modelTurnsStarted": 0,
            "stopDispatch": "installed command with synthetic lifecycle payload",
            "installedScript": str(hook), "installedScriptSha256": queue.digest(hook),
            "pool": developer["resourceControl"]["resourceDb"], "schedulerCapacityClampedMiB": 1152,
            "reservedBefore": 1024, "reservedAfterRelease": 0, "refusal": refusal, "stopResponse": {},
            "developer": workflow.execution_fact(developer), "test": workflow.execution_fact(test),
        })
        print(json.dumps({"sharedPoolEvidence": str(entry), "sha256": queue.digest(entry)}), flush=True)

    @unittest.skipUnless(os.name == "nt", "Windows managed execution")
    def test_running_takeover_preserves_original_resource_and_receipt(self):
        env = self.epoch_environment()
        self.begin_epoch(env)
        started, release = self.root / "started", self.root / "release"
        payload = ("from pathlib import Path\nimport sys, time\nPath(sys.argv[1]).touch()\n"
                   "for _ in range(200):\n if Path(sys.argv[2]).exists(): break\n time.sleep(.1)\n")
        self.add(claimEpoch=1, argv=[sys.executable, "-c", payload, str(started), str(release)])
        with patch.dict(os.environ, env, clear=True):
            launch = queue.launch(self.store, "one")
            self.assertTrue(launch["reserved"], launch)
            try:
                deadline = time.monotonic() + 15
                while not started.exists() and time.monotonic() < deadline:
                    time.sleep(.05)
                self.assertTrue(started.exists(), self.store.job("one"))
                before = self.store.job("one")
                result = self.transfer(env, "new", "running")
                self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
                after = self.store.job("one")
                for key in ("leaseToken", "commandDigest", "resourceControl", "owner", "threadId"):
                    self.assertEqual(before[key], after[key], key)
            finally:
                release.touch()
            deadline = time.monotonic() + 15
            while self.store.job("one")["status"] not in queue.TERMINAL and time.monotonic() < deadline:
                time.sleep(.05)
        receipt = workflow.view({"state": self.store.path}, session_id="new")["jobs"][0]
        self.assertTrue(receipt["managedExecutionVerified"], receipt)
        self.assertEqual(receipt["sessionId"], "owner")
        self.assertEqual(receipt["resourceControl"]["runId"],
                         workflow.read_json(receipt["resourceControl"]["path"])["run_id"])

    def test_expired_or_wrong_claim_and_manual_attach_are_rejected(self):
        with self.assertRaisesRegex(ValueError, "claim_owner_mismatch"):
            self.add(threadId="another-owner")
        self.run_cli("update-node", "TF-0001", "--fields-json", json.dumps({"claim": {
            "session_id": "owner", "worktree": str(self.root), "lease_expires_at": "2000-01-01T00:00:00Z"}}))
        with self.assertRaisesRegex(ValueError, "claim_expired"):
            self.add()
        with self.assertRaisesRegex(ValueError, "externally launched"):
            queue.attach(self.store, "none", "none", os.getpid(), time.time())

    def test_cancelling_a_queued_job_records_verified_no_execution(self):
        env = self.epoch_environment()
        self.begin_epoch(env)
        self.add(claimEpoch=1)
        result = subprocess.run([sys.executable, "-X", "utf8", "-B", str(Path(queue.__file__)),
            "--state", str(self.store.path), "cancel", "one", "--session-id", "owner", "--claim-epoch", "1"],
            env=env, capture_output=True, encoding="utf-8", timeout=20)
        self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
        job = self.store.job("one")
        fact = workflow.execution_fact(job)
        self.assertEqual(job["status"], "cancelled")
        self.assertTrue(fact["receiptVerified"], fact)
        self.assertTrue(fact["resourceControl"]["noExecutionVerified"], fact)
        self.assertFalse(job.get("startedAt"))

    def test_missing_binding_and_explicit_untracked_reason(self):
        with self.assertRaisesRegex(ValueError, "task_binding_required"):
            self.add(threadId="untracked", taskId=None)
        job = self.add(threadId="untracked", taskId=None, untrackedReason="本地工具冒烟检查")
        self.assertIsNone(job["taskId"])

    def test_legacy_pending_task_is_inferred_even_when_candidate_binding_is_missing(self):
        nodes = workflow_control.forest_snapshot(self.policy)
        job = {"id": "legacy-c07", "threadId": "owner", "owner": "agent", "cwd": str(ROOT)}
        self.assertEqual(workflow_control.inferred_task(job, nodes), "TF-0001")
        self.assertEqual(workflow_control.binding(job, self.policy, nodes)[1][0]["code"], "execution_worktree_unbound")

    def test_execution_directory_must_match_claim_or_bound_candidate(self):
        with self.assertRaisesRegex(ValueError, "execution_worktree_unbound"):
            self.add(cwd=str(ROOT))

    def test_prelaunch_refusal_is_visible_with_immutable_receipt(self):
        self.add()
        with patch.dict(os.environ, {"TF_RESOURCE_SAFETY_MIB": "0"}):
            reserved = queue.reserve(self.store, "one")
        self.assertTrue(reserved["reserved"])
        self.run_cli("update-node", "TF-0001", "--fields-json", json.dumps({"claim": {
            "session_id": "owner", "worktree": str(self.root), "lease_expires_at": "2000-01-01T00:00:00Z"}}))
        queue.worker(self.store, "one", reserved["leaseToken"])
        fact = workflow.view({"state": str(self.store.path)})["jobs"][0]
        self.assertEqual(fact["status"], "failed")
        self.assertIsNotNone(fact["receiptPath"])
        self.assertTrue(fact["receiptVerified"])

    def test_closure_rejects_pending_or_unverified_execution(self):
        self.add()
        with patch.object(workflow, "route_for", return_value={"state": str(self.store.path)}):
            with self.assertRaisesRegex(ValueError, "未结算"):
                workflow.guard_close(self.root, "TF-0001")
        with patch.object(workflow, "route_for", return_value={"state": str(self.store.path)}), patch.object(workflow, "view", side_effect=[
            {"jobs": []}, {"jobs": [{"jobId": "unbound", "taskId": None, "status": "queued"}]}]):
            with self.assertRaisesRegex(ValueError, "未结算"):
                workflow.guard_close(self.root, "TF-0001", "owner")
        with patch.object(workflow, "route_for", return_value={"state": str(self.store.path)}), patch.object(workflow, "view", return_value={"jobs": [
            {"jobId": "old", "status": "completed", "receiptVerified": True},
            {"jobId": "new", "status": "unverified", "receiptVerified": False}]}):
            with self.assertRaisesRegex(ValueError, "未结算"):
                workflow.guard_close(self.root, "TF-0001")

    def test_archive_and_deprecate_proposal_cannot_bypass_pending_execution(self):
        self.add()
        registry = self.root / "registry.json"
        registry.write_text(json.dumps({"routes": [{"repository": workflow.repository(self.root), "workspace": str(self.root),
            "state": str(self.store.path), "queueScript": str(Path(queue.__file__))}]}), encoding="utf-8")
        env = dict(os.environ, TASK_FOREST_WORKFLOW_REGISTRY=str(registry))
        command = [sys.executable, "-X", "utf8", str(self.cli), "update-node", "TF-0001", "--status", "archived",
                   "--workspace", str(self.root), "--session-id", "owner", "--worktree", str(self.root)]
        result = subprocess.run(command, env=env, capture_output=True, encoding="utf-8", timeout=20)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("未结算", result.stderr)

    def test_fields_json_close_uses_claim_owner_for_unbound_legacy_jobs(self):
        policy = self.store.get("workflow")
        self.store.db.execute("DELETE FROM meta WHERE key='workflow'")
        job = queue.enqueue(self.store, {"id": "legacy-unbound", "owner": "legacy", "threadId": "owner",
            "cwd": str(self.root), "argv": [sys.executable, "-c", "print(1)"]})
        self.store.put("workflow", policy)
        registry = self.root / "registry.json"
        registry.write_text(json.dumps({"routes": [{"repository": workflow.repository(self.root), "workspace": str(self.root),
            "state": str(self.store.path), "queueScript": str(Path(queue.__file__))}]}), encoding="utf-8")
        result = subprocess.run([sys.executable, "-X", "utf8", str(self.cli), "update-node", "TF-0001", "--fields-json", '{"status":"done"}',
            "--workspace", str(self.root)], env=dict(os.environ, TASK_FOREST_WORKFLOW_REGISTRY=str(registry)),
            capture_output=True, encoding="utf-8", timeout=20)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("未结算", result.stderr)
        proposal = self.root / "deprecate.json"
        proposal.write_text(json.dumps({"proposal_id": "TFP-deprecate", "session_id": "owner", "worktree": str(self.root),
            "changes": [{"action": "deprecate_node", "id": "TF-0001"}]}), encoding="utf-8")
        self.run_cli("proposal-save", "--proposal-file", str(proposal))
        result = subprocess.run([sys.executable, "-X", "utf8", str(self.cli), "proposal-apply", "TFP-deprecate", "--yes",
            "--workspace", str(self.root), "--session-id", "owner", "--worktree", str(self.root)], env=dict(os.environ, TASK_FOREST_WORKFLOW_REGISTRY=str(registry)),
            capture_output=True, encoding="utf-8", timeout=20)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("未结算", result.stderr)

    def test_existing_wrapper_is_normalized_without_mutating_frozen_argv(self):
        original = [sys.executable, str(self.skill / "scripts/task_forest_resources.py"), "run",
            "--session-id", "owner", "--task-id", "TF-0001", "--worktree", str(self.root),
            "--memory-mib", "64", "--", sys.executable, "-c", "print(1)"]
        job = self.add(argv=original)
        control = workflow_control.controls(job, self.policy, self.store.path / "runs/one")
        self.assertEqual(job["argv"], original)
        self.assertEqual(control["memoryMiB"], 64)
        self.assertEqual(control["command"], original[-3:])
        self.assertEqual(sum(Path(a).name == "task_forest_resources.py" for a in control["launchArgv"]), 1)

    def test_shared_budget_refuses_without_starting_command(self):
        with self.assertRaises(queue.queue_policy.CapacityError):
            self.add(resources={"memoryMiB": 65536, "commitMiB": 65536, "diskMiB": 1, "heavy": False})
        self.assertEqual(self.store.jobs(), [])
        self.assertFalse((self.store.path / "runs/one/receipt.json").exists())

    def test_registered_workspace_rejects_direct_runner(self):
        registry = self.root / "registry.json"
        registry.write_text(json.dumps({"routes": [{"repository": workflow.repository(self.root),
            "state": str(self.store.path), "queueScript": str(Path(queue.__file__))}]}), encoding="utf-8")
        env = dict(os.environ, TASK_FOREST_WORKFLOW_REGISTRY=str(registry))
        env.pop("RESOURCE_QUEUE_JOB_ID", None)
        env.pop("RESOURCE_QUEUE_LEASE_TOKEN", None)
        command = [sys.executable, str(self.skill / "scripts/task_forest_resources.py"), "run", "--session-id", "owner",
            "--task-id", "TF-0001", "--worktree", str(self.root), "--memory-mib", "64", "--", sys.executable, "-c", "print('bypassed')"]
        result = subprocess.run(command, env=env, capture_output=True, encoding="utf-8", timeout=10)
        self.assertNotEqual(result.returncode, 0)
        self.assertNotIn("bypassed", result.stdout)
        self.assertIn("统一资源队列", result.stderr)

    def test_runtime_receipt_overrides_stale_narrative_without_closing_node(self):
        job = self.add()
        path = self.store.path / "runs/one/receipt.json"
        path.parent.mkdir(parents=True)
        receipt = {"jobId": job["id"], "actor": job["owner"], "driven_by": "agent", "commandDigest": job["commandDigest"],
                   "status": "completed", "exitCode": 0, "treeExited": True, "sourceUnchanged": True,
                   "commandStarted": True, "endedAt": time.time()}
        queue.atomic_json(path, receipt)
        job.update(status="completed", receiptPath=str(path), receiptSha256=queue.digest(path), exitCode=0)
        self.store.save_job(job)
        node = {"id": "TF-0001", "status": "in_progress", "summary": "still queued", "next_action": "wait",
                "updated_at": "2020-01-01T00:00:00Z"}
        with patch.object(workflow, "route_for", return_value={"state": str(self.store.path)}):
            result = workflow.annotate([node], self.root)[0]
        self.assertEqual(result["status"], "in_progress")
        self.assertTrue(result["execution"]["narrativeNeedsRefresh"])
        self.assertTrue(result["execution"]["jobs"][0]["receiptVerified"])
        self.assertFalse(result["execution"]["jobs"][0]["managedExecutionVerified"])
        self.assertEqual(result["execution"]["jobs"][0]["status"], "legacy_completed")
        self.assertNotEqual(result["next_action"], "wait")
        job["resourceControl"] = {"receiptPath": str(self.root / "missing-resource.json")}
        with patch.object(workflow, "verify_resource_receipt", side_effect=FileNotFoundError("missing resource receipt")):
            self.assertEqual(workflow.execution_fact(job)["status"], "unverified")
        with patch.object(workflow, "verify_resource_receipt", side_effect=ValueError("invalid resource JSON")):
            self.assertFalse(workflow.execution_fact(job)["receiptVerified"])
        import sqlite3
        with patch.object(workflow, "verify_resource_receipt", side_effect=sqlite3.DatabaseError("corrupt resource database")):
            self.assertFalse(workflow.execution_fact(job)["receiptVerified"])
        path.write_text("{}")
        self.assertEqual(workflow.view({"state": str(self.store.path)})["jobs"][0]["status"], "unverified")

    def test_legacy_incomplete_receipt_is_separate_from_new_unverified_execution(self):
        job = self.add()
        job.update(status="failed", createdAt=50, startedAt=150, endedAt=175, updatedAt=300, receiptPath=None)
        self.assertEqual(workflow.execution_fact(job, enabled_at=200)["status"], "legacy_unverified")
        self.assertFalse(workflow.execution_fact(job, enabled_at=200)["managedExecutionVerified"])
        job["endedAt"] = 250
        self.assertEqual(workflow.execution_fact(job, enabled_at=200)["status"], "unverified")
        job.pop("endedAt")
        self.assertEqual(workflow.execution_fact(job, enabled_at=200)["status"], "unverified")
        with patch.object(workflow, "route_for", return_value={"state": str(self.store.path)}), patch.object(workflow, "view", return_value={
            "jobs": [{"jobId": "historic", "status": "legacy_unverified", "receiptVerified": False}]}):
            workflow.guard_close(self.root, "TF-0001")

    def test_shared_activation_requires_the_target_write_transaction(self):
        with self.assertRaisesRegex(ValueError, "active write transaction"):
            install_workflow.activate(self.skill, self.root, self.store.path, Path(queue.__file__), self.root / "scratch", store=self.store)
        self.assertEqual(self.store.get("workflow"), self.policy)

    def stop_fixture_observer(self, monitor):
        with self.store.transaction():
            self.store.put("stopMonitor", monitor["generation"])
        deadline = time.monotonic() + 10
        while queue.alive(monitor) and time.monotonic() < deadline:
            time.sleep(0.05)
        self.assertFalse(queue.alive(monitor))

    def test_observer_handoff_is_rechecked_for_installation_and_rollback(self):
        for rollback in (False, True):
            with self.subTest(rollback=rollback):
                first = queue.start_monitor(self.store, interval=1)["monitor"]
                self.stop_fixture_observer(first)
                observed_before_lock = self.store.get("monitor")
                replacement = queue.start_monitor(self.store, interval=1)["monitor"]
                if rollback:
                    self.stop_fixture_observer(replacement)
                source = self.root / "installed-source.txt"
                source.write_text("accepted source", encoding="utf-8")
                with self.assertRaises((ValueError, OSError)):
                    with install_workflow.installation_guard(self.store, observed_before_lock):
                        source.write_text("overwritten", encoding="utf-8")
                self.assertEqual(source.read_text(encoding="utf-8"), "accepted source")
                if not rollback:
                    self.stop_fixture_observer(replacement)

    def test_direct_observer_start_rejects_installation_gate_before_sqlite_open(self):
        with install_workflow.installation_guard(self.store):
            result = subprocess.run([sys.executable, "-X", "utf8", "-B", str(Path(queue.__file__)), "--state", str(self.store.path), "watch"],
                capture_output=True, text=True, encoding="utf-8", timeout=5)
            self.assertNotEqual(result.returncode, 0)
            self.assertFalse(json.loads(result.stdout)["ok"])
            self.assertIsNone(self.store.get("monitor"))

    def test_actual_install_cli_restores_files_before_concurrent_launch(self):
        self.check_actual_cli_restoration(("second-file", "activation-rejected", "restore-failed"))

    def test_actual_cli_restores_final_commit_failure_before_concurrent_launch(self):
        self.check_actual_cli_restoration(("install-commit", "install-commit-rolledback",
                                          "activate-commit", "activate-commit-rolledback"))

    def test_compensation_failure_keeps_admission_closed_and_finishes_other_restores(self):
        self.add()
        restored = []

        def fail_restore():
            raise OSError("injected restoration failure")

        with self.assertRaisesRegex(ValueError, "requires recovery"):
            with self.store.transaction():
                self.store.put("workflow", {"changed": True})
                self.store.on_rollback(lambda: restored.append("other target"))
                self.store.on_rollback(fail_restore)
                raise ValueError("injected installation failure")
        self.assertEqual(restored, ["other target"])
        self.assertEqual(self.store.get("workflow"), self.policy)
        marker = json.loads((self.store.path / "admission-recovery.json").read_text())
        self.assertEqual(marker["driven_by"], "agent")
        with self.assertRaisesRegex(ValueError, "requires recovery"):
            queue.reserve(self.store, "one")
        self.assertEqual(self.store.job("one")["status"], "queued")

    def installation_fixture(self, skill):
        (skill / "scripts").mkdir(parents=True)
        for source in (SOURCE_SKILL / "scripts").glob("task_forest*.py"):
            shutil.copy2(source, skill / "scripts" / source.name)
        # Exercise replacement and rollback even when the host skill is up to date.
        for name in ("task_forest_storage.py", "task_forest_workflow.py"):
            adapter = skill / "scripts" / name
            previous = adapter.read_text(encoding="utf-8") if adapter.exists() else ""
            adapter.write_text("# Previous installation fixture.\n" + previous, encoding="utf-8")

    def check_actual_cli_restoration(self, modes):
        for mode in modes:
            with self.subTest(mode=mode):
                case = self.root / mode
                skill = case / "skill"
                self.installation_fixture(skill)
                names = ("task_forest_storage.py", "task_forest.py", "task_forest_resources.py", "task_forest_workflow.py")
                original = {name: hashlib.sha256((skill / "scripts" / name).read_bytes()).hexdigest() for name in names}
                patched = install_workflow.patched_sources(skill)
                changed_names = ["scripts/" + name for name in names
                    if (skill / "scripts" / name).read_text(encoding="utf-8")
                    != patched["scripts/" + name]]
                self.assertTrue(changed_names, "fixture must include a Task Forest source that needs installation")
                restore_target = str(skill / changed_names[0])
                changed_targets = [str(skill / name) for name, content in patched.items()
                    if not (skill / name).exists() or (skill / name).read_text(encoding="utf-8") != content]
                marker, entered, proceed, restored = [case / name for name in ("payload.json", "entered", "continue", "restored.json")]
                registry = case / "registry.json"
                key = workflow.repository(self.root)
                previous = {"schemaVersion": 1, "routes": [{"repository": key, "workspace": "original"},
                    {"repository": "other", "workspace": "retained"}]}
                registry.write_text(json.dumps(previous), encoding="utf-8")
                paths = [str(skill / "scripts" / name) for name in names]
                code = f"import hashlib,json,time; from pathlib import Path; Path({str(marker)!r}).write_text(json.dumps({{'sources':{{Path(p).name:hashlib.sha256(Path(p).read_bytes()).hexdigest() for p in {paths!r}}},'routes':json.loads(Path({str(registry)!r}).read_text())['routes'],'at':time.time()}}))"
                job = self.add(mode, argv=[sys.executable, "-c", code], maxSeconds=15)
                ready, launch, done = threading.Event(), threading.Event(), threading.Event()
                observed = {}

                def launch_client():
                    client = queue.Store(self.store.path)
                    try:
                        ready.set()
                        if not launch.wait(15):
                            raise RuntimeError("launch signal timed out")
                        observed["result"] = queue.launch(client, None if mode.startswith("activate-") else job["id"])
                    except BaseException as error:
                        observed["error"] = repr(error)
                    finally:
                        client.close()
                        done.set()

                client = threading.Thread(target=launch_client, daemon=True)
                client.start()
                self.assertTrue(ready.wait(10))
                runner = case / "fault_cli.py"
                runner.write_text("import os,sys,time,json,runpy,sqlite3\nfrom pathlib import Path\n"
                    + f"sys.path.insert(0,{str(Path(queue.__file__).parent)!r})\n"
                    + f"mode={mode!r}\n"
                    + f"changed_targets={changed_targets!r}\n"
                    + "replace = os.replace\ncount = 0\n"
                    + "def fail_second(source,target):\n global count\n"
                    + " if str(source).endswith('.workflow-install') and str(target) in changed_targets:\n  count += 1\n"
                    + f"  if count == 1 and mode in ('second-file','activation-rejected','restore-failed'):\n   replace(source,target)\n   Path({str(entered)!r}).write_text('entered')\n   deadline=time.monotonic()+15\n   while not Path({str(proceed)!r}).exists() and time.monotonic()<deadline: time.sleep(0.01)\n   return\n"
                    + "  if count == 2 and mode in ('second-file','restore-failed'): raise OSError('injected second replacement failure')\n"
                    + " if mode == 'restore-failed' and str(source).endswith('.workflow-restore'): raise OSError('injected restoration failure')\n"
                    + " replace(source,target)\n"
                    + f" if str(source).endswith('.workflow-restore') and (str(target) == {restore_target!r} or (mode.startswith('activate-') and str(target) == {str(registry)!r})): Path({str(restored)!r}).write_text(json.dumps({{'at':time.time()}}))\n"
                    + "os.replace=fail_second\n"
                    + "import resource_queue\ninit=resource_queue.Store.__init__\n"
                    + "class Connection:\n def __init__(self,db): self.db=db; self.failed=False\n def __getattr__(self,name): return getattr(self.db,name)\n"
                    + " def execute(self,sql,*args):\n  if sql.strip().upper() == 'COMMIT' and 'commit' in mode and not self.failed:\n   self.failed=True\n"
                    + f"   path=Path({str(registry)!r})\n   current=json.loads(path.read_text())\n   current['routes'].append({{'repository':'new-other','workspace':'new retained'}})\n   path.write_text(json.dumps(current),encoding='utf-8')\n"
                    + "   if mode.endswith('rolledback'): self.db.execute('ROLLBACK')\n"
                    + f"   Path({str(entered)!r}).write_text('entered')\n   deadline=time.monotonic()+15\n   while not Path({str(proceed)!r}).exists() and time.monotonic()<deadline: time.sleep(0.01)\n"
                    + "   raise sqlite3.OperationalError('injected final COMMIT failure')\n  return self.db.execute(sql,*args)\n"
                    + "def wrapped_init(self,*args,**kwargs):\n init(self,*args,**kwargs)\n self.db=Connection(self.db)\nresource_queue.Store.__init__=wrapped_init\n"
                    + f"if mode.startswith('activate-'):\n import install_workflow\n install_workflow.activate(Path({str(skill)!r}),Path({str(self.root)!r}),Path({str(self.store.path)!r}),Path({str(Path(queue.__file__))!r}),Path({str(case / 'scratch')!r}))\nelse:\n"
                    + f" sys.argv={[str(Path(install_workflow.__file__)), '--skill-dir', str(skill), '--backup', str(case / 'backup'), '--workspace', str(self.root), '--state', str(self.store.path), '--scratch-root', str(case / 'scratch')]!r}\n"
                    + f" runpy.run_path({str(Path(install_workflow.__file__))!r},run_name='__main__')\n", encoding="utf-8")
                environment = {**os.environ, "TASK_FOREST_WORKFLOW_REGISTRY": str(registry)}
                if mode == "activation-rejected":
                    environment["TASK_FOREST_RESOURCE_DB"] = str(case / "other.sqlite3")
                before_policy = self.store.get("workflow")
                process = subprocess.Popen([sys.executable, "-X", "utf8", "-B", str(runner)], stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE, text=True, encoding="utf-8", env=environment, **queue.background_options())
                deadline = time.monotonic() + 15
                while not entered.exists() and process.poll() is None and time.monotonic() < deadline:
                    time.sleep(0.05)
                self.assertTrue(entered.exists())
                launch.set()
                blocked_until_restore = not done.wait(0.1)
                proceed.write_text("continue", encoding="utf-8")
                output, error = process.communicate(timeout=20)
                self.assertNotEqual(process.returncode, 0, output)
                self.assertIn("injected final COMMIT" if "commit" in mode else
                    "injected second" if mode in {"second-file", "restore-failed"} else
                    "resource database differs", error)
                self.assertTrue(done.wait(15), observed)
                client.join()
                if mode == "restore-failed":
                    self.assertIn("requires recovery", observed.get("error", ""))
                    self.assertEqual(self.store.job(job["id"])["status"], "queued")
                    self.assertFalse(marker.exists())
                    self.assertEqual(self.store.get("workflow"), before_policy)
                    recovery = json.loads((self.store.path / "admission-recovery.json").read_text())
                    self.assertEqual(recovery["driven_by"], "agent")
                    self.assertIn("injected restoration", " ".join(recovery["errors"]))
                    continue
                self.assertNotIn("error", observed)
                self.assertTrue(observed["result"]["reserved"])
                deadline = time.monotonic() + 20
                while self.store.job(job["id"])["status"] in workflow.ACTIVE and time.monotonic() < deadline:
                    time.sleep(0.05)
                self.assertEqual(self.store.job(job["id"])["status"], "completed")
                payload = json.loads(marker.read_text())
                (case / "observation.json").write_text(json.dumps({"driven_by": "agent", "mode": mode,
                    "blockedUntilRestore": blocked_until_restore, "payload": payload, "originalSources": original,
                    "originalPolicy": before_policy, "policyAfter": self.store.get("workflow"),
                    "routesAfter": json.loads(registry.read_text())["routes"]}, indent=2), encoding="utf-8")
                self.assertTrue(blocked_until_restore)
                self.assertEqual(payload["sources"], original)
                self.assertGreaterEqual(payload["at"], json.loads(restored.read_text())["at"])
                self.assertEqual(self.store.get("workflow"), before_policy)
                self.assertEqual({name: hashlib.sha256((skill / "scripts" / name).read_bytes()).hexdigest() for name in names}, original)
                expected_routes = previous["routes"] + ([{"repository": "new-other", "workspace": "new retained"}] if "commit" in mode else [])
                self.assertEqual(payload["routes"], expected_routes)
                self.assertEqual(json.loads(registry.read_text())["routes"], expected_routes)

    def test_activation_restores_target_route_after_primary_replace_failure(self):
        registry = self.root / "primary.json"
        key = workflow.repository(self.root)
        original = {"schemaVersion": 1, "routes": [{"repository": key, "workspace": "old"}, {"repository": "other", "workspace": "retained"}]}
        registry.write_text(json.dumps(original), encoding="utf-8")
        replace = os.replace
        failed = False

        def replace_then_fail(source, target):
            nonlocal failed
            replace(source, target)
            if Path(target) == registry and not failed:
                failed = True
                current = json.loads(registry.read_text())
                current["routes"].append({"repository": "new-other", "workspace": "new retained"})
                registry.write_text(json.dumps(current), encoding="utf-8")
                raise OSError("injected after primary replacement")

        with patch.dict(os.environ, {"TASK_FOREST_WORKFLOW_REGISTRY": str(registry)}), patch.object(os, "replace", side_effect=replace_then_fail):
            with self.assertRaisesRegex(OSError, "after primary"):
                install_workflow.activate(self.skill, self.root, self.store.path, Path(queue.__file__), self.root / "scratch")
        current = json.loads(registry.read_text())
        self.assertEqual(next(row for row in current["routes"] if row["repository"] == key), original["routes"][0])
        self.assertEqual({row["repository"] for row in current["routes"]}, {key, "other", "new-other"})
        self.assertEqual(self.store.get("workflow"), self.policy)

    def test_both_registry_targets_restore_when_secondary_write_fails(self):
        key = workflow.repository(self.root)
        paths = [self.root / "primary.json", self.root / "secondary.json"]
        snapshots = {}
        for index, path in enumerate(paths):
            previous = {"schemaVersion": 1, "routes": [{"repository": key, "workspace": "old"}, {"repository": f"other-{index}", "workspace": "retained"}]}
            snapshots[path] = previous
            path.write_text(json.dumps(previous), encoding="utf-8")
        with patch.dict(os.environ, {"TASK_FOREST_WORKFLOW_REGISTRY": str(paths[0])}):
            with self.store.transaction():
                install_workflow.activate(self.skill, self.root, self.store.path, Path(queue.__file__), self.root / "scratch", store=self.store)
                temporary = paths[1].with_suffix(".tmp")
                temporary.write_text(json.dumps({"schemaVersion": 1, "routes": [{"repository": key, "workspace": "new"}, snapshots[paths[1]]["routes"][1]]}), encoding="utf-8")
                with patch.object(os, "replace", side_effect=OSError("injected secondary failure")):
                    with self.assertRaisesRegex(OSError, "secondary"):
                        os.replace(temporary, paths[1])
                for path, previous in snapshots.items():
                    install_workflow.restore_route(path, key, previous)
                self.store.put("workflow", self.policy)
        for path, previous in snapshots.items():
            self.assertEqual(json.loads(path.read_text()), previous)

    def test_installation_transaction_blocks_launch_until_rollback_is_complete(self):
        for use_run_next in (False, True):
            with self.subTest(runNext=use_run_next):
                case = self.root / str(use_run_next)
                skill = case / "skill"
                self.installation_fixture(skill)
                patched = install_workflow.patched_sources(skill)
                install_name = next(name for name, content in patched.items()
                    if name.startswith("scripts/task_forest")
                    and (skill / name).read_text(encoding="utf-8") != content)
                install_target = skill / install_name
                original = hashlib.sha256(install_target.read_bytes()).hexdigest()
                marker = case / "payload.json"
                code = f"import hashlib,json,time; from pathlib import Path; Path({str(marker)!r}).write_text(json.dumps({{'source':hashlib.sha256(Path({str(install_target)!r}).read_bytes()).hexdigest(),'at':time.time()}}))"
                job = self.add(str(use_run_next), argv=[sys.executable, "-c", code])
                ready, start, done = threading.Event(), threading.Event(), threading.Event()
                result = {}

                def launch_client():
                    client = queue.Store(self.store.path)
                    try:
                        ready.set()
                        if not start.wait(10):
                            raise RuntimeError("launch signal timed out")
                        result["launch"] = queue.launch(client, None if use_run_next else job["id"])
                    except BaseException as error:
                        result["error"] = repr(error)
                    finally:
                        client.close()
                        done.set()

                thread = threading.Thread(target=launch_client, daemon=True)
                thread.start()
                self.assertTrue(ready.wait(10))
                before_policy = self.store.get("workflow")
                with self.store.transaction():
                    self.assertFalse(self.store.db.execute("SELECT 1 FROM jobs WHERE status IN ('reserved','launching','running','attention') LIMIT 1").fetchone())
                    start.set()
                    self.assertFalse(done.wait(0.1))
                    backup = case / "backup"
                    installed = install_workflow.install(skill, backup)
                    self.assertNotEqual(hashlib.sha256(install_target.read_bytes()).hexdigest(), original)
                    with patch.dict(os.environ, {"TASK_FOREST_WORKFLOW_REGISTRY": str(case / "registry.json")}):
                        install_workflow.activate(skill, self.root, self.store.path, Path(queue.__file__), case / "scratch", store=self.store)
                    try:
                        raise RuntimeError("injected failure after replacement")
                    except RuntimeError:
                        for row in installed:
                            target = Path(row["path"])
                            if row["before"] is None:
                                target.unlink(missing_ok=True)
                            else:
                                target.write_bytes((backup / target.relative_to(skill)).read_bytes())
                        self.store.put("workflow", before_policy)
                    rollback_at = time.time()
                    self.assertFalse(done.wait(0.1))
                    self.assertFalse(marker.exists())
                self.assertTrue(done.wait(15), result)
                thread.join()
                self.assertNotIn("error", result)
                self.assertTrue(result["launch"]["reserved"])
                deadline = time.monotonic() + 20
                while time.monotonic() < deadline and self.store.job(job["id"])["status"] in workflow.ACTIVE:
                    time.sleep(0.05)
                self.assertEqual(self.store.job(job["id"])["status"], "completed")
                observed = json.loads(marker.read_text())
                self.assertEqual(observed["source"], original)
                self.assertGreaterEqual(observed["at"], rollback_at)

    def test_invalid_receipt_cannot_backdate_the_terminal_record(self):
        job = self.add()
        path = self.root / "invalid-receipt.json"
        receipt = {"jobId": job["id"], "commandDigest": job["commandDigest"], "actor": job["owner"],
            "driven_by": "agent", "status": "completed", "exitCode": 0, "treeExited": True,
            "commandStarted": True, "sourceUnchanged": False, "endedAt": 100}
        queue.atomic_json(path, receipt)
        job.update(status="completed", exitCode=0, createdAt=50, startedAt=75, endedAt=250,
            receiptPath=str(path), receiptSha256=queue.digest(path))
        fact = workflow.execution_fact(job, enabled_at=200)
        self.assertEqual(fact["status"], "unverified")
        self.assertEqual(fact["endedAt"], 250)

    def test_legacy_terminal_time_must_precede_activation(self):
        job = self.add()
        job.update(status="failed", createdAt=50, startedAt=150, updatedAt=300, receiptPath=None)
        for ended, expected in ((199.9, "legacy_unverified"), (200, "unverified"),
                                (200.1, "unverified"), (None, "unverified"),
                                (True, "unverified"), ("199", "unverified"),
                                (float("nan"), "unverified")):
            with self.subTest(endedAt=ended):
                job["endedAt"] = ended
                self.assertEqual(workflow.execution_fact(job, enabled_at=200)["status"], expected)

    def test_old_queued_launch_failure_after_activation_blocks_close(self):
        activation = time.time() - 1
        self.store.put("workflow", {**self.policy, "enabledAt": activation})
        job = self.add()
        job["createdAt"] = activation - 10
        self.store.save_job(job)
        snapshot = {"observedAt": time.time(), "cpuPercent": 0, "logicalCpus": 16,
            "memory": {"freeBytes": 32768 * queue.MIB, "totalBytes": 32768 * queue.MIB,
                       "commitFreeBytes": 32768 * queue.MIB},
            "disks": {str(self.root): {"freeBytes": 32768 * queue.MIB}}, "errors": [], "_processes": {}}
        with patch.object(queue, "probe", return_value=snapshot), patch.object(queue.subprocess, "Popen", side_effect=OSError("injected supervisor creation failure")):
            with self.assertRaisesRegex(OSError, "injected supervisor"):
                queue.launch(self.store, job["id"])
        failed = self.store.job(job["id"])
        self.assertEqual(failed["status"], "failed")
        self.assertEqual(workflow.execution_fact(failed, enabled_at=activation)["status"], "failed")
        self.assertTrue(workflow.execution_fact(failed, enabled_at=activation)["resourceControl"]["noExecutionVerified"])
        with patch.object(workflow, "route_for", return_value={"state": str(self.store.path)}):
            with self.assertRaisesRegex(ValueError, "没有已核验的成功执行回执"):
                workflow.guard_close(self.root, "TF-0001", "owner")

    def test_prelaunch_refusal_is_verified_without_a_task_forest_run(self):
        job = self.add()
        path = self.store.path / "runs" / "one" / "receipt.json"
        path.parent.mkdir(parents=True)
        receipt = {"jobId": job["id"], "commandDigest": job["commandDigest"], "actor": job["owner"],
            "driven_by": "agent", "status": "failed", "commandStarted": False, "exitCode": None,
            "treeExited": True, "reasons": [{"code": "task_forest_memory", "availableMiB": 0, "requiredMiB": 128}]}
        queue.atomic_json(path, receipt)
        job.update(status="failed", exitCode=None, receiptPath=str(path), receiptSha256=queue.digest(path))
        fact = workflow.execution_fact(job)
        self.assertTrue(fact["receiptVerified"])
        self.assertTrue(fact["resourceControl"]["noExecutionVerified"])
        self.assertEqual(fact["resourceControl"]["reason"], "queue_prelaunch_refusal")
        self.assertFalse(fact["managedExecutionVerified"])
        self.assertEqual(fact["status"], "failed")
        self.assertEqual(fact["waitReasons"][0]["code"], "task_forest_memory")

    def test_resource_rejection_settles_without_claiming_execution_or_reclamation(self):
        import sqlite3
        job = self.add()
        run = self.store.path / 'runs/one'
        run.mkdir(parents=True)
        job['resourceControl'] = workflow_control.controls(job, self.policy, run)
        resource = {'run_id': 'rejected-run', 'status': 'rejected', 'requested_memory_mib': 128,
            'exit_code': None, 'session_id': 'owner', 'task_id': 'TF-0001', 'worktree': str(self.root),
            'queue_job_id': 'one', 'process_reclaimed': None, 'scratch_reclaimed': None, 'reclamation_verified': None}
        queue.atomic_json(run / 'resource-receipt.json', resource)
        with sqlite3.connect(self.policy['resourceDb']) as db:
            db.execute('CREATE TABLE runs(run_id TEXT,status TEXT,child_pid INTEGER,ended_at TEXT,session_id TEXT,task_id TEXT,requested_memory_mib INTEGER,worktree TEXT,process_reclaimed INTEGER,scratch_reclaimed INTEGER,details_json TEXT)')
            db.execute('INSERT INTO runs VALUES(?,?,?,?,?,?,?,?,?,?,?)', ('rejected-run','rejected',None,'now','owner','TF-0001',128,str(self.root),None,None,'{}'))
            db.execute('CREATE TABLE events(id INTEGER PRIMARY KEY,run_id TEXT,event TEXT,at TEXT,details_json TEXT)')
            details = {'requested_memory_mib': 128, 'active_reserved_mib': 0, 'budget_mib': 96,
                'session_id': 'owner', 'task_id': 'TF-0001', 'reason': 'budget refused', 'disk_free_mib': {}}
            db.execute('INSERT INTO events(run_id,event,at,details_json) VALUES(?,?,?,?)',
                ('rejected-run','resource_rejected','now',json.dumps(details)))
        receipt = {'jobId': 'one', 'commandDigest': job['commandDigest'], 'actor': job['owner'], 'driven_by': 'agent',
            'status': 'attention', 'exitCode': 1, 'treeExited': True, 'leaseToken': 'lease',
            'resourceReceiptSha256': queue.digest(run / 'resource-receipt.json')}
        queue.atomic_json(run / 'receipt.json', receipt)
        job.update(status='attention', exitCode=1, managed=True, leaseToken='lease', receiptPath=str(run/'receipt.json'),
            receiptSha256=queue.digest(run/'receipt.json'))
        self.store.save_job(job)
        control = workflow.verify_resource_receipt(receipt, job)
        self.assertTrue(control['noExecutionVerified'])
        self.assertFalse(control['verified'])
        self.assertEqual(control['waitReasons'], [{'code': 'task_forest_memory', 'availableMiB': 96, 'requiredMiB': 128}])
        queue.sample(self.store)
        settled = self.store.job('one')
        self.assertEqual(settled['status'], 'failed')
        fact = workflow.execution_fact(settled)
        self.assertTrue(fact['receiptVerified'])
        self.assertFalse(fact['managedExecutionVerified'])
        self.assertEqual(fact['waitReasons'][0]['code'], 'task_forest_memory')
        self.assertEqual(queue.read_json(run/'receipt.json')['status'], 'attention')

    def test_events_resume_from_cursor_without_repeating_prior_events(self):
        self.add()
        before = workflow.view({"state": str(self.store.path)}, "owner")
        self.store.event("attention", "one", reason="test")
        after = workflow.view({"state": str(self.store.path)}, "owner", after=before["cursor"])
        self.assertEqual([e["kind"] for e in after["events"]], ["attention"])
        self.assertFalse(workflow.view({"state": str(self.store.path)}, "owner", after=after["cursor"])["events"])

    def test_concurrent_enqueue_does_not_advance_cursor_past_unseen_job(self):
        self.add()
        original = workflow.connection
        test = self
        class InterleavedRead:
            def __init__(self, state):
                self.conn = original(state)
            def __enter__(self):
                self.conn.__enter__()
                return self
            def __exit__(self, *args):
                result = self.conn.__exit__(*args)
                self.conn.close()
                return result
            def close(self):
                self.conn.close()
            def execute(self, sql, *args):
                if "SELECT COALESCE(MAX(seq)" in sql:
                    test.add("concurrent")
                return self.conn.execute(sql, *args)
        with patch.object(workflow, "connection", InterleavedRead):
            before = workflow.view({"state": str(self.store.path)}, "owner")
        after = workflow.view({"state": str(self.store.path)}, "owner", after=before["cursor"])
        self.assertEqual([e["subject"] for e in after["events"]], ["concurrent"])

    def test_event_pagination_keeps_all_events(self):
        self.add()
        for number in range(205):
            self.store.event("observed", "one", number=number)
        first = workflow.view({"state": str(self.store.path)}, "owner")
        self.assertTrue(first["hasMore"])
        second = workflow.view({"state": str(self.store.path)}, "owner", after=first["cursor"])
        self.assertFalse(second["hasMore"])
        self.assertEqual(len(first["events"]) + len(second["events"]), 206)

    @unittest.skipUnless(os.name == "nt", "Windows Job Object enforcement")
    def test_real_worker_runs_once_and_verifies_memory_receipt(self):
        marker = self.root / "executed.txt"
        self.add(argv=[sys.executable, "-c", f"from pathlib import Path; Path({str(marker)!r}).write_text('once')"])
        # The test process is itself admitted under the production runner. Its nested
        # isolated pool checks Job Object/receipt behavior inside that outer ceiling.
        with patch.dict(os.environ, {"TF_RESOURCE_SAFETY_MIB": "0"}):
            result = queue.launch(self.store, "one")
        self.assertTrue(result["reserved"], result)
        with self.assertRaisesRegex(ValueError, "already been claimed"):
            queue.launch(self.store, "one")
        deadline = time.time() + 25
        while time.time() < deadline and self.store.job("one")["status"] not in queue.TERMINAL | {"attention"}:
            time.sleep(0.1)
        job = self.store.job("one")
        self.assertEqual(job["status"], "completed", job)
        self.assertEqual(marker.read_text(), "once")
        receipt = queue.read_json(job["receiptPath"])
        self.assertTrue(receipt["resourceControl"]["verified"])
        self.assertEqual(receipt["resourceControl"]["memoryMiB"], 128)
        self.assertTrue(workflow.execution_fact(job)["receiptVerified"])

    @unittest.skipUnless(os.name == "nt", "Windows Job Object descendants")
    def test_managed_wrapper_waits_for_child_after_parent_exit(self):
        markers = [self.root / f"child-{i}-finished.txt" for i in range(2)]
        children = [f"import time; from pathlib import Path; time.sleep(2); Path({str(marker)!r}).write_text('finished')" for marker in markers]
        parent = "import subprocess,sys; " + "; ".join("subprocess.Popen([sys.executable,'-c'," + repr(child) + "])" for child in children)
        self.add(argv=[sys.executable, "-c", parent])
        with patch.dict(os.environ, {"TF_RESOURCE_SAFETY_MIB": "0"}):
            self.assertTrue(queue.launch(self.store, "one")["reserved"])
        deadline = time.time() + 25
        while time.time() < deadline and self.store.job("one")["status"] not in queue.TERMINAL | {"attention"}:
            time.sleep(0.1)
        self.assertEqual(self.store.job("one")["status"], "completed")
        self.assertEqual([marker.read_text() for marker in markers], ["finished", "finished"])

    def test_installer_is_idempotent_and_rejects_changed_source_anchors(self):
        sources = install_workflow.patched_sources(self.skill)
        self.assertEqual(sources["scripts/task_forest.py"], (self.skill / "scripts/task_forest.py").read_text())
        installed_lock = (
            "def cmd_claim(args):\n"
            "    with store.lock(args.lock_timeout), continuity.claim_write(workspace, args) as claim_db:\n"
            "        pass\n"
            "\ndef cmd_other(args):\n    pass\n"
        )
        self.assertEqual(install_workflow.patch_claim_lock(installed_lock, "claim"), installed_lock)
        original_lock = (
            "def cmd_claim(args):\n"
            "    with store.lock(args.lock_timeout):\n"
            "        pass\n"
            "\ndef cmd_other(args):\n    pass\n"
        )
        old_lock = installed_lock.replace(" as claim_db", "")
        for source in (original_lock, old_lock):
            self.assertEqual(install_workflow.patch_claim_lock(source, "claim"), installed_lock)
        release = original_lock.replace("cmd_claim", "cmd_release")
        upgraded = old_lock.replace("cmd_claim", "cmd_release")
        for source in (release, upgraded):
            self.assertEqual(install_workflow.patch_claim_lock(source, "release"), upgraded)
        with self.assertRaisesRegex(ValueError, "source changed"):
            install_workflow.patch_claim_lock(installed_lock.replace("cmd_claim", "cmd_release"), "release")
        with self.assertRaisesRegex(ValueError, "source changed"):
            install_workflow.replace_once("another source", "expected", "replacement")

    def test_reactivation_preserves_resource_pool_across_host_environments(self):
        registry = self.root / "registry.json"
        original = self.policy["resourceDb"]
        with patch.dict(os.environ, {"TASK_FOREST_WORKFLOW_REGISTRY": str(registry),
                                    "LOCALAPPDATA": str(self.root / "other-host")}):
            os.environ.pop("TASK_FOREST_RESOURCE_DB", None)
            policy = install_workflow.activate(self.skill, self.root, self.store.path,
                Path(queue.__file__), self.root / "scratch")
            self.assertEqual(policy["resourceDb"], original)
            before = self.store.get("workflow")
            registry_before = registry.read_bytes()
            with patch.dict(os.environ, {"TASK_FOREST_RESOURCE_DB": str(self.root / "different.sqlite3")}):
                with self.assertRaisesRegex(ValueError, "resource database"):
                    install_workflow.activate(self.skill, self.root, self.store.path,
                        Path(queue.__file__), self.root / "scratch")
            self.assertEqual(self.store.get("workflow"), before)
            self.assertEqual(registry.read_bytes(), registry_before)

    def test_annotation_keeps_each_tasks_history_after_unrelated_terminal_jobs(self):
        for name, status in (("target-pass", "completed"), ("target-failure", "failed")):
            job = self.add(name)
            path = self.store.path / "runs" / name / "receipt.json"
            path.parent.mkdir(parents=True)
            receipt = {"jobId": name, "actor": job["owner"], "driven_by": "agent",
                "commandDigest": job["commandDigest"], "status": status,
                "exitCode": 0 if status == "completed" else 1, "treeExited": True,
                "sourceUnchanged": True, "commandStarted": True, "endedAt": time.time()}
            queue.atomic_json(path, receipt)
            job.update(status=status, receiptPath=str(path), receiptSha256=queue.digest(path),
                       endedAt=receipt["endedAt"], exitCode=receipt["exitCode"])
            self.store.save_job(job)
        for i in range(250):
            job = {"id": f"other-{i}", "taskId": "TF-9999", "threadId": "other",
                "status": "failed", "createdAt": time.time() + i, "updatedAt": time.time(),
                "argv": [], "owner": "other", "cwd": str(self.root)}
            self.store.db.execute("INSERT INTO jobs VALUES (?,?,?,?)",
                (job["id"], job["status"], job["createdAt"], json.dumps(job)))
        node = {"id": "TF-0001", "summary": "waiting", "updated_at": "2020-01-01T00:00:00Z"}
        with patch.object(workflow, "route_for", return_value={"state": str(self.store.path)}):
            result = workflow.annotate([node], self.root)[0]
        self.assertEqual({j["jobId"] for j in result["execution"]["jobs"]},
                         {"target-pass", "target-failure"})
        self.assertTrue(result["execution"]["narrativeNeedsRefresh"])

    def test_heartbeat_does_not_consume_new_execution_facts(self):
        self.run_cli("update-node", "TF-0001", "--summary", "waiting",
                     "--session-id", "owner", "--worktree", str(self.root))
        job = self.add()
        job.update(status="failed", endedAt=time.time(), exitCode=1)
        self.store.save_job(job)
        self.run_cli("heartbeat", "TF-0001", "--session-id", "owner", "--worktree", str(self.root))
        node = json.loads(self.run_cli("show", "TF-0001", "--json"))
        with patch.object(workflow, "route_for", return_value={"state": str(self.store.path)}):
            self.assertTrue(workflow.annotate([node], self.root)[0]["execution"]["narrativeNeedsRefresh"])
        self.run_cli("update-node", "TF-0001", "--summary", "failure receipt consumed",
                     "--session-id", "owner", "--worktree", str(self.root))
        node = json.loads(self.run_cli("show", "TF-0001", "--json"))
        with patch.object(workflow, "route_for", return_value={"state": str(self.store.path)}):
            self.assertFalse(workflow.annotate([node], self.root)[0]["execution"]["narrativeNeedsRefresh"])


if __name__ == "__main__":
    stream = io.StringIO()
    result = unittest.TextTestRunner(stream=stream, verbosity=2).run(unittest.defaultTestLoader.loadTestsFromTestCase(WorkflowTests))
    (ROOT / "tests.log").write_text(stream.getvalue(), encoding="utf-8")
    summary = {"ok": result.wasSuccessful(), "testsRun": result.testsRun, "failures": len(result.failures),
               "errors": len(result.errors), "skipped": len(result.skipped), "driven_by": "agent", "runPath": str(ROOT)}
    queue.atomic_json(ROOT / "report.json", summary)
    print(json.dumps(summary))
    if not result.wasSuccessful():
        print(stream.getvalue(), file=sys.stderr)
    sys.exit(0 if result.wasSuccessful() else 1)

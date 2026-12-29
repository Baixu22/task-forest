"""Prelaunch retry regressions using isolated queue state in the system temporary directory."""
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import sys
import subprocess
import sqlite3
import tempfile
import time
import unittest
from unittest.mock import patch

import resource_queue as queue
import task_forest_workflow as workflow

ROOT = Path(tempfile.mkdtemp(prefix="tf1049-prelaunch-tests-", dir=None))


def snapshot(config, free_mib=1024):
    return {"observedAt": time.time(), "cpuPercent": 0, "logicalCpus": 4,
            "memory": {"totalBytes": 8192 * queue.MIB, "freeBytes": free_mib * queue.MIB,
                       "commitFreeBytes": 8192 * queue.MIB},
            "disks": {str(Path(config["tempPath"]).resolve()): {"freeBytes": 8192 * queue.MIB}},
            "errors": [], "_processes": {}}


class PrelaunchRetryTests(unittest.TestCase):
    def setUp(self):
        self.root = ROOT / self._testMethodName
        self.root.mkdir()
        self.store = queue.Store(self.root / "queue")
        queue.configure(self.store, {"tempPath": str(self.root), "minFreeMiB": 1,
            "minCommitFreeMiB": 0, "minDiskFreeMiB": 0, "maxCpuPercent": 100, "cpuSlots": 2})

    def tearDown(self):
        self.store.close()

    def add(self, name="one", **extra):
        spec = {"id": name, "owner": "agent/prelaunch-fixture", "cwd": str(self.root),
                "argv": [sys.executable, "-c", "print('payload')"], "maxSeconds": 300,
                "resources": {"memoryMiB": 32, "commitMiB": 32, "diskMiB": 1, "heavy": False}}
        spec.update(extra)
        return queue.enqueue(self.store, spec)

    def refuse(self, name="one"):
        with patch.object(queue, "managed_probe", side_effect=lambda s, c: snapshot(c)):
            reserved = queue.reserve(self.store, name)
        self.assertTrue(reserved["reserved"])
        with patch.object(queue, "managed_probe", side_effect=lambda s, c: snapshot(c, 0)):
            queue.worker(self.store, name, reserved["leaseToken"])
        return reserved

    def clear_backoff(self, name="one"):
        with self.store.transaction():
            job = self.store.job(name)
            job["retryAfter"] = time.time() - 1
            self.store.save_job(job)

    def cancel_after_refusal(self):
        self.add()
        with patch.object(queue, "managed_probe", side_effect=lambda store, config: snapshot(config)):
            reservation = queue.reserve(self.store, "one")
        self.assertTrue(reservation["reserved"], reservation)
        # A real supervisor exits before cancellation settlement reads its identity.
        command = """
from pathlib import Path
import sys
from unittest.mock import patch
sys.path.insert(0, str(Path(sys.argv[1]).parent))
import resource_queue as queue
sys.path.insert(0, sys.argv[4])
from test_prelaunch_retry import snapshot
store = queue.Store(sys.argv[2])
try:
    with patch.object(queue, "managed_probe", side_effect=lambda store, config: snapshot(config, 0)):
        queue.worker(store, "one", sys.argv[3])
finally:
    store.close()
"""
        supervisor = subprocess.run([sys.executable, "-X", "utf8", "-B", "-c", command, queue.__file__,
                                     str(self.store.path), reservation["leaseToken"], str(Path(__file__).parent)],
                                    capture_output=True, encoding="utf-8", timeout=20)
        self.assertEqual(supervisor.returncode, 0, supervisor.stdout + supervisor.stderr)
        result = subprocess.run([sys.executable, "-X", "utf8", "-B", queue.__file__, "--state",
                                 str(self.store.path), "cancel", "one"], capture_output=True,
                                encoding="utf-8", timeout=20)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        job = self.store.job("one")
        self.assertEqual(job["status"], "cancelled")
        self.assertEqual(workflow.execution_fact(job)["status"], "cancelled")
        # Reproduce legacy cancellation between the durable event and the terminal receipt.
        self.assertEqual(job["attemptReceipts"][-1]["kind"], "cancelled_before_start")
        Path(job["attemptReceipts"].pop()["path"]).unlink()
        Path(job.pop("receiptPath")).unlink()
        for key in ("receiptSha256", "exitCode", "endedAt"):
            job.pop(key)
        self.store.save_job(job)
        return job

    def test_cancelled_settlement_cli_preserves_immutable_attempt_and_projection(self):
        old = self.cancel_after_refusal()
        attempt = old["attemptReceipts"][0]
        attempt_bytes = Path(attempt["path"]).read_bytes()
        before = workflow.view({"state": str(self.store.path)}, task=None)["jobs"][0]
        self.assertEqual(before["status"], "unverified")
        command = [sys.executable, "-X", "utf8", "-B", queue.__file__, "--state", str(self.store.path),
                   "settle-cancelled", "one"]
        first = subprocess.run(command, capture_output=True, encoding="utf-8", timeout=20)
        self.assertEqual(first.returncode, 0, first.stdout + first.stderr)
        job = json.loads(first.stdout)
        terminal = Path(job["receiptPath"])
        receipt = queue.read_json(terminal)
        self.assertEqual(receipt["attemptReceiptSha256"], [attempt["sha256"]])
        self.assertEqual(receipt["endedAt"], next(event["at"] for event in self.store.events() if event["kind"] == "cancelled"))
        self.assertFalse(receipt["commandStarted"])
        self.assertIsNone(receipt["exitCode"])
        self.assertEqual(job["status"], "cancelled")
        self.assertEqual(job["attemptReceipts"], old["attemptReceipts"])
        self.assertEqual(Path(attempt["path"]).read_bytes(), attempt_bytes)
        projected = workflow.view({"state": str(self.store.path)})["jobs"][0]
        self.assertEqual(projected["status"], "cancelled")
        self.assertTrue(projected["receiptVerified"])
        self.assertTrue(projected["resourceControl"]["noExecutionVerified"])
        self.assertFalse(projected["managedExecutionVerified"])
        before_repeat = terminal.read_bytes(), terminal.stat().st_mtime_ns
        repeated = subprocess.run(command, capture_output=True, encoding="utf-8", timeout=20)
        self.assertEqual(repeated.returncode, 0, repeated.stdout + repeated.stderr)
        self.assertEqual(json.loads(repeated.stdout), job)
        self.assertEqual((terminal.read_bytes(), terminal.stat().st_mtime_ns), before_repeat)
        self.assertEqual(sum(event["kind"] == "cancelled_settled" for event in self.store.events()), 1)

    def test_cancelled_settlement_rejects_execution_identity_and_live_supervisor(self):
        original = self.cancel_after_refusal()
        for changed in ({"startedAt": time.time()}, {"root": queue.identity(os.getpid())},
                        {"prelaunchSupervisor": queue.identity(os.getpid())}, {"resourceControl": {"command": ["x"]}}):
            with self.subTest(changed=changed), self.store.transaction():
                self.store.save_job({**original, **changed})
            with self.assertRaisesRegex(ValueError, "execution identity or a live supervisor"):
                queue.settle_cancelled(self.store, "one")
        self.store.save_job(original)
        self.store.event("command_started", "one")
        with self.assertRaisesRegex(ValueError, "verified cancellation event"):
            queue.settle_cancelled(self.store, "one")
        self.assertFalse(queue.receipt_path(self.store, original).exists())

    def test_cancelled_settlement_rejects_missing_and_contradictory_attempt(self):
        job = self.cancel_after_refusal()
        attempt = job["attemptReceipts"][0]
        path = Path(attempt["path"])
        original = path.read_bytes()
        path.unlink()
        with self.assertRaisesRegex(ValueError, "every original attempt"):
            queue.settle_cancelled(self.store, "one")
        path.write_bytes(original)
        value = queue.read_json(path)
        value["commandStarted"] = True
        queue.atomic_json(path, value)
        attempt["sha256"] = queue.digest(path)
        self.store.save_job(job)
        with self.assertRaisesRegex(ValueError, "every original attempt"):
            queue.settle_cancelled(self.store, "one")
        self.assertFalse(queue.receipt_path(self.store, job).exists())

    def test_cancelled_settlement_rejects_attempt_resource_identity(self):
        import test_workflow as fixtures

        job = self.cancel_after_refusal()
        attempt = job["attemptReceipts"][0]
        path = Path(attempt["path"])
        original = queue.read_json(path)
        terminal = queue.receipt_path(self.store, job)
        self.assertNotIn("resourceControl", job)
        self.assertFalse(terminal.with_name("resource-receipt.json").exists())

        fixture = fixtures.WorkflowTests()
        with patch.object(fixtures, "ROOT", self.root / "native"):
            fixture.setUpClass()
            fixture.setUp()
        try:
            fixture.add()
            with patch.dict(os.environ, {"TF_RESOURCE_SAFETY_MIB": "0"}):
                reserved = queue.reserve(fixture.store, "one")
                self.assertTrue(reserved["reserved"], reserved)
                queue.worker(fixture.store, "one", reserved["leaseToken"])
            native = fixture.store.job("one")
            self.assertTrue(workflow.execution_fact(native)["managedExecutionVerified"], native)
            control = queue.read_json(native["receiptPath"])["resourceControl"]
        finally:
            fixture.tearDown()

        for field, value in {"resourceControl": control, "runId": control["runId"],
                             "run_id": control["runId"], "resourceRunId": control["runId"],
                             "resource_run_id": control["runId"],
                             "resourceReceiptPath": control["path"],
                             "resourceReceiptSha256": queue.digest(control["path"])}.items():
            with self.subTest(field=field):
                queue.atomic_json(path, {**original, field: value})
                attempt["sha256"] = queue.digest(path)
                self.store.save_job(job)
                self.assertTrue(workflow.attempt_facts(job)[0]["noExecutionVerified"])
                with self.assertRaisesRegex(ValueError, "original attempt has resource control or a resource run reference"):
                    queue.settle_cancelled(self.store, "one")
                self.assertFalse(terminal.exists())
                self.assertNotIn("receiptPath", self.store.job("one"))
        self.assertFalse(any(event["kind"] == "cancelled_settled" for event in self.store.events()))

    def test_cancelled_settlement_adopts_exact_receipt_after_interruption(self):
        job = self.cancel_after_refusal()
        path = queue.receipt_path(self.store, job)
        with patch.object(self.store, "save_job", side_effect=OSError("interrupted before database update")):
            with self.assertRaisesRegex(OSError, "interrupted"):
                queue.settle_cancelled(self.store, "one")
        self.assertNotIn("receiptPath", self.store.job("one"))
        receipt = queue.read_json(path)
        queue.atomic_json(path, {**receipt, "commandDigest": "altered"})
        with self.assertRaisesRegex(ValueError, "unregistered terminal receipt"):
            queue.settle_cancelled(self.store, "one")
        queue.atomic_json(path, receipt)
        first_hash = queue.digest(path)
        result = queue.settle_cancelled(self.store, "one")
        self.assertEqual(result["receiptSha256"], first_hash)
        self.assertEqual(self.store.job("one")["receiptPath"], str(path))

    def test_refusal_history_is_immutable_and_visible_while_waiting(self):
        self.add()
        first = self.refuse()
        job = self.store.job("one")
        first_record = job["attemptReceipts"][0]
        first_bytes = Path(first_record["path"]).read_bytes()
        self.clear_backoff()
        with patch.object(queue, "alive", return_value=False):
            second = self.refuse()
        job = self.store.job("one")
        self.assertNotEqual(first["leaseToken"], second["leaseToken"])
        self.assertEqual(Path(first_record["path"]).read_bytes(), first_bytes)
        self.assertEqual(len(job["attemptReceipts"]), 2)
        self.assertEqual(len({row["path"] for row in job["attemptReceipts"]}), 2)
        fact = workflow.execution_fact(job)
        self.assertEqual(fact["status"], "queued")
        self.assertTrue(fact["attemptsVerified"])
        self.assertTrue(all(row["noExecutionVerified"] for row in fact["attempts"]))
        self.assertFalse(fact["managedExecutionVerified"])
        self.assertFalse((self.store.path / "runs/one/resource-receipt.json").exists())

    def test_backoff_retains_original_fifo_position(self):
        self.add("first")
        self.add("second")
        original = self.store.job("first")
        previous = self.refuse("first")
        with patch.object(queue, "managed_probe", side_effect=lambda s, c: snapshot(c)), patch.object(queue, "alive", return_value=False):
            waiting = queue.reserve(self.store, "first")
        self.assertFalse(waiting["reserved"])
        self.assertIn("prelaunch_backoff", [row["code"] for row in waiting["waiting"][0]["reasons"]])
        self.clear_backoff("first")
        with patch.object(queue, "managed_probe", side_effect=lambda s, c: snapshot(c)), patch.object(queue, "alive", return_value=False):
            blocked = queue.reserve(self.store, "second")
            selected = queue.reserve(self.store)
        self.assertFalse(blocked["reserved"])
        self.assertEqual(selected["jobId"], "first")
        self.assertNotEqual(selected["leaseToken"], previous["leaseToken"])
        self.assertEqual(self.store.job("first")["createdAt"], original["createdAt"])

    def test_refused_lease_cannot_be_consumed_twice(self):
        self.add()
        previous = self.refuse()
        with self.assertRaises(ValueError):
            queue.worker(self.store, "one", previous["leaseToken"])
        self.assertEqual(len(self.store.job("one")["attemptReceipts"]), 1)

    def test_unsettled_attempt_file_fences_original_reservation_token(self):
        marker = self.root / "unexpected-execution.txt"
        self.add(argv=[sys.executable, "-c", f"from pathlib import Path; Path({str(marker)!r}).write_text('ran')"])
        with patch.object(queue, "managed_probe", side_effect=lambda s, c: snapshot(c)):
            reserved = queue.reserve(self.store, "one")
        original_db = self.store.db
        class CommitFault:
            failed = False
            def __getattr__(self, name):
                return getattr(original_db, name)
            def execute(self, statement, *args):
                if statement == "COMMIT" and not self.failed:
                    self.failed = True
                    raise sqlite3.OperationalError("injected refusal COMMIT failure")
                return original_db.execute(statement, *args)
        self.store.db = CommitFault()
        try:
            with patch.object(queue, "managed_probe", side_effect=lambda s, c: snapshot(c, 0)):
                with self.assertRaises(sqlite3.OperationalError):
                    queue.worker(self.store, "one", reserved["leaseToken"])
        finally:
            self.store.db = original_db
        self.assertEqual(self.store.job("one")["status"], "reserved")
        attempt_files = list((self.store.path / "runs/one/attempts").glob("*.json"))
        self.assertEqual(len(attempt_files), 1)
        attempt_bytes = attempt_files[0].read_bytes()
        with patch.object(queue, "managed_probe", side_effect=lambda s, c: snapshot(c)):
            try:
                queue.worker(self.store, "one", reserved["leaseToken"])
            except (ValueError, OSError):
                pass
        self.assertFalse(marker.exists(), "an unsettled reservation token reached the payload")
        self.assertEqual(attempt_files[0].read_bytes(), attempt_bytes)

    def test_old_supervisor_must_exit_before_next_reservation(self):
        self.add()
        self.refuse()
        self.clear_backoff()
        with patch.object(queue, "managed_probe", side_effect=lambda s, c: snapshot(c)), patch.object(queue, "alive", return_value=True):
            waiting = queue.reserve(self.store, "one")
        self.assertFalse(waiting["reserved"])
        self.assertIn("prelaunch_supervisor_exiting", [row["code"] for row in waiting["waiting"][0]["reasons"]])
        with patch.object(queue, "managed_probe", side_effect=lambda s, c: snapshot(c)), patch.object(queue, "alive", return_value=False):
            self.assertTrue(queue.reserve(self.store, "one")["reserved"])

    def test_capacity_refusals_stop_after_five_attempts(self):
        self.add()
        with patch.object(queue, "alive", return_value=False):
            for number in range(1, 6):
                self.refuse()
                self.assertEqual(self.store.job("one")["status"], "queued" if number < 5 else "failed")
                self.clear_backoff()
        job = self.store.job("one")
        self.assertEqual(job["prelaunchAttempts"], 5)
        self.assertEqual(len(job["attemptReceipts"]), 5)
        self.assertTrue(all(row["noExecutionVerified"] for row in workflow.execution_fact(job)["attempts"]))

    def test_deadline_settles_without_requiring_capacity_to_return(self):
        self.add()
        self.refuse()
        original = self.store.job("one")["attemptReceipts"][0]
        original_bytes = Path(original["path"]).read_bytes()
        with self.store.transaction():
            job = self.store.job("one")
            job["prelaunchDeadline"] = time.time() - 1
            self.store.save_job(job)
        with patch.object(queue, "managed_probe", side_effect=lambda s, c: snapshot(c, 0)), patch.object(queue, "alive", return_value=False):
            queue.sample(self.store)
        job = self.store.job("one")
        self.assertEqual(job["status"], "failed")
        self.assertEqual(job["waitReasons"][0]["code"], "prelaunch_retry_exhausted")
        self.assertEqual(job["prelaunchAttempts"], 1)
        self.assertEqual(Path(original["path"]).read_bytes(), original_bytes)
        self.assertTrue(workflow.execution_fact(job)["receiptVerified"])

    def test_identity_and_mixed_refusals_do_not_enter_capacity_retry(self):
        for number, code in enumerate(["claim_expired", "workflow_unavailable", "binding_missing"]):
            name = "invalid-" + str(number)
            self.add(name)
            with patch.object(queue, "managed_probe", side_effect=lambda s, c: snapshot(c)):
                reservation = queue.reserve(self.store, name)
            def invalid(store, config):
                result = snapshot(config, 0)
                result["errors"] = [{"code": code}]
                return result
            with patch.object(queue, "managed_probe", side_effect=invalid):
                queue.worker(self.store, name, reservation["leaseToken"])
            self.assertEqual(self.store.job(name)["status"], "failed")
            self.assertIsNone(self.store.job(name).get("retryAfter"))

    def test_changed_input_is_not_a_capacity_retry(self):
        source = self.root / "input.txt"
        source.write_text("frozen", encoding="utf-8")
        self.add(bindings=[str(source)])
        with patch.object(queue, "managed_probe", side_effect=lambda s, c: snapshot(c)):
            reservation = queue.reserve(self.store, "one")
        source.write_text("changed", encoding="utf-8")
        with patch.object(queue, "managed_probe", side_effect=lambda s, c: snapshot(c, 0)):
            queue.worker(self.store, "one", reservation["leaseToken"])
        job = self.store.job("one")
        self.assertEqual(job["status"], "failed")
        self.assertIn("binding_changed", [reason["code"] for reason in job["waitReasons"]])
        self.assertFalse(queue.read_json(job["receiptPath"])["sourceUnchanged"])

    def test_started_and_unknown_attempts_never_return_to_queue(self):
        for name, status in [("running", "running"), ("unknown", "attention"), ("bad-queued", "queued")]:
            self.add(name)
            with self.store.transaction():
                job = self.store.job(name)
                job.update(status=status, startedAt=time.time(), managed=True, supervisor=queue.identity(os.getpid()))
                self.store.save_job(job)
            with patch.object(queue, "managed_probe", side_effect=lambda s, c: snapshot(c)):
                queue.sample(self.store)
            self.assertIn(self.store.job(name)["status"], {"running", "attention"})
            with self.assertRaises(ValueError):
                queue.reserve(self.store, name)

    def test_tampered_attempt_blocks_readmission_and_closeout(self):
        self.add(taskId="TF-0001")
        self.refuse()
        job = self.store.job("one")
        record = job["attemptReceipts"][0]
        Path(record["path"]).write_text("{}", encoding="utf-8")
        self.clear_backoff()
        with patch.object(queue, "managed_probe", side_effect=lambda s, c: snapshot(c)), patch.object(queue, "alive", return_value=False):
            refused = queue.reserve(self.store, "one")
        self.assertFalse(refused["reserved"])
        self.assertIn("attempt_receipt_mismatch", [row["code"] for row in refused["waiting"][0]["reasons"]])
        job = self.store.job("one")
        path = self.store.path / "runs/one/receipt.json"
        receipt = {"jobId": "one", "commandDigest": job["commandDigest"], "actor": job["owner"],
                   "driven_by": "agent", "status": "completed", "commandStarted": True,
                   "exitCode": 0, "sourceUnchanged": True, "treeExited": True, "endedAt": time.time()}
        queue.atomic_json(path, receipt)
        with self.store.transaction():
            job.update(status="completed", exitCode=0, receiptPath=str(path), receiptSha256=queue.digest(path))
            self.store.save_job(job)
        self.assertEqual(workflow.execution_fact(job)["status"], "unverified")
        with patch.object(workflow, "route_for", return_value={"state": str(self.store.path)}):
            with self.assertRaisesRegex(ValueError, "未结算或未验证"):
                workflow.guard_close(self.root, "TF-0001")

    def test_missing_refusal_record_blocks_readmission_and_closeout(self):
        self.add(taskId="TF-0001")
        self.refuse()
        self.clear_backoff()
        with patch.object(queue, "alive", return_value=False):
            self.refuse()

        job = self.store.job("one")
        self.assertEqual(job["prelaunchAttempts"], 2)
        self.assertEqual(len(job["attemptReceipts"]), 2)
        job["attemptReceipts"].pop()
        with self.store.transaction():
            self.store.save_job(job)

        with patch.object(queue, "managed_probe", side_effect=lambda s, c: snapshot(c)), \
             patch.object(queue, "alive", return_value=False):
            refused = queue.reserve(self.store, "one")
        self.assertFalse(refused["reserved"])
        self.assertIn("attempt_receipt_mismatch", [row["code"] for row in refused["waiting"][0]["reasons"]])

        job = self.store.job("one")
        path = self.store.path / "runs/one/receipt.json"
        ended_at = time.time()
        receipt = {"jobId": job["id"], "commandDigest": job["commandDigest"], "actor": job["owner"],
                   "driven_by": "agent", "status": "completed", "commandStarted": True,
                   "exitCode": 0, "sourceUnchanged": True, "treeExited": True, "endedAt": ended_at}
        queue.atomic_json(path, receipt)
        job.update(status="completed", endedAt=ended_at, exitCode=0,
                   receiptPath=str(path), receiptSha256=queue.digest(path))
        with self.store.transaction():
            self.store.save_job(job)

        fact = workflow.execution_fact(job)
        self.assertEqual(fact["status"], "unverified")
        self.assertFalse(fact["attemptsVerified"])
        self.assertFalse(fact["receiptVerified"])
        with patch.object(workflow, "route_for", return_value={"state": str(self.store.path)}):
            with self.assertRaisesRegex(ValueError, "未结算或未验证"):
                workflow.guard_close(self.root, "TF-0001")

    def test_backoff_observations_do_not_repeat_change_events(self):
        self.add()
        self.refuse()
        with patch.object(queue, "managed_probe", side_effect=lambda s, c: snapshot(c)), patch.object(queue, "alive", return_value=False):
            queue.sample(self.store)
            queue.sample(self.store)
        events = [event for event in self.store.events(100) if event["kind"] == "admission_changed"]
        self.assertEqual(len(events), 1)

    def test_native_capacity_recovery_runs_payload_once_with_dual_receipts(self):
        import test_workflow as fixtures
        fixture_type = fixtures.WorkflowTests
        fixture_type.setUpClass()
        fixture = fixture_type("test_real_worker_runs_once_and_verifies_memory_receipt")
        fixture.setUp()
        monitor = None
        try:
            proof = fixture.root / "executions.jsonl"
            payload = ("import json,os; from pathlib import Path; "
                       + f"p=Path({str(proof)!r}); "
                       + "p.open('a',encoding='utf-8').write(json.dumps({'driven_by':'agent','pid':os.getpid()})+'\\n')")
            fixture.add("native", argv=[sys.executable, "-c", payload], maxSeconds=90)
            queue.configure(fixture.store, {"minFreeMiB": 1})
            reserved = queue.reserve(fixture.store, "native")
            self.assertTrue(reserved["reserved"])
            driver = fixture.root / "capacity-refusal.py"
            driver.write_text("import sys\nfrom pathlib import Path\n"
                + f"sys.path.insert(0,{str(Path(queue.__file__).parent)!r})\nimport resource_queue as queue\n"
                + "original=queue.managed_probe\n"
                + "def low(store,config):\n result=original(store,config)\n result['memory']['freeBytes']=0\n return result\n"
                + "queue.managed_probe=low\n"
                + f"store=queue.Store({str(fixture.store.path)!r})\n"
                + f"try:\n queue.worker(store,'native',{reserved['leaseToken']!r})\nfinally:\n store.close()\n", encoding="utf-8")
            result = subprocess.run([sys.executable, "-X", "utf8", "-B", str(driver)], capture_output=True, text=True, timeout=20)
            self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
            refused = fixture.store.job("native")
            self.assertEqual(refused["status"], "queued")
            first = refused["attemptReceipts"][0]
            first_bytes = Path(first["path"]).read_bytes()
            self.assertFalse(queue.alive(refused["prelaunchSupervisor"]))
            self.assertFalse(proof.exists())
            started = queue.start_monitor(fixture.store, dispatch=True, interval=1)
            self.assertTrue(started["started"], started)
            monitor = started["monitor"]
            deadline = time.monotonic() + 45
            while time.monotonic() < deadline:
                job = fixture.store.job("native")
                if job["status"] in queue.TERMINAL:
                    break
                time.sleep(0.1)
            self.assertEqual(job["status"], "completed", job)
            self.assertEqual(len(proof.read_text(encoding="utf-8").splitlines()), 1)
            self.assertEqual(Path(first["path"]).read_bytes(), first_bytes)
            self.assertEqual(len(job["attemptReceipts"]), 2)
            fact = workflow.execution_fact(job)
            self.assertTrue(fact["managedExecutionVerified"], fact)
            self.assertTrue(fact["attemptsVerified"], fact)
            receipt = queue.read_json(job["receiptPath"])
            self.assertTrue(receipt["commandStarted"] and receipt["treeExited"] and receipt["sourceUnchanged"])
            self.assertEqual(fixture.store.db.execute("SELECT COUNT(*) FROM events WHERE subject='native' AND kind='command_started'").fetchone()[0], 1)
            import sqlite3
            with sqlite3.connect(fixture.policy["resourceDb"]) as pool:
                pool.row_factory = sqlite3.Row
                rows = [dict(row) for row in pool.execute("SELECT * FROM runs")]
            self.assertEqual(len(rows), 1)
            row = rows[0]
            self.assertEqual(row["status"], "released")
            self.assertEqual(row["process_reclaimed"], 1)
            self.assertEqual(row["scratch_reclaimed"], 1)
            self.assertFalse(Path(row["scratch_path"]).exists())
            spec = importlib.util.spec_from_file_location("native_prelaunch_resources", fixture_type.skill / "scripts/task_forest_resources.py")
            resources = importlib.util.module_from_spec(spec)
            sys.modules[spec.name] = resources
            spec.loader.exec_module(resources)
            self.assertFalse(resources.same_process_alive(row["child_pid"], row["child_created"]))
            self.assertFalse(resources.same_process_alive(row["controller_pid"], row["controller_created"]))
            evidence = {"driven_by": "agent", "actor": "TF-1049/native-isolated-fixture", "fixtureRoot": str(fixture.root),
                        "injection": "physical availability is zero only in the prelaunch fixture process",
                        "job": job, "fact": fact, "resourceRun": row, "executionCount": 1,
                        "refusalSha256Unchanged": hashlib.sha256(first_bytes).hexdigest() == queue.digest(first["path"]),
                        "exactIdentitiesExited": True, "scratchAbsent": True, "nativeMonitor": monitor}
            with (ROOT / "native-readback.json").open("x", encoding="utf-8") as stream:
                json.dump(evidence, stream, ensure_ascii=False, indent=2)
            print(json.dumps({"nativeReadback": str(ROOT / "native-readback.json")}), flush=True)
        finally:
            if monitor:
                with fixture.store.transaction():
                    fixture.store.put("stopMonitor", monitor["generation"])
                deadline = time.monotonic() + 10
                while queue.alive(monitor) and time.monotonic() < deadline:
                    time.sleep(0.1)
                self.assertFalse(queue.alive(monitor))
            fixture.tearDown()

    def test_capacity_loss_after_reserve_preserves_original_request(self):
        original = self.add()
        self.refuse()
        job = self.store.job("one")
        self.assertEqual(job["status"], "queued")
        self.assertEqual(job["createdAt"], original["createdAt"])
        self.assertEqual(job["argv"], original["argv"])
        self.assertEqual(job["commandDigest"], original["commandDigest"])
        self.assertIsNone(job.get("startedAt"))
        self.assertIsNone(job.get("root"))

    def test_failed_dependency_settles_unstarted_request(self):
        self.add("parent")
        self.add("child", dependsOn=["parent"])
        with self.store.transaction():
            parent = self.store.job("parent")
            parent.update(status="failed", endedAt=time.time())
            self.store.save_job(parent)
        with patch.object(queue, "managed_probe", side_effect=lambda s, c: snapshot(c)):
            queue.sample(self.store)
        child = self.store.job("child")
        self.assertEqual(child["status"], "cancelled")
        self.assertEqual(child["waitReasons"][0]["code"], "dependency_failed")
        self.assertIsNone(child.get("startedAt"))
        self.assertEqual(self.store.job("parent")["status"], "failed")


if __name__ == "__main__":
    print(json.dumps({"driven_by": "agent", "fixtureRoot": str(ROOT)}), flush=True)
    unittest.main(verbosity=2)

"""Isolated acceptance checks for failed resource-run settlement."""

from contextlib import closing
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import shutil
import sqlite3
import sys
import tempfile
import time
import unittest
from unittest.mock import patch


HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

import failed_run_recovery as recovery
import resource_queue as queue
import task_forest_workflow as workflow


FILETIME_EPOCH = 11644473600
FILETIME_TICKS = 10_000_000


def filetime(seconds):
    return str(int((seconds + FILETIME_EPOCH) * FILETIME_TICKS))


def now_iso():
    return datetime.now(timezone.utc).isoformat()


class FailedRunRecoveryTests(unittest.TestCase):
    def setUp(self):
        temp_root = Path(tempfile.gettempdir())
        temp_root.mkdir(parents=True, exist_ok=True)
        self.temp = tempfile.TemporaryDirectory(prefix="failed-run-recovery-", dir=temp_root)
        self.root = Path(self.temp.name)
        self.worktree = self.root / "worktree"
        self.worktree.mkdir()
        self.state = self.root / "queue"
        self.store = queue.Store(self.state)
        self.resource_db = self.root / "resource-runs.sqlite3"
        self.scratch_root = self.root / "scratch"
        self.scratch_root.mkdir()
        self.run_id = "tf-run-1072"
        self.scratch = self.scratch_root / self.run_id
        self.scratch.mkdir()
        (self.scratch / recovery.MARKER_NAME).write_text(self.run_id, encoding="utf-8")
        (self.scratch / "payload.tmp").write_text("owned", encoding="utf-8")
        self.run_dir = self.state / "runs" / "job-1072"
        self.run_dir.mkdir(parents=True)
        self.resource_path = self.run_dir / "resource-receipt.json"
        self.original_path = self.run_dir / "receipt.json"
        self.settlement_path = self.run_dir / recovery.SETTLEMENT_NAME
        self.started = time.time() - 20
        self.ended = time.time() - 2
        self.root_identity = {"pid": 2_000_000_001, "createdAt": self.started + 1}
        self.supervisor = {"pid": 2_000_000_002, "createdAt": self.started}
        self.control = {"sessionId": "session-1072", "taskId": "TF-1072", "memoryMiB": 384,
                        "receiptPath": str(self.resource_path), "resourceDb": str(self.resource_db)}
        for name, body in (("stdout.log", "stdout failure\n"), ("stderr.log", "stderr detail\n")):
            (self.run_dir / name).write_text(body, encoding="utf-8")
        self.resource_data = {"run_id": self.run_id, "status": "cleanup_failed",
            "process_reclaimed": True, "scratch_reclaimed": False, "reclamation_verified": False,
            "requested_memory_mib": 384, "peak_job_memory_mib": 64, "exit_code": 7,
            "worktree": str(self.worktree), "task_id": "TF-1072", "session_id": "session-1072",
            "queue_job_id": "job-1072", "error": None}
        queue.atomic_json(self.resource_path, self.resource_data)
        self._create_resource_db()
        self.job = {"id": "job-1072", "owner": "worker-1072", "threadId": "session-1072",
            "taskId": "TF-1072", "cwd": str(self.worktree), "commandDigest": "a" * 64,
            "leaseToken": "lease-1072", "status": "attention", "attentionReason": "resource_reclamation_unverified",
            "startedAt": self.started, "endedAt": self.ended, "exitCode": 7,
            "root": dict(self.root_identity), "supervisor": dict(self.supervisor), "processes": [],
            "resourceControl": dict(self.control), "attemptReceipts": [], "createdAt": self.started,
            "updatedAt": self.ended}
        self.receipt = {"schemaVersion": 1, "jobId": self.job["id"], "actor": self.job["owner"],
            "driven_by": "agent", "leaseToken": self.job["leaseToken"],
            "commandDigest": self.job["commandDigest"], "commandStarted": True, "status": "attention",
            "startedAt": self.started, "endedAt": self.ended, "exitCode": 7, "treeExited": True,
            "root": dict(self.root_identity), "processes": [], "peaks": {}, "budgetExceeded": False,
            "sourceUnchanged": True, "bindingErrors": [], "error": None,
            "resourceReceiptSha256": queue.digest(self.resource_path),
            "resourceControl": {"verified": False, "noExecutionVerified": False, "runId": self.run_id,
                "exitCode": 7, "status": "cleanup_failed", "memoryMiB": 384,
                "path": str(self.resource_path)},
            "logs": {name: {"path": str(self.run_dir / name), "sha256": queue.digest(self.run_dir / name)}
                     for name in ("stdout.log", "stderr.log")}}
        queue.record_attempt(self.store, self.job, self.receipt, "execution")
        queue.atomic_json(self.original_path, self.receipt)
        self.job.update(receiptPath=str(self.original_path), receiptSha256=queue.digest(self.original_path))
        self.store.db.execute("INSERT INTO jobs VALUES (?,?,?,?)",
            (self.job["id"], self.job["status"], self.job["createdAt"], queue.json_text(self.job)))

    def tearDown(self):
        self.store.close()
        self.temp.cleanup()

    def _create_resource_db(self, *, status="cleanup_failed", session_id="session-1072", child_pid=2_000_000_003,
                            details=None, scratch_reclaimed=0, controller_pid=None):
        with closing(sqlite3.connect(self.resource_db)) as conn, conn:
            conn.execute("CREATE TABLE runs(run_id TEXT,session_id TEXT,task_id TEXT,worktree TEXT,requested_memory_mib INTEGER,"
                         "controller_pid INTEGER,controller_created TEXT,job_name TEXT,child_pid INTEGER,child_created TEXT,"
                         "scratch_path TEXT,scratch_root TEXT,status TEXT,process_reclaimed INTEGER,scratch_reclaimed INTEGER,"
                         "peak_job_memory_mib INTEGER,started_at TEXT,heartbeat_at TEXT,ended_at TEXT,details_json TEXT)")
            conn.execute("CREATE TABLE events(id INTEGER PRIMARY KEY,run_id TEXT,event TEXT,at TEXT,details_json TEXT)")
            details = details or {"process_reclaimed": True, "scratch_reclaimed": False,
                                  "verified": False, "exit_code": 7}
            conn.execute("INSERT INTO runs VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", (
                self.run_id, session_id, "TF-1072", str(self.worktree), 384,
                controller_pid or self.root_identity["pid"], filetime(self.root_identity["createdAt"]),
                "TaskForest-1072", child_pid, filetime(self.started - 1), str(self.scratch), str(self.scratch_root),
                status, 1, scratch_reclaimed, 64, now_iso(), now_iso(), now_iso(), json.dumps(details)))

    def settle(self, tree=None, job=None):
        with self.store.transaction():
            return recovery.settle_failed_run(self.store, job or self.job, [] if tree is None else tree)

    def persisted_job(self):
        return self.store.job(self.job["id"])

    def split_failure(self, *, runner=3, command=1, recovered=True, embedded=False, lock_wait=0, bindings=None):
        # The runner published cleanup_failed before the later recovery.
        self.resource_data["exit_code"] = command
        self.receipt["resourceControl"].update(exitCode=command, reason="resource_receipt_mismatch",
                                                peakMiB=64)
        self.job["startedAt"] = self.receipt["startedAt"] = self.root_identity["createdAt"]
        processes = [{"pid": 2_000_000_003, "createdAt": self.started + 2 + lock_wait, "name": "Python.EXE"},
                     dict(self.root_identity, name="python.exe"),
                     {"pid": 2_000_000_004, "createdAt": self.started + 3 + lock_wait, "name": "git.exe"}]
        self.receipt.update(exitCode=runner, processes=processes)
        policy = dict(resourceScript=str(self.root / "task_forest_resources.py"),
                      resourceDb=str(self.resource_db), scratchRoot=str(self.scratch_root))
        self.store.put("workflow", policy)
        argv = ["python", "example.py"]
        if embedded:
            argv = [sys.executable, policy["resourceScript"], "run", "--session-id", self.job["threadId"],
                    "--worktree", str(self.worktree), "--task-id", self.job["taskId"], "--memory-mib", "384",
                    "--min-free-disk-mib", "256", "--", *argv]
        self.job.update(exitCode=runner, processes=processes, managed=True, liveProcesses=[],
                        createdAt=self.started - 2, reservedAt=self.started - 1,
                        argv=argv, resources={"memoryMiB": 512 if embedded else 384}, bindings=bindings or [])
        self.job["resourceControl"] = queue.workflow_control.controls(self.job, policy, self.run_dir)
        self.receipt["commandDigest"] = self.job["commandDigest"] = queue.completion.command_digest(self.job)
        details = dict(process_reclaimed=True, scratch_reclaimed=recovered, verified=recovered,
                       exit_code=command, peak_job_memory_mib=64, error=None)
        with closing(sqlite3.connect(self.resource_db)) as conn, conn:
            conn.execute("UPDATE runs SET status=?, scratch_reclaimed=?, details_json=?, child_created=?, job_name=?",
                         ("reconciled" if recovered else "cleanup_failed", int(recovered),
                          json.dumps(details), filetime(processes[0]["createdAt"]),
                          "Local\\TaskForestResource-" + self.run_id))
            initial = dict(details, verified=False, scratch_reclaimed=False)
            history = [("resource_reserved", dict(session_id=self.job["threadId"], task_id=self.job["taskId"],
                                                   requested_memory_mib=384)), ("reclamation_failed", initial)]
            if recovered:
                history += [("orphan_reconciled", initial), ("orphan_reconciled", details)]
            times = [datetime.fromtimestamp(t, timezone.utc).isoformat(timespec="seconds")
                     for t in (self.started + 1, self.ended - 1, self.ended + 1, self.ended + 2)]
            conn.execute("UPDATE runs SET started_at=?, heartbeat_at=?, ended_at=?",
                         (times[0], times[1], times[len(history) - 1]))
            times[0] = datetime.fromtimestamp(self.started + 1 + lock_wait, timezone.utc).isoformat(timespec="seconds")
            conn.executemany("INSERT INTO events(run_id,event,at,details_json) VALUES(?,?,?,?)",
                             [(self.run_id, name, at, json.dumps(body)) for (name, body), at in zip(history, times)])
        if recovered:
            shutil.rmtree(self.scratch)
        self.write_execution()
        self.store.event("enqueued", self.job["id"], owner=self.job["owner"], commandDigest=self.job["commandDigest"])
        self.store.event("reserved", self.job["id"], owner=self.job["owner"], resources=self.job["resources"], bypassed=[])
        self.store.event("command_started", self.job["id"], root=self.job["root"], commandDigest=self.job["commandDigest"])
        self.store.event("command_finished", self.job["id"], status="attention", exitCode=runner,
                         receiptSha256=self.job["receiptSha256"])
        self.store.db.executemany("UPDATE events SET at=? WHERE kind=?",
                                  [(self.job["createdAt"], "enqueued"), (self.job["reservedAt"], "reserved"),
                                   (self.job["startedAt"], "command_started"), (self.ended + 0.01, "command_finished")])

    def released_failure_without_queue_receipt(self):
        self.split_failure(runner=1, command=1)
        self.resource_data.update(status="released", process_reclaimed=True, scratch_reclaimed=True,
                                  reclamation_verified=True, error=None)
        self.receipt["resourceControl"].update(status="released", verified=True, noExecutionVerified=False)
        release_details = {"process_reclaimed": True, "scratch_reclaimed": True, "verified": True,
                           "peak_job_memory_mib": 64, "exit_code": 1, "error": None}
        reserved = {"requested_memory_mib": 384, "session_id": self.job["threadId"],
                    "task_id": self.job["taskId"]}
        reserved_at = datetime.fromtimestamp(self.started + 1, timezone.utc).isoformat(timespec="seconds")
        ended_at = datetime.fromtimestamp(self.ended + 2, timezone.utc).isoformat(timespec="seconds")
        with closing(sqlite3.connect(self.resource_db)) as conn, conn:
            conn.execute("UPDATE runs SET status='released',process_reclaimed=1,scratch_reclaimed=1,"
                         "peak_job_memory_mib=64,started_at=?,heartbeat_at=?,ended_at=?,details_json=?",
                         (reserved_at, ended_at, ended_at, json.dumps(release_details)))
            conn.execute("DELETE FROM events WHERE run_id=?", (self.run_id,))
            conn.executemany("INSERT INTO events(run_id,event,at,details_json) VALUES(?,?,?,?)", [
                (self.run_id, "resource_reserved", reserved_at, json.dumps(reserved)),
                (self.run_id, "resource_released", ended_at, json.dumps(release_details)),
            ])
        if self.scratch.exists():
            shutil.rmtree(self.scratch)
        self.write_execution()

    def write_execution(self):
        queue.atomic_json(self.resource_path, self.resource_data)
        self.receipt.update(resourceReceiptSha256=queue.digest(self.resource_path))
        Path(self.job["attemptReceipts"].pop()["path"]).unlink()
        queue.record_attempt(self.store, self.job, self.receipt, "execution")
        queue.atomic_json(self.original_path, self.receipt)
        self.job.update(receiptSha256=queue.digest(self.original_path))
        self.store.save_job(self.job)

    def assert_unsettled(self):
        before = self.resource_row()
        self.assertFalse(self.settle())
        self.assertEqual(self.persisted_job()["status"], "attention")
        self.assertEqual(self.resource_row(), before)
        self.assertFalse(self.settlement_path.exists())

    def test_recovered_command_failure_preserves_both_exits_and_replays_once(self):
        self.split_failure()
        history = self.job["attemptReceipts"].copy()
        files = [self.original_path, self.resource_path, Path(history[0]["path"])]
        before = [p.read_bytes() for p in files]
        with patch.object(recovery, "_write_settlement", side_effect=OSError("interrupted")):
            self.assertFalse(self.settle())
        self.assertTrue(self.settle(), self.job.get("settlementError"))
        settled = self.persisted_job()
        self.assertTrue(self.settle(job=settled))
        self.assertEqual(settled["attemptReceipts"], history)
        self.assertEqual([p.read_bytes() for p in files], before)
        fact = workflow.execution_fact(settled)
        self.assertEqual((fact["status"], fact["exitCode"], fact["resourceControl"]["exitCode"]), ("failed", 3, 1))
        self.assertTrue(fact["managedExecutionVerified"], fact)
        proof = queue.read_json(self.settlement_path)["failedRunSettlement"]
        self.assertEqual((proof["exitCode"], proof["runnerExitCode"], proof["commandExitCode"]), (3, 3, 1))
        self.assertEqual(json.loads(self.resource_row()[3])["exit_code"], 1)
        with closing(sqlite3.connect(self.resource_db)) as conn, conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM events WHERE event='failed_run_settled'").fetchone()[0], 1)
        self.assertEqual(sum(e["kind"] == "failed_run_settled" for e in self.store.events(10)), 1)

    def test_split_exit_checks_wrapped_command_and_launch_arguments(self):
        self.split_failure()
        control = self.job["resourceControl"]
        control["command"][-1] = control["launchArgv"][-1] = "other.py"
        self.assert_unsettled()
        control["command"][-1] = control["launchArgv"][-1] = "example.py"
        control["launchArgv"][control["launchArgv"].index("--memory-mib") + 1] = "512"
        self.assert_unsettled()

    def test_split_exit_accepts_embedded_runner_and_rechecks_launch_on_readback(self):
        self.split_failure(embedded=True)
        self.assertTrue(self.settle())
        settled = self.persisted_job()
        self.assertTrue(workflow.execution_fact(settled)["managedExecutionVerified"])
        control = settled["resourceControl"]
        control["command"][-1] = control["launchArgv"][-1] = "other.py"
        self.assertEqual(workflow.execution_fact(settled)["status"], "unverified")
        self.assertFalse(self.settle(job=settled))

    def test_split_exit_rejects_conflicting_recovery_history(self):
        self.split_failure()
        with closing(sqlite3.connect(self.resource_db)) as conn, conn:
            for index, change in ((1, {"session_id": "wrong"}), (2, {"exit_code": 0}),
                                  (3, {"exit_code": True}), (4, {"verified": False, "scratch_reclaimed": False})):
                with self.subTest(event=index):
                    raw = conn.execute("SELECT details_json FROM events WHERE id=?", (index,)).fetchone()[0]
                    conn.execute("UPDATE events SET details_json=? WHERE id=?",
                                 (json.dumps(dict(json.loads(raw), **change)), index))
                    conn.commit()
                    self.assert_unsettled()
                    conn.execute("UPDATE events SET details_json=? WHERE id=?", (raw, index))

    def test_split_exit_child_must_be_a_distinct_process_within_the_run(self):
        self.split_failure()
        with closing(sqlite3.connect(self.resource_db)) as conn, conn:
            conn.execute("UPDATE runs SET child_pid=controller_pid, child_created=controller_created")
            conn.commit()
            self.assert_unsettled()
            child = self.receipt["processes"][0]
            for moment in (self.started, self.ended + 1):
                with self.subTest(created=moment):
                    child["createdAt"] = moment
                    self.write_execution()
                    self.store.db.execute("UPDATE events SET data=json_set(data, '$.receiptSha256', ?) "
                                          "WHERE kind='command_finished'", (self.job["receiptSha256"],))
                    conn.execute("UPDATE runs SET child_pid=?,child_created=?", (child["pid"], filetime(moment)))
                    conn.commit()
                    self.assert_unsettled()

    def test_split_exit_rejects_descendant_as_child_before_settlement(self):
        self.split_failure()
        other = self.receipt["processes"][-1]
        with closing(sqlite3.connect(self.resource_db)) as conn, conn:
            conn.execute("UPDATE runs SET child_pid=?,child_created=?", (other["pid"], filetime(other["createdAt"])))
        self.assert_unsettled()

    def test_split_exit_rejects_supervisor_disguised_as_tree_member(self):
        self.split_failure()
        self.job["supervisor"] = dict(self.supervisor, pid=self.receipt["processes"][-1]["pid"])
        self.assert_unsettled()

    def test_supervisor_must_follow_reservation_on_settlement_and_readback(self):
        self.split_failure()
        for settled in (False, True):
            if settled:
                self.assertTrue(self.settle(), self.job.get("settlementError"))
            for field, value in (("createdAt", self.started), ("reservedAt", self.started - 3),
                                 ("reservedAt", None), ("reservedAt", self.started + 0.5),
                                 ("supervisor", dict(self.supervisor, createdAt=self.started - 3600)),
                                 ("supervisor", dict(self.supervisor, createdAt=self.started - 1.5))):
                with self.subTest(field=field, value=value, settled=settled):
                    original = self.job[field]
                    self.job[field] = value
                    if settled:
                        self.assertFalse(self.settle())
                        self.assertEqual(workflow.execution_fact(self.job)["status"], "unverified")
                    else:
                        self.assert_unsettled()
                    self.job[field] = original

    def test_supervisor_snapshot_conflicts_block_settlement_and_readback(self):
        self.split_failure()
        path = self.run_dir / "supervisor.log"
        final = queue.public_job(self.job)
        for change in (dict(exitCode=1), dict(receiptSha256="0" * 64), dict(attemptReceipts=[]),
                       dict(supervisor=dict(self.supervisor, pid=2_000_000_099))):
            with self.subTest(change=change):
                path.write_text(queue.json_text(dict(final, **change)) + "\n", encoding="utf-8")
                self.assert_unsettled()
        log = queue.json_text(final) + "\n"
        path.write_text(log, encoding="utf-8")
        self.assertTrue(self.settle(), self.job.get("settlementError"))
        proof = queue.read_json(self.settlement_path)["failedRunSettlement"]
        self.assertEqual(proof["supervisorLogSha256"], queue.digest(path))
        self.assertTrue(self.settle())
        for value in (log + log, log + " ", queue.json_text(dict(final, exitCode=1)), None):
            if value is None:
                path.unlink()
            else:
                path.write_text(value, encoding="utf-8")
            self.assertFalse(self.settle())
            self.assertEqual(workflow.execution_fact(self.job)["status"], "unverified")

    def test_supervisor_log_allows_verified_prelaunch_refusals_before_execution(self):
        self.split_failure()
        original = self.job["attemptReceipts"].pop()
        Path(original["path"]).unlink()
        refusal = dict(jobId=self.job["id"], actor=self.job["owner"], commandDigest=self.job["commandDigest"],
                       leaseToken="refused", commandStarted=False, status="failed", exitCode=None, treeExited=True,
                       endedAt=self.started - 1.5, driven_by="agent")
        queue.record_attempt(self.store, self.job, refusal, "prelaunch_refusal")
        self.job["prelaunchAttempts"] = 1
        # Insert the earlier reservation before the final one in sequence order.
        db = self.store.db
        db.execute("UPDATE events SET seq=0 WHERE kind='enqueued'")
        db.execute("INSERT INTO events(seq,at,kind,subject,data) SELECT 1,?,kind,subject,data "
                   "FROM events WHERE kind='reserved'", (self.started - 1.75,))
        previous = dict(queue.public_job(self.job), status="queued", root=None, startedAt=None, processes=[], exitCode=None,
                        attemptReceipts=self.job["attemptReceipts"].copy())
        queue.record_attempt(self.store, self.job, self.receipt, "execution")
        queue.atomic_json(self.original_path, self.receipt)
        self.job["receiptSha256"] = queue.digest(self.original_path)
        self.store.db.execute("UPDATE events SET data=json_set(data, '$.receiptSha256', ?) "
                              "WHERE kind='command_finished'", (self.job["receiptSha256"],))
        log = self.run_dir / "supervisor.log"
        first_attempt = self.job["attemptReceipts"][0]
        for started in (True, False):
            queue.atomic_json(Path(first_attempt["path"]), dict(refusal, commandStarted=started))
            first_attempt["sha256"] = queue.digest(first_attempt["path"])
            if started:
                self.assert_unsettled()
        for ran in (True, False):
            first = dict(previous, root=self.root_identity if ran else None)
            log.write_text(queue.json_text(first) + "\n" + queue.json_text(queue.public_job(self.job)) + "\n",
                           encoding="utf-8")
            if ran:
                self.assert_unsettled()
            else:
                db.execute("UPDATE events SET at=? WHERE seq=1", (self.started - 1.25,))
                self.assert_unsettled()
                db.execute("UPDATE events SET at=? WHERE seq=1", (self.started - 1.75,))
                self.assertTrue(self.settle(), self.job.get("settlementError"))
                self.assertTrue(workflow.execution_fact(self.job)["managedExecutionVerified"])

    def test_equal_exits_cannot_hide_original_runner_failure(self):
        self.split_failure()
        self.job["exitCode"] = self.receipt["exitCode"] = 1
        self.write_execution()
        self.assert_unsettled()

    def test_equal_exits_check_each_retained_event_on_settlement_and_readback(self):
        self.split_failure(runner=3, command=3)
        db = self.store.db
        changes = [("command_started", "commandDigest", "other"), ("command_finished", "exitCode", 1),
                   ("command_finished", "receiptSha256", "other")]
        for settled in (False, True):
            if settled:
                self.assertTrue(self.settle(), self.job.get("settlementError"))
                changes.append(("failed_run_settled", "exitCode", 1))
            for kind, field, bad in changes:
                with self.subTest(kind=kind, field=field, settled=settled):
                    raw = db.execute("SELECT data FROM events WHERE kind=?", (kind,)).fetchone()[0]
                    changed = json.dumps(dict(json.loads(raw), **{field: bad}))
                    db.execute("UPDATE events SET data=? WHERE kind=?", (changed, kind))
                    if settled:
                        self.assertFalse(self.settle())
                        self.assertEqual(workflow.execution_fact(self.job)["status"], "unverified")
                    else:
                        self.assert_unsettled()
                    db.execute("UPDATE events SET data=? WHERE kind=?", (raw, kind))

    def test_equal_exits_verify_retained_history_across_publication(self):
        self.split_failure(command=3)
        with closing(sqlite3.connect(self.resource_db)) as conn:
            for phase in ("initial", "retry", "published"):
                if phase == "retry":
                    with patch.object(recovery, "_write_settlement", side_effect=OSError("interrupted")):
                        self.assertFalse(self.settle())
                if phase == "published":
                    self.assertTrue(self.settle(), self.job.get("settlementError"))
                for name, field, bad in (("resource_reserved", "task_id", "TF-0002"),
                                         ("reclamation_failed", "exit_code", 0),
                                         ("orphan_reconciled", "verified", False),
                                         ("orphan_reconciled", "scratch_reclaimed", False)):
                    with self.subTest(phase=phase, name=name, field=field):
                        key, raw = conn.execute("SELECT id,details_json FROM events WHERE event=? "
                                                "ORDER BY id DESC LIMIT 1", (name,)).fetchone()
                        conn.execute("UPDATE events SET details_json=? WHERE id=?",
                                     (json.dumps(dict(json.loads(raw), **{field: bad})), key))
                        conn.commit()
                        try:
                            self.assertFalse(self.settle())
                            if phase == "published":
                                self.assertFalse(workflow.execution_fact(self.job)["managedExecutionVerified"])
                        finally:
                            conn.execute("UPDATE events SET details_json=? WHERE id=?", (raw, key))
                            conn.commit()

    def test_equal_exits_reject_descendant_in_place_of_command(self):
        self.split_failure(command=3)
        child = self.job["processes"][-1]
        with closing(sqlite3.connect(self.resource_db)) as conn, conn:
            conn.execute("UPDATE runs SET child_pid=?,child_created=?", (child["pid"], filetime(child["createdAt"])))
        self.assert_unsettled()

    def test_recovery_before_descendant_creation_is_rejected(self):
        self.split_failure()
        with closing(sqlite3.connect(self.resource_db)) as conn:
            original = conn.execute("SELECT heartbeat_at FROM runs").fetchone()[0]
            early = datetime.fromtimestamp(self.started + 2, timezone.utc).isoformat(timespec="seconds")
            for published in (False, True):
                if published:
                    self.assertTrue(self.settle())
                for stamp in (early, original):
                    conn.execute("UPDATE runs SET heartbeat_at=?", (stamp,))
                    conn.execute("UPDATE events SET at=? WHERE event='reclamation_failed'", (stamp,))
                    conn.commit()
                    if stamp == early:
                        self.assertFalse(self.settle())
                        if published:
                            self.assertFalse(workflow.execution_fact(self.job)["managedExecutionVerified"])

    def test_queue_attention_cannot_predate_finished(self):
        self.split_failure()
        self.store.event("attention", self.job["id"], reason="receipt_mismatch")
        self.store.db.execute("UPDATE events SET at=? WHERE kind='attention'", (self.ended,))
        self.assert_unsettled()

    def test_resource_settlement_cannot_predate_queue_finish(self):
        self.split_failure(command=3)
        with patch.object(recovery, "_write_settlement", side_effect=OSError("interrupted")):
            self.assertFalse(self.settle())
        with closing(sqlite3.connect(self.resource_db)) as conn, conn:
            stamp = datetime.fromtimestamp(self.ended, timezone.utc).isoformat()
            conn.execute("UPDATE runs SET ended_at=?", (stamp,))
            conn.execute("UPDATE events SET at=? WHERE event='failed_run_settled'", (stamp,))
        self.assert_unsettled()

    def test_controller_snapshot_rounding_in_both_directions(self):
        self.split_failure()
        for first, second in ((1797294558.3003604, 1797294558.3003597),
                              (1797294558.3003597, 1797294558.3003604)):
            with self.subTest(root=first):
                self.job["root"]["createdAt"] = first
                self.job["supervisor"]["createdAt"] = first - 1
                self.job.update(createdAt=first - 3, reservedAt=first - 2)
                self.job["processes"][1]["createdAt"] = second
                with closing(sqlite3.connect(self.resource_db)) as conn:
                    conn.row_factory = sqlite3.Row
                    row = dict(conn.execute("SELECT * FROM runs").fetchone(), controller_created=filetime(first))
                recovery._verify_command_child(self.job, self.receipt, row)

    def test_equal_exits_allow_missing_historical_events(self):
        self.split_failure(runner=3, command=3)
        self.store.db.execute("DELETE FROM events WHERE kind='command_started'")
        self.assertTrue(self.settle(), self.job.get("settlementError"))
        self.assertNotIn("runnerExitCode", queue.read_json(self.settlement_path)["failedRunSettlement"])
        self.store.db.execute("DELETE FROM events")
        with closing(sqlite3.connect(self.resource_db)) as conn, conn:
            conn.execute("DELETE FROM events")
            conn.execute("UPDATE runs SET details_json=json_remove(details_json, '$.failed_run_settlement')")
        self.assertTrue(self.settle())
        self.assertTrue(workflow.execution_fact(self.job)["managedExecutionVerified"])

    def test_equal_exits_preserve_conflicting_settlement_before_cleanup(self):
        with closing(sqlite3.connect(self.resource_db)) as conn, conn:
            conn.execute("UPDATE runs SET details_json=json_set(details_json, '$.failed_run_settlement', "
                         "json_object('queueJobId','other-job'))")
        self.assert_unsettled()
        self.assertTrue((self.scratch / "payload.tmp").is_file())

    def test_equal_exits_reject_conflicting_retained_resource_event(self):
        self.split_failure(command=3)
        with closing(sqlite3.connect(self.resource_db)) as conn, conn:
            conn.execute("INSERT INTO events(run_id,event,at,details_json) VALUES(?, 'failed_run_settled', ?, ?)",
                         (self.run_id, now_iso(), json.dumps({"queueJobId": "other-job"})))
        self.assert_unsettled()

    def test_equal_exits_verify_resource_settlement_on_retry_and_readback(self):
        self.split_failure(command=3)
        with patch.object(recovery, "_write_settlement", side_effect=OSError("interrupted")):
            self.assertFalse(self.settle())
        with closing(sqlite3.connect(self.resource_db)) as conn, conn:
            for settled in (False, True):
                if settled:
                    self.assertTrue(self.settle())
                    self.assertTrue(workflow.execution_fact(self.job)["managedExecutionVerified"])
                for table in ("runs", "events"):
                    where = " WHERE event='failed_run_settled'" if table == "events" else ""
                    original = conn.execute(f"SELECT details_json FROM {table}{where}").fetchone()[0]
                    for key in ("queueJobId", "runId", "originalReceiptSha256", "resourceReceiptSha256"):
                        with self.subTest(table=table, key=key, settled=settled):
                            changed = json.loads(original)
                            evidence = changed["failed_run_settlement"] if table == "runs" else changed
                            evidence[key] = "conflict"
                            conn.execute(f"UPDATE {table} SET details_json=?{where}", (json.dumps(changed),))
                            conn.commit()
                            if settled:
                                self.assertFalse(self.settle())
                                self.assertEqual(workflow.execution_fact(self.job)["status"], "unverified")
                            else:
                                self.assert_unsettled()
                            conn.execute(f"UPDATE {table} SET details_json=?{where}", (original,))
                            conn.commit()

    def test_equal_exits_check_event_time_boundaries(self):
        self.check_event_times(command=3)

    def test_split_exit_rejects_unknown_command_image(self):
        self.split_failure()
        for name in ("", None):
            with self.subTest(name=name):
                self.receipt["processes"][-1]["name"] = name
                self.write_execution()
                self.store.db.execute("UPDATE events SET data=json_set(data, '$.receiptSha256', ?) "
                                      "WHERE kind='command_finished'", (self.job["receiptSha256"],))
                self.assert_unsettled()

    def test_split_exit_accepts_other_process_with_same_command_image(self):
        self.split_failure()
        duplicate_image = {"pid": 2_000_000_005,
                           "createdAt": self.root_identity["createdAt"] + 3,
                           "name": "Python.exe"}
        self.job["processes"].append(duplicate_image)
        self.receipt["processes"].append(duplicate_image)
        self.job["processes"].append(dict(self.receipt["processes"][0]))
        self.receipt["processes"].append(dict(self.receipt["processes"][0]))
        self.write_execution()
        self.store.db.execute("UPDATE events SET data=json_set(data, '$.receiptSha256', ?) "
                              "WHERE kind='command_finished'", (self.job["receiptSha256"],))
        self.assertTrue(self.settle(), self.job.get("settlementError"))

    def test_split_exit_accepts_same_child_with_submillisecond_observation_jitter(self):
        self.split_failure()
        child = self.receipt["processes"][0]
        duplicate = dict(child, createdAt=child["createdAt"] + 0.0005)
        self.job["processes"].append(duplicate)
        self.receipt["processes"].append(duplicate)
        self.write_execution()
        self.store.db.execute("UPDATE events SET data=json_set(data, '$.receiptSha256', ?) "
                              "WHERE kind='command_finished'", (self.job["receiptSha256"],))
        self.assertTrue(self.settle(), self.job.get("settlementError"))

    def test_split_exit_rejects_conflicting_image_with_submillisecond_observation_jitter(self):
        self.split_failure()
        child = self.receipt["processes"][0]
        duplicate = dict(child, createdAt=child["createdAt"] + 0.0005, name="other.exe")
        self.job["processes"].append(duplicate)
        self.receipt["processes"].append(duplicate)
        self.write_execution()
        self.store.db.execute("UPDATE events SET data=json_set(data, '$.receiptSha256', ?) "
                              "WHERE kind='command_finished'", (self.job["receiptSha256"],))
        self.assert_unsettled()

    def test_split_exit_rejects_recycled_child_pid(self):
        self.split_failure()
        child = self.receipt["processes"][0]
        with closing(sqlite3.connect(self.resource_db)) as conn, conn:
            conn.execute("UPDATE runs SET child_created=?", (filetime(child["createdAt"] + 2),))
        self.assert_unsettled()

    def test_split_exit_rejects_conflicting_image_for_same_process_identity(self):
        self.split_failure()
        duplicate = dict(self.receipt["processes"][0])
        duplicate["name"] = "not-python.exe"
        self.job["processes"].append(duplicate)
        self.receipt["processes"].append(duplicate)
        self.write_execution()
        self.store.db.execute("UPDATE events SET data=json_set(data, '$.receiptSha256', ?) "
                              "WHERE kind='command_finished'", (self.job["receiptSha256"],))
        self.assert_unsettled()

    def test_split_exit_binds_child_even_when_another_recorded_process_matches(self):
        self.split_failure()
        self.assertTrue(self.settle())
        settled = self.persisted_job()
        other = self.receipt["processes"][-1]
        with closing(sqlite3.connect(self.resource_db)) as conn, conn:
            conn.execute("UPDATE runs SET child_pid=?,child_created=?", (other["pid"], filetime(other["createdAt"])))
        self.assertFalse(self.settle(job=settled))
        self.assertEqual(workflow.execution_fact(settled)["status"], "unverified")

    def test_split_exit_rejects_selective_history_loss_in_a_full_window(self):
        self.split_failure()
        with closing(sqlite3.connect(self.resource_db)) as conn, conn:
            earlier = datetime.fromtimestamp(self.started - 60, timezone.utc).isoformat()
            conn.execute("INSERT INTO events VALUES(0, 'earlier', 'resource_reserved', ?, '{}')", (earlier,))
            conn.execute("DELETE FROM events WHERE id IN (1,2)")
            self.rotate_resource_events(conn, 497)
        self.assert_unsettled()

    def test_split_exit_detects_missing_middle_event_before_settlement(self):
        self.split_failure()
        with closing(sqlite3.connect(self.resource_db)) as conn, conn:
            conn.execute("DELETE FROM events WHERE id=3")
        self.assert_unsettled()

    def test_split_exit_allows_interleaved_run_and_detects_gap_on_readback(self):
        self.split_failure()
        with closing(sqlite3.connect(self.resource_db)) as conn, conn:
            conn.execute("UPDATE events SET id=5 WHERE id=4")
            conn.execute("INSERT INTO events SELECT 4, 'another', 'resource_reserved', at, '{}' FROM events WHERE id=3")
            conn.commit()
            self.assertTrue(self.settle(), self.job.get("settlementError"))
            settled = self.persisted_job()
            self.assertTrue(workflow.execution_fact(settled)["managedExecutionVerified"])
            conn.execute("DELETE FROM events WHERE id=3")
        self.assertFalse(self.settle(job=settled))
        self.assertEqual(workflow.execution_fact(settled)["status"], "unverified")

    def test_split_exit_rejects_future_recovery_before_resource_commit(self):
        self.split_failure()
        later = (datetime.now(timezone.utc) + timedelta(minutes=5)).isoformat(timespec="seconds")
        with closing(sqlite3.connect(self.resource_db)) as conn, conn:
            conn.execute("UPDATE runs SET ended_at=?", (later,))
            conn.execute("UPDATE events SET at=? WHERE id=4", (later,))
        self.assert_unsettled()

    def test_split_exit_rolls_back_if_receipt_would_predate_resource_event(self):
        self.split_failure()
        now = datetime.now(timezone.utc)
        record = recovery._resource_event

        def record_then_roll_back(*args):
            record(*args)
            clock.now.side_effect = [now - timedelta(seconds=2), now]

        with patch.object(recovery, "datetime", wraps=datetime) as clock, patch.object(
                recovery, "_resource_event", side_effect=record_then_roll_back):
            clock.now.return_value = now
            self.assert_unsettled()
        self.assertEqual(self.job["settlementError"], "resource_settlement_time_conflict")
        with closing(sqlite3.connect(self.resource_db)) as conn:
            self.assertEqual(conn.execute("SELECT count(*) FROM events").fetchone()[0], 4)
        self.assertTrue(self.settle())
        self.assertTrue(workflow.execution_fact(self.persisted_job())["managedExecutionVerified"])

    def test_split_exit_rechecks_recovery_times_on_settlement_and_readback(self):
        self.split_failure()
        with closing(sqlite3.connect(self.resource_db)) as conn, conn:
            times = dict(conn.execute("SELECT id,at FROM events"))
            for settled in (False, True):
                if settled:
                    self.assertTrue(self.settle(), self.job.get("settlementError"))
                    job = self.persisted_job()
                    self.assertTrue(workflow.execution_fact(job)["managedExecutionVerified"])
                for index, bad in ((1, times[3]), (2, times[1]), (3, "invalid"), (4, times[3])):
                    with self.subTest(index=index, settled=settled):
                        conn.execute("UPDATE events SET at=? WHERE id=?", (bad, index))
                        conn.commit()
                        if settled:
                            self.assertFalse(self.settle(job=job))
                            self.assertEqual(workflow.execution_fact(job)["status"], "unverified")
                        else:
                            self.assert_unsettled()
                        conn.execute("UPDATE events SET at=? WHERE id=?", (times[index], index))
                        conn.commit()

    def test_split_exit_rejects_missing_history_before_rotation_on_readback(self):
        self.split_failure()
        self.assertTrue(self.settle())
        settled = self.persisted_job()
        with closing(sqlite3.connect(self.resource_db)) as conn, conn:
            conn.execute("DELETE FROM events WHERE id<=4")
        self.assertFalse(self.settle(job=settled))
        self.assertEqual(workflow.execution_fact(settled)["status"], "unverified")

    def test_split_exit_checks_original_digest_against_queue_after_files_are_refreshed(self):
        self.split_failure()
        log = self.run_dir / "stdout.log"
        log.write_bytes(b"changed")
        self.receipt["logs"][log.name]["sha256"] = queue.digest(log)
        self.write_execution()
        self.assert_unsettled()

    def test_split_exit_uses_frozen_execution_bindings_after_worktree_edit(self):
        source = self.worktree / "example.py"
        source.write_text("# executed", encoding="utf-8")
        frozen = {"path": str(source), "sha256": queue.digest(source)}
        self.split_failure(bindings=[frozen])
        source.write_text("# subsequent edit", encoding="utf-8")
        self.assertEqual(queue.frozen_errors(self.job["bindings"])[0]["code"], "binding_changed")
        changed = dict(frozen, sha256=queue.digest(source))
        self.job["bindings"] = [changed]
        self.assert_unsettled()
        self.job["bindings"] = [frozen]
        self.assertTrue(self.settle(), self.job.get("settlementError"))
        job = self.persisted_job()
        self.assertEqual(job["bindings"], [frozen])
        self.assertTrue(workflow.execution_fact(job)["managedExecutionVerified"])
        job["bindings"] = [changed]
        self.assertFalse(self.settle(job=job))
        self.assertEqual(workflow.execution_fact(job)["status"], "unverified")
        self.assertEqual(source.read_text(encoding="utf-8"), "# subsequent edit")

    def test_split_exit_requires_execution_time_binding_checks(self):
        self.split_failure()
        for field, bad in (("sourceUnchanged", False), ("bindingErrors", ["binding_changed"]), ("bindingErrors", None)):
            with self.subTest(field=field, value=bad):
                value = self.receipt[field]
                self.receipt[field] = bad
                self.write_execution()
                self.store.db.execute("UPDATE events SET data=json_set(data, '$.receiptSha256', ?) "
                                      "WHERE kind='command_finished'", (self.job["receiptSha256"],))
                self.assert_unsettled()
                self.receipt[field] = value

    def test_split_exit_allows_waiting_for_reservation_before_command_creation(self):
        self.split_failure(lock_wait=6)
        self.assertTrue(self.settle(), self.job.get("settlementError"))
        self.assertTrue(workflow.execution_fact(self.persisted_job())["managedExecutionVerified"])

    def test_split_exit_reservation_must_precede_child_on_settlement_and_readback(self):
        self.split_failure()
        created = datetime.fromtimestamp(self.receipt["processes"][0]["createdAt"], timezone.utc)
        same_second = created.isoformat(timespec="seconds")
        late = (created + timedelta(seconds=1)).isoformat(timespec="seconds")
        with closing(sqlite3.connect(self.resource_db)) as conn, conn:
            conn.execute("UPDATE runs SET started_at=?", (same_second,))
            conn.execute("UPDATE events SET at=? WHERE event='resource_reserved'", (late,))
            conn.commit()
            self.assert_unsettled()
            conn.execute("UPDATE events SET at=? WHERE event='resource_reserved'", (same_second,))
            conn.commit()
            self.assertTrue(self.settle(), self.job.get("settlementError"))
            settled = self.persisted_job()
            self.assertTrue(workflow.execution_fact(settled)["managedExecutionVerified"])
            conn.execute("UPDATE events SET at=? WHERE event='resource_reserved'", (late,))
        self.assertFalse(self.settle(job=settled))
        self.assertEqual(workflow.execution_fact(settled)["status"], "unverified")

    def test_split_exit_checks_queue_event_times_on_settlement_and_readback(self):
        self.check_event_times(command=1)

    def check_event_times(self, command):
        self.split_failure(command=command)
        db = self.store.db
        changes = [("enqueued", self.started - 3), ("enqueued", self.started),
                   ("reserved", self.started - 1.5), ("reserved", self.started + 0.2),
                   ("command_started", self.started), ("command_started", self.started + 3),
                   ("command_finished", self.started - 1), ("command_finished", self.ended - 0.1),
                   ("command_finished", time.time() + 600), ("command_finished", "invalid")]
        for settled in (False, True):
            if settled:
                self.assertTrue(self.settle(), self.job.get("settlementError"))
                job = self.persisted_job()
                proof = queue.read_json(self.settlement_path)["failedRunSettlement"]
                last = proof.get("resourceEventAt", proof["settledAt"])
                changes.extend([("command_finished", recovery._timestamp_seconds(last) + 1),
                                ("failed_run_settled", self.ended + 0.1), ("failed_run_settled", time.time() + 600)])
            for kind, bad in changes:
                with self.subTest(kind=kind, at=bad, settled=settled):
                    at = db.execute("SELECT at FROM events WHERE kind=?", (kind,)).fetchone()[0]
                    db.execute("UPDATE events SET at=? WHERE kind=?", (bad, kind))
                    if settled:
                        self.assertFalse(self.settle(job=job))
                        self.assertEqual(workflow.execution_fact(job)["status"], "unverified")
                    else:
                        self.assert_unsettled()
                    db.execute("UPDATE events SET at=? WHERE kind=?", (at, kind))

    def test_split_exit_retries_if_queue_clock_rolls_back_at_publication(self):
        self.split_failure()
        with patch.object(time, "time", return_value=self.ended):
            self.assertFalse(self.settle())
        self.assertEqual(self.persisted_job()["status"], "attention")
        self.assertNotIn("failed_run_settled", [e["kind"] for e in self.store.events()])
        proof = self.settlement_path.read_bytes()
        self.assertTrue(self.settle(job=self.persisted_job()))
        self.assertEqual(self.settlement_path.read_bytes(), proof)
        self.assertTrue(workflow.execution_fact(self.persisted_job())["managedExecutionVerified"])
        with closing(sqlite3.connect(self.resource_db)) as conn:
            self.assertEqual(conn.execute("SELECT count(*) FROM events WHERE event='failed_run_settled'").fetchone()[0], 1)

    def test_split_exit_rechecks_queue_events_on_settlement_and_readback(self):
        self.split_failure()
        db = self.store.db
        for settled in (False, True):
            if settled:
                self.assertTrue(self.settle())
            rows = db.execute("SELECT seq,kind,data FROM events WHERE kind IN "
                              "('enqueued','reserved','command_started','command_finished','failed_run_settled')").fetchall()
            for seq, kind, raw in rows:
                with self.subTest(kind=kind, settled=settled):
                    db.execute("UPDATE events SET data='{}' WHERE seq=?", (seq,))
                    if settled:
                        job = self.persisted_job()
                        self.assertFalse(self.settle(job=job))
                        self.assertEqual(workflow.execution_fact(job)["status"], "unverified")
                    else:
                        self.assert_unsettled()
                    db.execute("UPDATE events SET data=? WHERE seq=?", (raw, seq))

    def test_split_exit_checks_resource_event_id_and_time_after_interruption(self):
        self.split_failure()
        with patch.object(recovery, "_write_settlement", side_effect=OSError("interrupted")):
            self.assertFalse(self.settle())
        with closing(sqlite3.connect(self.resource_db)) as conn, conn:
            event_id, at = conn.execute("SELECT id,at FROM events WHERE event='failed_run_settled'").fetchone()
            for changed_id, changed_at in ((event_id + 1, at), (event_id, "2020-01-01T00:00:00Z")):
                with self.subTest(event_id=changed_id, at=changed_at):
                    conn.execute("UPDATE events SET id=?,at=? WHERE event='failed_run_settled'",
                                 (changed_id, changed_at))
                    conn.commit()
                    self.assert_unsettled()
            conn.execute("UPDATE events SET id=?,at=? WHERE event='failed_run_settled'", (event_id, at))
        self.assertTrue(self.settle())
        proof = queue.read_json(self.settlement_path)["failedRunSettlement"]
        self.assertEqual((proof["resourceEventId"], proof["resourceEventAt"]), (event_id, at))

    def test_split_exit_rechecks_retained_events_and_allows_rotation(self):
        self.split_failure()
        with closing(sqlite3.connect(self.resource_db)) as conn, conn:
            self.rotate_resource_events(conn, 498)
            conn.commit()
            self.assertTrue(self.settle())
            settled = self.persisted_job()
            for event in ("orphan_reconciled", "failed_run_settled"):
                with self.subTest(event=event):
                    index, raw = conn.execute("SELECT id, details_json FROM events WHERE event=? ORDER BY id DESC",
                                              (event,)).fetchone()
                    conn.execute("UPDATE events SET details_json='{}' WHERE id=?", (index,))
                    conn.commit()
                    self.assertEqual(workflow.execution_fact(settled)["status"], "unverified")
                    self.assertFalse(self.settle(job=settled))
                    conn.execute("UPDATE events SET details_json=? WHERE id=?", (raw, index))
            self.rotate_resource_events(conn)
        self.assertTrue(self.settle(job=settled))
        self.assertTrue(workflow.execution_fact(settled)["managedExecutionVerified"])

    def rotate_resource_events(self, conn, count=500):
        conn.executemany("INSERT INTO events(run_id,event,at,details_json) VALUES('later','resource_reserved',?,'{}')",
                         [(now_iso(),)] * count)
        conn.execute("DELETE FROM events WHERE id NOT IN (SELECT id FROM events ORDER BY id DESC LIMIT 500)")
        for _ in range(500):
            self.store.event("command_finished", "later", status="completed")

    def test_split_exit_rotation_requires_independent_queue_history(self):
        self.split_failure()
        with closing(sqlite3.connect(self.resource_db)) as conn, conn:
            self.rotate_resource_events(conn)
        self.store.db.execute("DELETE FROM events WHERE subject='later'")
        self.assertFalse(self.settle())
        self.assertEqual(self.job["settlementError"], "resource_recovery_history_missing")

    def test_split_exit_interrupted_retry_after_event_rotation_does_not_recreate_history(self):
        self.split_failure()
        with patch.object(recovery, "_write_settlement", side_effect=OSError("interrupted")):
            self.assertFalse(self.settle())
        with closing(sqlite3.connect(self.resource_db)) as conn, conn:
            self.rotate_resource_events(conn)
            conn.commit()
            later = datetime.now(timezone.utc) + timedelta(minutes=5)
            with patch.object(recovery, "datetime", wraps=datetime) as clock, patch.object(time, "time", return_value=later.timestamp()):
                clock.now.return_value = later
                self.assertTrue(self.settle())
                self.assertTrue(workflow.execution_fact(self.persisted_job())["managedExecutionVerified"])
            self.assertIsNone(conn.execute("SELECT id FROM events WHERE run_id=?", (self.run_id,)).fetchone())
        self.assertEqual(workflow.execution_fact(self.persisted_job())["status"], "unverified")

    def test_split_exit_requires_nonzero_integer_command_and_cleanup_runner_code(self):
        self.split_failure()
        for runner, command in ((2, 1), (0, 1), (3.0, 1), (3, 0), (3, True), (3, None), (3, 1.0), (3, "1")):
            with self.subTest(runner=runner, command=command):
                self.job["exitCode"] = self.receipt["exitCode"] = runner
                self.resource_data["exit_code"] = self.receipt["resourceControl"]["exitCode"] = command
                self.write_execution()
                self.assert_unsettled()

    def check_frozen_scratch(self, command):
        self.split_failure(command=command)
        alternate = self.root / "alternate"
        alternate.mkdir()

        def point_at(base):
            with closing(sqlite3.connect(self.resource_db)) as conn, conn:
                conn.execute("UPDATE runs SET scratch_root=?, scratch_path=?",
                             (str(base), str(base / self.run_id)))

        point_at(alternate)
        self.assert_unsettled()
        point_at(self.scratch_root)
        with patch.object(recovery, "_write_settlement", side_effect=OSError("interrupted")):
            self.assertFalse(self.settle())
        point_at(alternate)
        self.assert_unsettled()
        point_at(self.scratch_root)
        self.assertTrue(self.settle(), self.job.get("settlementError"))
        self.assertTrue(workflow.execution_fact(self.job)["managedExecutionVerified"])
        point_at(alternate)
        self.scratch.mkdir()
        self.assertEqual(workflow.execution_fact(self.job)["status"], "unverified")
        self.assertFalse(self.settle())
        self.assertTrue(self.scratch.is_dir())

    def test_split_exit_binds_scratch_before_and_after_interrupted_settlement(self):
        self.check_frozen_scratch(1)

    def test_equal_exits_bind_scratch_before_and_after_interrupted_settlement(self):
        self.check_frozen_scratch(3)

    def test_split_exit_requires_completed_recovery_even_with_owned_scratch(self):
        self.split_failure(recovered=False)
        self.assert_unsettled()
        self.assertTrue((self.scratch / "payload.tmp").is_file())

    def test_split_exit_rejects_resurrected_scratch_and_live_processes(self):
        self.split_failure()
        self.scratch.mkdir()
        (self.scratch / recovery.MARKER_NAME).write_text(self.run_id, encoding="utf-8")
        self.assert_unsettled()
        shutil.rmtree(self.scratch)
        self.assertFalse(self.settle(tree=[self.root_identity]))
        with patch.object(recovery, "_process_alive", return_value=True):
            self.assert_unsettled()

    def test_split_exit_rejects_conflicts_even_with_refreshed_hashes(self):
        self.split_failure()
        fact = self.receipt["resourceControl"]
        for obj, key, value in ((fact, "exitCode", 2), (fact, "exitCode", True), (fact, "runId", "wrong"),
                                (fact, "verified", True), (fact, "noExecutionVerified", True), (fact, "peakMiB", 63),
                                (self.job, "argv", ["wrong"]), (self.job, "managed", False),
                                (self.job, "liveProcesses", [self.root_identity]), (self.receipt, "processes", []),
                                (self.receipt, "sourceUnchanged", False), (self.receipt, "budgetExceeded", True),
                                (self.receipt, "commandStarted", False), (self.receipt, "treeExited", False),
                                (self.resource_data, "exit_code", 9), (self.resource_data, "error", "runner error"),
                                (self.resource_data, "status", "released"), (self.resource_data, "queue_job_id", "other"),
                                (self.resource_data, "task_id", "TF-0"), (self.resource_data, "session_id", "other"),
                                (self.resource_data, "process_reclaimed", False), (self.resource_data, "scratch_reclaimed", True)):
            with self.subTest(key=key, value=value):
                original = obj[key]
                obj[key] = value
                self.write_execution()
                self.assert_unsettled()
                obj[key] = original

    def test_split_exit_rejects_conflicting_resource_record_and_attempt(self):
        self.split_failure()
        with closing(sqlite3.connect(self.resource_db)) as conn, conn:
            details = json.loads(self.resource_row()[3])
            for override in ({"exit_code": 3}, {"exit_code": True}, {"verified": False},
                             {"failed_run_settlement": {"queueJobId": "other"}}):
                with self.subTest(override=override):
                    conn.execute("UPDATE runs SET details_json=?", (json.dumps(dict(details, **override)),))
                    conn.commit()
                    self.assert_unsettled()
            conn.execute("UPDATE runs SET details_json=?", (json.dumps(details),))
        self.job["attemptReceipts"][0]["exitCode"] = 1
        self.assert_unsettled()
        self.job["attemptReceipts"][0]["exitCode"] = 3
        (self.run_dir / "stdout.log").write_bytes(b"changed")
        self.assert_unsettled()

    def test_split_exit_rejects_conflicting_event_and_child_identity(self):
        self.split_failure()
        with closing(sqlite3.connect(self.resource_db)) as conn, conn:
            conn.execute("UPDATE runs SET child_created=?", (filetime(self.started),))
            conn.commit()
            self.assert_unsettled()
            conn.execute("UPDATE runs SET child_created=?", (filetime(self.started + 2),))
            conn.execute("INSERT INTO events(run_id,event,at,details_json) VALUES(?,?,?,?)",
                         (self.run_id, "failed_run_settled", now_iso(), '{}'))
        self.assert_unsettled()

    def test_split_exit_monitor_settles_another_nonzero_code_once(self):
        self.split_failure(command=17)
        self.job.update(dependsOn=[], maxSeconds=600, peaks={})
        self.store.save_job(self.job)
        queue.configure(self.store, {"tempPath": str(self.root)})
        snapshot = dict(observedAt=time.time(), _processes={}, errors=[])
        with patch.object(queue, "managed_probe", return_value=snapshot), patch.object(
                queue, "legacy_state", return_value=dict(requests=[], errors=[], active=False)), patch.object(
                recovery, "_remove_owned_scratch", side_effect=AssertionError("already recovered")):
            self.assertEqual(queue.sample(self.store)["jobs"], [])
            self.assertEqual(queue.sample(self.store)["jobs"], [])
        settled = self.persisted_job()
        self.assertEqual(workflow.execution_fact(settled)["status"], "failed")
        self.assertEqual(json.loads(self.resource_row()[3])["exit_code"], 17)
        with closing(sqlite3.connect(self.resource_db)) as conn, conn:
            details = json.loads(self.resource_row()[3])
            details["failed_run_settlement"]["runnerExitCode"] = 17
            conn.execute("UPDATE runs SET details_json=?", (json.dumps(details),))
        self.assertEqual(workflow.execution_fact(settled)["status"], "unverified")

    def test_split_exit_rejects_altered_proof_on_readback_and_interrupted_retry(self):
        self.split_failure()
        pending = json.loads(json.dumps(self.job))
        self.assertTrue(self.settle())
        original = queue.read_json(self.settlement_path)
        for key, value in (("runnerExitCode", 1), ("commandExitCode", 3), ("commandExitCode", True)):
            with self.subTest(key=key, value=value):
                proof = dict(original["failedRunSettlement"], **{key: value})
                queue.atomic_json(self.settlement_path, dict(original, failedRunSettlement=proof))
                self.job.update(receiptSha256=queue.digest(self.settlement_path))
                self.assertEqual(workflow.execution_fact(self.job)["status"], "unverified")
                self.assertFalse(self.settle(job=pending))

    def remove_queue_execution_receipt(self):
        self.original_path.unlink()
        for record in self.job.get("attemptReceipts", []):
            Path(record["path"]).unlink()
        self.job["attemptReceipts"] = []
        self.job.pop("receiptPath", None)
        self.job.pop("receiptSha256", None)
        self.job.pop("exitCode", None)
        self.job.update(status="attention", attentionReason="supervisor_exited_without_receipt")
        self.store.save_job(self.job)

    def resource_row(self):
        with closing(sqlite3.connect(self.resource_db)) as conn, conn:
            return conn.execute("SELECT status,process_reclaimed,scratch_reclaimed,details_json FROM runs WHERE run_id=?",
                                (self.run_id,)).fetchone()

    def sample_without_supervisor(self):
        self.remove_queue_execution_receipt()
        self.job.pop("endedAt", None)
        self.job.pop("attentionReason", None)
        self.job.update(managed=True, status="running", dependsOn=[], maxSeconds=600, peaks={})
        self.store.save_job(self.job)
        queue.configure(self.store, {"tempPath": str(self.root)})
        snapshot = dict(observedAt=time.time(), _processes={}, errors=[])
        with patch.object(queue, "managed_probe", return_value=snapshot), patch.object(
                queue, "legacy_state", return_value=dict(requests=[], errors=[], active=False)):
            return queue.sample(self.store)

    def test_monitor_recovers_missing_receipt_and_readback_detects_changed_logs(self):
        self.assertEqual(self.sample_without_supervisor()["jobs"], [])
        job = self.persisted_job()
        fact = workflow.execution_fact(job)
        self.assertEqual(fact["status"], "failed", fact)
        self.assertTrue(fact["failedRunSettlement"]["queueReceiptMissing"])
        (self.run_dir / "stderr.log").write_bytes(b"changed")
        self.assertEqual(workflow.execution_fact(job)["status"], "unverified")

    def test_missing_queue_receipt_settles_verified_released_command_failure(self):
        self.released_failure_without_queue_receipt()
        self.assertEqual(self.sample_without_supervisor()["jobs"], [])
        settled = self.persisted_job()
        fact = workflow.execution_fact(settled)
        self.assertEqual((settled["status"], settled["exitCode"], self.resource_row()[0]),
                         ("failed", 1, "released"))
        self.assertEqual(fact["status"], "failed", fact)
        self.assertTrue(fact["managedExecutionVerified"], fact)
        proof = queue.read_json(settled["receiptPath"])["failedRunSettlement"]
        self.assertTrue(proof["queueReceiptMissing"])
        self.assertEqual(proof["scratch"]["ownershipSource"], "resource_db_release")
        with self.store.transaction():
            self.assertTrue(recovery.settle_failed_run(self.store, settled, []))
        self.assertEqual(sum(event["kind"] == "failed_run_settled" for event in self.store.events(20)), 1)
        with closing(sqlite3.connect(self.resource_db)) as conn, conn:
            raw = conn.execute("SELECT details_json FROM events WHERE run_id=? AND event='resource_released'",
                               (self.run_id,)).fetchone()[0]
            conn.execute("UPDATE events SET details_json=? WHERE run_id=? AND event='resource_released'",
                         (json.dumps(dict(json.loads(raw), exit_code=0)), self.run_id))
        self.assertEqual(workflow.execution_fact(settled)["status"], "unverified")

    def test_missing_queue_receipt_accepts_repeated_command_child_observation(self):
        self.released_failure_without_queue_receipt()
        self.job["processes"].append(dict(self.job["processes"][0]))
        self.assertEqual(self.sample_without_supervisor()["jobs"], [])

    def test_missing_queue_receipt_accepts_jittered_repeated_command_child_observation(self):
        self.released_failure_without_queue_receipt()
        child = self.job["processes"][0]
        self.job["processes"].append(dict(child, createdAt=child["createdAt"] + 0.0005))
        self.assertEqual(self.sample_without_supervisor()["jobs"], [])

    def test_missing_queue_receipt_rejects_conflicting_repeated_child_identity(self):
        self.released_failure_without_queue_receipt()
        self.job["processes"].append(dict(self.job["processes"][0], name="git.exe"))
        jobs = self.sample_without_supervisor()["jobs"]
        self.assertEqual([item["id"] for item in jobs], [self.job["id"]])
        self.assertEqual(self.persisted_job().get("settlementError"), "resource_child_identity_mismatch")
        self.assertEqual(self.resource_row()[0], "released")

    def test_missing_queue_receipt_rejects_jittered_conflicting_child_identity(self):
        self.released_failure_without_queue_receipt()
        child = self.job["processes"][0]
        self.job["processes"].append(dict(child, createdAt=child["createdAt"] + 0.0005, name="git.exe"))
        jobs = self.sample_without_supervisor()["jobs"]
        self.assertEqual([item["id"] for item in jobs], [self.job["id"]])
        self.assertEqual(self.persisted_job().get("settlementError"), "resource_child_identity_mismatch")
        self.assertEqual(self.resource_row()[0], "released")

    def test_missing_queue_receipt_rejects_unverified_resource_release(self):
        self.released_failure_without_queue_receipt()
        with closing(sqlite3.connect(self.resource_db)) as conn, conn:
            conn.execute("UPDATE events SET details_json=? WHERE run_id=? AND event='resource_released'",
                         (json.dumps({"process_reclaimed": True, "scratch_reclaimed": True,
                                      "verified": False, "peak_job_memory_mib": 64,
                                      "exit_code": 1, "error": "cleanup failure"}), self.run_id))
        jobs = self.sample_without_supervisor()["jobs"]
        self.assertEqual((jobs[0]["status"], jobs[0]["settlementError"]),
                         ("attention", "resource_release_event_conflict"))
        self.assertEqual(self.resource_row()[0], "released")
        self.assertFalse(self.settlement_path.exists())

    def test_monitor_preserves_unowned_scratch_when_supervisor_disappears(self):
        (self.scratch / recovery.MARKER_NAME).unlink()
        job, = self.sample_without_supervisor()["jobs"]
        self.assertEqual((job["status"], job["settlementError"]), ("attention", "scratch_ownership_marker_missing"))
        self.assertEqual(self.resource_row()[0], "cleanup_failed")
        self.assertTrue(self.scratch.is_dir())

    def test_verified_failure_settles_and_retry_is_idempotent(self):
        before_history = json.loads(json.dumps(self.job["attemptReceipts"]))
        self.assertTrue(self.settle())
        settled = self.persisted_job()
        self.assertEqual(settled["status"], "failed")
        self.assertEqual(settled["exitCode"], 7)
        self.assertEqual(settled["attemptReceipts"], before_history)
        self.assertFalse(self.scratch.exists())
        row = self.resource_row()
        self.assertEqual(row[0:3], ("reconciled", 1, 1))
        details = json.loads(row[3])
        self.assertEqual(details["exit_code"], 7)
        self.assertTrue(details["verified"])
        settled_receipt = queue.read_json(settled["receiptPath"])
        self.assertEqual(settled_receipt["failedRunSettlement"]["runId"], self.run_id)
        self.assertTrue(workflow.verify_resource_receipt(settled_receipt, settled)["verified"])
        fact = workflow.execution_fact(settled)
        self.assertTrue(fact["receiptVerified"], fact)
        self.assertTrue(fact["managedExecutionVerified"], fact)
        self.assertEqual(queue.read_json(self.original_path)["status"], "attention")
        with self.store.transaction():
            self.assertTrue(recovery.settle_failed_run(self.store, settled, []))
        self.assertEqual(len(self.store.events(100)), 1)

    def test_missing_queue_receipt_infers_failure_and_retries_idempotently(self):
        self.remove_queue_execution_receipt()
        marker_sha = queue.digest(self.scratch / recovery.MARKER_NAME)
        self.assertTrue(self.settle())
        settled = self.persisted_job()
        self.assertEqual((settled["status"], settled["exitCode"]), ("failed", 7))
        self.assertEqual(settled["attemptReceipts"], [])
        self.assertFalse(self.original_path.exists())
        receipt = queue.read_json(settled["receiptPath"])
        proof = receipt["failedRunSettlement"]
        self.assertEqual(proof["evidenceSource"], "resource_receipt_and_resource_db")
        self.assertTrue(proof["queueReceiptMissing"])
        self.assertTrue(proof["attemptHistoryMissing"])
        self.assertTrue(proof["jobExitCodeMissing"])
        self.assertIsNone(proof["originalReceiptPath"])
        self.assertIsNone(proof["originalReceiptSha256"])
        self.assertEqual(proof["queueIdentity"]["jobId"], self.job["id"])
        self.assertEqual(proof["runnerIdentity"], self.root_identity)
        self.assertEqual(proof["childIdentity"]["pid"], 2_000_000_003)
        self.assertEqual(proof["logs"], receipt["logs"])
        self.assertEqual(proof["scratch"]["markerOwner"], self.run_id)
        self.assertEqual(proof["scratch"]["markerSha256"], marker_sha)
        self.assertFalse(self.scratch.exists())
        row = self.resource_row()
        self.assertEqual(row[0:3], ("reconciled", 1, 1))
        details = json.loads(row[3])
        self.assertEqual(details["failed_run_settlement"]["evidenceSource"],
                         "resource_receipt_and_resource_db")
        fact = workflow.execution_fact(settled)
        self.assertTrue(fact["receiptVerified"], fact)
        self.assertTrue(fact["managedExecutionVerified"], fact)
        event_count = len(self.store.events(100))
        with self.store.transaction():
            self.assertTrue(recovery.settle_failed_run(self.store, settled, []))
        self.assertEqual(len(self.store.events(100)), event_count)

    def test_replay_after_resource_commit_reuses_marker_proof(self):
        self.remove_queue_execution_receipt()
        marker_sha = queue.digest(self.scratch / recovery.MARKER_NAME)
        with patch.object(recovery, "_write_settlement", side_effect=OSError("interrupted before receipt write")):
            self.assertFalse(self.settle())
        self.assertEqual(self.resource_row()[0:3], ("reconciled", 1, 1))
        self.assertFalse(self.scratch.exists())
        self.assertEqual(self.persisted_job()["status"], "attention")
        self.assertTrue(self.settle())
        settled = self.persisted_job()
        receipt = queue.read_json(settled["receiptPath"])
        self.assertEqual(receipt["failedRunSettlement"]["scratch"]["markerSha256"], marker_sha)
        self.assertTrue(workflow.execution_fact(settled)["managedExecutionVerified"])

    def test_missing_queue_receipt_with_missing_log_keeps_attention_and_reservation(self):
        self.remove_queue_execution_receipt()
        (self.run_dir / "stderr.log").unlink()
        self.assertFalse(self.settle())
        self.assertEqual(self.persisted_job()["settlementError"], "failure_log_path_mismatch")
        self.assertTrue(self.scratch.exists())
        self.assertEqual(self.resource_row()[0], "cleanup_failed")

    def test_missing_queue_receipt_with_orphan_attempt_artifact_keeps_attention(self):
        self.remove_queue_execution_receipt()
        attempts_dir = self.run_dir / "attempts"
        attempts_dir.mkdir(exist_ok=True)
        (attempts_dir / "orphan.json").write_text("{}", encoding="utf-8")
        self.assertFalse(self.settle())
        self.assertEqual(self.persisted_job()["settlementError"],
                         "attempt_history_present_without_queue_receipt")
        self.assertTrue(self.scratch.exists())
        self.assertEqual(self.resource_row()[0], "cleanup_failed")

    def test_missing_scratch_with_cleanup_failed_row_keeps_attention(self):
        self.remove_queue_execution_receipt()
        shutil.rmtree(self.scratch)
        self.assertFalse(self.settle())
        self.assertEqual(self.persisted_job()["settlementError"],
                         "scratch_ownership_evidence_missing")
        self.assertEqual(self.resource_row()[0], "cleanup_failed")

    def test_missing_queue_receipt_with_wrong_reason_keeps_attention(self):
        self.remove_queue_execution_receipt()
        self.job["attentionReason"] = "resource_reclamation_unverified"
        self.store.save_job(self.job)
        self.assertFalse(self.settle())
        self.assertEqual(self.persisted_job()["settlementError"],
                         "queue_receipt_missing_outside_supervisor_exit")
        self.assertTrue(self.scratch.exists())
        self.assertEqual(self.resource_row()[0], "cleanup_failed")

    def test_missing_queue_receipt_with_marker_missing_keeps_attention(self):
        self.remove_queue_execution_receipt()
        (self.scratch / recovery.MARKER_NAME).unlink()
        self.assertFalse(self.settle())
        self.assertEqual(self.persisted_job()["settlementError"], "scratch_ownership_marker_missing")
        self.assertTrue((self.scratch / "payload.tmp").exists())
        self.assertEqual(self.resource_row()[0], "cleanup_failed")

    def test_success_is_not_settled(self):
        self.job.update(status="completed", exitCode=0)
        self.store.save_job(self.job)
        self.assertFalse(self.settle())
        self.assertEqual(self.resource_row()[0], "cleanup_failed")

    def test_queue_resource_identity_mismatch_is_rejected(self):
        with closing(sqlite3.connect(self.resource_db)) as conn, conn:
            conn.execute("UPDATE runs SET session_id='other-session' WHERE run_id=?", (self.run_id,))
        self.assertFalse(self.settle())
        self.assertEqual(self.persisted_job()["settlementError"], "resource_run_identity_mismatch")
        self.assertTrue(self.scratch.exists())
        self.assertEqual(self.resource_row()[0], "cleanup_failed")

    def test_missing_resource_receipt_is_rejected(self):
        self.resource_path.unlink()
        self.assertFalse(self.settle())
        self.assertIn("resource_receipt", self.persisted_job()["settlementError"])
        self.assertEqual(self.resource_row()[0], "cleanup_failed")

    def test_missing_failure_log_is_rejected(self):
        (self.run_dir / "stderr.log").unlink()
        self.assertFalse(self.settle())
        self.assertEqual(self.persisted_job()["settlementError"], "failure_log_path_mismatch")
        self.assertTrue(self.scratch.exists())

    def test_unverified_attempt_history_is_rejected(self):
        self.job["attemptReceipts"] = []
        self.store.save_job(self.job)
        self.assertFalse(self.settle())
        self.assertEqual(self.persisted_job()["settlementError"], "attempt_history_missing")
        self.assertEqual(self.resource_row()[0], "cleanup_failed")

    def test_nonempty_process_tree_is_rejected(self):
        self.assertFalse(self.settle(tree=[{"pid": 123}]))
        self.assertEqual(self.persisted_job()["settlementError"], "process_tree_not_reclaimed")
        self.assertTrue(self.scratch.exists())

    def test_runner_execution_identity_mismatch_is_rejected(self):
        self.job["root"]["createdAt"] += 10
        self.store.save_job(self.job)
        self.assertFalse(self.settle())
        self.assertEqual(self.persisted_job()["settlementError"], "queue_execution_identity_mismatch")
        self.assertEqual(self.resource_row()[0], "cleanup_failed")

    def test_missing_marker_preserves_scratch_and_reservation_with_reason(self):
        (self.scratch / recovery.MARKER_NAME).unlink()
        self.assertFalse(self.settle())
        self.assertTrue((self.scratch / "payload.tmp").exists())
        self.assertEqual(self.resource_row()[0], "cleanup_failed")
        job = self.persisted_job()
        self.assertEqual(job["settlementError"], "scratch_ownership_marker_missing")
        before_events = len(self.store.events(100))
        with self.store.transaction():
            self.assertFalse(recovery.settle_failed_run(self.store, job, []))
        self.assertEqual(len(self.store.events(100)), before_events)

    def test_wrong_marker_preserves_scratch_and_reservation(self):
        (self.scratch / recovery.MARKER_NAME).write_text("another-run", encoding="utf-8")
        self.assertFalse(self.settle())
        self.assertTrue((self.scratch / "payload.tmp").exists())
        self.assertEqual(self.persisted_job()["settlementError"], "scratch_ownership_marker_mismatch")
        self.assertEqual(self.resource_row()[0], "cleanup_failed")

    def test_incomplete_scratch_removal_keeps_reservation(self):
        with patch.object(recovery, "_remove_owned_scratch", return_value=False):
            self.assertFalse(self.settle())
        self.assertTrue(self.scratch.exists())
        self.assertEqual(self.resource_row()[0], "cleanup_failed")
        self.assertEqual(self.persisted_job()["settlementError"], "scratch_cleanup_incomplete")

    def test_zero_exit_code_is_rejected_as_not_a_failure(self):
        self.job["exitCode"] = 0
        self.store.save_job(self.job)
        self.assertFalse(self.settle())
        self.assertEqual(self.persisted_job()["settlementError"], "queue_receipt_is_not_a_genuine_nonzero_failure")

    def test_corrupt_log_hash_is_rejected(self):
        (self.run_dir / "stdout.log").write_text("changed\n", encoding="utf-8")
        self.assertFalse(self.settle())
        self.assertEqual(self.persisted_job()["settlementError"], "failure_log_hash_mismatch")
        self.assertEqual(self.resource_row()[0], "cleanup_failed")


if __name__ == "__main__":
    unittest.main()

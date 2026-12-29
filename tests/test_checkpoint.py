"""Claim-local checkpoint CAS, interrupt and work-view projections on an isolated queue."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from claim_continuity import checkpoints, writer
import codex_hooks
import continuation_checkpoint as cp
from task_forest_workflow import connection, view
import task_forest_workflow as workflow


class CheckpointTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.route = dict(state=str(self.root))
        claim = dict(session_id="owner", worktree=str(self.root), epoch=1, claimed_at="2026-12-14T00:00:00Z")
        self.node = dict(id="TF-0101", claim=claim, status="in_progress")
        self.candidate = dict(worktree=str(self.root), commit="a" * 40, dirtyFiles={})
        self.payload = dict(candidate=self.candidate, cursor=1, nextAction="read receipt", consumedReceipts=[],
                            pendingGates=["review"])
        for name, value in (("git", self.candidate["commit"]), ("candidate_snapshot", self.candidate)):
            override = patch.object(cp, name, return_value=value)
            override.start()
            self.addCleanup(override.stop)
        with writer(self.root) as db:
            db.execute("CREATE TABLE events(seq INTEGER PRIMARY KEY, at,kind,subject,data)")
            db.execute("INSERT INTO events VALUES (1,1,'seed','TF-0101','{}')")
            db.execute("CREATE TABLE jobs(id TEXT PRIMARY KEY, status,created,data)")
            db.execute("CREATE TABLE meta(key TEXT PRIMARY KEY, data)")
            cp.capture(db, self.node)

    def read(self):
        with closing(connection(self.root)) as db:
            return checkpoints(db)[0]

    def test_readonly_view_closes_connection_without_garbage_collection(self):
        opened = []

        def tracked(state):
            db = connection(state)
            opened.append(db)
            return db

        with patch.object(workflow, "connection", side_effect=tracked):
            view(self.route, "owner")
        self.assertTrue(opened)
        for db in opened:
            with self.assertRaises(sqlite3.ProgrammingError):
                db.execute("SELECT 1")

    def save(self, **overrides):
        return cp.save(self.route, self.node, dict(self.payload, **overrides))

    def test_automatic_plan_and_transfer(self):
        record = self.read()
        self.assertEqual((record["revision"], record["automatic"], record["execution"]), (0, True, None))
        with self.assertRaisesRegex(ValueError, "authority"):
            cp.check_connection(record, {})
        first = self.save()
        self.node["delivery_plan"] = dict(owner=self.node["claim"].copy(), revision=2, cursor=1,
                                          steps=[dict(task="change"), dict(task="review")])
        with writer(self.root) as db:
            cp.capture(db, self.node)
        self.assertEqual(self.read(), first)
        self.node["claim"].update(session_id="next", epoch=2)
        with writer(self.root) as db:
            db.execute("UPDATE claim_checkpoints SET data=json_set(data, '$.sessionId', 'next', '$.epoch', 2)")
            cp.capture(db, self.node)
        item = view(self.route, "next")["continuations"][0]
        self.assertTrue(item["needsAdoption"])
        self.assertEqual((item["completedSteps"], item["remainingSteps"]), (["change"], ["review"]))
        self.assertEqual(view(self.route, "owner")["continuations"], [])
        with self.assertRaisesRegex(ValueError, "revision"):
            self.save()
        self.assertEqual(self.save(expectedRevision=1)["preparedAtEpoch"], 2)

    def test_serializes_same_cursor_writers_and_replays_once(self):
        first = self.save()
        def update(action):
            try:
                return self.save(expectedRevision=1, nextAction=action)
            except ValueError as exc:
                self.assertIn("revision", str(exc))
                return None
        with ThreadPoolExecutor(max_workers=2) as executor:
            results = list(executor.map(update, ["alpha", "beta"]))
        self.assertEqual(results.count(None), 1)
        winner = next(item for item in results if item)
        self.assertEqual(self.save(expectedRevision=1, nextAction=winner["nextAction"]), winner)
        self.assertEqual(self.save(), first)
        self.assertEqual(self.read(), winner)
        self.assertEqual(len(view(self.route, "owner")["events"]), 3)
        with self.assertRaisesRegex(ValueError, "backwards"):
            self.save(expectedRevision=2, cursor=0)
        with self.assertRaisesRegex(ValueError, "ahead"):
            self.save(expectedRevision=2, cursor=100)
        for value in (None, False, -1, "2"):
            with self.assertRaises(ValueError):
                self.save(expectedRevision=value)

    def test_interrupt_fences_older_clear_and_preserves_pause(self):
        first = self.save(clearPause=True)
        with patch.object(codex_hooks, "route_for", return_value=self.route), \
                patch.object(codex_hooks, "current_records", side_effect=lambda *_: [self.read()]):
            for _ in range(2):
                codex_hooks.handle(dict(hook_event_name="Interrupt", session_id="owner", cwd=str(self.root)))
            response = codex_hooks.handle(dict(hook_event_name="SessionStart", session_id="owner", cwd=str(self.root)))
            self.assertIn("paused", response["hookSpecificOutput"]["additionalContext"])
        self.assertEqual(self.save(clearPause=True), first)
        self.assertEqual((self.read()["revision"], self.read()["paused"]), (2, True))
        with self.assertRaisesRegex(ValueError, "revision"):
            self.save(expectedRevision=1, clearPause=True)
        self.assertTrue(self.save(expectedRevision=2)["paused"])
        self.assertFalse(self.save(expectedRevision=3, clearPause=True)["paused"])

    def test_receipt_belongs_to_current_recipient_and_epoch(self):
        job = dict(taskId=self.node["id"], threadId="other", id="previous", status="failed", receiptSha256="a" * 64)
        receipt = dict(jobId="previous", sha256=job["receiptSha256"])
        for fields in ({}, {"claimEpoch": 1}, {"recipientSessionId": "owner", "recipientClaimEpoch": 2}):
            with self.subTest(fields=fields), writer(self.root) as db:
                db.execute("INSERT OR REPLACE INTO jobs VALUES ('previous','failed',1,?)", (json.dumps(dict(job, **fields)),))
            self.assertEqual(view(self.route, "owner", limit=0)["continuations"][0]["unconsumedReceipts"], [])
            with self.assertRaisesRegex(ValueError, "unverified"):
                self.save(consumedReceipts=[receipt])
        job.update(recipientSessionId="owner", recipientClaimEpoch=1)
        with writer(self.root) as db:
            db.execute("UPDATE jobs SET data=?", (json.dumps(job),))
        with patch.object(cp, "execution_fact", return_value=dict(receiptVerified=True)):
            self.assertEqual(self.save(consumedReceipts=[receipt])["consumedReceipts"], [receipt])

    def test_queue_transitions_and_consumption_do_not_rewind(self):
        job = dict(taskId=self.node["id"], threadId="owner", claimEpoch=1, id="one", status="queued")
        def put():
            with writer(self.root) as db:
                db.execute("INSERT OR REPLACE INTO jobs VALUES (?, ?, 1, ?)", (job["id"], job["status"], json.dumps(job)))
        def summary():
            return view(self.route, "owner", limit=0)["continuations"][0]
        put()
        self.assertEqual(summary()["activeJobs"][0]["jobId"], "one")
        job.update(status="failed", receiptSha256="b" * 64)
        put()
        self.assertEqual(summary()["unconsumedReceipts"][0]["sha256"], job["receiptSha256"])
        item = dict(jobId="one", sha256=job["receiptSha256"])
        with patch.object(cp, "execution_fact", return_value=dict(receiptVerified=True)):
            self.save(consumedReceipts=[item, item])
            self.save(expectedRevision=1)
            with self.assertRaisesRegex(ValueError, "unverified"):
                self.save(expectedRevision=2, consumedReceipts=[dict(item, sha256="f" * 64)])
        self.assertEqual(summary()["consumedReceipts"], [item])
        self.assertEqual(summary()["unconsumedReceipts"], [])
        self.assertEqual(summary()["cursor"], 1)


if __name__ == "__main__":
    unittest.main()

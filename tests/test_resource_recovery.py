import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import task_forest_resources as resources


class ResourceRecoveryTests(unittest.TestCase):
    def test_cleanup_failed_run_is_retried_and_budget_released_after_verification(self):
        with tempfile.TemporaryDirectory(prefix="tf-resource-recovery-") as temp:
            conn = resources.connect(Path(temp) / "resources.sqlite3")
            try:
                conn.execute(
                    """INSERT INTO runs(
                        run_id, session_id, worktree, requested_memory_mib,
                        controller_pid, controller_created, job_name,
                        scratch_path, scratch_root, status, started_at, heartbeat_at
                    ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (
                        "run-cleanup-failed", "session-1", "C:\\repo", 512,
                        1, "created", "job-1", "C:\\scratch\\run-1",
                        "C:\\scratch", "cleanup_failed", "now", "now",
                    ),
                )

                with patch.object(resources, "same_process_alive", return_value=False), \
                        patch.object(resources, "open_job", return_value=None), \
                        patch.object(resources, "remove_owned_scratch", return_value=True):
                    recovered = resources.reconcile(conn)

                row = conn.execute(
                    "SELECT status, process_reclaimed, scratch_reclaimed, details_json FROM runs WHERE run_id=?",
                    ("run-cleanup-failed",),
                ).fetchone()
                active_reservations = conn.execute(
                    f"SELECT COALESCE(SUM(requested_memory_mib),0) FROM runs WHERE status IN ({resources.ACTIVE_PLACEHOLDERS})",
                    resources.ACTIVE,
                ).fetchone()[0]
            finally:
                conn.close()

            self.assertEqual(recovered[0]["action"], "reconciled")
            self.assertEqual(row["status"], "reconciled")
            self.assertEqual(row["process_reclaimed"], 1)
            self.assertEqual(row["scratch_reclaimed"], 1)
            self.assertTrue(json.loads(row["details_json"])["verified"])
            self.assertEqual(active_reservations, 0)


if __name__ == "__main__":
    unittest.main()

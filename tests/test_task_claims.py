import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest

from task_forest import FileLock, Store

CLI = Path(__file__).resolve().parents[1] / 'skills/task-forest/scripts/task_forest.py'
ENV = {**os.environ, 'TASK_FOREST_DISABLE_GLOBAL_REGISTRY': '1', 'PYTHONUTF8': '1'}


class ClaimAndContentionTests(unittest.TestCase):
    def run_cli(self, root, *args, expected=0):
        result = subprocess.run(
            [sys.executable, str(CLI), *args, '--workspace', str(root)],
            capture_output=True,
            text=True,
            encoding='utf8',
            env=ENV,
            timeout=20,
        )
        self.assertEqual(result.returncode, expected, result.stdout + result.stderr)
        return result

    def make_node(self, root, title='领取测试'):
        result = self.run_cli(root, 'add-node', '--title', title, '--status', 'ready')
        import re
        match = re.search(r'TF-\d{4,}', result.stdout)
        self.assertIsNotNone(match, result.stdout)
        return match.group(0)

    def test_claim_binding_conflict_release_and_expiry(self):
        with tempfile.TemporaryDirectory(prefix='tf-claim-', dir=None) as temp:
            base = Path(temp)
            root = base / 'repo'
            other = base / 'other-worktree'
            third = base / 'third-worktree'
            root.mkdir(); other.mkdir(); third.mkdir()
            self.run_cli(root, 'init')
            task = self.make_node(root)
            self.run_cli(
                root, 'claim', task,
                '--session-id', 's1',
                '--worktree', str(root),
                '--lease-minutes', '30',
            )
            shown = json.loads(self.run_cli(root, 'show', task, '--json').stdout)
            self.assertEqual(shown['status'], 'in_progress')
            self.assertEqual(shown['claim']['session_id'], 's1')
            self.assertEqual(Path(shown['claim']['worktree']), root.resolve())
            self.run_cli(root, 'update-node', task, '--summary', 'blocked edit', expected=1)
            self.run_cli(
                root, 'update-node', task, '--summary', 'allowed edit',
                '--session-id', 's1', '--worktree', str(root),
            )
            self.run_cli(
                root, 'claim', task,
                '--session-id', 's2',
                '--worktree', str(other),
                expected=1,
            )
            self.run_cli(
                root, 'release', task,
                '--session-id', 's2',
                '--worktree', str(other),
                expected=1,
            )
            self.run_cli(
                root, 'release', task,
                '--session-id', 's1',
                '--worktree', str(root),
            )
            released = json.loads(self.run_cli(root, 'show', task, '--json').stdout)
            self.assertIsNone(released.get('claim'))
            self.assertEqual(released['status'], 'ready')

            self.run_cli(
                root, 'claim', task,
                '--session-id', 's2',
                '--worktree', str(other),
            )
            store = Store(root, root / '.agent-workbench/task-forest')
            with store.lock():
                config, nodes, edges = store.load(assume_locked=True)
                nodes[task]['claim']['lease_expires_at'] = '2000-01-01T00:00:00Z'
                store.save(config, nodes, edges)
            self.run_cli(
                root, 'claim', task,
                '--session-id', 's3',
                '--worktree', str(third),
            )
            current = json.loads(self.run_cli(root, 'show', task, '--json').stdout)
            self.assertEqual(current['claim']['session_id'], 's3')
            claims = json.loads(self.run_cli(root, 'claims', '--json').stdout)
            self.assertEqual([row['id'] for row in claims], [task])

    def test_read_does_not_wait_for_writer_lock(self):
        with tempfile.TemporaryDirectory(prefix='tf-read-lock-', dir=None) as temp:
            root = Path(temp)
            self.run_cli(root, 'init')
            self.make_node(root)
            lock_path = root / '.agent-workbench/task-forest/lock'
            with FileLock(lock_path, timeout=2):
                started = time.monotonic()
                result = self.run_cli(root, 'list', '--json', '--all', '--lock-timeout', '0.2')
                elapsed = time.monotonic() - started
                self.assertLess(elapsed, 5)
                self.assertIn('领取测试', result.stdout)


if __name__ == '__main__':
    unittest.main(verbosity=2)

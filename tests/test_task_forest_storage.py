"""Inject contested replaces into a private installation of the real CLI."""

import importlib.util
import json
import os
from pathlib import Path
import shutil
import sys
import tempfile
import unittest
from unittest.mock import patch

import install_workflow


def conflict(code=5):
    error = PermissionError('file in use')
    error.winerror = code
    return error


class StorageTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        fixture = tempfile.TemporaryDirectory(dir=None)
        cls.addClassCleanup(fixture.cleanup)
        cls.root = Path(fixture.name)
        cls.skill = cls.root / 'skill'
        scripts = cls.skill / 'scripts'
        scripts.mkdir(parents=True)
        source = Path(os.environ.get('TASK_FOREST_TEST_SKILL', Path(__file__).resolve().parents[1] / 'skills/task-forest'))
        for file in (source / 'scripts').glob('task_forest*.py'):
            shutil.copy2(file, scripts / file.name)
        install_workflow.install(cls.skill, cls.root / 'backup')
        spec = importlib.util.spec_from_file_location('isolated_forest', scripts / 'task_forest.py')
        cls.forest = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = cls.forest
        cls.addClassCleanup(sys.modules.pop, spec.name)
        with patch.object(sys, 'path', [str(scripts), *sys.path]):
            spec.loader.exec_module(cls.forest)
        cls.forest.update_global_registry = lambda *a, **kw: None

    def setUp(self):
        self.workspace = self.root / self._testMethodName
        self.workspace.mkdir()
        self.store = self.forest.Store(self.workspace, self.forest.state_root(self.workspace, None))
        self.store.init()
        self.paths = (self.store.nodes_path, self.store.edges_path, self.store.config_path)

    def cli(self, *argv):
        args = self.forest.build_parser().parse_args([*argv, '--workspace', str(self.workspace)])
        self.assertEqual(args.func(args), 0)

    def events(self, kind):
        path = self.store.events_path
        return [line for line in path.read_text(encoding='utf8').splitlines()
                if json.loads(line)['event_type'] == kind] if path.exists() else []

    def test_installer_is_idempotent(self):
        for name, source in install_workflow.patched_sources(self.skill).items():
            self.assertEqual((self.skill / name).read_text(encoding='utf8'), source, name)

    def test_transient_conflicts_keep_new_bytes_and_old_destination_until_replace(self):
        dest = self.workspace / 'export.json'
        dest.write_text('old')
        real = os.replace
        attempts = []

        def contested(src, target):
            self.assertEqual(target, dest)
            self.assertEqual(dest.read_text(), 'old')
            attempts.append(src)
            if len(attempts) <= 3:
                raise conflict((5, 32, 33)[len(attempts) - 1])
            return real(src, target)

        with patch.object(os, 'replace', contested), patch('time.sleep') as sleep:
            self.forest.write_json_atomic(dest, {'new': True}, reuse=1)
        self.assertEqual(sleep.call_count, 3)
        self.assertEqual(len(set(attempts)), 1)
        self.assertEqual(json.loads(dest.read_text()), {'new': True})

    def test_non_sharing_error_propagates_immediately(self):
        dest = self.workspace / 'export.json'
        dest.write_bytes(b'old')
        with patch.object(os, 'replace', side_effect=OSError('disk full')) as replace, self.assertRaises(OSError):
            self.forest.write_json_atomic(dest, {}, reuse=1)
        self.assertEqual(replace.call_count, 1)
        self.assertEqual(dest.read_bytes(), b'old')
        self.assertFalse(list(self.workspace.glob('.*.tmp.*')))

    @unittest.skipUnless(os.name == 'nt', 'Windows sharing semantics')
    def test_real_reader_releases_file_during_backoff(self):
        dest = self.workspace / 'export.json'
        dest.write_bytes(b'old')
        with dest.open('rb') as reader:
            def release(_):
                self.assertEqual(reader.read(), b'old')
                reader.close()

            with patch('time.sleep', side_effect=release) as pause:
                self.forest.write_json_atomic(dest, {'fresh': True}, reuse=1)
        pause.assert_called_once()
        self.assertEqual(json.loads(dest.read_bytes()), {'fresh': True})

    def test_failed_publication_preserves_saved_proposal_and_retry_applies_once(self):
        proposal = {'proposal_id': 'p', 'changes': [{'action': 'add_node', 'node': {'title': 'once'}}]}
        self.cli('proposal-save', '--proposal-json', json.dumps(proposal))
        saved = self.store.proposals_dir / 'p.json'
        files = (*self.paths, saved)
        before = [path.read_bytes() for path in files]
        real = os.replace
        for blocked in files:
            attempts = []

            def contested(src, dest):
                if dest == blocked:
                    attempts.append(src)
                    raise conflict()
                return real(src, dest)

            with self.subTest(blocked=blocked), patch.object(os, 'replace', contested), patch('time.sleep'):
                with self.assertRaises(PermissionError):
                    self.cli('proposal-apply', 'p', '--yes')
                self.assertEqual(len(attempts), 7)
                self.assertEqual([path.read_bytes() for path in files], before)
                self.assertFalse(self.events('proposal_applied'))
                self.assertFalse(list(self.workspace.rglob('.*.tmp.*')))
                self.assertEqual(self.store.load_readonly(allow_repair=False)[1], {})
        self.cli('proposal-apply', 'p', '--yes')
        self.assertEqual(json.loads(saved.read_bytes())['status'], 'applied')
        self.assertEqual(len(self.events('proposal_applied')), 1)
        self.assertEqual(len(self.store.load_readonly(allow_repair=False)[1]), 1)

    def test_heartbeat_event_follows_persisted_lease(self):
        flags = ['TF-0001', '--session-id', 'worker', '--worktree', str(self.workspace)]
        self.cli('add-node', '--title', 'lease', '--status', 'ready')
        self.cli('claim', *flags)
        before = self.store.nodes_path.read_bytes()
        real = os.replace

        def contested(src, dest):
            if dest == self.store.nodes_path:
                raise conflict()
            return real(src, dest)

        with patch.object(os, 'replace', contested), patch('time.sleep'), self.assertRaises(PermissionError):
            self.cli('heartbeat', *flags)
        self.assertEqual(before, self.store.nodes_path.read_bytes())
        self.assertFalse(self.events('task_heartbeat'))
        self.cli('heartbeat', *flags, '--lease-minutes', '35')
        self.assertNotEqual(before, self.store.nodes_path.read_bytes())
        self.assertEqual(len(self.events('task_heartbeat')), 1)

    def test_claim_and_release_only_record_committed_changes(self):
        flags = ['TF-0001', '--session-id', 'worker', '--worktree', str(self.workspace)]
        self.cli('add-node', '--title', 'lease', '--status', 'ready')
        for command, event in [('claim', 'task_claimed'), ('release', 'task_released')]:
            with patch.object(self.forest.storage, 'publish', side_effect=PermissionError()), self.assertRaises(PermissionError):
                self.cli(command, *flags)
            self.assertFalse(self.events(event))
            self.cli(command, *flags)
            self.assertEqual(len(self.events(event)), 1)


if __name__ == '__main__':
    unittest.main()

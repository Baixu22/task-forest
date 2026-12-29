import gzip
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from task_forest import Store

CLI = Path(__file__).resolve().parents[1] / 'skills/task-forest/scripts/task_forest.py'


class ContractTests(unittest.TestCase):
    def test_roundtrip_fields_and_stale_hash_rejection(self):
        with tempfile.TemporaryDirectory(prefix='tf-recovery-contract-', dir=None) as temp:
            root = Path(temp)
            env = {**os.environ, 'TASK_FOREST_DISABLE_GLOBAL_REGISTRY': '1', 'PYTHONUTF8': '1'}
            def run(*args, expected=0):
                result = subprocess.run([sys.executable, str(CLI), *args, '--workspace', str(root)],
                    capture_output=True, text=True, encoding='utf8', env=env)
                self.assertEqual(result.returncode, expected, result.stdout + result.stderr)
                return result
            def proposal(identifier, changes):
                file = root / (identifier + '.json')
                file.write_text(json.dumps({'proposal_id':identifier, 'session_id':'tool-fixture',
                    'status':'proposed', 'rationale':'isolated compatibility test', 'changes':changes}), encoding='utf8')
                run('proposal-save', '--proposal-file', str(file))
            run('init')
            proposal('TFP-seed', [{'action':'add_node', 'node':{'id':'TF-0001',
                'title':'隔离测试', 'status':'in_progress', 'requirements':['r1','r2'],
                'acceptance_criteria':['a1','a2'], 'evidence':['history1','history2'],
                'required_spec':'existing-spec', 'unknown_owner_field':{'unchanged':True}}},
                {'action':'add_node', 'node':{'id':'TF-0002','title':'并发隔离测试'}},
                {'action':'add_node', 'node':{'id':'TF-0003','title':'关系冲突测试'}}])
            run('proposal-apply', 'TFP-seed', '--yes')
            seed = json.loads(run('show', 'TF-0001', '--json').stdout)
            change = lambda value: [{'action':'update_node','id':'TF-0001','fields':{'summary':value}}]
            proposal('TFP-current', change('current'))
            proposal('TFP-stale', change('must not overwrite'))
            proposal('TFP-disjoint', [{'action':'update_node','id':'TF-0002','fields':{'summary':'disjoint'}}])
            concurrent = [
                subprocess.Popen(
                    [sys.executable, str(CLI), 'proposal-apply', proposal_id,
                     '--yes', '--workspace', str(root)],
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                    encoding='utf8',
                    env=env,
                )
                for proposal_id in ('TFP-current', 'TFP-disjoint')
            ]
            for process in concurrent:
                stdout, stderr = process.communicate(timeout=20)
                self.assertEqual(process.returncode, 0, stdout + stderr)
            run('proposal-apply', 'TFP-stale', '--yes', expected=1)
            actual = json.loads(run('show', 'TF-0001', '--json').stdout)
            for field in ['requirements','acceptance_criteria','evidence','required_spec','unknown_owner_field']:
                self.assertEqual(actual[field], seed[field])
            self.assertEqual(actual['summary'], 'current')
            second = json.loads(run('show', 'TF-0002', '--json').stdout)
            self.assertEqual(second['summary'], 'disjoint')

            proposal('TFP-edge', [{'action':'add_edge','from':'TF-0002','to':'TF-0003','type':'related_to'}])
            proposal('TFP-edge-conflict', [{'action':'update_node','id':'TF-0002','fields':{'summary':'must not overwrite'}}])
            run('proposal-apply', 'TFP-edge', '--yes')
            run('proposal-apply', 'TFP-edge-conflict', '--yes', expected=1)
            second = json.loads(run('show', 'TF-0002', '--json').stdout)
            self.assertEqual(second['summary'], 'disjoint')

            proposal('TFP-neighbor-status', [{'action':'set_status','id':'TF-0003','status':'done'}])
            proposal('TFP-neighbor-conflict', [{'action':'update_node','id':'TF-0002','fields':{'summary':'must not overwrite'}}])
            run('proposal-apply', 'TFP-neighbor-status', '--yes')
            run('proposal-apply', 'TFP-neighbor-conflict', '--yes', expected=1)

            duplicate_add = [{'action':'add_node','node':{'title':'并发重复标题','status':'ready'}}]
            proposal('TFP-add-first', duplicate_add)
            proposal('TFP-add-second', duplicate_add)
            run('proposal-apply', 'TFP-add-first', '--yes')
            run('proposal-apply', 'TFP-add-second', '--yes', expected=1)
            listed = json.loads(run('list', '--all', '--json').stdout)
            self.assertEqual(sum(node['title'] == '并发重复标题' for node in listed), 1)
            run('validate')
            run('export')
            state = root / '.agent-workbench/task-forest'
            graph_export = state / 'exports/task-forest.graph.json'
            self.assertTrue(graph_export.exists())
            self.assertNotIn(b'\n  "', graph_export.read_bytes())
            self.assertTrue((state / 'exports/task-forest.todos.json').exists())
            self.assertFalse((state / 'exports/task-forest.html').exists())
            self.assertFalse((state / 'exports/task-forest.timeline.json').exists())
            self.assertFalse((state / 'snapshots').exists())
            events = (state / 'events/events.jsonl').read_text(encoding='utf8').splitlines()
            self.assertGreaterEqual(len(events), 2)
            proposal_events = [
                event for event in map(json.loads, events)
                if event['event_type'] == 'proposal_applied'
            ]
            self.assertTrue(proposal_events)
            self.assertTrue(all(event['changes'] == [] for event in proposal_events))
            for line in events:
                event = json.loads(line)
                self.assertNotIn('before', event)
                self.assertNotIn('after', event)

    def test_claim_heartbeat_does_not_stale_owned_proposal(self):
        with tempfile.TemporaryDirectory(prefix='tf-claim-scope-', dir=None) as temp:
            root = Path(temp)
            env = {**os.environ, 'TASK_FOREST_DISABLE_GLOBAL_REGISTRY': '1', 'PYTHONUTF8': '1'}

            def run(*args, expected=0):
                result = subprocess.run(
                    [sys.executable, str(CLI), *args, '--workspace', str(root)],
                    capture_output=True,
                    text=True,
                    encoding='utf8',
                    env=env,
                )
                self.assertEqual(result.returncode, expected, result.stdout + result.stderr)
                return result

            run('init')
            run('add-node', '--title', '续租任务', '--status', 'ready')
            run('claim', 'TF-0001', '--session-id', 'owner', '--worktree', str(root))
            proposal_file = root / 'owner-proposal.json'
            proposal_file.write_text(json.dumps({
                'proposal_id': 'TFP-owner',
                'session_id': 'owner',
                'changes': [{'action':'update_node','id':'TF-0001','fields':{'summary':'renewed'}}],
            }), encoding='utf8')
            run('proposal-save', '--proposal-file', str(proposal_file))
            run('heartbeat', 'TF-0001', '--session-id', 'owner', '--worktree', str(root))
            run('proposal-apply', 'TFP-owner', '--yes', '--session-id', 'owner', '--worktree', str(root))
            actual = json.loads(run('show', 'TF-0001', '--json').stdout)
            self.assertEqual(actual['summary'], 'renewed')

    def test_saved_proposal_content_is_bound_to_its_validation(self):
        with tempfile.TemporaryDirectory(prefix='tf-proposal-hash-', dir=None) as temp:
            root = Path(temp)
            env = {**os.environ, 'TASK_FOREST_DISABLE_GLOBAL_REGISTRY': '1', 'PYTHONUTF8': '1'}

            def run(*args, expected=0):
                result = subprocess.run(
                    [sys.executable, str(CLI), *args, '--workspace', str(root)],
                    capture_output=True,
                    text=True,
                    encoding='utf8',
                    env=env,
                )
                self.assertEqual(result.returncode, expected, result.stdout + result.stderr)
                return result

            run('init')
            run('add-node', '--title', '提案内容校验', '--status', 'ready')
            proposal_file = root / 'edited-proposal.json'
            proposal_file.write_text(json.dumps({
                'proposal_id': 'TFP-edited',
                'changes': [{'action':'update_node','id':'TF-0001','fields':{'summary':'validated'}}],
            }), encoding='utf8')
            run('proposal-save', '--proposal-file', str(proposal_file))

            saved = root / '.agent-workbench/task-forest/proposals/TFP-edited.json'
            proposal = json.loads(saved.read_text(encoding='utf8'))
            proposal['changes'][0]['fields']['summary'] = 'changed after validation'
            saved.write_text(json.dumps(proposal), encoding='utf8')
            run('proposal-apply', 'TFP-edited', '--yes', expected=1)
            actual = json.loads(run('show', 'TF-0001', '--json').stdout)
            self.assertEqual(actual['summary'], '')

    def test_cleanup_preserves_archives_and_archiving_keeps_old_entries(self):
        with tempfile.TemporaryDirectory(prefix='tf-archive-', dir=None) as temp:
            root = Path(temp)
            store = Store(root, root / '.agent-workbench/task-forest')
            store.init()
            archive_dir = store.proposals_archive_dir
            archive_dir.mkdir(parents=True, exist_ok=True)
            archive_path = archive_dir / '2020-01.json.gz'
            archive_path.write_bytes(b'corrupt archive')

            proposal_path = store.proposals_dir / 'new-proposal.json'
            proposal_path.write_text(json.dumps({
                'proposal_id':'new-proposal',
                'status':'applied',
                'applied_at':'2020-01-15T00:00:00Z',
            }), encoding='utf8')
            recent_temp = store.proposals_dir / '.active.tmp.keep'
            stale_temp = store.proposals_dir / '.abandoned.tmp.remove'
            recent_temp.write_text('active', encoding='utf8')
            stale_temp.write_text('abandoned', encoding='utf8')
            os.utime(stale_temp, (0, 0))

            with store.proposal_lock():
                removed, _ = store.cleanup_proposal_temps()
                self.assertIn(str(stale_temp), removed)
                self.assertTrue(recent_temp.exists())
                with self.assertRaises(OSError):
                    store.archive_applied_proposals(days=1)
                self.assertTrue(proposal_path.exists())

                with gzip.open(archive_path, 'wt', encoding='utf8') as handle:
                    json.dump({'prior-proposal': {'status':'applied'}}, handle)
                moved, _, bundles = store.archive_applied_proposals(days=1)

            self.assertEqual((moved, bundles), (1, 1))
            self.assertFalse(proposal_path.exists())
            with gzip.open(archive_path, 'rt', encoding='utf8') as handle:
                archive = json.load(handle)
            self.assertIn('prior-proposal', archive)
            self.assertIn('new-proposal', archive)

            recent_legacy = store.exports_dir / 'task-forest.html'
            stale_legacy = store.exports_dir / 'task-forest.timeline.json'
            recent_legacy.write_text('active export', encoding='utf8')
            stale_legacy.write_text('old export', encoding='utf8')
            os.utime(stale_legacy, (0, 0))
            with store.lock():
                store.cleanup_legacy_outputs()
            self.assertTrue(archive_path.exists())
            self.assertTrue(recent_legacy.exists())
            self.assertFalse(stale_legacy.exists())


if __name__ == '__main__':
    unittest.main(verbosity=2)

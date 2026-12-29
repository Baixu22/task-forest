"""Observable install, update, hook merge, and archive behavior."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import zipfile

import pytest

import build_release
import install

ROOT = Path(__file__).resolve().parents[1]


def test_installed_skill_runs_without_the_checkout(tmp_path):
    result = install.install_skill(tmp_path / 'skills with spaces')
    target = Path(result['target'])
    workspace = tmp_path / 'unrelated repo'
    workspace.mkdir()
    env = dict(os.environ, TASK_FOREST_WORKFLOW_REGISTRY=str(tmp_path / 'empty-registry.json'))
    cli = [sys.executable, '-X', 'utf8', '-B', str(target / 'scripts/task_forest.py')]
    for args in (['init'], ['add-node', '--title', 'Independent task', '--status', 'ready'], ['validate']):
        process = subprocess.run([*cli, *args, '--workspace', str(workspace)],
                                 cwd=workspace, env=env, capture_output=True, text=True, encoding='utf-8')
        assert process.returncode == 0, process.stdout + process.stderr
    shown = subprocess.run([*cli, 'show', 'TF-0001', '--json', '--workspace', str(workspace)],
                           cwd=workspace, env=env, capture_output=True, text=True, encoding='utf-8', check=True)
    assert json.loads(shown.stdout)['title'] == 'Independent task'
    assert install.install_skill(target.parent)['status'] == 'unchanged'


def test_update_requires_replace_and_preserves_original(tmp_path):
    target = tmp_path / 'skills/task-forest'
    target.mkdir(parents=True)
    (target / 'user-note.txt').write_text('previous installation')
    with pytest.raises(ValueError, match='--replace'):
        install.install_skill(target.parent)
    result = install.install_skill(target.parent, replace=True)
    assert result['status'] == 'updated'
    assert (Path(result['backup']) / 'user-note.txt').read_text() == 'previous installation'
    assert (target / 'SKILL.md').exists()


def test_failed_cutover_restores_previous_installation(tmp_path, monkeypatch):
    target = tmp_path / 'skills/task-forest'
    target.mkdir(parents=True)
    (target / 'original.txt').write_text('keep me')
    replace = install.os.replace

    def fail_stage(source, destination):
        if Path(source).name.startswith('.task-forest-stage-'):
            raise OSError('simulated cutover failure')
        return replace(source, destination)

    monkeypatch.setattr(install.os, 'replace', fail_stage)
    with pytest.raises(OSError, match='cutover failure'):
        install.install_skill(target.parent, replace=True)
    assert (target / 'original.txt').read_text() == 'keep me'


def test_hooks_merge_preserves_other_commands_and_is_idempotent(tmp_path):
    hooks = tmp_path / 'hooks.json'
    existing = {'hooks': {'Stop': [{'hooks': [{'type': 'command', 'command': 'keep-this-hook'}]}]},
                'customSetting': 'preserved'}
    hooks.write_text(json.dumps(existing), encoding='utf-8')
    first = install.configure_hooks(hooks, tmp_path / 'path with spaces/task-forest')
    data = json.loads(hooks.read_text())
    assert data['customSetting'] == 'preserved'
    assert data['hooks']['Stop'][0] == existing['hooks']['Stop'][0]
    assert json.loads(Path(first['backup']).read_text()) == existing
    assert install.configure_hooks(hooks, tmp_path / 'path with spaces/task-forest')['status'] == 'unchanged'
    assert len(data['hooks']['Stop']) == 2


def test_archive_is_reproducible_and_self_contained(tmp_path):
    first, checksum = build_release.build(tmp_path / 'first')
    second, _ = build_release.build(tmp_path / 'second')
    assert first.read_bytes() == second.read_bytes()
    assert checksum.read_text().split()[0] == hashlib.sha256(first.read_bytes()).hexdigest()
    with zipfile.ZipFile(first) as bundle:
        assert bundle.namelist() == sorted(bundle.namelist())
        assert all(info.create_system == 3 for info in bundle.infolist())
        names = set(bundle.namelist())
        for required in ('SKILL.md', 'LICENSE', 'requirements.txt', 'scripts/task_forest.py',
                         'scripts/resource_queue.py', 'scripts/queue_policy.py'):
            assert 'task-forest/' + required in names
        bundle.extractall(tmp_path / 'unpacked')
    assert install.inventory(tmp_path / 'unpacked/task-forest') == install.inventory(install.SOURCE)


def test_unregistered_hook_has_no_side_effects(tmp_path):
    env = dict(os.environ, TASK_FOREST_WORKFLOW_REGISTRY=str(tmp_path / 'absent.json'))
    payload = {'hook_event_name': 'SessionStart', 'cwd': str(tmp_path), 'session_id': 'test-session'}
    result = subprocess.run([sys.executable, '-X', 'utf8', '-B', str(install.SOURCE / 'scripts/codex_hooks.py')],
                            input=json.dumps(payload), env=env, cwd=tmp_path, text=True,
                            capture_output=True, encoding='utf-8', check=True)
    assert json.loads(result.stdout) == {}
    assert not (tmp_path / '.agent-workbench').exists()


def test_workspace_registration_is_isolated_and_protects_queue_upgrade(tmp_path):
    workspace = tmp_path / 'workspace'
    workspace.mkdir()
    registry = tmp_path / 'workflows.json'
    target = tmp_path / 'installed/task-forest'
    state = tmp_path / 'queue'
    env = dict(os.environ, TASK_FOREST_WORKFLOW_REGISTRY=str(registry),
               TASK_FOREST_RESOURCE_DB=str(tmp_path / 'resources.sqlite3'))
    command = [sys.executable, '-X', 'utf8', '-B', str(ROOT / 'tools/install.py'),
               '--skills-dir', str(target.parent), '--workspace', str(workspace), '--state', str(state)]
    first = subprocess.run(command, env=env, capture_output=True, text=True, encoding='utf-8')
    assert first.returncode == 0, first.stdout + first.stderr
    result = json.loads(first.stdout)
    assert result['workflow']['workspace'] == str(workspace.resolve())
    assert json.loads(registry.read_text())['routes'][0]['queueScript'] == str(target / 'scripts/resource_queue.py')
    (target / 'local-edit.txt').write_text('preserve registered installation')
    blocked = subprocess.run([*command, '--replace'], env=env, capture_output=True, text=True, encoding='utf-8')
    assert blocked.returncode == 1
    assert 'drained release/cutover' in blocked.stderr
    assert (target / 'local-edit.txt').exists()

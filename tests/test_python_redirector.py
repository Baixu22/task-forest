"""A venv redirector may identify only its direct, identical Python invocation."""
import os
from pathlib import Path
import sys
from types import SimpleNamespace

import psutil
import pytest
import task_forest_completion as completion


@pytest.mark.skipif(os.name != 'nt', reason='Windows venv redirector')
@pytest.mark.parametrize('change', [None, 'parent', 'arguments', 'executable', 'creation', 'not_a_venv', 'empty'])
def test_redirector_identity_rejects_unrelated_processes(monkeypatch, tmp_path, change):
    monkeypatch.setattr(sys, 'executable', str(tmp_path / 'venv/Scripts/python.exe'))
    monkeypatch.setattr(sys, '_base_executable', str(tmp_path / 'base/python.exe'))
    parent = SimpleNamespace(pid=100, exe=lambda: sys.executable,
                             cmdline=lambda: [sys.executable, '-B', 'task.py'], create_time=lambda: 1000)
    child = SimpleNamespace(pid=101, ppid=lambda: 100, exe=lambda: sys._base_executable,
                            cmdline=lambda: [sys._base_executable, '-B', 'task.py'], create_time=lambda: 1001)
    if change == 'parent':
        child.ppid = lambda: 999
    elif change == 'arguments':
        child.cmdline = lambda: [sys._base_executable, '-B', 'other.py']
    elif change == 'executable':
        child.exe = lambda: str(Path(sys._base_executable).with_name('other.exe'))
    elif change == 'creation':
        child.create_time = lambda: 999
    elif change == 'not_a_venv':
        monkeypatch.setattr(sys, '_base_executable', sys.executable)
    elif change == 'empty':
        parent.cmdline = child.cmdline = lambda: []
    monkeypatch.setattr(psutil, 'Process', lambda pid: {100: parent, 101: child}[pid])
    assert completion.same_python_invocation(101, 100) is (change is None)

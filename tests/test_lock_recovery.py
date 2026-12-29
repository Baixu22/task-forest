import json
import multiprocessing as mp
import os
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import patch

from task_forest import FileLock


def contend(lock_path, ledger, rounds):
    for _ in range(rounds):
        with FileLock(Path(lock_path), timeout=10):
            with open(ledger, 'a', encoding='utf8') as out:
                out.write(f'begin:{os.getpid()}\n')
            time.sleep(0.002)
            with open(ledger, 'a', encoding='utf8') as out:
                out.write(f'end:{os.getpid()}\n')


class LockRecoveryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='tf-recovery-', dir=None)
        self.root = Path(self.temp.name)
        self.lock = self.root / 'lock'

    def tearDown(self):
        self.temp.cleanup()

    def test_reuses_released_zero_byte_file(self):
        self.lock.touch()
        for _ in range(5):
            with FileLock(self.lock, timeout=.2) as owned:
                self.assertEqual(json.loads(owned._bytes(owned.fd))['pid'], os.getpid())
            self.assertEqual(self.lock.stat().st_size, 0)

    def test_safe_delete_denial_does_not_break_release(self):
        with patch.object(Path, 'unlink', side_effect=PermissionError('shim denial')):
            with FileLock(self.lock, timeout=.2):
                pass
            with FileLock(self.lock, timeout=.2):
                pass
        self.assertEqual(self.lock.read_bytes(), b'')

    def test_never_steals_live_owner_even_when_old(self):
        original = json.dumps({'pid': os.getpid(), 'token': 'other-live-owner'})
        self.lock.write_text(original)
        os.utime(self.lock, (0, 0))
        with self.assertRaises(RuntimeError):
            with FileLock(self.lock, timeout=.15, stale_seconds=0):
                self.fail('live owner stolen')
        self.assertEqual(self.lock.read_text(), original)

    def test_recovers_expired_owner_after_pid_reuse(self):
        self.lock.write_text(json.dumps({'pid': os.getpid(), 'token': 'expired-owner', 'started_at': '2000-01-01T00:00:00+00:00'}))
        os.utime(self.lock, (946684800, 946684800))
        with patch.object(FileLock, '_pid_alive', return_value=True), patch.object(FileLock, '_byte_lock_released', return_value=True):
            with FileLock(self.lock, timeout=.2, stale_seconds=0) as owned:
                self.assertEqual(json.loads(owned._bytes(owned.fd))['token'], owned.token)

    def test_recovers_confirmed_dead_owner(self):
        self.lock.write_text(json.dumps({'pid': 999999999, 'token': 'dead'}))
        os.utime(self.lock, (0, 0))
        with FileLock(self.lock, timeout=.2) as owned:
            self.assertEqual(json.loads(owned._bytes(owned.fd))['pid'], os.getpid())

    def test_release_never_erases_replaced_token(self):
        with FileLock(self.lock, timeout=.2) as owned:
            other = json.dumps({'pid': os.getpid(), 'token': 'replacement'}).encode()
            owned._replace(owned.fd, other)
        self.assertEqual(json.loads(self.lock.read_text())['token'], 'replacement')

    def test_cross_process_exclusion_and_reuse(self):
        ledger = self.root / 'events.txt'
        self.lock.touch()
        children = [mp.Process(target=contend, args=(str(self.lock), str(ledger), 15)) for _ in range(4)]
        for child in children:
            child.start()
        for child in children:
            child.join(20)
            self.assertFalse(child.is_alive())
            self.assertEqual(child.exitcode, 0)
        lines = ledger.read_text().splitlines()
        self.assertEqual(len(lines), 120)
        for start, end in zip(lines[::2], lines[1::2]):
            self.assertEqual(start.replace('begin:', ''), end.replace('end:', ''))
        self.assertEqual(self.lock.stat().st_size, 0)


if __name__ == '__main__':
    unittest.main(verbosity=2)

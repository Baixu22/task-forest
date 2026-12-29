"""Local operational repair for the upstream CLI; graph formats stay unchanged."""
from __future__ import annotations

import json
import os
import time
from pathlib import Path
from typing import Any


def harden_file_lock(base: type) -> type:
    class RecoveredFileLock(base):
        def _region(self, fd: int, *, acquire: bool) -> None:
            os.lseek(fd, 0, os.SEEK_SET)
            if os.name == "nt":
                import msvcrt
                msvcrt.locking(fd, msvcrt.LK_NBLCK if acquire else msvcrt.LK_UNLCK, 1)
            else:
                import fcntl
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB if acquire else fcntl.LOCK_UN)

        def _same_path(self, fd: int) -> bool:
            try:
                return os.path.samestat(os.fstat(fd), self.path.stat())
            except OSError:
                return False

        def _bytes(self, fd: int) -> bytes:
            os.lseek(fd, 0, os.SEEK_SET)
            return os.read(fd, os.fstat(fd).st_size)

        def _replace(self, fd: int, raw: bytes) -> None:
            os.lseek(fd, 0, os.SEEK_SET)
            os.ftruncate(fd, 0)
            view = memoryview(raw)
            while view:
                view = view[os.write(fd, view):]
            os.fsync(fd)

        def _claimable(self, fd: int) -> bool:
            raw = self._bytes(fd).decode("utf-8").strip()
            # The byte lock serializes initial creation and released-file reuse.
            if not raw:
                return True
            try:
                metadata = json.loads(raw)
            except (ValueError, UnicodeError):
                metadata = None
            age = max(0.0, time.time() - os.fstat(fd).st_mtime)
            if isinstance(metadata, dict) and metadata.get("started_at"):
                from datetime import datetime, timezone
                try:
                    started = datetime.fromisoformat(metadata["started_at"].replace("Z", "+00:00"))
                    age = max(0.0, (datetime.now(timezone.utc) - started).total_seconds())
                except (TypeError, ValueError):
                    pass
            if not isinstance(metadata, dict):
                return age >= 2.0
            if metadata.get("started_at") and age >= self.stale_seconds and self._byte_lock_released():
                return True
            alive = self._pid_alive(metadata.get("pid"))
            if alive is True:
                return False
            return age >= (2.0 if alive is False else self.stale_seconds)

        def _byte_lock_released(self) -> bool:
            if os.name == "nt":
                import msvcrt
                fd = os.open(str(self.path), os.O_RDWR)
                try:
                    os.lseek(fd, 0, os.SEEK_SET)
                    try:
                        msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
                    except OSError:
                        return False
                    try:
                        os.lseek(fd, 0, os.SEEK_SET)
                        msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
                    except OSError:
                        pass
                    return True
                finally:
                    os.close(fd)
            import fcntl
            with self.path.open("r+b") as stream:
                try:
                    fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except OSError:
                    return False
                fcntl.flock(stream, fcntl.LOCK_UN)
                return True

        def __enter__(self) -> Any:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            deadline = time.monotonic() + self.timeout
            while True:
                fd = None
                locked = False
                try:
                    try:
                        fd = os.open(str(self.path), os.O_CREAT | os.O_EXCL | os.O_RDWR)
                    except FileExistsError:
                        fd = os.open(str(self.path), os.O_RDWR)
                    self._region(fd, acquire=True)
                    locked = True
                    if self._same_path(fd) and self._claimable(fd):
                        from datetime import datetime, timezone
                        raw = json.dumps({"token": self.token, "pid": os.getpid(),
                            "started_at": datetime.now(timezone.utc).isoformat(),
                            "path": str(self.path)}, sort_keys=True).encode("utf-8") + b"\n"
                        self._replace(fd, raw)
                        if self._same_path(fd) and json.loads(self._bytes(fd))["token"] == self.token:
                            self.fd = fd
                            return self
                except (OSError, UnicodeError, ValueError):
                    pass
                finally:
                    if fd is not None and self.fd != fd:
                        if locked:
                            self._region(fd, acquire=False)
                        os.close(fd)
                if time.monotonic() >= deadline:
                    raise RuntimeError(f"无法获得锁：{self.path}；当前锁信息：{self._read_owner_text()}")
                time.sleep(0.05)

        def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
            fd, self.fd = self.fd, None
            if fd is None:
                return
            try:
                if self._same_path(fd):
                    metadata = json.loads(self._bytes(fd))
                    if metadata.get("token") == self.token:
                        # Zero bytes is the released state. No unlink is needed,
                        # including on hosts whose safe-delete shim denies it.
                        self._replace(fd, b"")
            finally:
                self._region(fd, acquire=False)
                os.close(fd)

    return RecoveredFileLock

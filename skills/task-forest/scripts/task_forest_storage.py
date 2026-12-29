"""Write-lock protected graph publication for the installed Task Forest CLI."""

import os
from pathlib import Path
import tempfile
import time


def replace_file(source: Path, destination: Path) -> None:
    """Retry short Windows sharing conflicts with the original staged bytes."""
    for delay in (0.01, 0.02, 0.04, 0.08, 0.16, 0.32):
        try:
            os.replace(source, destination)
            return
        except OSError as error:
            if getattr(error, "winerror", None) not in (5, 32, 33):
                raise
            time.sleep(delay)
    os.replace(source, destination)


def restore(path, previous):
    if previous is None:
        path.unlink(missing_ok=True)
        return
    fd, name = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.tmp.")
    staged = Path(name)
    try:
        with os.fdopen(fd, "wb") as output:
            output.write(previous)
            output.flush()
            os.fsync(output.fileno())
        replace_file(staged, path)
    finally:
        staged.unlink(missing_ok=True)


def publish(write, graph, proposal_write=None):
    """Publish nodes, edges, generation, then the proposal under the writer lock."""
    changed = []
    try:
        for path, data in graph:
            try:
                previous = path.read_bytes()
            except FileNotFoundError:
                previous = None
            write(path, data)
            changed.append((path, previous))
        if proposal_write is not None:
            write(*proposal_write)
    except Exception as error:
        failures = []
        for path, previous in reversed(changed):
            try:
                restore(path, previous)
            except OSError as rollback:
                failures.append(f"{path} ({rollback})")
        if failures:
            raise OSError("Task Forest rollback needs recovery for " + ", ".join(failures)) from error
        raise

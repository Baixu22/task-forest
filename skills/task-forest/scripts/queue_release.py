"""Versioned, verifiable and reversible release manager for the local resource queue.

All operations use explicit local release paths. Cutover never terminates
workload supervisor processes; it pauses admission, stops only the monitor loop
and switches monitor package generation while preserving receipts.
"""
import argparse
import contextlib
import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import time
import uuid

import psutil

from queue_routes import RouteSwitch, verify_active
from task_forest_workflow import connection as read_queue

MIB = 1024 ** 2
SKILL_FILES = tuple(sorted("scripts/" + name for name in
                          ("queue_policy.py", "task_forest_resources.py",
                           "task_forest_workflow.py", "task_forest_delivery.py")))
ALLOWED_SKILL_UPDATES = set(SKILL_FILES)
PRODUCTION_STATE = Path(os.environ.get("RESOURCE_QUEUE_STATE") or Path.cwd() / ".agent-workbench/resource-queue")
ACTOR = "codex/queue-release"


def json_text(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def sha256_bytes(data):
    return hashlib.sha256(data).hexdigest()


def sha256_file(path):
    h = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for chunk in iter(lambda: stream.read(64 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def assert_release_path(path):
    resolved = Path(path).resolve()
    if resolved == Path(resolved.anchor):
        raise ValueError("release artifacts need a dedicated directory: " + str(resolved))
    return resolved


@contextlib.contextmanager
def byte_lock(path, timeout=15.0):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a+b") as stream:
        if os.fstat(stream.fileno()).st_size == 0:
            stream.write(b"0")
            stream.flush()
        deadline = time.monotonic() + timeout
        while True:
            stream.seek(0)
            try:
                if os.name == "nt":
                    import msvcrt
                    msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
                else:
                    import fcntl
                    fcntl.flock(stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except OSError:
                if time.monotonic() >= deadline:
                    raise TimeoutError("lock timeout: " + str(path))
                time.sleep(0.05)
        try:
            yield
        finally:
            stream.seek(0)
            if os.name == "nt":
                import msvcrt
                msvcrt.locking(stream.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl
                fcntl.flock(stream.fileno(), fcntl.LOCK_UN)


def open_db(state):
    db = sqlite3.connect(Path(state).resolve() / "queue.sqlite3", timeout=15, isolation_level=None)
    db.row_factory = sqlite3.Row
    return db


def get_meta(db, key, default=None):
    row = db.execute("SELECT data FROM meta WHERE key=?", (key,)).fetchone()
    return json.loads(row[0]) if row else default


@contextlib.contextmanager
def write_tx(state, lock_timeout=15.0):
    state = Path(state)
    with byte_lock(state / "admission.lock", timeout=lock_timeout):
        db = open_db(state)
        try:
            db.execute("BEGIN IMMEDIATE")
            yield db
            db.execute("COMMIT")
        except BaseException:
            if db.in_transaction:
                db.execute("ROLLBACK")
            raise
        finally:
            db.close()


def put_meta(db, key, value):
    db.execute("INSERT INTO meta(key,data) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET data=excluded.data",
               (key, json_text(value)))


def emit_event(db, kind, subject=None, **data):
    data.setdefault("driven_by", "agent")
    data.setdefault("actor", ACTOR)
    db.execute("INSERT INTO events(at,kind,subject,data) VALUES (?,?,?,?)",
               (time.time(), kind, subject, json_text(data)))


def alive_identity(identity):
    if not identity or not identity.get("pid"):
        return False
    try:
        proc = psutil.Process(int(identity["pid"]))
        created = identity.get("createdAt")
        if created is not None and abs(proc.create_time() - float(created)) >= 0.01:
            return False
        return proc.status() != psutil.STATUS_ZOMBIE
    except psutil.Error:
        return False


def python_payloads(source_dir=None, repo=None, ref=None):
    if repo and ref:
        names = subprocess.check_output(
            ["git", "-C", str(repo), "ls-tree", "-r", "--name-only", ref, "--", "scripts/resource-queue"],
            text=True, timeout=30).splitlines()
        files = {}
        prefix = "scripts/resource-queue/"
        for name in sorted(names):
            if not name.startswith(prefix):
                continue
            base = name[len(prefix):]
            if "/" in base or not base:
                continue
            is_py = base.endswith(".py") and not base.startswith(("test_", "check_"))
            if not is_py and base not in ("README.md", "task-forest-activity.json"):
                continue
            data = subprocess.check_output(["git", "-C", str(repo), "show", f"{ref}:{name}"], timeout=30)
            files[base] = data
        return files
    src = Path(source_dir).resolve()
    files = {}
    for p in sorted(src.glob("*.py")):
        if not p.name.startswith(("test_", "check_")):
            files[p.name] = p.read_bytes()
    for extra in ("README.md", "task-forest-activity.json"):
        p = src / extra
        if p.is_file():
            files[extra] = p.read_bytes()
    return files


def package_hash_for(py_manifest):
    return sha256_bytes(json.dumps(py_manifest, sort_keys=True, separators=(",", ":")).encode("utf-8"))


def build_package(source_dir=None, versions_dir=None, name=None, *, repo=None, ref=None):
    versions_root = assert_release_path(versions_dir)
    versions_root.mkdir(parents=True, exist_ok=True)
    files = python_payloads(source_dir, repo, ref)
    py_manifest = {n: sha256_bytes(b) for n, b in sorted(files.items()) if n.endswith(".py")}
    package_hash = package_hash_for(py_manifest)
    version = name or ("pkg-" + package_hash[:12])
    if not version or "/" in version or "\\" in version or version in (".", ".."):
        raise ValueError("invalid version name")
    target = versions_root / version
    if target.exists():
        manifest_path = target / "release-manifest.json"
        if not manifest_path.is_file():
            raise ValueError("existing version directory lacks manifest: " + str(target))
        existing = json.loads(manifest_path.read_text(encoding="utf-8"))
        if existing.get("packageHash") != package_hash:
            raise ValueError("version already exists with different packageHash: " + str(target))
        for fname, data in files.items():
            if (target / fname).read_bytes() != data:
                raise ValueError("immutable version file differs: " + fname)
        return {"version": version, "path": str(target), "packageHash": package_hash,
                "fileCount": len(files), "reused": True}
    tmp = versions_root / (".tmp-" + version + "-" + uuid.uuid4().hex[:8])
    tmp.mkdir()
    try:
        file_info = {}
        for fname, data in sorted(files.items()):
            (tmp / fname).write_bytes(data)
            file_info[fname] = {"bytes": len(data), "sha256": sha256_bytes(data)}
        manifest = {
            "schemaVersion": 1, "version": version, "packageHash": package_hash,
            "createdAt": time.time(), "driven_by": "agent", "actor": ACTOR,
            "source": str(source_dir) if source_dir else f"{repo}@{ref}",
            "pythonFiles": py_manifest, "files": file_info,
        }
        (tmp / "release-manifest.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(str(tmp), str(target))
    except BaseException:
        shutil.rmtree(tmp, ignore_errors=True)
        raise
    return {"version": version, "path": str(target), "packageHash": package_hash,
            "fileCount": len(files), "reused": False}


def expected_package_hash(pkg_dir):
    pkg_dir = Path(pkg_dir)
    py_manifest = {p.name: sha256_file(p) for p in sorted(pkg_dir.glob("*.py"))
                   if not p.name.startswith(("test_", "check_"))}
    return package_hash_for(py_manifest)


_BACKUP_CHILD_CODE = "\n".join([
    "import json, os, sqlite3, sys",
    "src, dst = sys.argv[1], sys.argv[2]",
    "s = sqlite3.connect(\"file:\" + src + \"?mode=ro\", uri=True, timeout=30)",
    "d = sqlite3.connect(dst, timeout=30)",
    "s.backup(d, pages=-1)",
    "d.commit()",
    # Checkpoint and convert to single-file rollback journal so os.replace of main file
    # never leaves or separates unmerged -wal pages from the backup.
    "d.execute(\"PRAGMA wal_checkpoint(TRUNCATE)\").fetchall()",
    "mode = d.execute(\"PRAGMA journal_mode=DELETE\").fetchone()[0]",
    "d.commit()",
    "d.close()",
    "s.close()",
    "for ext in (\"-wal\", \"-shm\"):",
    "    if os.path.exists(dst + ext): os.unlink(dst + ext)",
    "c = sqlite3.connect(\"file:\" + dst + \"?mode=ro\", uri=True, timeout=30)",
    "ok = c.execute(\"PRAGMA quick_check\").fetchone()[0]",
    "jm = c.execute(\"PRAGMA journal_mode\").fetchone()[0]",
    "c.close()",
    "if ok != \"ok\" or str(jm).lower() != \"delete\": raise RuntimeError(\"quick_check or journal mode failed\")",
    "print(json.dumps({\"quickCheck\": ok, \"journalMode\": jm}))",
])

def _run_backup_child(src_path, tmp_path, timeout_sec):
    # Run backup in a dedicated child process so a wall-clock timeout can terminate
    # ONLY the backup reader (never a monitor or workload) and never touch the source DB.
    proc = subprocess.Popen([sys.executable, "-X", "utf8", "-B", "-c", _BACKUP_CHILD_CODE,
                             str(src_path), str(tmp_path)],
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    try:
        out, err = proc.communicate(timeout=timeout_sec)
    except subprocess.TimeoutExpired:
        proc.kill()
        try:
            proc.wait(timeout=10)
        except Exception:
            pass
        raise TimeoutError(f"online backup exceeded {timeout_sec}s; aborted dedicated backup process only")
    if proc.returncode != 0:
        raise ValueError("online backup failed: " + ((err or out or "")[-200:]))
    return True

def backup_sqlite(src_path, dst_path, timeout_sec=90.0):
    src_path, dst_path = Path(src_path).resolve(), Path(dst_path).resolve()
    dst_path.parent.mkdir(parents=True, exist_ok=True)
    # Use single-step pages=-1 backup (atomic WAL snapshot; never restarts on concurrent writes).
    tmp = dst_path.with_suffix(dst_path.suffix + f".partial-{os.getpid()}-{uuid.uuid4().hex[:6]}")
    t0 = time.monotonic()
    def cleanup_temp():
        for suffix in ("", "-wal", "-shm"):
            Path(str(tmp) + suffix).unlink(missing_ok=True)
    try:
        _run_backup_child(src_path, tmp, timeout_sec)
        if not tmp.is_file() or tmp.stat().st_size == 0:
            raise ValueError("backup child produced no output file")
        # Remove any sidecar WAL/SHM artifacts before atomic rename of the standalone DB file.
        for suffix in ("-wal", "-shm"):
            Path(str(tmp) + suffix).unlink(missing_ok=True)
        os.replace(str(tmp), str(dst_path))
    except BaseException:
        cleanup_temp()
        raise
    return {"path": str(dst_path), "sha256": sha256_file(dst_path), "bytes": dst_path.stat().st_size,
            "seconds": round(time.monotonic() - t0, 3), "method": "sqlite_online_backup_pages_all_subprocess"}


def backup_state(state_dir, out_dir, label="online"):
    state = Path(state_dir).resolve()
    out = assert_release_path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    result = {"label": label, "state": str(state), "driven_by": "agent", "actor": ACTOR,
              "createdAt": time.time(), "queue": backup_sqlite(state / "queue.sqlite3", out / "queue.sqlite3")}
    with contextlib.closing(open_db(state)) as db:
        policy = get_meta(db, "workflow") or {}
    rdb = policy.get("resourceDb")
    if rdb and Path(rdb).is_file():
        result["resources"] = backup_sqlite(rdb, out / "resources.sqlite3")
    (out / "backup-manifest.json").write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    return result


def skill_image(skill_dir):
    files = {}
    for rel in SKILL_FILES:
        path = Path(skill_dir) / rel
        if path.is_symlink() or path.resolve() != path or (path.exists() and not path.is_file()):
            raise ValueError("unexpected skill path: " + rel)
        files[rel] = path.read_bytes() if path.exists() else None
    return files


def backup_skill(skill_dir, backup_dir, package_hash):
    files = skill_image(skill_dir)
    bdir = Path(backup_dir).resolve()
    bdir.mkdir(parents=True, exist_ok=False)
    info = {"packageHash": package_hash}
    for rel, data in files.items():
        name = Path(rel).name
        info[name] = {"present": data is not None}
        if data is not None:
            (bdir / name).write_bytes(data)
            info[name]["sha256"] = sha256_bytes(data)
        else:
            (bdir / (name + ".absent")).touch()
    (bdir / "manifest.json").write_text(json.dumps(info, indent=2), encoding="utf-8")
    if read_skill_backup(bdir, package_hash) != files:
        raise ValueError("skill backup readback mismatch")
    return files


def read_skill_backup(backup_dir, package_hash):
    bdir = Path(backup_dir).resolve()
    info = json.loads((bdir / "manifest.json").read_bytes())
    if not package_hash or info["packageHash"] != package_hash:
        raise ValueError("skill backup package mismatch")
    files = {}
    for rel in SKILL_FILES:
        name = Path(rel).name
        if info[name]["present"] is True:
            data = (bdir / name).read_bytes()
            if sha256_bytes(data) != info[name]["sha256"]:
                raise ValueError("skill backup hash mismatch: " + rel)
            compile(data, rel, "exec")
            files[rel] = data
        elif info[name]["present"] is False and (bdir / (name + ".absent")).is_file():
            files[rel] = None
        else:
            raise ValueError("incomplete skill backup: " + rel)
    return files


def compute_skill_sources(target_pkg, skill_dir, work_dir):
    work_dir = assert_release_path(work_dir)
    work_dir.mkdir(parents=True, exist_ok=True)
    out_json = work_dir / ("skill-sources-" + uuid.uuid4().hex[:8] + ".json")
    code = (
        "import sys, json\n"
        "from pathlib import Path\n"
        "target, skill, out = sys.argv[1], sys.argv[2], sys.argv[3]\n"
        "sys.path.insert(0, target)\n"
        "import install_workflow\n"
        "sources = install_workflow.patched_sources(Path(skill))\n"
        "Path(out).write_text(json.dumps({k: v for k, v in sources.items() if k.startswith('scripts/')}, ensure_ascii=False), encoding='utf-8')\n"
        "print(json.dumps({'ok': True, 'count': len(sources)}))\n"
    )
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1", PYTHONUTF8="1")
    proc = subprocess.run([sys.executable, "-X", "utf8", "-B", "-c", code,
                           str(Path(target_pkg).resolve()), str(Path(skill_dir).resolve()), str(out_json)],
                          cwd=str(Path(target_pkg).resolve()), env=env,
                          capture_output=True, text=True, timeout=60)
    if proc.returncode != 0 or not out_json.is_file():
        out_json.unlink(missing_ok=True)
        tail = (proc.stderr or proc.stdout or "")[-300:]
        raise ValueError("target package skill-source generation failed: " + tail)
    try:
        sources = json.loads(out_json.read_text(encoding="utf-8"))
    finally:
        out_json.unlink(missing_ok=True)
    return sources
def preflight_skill_stage(target_pkg, skill_dir, work_dir, stage_skill=True):
    if not stage_skill:
        return []
    sources = compute_skill_sources(target_pkg, skill_dir, work_dir)
    pending = []
    for rel, content in sorted(sources.items()):
        target_file = Path(skill_dir) / rel
        current = target_file.read_text(encoding="utf-8") if target_file.is_file() else None
        if current == content:
            continue
        if rel not in ALLOWED_SKILL_UPDATES:
            raise ValueError("package would change non-whitelisted skill file " + rel)
        pending.append((rel, content))
    return pending


def stage_skill_files(skill_dir, before, after, written):
    # Restore only files we actually replaced. Never overwrite unrelated edits.
    if skill_image(skill_dir) != before:
        raise ValueError("skill changed during cutover")
    for rel, data in after.items():
        if data == before[rel]:
            continue
        dest = Path(skill_dir) / rel
        tmp = dest.with_suffix(".release-" + uuid.uuid4().hex)
        try:
            if data is not None:
                dest.parent.mkdir(parents=True, exist_ok=True)
                tmp.write_bytes(data)
                if tmp.read_bytes() != data:
                    raise ValueError("skill stage readback failed: " + rel)
            if skill_image(skill_dir)[rel] != before[rel]:
                raise ValueError("concurrent skill edit: " + rel)
            if data is None:
                dest.unlink()
            else:
                os.replace(tmp, dest)
            written.append(rel)
        finally:
            tmp.unlink(missing_ok=True)
    if skill_image(skill_dir) != after:
        raise ValueError("skill readback failed")


def set_drain(state, enabled):
    with write_tx(state) as db:
        put_meta(db, "drain", bool(enabled))
        emit_event(db, "drain_enabled" if enabled else "drain_released")


def running_snapshot(state):
    """Capture all non-terminal ACTIVE queue jobs (running, attention, launching, reserved)."""
    active_statuses = ("reserved", "launching", "running", "attention")
    out = []
    with contextlib.closing(open_db(state)) as db:
        placeholders = ",".join("?" for _ in active_statuses)
        rows = db.execute(f"SELECT id,status,data FROM jobs WHERE status IN ({placeholders})", active_statuses).fetchall()
    for row in rows:
        j = json.loads(row["data"])
        out.append({"id": j["id"], "status": j["status"],
                    "supervisor": j.get("supervisor"), "root": j.get("root"),
                    "expectedSupervisor": alive_identity(j.get("supervisor")),
                    "expectedRoot": alive_identity(j.get("root")),
                    "receiptPath": j.get("receiptPath"),
                    "resourceReceiptPath": (j.get("resourceControl") or {}).get("receiptPath"),
                    "startedAt": j.get("startedAt")})
    return out


def job_status_brief(state, job_id):
    with contextlib.closing(open_db(state)) as db:
        row = db.execute("SELECT status,data FROM jobs WHERE id=?", (job_id,)).fetchone()
    if not row:
        return {"status": "missing"}
    j = json.loads(row["data"])
    return {"status": row["status"], "receiptPath": j.get("receiptPath"),
            "receiptSha256": j.get("receiptSha256"), "exitCode": j.get("exitCode"),
            "supervisorAlive": alive_identity(j.get("supervisor")), "rootAlive": alive_identity(j.get("root"))}


def merge_survival_targets(running_before, running_at_stop):
    """Union of ACTIVE jobs from pre-drain snapshot and post-monitor-stop snapshot.

    Pre-existing jobs keep their pre-stop expectedSupervisor/expectedRoot flags so a
    supervisor lost during the backup/preflight/drain window is never masked. Jobs that
    entered ACTIVE after running_before are included from running_at_stop (late window)
    and are verified again after health check before drain is released.
    Returns (targets_sorted_by_id, late_job_ids_sorted).
    """
    by_id = {item["id"]: dict(item) for item in running_before}
    late = []
    for item in running_at_stop:
        jid = item["id"]
        if jid not in by_id:
            by_id[jid] = dict(item)
            late.append(jid)
    return [by_id[k] for k in sorted(by_id)], sorted(late)


def evaluate_survival_entry(state, item):
    """Verify that a job tracked before cutover kept its supervisor/process or proved receipt.

    - verifiedSettled: job reached a terminal status AND its recorded receipt file exists
      on disk with matching receiptSha256 (never trust status text alone).
    - Otherwise a supervisor that was alive at snapshot must still be alive.
    - If no supervisor was alive at snapshot but root WAS alive (expectedRoot), require
      root still alive OR verifiedSettled.
    - Jobs with neither live supervisor nor live root at snapshot cannot have lost one to
      monitor-only stop (ok=True, recorded transparently).
    """
    brief = job_status_brief(state, item["id"])
    sup_alive = alive_identity(item.get("supervisor"))
    root_alive = alive_identity(item.get("root"))
    settled = brief["status"] in ("completed", "failed", "cancelled", "superseded")
    receipt_verified = False
    if settled and brief.get("receiptPath") and brief.get("receiptSha256"):
        rp = Path(brief["receiptPath"])
        try:
            receipt_verified = bool(rp.is_file() and sha256_file(rp) == brief["receiptSha256"])
        except OSError:
            receipt_verified = False
    verified_settled = bool(settled and receipt_verified)
    exp_sup = bool(item.get("expectedSupervisor"))
    exp_root = bool(item.get("expectedRoot"))
    if verified_settled:
        ok = True
    elif exp_sup:
        ok = sup_alive
    elif exp_root:
        ok = root_alive
    else:
        ok = True
    return {"id": item["id"], "statusBefore": item.get("status"),
            "statusAfterMonitorStop": brief["status"],
            "expectedSupervisor": exp_sup, "expectedRoot": exp_root,
            "supervisorAlive": sup_alive, "rootAlive": root_alive,
            "rootExitedDuringCutover": bool(exp_root and not root_alive),
            "settledNaturally": settled, "verifiedSettled": verified_settled,
            "receiptPath": brief.get("receiptPath"),
            "receiptSha256": brief.get("receiptSha256"), "ok": bool(ok)}


def stop_monitor_clean(state, expected_generation=None, stop_timeout=45.0):
    with write_tx(state) as db:
        monitor = get_meta(db, "monitor")
        if not monitor or (expected_generation and monitor.get("generation") != expected_generation):
            return {"stopped": False, "reason": "generation_mismatch", "monitor": monitor}
        if monitor.get("status") != "stopped":
            put_meta(db, "stopMonitor", monitor["generation"])
            emit_event(db, "monitor_stop_requested", generation=monitor["generation"], actor=ACTOR)
        gen = monitor["generation"]
    deadline = time.time() + stop_timeout
    while time.time() < deadline:
        with contextlib.closing(open_db(state)) as db:
            cur = get_meta(db, "monitor") or {}
        if not alive_identity(cur if cur.get("generation") == gen else monitor):
            try:
                with byte_lock(Path(state) / "monitor.lock", timeout=2.0):
                    pass
                return {"stopped": True, "generation": gen, "previousPid": monitor.get("pid"),
                        "processGone": not alive_identity(monitor)}
            except TimeoutError:
                pass
        time.sleep(0.2)
    raise TimeoutError("monitor did not stop cleanly within timeout: " + gen)


def start_monitor_from_pkg(target_pkg, state, dispatch, interval):
    target = Path(target_pkg).resolve()
    args = [sys.executable, "-X", "utf8", "-B", str(target / "resource_queue.py"), "--state", str(Path(state).resolve()), "start"]
    if dispatch:
        args.append("--dispatch")
    if interval:
        args.extend(["--interval", str(interval)])
    proc = subprocess.run(args, cwd=str(target), capture_output=True, text=True, encoding="utf-8", timeout=60)
    if proc.returncode != 0:
        raise ValueError("monitor start failed: " + (proc.stdout or proc.stderr)[-300:])
    return json.loads(proc.stdout)


def monitor_fresh(monitor):
    limit = max(5, 2 * (monitor.get("intervalSeconds") or 5))
    return bool(monitor.get("status") == "running" and alive_identity(monitor)
                and monitor.get("heartbeatAt") and 0 <= time.time() - monitor["heartbeatAt"] <= limit)


def health_check(state, target_pkg, expected_hash, old_generation, timeout=90.0):
    target = Path(target_pkg).resolve()
    start_deadline = time.time() + timeout
    last = {}
    rqs_path = (target / "resource_queue.py").resolve()
    rfr_path = (target / "failed_run_recovery.py").resolve()
    rqs_sha, rfr_sha = sha256_file(rqs_path), sha256_file(rfr_path)
    while time.time() < start_deadline:
        with contextlib.closing(open_db(state)) as db:
            m = get_meta(db, "monitor") or {}
            snap = get_meta(db, "snapshot") or {}
            gen = m.get("generation")
            errs = 0
            started_at = m.get("startedAt") or 0
            if gen and gen != old_generation and m.get("status") == "running":
                errs = db.execute("SELECT COUNT(*) FROM events WHERE kind='monitor_error' AND at >= ?",
                                  (started_at - 1,)).fetchone()[0]
        last = {"pid": m.get("pid"), "generation": gen, "packageHash": m.get("packageHash"),
                "heartbeatAge": round(time.time() - m.get("heartbeatAt", 0), 3) if m.get("heartbeatAt") else None,
                "monitorErrors": errs}
        rqs = m.get("resourceQueueSource") or {}
        rfr = m.get("recoverySource") or {}
        source_ok = (Path(rqs.get("path") or "___").resolve() == rqs_path and rqs.get("sha256") == rqs_sha
                     and Path(rfr.get("path") or "___").resolve() == rfr_path and rfr.get("sha256") == rfr_sha)
        pkg_ok = True
        if m.get("packageHash") is not None:
            pkg_ok = (m.get("packageHash") == expected_hash)
        snap_errors = (snap.get("resources") or {}).get("errors") or []
        snap_fresh = bool(snap.get("observedAt") and started_at and snap["observedAt"] >= started_at - 0.5
                          and snap.get("validUntil", 0) >= time.time() and not snap_errors
                          and (snap.get("monitor") or {}).get("generation") == gen)
        if (gen and gen != old_generation and source_ok and pkg_ok and snap_fresh
                and errs == 0 and monitor_fresh(m)):
            return {"healthy": True, "generation": gen, "pid": m["pid"], "packageHash": m.get("packageHash"),
                    "resourceQueueSource": rqs, "recoverySource": rfr,
                    "heartbeatAt": m.get("heartbeatAt"), "monitorFresh": True}
        time.sleep(0.25)
    raise TimeoutError("monitor health check timed out: " + json_text(last))


def cutover(state_dir, target_pkg, *, rollback_pkg=None, rollback_skill_from=None,
            backup_dir=None, skill_dir=None, stage_skill=True, resume=True,
            do_backup=True, do_migrate=True, health_timeout=90.0, stop_timeout=45.0,
            registry_path=None, legacy_script=None, expected_legacy_sha256=None,
            expected_entry_sha256=None, expected_registry_sha256=None, expected_target_hash=None):
    """Switch a monitor and its pinned local routes. Unregistered rehearsals need no route arguments."""
    t0 = time.monotonic()
    state = Path(state_dir).resolve()
    target = Path(target_pkg).resolve()
    with contextlib.closing(open_db(state)) as db:
        policy = get_meta(db, "workflow") or {}
        config = get_meta(db, "config") or {}
        old_monitor = get_meta(db, "monitor") or {}
        previous_drain = get_meta(db, "drain", False)
        previous_pin = get_meta(db, "routePin")
    skill_dir = Path(skill_dir or (Path(policy["forestScript"]).resolve().parent.parent if policy.get("forestScript")
                                      else Path(os.path.expanduser("~")) / ".codex/skills/task-forest")).resolve()
    dispatch = bool(old_monitor.get("dispatch", True))
    interval = old_monitor.get("intervalSeconds") or config.get("intervalSeconds", 5)
    old_pkg = Path(rollback_pkg or Path(old_monitor.get("resourceQueueSource", {}).get("path") or target).resolve().parent).resolve()
    old_gen = old_monitor.get("generation")

    stamp = time.strftime("%Y%m%d-%H%M%S") + "-" + uuid.uuid4().hex[:6]
    receipts_dir = state / "release-receipts"
    receipts_dir.mkdir(parents=True, exist_ok=True)
    receipt_path = receipts_dir / f"{stamp}-cutover.json"
    bdir = assert_release_path(backup_dir) if backup_dir else assert_release_path(state / "backups" / f"cutover-{stamp}")
    work_dir = assert_release_path(bdir / "work")

    result = {"driven_by": "agent", "actor": ACTOR, "startedAt": time.time(), "ok": False, "rolledBack": False,
              "state": str(state), "oldGeneration": old_gen, "oldPackage": str(old_pkg),
              "targetPackage": str(target),
              "dispatch": dispatch, "intervalSeconds": interval, "previousDrain": previous_drain,
              "receiptPath": str(receipt_path), "skillDir": str(skill_dir)}

    running_before = running_snapshot(state)
    result["runningBefore"] = running_before

    # 1-2. Backups, preflight and online migration before touching monitor/skill.
    routes = None
    skill_before = skill_after = None
    staged = []
    try:
        if not (target / "resource_queue.py").is_file():
            raise ValueError("target package lacks resource_queue.py")
        for p in target.glob("*.py"):
            compile(p.read_bytes(), str(p), "exec")
        expected_hash = result["targetPackageHash"] = expected_package_hash(target)
        route_args = (registry_path, legacy_script, expected_legacy_sha256, expected_entry_sha256,
                      expected_registry_sha256, expected_target_hash)
        production = state == PRODUCTION_STATE.resolve()
        if production:
            if not do_backup or not do_migrate or (not stage_skill and not rollback_skill_from):
                raise ValueError("production requires online backup, migration and a matched skill release")
            if (not Path(policy["resourceDb"]).is_file()
                    or skill_dir != Path(policy["forestScript"]).resolve().parent.parent):
                raise ValueError("production workflow database or skill mismatch")
        if previous_pin is not None:
            current = verify_active(state, policy, old_monitor)
            if any(previous_pin.get(key) != current[key] for key in ("packageHash", "program", "registry")):
                raise ValueError("installed route pin mismatch")
        if production or policy or (state / "ENTRY.json").exists() or any(v is not None for v in route_args):
            if not all(route_args):
                raise ValueError("registered cutover requires --registry, --legacy-script, --expected-legacy-sha256, "
                                 "--expected-entry-sha256, --expected-registry-sha256 and --expected-target-hash")
            routes = RouteSwitch(state, target, old_pkg, policy, old_monitor, bdir / "routes",
                                 registry_path=registry_path, legacy_script=legacy_script, production=production,
                                 expected_entry_sha256=expected_entry_sha256, expected_registry_sha256=expected_registry_sha256,
                                 expected_legacy_sha256=expected_legacy_sha256, expected_target_hash=expected_target_hash)
            result["routes"] = routes.receipt
            _save_receipt(receipt_path, result)
        if do_backup:
            result["backup"] = backup_state(state, bdir, label="pre-cutover")
        if ((stage_skill or rollback_skill_from) and not production and
                (state.parent == state.parent.parent or state.parent not in skill_dir.parents
                 or skill_dir == (Path.home() / ".codex/skills/task-forest").resolve())):
            raise ValueError("isolated skill must stay under the rehearsal root")
        if stage_skill and rollback_skill_from:
            raise ValueError("use --no-stage-skill with --restore-skill-from")
        if stage_skill or rollback_skill_from:
            result["skillBackup"] = str(bdir / "skill")
            skill_before = backup_skill(skill_dir, result["skillBackup"], expected_package_hash(old_pkg))
        pending = preflight_skill_stage(target, skill_dir, work_dir, stage_skill=stage_skill)
        if skill_before is not None:
            skill_after = (read_skill_backup(rollback_skill_from, expected_hash) if rollback_skill_from
                           else {**skill_before, **{rel: data.encode("utf-8") for rel, data in pending}})
            result["skillFilesToUpdate"] = [k for k in skill_before if skill_before[k] != skill_after[k]]
        if do_migrate:
            mp = subprocess.run([sys.executable, "-X", "utf8", "-B", str(target / "resource_queue.py"),
                                 "--state", str(state), "status"], cwd=str(target),
                                capture_output=True, text=True, encoding="utf-8", timeout=120)
            if mp.returncode != 0:
                raise ValueError("schema pre-migration failed: " + (mp.stderr or mp.stdout)[-180:])
            with contextlib.closing(open_db(state)) as db:
                result["schemaUserVersion"] = db.execute("PRAGMA user_version").fetchone()[0]
    except Exception as pre_err:
        result.update(ok=False, failedBeforeStop=True,
                      error=f"{type(pre_err).__name__}: {str(pre_err)[-240:]}",
                      finishedAt=time.time(), durationSec=round(time.monotonic() - t0, 3))
        _save_receipt(receipt_path, result)
        return result

    def finish_drain(generation, rollback=False):
        if skill_before is not None and skill_image(skill_dir) != (skill_before if rollback else skill_after):
            raise ValueError("skill files changed before resume")
        clear = bool(resume and not previous_drain)
        if routes is None:
            if clear:
                set_drain(state, False)
            return clear
        with write_tx(state) as db:
            monitor = get_meta(db, "monitor") or {}
            if (monitor.get("generation") != generation or not monitor_fresh(monitor)
                    or not get_meta(db, "drain") or get_meta(db, "workflow") != policy):
                raise ValueError("queue generation, drain or workflow changed before release")
            if rollback:
                routes.verify_restored(monitor)
            else:
                routes.verify(monitor)
                _save_receipt(receipt_path, result)
            if clear:
                put_meta(db, "drain", False)
                emit_event(db, "drain_released", generation=generation)
        return clear

    drained = stopped = False
    stop_gen = old_gen
    try:
        # 3. Drain + stop request inside the shared admission lock (blocks old monitor reserve/tx).
        deadline = time.monotonic() + 30.0
        while True:
            with byte_lock(state / "admission.lock", timeout=5.0):
                db = open_db(state)
                try:
                    db.execute("BEGIN IMMEDIATE")
                    critical = db.execute("SELECT COUNT(*) FROM jobs WHERE status IN ('reserved','launching')").fetchone()[0]
                    if critical == 0:
                        cur_monitor = get_meta(db, "monitor") or {}
                        cur_gen = cur_monitor.get("generation")
                        if routes is not None:
                            if (not old_gen or cur_gen != old_gen or not monitor_fresh(cur_monitor)
                                    or get_meta(db, "routePin") != previous_pin
                                    or get_meta(db, "workflow") != policy or get_meta(db, "drain", False) != previous_drain):
                                raise ValueError("queue generation, drain or workflow changed during preflight")
                            routes.preflight(cur_monitor)
                        put_meta(db, "drain", True)
                        if cur_gen and cur_monitor.get("status") == "running":
                            put_meta(db, "stopMonitor", cur_gen)
                            emit_event(db, "monitor_stop_requested", generation=cur_gen, reason="cutover", actor=ACTOR)
                        emit_event(db, "drain_enabled", reason="cutover", actor=ACTOR)
                        db.execute("COMMIT")
                        drained = True
                        stop_gen = cur_gen or old_gen
                        break
                    db.execute("ROLLBACK")
                except BaseException:
                    if db.in_transaction:
                        db.execute("ROLLBACK")
                    raise
                finally:
                    db.close()
            if time.monotonic() >= deadline:
                raise TimeoutError("reserved/launching window did not settle within drain window")
            time.sleep(0.25)

        # 4. Confirm monitor loop process exits while supervisors survive.
        stop_res = stop_monitor_clean(state, expected_generation=stop_gen, stop_timeout=stop_timeout)
        result["monitorStop"] = stop_res
        if not stop_res.get("stopped"):
            raise ValueError("monitor generation changed during cutover")
        stopped = True

        running_at_stop = running_snapshot(state)
        survival_targets, late_ids = merge_survival_targets(running_before, running_at_stop)
        result["survivalCoverage"] = {
            "preDrainSnapshotIds": sorted(j["id"] for j in running_before),
            "atMonitorStopSnapshotIds": sorted(j["id"] for j in running_at_stop),
            "lateStartedJobIds": late_ids,
            "unionJobIds": [t["id"] for t in survival_targets],
        }
        survival = [evaluate_survival_entry(state, item) for item in survival_targets]
        result["runningJobSurvival"] = survival
        if any(not s["ok"] for s in survival):
            raise ValueError("one or more running jobs lost supervisor/root after monitor-only stop")

        # 5. Switch only the drained queue's entry points and start its new monitor.
        if routes is not None:
            with write_tx(state) as db:
                if (not get_meta(db, "drain") or get_meta(db, "workflow") != policy
                        or (get_meta(db, "monitor") or {}).get("generation") != stop_gen):
                    raise ValueError("queue changed before route installation")
                routes.install()
                put_meta(db, "routePin", {"packageHash": expected_hash, "program": str(target / "resource_queue.py"),
                                          "registry": str(routes.paths["registry"])})
            _save_receipt(receipt_path, result)
        if skill_before is not None:
            result["skillStaged"] = staged
            stage_skill_files(skill_dir, skill_before, skill_after, staged)
        start_info = start_monitor_from_pkg(target, state, dispatch, interval)
        result["startResponse"] = {"started": start_info.get("started"), "pid": (start_info.get("monitor") or {}).get("pid")}
        health = health_check(state, target, expected_hash, old_gen, timeout=health_timeout)
        result["health"] = health
        result["newGeneration"] = health["generation"]
        result["packageHash"] = health.get("packageHash") or expected_hash

        # Re-verify union survival AFTER health check and BEFORE clearing drain so neither
        # late-window jobs nor supervisors lost during new-monitor startup escape checks.
        survival_final = [evaluate_survival_entry(state, item) for item in survival_targets]
        result["runningJobSurvivalFinal"] = survival_final
        if any(not s["ok"] for s in survival_final):
            raise ValueError("one or more active jobs failed survival verification before drain release")

        # 6. Release drain to resume admission (or honor previous drain state).
        result["runningAfterCutover"] = [dict(job_status_brief(state, j["id"]), id=j["id"]) for j in survival_targets]
        result["drainCleared"] = finish_drain(health["generation"])
    except Exception as error:
        result["error"] = f"{type(error).__name__}: {str(error)[-260:]}"
        if not drained:
            result.update(failedBeforeStop=True, finishedAt=time.time(), durationSec=round(time.monotonic() - t0, 3))
            _save_receipt(receipt_path, result)
            return result
        if not stopped:
            try:
                with write_tx(state) as db:
                    cur_m = get_meta(db, "monitor") or {}
                    if cur_m.get("generation") == old_gen and cur_m.get("status") == "running" and alive_identity(cur_m):
                        put_meta(db, "stopMonitor", None)
                        if not previous_drain:
                            put_meta(db, "drain", False)
                        result["failedBeforeStop"] = True
                    elif cur_m.get("generation") != old_gen:
                        result["failedBeforeStop"] = True
            except Exception as restore_err:
                result["preStopRestoreError"] = str(restore_err)[:200]
            if result.get("failedBeforeStop"):
                result.update(finishedAt=time.time(), durationSec=round(time.monotonic() - t0, 3))
                _save_receipt(receipt_path, result)
                return result
        rb = {"attempted": True, "fromGeneration": stop_gen if stopped else old_gen}
        try:
            cur_gen = None
            with contextlib.closing(open_db(state)) as db:
                cur_m = get_meta(db, "monitor") or {}
                cur_gen = cur_m.get("generation")
            if cur_gen and cur_gen != old_gen and alive_identity(cur_m):
                if routes is not None and Path((cur_m.get("resourceQueueSource") or {}).get("path", "")) != target / "resource_queue.py":
                    raise ValueError("unexpected monitor during rollback")
                if not stop_monitor_clean(state, expected_generation=cur_gen, stop_timeout=30.0).get("stopped"):
                    raise ValueError("monitor changed during rollback")
            if routes is not None:
                try:
                    with write_tx(state) as db:
                        routes.restore()
                        put_meta(db, "routePin", previous_pin)
                except Exception as restore_err:
                    rb["routeRestoreError"] = str(restore_err)[:300]
            if staged:
                intermediate = {**skill_before, **{k: skill_after[k] for k in staged}}
                stage_skill_files(skill_dir, intermediate, skill_before, [])
            if routes is not None:
                routes.check_rollback_package()
            rb_start = start_monitor_from_pkg(old_pkg, state, dispatch, interval)
            rb_health = health_check(state, old_pkg, expected_package_hash(old_pkg), cur_gen, timeout=health_timeout)
            rb.update(started=rb_start.get("started"), health=rb_health, generation=rb_health["generation"])
            if rb.get("routeRestoreError"):
                raise ValueError(rb["routeRestoreError"])
            rb["drainCleared"] = finish_drain(rb_health["generation"], rollback=True)
            rb["ok"] = True
        except Exception as rb_err:
            rb.update(ok=False, error=f"{type(rb_err).__name__}: {rb_err}"[:300])
        result.update(ok=False, rolledBack=bool(rb.get("ok")), rollback=rb,
                      finishedAt=time.time(), durationSec=round(time.monotonic() - t0, 3))
    else:
        # Once admission resumes a receipt write failure cannot safely undo the live release.
        result.update(ok=True, rolledBack=False, finishedAt=time.time(), durationSec=round(time.monotonic() - t0, 3))
    _save_receipt(receipt_path, result)
    return result


def _save_receipt(path, value):
    tmp = Path(path).with_suffix(".json.partial")
    tmp.write_text(json.dumps(value, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(str(tmp), str(path))


def rehearse(target_pkg, baseline_pkg, work_dir):
    """Run an isolated real-process rehearsal of upgrade, survival, fault rollback and rollback."""
    work = assert_release_path(work_dir)
    prod = PRODUCTION_STATE.resolve()
    if work == prod or prod in work.parents:
        raise ValueError("rehearsal work dir must be isolated from production queue state")
    if work.exists():
        raise ValueError("rehearsal work dir must not already exist (use a fresh path): " + str(work))
    work.mkdir(parents=True)
    t0 = time.monotonic()
    report = {"driven_by": "agent", "actor": ACTOR, "workDir": str(work), "checks": [], "ok": False}

    def check(name, ok, detail=None):
        report["checks"].append({"name": name, "ok": bool(ok), "detail": detail})
        if not ok:
            raise AssertionError(f"{name} failed: {str(detail)[:240]}")

    real_skill = Path.home() / ".codex/skills/task-forest"
    iso_skill = work / "skill"
    shutil.copytree(real_skill, iso_skill)
    base_sources = compute_skill_sources(baseline_pkg, iso_skill, work)
    for rel in SKILL_FILES:
        if rel in base_sources:
            (iso_skill / rel).write_text(base_sources[rel], encoding="utf-8", newline="\n")
        elif (iso_skill / rel).exists() and Path(rel).name == "queue_policy.py":
            (iso_skill / rel).unlink()

    ws = work / "ws"
    ws.mkdir()
    registry = work / "registry.json"
    registry.write_text(json.dumps({"schemaVersion": 1, "routes": []}), encoding="utf-8")
    env = dict(os.environ, TASK_FOREST_WORKFLOW_REGISTRY=str(registry), PYTHONUTF8="1",
               TEMP=str(work), TMP=str(work), TMPDIR=str(work))
    state = work / "state"

    def qcli(pkg, *args, timeout=60):
        r = subprocess.run([sys.executable, "-X", "utf8", "-B", str(Path(pkg) / "resource_queue.py"),
                            "--state", str(state), *args], cwd=str(ws), env=env,
                           capture_output=True, text=True, encoding="utf-8", timeout=timeout)
        if r.returncode != 0:
            raise ValueError(f"queue cli {list(args)[:3]} failed: {(r.stderr or r.stdout)[-240:]}")
        return json.loads(r.stdout)

    try:
        qcli(baseline_pkg, "init", "--policy", str(_write_json(work / "policy.json",
            {"maxRunning": 3, "cpuSlots": 4, "intervalSeconds": 1, "maxCpuPercent": 100,
             "minFreeMiB": 0, "minCommitFreeMiB": 0, "minDiskFreeMiB": 0})))
        start_base = qcli(baseline_pkg, "start", "--dispatch", "--interval", "1", timeout=40)
        check("baseline_started", start_base.get("started") is True, start_base)

        tick_file = work / "ticks.log"
        script = ("import pathlib,time\n"
                  f"p=pathlib.Path(r'{tick_file}')\n"
                  "for i in range(48):\n"
                  "    with p.open('a', encoding='utf-8') as f: f.write(str(i)+'\\n')\n"
                  "    time.sleep(0.25)\n")
        spec1 = _write_json(work / "job-long.json", {
            "id": "rehearse-long-job", "owner": "agent/rehearse", "threadId": "rehearse-session",
            "cwd": str(ws), "argv": [sys.executable, "-X", "utf8", "-B", "-c", script],
            "maxSeconds": 60, "resources": {"memoryMiB": 128, "commitMiB": 128, "cpuSlots": 1, "diskMiB": 32, "heavy": False}})
        qcli(baseline_pkg, "enqueue", "--file", str(spec1), timeout=30)
        deadline = time.time() + 25
        while time.time() < deadline:
            st = job_status_brief(state, "rehearse-long-job")
            ticks = tick_file.read_text().splitlines() if tick_file.exists() else []
            if st["status"] == "running" and len(ticks) >= 4:
                break
            time.sleep(0.25)
        before_jobs = running_snapshot(state)
        check("long_job_running_before_cutover", len(before_jobs) == 1 and before_jobs[0]["id"] == "rehearse-long-job",
              before_jobs)

        fwd = cutover(state, target_pkg, rollback_pkg=baseline_pkg, backup_dir=work / "backups/fwd",
                      skill_dir=iso_skill, resume=True, health_timeout=60)
        check("forward_cutover_ok", fwd["ok"] is True, fwd.get("error"))
        check("supervisors_survived_monitor_stop",
              all(s["ok"] for s in fwd.get("runningJobSurvival", [])) and len(fwd.get("runningJobSurvival", [])) == 1,
              fwd.get("runningJobSurvival"))
        gen1 = fwd["newGeneration"]
        base_ticks = len(tick_file.read_text().splitlines())
        time.sleep(1.2)
        after_ticks = len(tick_file.read_text().splitlines())
        check("payload_kept_writing_ticks_across_cutover", after_ticks > base_ticks,
              {"before": base_ticks, "after": after_ticks})

        # Prove two small light profile jobs run concurrently on the new package.
        out_a, out_b = work / "light-a.out", work / "light-b.out"
        mark_a, mark_b = work / "light-ready-a", work / "light-ready-b"
        # Two-party barrier: worker prelaunch process probing can skew start times under load;
        # hold until both payloads are alive and keep a 1.0s overlap window (5x the 0.2s poll).
        light_script = (
            "import pathlib,time,sys\n"
            "mark,peer,out=map(pathlib.Path, sys.argv[1:4])\n"
            "mark.write_text('ready', encoding='utf-8')\n"
            "t0=time.monotonic()\n"
            "while not peer.is_file() and time.monotonic()-t0 < 20:\n"
            "    time.sleep(0.05)\n"
            "if not peer.is_file():\n"
            "    raise SystemExit(7)\n"
            "time.sleep(1.0)\n"
            "out.write_text('done', encoding='utf-8')\n"
        )
        qa = qcli(target_pkg, "submit", "--id", "rehearse-light-a", "--session-id", "rehearse-session",
                  "--worktree", str(ws), "--memory-mib", "128", "--profile", "light", "--max-seconds", "60",
                  "--", sys.executable, "-X", "utf8", "-B", "-c", light_script, str(mark_a), str(mark_b), str(out_a), timeout=30)
        qb = qcli(target_pkg, "submit", "--id", "rehearse-light-b", "--session-id", "rehearse-session",
                  "--worktree", str(ws), "--memory-mib", "128", "--profile", "light", "--max-seconds", "60",
                  "--", sys.executable, "-X", "utf8", "-B", "-c", light_script, str(mark_b), str(mark_a), str(out_b), timeout=30)
        check("submit_profile_light_derives_non_heavy",
              qa["resources"]["heavy"] is False and qb["resources"]["heavy"] is False,
              {"aHeavy": qa["resources"]["heavy"], "bHeavy": qb["resources"]["heavy"]})
        saw_both_running = False
        deadline = time.time() + 35
        while time.time() < deadline:
            sa, sb = job_status_brief(state, "rehearse-light-a"), job_status_brief(state, "rehearse-light-b")
            if sa["status"] == "running" and sb["status"] == "running":
                saw_both_running = True
                break
            time.sleep(0.2)
        check("two_light_jobs_run_concurrently", saw_both_running,
              {"a": job_status_brief(state, "rehearse-light-a")["status"],
               "b": job_status_brief(state, "rehearse-light-b")["status"]})
        deadline = time.time() + 25
        while time.time() < deadline:
            sa, sb = job_status_brief(state, "rehearse-light-a"), job_status_brief(state, "rehearse-light-b")
            if sa["status"] in ("completed", "failed") and sb["status"] in ("completed", "failed"):
                break
            time.sleep(0.25)
        sa, sb = job_status_brief(state, "rehearse-light-a"), job_status_brief(state, "rehearse-light-b")
        check("two_light_jobs_completed_exit0",
              sa["status"] == "completed" and sb["status"] == "completed"
              and out_a.is_file() and out_b.is_file(), {"a": sa, "b": sb})

        deadline = time.time() + 30
        while time.time() < deadline:
            st = job_status_brief(state, "rehearse-long-job")
            if st["status"] in ("completed", "failed"):
                break
            time.sleep(0.25)
        st = job_status_brief(state, "rehearse-long-job")
        check("long_job_completed_with_verified_exit0", st["status"] == "completed" and st["exitCode"] == 0, st)
        receipt = json.loads(Path(st["receiptPath"]).read_text(encoding="utf-8"))
        check("long_job_receipt_matches_hash",
              receipt["status"] == "completed" and receipt["exitCode"] == 0
              and sha256_file(st["receiptPath"]) == st["receiptSha256"],
              {"receiptStatus": receipt.get("status")})

        bad_pkg = work / "bad-target"
        shutil.copytree(target_pkg, bad_pkg)
        rq_text = (bad_pkg / "resource_queue.py").read_text(encoding="utf-8")
        fault_hook = (
            "def _injected_sample_failure(store):\n"
            "    raise RuntimeError('injected sample failure after monitor start')\n\n\n"
        )
        assert rq_text.count("def main():") == 1
        (bad_pkg / "resource_queue.py").write_text(rq_text.replace("def main():", fault_hook + "sample = _injected_sample_failure\n\ndef main():", 1), encoding="utf-8", newline="\n")
        fail_cut = cutover(state, bad_pkg, rollback_pkg=baseline_pkg, backup_dir=work / "backups/fault",
                           skill_dir=iso_skill, resume=True, health_timeout=10)
        check("faulty_cutover_auto_rolled_back", fail_cut.get("ok") is False and fail_cut.get("rolledBack") is True,
              {"error": fail_cut.get("error"), "rollbackOk": fail_cut.get("rollback", {}).get("ok")})
        post_fault = qcli(baseline_pkg, "status", timeout=30)
        check("monitor_healthy_on_baseline_after_fault",
              post_fault.get("monitor", {}).get("status") == "running" and post_fault.get("fresh") is True,
              {"status": post_fault.get("monitor", {}).get("status"), "fresh": post_fault.get("fresh")})

        rb = cutover(state, baseline_pkg, rollback_pkg=target_pkg,
                     rollback_skill_from=fwd["skillBackup"], backup_dir=work / "backups/rb",
                     skill_dir=iso_skill, stage_skill=False, resume=True, health_timeout=60)
        check("explicit_rollback_ok", rb["ok"] is True and skill_image(iso_skill) == read_skill_backup(
            fwd["skillBackup"], expected_package_hash(baseline_pkg)), rb.get("error"))
        spec2 = _write_json(work / "job-post-rb.json", {
            "id": "post-rollback-job", "owner": "agent/rehearse", "threadId": "rehearse-session",
            "cwd": str(ws), "argv": [sys.executable, "-X", "utf8", "-B", "-c", "print('after-rollback')"],
            "maxSeconds": 30, "resources": {"memoryMiB": 128, "commitMiB": 128, "cpuSlots": 1, "diskMiB": 32, "heavy": False}})
        qcli(baseline_pkg, "enqueue", "--file", str(spec2), timeout=30)
        deadline = time.time() + 25
        while time.time() < deadline:
            st2 = job_status_brief(state, "post-rollback-job")
            if st2["status"] in ("completed", "failed"):
                break
            time.sleep(0.25)
        check("post_rollback_job_completed", st2["status"] == "completed" and st2["exitCode"] == 0, st2)
        report["cutoverSummary"] = {
            "forwardGeneration": gen1,
            "faultyCutoverRollbackGeneration": fail_cut.get("rollback", {}).get("generation"),
            "finalBaselineGeneration": rb.get("health", {}).get("generation"),
        }
        report["ok"] = True
        report["durationSec"] = round(time.monotonic() - t0, 3)
    except Exception as error:
        report.update(ok=False, error=f"{type(error).__name__}: {str(error)[-260:]}", durationSec=round(time.monotonic() - t0, 3))
    finally:
        try:
            with contextlib.closing(open_db(state)) as db:
                m = get_meta(db, "monitor")
            if m:
                stop_monitor_clean(state, expected_generation=m.get("generation"), stop_timeout=20)
        except Exception as e:
            report["cleanupError"] = str(e)[:200]
    (work / "rehearsal-report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    return report


def _write_json(path, obj):
    Path(path).write_text(json.dumps(obj, ensure_ascii=False, indent=2), encoding="utf-8")
    return path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="cmd", required=True)
    p_pkg = sub.add_parser("package")
    p_pkg.add_argument("--source")
    p_pkg.add_argument("--repo")
    p_pkg.add_argument("--ref")
    p_pkg.add_argument("--versions-dir", required=True)
    p_pkg.add_argument("--name")

    p_bak = sub.add_parser("backup")
    p_bak.add_argument("--state", default=str(PRODUCTION_STATE))
    p_bak.add_argument("--out-dir", required=True)

    p_cut = sub.add_parser("cutover")
    p_cut.add_argument("--state", default=str(PRODUCTION_STATE))
    p_cut.add_argument("--target", required=True)
    p_cut.add_argument("--rollback-to")
    p_cut.add_argument("--restore-skill-from")
    p_cut.add_argument("--backup-dir")
    p_cut.add_argument("--skill-dir")
    p_cut.add_argument("--no-stage-skill", action="store_true")
    p_cut.add_argument("--no-resume", action="store_true")
    p_cut.add_argument("--no-backup", action="store_true")
    p_cut.add_argument("--no-migrate", action="store_true")
    p_cut.add_argument("--health-timeout", type=float, default=90.0)
    p_cut.add_argument("--stop-timeout", type=float, default=45.0)
    routes = p_cut.add_argument_group("registered queue routes (supply all six together)")
    routes.add_argument("--registry", help="Absolute path of the active Task Forest workflow registry")
    routes.add_argument("--legacy-script", help="Absolute path to the workspace's old resource_queue.py")
    routes.add_argument("--expected-legacy-sha256", help="SHA256 of the old script before replacement")
    routes.add_argument("--expected-entry-sha256", help="SHA256 of the current state/ENTRY.json")
    routes.add_argument("--expected-registry-sha256", help="SHA256 of the current workflow registry")
    routes.add_argument("--expected-target-hash", help="Reviewed packageHash of the target release")

    p_rh = sub.add_parser("rehearse")
    p_rh.add_argument("--target", required=True)
    p_rh.add_argument("--baseline", required=True)
    p_rh.add_argument("--work-dir", required=True)

    p_st = sub.add_parser("status")
    p_st.add_argument("--state", default=str(PRODUCTION_STATE))
    p_st.add_argument("--verify-routes", action="store_true", help="Verify ENTRY, legacy script, registry and monitor package")

    args = parser.parse_args()
    if args.cmd == "package":
        res = build_package(args.source, args.versions_dir, args.name, repo=args.repo, ref=args.ref)
    elif args.cmd == "backup":
        res = backup_state(args.state, args.out_dir, label="cli-backup")
    elif args.cmd == "cutover":
        res = cutover(args.state, args.target, rollback_pkg=args.rollback_to,
                      rollback_skill_from=args.restore_skill_from, backup_dir=args.backup_dir,
                      skill_dir=args.skill_dir, stage_skill=not args.no_stage_skill,
                      resume=not args.no_resume, do_backup=not args.no_backup, do_migrate=not args.no_migrate,
                      health_timeout=args.health_timeout, stop_timeout=args.stop_timeout,
                      registry_path=args.registry, legacy_script=args.legacy_script,
                      expected_legacy_sha256=args.expected_legacy_sha256, expected_entry_sha256=args.expected_entry_sha256,
                      expected_registry_sha256=args.expected_registry_sha256, expected_target_hash=args.expected_target_hash)
    elif args.cmd == "rehearse":
        res = rehearse(args.target, args.baseline, args.work_dir)
    else:
        with contextlib.closing(read_queue(args.state)) as db:
            m = get_meta(db, "monitor") or {}
            policy = get_meta(db, "workflow") or {}
            drain = get_meta(db, "drain", False)
            pin = get_meta(db, "routePin")
            ver = db.execute("PRAGMA user_version").fetchone()[0]
            counts = {r[0]: r[1] for r in db.execute("SELECT status, COUNT(*) FROM jobs GROUP BY status").fetchall()}
        res = {"monitor": {k: m.get(k) for k in ("pid", "createdAt", "generation", "status", "dispatch",
                                                 "heartbeatAt", "packageHash", "resourceQueueSource")},
               "monitorAlive": alive_identity(m), "heartbeatAgeSec": round(time.time() - m["heartbeatAt"], 3) if m.get("heartbeatAt") else None,
               "drain": drain, "userVersion": ver, "jobCounts": counts,
               "driven_by": "agent", "actor": ACTOR}
        if args.verify_routes:
            if not monitor_fresh(m):
                raise ValueError("queue monitor is not running or heartbeat is stale")
            res["routes"] = verify_active(args.state, policy, m)
            if not pin or any(pin.get(k) != res["routes"][k] for k in ("program", "registry", "packageHash")):
                raise ValueError("monitor route pin mismatch")
    print(json_text(res))
    if args.cmd in ("cutover", "rehearse") and not res.get("ok"):
        sys.exit(1)


if __name__ == "__main__":
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    try:
        main()
    except (ValueError, KeyError, TypeError, OSError, sqlite3.Error, TimeoutError, subprocess.SubprocessError) as error:
        print(json_text({"ok": False, "error": str(error), "driven_by": "agent", "actor": ACTOR}))
        sys.exit(1)

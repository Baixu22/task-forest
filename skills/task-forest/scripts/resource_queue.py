"""Persistent local resource admission and process observations. All CLI results are JSON."""

import argparse
import contextlib
import ctypes
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
import subprocess
import sys
import tempfile
import time
import uuid

import psutil
import threading
import queue_policy

# Resolve the queue's verifier before loading the registered Forest changes sys.path.
import failed_run_recovery
import task_forest_completion as completion
import claim_continuity as claims
import continuation_batch
import workflow_control
import task_forest_workflow
from task_forest_workflow import attempt_facts, task_id as workflow_task_id, terminal_timestamp, verify_resource_receipt, view as workflow_view

if os.name == "nt":
    from windows_processes import process_snapshot


MIB = 1024 ** 2
ACTIVE = {"reserved", "launching", "running", "attention"}
TERMINAL = {"completed", "failed", "cancelled", "superseded"}
PRELAUNCH_TRANSIENT = {"task_forest_memory", "physical_memory", "commit_headroom", "disk_headroom",
                      "cpu_pressure", "cpu_slots", "running_slots", "heavy_slot", "completion_slot", "exclusive_resource", "owner_slots"}
ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,119}$")
HEAVY_PATTERN = re.compile(
    r"playwright.+test|vitest.+run|vite.+build|build-openclaw|bundle-openclaw|"
    r"collect-p6|run-typecheck|typecheck|rsi-(?:isolated|library|supplemental|derived|calibration)|"
    r"g5-test-review|admitted-run|run-remaining-e2e|run-task-e2e|run-validation|"
    r"task_forest[.]py.+(?:init|export|proposal-apply)", re.I)
PREVIOUS_PROCESSES = {}
PREVIOUS_AT = None
POLICY_DEFAULTS = {"lightMemoryMiB": 768, "mediumMemoryMiB": 2048, "launchReserveMiB": 512,
                   "agingSeconds": 300, "maxQueueSeconds": 21600,
                   "ownerSlots": 0, "stallSeconds": 180, "timeoutGraceSeconds": 60}
SCHEMA_VERSION = 3


def json_text(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def is_resource_queue_controller(name, command):
    """Identify the queue's own CLI so payload arguments are not treated as workload."""
    if (name or "").lower() not in {"python.exe", "pythonw.exe", "python", "pythonw", "python3"}:
        return False
    controller = os.path.normcase(os.path.realpath(__file__))
    for argument in command:
        if not argument or argument.startswith("-"):
            continue
        try:
            if os.path.normcase(os.path.realpath(argument)) == controller:
                return True
        except (OSError, TypeError, ValueError):
            continue
    return False

def is_heavy_process(name, command):
    normalized_name = (name or "unknown").lower()
    if normalized_name in {"tsgo.exe", "cargo.exe", "rustc.exe", "electron.exe", "tsgo", "cargo", "rustc", "electron"}:
        return True
    if normalized_name in {"node.exe", "python.exe", "pythonw.exe", "uv.exe", "node", "python", "python3", "pythonw", "uv"}:
        if is_resource_queue_controller(normalized_name, command):
            return False
        return bool(HEAVY_PATTERN.search(" ".join(command)))
    return False

def read_json(path):
    return json.loads(Path(path).read_text(encoding="utf-8-sig"))


def digest(path):
    h = hashlib.sha256()
    with Path(path).open("rb") as stream:
        # ponytail: small blocks avoid low-memory failures while hashing large artifacts.
        for block in iter(lambda: stream.read(64 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def recovery_source():
    path = Path(failed_run_recovery.__file__).resolve()
    if path != Path(__file__).resolve().with_name("failed_run_recovery.py"):
        raise ValueError(f"unexpected failed_run_recovery module: {path}")
    return {"path": str(path), "sha256": digest(path)}


RECOVERY_SOURCE = recovery_source()


def resource_queue_source():
    path = Path(__file__).resolve()
    return {"path": str(path), "sha256": digest(path)}


RESOURCE_QUEUE_SOURCE = resource_queue_source()
PACKAGE = queue_policy.package(Path(__file__).resolve().parent)
PACKAGE_HASH = queue_policy.package_hash(PACKAGE)


def atomic_json(path, value):
    path = Path(path)
    temporary = path.with_name(path.name + ".tmp-" + uuid.uuid4().hex)
    try:
        temporary.write_text(json_text(value) + "\n", encoding="utf-8")
        for attempt in range(4):
            try:
                os.replace(temporary, path)
                break
            except PermissionError:
                if attempt == 3:
                    raise
                time.sleep(0.03)
    finally:
        if temporary.exists():
            temporary.unlink()


def identity(pid):
    process = psutil.Process(pid)
    return {"pid": pid, "createdAt": process.create_time()}


def matches(process, expected):
    return bool(process and expected and process["pid"] == expected["pid"]
                and process.get("createdAt") is not None and expected.get("createdAt") is not None
                and abs(process["createdAt"] - expected["createdAt"]) < 0.001)


def alive(expected):
    if not expected:
        return False
    try:
        return matches(identity(expected["pid"]), expected) and (os.name == "nt" or psutil.Process(expected["pid"]).status() != psutil.STATUS_ZOMBIE)
    except psutil.NoSuchProcess:
        return False
    except psutil.AccessDenied:
        return True


class MemoryStatus(ctypes.Structure):
    _fields_ = [("length", ctypes.c_ulong), ("load", ctypes.c_ulong)] + [
        (name, ctypes.c_ulonglong) for name in
        ("totalPhys", "availPhys", "totalPageFile", "availPageFile",
         "totalVirtual", "availVirtual", "availExtendedVirtual")]


def memory_status():
    if os.name == "nt":
        status = MemoryStatus()
        status.length = ctypes.sizeof(status)
        kernel = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel.GlobalMemoryStatusEx.argtypes = [ctypes.POINTER(MemoryStatus)]
        kernel.GlobalMemoryStatusEx.restype = ctypes.c_int
        if status.length != 64 or not kernel.GlobalMemoryStatusEx(ctypes.byref(status)):
            raise ctypes.WinError(ctypes.get_last_error())
        return {"totalBytes": status.totalPhys, "freeBytes": status.availPhys,
                "commitLimitBytes": status.totalPageFile, "commitFreeBytes": status.availPageFile,
                "method": "GlobalMemoryStatusEx.ullAvailPhys/ullAvailPageFile"}
    memory, swap = psutil.virtual_memory(), psutil.swap_memory()
    return {"totalBytes": memory.total, "freeBytes": memory.available,
            "commitLimitBytes": memory.total + swap.total,
            "commitFreeBytes": memory.available + swap.free,
            "method": "psutil.available + swap.free (non-Windows estimate)"}


def probe(config, disk_paths=()):
    global PREVIOUS_PROCESSES, PREVIOUS_AT
    cpu = psutil.cpu_percent(interval=0.15)
    now = time.time()
    processes, errors = {}, []
    if os.name == "nt":
        entries = process_snapshot()
    else:
        entries = []
        for process in psutil.process_iter(["pid", "ppid", "name", "create_time", "memory_info", "cpu_times", "status", "io_counters"], ad_value=None):
            info = process.info
            if info["create_time"] is None or info["status"] == psutil.STATUS_ZOMBIE:
                continue
            times, memory, io = info["cpu_times"], info["memory_info"], info["io_counters"]
            entries.append({"pid": info["pid"], "parentPid": info["ppid"], "name": info["name"], "createdAt": info["create_time"],
                            "rssBytes": memory.rss if memory else 0, "commitBytes": memory.rss if memory else 0,
                            "cpuSeconds": times.user + times.system if times else 0,
                            "readBytes": io.read_bytes if io else 0, "writeBytes": io.write_bytes if io else 0})
    for item in entries:
        name = (item["name"] or "unknown").lower()
        heavy = name in {"tsgo.exe", "cargo.exe", "rustc.exe", "electron.exe", "tsgo", "cargo", "rustc", "electron"}
        # Classify each process by its own identity. Descendants such as git.exe or
        # cmd.exe of a heavy job are never marked heavy by ancestry alone.
        if name in {"node.exe", "python.exe", "pythonw.exe", "uv.exe", "node", "python", "python3", "uv"}:
            try:
                process = psutil.Process(item["pid"])
                if matches(identity(item["pid"]), item):
                    heavy = is_heavy_process(name, process.cmdline())
            except psutil.NoSuchProcess:
                continue
            except psutil.AccessDenied:
                errors.append({"code": "workload_identity_unreadable", "pid": item["pid"], "name": item["name"]})
        item.update(cpuPercent=None, heavy=heavy, identityAvailable=item["createdAt"] is not None)
        previous = PREVIOUS_PROCESSES.get(item["pid"])
        if matches(previous, item) and PREVIOUS_AT and now > PREVIOUS_AT:
            item["cpuPercent"] = round(max(0, item["cpuSeconds"] - previous["cpuSeconds"]) / (now - PREVIOUS_AT) * 100, 2)
        processes[item["pid"]] = item
    PREVIOUS_PROCESSES, PREVIOUS_AT = processes, now
    disks = {}
    paths = {config["tempPath"], *disk_paths}
    if os.name == "nt":
        paths.add(Path(sys.executable).anchor)
    for path in paths:
        try:
            usage = psutil.disk_usage(path)
            disks[str(Path(path).resolve())] = {"freeBytes": usage.free, "totalBytes": usage.total}
        except OSError as error:
            errors.append({"code": "disk_probe_failed", "path": str(path), "detail": str(error)})
    return {"observedAt": now, "cpuPercent": cpu, "logicalCpus": psutil.cpu_count(),
            "memory": memory_status(), "disks": disks, "errors": errors, "_processes": processes}


def descendants(parents, processes):
    """A Windows parent PID may now belong to a process younger than its child."""
    children = {}
    for p in processes.values():
        children.setdefault(p["parentPid"], []).append(p)
    pending = list(parents.items())
    seen = set(parents)
    while pending:
        parent, created = pending.pop()
        if created is None:
            continue
        for child in children.get(parent, ()):
            pid, born = child["pid"], child["createdAt"]
            if pid not in seen and born is not None and born >= created:
                seen.add(pid)
                pending.append((pid, born))
                yield pid


def members(root, known, processes, job_pids=None):
    # An empty kernel list is definitive even when an old observation is still alive.
    if job_pids is not None:
        return [processes[pid] for pid in sorted(set(job_pids) & processes.keys())
                if processes[pid]["createdAt"] is not None
                and (not root or processes[pid]["createdAt"] >= root["createdAt"] - 0.001)]
    selected = set()
    for expected in [root, *known]:
        if expected and matches(processes.get(expected["pid"]), expected):
            selected.add(expected["pid"])
    parents = {pid: processes[pid]["createdAt"] for pid in selected}
    if root and root["pid"] not in processes:
        parents[root["pid"]] = root["createdAt"]
    selected.update(descendants(parents, processes))
    return [processes[pid] for pid in sorted(selected)]


def observed_members(job, processes):
    if job.get("processTracking") == "windows_job" and alive(job.get("supervisor")):
        # Only the worker owns the Job Object. Never extend its last sample by PPID.
        identities = [job.get("root"), *job.get("liveProcesses", [])]
        pids = {p["pid"] for p in identities if p and matches(processes.get(p["pid"]), p)}
        return [processes[pid] for pid in sorted(pids)]
    return members(job.get("root"), job.get("processes", []), processes)


def update_observation(record, tree):
    seen = {(p["pid"], p["createdAt"]) for p in record.get("processes", [])}
    for p in tree:
        if (p["pid"], p["createdAt"]) not in seen:
            record.setdefault("processes", []).append({"pid": p["pid"], "createdAt": p["createdAt"], "name": p["name"]})
    values = {"rssMiB": round(sum(p["rssBytes"] for p in tree) / MIB, 3),
              "commitMiB": round(sum(p.get("commitBytes", p["rssBytes"]) for p in tree) / MIB, 3), "processCount": len(tree),
              "cpuPercent": round(sum(p["cpuPercent"] or 0 for p in tree), 2),
              "cpuSecondsObserved": round(sum(p["cpuSeconds"] for p in tree), 3),
              "readBytesObserved": sum(p["readBytes"] for p in tree), "writeBytesObserved": sum(p["writeBytes"] for p in tree)}
    peaks = record.setdefault("peaks", {})
    for key, value in values.items():
        peaks[key] = max(peaks.get(key, 0), value)
    record["currentUsage"] = values
    record["liveProcesses"] = [{k: p[k] for k in ("pid", "createdAt", "name")} for p in tree]


def frozen_errors(bindings):
    errors = []
    for binding in bindings:
        try:
            if digest(binding["path"]) != binding["sha256"].lower():
                errors.append({"code": "binding_changed", "path": binding["path"]})
        except FileNotFoundError:
            errors.append({"code": "binding_missing", "path": binding["path"]})
        except OSError as error:
            errors.append({"code": "binding_unreadable", "path": binding["path"], "detail": str(error)})
    return errors


def legacy_state(path):
    if not path:
        return {"enabled": False, "active": False, "errors": [], "requests": []}
    try:
        central_path = Path(path)
        for attempt in range(3):
            central_bytes = central_path.read_bytes()
            central = json.loads(central_bytes.decode("utf-8-sig"))
            if central.get("schema") != "G4ValidationWindow/v1" or type(central.get("activeGrantReturned")) is not bool:
                raise ValueError("central schema or activeGrantReturned is invalid")
            queue_path = Path(central["currentReadyQueue"])
            if not queue_path.is_absolute():
                queue_path = central_path.parent / queue_path
            queue_bytes = queue_path.read_bytes()
            queue_sha = hashlib.sha256(queue_bytes).hexdigest()
            if queue_sha != central["currentReadyQueueSha256"]:
                raise ValueError("currentReadyQueueSha256 mismatch")
            if central_path.read_bytes() == central_bytes:
                break
        else:
            raise ValueError("central window changed during read")
        queue = json.loads(queue_bytes.decode("utf-8-sig"))
        active = central.get("activeGrantReturned") is not True
        active = active and bool(central.get("activeGrant") or central.get("activeGrantSha256"))
        errors = []
        if active:
            grant_path = central.get("activeGrant") or central.get("activeGrantPath")
            if not grant_path or digest(grant_path) != central.get("activeGrantSha256"):
                errors.append({"code": "active_grant_hash_mismatch"})
        requests = []
        for position, row in enumerate(queue.get("requests", [])):
            status = str(row.get("status", "unknown"))
            if row.get("grantable") is not True and not status.startswith(("ready", "granted", "pending", "active", "running")):
                continue
            bindings = []
            for name in ("minimumFreeBytes", "minimumFreeCommitBytes"):
                if type(row.get(name, 0)) is not int or row.get(name, 0) < 0:
                    raise ValueError("invalid legacy resource threshold: " + name)
            for prefix in ("plan", "driver", "request", "ready", "dispatcher", "sourceReconciliation"):
                if row.get(prefix + "Path") and row.get(prefix + "Sha256"):
                    bindings.append({"path": row[prefix + "Path"], "sha256": row[prefix + "Sha256"]})
            requests.append({"name": row.get("name"), "status": status, "position": position,
                             "owner": row.get("owner"), "threadId": row.get("receivingThread"),
                             "grantable": row.get("grantable", False), "candidate": row.get("candidate"),
                             "minimumFreeBytes": row.get("minimumFreeBytes", 0),
                             "minimumCommitFreeBytes": row.get("minimumFreeCommitBytes", 0),
                             "requireNoHeavy": row.get("requireNoHeavy", False),
                             "maximumWindowSeconds": row.get("maximumWindowSeconds"),
                             "bindings": bindings, "bindingErrors": frozen_errors(bindings), "dispatchAuthority": "original-coordinator"})
        return {"enabled": True, "readOnly": True, "centralPath": str(central_path),
                "centralSha256": hashlib.sha256(central_bytes).hexdigest(), "queuePath": str(queue_path),
                "queueSha256": queue_sha, "revision": queue.get("queueRevision"),
                "owner": central.get("owner"), "active": active, "activeGrant": central.get("activeGrant"),
                "activeGrantStatus": central.get("activeGrantStatus"), "readyOrder": queue.get("readyOrder", []),
                "errors": errors, "requests": requests}
    except (OSError, ValueError, KeyError, TypeError) as error:
        return {"enabled": True, "readOnly": True, "active": True,
                "errors": [{"code": "legacy_unsettled", "detail": str(error)}], "requests": []}


class Store:
    def __init__(self, path):
        self._rollback_actions = None
        self.path = Path(path).resolve()
        self.path.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(self.path / "queue.sqlite3", timeout=15, isolation_level=None)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        tables = {row[0] for row in self.db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        version = self.db.execute("PRAGMA user_version").fetchone()[0]
        if version < SCHEMA_VERSION or "job_index" not in tables or "meta" not in tables:
            self._migrate_schema()
        else:
            self.db.execute("INSERT OR IGNORE INTO meta VALUES ('config', ?)", (json_text(self._default_config()),))

    def _default_config(self):
        return {"maxRunning": 1, "cpuSlots": max(1, (psutil.cpu_count(logical=False) or 2) - 1),
                "minFreeMiB": 512, "minCommitFreeMiB": 512, "minDiskFreeMiB": 2048,
                "maxCpuPercent": 85, "intervalSeconds": 5, "sampleRetention": 720,
                "reservationSeconds": 120, "tempPath": tempfile.gettempdir(),
                "legacyPath": None}

    def _migrate_schema(self):
        defaults = self._default_config()
        # Transaction 1: sidecar job_index table, triggers and backfill. jobs stays 4 columns
        # so legacy positional INSERT INTO jobs VALUES (?,?,?,?) remains valid.
        with self.transaction():
            for ddl in (
                "CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, data TEXT NOT NULL)",
                "CREATE TABLE IF NOT EXISTS jobs (id TEXT PRIMARY KEY, status TEXT NOT NULL, created REAL NOT NULL, data TEXT NOT NULL)",
                "CREATE TABLE IF NOT EXISTS tracked (id TEXT PRIMARY KEY, data TEXT NOT NULL)",
                "CREATE TABLE IF NOT EXISTS events (seq INTEGER PRIMARY KEY AUTOINCREMENT, at REAL NOT NULL, kind TEXT NOT NULL, subject TEXT, data TEXT NOT NULL)",
                "CREATE TABLE IF NOT EXISTS samples (seq INTEGER PRIMARY KEY AUTOINCREMENT, at REAL NOT NULL, data TEXT NOT NULL)",
            ):
                self.db.execute(ddl)
            self.db.execute("INSERT OR IGNORE INTO meta VALUES ('config', ?)", (json_text(defaults),))
            for ddl in (
                """CREATE TABLE IF NOT EXISTS job_index (
                    job_id TEXT PRIMARY KEY, task_id TEXT NOT NULL DEFAULT '',
                    session_id TEXT NOT NULL DEFAULT '', status TEXT NOT NULL DEFAULT '',
                    owner TEXT NOT NULL DEFAULT '', created REAL NOT NULL)""",
                "CREATE INDEX IF NOT EXISTS ji_task_created ON job_index(task_id, created DESC, job_id)",
                "CREATE INDEX IF NOT EXISTS ji_session_created ON job_index(session_id, created DESC, job_id)",
                "CREATE INDEX IF NOT EXISTS ji_created ON job_index(created DESC, job_id)",
                """CREATE TRIGGER IF NOT EXISTS rq_ji_ins AFTER INSERT ON jobs BEGIN
                    INSERT OR REPLACE INTO job_index(job_id, task_id, session_id, status, owner, created)
                    VALUES (NEW.id, COALESCE(NULLIF(json_extract(NEW.data,'$.taskId'),''), (SELECT CAST(j2.value AS TEXT) FROM json_each(json_extract(NEW.data,'$.argv')) j1 JOIN json_each(json_extract(NEW.data,'$.argv')) j2 ON j2.key = j1.key + 1 WHERE j1.value = '--task-id' LIMIT 1), ''), COALESCE(NULLIF(json_extract(NEW.data,'$.recipientSessionId'),''), NULLIF(json_extract(NEW.data,'$.threadId'),''), ''), NEW.status,
                            COALESCE(json_extract(NEW.data,'$.owner'), ''), NEW.created);
                END""",
                """CREATE TRIGGER IF NOT EXISTS rq_ji_upd AFTER UPDATE ON jobs BEGIN
                    UPDATE job_index SET
                        task_id = CASE WHEN COALESCE(json_extract(NEW.data,'$.taskId'),'') <> '' THEN json_extract(NEW.data,'$.taskId') ELSE COALESCE(NULLIF(task_id, ''), (SELECT CAST(j2.value AS TEXT) FROM json_each(json_extract(NEW.data,'$.argv')) j1 JOIN json_each(json_extract(NEW.data,'$.argv')) j2 ON j2.key = j1.key + 1 WHERE j1.value = '--task-id' LIMIT 1), '') END,
                        session_id = COALESCE(NULLIF(json_extract(NEW.data,'$.recipientSessionId'),''), NULLIF(json_extract(NEW.data,'$.threadId'),''), ''), status = NEW.status,
                        owner = COALESCE(json_extract(NEW.data,'$.owner'), ''), created = NEW.created
                    WHERE job_id = NEW.id;
                    INSERT OR IGNORE INTO job_index(job_id, task_id, session_id, status, owner, created)
                    VALUES (NEW.id, COALESCE(NULLIF(json_extract(NEW.data,'$.taskId'),''), (SELECT CAST(j2.value AS TEXT) FROM json_each(json_extract(NEW.data,'$.argv')) j1 JOIN json_each(json_extract(NEW.data,'$.argv')) j2 ON j2.key = j1.key + 1 WHERE j1.value = '--task-id' LIMIT 1), ''), COALESCE(NULLIF(json_extract(NEW.data,'$.recipientSessionId'),''), NULLIF(json_extract(NEW.data,'$.threadId'),''), ''), NEW.status,
                            COALESCE(json_extract(NEW.data,'$.owner'), ''), NEW.created);
                END""",
                """CREATE TRIGGER IF NOT EXISTS rq_ji_del AFTER DELETE ON jobs BEGIN
                    DELETE FROM job_index WHERE job_id = OLD.id;
                END""",
            ):
                self.db.execute(ddl)
            last_rowid = 0
            while True:
                rows = self.db.execute(
                    """SELECT j.rowid, j.data, j.status, j.created FROM jobs j
                       LEFT JOIN job_index ji ON ji.job_id = j.id
                       WHERE ji.job_id IS NULL AND j.rowid > ? ORDER BY j.rowid LIMIT 1000""",
                    (last_rowid,)).fetchall()
                if not rows:
                    break
                batch = []
                for rowid, data, status, created in rows:
                    job = json.loads(data)
                    batch.append((job["id"], workflow_task_id(job) or "",
                                  job.get("recipientSessionId") or job.get("threadId") or "",
                                  status, job.get("owner") or "", created))
                self.db.executemany("INSERT OR REPLACE INTO job_index VALUES (?,?,?,?,?,?)", batch)
                last_rowid = rows[-1][0]
        # Transaction 2: indexes. Use bounded memory sort to keep write lock hold short.
        self.db.execute("PRAGMA temp_store=MEMORY")
        self.db.execute("PRAGMA synchronous=NORMAL")
        try:
            with self.transaction():
                for ddl in (
                    "CREATE INDEX IF NOT EXISTS rq_status ON jobs(status,created,id)",
                    "CREATE INDEX IF NOT EXISTS rq_task ON jobs(json_extract(data,'$.taskId'),created DESC,id DESC)",
                    "CREATE INDEX IF NOT EXISTS rq_ev_subj ON events(subject,seq)",
                ):
                    self.db.execute(ddl)
                self.db.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")
        finally:
            self.db.execute("PRAGMA synchronous=FULL")
            self.db.execute("PRAGMA temp_store=DEFAULT")

    def close(self):
        self.db.close()

    @contextlib.contextmanager
    def transaction(self):
        with admission_lock(self):
            self.db.execute("BEGIN IMMEDIATE")
            self._rollback_actions = []
            try:
                yield
                self.db.execute("COMMIT")
            except BaseException:
                errors = []
                try:
                    if self.db.in_transaction:
                        self.db.execute("ROLLBACK")
                except BaseException as error:
                    errors.append(str(error))
                for restore in reversed(self._rollback_actions):
                    try:
                        restore()
                    except BaseException as error:
                        errors.append(str(error))
                if errors:
                    atomic_json(self.path / "admission-recovery.json", {"driven_by": "agent",
                        "actor": "resource-queue", "errors": errors, "at": time.time()})
                    raise ValueError("Transaction compensation requires recovery: " + "; ".join(errors))
                raise
            finally:
                self._rollback_actions = None

    def on_rollback(self, restore):
        if self._rollback_actions is None or not self.db.in_transaction:
            raise ValueError("Compensation requires the target queue's active write transaction")
        self._rollback_actions.append(restore)

    def get(self, key, default=None):
        row = self.db.execute("SELECT data FROM meta WHERE key=?", (key,)).fetchone()
        value = json.loads(row[0]) if row else default
        return {**POLICY_DEFAULTS, **value} if key == "config" and value else value

    def put(self, key, data):
        self.db.execute("INSERT INTO meta VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET data=excluded.data", (key, json_text(data)))

    def event(self, kind, subject=None, **data):
        data.setdefault("driven_by", "agent")
        data.setdefault("actor", "resource-queue")
        self.db.execute("INSERT INTO events(at,kind,subject,data) VALUES (?,?,?,?)", (time.time(), kind, subject, json_text(data)))

    def jobs(self, unfinished=False):
        query = "SELECT data FROM jobs"
        if unfinished:
            query += " WHERE status IN ('queued','reserved','launching','running','attention')"
        return [json.loads(row[0]) for row in self.db.execute(query + " ORDER BY created,id")]

    def job(self, job_id):
        row = self.db.execute("SELECT data FROM jobs WHERE id=?", (job_id,)).fetchone()
        if not row:
            raise ValueError("unknown job: " + job_id)
        return json.loads(row[0])

    def scheduling_jobs(self):
        jobs = self.jobs(unfinished=True)
        needed = {dep for j in jobs for dep in j["dependsOn"]} - {j["id"] for j in jobs}
        for dep in needed:
            row = self.db.execute("SELECT id,status FROM jobs WHERE id=?", (dep,)).fetchone()
            if row:
                jobs.append({"id": row[0], "status": row[1]})
        return jobs

    def save_job(self, job):
        existing = self.db.execute("SELECT data FROM jobs WHERE id=?", (job["id"],)).fetchone()
        if existing and json.loads(existing[0]) == job:
            return
        job["updatedAt"] = time.time()
        self.db.execute("UPDATE jobs SET status=?,data=? WHERE id=?", (job["status"], json_text(job), job["id"]))
        self.db.execute("INSERT OR REPLACE INTO job_index(job_id, task_id, session_id, status, owner, created) VALUES (?,?,?,?,?,?)",
                        (job["id"], workflow_task_id(job) or "",
                         job.get("recipientSessionId") or job.get("threadId") or "",
                         job["status"], job.get("owner") or "", job.get("createdAt") or time.time()))

    def events(self, limit=20):
        return [{"seq": r[0], "at": r[1], "kind": r[2], "subject": r[3], **json.loads(r[4])}
                for r in self.db.execute("SELECT seq,at,kind,subject,data FROM events ORDER BY seq DESC LIMIT ?", (limit,))][::-1]


def integer(value, name, low=0, high=1000000):
    if type(value) is not int or not low <= value <= high:
        raise ValueError(f"{name} must be an integer in [{low}, {high}]")
    return value


def configure(store, updates):
    config = store.get("config")
    if set(updates) - set(config):
        raise ValueError("unknown policy keys: " + ",".join(set(updates) - set(config)))
    config.update(updates)
    for key in set(config) - {"legacyPath", "tempPath"}:
        integer(config[key], key, 1 if key in {"cpuSlots", "maxRunning", "intervalSeconds", "sampleRetention", "reservationSeconds", "agingSeconds", "stallSeconds", "lightMemoryMiB"} else 0)
    if config["mediumMemoryMiB"] < config["lightMemoryMiB"]:
        raise ValueError("mediumMemoryMiB must be at least lightMemoryMiB")
    if not 1 <= config["maxCpuPercent"] <= 100 or config["intervalSeconds"] > 60:
        raise ValueError("maxCpuPercent must be 1..100; intervalSeconds must be 1..60")
    config["tempPath"] = str(Path(config["tempPath"]).resolve())
    Path(config["tempPath"]).mkdir(parents=True, exist_ok=True)
    if config["legacyPath"]:
        config["legacyPath"] = str(Path(config["legacyPath"]).resolve())
    with store.transaction():
        store.put("config", config)
        store.event("configured", policy=config)
    return config


def enqueue(store, spec, *, cli=False):
    job_id = spec.get("id", "")
    if not isinstance(job_id, str) or not ID_PATTERN.fullmatch(job_id):
        raise ValueError("id must be 1..120 ASCII letters, digits, dots, underscores or hyphens")
    if not isinstance(spec.get("owner"), str) or not spec["owner"].strip():
        raise ValueError("owner is required")
    argv = spec.get("argv")
    if argv is not None and (not isinstance(argv, list) or not argv or any(not isinstance(a, str) or not a or "\0" in a for a in argv)):
        raise ValueError("argv must be a nonempty string array")
    cwd = str(Path(spec.get("cwd", os.getcwd())).resolve())
    if not Path(cwd).is_dir():
        raise ValueError("cwd must exist")
    resources = {"memoryMiB": 256, "commitMiB": 256, "cpuSlots": 1, "diskMiB": 64, "heavy": False, "exclusive": []}
    if set(spec.get("resources", {})) - set(resources):
        raise ValueError("unknown resource keys")
    resources.update(spec.get("resources", {}))
    for key in ("memoryMiB", "commitMiB", "cpuSlots", "diskMiB"):
        integer(resources[key], key, 1 if key == "cpuSlots" else 0)
    if type(resources["heavy"]) is not bool or not isinstance(resources["exclusive"], list) or any(not isinstance(k, str) or not k for k in resources["exclusive"]):
        raise ValueError("heavy must be boolean; exclusive must be a string array")
    config = store.get("config")
    if "commitMiB" not in spec.get("resources", {}):
        resources["commitMiB"] = resources["memoryMiB"]
    profile = queue_policy.profile(spec, resources, config, bool(store.get("workflow")), HEAVY_PATTERN, cli=cli)
    dependencies = spec.get("dependsOn", [])
    if not isinstance(dependencies, list) or any(not isinstance(d, str) or not ID_PATTERN.fullmatch(d) or d == job_id for d in dependencies):
        raise ValueError("dependsOn must contain other job ids")
    bindings = []
    for binding in spec.get("bindings", []):
        binding = {"path": binding} if isinstance(binding, str) else dict(binding)
        binding["path"] = str(Path(binding["path"]).resolve())
        if "sha256" not in binding:
            binding["sha256"] = digest(binding["path"])
        if not re.fullmatch(r"[a-fA-F0-9]{64}", binding["sha256"]):
            raise ValueError("binding sha256 must contain 64 hex characters")
        bindings.append(binding)
    errors = frozen_errors(bindings)
    if errors:
        raise ValueError(json_text(errors))
    now = time.time()
    job = {"id": job_id, "owner": spec["owner"], "threadId": spec.get("threadId"), "title": spec.get("title", job_id),
           "argv": argv, "cwd": cwd, "resources": resources, "dependsOn": dependencies,
           "profile": profile, "requestedResources": dict(resources),
           "autoHeavy": profile == "auto" and "heavy" not in spec.get("resources", {}),
           "maxQueueSeconds": integer(spec.get("maxQueueSeconds", config["maxQueueSeconds"]), "maxQueueSeconds", 0),
           "timeoutGraceSeconds": integer(spec.get("timeoutGraceSeconds", config["timeoutGraceSeconds"]), "timeoutGraceSeconds"),
           "stallSeconds": config["stallSeconds"],
           "priority": integer(spec.get("priority", 5), "priority", 0, 9),
           "maxSeconds": integer(spec.get("maxSeconds", 3600), "maxSeconds", 1, 604800),
           "bindings": bindings, "status": "queued", "createdAt": now, "updatedAt": now,
           "driven_by": "agent", "processes": [], "peaks": {}, "waitReasons": []}
    if spec.get("compactMemoryMiB") is not None:
        if spec.get("completionIntent") or not argv or not store.get("workflow"):
            raise ValueError("compact profile requires a managed payload")
        job["compactMemoryMiB"] = integer(spec["compactMemoryMiB"], "compactMemoryMiB", 1, resources["memoryMiB"] - 1)
        job["degradeAfterSeconds"] = integer(spec.get("degradeAfterSeconds", 300), "degradeAfterSeconds")
    for field in ("taskId", "claimWorktree", "untrackedReason", "executionCandidate", "completionIntent", "supersedes", "batchId"):
        if spec.get(field):
            job[field] = spec[field]
    if spec.get("claimEpoch") is not None:
        job["claimEpoch"] = integer(spec["claimEpoch"], "claimEpoch", 1)
    with store.transaction():
        policy = store.get("workflow")
        if (job.get("completionIntent") or job.get("supersedes") or job.get("batchId") or "claimEpoch" in job) and not policy:
            raise ValueError("claim mutations require a registered Task Forest workflow")
        if policy:
            if not argv:
                raise ValueError("managed workflow requires argv; submit the command instead of attaching it later")
            owner, errors = workflow_control.binding(job, policy)
            if errors:
                raise ValueError(json_text(errors))
            job.update(owner)
            control = workflow_control.controls(job, policy, store.path / "runs" / job_id)
            if job.get("compactMemoryMiB") and control["command"] != job["argv"]:
                raise ValueError("embedded runner has an immutable memory limit")
            auto_replace = False
            if (job.get("deliveryCandidate") and (job.get("claimEpoch") or job.get("deliveryClaim"))
                    and not job.get("supersedes")
                    and not job.get("batchId") and not job.get("completionIntent")):
                pending = store.jobs(unfinished=True)
                older = [old for old in pending if old["status"] == "queued"
                         and old.get("deliveryCandidate") and old["deliveryCandidate"] != job["deliveryCandidate"]
                         and not old.get("batchId") and not old.get("completionIntent")
                         and all(old.get(k) == job.get(k) for k in ("threadId", "claimEpoch", "taskId", "cwd", "argv"))
                         and (job.get("claimEpoch") or old.get("deliveryClaim") == job["deliveryClaim"])
                         and not old.get("recipientSessionId") and no_execution(store, old)]
                if len(older) == 1 and not any(older[0]["id"] in j["dependsOn"] for j in [job, *pending]):
                    from task_forest_plan import matches_candidate
                    if not matches_candidate(Path(cwd), older[0]["deliveryCandidate"]):
                        job["supersedes"] = older[0]["id"]
                        auto_replace = True
        if job.get("batchId"):
            job["batchCandidate"] = continuation_batch.bind_job(store, job)
        job["commandDigest"] = completion.command_digest(job)
        if job.get("supersedes"):
            previous = store.job(job["supersedes"])
            if (previous["status"] != "queued" or previous.get("startedAt") is not None
                or previous.get("root") or previous.get("processes") or alive(previous.get("prelaunchSupervisor"))
                or any(not item["noExecutionVerified"] for item in attempt_facts(previous))
                or previous.get("taskId") != job.get("taskId")
                or previous.get("recipientSessionId", previous.get("threadId")) != job["threadId"]
                or previous.get("recipientClaimEpoch", previous.get("claimEpoch")) != job.get("claimEpoch")
                or (job.get("claimEpoch") is None and not auto_replace)):
                raise ValueError("supersede requires an unstarted job of the current claim epoch")
            if previous["commandDigest"] == job["commandDigest"] and previous.get("executionCandidate") == job.get("executionCandidate"):
                raise ValueError("unchanged request keeps its original queue position")
            if not no_execution(store, previous):
                raise ValueError("unverified previous execution")
            previous.update(status="superseded", supersededBy=job_id, endedAt=now, waitReasons=[])
            end_unstarted(store, previous, "superseded", "superseded",
                          [{"code": "superseded", "jobId": job_id}], now)
        try:
            store.db.execute("INSERT INTO jobs VALUES (?,?,?,?)", (job_id, "queued", now, json_text(job)))
        except sqlite3.IntegrityError:
            raise ValueError("job id already exists; use a new identity for another attempt") from None
        store.event("enqueued", job_id, owner=job["owner"], commandDigest=job["commandDigest"])
    return job


def attempt_receipt_path(store, job, token):
    number = len(job.get("attemptReceipts", [])) + 1
    return store.path / "runs" / job["id"] / "attempts" / (f"{number:04d}-" + str(token or "unreserved") + ".json")


def record_attempt(store, job, receipt, kind):
    number = len(job.get("attemptReceipts", [])) + 1
    receipt.update(attemptNumber=number, attemptKind=kind)
    path = attempt_receipt_path(store, job, receipt.get("leaseToken"))
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("xb") as stream:
        stream.write((json_text(receipt) + "\n").encode("utf-8"))
        stream.flush()
        os.fsync(stream.fileno())
    record = {"number": number, "kind": kind, "path": str(path), "sha256": digest(path),
              "leaseToken": receipt.get("leaseToken"), "status": receipt["status"],
              "exitCode": receipt.get("exitCode"), "endedAt": receipt["endedAt"]}
    if receipt.get("resourceReceiptSha256"):
        record.update(resourceReceiptPath=job["resourceControl"]["receiptPath"],
                      resourceReceiptSha256=receipt["resourceReceiptSha256"])
    job.setdefault("attemptReceipts", []).append(record)
    return path


def no_execution(store, job):
    # launchIntent {workerPid, workerCreatedAt} is committed in the SAME transaction that
    # runs Popen, so no committed marker ever lacks its supervisor PID. A live _worker
    # blocks settlement. Once _worker is proven exited (PID + birth time), payload is
    # still proven unstarted: worker() only spawns payload AFTER its first committed
    # transaction (which sets status="launching" and supervisor and pops launchIntent),
    # and payload stdout/stderr are opened with exclusive "xb" before Popen; on launch()
    # rollback _worker never passes its launch gate and is reaped by launch() before settlement.
    li = job.get("launchIntent")
    if li is not None:
        if not isinstance(li, dict) or not li.get("workerPid"):
            # Bare markers are only created by older drafts; give a bounded grace for
            # legacy rows without PID, never an unbounded stall.
            if isinstance(li, dict) and time.time() - (li.get("at") or time.time()) < 30:
                return False
        elif alive({"pid": li["workerPid"], "createdAt": li.get("workerCreatedAt")}):
            return False
    if (any(job.get(k) for k in ("supervisor", "root", "processes", "resourceControl", "receiptPath",
                                "receiptSha256", "managed", "processTracking"))
            or job.get("startedAt") is not None or alive(job.get("prelaunchSupervisor"))
            or not all(a["noExecutionVerified"] for a in attempt_facts(job))):
        return False
    directory = receipt_path(store, job).parent
    if any((directory / name).exists() for name in ("receipt.json", "resource-receipt.json", "stdout.log", "stderr.log")):
        return False
    attempts = directory / "attempts"
    if attempts.exists() and len(list(attempts.iterdir())) != len(job.get("attemptReceipts", [])):
        return False
    return not store.db.execute("SELECT 1 FROM events WHERE subject=? AND kind IN "
                                "('command_started','command_finished','attached') LIMIT 1", (job["id"],)).fetchone()


def end_unstarted(store, job, status, kind, reasons, now):
    errors = frozen_errors(job["bindings"])
    receipt = {"schemaVersion": 1, "jobId": job["id"], "commandDigest": job["commandDigest"],
               "leaseToken": job.get("leaseToken"), "actor": job["owner"], "driven_by": "agent",
               "status": status, "commandStarted": False, "exitCode": None, "treeExited": True,
               "endedAt": now, "reasons": reasons, "sourceUnchanged": not errors, "bindingErrors": errors}
    attempt = record_attempt(store, job, receipt, kind)
    path = receipt_path(store, job)
    # Roll back only files created for this transaction. A failed write must
    # leave neither a false terminal state nor an orphaned attempt blocking retry.
    def undo(filename, sha):
        if filename.exists() and digest(filename) == sha:
            filename.unlink()
    checksum = digest(attempt)
    store.on_rollback(lambda: undo(attempt, checksum))
    atomic_json(path, receipt)
    terminal_sha = digest(path)
    store.on_rollback(lambda: undo(path, terminal_sha))
    if read_json(path) != receipt or not all(a["noExecutionVerified"] for a in attempt_facts(job)):
        raise ValueError("unstarted receipt readback failed")
    job.update(status=status, endedAt=now, exitCode=None, receiptPath=str(path),
               receiptSha256=terminal_sha, waitReasons=reasons, attentionReason=reasons[0]["code"])
    store.save_job(job)
    store.event(kind, job["id"], reasons=reasons, receiptSha256=terminal_sha,
                supersededBy=job.get("supersededBy"))


def expire_reservation(store, job, snapshot, config):
    if (job["status"] not in {"reserved", "attention"} or not job.get("reservedAt")
            or time.time() - job["reservedAt"] <= config["reservationSeconds"]
            or not job.get("leaseToken") or not job.get("argv") or snapshot["errors"]
            or (job["status"] == "attention" and job.get("attentionReason") != "reservation_expired_requires_reconciliation")
            or not no_execution(store, job)):
        return False
    # worker() checks the state and token in this same admission transaction.
    end_unstarted(store, job, "cancelled", "reservation_expired", [{"code": "reservation_expired"}], time.time())
    return True


def settle_unstarted_waits(store, jobs):
    by_id = {job["id"]: job for job in jobs}
    now = time.time()
    config = store.get("config")
    cycles = dict(queue_policy.cycle_victims(jobs, config, now))
    for job in jobs:
        if job["status"] != "queued":
            continue
        if job.get("startedAt") is not None or job.get("root") or job.get("processes"):
            job.update(status="attention", attentionReason="queued_execution_state_unknown")
            store.save_job(job)
            store.event("attention", job["id"], reason=job["attentionReason"])
            continue
        # Give legacy submitters a full wait window from the first observation,
        # not a retroactive expiry at upgrade. An explicit zero stays disabled.
        if "maxQueueSeconds" not in job and job.get("commandDigest") and config["maxQueueSeconds"]:
            job.update(maxQueueSeconds=config["maxQueueSeconds"], queueDeadlineBase=now)
            store.save_job(job)
            store.event("legacy_queue_deadline", job["id"], deadline=now + job["maxQueueSeconds"])
        queue_deadline = job.get("queueDeadlineBase", job["createdAt"]) + job.get("maxQueueSeconds", 0)
        failed = [{"code": "dependency_failed", "jobId": name, "status": by_id.get(name, {}).get("status")}
                  for name in job["dependsOn"] if by_id.get(name, {}).get("status") in {"failed", "cancelled", "superseded"}]
        deadline = terminal_timestamp(job.get("prelaunchDeadline"))
        if job["id"] in cycles:
            status, kind = "cancelled", "deadlock_broken"
            reasons = [{"code": "dependency_cycle", "cycle": cycles[job["id"]], "jobId": job["id"]}]
        elif failed:
            status, kind, reasons = "cancelled", "dependency_cancelled", failed
        elif deadline is not None and now >= deadline:
            if alive(job.get("prelaunchSupervisor")):
                continue
            if not all(attempt["receiptVerified"] for attempt in attempt_facts(job)):
                job.update(status="attention", attentionReason="attempt_receipt_mismatch")
                store.save_job(job)
                store.event("attention", job["id"], reason=job["attentionReason"])
                continue
            status, kind = "failed", "prelaunch_wait_expired"
            reasons = [{"code": "prelaunch_retry_exhausted", "deadline": deadline,
                        "attempts": job.get("prelaunchAttempts", 0)}]
        elif job.get("maxQueueSeconds") and now >= queue_deadline:
            status, kind = "cancelled", "queue_expired"
            reasons = [{"code": "queue_expired", "deadline": queue_deadline}]
        else:
            if (job.get("compactMemoryMiB") and not job.get("effectiveResources")
                    and now >= job["createdAt"] + job["degradeAfterSeconds"]
                    and any(r["code"] in ("task_forest_memory", "commit_headroom", "physical_memory") for r in job["waitReasons"])
                    and no_execution(store, job)):
                compact = job["compactMemoryMiB"]
                job["resources"] = dict(job["resources"], memoryMiB=compact, commitMiB=compact)
                if job.get("autoHeavy"):
                    job["resources"]["heavy"] = queue_policy.auto_heavy(job["argv"], job["resources"], config, HEAVY_PATTERN)
                job.update(effectiveResources=job["resources"], resourceAdjustment="owner_compact_limit")
                store.save_job(job)
                store.event("profile_degraded", job["id"], requested=job["requestedResources"], effective=job["resources"])
            continue
        if no_execution(store, job):
            end_unstarted(store, job, status, kind, reasons, now)
        elif not alive(job.get("prelaunchSupervisor")):
            job.update(status="attention", attentionReason="unverified_prelaunch_evidence")
            store.save_job(job)
            store.event("attention", job["id"], reason=job["attentionReason"])


def admission(job, jobs, snapshot, legacy, config, *, verify_source=True):
    reasons = list(snapshot["errors"]) + list(legacy["errors"])
    if job.get("retryAfter", 0) > time.time():
        reasons.append({"code": "prelaunch_backoff", "retryAfter": job["retryAfter"]})
    if job["status"] == "queued" and alive(job.get("prelaunchSupervisor")):
        reasons.append({"code": "prelaunch_supervisor_exiting"})
    if not all(attempt["receiptVerified"] for attempt in attempt_facts(job)):
        reasons.append({"code": "attempt_receipt_mismatch"})
    if snapshot.get("_workflow"):
        control = snapshot["_workflow"]
        reasons += workflow_control.admission(job, control["policy"], control["facts"], snapshot["memory"])
    if legacy["active"]:
        reasons.append({"code": "central_window_active", "owner": legacy.get("owner")})
    by_id = {j["id"]: j for j in jobs}
    for dependency in job["dependsOn"]:
        dependency_status = by_id.get(dependency, {}).get("status", "missing")
        if dependency_status != "completed":
            reasons.append({"code": "dependency_failed" if dependency_status in {"failed", "cancelled", "superseded"} else "dependency_unfinished",
                            "jobId": dependency, "status": dependency_status})
    active = [j for j in jobs if j["status"] in ACTIVE and j["id"] != job["id"]]
    if snapshot.get("_workflow"):
        reasons += workflow_control.delivery_conflicts(job, active, snapshot["_workflow"]["facts"]["nodes"])
    if job.get("threadId") and config.get("ownerSlots"):
        holders = [j["id"] for j in active if (j.get("recipientSessionId") or j.get("threadId")) ==
                   (job.get("recipientSessionId") or job["threadId"])]
        if len(holders) >= config["ownerSlots"]:
            reasons.append({"code": "owner_slots", "activeJobs": holders})
    if len(active) >= config["maxRunning"]:
        reasons.append({"code": "running_slots", "activeJobs": [j["id"] for j in active], "used": len(active), "limit": config["maxRunning"]})
    slots = sum(j["resources"]["cpuSlots"] for j in active)
    if slots + job["resources"]["cpuSlots"] > config["cpuSlots"]:
        reasons.append({"code": "cpu_slots", "activeJobs": [j["id"] for j in active], "used": slots, "requested": job["resources"]["cpuSlots"], "limit": config["cpuSlots"]})
    if snapshot["cpuPercent"] > config["maxCpuPercent"]:
        reasons.append({"code": "cpu_pressure", "actual": snapshot["cpuPercent"], "limit": config["maxCpuPercent"]})
    held = {lock for j in active for lock in j["resources"]["exclusive"]}
    if held & set(job["resources"]["exclusive"]):
        names = held & set(job["resources"]["exclusive"])
        reasons.append({"code": "exclusive_resource", "names": sorted(names),
                        "activeJobs": [j["id"] for j in active if names.intersection(j["resources"]["exclusive"])]})
    active_trees = {j["id"]: observed_members(j, snapshot["_processes"]) for j in active}
    owned = {p["pid"] for tree in active_trees.values() for p in tree}
    external_heavy = [p["pid"] for p in snapshot["_processes"].values() if p["heavy"] and p["pid"] not in owned]
    managed = bool(snapshot.get("_workflow"))
    lane = queue_policy.lane(job, config, HEAVY_PATTERN, managed=managed)
    # All official proposals serialize with one another. Small closures do not
    # take a build slot, but still pass every binding and resource check above.
    if job.get("completionIntent"):
        holders = [j["id"] for j in active if j.get("completionIntent")]
        if holders:
            reasons.append({"code": "completion_slot", "activeJobs": holders})
    if lane == "heavy":
        holders = [j["id"] for j in active
                   if queue_policy.lane(j, config, HEAVY_PATTERN, managed=managed) == "heavy"]
        if external_heavy or holders:
            reasons.append({"code": "heavy_slot", "externalPids": external_heavy, "activeJobs": holders})
    commit = sum(max(0, j["resources"]["commitMiB"] - sum(p.get("commitBytes", p["rssBytes"]) for p in active_trees[j["id"]]) / MIB) for j in active)
    # Charge bounded cold-start headroom for managed jobs not yet reflected
    # in the OS reading. Never subtract active RSS a second time.
    floor = config["minFreeMiB"]
    if managed:
        floor += queue_policy.launch_headroom(job["resources"], config)
        floor += sum(queue_policy.launch_headroom(j["resources"], config) for j in active
                     if j["status"] in ("reserved", "launching"))
    checks = [("physical_memory", snapshot["memory"]["freeBytes"], floor),
              ("commit_headroom", snapshot["memory"]["commitFreeBytes"], commit + job["resources"]["commitMiB"] + config["minCommitFreeMiB"])]
    disk = snapshot["disks"].get(str(Path(config["tempPath"]).resolve()))
    if disk:
        checks.append(("disk_headroom", disk["freeBytes"], sum(j["resources"]["diskMiB"] for j in active) + job["resources"]["diskMiB"] + config["minDiskFreeMiB"]))
    for code, actual, required in checks:
        if actual < required * MIB:
            reasons.append({"code": code, "availableMiB": round(actual / MIB, 3), "requiredMiB": round(required, 3)})
    if verify_source and not reasons:
        reasons = frozen_errors(job["bindings"])
    return reasons


def managed_probe(store, config):
    result = probe(config)
    policy = store.get("workflow")
    if policy:
        try:
            result["_workflow"] = {"policy": policy, "facts": workflow_control.snapshot(policy)}
        except (OSError, ValueError, KeyError, sqlite3.Error) as error:
            result["errors"].append({"code": "workflow_unavailable", "detail": str(error)})
    return result


def batch_admission(store, job, *, verify_source=False):
    try:
        continuation_batch.verify_job(store, job, verify_source=verify_source)
    except (OSError, ValueError, KeyError, subprocess.SubprocessError) as error:
        return [{"code": "batch_candidate_unavailable", "detail": str(error)}]
    return []


def reserve(store, job_id=None):
    config = store.get("config")
    # The file lock also excludes admission after SQLite has rolled back a failed COMMIT.
    with store.transaction():
        if store.get("drain"):
            return {"reserved": False, "reason": "draining", "waiting": []}
        if (store.path / "admission-recovery.json").exists():
            raise ValueError("Installation compensation requires recovery; read admission-recovery.json")
        snapshot, legacy = managed_probe(store, config), legacy_state(config["legacyPath"])
        jobs = store.scheduling_jobs()
        settle_unstarted_waits(store, jobs)
        jobs = store.scheduling_jobs()
        now = time.time()
        queued = sorted((j for j in jobs if j["status"] == "queued"), key=lambda j: queue_policy.order(j, config, now))
        if job_id:
            selected = store.job(job_id)
            if selected["status"] != "queued":
                raise ValueError("job has already been claimed: " + selected["status"])
            for higher in queued:
                if higher["id"] == selected["id"]:
                    break
                if not (admission(higher, jobs, snapshot, legacy, config)
                        + batch_admission(store, higher, verify_source=True)):
                    reasons = (admission(selected, jobs, snapshot, legacy, config, verify_source=False)
                               + batch_admission(store, selected))
                    reasons.append({"code": "higher_priority_queued", "jobId": higher["id"], "priority": higher["priority"]})
                    update_wait(store, selected, reasons)
                    return {"reserved": False, "waiting": [{"id": selected["id"], "reasons": reasons}],
                            "reason": "blocked_by_higher_priority_queued_job"}
            candidates = [selected]
        else:
            candidates = queued
        waiting = []
        for job in candidates:
            if job["status"] != "queued":
                raise ValueError("job has already been claimed: " + job["status"])
            reasons = (admission(job, jobs, snapshot, legacy, config, verify_source=False)
                       + batch_admission(store, job))
            if not reasons:
                reasons = (admission(job, jobs, snapshot, legacy, config)
                           + batch_admission(store, job, verify_source=True))
            if reasons:
                if any(r["code"] == "completion_intent_invalid" for r in reasons):
                    reasons.extend(frozen_errors(job["bindings"]))
                update_wait(store, job, reasons)
                waiting.append({"id": job["id"], "reasons": reasons})
                continue
            if snapshot.get("_workflow"):
                owner, errors = workflow_control.binding(job, snapshot["_workflow"]["policy"])
                if errors:
                    job["waitReasons"] = errors
                    store.save_job(job)
                    waiting.append({"id": job["id"], "reasons": errors})
                    continue
                job.update(owner)
            # Persist the legacy decision so the worker recheck and other
            # admissions see the same holder, even if policy changes mid-launch.
            if "profile" not in job:
                job.setdefault("requestedResources", dict(job["resources"]))
                job["resources"]["heavy"] = queue_policy.effective_heavy(job, config, HEAVY_PATTERN)
                job["profile"] = "legacy"
            job["admissionLane"] = queue_policy.lane(job, config, HEAVY_PATTERN, managed=bool(snapshot.get("_workflow")))
            job.update(status="reserved", leaseToken=uuid.uuid4().hex, reservedAt=time.time(), waitReasons=[])
            store.save_job(job)
            store.event("reserved", job["id"], owner=job["owner"], lane=job["admissionLane"], resources=job["resources"], bypassed=[w["id"] for w in waiting])
            return {"reserved": True, "jobId": job["id"], "leaseToken": job["leaseToken"], "bypassed": waiting}
        return {"reserved": False, "waiting": waiting, "reason": "no_runnable_job"}


def check_token(job, token):
    if not token or job.get("leaseToken") != token:
        raise ValueError("lease token mismatch")


def track(store, tracked_id, pid, owner, thread_id=None, created=None):
    if not ID_PATTERN.fullmatch(tracked_id):
        raise ValueError("invalid tracking id")
    current = identity(pid)
    if created is not None and not matches(current, {"pid": pid, "createdAt": created}):
        raise ValueError("PID creation time changed")
    record = {"id": tracked_id, "owner": owner, "threadId": thread_id, "identity": current,
              "status": "running", "processes": [], "peaks": {}, "driven_by": "agent"}
    with store.transaction():
        try:
            store.db.execute("INSERT INTO tracked VALUES (?,?)", (tracked_id, json_text(record)))
        except sqlite3.IntegrityError:
            raise ValueError("tracking id already exists") from None
        store.event("process_tracked", tracked_id, owner=owner, identity=current)
    return record


def attach(store, job_id, token, pid, created):
    if store.get("workflow"):
        raise ValueError("managed workflow does not accept externally launched commands; use submit")
    with store.transaction():
        job = store.job(job_id)
        check_token(job, token)
        if job["status"] != "reserved" or job.get("supervisor"):
            raise ValueError("attach requires an unstarted reservation")
        current = identity(pid)
        if not matches(current, {"pid": pid, "createdAt": created}):
            raise ValueError("PID creation time changed")
        if time.time() - job["reservedAt"] > store.get("config")["reservationSeconds"]:
            raise ValueError("reservation expired")
        job.update(status="running", root=current, managed=False, startedAt=time.time())
        store.save_job(job)
        store.event("process_attached", job_id, identity=current)
    return public_job(job)


def public_job(job):
    return {k: v for k, v in job.items() if k != "leaseToken"}


def wait_signature(reasons):
    return queue_policy.signature(reasons)


def update_wait(store, job, reasons):
    if wait_signature(reasons) != wait_signature(job["waitReasons"]):
        job["waitReasons"] = reasons
        store.save_job(job)
        store.event("admission_changed", job["id"], reasons=reasons)


def receipt_path(store, job):
    return store.path / "runs" / job["id"] / "receipt.json"


def settle_cancelled(store, job_id):
    """Recover a missing cancellation receipt from verified prelaunch evidence."""
    with store.transaction():
        job = store.job(job_id)
        if job["status"] != "cancelled":
            raise ValueError("settlement requires a cancelled job")
        if (job.get("startedAt") is not None or job.get("root") or job.get("processes")
            or job.get("resourceControl") or job.get("managed") or job.get("completionIntent")
            or any(alive(job.get(key)) for key in ("supervisor", "prelaunchSupervisor"))):
            raise ValueError("job has execution identity or a live supervisor")
        attempts = attempt_facts(job)
        if not attempts or any(not attempt["noExecutionVerified"] for attempt in attempts):
            raise ValueError("every original attempt must prove no execution")
        event = store.db.execute(
            "SELECT seq,at,kind,data FROM events WHERE subject=? AND kind IN "
            "('cancelled','reserved','unstarted_return','command_started','process_attached',"
            "'command_finished','receipt_attached') ORDER BY seq DESC LIMIT 1", (job_id,)).fetchone()
        if (not event or event[2] != "cancelled" or json.loads(event[3]).get("driven_by") != "agent"
            or not terminal_timestamp(event[1]) or any(attempt["endedAt"] > event[1] for attempt in attempts)
            or store.db.execute("SELECT 1 FROM events WHERE subject=? AND kind IN "
                                "('command_started','process_attached','command_finished','receipt_attached') LIMIT 1",
                                (job_id,)).fetchone()):
            raise ValueError("verified cancellation event must follow the original attempts")
        run = receipt_path(store, job).parent
        if any((run / name).exists() for name in ("stdout.log", "stderr.log", "resource-receipt.json")):
            raise ValueError("job has payload or resource artifacts")
        for attempt in attempts:
            data = Path(attempt["receiptPath"]).read_bytes()
            if hashlib.sha256(data).hexdigest() != attempt["receiptSha256"]:
                raise ValueError("original attempt changed during settlement")
            item = json.loads(data)
            if any(field in item for field in ("resourceControl", "resourceReceipt", "resourceReceiptPath",
                                               "resourceReceiptSha256", "runId", "run_id",
                                               "resourceRunId", "resource_run_id")):
                raise ValueError("original attempt has resource control or a resource run reference")
            if (item.get("exitCode") is not None or item.get("root") is not None or item.get("startedAt") is not None
                or alive(item.get("supervisor"))):
                raise ValueError("original attempt has execution identity or a live supervisor")
        receipt = {"schemaVersion": 1, "jobId": job_id, "commandDigest": job["commandDigest"],
                   "leaseToken": job.get("leaseToken"), "actor": job["owner"], "driven_by": "agent",
                   "status": "cancelled", "commandStarted": False, "exitCode": None, "treeExited": True,
                   "endedAt": event[1], "cancellationEventSeq": event[0],
                   "attemptCount": len(attempts), "attemptReceiptSha256": [item["receiptSha256"] for item in attempts],
                   "reasons": [{"code": "cancelled_after_prelaunch_refusal"}]}
        path = receipt_path(store, job)
        if job.get("receiptPath") or job.get("receiptSha256"):
            if (job.get("receiptPath") != str(path) or not path.is_file() or job.get("receiptSha256") != digest(path)
                or read_json(path) != receipt or job.get("endedAt") != event[1] or job.get("exitCode") is not None):
                raise ValueError("existing terminal receipt does not match cancellation evidence")
            return public_job(job)
        if job.get("endedAt") is not None or job.get("exitCode") is not None:
            raise ValueError("existing terminal state does not match cancellation evidence")
        if path.exists():
            if read_json(path) != receipt:
                raise ValueError("unregistered terminal receipt does not match cancellation evidence")
        else:
            atomic_json(path, receipt)
        job.update(endedAt=event[1], exitCode=None, receiptPath=str(path), receiptSha256=digest(path))
        store.save_job(job)
        store.event("cancelled_settled", job_id, cancellationEventSeq=event[0], receiptSha256=job["receiptSha256"])
        return public_job(job)


INTERRUPTION_PROOF_NAME = "interrupted-execution-interruption.json"
INTERRUPTION_RECOVERY_NAME = "interrupted-execution-resource-recovery.json"


def _safe_regular_file(path):
    path = Path(path)
    try:
        info = path.lstat()
    except OSError:
        return False
    return (stat.S_ISREG(info.st_mode) and not path.is_symlink()
            and not getattr(info, "st_file_attributes", 0) & 0x400)


def _safe_directory(path):
    path = Path(path)
    try:
        info = path.lstat()
    except OSError:
        return False
    return (stat.S_ISDIR(info.st_mode) and not path.is_symlink()
            and not getattr(info, "st_file_attributes", 0) & 0x400)


def _write_interruption_evidence(path, value):
    """Create immutable evidence, or accept an identical retry after a crash."""
    path = Path(path)
    if path.exists() or path.is_symlink():
        if not _safe_regular_file(path):
            raise ValueError("interruption_evidence_conflict")
        try:
            existing = read_json(path)
        except (OSError, ValueError, TypeError):
            raise ValueError("interruption_evidence_conflict") from None
        if existing != value:
            raise ValueError("interruption_evidence_conflict")
        return False
    if not _safe_directory(path.parent):
        raise ValueError("interruption_evidence_parent_invalid")
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp-" + uuid.uuid4().hex)
    try:
        temporary.write_text(json_text(value) + "\n", encoding="utf-8")
        if path.exists() or path.is_symlink():
            raise ValueError("interruption_evidence_conflict")
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)
    if not _safe_regular_file(path):
        raise ValueError("interruption_evidence_conflict")
    return True


def _interrupted_log_hashes(run_dir):
    values = {}
    for name in ("stderr.log", "stdout.log", "supervisor.log"):
        path = Path(run_dir) / name
        if not _safe_regular_file(path):
            raise ValueError("interruption_log_missing_or_invalid")
        values[name] = digest(path)
    return values


def _interrupted_resource_row(store, job):
    control = job.get("resourceControl")
    root = job.get("root")
    if not isinstance(control, dict) or not isinstance(root, dict):
        raise ValueError("interruption_execution_identity_missing")
    session_id, task = job.get("threadId"), job.get("taskId")
    if not isinstance(session_id, str) or not session_id or control.get("sessionId") != session_id:
        raise ValueError("interruption_session_identity_mismatch")
    if (not isinstance(task, str) or not task or control.get("taskId") != task
            or task_forest_workflow.task_id(job) != task):
        raise ValueError("interruption_task_identity_mismatch")
    if (type(root.get("pid")) is not int or root["pid"] <= 0
            or not failed_run_recovery._valid_number(root.get("createdAt"))):
        raise ValueError("interruption_runner_identity_missing")
    run_dir = store.path / "runs" / job["id"]
    expected_receipt = (run_dir / "resource-receipt.json").resolve()
    if Path(control.get("receiptPath", "")).resolve() != expected_receipt:
        raise ValueError("interruption_resource_receipt_path_mismatch")

    conn = failed_run_recovery._resource_connection(control, store)
    try:
        rows = conn.execute(
            "SELECT * FROM runs WHERE session_id=? AND task_id=? AND requested_memory_mib=?",
            (control.get("sessionId"), control.get("taskId"), control.get("memoryMiB")),
        ).fetchall()
        worktree = os.path.normcase(os.path.realpath(job.get("cwd", "")))
        matches_for_job = [row for row in rows
            if os.path.normcase(os.path.realpath(row["worktree"])) == worktree
            and row["controller_pid"] == root["pid"]
            and failed_run_recovery._filetime_matches(row["controller_created"], root["createdAt"])]
        if len(matches_for_job) != 1:
            raise ValueError("resource_run_missing_or_ambiguous")
        row = matches_for_job[0]
        if (row["status"] != "reconciled" or row["process_reclaimed"] != 1
                or row["scratch_reclaimed"] != 1
                or ("exit_code" in row.keys() and row["exit_code"] is not None)):
            raise ValueError("resource_run_not_verified_reconciled")
        try:
            details = json.loads(row["details_json"] or "{}",
                object_pairs_hook=failed_run_recovery._object_without_duplicate_keys)
        except (ValueError, TypeError):
            raise ValueError("resource_run_details_unreadable") from None
        if (not isinstance(details, dict) or details.get("verified") is not True
                or details.get("process_reclaimed") is not True
                or details.get("scratch_reclaimed") is not True
                or ("exit_code" in details and details["exit_code"] is not None)
                or "exitCode" in details):
            raise ValueError("resource_reconciled_state_unverified")

        run_id = row["run_id"]
        if not isinstance(run_id, str) or not run_id:
            raise ValueError("resource_run_identity_missing")
        failed_run_recovery._verify_scratch_binding(control, row, run_id)
        scratch_path, marker = failed_run_recovery._scratch_identity(row, run_id)
        if marker is not None or scratch_path.exists():
            raise ValueError("scratch_cleanup_incomplete")
        failed_run_recovery._verify_interrupted_resource_events(conn, row, details, queue_conn=store.db)
        return row
    finally:
        conn.close()


def _verify_prelaunch_attempt_history(store, job):
    records = job.get("attemptReceipts")
    if records is None:
        records = []
    if not isinstance(records, list):
        return "attempt_history_unreadable"
    if job.get("prelaunchAttempts") not in (None, len(records)):
        return "attempt_history_conflicting_execution"
    attempts_dir = Path(store.path).resolve() / "runs" / job["id"] / "attempts"
    if records and not _safe_directory(attempts_dir):
        return "attempt_history_path_mismatch"
    if attempts_dir.exists() and not _safe_directory(attempts_dir):
        return "attempt_history_path_mismatch"
    try:
        files = list(attempts_dir.iterdir()) if attempts_dir.exists() else []
    except OSError:
        return "attempt_history_unreadable"
    if len(files) != len(records):
        return ("attempt_history_present_without_queue_receipt" if files and not records
                else "attempt_history_unverified")
    for number, record in enumerate(records, 1):
        if not isinstance(record, dict) or record.get("number") != number:
            return "attempt_history_unverified"
        if record.get("kind") != "prelaunch_refusal" or record.get("status") != "failed":
            return "attempt_history_conflicting_execution"
        path = Path(record.get("path", ""))
        if (path.parent.resolve() != attempts_dir.resolve() or not _safe_regular_file(path)
                or not isinstance(record.get("sha256"), str) or digest(path) != record["sha256"]):
            return "attempt_history_path_mismatch"
        try:
            receipt = read_json(path)
        except (OSError, ValueError, TypeError):
            return "attempt_history_unreadable"
        if (receipt.get("jobId") != job.get("id")
                or receipt.get("commandDigest") != job.get("commandDigest")
                or receipt.get("actor") != job.get("owner")
                or receipt.get("driven_by") != "agent"
                or receipt.get("status") != "failed"
                or receipt.get("attemptNumber") != number
                or receipt.get("attemptKind") != "prelaunch_refusal"
                or receipt.get("commandStarted") is not False
                or receipt.get("treeExited") is not True
                or receipt.get("exitCode") is not None
                or receipt.get("endedAt") != record.get("endedAt")
                or receipt.get("leaseToken") != record.get("leaseToken")):
            return "attempt_history_unverified"
    return None


def _interrupted_event_history(store, job, original):
    rows = store.db.execute(
        "SELECT seq,kind,data FROM events WHERE subject=? ORDER BY seq", (job["id"],)
    ).fetchall()
    required = ("enqueued", "reserved", "command_started", "attention")
    positions = {}
    for kind in required:
        found = [index for index, row in enumerate(rows) if row[1] == kind]
        if not found:
            raise ValueError("interruption_queue_event_missing")
        positions[kind] = found[-1]
    if not all(positions[left] < positions[right]
               for left, right in zip(required, required[1:])):
        raise ValueError("interruption_queue_event_order_conflict")
    parsed = {kind: json.loads(rows[positions[kind]][2]) for kind in required}
    if (parsed["enqueued"].get("commandDigest") != job.get("commandDigest")
            or parsed["command_started"].get("root") != original.get("root")
            or parsed["attention"].get("reason") != "supervisor_exited_without_receipt"):
        raise ValueError("interruption_queue_event_identity_mismatch")
    later_events = rows[positions["attention"] + 1:]
    for row in later_events:
        if row[1] != "failed_run_settlement_blocked":
            raise ValueError("interruption_queue_receipt_event_conflict")
        try:
            blocked = json.loads(row[2])
        except (ValueError, TypeError):
            raise ValueError("interruption_queue_event_identity_mismatch") from None
        if (not isinstance(blocked, dict)
                or blocked.get("reason") not in {
                    "resource_receipt_missing_or_invalid",
                    "queue_receipt_missing_with_conflicting_history",
                }
                or blocked.get("driven_by") != "agent"
                or blocked.get("actor") != "resource-queue"
                or set(blocked) != {"reason", "driven_by", "actor"}):
            raise ValueError("interruption_queue_event_identity_mismatch")
    if any(row[1] == "interrupted_execution_reclaimed" for row in rows):
        raise ValueError("interruption_event_conflict")


def settle_interrupted(store, job_id):
    """Settle a verified resource reclamation while preserving an unknown result."""
    if not ID_PATTERN.fullmatch(job_id):
        raise ValueError("invalid job ID")
    with store.transaction():
        job = store.job(job_id)
        route = {"state": str(store.path), "queueScript": str(Path(__file__).resolve())}
        snapshot = store.get("snapshot") or {}
        if job.get("status") == "failed" and job.get("interruptionProof"):
            fact = task_forest_workflow.interrupted_without_receipt_fact(
                job, route, snapshot, queue_connection=store.db)
            if fact is None:
                raise ValueError("interruption_proof_readback_failed")
            return public_job(job)
        if job.get("status") != "attention":
            raise ValueError("settlement_requires_attention_job")
        if job.get("attentionReason") != "supervisor_exited_without_receipt":
            raise ValueError("queue_receipt_missing_outside_supervisor_exit")
        if (job.get("receiptPath") or job.get("receiptSha256") or job.get("exitCode") is not None
                or job.get("completionIntent")
                or job.get("interruptionProof") or job.get("interruptionProofSha256")):
            raise ValueError("interruption_execution_receipt_conflict")
        history_error = _verify_prelaunch_attempt_history(store, job)
        if history_error:
            raise ValueError(history_error)
        if job.get("startedAt") is None or job.get("managed") is not True:
            raise ValueError("interruption_execution_identity_missing")

        runs_root = store.path / "runs"
        run_dir = runs_root / job_id
        if (not _safe_directory(runs_root) or not _safe_directory(run_dir)
                or run_dir.parent.resolve() != runs_root.resolve()):
            raise ValueError("interruption_run_directory_invalid")
        if not _safe_regular_file(run_dir / "stdout.log") or not _safe_regular_file(run_dir / "stderr.log"):
            raise ValueError("interruption_log_missing_or_invalid")
        resource_receipt = Path((job.get("resourceControl") or {}).get("receiptPath", ""))
        if ((run_dir / "receipt.json").exists() or (run_dir / "receipt.json").is_symlink()
                or resource_receipt.exists() or resource_receipt.is_symlink()):
            raise ValueError("interruption_receipt_present")

        original = json.loads(json.dumps(job, ensure_ascii=False))
        _interrupted_event_history(store, job, original)
        row = _interrupted_resource_row(store, job)
        resource_script = (store.get("workflow") or {}).get("resourceScript")
        process_tree = task_forest_workflow._job_object_process_pids(row, resource_script)
        reason = failed_run_recovery._verify_process_reclamation(original, row, process_tree)
        if reason:
            raise ValueError(reason)

        logs = _interrupted_log_hashes(run_dir)
        run_id = row["run_id"]
        proof_path = run_dir / INTERRUPTION_PROOF_NAME
        recovery_path = run_dir / INTERRUPTION_RECOVERY_NAME
        verified_cleanup = {"run_id": run_id, "verified": True,
                            "process_reclaimed": True, "scratch_reclaimed": True}
        recovery = {"schemaVersion": 1, "driven_by": "agent", "actor": job["owner"],
                    "jobId": job_id, "recovered": [verified_cleanup]}
        recovery_created = _write_interruption_evidence(recovery_path, recovery)
        if recovery_created:
            store.on_rollback(lambda path=recovery_path: path.unlink(missing_ok=True))
        proof = {"schemaVersion": 1, "driven_by": "agent", "actor": job["owner"],
                 "jobId": job_id, "outcome": "interrupted_without_receipts",
                 "receiptVerified": False, "eligibleForAcceptance": False,
                 "commandDigest": job["commandDigest"], "resourceRunId": run_id,
                 "resource": dict(row), "original": original, "verifiedCleanup": verified_cleanup,
                 "recoverySha256": digest(recovery_path), "logs": logs}
        proof_created = _write_interruption_evidence(proof_path, proof)
        if proof_created:
            store.on_rollback(lambda path=proof_path: path.unlink(missing_ok=True))
        proof_sha = digest(proof_path)

        settled = dict(job, status="failed", updatedAt=time.time(), endedAt=time.time(),
                       interruptionProof=str(proof_path.resolve()), interruptionProofSha256=proof_sha)
        store.save_job(settled)
        store.event("interrupted_execution_reclaimed", job_id, proof=str(proof_path.resolve()),
                    sha256=proof_sha, resourceRunId=run_id, receiptVerified=False)
        fact = task_forest_workflow.interrupted_without_receipt_fact(
            settled, route, snapshot, queue_connection=store.db)
        if fact is None:
            raise ValueError("interruption_proof_readback_failed")
        return public_job(settled)


def recoverable_receipt(store, job, receipt):
    if not isinstance(receipt, dict) or receipt.get("status") not in {"completed", "failed"}:
        return False
    if not all(attempt["receiptVerified"] for attempt in attempt_facts(job)):
        return False
    if receipt and receipt.get("attemptNumber") is not None and receipt["attemptNumber"] != len(job.get("attemptReceipts", [])):
        return False
    if any(receipt.get(key) != expected for key, expected in
           (("jobId", job["id"]), ("commandDigest", job["commandDigest"]), ("leaseToken", job.get("leaseToken")),
            ("actor", job["owner"]), ("driven_by", "agent"), ("treeExited", True))):
        return False
    if job.get("root") and not matches(receipt.get("root"), job["root"]):
        return False
    if receipt["status"] == "completed" and (receipt.get("exitCode") != 0 or receipt.get("commandStarted") is not True
                                               or receipt.get("sourceUnchanged") is not True or receipt.get("budgetExceeded") or receipt.get("error")):
        return False
    if receipt.get("commandStarted"):
        logs = receipt.get("logs", {})
        if set(logs) != {"stdout.log", "stderr.log"}:
            return False
        for name, log in logs.items():
            if Path(log.get("path", "")).resolve() != (receipt_path(store, job).parent / name).resolve():
                return False
        if frozen_errors(list(logs.values())):
            return False
    if job.get("resourceControl"):
        try:
            control = verify_resource_receipt(receipt, job)
            if not (control["verified"] or (receipt["status"] == "failed" and control.get("noExecutionVerified"))):
                return False
        except (OSError, ValueError, KeyError, TypeError, sqlite3.Error):
            return False
    if job.get("completionIntent") and receipt["status"] == "completed":
        if not completion.verify_outcome(job, store.get("workflow"))["verified"]:
            return False
    return True


def sample(store):
    config = store.get("config")
    snapshot, legacy = managed_probe(store, config), legacy_state(config["legacyPath"])
    with store.transaction():
        settle_unstarted_waits(store, store.scheduling_jobs())
        jobs = store.jobs(unfinished=True)
        for job in jobs:
            if job["status"] not in ACTIVE:
                continue
            if expire_reservation(store, job, snapshot, config):
                continue
            tree = observed_members(job, snapshot["_processes"])
            worker_observing = job.get("processTracking") == "windows_job" and alive(job.get("supervisor"))
            if not worker_observing:
                update_observation(job, tree)
            if job.get("resourceControl") and not tree and not alive(job.get("supervisor")) and job.get("receiptPath"):
                try:
                    original = read_json(job["receiptPath"])
                    control = verify_resource_receipt(original, job)
                    if (control.get("noExecutionVerified") and digest(job["receiptPath"]) == job.get("receiptSha256")
                        and original.get("jobId") == job["id"] and original.get("commandDigest") == job["commandDigest"]
                        and original.get("leaseToken") == job.get("leaseToken") and original.get("treeExited") is True):
                        settlement = {**original, "status": "failed", "payloadStarted": False,
                            "resourceControl": control, "reconciledFrom": job["receiptPath"], "reconciledAt": time.time()}
                        path = receipt_path(store, job).with_name("resource-rejection-settlement.json")
                        atomic_json(path, settlement)
                        job.update(status="failed", receiptPath=str(path), receiptSha256=digest(path),
                                   attentionReason="resource_admission_rejected")
                        store.save_job(job)
                        store.event("resource_rejection_settled", job["id"], receiptSha256=job["receiptSha256"])
                        continue
                except (OSError, ValueError, KeyError, TypeError, sqlite3.Error):
                    pass
            problem = None
            if (job["status"] == "attention" and not tree and not snapshot["errors"] and job.get("argv")
                    and job.get("attentionReason") in {"supervisor_launch_failed", "prelaunch_interrupted"}
                    and no_execution(store, job)):
                end_unstarted(store, job, "failed", "prelaunch_interrupted",
                              [{"code": job["attentionReason"]}], time.time())
                continue
            if job["status"] == "reserved" and time.time() - job["reservedAt"] > config["reservationSeconds"]:
                problem = "reservation_expired_requires_reconciliation"
            elif job.get("startedAt") and time.time() - job["startedAt"] > job["maxSeconds"] and (not job.get("managed") or alive(job.get("supervisor"))):
                problem = "elapsed_budget_exceeded"
            elif job.get("managed") and not alive(job.get("supervisor")):
                path = receipt_path(store, job)
                if path.exists():
                    try:
                        receipt = read_json(path)
                    except (ValueError, OSError):
                        receipt = None
                    if recoverable_receipt(store, job, receipt) and not tree:
                        job.update(status=receipt["status"], receiptPath=str(path), receiptSha256=digest(path), exitCode=receipt["exitCode"])
                        store.event("receipt_recovered", job["id"], receiptSha256=job["receiptSha256"])
                    else:
                        problem = "receipt_unreadable" if receipt is None else "receipt_mismatch"
                else:
                    problem = "supervisor_exited_without_receipt"
            elif job.get("root") and not tree and not worker_observing:
                problem = "process_exited_result_unknown"
            if problem and job.get("attentionReason") != problem:
                job.update(status="attention", attentionReason=problem)
                store.event("attention", job["id"], reason=problem)
            if (job["status"] == "attention" and job.get("resourceControl") and not tree
                    and not alive(job.get("supervisor")) and not snapshot["errors"]):
                if failed_run_recovery.settle_failed_run(store, job, tree):
                    continue
            store.save_job(job)
        for row in store.db.execute("SELECT id,data FROM tracked").fetchall():
            record = json.loads(row[1])
            tree = members(record["identity"], record["processes"], snapshot["_processes"])
            update_observation(record, tree)
            if not tree and record["status"] == "running":
                record.update(status="exited_unknown", observedExitedAt=time.time(), exitCode=None)
                store.event("tracked_process_exited", record["id"], exitCode=None)
            store.db.execute("UPDATE tracked SET data=? WHERE id=?", (json_text(record), row[0]))
        jobs = store.scheduling_jobs()
        for job in jobs:
            if job["status"] == "queued":
                control = snapshot.get("_workflow")
                if control and not job.get("taskId"):
                    inferred = workflow_control.inferred_task(job, control["facts"]["nodes"])
                    if inferred:
                        job["taskId"] = inferred
                        store.save_job(job)
                reasons = admission(job, jobs, snapshot, legacy, config, verify_source=False) + batch_admission(store, job)
                update_wait(store, job, reasons)
        source_key = {k: legacy.get(k) for k in ("centralSha256", "queueSha256", "errors")}
        if source_key != store.get("legacyVersion"):
            store.event("legacy_observed", revision=legacy.get("revision"), **source_key)
            store.put("legacyVersion", source_key)
        heavy = [p for p in snapshot["_processes"].values() if p["heavy"]]
        for request in legacy["requests"]:
            reasons = list(request["bindingErrors"])
            if legacy["active"]:
                reasons.append({"code": "central_window_active", "owner": legacy.get("owner")})
            for code, actual, required in (("physical_memory", snapshot["memory"]["freeBytes"], request["minimumFreeBytes"]),
                                           ("commit_headroom", snapshot["memory"]["commitFreeBytes"], request["minimumCommitFreeBytes"])):
                if actual < required:
                    reasons.append({"code": code, "availableMiB": round(actual / MIB, 3), "requiredMiB": round(required / MIB, 3)})
            if request["requireNoHeavy"] and heavy:
                reasons.append({"code": "external_heavy", "pids": [p["pid"] for p in heavy]})
            request["waitReasons"] = reasons
        resources = {k: v for k, v in snapshot.items() if not k.startswith("_")}
        resources["heavyProcesses"] = heavy
        resources["topProcesses"] = sorted(snapshot["_processes"].values(), key=lambda p: p["rssBytes"], reverse=True)[:10]
        result = {"schemaVersion": 1, "driven_by": "agent", "actor": "resource-queue", "observedAt": snapshot["observedAt"],
                  "observedAtISO": datetime.fromtimestamp(snapshot["observedAt"], timezone.utc).isoformat(),
                  "validUntil": snapshot["observedAt"] + max(15, config["intervalSeconds"] * 3),
                  "statePath": str(store.path), "policy": config, "monitor": store.get("monitor"), "resources": resources,
                  "recoverySource": RECOVERY_SOURCE,
                  "jobs": [public_job(j) for j in store.jobs(unfinished=True)],
                  "tracked": [json.loads(r[0]) for r in store.db.execute("SELECT data FROM tracked")],
                  "legacy": legacy, "recentEvents": store.events(8)}
        owned = {p["pid"] for j in jobs if j["status"] in ACTIVE
                 for p in observed_members(j, snapshot["_processes"])}
        result["workflow"] = {"enabled": bool(store.get("workflow")),
                              "unmanagedHeavyProcesses": [p for p in heavy if p["pid"] not in owned]}
        store.put("snapshot", result)
        store.db.execute("INSERT INTO samples(at,data) VALUES (?,?)", (snapshot["observedAt"], json_text(resources)))
        store.db.execute("DELETE FROM samples WHERE seq <= (SELECT COALESCE(MAX(seq),0)-? FROM samples)", (config["sampleRetention"],))
    atomic_json(store.path / "processes.json", {"observedAt": snapshot["observedAt"], "processes": list(snapshot["_processes"].values())})
    atomic_json(store.path / "status.json", result)
    return result


class WindowsJob:
    """Observe every descendant, including children whose parent exits between samples."""
    def __init__(self):
        from ctypes import wintypes
        self.kernel = ctypes.WinDLL("kernel32", use_last_error=True)
        self.kernel.CreateJobObjectW.argtypes = [ctypes.c_void_p, wintypes.LPCWSTR]
        self.kernel.CreateJobObjectW.restype = wintypes.HANDLE
        self.kernel.AssignProcessToJobObject.argtypes = [wintypes.HANDLE, wintypes.HANDLE]
        self.kernel.AssignProcessToJobObject.restype = wintypes.BOOL
        self.kernel.QueryInformationJobObject.argtypes = [wintypes.HANDLE, ctypes.c_int, ctypes.c_void_p, wintypes.DWORD, ctypes.c_void_p]
        self.kernel.QueryInformationJobObject.restype = wintypes.BOOL
        self.kernel.CloseHandle.argtypes = [wintypes.HANDLE]
        self.handle = self.kernel.CreateJobObjectW(None, None)
        if not self.handle:
            raise ctypes.WinError(ctypes.get_last_error())

    def assign(self, process):
        if not self.kernel.AssignProcessToJobObject(self.handle, int(process._handle)):
            raise ctypes.WinError(ctypes.get_last_error())

    def pids(self):
        capacity = 64
        while capacity <= 65536:
            buffer = ctypes.create_string_buffer(8 + capacity * ctypes.sizeof(ctypes.c_size_t))
            if self.kernel.QueryInformationJobObject(self.handle, 3, buffer, len(buffer), None):
                assigned, count = (ctypes.c_ulong * 2).from_buffer(buffer)
                if count == assigned and count <= capacity:
                    return list((ctypes.c_size_t * count).from_buffer(buffer, 8))
                capacity *= 2
                continue
            if ctypes.get_last_error() != 234:
                raise ctypes.WinError(ctypes.get_last_error())
            capacity *= 2
        raise ValueError("process tree exceeds 65536 members")

    def close(self):
        if self.handle:
            self.kernel.CloseHandle(self.handle)
            self.handle = None


def background_options():
    return {"creationflags": subprocess.CREATE_NO_WINDOW | subprocess.CREATE_NEW_PROCESS_GROUP} if os.name == "nt" else {"start_new_session": True}


def launch(store, job_id=None):
    result = reserve(store, job_id)
    if not result["reserved"]:
        return result
    job = store.job(result["jobId"])
    if not job["argv"]:
        return {**result, "nextAction": "attach an externally started process using the lease token"}
    run_dir = store.path / "runs" / job["id"]
    run_dir.mkdir(parents=True, exist_ok=True)
    token = result["leaseToken"]
    config = store.get("config")
    # Spawn _worker behind a one-time gate file inside the reservation write transaction,
    # commit launchIntent{workerPid,workerCreatedAt} atomically, then release the gate.
    # _worker cannot touch the DB or spawn payload before seeing the gate file; if launch()
    # fails after Popen, gate is never released, so terminating _worker is completely race-free.
    gate_path = run_dir / f".launch-gate-{uuid.uuid4().hex}"
    process = None
    try:
        with (run_dir / "supervisor.log").open("ab") as log, store.transaction():
            cur = store.job(job["id"])
            if (cur["status"] != "reserved" or cur.get("leaseToken") != token
                    or time.time() - cur["reservedAt"] > config["reservationSeconds"]):
                return {"reserved": False, "jobId": job["id"], "reason": "reservation_not_reserved_or_expired_at_launch"}
            process = subprocess.Popen([sys.executable, "-X", "utf8", "-B", str(Path(__file__).resolve()), "--state", str(store.path),
                                        "_worker", job["id"], "--token", token, "--launch-gate", str(gate_path)],
                                       stdout=log, stderr=log, stdin=subprocess.DEVNULL, **background_options())
            worker_ident = identity(process.pid)
            cur["launchIntent"] = {"at": time.time(), "workerPid": worker_ident["pid"],
                                   "workerCreatedAt": worker_ident["createdAt"]}
            store.save_job(cur)
        # Transaction committed with launchIntent; now release _worker atomically.
        atomic_json(gate_path, {"pid": process.pid})
    except Exception as error:
        # Gate file is never released on this path, so _worker never entered its first
        # DB transaction. Terminate and reap it before deciding on no_execution.
        worker_reaped = process is None
        if process is not None and process.poll() is None:
            try:
                process.terminate()
            except OSError:
                pass
        if process is not None:
            try:
                process.wait(timeout=10)
                worker_reaped = True
            except (subprocess.TimeoutExpired, OSError):
                worker_reaped = False
        try:
            gate_path.unlink(missing_ok=True)
        except OSError:
            pass
        with store.transaction():
            cur = store.job(job["id"])
            li = cur.get("launchIntent")
            # Two cases after worker_reaped: (a) tx rolled back so launchIntent is absent;
            # (b) tx committed launchIntent for OUR process.pid but gate write failed, and
            # we just terminated & reaped that exact _worker. Never clear another PID's marker.
            own_or_absent_marker = li is None or (process is not None and isinstance(li, dict)
                                                  and li.get("workerPid") == process.pid)
            if (worker_reaped and cur["status"] == "reserved"
                    and cur.get("leaseToken") == token and own_or_absent_marker
                    and no_execution(store, cur)):
                if process is None:
                    proof = "popen_oserror_no_process_created"
                elif li is None:
                    proof = "launch_rolled_back_gate_worker_reaped"
                else:
                    proof = "launch_gate_write_failed_worker_reaped"
                cur.pop("launchIntent", None)
                end_unstarted(store, cur, "failed", "supervisor_launch_failed",
                              [{"code": "supervisor_launch_failed", "proof": proof}], time.time())
            store.event("launch_failed", job["id"], detail=f"{type(error).__name__}: {str(error)[:200]}")
        raise
    return {**result, "supervisorPid": process.pid, "runPath": str(run_dir)}


def enforce_deadline(store, job, run_dir):
    # Only opted-in managed payloads have a cooperating runner. Preserve
    # legacy jobs, external attachments and the non-repeatable closeout.
    grace = job.get("timeoutGraceSeconds")
    if not grace or not job.get("resourceControl") or job.get("completionIntent") or job.get("stopRequestedAt"):
        return
    now = time.time()
    try:
        size = sum((run_dir / filename).stat().st_size for filename in ("stdout.log", "stderr.log"))
    except OSError:
        # An unreadable log must not detach a live worker or buy extra time.
        size = job.get("lastLogBytes", 0)
    if not job.get("timeoutNotifiedAt"):
        window = max(grace, job.get("stallSeconds", POLICY_DEFAULTS["stallSeconds"]))
        job.update(timeoutNotifiedAt=now, lastProgressAt=now, lastLogBytes=size,
                   timeoutHardDeadline=now + window)
        store.event("timeout_notice", job["id"], graceSeconds=grace, hardDeadline=now + window)
        return
    if size > job.get("lastLogBytes", 0):
        job.update(lastProgressAt=now, lastLogBytes=size)
    hard = now >= job["timeoutHardDeadline"]
    if hard or now - job["lastProgressAt"] >= grace:
        job.update(stopRequestedAt=now, timeoutTrigger="absolute" if hard else "quiet")
        store.event("timeout_stop_requested", job["id"], reason="elapsed_budget_exceeded",
                    trigger=job["timeoutTrigger"])


LAUNCH_GATE_TIMEOUT_SECONDS = 15.0


def worker(store, job_id, token, launch_gate=None):
    if launch_gate is not None:
        # Spawned by launch(): never touch job rows or spawn payload until launch() has
        # committed launchIntent{workerPid,workerCreatedAt} and released this one-time gate.
        gate = Path(launch_gate)
        deadline = time.monotonic() + LAUNCH_GATE_TIMEOUT_SECONDS
        while not gate.is_file():
            if time.monotonic() >= deadline:
                print("launch_gate_timeout_no_execution", file=sys.stderr, flush=True)
                raise SystemExit(3)
            time.sleep(0.02)
        try:
            gate.unlink()
        except OSError:
            pass
    config = store.get("config")
    run_dir = store.path / "runs" / job_id
    run_dir.mkdir(parents=True, exist_ok=True)
    with store.transaction():
        job = store.job(job_id)
        check_token(job, token)
        if (job["status"] != "reserved" or time.time() - job["reservedAt"] > config["reservationSeconds"]
            or job.get("supervisor") or job.get("startedAt") is not None
            or job.get("root") or job.get("processes")):
            raise ValueError("reservation has already been consumed")
        if attempt_receipt_path(store, job, token).exists():
            raise ValueError("reservation has an unsettled immutable attempt; reconcile it before execution")
        job.pop("launchIntent", None)
        reasons = admission(job, store.scheduling_jobs(), managed_probe(store, config), legacy_state(config["legacyPath"]), config)
        if not reasons:
            reasons = batch_admission(store, job, verify_source=True)
        if reasons:
            now = time.time()
            attempt = job.get("prelaunchAttempts", 0) + 1
            deadline = job.get("prelaunchDeadline", now + job["maxSeconds"])
            errors = frozen_errors(job["bindings"])
            reasons.extend(error for error in errors if error not in reasons)
            retry = attempt < 5 and now < deadline and all(reason["code"] in PRELAUNCH_TRANSIENT for reason in reasons)
            receipt = {"schemaVersion": 1, "jobId": job_id, "commandDigest": job["commandDigest"], "leaseToken": token,
                       "actor": job["owner"], "driven_by": "agent", "status": "failed", "commandStarted": False,
                       "exitCode": None, "treeExited": True, "endedAt": now, "reasons": reasons,
                       "sourceUnchanged": not errors, "bindingErrors": errors, "supervisor": identity(os.getpid())}
            path = record_attempt(store, job, receipt, "prelaunch_refusal")
            job.update(status="queued" if retry else "failed", waitReasons=reasons,
                       attentionReason="prelaunch_capacity_wait" if retry else "prelaunch_admission_changed",
                       prelaunchAttempts=attempt, prelaunchDeadline=deadline)
            if retry:
                job.update(retryAfter=min(deadline, now + min(300, 5 * 2 ** attempt)),
                           prelaunchSupervisor=receipt["supervisor"])
                job.pop("leaseToken", None)
                job.pop("reservedAt", None)
            else:
                atomic_json(run_dir / "receipt.json", receipt)
                job.update(endedAt=now, receiptPath=str(run_dir / "receipt.json"),
                           receiptSha256=digest(run_dir / "receipt.json"), exitCode=None)
            store.save_job(job)
            store.event("unstarted_return", job_id, reasons=reasons, retry=retry,
                        attempt=attempt, receiptPath=str(path), receiptSha256=digest(path))
            return
        if store.get("workflow"):
            job["resourceControl"] = workflow_control.controls(job, store.get("workflow"), run_dir)
        job.update(status="launching", managed=True, supervisor=identity(os.getpid()))
        job.pop("attentionReason", None)
        store.save_job(job)
    env = dict(os.environ, TEMP=config["tempPath"], TMP=config["tempPath"], TMPDIR=config["tempPath"],
               RESOURCE_QUEUE_JOB_ID=job_id, RESOURCE_QUEUE_STATE=str(store.path), RESOURCE_QUEUE_LEASE_TOKEN=token)
    windows_job, process, started = None, None, False
    exit_code, failure, budget_exceeded = None, None, False
    try:
        with (run_dir / "stdout.log").open("xb") as stdout, (run_dir / "stderr.log").open("xb") as stderr:
            if os.name == "nt":
                windows_job = WindowsJob()
            options = background_options()
            if os.name == "nt":
                options["creationflags"] |= 0x00000004  # CREATE_SUSPENDED: assign the Job Object before any command runs.
            argv = job.get("resourceControl", {}).get("launchArgv", job["argv"])
            process = subprocess.Popen(argv, cwd=job["cwd"], env=env, stdin=subprocess.DEVNULL, stdout=stdout, stderr=stderr, **options)
            root = identity(process.pid)
            if windows_job:
                windows_job.assign(process)
            with store.transaction():
                job = store.job(job_id)
                job.update(root=root, startedAt=time.time(), status="running")
                if windows_job:
                    job["processTracking"] = "windows_job"
                store.save_job(job)
                store.event("command_started", job_id, root=root, commandDigest=job["commandDigest"])
            if windows_job:
                psutil.Process(process.pid).resume()
            started = True
            while True:
                snapshot = probe(config)
                job_pids = windows_job.pids() if windows_job else None
                tree = members(root, job.get("processes", []), snapshot["_processes"], job_pids)
                with store.transaction():
                    job = store.job(job_id)
                    update_observation(job, tree)
                    if time.time() - job["startedAt"] > job["maxSeconds"]:
                        budget_exceeded = True
                        if job.get("attentionReason") != "elapsed_budget_exceeded":
                            job.update(status="attention", attentionReason="elapsed_budget_exceeded")
                            store.event("attention", job_id, reason="elapsed_budget_exceeded")
                        enforce_deadline(store, job, run_dir)
                    store.save_job(job)
                exit_code = process.poll()
                if exit_code is not None and not tree and not job_pids:
                    break
                time.sleep(0.5)
    except Exception as error:
        failure = str(error)
        if process and not started:
            # Only the tool's own suspended, unstarted command can be terminated here.
            process.terminate()
            process.wait(timeout=10)
        elif started:
            with store.transaction():
                job = store.job(job_id)
                job.update(status="attention", attentionReason="supervisor_observation_failed")
                store.save_job(job)
                store.event("attention", job_id, reason="supervisor_observation_failed", detail=failure)
            return
    finally:
        if windows_job:
            windows_job.close()  # No kill-on-close or resource-recovery termination policy.
    with store.transaction():
        job = store.job(job_id)
        errors = frozen_errors(job["bindings"])
        if job.get("deliveryCandidate"):
            from task_forest_plan import matches_candidate
            if not matches_candidate(job["cwd"], job["deliveryCandidate"]):
                errors.append({"code": "delivery_candidate_changed", "taskId": job["taskId"]})
        status = "completed" if started and exit_code == 0 and not failure and not budget_exceeded and not errors else "failed"
        receipt = {"schemaVersion": 1, "jobId": job_id, "actor": job["owner"], "driven_by": "agent", "leaseToken": token,
                   "commandDigest": job["commandDigest"], "commandStarted": started, "status": status,
                   "startedAt": job.get("startedAt"), "endedAt": time.time(), "exitCode": exit_code,
                   "treeExited": True, "root": job.get("root"), "processes": job.get("processes", []), "peaks": job["peaks"],
                   "budgetExceeded": budget_exceeded, "sourceUnchanged": not errors, "bindingErrors": errors, "error": failure,
                   "timeoutNotifiedAt": job.get("timeoutNotifiedAt"), "stopRequestedAt": job.get("stopRequestedAt"),
                   "timeoutHardDeadline": job.get("timeoutHardDeadline"), "timeoutTrigger": job.get("timeoutTrigger"),
                   "admissionLane": job.get("admissionLane"),
                   "requestedResources": job.get("requestedResources"), "effectiveResources": job["resources"],
                   "resourceAdjustment": job.get("resourceAdjustment"),
                   "logs": {name: {"path": str(run_dir / name), "sha256": digest(run_dir / name)}
                            for name in ("stdout.log", "stderr.log") if (run_dir / name).exists()}}
        if job.get("resourceControl"):
            control = workflow_control.receipt_result(job, receipt, digest)
            if control.get("noExecutionVerified"):
                status = "failed"
                receipt.update(status=status, payloadStarted=False)
            elif not control["verified"]:
                status = "attention"
                receipt["status"] = status
                job["attentionReason"] = "resource_reclamation_unverified"
            elif control.get("exitCode") != 0 or control.get("status") not in {"released", "reconciled"}:
                status = "failed"
                receipt["status"] = status
        if status == "completed" and job.get("completionIntent"):
            receipt["completionOutcome"] = completion.verify_outcome(job, store.get("workflow"))
            if not receipt["completionOutcome"]["verified"]:
                status = "attention"
                receipt["status"] = status
                job["attentionReason"] = "completion_outcome_unverified"
        record_attempt(store, job, receipt, "execution")
        atomic_json(run_dir / "receipt.json", receipt)
        job.update(status=status, endedAt=receipt["endedAt"], exitCode=exit_code, receiptPath=str(run_dir / "receipt.json"), receiptSha256=digest(run_dir / "receipt.json"))
        store.save_job(job)
        store.event("command_finished", job_id, status=status, exitCode=exit_code, receiptSha256=job["receiptSha256"])


def finish(store, job_id, token, path):
    if store.get("workflow"):
        raise ValueError("managed workflow accepts only worker receipts with verified Task Forest reclamation")
    receipt = read_json(path)
    with store.transaction():
        job = store.job(job_id)
        check_token(job, token)
        if job["status"] not in ACTIVE:
            raise ValueError("job is already terminal")
        if receipt.get("jobId") != job_id or receipt.get("commandDigest") != job["commandDigest"] or receipt.get("driven_by") != "agent" or receipt.get("actor") != job["owner"] or type(receipt.get("exitCode")) is not int:
            raise ValueError("receipt must bind jobId, commandDigest, agent actor and integer exitCode")
        if alive(job.get("supervisor")):
            raise ValueError("supervisor is still running")
        snapshot = probe(store.get("config"))
        if members(job.get("root"), job.get("processes", []), snapshot["_processes"]):
            raise ValueError("process tree is still running")
        if frozen_errors(job["bindings"]):
            raise ValueError("frozen source bindings changed")
        job.update(status="completed" if receipt["exitCode"] == 0 else "failed", exitCode=receipt["exitCode"],
                   receiptPath=str(Path(path).resolve()), receiptSha256=digest(path))
        store.save_job(job)
        store.event("receipt_attached", job_id, status=job["status"], receiptSha256=job["receiptSha256"])
    return public_job(job)


@contextlib.contextmanager
def file_lock(store, name, wait):
    path = store.path if hasattr(store, "path") else Path(store).resolve()
    path.mkdir(parents=True, exist_ok=True)
    with (path / name).open("a+b") as stream:
        if stream.tell() == 0:
            stream.write(b"0")
            stream.flush()
        stream.seek(0)
        if os.name == "nt":
            import errno
            import msvcrt
            if not wait:
                msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                deadline = time.monotonic() + 60.0
                while True:
                    try:
                        msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
                        break
                    except OSError as error:
                        if error.errno not in (errno.EACCES, errno.EDEADLK) or time.monotonic() >= deadline:
                            raise
                        time.sleep(0.05)
        else:
            import fcntl
            fcntl.flock(stream, fcntl.LOCK_EX | (0 if wait else fcntl.LOCK_NB))
        try:
            yield
        finally:
            stream.seek(0)
            if os.name == "nt":
                msvcrt.locking(stream.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(stream, fcntl.LOCK_UN)


def monitor_lock(store):
    return file_lock(store, "monitor.lock", False)


def admission_lock(store):
    return file_lock(store, "admission.lock", True)


def heartbeat(path, generation, period, done):
    # Never share the scheduler connection across threads. A stalled sampler
    # must not make old measurements appear fresh.
    with contextlib.closing(sqlite3.connect(path / "queue.sqlite3", timeout=1, isolation_level=None)) as db:
        while not done.is_set():
            now = time.time()
            try:
                atomic_json(path / "heartbeat.json", {"generation": generation, "heartbeatAt": now})
                db.execute("""UPDATE meta SET data=json_set(data,'$.heartbeatAt',?)
                    WHERE key='monitor' AND json_extract(data,'$.generation')=?
                    AND json_extract(data,'$.status')='running'""", (now, generation))
            except (OSError, sqlite3.Error):
                pass
            done.wait(min(period / 2, 1))


def _record_wake_error(connection, error_type):
    try:
        with connection.transaction():
            connection.event("wake_error", errorType=error_type)
    except Exception:
        # Logging an error must never become the path that kills the wake worker.
        pass

def wake_worker(path, ready, done):
    # Survives transient errors in dispatch_wakes, in error logging itself, or in Store(path)
    # open. Only exits cleanly when done is set; watch() also supervises thread liveness.
    failures = 0
    while not done.is_set():
        try:
            connection = Store(path)
        except Exception:
            failures += 1
            done.wait(min(5.0, 0.2 * min(failures, 25)))
            continue
        try:
            with contextlib.closing(connection):
                while not done.is_set():
                    ready.wait()
                    ready.clear()
                    if done.is_set():
                        return
                    try:
                        continuation_batch.dispatch_wakes(connection)
                        failures = 0
                    except Exception as error:
                        failures += 1
                        try:
                            _record_wake_error(connection, type(error).__name__)
                        except Exception:
                            pass
                        done.wait(min(5.0, 0.1 * min(failures, 50)))
        except Exception:
            failures += 1
            done.wait(min(2.0, 0.2 * min(failures, 10)))


def verify_monitor_entry(store, monitor):
    # A missing ENTRY after migration is drift, not an unregistered queue.
    pin = store.get("routePin")
    if pin is None:
        return
    from queue_routes import verify_active
    facts = verify_active(store.path, store.get("workflow"), monitor)
    if any(pin.get(field) != facts[field] for field in ("packageHash", "program", "registry")):
        raise ValueError("monitor route differs from the installed package")


def watch(store, dispatch=False, interval=None, lock_held=False):
    with contextlib.nullcontext() if lock_held else monitor_lock(store):
        generation = uuid.uuid4().hex
        monitor = {**identity(os.getpid()), "generation": generation, "dispatch": dispatch,
                   "recoverySource": RECOVERY_SOURCE, "resourceQueueSource": RESOURCE_QUEUE_SOURCE,
                   "startedAt": time.time(), "status": "running", "intervalSeconds": interval or store.get("config")["intervalSeconds"],
                   "packageHash": PACKAGE_HASH, "modules": PACKAGE, "heartbeatAt": time.time()}
        with store.transaction():
            verify_monitor_entry(store, monitor)
            store.put("monitor", monitor)
            store.event("monitor_started", identity=monitor)
        done, ready = threading.Event(), threading.Event()
        pulse = threading.Thread(target=heartbeat, args=(store.path, generation, monitor["intervalSeconds"], done), daemon=True)
        wakes = threading.Thread(target=wake_worker, args=(store.path, ready, done), daemon=True)
        pulse.start()
        if dispatch:
            wakes.start()
        wakes_box = [wakes]
        try:
            while store.get("stopMonitor") != generation:
                cycle_started = time.monotonic()
                try:
                    if store.get("workflow"):
                        failures = claims.reconcile(store.db, store.get("workflow"))
                        if failures:
                            with store.transaction():
                                for failure in failures:
                                    store.event("claim_transfer_reconcile_failed", **failure)
                    sample(store)
                    continuation_batch.reconcile_batches(store, settle_unstarted_waits)
                    if dispatch and not wakes_box[0].is_alive():
                        # Last-resort supervision in case a non-Exception BaseException ever escaped.
                        wakes_box[0] = threading.Thread(target=wake_worker, args=(store.path, ready, done), daemon=True)
                        wakes_box[0].start()
                    if dispatch and not store.get("drain") and store.get("stopMonitor") != generation:
                        launch(store)
                        ready.set()
                    with store.transaction():
                        monitor.update(heartbeatAt=time.time(), lastCycleAt=time.time(),
                                       cycleSeconds=round(time.monotonic() - cycle_started, 3))
                        store.put("monitor", monitor)
                except (OSError, ValueError, KeyError, TypeError, sqlite3.Error, psutil.Error, subprocess.SubprocessError) as error:
                    try:
                        with store.transaction():
                            store.event("monitor_error", detail=str(error))
                    except (OSError, sqlite3.Error):
                        pass
                deadline = cycle_started + (interval or store.get("config")["intervalSeconds"])
                while time.monotonic() < deadline and store.get("stopMonitor") != generation:
                    time.sleep(0.2)
        finally:
            done.set()
            ready.set()
            pulse.join(timeout=2)
            if dispatch:
                wakes_box[0].join(timeout=3)
            with store.transaction():
                monitor.update(status="stopped", stoppedAt=time.time())
                store.put("monitor", monitor)
                store.event("monitor_stopped", generation=generation)
                last = store.get("snapshot")
                if last:
                    last["monitor"] = monitor
                    store.put("snapshot", last)
            if last:
                atomic_json(store.path / "status.json", last)


def start_monitor(store, dispatch=False, interval=None):
    with store.transaction():
        existing = store.get("monitor")
        verify_monitor_entry(store, {"generation": None, "resourceQueueSource": RESOURCE_QUEUE_SOURCE,
                                     "recoverySource": RECOVERY_SOURCE, "modules": PACKAGE, "packageHash": PACKAGE_HASH})
        if existing and existing.get("status") == "running" and alive(existing):
            verify_monitor_entry(store, existing)
            return {"started": False, "reason": "already_running", "monitor": existing}
        try:
            with monitor_lock(store):
                pass
        except OSError:
            return {"started": False, "reason": "observer_gate_held", "monitor": existing}
        before = existing.get("generation") if existing else None
        args = [sys.executable, "-X", "utf8", "-B", str(Path(__file__).resolve()), "--state", str(store.path), "watch"]
        if dispatch:
            args.append("--dispatch")
        if interval:
            args.extend(["--interval", str(interval)])
        with (store.path / "monitor.log").open("ab") as log:
            process = subprocess.Popen(args, stdout=log, stderr=log, stdin=subprocess.DEVNULL, **background_options())
    for _ in range(100):
        monitor = store.get("monitor")
        if monitor and monitor.get("generation") != before and alive(monitor):
            started = completion.same_python_invocation(monitor["pid"], process.pid)
            return {"started": started, "monitor": monitor, "statusPath": str(store.path / "status.json")}
        if process.poll() is not None:
            raise ValueError("monitor failed to start; read " + str(store.path / "monitor.log"))
        time.sleep(0.05)
    raise ValueError("monitor startup not yet observed; inspect the existing PID before another start")


class Parser(argparse.ArgumentParser):
    def error(self, message):
        raise ValueError(message)


def main():
    default_state = os.environ.get("RESOURCE_QUEUE_STATE", str(Path.cwd() / ".agent-workbench/resource-queue"))
    parser = Parser(description=__doc__)
    parser.add_argument("--state", default=default_state)
    commands = parser.add_subparsers(dest="command", required=True)
    init = commands.add_parser("init")
    init.add_argument("--legacy")
    init.add_argument("--policy")
    status = commands.add_parser("status")
    status.add_argument("--refresh", action="store_true")
    commands.add_parser("sample")
    jobs = commands.add_parser("jobs")
    jobs.add_argument("--all", action="store_true")
    inspect = commands.add_parser("inspect")
    inspect.add_argument("id")
    commands.add_parser("transfer-receipt", help="Read a committed legacy migration").add_argument("operation_id")
    events = commands.add_parser("events")
    events.add_argument("--limit", type=int, default=20)
    processes = commands.add_parser("processes")
    processes.add_argument("--limit", type=int, default=30)
    processes.add_argument("--name")
    add = commands.add_parser("enqueue")
    add.add_argument("--file", required=True)
    submit = commands.add_parser("submit", help="Bind and enqueue one command; the monitor owns waiting and execution")
    submit.add_argument("--id")
    submit.add_argument("--session-id", default=os.environ.get("CODEX_SESSION_ID"))
    submit.add_argument("--worktree", required=True)
    submit.add_argument("--task-id")
    submit.add_argument("--claim-epoch", type=int)
    submit.add_argument("--supersedes", help="Link a changed request to the original unstarted job")
    submit.add_argument("--batch", help="Bind this command to the current checkpoint's unsealed batch")
    submit.add_argument("--complete-proposal", help="Apply one saved task completion through the managed runner")
    submit.add_argument("--untracked-reason")
    submit.add_argument("--memory-mib", type=int, required=True)
    submit.add_argument("--disk-mib", type=int, default=64)
    submit.add_argument("--profile", choices=("auto", "light", "medium", "preflight", "heavy"), default="auto")
    heavy_group = submit.add_mutually_exclusive_group()
    heavy_group.add_argument("--heavy", dest="heavy", action="store_true")
    heavy_group.add_argument("--no-heavy", dest="heavy", action="store_false")
    submit.set_defaults(heavy=None)
    submit.add_argument("--cpu-slots", type=int, default=1)
    submit.add_argument("--max-queue-seconds", type=int)
    submit.add_argument("--compact-memory-mib", type=int)
    submit.add_argument("--degrade-after-seconds", type=int, default=300)
    submit.add_argument("--timeout-grace-seconds", type=int)
    submit.add_argument("--priority", type=int, default=5)
    submit.add_argument("--max-seconds", type=int, default=3600)
    submit.add_argument("--bind", action="append", default=[])
    submit.add_argument("--depends-on", action="append", default=[])
    submit.add_argument("argv", nargs=argparse.REMAINDER)
    work = commands.add_parser("work", help="Read execution facts and changes for a session")
    work.add_argument("--session-id")
    work.add_argument("--task-id")
    work.add_argument("--after", type=int, default=0)
    work.add_argument("--wait-seconds", type=int, default=0)
    batch = commands.add_parser("batch", help="Seal and inspect a checkpoint's command set")
    actions = batch.add_subparsers(dest="batch_action", required=True)
    for action in ("seal", "read", "bind-delivery", "consume", "subscribe"):
        command = actions.add_parser(action)
        command.add_argument("id")
        if action != "read":
            command.add_argument("--session-id", default=os.environ.get("CODEX_SESSION_ID"))
            command.add_argument("--claim-epoch", type=int, required=True)
        if action in {"seal", "subscribe"}:
            command.add_argument("--task-id", required=True)
        if action == "subscribe":
            command.add_argument("--mode", required=True, choices=["node", "resource", "share"])
            command.add_argument("--source", required=True, help="watched node ID or resource/verification job ID")
        if action == "seal":
            command.add_argument("--job-id", action="append", required=True)
            command.add_argument("--critical", action="append", default=[])
        if action == "bind-delivery":
            command.add_argument("--channel", required=True, help="Path to the owning App Server registration JSON")
        if action == "consume":
            command.add_argument("--wake-id", required=True)
            command.add_argument("--turn-id", required=True)
            command.add_argument("--receipts", required=True, help="JSON mapping job IDs to verified receipt SHA256")
    for name in ("reserve", "run", "cancel"):
        command = commands.add_parser(name)
        command.add_argument("id")
        if name == "cancel":
            command.add_argument("--token")
            command.add_argument("--session-id", default=os.environ.get("CODEX_SESSION_ID"))
            command.add_argument("--claim-epoch", type=int)
    commands.add_parser("run-next")
    settlement = commands.add_parser("settle-cancelled", help="Record verified no-execution evidence for one cancelled job")
    settlement.add_argument("id")
    interrupted = commands.add_parser("settle-interrupted", help="Record verified reclamation with an unknown command result")
    interrupted.add_argument("id")
    attaching = commands.add_parser("attach")
    attaching.add_argument("id")
    attaching.add_argument("--token", required=True)
    attaching.add_argument("--pid", type=int, required=True)
    attaching.add_argument("--created", type=float, required=True)
    finishing = commands.add_parser("finish")
    finishing.add_argument("id")
    finishing.add_argument("--token", required=True)
    finishing.add_argument("--receipt", required=True)
    tracking = commands.add_parser("track")
    tracking.add_argument("--id", required=True)
    tracking.add_argument("--pid", type=int, required=True)
    tracking.add_argument("--created", type=float)
    tracking.add_argument("--owner", required=True)
    tracking.add_argument("--thread-id")
    for name in ("start", "watch"):
        command = commands.add_parser(name)
        command.add_argument("--dispatch", action="store_true")
        command.add_argument("--interval", type=int)
    commands.add_parser("stop")
    internal = commands.add_parser("_worker")
    internal.add_argument("id")
    internal.add_argument("--token", required=True)
    internal.add_argument("--launch-gate")
    args = parser.parse_args()
    if getattr(args, "interval", None) is not None and not 1 <= args.interval <= 60:
        raise ValueError("interval must be 1..60 seconds")
    if args.command == "watch":
        path = Path(args.state).resolve()
        with monitor_lock(path):
            store = Store(path)
            try:
                watch(store, args.dispatch, args.interval, lock_held=True)
                print(json_text({"monitor": store.get("monitor")}))
            finally:
                store.close()
        return
    store = Store(args.state)
    try:
        if args.command == "init":
            updates = read_json(args.policy) if args.policy else {}
            if args.legacy:
                updates["legacyPath"] = args.legacy
            result = {"statePath": str(store.path), "policy": configure(store, updates)}
        elif args.command in {"status", "sample"}:
            result = sample(store) if args.command == "sample" or args.refresh or not store.get("snapshot") else store.get("snapshot")
            result["ageSeconds"] = round(time.time() - result["observedAt"], 3)
            result["fresh"] = result["ageSeconds"] <= max(15, store.get("config")["intervalSeconds"] * 3)
            result["monitor"] = store.get("monitor")
            if result["monitor"]:
                result["monitor"]["alive"] = alive(result["monitor"])
        elif args.command == "jobs":
            result = [public_job(j) for j in store.jobs() if args.all or j["status"] not in TERMINAL]
        elif args.command == "transfer-receipt":
            result = claims.migration_receipt(store.db, args.operation_id)
        elif args.command == "inspect":
            result = public_job(store.job(args.id))
        elif args.command == "events":
            result = store.events(integer(args.limit, "limit", 1, 1000))
        elif args.command == "processes":
            result = read_json(store.path / "processes.json") if (store.path / "processes.json").exists() else {"observedAt": None, "processes": []}
            values = result["processes"]
            if args.name:
                values = [p for p in values if args.name.lower() in (p["name"] or "").lower()]
            result["processes"] = sorted(values, key=lambda p: p["rssBytes"], reverse=True)[:integer(args.limit, "limit", 1, 10000)]
        elif args.command == "enqueue":
            result = public_job(enqueue(store, read_json(args.file), cli=True))
        elif args.command == "submit":
            argv = args.argv[1:] if args.argv and args.argv[0] == "--" else args.argv
            if not args.session_id or (not argv and not args.complete_proposal):
                raise ValueError("session-id and a command after -- are required")
            spec = {"id": args.id or "run-" + uuid.uuid4().hex,
                "owner": "codex/" + args.session_id, "threadId": args.session_id, "taskId": args.task_id,
                "claimEpoch": args.claim_epoch, "supersedes": args.supersedes, "batchId": args.batch,
                "untrackedReason": args.untracked_reason, "cwd": str(Path(args.worktree).resolve()), "argv": argv,
                "resources": {"memoryMiB": args.memory_mib, "commitMiB": args.memory_mib, "diskMiB": args.disk_mib, "cpuSlots": args.cpu_slots},
                "profile": "heavy" if args.complete_proposal else args.profile, "compactMemoryMiB": args.compact_memory_mib,
                "degradeAfterSeconds": args.degrade_after_seconds,
                "priority": args.priority, "maxSeconds": args.max_seconds, "bindings": args.bind, "dependsOn": args.depends_on}
            if args.max_queue_seconds is not None:
                spec["maxQueueSeconds"] = args.max_queue_seconds
            if args.timeout_grace_seconds is not None:
                spec["timeoutGraceSeconds"] = args.timeout_grace_seconds
            if args.heavy is not None:
                spec["resources"]["heavy"] = args.heavy
            if args.complete_proposal:
                if argv or not args.task_id or not store.get("workflow"):
                    raise ValueError("complete-proposal requires a registered task and generates its own command")
                spec["resources"]["heavy"] = True
                spec = completion.prepare_intent(store.get("workflow"), spec, args.complete_proposal,
                    store.path / "runs" / spec["id"] / "completion-input.json")
            result = public_job(enqueue(store, spec, cli=True))
        elif args.command == "work":
            deadline = time.monotonic() + min(60, max(0, args.wait_seconds))
            while True:
                result = workflow_view({"state": str(store.path)}, args.session_id, args.task_id, args.after)
                if result["events"] or time.monotonic() >= deadline:
                    break
                time.sleep(min(2, max(0, deadline - time.monotonic())))
        elif args.command == "batch":
            if args.batch_action == "read":
                result = continuation_batch.get(store, args.id)
            elif not args.session_id:
                raise ValueError("a real session ID is required")
            elif args.batch_action == "subscribe":
                from task_forest_coordination import subscribe
                result = subscribe(store, args.id, args.task_id, args.session_id, args.claim_epoch, args.mode, args.source)
            elif args.batch_action == "seal":
                result = continuation_batch.seal(store, args.id, args.task_id, args.session_id,
                                                 args.claim_epoch, args.job_id, args.critical)
            elif args.batch_action == "bind-delivery":
                result = continuation_batch.bind_delivery(store, args.id, args.session_id, args.claim_epoch,
                    read_json(args.channel))
            else:
                result = continuation_batch.receive(store, args.id, args.wake_id, args.session_id,
                                                     args.claim_epoch, args.turn_id, read_json(args.receipts))
        elif args.command == "reserve":
            result = reserve(store, args.id)
        elif args.command in {"run", "run-next"}:
            result = launch(store, args.id if args.command == "run" else None)
        elif args.command == "attach":
            result = attach(store, args.id, args.token, args.pid, args.created)
        elif args.command == "finish":
            result = finish(store, args.id, args.token, args.receipt)
        elif args.command == "settle-cancelled":
            result = settle_cancelled(store, args.id)
        elif args.command == "settle-interrupted":
            result = settle_interrupted(store, args.id)
        elif args.command == "track":
            result = track(store, args.id, args.pid, args.owner, args.thread_id, args.created)
        elif args.command == "cancel":
            with store.transaction():
                job = store.job(args.id)
                if job.get("taskId") and claims.pending(store.db, job["taskId"]):
                    raise ValueError("claim transfer pending")
                if job.get("recipientClaimEpoch", job.get("claimEpoch")) is not None or job.get("legacyTransfer"):
                    _, errors = workflow_control.binding({
                        **job, "recipientSessionId": args.session_id, "recipientClaimEpoch": args.claim_epoch,
                        "completionIntent": None,
                    }, store.get("workflow"))
                    if not args.session_id or errors:
                        raise ValueError("cancel requires current claim ownership")
                if job["status"] == "reserved" or (job["status"] == "attention" and job.get("attentionReason") == "reservation_expired_requires_reconciliation"):
                    check_token(job, args.token)
                elif job["status"] != "queued":
                    raise ValueError("cancel only accepts queued or unstarted reserved jobs")
                if job.get("supervisor") or job.get("root"):
                    raise ValueError("job has already started")
                if job["status"] == "queued":
                    ended = time.time()
                    binding_errors = frozen_errors(job["bindings"])
                    receipt = {"schemaVersion": 1, "jobId": job["id"],
                        "commandDigest": job["commandDigest"], "leaseToken": job.get("leaseToken"),
                        "actor": job["owner"], "driven_by": "agent", "status": "cancelled",
                        "commandStarted": False, "exitCode": None, "treeExited": True,
                        "endedAt": ended, "reasons": [{"code": "cancelled_before_start"}],
                        "sourceUnchanged": not binding_errors, "bindingErrors": binding_errors}
                    record_attempt(store, job, receipt, "cancelled_before_start")
                    path = receipt_path(store, job)
                    atomic_json(path, receipt)
                    job.update(endedAt=ended, exitCode=None, receiptPath=str(path),
                               receiptSha256=digest(path), waitReasons=[])
                job["status"] = "cancelled"
                store.save_job(job)
                store.event("cancelled", job["id"], receiptSha256=job.get("receiptSha256"),
                            commandStarted=job.get("startedAt") is not None)
                result = public_job(job)
        elif args.command == "start":
            result = start_monitor(store, args.dispatch, args.interval)
        elif args.command == "watch":
            watch(store, args.dispatch, args.interval)
            result = {"monitor": store.get("monitor")}
        elif args.command == "stop":
            monitor = store.get("monitor")
            with store.transaction():
                if monitor:
                    store.put("stopMonitor", monitor["generation"])
                    store.event("monitor_stop_requested", generation=monitor["generation"])
            result = {"stopRequested": bool(monitor), "monitor": monitor}
        elif args.command == "_worker":
            worker(store, args.id, args.token, launch_gate=args.launch_gate)
            result = public_job(store.job(args.id))
        print(json_text(result))
    finally:
        store.close()


if __name__ == "__main__":
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    try:
        main()
    except (ValueError, KeyError, TypeError, OSError, sqlite3.Error, psutil.Error) as error:
        print(json_text({"ok": False, "error": str(error), **getattr(error, "detail", {})}))
        sys.exit(1)

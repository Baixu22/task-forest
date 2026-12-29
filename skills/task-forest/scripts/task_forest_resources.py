#!/usr/bin/env python3
"""Windows resource snapshot, admission, and verified process reclamation for Task Forest."""
from __future__ import annotations

import argparse
import ctypes
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import time
import uuid
from ctypes import wintypes
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

DB_DEFAULT = Path(os.environ.get("LOCALAPPDATA") or Path.home()) / "TaskForest" / "resources.sqlite3"
SCRATCH_DEFAULT = Path(os.environ.get("LOCALAPPDATA") or Path.home()) / "TaskForest" / "scratch"
MIB = 1024 * 1024
ACTIVE = ("starting", "running", "cleanup_failed")
ACTIVE_PLACEHOLDERS = ",".join("?" for _ in ACTIVE)
JOB_OBJECT_ALL_ACCESS = 0x1F001F
JOB_OBJECT_QUERY = 0x0004
JOB_OBJECT_TERMINATE = 0x0008
JOB_OBJECT_EXTENDED_LIMIT_INFORMATION = 9
JOB_OBJECT_BASIC_PROCESS_ID_LIST = 3
JOB_OBJECT_LIMIT_PROCESS_MEMORY = 0x00000100
JOB_OBJECT_LIMIT_JOB_MEMORY = 0x00000200
JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE = 0x00002000
CREATE_SUSPENDED = 0x00000004
CREATE_UNICODE_ENVIRONMENT = 0x00000400
EXTENDED_STARTUPINFO_PRESENT = 0x00080000
PROC_THREAD_ATTRIBUTE_JOB_LIST = 0x0002000D
WAIT_OBJECT_0 = 0
WAIT_TIMEOUT = 0x102
INFINITE = 0xFFFFFFFF
ERROR_FILE_NOT_FOUND = 2


class MEMORYSTATUSEX(ctypes.Structure):
    _fields_ = [
        ("dwLength", wintypes.DWORD), ("dwMemoryLoad", wintypes.DWORD),
        ("ullTotalPhys", ctypes.c_ulonglong), ("ullAvailPhys", ctypes.c_ulonglong),
        ("ullTotalPageFile", ctypes.c_ulonglong), ("ullAvailPageFile", ctypes.c_ulonglong),
        ("ullTotalVirtual", ctypes.c_ulonglong), ("ullAvailVirtual", ctypes.c_ulonglong),
        ("ullAvailExtendedVirtual", ctypes.c_ulonglong),
    ]


class IO_COUNTERS(ctypes.Structure):
    _fields_ = [(name, ctypes.c_ulonglong) for name in (
        "ReadOperationCount", "WriteOperationCount", "OtherOperationCount",
        "ReadTransferCount", "WriteTransferCount", "OtherTransferCount",
    )]


class BASIC_LIMIT_INFORMATION(ctypes.Structure):
    _fields_ = [
        ("PerProcessUserTimeLimit", ctypes.c_longlong),
        ("PerJobUserTimeLimit", ctypes.c_longlong),
        ("LimitFlags", wintypes.DWORD),
        ("MinimumWorkingSetSize", ctypes.c_size_t),
        ("MaximumWorkingSetSize", ctypes.c_size_t),
        ("ActiveProcessLimit", wintypes.DWORD),
        ("Affinity", ctypes.c_size_t),
        ("PriorityClass", wintypes.DWORD),
        ("SchedulingClass", wintypes.DWORD),
    ]


class EXTENDED_LIMIT_INFORMATION(ctypes.Structure):
    _fields_ = [
        ("BasicLimitInformation", BASIC_LIMIT_INFORMATION),
        ("IoInfo", IO_COUNTERS),
        ("ProcessMemoryLimit", ctypes.c_size_t),
        ("JobMemoryLimit", ctypes.c_size_t),
        ("PeakProcessMemoryUsed", ctypes.c_size_t),
        ("PeakJobMemoryUsed", ctypes.c_size_t),
    ]


class BASIC_PROCESS_ID_LIST(ctypes.Structure):
    _fields_ = [
        ("NumberOfAssignedProcesses", wintypes.DWORD),
        ("NumberOfProcessIdsInList", wintypes.DWORD),
        ("ProcessIdList", ctypes.c_size_t * 1),
    ]


class STARTUPINFO(ctypes.Structure):
    _fields_ = [
        ("cb", wintypes.DWORD), ("lpReserved", wintypes.LPWSTR),
        ("lpDesktop", wintypes.LPWSTR), ("lpTitle", wintypes.LPWSTR),
        ("dwX", wintypes.DWORD), ("dwY", wintypes.DWORD),
        ("dwXSize", wintypes.DWORD), ("dwYSize", wintypes.DWORD),
        ("dwXCountChars", wintypes.DWORD), ("dwYCountChars", wintypes.DWORD),
        ("dwFillAttribute", wintypes.DWORD), ("dwFlags", wintypes.DWORD),
        ("wShowWindow", wintypes.WORD), ("cbReserved2", wintypes.WORD),
        ("lpReserved2", ctypes.POINTER(ctypes.c_ubyte)),
        ("hStdInput", wintypes.HANDLE), ("hStdOutput", wintypes.HANDLE),
        ("hStdError", wintypes.HANDLE),
    ]


class STARTUPINFOEX(ctypes.Structure):
    _fields_ = [("StartupInfo", STARTUPINFO), ("lpAttributeList", ctypes.c_void_p)]


class PROCESS_INFORMATION(ctypes.Structure):
    _fields_ = [
        ("hProcess", wintypes.HANDLE), ("hThread", wintypes.HANDLE),
        ("dwProcessId", wintypes.DWORD), ("dwThreadId", wintypes.DWORD),
    ]


class FILETIME(ctypes.Structure):
    _fields_ = [("dwLowDateTime", wintypes.DWORD), ("dwHighDateTime", wintypes.DWORD)]


def now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def mib(value: int | float) -> int:
    return int(value // MIB)


def windows_only() -> None:
    if os.name != "nt":
        raise RuntimeError("资源额度与进程回收目前要求 Windows。")


def kernel32() -> Any:
    windows_only()
    return ctypes.WinDLL("kernel32", use_last_error=True)


def memory_status() -> MEMORYSTATUSEX:
    api = kernel32()
    api.GlobalMemoryStatusEx.argtypes = [ctypes.POINTER(MEMORYSTATUSEX)]
    api.GlobalMemoryStatusEx.restype = wintypes.BOOL
    status = MEMORYSTATUSEX()
    status.dwLength = ctypes.sizeof(status)
    if not api.GlobalMemoryStatusEx(ctypes.byref(status)):
        raise ctypes.WinError(ctypes.get_last_error())
    return status


def db_path(args: argparse.Namespace) -> Path:
    return Path(args.db or os.environ.get("TASK_FOREST_RESOURCE_DB") or DB_DEFAULT).expanduser().resolve()


def connect(path: Path) -> sqlite3.Connection:
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=10, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA busy_timeout=10000")
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS runs (
            run_id TEXT PRIMARY KEY, session_id TEXT NOT NULL, task_id TEXT,
            worktree TEXT NOT NULL, requested_memory_mib INTEGER NOT NULL,
            controller_pid INTEGER NOT NULL, controller_created TEXT NOT NULL,
            job_name TEXT NOT NULL, child_pid INTEGER, child_created TEXT,
            scratch_path TEXT NOT NULL, scratch_root TEXT NOT NULL, status TEXT NOT NULL,
            process_reclaimed INTEGER, scratch_reclaimed INTEGER,
            peak_job_memory_mib INTEGER, started_at TEXT NOT NULL,
            heartbeat_at TEXT NOT NULL, ended_at TEXT, details_json TEXT
        );
        CREATE INDEX IF NOT EXISTS idx_runs_status ON runs(status);
        CREATE TABLE IF NOT EXISTS events (
            id INTEGER PRIMARY KEY, run_id TEXT, event TEXT NOT NULL,
            at TEXT NOT NULL, details_json TEXT NOT NULL
        );
    """)
    return conn


def event(conn: sqlite3.Connection, run_id: str | None, name: str, details: dict[str, Any]) -> None:
    conn.execute(
        "INSERT INTO events(run_id,event,at,details_json) VALUES(?,?,?,?)",
        (run_id, name, now(), json.dumps(details, ensure_ascii=False, sort_keys=True)),
    )
    conn.execute("DELETE FROM events WHERE id NOT IN (SELECT id FROM events ORDER BY id DESC LIMIT 500)")


def current_process_created(handle: int | None = None) -> str:
    api = kernel32()
    api.GetCurrentProcess.restype = wintypes.HANDLE
    api.GetProcessTimes.argtypes = [wintypes.HANDLE] * 5
    api.GetProcessTimes.restype = wintypes.BOOL
    creation, exit_time, kernel_time, user_time = FILETIME(), FILETIME(), FILETIME(), FILETIME()
    proc = handle or api.GetCurrentProcess()
    if not api.GetProcessTimes(proc, ctypes.byref(creation), ctypes.byref(exit_time), ctypes.byref(kernel_time), ctypes.byref(user_time)):
        raise ctypes.WinError(ctypes.get_last_error())
    ticks = (creation.dwHighDateTime << 32) | creation.dwLowDateTime
    return str(ticks)


def same_process_alive(pid: int | None, created: str | None) -> bool:
    if not pid or not created:
        return False
    api = kernel32()
    api.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
    api.OpenProcess.restype = wintypes.HANDLE
    api.WaitForSingleObject.argtypes = [wintypes.HANDLE, wintypes.DWORD]
    api.WaitForSingleObject.restype = wintypes.DWORD
    handle = api.OpenProcess(0x00101000, False, pid)  # SYNCHRONIZE | PROCESS_QUERY_LIMITED_INFORMATION
    if not handle:
        error = ctypes.get_last_error()
        if error == 87:  # ERROR_INVALID_PARAMETER: no process with this PID
            return False
        if error == 5:  # ERROR_ACCESS_DENIED: fail closed
            return True
        raise ctypes.WinError(error)
    try:
        if current_process_created(handle) != created:
            return False
        return api.WaitForSingleObject(handle, 0) == WAIT_TIMEOUT
    finally:
        api.CloseHandle(handle)


def make_job(name: str, memory_limit: int) -> int:
    api = kernel32()
    api.CreateJobObjectW.argtypes = [ctypes.c_void_p, wintypes.LPCWSTR]
    api.CreateJobObjectW.restype = wintypes.HANDLE
    job = api.CreateJobObjectW(None, name)
    if not job:
        raise ctypes.WinError(ctypes.get_last_error())
    limits = EXTENDED_LIMIT_INFORMATION()
    limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE | JOB_OBJECT_LIMIT_PROCESS_MEMORY | JOB_OBJECT_LIMIT_JOB_MEMORY
    limits.ProcessMemoryLimit = memory_limit
    limits.JobMemoryLimit = memory_limit
    api.SetInformationJobObject.argtypes = [wintypes.HANDLE, ctypes.c_int, ctypes.c_void_p, wintypes.DWORD]
    api.SetInformationJobObject.restype = wintypes.BOOL
    if not api.SetInformationJobObject(job, JOB_OBJECT_EXTENDED_LIMIT_INFORMATION, ctypes.byref(limits), ctypes.sizeof(limits)):
        error = ctypes.get_last_error()
        api.CloseHandle(job)
        raise ctypes.WinError(error)
    return int(job)


def open_job(name: str, access: int = JOB_OBJECT_QUERY | JOB_OBJECT_TERMINATE) -> int | None:
    api = kernel32()
    api.OpenJobObjectW.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.LPCWSTR]
    api.OpenJobObjectW.restype = wintypes.HANDLE
    handle = api.OpenJobObjectW(access, False, name)
    if handle:
        return int(handle)
    error = ctypes.get_last_error()
    if error == ERROR_FILE_NOT_FOUND:
        return None
    raise ctypes.WinError(error)


def job_pids(job: int) -> list[int]:
    api = kernel32()
    api.QueryInformationJobObject.argtypes = [wintypes.HANDLE, ctypes.c_int, ctypes.c_void_p, wintypes.DWORD, ctypes.POINTER(wintypes.DWORD)]
    api.QueryInformationJobObject.restype = wintypes.BOOL
    count = 32
    while count <= 65536:
        size = BASIC_PROCESS_ID_LIST.ProcessIdList.offset + ctypes.sizeof(ctypes.c_size_t) * count
        buffer = ctypes.create_string_buffer(size)
        returned = wintypes.DWORD()
        if not api.QueryInformationJobObject(job, JOB_OBJECT_BASIC_PROCESS_ID_LIST, buffer, size, ctypes.byref(returned)):
            error = ctypes.get_last_error()
            if error == 122:  # ERROR_INSUFFICIENT_BUFFER
                count *= 2
                continue
            raise ctypes.WinError(error)
        info = ctypes.cast(buffer, ctypes.POINTER(BASIC_PROCESS_ID_LIST)).contents
        pids = (ctypes.c_size_t * count).from_buffer(buffer, BASIC_PROCESS_ID_LIST.ProcessIdList.offset)
        return [int(pids[i]) for i in range(min(info.NumberOfProcessIdsInList, count))]
    raise RuntimeError("Job Object 中的进程数量超过回收检查上限。")


def job_peak_mib(job: int) -> int:
    api = kernel32()
    api.QueryInformationJobObject.argtypes = [wintypes.HANDLE, ctypes.c_int, ctypes.c_void_p, wintypes.DWORD, ctypes.POINTER(wintypes.DWORD)]
    api.QueryInformationJobObject.restype = wintypes.BOOL
    limits = EXTENDED_LIMIT_INFORMATION()
    returned = wintypes.DWORD()
    if not api.QueryInformationJobObject(job, JOB_OBJECT_EXTENDED_LIMIT_INFORMATION, ctypes.byref(limits), ctypes.sizeof(limits), ctypes.byref(returned)):
        raise ctypes.WinError(ctypes.get_last_error())
    return mib(limits.PeakJobMemoryUsed)


def terminate_job(job: int, timeout_seconds: float = 15.0) -> bool:
    api = kernel32()
    api.TerminateJobObject.argtypes = [wintypes.HANDLE, wintypes.UINT]
    api.TerminateJobObject.restype = wintypes.BOOL
    api.WaitForSingleObject.argtypes = [wintypes.HANDLE, wintypes.DWORD]
    api.WaitForSingleObject.restype = wintypes.DWORD
    api.TerminateJobObject(job, 130)
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        if not job_pids(job):
            return True
        time.sleep(0.1)
    return not job_pids(job)


def create_suspended(command: list[str], cwd: Path, scratch: Path, job: int) -> PROCESS_INFORMATION:
    api = kernel32()
    api.CreateProcessW.argtypes = [
        wintypes.LPCWSTR, wintypes.LPWSTR, ctypes.c_void_p, ctypes.c_void_p,
        wintypes.BOOL, wintypes.DWORD, ctypes.c_void_p, wintypes.LPCWSTR,
        ctypes.POINTER(STARTUPINFO), ctypes.POINTER(PROCESS_INFORMATION),
    ]
    api.CreateProcessW.restype = wintypes.BOOL
    api.InitializeProcThreadAttributeList.argtypes = [ctypes.c_void_p, wintypes.DWORD, wintypes.DWORD, ctypes.POINTER(ctypes.c_size_t)]
    api.InitializeProcThreadAttributeList.restype = wintypes.BOOL
    api.UpdateProcThreadAttribute.argtypes = [ctypes.c_void_p, wintypes.DWORD, ctypes.c_size_t, ctypes.c_void_p, ctypes.c_size_t, ctypes.c_void_p, ctypes.POINTER(ctypes.c_size_t)]
    api.UpdateProcThreadAttribute.restype = wintypes.BOOL
    api.DeleteProcThreadAttributeList.argtypes = [ctypes.c_void_p]
    api.DeleteProcThreadAttributeList.restype = None
    env = os.environ.copy()
    env.update({"TEMP": str(scratch), "TMP": str(scratch), "TMPDIR": str(scratch), "TASK_FOREST_RESOURCE_SCRATCH": str(scratch)})
    env_block = ctypes.create_unicode_buffer("\0".join(f"{k}={v}" for k, v in sorted(env.items(), key=lambda item: item[0].upper())) + "\0\0")
    startup = STARTUPINFOEX()
    startup.StartupInfo.cb = ctypes.sizeof(startup)
    attr_size = ctypes.c_size_t()
    api.InitializeProcThreadAttributeList(None, 1, 0, ctypes.byref(attr_size))
    if not attr_size.value:
        raise ctypes.WinError(ctypes.get_last_error())
    attr_buffer = ctypes.create_string_buffer(attr_size.value)
    attr_pointer = ctypes.cast(attr_buffer, ctypes.c_void_p)
    if not api.InitializeProcThreadAttributeList(attr_pointer, 1, 0, ctypes.byref(attr_size)):
        raise ctypes.WinError(ctypes.get_last_error())
    startup.lpAttributeList = attr_pointer
    jobs = (wintypes.HANDLE * 1)(job)
    if not api.UpdateProcThreadAttribute(attr_pointer, 0, PROC_THREAD_ATTRIBUTE_JOB_LIST, ctypes.cast(jobs, ctypes.c_void_p), ctypes.sizeof(jobs), None, None):
        error = ctypes.get_last_error()
        api.DeleteProcThreadAttributeList(attr_pointer)
        raise ctypes.WinError(error)
    info = PROCESS_INFORMATION()
    cmdline = ctypes.create_unicode_buffer(subprocess.list2cmdline(command))
    try:
        startup_pointer = ctypes.cast(ctypes.byref(startup), ctypes.POINTER(STARTUPINFO))
        if not api.CreateProcessW(None, cmdline, None, None, False, CREATE_SUSPENDED | CREATE_UNICODE_ENVIRONMENT | EXTENDED_STARTUPINFO_PRESENT, env_block, str(cwd), startup_pointer, ctypes.byref(info)):
            raise ctypes.WinError(ctypes.get_last_error())
    finally:
        api.DeleteProcThreadAttributeList(attr_pointer)
    return info


def resume_child(info: PROCESS_INFORMATION) -> None:
    api = kernel32()
    api.ResumeThread.argtypes = [wintypes.HANDLE]
    api.ResumeThread.restype = wintypes.DWORD
    if api.ResumeThread(info.hThread) == 0xFFFFFFFF:
        error = ctypes.get_last_error()
        api.TerminateProcess.argtypes = [wintypes.HANDLE, wintypes.UINT]
        api.TerminateProcess.restype = wintypes.BOOL
        api.WaitForSingleObject.argtypes = [wintypes.HANDLE, wintypes.DWORD]
        api.WaitForSingleObject.restype = wintypes.DWORD
        api.TerminateProcess(info.hProcess, 1)
        api.WaitForSingleObject(info.hProcess, 5000)
        raise ctypes.WinError(error)


def close_handle(handle: int | None) -> None:
    if handle:
        kernel32().CloseHandle(handle)


def sample_disks(paths: list[Path]) -> list[dict[str, Any]]:
    seen: set[str] = set()
    rows = []
    for path in paths:
        try:
            existing = path if path.exists() else path.parent
            usage = shutil.disk_usage(existing)
        except OSError:
            continue
        key = str(existing.anchor or existing).casefold()
        if key in seen:
            continue
        seen.add(key)
        rows.append({"volume": str(existing.anchor or existing), "total_gib": round(usage.total / (1024**3), 2), "free_gib": round(usage.free / (1024**3), 2), "used_percent": round((usage.total - usage.free) / max(usage.total, 1) * 100, 1)})
    return rows


def path_free_mib(path: Path) -> int:
    probe = path
    while not probe.exists() and probe.parent != probe:
        probe = probe.parent
    return shutil.disk_usage(probe).free // MIB


def select_scratch_root(minimum_mib: int) -> Path:
    override = os.environ.get("TASK_FOREST_RESOURCE_SCRATCH_ROOT")
    if override:
        return Path(override).expanduser().resolve()
    primary = SCRATCH_DEFAULT.resolve()
    if minimum_mib == 0 or path_free_mib(primary) >= minimum_mib:
        return primary
    for raw in (os.environ.get("TEMP"), os.environ.get("TMP")):
        if not raw:
            continue
        candidate = (Path(raw).expanduser() / "TaskForestResourceScratch").resolve()
        if candidate.anchor.casefold() == primary.anchor.casefold():
            continue
        if path_free_mib(candidate) >= minimum_mib:
            return candidate
    return primary


def fixed_drives() -> list[Path]:
    api = kernel32()
    api.GetLogicalDrives.restype = wintypes.DWORD
    api.GetDriveTypeW.argtypes = [wintypes.LPCWSTR]
    api.GetDriveTypeW.restype = wintypes.UINT
    mask = int(api.GetLogicalDrives())
    return [Path(f"{chr(65 + index)}:\\") for index in range(26) if mask & (1 << index) and api.GetDriveTypeW(f"{chr(65 + index)}:\\") == 3]


import queue_policy

def system_snapshot(conn: sqlite3.Connection) -> dict[str, Any]:
    status = memory_status()
    total = mib(status.ullTotalPhys)
    available = mib(status.ullAvailPhys)
    page_total = mib(status.ullTotalPageFile)
    page_available = mib(status.ullAvailPageFile)
    safety = max(0, int(os.environ.get("TF_RESOURCE_SAFETY_MIB", "1536")))
    pagefile_allowance = max(0, int(os.environ.get("TF_RESOURCE_PAGEFILE_ALLOWANCE_MIB", "5120")))
    cap_percent = min(95, max(10, int(os.environ.get("TF_RESOURCE_MAX_MEMORY_PERCENT", "70"))))
    conn.execute("BEGIN IMMEDIATE")
    try:
        reconcile(conn)
        ledger = queue_policy.reservations(conn, sys.modules[__name__])
        reserved = ledger["reservedMiB"]
        conn.execute("COMMIT")
    except BaseException:
        conn.execute("ROLLBACK")
        raise
    budget = queue_policy.budget_limit(total, ledger, commit_free=page_available)
    roots = fixed_drives()
    roots.append(Path(os.environ.get("LOCALAPPDATA") or Path.home()))
    disks = sample_disks(roots)
    disk_floor = max(0, int(os.environ.get("TF_RESOURCE_MIN_FREE_DISK_MIB", "1024")))
    scratch = select_scratch_root(disk_floor)
    return {
        "at": now(), "memory": {"total_mib": total, "available_mib": available, "used_percent": int(status.dwMemoryLoad), "pagefile_total_mib": page_total, "pagefile_available_mib": page_available},
        "logical_cpus": os.cpu_count(), "memory_reservations_mib": reserved,
        "new_work_budget_mib": max(0, budget - ledger["residualMiB"]), "memory_residual_mib": ledger["residualMiB"], "dead_reservations": ledger["deadReservations"], "declared_reservations_mib": ledger["declaredMiB"], "safety_floor_mib": safety,
        "pagefile_allowance_mib": pagefile_allowance,
        "max_memory_percent": cap_percent, "disk_floor_mib": disk_floor,
        "disk_below_floor_volumes": [disk["volume"] for disk in disks if disk["free_gib"] * 1024 < disk_floor],
        "scratch_root": str(scratch), "disks": disks,
    }


def scratch_base(args: argparse.Namespace) -> Path:
    return Path(args.scratch_root).expanduser().resolve() if args.scratch_root else select_scratch_root(args.min_free_disk_mib)


def remove_owned_scratch(path: Path, run_id: str, base: Path) -> bool:
    try:
        import failed_run_recovery as recovery
        if Path(recovery.__file__).resolve() != Path(__file__).resolve().with_name("failed_run_recovery.py"):
            return False
        return recovery.remove_run_scratch(path, run_id, base)
    except (ImportError, AttributeError, OSError):
        return False


def reconcile_one(conn: sqlite3.Connection, row: sqlite3.Row) -> dict[str, Any]:
    run_id = row["run_id"]
    if same_process_alive(row["controller_pid"], row["controller_created"]):
        return {"run_id": run_id, "action": "active"}
    job = open_job(row["job_name"])
    # If the owner exited and the named job vanished, KILL_ON_JOB_CLOSE handled the tree.
    process_reclaimed = job is None
    if job is not None:
        try:
            process_reclaimed = terminate_job(job)
        finally:
            close_handle(job)
        # A named Job Object can remain open briefly after its last process exits.
        remaining_job = open_job(row["job_name"])
        if remaining_job is not None:
            process_reclaimed = process_reclaimed and not job_pids(remaining_job)
            close_handle(remaining_job)
    process_reclaimed = process_reclaimed and not same_process_alive(row["child_pid"], row["child_created"])
    scratch_reclaimed = remove_owned_scratch(Path(row["scratch_path"]), run_id, Path(row["scratch_root"]))
    verified = process_reclaimed and scratch_reclaimed
    status = "reconciled" if verified else "cleanup_failed"
    details = json.loads(row["details_json"] or "{}")
    details.update(process_reclaimed=process_reclaimed, scratch_reclaimed=scratch_reclaimed, verified=verified)
    conn.execute("UPDATE runs SET status=?,process_reclaimed=?,scratch_reclaimed=?,ended_at=?,details_json=? WHERE run_id=?", (status, int(process_reclaimed), int(scratch_reclaimed), now(), json.dumps(details), run_id))
    event(conn, run_id, "orphan_reconciled", details)
    return {"run_id": run_id, "action": status, **details}


def reconcile(conn: sqlite3.Connection) -> list[dict[str, Any]]:
    rows = conn.execute(f"SELECT * FROM runs WHERE status IN ({ACTIVE_PLACEHOLDERS})", ACTIVE).fetchall()
    return [reconcile_one(conn, row) for row in rows]


def scan_candidates(older_days: int, limit: int, max_entries: int) -> dict[str, Any]:
    cutoff = time.time() - older_days * 86400
    roots = []
    for raw in (os.environ.get("TEMP"), os.environ.get("TMP"), str(Path(os.environ.get("LOCALAPPDATA") or Path.home()) / "Temp")):
        if raw:
            path = Path(raw).expanduser().resolve()
            if path.exists() and path.is_dir() and path not in roots:
                roots.append(path)
    files: list[dict[str, Any]] = []
    scanned = 0
    omitted = False
    total = 0
    per_root: dict[str, int] = {str(root): 0 for root in roots}
    for root in roots:
        stack = [root]
        while stack:
            directory = stack.pop()
            try:
                with os.scandir(directory) as entries:
                    for entry in entries:
                        scanned += 1
                        if scanned > max_entries:
                            omitted = True
                            stack.clear()
                            break
                        try:
                            if entry.is_symlink() or (entry.stat(follow_symlinks=False).st_file_attributes & 0x400):
                                continue
                            if entry.is_dir(follow_symlinks=False):
                                stack.append(Path(entry.path))
                            elif entry.is_file(follow_symlinks=False):
                                stat = entry.stat(follow_symlinks=False)
                                if stat.st_mtime <= cutoff:
                                    total += stat.st_size
                                    per_root[str(root)] += stat.st_size
                                    files.append({"path": entry.path, "size_mib": round(stat.st_size / MIB, 2), "modified_at": datetime.fromtimestamp(stat.st_mtime, timezone.utc).isoformat(timespec="seconds"), "review_required": True})
                        except (OSError, AttributeError):
                            continue
            except OSError:
                continue
            if omitted:
                break
        if omitted:
            break
    files.sort(key=lambda item: item["size_mib"], reverse=True)
    return {"at": now(), "older_than_days": older_days, "scanned_entries": min(scanned, max_entries), "scan_complete": not omitted, "candidate_bytes_mib": round(total / MIB, 2), "candidate_files": files[:limit], "candidate_bytes_by_temp_root_mib": {key: round(value / MIB, 2) for key, value in per_root.items()}, "deletion": "未执行；候选文件可能仍被进程使用，逐项复核后再清理。"}


def start_run(args: argparse.Namespace) -> dict[str, Any]:
    from task_forest_workflow import authorize_run
    authorize_run(args)
    windows_only()
    args.session_id = args.session_id.strip()
    if not args.session_id:
        raise ValueError("--session-id 不能为空。")
    if not args.command:
        raise ValueError("run 需要在 -- 后提供要执行的命令。")
    if args.memory_mib <= 0:
        raise ValueError("--memory-mib 必须大于 0。")
    if args.min_free_disk_mib < 0:
        raise ValueError("--min-free-disk-mib 不能小于 0。")
    worktree = Path(args.worktree).expanduser().resolve()
    if not worktree.is_dir():
        raise ValueError(f"工作树不存在：{worktree}")
    base = scratch_base(args)
    base.mkdir(parents=True, exist_ok=True)
    run_id = uuid.uuid4().hex
    scratch = base / run_id
    job_name = f"Local\\TaskForestResource-{run_id}"
    pid = os.getpid()
    created = current_process_created()
    conn = connect(db_path(args))
    info: PROCESS_INFORMATION | None = None
    job: int | None = None
    failure: str | None = None
    exit_code: int | None = None
    peak = 0
    started = now()
    reservation_written = False
    record_created = False
    process_reclaimed = False
    scratch_reclaimed = False
    child_created: str | None = None
    try:
        conn.execute("BEGIN IMMEDIATE")
        reconcile(conn)
        status = memory_status()
        total_mib = mib(status.ullTotalPhys)
        available_mib = mib(status.ullAvailPhys)
        safety = max(0, int(os.environ.get("TF_RESOURCE_SAFETY_MIB", "1536")))
        pagefile_allowance = max(0, int(os.environ.get("TF_RESOURCE_PAGEFILE_ALLOWANCE_MIB", "5120")))
        cap_percent = min(95, max(10, int(os.environ.get("TF_RESOURCE_MAX_MEMORY_PERCENT", "70"))))
        ledger = queue_policy.reservations(conn, sys.modules[__name__])
        active = ledger["residualMiB"]
        budget = queue_policy.budget_limit(total_mib, ledger, commit_free=mib(status.ullAvailPageFile))
        rejection = None
        if args.memory_mib + active > budget:
            rejection = f"资源申请未获准：请求 {args.memory_mib} MiB，当前可新增预算 {max(0, budget-active)} MiB；活动租约 {active} MiB，安全余量 {safety} MiB。"
        disk_free: dict[str, int] = {}
        for path in (worktree, base):
            volume = path.anchor or str(path)
            if volume.casefold() not in disk_free:
                disk_free[volume] = shutil.disk_usage(path).free // MIB
        low_volumes = [f"{volume} {free} MiB" for volume, free in disk_free.items() if free < args.min_free_disk_mib]
        if low_volumes and rejection is None:
            rejection = f"磁盘可用空间低于 {args.min_free_disk_mib} MiB：{', '.join(low_volumes)}。"
        if rejection:
            conn.execute("INSERT INTO runs(run_id,session_id,task_id,worktree,requested_memory_mib,controller_pid,controller_created,job_name,scratch_path,scratch_root,status,started_at,heartbeat_at,ended_at,details_json) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", (run_id, args.session_id, args.task_id, str(worktree), args.memory_mib, pid, created, job_name, str(scratch), str(base), "rejected", started, started, now(), json.dumps({"error": rejection, "disk_free_mib": disk_free})))
            event(conn, run_id, "resource_rejected", {"requested_memory_mib": args.memory_mib, "active_reserved_mib": active, "budget_mib": budget, "session_id": args.session_id, "task_id": args.task_id, "reason": rejection, "disk_free_mib": disk_free})
            conn.execute("COMMIT")
            record_created = True
            raise RuntimeError(rejection)
        pre = {"available_memory_mib": available_mib, "disk_free_mib": disk_free, "active_reserved_mib": active, "new_work_budget_mib": max(0, budget-active)}
        conn.execute("INSERT INTO runs(run_id,session_id,task_id,worktree,requested_memory_mib,controller_pid,controller_created,job_name,scratch_path,scratch_root,status,started_at,heartbeat_at,details_json) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)", (run_id, args.session_id, args.task_id, str(worktree), args.memory_mib, pid, created, job_name, str(scratch), str(base), "starting", started, started, json.dumps({"pre": pre})))
        event(conn, run_id, "resource_reserved", {"requested_memory_mib": args.memory_mib, "session_id": args.session_id, "task_id": args.task_id})
        conn.execute("COMMIT")
        reservation_written = True
        record_created = True

        scratch.mkdir()
        (scratch / ".taskforest-resource-run").write_text(run_id, encoding="utf-8")
        job = make_job(job_name, args.memory_mib * MIB)
        info = create_suspended(args.command, worktree, scratch, job)
        child_created = current_process_created(int(info.hProcess))
        conn.execute("UPDATE runs SET child_pid=?,child_created=?,heartbeat_at=? WHERE run_id=?", (info.dwProcessId, child_created, now(), run_id))
        resume_child(info)
        conn.execute("UPDATE runs SET status='running',heartbeat_at=? WHERE run_id=?", (now(), run_id))
        api = kernel32()
        api.WaitForSingleObject.argtypes = [wintypes.HANDLE, wintypes.DWORD]
        api.WaitForSingleObject.restype = wintypes.DWORD
        api.GetExitCodeProcess.argtypes = [wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD)]
        api.GetExitCodeProcess.restype = wintypes.BOOL
        last_heartbeat = time.monotonic()
        while True:
            result = api.WaitForSingleObject(info.hProcess, 1000)
            if getattr(args, "queue_deadline", None) and queue_policy.stop_requested(args.queue_deadline):
                exit_code = 124
                failure = "elapsed_budget_exceeded"
                break
            if result == WAIT_OBJECT_0:
                code = wintypes.DWORD()
                if not api.GetExitCodeProcess(info.hProcess, ctypes.byref(code)):
                    raise ctypes.WinError(ctypes.get_last_error())
                exit_code = int(code.value)
                if not getattr(args, "wait_for_tree", False) or not job_pids(job):
                    break
                time.sleep(0.1)
            if result not in (WAIT_TIMEOUT, WAIT_OBJECT_0):
                raise ctypes.WinError(ctypes.get_last_error())
            if time.monotonic() - last_heartbeat > 15:
                conn.execute("UPDATE runs SET heartbeat_at=? WHERE run_id=?", (now(), run_id))
                last_heartbeat = time.monotonic()
    except KeyboardInterrupt:
        failure = "用户中断；已请求终止该资源租约下的进程。"
        exit_code = 130
    except BaseException as exc:
        failure = f"{type(exc).__name__}: {exc}"
    finally:
        if job is not None:
            try:
                remaining = job_pids(job)
                if remaining:
                    process_reclaimed = terminate_job(job)
                else:
                    process_reclaimed = True
                peak = job_peak_mib(job)
            except Exception as exc:
                failure = failure or f"进程回收检查失败：{exc}"
            close_handle(job)
            job = None
            if info is not None and process_reclaimed:
                kernel32().WaitForSingleObject(ctypes.c_void_p(int(info.hProcess)), 5000)
            try:
                still_named = open_job(job_name)
                if still_named is not None:
                    process_reclaimed = process_reclaimed and not job_pids(still_named)
                    close_handle(still_named)
                if info is not None and same_process_alive(int(info.dwProcessId), child_created):
                    process_reclaimed = False
            except Exception as exc:
                failure = failure or f"Job Object 关闭核验失败：{exc}"
                process_reclaimed = False
        elif info is None:
            # No child could have started before it was assigned to a Job Object.
            process_reclaimed = True
        if info is not None:
            close_handle(int(info.hThread))
            close_handle(int(info.hProcess))
        scratch_reclaimed = remove_owned_scratch(scratch, run_id, base)
        verified = process_reclaimed and scratch_reclaimed
        final_status = "rejected" if record_created and not reservation_written else ("released" if verified and not failure else ("failed" if verified else "cleanup_failed"))
        details = {"process_reclaimed": process_reclaimed, "scratch_reclaimed": scratch_reclaimed, "verified": verified, "peak_job_memory_mib": peak, "exit_code": exit_code, "error": failure}
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        if reservation_written:
            conn.execute("UPDATE runs SET status=?,process_reclaimed=?,scratch_reclaimed=?,peak_job_memory_mib=?,ended_at=?,heartbeat_at=?,details_json=? WHERE run_id=?", (final_status, int(process_reclaimed), int(scratch_reclaimed), peak, now(), now(), json.dumps(details, ensure_ascii=False), run_id))
            event(conn, run_id, "resource_released" if verified else "reclamation_failed", details)
        elif not record_created:
            conn.execute("BEGIN IMMEDIATE")
            event(conn, run_id, "request_rejected", {"error": failure})
            conn.execute("COMMIT")
        if not reservation_written:
            scratch_reclaimed = remove_owned_scratch(scratch, run_id, base)
        conn.close()
    post = memory_status()
    return {"run_id": run_id, "status": final_status, "process_reclaimed": process_reclaimed if reservation_written else None, "scratch_reclaimed": scratch_reclaimed if reservation_written else None, "reclamation_verified": (process_reclaimed and scratch_reclaimed) if reservation_written else None, "requested_memory_mib": args.memory_mib, "peak_job_memory_mib": peak, "exit_code": exit_code, "memory_before_mib": pre.get("available_memory_mib") if reservation_written else None, "memory_after_mib": mib(post.ullAvailPhys), "worktree": str(worktree), "task_id": args.task_id, "error": failure}


def cmd_snapshot(args: argparse.Namespace) -> int:
    conn = connect(db_path(args))
    result = system_snapshot(conn)
    conn.close()
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


def cmd_candidates(args: argparse.Namespace) -> int:
    if args.older_days < 0 or args.limit < 1 or args.max_entries < 1:
        raise ValueError("候选扫描参数必须为非负年龄和正数上限。")
    print(json.dumps(scan_candidates(args.older_days, args.limit, args.max_entries), ensure_ascii=False, indent=2))
    return 0


def cmd_recover(args: argparse.Namespace) -> int:
    conn = connect(db_path(args))
    conn.execute("BEGIN IMMEDIATE")
    rows = reconcile(conn)
    conn.execute("COMMIT")
    print(json.dumps({"at": now(), "recovered": rows}, ensure_ascii=False, indent=2))
    conn.close()
    return 0 if all(item.get("action") != "cleanup_failed" for item in rows) else 2


def cmd_runs(args: argparse.Namespace) -> int:
    if not 1 <= args.limit <= 500:
        raise ValueError("--limit 范围为 1–500。")
    conn = connect(db_path(args))
    rows = conn.execute("SELECT run_id,session_id,task_id,worktree,requested_memory_mib,status,process_reclaimed,scratch_reclaimed,peak_job_memory_mib,started_at,ended_at,details_json FROM runs ORDER BY started_at DESC LIMIT ?", (args.limit,)).fetchall()
    result = [dict(row) for row in rows]
    for item in result:
        item["details"] = json.loads(item.pop("details_json") or "{}")
    print(json.dumps(result, ensure_ascii=False, indent=2))
    conn.close()
    return 0


def cmd_run(args: argparse.Namespace) -> int:
    if args.command and args.command[0] == "--":
        args.command = args.command[1:]
    result = start_run(args)
    from task_forest_workflow import write_result
    write_result(args, result)
    print(json.dumps(result, ensure_ascii=False, indent=2))
    if result["status"] == "rejected":
        return 1
    if not result["reclamation_verified"]:
        return 3
    if result["error"]:
        return 1
    return int(result["exit_code"] or 0)


def parser() -> argparse.ArgumentParser:
    root = argparse.ArgumentParser(description="Task Forest 本机资源盘点、会话准入和回收核验")
    root.add_argument("--db", help="资源状态 SQLite 路径；默认位于 LocalAppData\\TaskForest")
    subs = root.add_subparsers(dest="action", required=True)
    snap = subs.add_parser("snapshot", help="读取系统内存、可新增预算和磁盘余量")
    snap.set_defaults(func=cmd_snapshot)
    candidates = subs.add_parser("candidates", help="扫描较旧临时文件，仅报告候选，不删除")
    candidates.add_argument("--older-days", type=int, default=7)
    candidates.add_argument("--limit", type=int, default=30)
    candidates.add_argument("--max-entries", type=int, default=100000)
    candidates.set_defaults(func=cmd_candidates)
    recover = subs.add_parser("recover", help="核验并回收崩溃会话遗留的资源租约")
    recover.set_defaults(func=cmd_recover)
    runs = subs.add_parser("runs", help="查看近期资源申请与回收结果")
    runs.add_argument("--limit", type=int, default=30)
    runs.set_defaults(func=cmd_runs)
    run = subs.add_parser("run", help="在受内存上限和子进程回收保护的 Job Object 中执行命令")
    run.add_argument("--wait-for-tree", action="store_true", help="Wait for managed descendants after the root exits")
    run.add_argument("--receipt-file", help="Write an append-only resource receipt for the queue")
    run.add_argument("--session-id", required=True)
    run.add_argument("--worktree", required=True)
    run.add_argument("--task-id")
    run.add_argument("--memory-mib", type=int, required=True, help="该执行阶段的 Job Object 内存额度")
    run.add_argument("--min-free-disk-mib", type=int, default=int(os.environ.get("TF_RESOURCE_MIN_FREE_DISK_MIB", "1024")), help="工作树和专属临时目录所在盘启动前的最低空间；可用 0 关闭")
    run.add_argument("--scratch-root", help="专属临时目录根路径")
    run.add_argument("command", nargs=argparse.REMAINDER, help="-- 后的命令与参数")
    run.set_defaults(func=cmd_run)
    return root


def main() -> int:
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="backslashreplace")
    args = parser().parse_args()
    try:
        return args.func(args)
    except (OSError, sqlite3.Error, RuntimeError, ValueError) as exc:
        print(f"资源控制错误：{exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())

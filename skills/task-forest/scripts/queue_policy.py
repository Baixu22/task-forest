"""Shared admission arithmetic for the monitor and the Windows resource runner."""
import hashlib
import json
import os
from pathlib import Path
import time
from graphlib import CycleError, TopologicalSorter

import psutil

MIB = 1024 ** 2


def ceiling(total):
    percent = min(95, max(10, int(os.environ.get("TF_RESOURCE_MAX_MEMORY_PERCENT", "70"))))
    return int(total) * percent // 100


def budget_limit(total, facts, commit_free=None):
    """Total budget for residual reservations plus a new request.

    Live processes' current commit is already deducted by the OS from
    commitFreeBytes. Only unrealized growth (residualMiB) is charged again.
    """
    limit = ceiling(total)
    if commit_free is not None:
        safety = max(0, int(os.environ.get("TF_RESOURCE_SAFETY_MIB", "1536")))
        limit = min(limit, max(0, int(commit_free) - max(safety, 1024)))
    return max(0, int(limit))


def remaining(total, free, facts, commit_free=None):
    residual = facts.get("residualMiB", facts.get("reservedMiB", 0))
    limit = budget_limit(total, facts, commit_free=commit_free)
    return max(0, limit - int(residual))


def _memory_usage(pids, psutil_module=psutil):
    rss = 0
    commit = 0
    alive_pids = []
    for pid in pids:
        try:
            info = psutil_module.Process(pid).memory_info()
        except psutil_module.Error:
            continue
        rss += int(getattr(info, "rss", 0) or 0)
        pagefile = getattr(info, "pagefile", None)
        private = getattr(info, "private", None)
        charge = pagefile if pagefile is not None else (private if private is not None else getattr(info, "vms", rss))
        commit += int(charge or rss)
        alive_pids.append(pid)
    return alive_pids, rss // MIB, commit // MIB


def reservations(db, api):
    """Measure residual memory reservations without recovery side effects.

    - Proven dead runs (no Job Object members, dead controller, dead/absent child)
      contribute zero memory budget even if their row says cleanup_failed.
    - Live runs contribute max(0, request - current commit) residual, because OS
      free physical memory and free commit already exclude resident usage.
    - Rows whose process identity cannot be proven dead contribute their full
      request (fail-safe) and are counted in uncertainReservations.
    """
    columns = {row[1] for row in db.execute("PRAGMA table_info(runs)")}
    needed = ("requested_memory_mib", "controller_pid", "controller_created", "job_name",
              "child_pid", "child_created", "status", "process_reclaimed")
    names = ", ".join(name for name in needed if name in columns)
    rows = db.execute(f"SELECT {names} FROM runs WHERE status IN ('starting','running','cleanup_failed')")
    col_names = [column[0] for column in rows.description]
    reserved = 0
    live_reserved = 0
    residual = 0
    live_rss = 0
    live_commit = 0
    live_count = 0
    dead = 0
    uncertain = 0
    counted_pids = set()
    for values in rows:
        row = dict(zip(col_names, values))
        request = max(0, int(row.get("requested_memory_mib") or 0))
        reserved += request
        handle = None
        try:
            pid = row.get("controller_pid")
            created = row.get("controller_created")
            child_pid = row.get("child_pid")
            child_created = row.get("child_created")
            if not (pid and created and row.get("job_name")):
                raise ValueError("incomplete controller identity")
            live = bool(api.same_process_alive(pid, created))
            child_live = bool(api.same_process_alive(child_pid, child_created)) if (child_pid and child_created) else False
            handle = api.open_job(row["job_name"], api.JOB_OBJECT_QUERY) if row.get("job_name") else None
            members = set(api.job_pids(handle)) if handle else set()
            if not members and not live and not child_live:
                if child_pid and not child_created and not row.get("process_reclaimed"):
                    raise ValueError("child identity missing creation time")
                dead += 1
                continue
            if members:
                stable = members - counted_pids
                alive_pids, rss_mib, commit_mib = _memory_usage(stable)
                # Recheck job membership after sampling to exclude mid-sample exits.
                still = set(api.job_pids(handle)) if handle else set(alive_pids)
                if len(still) != len(members):
                    raise ValueError("job membership changed during sample")
                counted_pids.update(alive_pids)
                live_rss += rss_mib
                live_commit += commit_mib
                credit_commit = min(request, commit_mib)
            else:
                credit_commit = 0
            live_count += 1
            live_reserved += request
            residual += max(0, request - credit_commit)
        except (OSError, ValueError, TypeError, AttributeError, psutil.Error):
            uncertain += 1
            residual += request
        finally:
            if handle:
                try:
                    api.close_handle(handle)
                except Exception:
                    pass
    return {
        "reservedMiB": live_reserved,
        "declaredMiB": reserved,
        "liveReservedMiB": live_reserved,
        "residualMiB": residual,
        "liveRssMiB": live_rss,
        "liveCommitMiB": live_commit,
        "liveCount": live_count,
        "deadReservations": dead,
        "uncertainReservations": uncertain,
    }


class CapacityError(ValueError):
    def __init__(self, resource, maximum):
        self.detail = {"code": "request_exceeds_capacity", "resource": resource,
                       "maximum": maximum, "suggested": {resource: maximum}}
        super().__init__("request_exceeds_capacity: " + resource + " exceeds " + str(maximum))


def auto_heavy(argv, resources, config, heavy_pattern):
    if not argv:
        return True
    exe = Path(str(argv[0])).stem.lower()
    if exe in {"cargo", "rustc", "tsgo", "electron"}:
        return True
    if heavy_pattern.search(" ".join(str(a) for a in argv)):
        return True
    return bool(resources["memoryMiB"] > config.get("mediumMemoryMiB", 2048)
                or resources.get("cpuSlots", 1) > 1)


def effective_heavy(job, config, heavy_pattern):
    resources = job["resources"]
    if not resources.get("heavy") or "profile" in job or job.get("completionIntent"):
        return bool(resources.get("heavy"))
    # Pre-profile submit always set heavy. Limit the compatibility exception to
    # the old light envelope. Never reinterpret an already running supervisor.
    if (job.get("status") in ("queued", "reserved") and not job.get("startedAt")
            and resources["memoryMiB"] <= config.get("lightMemoryMiB", 768)):
        return auto_heavy(job.get("argv"), resources, config, heavy_pattern)
    return True


def lane(job, config, heavy_pattern, *, managed):
    # A completion still needs its exact frozen heavy=True proposal contract.
    # Only workflow_control.binding can authorize execution in this lane.
    resources = job["resources"]
    small = resources["memoryMiB"] <= config.get("lightMemoryMiB", 768) and resources["cpuSlots"] == 1
    if managed and job.get("completionIntent") and small and resources["heavy"]:
        return "completion"
    if effective_heavy(job, config, heavy_pattern):
        return "heavy"
    return "light" if small else "medium"


def launch_headroom(resources, config):
    """Bound the cold-start working set, not a second reservation of the job limit."""
    memory = resources["memoryMiB"]
    if not config["minFreeMiB"] or memory <= config["lightMemoryMiB"]:
        return 0
    return min(config["launchReserveMiB"], (memory + 7) // 8)


def profile(spec, resources, config, managed, heavy_pattern, *, cli=False):
    mode = spec.get("profile", "auto")
    if mode not in ("auto", "light", "medium", "preflight", "heavy"):
        raise ValueError("unknown profile")
    if mode == "medium" and auto_heavy(spec.get("argv"), resources, config, heavy_pattern):
        raise ValueError("medium requires a single-slot non-heavy command within mediumMemoryMiB")
    explicit_heavy = "heavy" in spec.get("resources", {})
    if not explicit_heavy:
        if mode in ("light", "medium", "preflight"):
            resources["heavy"] = False
        elif mode == "heavy":
            resources["heavy"] = True
        else:
            resources["heavy"] = auto_heavy(spec.get("argv"), resources, config, heavy_pattern)
    total_mib = psutil.virtual_memory().total // MIB
    cap = ceiling(total_mib)
    if (managed or cli) and resources["memoryMiB"] > cap:
        raise CapacityError("memoryMiB", cap)
    if (managed or cli) and resources["cpuSlots"] > config["cpuSlots"]:
        raise CapacityError("cpuSlots", config["cpuSlots"])
    return mode


def order(job, config, now):
    age = max(0, now - (job.get("createdAt") or now)) // max(1, config.get("agingSeconds", 300))
    return max(0, job.get("priority", 5) - age), job.get("createdAt") or now, job["id"]


def cycle_victims(jobs, config, now):
    # Only edges between pending jobs can form a dependency cycle. A running
    # holder cannot wait on another queue prerequisite after admission.
    pending = {j["id"]: j for j in jobs if j["status"] == "queued"}
    graph = {key: set(j.get("dependsOn", ())).intersection(pending) for key, j in pending.items()}
    while graph:
        try:
            TopologicalSorter({k: sorted(graph[k]) for k in sorted(graph)}).prepare()
            break
        except CycleError as error:
            cycle = list(error.args[1])
            members = [k for k in cycle if k in graph]
            if not members:
                break
            victim = max(members, key=lambda key: order(pending[key], config, now))
            yield victim, sorted(set(members))
            graph.pop(victim, None)


def signature(reasons):
    # Counts, live availableMiB measurements and short-lived PID churn do not
    # change the semantic blocker or its holder set.
    fields = ("code", "path", "jobId", "taskId", "status", "names", "owner", "activeJobs", "outputs", "requiredMiB", "limit")
    def key(reason):
        result = {k: sorted(reason[k]) if isinstance(reason[k], list) else reason[k]
                  for k in fields if k in reason}
        if reason.get("externalPids") or reason.get("pids"):
            result["external"] = True
        return result
    return sorted((key(r) for r in reasons), key=lambda r: json.dumps(r, sort_keys=True))


def package(root):
    return {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(Path(root).glob("*.py"))
            if not p.name.startswith(("test_", "check_"))}


def package_hash(manifest):
    payload = json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def stop_requested(deadline):
    """The cooperating runner terminates only its own Job Object in finally."""
    if time.time() < deadline:
        return False
    try:
        import sqlite3
        from contextlib import closing
        path = Path(os.environ["RESOURCE_QUEUE_STATE"]) / "queue.sqlite3"
        with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=1)) as db:
            row = db.execute("SELECT data FROM jobs WHERE id=?", (os.environ["RESOURCE_QUEUE_JOB_ID"],)).fetchone()
        job = json.loads(row[0]) if row else {}
        root = job.get("root") or {}
        return bool(job.get("stopRequestedAt") and job.get("timeoutNotifiedAt")
                    and job.get("status") == "attention" and job.get("managed")
                    and root.get("pid") == os.getpid()
                    and job.get("leaseToken") == os.environ.get("RESOURCE_QUEUE_LEASE_TOKEN")
                    and job.get("attentionReason") == "elapsed_budget_exceeded")
    except Exception:
        return False

# Local resource management

The resource helper coordinates Windows 10+ sessions that use separate repositories or worktrees. It reads live physical and page-file memory, fixed-drive free space, and active memory reservations. It stores resource runs in `%LOCALAPPDATA%\TaskForest\resources.sqlite3`, so sessions running as the same Windows user share one admission budget and run history. Override the path with `TASK_FOREST_RESOURCE_DB` or `--db` only when a separate pool is intentional.

## Shared execution workflow

Run `task_forest.py activity --workspace <repo>` for current claims, `--developing`
for recent development, or pass a node ID for its current plan and queue details.
On a staged project, after claiming a task, persist its goal, Harness spec, budget
and steps with task_forest.py plan ID --worktree TREE --file PLAN.json.
Advance with --revision N --advance EVIDENCE, record independent review with
--review REPORT.json, and prefix live steps with the configured [stage] name.
Check the task before resuming after transfer. Use --adopt with a handoff note.

For a registered workspace, use the shared queue's `submit` (or existing `enqueue`)
for every heavy local command. The queue applies the Task Forest runner and verifies
its receipt automatically. Read `task_forest.py work --workspace <repo> --session-id
<id>` on continuation and before reporting progress; pass its cursor as `--after`
with `--wait-seconds 60` for changes. Do not create per-chat budget polling scripts.
`show/list/todo` include current execution facts and mark narratives older than
receipts. Queue completion is command evidence; task acceptance retains its contract.
Valid claims and worktree/candidate bindings are checked by the queue. Pending or
unverified execution blocks task closure. A direct runner invocation in a registered
workspace returns the queue entrypoint. Unregistered workspaces keep the per-command
runner workflow below. Arbitrary shell commands are observable but not sandboxed by
this skill; never present them as managed executions.

## Model operating policy

Use this workflow proactively whenever planning concurrent local sessions/worktrees or launching memory-intensive work such as builds, tests, compiles, packaging, or large scans. Check capacity before increasing concurrency and before each heavy command; no resource-specific reminder from the user is needed. Lightweight file reads, `rg`, and `git status` can run without a reservation.

When a volume is below the disk floor or more space is needed, run `candidates` to identify old temporary files for review. The scan is evidence for investigation, not permission to delete: inspect the candidate paths and determine whether they are safe before any cleanup. If `scan_complete` is false, treat the reported size as partial.

The pool controls local commands launched through `run`. It does not reserve resources for the assistant conversation or for unrelated applications. Each reservation covers one command, not the lifetime of a chat or worktree. Use the same stable `--session-id` as the Task Forest claim when one exists; otherwise choose one unique ID for this chat and reuse it. Pass the absolute worktree path and the claimed `--task-id` when the work is tracked in Task Forest. `--task-id` is optional for untracked work.

## Inspect availability and cleanup candidates

Run `snapshot` before deciding whether to start another resource-heavy command or how many such commands to run at once. Inspect `new_work_budget_mib` for the capacity available after active reservations, `disk_below_floor_volumes` for volumes under the configured free-space floor, and `scratch_root` to see where managed temporary files will be placed. A snapshot also reconciles leases left by a crashed controller.

```powershell
python <skill-dir>\scripts\task_forest_resources.py snapshot
python <skill-dir>\scripts\task_forest_resources.py candidates --older-days 7
```

The candidate scan is read-only. It reports files in Windows temporary directories whose last-modified time is older than the selected age. A file's age does not prove it is unused, so review candidates before deleting them. Scanning stops at 100,000 directory entries by default; `scan_complete: false` means the size total is partial.

The new-work budget is the lesser of currently available physical memory minus the safety floor and the configured percentage of installed physical memory, less active reservations. Defaults are a 2,048 MiB safety floor and a 70% cap. Configure these per-machine with `TF_RESOURCE_SAFETY_MIB` and `TF_RESOURCE_MAX_MEMORY_PERCENT` when needed. Use the budget as the admission limit; do not start additional heavy jobs merely because a previous run appears idle in the UI. A `cleanup_failed` run remains reserved and is retried by `recover`, `snapshot`, or the next admission until reclamation succeeds.

## Reserve, execute, and verify release

Run each memory-intensive command as a managed invocation:

```powershell
python <skill-dir>\scripts\task_forest_resources.py run `
  --session-id <session-id> `
  --worktree <absolute-worktree> `
  --task-id TF-1234 `
  --memory-mib 4096 `
  --min-free-disk-mib 1024 `
  -- python -m pytest tests
```

Admission is serialized in SQLite. The requested MiB is reserved against concurrent sessions and enforced as both the Job Object's aggregate and per-process committed-memory limit. Windows assigns the process to the Job Object when it creates the process, before its suspended thread can run. Its `TEMP`, `TMP`, and `TMPDIR` point to a unique run directory. The default disk floor is 1,024 MiB on both the worktree and scratch volumes; override it with `--min-free-disk-mib` or `TF_RESOURCE_MIN_FREE_DISK_MIB`. Scratch normally lives in `%LOCALAPPDATA%\TaskForest\scratch`; if that volume is below the floor, the helper uses the Windows temp volume when it has enough free space. `snapshot` reports the selected `scratch_root`.

Choose `--memory-mib` for the command phase being launched, within `new_work_budget_mib`. If the work naturally has separate heavy phases, run and verify them separately so each reservation matches one command. Keep the same session ID and worktree across commands from the same session.

When the command exits, the helper terminates any child processes it left running, verifies that the Job Object has no remaining processes and that its root process has exited, deletes its marked scratch directory, and stores before/after memory readings and peak Job memory. For every run, inspect the returned JSON and confirm `reclamation_verified: true`, `process_reclaimed: true`, and `scratch_reclaimed: true`; then confirm the same `run_id` in `runs` has both reclamation columns true and `details.verified: true`. A normal completion is recorded as `released`; a run recovered after controller interruption is recorded as `reconciled`. A `failed` status can still have verified reclamation, so read `error` and `exit_code` separately from the process and scratch checks. A nonzero command `exit_code` reports command failure separately from the reclamation result.

```powershell
python <skill-dir>\scripts\task_forest_resources.py runs
python <skill-dir>\scripts\task_forest_resources.py recover
```

If the command controller is interrupted, the result is missing, or any reclamation field is false, run `recover`, then inspect `runs` for the affected run. `recover` checks leases left in `starting`, `running`, or `cleanup_failed`, terminates any surviving processes in the named Job Object, removes the marked scratch directory, and records whether both checks passed. It also runs automatically before a new admission and resource snapshot. Treat `cleanup_failed`, `rejected`, a missing run record, or any false reclamation field as not verified; do not claim reclamation until recovery and the recorded checks succeed.

If admission returns `rejected`, inspect its reason and the latest snapshot, then reschedule, lower concurrency, or split the work into a genuinely smaller phase. Do not retry the same workload outside `run`. The helper controls only commands launched through `run`. Other applications and unwrapped commands remain visible in the system-wide memory reading, but do not reserve a budget or receive a Job Object memory limit. Disk usage is measured and gated before launch; the helper does not impose a disk quota on arbitrary command output. A worktree volume below the disk floor still blocks its command, even if scratch was moved to a roomier volume.

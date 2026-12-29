---
name: task-forest
description: Maintain a repository-local task DAG, proposals, ownership leases, and execution evidence. Use for Task Forest operations, or to admit and reclaim memory-intensive Windows commands across sessions and worktrees.
---

# Task Forest

Use the scripts bundled with this skill. Python 3.10+ runs the task graph on
Windows, Linux, and macOS. Windows resource admission and verified process
reclamation use Windows Job Objects and require Windows 10+. Install
`requirements.txt` using the same Python interpreter that runs the scripts.

Use the user's language for task content and reports. Resolve `<skill-dir>`
to this installed directory. On Windows use `python -X utf8 -B`; substitute
`python3` on systems where that is the Python command.

## Task ownership and proposals

- Read and write canonical task data through `scripts/task_forest.py`.
  Keep graph state in the workspace's `.agent-workbench/task-forest/`.
- Give a node one primary `child_of` parent, `depends_on` prerequisites,
  and `contributes_to` edges for secondary ownership.
- Claim executable work with the current session ID and absolute worktree.
  Only its owner may update or release the claim. Repeating `claim` renews
  its lease. Read and pass `--claim-epoch` for versioned claims.
- Save coordinated changes as proposals. Apply them under the user's
  authorization and the workspace's completion policy. Neighbor changes and
  conflicting ownership invalidate a stale proposal.
- Bind evidence to the actual candidate, command, and execution result.
  Record generated evidence as `driven_by: agent`. Follow the user's review
  and approval requirements; identify missing evidence specifically.
- Keep titles readable. Use `--all` when historical nodes are needed.

~~~powershell
python -X utf8 -B <skill-dir>/scripts/task_forest.py init --workspace <repo>
python -X utf8 -B <skill-dir>/scripts/task_forest.py todo --workspace <repo> --json --available
python -X utf8 -B <skill-dir>/scripts/task_forest.py claim TF-0001 --workspace <repo> --session-id <session> --worktree <absolute-worktree>
python -X utf8 -B <skill-dir>/scripts/task_forest.py show TF-0001 --workspace <repo> --json
python -X utf8 -B <skill-dir>/scripts/task_forest.py proposal-save --workspace <repo> --proposal-file proposal.json
python -X utf8 -B <skill-dir>/scripts/task_forest.py validate --workspace <repo>
~~~

Unregistered workspaces apply authorized proposals with `proposal-apply`,
the proposal ID, `--yes`, and the owning session/worktree. Release ownership
with `release <task-id>` and that identity. `export` writes
`exports/task-forest.graph.json` and `exports/task-forest.todos.json`.

## Shared execution workflow

A workspace may opt into the bundled queue. Its route lives in user-local
`TaskForest/workflows.json`; `TASK_FOREST_WORKFLOW_REGISTRY` selects another
registry. Read the existing route and use its actual queue entry point.

Registered workspaces submit heavy commands through that entry point's
`resource_queue.py --state <queue-state> submit`. The queue checks claims,
worktrees, candidates, budgets, and receipts. Complete tasks through
`submit --complete-proposal <proposal-id>`.

Read `task_forest.py work --workspace <repo> --session-id <session>` before
resuming queued work or reporting progress. Use its cursor with `--after`
and `--wait-seconds 60` for changes. Queue completion is command evidence;
task acceptance follows the workspace's contract.

When staged planning is configured, save plans with `plan <task-id>
--worktree <tree> --file PLAN.json`. Advance with the current `--revision`
and supporting evidence. Use `--adopt` for an authorized handoff.
Read [references/workflow.md](references/workflow.md) for setup and queue
commands. T3 and Codex App Server adapters are optional host integrations.

## Local resource management

Before concurrent or memory-intensive Windows work, read
[references/resource-management.md](references/resource-management.md)
and inspect `scripts/task_forest_resources.py snapshot`. Lightweight
reads, searches, and status checks do not need admission.

Unregistered workspaces run each heavy command through
`scripts/task_forest_resources.py run --session-id <session> --worktree
<absolute-worktree> --memory-mib <budget> -- <command>`.
Registered workspaces use their queue's `submit`. Admission rejections
require rescheduling or a smaller phase.

Confirm `reclamation_verified`, `process_reclaimed`, and
`scratch_reclaimed` are true, then verify the same run in `runs`.
Use `recover` when reclamation is incomplete. Cleanup candidates are
read-only observations; the runner cleans only its marked scratch directory.

## References

- [references/schema.md](references/schema.md): graph, claim, proposal, and event fields.
- [references/concurrency.md](references/concurrency.md): locking and leases.
- [references/integration-contract.md](references/integration-contract.md): JSON consumers.
- [references/session-close-workflow.md](references/session-close-workflow.md): handoff and closure.
- [references/goal-alignment.md](references/goal-alignment.md) and
  [references/node-types.md](references/node-types.md): optional classification guidance.

Cross-workspace indexing is opt-in with `TASK_FOREST_ENABLE_GLOBAL_REGISTRY=1`.
Machine-local queue and resource state stays outside the distributed skill.

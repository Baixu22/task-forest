# Task Forest integration contract

## JSON surfaces

`export` creates only:

```text
.agent-workbench/task-forest/exports/task-forest.graph.json
.agent-workbench/task-forest/exports/task-forest.todos.json
```

No HTML, timeline playback file, or snapshot archive is produced.

Consumers should read these JSON files when an explicit export is requested. CLI commands read canonical state directly and do not consume generated exports.

## Todos and claims

Each todo item includes a `claim` object:

```json
{
  "claimed": true,
  "expired": false,
  "session_id": "...",
  "worktree": "C:/work/my-project",
  "branch": "codex/...",
  "lease_expires_at": "..."
}
```

A consumer must exclude active claims owned by another worktree when selecting available work. Use `todo --json --available --session-id <id> --worktree <path>` to get the filtered queue.

Claim commands:

```text
claim <task-id> --session-id <id> --worktree <abs-path>
release <task-id> --session-id <id> --worktree <abs-path>
claims --json
```

Do not implement a second claim store in another plugin. The node `claim` field is authoritative.

## Write boundary

Only `scripts/task_forest.py` may modify canonical graph state. Other tools may read exports and create proposals, but may not edit `graph/nodes.json` or `graph/edges.json` directly.

## Global registry

The optional global SQLite registry stores only workspace discovery and health summaries. It never stores task content, claims, events, or proposal bodies.

# Task Forest schema

## Storage

```text
<workspace>/.agent-workbench/task-forest/
  config.json
  lock
  graph/nodes.json
  graph/edges.json
  graph/forest.json
  todos/todos.json
  events/events.jsonl
  proposals/<proposal_id>.json
  proposals-archive/<YYYY-MM>.json.gz
  deviations/deviations.jsonl
  alignments/alignments.jsonl
  exports/task-forest.graph.json
  exports/task-forest.todos.json
```

`graph/nodes.json` and `graph/edges.json` are canonical. `exports/task-forest.graph.json` and `exports/task-forest.todos.json` are compact derived JSON. `graph/forest.json` and `todos/todos.json` are legacy duplicates and are removed by `cleanup`. HTML, timeline files, and per-edit snapshots are not part of the schema.

`init` exports only when creating a new forest or when `--export` is passed. `cleanup --archive-proposals-days N` moves applied proposals older than N days into `proposals-archive/<YYYY-MM>.json.gz`; the default cutoff is 30 days.

`cleanup` preserves existing proposal archives. Archiving merges new proposals into the matching monthly bundle and removes source files only after the compressed bundle is written successfully.

## Information retention

- `purpose` is the canonical statement of why a task exists. Child tasks should describe their local contribution rather than repeat the parent goal.
- `summary` describes current result and scope. Add desired outcomes, requirements, acceptance criteria, and success metrics only when they express distinct execution or verification information.
- `alignment` should record fit, confidence, a material gap, or a validation plan when these details cannot be inferred from the parent relationship and task criteria. Avoid copying the full user goal or summary into every node.
- `record_alignment` is for a material alignment decision or candidate selection. Ordinary decomposition is represented by graph edges and does not need a duplicate alignment record.
- `proposal_applied` events identify the proposal and change count. The proposal retains the detailed change set, so the event does not repeat it.

## Node

Required identity and communication fields:

```json
{
  "id": "TF-0001",
  "title": "独立可理解的任务标题",
  "kind": "task",
  "status": "ready",
  "summary": "结果和范围",
  "purpose": "为什么存在",
  "desired_outcomes": [],
  "requirements": [],
  "acceptance_criteria": [],
  "success_metrics": [],
  "non_goals": [],
  "assumptions": [],
  "alignment": {},
  "progress": 0,
  "priority": 3,
  "difficulty": "unknown",
  "context_tags": [],
  "execution_hints": [],
  "source_sessions": [],
  "evidence": [],
  "deviations": [],
  "claim": null,
  "created_at": "2026-11-29T00:00:00.000000Z",
  "updated_at": "2026-11-29T00:00:00.000000Z",
  "deprecated_at": null
}
```

Allowed statuses: `proposed`, `ready`, `in_progress`, `blocked`, `review_needed`, `done`, `deprecated`, `archived`.

Allowed kinds: `global_task`, `milestone`, `task`, `subtask`, `requirement`, `decision`, `risk`, `question`, `follow_up`.

## Task claim

An active claim is an exclusive execution lease:

```json
{
  "session_id": "01a22581-f81c-7a70-9cbd-a26979f062bb",
  "worktree": "/work/project-feature",
  "branch": "codex/example",
  "pid": 12345,
  "claimed_at": "2026-11-29T01:00:00.000000Z",
  "heartbeat_at": "2026-11-29T01:00:00.000000Z",
  "lease_expires_at": "2026-11-29T09:00:00.000000Z",
  "previous_status": "ready"
}
```

Rules:

- only `proposed`, `ready`, and `in_progress` nodes can be claimed;
- dependencies must be complete;
- one active claim per node;
- same session and exact normalized worktree may renew;
- a different owner is rejected until expiry;
- release restores `previous_status` when the node is still `in_progress`;
- closing a claimed node requires the matching session and worktree.

## Edges

```json
{
  "id": "TFE-0001",
  "from": "TF-0002",
  "to": "TF-0001",
  "type": "child_of",
  "blocking": true,
  "reason": "",
  "confidence": 0.8,
  "created_at": "...",
  "updated_at": "..."
}
```

Allowed types: `child_of`, `depends_on`, `contributes_to`, `related_to`, `duplicates`, `supersedes`, `clarifies`, `derived_from`.

Each node may have at most one `child_of` parent. `child_of` and `depends_on` cycles are rejected.

## Proposal

```json
{
  "proposal_id": "TFP-example",
  "session_id": "session-id",
  "worktree": "C:/work/my-project",
  "status": "proposed",
  "base_graph_hash": "<sha256>",
  "base_scope_version": 1,
  "base_scope_hashes": {"node:TF-0001": "<sha256>"},
  "base_changes_hash": "<sha256>",
  "changes": [
    {"action": "update_node", "id": "TF-0001", "fields": {"status": "done"}}
  ]
}
```

Supported actions: `add_node`, `update_node`, `set_status`, `deprecate_node`, `add_edge`, `remove_edge`, `record_deviation`, `record_alignment`.

When the graph hash changes, a version-1 proposal may apply if every captured task, incident-edge, neighboring-task-status, and added-title scope still matches. A changed scope fails closed. A proposal touching a claimed task must be applied with the same session id and worktree.

## Events

Each write appends one compact line to `events/events.jsonl`:

```json
{
  "event_id": "tfevt_...",
  "event_type": "task_claimed",
  "actor": "agent",
  "created_at": "...",
  "payload": {},
  "changes": []
}
```

Do not store full `before`/`after` graphs or create full snapshots per edit.

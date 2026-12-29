# Concurrency, locks, and claims

## Read path

Graph reads (`list`, `show`, `todo`, `claims`, `validate`, and the read phase of `proposal-save`) do not acquire the global write lock. They read `nodes.json`, `edges.json`, and `config.json` and validate the graph hash across the read. If a writer is replacing state, the reader retries.

`proposal-save` validates against the same consistent graph snapshot that supplies its base hashes. It takes the proposal lock only while checking the target path and atomically writing the proposal.

Writers update files in this order:

1. `nodes.json`
2. `edges.json`
3. `config.json` containing the final graph hash

This makes a consistent read possible without blocking on an interactive agent session.

## Write path

All graph mutations use the repo-local exclusive lock. The critical section contains only the state delta, a compact event append, and atomic file replacement. It does not generate HTML, timeline history, or full snapshots. Default lock timeout is 10 seconds.

Proposal files and monthly archives use a separate repo-local `proposals.lock`. `proposal-apply` acquires `proposals.lock` before the graph lock. `cleanup` releases the graph lock before it touches proposals, so archiving does not hold up unrelated graph writes.

`proposal-save` validates against its single consistent in-memory snapshot, avoiding a second graph read and a full graph copy. `list`, `show`, and `todo` enrich only the selected nodes rather than deep-copying the whole graph.

Stale live-owner detection is provided by `task_forest_lock_recovery.py`.

## Claims

Task claims are stored in the node's `claim` field and are protected by the same short write lock.

- `claim` is exclusive while `lease_expires_at` is in the future.
- The owner is the pair `(session_id, normalized worktree path)`.
- Re-running `claim` by the owner renews the lease.
- A different owner is rejected until expiry.
- Expired claims may be taken over.
- `release` requires the exact owner pair.
- Update and close operations on claimed tasks require the same owner pair.
- `heartbeat <task-id> --session-id <id> --worktree <abs-path>` renews only the owner's lease and rejects expired claims.
- `claims --reclaim-expired` clears expired claims and restores `previous_status`, making those tasks claimable again.

## Proposal control

`proposal-save` records `base_graph_hash` plus hashes for each changed task, its incident edges, neighboring task statuses, and added task titles. When another proposal changes a disjoint task, `proposal-apply` checks these scopes under the graph lock and safely applies the proposal if they still match. A changed task, relationship, dependency status, or concurrently added duplicate title is rejected. Older proposals without scope hashes retain strict graph-hash checks. `--allow-stale` explicitly bypasses these conflict checks.

A proposal touching a claimed task must include matching `--session-id` and `--worktree` on apply. Work in different worktrees can proceed concurrently as long as they touch disjoint tasks.

## Recovery

If a command exits unexpectedly:

1. Run `validate`.
2. Inspect `lock` and `claims`.
3. Expired claims can be reclaimed by running `claim` again.
4. Run `cleanup` to remove legacy HTML/timeline/snapshot artifacts and abandoned temporary files older than 60 seconds. Existing proposal archives are retained.
5. Do not hand-edit canonical graph files.

Applied proposals are compressed into monthly bundles only when `cleanup --archive-proposals-days N` is requested. Each bundle merges with its existing month and is atomically replaced before source proposals are removed. A failed archive write leaves the source proposals available for retry.

`cleanup` also removes duplicate `graph/forest.json` / `todos/todos.json` derivations and abandoned `.*.tmp.*` files. Event retention defaults to the latest 500 compact events (`TASK_FOREST_EVENT_RETENTION`).

## Degraded reads

If lock-free retries and lock repair both fail, read commands fall back to the best readable state instead of exiting:

1. readable canonical `nodes.json` / `edges.json`;
2. `proposals/recovery-sidecar.json`, written when a save cannot reach canonical paths;
3. the most recent `exports/task-forest.graph.json` or legacy `graph/forest.json`.

Write commands still fail closed; they do not use fallback state.

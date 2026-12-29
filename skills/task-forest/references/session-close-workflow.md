# Session close and task ownership

## Workflow

1. Read current work:

```bash
python3 scripts/task_forest.py todo --json --available --session-id <id> --worktree <abs-path>
```

2. Claim the selected task:

```bash
python3 scripts/task_forest.py claim TF-1234 --session-id <id> --worktree <abs-path>
```

3. Do the work. Renew a long-running lease with the same `claim` command before `lease_expires_at`.

4. Extract task facts from the session: new goals, corrections, completion evidence, blockers, dependencies, decisions, risks, and follow-ups.

5. Align with existing nodes:

- update a near-duplicate instead of creating another;
- use `child_of` for decomposition;
- use `depends_on` for prerequisites;
- use `contributes_to` for secondary ownership.

6. Save a proposal with the same `session_id` and `worktree`.

7. Apply it with:

```bash
python3 scripts/task_forest.py proposal-apply <proposal-id> --yes \
  --session-id <id> --worktree <abs-path>
```

8. Run `validate`.

9. If the task remains unfinished, release it so another session can pick it up:

```bash
python3 scripts/task_forest.py release TF-1234 --session-id <id> --worktree <abs-path>
```

10. Run `export` only if JSON consumers need refreshed files.

## Ownership rules

- A session may not close or update a task claimed by another session/worktree.
- A stale lease is reclaimable; the new owner must claim before editing.
- Do not pass a relative worktree path; canonical claims always store an absolute resolved path.
- Do not create per-edit history snapshots or HTML.

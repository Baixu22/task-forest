# Managed workspace workflow

Install the skill's `requirements.txt` with Python 3.10+. The graph CLI works
independently of the queue. Queue-managed Windows commands additionally use
psutil, the shared resource database, and Windows Job Objects.

The standalone repository's `tools/install.py --workspace <repository>`
installs the skill and registers a queue. Its JSON output contains `state`,
`forestScript`, `resourceScript`, and `resourceDb`. The registry route contains
the actual `queueScript`. Existing registrations use their release workflow
for upgrades after active work has drained.

## Submit and observe

~~~powershell
python -X utf8 -B <queue-script> --state <state> submit --id task-check --session-id <session> --worktree <tree> --task-id TF-0001 --claim-epoch <epoch> --memory-mib 2048 -- python -m pytest tests
python -X utf8 -B <queue-script> --state <state> inspect task-check
python -X utf8 -B <skill-dir>/scripts/task_forest.py work --workspace <repository> --session-id <session>
~~~

`submit` starts or reuses the queue monitor; it owns waiting and dispatch.
Pass the claim epoch returned by the current node. For untracked maintenance,
use `--untracked-reason`. Inspect the exact job and receipt before retrying.
`status --refresh` can start monitoring and dispatch; plain `status` reads
persisted status.

## Staged delivery

`scripts/resource-queue/task-forest-activity.json` in the workspace configures
stages, roles, activity age, and an optional review model. Bundled examples
under `references/examples/` have no provider or model restriction.
Copy the plan example and supply an actual `harness/specs/tasks/*.md` file.
Keep an existing workspace's stages and acceptance requirements.

Completion uses an evidence-bound proposal and the queue's
`submit --complete-proposal <id>` path.

## Optional host integrations

`codex_hooks.py` accepts JSON on stdin for SessionStart, UserPromptSubmit,
Stop, and Interrupt. Unregistered workspaces return `{}`. The repository
installer's `--hooks` merges events and backs up the old hooks file.

The Codex wake adapter uses an explicitly registered App Server channel.
Install `requirements-app-server.txt` from the skill directory for its optional
WebSocket client dependency.
Real model tests require a configured Codex binary and model identity.
T3 activity views read the locally configured T3 state database.

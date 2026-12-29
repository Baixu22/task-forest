"""Install the reviewed Task Forest adapter with anchored edits and backups."""

import argparse
import ast
from contextlib import contextmanager, nullcontext
import hashlib
import json
import os
from pathlib import Path
import shutil
import time

from task_forest_workflow import registry_path, repository


def replace_once(text, old, new):
    if new in text:
        return text
    if text.count(old) != 1:
        raise ValueError("Task Forest source changed; review installation anchor: " + old[:100])
    return text.replace(old, new, 1)


def patch_command(cli, name, old, new):
    start = cli.index("def cmd_" + name + "(")
    end = cli.index("\ndef ", start + 1)
    return cli[:start] + replace_once(cli[start:end], old, new) + cli[end:]


def patch_claim_lock(cli, name):
    start = cli.index("def cmd_" + name + "(")
    end = cli.index("\ndef ", start + 1)
    segment = cli[start:end]
    installed = "    with store.lock(args.lock_timeout), continuity.claim_write(workspace, args)"
    target = installed + (" as claim_db:" if name == "claim" else ":")
    lines = segment.splitlines()
    if lines.count(target) == 1:
        return cli
    original = "    with store.lock(args.lock_timeout):"
    if name == "claim" and installed + ":" in lines:
        original = installed + ":"
    if lines.count(original) != 1:
        raise ValueError("Task Forest source changed; review installation anchor: " + original)
    patched = segment.replace(original, target, 1)
    return cli[:start] + patched + cli[end:]


def protect_legacy_writes(cli):
    """Keep the queue locked while publishing graph-only ownership changes."""
    from textwrap import indent
    start = cli.index("def cmd_claims(")
    anchor = "    if args.reclaim_expired:\n"
    begin = cli.index(anchor, start) + len(anchor)
    end = cli.index("    rows = []", begin)
    lock = "        with store.lock(args.lock_timeout), continuity.claim_write(workspace, args) as claim_db:\n"
    if not cli.startswith(lock, begin):
        body = replace_once(cli[begin:end], ' or not claim_is_expired(claim, now):',
                            ' or not claim_is_expired(claim, now) or continuity.has_unsettled(claim_db, node_id):')
        cli = (cli[:begin] + lock + "            config, nodes, edges = store.load(assume_locked=True)\n"
               + indent(body, "    ") + cli[end:])
    start = cli.index("def cmd_reassign(")
    lock = "        with continuity.claim_write(workspace, args) as claim_db:\n"
    if lock not in cli[start:cli.index("\ndef ", start + 1)]:
        begin = cli.index('        store.record_event(\n            "task_reassigned",', start)
        end = cli.index("    print(\n", begin)
        cli = (cli[:begin] + lock + '            if continuity.has_unsettled(claim_db, args.id):\n'
               + '                raise ValueError("queued jobs require an atomic handoff, retry reassign")\n'
               + indent(cli[begin:end], "    ") + cli[end:])
    return cli


def patch_claim_commands(cli):
    anchor = "from task_forest_workflow import annotate, guard_close, register_parser, route_for"
    cli = replace_once(cli, anchor, anchor + "\nimport claim_continuity as continuity")
    version_check = '        continuity.require_epoch(workspace, node, args.claim_epoch, session_id, worktree'
    lookup = '        node = nodes[args.id]'
    for name in ("claim", "heartbeat", "release"):
        acquiring = ", acquiring=True" if name == "claim" else ""
        cli = patch_command(cli, name, lookup, lookup + "\n" + version_check + acquiring + ")")
        if name != "heartbeat":
            cli = patch_claim_lock(cli, name)
    gate = '        if node.get("status") not in {"proposed", "ready", "in_progress"}:'
    cli = patch_command(cli, "claim", gate, '''        if (node.get("status") not in {"proposed", "ready", "in_progress"}
                and not continuity.can_reclaim_blocked(workspace, node, worktree)):''')
    anchor = "    lease_minutes = args.lease_minutes or int("
    cli = patch_command(cli, "claim", anchor, """    if continuity.transfer_on_claim(sys.modules[__name__], store, args, worktree):
        args.checkpoint_captured = True
        print(f"{args.id} queued jobs transferred, claim epoch 1, operation {args.operation_id}")
        return 0
""" + anchor)
    anchor = '    print(\n        f"已续租 '
    cli = patch_command(cli, "heartbeat", anchor, """        with continuity.claim_write(workspace, args) as db:
            if db is not None:
                continuity.repair_adopted(db, node)
""" + anchor)
    cli = patch_command(cli, "claim", '        store.save(config, nodes, edges)', '''        store.save(config, nodes, edges)
        if claim_db is not None:
            from continuation_checkpoint import capture
            capture(claim_db, node)
            args.checkpoint_captured = True''')
    cli = patch_command(cli, "claim", '        node["claim"] = claim',
                        '        continuity.set_claim_epoch(node, claim, args.claim_epoch, current)\n        node["claim"] = claim')
    cli = patch_command(cli, "release", '        node["claim"] = None',
                        '        continuity.require_settled(workspace, node)\n        node["claim"] = None')
    cli = patch_command(cli, "reassign", lookup, lookup + '''
        if continuity.reassign(sys.modules[__name__], store, config, nodes, edges, args, worktree):
            print("Claim transfer committed: " + args.operation_id)
            return 0''')
    if "continuity.has_unsettled(claim_db, node_id)" not in cli:
        cli = patch_command(cli, "claims", '            if not isinstance(claim, dict) or not claim_is_expired(claim, now):',
                            '            if node.get("claim_epoch") or not isinstance(claim, dict) or not claim_is_expired(claim, now):')
    cli = protect_legacy_writes(cli)
    cli = patch_command(cli, "add_node", "        fields.update(extra)", '''        if route_for(workspace):
            continuity.protect_claim_fields(extra)
        continuity.require_linked_task_epochs(workspace, nodes, args, [*args.parent, *args.depends_on, *args.contributes_to])
        fields.update(extra)''')
    cli = patch_command(cli, "add_edge", "        edge_id = add_edge(", '''        continuity.require_linked_task_epochs(workspace, nodes, args, (args.from_id, args.to_id))
        edge_id = add_edge(''')
    cli = patch_command(cli, "remove_edge", "                removed.append(args.id)", '''                edge = edges[args.id]
                continuity.require_linked_task_epochs(workspace, nodes, args, (edge["from"], edge["to"]))
                removed.append(args.id)''')
    cli = patch_command(cli, "remove_edge", "                    removed.append(edge_id)", '''                    continuity.require_linked_task_epochs(workspace, nodes, args, (edge["from"], edge["to"]))
                    removed.append(edge_id)''')
    cli = patch_command(cli, "update_node", "        fields.update(extra)", '''        if route_for(workspace):
            continuity.protect_claim_fields(extra)
            continuity.require_epoch(workspace, nodes[args.id], args.claim_epoch, args.session_id,
                                     normalize_worktree(args.worktree) if args.worktree else None)
        fields.update(extra)''')
    cli = patch_command(cli, "proposal_apply", "            owned_touched: list[str] = []", '''            if route_for(workspace):
                for change in changes:
                    continuity.protect_claim_fields(change)
                    continuity.protect_claim_fields(change.get("fields") or {})
                    continuity.protect_claim_fields(change.get("node") or {})
                for task in touched & nodes.keys():
                    node = nodes[task]
                    if node.get("claim_epoch") is not None:
                        continuity.require_epoch(workspace, node, args.claim_epoch, session_id, worktree)
            owned_touched: list[str] = []''')
    for name in ("claim", "reassign", "heartbeat", "release", "add_node", "add_edge", "remove_edge",
                 "update_node", "proposal_apply"):
        anchor = f"    p.set_defaults(func=cmd_{name})"
        flags = '    p.add_argument("--claim-epoch", type=int)\n'
        if name == "reassign":
            flags += ('    p.add_argument("--operation-id")\n'
                      '    p.add_argument("--from-session-id")\n'
                      '    p.add_argument("--from-worktree")\n')
        if name in {"add_node", "add_edge", "remove_edge"}:
            flags += '    p.add_argument("--worktree")\n'
        if name == "remove_edge":
            flags += '    p.add_argument("--session-id")\n'
        cli = replace_once(cli, anchor, flags + anchor)
    return cli


def patch_activity(cli):
    # Older versions filter an uninitialized 'items' list, then discard the result.
    start = '    if args.status:\n        items = [item for item in items if item.get("status") == args.status]'
    end = '    selected_ids.sort()\n    items = annotate(enrich_selected_nodes(nodes, edges, selected_ids), workspace)'
    if start in cli and end in cli:
        cli = patch_command(cli, "list", start, '    items = [nodes[key] for key in selected_ids]\n' + start)
        cli = patch_command(cli, "list", end, '    selected_ids = sorted(item["id"] for item in items)\n' + end.split("\n")[1])
    cli = patch_command(cli, "claim", '    return 0', '''    from task_forest_plan import claim_hint
    if not getattr(args, "skip_hint", False):
        claim_hint(workspace, node)
    return 0''')
    anchor = '    register_parser(sub, add_common)'
    return replace_once(cli, anchor, anchor + '''
    import task_forest_activity as activity
    p = sub.add_parser("activity", help="查看认领、开发会话与本轮进度")
    add_common(p)
    activity.options(p)
    p.set_defaults(func=lambda args: activity.command(sys.modules[__name__], args))
    import task_forest_plan as plan
    p = sub.add_parser("plan", help="登记或推进已认领节点的计划")
    add_common(p)
    plan.options(p)
    p.set_defaults(func=lambda args: plan.command(sys.modules[__name__], args))''')


def patch_delivery(cli):
    anchor = "import claim_continuity as continuity"
    cli = replace_once(cli, anchor, anchor + "\nimport task_forest_delivery as delivery")
    anchor = "        node_id = add_node(config, nodes, fields)"
    cli = patch_command(cli, "add_node", anchor, "        delivery.creation(workspace, fields)\n" + anchor)
    anchor = "        fields.update(extra)"
    cli = patch_command(cli, "update_node", anchor, anchor + """
        if route_for(workspace):
            delivery.guard_update(nodes[args.id], fields)
            if args.append_acceptance and nodes[args.id].get("delivery_design"):
                raise ValueError("验收标准已绑定交付设计")""")
    for name, indent in (("proposal_save", "    "), ("proposal_apply", "            ")):
        anchor = indent + "apply_changes(config, nodes, edges, changes)"
        call = "delivery.proposal(workspace, nodes, changes, getattr(args, 'plan_transition', None))"
        cli = patch_command(cli, name, anchor, indent + call + "\n" + anchor)
    for name in ("list", "show", "todo"):
        anchor = "    config, nodes, edges = store.load_readonly()"
        cli = patch_command(cli, name, anchor, anchor + "\n    delivery.project(workspace, nodes)")
    anchor = '        export = build_export(config, nodes, edges, reason="export", event_id=None)'
    cli = replace_once(cli, anchor, """        nodes = {key: dict(node) for key, node in nodes.items()}
        delivery.project(self.workspace, nodes)
""" + anchor)
    anchor = '    if child_ids and node.get("progress_source") != "manual":'
    return replace_once(cli, anchor, '    if child_ids and node.get("progress_source") not in {"manual", "evidence"}:')


# Match both the upstream runner and the previously installed marker-last version.
PREVIOUS_SCRATCH = """def remove_owned_scratch(path: Path, run_id: str, base: Path) -> bool:
    try:
        resolved_base = base.resolve()
        # Only remove the run-specific child created by this script, with its marker intact.
        if path.parent.resolve() != resolved_base or path.name != run_id:
            return False
        if not path.exists() and not path.is_symlink():
            return not path.exists()
        if path.is_symlink() or (path.stat().st_file_attributes & 0x400):
            return False
        marker = path / ".taskforest-resource-run"
        if not marker.exists():
            # 无归属标记时保留目录和资源预留。
            return False
        if marker.is_symlink() or not marker.is_file() or marker.read_text(encoding="utf-8").strip() != run_id:
            return False
        # Keep directory ownership verifiable after a partial cleanup.
        for item in path.iterdir():
            if item == marker:
                continue
            if item.is_symlink() or not item.is_dir():
                item.unlink()
            elif item.stat().st_file_attributes & 0x400:
                item.rmdir()
            else:
                shutil.rmtree(item)
        marker.unlink()
        path.rmdir()
        return not path.exists()
    except OSError:
        return False"""
UPSTREAM_SCRATCH = (PREVIOUS_SCRATCH.split("        if not marker.exists():")[0] + """        if not marker.exists():
            if not path.is_dir() or any(path.iterdir()):
                return False
            path.rmdir()
            return not path.exists()
        if marker.is_symlink() or not marker.is_file() or marker.read_text(encoding="utf-8").strip() != run_id:
            return False
        shutil.rmtree(path)
        return not path.exists()
    except OSError:
        return False""")
RUNNER_SCRATCH = """def remove_owned_scratch(path: Path, run_id: str, base: Path) -> bool:
    try:
        import failed_run_recovery as recovery
        if Path(recovery.__file__).resolve() != Path(__file__).resolve().with_name("failed_run_recovery.py"):
            return False
        return recovery.remove_run_scratch(path, run_id, base)
    except (ImportError, AttributeError, OSError):
        return False"""


def patch_scratch_cleanup(runner):
    start = runner.index("def remove_owned_scratch(")
    end = runner.index("def reconcile_one(", start)
    current = runner[start:end].rstrip()
    if current == RUNNER_SCRATCH:
        return runner
    if current not in (UPSTREAM_SCRATCH, PREVIOUS_SCRATCH):
        raise ValueError("Task Forest source changed; review scratch cleanup before installation")
    return runner[:start] + RUNNER_SCRATCH + runner[start + len(current):]
def patch_budget(runner):
    """Install identical residual accounting in snapshot and locked runner admission."""
    runner = replace_once(runner, "def system_snapshot(conn: sqlite3.Connection)",
        "import queue_policy\n\ndef system_snapshot(conn: sqlite3.Connection)")
    for name, total, free, commit_expr in (
        ("reserved", "total", "available", "page_available"),
        ("active", "total_mib", "available_mib", "mib(status.ullAvailPageFile)"),
    ):
        old_active = name + ' = int(conn.execute(f"SELECT COALESCE(SUM(requested_memory_mib),0) FROM runs WHERE status IN ({ACTIVE_PLACEHOLDERS})", ACTIVE).fetchone()[0])'
        replacement = "ledger = queue_policy.reservations(conn, sys.modules[__name__])\n"
        if name == "reserved":
            replacement += '        reserved = ledger["reservedMiB"]'
        else:
            replacement += '        active = ledger["residualMiB"]'
        runner = replace_once(runner, old_active, replacement)
        old_budget = f"budget = max(0, min({free} - safety + pagefile_allowance, {total} * cap_percent // 100))"
        new_budget = f"budget = queue_policy.budget_limit({total}, ledger, commit_free={commit_expr})"
        runner = replace_once(runner, old_budget, new_budget)
    old_nb = '"new_work_budget_mib": max(0, budget - reserved), "safety_floor_mib": safety,'
    new_nb = ('"new_work_budget_mib": max(0, budget - ledger["residualMiB"]), '
              '"memory_residual_mib": ledger["residualMiB"], '
              '"dead_reservations": ledger["deadReservations"], '
              '"declared_reservations_mib": ledger["declaredMiB"], "safety_floor_mib": safety,')
    # Also recognize the intermediate string from the unmerged draft for idempotent upgrades.
    mid_nb = ('"new_work_budget_mib": max(0, budget - ledger["residualMiB"]), '
              '"memory_residual_mib": ledger["residualMiB"], '
              '"dead_reservations": ledger["deadReservations"], "safety_floor_mib": safety,')
    if mid_nb in runner:
        runner = runner.replace(mid_nb, new_nb, 1)
    runner = replace_once(runner, old_nb, new_nb)
    runner = replace_once(runner, '            result = api.WaitForSingleObject(info.hProcess, 1000)',
        '            result = api.WaitForSingleObject(info.hProcess, 1000)\n'
        '            if getattr(args, "queue_deadline", None) and queue_policy.stop_requested(args.queue_deadline):\n'
        '                exit_code = 124\n'
        '                failure = "elapsed_budget_exceeded"\n'
        '                break')
    return runner


def patch_reclamation_wait(runner):
    """Wait for the direct child process object to signal before checking it is gone.

    TerminateJobObject removes PIDs from the Job Object list slightly before the
    process handle is signaled; checking same_process_alive immediately can report
    a false reclamation failure. Waiting on the handle (bounded) closes that race.
    """
    old = "            try:\n                still_named = open_job(job_name)"
    new = ("            if info is not None and process_reclaimed:\n"
           "                kernel32().WaitForSingleObject(ctypes.c_void_p(int(info.hProcess)), 5000)\n"
           "            try:\n                still_named = open_job(job_name)")
    return replace_once(runner, old, new)


def patch_storage(cli):
    anchor = "import task_forest_delivery as delivery"
    cli = replace_once(cli, anchor, anchor + "\nimport task_forest_storage as storage")
    json_end = '\n    finally:\n        tmp.unlink(missing_ok=True)\n\n\ndef export_fallback_paths'
    cli = replace_once(cli, '''        try:
            os.replace(tmp, path)
        except OSError:
            if not reuse or not path.exists():
                raise
            # Windows may keep a just-replaced destination mapped; recycle it once.
            os.replace(path, tmp)
            os.replace(tmp, path)''' + json_end, '        storage.replace_file(tmp, path)' + json_end)
    text_end = '\n    finally:\n        tmp.unlink(missing_ok=True)\n\n\ndef append_jsonl'
    cli = replace_once(cli, '        os.replace(tmp, path)' + text_end, '        storage.replace_file(tmp, path)' + text_end)
    signature = '    def save(\n        self, config: dict[str, Any], nodes: dict[str, Any], edges: dict[str, Any]'
    cli = replace_once(cli, signature, signature + ', *, proposal_write=None')
    cli = replace_once(cli, '''            write_json_atomic(self.nodes_path, nodes)
            write_json_atomic(self.edges_path, edges)
            write_json_atomic(self.config_path, config)''', '''            storage.publish(write_json_atomic, (
                (self.nodes_path, nodes), (self.edges_path, edges), (self.config_path, config),
            ), proposal_write)''')
    cli = replace_once(cli, '# Preserve committed intent even when canonical paths are blocked.',
                       '# Keep the attempted generation for explicit recovery after a failed write.')
    # Keep audit events and append-only records behind successful publication.
    save = 'store.save(config, nodes, edges)'
    capture = save + '''
        if claim_db is not None:
            from continuation_checkpoint import capture
            capture(claim_db, node)
            args.checkpoint_captured = True'''
    for name, indent, event, end, old, new in (
        ('claim', '        ', 'task_claimed', save, capture, capture),
        ('release', '        ', 'task_released', save, save, save),
        ('heartbeat', '        ', 'task_heartbeat', save, save, save),
        ('proposal_apply', '            ', 'proposal_applied', 'bound_worktree = args.worktree or proposal.get("worktree")',
         'write_json_atomic(proposal_path, proposal)\n            store.save(config, nodes, edges)',
         'store.save(config, nodes, edges, proposal_write=(proposal_path, proposal))'),
    ):
        marker = indent + 'store.record_event(\n' + indent + '    "' + event + '",'
        if indent + new + '\n' + marker in cli:
            continue
        start = cli.index(marker, cli.index('def cmd_' + name + '('))
        stop = cli.index(indent + end, start)
        audit = cli[start:stop]
        if '\ndef ' in audit or audit.count('store.record_event(') != 1:
            raise ValueError('Unexpected audit block in ' + name)
        cli = cli[:start] + cli[stop:]
        cli = patch_command(cli, name, indent + old + '\n', indent + new + '\n' + audit)
    return cli

def patched_sources(skill):
    cli = (skill / "scripts/task_forest.py").read_text(encoding="utf-8")
    cli = replace_once(cli, "from task_forest_ordering import sibling_order_errors, sort_sibling_ids",
        "from task_forest_ordering import sibling_order_errors, sort_sibling_ids\nfrom task_forest_workflow import annotate, guard_close, register_parser, route_for")
    cli = replace_once(cli, 'def resolve_workspace(raw: str | None) -> Path:\n    return Path(raw or os.getcwd()).expanduser().resolve()',
        'def resolve_workspace(raw: str | None) -> Path:\n    workspace = Path(raw or os.getcwd()).expanduser().resolve()\n    route = route_for(workspace)\n    return Path(route["workspace"]).resolve() if route else workspace')
    if 'if fields.get("status") in {"done", "archived", "deprecated"}:' not in cli:
        cli = replace_once(cli, '        updated = merge_fields(nodes[args.id], fields)',
            '        if fields.get("status") in {"done", "archived", "deprecated"}:\n            guard_close(workspace, args.id)\n        updated = merge_fields(nodes[args.id], fields)')
    update_guard = '            guard_close(workspace, args.id, args.session_id or (nodes[args.id].get("claim") or {}).get("session_id"))'
    completing_guard = update_guard[:-1] + ', completing=fields.get("status") == "done")'
    if completing_guard not in cli:
        if update_guard not in cli:
            cli = replace_once(cli, '            guard_close(workspace, args.id)', '            guard_close(workspace, args.id, args.session_id)')
            cli = replace_once(cli, '            guard_close(workspace, args.id, args.session_id)', update_guard)
        cli = replace_once(cli, update_guard, completing_guard)
    if 'guard_close(workspace, str(change.get("id"))' not in cli:
        cli = replace_once(cli, '            apply_changes(config, nodes, edges, changes)',
            '            for change in changes:\n                if change.get("action") == "deprecate_node" or (change.get("status") or (change.get("fields") or {}).get("status")) in {"done", "archived", "deprecated"}:\n                    guard_close(workspace, str(change.get("id")))\n            apply_changes(config, nodes, edges, changes)')
    proposal_guard = ('                    completion = guard_close(workspace, str(change.get("id")), session_id, proposal=proposal, nodes=nodes)\n'
        '                    if completion:\n'
        '                        proposal["completion_execution"] = completion')
    if proposal_guard not in cli:
        cli = replace_once(cli, '                    guard_close(workspace, str(change.get("id")))',
            '                    guard_close(workspace, str(change.get("id")), session_id)')
        cli = replace_once(cli, '                    guard_close(workspace, str(change.get("id")), session_id)', proposal_guard)
    cli = replace_once(cli, '            proposal["status"] = "applied"\n            proposal["applied_at"] = now_iso()',
        '            if proposal.get("completion_execution"):\n'
        '                completed_id = proposal["completion_execution"]["taskId"]\n'
        '                proposal["completion_execution"]["nodeAfterSha256"] = json_hash(nodes[completed_id])\n'
        '            proposal["status"] = "applied"\n            proposal["applied_at"] = now_iso()')
    cli = replace_once(cli, '        self, attempts: int = 50, delay: float = 0.01\n',
        '        self, attempts: int = 50, delay: float = 0.01, allow_repair: bool | None = None\n')
    cli = replace_once(cli,
        '        if not self.is_initialized():\n            with self.lock():\n                self.init()\n        for _ in range(attempts):',
        '        if allow_repair is None:\n'
        '            try:\n'
        '                allow_repair = route_for(self.workspace) is None\n'
        '            except (OSError, ValueError, KeyError, TypeError):\n'
        '                allow_repair = False\n'
        '        if not self.is_initialized():\n'
        '            if not allow_repair:\n'
        '                raise ValueError("Task Forest generation is missing; explicit recovery required")\n'
        '            with self.lock():\n                self.init()\n        for _ in range(attempts):')
    cli = replace_once(cli,
        '        try:\n            with self.lock():\n                config, nodes, edges = self.load(assume_locked=True)\n                self.save(config, nodes, edges)',
        '        if not allow_repair:\n'
        '            raise ValueError("Task Forest generation is inconsistent; explicit recovery required")\n'
        '        try:\n            with self.lock():\n                config, nodes, edges = self.load(assume_locked=True)\n                self.save(config, nodes, edges)')
    cli = replace_once(cli,
        '        generation. A mismatch is retried; persistent corruption is repaired\n        under the write lock.',
        '        generation. A mismatch is retried. Registered queue readers preserve\n'
        '        inconsistent generations for explicit recovery; unregistered readers\n'
        '        may repair under the write lock when allow_repair permits it.')
    cli = replace_once(cli, "    items = enrich_selected_nodes(nodes, edges, selected_ids)",
        "    items = annotate(enrich_selected_nodes(nodes, edges, selected_ids), workspace)")
    cli = replace_once(cli, "    node = enrich_selected_nodes(nodes, edges, [args.id])[0]",
        "    node = annotate(enrich_selected_nodes(nodes, edges, [args.id]), workspace)[0]")
    cli = replace_once(cli, "        todos = available\n    if args.json:",
        "        todos = available\n    todos = annotate(todos, workspace)\n    if args.json:")
    cli = replace_once(cli, '    sub = parser.add_subparsers(dest="command", required=True)',
        '    sub = parser.add_subparsers(dest="command", required=True)\n    register_parser(sub, add_common)')
    cli = replace_once(cli, '    updated["updated_at"] = now_iso()\n    return normalize_node(updated, node["id"])',
        '    if "summary" in fields or "next_action" in fields:\n        updated["narrative_updated_at"] = now_iso()\n    updated["updated_at"] = now_iso()\n    return normalize_node(updated, node["id"])')
    cli = replace_once(cli, '    if node.get("summary"):\n        print(f"  摘要：{node[\'summary\']}")',
        '    if node.get("execution"):\n        print("  执行事实：" + json.dumps(node["execution"], ensure_ascii=False))\n    if node.get("summary"):\n        print(f"  摘要：{node[\'summary\']}")')
    runner = (skill / "scripts/task_forest_resources.py").read_text(encoding="utf-8")
    runner = replace_once(runner, "def start_run(args: argparse.Namespace) -> dict[str, Any]:\n    windows_only()",
        "def start_run(args: argparse.Namespace) -> dict[str, Any]:\n    from task_forest_workflow import authorize_run\n    authorize_run(args)\n    windows_only()")
    runner = replace_once(runner, "    result = start_run(args)\n    print(json.dumps(result, ensure_ascii=False, indent=2))",
        "    result = start_run(args)\n    from task_forest_workflow import write_result\n    write_result(args, result)\n    print(json.dumps(result, ensure_ascii=False, indent=2))")
    runner = replace_once(runner, '    run.add_argument("--session-id", required=True)',
        '    run.add_argument("--receipt-file", help="Write an append-only resource receipt for the queue")\n    run.add_argument("--session-id", required=True)')
    runner = replace_once(runner, '    run.add_argument("--receipt-file", help="Write an append-only resource receipt for the queue")',
        '    run.add_argument("--wait-for-tree", action="store_true", help="Wait for managed descendants after the root exits")\n    run.add_argument("--receipt-file", help="Write an append-only resource receipt for the queue")')
    runner = replace_once(runner, '                exit_code = int(code.value)\n                break',
        '                exit_code = int(code.value)\n                if not getattr(args, "wait_for_tree", False) or not job_pids(job):\n                    break\n                time.sleep(0.1)')
    runner = replace_once(runner, '            if result != WAIT_TIMEOUT:\n                raise ctypes.WinError(ctypes.get_last_error())',
        '            if result not in (WAIT_TIMEOUT, WAIT_OBJECT_0):\n                raise ctypes.WinError(ctypes.get_last_error())')
    runner = replace_once(runner,
        '        return [int(info.ProcessIdList[i]) for i in range(min(info.NumberOfProcessIdsInList, count))]',
        '        pids = (ctypes.c_size_t * count).from_buffer(buffer, BASIC_PROCESS_ID_LIST.ProcessIdList.offset)\n'
        '        return [int(pids[i]) for i in range(min(info.NumberOfProcessIdsInList, count))]')
    runner = patch_scratch_cleanup(runner)
    runner = patch_budget(runner)
    runner = patch_reclamation_wait(runner)
    runner = replace_once(runner,
        '    details = {"process_reclaimed": process_reclaimed, "scratch_reclaimed": scratch_reclaimed, "verified": verified}',
        '''    details = json.loads(row["details_json"] or "{}")
    details.update(process_reclaimed=process_reclaimed, scratch_reclaimed=scratch_reclaimed, verified=verified)''')
    cli = patch_storage(patch_delivery(patch_activity(patch_claim_commands(cli))))
    ast.parse(cli)
    ast.parse(runner)
    sources = {"scripts/task_forest_storage.py": Path(__file__).with_name("task_forest_storage.py").read_text(encoding="utf-8"), "scripts/task_forest.py": cli, "scripts/task_forest_resources.py": runner,
               "scripts/task_forest_workflow.py": Path(__file__).with_name("task_forest_workflow.py").read_text(encoding="utf-8")}
    sources["scripts/queue_policy.py"] = Path(__file__).with_name("queue_policy.py").read_text(encoding="utf-8")
    sources["scripts/failed_run_recovery.py"] = Path(__file__).with_name("failed_run_recovery.py").read_text(encoding="utf-8")
    sources["scripts/task_forest_completion.py"] = Path(__file__).with_name("task_forest_completion.py").read_text(encoding="utf-8")
    sources["scripts/claim_continuity.py"] = Path(__file__).with_name("claim_continuity.py").read_text(encoding="utf-8")
    sources["scripts/continuation_checkpoint.py"] = Path(__file__).with_name("continuation_checkpoint.py").read_text(encoding="utf-8")
    sources["scripts/codex_hooks.py"] = Path(__file__).with_name("codex_hooks.py").read_text(encoding="utf-8")
    sources["scripts/task_forest_activity.py"] = Path(__file__).with_name("task_forest_activity.py").read_text(encoding="utf-8")
    sources["scripts/task_forest_plan.py"] = Path(__file__).with_name("task_forest_plan.py").read_text(encoding="utf-8")
    sources["scripts/task_forest_delivery.py"] = Path(__file__).with_name("task_forest_delivery.py").read_text(encoding="utf-8")
    instructions = """## Shared execution workflow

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

"""
    for name, anchor in (("SKILL.md", "## Local resource management"), ("references/resource-management.md", "## Model operating policy")):
        path = skill / name
        if path.exists():
            current = path.read_text(encoding="utf-8")
            if "## Shared execution workflow" not in current:
                current = replace_once(current, anchor, instructions + anchor)
            heading = "## Shared execution workflow\n"
            sources[name] = replace_once(current, heading, heading + """
Run `task_forest.py activity --workspace <repo>` for current claims, `--developing`
for recent development, or pass a node ID for its current plan and queue details.
On a staged project, after claiming a task, persist its goal, Harness spec, budget
and steps with task_forest.py plan ID --worktree TREE --file PLAN.json.
Advance with --revision N --advance EVIDENCE, record independent review with
--review REPORT.json, and prefix live steps with the configured [stage] name.
Check the task before resuming after transfer. Use --adopt with a handoff note.
""")
    return sources


def restore_install(skill, backup, evidence=None):
    rows = evidence if evidence is not None else json.loads((backup / "manifest.json").read_text(encoding="utf-8"))
    errors = []
    for row in reversed(rows):
        target = Path(row["path"])
        relative = target.resolve().relative_to(skill.resolve())
        current = hashlib.sha256(target.read_bytes()).hexdigest() if target.exists() else None
        if current == row["before"]:
            continue
        if current != row["after"]:
            errors.append("Installation target changed: " + str(target))
            continue
        if row["before"] is None:
            target.unlink()
        else:
            original = (backup / relative).read_bytes()
            if hashlib.sha256(original).hexdigest() != row["before"]:
                raise ValueError("Installation backup changed: " + str(target))
            temporary = target.with_suffix(target.suffix + ".workflow-restore")
            temporary.write_bytes(original)
            os.replace(temporary, target)
    if errors:
        raise ValueError("; ".join(errors))


def restore_route(path, key, previous):
    current = json.loads(path.read_text(encoding="utf-8")) if path.exists() else {"schemaVersion": 1, "routes": []}
    retained = [row for row in current["routes"] if row["repository"] != key]
    original = [row for row in (previous or {}).get("routes", []) if row["repository"] == key]
    position = next((index for index, row in enumerate((previous or {}).get("routes", [])) if row["repository"] == key), len(retained))
    position = min(position, len(retained))
    current["routes"] = retained[:position] + original + retained[position:]
    if previous is None and not current["routes"] and set(current) <= {"schemaVersion", "routes"}:
        path.unlink(missing_ok=True)
        return
    temporary = path.with_suffix(path.suffix + ".workflow-restore")
    temporary.write_text(json.dumps(current, indent=2), encoding="utf-8")
    os.replace(temporary, path)


def require_stopped_idle(store, expected=None):
    from resource_queue import alive, matches
    monitor = store.get("monitor")
    if monitor and (monitor.get("status") != "stopped" or alive(monitor)):
        raise ValueError("Observer must remain stopped during installation or rollback")
    if expected and (not monitor or monitor.get("generation") != expected.get("generation") or not matches(monitor, expected)):
        raise ValueError("Observer generation changed during installation or rollback")
    if store.db.execute("SELECT 1 FROM jobs WHERE status IN ('reserved','launching','running','attention') LIMIT 1").fetchone():
        raise ValueError("Active jobs must settle before installation or rollback")


@contextmanager
def installation_guard(store, expected=None):
    from resource_queue import monitor_lock
    with monitor_lock(store):
        with store.transaction():
            require_stopped_idle(store, expected)
            yield


def install(skill, backup, store=None):
    sources = patched_sources(skill)
    backup.mkdir(parents=True, exist_ok=False)
    evidence = []
    if store is not None:
        store.on_rollback(lambda: restore_install(skill, backup, evidence))
    try:
        for name, source in sources.items():
            target = skill / name
            before = target.read_bytes() if target.exists() else None
            if before is not None:
                saved = backup / name
                saved.parent.mkdir(parents=True, exist_ok=True)
                saved.write_bytes(before)
            evidence.append({"path": str(target), "before": hashlib.sha256(before).hexdigest() if before is not None else None,
                             "after": hashlib.sha256(source.encode("utf-8")).hexdigest()})
            temporary = target.with_suffix(target.suffix + ".workflow-install")
            temporary.write_text(source, encoding="utf-8", newline="\n")
            os.replace(temporary, target)
        (backup / "manifest.json").write_text(json.dumps(evidence, indent=2), encoding="utf-8")
    except BaseException:
        if store is None:
            restore_install(skill, backup, evidence)
        raise
    return evidence


def activate(skill, workspace, state, queue_script, scratch, store=None):
    from resource_queue import Store
    policy = {"workspace": str(workspace.resolve()), "state": str(state.resolve()), "enabledAt": time.time(),
              "forestScript": str((skill / "scripts/task_forest.py").resolve()),
              "resourceScript": str((skill / "scripts/task_forest_resources.py").resolve()),
              "resourceDb": str(Path(os.environ.get("TASK_FOREST_RESOURCE_DB") or
                  Path(os.environ.get("LOCALAPPDATA") or Path.home()) / "TaskForest/resources.sqlite3").resolve()),
              "scratchRoot": str(scratch.resolve())}
    own_store = store is None
    path = registry_path()
    key = repository(workspace)
    route = {"repository": key, "workspace": str(workspace.resolve()), "state": str(state.resolve()),
             "queueScript": str(queue_script.resolve())}
    if own_store:
        store = Store(state)
    elif store.path != state.resolve() or not store.db.in_transaction:
        raise ValueError("Shared installation store requires the target queue's active write transaction")
    try:
        with store.transaction() if own_store else nullcontext():
            store.db.execute("UPDATE meta SET data=data WHERE key='workflow'")
            previous = json.loads(path.read_text(encoding="utf-8")) if path.exists() else None
            store.db.execute("SAVEPOINT workflow_activation")
            touched = False
            store.on_rollback(lambda: restore_route(path, key, previous) if touched else None)
            try:
                if store.db.execute("SELECT 1 FROM jobs WHERE status IN ('reserved','launching','running','attention') LIMIT 1").fetchone():
                    raise ValueError("Active jobs must settle before workflow activation; no jobs were changed")
                existing = store.get("workflow") or {}
                resource_db = existing.get("resourceDb")
                if resource_db:
                    requested = os.environ.get("TASK_FOREST_RESOURCE_DB")
                    if requested and Path(requested).resolve() != Path(resource_db).resolve():
                        try:
                            same_file = os.path.samefile(requested, resource_db)
                        except OSError:
                            same_file = False
                        if not same_file:
                            raise ValueError("Existing resource database must be preserved; explicit resource database differs")
                    policy["resourceDb"] = resource_db
                first = store.db.execute("SELECT MIN(at) FROM events WHERE kind='workflow_enabled'").fetchone()[0]
                policy["enabledAt"] = existing.get("enabledAt", first or policy["enabledAt"])
                store.put("workflow", policy)
                store.event("workflow_enabled", workspace=policy["workspace"], resourceScript=policy["resourceScript"])
                current = json.loads(path.read_text(encoding="utf-8")) if path.exists() else {"schemaVersion": 1, "routes": []}
                current["routes"] = [row for row in current["routes"] if row["repository"] != key] + [route]
                path.parent.mkdir(parents=True, exist_ok=True)
                temporary = path.with_suffix(".tmp")
                temporary.write_text(json.dumps(current, indent=2), encoding="utf-8")
                touched = True
                os.replace(temporary, path)
            except BaseException:
                try:
                    if touched:
                        restore_route(path, key, previous)
                        touched = False
                finally:
                    store.db.execute("ROLLBACK TO workflow_activation")
                    store.db.execute("RELEASE workflow_activation")
                raise
            store.db.execute("RELEASE workflow_activation")
    finally:
        if own_store:
            store.close()
    return policy


def install_and_activate(skill, backup, workspace, state, queue_script, scratch):
    from resource_queue import Store
    store = Store(state)
    installed = None
    try:
        with installation_guard(store):
            installed = install(skill, backup, store=store)
            policy = activate(skill, workspace, state, queue_script, scratch, store=store)
        return {"installed": installed, "workflow": policy}
    finally:
        store.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--skill-dir", required=True, type=Path)
    parser.add_argument("--backup", required=True, type=Path)
    parser.add_argument("--workspace", type=Path)
    parser.add_argument("--state", type=Path)
    parser.add_argument("--scratch-root", type=Path, default=Path(os.environ.get("LOCALAPPDATA") or Path.home()) / "TaskForest/scratch")
    args = parser.parse_args()
    if args.workspace and args.state:
        result = install_and_activate(args.skill_dir, args.backup, args.workspace, args.state,
            Path(__file__).with_name("resource_queue.py"), args.scratch_root)
    else:
        result = {"installed": install(args.skill_dir, args.backup)}
    print(json.dumps(result, ensure_ascii=False, indent=2))

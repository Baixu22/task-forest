"""Install the self-contained skill; optionally enable hooks or a workspace queue."""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import shlex
import shutil
import sqlite3
import subprocess
import sys
import uuid

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "skills/task-forest"
EVENTS = ("SessionStart", "UserPromptSubmit", "Stop", "Interrupt")


def stamp():
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ-") + uuid.uuid4().hex[:8]


def inventory(path):
    return {p.relative_to(path).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest()
            for p in sorted(path.rglob("*")) if p.is_file()
            and "__pycache__" not in p.parts and p.suffix != ".pyc"}


def registry_path():
    return Path(os.environ.get("TASK_FOREST_WORKFLOW_REGISTRY") or
                Path(os.environ.get("LOCALAPPDATA") or Path.home()) / "TaskForest/workflows.json")


def protect_registered_install(target):
    path = registry_path()
    if not path.exists():
        return
    for route in json.loads(path.read_text(encoding="utf-8-sig"))["routes"]:
        database = Path(route["state"]) / "queue.sqlite3"
        if not database.exists():
            continue
        with sqlite3.connect(database.resolve().as_uri() + "?mode=ro", uri=True) as db:
            row = db.execute("SELECT data FROM meta WHERE key='workflow'").fetchone()
        policy = json.loads(row[0]) if row else {}
        forest = policy.get("forestScript")
        if forest and Path(forest).resolve().is_relative_to(target):
            raise ValueError("This installation serves a registered queue. Use its drained release/cutover workflow: "
                             + str(route["state"]))


def install_skill(skills_dir, replace=False):
    skills_dir = Path(skills_dir).expanduser().resolve()
    target = skills_dir / "task-forest"
    if target.is_symlink() or (target.exists() and getattr(target.lstat(), "st_file_attributes", 0) & 0x400):
        raise ValueError("Install into a real directory; the existing skill is a link: " + str(target))
    if target.exists():
        if not target.is_dir():
            raise ValueError("Skill target is not a directory: " + str(target))
        if target == SOURCE.resolve():
            return {"status": "unchanged", "target": str(target), "backup": None}
        if inventory(target) == inventory(SOURCE):
            return {"status": "unchanged", "target": str(target), "backup": None}
        if not replace:
            raise ValueError("Skill already exists. Use --replace to preserve a backup and update: " + str(target))
        protect_registered_install(target)
    skills_dir.mkdir(parents=True, exist_ok=True)
    staged = skills_dir / (".task-forest-stage-" + stamp())
    shutil.copytree(SOURCE, staged, ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
    backup = None
    try:
        if inventory(staged) != inventory(SOURCE):
            raise ValueError("Staged installation differs from the source")
        if target.exists():
            backup = skills_dir / ".task-forest-backups" / stamp() / "task-forest"
            backup.parent.mkdir(parents=True)
            os.replace(target, backup)
        try:
            os.replace(staged, target)
        except BaseException:
            if backup is not None:
                os.replace(backup, target)
            raise
    finally:
        if staged.exists():
            if staged.resolve().parent != skills_dir or staged.is_symlink():
                raise ValueError("Unexpected staging path: " + str(staged))
            shutil.rmtree(staged)
    return {"status": "updated" if backup else "installed",
            "target": str(target), "backup": str(backup) if backup else None}


def configure_hooks(path, skill):
    path = Path(path).expanduser().resolve()
    previous = path.read_bytes() if path.exists() else None
    data = json.loads(previous.decode("utf-8-sig")) if previous is not None else {}
    hooks = data.setdefault("hooks", {})
    if not isinstance(hooks, dict):
        raise ValueError("hooks must be an object")
    argv = [sys.executable, "-X", "utf8", "-B", str(skill / "scripts/codex_hooks.py")]
    command = subprocess.list2cmdline(argv) if os.name == "nt" else shlex.join(argv)
    for event in EVENTS:
        groups = hooks.setdefault(event, [])
        if not isinstance(groups, list):
            raise ValueError("Hook event must contain an array: " + event)
        if not any(h.get("command") == command for group in groups for h in group.get("hooks", [])):
            groups.append({"hooks": [{"type": "command", "command": command,
                                       "timeout": 3 if event == "Interrupt" else 10}]})
    encoded = (json.dumps(data, ensure_ascii=False, indent=2) + "\n").encode()
    if previous is not None and json.loads(previous.decode("utf-8-sig")) == data:
        return {"status": "unchanged", "path": str(path)}
    path.parent.mkdir(parents=True, exist_ok=True)
    backup = path.with_name(path.name + ".backup-" + stamp()) if previous else None
    if backup:
        backup.write_bytes(previous)
    temporary = path.with_name(path.name + ".tmp-" + uuid.uuid4().hex)
    try:
        temporary.write_bytes(encoded)
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)
    return {"status": "configured", "path": str(path),
            "backup": str(backup) if backup else None}


def register_workspace(skill, workspace, state=None):
    sys.path.insert(0, str(skill / "scripts"))
    from install_workflow import activate
    from task_forest_workflow import repository, route_for

    workspace = Path(workspace).expanduser().resolve(strict=True)
    if not workspace.is_dir():
        raise ValueError("Workspace must be a directory")
    key = hashlib.sha256(repository(workspace).encode()).hexdigest()[:16]
    home = Path(os.environ.get("LOCALAPPDATA") or Path.home()) / "TaskForest"
    state = Path(state).expanduser().resolve() if state else home / "workspaces" / key / "queue"
    existing = route_for(workspace)
    if existing and (Path(existing["state"]).resolve() != state
                     or Path(existing["queueScript"]).resolve() != skill / "scripts/resource_queue.py"):
        raise ValueError("Workspace already uses a different queue; preserve its existing route and use queue_release.py")
    subprocess.run([sys.executable, "-X", "utf8", "-B", str(skill / "scripts/task_forest.py"),
                    "init", "--workspace", str(workspace)], check=True, capture_output=True)
    policy_file = workspace / "scripts/resource-queue/task-forest-activity.json"
    if not policy_file.exists():
        policy_file.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(skill / "references/examples/task-forest-activity.json", policy_file)
    return activate(skill, workspace, state, skill / "scripts/resource_queue.py", home / "scratch")


def main():
    codex_home = Path(os.environ.get("CODEX_HOME") or Path.home() / ".codex")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--skills-dir", type=Path, default=codex_home / "skills")
    parser.add_argument("--replace", action="store_true")
    parser.add_argument("--hooks", action="store_true", help="Merge Task Forest hooks into Codex hooks.json")
    parser.add_argument("--hooks-file", type=Path, help="Use a specific hooks.json (also enables hooks)")
    parser.add_argument("--workspace", type=Path, help="Register this workspace for managed queue execution")
    parser.add_argument("--state", type=Path, help="Queue state directory for --workspace")
    args = parser.parse_args()
    if args.state and not args.workspace:
        parser.error("--state requires --workspace")
    result = install_skill(args.skills_dir, args.replace)
    target = Path(result["target"])
    if args.hooks or args.hooks_file:
        result["hooks"] = configure_hooks(args.hooks_file or codex_home / "hooks.json", target)
    if args.workspace:
        result["workflow"] = register_workspace(target, args.workspace, args.state)
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, sqlite3.Error, subprocess.CalledProcessError) as error:
        print(str(error), file=sys.stderr)
        raise SystemExit(1)

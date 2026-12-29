"""Pin one registered queue's local entry points during a drained release."""

import hashlib
import inspect
import json
import os
from pathlib import Path
import stat
import uuid

from task_forest_workflow import registry_path as active_registry, repository


def _sha(data):
    return hashlib.sha256(data).hexdigest()


def _json(value):
    return (json.dumps(value, ensure_ascii=False, indent=2) + "\n").encode()


def _path(value):
    path = Path(value)
    if not path.is_absolute() or path != path.resolve():
        raise ValueError(f"expected a canonical absolute queue path: {path}")
    return path


def _read(path):
    info = _path(path).lstat()
    if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
            or getattr(info, "st_file_attributes", 0) & 0x400):
        raise ValueError(f"unsafe queue file: {path}")
    return path.read_bytes()


def _replace(path, data, before=None):
    tmp = path.with_name(path.name + ".route-" + uuid.uuid4().hex)
    try:
        with tmp.open("xb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        if before is not None:
            tmp.chmod(stat.S_IMODE(path.stat().st_mode))
            if _read(path) != before:
                raise ValueError(f"queue route changed concurrently: {path}")
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)


def _package(state, target, expected, monitor=None):
    if _path(target).parent != state / "versions":
        raise ValueError("route target must be an immutable version of this queue")
    manifest = json.loads(_read(target / "release-manifest.json"))
    modules = {p.name: _sha(_read(p)) for p in target.glob("*.py")
               if not p.name.startswith(("test_", "check_"))}
    digest = _sha(json.dumps(modules, sort_keys=True, separators=(",", ":")).encode())
    if (not {"resource_queue.py", "failed_run_recovery.py"} <= modules.keys()
            or digest != expected or manifest.get("packageHash") != digest
            or manifest.get("version") != target.name or manifest.get("pythonFiles") != modules
            or any(manifest["files"][name]["sha256"] != sha for name, sha in modules.items())):
        raise ValueError("queue package fingerprint or manifest mismatch")
    if monitor is not None:
        if monitor.get("packageHash") != digest or monitor.get("modules") != modules:
            raise ValueError("monitor package fingerprint mismatch")
        for field, name in (("resourceQueueSource", "resource_queue.py"), ("recoverySource", "failed_run_recovery.py")):
            source = monitor.get(field) or {}
            if source.get("sha256") != modules[name] or _path(source["path"]) != target / name:
                raise ValueError(f"monitor {field} mismatch")
    return modules["resource_queue.py"]


def _route(registry, workspace, state, legacy):
    key = repository(workspace)
    rows = [r for r in registry["routes"] if r["repository"] == key or Path(r["state"]).resolve() == state]
    if (len(rows) != 1 or rows[0]["repository"] != key or _path(rows[0]["workspace"]) != workspace
            or _path(rows[0]["state"]) != state or _path(rows[0]["queueScript"]).name != "resource_queue.py"):
        raise ValueError("expected one workflow route for this repository and state")
    if any(r is not rows[0] and Path(r["queueScript"]).resolve() == legacy for r in registry["routes"]):
        raise ValueError("legacy script is shared with another workflow")
    return rows[0]


def _commands(entry, state, program):
    if _path(entry["stateDirectory"]) != state or not entry["commands"]:
        raise ValueError("ENTRY state or commands mismatch")
    old = _path(entry["program"])
    for argv in entry["commands"].values():
        if not isinstance(argv, list) or not all(isinstance(v, str) for v in argv):
            raise ValueError("expected ENTRY command argument arrays")
        indices = [i for i, value in enumerate(argv) if Path(value).name.casefold() == "resource_queue.py"]
        if len(indices) != 1 or _path(argv[indices[0]]) != old:
            raise ValueError("ENTRY command has an unexpected program")
        tail = argv[indices[0] + 1:]
        if tail[:1] == ["--state"] and len(tail) > 1 and _path(tail[1]) == state:
            tail = tail[2:]
        elif tail and tail[0].startswith("--state=") and _path(tail[0][8:]) == state:
            tail = tail[1:]
        if not tail or tail[0].startswith("-"):
            raise ValueError("ENTRY command state mismatch")
        argv[indices[0]:] = [str(program), "--state", str(state), *tail]
    entry["program"] = str(program)


def verify_active(state, policy, monitor):
    """Read back the installed pointers against the monitor's loaded module identities."""
    state = Path(state).resolve()
    workspace = _path(policy["workspace"])
    entry = json.loads(_read(state / "ENTRY.json"))
    program, legacy = _path(entry["program"]), _path(entry["legacyScript"])
    registry = active_registry().resolve()
    row = _route(json.loads(_read(registry)), workspace, state, legacy)
    digest = _package(state, program.parent, entry["packageHash"], monitor)
    original = _json(entry)
    _commands(entry, state, program)
    if (_path(policy["state"]) != state or program.name != "resource_queue.py" or _path(row["queueScript"]) != program
            or legacy != workspace / "scripts/resource-queue/resource_queue.py" or _json(entry) != original
            or entry["programSha256"] != digest or entry["legacyScriptSha256"] != _sha(_read(legacy))):
        raise ValueError("active queue route mismatch")
    return {"verified": True, "generation": monitor["generation"], "packageHash": entry["packageHash"],
            "program": str(program), "programSha256": digest, "registry": str(registry), "legacyScript": str(legacy)}


def _forward(program, state, registry, key, package_hash):
    # This function is copied into the legacy file. Its imports must be self-contained.
    import hashlib
    import json
    from pathlib import Path
    import sys

    target = Path(program)
    legacy = Path(__file__).resolve()

    def checked_source():
        source = target.read_bytes()
        modules = {p.name: hashlib.sha256(source if p == target else p.read_bytes()).hexdigest()
                   for p in target.parent.glob("*.py") if not p.name.startswith(("test_", "check_"))}
        digest = hashlib.sha256(json.dumps(modules, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        manifest = json.loads((target.parent / "release-manifest.json").read_bytes())
        entry = json.loads((Path(state) / "ENTRY.json").read_bytes())
        routes = [r for r in json.loads(Path(registry).read_bytes())["routes"] if r["repository"] == key]
        if (target.resolve() != target or digest != package_hash or entry.get("packageHash") != digest
                or manifest.get("packageHash") != digest or manifest.get("pythonFiles") != modules
                or Path(entry["stateDirectory"]) != Path(state) or Path(entry["legacyScript"]) != legacy
                or entry.get("program") != program or entry.get("programSha256") != modules[target.name]
                or entry.get("legacyScriptSha256") != hashlib.sha256(legacy.read_bytes()).hexdigest()
                or len(routes) != 1 or Path(routes[0]["state"]) != Path(state) or routes[0]["queueScript"] != program):
            raise RuntimeError("queue entry or package fingerprint mismatch")
        return source, modules

    def invoke(main):
        original = sys.argv
        args = original[1:]
        if args[:1] == ["--state"] and len(args) > 1 and Path(args[1]).resolve() == Path(state):
            args = args[2:]
        elif args and args[0].startswith("--state=") and Path(args[0][8:]).resolve() == Path(state):
            args = args[1:]
        if args and args[0].startswith("-") and args[0] not in ("-h", "--help"):
            raise ValueError("queue state mismatch")
        try:
            sys.argv = [program, "--state", state, *args]
            return main()
        finally:
            sys.argv = original

    # An importing supervisor can already have other versions of the sibling modules loaded.
    source, modules = checked_source()
    siblings = {name[:-3] for name in modules} - {__name__}
    saved = {n: sys.modules.pop(n) for n in siblings if n in sys.modules}
    sys.path.insert(0, str(target.parent))
    try:
        globals()["__file__"] = program
        code = compile(source, program, "exec")
        if __name__ == "__main__":
            invoke(lambda: exec(code, globals()))
        else:
            exec(code, globals())
            main = globals()["main"]

            def checked_main():
                checked_source()
                return invoke(main)

            globals()["main"] = checked_main
    finally:
        sys.path.remove(str(target.parent))
        for name in siblings:
            sys.modules.pop(name, None)
        sys.modules.update(saved)


class RouteSwitch:
    """Keep exact preimages for checked replacements and independent per-file recovery."""

    def __init__(self, state, target, old, policy, monitor, backup, *, registry_path, legacy_script,
                 expected_entry_sha256, expected_registry_sha256, expected_legacy_sha256,
                 expected_target_hash, production):
        self.state, self.target, self.old = state, target, old
        self.workspace = _path(policy["workspace"])
        self.old_hash = monitor["packageHash"]
        self.target_hash = expected_target_hash.lower()
        legacy, registry = _path(legacy_script), _path(registry_path)
        if (_path(policy["state"]) != state or legacy != self.workspace / "scripts/resource-queue/resource_queue.py"
                or registry != active_registry().resolve()):
            raise ValueError("workflow state, active registry or legacy script does not match this workspace")
        if not production and (state.parent == state.parent.parent or state.parent not in legacy.parents
                               or state.parent not in registry.parents):
            raise ValueError("isolated queue routes must stay under the rehearsal root")
        self.paths = {"legacy": legacy, "registry": registry, "entry": state / "ENTRY.json"}
        self.before = {k: _read(p) for k, p in self.paths.items()}
        for key, expected in (("legacy", expected_legacy_sha256), ("registry", expected_registry_sha256),
                              ("entry", expected_entry_sha256)):
            if _sha(self.before[key]) != expected.lower():
                raise ValueError(f"{key} expected SHA256 mismatch")
        old_sha = _package(state, old, self.old_hash, monitor)
        new_sha = _package(state, target, self.target_hash)
        entry, workflows = json.loads(self.before["entry"]), json.loads(self.before["registry"])
        row = _route(workflows, self.workspace, state, legacy)
        self.original_row = row.copy()
        if _path(entry["program"]) != legacy:
            if (_path(entry["program"]) != old / "resource_queue.py" or entry.get("packageHash") != self.old_hash
                    or entry.get("programSha256") != old_sha or entry.get("legacyScriptSha256") != expected_legacy_sha256.lower()
                    or _path(row["queueScript"]) != old / "resource_queue.py"):
                raise ValueError("unexpected prior queue program or forwarding script")
        program = target / "resource_queue.py"
        args = (str(program), str(state), str(registry), row["repository"], self.target_hash)
        shim = (inspect.getsource(_forward) + f"\n_forward{args!r}\n").encode()
        compile(shim, str(legacy), "exec")
        _commands(entry, state, program)
        entry.update(packageHash=self.target_hash, programSha256=new_sha,
                     legacyScript=str(legacy), legacyScriptSha256=_sha(shim))
        row["queueScript"] = str(program)
        self.updated_row = row
        self.after = {"legacy": shim, "registry": _json(workflows), "entry": _json(entry)}
        self.changed = []
        self.backup = backup
        backup.mkdir(parents=True, exist_ok=False)
        self.receipt = {"actor": "codex/queue-release", "driven_by": "agent", "state": str(state),
                        "repository": row["repository"], "previousQueueScript": self.original_row["queueScript"],
                        "program": str(program), "packageHash": self.target_hash, "files": {}}
        for key, path in self.paths.items():
            saved = backup / (key + ".bak")
            _replace(saved, self.before[key])
            if _read(saved) != self.before[key]:
                raise ValueError(f"{key} backup readback failed")
            self.receipt["files"][key] = {"path": str(path), "backup": str(saved),
                                          "beforeSha256": _sha(self.before[key]), "afterSha256": _sha(self.after[key])}
        _replace(backup / "manifest.json", _json(self.receipt))

    def preflight(self, monitor):
        _package(self.state, self.old, self.old_hash, monitor)
        _package(self.state, self.target, self.target_hash)
        for key, path in self.paths.items():
            if _read(path) != self.before[key] or _read(self.backup / (key + ".bak")) != self.before[key]:
                raise ValueError(f"{key} changed before drain")
        self.receipt["verifiedBeforeDrain"] = True

    def install(self):
        for key, path in self.paths.items():
            _replace(path, self.after[key], self.before[key])
            self.changed.append(key)
        self.verify()

    def verify(self, monitor=None):
        _package(self.state, self.target, self.target_hash, monitor)
        for key, path in self.paths.items():
            if _read(path) != self.after[key]:
                raise ValueError(f"{key} route readback failed")
        if monitor is not None:
            self.receipt.update(verifiedBeforeResume=True, generation=monitor["generation"])

    def restore(self):
        errors = []
        for key in reversed(self.changed):
            path = self.paths[key]
            try:
                original = _read(self.backup / (key + ".bak"))
                if original != self.before[key]:
                    raise ValueError(f"{key} backup fingerprint mismatch")
                current = _read(path)
                if current == original:
                    continue
                if current != self.after[key]:
                    if key != "registry":
                        raise ValueError(f"concurrent {key} edit")
                    workflows = json.loads(current)
                    row = _route(workflows, self.workspace, self.state, self.paths["legacy"])
                    if row != self.updated_row:
                        raise ValueError("concurrent workflow route edit")
                    row.update(self.original_row)
                    original = _json(workflows)
                _replace(path, original, current)
                if _read(path) != original:
                    raise ValueError(f"{key} restore readback failed")
            except Exception as error:
                errors.append(str(error))
        self.receipt["restored"] = not errors
        if errors:
            raise ValueError(", ".join(errors))

    def check_rollback_package(self):
        _package(self.state, self.old, self.old_hash)

    def verify_restored(self, monitor):
        _package(self.state, self.old, self.old_hash, monitor)
        row = _route(json.loads(_read(self.paths["registry"])), self.workspace, self.state, self.paths["legacy"])
        if row != self.original_row or any(_read(self.paths[k]) != self.before[k] for k in ("legacy", "entry")):
            raise ValueError("rollback route readback failed")

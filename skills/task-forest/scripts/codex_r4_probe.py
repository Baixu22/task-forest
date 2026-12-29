"""Probe the installed Codex App Server contract without starting a model turn."""

import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import queue
import subprocess
import threading
import time


REQUIRED_METHODS = {
    "initialize", "thread/loaded/list", "thread/read", "thread/turns/list",
    "thread/queue/add", "thread/queue/list", "turn/start",
}


def file_hash(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def schema_methods(schema_path):
    data = json.loads(Path(schema_path).read_text(encoding="utf-8"))
    methods = set()
    for request in data.get("oneOf", []):
        method = request.get("properties", {}).get("method", {})
        methods.update(method.get("enum", []))
        if isinstance(method.get("const"), str):
            methods.add(method["const"])
    return sorted(methods)


class StdioRpc:
    def __init__(self, process):
        self.process = process
        self.sequence = 0
        self.messages = queue.Queue()
        self.reader = threading.Thread(target=self._read, daemon=True)
        self.reader.start()

    def _read(self):
        for line in self.process.stdout:
            try:
                self.messages.put(json.loads(line))
            except (ValueError, TypeError):
                self.messages.put({"_invalid": True})
        self.messages.put(None)

    def request(self, method, params, timeout=10):
        self.sequence += 1
        request_id = self.sequence
        self.process.stdin.write(json.dumps({"method": method, "params": params, "id": request_id}) + "\n")
        self.process.stdin.flush()
        deadline = time.monotonic() + timeout
        while (remaining := deadline - time.monotonic()) > 0:
            try:
                message = self.messages.get(timeout=remaining)
            except queue.Empty:
                break
            if message is None:
                raise RuntimeError("App Server exited before replying to " + method)
            if message.get("id") != request_id:
                continue
            if "error" in message:
                raise RuntimeError("App Server rejected " + method)
            if "result" not in message:
                raise RuntimeError("App Server returned no result for " + method)
            return message["result"]
        raise TimeoutError("App Server timed out on " + method)


def run_probe(binary, schema_dir, output):
    binary, schema_dir, output = map(Path, (binary, schema_dir, output))
    if not binary.is_absolute() or not schema_dir.is_absolute() or not output.is_absolute():
        raise ValueError("probe paths must be absolute")
    schema_dir.mkdir(parents=True, exist_ok=False)
    output.parent.mkdir(parents=True, exist_ok=True)
    schema_result = subprocess.run(
        [str(binary), "app-server", "generate-json-schema", "--out", str(schema_dir), "--experimental"],
        capture_output=True, text=True, encoding="utf-8", timeout=60,
    )
    if schema_result.returncode:
        raise RuntimeError("Codex schema generation failed: " + schema_result.stderr[-1000:])
    client_schema = schema_dir / "ClientRequest.json"
    methods = schema_methods(client_schema)
    missing = sorted(REQUIRED_METHODS - set(methods))

    version_result = subprocess.run(
        [str(binary), "--version"], capture_output=True, text=True, encoding="utf-8", timeout=10,
    )
    if version_result.returncode:
        raise RuntimeError("Codex version probe failed")
    binary_version = version_result.stdout.strip()

    stderr_path = output.with_suffix(".app-server.stderr.log")
    with stderr_path.open("w", encoding="utf-8") as stderr:
        process = subprocess.Popen(
            [str(binary), "app-server", "--listen", "stdio://"],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=stderr,
            text=True, encoding="utf-8", bufsize=1,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
        rpc = StdioRpc(process)
        try:
            initialized = rpc.request("initialize", {
                "clientInfo": {"name": "tf1052-r4-probe", "version": "1"},
                "capabilities": {"experimentalApi": True, "explicitGatewayOauth": True},
            })
            process.stdin.write(json.dumps({"method": "initialized"}) + "\n")
            process.stdin.flush()
            loaded = rpc.request("thread/loaded/list", {"limit": 20})
            loaded_ok = isinstance(loaded.get("data"), list)
        finally:
            if process.stdin and not process.stdin.closed:
                process.stdin.close()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)

    desktop_result = subprocess.run(
        [str(binary), "app-server", "daemon", "version"],
        capture_output=True, text=True, encoding="utf-8", timeout=10,
    )
    try:
        desktop_version = json.loads(desktop_result.stdout) if desktop_result.stdout.strip() else None
    except ValueError:
        desktop_version = None
    headless_passed = bool(initialized) and loaded_ok and not missing and process.returncode == 0
    report = {
        "schemaVersion": 1,
        "driven_by": "agent",
        "actor": "codex-r4-platform-probe",
        "observedAt": datetime.now(timezone.utc).isoformat(),
        "binary": str(binary),
        "binaryVersion": binary_version,
        "binarySha256": file_hash(binary),
        "schema": str(client_schema),
        "schemaSha256": file_hash(client_schema),
        "supportedMethods": methods,
        "missingRequiredMethods": missing,
        "desktopAttached": {
            "status": "available" if desktop_result.returncode == 0 else "unavailable",
            "probe": "codex app-server daemon version",
            "exitCode": desktop_result.returncode,
            "result": desktop_version,
            "errorClass": ("connection_unavailable" if "failed to connect" in desktop_result.stderr.lower()
                           else "probe_failed") if desktop_result.returncode else None,
            "errorDetail": desktop_result.stderr.strip()[:500] if desktop_result.returncode else None,
        },
        "headlessProbe": {
            "transport": "separate stdio App Server process",
            "initialize": bool(initialized),
            "loadedThreadList": loaded_ok,
            "modelTurnsStarted": 0,
            "processExitCode": process.returncode,
            "passed": headless_passed,
        },
        "stderrPath": str(stderr_path),
        "stderrSha256": file_hash(stderr_path),
    }
    output.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True)
    parser.add_argument("--schema-dir", required=True)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    report = run_probe(args.binary, args.schema_dir, args.output)
    print(json.dumps(report, ensure_ascii=False, indent=2))
    if not report["headlessProbe"]["passed"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()

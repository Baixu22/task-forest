"""Opt-in real App Server batch-to-agent receipt-consumption acceptance."""

import hashlib
import importlib
import importlib.util
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock
import uuid

import continuation_batch
import psutil
import resource_queue as queue
import task_forest_workflow as workflow
from codex_wake_adapter import LoopbackRpc, full_turns, history, matching_turn


def live_model_binding():
    def required(name):
        value = os.environ.get(name, "")
        if not value or any(char.isspace() for char in value):
            raise ValueError(f"{name} must be explicitly set without whitespace")
        return value

    provider = required("TF1052_LIVE_MODEL_PROVIDER")
    model = required("TF1052_LIVE_MODEL")
    if "/" not in model or not all(model.split("/")):
        raise ValueError("TF1052_LIVE_MODEL must be a full, route-qualified model ID")
    return {"provider": provider, "model": model,
            "reasoningEffort": required("TF1052_LIVE_REASONING_EFFORT")}


def response_model_binding(response):
    return {"provider": response.get("modelProvider"), "model": response.get("model"),
            "reasoningEffort": response.get("reasoningEffort")}


_DIAGNOSTIC_SECRET_KEY = re.compile(r"token|authorization|secret|password|credential|api.?key|headers?", re.I)
_SECRET_VALUE = re.compile(
    r"(?i)([\"']?(?:authorization|[\w-]*token|api[_-]?key|password|secret)[\"']?"
    r"\s*[:=]\s*[\"']?(?:bearer\s+)?)[^\s\"',}]+")
_UNSET = object()
_REDACTED = "[REDACTED]"


def _redact_diagnostic_text(value, token=None):
    text = str(value)
    for secret in token if isinstance(token, tuple) else (token,):
        if secret:
            text = text.replace(secret, _REDACTED)
    return _SECRET_VALUE.sub(r"\1" + _REDACTED, text)


def _sanitize_diagnostic(value, token=None):
    if isinstance(value, dict):
        return {str(key): (_REDACTED if _DIAGNOSTIC_SECRET_KEY.search(str(key))
                           else _sanitize_diagnostic(item, token))
                for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_sanitize_diagnostic(item, token) for item in value]
    if isinstance(value, str):
        return _redact_diagnostic_text(value, token)
    if value is None or isinstance(value, (bool, int, float)):
        return value
    return _redact_diagnostic_text(value, token)


def verify_consumption(batch, consumer):
    wake = batch["wake"]
    attempt = continuation_batch.consuming_attempt(wake)
    if (not attempt or wake["status"] != "consumed" or wake.get("consumedAttempt") != attempt["number"]
        or wake.get("consumedSubmissionId") != attempt["submissionId"]):
        raise ValueError("missing consumption evidence for the current attempt")
    expected = {"batchId": batch["id"], "wakeId": wake["id"], "attempt": attempt["number"],
                "sessionId": wake["recipient"]["sessionId"], "claimEpoch": wake["recipient"]["epoch"],
                "receiptHashes": {item["id"]: item["sha256"] for item in wake["receipts"]},
                "consumedStatus": "consumed", "clientUserMessageId": attempt["clientUserMessageId"],
                "submissionId": attempt["submissionId"], "turnId": attempt["turnId"]}
    if any(consumer.get(key) != value for key, value in expected.items()):
        raise ValueError("consumer result does not match the acknowledged attempt")
    for field in ("turnId", "submissionId", "clientUserMessageId"):
        ids = {item.get(field) for item in wake["attempts"]}
        if not all(ids) or len(ids) != len(wake["attempts"]):
            raise ValueError("missing or duplicate attempt identity: " + field)
    return attempt


class LiveDiagnostics:
    """Best-effort snapshots outside the live fixture's disposable root."""

    def __init__(self, root, batch_id):
        self.root = Path(root)
        self.batch_id = batch_id
        self.sequence = 0
        self.last_signature = None
        self.errors = []
        self.turn_readback = None

    def note_error(self, error, token=None):
        message = _redact_diagnostic_text(error, token)
        if message not in self.errors:
            self.errors.append(message)

    def read_turn_once(self, turn_id, read_turns, token=None):
        if not turn_id or self.turn_readback is not None:
            return
        self.turn_readback = {"turnId": turn_id, "status": "unknown", "turn": None}
        try:
            matched = next((turn for turn in read_turns() if turn.get("id") == turn_id), None)
            self.turn_readback["status"] = (matched or {}).get("status", "unknown")
        except Exception as error:
            self.note_error(error, token)
            self.turn_readback["error"] = _redact_diagnostic_text(error, token)

    def _preserve_files(self, source_dir, token, names, artifact_root):
        preserved = {}
        if not source_dir:
            return preserved
        source_dir = Path(source_dir)
        for name in names:
            source = source_dir / name
            if not source.is_file():
                continue
            try:
                raw = source.read_text(encoding="utf-8", errors="replace")
                if name.endswith(".json"):
                    try:
                        content = json.dumps(_sanitize_diagnostic(json.loads(raw), token),
                                             ensure_ascii=False, indent=2) + "\n"
                    except ValueError:
                        content = _redact_diagnostic_text(raw, token)
                else:
                    content = _redact_diagnostic_text(raw, token)
                target = artifact_root / "job" / name.replace(".log", ".redacted.log")
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_text(content, encoding="utf-8")
                preserved[name] = {
                    "path": str(target),
                    "sha256": hashlib.sha256(target.read_bytes()).hexdigest(),
                }
            except Exception as error:
                self.note_error(error, token)
        return preserved

    def _preserve_app_server_stderr(self, source, token, artifact_root):
        if not source or not Path(source).is_file():
            return None
        try:
            content = _redact_diagnostic_text(
                Path(source).read_text(encoding="utf-8", errors="replace"), token)
            target = artifact_root / "app-server.stderr.redacted.log"
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(content, encoding="utf-8")
            return {
                "path": str(target),
                "sha256": hashlib.sha256(target.read_bytes()).hexdigest(),
            }
        except Exception as error:
            self.note_error(error, token)
            return None

    def snapshot(self, phase, *, batch=None, job=None, thread_id=None,
                 server_identity=None, process=None, error=None,
                 consume_result=None, turn_status=None, model_binding=None,
                 job_artifact_dir=None, stderr_path=None, token=None, force=False):
        try:
            token = tuple(secret for secret in (token, (job or {}).get("leaseToken")) if secret)
            batch_data = _sanitize_diagnostic(batch, token) if batch is not None else None
            job_data = _sanitize_diagnostic(job, token) if job is not None else None
            wake = (batch or {}).get("wake") if isinstance(batch, dict) else None
            wake_data = _sanitize_diagnostic(wake, token) if wake is not None else None
            attempt = (wake or {}).get("activeAttempt") or wake or {}
            submission_id = attempt.get("submissionId")
            turn_id = attempt.get("turnId")
            recipient = (wake or {}).get("recipient") or {}
            identity = ((batch or {}).get("identity") or {}) if isinstance(batch, dict) else {}
            observed_thread = (thread_id or recipient.get("threadId")
                               or (wake or {}).get("threadId") or identity.get("threadId"))
            if process is None:
                process_status = {"status": "unknown", "running": None,
                                  "pid": None, "returncode": None}
            else:
                returncode = process.poll()
                process_status = {"status": "running" if returncode is None else "exited",
                                  "running": returncode is None, "pid": process.pid,
                                  "returncode": returncode}
            if isinstance(error, BaseException):
                error_data = {"type": type(error).__name__,
                              "message": _redact_diagnostic_text(error, token)}
            elif error is not None:
                error_data = {"type": "error",
                              "message": _redact_diagnostic_text(error, token)}
            else:
                error_data = None
            state = {
                "schemaVersion": 1, "driven_by": "agent",
                "actor": "tf1052-r4-live-test", "batchId": self.batch_id,
                "phase": phase, "capturedAt": time.time(),
                "batch": batch_data, "job": job_data, "wake": wake_data,
                "attempt": attempt.get("number"),
                "clientUserMessageId": _sanitize_diagnostic(attempt.get("clientUserMessageId"), token),
                "submissionId": _sanitize_diagnostic(submission_id, token),
                "turnId": _sanitize_diagnostic(turn_id, token),
                "threadId": _sanitize_diagnostic(observed_thread, token),
                "serverIdentity": _sanitize_diagnostic(server_identity, token),
                "processStatus": process_status, "error": error_data,
                "consumeResult": _sanitize_diagnostic(consume_result, token),
                "turnStatus": turn_status if turn_id and turn_status else "unknown",
                "turnReadback": _sanitize_diagnostic(self.turn_readback, token),
                "modelBinding": _sanitize_diagnostic(model_binding, token),
            }
            signature = json.dumps({key: value for key, value in state.items()
                                    if key != "capturedAt"}, sort_keys=True, ensure_ascii=False)
            if not force and signature == self.last_signature:
                return None
            self.root.mkdir(parents=True, exist_ok=True)
            self.sequence += 1
            artifact_root = self.root / f"artifacts-{self.sequence:04d}"
            state["jobArtifacts"] = self._preserve_files(
                job_artifact_dir, token, ("receipt.json", "resource-receipt.json",
                "stdout.log", "stderr.log", "supervisor.log"), artifact_root)
            state["appServerStderr"] = self._preserve_app_server_stderr(
                stderr_path, token, artifact_root)
            state["diagnosticErrors"] = _sanitize_diagnostic(self.errors, token)
            safe_phase = re.sub(r"[^A-Za-z0-9_.-]+", "-", phase).strip("-") or "snapshot"
            target = self.root / f"snapshot-{self.sequence:04d}-{safe_phase}.json"
            target.write_text(json.dumps(state, ensure_ascii=False, indent=2) + "\n",
                              encoding="utf-8")
            self.last_signature = signature
            return target
        except Exception as diagnostic_error:
            self.note_error(diagnostic_error, token)
            return None


def prepare_consumer(fixture):
    """Build the isolated consumer against the same store that seals the batch."""
    workspace = fixture.root
    state = fixture.store.path.resolve().relative_to(workspace.resolve())
    queue_tools = workspace / "tools/resource_queue"
    forest_tools = workspace / "tools/task_forest/scripts"
    queue_tools.mkdir(parents=True)
    forest_tools.mkdir(parents=True)
    runtime_names = (
        "claim_continuity.py", "codex_hooks.py", "codex_wake_adapter.py",
        "continuation_batch.py", "continuation_checkpoint.py", "failed_run_recovery.py", "install_workflow.py",
        "resource_queue.py", "task_forest_completion.py", "task_forest_workflow.py", "queue_policy.py",
        "windows_processes.py", "workflow_control.py",
    )
    for name in runtime_names:
        shutil.copy2(Path(queue.__file__).with_name(name), queue_tools / name)
    for source in (fixture.skill / "scripts").glob("*.py"):
        shutil.copy2(source, forest_tools / source.name)

    consumer = workspace / "tools/consume_batch.py"
    consumer.write_text(r'''import hashlib, json, os, subprocess, sys, time
from pathlib import Path

root = Path(__file__).resolve().parents[1]
queue_cli = root / "tools/resource_queue/resource_queue.py"
forest_cli = root / "tools/task_forest/scripts/task_forest.py"
state = root / __FIXTURE_QUEUE__
sys.path.insert(0, str(queue_cli.parent))
from continuation_batch import consuming_attempt
batch_id, client_id = sys.argv[1:]
task_id = "TF-0001"

def cli(*args):
    result = subprocess.run([sys.executable, "-X", "utf8", "-B", str(queue_cli),
        "--state", str(state), *args], cwd=root, capture_output=True, text=True,
        encoding="utf-8", timeout=25)
    if result.returncode:
        raise RuntimeError(result.stderr or result.stdout)
    return json.loads(result.stdout)

node_result = subprocess.run([sys.executable, "-X", "utf8", "-B", str(forest_cli),
    "show", task_id, "--workspace", str(root), "--json"], cwd=root, capture_output=True,
    text=True, encoding="utf-8", timeout=25)
if node_result.returncode:
    raise RuntimeError(node_result.stderr or node_result.stdout)
node = json.loads(node_result.stdout)
session_id = node["claim"]["session_id"]
epoch = node["claim_epoch"]
batch = None
for _ in range(8):
    batch = cli("batch", "read", batch_id)
    wake = batch.get("wake") or {}
    attempt = consuming_attempt(wake)
    if attempt and attempt["clientUserMessageId"] == client_id and wake["status"] == "turn_started":
        break
    time.sleep(0.5)
else:
    raise RuntimeError("App Server has not recorded the consuming turn")
turn_id = attempt["turnId"]
receipt_hashes = {}
for item in wake["receipts"]:
    path = Path(item["receipt"])
    actual = hashlib.sha256(path.read_bytes()).hexdigest()
    if actual != item["sha256"]:
        raise RuntimeError("receipt hash changed: " + item["id"])
    receipt_hashes[item["id"]] = actual
receipt_file = root / "consumer-receipts.json"
receipt_file.write_text(json.dumps(receipt_hashes, indent=2), encoding="utf-8")
consumed = cli("batch", "consume", batch_id, "--session-id", session_id,
    "--claim-epoch", str(epoch), "--wake-id", wake["id"], "--turn-id", turn_id,
    "--receipts", str(receipt_file))
result = {"driven_by": "agent", "actor": "codex/" + session_id,
    "sessionId": session_id, "claimEpoch": epoch, "batchId": batch_id,
    "attempt": attempt["number"], "clientUserMessageId": client_id, "submissionId": attempt["submissionId"],
    "wakeId": wake["id"], "turnId": turn_id, "receiptHashes": receipt_hashes,
    "consumedStatus": consumed["wake"]["status"]}
pending = root / ("consumer-" + client_id + ".tmp")
pending.write_text(json.dumps(result, indent=2), encoding="utf-8")
pending.replace(root / "agent-consumer-result.json")
print(json.dumps(result, ensure_ascii=False))
'''.replace("__FIXTURE_QUEUE__", repr(str(state))), encoding="utf-8")
    return consumer, forest_tools


class CodexR4LiveTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.workflow_module = importlib.import_module("test_workflow")
        cls.workflow_root = Path(tempfile.mkdtemp(prefix="tf1052-live-workflow-", dir=None))
        cls.skill = cls.workflow_root / "skill"
        (cls.skill / "scripts").mkdir(parents=True, exist_ok=True)
        source_skill = Path(os.environ.get("TASK_FOREST_TEST_SKILL", str(Path(__file__).resolve().parents[1] / "skills/task-forest")))
        for source in (source_skill / "scripts").glob("task_forest*.py"):
            shutil.copy2(source, cls.skill / "scripts" / source.name)
        import install_workflow
        install_workflow.install(cls.skill, cls.workflow_root / "install-backup")

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.workflow_root, ignore_errors=True)

    def test_managed_batch_is_consumed_by_a_real_headless_agent_turn(self):
        binary_value = os.environ.get("TF1052_LIVE_CODEX_BINARY")
        if not binary_value:
            self.skipTest("set TF1052_LIVE_CODEX_BINARY to run the real App Server acceptance")
        requested = live_model_binding()
        if not importlib.util.find_spec("websocket"):
            self.skipTest("websocket-client is required for the loopback App Server")

        fixture_class = getattr(self.workflow_module, "WorkflowTests")
        batch_id = "r4-live-" + uuid.uuid4().hex[:12]
        diagnostic_base = Path(os.environ.get(
            "TF1052_LIVE_DIAGNOSTIC_DIR",
            "artifacts/live/diagnostics",
        ))
        diagnostics = LiveDiagnostics(diagnostic_base / batch_id, batch_id)
        fixture = fixture_class("test_checkpoint_handoff_hook_and_codex_resume_guard")
        fixture.fixture_root = Path(tempfile.mkdtemp(prefix="tf1052-live-fixture-", dir=None))
        fixture.skill = self.skill
        fixture_ready = False
        batch_known = False
        process = None
        socket_client = None
        monitor = None
        stderr_file = None
        stderr_path = None
        token = None
        job_id = None
        thread_id = None
        server_identity = None
        model_binding = None
        turn_status = None
        test_error = None
        report_path = Path(os.environ.get(
            "TF1052_LIVE_REPORT",
            "artifacts/live/live-cycle.json",
        ))

        def read_failure_turns():
            import websocket
            connection = websocket.create_connection(
                endpoint, timeout=5, suppress_origin=True, redirect_limit=0,
                http_no_proxy=["127.0.0.1"],
                header={"Authorization": "Bearer " + token})
            try:
                rpc = LoopbackRpc(connection)
                rpc.request("initialize", {
                    "clientInfo": {"name": "tf1052-r4-failure-readback", "version": "1"},
                    "capabilities": {"experimentalApi": True, "explicitGatewayOauth": True}})
                connection.send(json.dumps({"method": "initialized"}))
                return list(full_turns(rpc, thread_id))
            finally:
                connection.close()

        def save_snapshot(phase, error=None, force=False,
                          observed_batch=_UNSET, observed_job=_UNSET):
            try:
                batch = observed_batch
                job = observed_job
                if fixture_ready and batch_known and batch is _UNSET:
                    try:
                        batch = continuation_batch.get(fixture.store, batch_id)
                    except Exception as diagnostic_error:
                        diagnostics.note_error(diagnostic_error, token)
                        batch = None
                if fixture_ready and job is _UNSET and job_id:
                    try:
                        job = fixture.store.job(job_id)
                    except Exception as diagnostic_error:
                        diagnostics.note_error(diagnostic_error, token)
                        job = None
                if batch is _UNSET:
                    batch = None
                if job is _UNSET:
                    job = None
                if (phase == "failure" and process is not None and process.poll() is None
                    and thread_id):
                    wake = (batch or {}).get("wake") or {}
                    turn_id = (wake.get("activeAttempt") or wake).get("turnId")
                    diagnostics.read_turn_once(turn_id, read_failure_turns, token)
                workspace = Path(fixture.root) if fixture_ready else None
                consume_result = None
                if workspace is not None:
                    result_path = workspace / "agent-consumer-result.json"
                    if result_path.is_file():
                        try:
                            consume_result = json.loads(result_path.read_text(encoding="utf-8"))
                        except (OSError, ValueError) as diagnostic_error:
                            diagnostics.note_error(diagnostic_error, token)
                try:
                    artifact_dir = (fixture.store.path / "runs" / job_id
                                    if fixture_ready and job_id else None)
                except Exception as diagnostic_error:
                    diagnostics.note_error(diagnostic_error, token)
                    artifact_dir = None
                return diagnostics.snapshot(
                    phase, batch=batch, job=job, thread_id=thread_id,
                    server_identity=server_identity, process=process, error=error,
                    consume_result=consume_result, turn_status=turn_status,
                    model_binding=model_binding, job_artifact_dir=artifact_dir,
                    stderr_path=stderr_path if force else None, token=token, force=force,
                )
            except Exception as diagnostic_error:
                diagnostics.note_error(diagnostic_error, token)
                return None

        try:
            fixture.setUp()
            fixture_ready = True
            env, execution, payload, checkpoint = fixture.batch_fixture()
            workspace = fixture.root
            save_snapshot("batch-initialized", force=True)
            _, forest_tools = prepare_consumer(fixture)
            instructions = (
                "You are the agent-driven consumer for one sealed local acceptance batch. "
                "On the continuation wake, do not read external skill documentation or run exploratory searches; "
                "immediately run "
                f"`python -X utf8 -B tools/consume_batch.py {batch_id} <client-id>` in the workspace. "
                "Replace <client-id> with this wake's Client message ID, without punctuation. "
                "The script verifies every receipt hash and acknowledges consumption using the "
                "current Task Forest session, epoch and recorded App Server turn. Do not edit "
                "application sources or start another batch. Report the resulting consumer JSON."
            )
            self.assertIn(batch_id, instructions)

            binary = Path(binary_value).resolve()
            version = subprocess.check_output([str(binary), "--version"], text=True, encoding="utf-8", timeout=10).strip()
            schema_dir = Path(tempfile.mkdtemp(prefix="tf1052-live-schema-", dir=None))
            generated = subprocess.run([str(binary), "app-server", "generate-json-schema", "--out",
                str(schema_dir), "--experimental"], capture_output=True, text=True, encoding="utf-8", timeout=60)
            self.assertEqual(generated.returncode, 0, generated.stderr)
            schema = schema_dir / "ClientRequest.json"
            self.assertTrue(schema.is_file())

            probe = socket.socket()
            probe.bind(("127.0.0.1", 0))
            port = probe.getsockname()[1]
            probe.close()
            endpoint = f"ws://127.0.0.1:{port}"
            token_file = workspace / "app-server.token"
            token = secrets.token_urlsafe(32)
            token_file.write_text(token, encoding="utf-8")
            stderr_path = workspace / "app-server.stderr.log"
            stderr_file = stderr_path.open("w", encoding="utf-8")
            command = [str(binary), "app-server", "--listen", endpoint,
                "--ws-auth", "capability-token", "--ws-token-file", str(token_file),
                "-c", "model_provider=" + json.dumps(requested["provider"]),
                "-c", "model=" + json.dumps(requested["model"]),
                "-c", "model_reasoning_effort=" + json.dumps(requested["reasoningEffort"])]
            process = subprocess.Popen(command, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                stderr=stderr_file, creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
            save_snapshot("app-server-started", force=True)
            deadline = time.monotonic() + 15
            while time.monotonic() < deadline:
                if process.poll() is not None:
                    self.fail("headless App Server exited during startup; see " + str(stderr_path))
                try:
                    with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                        break
                except OSError:
                    time.sleep(0.1)
            else:
                self.fail("headless App Server did not open its loopback listener")

            import websocket
            socket_client = websocket.create_connection(endpoint, timeout=10, suppress_origin=True,
                redirect_limit=0, http_no_proxy=["127.0.0.1"],
                header={"Authorization": "Bearer " + token})
            rpc = LoopbackRpc(socket_client)
            rpc.request("initialize", {"clientInfo": {"name": "tf1052-r4-live-test", "version": "1"},
                "capabilities": {"experimentalApi": True, "explicitGatewayOauth": True}})
            socket_client.send(json.dumps({"method": "initialized"}))
            started = rpc.request("thread/start", {"cwd": str(workspace),
                "modelProvider": requested["provider"],
                "model": requested["model"], "allowProviderModelFallback": False,
                "config": {"model_reasoning_effort": requested["reasoningEffort"]},
                "sandbox": "danger-full-access", "approvalPolicy": "never",
                "ephemeral": False, "developerInstructions": instructions})
            self.assertEqual(response_model_binding(started), requested, "thread/start binding")
            self.assertEqual(response_model_binding(started["thread"]), requested, "thread/start thread binding")
            thread_id = started["thread"].get("id")
            self.assertTrue(isinstance(thread_id, str) and thread_id.strip(), "missing thread/start id")
            thread = rpc.request("thread/read", {"threadId": thread_id, "includeTurns": False})["thread"]
            self.assertEqual(thread.get("id"), thread_id, "thread/read id")
            model_binding = response_model_binding(thread)
            self.assertEqual(model_binding, requested, "thread/read binding")
            socket_client.close()
            socket_client = None

            identity = queue.identity(process.pid)
            server_identity = f"ws/{identity['pid']}/{identity['createdAt']}"
            save_snapshot("thread-and-server-bound", force=True)
            operation = "tf1052-live-" + uuid.uuid4().hex[:12]
            handed_off = fixture.transfer(env, thread_id, operation)
            self.assertEqual(handed_off.returncode, 0, handed_off.stderr + handed_off.stdout)
            epoch = 2
            carried, = workflow.view(fixture.policy, thread_id, task="TF-0001")["checkpoints"]
            self.assertEqual(carried["epoch"], epoch, "checkpoint handoff epoch")
            copied = [path for path in workspace.rglob("*.py") if "tools" in path.parts]
            dirty = {str(path.relative_to(workspace)).replace("\\", "/"):
                     hashlib.sha256(path.read_bytes()).hexdigest() for path in copied}
            execution.update(mode="headless-managed", serverIdentity=server_identity,
                threadId=thread_id, sessionId=thread_id, epoch=epoch,
                binary=str(binary), binaryVersion=version, binarySha256=queue.digest(binary),
                schema=str(schema), schemaSha256=queue.digest(schema), modelBinding=model_binding)
            payload.update(batch=batch_id, execution=execution, clearPause=True,
                           expectedRevision=carried["revision"])
            payload["candidate"]["dirtyFiles"] = dirty
            checkpoint.write_text(json.dumps(payload), encoding="utf-8")
            saved = fixture.epoch_cli(env, "checkpoint", "--file", str(checkpoint), session=thread_id, epoch=epoch)
            self.assertEqual(saved.returncode, 0, saved.stderr + saved.stdout)

            policy = fixture.store.get("workflow")
            policy.update(forestScript=str(forest_tools / "task_forest.py"),
                resourceScript=str(forest_tools / "task_forest_resources.py"))
            fixture.store.put("workflow", policy)
            bound_files = [{"path": str(workspace / relative), "sha256": digest}
                           for relative, digest in dirty.items()]
            job_id = "r4-live-worker"
            spec = {"id": job_id, "owner": "codex/" + thread_id, "threadId": thread_id,
                "taskId": "TF-0001", "claimEpoch": epoch, "batchId": batch_id,
                "cwd": str(workspace), "argv": [sys.executable, "-X", "utf8", "-B", "-c",
                    "print('managed R4 batch payload complete')"], "bindings": bound_files,
                "resources": {"memoryMiB": 128, "commitMiB": 128, "diskMiB": 64, "heavy": False}}
            submitted = queue.enqueue(fixture.store, spec)
            save_snapshot("job-submitted", force=True)
            continuation_batch.seal(fixture.store, batch_id, "TF-0001", thread_id, epoch, [job_id], [])
            batch_known = True
            save_snapshot("batch-sealed", force=True)
            channel = {**identity, "serverIdentity": server_identity, "endpoint": endpoint,
                       "tokenFile": str(token_file)}
            continuation_batch.bind_delivery(fixture.store, batch_id, thread_id, epoch, channel)
            save_snapshot("delivery-bound", force=True)

            env = {**env, "RESOURCE_QUEUE_STATE": str(fixture.store.path),
                   "TF_RESOURCE_SAFETY_MIB": "512"}
            with mock.patch.dict(os.environ, env, clear=False):
                monitor_start = queue.start_monitor(fixture.store, dispatch=True, interval=1)
                self.assertTrue(monitor_start["started"], monitor_start)
                monitor = monitor_start["monitor"]
                save_snapshot("monitor-started", force=True)
                deadline = time.monotonic() + 360
                while time.monotonic() < deadline:
                    batch = continuation_batch.get(fixture.store, batch_id)
                    job = fixture.store.job(job_id)
                    save_snapshot("awaiting-consumption", observed_batch=batch,
                                  observed_job=job)
                    if ((batch.get("wake") or {}).get("status") == "consumed"
                        and (workspace / "agent-consumer-result.json").is_file()):
                        break
                    if job["status"] in queue.TERMINAL | {"attention"} and not batch.get("wake"):
                        time.sleep(0.25)
                    else:
                        time.sleep(0.25)
                else:
                    save_snapshot("batch-consumption-timeout",
                                  error="managed batch was not consumed before the live-test deadline",
                                  force=True)
                    self.fail("managed batch was not consumed before the live-test deadline")
                self.assertEqual(batch["wake"]["consumedBy"], thread_id)
                self.assertTrue(batch["wake"].get("turnId"))
                self.assertTrue(workflow.execution_fact(fixture.store.job(job_id))["managedExecutionVerified"])
                consumer_result = json.loads((workspace / "agent-consumer-result.json").read_text(encoding="utf-8"))
                self.assertEqual(consumer_result["driven_by"], "agent")
                self.assertEqual(consumer_result["actor"], "codex/" + thread_id)
                self.assertEqual(consumer_result["consumedStatus"], "consumed")
                attempt = verify_consumption(batch, consumer_result)
                for delivered in batch["wake"]["attempts"]:
                    self.assertEqual(delivered.get("modelBinding"), requested, "wake attempt binding")
                save_snapshot("batch-consumed", force=True)
                turn_deadline = time.monotonic() + 120
                while time.monotonic() < turn_deadline:
                    turn_socket = websocket.create_connection(endpoint, timeout=10, suppress_origin=True,
                        redirect_limit=0, http_no_proxy=["127.0.0.1"],
                        header={"Authorization": "Bearer " + token})
                    try:
                        turn_rpc = LoopbackRpc(turn_socket)
                        turn_rpc.request("initialize", {"clientInfo": {"name": "tf1052-r4-live-readback", "version": "1"},
                            "capabilities": {"experimentalApi": True, "explicitGatewayOauth": True}})
                        turn_socket.send(json.dumps({"method": "initialized"}))
                        matched = matching_turn(full_turns(turn_rpc, thread_id), attempt)
                    finally:
                        turn_socket.close()
                    if matched is None:
                        raise AssertionError("consuming App Server turn disappeared from its thread")
                    turn_status = matched["status"]
                    save_snapshot("turn-settlement", observed_batch=batch,
                                  observed_job=fixture.store.job(job_id))
                    if turn_status == "failed":
                        raise AssertionError("agent-driven consumer turn failed: " + str(matched.get("error")))
                    if turn_status == "completed":
                        break
                    time.sleep(1)
                self.assertEqual(turn_status, "completed", "consumer turn did not settle")
                fixture.stop_fixture_observer(monitor)
                monitor = None

            def snapshot_children(parent_pid):
                rows = []
                try:
                    parent = psutil.Process(parent_pid)
                    for child in parent.children(recursive=True):
                        try:
                            rows.append({"pid": child.pid, "name": child.name(),
                                         "createdAt": child.create_time()})
                        except (psutil.Error, OSError):
                            continue
                except (psutil.Error, OSError):
                    pass
                return rows

            children_before_unload = snapshot_children(process.pid)
            lifecycle_socket = websocket.create_connection(endpoint, timeout=10, suppress_origin=True,
                redirect_limit=0, http_no_proxy=["127.0.0.1"],
                header={"Authorization": "Bearer " + token})
            try:
                lifecycle_rpc = LoopbackRpc(lifecycle_socket)
                lifecycle_rpc.request("initialize", {"clientInfo": {"name": "tf1052-r4-lifecycle", "version": "1"},
                    "capabilities": {"experimentalApi": True, "explicitGatewayOauth": True}})
                lifecycle_socket.send(json.dumps({"method": "initialized"}))
                loaded_before_unload = list(history(lifecycle_rpc, "thread/loaded/list", limit=100))
                lifecycle_rpc.request("thread/resume", {"threadId": thread_id})
                unsubscribe_response = lifecycle_rpc.request("thread/unsubscribe", {"threadId": thread_id})
                loaded_after_unsubscribe = list(history(lifecycle_rpc, "thread/loaded/list", limit=100))
                archive_response = lifecycle_rpc.request("thread/archive", {"threadId": thread_id})
                unload_deadline = time.monotonic() + 10
                loaded_after_unload = loaded_after_unsubscribe
                while time.monotonic() < unload_deadline:
                    loaded_after_unload = list(history(lifecycle_rpc, "thread/loaded/list", limit=100))
                    if thread_id not in loaded_after_unload:
                        break
                    time.sleep(0.25)
            finally:
                lifecycle_socket.close()
            self.assertNotIn(thread_id, loaded_after_unload, "thread remained loaded after thread/archive")
            children_after_unload = snapshot_children(process.pid)

            observed_children = {}
            for entry in (*children_before_unload, *children_after_unload):
                observed_children[(entry["pid"], entry["createdAt"])] = entry

            app_server_pid = process.pid
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)
            app_server_exit_code = process.returncode

            reclaim_deadline = time.monotonic() + 10
            alive_children = []
            while time.monotonic() < reclaim_deadline:
                alive_children = []
                for (child_pid, child_created), entry in observed_children.items():
                    try:
                        proc = psutil.Process(child_pid)
                        if proc.is_running() and abs(proc.create_time() - child_created) < 1.0:
                            alive_children.append(entry)
                    except (psutil.Error, OSError):
                        continue
                if not alive_children:
                    break
                time.sleep(0.25)
            self.assertEqual(alive_children, [], "App Server child/MCP processes remained alive after shutdown")

            lifecycle = {
                "turnEnded": {
                    "turnStatus": turn_status,
                    "threadLoadedAfterTurn": thread_id in loaded_before_unload,
                    "loadedThreads": loaded_before_unload,
                    "childProcesses": children_before_unload,
                },
                "sessionUnload": {
                    "unsubscribeResponse": unsubscribe_response,
                    "loadedThreadsAfterUnsubscribe": loaded_after_unsubscribe,
                    "archiveResponse": archive_response,
                    "unloaded": thread_id not in loaded_after_unload,
                    "loadedThreadsAfterArchive": loaded_after_unload,
                    "childProcessesAfterUnload": children_after_unload,
                },
                "mcpAndChildProcessReclamation": {
                    "appServerPid": app_server_pid,
                    "appServerExitCode": app_server_exit_code,
                    "observedChildProcesses": list(observed_children.values()),
                    "aliveChildPidsAfterShutdown": alive_children,
                    "reclaimed": not alive_children,
                },
            }

            report = {"schemaVersion": 1, "driven_by": "agent", "actor": "tf1052-r4-live-test",
                "mode": "headless-managed", "desktopAttached": "not-tested",
                "modelTurnsStarted": len({item["turnId"] for item in batch["wake"]["attempts"]}),
                "binaryVersion": version,
                "binarySha256": queue.digest(binary), "schemaSha256": queue.digest(schema),
                "requestedModelBinding": requested, "modelBinding": model_binding,
                "allowProviderModelFallback": False, "threadId": thread_id, "serverIdentity": server_identity,
                "taskId": "TF-0001-fixture", "batchId": batch_id, "job": workflow.execution_fact(fixture.store.job(job_id)),
                "wake": batch["wake"], "consumer": consumer_result, "turnStatus": turn_status,
                "lifecycle": lifecycle,
                "resourceDb": fixture.store.get("workflow")["resourceDb"]}
            report_path.parent.mkdir(parents=True, exist_ok=True)
            report_path.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
            self.assertTrue(report_path.is_file())
            save_snapshot("report-written", force=True)
        except BaseException as error:
            test_error = error
            save_snapshot("failure", error=error, force=True)
            raise
        finally:
            if monitor is not None:
                try:
                    fixture.stop_fixture_observer(monitor)
                except (OSError, ValueError):
                    pass
            if socket_client is not None:
                socket_client.close()
            if process is not None:
                if process.poll() is None:
                    process.terminate()
                    try:
                        process.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait(timeout=5)
            if stderr_file is not None:
                try:
                    stderr_file.flush()
                except OSError as error:
                    diagnostics.note_error(error, token)
                stderr_file.close()
            save_snapshot("before-cleanup", error=test_error, force=True)
            if "schema_dir" in locals():
                shutil.rmtree(schema_dir, ignore_errors=True)
            if fixture_ready:
                fixture.tearDown()
            fixture_root = getattr(fixture, "fixture_root", None)
            if fixture_root is not None:
                shutil.rmtree(fixture_root, ignore_errors=True)
            work_root = getattr(fixture, "root", None)
            if work_root is not None:
                shutil.rmtree(work_root, ignore_errors=True)


if __name__ == "__main__":
    unittest.main(verbosity=2)

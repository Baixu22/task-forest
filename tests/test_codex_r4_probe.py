"""Focused tests for the read-only Codex platform probe."""

import json
import os
from pathlib import Path
import shutil
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest import mock

from codex_r4_probe import schema_methods
from test_codex_r4_live import LiveDiagnostics
import test_codex_r4_live as live


MODEL_ENV = {"TF1052_LIVE_MODEL_PROVIDER": "local-test-provider",
             "TF1052_LIVE_MODEL": "fixture/team/mock-model",
             "TF1052_LIVE_REASONING_EFFORT": "mock-effort"}


class CodexR4ProbeTests(unittest.TestCase):
    def test_schema_method_union_accepts_enum_and_const(self):
        with tempfile.TemporaryDirectory(prefix="tf1052-schema-", dir=None) as directory:
            schema = Path(directory) / "ClientRequest.json"
            schema.write_text(json.dumps({"oneOf": [
                {"properties": {"method": {"enum": ["initialize"]}}},
                {"properties": {"method": {"const": "thread/read"}}},
                {"properties": {"method": {"enum": ["turn/start", "thread/queue/add"]}}},
            ]}), encoding="utf-8")
            self.assertEqual(schema_methods(schema), [
                "initialize", "thread/queue/add", "thread/read", "turn/start",
            ])

    def test_live_failure_snapshot_is_redacted_and_survives_fixture_cleanup(self):
        token = "capability-token-secret"
        lease_token = "current-job-lease-secret"
        with tempfile.TemporaryDirectory(prefix="tf1052-diagnostic-", dir=None) as directory:
            root = Path(directory)
            fixture = root / "fixture"
            run_dir = fixture / "resource-queue/runs/worker-1"
            run_dir.mkdir(parents=True)
            (run_dir / "receipt.json").write_text(json.dumps({
                "jobId": "worker-1", "status": "failed", "leaseToken": lease_token,
            }), encoding="utf-8")
            (run_dir / "stdout.log").write_text(
                "worker output " + token + " argv --token " + lease_token, encoding="utf-8")
            app_server_stderr = fixture / "app-server.stderr.log"
            app_server_stderr.write_text(
                "Authorization: Bearer " + token + "\nfailed request token=" + token
                + '\n{"Authorization": "Bearer separate-header-secret"}'
                + "\nleaseToken=separate-lease-secret",
                encoding="utf-8")
            diagnostics = LiveDiagnostics(root / "diagnostics/r4-live-1", "r4-live-1")
            batch = {
                "id": "r4-live-1",
                "identity": {"threadId": "thread-1"},
                "deliveryChannel": {"tokenFile": "C:/scratch/app-server.token"},
                "wake": {
                    "status": "turn_started", "submissionId": "submission-1",
                    "activeAttempt": {"turnId": "turn-1", "submissionId": "submission-1"},
                    "recipient": {"threadId": "thread-1"},
                },
            }
            snapshot_path = diagnostics.snapshot(
                "failure-before-cleanup", batch=batch,
                job={"id": "worker-1", "leaseToken": lease_token,
                     "argv": ["worker", "--token", lease_token]},
                thread_id="thread-1", server_identity="ws/42/1.0",
                error=RuntimeError("Authorization: Bearer " + token),
                consume_result={"consumedStatus": "pending", "turnId": "turn-1"},
                turn_status="inProgress", job_artifact_dir=run_dir,
                stderr_path=app_server_stderr, token=token, force=True,
            )
            self.assertIsNotNone(snapshot_path)
            shutil.rmtree(fixture)

            snapshot = json.loads(snapshot_path.read_text(encoding="utf-8"))
            persisted = snapshot_path.read_text(encoding="utf-8")
            for artifact in snapshot["jobArtifacts"].values():
                persisted += Path(artifact["path"]).read_text(encoding="utf-8")
            stderr_artifact = snapshot["appServerStderr"]
            persisted += Path(stderr_artifact["path"]).read_text(encoding="utf-8")
            self.assertTrue(snapshot_path.is_file())
            self.assertEqual(snapshot["phase"], "failure-before-cleanup")
            self.assertEqual(snapshot["submissionId"], "submission-1")
            self.assertEqual(snapshot["turnId"], "turn-1")
            self.assertEqual(snapshot["threadId"], "thread-1")
            self.assertEqual(snapshot["turnStatus"], "inProgress")
            self.assertEqual(snapshot["consumeResult"]["consumedStatus"], "pending")
            self.assertNotIn(token, persisted)
            self.assertNotIn(lease_token, persisted)
            self.assertNotIn("separate-header-secret", persisted)
            self.assertNotIn("separate-lease-secret", persisted)
            self.assertNotIn("Authorization: Bearer " + token, persisted)
            self.assertIn("[REDACTED]", persisted)

    def test_snapshot_changes_keep_prior_artifact_hashes_readable(self):
        with tempfile.TemporaryDirectory(prefix="tf1052-diagnostic-transition-", dir=None) as directory:
            root = Path(directory)
            run_dir = root / "job"
            run_dir.mkdir()
            stdout = run_dir / "stdout.log"
            stdout.write_text("running", encoding="utf-8")
            diagnostics = LiveDiagnostics(root / "diagnostics", "r4-transitions")
            first_path = diagnostics.snapshot(
                "poll", job={"status": "running"}, job_artifact_dir=run_dir)
            unchanged = diagnostics.snapshot(
                "poll", job={"status": "running"}, job_artifact_dir=run_dir)
            self.assertIsNone(unchanged)
            stdout.write_text("complete", encoding="utf-8")
            second_path = diagnostics.snapshot(
                "poll", job={"status": "completed"}, job_artifact_dir=run_dir)
            first = json.loads(first_path.read_text(encoding="utf-8"))
            second = json.loads(second_path.read_text(encoding="utf-8"))
            first_stdout = Path(first["jobArtifacts"]["stdout.log"]["path"])
            second_stdout = Path(second["jobArtifacts"]["stdout.log"]["path"])
            self.assertEqual(first_stdout.read_text(encoding="utf-8"), "running")
            self.assertEqual(second_stdout.read_text(encoding="utf-8"), "complete")
            self.assertNotEqual(first_stdout, second_stdout)

    def test_retry_snapshot_and_consumption_use_the_current_attempt(self):
        first = {"number": 1, "status": "failed", "turnId": "t1", "submissionId": "s1",
                 "clientUserMessageId": "c1"}
        second = {"number": 2, "status": "delivered", "submissionId": "s2", "clientUserMessageId": "c2"}
        wake = {"id": "w", "status": "delivered", "submissionId": "s1", "turnId": "t1",
                "lastSubmissionId": "s2", "attempts": [first, second], "activeAttempt": second,
                "recipient": {"sessionId": "agent", "epoch": 2}, "receipts": [{"id": "j", "sha256": "abc"}]}
        batch = {"id": "b", "wake": wake}
        with tempfile.TemporaryDirectory(dir=None) as directory:
            diagnostics = LiveDiagnostics(directory, "b")
            path = diagnostics.snapshot("waiting", batch=batch)
            snapshot = json.loads(path.read_text(encoding="utf-8"))
            self.assertEqual((snapshot["submissionId"], snapshot["turnId"]), ("s2", None))
            self.assertIsNone(live.continuation_batch.consuming_attempt(wake))
            second.update(status="turn_started", turnId="t2")
            wake.update(status="consumed", turnId="t2", consumedAttempt=2, consumedSubmissionId="s2")
            result = {"batchId": "b", "wakeId": "w", "attempt": 2, "turnId": "t2", "submissionId": "s2",
                      "sessionId": "agent", "claimEpoch": 2, "consumedStatus": "consumed",
                      "clientUserMessageId": "c2", "receiptHashes": {"j": "abc"}}
            self.assertEqual(live.verify_consumption(batch, result), second)
            for key, old in (("attempt", 1), ("turnId", "t1"), ("submissionId", "s1"),
                             ("clientUserMessageId", "c1"), ("receiptHashes", {})):
                with self.subTest(key=key), self.assertRaisesRegex(ValueError, "consumer result"):
                    live.verify_consumption(batch, {**result, key: old})

    def test_live_snapshot_marks_missing_state_unknown(self):
        with tempfile.TemporaryDirectory(prefix="tf1052-diagnostic-missing-", dir=None) as directory:
            diagnostics = LiveDiagnostics(Path(directory) / "diagnostics", "r4-live-missing")
            snapshot_path = diagnostics.snapshot("before-cleanup", force=True)
            snapshot = json.loads(snapshot_path.read_text(encoding="utf-8"))
            self.assertIsNone(snapshot["batch"])
            self.assertIsNone(snapshot["job"])
            self.assertIsNone(snapshot["wake"])
            self.assertIsNone(snapshot["submissionId"])
            self.assertIsNone(snapshot["turnId"])
            self.assertIsNone(snapshot["threadId"])
            self.assertIsNone(snapshot["serverIdentity"])
            self.assertEqual(snapshot["processStatus"]["status"], "unknown")
            self.assertEqual(snapshot["turnStatus"], "unknown")
            self.assertIsNone(snapshot["consumeResult"])
            self.assertIsNone(snapshot["turnReadback"])
            self.assertNotIn("modelTurnsStarted", snapshot)

    def test_failure_turn_readback_is_optional_and_attempted_at_most_once(self):
        with tempfile.TemporaryDirectory(prefix="tf1052-turn-readback-", dir=None) as directory:
            diagnostics = LiveDiagnostics(Path(directory) / "diagnostics", "r4-readback")
            read_turns = mock.Mock(return_value=[{"id": "turn-1", "status": "inProgress"}])
            diagnostics.read_turn_once(None, read_turns)
            read_turns.assert_not_called()
            diagnostics.read_turn_once("turn-1", read_turns)
            diagnostics.read_turn_once("turn-1", read_turns)
            read_turns.assert_called_once()
            state = json.loads(diagnostics.snapshot("failure", force=True).read_text(encoding="utf-8"))
            self.assertEqual(state["turnReadback"]["status"], "inProgress")

            failed = LiveDiagnostics(Path(directory) / "failed", "r4-readback-failed")
            unavailable = mock.Mock(side_effect=TimeoutError("read-only timeout"))
            failed.read_turn_once("turn-1", unavailable)
            failed.read_turn_once("turn-1", unavailable)
            unavailable.assert_called_once()
            self.assertEqual(failed.turn_readback["status"], "unknown")
            self.assertEqual(failed.turn_readback["error"], "read-only timeout")

    def test_diagnostic_write_error_does_not_mask_live_failure(self):
        with tempfile.TemporaryDirectory(prefix="tf1052-diagnostic-error-", dir=None) as directory:
            diagnostics = LiveDiagnostics(Path(directory) / "diagnostics", "r4-live-error")
            original = RuntimeError("batch consumption timed out")
            with mock.patch.object(Path, "write_text", side_effect=OSError("diagnostic disk unavailable")):
                with self.assertRaises(RuntimeError) as raised:
                    try:
                        raise original
                    except RuntimeError as error:
                        self.assertIsNone(diagnostics.snapshot("failure", error=error, force=True))
                        raise
            self.assertIs(raised.exception, original)
            self.assertEqual(str(raised.exception), "batch consumption timed out")
            self.assertEqual(diagnostics.errors, ["diagnostic disk unavailable"])

    def test_live_startup_failure_persists_before_its_fixture_is_removed(self):
        with tempfile.TemporaryDirectory(prefix="tf1052-live-offline-", dir=None) as directory:
            root = Path(directory)
            (root / "offline-codex.exe").write_bytes(b"offline fixture")
            fixture_root = root / "fixture"
            skill = root / "skill"
            (skill / "scripts").mkdir(parents=True)
            fixture = SimpleNamespace(
                root=fixture_root,
                store=SimpleNamespace(path=fixture_root / "queue"),
                setUp=lambda: fixture_root.mkdir(),
                tearDown=mock.Mock(),
                batch_fixture=lambda: ({}, {}, {"candidate": {}}, fixture_root / "checkpoint.json"),
            )
            case = live.CodexR4LiveTests("test_managed_batch_is_consumed_by_a_real_headless_agent_turn")
            case.workflow_module = SimpleNamespace(WorkflowTests=lambda method: fixture)
            case.skill = skill
            token = "offline-test-token"

            def generated_schema(argv, **kwargs):
                schema_dir = Path(argv[argv.index("--out") + 1])
                (schema_dir / "ClientRequest.json").write_text("{}", encoding="utf-8")
                return SimpleNamespace(returncode=0, stderr="")

            def failed_process(argv, **kwargs):
                kwargs["stderr"].write("startup failed Authorization: Bearer " + token)
                return SimpleNamespace(pid=42, poll=lambda: 1, returncode=1)

            environment = {**MODEL_ENV, "TF1052_LIVE_CODEX_BINARY": str(root / "offline-codex.exe"),
                           "TF1052_LIVE_DIAGNOSTIC_DIR": str(root / "diagnostics")}
            port_probe = SimpleNamespace(
                bind=mock.Mock(), getsockname=mock.Mock(return_value=("127.0.0.1", 41000)),
                close=mock.Mock(),
            )
            with mock.patch.dict(os.environ, environment), \
                    mock.patch.object(live.importlib.util, "find_spec", return_value=object()), \
                    mock.patch.object(live.subprocess, "check_output", return_value="offline"), \
                    mock.patch.object(live.subprocess, "run", side_effect=generated_schema), \
                    mock.patch.object(live.subprocess, "Popen", side_effect=failed_process) as launch, \
                    mock.patch.object(live.socket, "socket", return_value=port_probe), \
                    mock.patch.object(live.secrets, "token_urlsafe", return_value=token):
                with self.assertRaisesRegex(AssertionError, "headless App Server exited during startup"):
                    case.test_managed_batch_is_consumed_by_a_real_headless_agent_turn()
            self.assertEqual(launch.call_count, 1)
            port_probe.bind.assert_called_once()
            port_probe.close.assert_called_once()
            fixture.tearDown.assert_called_once()
            self.assertFalse(fixture_root.exists())
            snapshots = list((root / "diagnostics").glob("*/snapshot-*-before-cleanup.json"))
            self.assertEqual(len(snapshots), 1)
            state = json.loads(snapshots[0].read_text(encoding="utf-8"))
            self.assertEqual(state["error"]["type"], "AssertionError")
            self.assertEqual(state["processStatus"]["status"], "exited")
            self.assertIsNone(state["job"])
            self.assertIsNone(state["wake"])
            self.assertIsNone(state["turnId"])
            stderr = Path(state["appServerStderr"]["path"]).read_text(encoding="utf-8")
            self.assertIn("startup failed", stderr)
            self.assertNotIn(token, stderr)

    def test_live_requires_explicit_configuration_before_launch(self):
        case = live.CodexR4LiveTests("test_managed_batch_is_consumed_by_a_real_headless_agent_turn")
        for key in MODEL_ENV:
            invalid = [None, "", " ", MODEL_ENV[key] + " "]
            if key == "TF1052_LIVE_MODEL":
                invalid += ["unqualified", "/missing-route", "missing-model/", "empty//segment"]
            for value in invalid:
                env = {**MODEL_ENV, "TF1052_LIVE_CODEX_BINARY": "offline-codex.exe"}
                if value is None:
                    del env[key]
                else:
                    env[key] = value
                with self.subTest(key=key, value=value), mock.patch.dict(os.environ, env, clear=True), \
                        mock.patch.object(live.subprocess, "Popen") as launch:
                    with self.assertRaisesRegex(ValueError, key):
                        case.test_managed_batch_is_consumed_by_a_real_headless_agent_turn()
                    launch.assert_not_called()

    def test_live_model_binding_matches_launch_and_rejects_each_readback_drift(self):
        expected = {"provider": MODEL_ENV["TF1052_LIVE_MODEL_PROVIDER"],
                    "model": MODEL_ENV["TF1052_LIVE_MODEL"],
                    "reasoningEffort": MODEL_ENV["TF1052_LIVE_REASONING_EFFORT"]}
        fields = ("modelProvider", "model", "reasoningEffort")
        checks = [(None, None, None), ("startThread", "id", None),
                  ("read", "id", None), ("read", "id", "other-thread")]
        checks.extend((stage, key, value) for stage in ("start", "startThread", "read")
                      for key in fields for value in (None, "drift"))
        for stage, field, changed in checks:
            with self.subTest(stage=stage, field=field, value=changed), tempfile.TemporaryDirectory(
                    prefix="tf1052-model-offline-", dir=None) as directory:
                root = Path(directory)
                fixture_root = root / "fixture"
                skill = root / "skill"
                (skill / "scripts").mkdir(parents=True)
                (root / "offline-codex.exe").write_bytes(b"offline fixture")
                saved = {}

                def capture_checkpoint(env, command, flag, path, **kwargs):
                    saved.update(json.loads(Path(path).read_text(encoding="utf-8")))
                    raise RuntimeError("offline checkpoint captured")

                fixture = SimpleNamespace(
                    root=fixture_root, setUp=lambda: fixture_root.mkdir(), tearDown=mock.Mock(),
                    store=SimpleNamespace(path=fixture_root / "queue"),
                    batch_fixture=lambda: ({}, {}, {"candidate": {}}, fixture_root / "checkpoint.json"),
                    transfer=mock.Mock(return_value=SimpleNamespace(returncode=0, stderr="", stdout="")),
                    policy={}, epoch_cli=mock.Mock(side_effect=capture_checkpoint),
                )
                case = live.CodexR4LiveTests("test_managed_batch_is_consumed_by_a_real_headless_agent_turn")
                case.workflow_module = SimpleNamespace(WorkflowTests=lambda method: fixture)
                case.skill = skill
                binding = {"modelProvider": expected["provider"], "model": expected["model"],
                           "reasoningEffort": expected["reasoningEffort"]}
                thread = {"id": "offline-thread", **binding}
                started = {**binding, "thread": thread.copy()}
                read = {"thread": thread.copy()}
                if field:
                    target = {"start": started, "startThread": started["thread"], "read": read["thread"]}[stage]
                    if changed is None:
                        del target[field]
                    else:
                        target[field] = changed
                rpc = mock.Mock()
                replies = {"initialize": {}, "thread/start": started, "thread/read": read}
                rpc.request.side_effect = lambda method, params: replies[method]
                connection = mock.Mock()
                websocket = SimpleNamespace(create_connection=mock.Mock(return_value=connection))
                process = mock.Mock(pid=42, returncode=0)
                process.poll.return_value = None
                process.terminate.side_effect = lambda: setattr(process.poll, "return_value", 0)
                port_probe = mock.Mock()
                port_probe.getsockname.return_value = ("127.0.0.1", 41000)

                def generated_schema(argv, **kwargs):
                    (Path(argv[argv.index("--out") + 1]) / "ClientRequest.json").write_text(
                        "{}", encoding="utf-8")
                    return SimpleNamespace(returncode=0, stderr="")

                with mock.patch.dict(os.environ, {**MODEL_ENV,
                        "TF1052_LIVE_CODEX_BINARY": str(root / "offline-codex.exe"),
                        "TF1052_LIVE_DIAGNOSTIC_DIR": str(root / "diagnostics")}), \
                        mock.patch.dict(sys.modules, {"websocket": websocket}), \
                        mock.patch.object(live.importlib.util, "find_spec", return_value=object()), \
                        mock.patch.object(live.subprocess, "check_output", return_value="offline"), \
                        mock.patch.object(live.subprocess, "run", side_effect=generated_schema), \
                        mock.patch.object(live.subprocess, "Popen", return_value=process) as launch, \
                        mock.patch.object(live.socket, "socket", return_value=port_probe), \
                        mock.patch.object(live.socket, "create_connection", return_value=mock.MagicMock()), \
                        mock.patch.object(live, "LoopbackRpc", return_value=rpc), \
                        mock.patch.object(live.workflow, "view", return_value={
                            "checkpoints": [{"epoch": 2, "revision": 7}]}) as view, \
                        mock.patch.object(live.queue, "identity", return_value={"pid": 42, "createdAt": 1.0}):
                    if field:
                        method = "thread/read" if stage == "read" else "thread/start"
                        with self.assertRaisesRegex(AssertionError, method):
                            case.test_managed_batch_is_consumed_by_a_real_headless_agent_turn()
                        fixture.transfer.assert_not_called()
                        view.assert_not_called()
                        fixture.epoch_cli.assert_not_called()
                    else:
                        with self.assertRaisesRegex(RuntimeError, "offline checkpoint captured"):
                            case.test_managed_batch_is_consumed_by_a_real_headless_agent_turn()
                        fixture.transfer.assert_called_once()
                        view.assert_called_once_with(fixture.policy, "offline-thread", task="TF-0001")
                        fixture.epoch_cli.assert_called_once_with({}, "checkpoint", "--file",
                            str(fixture_root / "checkpoint.json"), session="offline-thread", epoch=2)
                        self.assertEqual(saved["expectedRevision"], 7)
                        self.assertEqual(saved["execution"]["modelBinding"], expected)
                argv = launch.call_args.args[0]
                overrides = {argv[i + 1].split("=", 1)[0]: json.loads(argv[i + 1].split("=", 1)[1])
                             for i, arg in enumerate(argv) if arg == "-c"}
                self.assertEqual(overrides, {"model_provider": expected["provider"],
                    "model": expected["model"], "model_reasoning_effort": expected["reasoningEffort"]})
                start = next(call.args[1] for call in rpc.request.call_args_list if call.args[0] == "thread/start")
                self.assertEqual(start["modelProvider"], expected["provider"])
                self.assertEqual(start["model"], expected["model"])
                self.assertEqual(start["config"], {"model_reasoning_effort": expected["reasoningEffort"]})
                self.assertIs(start["allowProviderModelFallback"], False)
                methods = ["initialize", "thread/start"]
                if stage in (None, "read"):
                    methods.append("thread/read")
                    self.assertEqual(rpc.request.call_args.args[1],
                                     {"threadId": "offline-thread", "includeTurns": False})
                self.assertEqual([call.args[0] for call in rpc.request.call_args_list], methods)
                launch.assert_called_once()
                process.terminate.assert_called_once()
                connection.close.assert_called_once()
                fixture.tearDown.assert_called_once()
                self.assertFalse(fixture_root.exists())


if __name__ == "__main__":
    unittest.main(verbosity=2)

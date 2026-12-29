"""Deliver through an existing owning App Server connection."""

from contextlib import closing
import hashlib
import json
from pathlib import Path
from socket import create_connection as connect_tcp
import time
from urllib.parse import urlsplit

import psutil

from continuation_checkpoint import verify_execution


def valid_id(value):
    return isinstance(value, str) and bool(value.strip())


class RpcError(ValueError):
    def __init__(self, method, error):
        self.method = method
        self.code = error.get("code") if isinstance(error, dict) else None
        self.detail = str(error.get("message") or "") if isinstance(error, dict) else str(error)
        super().__init__(f"App Server rejected {method}")


def _is_unmaterialized_thread(error):
    return isinstance(error, RpcError) and error.code == -32600 and "not materialized yet" in error.detail.lower()


def valid_submission(item):
    return (isinstance(item, dict) and valid_id(item.get("id"))
            and valid_id(item.get("clientUserMessageId")) and isinstance(item.get("input"), list))


def matches_prompt(content, digest):
    if not isinstance(content, list) or len(content) != 1 or not isinstance(content[0], dict):
        return False
    part = content[0]
    return (part.get("type") == "text" and isinstance(part.get("text"), str)
            and hashlib.sha256(part["text"].encode()).hexdigest() == digest)


def matched_turns(turns, attempts, observe=None):
    """Report evidence as it arrives. Only a complete scan can prove uniqueness."""
    clients = {attempt["clientUserMessageId"]: attempt for attempt in attempts}
    owners = {attempt["turnId"]: attempt for attempt in attempts if attempt.get("turnId")}
    if len(clients) != len(attempts) or len(owners) != sum(bool(a.get("turnId")) for a in attempts):
        raise ValueError("ambiguous Codex attempt identity")
    seen = set()
    matches = {}
    for turn in turns:
        turn_id = turn.get("id")
        items = turn.get("items")
        if not valid_id(turn_id) or not isinstance(items, list):
            raise ValueError("incomplete Codex turn history")
        # A bound turn can veto replay even if the server omits its client ID.
        # Consumption still requires the full identity checks below.
        owner = owners.get(turn_id)
        if owner is not None and observe is not None:
            observe(owner, turn)
        users = [item for item in items if isinstance(item, dict) and item.get("type") == "userMessage"]
        related = [item for item in users if valid_id(item.get("clientId")) and item["clientId"] in clients]
        for user in related:
            attempt = clients[user["clientId"]]
            if ((attempt.get("turnId") and turn_id != attempt["turnId"])
                or not matches_prompt(user.get("content"), attempt["promptSha256"])):
                raise ValueError("ambiguous or changed Codex turn identity")
            if observe is not None and attempt is not owner:
                observe(attempt, turn)
        if turn.get("itemsView") != "full" or any(not isinstance(item, dict) for item in items):
            raise ValueError("incomplete Codex turn history")
        if related:
            client = related[0]["clientId"]
            if (len(users) != 1 or client in matches or turn_id in seen
                or owners.get(turn_id, clients[client]) is not clients[client]):
                raise ValueError("ambiguous or changed Codex turn identity")
            owners[turn_id] = clients[client]
            matches[client] = turn
        elif turn_id in owners:
            raise ValueError("ambiguous or changed Codex turn identity")
        seen.add(turn_id)
    return matches


def matching_turn(turns, attempt):
    return matched_turns(turns, [attempt]).get(attempt["clientUserMessageId"])


def history(rpc, method, thread=None, *, on_page=None, **options):
    """Stream all pages. A repeated cursor cannot prove a unique match."""
    params = dict(options)
    if thread is not None:
        params["threadId"] = thread
    seen = set()
    while True:
        page = rpc.request(method, dict(params))
        if on_page is not None:
            on_page()
        if not isinstance(page, dict) or not isinstance(page.get("data"), list):
            raise ValueError("incomplete Codex reconciliation history")
        for item in page["data"]:
            if method == "thread/loaded/list":
                if not valid_id(item):
                    raise ValueError("invalid Codex loaded thread identity")
            elif method == "thread/queue/list":
                if not valid_submission(item):
                    raise ValueError("invalid Codex queue entry")
            elif (not isinstance(item, dict) or not valid_id(item.get("id"))
                  or item.get("status") not in ("inProgress", "completed", "failed", "interrupted")
                  or not isinstance(item.get("items"), list)):
                raise ValueError("invalid Codex turn record")
            yield item
        cursor = page.get("nextCursor")
        if cursor is None:
            return
        if not isinstance(cursor, str) or not cursor or cursor in seen:
            raise ValueError("invalid Codex reconciliation cursor")
        seen.add(cursor)
        params["cursor"] = cursor


def full_turns(rpc, thread, *, on_page=None):
    return history(rpc, "thread/turns/list", thread, on_page=on_page, limit=25, itemsView="full")


class CodexWakeAdapter:
    def __init__(self, rpc, binding_facts, methods):
        self.rpc = rpc
        self.binding_facts = binding_facts
        self.methods = methods

    def connection_facts(self):
        loaded = history(self.rpc, "thread/loaded/list", limit=100)
        result = {**self.binding_facts, "ownedLoadedThreads": list(loaded)}
        if self.binding_facts.get("modelBinding") is not None:
            if "thread/read" not in self.methods:
                raise ValueError("owning Codex server cannot verify the bound thread model")
            response = self.rpc.request("thread/read", {
                "threadId": self.binding_facts["threadId"], "includeTurns": False,
            })
            thread = response.get("thread") if isinstance(response, dict) else None
            if not isinstance(thread, dict) or thread.get("id") != self.binding_facts["threadId"]:
                raise ValueError("Codex model readback identifies another thread")
            result["modelBinding"] = {
                "provider": thread.get("modelProvider"),
                "model": thread.get("model"),
                "reasoningEffort": thread.get("reasoningEffort"),
            }
        return result

    def ready(self, thread):
        if not {"thread/queue/add", "thread/queue/list"} <= self.methods:
            raise ValueError("owning Codex server requires native queue delivery and reconciliation")
        pages = 0

        def mark_page():
            nonlocal pages
            pages += 1

        try:
            turns = history(self.rpc, "thread/turns/list", thread, on_page=mark_page, limit=25)
            return not any(turn["status"] == "inProgress" for turn in turns)
        except RpcError as error:
            if pages > 0 or not _is_unmaterialized_thread(error):
                raise
            response = self.rpc.request("thread/read", {"threadId": thread, "includeTurns": False})
            info = response.get("thread") if isinstance(response, dict) else None
            if not isinstance(info, dict) or info.get("id") != thread:
                raise ValueError("Codex readiness readback identifies another thread") from None
            status = info.get("status") if isinstance(info.get("status"), dict) else {}
            return status.get("type") == "idle"

    def deliver(self, thread, wake, message, client_user_message_id=None):
        """Send once after the caller commits its intent. Any failure here is ambiguous."""
        client_id = client_user_message_id or wake
        payload = {"threadId": thread, "clientUserMessageId": client_id, "input": [{"type": "text", "text": message}]}
        response = self.rpc.request("thread/queue/add", payload)
        item = response.get("queuedSubmission") if isinstance(response, dict) else None
        if (not valid_submission(item) or item["clientUserMessageId"] != client_id
            or not matches_prompt(item.get("input"), hashlib.sha256(message.encode()).hexdigest())):
            raise ValueError("native queued submission does not match wake")
        return {"threadId": thread, "wakeId": wake, "submissionId": item["id"], "clientUserMessageId": client_id}

    def reconcile(self, thread, wake, submission, *, observe=None):
        active = wake["activeAttempt"]
        previous = wake["attempts"][:-1]
        client_id = active["clientUserMessageId"]
        result = {"threadId": thread, "wakeId": wake["id"], "clientUserMessageId": client_id}
        if submission != active.get("submissionId"):
            raise ValueError("Codex submission identity changed")
        if "thread/queue/list" not in self.methods:
            raise ValueError("native queue reconciliation unavailable")
        queued = None
        clients = {}
        previous_clients = {a["clientUserMessageId"] for a in previous}
        previous_submissions = {a["submissionId"] for a in previous}
        for item in history(self.rpc, "thread/queue/list", thread, limit=100):
            # A lost add response leaves the submission ID unknown until any page.
            owner = clients.setdefault(item["id"], item["clientUserMessageId"])
            if owner != item["clientUserMessageId"]:
                raise ValueError("ambiguous Codex submission across clients")
            if owner in previous_clients or item["id"] in previous_submissions:
                raise ValueError("earlier Codex submission still queued or reused")
            if item.get("clientUserMessageId") != client_id:
                if submission and item.get("id") == submission:
                    raise ValueError("Codex submission identity changed")
                continue
            if (queued or (submission and item["id"] != submission)
                or not matches_prompt(item.get("input"), active["promptSha256"])):
                raise ValueError("ambiguous or changed Codex queue submission")
            queued = item["id"]
        submission = submission or queued
        # Check idleness from the same complete history used to confirm a retry.
        def checked_turns():
            pages = 0

            def mark_page():
                nonlocal pages
                pages += 1

            try:
                for entry in full_turns(self.rpc, thread, on_page=mark_page):
                    if entry["status"] == "inProgress":
                        result["threadBusy"] = True
                    yield entry
            except RpcError as error:
                if pages > 0 or not (_is_unmaterialized_thread(error) and not previous and not active.get("turnId")):
                    raise

        result["threadBusy"] = False
        matches = matched_turns(checked_turns(), [*previous, active], observe)
        if any(a["clientUserMessageId"] not in matches for a in previous):
            raise ValueError("earlier Codex turn missing from history")
        turn = matches.get(client_id)
        if turn:
            return {**result, "turnId": turn["id"], "submissionId": submission, "turn": turn,
                    "queued": queued is not None, "previousTurns": [matches[a["clientUserMessageId"]] for a in previous]}
        if active.get("turnId"):
            raise ValueError("recorded Codex turn missing from history")
        return {**result, "submissionId": submission} if submission else None


class LoopbackRpc:
    """One authenticated App Server connection for a monitor delivery cycle."""

    def __init__(self, socket):
        self.socket = socket
        self.sequence = 0

    def request(self, method, params):
        self.sequence += 1
        self.socket.send(json.dumps({"method": method, "params": params, "id": self.sequence}))
        deadline = time.monotonic() + 5
        while (remaining := deadline - time.monotonic()) > 0:
            self.socket.settimeout(remaining)
            message = json.loads(self.socket.recv())
            if not isinstance(message, dict):
                raise ValueError("invalid App Server response")
            if "method" in message or message.get("id") != self.sequence:
                continue
            if "error" in message:
                raise RpcError(method, message["error"])
            return message["result"]
        raise TimeoutError(f"App Server timed out on {method}")


def deliver_on_loopback(store, batch_id, execution, channel):
    """Connect only to the recorded App Server process and its loopback listener."""
    from continuation_batch import run_delivery

    verify_execution(execution, channel["sessionId"], channel["epoch"], verify_artifacts=False)
    endpoint = urlsplit(channel["endpoint"])
    if (execution["mode"] != "headless-managed" or endpoint.scheme != "ws"
        or endpoint.hostname not in {"127.0.0.1", "::1"} or not endpoint.port
        or endpoint.path not in {"", "/"} or endpoint.username or endpoint.password
        or endpoint.query or endpoint.fragment):
        raise ValueError("owning App Server requires an explicit loopback WebSocket")
    process = psutil.Process(channel["pid"])
    connections = getattr(process, "net_connections", None) or process.connections
    if (channel["serverIdentity"] != execution["serverIdentity"]
        or abs(process.create_time() - channel["createdAt"]) >= .001
        or Path(process.exe()).resolve() != Path(execution["binary"]).resolve()
        or not any(c.status == psutil.CONN_LISTEN and c.laddr
                   and (c.laddr.ip, c.laddr.port) == (endpoint.hostname, endpoint.port)
                   for c in connections(kind="tcp"))):
        raise ValueError("App Server process or listener identity changed")
    token_file = Path(channel["tokenFile"])
    if not token_file.is_absolute():
        raise ValueError("App Server token file must be absolute")
    token = token_file.read_text(encoding="utf-8").strip()
    if not token or any(char.isspace() for char in token):
        raise ValueError("invalid App Server capability token")
    try:
        from websocket import WebSocketException, create_connection
    except ImportError:
        raise ValueError("owning App Server WebSocket requires websocket-client") from None
    try:
        # A preconnected socket ignores proxy environment variables. Verify ownership
        # before the WebSocket handshake can disclose the capability token.
        with closing(connect_tcp((endpoint.hostname, endpoint.port), timeout=5)) as transport:
            local = transport.getsockname()[:2]
            if (abs(process.create_time() - channel["createdAt"]) >= .001
                or not any(c.status == psutil.CONN_ESTABLISHED and c.laddr and c.raddr
                           and (c.laddr.ip, c.laddr.port) == (endpoint.hostname, endpoint.port)
                           and (c.raddr.ip, c.raddr.port) == local
                           for c in connections(kind="tcp"))):
                raise ValueError("App Server connection no longer belongs to the registered process")
            with closing(create_connection(channel["endpoint"], socket=transport, timeout=5,
                                           suppress_origin=True, redirect_limit=0,
                                           header={"Authorization": "Bearer " + token})) as socket:
                rpc = LoopbackRpc(socket)
                rpc.request("initialize", {"clientInfo": {"name": "task-forest-resource-queue", "version": "1"},
                                          "capabilities": {"experimentalApi": True, "explicitGatewayOauth": True}})
                socket.send(json.dumps({"method": "initialized"}))
                adapter = CodexWakeAdapter(rpc, execution, {"thread/read", "thread/queue/add", "thread/queue/list"})
                return run_delivery(store, batch_id, adapter, channel)
    except WebSocketException as error:
        raise OSError("owning App Server transport failed: " + type(error).__name__) from None

"""Send capabilities only through a directly connected, verified owning socket."""
from types import SimpleNamespace
from unittest.mock import Mock

import psutil
import pytest
import websocket

import codex_wake_adapter as adapter
import continuation_batch


@pytest.mark.parametrize("drift", [None, "connection", "process"])
def test_loopback_ownership_precedes_authenticated_handshake(tmp_path, monkeypatch, drift):
    binary = tmp_path / "server.exe"
    token = tmp_path / "capability"
    token.write_text("fixture-capability", encoding="utf-8")
    host, port, client_port = "127.0.0.1", 42000, 41000
    address = lambda number: SimpleNamespace(ip=host, port=number)
    connections = [SimpleNamespace(status=psutil.CONN_LISTEN, laddr=address(port), raddr=None)]
    if drift != "connection":
        connections.append(SimpleNamespace(status=psutil.CONN_ESTABLISHED, laddr=address(port),
                                           raddr=address(client_port)))
    process = Mock()
    process.exe.return_value = str(binary)
    process.create_time.side_effect = [100.0, 101.0 if drift == "process" else 100.0]
    process.net_connections.return_value = connections
    monkeypatch.setattr(adapter.psutil, "Process", Mock(return_value=process))
    monkeypatch.setattr(adapter, "verify_execution", Mock())

    transport = Mock()
    transport.getsockname.return_value = (host, client_port)
    connect = Mock(return_value=transport)
    monkeypatch.setattr(adapter, "connect_tcp", connect)
    client = Mock()
    handshake = Mock(return_value=client)
    monkeypatch.setattr(websocket, "create_connection", handshake)
    rpc = Mock()
    monkeypatch.setattr(adapter, "LoopbackRpc", Mock(return_value=rpc))
    delivery = Mock(return_value="delivered")
    monkeypatch.setattr(continuation_batch, "run_delivery", delivery)
    channel = {"pid": 100, "createdAt": 100.0, "serverIdentity": "server-one",
               "sessionId": "owner", "epoch": 1, "endpoint": f"ws://{host}:{port}",
               "tokenFile": str(token)}
    execution = {"mode": "headless-managed", "serverIdentity": "server-one", "binary": str(binary)}

    if drift:
        with pytest.raises(ValueError, match="connection no longer belongs"):
            adapter.deliver_on_loopback(None, "batch-one", execution, channel)
        handshake.assert_not_called()
        delivery.assert_not_called()
    else:
        assert adapter.deliver_on_loopback(None, "batch-one", execution, channel) == "delivered"
        handshake.assert_called_once_with(channel["endpoint"], socket=transport, timeout=5,
                                          suppress_origin=True, redirect_limit=0,
                                          header={"Authorization": "Bearer fixture-capability"})
        client.close.assert_called_once()
        delivery.assert_called_once()
    connect.assert_called_once_with((host, port), timeout=5)
    transport.close.assert_called_once()

"""Guard the integration points between GPUStack and ComputeMaster."""

import asyncio
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest

from gpustack.fork import connection_manager, message_client, message_server
from gpustack.websocket_proxy import connection_manager as upstream
from gpustack.websocket_proxy.instance_stream import InstanceStream
from gpustack.websocket_proxy.message import (
    ConnectRequestMessage,
    DisconnectMessage,
    RegisteredClientInfo,
    pack_message,
)


def test_product_uses_fork_classes_only_at_construction():
    from gpustack.server import app
    from gpustack.worker import worker
    from gpustack.websocket_proxy import message_client as original_client
    from gpustack.websocket_proxy import message_server as original_server

    assert app.MessageServerHandler is message_server.MessageServerHandler
    assert worker.MessageClient is message_client.MessageClient
    assert issubclass(app.MessageServerHandler, original_server.MessageServerHandler)
    assert issubclass(worker.MessageClient, original_client.MessageClient)


@pytest.mark.asyncio
async def test_ordinary_connections_use_upstream_dispatch(monkeypatch):
    ws = NS(send_bytes=AsyncMock())
    worker = connection_manager.ClientConnectionManager(ws)
    connect = AsyncMock()
    monkeypatch.setattr(
        upstream.ClientConnectionManager, "handle_client_connect_request", connect
    )
    request = ConnectRequestMessage(
        session_id=uuid4(), target_url="tcp://localhost:8000"
    )
    await worker.dispatch(request)
    connect.assert_awaited_once_with(request)
    assert not worker._instance_tasks

    server = connection_manager.ConnectionManager(ws)
    ordinary = NS(close=AsyncMock())
    server.connections()[request.session_id] = ordinary
    server.retire_instance_sessions()
    ordinary.close.assert_not_awaited()
    await server.dispatch(DisconnectMessage(session_id=request.session_id))
    ordinary.close.assert_awaited_once()
    assert not server.connections()


@pytest.mark.asyncio
async def test_worker_link_teardown_drains_instance_tasks_before_retry(monkeypatch):
    ws = MagicMock()
    msg = DisconnectMessage(session_id=uuid4())
    ws.__aiter__.return_value = [pack_message(msg)]
    connect = AsyncMock(side_effect=[ws, asyncio.CancelledError()])
    monkeypatch.setattr(message_client, "connect", connect)
    monkeypatch.setattr(message_client.asyncio, "sleep", AsyncMock())
    manager = NS(dispatch=AsyncMock(), close_instance_sessions=AsyncMock())
    monkeypatch.setattr(
        message_client, "ClientConnectionManager", lambda socket: manager
    )
    client = message_client.MessageClient("http://worker.invalid", uuid4())
    await client.run()
    assert connect.await_count == 2
    manager.dispatch.assert_awaited_once_with(msg)
    manager.close_instance_sessions.assert_awaited_once()


@pytest.mark.asyncio
async def test_explicit_worker_removal_revokes_sessions_before_socket_close():
    server = message_server.MessageServerHandler("127.0.0.1", 0, 0)
    uid = uuid4()
    ws = NS()
    manager = connection_manager.ConnectionManager(ws)
    stream = InstanceStream(uuid4(), ws)
    manager.register_instance(stream)
    server.connection_managers[uid] = manager
    server.client_registry[uid] = RegisteredClientInfo(
        client_id=uid, cidrs=["10.0.0.1/32"]
    )
    server._cidr_registry.insert("10.0.0.1/32", uid)
    observed = []

    async def close():
        observed.append(stream.closed)

    ws.close = close
    assert await server.release_client(uid)
    assert observed == [True]
    assert server.get_connection_manager("10.0.0.1") is None
    assert not await server.release_client(uid)

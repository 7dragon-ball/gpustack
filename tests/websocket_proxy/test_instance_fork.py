"""Guard the integration points between GPUStack and ComputeMaster."""

import asyncio
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest

from gpustack.fork import connection_manager
from gpustack.websocket_proxy import message_client, message_server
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

    assert app.MessageServerHandler is message_server.MessageServerHandler
    assert worker.MessageClient is message_client.MessageClient
    assert message_server.ConnectionManager is connection_manager.ConnectionManager
    assert (
        message_client.ClientConnectionManager
        is connection_manager.ClientConnectionManager
    )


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
    await asyncio.sleep(0)  # Ordinary dials run in the upstream task queue.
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
    manager = connection_manager.ClientConnectionManager(ws)
    manager.dispatch = AsyncMock()
    manager.close_all = AsyncMock(wraps=manager.close_all)
    monkeypatch.setattr(
        message_client, "ClientConnectionManager", lambda socket: manager
    )
    client = message_client.MessageClient("http://worker.invalid", uuid4())
    await client.run()
    assert connect.await_count == 2
    manager.dispatch.assert_awaited_once_with(msg)
    manager.close_all.assert_awaited_once()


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
    assert not await server.release_client(uid, only_if_websocket=NS())
    assert not stream.closed
    assert await server.release_client(uid, only_if_websocket=ws)
    assert observed == [True]
    assert server.get_connection_manager("10.0.0.1") is None
    assert not await server.release_client(uid)


@pytest.mark.asyncio
async def test_disconnect_revokes_instances_before_route_callback():
    uid = uuid4()
    queue = asyncio.Queue()
    ws = NS(accept=AsyncMock(), receive=queue.get, send_bytes=AsyncMock())
    observed = []

    async def disconnected(_, info):
        observed.append((info.client_id, stream.closed))
        with pytest.raises(ConnectionError):
            manager.register_instance(InstanceStream(uuid4(), ws))
        observed.append("retired")

    server = message_server.MessageServerHandler(
        "127.0.0.1", 0, 0, callback_on_disconnect=disconnected
    )
    info = RegisteredClientInfo(client_id=uid, cidrs=["10.0.0.1/32"])
    task = asyncio.create_task(server.handle_client_connection(ws, info))
    try:
        async with asyncio.timeout(2):
            while uid not in server.connection_managers:
                await asyncio.sleep(0)
            manager = server.connection_managers[uid]
            stream = InstanceStream(uuid4(), ws)
            manager.register_instance(stream)
            await queue.put({"type": "websocket.disconnect"})
            await task
        assert observed == [(uid, True), "retired"]
        assert not manager.connections()
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

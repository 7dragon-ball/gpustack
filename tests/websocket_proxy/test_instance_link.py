"""Exercise the ingress with the release's actual registration and disconnect logic."""

import asyncio
from contextlib import asynccontextmanager
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from gpustack.websocket_proxy import instance_edge as edge
from gpustack.websocket_proxy.instance_stream import InstanceStream
from gpustack.websocket_proxy.message import RegisteredClientInfo
from gpustack.websocket_proxy.message_server import MessageServerHandler

NODE, IP = "worker-a", "10.0.0.6"


class WorkerSocket:
    def __init__(self, uid):
        self.headers = {"x-client-id": str(uid), "x-cidrs": IP + "/32"}
        self.incoming = asyncio.Queue()
        self.accepted = asyncio.Event()
        self.send_bytes = AsyncMock()

    async def accept(self):
        self.accepted.set()

    async def receive_bytes(self):
        return await self.incoming.get()


class Release:
    """The upstream socket may close before its disconnect callback finishes."""

    def __init__(self):
        self.uid = uuid4()
        self.worker = dict(
            id=7,
            name=NODE,
            ip=IP,
            cluster_id=1,
            owner_principal_id=2,
            me=True,
            proxy_mode="tunnel",
            proxy_address=None,
        )
        self.server = MessageServerHandler(
            "127.0.0.1",
            0,
            0,
            callback_on_connect=self.registered,
            callback_on_disconnect=self.removed,
        )
        self.disconnecting = asyncio.Event()
        self.finish = asyncio.Event()
        self.finish.set()
        self.tasks = []
        self.count = 0
        self.deleted = False

    async def registered(self, _, client):
        self.worker["proxy_address"] = "http://127.0.0.1:8080"

    async def removed(self, _, client):
        self.disconnecting.set()
        await self.finish.wait()
        self.worker["proxy_address"] = None

    async def get(self, state, path, params, auth=None):
        assert path == "/v2/workers"
        assert params.get("uuid") == str(self.uid)
        return {"items": [] if self.deleted else [self.worker.copy()]}

    @asynccontextmanager
    async def ws_connect(self, url, headers, **kwargs):
        self.count += 1
        info = RegisteredClientInfo.from_headers(
            {k.lower(): v for k, v in headers.items()}
        )
        accepted = asyncio.Event()
        queue = asyncio.Queue()
        ws = NS(accept=AsyncMock(side_effect=accepted.set), receive=queue.get)
        task = asyncio.create_task(
            self.server.handle_client_connection(ws, info, authorized_addresses=[IP])
        )
        self.tasks.append(task)
        await accepted.wait()

        async def messages():
            await asyncio.Event().wait()
            yield

        try:
            yield messages()
        finally:
            queue.put_nowait({"type": "websocket.disconnect"})


@pytest.fixture
def release(monkeypatch):
    upstream = Release()
    monkeypatch.setattr(edge, "_get", upstream.get)
    upstream.state = NS(
        nodes={NODE: IP},
        links={},
        link_slots={NODE: edge.WorkerSlot()},
        upstream=upstream,
        instance_ssh_policy=lambda: NS(cluster_id=1, owner_principal_id=2),
    )
    return upstream


@pytest.mark.asyncio
async def test_replace_link_serializes_old_release_and_new_registration(release):
    old, new = WorkerSocket(release.uid), WorkerSocket(release.uid)
    state = release.state
    other = edge.ConnectionManager(NS(send_bytes=AsyncMock()))
    state.links["other"] = (uuid4(), other)
    peer = InstanceStream(uuid4(), other.websocket)
    other.register_instance(peer)
    jobs = []
    try:
        async with asyncio.timeout(3):
            jobs.append(
                asyncio.create_task(
                    edge._link(old, state, "test", release.worker.copy())
                )
            )
            await old.accepted.wait()
            manager = state.links[NODE][1]
            stream = InstanceStream(uuid4(), old)
            stream.set_connected()
            manager.register_instance(stream)
            ordinary = object()
            manager.connections()[uuid4()] = ordinary
            release.finish.clear()
            jobs.append(
                asyncio.create_task(
                    edge._link(new, state, "test", release.worker.copy())
                )
            )
            await release.disconnecting.wait()
            assert stream.closed and not peer.closed
            assert ordinary in manager.connections().values()
            assert not new.accepted.is_set()
            assert release.count == 1
            release.finish.set()
            await new.accepted.wait()
            await jobs[0]
            assert state.links[NODE][1].websocket is new
            assert release.server.get_connection_manager(IP) is not None
            assert release.worker["proxy_address"]
            assert state.links["other"][1] is other
            new.incoming.put_nowait(b"")
            await jobs[1]
            assert NODE not in state.links
    finally:
        release.finish.set()
        for t in jobs:
            t.cancel()
        await asyncio.gather(*jobs, return_exceptions=True)
        await asyncio.gather(*release.tasks)


@pytest.mark.asyncio
async def test_deleting_idle_worker_frees_legacy_route(release, monkeypatch):
    monkeypatch.setattr(edge, "MEMBERSHIP_INTERVAL", 0.01, raising=False)
    ws = WorkerSocket(release.uid)
    async with asyncio.timeout(2):
        task = asyncio.create_task(
            edge._link(ws, release.state, "test", release.worker.copy())
        )
        try:
            await ws.accepted.wait()
            release.deleted = True
            with pytest.raises(PermissionError):
                await task
            await asyncio.gather(*release.tasks)
            assert not release.state.links
            assert release.server.get_connection_manager(IP) is None
            assert release.server._cidr_registry.find_exact(IP + "/32") is None
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            await asyncio.gather(*release.tasks)


@pytest.mark.asyncio
async def test_unconfirmed_route_release_fails_closed(release, monkeypatch):
    monkeypatch.setattr(edge, "ROUTE_TIMEOUT", 0.02)
    slot = release.state.link_slots[NODE]
    slot.previous = release.uid
    release.worker["proxy_address"] = "http://127.0.0.1:8080"
    ws = WorkerSocket(release.uid)
    with pytest.raises(TimeoutError):
        await edge._link(ws, release.state, "test", release.worker.copy())
    assert not ws.accepted.is_set()
    assert not slot.lock.locked()
    assert release.count == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("blocked", ["upgrade", "close"])
async def test_stalled_upstream_releases_node_slot(release, monkeypatch, blocked):
    monkeypatch.setattr(edge, "ROUTE_TIMEOUT", 0.05)
    monkeypatch.setattr(edge, "CLOSE_TIMEOUT", 0.05)
    slot = release.state.link_slots[NODE]
    stalled = asyncio.Event()

    @asynccontextmanager
    async def connect(*args, **kwargs):
        if blocked == "upgrade":
            await stalled.wait()
        try:
            release.worker["proxy_address"] = "http://127.0.0.1:8080"
            yield AsyncMock()
        finally:
            if blocked == "close":
                await stalled.wait()

    monkeypatch.setattr(release, "ws_connect", connect)
    ws = WorkerSocket(release.uid)
    ws.incoming.put_nowait(b"")
    async with asyncio.timeout(1):
        with pytest.raises(TimeoutError):
            await edge._link(ws, release.state, "test", release.worker.copy())
    assert ws.accepted.is_set() == (blocked == "close")
    assert not slot.lock.locked()
    assert not release.state.links

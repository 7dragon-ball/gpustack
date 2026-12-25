import hashlib
import json
import os
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from gpustack.websocket_proxy import instance_edge as edge
from gpustack.websocket_proxy.instance_stream import InstanceStream
from gpustack.websocket_proxy.message import DataMessage, pack_message


def test_ingress_is_not_a_management_proxy(monkeypatch):
    state = NS(public={"testclient"}, private={"192.168.1.1"})
    monkeypatch.setattr(edge.app, "state", state)
    http = TestClient(edge.app)
    for path in (
        "/",
        "/v2/api-keys",
        "/v2/gpu-instances",
        "/admin",
        "/v2/gpu-instances/1/ssh-tunnel",
        "/v2/workers",
    ):
        assert http.get(path).status_code == 404
    for path in ("/connect", "/v2/gpu-instances/1/ssh-tunnel"):
        with pytest.raises(WebSocketDisconnect):
            with http.websocket_connect(path):
                pytest.fail("anonymous WebSocket was accepted")
    state.public = {"192.168.1.1"}
    assert (
        http.get("/version", headers={"x-forwarded-for": "192.168.1.1"}).status_code
        == 404
    )


def test_registration_bound_to_node():
    secret = os.urandom(32).hex()
    state = NS(
        nodes={"worker1": "10.0.0.6"},
        registration=hashlib.sha256(secret.encode()).hexdigest(),
    )
    body = dict(name="worker1", ip="10.0.0.6", proxy_mode="tunnel")
    edge._registration(state, "Bearer " + secret, json.dumps(body))
    for key, value in (
        ("name", "worker2"),
        ("ip", "10.0.0.5"),
        ("proxy_mode", "direct"),
        ("advertise_address", "10.0.0.1"),
    ):
        with pytest.raises(PermissionError):
            edge._registration(
                state, "Bearer " + secret, json.dumps(dict(body, **{key: value}))
            )
    with pytest.raises(PermissionError):
        edge._registration(state, "Bearer other", json.dumps(body))


@pytest.mark.asyncio
async def test_forward_other_sessions_unchanged():
    ext, original = uuid4(), uuid4()
    out = pack_message(DataMessage(session_id=original, data=b"normal"))
    inbound = pack_message(DataMessage(session_id=ext, data=b"extension"))
    ws = NS(receive_bytes=AsyncMock(side_effect=[out, inbound, b""]))
    upstream = NS(send_bytes=AsyncMock())
    manager = NS(
        get_connection=lambda sid: object() if sid == ext else None,
        dispatch=AsyncMock(),
    )
    await edge._from_worker(ws, upstream, manager)
    upstream.send_bytes.assert_awaited_once_with(out)
    assert manager.dispatch.await_count == 1
    assert manager.dispatch.await_args.args[0].session_id == ext


def _member_row():
    return dict(
        id=10,
        name="worker1",
        ip="10.0.0.6",
        advertise_address="10.0.0.6",
        cluster_id=3,
        owner_principal_id=4,
        proxy_mode="tunnel",
        me=True,
        state="ready",
        unreachable=False,
    )


@pytest.mark.asyncio
async def test_worker_membership_is_checked_again(monkeypatch):
    row = _member_row()
    state = NS(nodes={row["name"]: row["ip"]})
    auth = "Bearer " + os.urandom(32).hex()
    policy = NS(cluster_id=3, owner_principal_id=4)
    monkeypatch.setattr(edge, "_policy", lambda: policy)
    lookup = AsyncMock(
        side_effect=[{"items": [row]}, {"items": [dict(row, owner_principal_id=7)]}]
    )
    monkeypatch.setattr(edge, "_get", lookup)
    assert await edge._worker(state, auth) == row
    with pytest.raises(PermissionError):
        await edge._worker(state, auth)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "change",
    [
        {"ip": "10.0.0.5"},
        {"advertise_address": "10.0.0.5"},
        {"proxy_mode": "worker"},
        {"proxy_mode": None},
    ],
)
async def test_status_keeps_authenticated_route(monkeypatch, change):
    row = _member_row()
    state = NS(nodes={"worker1": "10.0.0.6", "worker2": "10.0.0.5"})
    auth = "Bearer " + os.urandom(32).hex()
    request = edge.Request(
        dict(
            type="http",
            method="POST",
            path="/v2/worker-status",
            headers=[(b"authorization", auth.encode())],
        )
    )
    monkeypatch.setattr(edge, "_worker", AsyncMock(return_value=row))
    status = dict(ip=row["ip"], proxy_mode="tunnel")
    headers = await edge._headers(state, request, json.dumps(status))
    assert headers["Authorization"] == auth
    with pytest.raises(PermissionError):
        await edge._headers(state, request, json.dumps(dict(status, **change)))


@pytest.mark.asyncio
async def test_edge_resolves_only_current_worker_and_complete_instance(monkeypatch):
    worker = _member_row()
    uid = uuid4()
    manager = object()
    state = NS(
        private={"127.0.0.1"},
        nodes={"worker1": worker["ip"]},
        links={"worker1": (uid, manager)},
    )
    ws = NS(
        client=NS(host="127.0.0.1"),
        headers={},
        scope=dict(raw_path=b"/", path="/"),
        app=NS(state=state),
    )
    row = dict(
        id=5,
        name="cm-test-gpu1",
        clusterId=3,
        owner_principal_id=4,
        created_at="2026-01-01T00:00:00Z",
        updated_at="2026-01-01T00:00:00Z",
        spec=dict(
            type="gpu",
            image="example.invalid/image:1",
            sshPublicKeys=[dict(name="cm-" + "a" * 32)],
        ),
        status=dict(
            namespace="gpustack-default",
            nodeName=worker["name"],
            phase="Ready",
            podIPs=[dict(ip="10.42.1.7")],
        ),
    )
    policy = NS(
        cluster_id=3,
        owner_principal_id=4,
        namespace="gpustack-default",
        prefix="cm-test-",
    )

    async def get(_, path, params=None):
        if path == "/v2/gpu-instances/5":
            return row
        assert path == "/v2/workers"
        assert params == dict(cluster_id=3, name="worker1", uuid=str(uid))
        return {"items": [worker]}

    monkeypatch.setattr(edge, "_get", get)
    assert (await edge._resolve(ws, policy, 5))[0] is manager
    row["spec"]["resources"] = {"accelerator": "1"}
    with pytest.raises(PermissionError):
        await edge._resolve(ws, policy, 5)
    row["status"]["allocations"] = [
        dict(
            id="ascend",
            manufacturer="Huawei",
            accelerators=[dict(id="npu-2", index=2, mode=0)],
        )
    ]
    assert (await edge._resolve(ws, policy, 5))[0] is manager
    worker["unreachable"] = True
    with pytest.raises(PermissionError):
        await edge._resolve(ws, policy, 5)


@pytest.mark.asyncio
async def test_reconnect_retires_only_the_previous_workers_instance_streams(
    monkeypatch,
):
    uid, node = uuid4(), "worker1"
    old = edge.ConnectionManager(NS(send_bytes=AsyncMock()))
    other = edge.ConnectionManager(NS(send_bytes=AsyncMock()))
    channel = InstanceStream(uuid4(), old.websocket)
    channel.set_connected()
    old.connections()[channel.session_id] = channel
    ordinary = object()
    old.connections()[uuid4()] = ordinary
    peer = InstanceStream(uuid4(), other.websocket)
    other.connections()[peer.session_id] = peer
    state = NS(
        nodes={node: "10.0.0.6"},
        links={node: (uid, old), "worker2": (uuid4(), other)},
        upstream=NS(),
    )
    ws = NS(
        headers={"x-client-id": str(uid), "x-cidrs": "10.0.0.6/32"},
        accept=AsyncMock(),
    )
    context = AsyncMock()
    state.upstream.ws_connect = lambda *a, **kw: context

    async def observe(*jobs):
        for job in jobs:
            job.close()
        assert channel.closed
        assert not peer.closed
        assert ordinary in old.connections().values()
        assert state.links[node][1].websocket is ws

    monkeypatch.setattr(edge, "run_until_closed", observe)
    await edge._link(ws, state, "test", {"name": node})
    assert node not in state.links
    assert state.links["worker2"][1] is other

"""Exercise both halves of the instance protocol without a cluster or database."""

import asyncio
import base64
import hashlib
import json
import secrets
import ssl
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from starlette.datastructures import Headers
from starlette.websockets import WebSocketDisconnect

from gpustack.routes import instance_ssh as server
from gpustack.fork.connection_manager import (
    ClientConnectionManager,
    ConnectionManager,
)
from gpustack.websocket_proxy.instance_stream import (
    INSTANCE_CHANNEL,
    InstanceStream,
    MAX_CHUNK,
    instance_stream,
)
from gpustack.websocket_proxy.message import (
    ConnectRequestMessage,
    ConnectResponseMessage,
    DataMessage,
    DisconnectMessage,
    RegisteredClientInfo,
    pack_message,
    parse_message,
)
from gpustack.websocket_proxy.message_server import MessageServerHandler
from gpustack.worker import instance_ssh as worker

TARGET = dict(
    name="cm-test-cpu1",
    node="worker-2",
    namespace="gpustack-default",
    ip="10.42.1.123",
    image="example.invalid/test:1",
)
KEY = (
    "ssh-ed25519 "
    + base64.b64encode(b"\0\0\0\x0bssh-ed25519\0\0\0\x20" + bytes(range(32))).decode()
)
PATH = "/v2/gpu-instances/21/ssh-tunnel"


@pytest.fixture
def pod(monkeypatch):
    monkeypatch.setenv("GPUSTACK_INSTANCE_SSH_PREFIX", "cm-test-")
    monkeypatch.setenv("GPUSTACK_INSTANCE_SSH_NAMESPACE", TARGET["namespace"])
    monkeypatch.setenv("GPUSTACK_RUNTIME_KUBERNETES_NODE_NAME", TARGET["node"])
    return dict(
        metadata=dict(
            name=TARGET["name"],
            namespace=TARGET["namespace"],
            uid="first",
            labels={
                "resource.gpustack.ai/type": "instances",
                "app.kubernetes.io/part-of": "owner",
            },
            ownerReferences=[
                dict(
                    kind="Instance",
                    apiVersion="worker.gpustack.ai/v1alpha1",
                    uid="owner",
                    controller=True,
                    name=TARGET["name"],
                )
            ],
        ),
        spec=dict(
            nodeName=TARGET["node"],
            resources=dict(limits=dict(cpu="1", memory="2Gi")),
            containers=[
                dict(name="sshd", image=worker.SSH_IMAGE),
                dict(name="main", image=TARGET["image"]),
            ],
        ),
        status=dict(
            phase="Running",
            podIP=TARGET["ip"],
            conditions=[dict(type="Ready", status="True")],
            initContainerStatuses=[
                dict(
                    name="cm-ssh-identity",
                    state=dict(terminated=dict(exitCode=0, message=KEY)),
                )
            ],
        ),
    )


@pytest.mark.parametrize(
    "change",
    [
        {"node": "worker-1"},
        {"namespace": "default"},
        {"ip": "127.0.0.1"},
        {"ip": "169.254.169.254"},
        {"ip": "10.42.1.124"},
        {"name": "cm-test-../secret"},
        {"image": "different"},
    ],
)
def test_target_must_match_local_pod(pod, change):
    with pytest.raises(PermissionError):
        worker.pod_identity(dict(TARGET, **change), pod)


@pytest.mark.parametrize(
    "path,value",
    [
        (("metadata", "deletionTimestamp"), "now"),
        (("metadata", "ownerReferences", 0, "uid"), "replacement"),
        (("spec", "hostNetwork"), True),
        (("spec", "containers", 0, "image"), "other"),
        (("status", "conditions", 0, "status"), "False"),
        (
            ("status", "initContainerStatuses", 0, "state", "terminated", "message"),
            "untrusted",
        ),
    ],
)
def test_reject_other_pod_identity(pod, path, value):
    obj = pod
    for attr in path[:-1]:
        obj = obj[attr]
    obj[path[-1]] = value
    with pytest.raises(PermissionError):
        worker.pod_identity(TARGET, pod)


class Wire:
    async def send(self, data):
        await self.peer.dispatch(parse_message(data))


def pair():
    tx, rx = Wire(), Wire()
    tx.peer = ClientConnectionManager(rx)
    rx.peer = ConnectionManager(tx)
    return rx.peer, tx.peer


class Echo:
    def __init__(self):
        self.reader = None
        self.closed = False

    def write(self, data):
        self.reader.feed_data(data)

    async def drain(self):
        pass

    def close(self):
        self.closed = True

    async def wait_closed(self):
        pass


@pytest.fixture
def endpoint(monkeypatch, pod, tmp_path):
    token = secrets.token_hex(32)
    path = tmp_path / "policy.json"
    path.write_text(
        json.dumps(
            dict(
                token_sha256=hashlib.sha256(token.encode()).hexdigest(),
                cluster_id=3,
                owner_principal_id=4,
                namespace=TARGET["namespace"],
                prefix="cm-test-",
            )
        )
    )
    monkeypatch.setenv("GPUSTACK_INSTANCE_SSH_POLICY_FILE", str(path))
    row = server.GPUInstance.model_validate(
        dict(
            id=21,
            cluster_id=3,
            owner_principal_id=4,
            deleted_at=None,
            name=TARGET["name"],
            spec=dict(
                type="cpu",
                image=TARGET["image"],
                ssh_public_keys=[dict(name="cm-" + "a" * 32)],
            ),
            status=dict(
                namespace=TARGET["namespace"],
                node_name=TARGET["node"],
                phase="Ready",
                pod_ips=[dict(ip=TARGET["ip"])],
            ),
        )
    )
    uid = uuid4()
    peer = NS(id=2, worker_uuid=str(uid))
    db = AsyncMock()
    db.__aenter__.return_value = db

    async def execute(query):
        if query.column_descriptions[0]["entity"] == server.Worker:
            return NS(all=lambda: [peer])
        return NS(one_or_none=lambda: row)

    db.exec.side_effect = execute
    monkeypatch.setattr(server, "async_session", lambda: db)
    manager, client = pair()
    manager.websocket.scope = dict(user=NS(worker=peer))
    app = FastAPI()
    app.include_router(server.router, prefix="/v2/gpu-instances")
    app.state.message_server_handler = NS(connection_managers={uid: manager})
    monkeypatch.setattr(
        worker,
        "_resolve_kube_target",
        lambda: ("https://kube.invalid", ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)),
    )

    async def observe(client, target):
        return worker.pod_identity(target, pod)

    monkeypatch.setattr(worker, "_observe", observe)
    echo = Echo()

    async def open_ssh(ip):
        echo.reader = asyncio.StreamReader()
        return echo.reader, echo

    dial = AsyncMock(side_effect=open_ssh)
    monkeypatch.setattr(worker, "_open_ssh", dial)
    return NS(
        app=app,
        headers={"authorization": "Bearer " + token},
        db=db,
        row=row,
        pod=pod,
        manager=manager,
        client=client,
        echo=echo,
        dial=dial,
    )


def test_in_memory_worker_tunnel(endpoint):
    e = endpoint
    with TestClient(e.app, headers=e.headers) as http:
        with http.websocket_connect("/v2/gpu-instances/ssh-ready") as ws:
            assert ws.receive_json() == {"ready": True}
        with http.websocket_connect(PATH) as ws:
            assert ws.receive_json() == dict(
                TARGET, uid="first", ready=True, hostKey=KEY, cpu="1", memory="2Gi"
            )
            e.dial.assert_not_awaited()
            ws.send_bytes(b"start")
            ws.send_bytes(b"SSH-2.0-test\r\n")
            assert ws.receive_bytes() == b"SSH-2.0-test\r\n"
            e.dial.assert_awaited_once_with(TARGET["ip"])
    assert not e.manager.connections()
    assert not e.client.connections()
    assert e.echo.closed


def test_stale_pod_never_dialed(endpoint):
    e = endpoint
    with TestClient(e.app, headers=e.headers) as http:
        with http.websocket_connect(PATH) as ws:
            assert ws.receive_json()["uid"] == "first"
            e.pod["metadata"]["uid"] = "replacement"
            ws.send_bytes(b"start")
            with pytest.raises(WebSocketDisconnect):
                ws.receive_bytes()
    e.dial.assert_not_awaited()


@pytest.mark.parametrize(
    "failure",
    [
        "disabled",
        "origin",
        "query",
        "token",
        "org",
        "cluster",
        "key",
        "offline",
        "peer",
        "phase",
    ],
)
def test_rejected_before_upgrade(endpoint, monkeypatch, failure):
    e = endpoint
    path = PATH
    if failure == "disabled":
        monkeypatch.delenv("GPUSTACK_INSTANCE_SSH_POLICY_FILE")
    elif failure == "origin":
        e.headers["origin"] = "https://browser.invalid"
    elif failure == "query":
        path += "?ip=10.0.0.1"
    elif failure == "token":
        e.headers["authorization"] = "Bearer " + "0" * 64
    elif failure == "org":
        e.row.owner_principal_id = 5
    elif failure == "cluster":
        e.row.cluster_id = 8
    elif failure == "key":
        e.row.spec.ssh_public_keys = []
    elif failure == "offline":
        e.app.state.message_server_handler.connection_managers.clear()
    elif failure == "peer":
        e.manager.websocket.scope.clear()
    elif failure == "phase":
        e.row.status.phase = "Stopped"
    with TestClient(e.app, headers=e.headers) as http:
        with pytest.raises(WebSocketDisconnect):
            with http.websocket_connect(path):
                pytest.fail("accepted before checking identity")
    e.dial.assert_not_awaited()


@pytest.mark.asyncio
async def test_reconnect_cancels_channels(endpoint):
    e = endpoint
    async with instance_stream(e.manager) as channel:
        await channel.write(json.dumps(TARGET).encode())
        assert json.loads(await channel.read(timeout=2))["ready"]
        await e.client.close_instance_sessions()
        assert await channel.read(timeout=2) == b""
    assert not e.client.connections()
    assert not e.manager.connections()


@pytest.mark.asyncio
async def test_buffer_limit():
    wire = Wire()
    wire.peer = ConnectionManager()
    stream = InstanceStream(uuid4(), wire)
    stream.set_connected()
    await stream.handle_data(bytes(MAX_CHUNK + 1))
    assert stream.closed
    with pytest.raises(ConnectionError):
        await stream.write(b"start")


@pytest.mark.asyncio
async def test_disabled_worker_does_not_acknowledge(endpoint, monkeypatch):
    monkeypatch.delenv("GPUSTACK_INSTANCE_SSH_PREFIX")
    with pytest.raises(Exception, match="Connection failed: unavailable"):
        async with instance_stream(endpoint.manager):
            pytest.fail("disabled worker accepted")
    assert not endpoint.manager.connections()
    assert not endpoint.client.connections()


@pytest.mark.asyncio
async def test_ready_channel_loses_worker_identity(endpoint, monkeypatch):
    e = endpoint
    ws = NS(app=e.app, headers=Headers(e.headers), query_params={})
    policy = server.authorize(ws)
    manager, target = await server.resolve(ws, policy, 21)
    e.app.state.message_server_handler.connection_managers.clear()
    monkeypatch.setattr(server.asyncio, "sleep", AsyncMock())
    with pytest.raises(PermissionError):
        await server._revalidate(ws, manager, target, policy, 21)


@pytest.mark.asyncio
@pytest.mark.parametrize("instance_id", [None, 21], ids=["ready", "tunnel"])
async def test_stalled_initial_lookup_rejects_before_accept(
    endpoint, monkeypatch, instance_id
):
    blocked = asyncio.get_running_loop().create_future()

    async def stalled_query(_query):
        await blocked

    monkeypatch.setattr(server, "LOOKUP_TIMEOUT", 0.02)
    endpoint.db.exec.side_effect = stalled_query
    ws = NS(
        app=endpoint.app,
        headers=Headers(endpoint.headers),
        query_params={},
        accept=AsyncMock(),
        close=AsyncMock(),
    )
    async with asyncio.timeout(1):
        await server._serve(ws, instance_id)

    assert blocked.cancelled()
    endpoint.db.__aexit__.assert_awaited_once()
    ws.accept.assert_not_awaited()
    ws.close.assert_awaited_once_with(code=1008)
    endpoint.dial.assert_not_awaited()
    assert not endpoint.manager.connections()


@pytest.mark.asyncio
async def test_stalled_periodic_check_revokes_only_its_session(endpoint, monkeypatch):
    blocked = asyncio.get_running_loop().create_future()
    closed = asyncio.Event()
    endpoint.echo.wait_closed = AsyncMock(side_effect=closed.set)
    incoming = asyncio.Queue()
    incoming.put_nowait(b"start")
    incoming.put_nowait(b"SSH-2.0-test\r\n")

    async def stalled_query(_query):
        await blocked

    async def after_echo(data):
        # The handshake and first round trip succeed before the database stalls.
        endpoint.db.exec.side_effect = stalled_query

    monkeypatch.setattr(server, "REVALIDATE_INTERVAL", 0.01)
    monkeypatch.setattr(server, "RECHECK_TIMEOUT", 0.05)
    ws = NS(
        app=endpoint.app,
        headers=Headers(endpoint.headers),
        query_params={},
        accept=AsyncMock(),
        send_json=AsyncMock(),
        receive_bytes=incoming.get,
        send_bytes=AsyncMock(side_effect=after_echo),
        close=AsyncMock(),
    )
    async with asyncio.timeout(2), instance_stream(endpoint.manager) as other:
        await server._serve(ws, 21)
        ws.send_bytes.assert_awaited_once_with(b"SSH-2.0-test\r\n")
        assert blocked.cancelled()
        ws.close.assert_awaited_once_with(code=1008)
        # The Worker acknowledges disconnect before its Pod writer finishes.
        await closed.wait()
        assert endpoint.echo.closed
        assert list(endpoint.manager.connections()) == [other.session_id]
        await other.write(json.dumps(TARGET).encode())
        assert json.loads(await other.read(timeout=1))["ready"]

    assert not endpoint.manager.connections()
    assert not endpoint.client.connections()


def test_revoked_key_during_handshake_never_dialed(endpoint):
    e = endpoint
    with TestClient(e.app, headers=e.headers) as http:
        with http.websocket_connect(PATH) as ws:
            assert ws.receive_json()["uid"] == "first"
            e.row.spec.ssh_public_keys[0].name = "cm-" + "b" * 32
            ws.send_bytes(b"start")
            ws.send_bytes(b"SSH-2.0-test\r\n")
            with pytest.raises(WebSocketDisconnect):
                ws.receive_bytes()
    e.dial.assert_not_awaited()


@pytest.mark.asyncio
async def test_cancel_before_worker_task_starts(endpoint):
    client = endpoint.client
    await client.dispatch(
        ConnectRequestMessage(session_id=uuid4(), target_url=INSTANCE_CHANNEL)
    )
    ordinary = NS(close=AsyncMock())
    client.connections()[uuid4()] = ordinary
    assert not client._connecting
    await client.close_all()
    assert not client.connections()
    assert not client._instance_tasks
    ordinary.close.assert_awaited_once()
    endpoint.dial.assert_not_awaited()


@pytest.mark.asyncio
async def test_disconnect_during_pod_recheck(endpoint, monkeypatch):
    e = endpoint
    checking, resume = asyncio.Event(), asyncio.Event()

    async def observe(client, target):
        if observe.calls:
            checking.set()
            await resume.wait()
        observe.calls += 1
        return worker.pod_identity(target, e.pod)

    observe.calls = 0
    monkeypatch.setattr(worker, "_observe", observe)
    async with instance_stream(e.manager) as channel:
        await channel.write(json.dumps(TARGET).encode())
        assert json.loads(await channel.read(timeout=2))["ready"]
        await channel.write(b"start")
        await asyncio.wait_for(checking.wait(), 2)
        await channel.close()
        resume.set()
        await asyncio.wait_for(
            asyncio.gather(*e.client._instance_tasks, return_exceptions=True), 2
        )
    e.dial.assert_not_awaited()
    assert not e.client.connections()


def test_ambiguous_authorization_is_rejected(endpoint):
    auth = endpoint.headers["authorization"].encode()
    ws = NS(headers=Headers(raw=[(b"authorization", auth)] * 2), query_params={})
    with pytest.raises(PermissionError):
        server.authorize(ws)


@pytest.mark.asyncio
async def test_disconnect_before_ack_fails_without_handshake_timeout():
    manager = ConnectionManager(NS(send_bytes=AsyncMock()))

    async def disconnect(data):
        msg = parse_message(data)
        if isinstance(msg, ConnectRequestMessage):
            await manager.dispatch(DisconnectMessage(session_id=msg.session_id))

    manager.websocket.send_bytes.side_effect = disconnect
    with pytest.raises(ConnectionError, match="disconnected"):
        async with asyncio.timeout(1):
            async with instance_stream(manager):
                pytest.fail("no Worker acknowledged the request")
    assert not manager.connections()


@pytest.mark.asyncio
async def test_replaced_worker_cannot_route_frames_or_unregister_new_link():
    handler = MessageServerHandler(
        listen_address="127.0.0.1", listen_port=0, proxy_port=0
    )
    uid = uuid4()
    old_queue, current_queue = asyncio.Queue(), asyncio.Queue()
    old = NS(
        accept=AsyncMock(),
        receive=old_queue.get,
        send_bytes=AsyncMock(),
        close=AsyncMock(),
    )
    current = NS(accept=AsyncMock(), receive=current_queue.get, send_bytes=AsyncMock())

    async def register(ws, cidr):
        info = RegisteredClientInfo(client_id=uid, cidrs=[cidr])
        task = asyncio.create_task(handler.handle_client_connection(ws, info))
        await asyncio.sleep(0)
        assert handler.connection_managers[uid].websocket is ws
        return task

    first = await register(old, "10.0.0.6/32")
    old_manager = handler.connection_managers[uid]
    stream = InstanceStream(uuid4(), old)
    stream.set_connected()
    old_manager.connections()[stream.session_id] = stream
    second = await register(current, "10.0.0.7/32")
    current_manager = handler.connection_managers[uid]
    current_manager.dispatch = AsyncMock()
    retired_before_old_socket_closed = stream.closed
    try:
        frame = pack_message(DataMessage(session_id=uuid4(), data=b"late"))
        await old_queue.put({"type": "websocket.receive", "bytes": frame})
        await old_queue.put({"type": "websocket.disconnect"})
        await asyncio.wait_for(first, 1)
        current_manager.dispatch.assert_not_awaited()
        assert handler.get_connection_manager("10.0.0.7") is current_manager
        assert handler.get_connection_manager("10.0.0.6") is None
        assert retired_before_old_socket_closed
        assert not old_manager.connections()
    finally:
        await current_queue.put({"type": "websocket.disconnect"})
        await asyncio.wait_for(second, 1)
    assert not handler.connection_managers


@pytest.mark.asyncio
async def test_worker_eof_preserves_queued_terminal_output():
    manager = ConnectionManager(NS(send_bytes=AsyncMock()))

    async def acknowledge(data):
        msg = parse_message(data)
        assert isinstance(msg, ConnectRequestMessage)
        await manager.dispatch(
            ConnectResponseMessage(session_id=msg.session_id, success=True)
        )

    manager.websocket.send_bytes.side_effect = acknowledge
    gateway = NS(send_bytes=AsyncMock(), receive_bytes=AsyncMock(return_value=b"input"))
    async with instance_stream(manager) as stream:
        sid = stream.session_id
        # DATA and DISCONNECT can arrive in one receive loop tick. The gateway
        # can also have input in flight when it receives the last output.
        for chunk in (b"last line", b"exit status"):
            await manager.dispatch(DataMessage(session_id=sid, data=chunk))
        await manager.dispatch(DisconnectMessage(session_id=sid))
        async with asyncio.timeout(1):
            await server.run_until_closed(
                server._forward_to_worker(gateway, stream),
                server._forward_to_gateway(gateway, stream),
                stream.wait_closed(),
            )
        assert [c.args[0] for c in gateway.send_bytes.await_args_list] == [
            b"last line",
            b"exit status",
        ]
    assert not manager.connections()
    manager.websocket.send_bytes.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("after_eof", [False, True])
async def test_lost_worker_does_not_drain_stale_data_or_allow_new_channels(after_eof):
    manager = ConnectionManager(NS(send_bytes=AsyncMock()))
    sid = uuid4()
    stream = InstanceStream(sid, manager.websocket)
    stream.set_connected()
    manager.connections()[sid] = stream
    reader = asyncio.create_task(stream.read())
    await asyncio.sleep(0)
    await stream.handle_data(b"unverified")
    if after_eof:
        await manager.dispatch(DisconnectMessage(session_id=sid))
    await manager.close_instance_sessions()
    assert await asyncio.wait_for(reader, timeout=1) == b""
    assert await stream.read() == b""
    # The resolver may have selected the old manager just before replacement.
    manager.websocket.send_bytes.reset_mock()
    with pytest.raises(ConnectionError):
        async with asyncio.timeout(0.5):
            async with instance_stream(manager):
                pytest.fail("retired worker accepted")
    manager.websocket.send_bytes.assert_not_awaited()


@pytest.mark.asyncio
async def test_worker_eof_bounds_drain_for_blocked_gateway(monkeypatch):
    monkeypatch.setattr("gpustack.websocket_proxy.instance_stream.DRAIN_TIMEOUT", 0)
    stream = InstanceStream(uuid4(), NS(send_bytes=AsyncMock()))
    stream.set_connected()
    await stream.handle_data(b"last line")
    stream.worker_disconnected()
    await asyncio.wait_for(stream.wait_closed(), timeout=1)
    assert await stream.read() == b""
    await stream.close()
    stream.websocket.send_bytes.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("direction", ["gateway", "pod"])
async def test_idle_instance_reads_survive_a_quiet_hour(monkeypatch, direction):
    stream = InstanceStream(uuid4(), NS(send_bytes=AsyncMock()))
    stream.set_connected()
    received = []
    if direction == "gateway":
        gateway = NS(send_bytes=AsyncMock(side_effect=received.append))
        pump = server._forward_to_gateway(gateway, stream)
    else:
        writer = NS(write=received.append, drain=AsyncMock())
        pump = worker._to_pod(stream, writer)
    task = asyncio.create_task(pump)
    try:
        await asyncio.sleep(0)
        loop = asyncio.get_running_loop()
        clock = loop.time
        with monkeypatch.context() as patch:
            patch.setattr(loop, "time", lambda: clock() + 3600)
            await asyncio.sleep(0.01)
            await stream.handle_data(b"resume")
            await stream.handle_data(b"")
            await asyncio.wait_for(task, timeout=1)
        assert received == [b"resume"]
        with pytest.raises(asyncio.TimeoutError):
            await stream.read(timeout=0.01)
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await stream.close()


def test_slow_start_revalidates_before_opening_ssh(endpoint, monkeypatch):
    # Both REST reads are individually within their five-second limit.
    original = server._check_current

    async def recheck(*args):
        for _ in range(2):
            await asyncio.sleep(3.1)
        await original(*args)

    monkeypatch.setattr(server, "_check_current", recheck)
    with TestClient(endpoint.app, headers=endpoint.headers) as http:
        with http.websocket_connect(PATH) as ws:
            assert ws.receive_json()["ready"]
            ws.send_bytes(b"start")
            ws.send_bytes(b"SSH-2.0-test\r\n")
            assert ws.receive_bytes() == b"SSH-2.0-test\r\n"
    endpoint.dial.assert_awaited_once_with(TARGET["ip"])


@pytest.mark.asyncio
async def test_disconnect_write_cannot_hold_a_failed_session():
    frames = []

    async def blocked(data):
        frames.append(type(parse_message(data)))
        if frames[-1] is ConnectRequestMessage:
            raise TimeoutError("send failed")
        await asyncio.Event().wait()

    manager = ConnectionManager(NS(send_bytes=blocked))
    with pytest.raises(TimeoutError, match="send failed"):
        async with asyncio.timeout(2):
            async with instance_stream(manager):
                pytest.fail("No connection was established")
    assert not manager.connections()
    assert frames == [ConnectRequestMessage, DisconnectMessage]


@pytest.mark.asyncio
async def test_blocked_close_revokes_all_streams_without_touching_worker(monkeypatch):
    monkeypatch.setattr("gpustack.websocket_proxy.instance_stream.CLOSE_TIMEOUT", 0.02)
    blocked = asyncio.Event()

    async def send(_data):
        await blocked.wait()

    socket = NS(send_bytes=send, close=AsyncMock())
    manager = ConnectionManager(socket)
    streams = [InstanceStream(uuid4(), socket) for _ in range(32)]
    for stream in streams:
        stream.set_connected()
        manager.register_instance(stream)
    async with asyncio.timeout(0.4):
        await manager.close_instance_sessions()
    assert all(stream.closed for stream in streams)
    assert not manager.connections()
    socket.close.assert_not_called()


def test_multi_pool_gateway_policy_isolation(tmp_path, monkeypatch):
    path = tmp_path / "ssh.json"
    monkeypatch.setenv("GPUSTACK_INSTANCE_SSH_POLICY_FILE", str(path))

    def client(token):
        return NS(
            headers=Headers({"authorization": f"Bearer {token}"}), query_params={}
        )

    def policy(cluster, prefix, token):
        return dict(
            cluster_id=cluster,
            prefix=prefix,
            token_sha256=hashlib.sha256(token.encode()).hexdigest(),
            owner_principal_id=7,
            namespace="gpustack-default",
        )

    a, b = secrets.token_hex(32), secrets.token_hex(32)
    first = policy(11, "cm-alpha-", a)
    second = policy(12, "cm-bravo-", b)
    path.write_text(json.dumps(first))
    original = server.authorize(client(a))
    extra = path.with_name("ssh-pools.json")
    extra.write_text(json.dumps([first, second]))
    # A manual policy never grants access through adjacent files.
    with pytest.raises(PermissionError):
        server.authorize(client(b))
    monkeypatch.setattr(server, "_COMPOSE_POLICY", path)
    assert server.authorize(client(a)) == original
    assert server.authorize(client(b)).cluster_id == 12
    # A standalone Worker ingress may reuse the primary path, never its siblings.
    edge = client(b)
    edge.app = NS(state=NS(instance_resolver=object()))
    with pytest.raises(PermissionError):
        server.authorize(edge)
    with pytest.raises(PermissionError):
        server.authorize(client(secrets.token_hex(32)))
    for invalid in [
        [dict(first, owner_principal_id=8), second],
        [first, dict(second, cluster_id=11)],
        [first, second, dict(second, cluster_id=13, prefix="cm-other-")],
        [first, dict(second, prefix="cm-alpha-extra-")],
        [first, second, {}],
    ]:
        extra.write_text(json.dumps(invalid))
        with pytest.raises((PermissionError, ValueError)):
            server.authorize(client(b))
        assert server.authorize(client(a)) == original
    extra.unlink()
    with pytest.raises(PermissionError):
        server.authorize(client(b))
    assert server.authorize(client(a)) == original


def test_composed_worker_tunnel_revalidates_its_own_pool(
    endpoint, tmp_path, monkeypatch
):
    e = endpoint
    path = tmp_path / "policy.json"
    monkeypatch.setattr(server, "_COMPOSE_POLICY", path)
    extra = path.with_name("ssh-pools.json")
    original = json.loads(path.read_text())
    other_token = secrets.token_hex(32)
    second = dict(
        original,
        cluster_id=8,
        prefix="cm-other-",
        token_sha256=hashlib.sha256(other_token.encode()).hexdigest(),
    )
    with TestClient(e.app, headers=e.headers) as http:
        with http.websocket_connect(PATH) as ws:
            assert ws.receive_json()["ready"]
            extra.write_text(json.dumps([original, second]))
            # The handshake rechecks the policy and the Worker before starting SSH.
            ws.send_bytes(b"start")
            ws.send_bytes(b"primary")
            assert ws.receive_bytes() == b"primary"
        with http.websocket_connect("/v2/gpu-instances/ssh-ready") as ws:
            assert ws.receive_json() == {"ready": True, "clusterId": 3}
        http.headers["authorization"] = "Bearer " + other_token
        with pytest.raises(WebSocketDisconnect):
            with http.websocket_connect(PATH):
                pass
        e.row.cluster_id = 8
        e.row.name = "cm-other-demo"
        e.row.status.node_name = "worker-bravo"
        e.pod["metadata"]["name"] = e.row.name
        e.pod["metadata"]["ownerReferences"][0]["name"] = e.row.name
        e.pod["spec"]["nodeName"] = e.row.status.node_name
        monkeypatch.setenv("GPUSTACK_INSTANCE_SSH_PREFIX", second["prefix"])
        monkeypatch.setenv(
            "GPUSTACK_RUNTIME_KUBERNETES_NODE_NAME", e.row.status.node_name
        )
        with http.websocket_connect("/v2/gpu-instances/ssh-ready") as ws:
            assert ws.receive_json() == {"ready": True, "clusterId": 8}
        with http.websocket_connect(PATH) as ws:
            assert ws.receive_json()["node"] == "worker-bravo"
            ws.send_bytes(b"start")
            ws.send_bytes(b"secondary")
            assert ws.receive_bytes() == b"secondary"
        http.headers.update(e.headers)
        with pytest.raises(WebSocketDisconnect):
            with http.websocket_connect(PATH):
                pass
        http.headers["authorization"] = "Bearer " + other_token
        extra.unlink()
        with pytest.raises(WebSocketDisconnect):
            with http.websocket_connect("/v2/gpu-instances/ssh-ready"):
                pass

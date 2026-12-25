"""Dedicated ingress for a Kubernetes Worker pool on an unmodified GPUStack host.

The upstream server authenticates every Worker WebSocket. Only frames for
sessions opened by this process terminate here. The installed server continues
to own the normal Worker protocol, scheduling and inference traffic.
"""

import hashlib
import json
import logging
import os
import re
import secrets
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Optional
from uuid import UUID

import aiohttp
from fastapi import FastAPI, HTTPException, Request, WebSocket
from fastapi.routing import APIRoute
from starlette.responses import Response, StreamingResponse
from starlette.routing import Match
from yarl import URL

from gpustack.logging import setup_logging
from gpustack.routes.instance_ssh import TunnelPolicy, router, target_for
from gpustack.routes.routes import SYSTEM_ROUTES, api_router
from gpustack.schemas.gpu_instances import GPUInstance, GPUInstancePublic
from gpustack.websocket_proxy.connection_manager import ConnectionManager
from gpustack.websocket_proxy.instance_stream import run_until_closed
from gpustack.websocket_proxy.message import PROTOCOL_VERSION, BinaryType, parse_message

logger = logging.getLogger(__name__)
ORIGIN = "http://127.0.0.1:80"
WORKER_METHODS = sorted({method for method, _ in SYSTEM_ROUTES})
WORKER_HEADERS = {
    ("DELETE", "/v2/model-instances/{instance_id}/port-reservations"): (
        "X-Claim-Token",
    ),
    ("PUT", "/v2/models/{id}"): (
        "X-GPUStack-Expected-Configuration-Fingerprint",
        "X-GPUStack-Expected-Updated-At",
    ),
    ("POST", "/v2/traces/otlp"): ("Content-Type", "Content-Encoding"),
}
MAX_BODY = 8 * 1024 * 1024
EXCHANGE = (BinaryType.CONNECT_RESPONSE, BinaryType.DATA, BinaryType.DISCONNECT)


def _policy():
    return TunnelPolicy.model_validate_json(
        Path(os.environ["GPUSTACK_INSTANCE_SSH_POLICY_FILE"]).read_bytes()
    )


def _bearer(request):
    values = request.headers.getlist("authorization")
    if len(values) != 1 or not re.fullmatch(
        r"Bearer [a-zA-Z0-9_.-]{20,256}", values[0]
    ):
        raise PermissionError()
    return values[0]


def _source(request, expected):
    return (
        request.client is not None
        and request.client.host in expected
        and "origin" not in request.headers
        and request.scope["raw_path"] == request.scope["path"].encode()
    )


async def _get(state, path, params=None, auth=None):
    # Only called with trusted routes. Do not propagate arbitrary incoming headers.
    if auth is None:
        auth = "Bearer " + Path("/keys/management").read_text().strip()
    async with state.upstream.get(
        ORIGIN + path,
        params=params,
        headers={"Authorization": auth},
        allow_redirects=False,
        timeout=aiohttp.ClientTimeout(total=5),
    ) as response:
        if response.status != 200:
            raise PermissionError()
        return await response.json()


def _matches_route(state, name, row):
    ip = state.nodes.get(name)
    return (
        bool(ip)
        and row.get("ip") == ip
        and row.get("advertise_address") in (None, "", ip)
        and row.get("proxy_mode") == "tunnel"
    )


def _member(state, row, policy):
    return (
        row["cluster_id"] == policy.cluster_id
        and row["owner_principal_id"] == policy.owner_principal_id
        and row.get("deleted_at") is None
        and _matches_route(state, row["name"], row)
    )


async def _worker(state, auth):
    # Worker ownership and the local policy can change without a token rotation.
    rows = await _get(state, "/v2/workers", {"me": "true"}, auth)
    (row,) = rows["items"]
    if row.get("me") is not True or not _member(
        state, row, getattr(state, "instance_ssh_policy", _policy)()
    ):
        raise PermissionError()
    return row


async def _resolve(ws, policy, instance_id: Optional[int]):
    state = ws.app.state
    if not _source(ws, state.private):
        raise PermissionError()
    target = None
    if instance_id is not None:
        row = GPUInstancePublic.model_validate(
            await _get(state, f"/v2/gpu-instances/{instance_id}")
        )
        if row.id != instance_id:
            raise PermissionError()
        # Apply the same GPUInstance.is_ready() checks as the embedded route.
        target = target_for(GPUInstance.model_validate(row), policy)
    for node, (uid, manager) in list(state.links.items()):
        if target and node != target.pod["node"]:
            continue
        rows = await _get(
            state,
            "/v2/workers",
            {"cluster_id": policy.cluster_id, "name": node, "uuid": str(uid)},
        )
        if len(rows["items"]) != 1:
            continue
        peer = rows["items"][0]
        if (
            _member(state, peer, policy)
            and peer["name"] == node
            and peer.get("state") == "ready"
            and peer.get("unreachable") is False
            and state.links.get(node) == (uid, manager)
        ):
            return manager, target
    raise PermissionError()


@asynccontextmanager
async def _lifespan(app):
    setup_logging()
    state = app.state
    state.nodes = json.loads(os.environ["INSTANCE_NODES"])
    state.private = {os.environ["INSTANCE_GATEWAY_SOURCE"]}
    state.public = set(os.environ["WORKER_SOURCES"].split(","))
    state.registration = Path("/keys/registration.sha256").read_text().strip()
    if not re.fullmatch(
        "[a-f0-9]{64}", state.registration
    ) or not state.private.isdisjoint(state.public):
        raise RuntimeError("Invalid Worker ingress policy")
    _policy()
    state.links = {}
    state.instance_resolver = _resolve
    async with aiohttp.ClientSession(
        trust_env=False,
        timeout=aiohttp.ClientTimeout(total=None, connect=5),
        headers={"Accept-Encoding": "identity"},
        connector=aiohttp.TCPConnector(limit=96),
    ) as upstream:
        state.upstream = upstream
        yield


app = FastAPI(lifespan=_lifespan, docs_url=None, redoc_url=None, openapi_url=None)
app.include_router(router, prefix="/v2/gpu-instances")


async def _body(request):
    buf = bytearray()
    async for chunk in request.stream():
        buf.extend(chunk)
        if len(buf) > MAX_BODY:
            raise HTTPException(413)
    return bytes(buf)


def _registration(state, auth, body):
    if not secrets.compare_digest(
        hashlib.sha256(auth[7:].encode()).hexdigest(), state.registration
    ):
        raise PermissionError()
    row = json.loads(body)
    if not _matches_route(state, row["name"], row):
        raise PermissionError()


def _worker_route(method: str, path: str) -> str:
    """Use the installed Server's first matching endpoint and Worker permission."""
    scope = {"type": "http", "method": method, "path": path}
    for route in api_router.routes:
        if not isinstance(route, APIRoute):
            continue
        match, child = route.matches(scope)
        if match != Match.FULL:
            continue
        if (method, route.endpoint) not in SYSTEM_ROUTES:
            break
        # FastAPI checks integer IDs after dispatch. Keep path segments safe
        # for the outgoing URL before forwarding to the upstream handler.
        for key, value in child["path_params"].items():
            pattern = r"[a-zA-Z0-9_.+~-]+" if key == "backend_name" else r"[0-9]+"
            if value in (".", "..") or not re.fullmatch(pattern, value):
                raise PermissionError()
        return route.path
    raise PermissionError()


async def _headers(state, request, body):
    path = request.scope["path"]
    if path == "/version" and request.method == "GET":
        return {}
    template = _worker_route(request.method, path)
    auth = _bearer(request)
    if path == "/v2/workers" and request.method == "POST":
        _registration(state, auth, body)
    else:
        worker = await _worker(state, auth)
        if path == "/v2/worker-status" and not _matches_route(
            state, worker["name"], json.loads(body)
        ):
            raise PermissionError()
    headers = {
        "Authorization": auth,
        "Accept": request.headers.get("accept", "*/*"),
        "Content-Type": "application/json",
    }
    for name in WORKER_HEADERS.get((request.method, template), ()):
        values = request.headers.getlist(name)
        if len(values) > 1:
            raise PermissionError()
        if values:
            headers[name] = values[0]
    return headers


@app.api_route("/{rest:path}", methods=WORKER_METHODS)
async def forward(request: Request) -> Response:
    """Forward allowlisted Worker calls to the local GPUStack API."""
    state = request.app.state
    if not _source(request, state.public):
        raise HTTPException(404)
    body = await _body(request)
    try:
        headers = await _headers(state, request, body)
    except Exception as e:
        logger.warning("Worker request rejected (%s)", type(e).__name__)
        raise HTTPException(404) from None
    path = request.scope["path"]
    target = URL(ORIGIN + path).with_query(list(request.query_params.multi_items()))
    try:
        response = await state.upstream.request(
            request.method,
            target,
            data=body or None,
            headers=headers,
            allow_redirects=False,
        )
    except aiohttp.ClientError:
        raise HTTPException(502) from None
    if 300 <= response.status < 400:
        response.close()
        return Response(status_code=502)

    async def stream():
        try:
            async for chunk in response.content.iter_any():
                yield chunk
        finally:
            response.close()

    return StreamingResponse(
        stream(),
        status_code=response.status,
        headers={
            "content-type": response.headers.get("content-type", "application/json"),
            "cache-control": "no-store",
        },
    )


async def _from_server(ws, upstream):
    async for msg in upstream:
        if msg.type != aiohttp.WSMsgType.BINARY:
            return
        await ws.send_bytes(msg.data)


async def _from_worker(ws, upstream, manager):
    while data := await ws.receive_bytes():
        # Use the session UUID in the v1 binary header. For other sessions
        # forward the original frame byte-for-byte, without unpacking it.
        if len(data) >= 18 and data[0] == PROTOCOL_VERSION and data[1] in EXCHANGE:
            if manager.get_connection(UUID(bytes=data[2:18])) is not None:
                await manager.dispatch(parse_message(data))
                continue
        await upstream.send_bytes(data)


async def _link(ws, state, auth, worker):
    uid = UUID(ws.headers["x-client-id"])
    node = worker["name"]
    cidrs = ws.headers["x-cidrs"]
    if cidrs != state.nodes[node] + "/32":
        raise PermissionError()
    headers = {"Authorization": auth, "X-Client-ID": str(uid), "X-CIDRs": cidrs}
    async with state.upstream.ws_connect(
        "ws://127.0.0.1:80/connect", headers=headers, max_msg_size=2**20
    ) as upstream:
        # GPUStack authenticates the bearer and checks the X-Client-ID against
        # its worker_uuid before it accepts this connection.
        await ws.accept()
        manager = ConnectionManager(ws)
        previous = state.links.get(node)
        if previous is not None:
            previous[1].retire_instance_sessions()
        state.links[node] = (uid, manager)
        logger.info("Worker connected: %s", node)
        try:
            await run_until_closed(
                _from_worker(ws, upstream, manager), _from_server(ws, upstream)
            )
        finally:
            if state.links.get(node) == (uid, manager):
                del state.links[node]
            await manager.close_instance_sessions()
            logger.info("Worker disconnected: %s", node)


@app.websocket("/connect")
async def connect(ws: WebSocket) -> None:
    """Bind one incoming Worker link to the upstream authenticated connection."""
    state = ws.app.state
    try:
        if not _source(ws, state.public) or ws.query_params:
            raise PermissionError()
        auth = _bearer(ws)
        worker = await _worker(state, auth)
        await _link(ws, state, auth, worker)
    except Exception as exc:
        logger.warning("Worker connection closed (%s)", type(exc).__name__)
    finally:
        try:
            await ws.close()
        except Exception:
            pass

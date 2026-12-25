"""Serve independent Kubernetes Worker pools behind one trusted ASGI listener."""

import hashlib
import os
import re
from contextlib import AsyncExitStack, asynccontextmanager
from ipaddress import IPv4Address
from pathlib import Path
from typing import Dict, List

import aiohttp
from fastapi import FastAPI
from pydantic import BaseModel, ConfigDict, Field
from starlette.datastructures import Headers
from starlette.responses import Response
from starlette.types import Receive, Scope, Send

from gpustack.logging import setup_logging
from gpustack.routes.instance_ssh import TunnelPolicy
from gpustack.websocket_proxy import instance_edge as edge


class Pool(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    cluster: int = Field(gt=0)
    nodes: Dict[str, str] = Field(min_length=1)
    sources: List[str] = Field(min_length=1)

    def directory(self) -> Path:
        return Path("/keys") / str(self.cluster)


class Settings(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    gateway: str
    pools: List[Pool] = Field(min_length=1, max_length=16)


def _child(pool: Pool, gateway: str) -> FastAPI:
    child = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)
    child.include_router(edge.router, prefix="/v2/gpu-instances")
    child.add_api_route("/{rest:path}", edge.forward, methods=edge.WORKER_METHODS)
    child.add_api_websocket_route("/connect", edge.connect)
    state = child.state
    path = pool.directory() / "policy.json"
    initial = TunnelPolicy.model_validate_json(path.read_bytes())

    def policy():
        current = TunnelPolicy.model_validate_json(path.read_bytes())
        if current != initial:
            raise PermissionError("Reload the ingress after a pool policy change")
        return current

    state.instance_ssh_policy = policy
    state.private = {gateway}
    state.nodes = pool.nodes
    state.public = set(pool.sources)
    state.registration = (pool.directory() / "registration.sha256").read_text().strip()
    state.links = {}
    state.link_slots = {node: edge.WorkerSlot() for node in state.nodes}
    state.instance_resolver = edge._resolve
    return child


class SharedIngress:
    """Isolate each pool's membership checks, registration and live links."""

    def __init__(self) -> None:
        self.lifecycle = FastAPI(lifespan=self._lifespan)
        self.workers: Dict[str, FastAPI] = {}
        self.gateways: Dict[str, FastAPI] = {}

    def configure(self, config: Settings) -> None:
        gateway = str(IPv4Address(config.gateway))
        workers, gateways = {}, {}
        routes = set()
        ids, credentials, prefixes, nodes = set(), set(), set(), set()
        for pool in config.pools:
            child = _child(pool, gateway)
            state = child.state
            policy = state.instance_ssh_policy()
            if (
                policy.cluster_id != pool.cluster
                or pool.cluster in ids
                or nodes.intersection(state.nodes)
                or not re.fullmatch("[a-f0-9]{64}", state.registration)
                or state.registration == policy.token_sha256
                or credentials.intersection((state.registration, policy.token_sha256))
                or any(
                    p.startswith(policy.prefix) or policy.prefix.startswith(p)
                    for p in prefixes
                )
            ):
                raise ValueError("Conflicting instance pool identity")
            # The upstream server has one /32 route registry across all pools.
            for address in state.nodes.values():
                route = IPv4Address(address)
                if route in routes:
                    raise ValueError("Duplicate Worker host route")
                routes.add(route)
            for addr in pool.sources:
                source = str(IPv4Address(addr))
                if source == gateway or source in workers:
                    raise ValueError("Ambiguous ingress source")
                workers[source] = child
            ids.add(pool.cluster)
            nodes.update(state.nodes)
            credentials.update((state.registration, policy.token_sha256))
            prefixes.add(policy.prefix)
            gateways[policy.token_sha256] = child
        self.workers, self.gateways, self.gateway = workers, gateways, gateway

    @asynccontextmanager
    async def _lifespan(self, app):
        setup_logging()
        path = Path(os.environ["GPUSTACK_INSTANCE_POOLS_FILE"])
        self.configure(Settings.model_validate_json(path.read_bytes()))
        async with AsyncExitStack() as stack:
            for child in self.gateways.values():
                child.state.upstream = await stack.enter_async_context(
                    aiohttp.ClientSession(
                        trust_env=False,
                        timeout=aiohttp.ClientTimeout(total=None, connect=5),
                        headers={"Accept-Encoding": "identity"},
                        connector=aiohttp.TCPConnector(limit=96),
                    )
                )
            yield

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "lifespan":
            await self.lifecycle(scope, receive, send)
            return
        peer = (scope.get("client") or ("",))[0]
        worker_route = scope["type"] == "http" or scope["path"] == "/connect"
        child = self.workers.get(peer) if worker_route else None
        if not worker_route and peer == self.gateway:
            auth = Headers(scope=scope).getlist("authorization")
            if len(auth) == 1 and re.fullmatch(r"Bearer [a-f0-9]{64}", auth[0]):
                digest = hashlib.sha256(auth[0][7:].encode()).hexdigest()
                child = self.gateways.get(digest)
        if child is not None:
            # The child rechecks the live policy, upstream owner and actual target.
            await child(scope, receive, send)
        elif scope["type"] == "websocket":
            await send({"type": "websocket.close", "code": 1008})
        else:
            await Response(status_code=404)(scope, receive, send)


app = SharedIngress()

"""Private Worker tunnel for the colocated instance gateway. Disabled by default."""

import asyncio
import hashlib
import json
import logging
import os
import re
import secrets
from pathlib import Path
from typing import Dict, List, NamedTuple, Optional, Tuple
from uuid import UUID

from fastapi import APIRouter, WebSocket, WebSocketDisconnect
from pydantic import BaseModel, ConfigDict, Field, TypeAdapter
from sqlmodel import select

from gpustack.schemas.gpu_instances import GPUInstance
from gpustack.schemas.workers import Worker, WorkerStateEnum
from gpustack.schemas.config import ModelInstanceProxyModeEnum
from gpustack.server.db import async_session
from gpustack.fork.connection_manager import ConnectionManager
from gpustack.websocket_proxy.instance_stream import (
    CLOSE_TIMEOUT,
    HANDSHAKE_TIMEOUT,
    LOOKUP_TIMEOUT,
    MAX_CHUNK,
    RECHECK_TIMEOUT,
    instance_stream,
    run_until_closed,
)

router = APIRouter()
logger = logging.getLogger(__name__)
REVALIDATE_INTERVAL = 8.0


class TunnelPolicy(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    token_sha256: str = Field(pattern=r"^[a-f0-9]{64}$")
    cluster_id: int = Field(gt=0)
    owner_principal_id: int = Field(gt=0)
    namespace: str = Field(pattern=r"^[a-z0-9][-a-z0-9]{1,61}[a-z0-9]$")
    prefix: str = Field(pattern=r"^[a-z][a-z0-9-]{6,24}-$")


_COMPOSE_POLICY = Path("/run/cm-policy/ssh.json")
_policies = TypeAdapter(List[TunnelPolicy])


def _embedded_policy(ws: WebSocket) -> bool:
    state = getattr(getattr(ws, "app", None), "state", None)
    return (
        os.getenv("GPUSTACK_INSTANCE_SSH_POLICY_FILE") == str(_COMPOSE_POLICY)
        and getattr(state, "instance_resolver", None) is None
        and getattr(state, "instance_ssh_policy", None) is None
    )


def _file_policy(ws: WebSocket, path: Path, digest: str) -> TunnelPolicy:
    """Only the integrated, read-only policy volume supports extra pools."""
    primary = TunnelPolicy.model_validate_json(path.read_bytes())
    if not _embedded_policy(ws) or secrets.compare_digest(primary.token_sha256, digest):
        return primary
    try:
        raw = path.with_name("ssh-pools.json").read_bytes()
    except FileNotFoundError:
        raise PermissionError() from None
    policies = _policies.validate_json(raw)
    if not 2 <= len(policies) <= 16 or policies[0] != primary:
        raise PermissionError()
    ids, tokens, prefixes = set(), set(), set()
    selected = None
    for policy in policies:
        if (
            policy.cluster_id in ids
            or policy.token_sha256 in tokens
            or any(
                p.startswith(policy.prefix) or policy.prefix.startswith(p)
                for p in prefixes
            )
        ):
            raise PermissionError()
        ids.add(policy.cluster_id)
        tokens.add(policy.token_sha256)
        prefixes.add(policy.prefix)
        if secrets.compare_digest(policy.token_sha256, digest):
            selected = policy
    if selected is None:
        raise PermissionError()
    return selected


class TunnelTarget(NamedTuple):
    """Keep the managed key reference local for revalidation across a session."""

    pod: Dict[str, str]
    key_name: str


def authorize(ws: WebSocket) -> TunnelPolicy:
    """Authenticate the private gateway against its current on-disk policy."""
    state = getattr(getattr(ws, "app", None), "state", None)
    load_policy = getattr(state, "instance_ssh_policy", None)
    path = os.getenv("GPUSTACK_INSTANCE_SSH_POLICY_FILE")
    if (not load_policy and not path) or "origin" in ws.headers or ws.query_params:
        raise PermissionError()
    values = ws.headers.getlist("authorization")
    if len(values) != 1 or not re.fullmatch(r"Bearer [a-f0-9]{64}", values[0]):
        raise PermissionError()
    digest = hashlib.sha256(values[0][7:].encode()).hexdigest()
    policy = load_policy() if load_policy else _file_policy(ws, Path(path), digest)
    if not secrets.compare_digest(policy.token_sha256, digest):
        raise PermissionError()
    return policy


def target_for(instance: GPUInstance, policy: TunnelPolicy) -> TunnelTarget:
    """Restrict targets to ready instances with one platform-managed SSH key."""
    status = instance.status
    if (
        instance.cluster_id != policy.cluster_id
        or instance.owner_principal_id != policy.owner_principal_id
        or instance.deleted_at is not None
        or not instance.name.startswith(policy.prefix)
        or status is None
        or not instance.is_ready()
        or status.namespace != policy.namespace
        or not status.node_name
        or not status.pod_ips
        or not instance.spec.ssh_public_keys
        or len(instance.spec.ssh_public_keys) != 1
        or not re.fullmatch(r"cm-[0-9a-f]{32}", instance.spec.ssh_public_keys[0].name)
    ):
        raise PermissionError()
    pod = dict(
        name=instance.name,
        node=status.node_name,
        namespace=status.namespace,
        ip=status.pod_ips[0].ip,
        image=instance.spec.image,
    )
    return TunnelTarget(pod, instance.spec.ssh_public_keys[0].name)


async def resolve(
    ws: WebSocket, policy: TunnelPolicy, instance_id: Optional[int]
) -> Tuple[ConnectionManager, Optional[TunnelTarget]]:
    """Resolve a policy-scoped instance to its authenticated local Worker link."""
    if instance_id is not None and instance_id <= 0:
        raise PermissionError()
    # Standalone Worker ingress uses the Server API and has no database access.
    upstream = getattr(ws.app.state, "instance_resolver", None)
    if upstream is not None:
        return await upstream(ws, policy, instance_id)
    # Release the database session before starting a long-lived stream.
    managers = ws.app.state.message_server_handler.connection_managers
    async with async_session() as db:
        workers = select(Worker).where(
            Worker.deleted_at.is_(None),
            Worker.cluster_id == policy.cluster_id,
            Worker.owner_principal_id == policy.owner_principal_id,
            Worker.state == WorkerStateEnum.READY,
            Worker.unreachable.is_(False),
            Worker.proxy_mode == ModelInstanceProxyModeEnum.TUNNEL,
        )
        target = None
        if instance_id is not None:
            query = select(GPUInstance).where(
                GPUInstance.id == instance_id,
                GPUInstance.cluster_id == policy.cluster_id,
                GPUInstance.owner_principal_id == policy.owner_principal_id,
                GPUInstance.deleted_at.is_(None),
            )
            row = (await db.exec(query)).one_or_none()
            if row is None:
                raise PermissionError()
            target = target_for(row, policy)
            workers = workers.where(Worker.name == target.pod["node"])
        for worker in (await db.exec(workers)).all():
            try:
                uid = UUID(worker.worker_uuid)
            except ValueError:
                continue
            manager = managers.get(uid)
            if manager is None or manager.websocket is None:
                continue
            user = manager.websocket.scope.get("user")
            peer = getattr(user, "worker", None)
            if (
                peer is not None
                and peer.id == worker.id
                and peer.worker_uuid == worker.worker_uuid
            ):
                return manager, target
    raise PermissionError()


async def _forward_to_gateway(ws, stream):
    while data := await stream.read():
        await ws.send_bytes(data)


async def _forward_to_worker(ws, stream):
    while data := await ws.receive_bytes():
        if stream.disconnected.is_set():
            # Let the output pump finish sending queued data after Worker EOF.
            await stream.wait_closed()
            return
        if len(data) > MAX_CHUNK:
            raise PermissionError()
        await stream.write(data)


async def _check_current(ws, manager, target, policy, instance_id):
    if authorize(ws) != policy or await resolve(ws, policy, instance_id) != (
        manager,
        target,
    ):
        raise PermissionError()


async def _revalidate(ws, manager, target, policy, instance_id):
    while True:
        await asyncio.sleep(REVALIDATE_INTERVAL)
        # A stalled lookup must end this session just like a failed identity check.
        async with asyncio.timeout(RECHECK_TIMEOUT):
            await _check_current(ws, manager, target, policy, instance_id)


async def _serve(ws: WebSocket, instance_id: Optional[int]) -> None:
    close_code = 1000
    try:
        policy = authorize(ws)
        async with asyncio.timeout(LOOKUP_TIMEOUT):
            manager, target = await resolve(ws, policy, instance_id)
        await ws.accept()
        async with instance_stream(manager) as stream:
            if instance_id is None:
                hello = {"ready": True}
                if _embedded_policy(ws):
                    hello["clusterId"] = policy.cluster_id
                await ws.send_json(hello)
                return
            async with asyncio.timeout(HANDSHAKE_TIMEOUT):
                await stream.write(json.dumps(target.pod).encode())
                hello = json.loads(await stream.read(timeout=HANDSHAKE_TIMEOUT))
            if hello.get("ready") is not True or any(
                hello.get(k) != v for k, v in target.pod.items()
            ):
                raise PermissionError()
            async with asyncio.timeout(HANDSHAKE_TIMEOUT):
                await ws.send_json(hello)
                if await ws.receive_bytes() != b"start":
                    return
            async with asyncio.timeout(RECHECK_TIMEOUT):
                await _check_current(ws, manager, target, policy, instance_id)
                await stream.write(b"start")
            await run_until_closed(
                _forward_to_gateway(ws, stream),
                _forward_to_worker(ws, stream),
                _revalidate(ws, manager, target, policy, instance_id),
                stream.wait_closed(),
            )
    except WebSocketDisconnect:
        pass
    except Exception as exc:
        close_code = 1008
        # Validation exceptions may contain the input. Only emit the class.
        logger.debug("Instance channel closed (%s)", type(exc).__name__)
    finally:
        try:
            async with asyncio.timeout(CLOSE_TIMEOUT):
                await ws.close(code=close_code)
        except (WebSocketDisconnect, RuntimeError, OSError):
            pass


@router.websocket("/ssh-ready")
async def ssh_ready(websocket: WebSocket) -> None:
    """Probe an authenticated Worker channel without opening a Pod connection."""
    await _serve(websocket, None)


@router.websocket("/{instance_id}/ssh-tunnel")
async def ssh_tunnel(websocket: WebSocket, instance_id: int) -> None:
    """Bridge one authorized instance after the gateway validates its identity."""
    await _serve(websocket, instance_id)

"""Resolve an instance on this node and bridge only its authenticated SSH endpoint."""

import asyncio
import ipaddress
import json
import os
import re
from typing import Any, Dict

import aiohttp

from gpustack.routes.worker.cluster_proxy import _read_token, _resolve_kube_target
from gpustack.websocket_proxy.instance_stream import (
    CLOSE_TIMEOUT,
    HANDSHAKE_TIMEOUT,
    InstanceStream,
    MAX_CHUNK,
    START_TIMEOUT,
    run_until_closed,
)

POD_NETWORKS = tuple(
    ipaddress.ip_network(cidr)
    for cidr in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "fc00::/7")
)
SSH_IMAGE = "quay.io/gpustack/ssh-server:v1.4.0"


def check_target(target: Dict[str, str]) -> None:
    """Validate the namespace, name, node and private Pod address before lookup."""
    prefix = os.getenv("GPUSTACK_INSTANCE_SSH_PREFIX", "")
    if (
        not re.fullmatch(r"[a-z][a-z0-9-]{6,24}-", prefix)
        or not re.fullmatch(r"[a-z0-9][-a-z0-9]{1,61}[a-z0-9]", target["name"])
        or not target["name"].startswith(prefix)
        or not re.fullmatch(r"[a-z0-9][-a-z0-9]{1,61}[a-z0-9]", target["namespace"])
        or target["namespace"] != os.getenv("GPUSTACK_INSTANCE_SSH_NAMESPACE")
        or not target["node"]
        or target["node"] != os.getenv("GPUSTACK_RUNTIME_KUBERNETES_NODE_NAME")
    ):
        raise PermissionError()
    addr = ipaddress.ip_address(target["ip"])
    if not any(addr in subnet for subnet in POD_NETWORKS):
        raise PermissionError()


def pod_identity(target: Dict[str, str], pod: Dict[str, Any]) -> Dict[str, Any]:
    """Return only verified identity fields. Never forward arbitrary Pod contents."""
    check_target(target)
    meta, spec, status = pod["metadata"], pod["spec"], pod["status"]
    labels = meta["labels"]
    (controller,) = [o for o in meta["ownerReferences"] if o.get("controller") is True]
    if (
        meta["name"] != target["name"]
        or meta["namespace"] != target["namespace"]
        or meta.get("deletionTimestamp")
        or not meta["uid"]
        or labels["resource.gpustack.ai/type"] != "instances"
        or controller["kind"] != "Instance"
        or controller["apiVersion"]
        not in ("worker.gpustack.ai/v1alpha1", "worker.gpustack.ai/v1")
        or controller["name"] != meta["name"]
        or not controller["uid"]
        or controller["uid"] != labels["app.kubernetes.io/part-of"]
        or spec.get("hostNetwork")
        or spec["nodeName"] != target["node"]
        or status["phase"] != "Running"
        or status["podIP"] != target["ip"]
        or not any(
            c["type"] == "Ready" and c["status"] == "True" for c in status["conditions"]
        )
    ):
        raise PermissionError()
    images = {c["name"]: c["image"] for c in spec["containers"]}
    if images.get("sshd") != SSH_IMAGE or images["main"] != target["image"]:
        raise PermissionError()
    (term,) = [
        c["state"]["terminated"]
        for c in status["initContainerStatuses"]
        if c["name"] == "cm-ssh-identity"
    ]
    key = term["message"].strip()
    if term["exitCode"] != 0 or not re.fullmatch(r"ssh-ed25519 [A-Za-z0-9+/]{68}", key):
        raise PermissionError()
    limits = spec["resources"]["limits"]
    return {
        "ready": True,
        "name": meta["name"],
        "namespace": meta["namespace"],
        "uid": meta["uid"],
        "node": spec["nodeName"],
        "ip": status["podIP"],
        "hostKey": key,
        "image": images["main"],
        "cpu": limits["cpu"],
        "memory": limits["memory"],
    }


async def _observe(
    client: aiohttp.ClientSession, target: Dict[str, str]
) -> Dict[str, Any]:
    root, _ = _resolve_kube_target()
    url = f"{root}/api/v1/namespaces/{target['namespace']}/pods/{target['name']}"
    async with client.get(
        url, headers={"Authorization": f"Bearer {_read_token()}"}, allow_redirects=False
    ) as res:
        if res.status != 200:
            raise PermissionError()
        return pod_identity(target, await res.json())


async def _watch(client, target, original):
    while True:
        await asyncio.sleep(8)
        if await _observe(client, target) != original:
            raise PermissionError()


async def _to_pod(channel, writer):
    while data := await channel.read():
        writer.write(data)
        await writer.drain()


async def _from_pod(channel, reader):
    while data := await reader.read(MAX_CHUNK):
        await channel.write(data)


async def _open_ssh(ip: str):
    return await asyncio.wait_for(asyncio.open_connection(ip, 22), timeout=4)


async def serve_instance(channel: InstanceStream) -> None:
    """Attest the Pod, await gateway approval and bridge its SSH sidecar."""
    target = json.loads(await channel.read(timeout=HANDSHAKE_TIMEOUT))
    check_target(target)
    _, tls = _resolve_kube_target()
    async with aiohttp.ClientSession(
        connector=aiohttp.TCPConnector(ssl=tls), timeout=aiohttp.ClientTimeout(total=4)
    ) as client:
        hello = await _observe(client, target)
        async with asyncio.timeout(HANDSHAKE_TIMEOUT):
            await channel.write(json.dumps(hello).encode())
        if await channel.read(timeout=START_TIMEOUT) != b"start":
            return
        if await _observe(client, target) != hello:
            raise PermissionError()
        if channel.closed:
            return
        reader, writer = await _open_ssh(hello["ip"])
        try:
            await run_until_closed(
                _to_pod(channel, writer),
                _from_pod(channel, reader),
                _watch(client, target, hello),
                channel.wait_closed(),
            )
        finally:
            writer.close()
            try:
                async with asyncio.timeout(CLOSE_TIMEOUT):
                    await writer.wait_closed()
            except TimeoutError:
                writer.transport.abort()

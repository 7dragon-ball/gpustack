"""Check both ingress modes against the installed GPUStack Worker API."""

import gzip
import hashlib
import json
import re
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from fastapi.routing import APIRoute
from fastapi.testclient import TestClient

from gpustack.routes.routes import SYSTEM_ROUTES, api_router
from gpustack.websocket_proxy import instance_edge as edge
from gpustack.websocket_proxy.instance_pools import Pool, Settings, SharedIngress

WORKER = dict(name="w1", ip="10.0.0.6", proxy_mode="tunnel")
REGISTRATION = "r" * 32
AUTH = "Bearer " + "w" * 32
ROUTES = {
    (method, route.path)
    for route in api_router.routes
    if isinstance(route, APIRoute)
    for method in route.methods
    if (method, route.endpoint) in SYSTEM_ROUTES
}


@pytest.fixture(params=["single", "shared"])
def ingress(request, tmp_path, monkeypatch):
    policy = edge.TunnelPolicy(
        cluster_id=3,
        owner_principal_id=4,
        namespace="default",
        prefix="cm-test-",
        token_sha256="a" * 64,
    )
    digest = hashlib.sha256(REGISTRATION.encode()).hexdigest()
    source = "10.0.0.6"
    nodes = {"w1": source}
    if request.param == "shared":
        monkeypatch.setattr(Pool, "directory", lambda p: tmp_path)
        (tmp_path / "policy.json").write_text(policy.model_dump_json())
        (tmp_path / "registration.sha256").write_text(digest)
        pool = Pool(cluster=3, nodes=nodes, sources=[source])
        app = SharedIngress()
        app.configure(Settings(gateway="10.0.0.2", pools=[pool]))
        state = app.workers[source].state
    else:
        app = edge.app
        state = NS(
            public={source},
            nodes=nodes,
            registration=digest,
            instance_ssh_policy=lambda: policy,
        )
        monkeypatch.setattr(app, "state", state)

    async def chunks():
        yield b"accepted"

    response = NS(status=202, headers={}, content=NS(iter_any=chunks), close=Mock())
    state.upstream = NS(request=AsyncMock(return_value=response))
    row = dict(WORKER, me=True, cluster_id=3, owner_principal_id=4)
    lookup = AsyncMock(return_value={"items": [row]})
    monkeypatch.setattr(edge, "_get", lookup)
    # The fixture supplies the lifespan's policy and an isolated upstream.
    client = TestClient(app, client=(source, 5000), headers={"Authorization": AUTH})
    try:
        yield client, state.upstream.request, row
    finally:
        client.close()


def test_worker_methods_and_paths(ingress):
    client, forward, _ = ingress
    assert ("PUT", "/v2/model-instances/{id}/workload-report") in ROUTES
    assert ("PATCH", "/v2/benchmarks/{id}/state") in ROUTES
    rejected = []
    for method, template in sorted(ROUTES):
        path = re.sub(r"\{(?:instance_)?id\}", "7", template).replace(
            "{backend_name}", "llama.cpp"
        )
        headers = {}
        data = (
            json.dumps(WORKER).encode() if method in {"PUT", "POST", "PATCH"} else b""
        )
        if (method, path) == ("POST", "/v2/workers"):
            headers["Authorization"] = "Bearer " + REGISTRATION
        if method == "DELETE" and path.endswith("/port-reservations"):
            headers["X-Claim-Token"] = str(uuid4())
        if path == "/v2/traces/otlp":
            headers["Content-Type"] = "application/x-protobuf"
            headers["Content-Encoding"] = "gzip"
            data = gzip.compress(b"\x0a\x00")
        result = client.request(method, path, headers=headers, content=data)
        if result.status_code != 202:
            rejected.append((method, path, result.status_code))
            continue
        assert result.content == b"accepted"
        sent = forward.await_args
        assert sent.args[0] == method and sent.args[1].path == path
        assert sent.kwargs["data"] == (data or None)
        assert sent.kwargs["headers"]["Authorization"] == headers.get(
            "Authorization", AUTH
        )
        assert headers.items() <= sent.kwargs["headers"].items()
    assert not rejected
    assert forward.await_count == len(ROUTES)


def test_worker_specific_headers_and_watch_query(ingress):
    client, forward, _ = ingress
    token = str(uuid4())
    headers = {"X-Claim-Token": token, "X-Forwarded-For": "10.0.0.2", "Cookie": "a=b"}
    assert (
        client.delete(
            "/v2/model-instances/9/port-reservations", headers=headers
        ).status_code
        == 202
    )
    sent = forward.await_args.kwargs["headers"]
    assert sent["X-Claim-Token"] == token
    assert "Cookie" not in sent and "X-Forwarded-For" not in sent
    assert (
        client.get("/v2/models?watch=true&label=a&label=b", headers=headers).status_code
        == 202
    )
    assert forward.await_args.args[1].query.getall("label") == ["a", "b"]
    assert forward.await_args.args[1].query["watch"] == "true"
    assert "X-Claim-Token" not in forward.await_args.kwargs["headers"]
    conditions = {
        "X-GPUStack-Expected-Updated-At": "2026-01-01T00:00:00Z",
        "X-GPUStack-Expected-Configuration-Fingerprint": "f" * 64,
    }
    assert client.put("/v2/models/7", headers=conditions, json={}).status_code == 202
    assert conditions.items() <= forward.await_args.kwargs["headers"].items()


def test_worker_does_not_get_management_or_foreign_pool_access(ingress):
    client, forward, row = ingress
    for method, path in [
        ("GET", "/v2/api-keys"),
        ("DELETE", "/v2/workers/7"),
        ("GET", "/v2/clusters/3/manifests"),
        ("POST", "/v2/models"),
        ("PUT", "/v2/model-instances/7/stop-confirmation"),
        ("GET", "/v2/models/not-numeric"),
        ("GET", "/v2/inference-backends/backend_name/test/other"),
        ("DELETE", "/v2/traces/otlp"),
    ]:
        assert client.request(method, path).status_code in (404, 405)
    for path in (
        "/v2/model-instances/7/pd-execution-config",
        "/v2/model-instances/7/router-launch-config",
    ):
        if ("GET", path.replace("/7/", "/{id}/")) not in ROUTES:
            assert client.get(path).status_code == 404
    if ("POST", "/v2/traces/otlp") not in ROUTES:
        assert client.post("/v2/traces/otlp").status_code == 404
    row["cluster_id"] = 42
    assert (
        client.put("/v2/model-instances/7/workload-report", json={}).status_code == 404
    )
    forward.assert_not_awaited()


def test_reject_ambiguous_worker_headers(ingress):
    client, forward, _ = ingress
    for name, value in (("X-Claim-Token", str(uuid4())), ("Authorization", AUTH)):
        response = client.delete(
            "/v2/model-instances/9/port-reservations", headers=[(name, value)] * 2
        )
        assert response.status_code == 404
    forward.assert_not_awaited()

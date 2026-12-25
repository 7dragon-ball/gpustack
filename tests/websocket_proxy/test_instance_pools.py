"""Shared port, isolated policy, Worker and SSH routing. Runs without a cluster."""

import hashlib
import json
import os
import tempfile
import unittest
from contextlib import asynccontextmanager
from pathlib import Path
from unittest.mock import patch

from fastapi.testclient import TestClient
from starlette.datastructures import Headers
from starlette.websockets import WebSocketDisconnect

from gpustack.websocket_proxy import instance_edge as edge
from gpustack.websocket_proxy.instance_pools import Pool, Settings, SharedIngress


def digest(token):
    return hashlib.sha256(token.encode()).hexdigest()


class SharedIngressTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        root = Path(directory.name)
        self.enterContext(
            patch.object(Pool, "directory", lambda p: root / str(p.cluster))
        )
        pools = []
        self.app = SharedIngress()
        for i in (4, 5):
            folder = root / str(i)
            folder.mkdir()
            (folder / "registration.sha256").write_text(digest(f"reg{i}"))
            (folder / "policy.json").write_text(
                json.dumps(
                    dict(
                        cluster_id=i,
                        token_sha256=digest(str(i) * 64),
                        namespace="gpustack-default",
                        prefix=f"cm-test{i}-",
                        owner_principal_id=1,
                    )
                )
            )
            pools.append(
                Pool(cluster=i, nodes={f"w{i}": f"10.0.0.{i}"}, sources=[f"10.0.0.{i}"])
            )
        self.config = Settings(gateway="192.168.1.3", pools=pools)
        path = root / "pools.json"
        path.write_text(self.config.model_dump_json())
        self.enterContext(
            patch.dict(os.environ, GPUSTACK_INSTANCE_POOLS_FILE=str(path))
        )

    def test_isolation(self):
        self.app.configure(self.config)
        a, b = self.app.workers.values()
        self.assertIsNot(a.state.links, b.state.links)
        self.assertIs(a, self.app.gateways[digest("4" * 64)])
        for app, i in ((a, 4), (b, 5)):
            row = dict(
                name=f"w{i}",
                ip=f"10.0.0.{i}",
                cluster_id=i,
                owner_principal_id=1,
                proxy_mode="tunnel",
            )
            self.assertTrue(
                edge._member(app.state, row, app.state.instance_ssh_policy())
            )
            self.assertFalse(
                edge._member(
                    app.state,
                    dict(row, cluster_id=9 - i),
                    app.state.instance_ssh_policy(),
                )
            )
            edge._registration(app.state, f"Bearer reg{i}", json.dumps(row).encode())
            with self.assertRaises(PermissionError):
                edge._registration(
                    app.state, f"Bearer reg{9 - i}", json.dumps(row).encode()
                )
        (self.config.pools[0].directory() / "policy.json").write_bytes(
            (self.config.pools[1].directory() / "policy.json").read_bytes()
        )
        with self.assertRaises(PermissionError):
            a.state.instance_ssh_policy()

    def test_conflicting_sources(self):
        for ip in ("10.0.0.4", self.config.gateway):
            self.config.pools[1].sources = [ip]
            with self.assertRaises(ValueError):
                self.app.configure(self.config)

    def test_duplicate_worker_host_routes(self):
        for i in (0, 1):
            with self.subTest(pool=i):
                with patch.dict(self.config.pools[i].nodes, another="10.0.0.4"):
                    with self.assertRaisesRegex(ValueError, "Duplicate Worker host"):
                        self.app.configure(self.config)

    def test_credential_reuse(self):
        path = self.config.pools[1].directory() / "registration.sha256"
        for token in ("reg4", "4" * 64, "5" * 64):
            path.write_text(digest(token))
            with self.assertRaises(ValueError):
                self.app.configure(self.config)

    def test_asgi(self):
        test = self

        async def probe(scope, receive, send):
            if scope["type"] != "lifespan":
                scope["client"] = (
                    Headers(scope=scope).get("x-test-peer", "127.0.0.1"),
                    6553,
                )
                if "x-test-duplicate-auth" in Headers(scope=scope):
                    auth = Headers(scope=scope)["authorization"]
                    scope["headers"].append((b"authorization", auth.encode()))
            await test.app(scope, receive, send)

        probed = []

        async def get_workers(state, path, params):
            self.assertEqual(path, "/v2/workers")
            cluster = params["cluster_id"]
            name = f"w{cluster}"
            self.assertEqual(params["name"], name)
            return {
                "items": [
                    dict(
                        name=name,
                        ip=state.nodes[name],
                        cluster_id=cluster,
                        owner_principal_id=1,
                        proxy_mode="tunnel",
                        state="ready",
                        unreachable=False,
                    )
                ]
            }

        @asynccontextmanager
        async def stream(manager):
            probed.append(manager)
            yield

        self.enterContext(patch.object(edge, "_get", get_workers))
        self.enterContext(patch("gpustack.routes.instance_ssh.instance_stream", stream))
        ready = "/v2/gpu-instances/ssh-ready"
        with TestClient(probe) as c:
            self.assertEqual(c.get("/version").status_code, 404)
            self.assertEqual(
                c.get("/v2/api-keys", headers={"x-test-peer": "10.0.0.5"}).status_code,
                404,
            )
            for i in (4, 5):
                child = self.app.workers[f"10.0.0.{i}"]
                child.state.links[f"w{i}"] = (f"uid{i}", i)
                h = {
                    "x-test-peer": self.config.gateway,
                    "Authorization": "Bearer " + str(i) * 64,
                }
                with c.websocket_connect(ready, headers=h) as ws:
                    self.assertEqual(ws.receive_json(), {"ready": True})
                self.assertEqual(probed[-1], i)
                worker = {
                    "x-test-peer": f"10.0.0.{i}",
                    "X-Forwarded-For": self.config.gateway,
                }
                for path, headers in (
                    (ready, dict(h, Authorization="Bearer " + "a" * 64)),
                    (ready, dict(h, Origin="https://example.invalid")),
                    (ready, {**h, **worker}),
                    (ready, {**h, "x-test-duplicate-auth": "1"}),
                    ("/connect", h),
                ):
                    with self.assertRaises(WebSocketDisconnect):
                        with c.websocket_connect(path, headers=headers):
                            self.fail("unexpected access")
            self.assertEqual(probed, [4, 5])


if __name__ == "__main__":
    unittest.main()

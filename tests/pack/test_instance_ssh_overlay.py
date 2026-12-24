"""Exercise the image's Python installer against an isolated base package."""

import runpy
import subprocess
import sys
from pathlib import Path

from starlette.routing import Match


def test_overlay_preserves_release_routes_and_mounts_private_sockets(tmp_path):
    root = Path(__file__).resolve().parents[2]
    dockerfile = (root / "pack" / "Dockerfile.instance-ssh").read_text()
    installer = dockerfile.split("<<'PY'\n", 1)[1].split("\nPY\n", 1)[0]
    package = tmp_path / "gpustack"
    for name in ("routes", "worker", "websocket_proxy"):
        (package / name).mkdir(parents=True)
    (package / "__init__.py").write_text('__version__ = "v2.3.1"\n')
    routes = package / "routes" / "routes.py"
    base = (
        "from fastapi import APIRouter\n"
        "api_router = APIRouter()\n"
        "versioned_prefix = '/v2'\n"
        "api_router.add_api_route('/release-only', lambda: None)\n"
    )
    routes.write_text(base)

    # No site packages or PYTHONPATH: the installer must see only the fixture.
    subprocess.run(
        [sys.executable, "-ESB", "-", str(root / "gpustack")],
        input=installer,
        text=True,
        cwd=tmp_path,
        check=True,
    )
    assert routes.read_text().startswith(base)
    router = runpy.run_path(str(routes))["api_router"]
    for path in ("/v2/gpu-instances/ssh-ready", "/v2/gpu-instances/7/ssh-tunnel"):
        scope = {"type": "websocket", "path": path}
        assert sum(r.matches(scope)[0] == Match.FULL for r in router.routes) == 1

"""Exercise the image's Python installer against an isolated base package."""

import runpy
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from starlette.routing import Match

HOOKS = {
    "server/app.py": ("message_server", "MessageServerHandler"),
    "worker/worker.py": ("message_client", "MessageClient"),
}
BASE_ROUTES = (
    "from fastapi import APIRouter\n"
    "api_router = APIRouter()\n"
    "versioned_prefix = '/v2'\n"
    "api_router.add_api_route('/release-only', lambda: None)\n"
)

# The v2.3.1 hook is fixed to the release signature. The source build
# has its own cross-replica release and must never be patched a second time.
BASE_WORKERS = """from __future__ import annotations

async def delete_worker(ctx: TenantContextDep, session: SessionDep, id: int):
    worker = await Worker.one_by_id(session, id)
    try:
        soft = worker.external_id is not None
        await WorkerService(session).delete(worker, soft=soft)
    except ConflictException:
        raise
    except Exception as e:
        raise InternalServerErrorException(message=f"Failed to delete worker: {e}")
"""


@pytest.fixture
def package(tmp_path):
    package = tmp_path / "gpustack"
    for name in ("routes", "server", "worker", "websocket_proxy"):
        (package / name).mkdir(parents=True)
    (package / "__init__.py").write_text('__version__ = "v2.3.1"\n')
    (package / "routes/routes.py").write_text(BASE_ROUTES)
    (package / "routes/workers.py").write_text(BASE_WORKERS)
    for path, (module, name) in HOOKS.items():
        (package / path).write_text(
            f"from gpustack.websocket_proxy.{module} import {name}\n"
            f"factory = {name}\n"
        )
    for name in ("connection_manager", "message_client", "message_server"):
        (package / f"websocket_proxy/{name}.py").write_text(f"# vendor {name}\n")
    return package


def install(package):
    root = Path(__file__).resolve().parents[2]
    dockerfile = (root / "pack" / "Dockerfile.instance-ssh").read_text()
    installer = dockerfile.split("<<'PY'\n", 1)[1].split("\nPY\n", 1)[0]
    # Isolate the installer from site packages and PYTHONPATH.
    subprocess.run(
        [sys.executable, "-ESB", "-", str(root / "gpustack")],
        input=installer,
        text=True,
        cwd=package.parent,
        capture_output=True,
        check=True,
    )


def test_overlay_preserves_release_routes_and_mounts_private_sockets(package):
    install(package)
    routes = package / "routes/routes.py"
    assert routes.read_text().startswith(BASE_ROUTES)
    router = runpy.run_path(str(routes))["api_router"]
    for path in ("/v2/gpu-instances/ssh-ready", "/v2/gpu-instances/7/ssh-tunnel"):
        scope = {"type": "websocket", "path": path}
        assert sum(r.matches(scope)[0] == Match.FULL for r in router.routes) == 1
    for path, (module, name) in HOOKS.items():
        factory = runpy.run_path(str(package / path))["factory"]
        assert factory.__module__ == f"gpustack.fork.{module}"
        assert factory.__name__ == name
    for name in ("connection_manager", "message_client", "message_server"):
        vendor = package / f"websocket_proxy/{name}.py"
        assert vendor.read_text() == f"# vendor {name}\n"
        assert (package / f"fork/{name}.py").is_file()


@pytest.mark.parametrize("path", HOOKS)
@pytest.mark.parametrize("copies", [0, 2])
def test_overlay_rejects_changed_hooks_before_writing(package, path, copies):
    hook = package / path
    hook.write_text(hook.read_text() * copies)
    before = {p: p.read_bytes() for p in package.rglob("*.py")}
    with pytest.raises(subprocess.CalledProcessError) as error:
        install(package)
    assert "Unexpected GPUStack import" in error.value.stderr
    assert before == {p: p.read_bytes() for p in package.rglob("*.py")}


@pytest.mark.asyncio
async def test_overlay_releases_captured_uuid_only_after_delete(package):
    install(package)
    uid = uuid4()
    worker = NS(worker_uuid=str(uid), external_id=None)
    handler = NS(release_client=AsyncMock())
    request = NS(app=NS(state=NS(message_server_handler=handler)))

    async def remove(row, soft):
        assert not soft
        handler.release_client.assert_not_awaited()
        row.worker_uuid = None

    service = NS(delete=AsyncMock(side_effect=RuntimeError("busy")))
    delete = runpy.run_path(
        str(package / "routes/workers.py"),
        init_globals={
            "Worker": NS(one_by_id=AsyncMock(return_value=worker)),
            "WorkerService": lambda session: service,
            "ConflictException": RuntimeError,
        },
    )["delete_worker"]
    with pytest.raises(RuntimeError, match="busy"):
        await delete(None, None, 1, request=request)
    handler.release_client.assert_not_awaited()
    service.delete.side_effect = remove
    await delete(None, None, 1, request=request)
    handler.release_client.assert_awaited_once_with(uid)


def test_overlay_checks_worker_hook_before_copying_modules(package):
    workers = package / "routes/workers.py"
    workers.write_text(workers.read_text().replace("delete_worker(", "remove_worker("))
    with pytest.raises(subprocess.CalledProcessError) as error:
        install(package)
    assert "Unexpected GPUStack delete_worker" in error.value.stderr
    assert not (package / "fork").exists()

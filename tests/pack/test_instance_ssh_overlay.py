"""Exercise the image's Python installer against an isolated base package."""

import ast
import runpy
import subprocess
import sys
from pathlib import Path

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


def _delete_handler(path):
    tree = ast.parse(path.read_text())
    return next(
        node
        for node in tree.body
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "delete_worker"
    )


def _base_workers():
    # Reconstruct the clean hook sites while retaining the route's real body.
    path = Path(__file__).resolve().parents[2] / "gpustack/routes/workers.py"
    node = _delete_handler(path)
    lines = path.read_text().splitlines()
    body = lines[node.body[0].lineno - 1 : node.end_lineno]
    return (
        "async def delete_worker(ctx: TenantContextDep, session: SessionDep, id: int):\n"
        + "\n".join(
            line
            for line in body
            if "release_worker_tunnel" not in line and "worker_uuid =" not in line
        )
        + "\n"
    )


@pytest.fixture
def package(tmp_path):
    package = tmp_path / "gpustack"
    for name in ("routes", "server", "worker", "websocket_proxy"):
        (package / name).mkdir(parents=True)
    (package / "__init__.py").write_text('__version__ = "v2.3.1"\n')
    (package / "routes/routes.py").write_text(BASE_ROUTES)
    (package / "routes/workers.py").write_text(_base_workers())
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


def test_image_and_source_use_the_same_delete_logic(package):
    install(package)
    source = Path(__file__).resolve().parents[2] / "gpustack/routes/workers.py"
    actual = _delete_handler(package / "routes/workers.py")
    expected = _delete_handler(source)
    expected.decorator_list = []
    assert ast.dump(actual) == ast.dump(expected)


def test_overlay_checks_worker_hook_before_copying_modules(package):
    workers = package / "routes/workers.py"
    workers.write_text(workers.read_text().replace("delete_worker(", "remove_worker("))
    with pytest.raises(subprocess.CalledProcessError) as error:
        install(package)
    assert "Unexpected GPUStack delete_worker" in error.value.stderr
    assert not (package / "fork").exists()

"""Start storage-layer components as real processes and talk to them over HTTP.

These tests never import the coordinator or storage node: they only know a
base URL. That keeps them valid for any implementation of the contract.

Which implementation runs is chosen per component by environment variable:
`STORAGE_LAYER_IMPL` sets both, and `COORDINATOR_IMPL` or `STORAGE_NODE_IMPL`
override it for one. Each is `python` (the default) or `go`. A Go binary is
built from `cmd/<component>` into `bin/` once per test session.
"""

from __future__ import annotations

import os
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path
from typing import Callable, Optional

import pytest
import requests

REPO_ROOT = Path(__file__).resolve().parents[2]
START_TIMEOUT_S = 20.0


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def _port_in_use(port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        return sock.connect_ex(("127.0.0.1", port)) == 0


IMPLEMENTATIONS = ("python", "go")
_IMPL_VARIABLES = {"storage-node": "STORAGE_NODE_IMPL", "coordinator": "COORDINATOR_IMPL"}
_built: set[str] = set()


def implementation(component: str) -> str:
    impl = os.environ.get(_IMPL_VARIABLES[component]) or os.environ.get("STORAGE_LAYER_IMPL") or "python"
    if impl not in IMPLEMENTATIONS:
        raise pytest.UsageError(f"{_IMPL_VARIABLES[component]} must be one of {IMPLEMENTATIONS}, got {impl!r}")
    return impl


def _go_binary(component: str) -> Path:
    binary = REPO_ROOT / "bin" / component
    if component not in _built:
        result = subprocess.run(
            ["go", "build", "-o", str(binary), f"./cmd/{component}"],
            cwd=REPO_ROOT, capture_output=True, text=True,
        )
        if result.returncode != 0:
            pytest.fail(f"go build ./cmd/{component} failed:\n{result.stdout}{result.stderr}")
        _built.add(component)
    return binary


def _command(component: str, port: int, impl: Optional[str] = None) -> list[str]:
    if (impl or implementation(component)) == "go":
        return [str(_go_binary(component)), "-listen", f"127.0.0.1:{port}"]
    package = {"storage-node": "storage_node", "coordinator": "coordinator"}[component]
    return [
        sys.executable, "-m", "gunicorn",
        "-c", f"{package}/gunicorn.conf.py",
        "--bind", f"127.0.0.1:{port}",
        f"{package}.app:create_app()",
    ]


def wait_until(predicate: Callable[[], bool], timeout: float = 10.0, interval: float = 0.05) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return predicate()


class Server:
    """One component running as a subprocess on a fixed local port."""

    def __init__(
        self, component: str, env: dict[str, str], log_dir: Path, port: Optional[int] = None,
        impl: Optional[str] = None,
    ):
        self.component = component
        self.env = env
        self.impl = impl  # None: whatever the environment variables choose
        self.port = port or free_port()
        self.url = f"http://127.0.0.1:{self.port}"
        self.log_path = log_dir / f"{component}-{self.port}.log"
        self.proc: Optional[subprocess.Popen] = None

    def start(self) -> "Server":
        env = {**os.environ, **self.env}
        log_file = open(self.log_path, "ab")
        # Own process group, so stop() and kill() reach gunicorn's worker too,
        # not only its master. A kill then behaves like a container dying.
        self.proc = subprocess.Popen(
            _command(self.component, self.port, self.impl),
            cwd=REPO_ROOT, env=env, stdout=log_file, stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        log_file.close()
        deadline = time.monotonic() + START_TIMEOUT_S
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                pytest.fail(f"{self.component} exited during startup:\n{self.logs()}")
            try:
                if requests.get(f"{self.url}/healthz", timeout=0.5).status_code == 200:
                    return self
            except requests.RequestException:
                pass
            time.sleep(0.05)
        self.stop()
        pytest.fail(f"{self.component} did not become healthy:\n{self.logs()}")

    def stop(self, sig: int = signal.SIGTERM) -> None:
        if self.proc is None or self.proc.poll() is not None:
            return
        try:
            os.killpg(self.proc.pid, sig)
        except ProcessLookupError:
            pass
        try:
            self.proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            os.killpg(self.proc.pid, signal.SIGKILL)
            self.proc.wait(timeout=5)
        if sig == signal.SIGKILL:
            # The killed worker may outlive the master briefly; wait for the port.
            wait_until(lambda: not _port_in_use(self.port), timeout=5)

    def kill(self) -> None:
        self.stop(signal.SIGKILL)

    def pause(self) -> None:
        """Freeze the process without killing it: it stops answering and heartbeating."""
        os.killpg(self.proc.pid, signal.SIGSTOP)

    def resume(self) -> None:
        os.killpg(self.proc.pid, signal.SIGCONT)

    def restart(self) -> "Server":
        self.stop()
        return self.start()

    def logs(self) -> str:
        try:
            return self.log_path.read_text(errors="replace")[-4000:]
        except FileNotFoundError:
            return "(no log output)"


@pytest.fixture
def servers(tmp_path):
    started: list[Server] = []
    yield started
    for server in reversed(started):
        server.stop()


@pytest.fixture
def start_storage_node(tmp_path, servers):
    def _start(
        node_id: str = "s0-a",
        shard: int = 0,
        coordinator_url: Optional[str] = None,
        data_dir: Optional[Path] = None,
        impl: Optional[str] = None,
    ) -> Server:
        port = free_port()
        env = {
            "NODE_ID": node_id,
            "SHARD_ID": str(shard),
            "NODE_URL": f"http://127.0.0.1:{port}",
            "DATA_DIR": str(data_dir or tmp_path / node_id),
            # By default nothing listens here, so the node runs on its own.
            "COORDINATOR_URL": coordinator_url or f"http://127.0.0.1:{free_port()}",
            "LOG_LEVEL": "DEBUG",
        }
        server = Server("storage-node", env, tmp_path, port=port, impl=impl)
        servers.append(server)
        return server.start()

    return _start


class Cluster:
    """A coordinator plus storage nodes keyed by node id (`s0-a`, `s0-b`, ...)."""

    def __init__(self, coordinator: Server, nodes: dict[str, Server]):
        self.coordinator = coordinator
        self.nodes = nodes
        self.url = coordinator.url

    def view(self) -> dict:
        return requests.get(f"{self.url}/cluster", timeout=10).json()

    def node_view(self, node_id: str) -> Optional[dict]:
        for shard in self.view()["shards"]:
            for node in shard["nodes"]:
                if node["node_id"] == node_id:
                    return node
        return None

    def state_of(self, node_id: str) -> Optional[str]:
        node = self.node_view(node_id)
        return node["state"] if node else None


@pytest.fixture
def start_cluster(start_coordinator, start_storage_node):
    """Start a coordinator and `replicas` nodes per shard; `a` nodes register first."""

    def _start(
        replicas: int = 1,
        shards: tuple[int, ...] = (0, 1, 2),
        heartbeat_interval_ms: int = 150,
        heartbeat_timeout_ms: int = 1000,
    ) -> Cluster:
        from concurrent.futures import ThreadPoolExecutor

        coordinator = start_coordinator(heartbeat_interval_ms, heartbeat_timeout_ms)
        cluster = Cluster(coordinator, {})
        for suffix in "ab"[:replicas]:
            node_ids = [(f"s{shard}-{suffix}", shard) for shard in shards]
            with ThreadPoolExecutor(max_workers=len(node_ids)) as pool:
                started = pool.map(
                    lambda item: start_storage_node(node_id=item[0], shard=item[1], coordinator_url=coordinator.url),
                    node_ids,
                )
                cluster.nodes.update(zip((node_id for node_id, _ in node_ids), started))
            for node_id, _ in node_ids:
                assert wait_until(lambda: cluster.node_view(node_id) is not None, timeout=10), (
                    f"{node_id} did not register:\n{cluster.nodes[node_id].logs()}"
                )
        return cluster

    return _start


@pytest.fixture
def start_coordinator(tmp_path, servers):
    def _start(
        heartbeat_interval_ms: int = 200, heartbeat_timeout_ms: int = 1000, port: Optional[int] = None
    ) -> Server:
        env = {
            "HEARTBEAT_INTERVAL_MS": str(heartbeat_interval_ms),
            "HEARTBEAT_TIMEOUT_MS": str(heartbeat_timeout_ms),
            "LOG_LEVEL": "DEBUG",
        }
        server = Server("coordinator", env, tmp_path, port=port)
        servers.append(server)
        return server.start()

    return _start

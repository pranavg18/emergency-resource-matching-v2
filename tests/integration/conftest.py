"""Start storage-layer components as real processes and talk to them over HTTP.

These tests never import the coordinator or storage node: they only know a
base URL, so they hold any implementation to the contract.

The components are the Go binaries in `cmd/`. With Go installed, each is built
into `bin/` once per test session. Without it (for example in a Python-only
container), prebuilt binaries already in `bin/` are used.
"""

from __future__ import annotations

import http.client
import json
import os
import random
import signal
import socket
import shutil
import subprocess
import threading
import time
from pathlib import Path
from typing import Callable, Optional

import pytest
import requests

REPO_ROOT = Path(__file__).resolve().parents[2]
START_TIMEOUT_S = 20.0


_ports_given: set[int] = set()
_ports_lock = threading.Lock()


def free_port() -> int:
    """A port nothing listens on, and never the same one twice in a test session.

    A port is free again until its server binds it, and Linux soon hands it out
    again. So two nodes starting in parallel could be given the same one, as
    could a node starting while another is down and due back on its old port.
    """
    while True:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        with _ports_lock:
            if port not in _ports_given:
                _ports_given.add(port)
                return port


def _port_in_use(port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        return sock.connect_ex(("127.0.0.1", port)) == 0


_built: set[str] = set()


def _binary(component: str) -> Path:
    """`bin/<component>`, built from `cmd/<component>` once per session when Go is installed."""
    binary = REPO_ROOT / "bin" / component
    if component in _built:
        return binary
    if shutil.which("go") is None:
        if not binary.exists():
            pytest.fail(f"needs Go to build ./cmd/{component}, or a prebuilt {binary.relative_to(REPO_ROOT)}")
    else:
        result = subprocess.run(
            ["go", "build", "-o", str(binary), f"./cmd/{component}"],
            cwd=REPO_ROOT, capture_output=True, text=True,
        )
        if result.returncode != 0:
            pytest.fail(f"go build ./cmd/{component} failed:\n{result.stdout}{result.stderr}")
    _built.add(component)
    return binary


def _command(component: str, port: int) -> list[str]:
    return [str(_binary(component)), "-listen", f"127.0.0.1:{port}"]


def wait_until(predicate: Callable[[], bool], timeout: float = 10.0, interval: float = 0.05) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return predicate()


class Server:
    """One component running as a subprocess on a fixed local port."""

    def __init__(self, component: str, env: dict[str, str], log_dir: Path, port: Optional[int] = None):
        self.component = component
        self.env = env
        self.port = port or free_port()
        self.url = f"http://127.0.0.1:{self.port}"
        self.log_path = log_dir / f"{component}-{self.port}.log"
        self.proc: Optional[subprocess.Popen] = None

    def start(self) -> "Server":
        env = {**os.environ, **self.env}
        log_file = open(self.log_path, "ab")
        # Own process group, so stop() and kill() reach the whole process tree.
        # A kill then behaves like a container dying.
        self.proc = subprocess.Popen(
            _command(self.component, self.port),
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
            # The socket can stay bound for a moment after a kill; wait for the port.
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


def send_exactly(server: Server, method: str, target: str) -> tuple[int, dict]:
    """Status and JSON body for a target sent byte for byte; `requests` would re-encode a malformed one."""
    conn = http.client.HTTPConnection("127.0.0.1", server.port, timeout=10)
    try:
        conn.request(method, target)
        response = conn.getresponse()
        return response.status, json.loads(response.read())
    finally:
        conn.close()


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
        server = Server("storage-node", env, tmp_path, port=port)
        servers.append(server)
        return server.start()

    return _start


def generation(coordinator: Server) -> int:
    """The number of the coordinator that leads. Storage nodes refuse any lower one."""
    return requests.get(f"{coordinator.url}/cluster", timeout=10).json()["generation"]


class Service:
    """One address for several coordinators, as a Kubernetes Service is: every
    connection goes to one of them, any that accepts it."""

    def __init__(self, members: list[Server]):
        self.members = members
        self.listener = socket.create_server(("127.0.0.1", 0))
        self.url = f"http://127.0.0.1:{self.listener.getsockname()[1]}"
        threading.Thread(target=self._run, daemon=True).start()

    def _run(self) -> None:
        while True:
            try:
                caller, _ = self.listener.accept()
            except OSError:
                return
            threading.Thread(target=self._connect, args=(caller,), daemon=True).start()

    def _connect(self, caller: socket.socket) -> None:
        for member in random.sample(self.members, len(self.members)):
            try:
                callee = socket.create_connection(("127.0.0.1", member.port), timeout=2)
            except OSError:
                continue
            callee.settimeout(None)
            threading.Thread(target=self._copy, args=(callee, caller), daemon=True).start()
            self._copy(caller, callee)
            return
        caller.close()

    @staticmethod
    def _copy(source: socket.socket, target: socket.socket) -> None:
        try:
            while data := source.recv(65536):
                target.sendall(data)
        except OSError:
            pass
        for end in (source, target):
            try:
                end.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass


class CoordinatorGroup:
    """Three coordinators behind one address."""

    def __init__(self, members: dict[str, Server]):
        self.members = members
        self.service = Service(list(members.values()))
        self.url = self.service.url

    def status(self, name: str) -> Optional[dict]:
        try:
            return requests.get(f"{self.members[name].url}/internal/coordinators/status", timeout=1).json()
        except requests.RequestException:
            return None

    def cluster(self, through: Optional[str] = None) -> dict:
        response = requests.get((self.members[through].url if through else self.url) + "/cluster", timeout=10)
        assert response.status_code == 200, response.text
        return response.json()

    def leader(self) -> str:
        return next(c["name"] for c in self.cluster()["coordinators"] if c["role"] == "leader")

    def others(self, name: str) -> list[str]:
        return [other for other in self.members if other != name]

    def complete(self) -> bool:
        """All three are members, and none of them is there twice."""
        statuses = [self.status(name) for name in self.members]
        return all(s and s["joined"] and len(s["members"]) == len(self.members) for s in statuses)

    def shut_down(self, name: str) -> None:
        """Stop one the way Kubernetes does: it gets no new connections from then on."""
        self.service.members.remove(self.members[name])
        self.members[name].stop()

    def start(self, name: str) -> None:
        self.members[name].start()
        self.service.members.append(self.members[name])

    def wipe(self, name: str) -> None:
        """What losing the disk leaves behind."""
        assert self.members[name].proc.poll() is not None
        shutil.rmtree(self.members[name].env["DATA_DIR"])


class Cluster:
    """A coordinator plus storage nodes keyed by node id (`s0-a`, `s0-b`, ...).

    `coordinator` is a Server, or a CoordinatorGroup."""

    def __init__(self, coordinator, nodes: dict[str, Server]):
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
def start_cluster(start_coordinator, start_group, start_storage_node):
    """Start a coordinator (or `coordinators=3` of them) and `replicas` nodes per shard; `a` nodes register first."""

    def _start(
        replicas: int = 1,
        shards: tuple[int, ...] = (0, 1, 2),
        heartbeat_interval_ms: int = 150,
        heartbeat_timeout_ms: int = 1000,
        coordinators: int = 1,
    ) -> Cluster:
        from concurrent.futures import ThreadPoolExecutor

        start = start_coordinator if coordinators == 1 else start_group
        coordinator = start(heartbeat_interval_ms, heartbeat_timeout_ms)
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
        port = port or free_port()
        env = {
            "DATA_DIR": str(tmp_path / f"coordinator-{port}"),
            "HEARTBEAT_INTERVAL_MS": str(heartbeat_interval_ms),
            "HEARTBEAT_TIMEOUT_MS": str(heartbeat_timeout_ms),
            "LOG_LEVEL": "DEBUG",
        }
        server = Server("coordinator", env, tmp_path, port=port)
        servers.append(server)
        return server.start()

    return _start


@pytest.fixture
def start_group(tmp_path, servers):
    """Start three coordinators. `prepare` may put something into their data directories first."""
    groups = []

    def _start(heartbeat_interval_ms: int = 200, heartbeat_timeout_ms: int = 1000,
               election_timeout_ms: int = 200, prepare: Optional[Callable[[dict[str, Path]], None]] = None) -> CoordinatorGroup:
        names = ["c-0", "c-1", "c-2"]
        ports = {name: (free_port(), free_port()) for name in names}
        folders = {name: tmp_path / name for name in names}
        for folder in folders.values():
            folder.mkdir()
        if prepare:
            prepare(folders)
        members = {}
        for name in names:
            env = {
                "DATA_DIR": str(folders[name]),
                "COORDINATOR_NAME": name,
                "COORDINATOR_PEERS": ",".join(f"{n}=127.0.0.1:{h}:{r}" for n, (h, r) in ports.items()),
                "ELECTION_TIMEOUT_MS": str(election_timeout_ms),
                "HEARTBEAT_INTERVAL_MS": str(heartbeat_interval_ms),
                "HEARTBEAT_TIMEOUT_MS": str(heartbeat_timeout_ms),
                "LOG_LEVEL": "DEBUG",
            }
            members[name] = Server("coordinator", env, tmp_path, port=ports[name][0])
            servers.append(members[name])
            members[name].start()
        group = CoordinatorGroup(members)
        groups.append(group)
        assert wait_until(group.complete, timeout=15), "\n".join(m.logs() for m in members.values())
        return group

    yield _start
    for group in groups:
        group.service.listener.close()
        for member in group.members.values():
            member.kill()  # each would take a second to hand over

"""Moments in which a storage node knows less, or more, than the others.

A node with an emptied disk may answer before the coordinator knows of the new
disk. And while a write runs, the primary has it and the replica does not. All
of it happens on shard 1, which has two nodes; s1-a leads.
"""

import shutil
import socket
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import pytest
import requests

from tests.integration.conftest import free_port, wait_until

KEY = "request:11111111-1111-4111-8111-111111111111"


def put(cluster, value, key=KEY, **extra):
    return requests.put(f"{cluster.url}/data/{key}", json={"value": value, **extra}, timeout=10)


def get(cluster, key=KEY):
    return requests.get(f"{cluster.url}/data/{key}", timeout=10)


def shard(cluster):
    return cluster.view()["shards"][1]


def listed(cluster):
    return requests.get(f"{cluster.url}/data", params={"prefix": "request:"}, timeout=10)


def both_in_sync(cluster):
    """Every shard has two nodes that hold everything."""
    return all(len(view["in_sync"]) == 2 and {n["state"] for n in view["nodes"]} == {"UP"}
               for view in cluster.view()["shards"])


def on_node(node):
    """Each key a node holds and its version, asked directly."""
    entries = requests.get(f"{node.url}/internal/sync/digest", timeout=5).json()["entries"]
    return entries


@pytest.fixture
def pair(start_cluster):
    cluster = start_cluster(replicas=2)
    assert wait_until(lambda: both_in_sync(cluster), timeout=10)
    assert shard(cluster)["primary"] == "s1-a"
    for n in range(1, 6):
        assert put(cluster, str(n)).json()["version"] == n
    return cluster


def come_back_empty(node, unnoticed=True):
    """At the same address at once. If unnoticed, it cannot tell the coordinator."""
    node.kill()
    shutil.rmtree(node.env["DATA_DIR"])
    known = node.env["COORDINATOR_URL"]
    if unnoticed:
        node.env["COORDINATOR_URL"] = f"http://127.0.0.1:{free_port()}"
    node.start()
    node.env["COORDINATOR_URL"] = known


@pytest.mark.parametrize("first", ["read", "write", "list"])
def test_an_emptied_node_does_not_answer_for_its_old_disk(pair, first):
    emptied, intact = pair.nodes["s1-a"], pair.nodes["s1-b"]
    come_back_empty(emptied)
    if first == "list":
        assert [r["version"] for r in listed(pair).json()["records"]] == [5]
    if first == "read":
        assert get(pair).json()["version"] == 5
    written = put(pair, "6", if_version=5)
    assert (written.status_code, written.json().get("version")) == (200, 6)
    assert shard(pair)["primary"] == "s1-b"

    emptied.restart()
    assert wait_until(lambda: both_in_sync(pair), timeout=15), pair.coordinator.logs()
    assert get(pair).json()["value"] == "6"
    assert on_node(emptied) == on_node(intact)


def test_nothing_is_copied_from_an_emptied_node(pair):
    """s1-b misses a write, then s1-a loses it too. The older copy must survive."""
    emptied, behind = pair.nodes["s1-a"], pair.nodes["s1-b"]
    behind.kill()
    assert put(pair, "6").status_code == 200
    come_back_empty(emptied)
    behind.start()
    # The sync of s1-b starts at once and is tried again and again.
    wait_until(lambda: on_node(behind) == {}, timeout=3)
    assert list(on_node(behind)) == [KEY]
    assert get(pair).status_code == put(pair, "7").status_code == 503


class Link:
    """The way to a node. While it is cut, everything sent into it is lost."""

    def __init__(self, port):
        self.port, self.cut = port, False
        self.lost = threading.Event()
        self.listener = socket.create_server(("127.0.0.1", 0))
        self.url = f"http://127.0.0.1:{self.listener.getsockname()[1]}"
        threading.Thread(target=self._run, daemon=True).start()

    def _run(self):
        while True:
            caller, _ = self.listener.accept()
            node = socket.create_connection(("127.0.0.1", self.port))
            threading.Thread(target=self._copy, args=(caller, node, True), daemon=True).start()
            threading.Thread(target=self._copy, args=(node, caller, False), daemon=True).start()

    def _copy(self, source, target, to_node):
        try:
            while data := source.recv(65536):
                if to_node and self.cut:
                    self.lost.set()
                else:
                    target.sendall(data)
        except OSError:
            pass
        for end in (source, target):
            end.close()


@pytest.mark.parametrize("use", ["read", "list"])
def test_a_write_that_may_be_undone_is_not_told(pair, use):
    """Coordinator and primary die while only the primary has a write."""
    replica = pair.nodes["s1-b"]
    link = Link(replica.port)
    replica.env["NODE_URL"] = link.url
    replica.restart()
    assert wait_until(lambda: both_in_sync(pair), timeout=15)

    with ThreadPoolExecutor(2) as pool:
        link.cut = True
        write = pool.submit(put, pair, "6")
        assert link.lost.wait(5)
        assert on_node(pair.nodes["s1-a"]) != on_node(replica)
        answer = pool.submit(get if use == "read" else listed, pair)
        time.sleep(0.4)
        pair.coordinator.kill()
        pair.nodes["s1-a"].kill()
        assert isinstance(write.exception(timeout=10), requests.ConnectionError)
        assert isinstance(answer.exception(timeout=10), requests.ConnectionError)
    link.cut = False
    pair.coordinator.start()
    assert wait_until(lambda: shard(pair)["primary"] == "s1-b", timeout=15), pair.coordinator.logs()
    assert get(pair).json()["value"] == "5"

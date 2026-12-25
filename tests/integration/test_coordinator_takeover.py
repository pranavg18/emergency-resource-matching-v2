"""Two coordinators at once: the storage nodes obey only the newer one.

A coordinator that was frozen or cut off does not know that another has taken
over. It must not be able to acknowledge anything once it continues.
"""

import json
import shutil
import subprocess
import time
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

import requests

from tests.integration.conftest import REPO_ROOT, _command, free_port, generation, wait_until


def put(url, key, value, **extra):
    return requests.put(f"{url}/data/{key}", json={"value": json.dumps(value), **extra}, timeout=10)


def register(coordinator, **fields):
    body = {"node_id": "s0-a", "shard": 0, "url": "http://s0-a.invalid:8080", **fields}
    return requests.post(f"{coordinator.url}/internal/nodes/register", json=body, timeout=5)


def shard(url, number=0):
    return requests.get(f"{url}/cluster", timeout=10).json()["shards"][number]


def test_no_version_is_given_to_two_callers(start_cluster, start_coordinator):
    """Both coordinators are asked to change the same version of the same records,
    as two matchers do when they want the last unit of a resource."""
    cluster = start_cluster(replicas=2, heartbeat_timeout_ms=20_000)
    assert wait_until(lambda: all(len(shard(cluster.url, n)["in_sync"]) == 2 for n in range(3)))
    keys = [f"resource:{uuid.uuid4()}" for _ in range(30)]
    for key in keys:
        assert put(cluster.url, key, {"units": 1}).json()["version"] == 1
    frozen = cluster.coordinator
    frozen.pause()

    # The second one starts from a copy of the saved state, and the nodes find it at once.
    second = start_coordinator(heartbeat_timeout_ms=20_000)
    second.stop()
    shutil.rmtree(second.env["DATA_DIR"])
    shutil.copytree(frozen.env["DATA_DIR"], second.env["DATA_DIR"])
    second.start()
    for suffix in "ba":  # so that the other node of each shard leads now
        for node_id, node in cluster.nodes.items():
            if node_id.endswith(suffix):
                node.kill()
                node.env["COORDINATOR_URL"] = second.url
                node.start()
        assert wait_until(lambda: all(shard(second.url, n)["primary"] == f"s{n}-b" for n in range(3)))
    assert wait_until(lambda: all(len(shard(second.url, n)["in_sync"]) == 2 for n in range(3)))

    frozen.resume()
    wins = Counter()

    def claim(item):
        key, url = item
        try:
            if put(url, key, {"units": 0, "by": url}, if_version=1).status_code == 200:
                wins[key] += 1
        except requests.ConnectionError:
            pass  # the old one has stopped by now

    with ThreadPoolExecutor(max_workers=16) as pool:
        list(pool.map(claim, [(key, url) for key in keys for url in (frozen.url, second.url)]))
    assert dict(wins) == {key: 1 for key in keys}
    assert wait_until(lambda: frozen.proc.poll() is not None), "the replaced coordinator went on"
    assert frozen.proc.returncode != 0 and "replaced by a newer coordinator" in frozen.logs()
    assert wait_until(lambda: all(len(shard(second.url, n)["in_sync"]) == 2 for n in range(3)))


def test_a_node_is_taken_only_after_it_saved_the_generation(start_coordinator):
    coordinator = start_coordinator()
    current = generation(coordinator)
    for saved in (0, current - 1):
        reply = register(coordinator, generation=saved)
        assert reply.status_code == 409
        assert reply.json()["error"]["code"] == "NEW_GENERATION"
        assert reply.json()["error"]["generation"] == current
        assert shard(coordinator.url)["nodes"] == []
    assert register(coordinator, generation=current).json()["state"] == "UP"
    assert register(coordinator, generation="7").status_code == 400
    # A node from before generations is taken as it is, so that nodes and coordinator can be upgraded in turn.
    assert register(coordinator, node_id="s0-b").status_code == 200


def test_a_coordinator_stops_when_a_node_knows_a_newer_one(start_coordinator):
    coordinator = start_coordinator()
    current = generation(coordinator)
    assert register(coordinator, generation=current + 1).status_code == 503
    assert wait_until(lambda: coordinator.proc.poll() is not None)
    assert coordinator.proc.returncode != 0
    assert generation(coordinator.start()) > current


def test_nodes_follow_a_restarted_coordinator(start_cluster):
    cluster = start_cluster(replicas=2, shards=(0,))
    before = generation(cluster.coordinator)
    cluster.coordinator.restart()
    assert generation(cluster.coordinator) > before
    # The in-sync set alone would show nothing: it is read from disk before any node is back.
    assert wait_until(lambda: [node["state"] for node in shard(cluster.url)["nodes"]] == ["UP", "UP"]), (
        cluster.nodes["s0-a"].logs())


def test_a_new_coordinator_does_not_wait_for_heartbeats(start_cluster):
    """It knows from the saved state where the nodes are, and calls them."""
    cluster = start_cluster(replicas=2, shards=(0,), heartbeat_interval_ms=60_000, heartbeat_timeout_ms=120_000)
    key = "request:22222222-2222-4222-8222-222222222222"
    assert put(cluster.url, key, {}).status_code == 200
    started = time.monotonic()
    cluster.coordinator.kill()
    cluster.coordinator.start()
    # The first call waits for a node to be back instead of failing.
    assert requests.get(f"{cluster.url}/data/{key}", timeout=10).status_code == 200
    assert wait_until(lambda: [node["state"] for node in shard(cluster.url)["nodes"]] == ["UP", "UP"])
    assert time.monotonic() - started < 10


def test_two_coordinators_cannot_share_a_data_directory(start_coordinator):
    first = start_coordinator()
    first.pause()  # frozen is not gone
    try:
        result = subprocess.run(_command("coordinator", free_port()), cwd=REPO_ROOT, env=first.env,
                                capture_output=True, text=True, timeout=20)
    finally:
        first.resume()
    assert result.returncode != 0
    assert "another coordinator is using" in result.stderr

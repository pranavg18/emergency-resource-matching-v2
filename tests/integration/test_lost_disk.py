"""A storage node that comes back with an empty disk never wipes the other copy.

It returns under the same name, so the coordinator tells it apart by the id of
its database. All tests use shard 1 with two nodes.
"""

import shutil

import pytest
import requests

from tests.integration.conftest import wait_until

FIRST = "request:11111111-1111-4111-8111-111111111111"  # both on shard 1
SECOND = "request:aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
ADVICE = "reset the coordinator"  # logged only when no node has the newest data any more


def put(cluster, key):
    return requests.put(f"{cluster.url}/data/{key}", json={"value": "{}"}, timeout=10).status_code


def get(cluster, key):
    return requests.get(f"{cluster.url}/data/{key}", timeout=10).status_code


def on_node(node):
    """The keys a node holds, asked directly."""
    return set(requests.get(f"{node.url}/internal/sync/digest", timeout=5).json()["entries"])


def shard(cluster):
    return cluster.view()["shards"][1]


def both_in_sync(cluster):
    view = shard(cluster)
    return view["in_sync"] == ["s1-a", "s1-b"] and {n["state"] for n in view["nodes"]} == {"UP"}


def lose_disk(node):
    node.kill()
    shutil.rmtree(node.env["DATA_DIR"])


@pytest.fixture
def pair(start_cluster):
    cluster = start_cluster(replicas=2, shards=(1,))
    assert wait_until(lambda: both_in_sync(cluster), timeout=10)
    assert put(cluster, FIRST) == 200
    return cluster


def test_a_node_with_a_new_disk_does_not_lead_after_a_restart(pair):
    emptied, intact = pair.nodes["s1-a"], pair.nodes["s1-b"]
    pair.coordinator.stop()
    lose_disk(emptied)
    intact.pause()  # so the emptied node is the first to register
    try:
        pair.coordinator.start()
        emptied.start()
        assert wait_until(lambda: pair.state_of("s1-a") == "SYNCING", timeout=10), emptied.logs()
        assert shard(pair)["primary"] is None
        assert ADVICE not in pair.coordinator.logs()  # s1-b has everything, so nobody should reset anything
    finally:
        intact.resume()

    assert wait_until(lambda: both_in_sync(pair), timeout=15), pair.coordinator.logs()
    assert shard(pair)["primary"] == "s1-b"
    assert get(pair, FIRST) == 200
    assert on_node(emptied) == on_node(intact) == {FIRST}


def lose_the_only_up_to_date_copy(cluster):
    """s1-b misses SECOND, then the disk of s1-a, which has it, is lost."""
    cluster.nodes["s1-b"].kill()
    assert put(cluster, SECOND) == 200
    lose_disk(cluster.nodes["s1-a"])


def test_losing_the_only_up_to_date_copy_stops_the_shard_and_keeps_the_older_one(pair):
    lose_the_only_up_to_date_copy(pair)
    for node in pair.nodes.values():
        node.start()
    assert wait_until(lambda: {n["state"] for n in shard(pair)["nodes"]} == {"SYNCING"}, timeout=10)
    assert shard(pair)["primary"] is None
    assert ADVICE in pair.coordinator.logs()
    assert get(pair, FIRST) == put(pair, FIRST) == 503
    assert on_node(pair.nodes["s1-b"]) == {FIRST}


@pytest.mark.parametrize("first,second", [("s1-a", "s1-b"), ("s1-b", "s1-a")])
def test_after_a_reset_the_node_that_has_data_leads(pair, first, second):
    """The way out of the test above, whichever node registers first."""
    lose_the_only_up_to_date_copy(pair)
    pair.coordinator.stop()
    shutil.rmtree(pair.coordinator.env["DATA_DIR"])

    pair.coordinator.start()
    pair.nodes[first].start()
    assert wait_until(lambda: pair.node_view(first) is not None, timeout=10)
    pair.nodes[second].start()
    assert wait_until(lambda: both_in_sync(pair), timeout=15), pair.coordinator.logs()
    assert shard(pair)["primary"] == "s1-b"
    assert (get(pair, FIRST), get(pair, SECOND)) == (200, 404)  # the older copy, on both nodes
    assert on_node(pair.nodes["s1-a"]) == on_node(pair.nodes["s1-b"]) == {FIRST}
    assert put(pair, SECOND) == 200

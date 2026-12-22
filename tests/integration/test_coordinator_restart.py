"""A coordinator restart loses no acknowledged write.

The coordinator saves each shard's in-sync set (the nodes that hold every
acknowledged write), so a node that missed writes cannot become primary just
by registering first. All tests use shard 1 with two nodes.
"""

import json
import subprocess
from pathlib import Path

import pytest
import requests

from tests.integration.conftest import REPO_ROOT, _command, free_port, wait_until

KEY = "request:11111111-1111-4111-8111-111111111111"  # shard 1


def put(cluster, value, key=KEY):
    return requests.put(f"{cluster.url}/data/{key}", json={"value": value}, timeout=10)


def get(cluster, key=KEY):
    return requests.get(f"{cluster.url}/data/{key}", timeout=10)


def on_node(node, key=KEY):
    response = requests.get(f"{node.url}/internal/data/{key}", timeout=2)
    return response.json()["value"] if response.status_code == 200 else None


def shard(cluster):
    return cluster.view()["shards"][1]


def in_sync(cluster, *node_ids):
    return shard(cluster)["in_sync"] == sorted(node_ids)


def state_file(cluster) -> Path:
    return Path(cluster.coordinator.env["DATA_DIR"]) / "in-sync.json"


@pytest.fixture
def pair(start_cluster):
    cluster = start_cluster(replicas=2, shards=(1,))
    assert wait_until(lambda: in_sync(cluster, "s1-a", "s1-b"), timeout=10)
    return cluster


def make_s1_b_miss_a_write(cluster):
    put(cluster, '{"n":1}')
    cluster.nodes["s1-b"].kill()
    assert put(cluster, '{"n":2}').status_code == 200


@pytest.mark.parametrize("how", ["stop", "kill"])
def test_an_outdated_node_that_registers_first_does_not_lead(pair, how):
    current, outdated = pair.nodes["s1-a"], pair.nodes["s1-b"]
    make_s1_b_miss_a_write(pair)

    getattr(pair.coordinator, how)()
    current.pause()  # so the outdated node is the first to register
    try:
        pair.coordinator.start()
        outdated.start()
        assert wait_until(lambda: pair.state_of("s1-b") == "SYNCING", timeout=10), outdated.logs()
        assert shard(pair)["primary"] is None
        for response in (get(pair), put(pair, '{"n":3}')):  # refused, not answered from old data
            assert response.status_code == 503
            assert response.json()["error"]["code"] == "STORAGE_UNAVAILABLE"
    finally:
        current.resume()

    assert wait_until(lambda: in_sync(pair, "s1-a", "s1-b"), timeout=15), pair.coordinator.logs()
    assert shard(pair)["primary"] == "s1-a"
    assert get(pair).json()["value"] == '{"n":2}'
    assert on_node(current) == on_node(outdated) == '{"n":2}'


def test_either_node_may_lead_if_both_were_in_sync(pair):
    """Losing one node together with the coordinator does not stop the shard."""
    put(pair, '{"n":1}')
    pair.coordinator.kill()
    pair.nodes["s1-a"].kill()

    pair.coordinator.start()
    assert wait_until(lambda: shard(pair)["primary"] == "s1-b", timeout=10), pair.coordinator.logs()
    assert get(pair).json()["value"] == '{"n":1}'
    assert put(pair, '{"n":2}').status_code == 200

    pair.nodes["s1-a"].start()
    assert wait_until(lambda: in_sync(pair, "s1-a", "s1-b"), timeout=15), pair.nodes["s1-a"].logs()
    assert on_node(pair.nodes["s1-a"]) == '{"n":2}'


def test_a_write_is_refused_while_the_in_sync_set_cannot_be_saved(pair):
    blocker = state_file(pair).with_suffix(".json.tmp")
    blocker.mkdir()  # the new file cannot be written, whoever runs the tests
    pair.nodes["s1-b"].kill()
    response = put(pair, '{"n":1}')  # s1-b misses it, but the saved set still names s1-b
    assert response.status_code == 503
    assert response.json()["error"]["code"] == "STORAGE_UNAVAILABLE"

    blocker.rmdir()
    assert put(pair, '{"n":2}').status_code == 200
    assert json.loads(state_file(pair).read_text())["in_sync"][1] == ["s1-a"]


def test_deleting_the_state_file_accepts_the_data_that_is_left(pair):
    """The way out if the only up-to-date node is gone for good."""
    make_s1_b_miss_a_write(pair)
    pair.nodes["s1-a"].kill()
    pair.coordinator.stop()
    state_file(pair).unlink()

    pair.coordinator.start()
    pair.nodes["s1-b"].start()
    assert wait_until(lambda: shard(pair)["primary"] == "s1-b", timeout=10), pair.coordinator.logs()
    assert get(pair).json()["value"] == '{"n":1}'


@pytest.mark.parametrize("data_dir,message", [(None, "DATA_DIR is required"), ("damaged", "is not valid")])
def test_the_coordinator_does_not_start_without_a_usable_state(tmp_path, data_dir, message):
    env = {"LOG_LEVEL": "INFO"}
    if data_dir:
        (tmp_path / "in-sync.json").write_text('{"in_sync": [["s0-a"')
        env["DATA_DIR"] = str(tmp_path)
    result = subprocess.run(
        _command("coordinator", free_port()), cwd=REPO_ROOT, env=env, capture_output=True, text=True, timeout=20
    )
    assert result.returncode != 0
    assert message in result.stderr

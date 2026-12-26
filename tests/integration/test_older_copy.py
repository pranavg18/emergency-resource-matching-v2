"""A storage disk is replaced by an older copy of itself, as when a backup is put back.

Its database looks the same, but lacks the newest writes. It must neither lead
nor answer, and above all not wipe the other copy. All of it happens on shard 1,
which has two nodes; s1-a leads at first.
"""

import shutil
import time

import pytest
import requests

from tests.integration.conftest import free_port, wait_until

KEY = "request:11111111-1111-4111-8111-111111111111"


def put(cluster, value):
    response = requests.put(f"{cluster.url}/data/{KEY}", json={"value": value}, timeout=10)
    assert response.status_code == 200, response.text


def read(cluster):
    """The value, or the status if there is none."""
    response = requests.get(f"{cluster.url}/data/{KEY}", timeout=10)
    return response.json()["value"] if response.status_code == 200 else response.status_code


def held_by(node):
    return requests.get(f"{node.url}/internal/data/{KEY}", timeout=5).json()["value"]


def shard(cluster):
    return cluster.view()["shards"][1]


def both_in_sync(cluster):
    view = shard(cluster)
    return len(view["in_sync"]) == 2 and {n["state"] for n in view["nodes"]} == {"UP"}


def noticed():
    """The counts reach the coordinator with a heartbeat, and are saved once a second."""
    time.sleep(2)


def accused(*servers):
    """Whether any of them has ever logged that a disk is an older copy."""
    return any("older copy" in server.log_path.read_text(errors="replace") for server in servers)


class Backup:
    """The files of one server as they were at one moment, as a volume snapshot has them."""

    def __init__(self, server):
        self.server, self.disk = server, server.env["DATA_DIR"]
        self.copy = f"{self.disk}-{time.monotonic_ns()}"
        server.pause()
        shutil.copytree(self.disk, self.copy)
        server.resume()

    def put_back(self):
        """The server must be down."""
        shutil.rmtree(self.disk)
        shutil.copytree(self.copy, self.disk)


@pytest.fixture
def pair(start_cluster):
    cluster = start_cluster(replicas=2, shards=(1,))
    assert wait_until(lambda: both_in_sync(cluster), timeout=10)
    assert shard(cluster)["primary"] == "s1-a"
    for n in range(1, 6):
        put(cluster, str(n))
    return cluster


def kill_all(cluster):
    for server in (cluster.coordinator, *cluster.nodes.values()):
        server.kill()


def test_the_first_to_come_back_does_not_lead_with_an_older_copy(pair):
    first, other = pair.nodes["s1-a"], pair.nodes["s1-b"]
    backup = Backup(first)  # both nodes are up to date, and nothing about that changes until the end
    for n in range(6, 11):
        put(pair, str(n))
    noticed()
    kill_all(pair)
    backup.put_back()

    pair.coordinator.start()
    first.start()
    assert wait_until(lambda: pair.state_of("s1-a") == "SYNCING", timeout=10), first.logs()
    assert accused(first) and accused(pair.coordinator)
    assert read(pair) == 503
    other.start()
    assert wait_until(lambda: both_in_sync(pair), timeout=15), pair.coordinator.logs()
    assert read(pair) == held_by(first) == held_by(other) == "10"


def test_the_only_up_to_date_node_with_an_older_copy_wipes_nothing(pair):
    """s1-b is behind, but less than the backup is. Which copy to go on with is for a person to decide."""
    newest, behind = pair.nodes["s1-a"], pair.nodes["s1-b"]
    backup = Backup(newest)
    put(pair, "6")
    behind.kill()
    put(pair, "7")
    noticed()
    pair.coordinator.kill()
    newest.kill()
    backup.put_back()
    for server in (pair.coordinator, newest, behind):
        server.start()
    assert wait_until(lambda: {n["state"] for n in shard(pair)["nodes"]} == {"SYNCING"}, timeout=10)
    time.sleep(1)
    assert shard(pair)["primary"] is None and read(pair) == 503
    assert (held_by(newest), held_by(behind)) == ("5", "6")

    # The way out is the same as after a lost disk: the README's reset.
    pair.coordinator.kill()
    newest.kill()
    shutil.rmtree(pair.coordinator.env["DATA_DIR"])
    pair.coordinator.start()
    assert wait_until(lambda: shard(pair)["primary"] == "s1-b", timeout=10), pair.coordinator.logs()
    newest.start()
    assert wait_until(lambda: both_in_sync(pair), timeout=15)
    assert read(pair) == held_by(newest) == "6"


def test_an_older_copy_does_not_answer_before_it_is_noticed(pair):
    primary = pair.nodes["s1-a"]
    backup = Backup(primary)
    put(pair, "6")
    noticed()
    primary.kill()
    backup.put_back()
    known = primary.env["COORDINATOR_URL"]
    primary.env["COORDINATOR_URL"] = f"http://127.0.0.1:{free_port()}"  # so that it cannot tell
    primary.start()
    assert read(pair) == "6"
    assert shard(pair)["primary"] == "s1-b"

    primary.env["COORDINATOR_URL"] = known
    primary.restart()
    assert wait_until(lambda: both_in_sync(pair), timeout=15), pair.coordinator.logs()
    assert held_by(primary) == "6"


def test_a_backup_that_lacks_nothing_leads_at_once(pair):
    """Nothing was written since. Refusing it would stop the shard for no reason."""
    node = pair.nodes["s1-a"]
    noticed()
    backup = Backup(node)
    kill_all(pair)
    backup.put_back()
    pair.coordinator.start()
    node.start()
    assert wait_until(lambda: shard(pair)["primary"] == "s1-a", timeout=10), pair.coordinator.logs()
    assert read(pair) == "5" and not accused(node, pair.coordinator)


def test_everything_can_go_back_to_a_backup(pair):
    """On purpose, and the coordinator's disk with it."""
    servers = (pair.coordinator, *pair.nodes.values())
    noticed()
    backups = [Backup(server) for server in servers]
    put(pair, "6")
    noticed()
    kill_all(pair)
    for backup, server in zip(backups, servers):
        backup.put_back()
        server.start()
    assert wait_until(lambda: both_in_sync(pair), timeout=15), pair.coordinator.logs()
    assert read(pair) == "5" and not accused(*servers)


def test_hard_stops_while_writing_accuse_nobody(pair):
    """What is remembered may lag behind the disks, but never the other way round."""
    n = 5
    for first, second in (("s1-a", "s1-b"), ("s1-b", "s1-a"), ("s1-a", "s1-b")):
        for _ in range(60):
            n += 1
            put(pair, str(n))
            time.sleep(.02)
        kill_all(pair)
        pair.coordinator.start()
        pair.nodes[first].start()
        assert wait_until(lambda: shard(pair)["primary"] == first, timeout=10), pair.coordinator.logs()
        assert read(pair) == str(n)
        pair.nodes[second].start()
        assert wait_until(lambda: pair.state_of(second) == "UP" and both_in_sync(pair), timeout=15)
    assert not accused(pair.coordinator, *pair.nodes.values())

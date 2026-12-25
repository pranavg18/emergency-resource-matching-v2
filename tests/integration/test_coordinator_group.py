"""Three coordinators: one leads, another takes over, and nothing acknowledged is lost."""

import json
import threading
import time

import pytest
import requests

from tests.integration.conftest import free_port, wait_until

KEY = "request:11111111-1111-4111-8111-111111111111"  # shard 1


def put(url, value, key=KEY, **extra):
    return requests.put(f"{url}/data/{key}", json={"value": json.dumps(value), **extra}, timeout=10)


def get(url, key=KEY):
    return requests.get(f"{url}/data/{key}", timeout=10)


def value(url, key=KEY):
    response = get(url, key)
    assert response.status_code == 200, response.text
    return json.loads(response.json()["value"])


def shard(cluster, number=1):
    return cluster.view()["shards"][number]


def both_up(cluster, number=1):
    return [node["state"] for node in shard(cluster, number)["nodes"]] == ["UP", "UP"]


@pytest.fixture
def cluster(start_cluster):
    """Shard 1 with two nodes, behind three coordinators."""
    cluster = start_cluster(replicas=2, shards=(1,), coordinators=3)
    assert wait_until(lambda: both_up(cluster))
    return cluster


class Writer:
    """Counts up one record, each time from the last version it knows. Not as fast as
    it can: every call is a new connection, and the machine runs out of ports."""

    def __init__(self, url):
        self.url, self.stopped = url, threading.Event()
        self.acknowledged, self.failures, self.longest = 0, [], 0.0
        self.thread = threading.Thread(target=self.run)

    def run(self):
        count, version = 0, put(self.url, {"n": 0}).json()["version"]
        while not self.stopped.wait(.01):
            started = time.monotonic()
            try:
                response = put(self.url, {"n": count + 1}, if_version=version)
                status = response.status_code
                failure = f"{status} {response.text}"
            except requests.RequestException as exc:
                status, failure = None, repr(exc)
            self.longest = max(self.longest, time.monotonic() - started)
            if status == 200:
                count, version = count + 1, response.json()["version"]
                self.acknowledged = count
                continue
            # It may have been carried out all the same. Look, as the services do.
            self.failures.append(f"{failure} after {time.monotonic() - started:.2f} s")
            while not self.stopped.is_set():
                try:
                    envelope = get(self.url).json()
                    count, version = json.loads(envelope["value"])["n"], envelope["version"]
                    assert count >= self.acknowledged, "an acknowledged write is gone"
                    break
                except (requests.RequestException, KeyError):
                    time.sleep(.01)

    def __enter__(self):
        self.thread.start()
        assert wait_until(lambda: self.acknowledged > 5)
        return self

    def __exit__(self, *exc):
        self.stopped.set()
        self.thread.join()

    def goes_on(self):
        before = self.acknowledged
        return wait_until(lambda: self.acknowledged > before + 5, timeout=15)


def test_any_coordinator_answers(cluster):
    group = cluster.coordinator
    leader = group.leader()
    for n, name in enumerate(group.members):
        url = group.members[name].url
        assert put(url, {"n": n}).status_code == 200
        assert all(value(member.url) == {"n": n} for member in group.members.values())
        view = group.cluster(through=name)
        assert view["coordinators"] == [
            {"name": other, "state": "UP", "role": "leader" if other == leader else "follower"} for other in group.members]
        assert requests.get(f"{url}/readyz", timeout=5).status_code == 200
    assert put(url, {}, key="request:nonsense").status_code == 400  # errors come through unchanged
    assert get(url, "request:22222222-2222-4222-8222-222222222222").json()["error"]["code"] == "STORAGE_UNAVAILABLE"


def test_another_takes_over_when_the_leader_dies(cluster):
    group = cluster.coordinator
    with Writer(cluster.url) as writer:
        for _ in range(2):
            leader = group.leader()
            before = group.cluster()["generation"]
            group.members[leader].kill()
            assert writer.goes_on(), group.members[group.others(leader)[0]].logs()
            assert group.leader() != leader and group.cluster()["generation"] > before
            group.members[leader].start()
            assert wait_until(lambda: both_up(cluster) and group.complete())
    assert value(cluster.url)["n"] >= writer.acknowledged
    # Only a call that was on its way to the leader when it died can fail.
    assert len(writer.failures) <= 2, writer.failures


def test_a_leader_that_shuts_down_hands_over(cluster):
    group = cluster.coordinator
    with Writer(cluster.url) as writer:
        for _ in range(3):
            leader = group.leader()
            group.shut_down(leader)
            assert writer.goes_on()
            group.start(leader)
            assert wait_until(lambda: both_up(cluster) and group.complete())
    assert writer.failures == []
    assert writer.longest < 2


def test_a_frozen_leader_can_neither_write_nor_answer_from_the_past(cluster):
    group = cluster.coordinator
    put(cluster.url, {"n": 1})
    leader = group.leader()
    frozen = group.members[leader]
    frozen.pause()
    rest = group.members[group.others(leader)[0]].url
    assert wait_until(lambda: put(rest, {"n": 2}).status_code == 200, timeout=15)
    seen, claims = [], []

    def read():
        seen.append(value(frozen.url))

    def claim(url):
        claims.append(put(url, {"by": url}, if_version=2).status_code)

    # These calls wait in the frozen process and are the first thing it sees.
    threads = [threading.Thread(target=read) for _ in range(5)]
    threads += [threading.Thread(target=claim, args=(url,)) for url in (frozen.url, rest, frozen.url)]
    for thread in threads:
        thread.start()
    time.sleep(.3)
    frozen.resume()
    for thread in threads:
        thread.join()
    assert all(n != {"n": 1} for n in seen), seen
    assert claims.count(200) == 1, claims
    assert group.leader() != leader


def test_one_of_three_is_not_enough(cluster):
    group = cluster.coordinator
    put(cluster.url, {"n": 1})
    leader = group.leader()
    others = group.others(leader)
    for name in others:
        group.members[name].kill()
    assert get(cluster.url).status_code == 503
    # A write needs no coordinator but the leader, which goes on until it notices.
    assert wait_until(lambda: put(cluster.url, {"n": 2}).status_code == 503)
    assert get(cluster.url).json()["error"]["code"] == "STORAGE_UNAVAILABLE"
    assert wait_until(lambda: requests.get(f"{group.members[leader].url}/readyz", timeout=5).status_code == 503)
    group.members[others[0]].start()
    assert wait_until(lambda: put(cluster.url, {"n": 3}).status_code == 200, timeout=15)


def test_a_write_waits_for_the_in_sync_set_to_be_saved(cluster):
    """s1-b misses the write, but the saved set names it until the group agrees on a new one."""
    group = cluster.coordinator
    put(cluster.url, {"n": 1})
    leader = group.leader()
    cluster.nodes["s1-b"].kill()
    for name in group.others(leader):
        group.members[name].pause()
    try:
        assert put(group.members[leader].url, {"n": 2}).status_code == 503
    finally:
        for name in group.others(leader):
            group.members[name].resume()
    assert wait_until(lambda: put(cluster.url, {"n": 3}).status_code == 200, timeout=15)
    assert shard(cluster)["in_sync"] == ["s1-a"]


def test_a_coordinator_that_lost_its_disk_joins_as_a_new_one(cluster):
    group = cluster.coordinator
    put(cluster.url, {"n": 1})
    leader = group.leader()
    name = group.others(leader)[0]
    before = set(group.status(leader)["members"])
    group.members[name].kill()
    group.wipe(name)
    group.members[name].start()
    assert wait_until(group.complete, timeout=15), group.members[name].logs()
    after = set(group.status(leader)["members"])
    assert len(before & after) == 2 and len(after) == 3
    # It counts as a full member: with it, one of the others can be missing.
    group.members[leader].kill()
    assert wait_until(lambda: put(cluster.url, {"n": 2}).status_code == 200, timeout=15), group.members[name].logs()
    assert value(cluster.url) == {"n": 2}


def test_an_emptied_coordinator_does_not_help_to_forget(cluster):
    """Two coordinators know that s1-b is outdated. One of them loses its disk and
    the other is down, so nobody left can tell. The group must wait, not guess."""
    group = cluster.coordinator
    put(cluster.url, {"n": 1})
    leader = group.leader()
    emptied, unaware = group.others(leader)
    group.members[unaware].kill()
    cluster.nodes["s1-b"].kill()
    assert put(cluster.url, {"n": 2}).status_code == 200  # only s1-a has it
    for name in (leader, emptied):
        group.members[name].kill()
    cluster.nodes["s1-a"].kill()
    group.wipe(emptied)

    for name in (emptied, unaware):
        group.members[name].start()
    cluster.nodes["s1-b"].start()
    time.sleep(2)  # ten election timeouts
    assert get(cluster.url).status_code == 503

    group.members[leader].start()
    assert wait_until(group.complete, timeout=15), group.members[emptied].logs()
    assert shard(cluster)["primary"] is None  # s1-b is back, but it is outdated
    cluster.nodes["s1-a"].start()
    assert wait_until(lambda: both_up(cluster), timeout=15)
    assert value(cluster.url) == {"n": 2}


def test_a_group_continues_from_the_state_of_a_single_coordinator(start_group, start_storage_node):
    """The upgrade from one coordinator to three. Only s1-a has the last write,
    and the state file that says so lies with the second of the three."""
    first = start_storage_node(node_id="s1-a", shard=1)
    second = start_storage_node(node_id="s1-b", shard=1)
    path = f"/internal/data/{KEY}"
    for node, n in ((first, 2), (second, 1)):
        for i in range(n):
            requests.put(node.url + path, json={"value": json.dumps({"n": i + 1})}, timeout=5).raise_for_status()

    def leave_state(folders):
        (folders["c-1"] / "in-sync.json").write_text('{"generation": 7, "in_sync": [[], ["s1-a"], []]}')

    group = start_group(prepare=leave_state)
    first.stop()
    second.env["COORDINATOR_URL"] = first.env["COORDINATOR_URL"] = group.url
    second.restart()
    assert wait_until(lambda: [n["state"] for n in group.cluster()["shards"][1]["nodes"]] == ["SYNCING"])
    assert group.cluster()["shards"][1]["primary"] is None
    first.start()
    assert wait_until(lambda: [n["state"] for n in group.cluster()["shards"][1]["nodes"]] == ["UP", "UP"], timeout=15)
    assert value(group.url) == {"n": 2}
    left = {path.name for path in (group.members["c-1"].log_path.parent / "c-1").iterdir()}
    assert "in-sync.json" not in left and "in-sync.json.imported" in left


def test_a_group_takes_only_nodes_that_can_refuse_an_old_coordinator(start_group):
    group = start_group()
    body = {"node_id": "s0-a", "shard": 0, "url": f"http://127.0.0.1:{free_port()}"}
    response = requests.post(f"{group.url}/internal/nodes/register", json=body, timeout=5)
    assert response.status_code == 400 and "needs a newer one" in response.json()["error"]["message"]


@pytest.mark.parametrize("server_id", ["c-9/x", "nonsense", ""])
def test_strangers_cannot_join(start_group, server_id):
    group = start_group()
    assert requests.post(f"{group.url}/internal/coordinators/join", json={"id": server_id}, timeout=5).status_code == 400
    assert group.complete()

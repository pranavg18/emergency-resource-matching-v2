"""The coordinator's data API (contract §4.2): routing, scans and errors, over HTTP."""

import hashlib
import json
import time
from concurrent.futures import ThreadPoolExecutor

import pytest
import requests

from tests.integration.conftest import send_exactly

# Worked examples from the contract (§4.1): key -> owning shard.
SHARD_EXAMPLES = {
    "request:11111111-1111-4111-8111-111111111111": 1,
    "request:22222222-2222-4222-8222-222222222222": 0,
    "request:44444444-4444-4444-8444-444444444444": 2,
    "resource:33333333-3333-4333-8333-333333333333": 2,
}
KEY = "request:11111111-1111-4111-8111-111111111111"  # shard 1


@pytest.fixture
def cluster(start_cluster):
    return start_cluster(replicas=1)


def put(base, key, value, **extra):
    return requests.put(f"{base}/data/{key}", json={"value": value, **extra}, timeout=5)


def get(base, key, **params):
    return requests.get(f"{base}/data/{key}", params=params, timeout=5)


def delete(base, key, **params):
    return requests.delete(f"{base}/data/{key}", params=params, timeout=5)


def scan(base, **params):
    return requests.get(f"{base}/data", params=params, timeout=10)


def test_each_key_lands_on_the_shard_the_contract_names(cluster):
    for key, shard in SHARD_EXAMPLES.items():
        assert put(cluster.url, key, '{"n":1}').status_code == 200
        for node_id, node in cluster.nodes.items():
            direct = requests.get(f"{node.url}/internal/data/{key}", timeout=2)
            expected = 200 if node_id == f"s{shard}-a" else 404
            assert direct.status_code == expected, (key, node_id)


def test_write_read_delete_round_trip(cluster):
    created = put(cluster.url, KEY, '{"status":"PENDING"}')
    assert created.status_code == 200
    assert created.json()["key"] == KEY
    assert created.json()["version"] == 1
    assert created.json()["updated_at"].endswith("Z")

    envelope = get(cluster.url, KEY).json()
    assert envelope["value"] == '{"status":"PENDING"}'
    assert envelope["version"] == 1
    assert envelope["deleted"] is False

    assert put(cluster.url, KEY, '{"status":"MATCHED"}').json()["version"] == 2
    removed = delete(cluster.url, KEY)
    assert removed.status_code == 200
    assert removed.json()["deleted"] is True
    assert removed.json()["version"] == 3
    assert get(cluster.url, KEY).status_code == 404
    assert delete(cluster.url, KEY).status_code == 404


def test_value_bytes_are_preserved_end_to_end(cluster):
    value = '{ "label":"Café 🌊",  "details":"two  spaces" }'
    put(cluster.url, KEY, value)
    through_coordinator = get(cluster.url, KEY).json()["value"]
    on_node = requests.get(f"{cluster.nodes['s1-a'].url}/internal/data/{KEY}", timeout=2).json()["value"]
    assert through_coordinator == on_node == value
    digest = hashlib.sha256(value.encode("utf-8")).hexdigest()
    assert hashlib.sha256(through_coordinator.encode("utf-8")).hexdigest() == digest


def test_conditional_write_conflict_reports_current_version(cluster):
    put(cluster.url, KEY, '{"n":1}', if_version=0)
    response = put(cluster.url, KEY, '{"n":2}', if_version=0)
    assert response.status_code == 409
    error = response.json()["error"]
    assert error["code"] == "VERSION_CONFLICT"
    assert error["current_version"] == 1
    assert put(cluster.url, KEY, '{"n":2}', if_version=1).json()["version"] == 2

    conflict = delete(cluster.url, KEY, if_version=1)
    assert conflict.status_code == 409
    assert conflict.json()["error"]["current_version"] == 2


def test_concurrent_conditional_writes_have_one_winner(cluster):
    put(cluster.url, KEY, '{"availability":1}')

    def claim(i):
        return put(cluster.url, KEY, json.dumps({"availability": 0, "by": i}), if_version=1).status_code

    with ThreadPoolExecutor(max_workers=16) as pool:
        statuses = list(pool.map(claim, range(24)))
    assert statuses.count(200) == 1
    assert statuses.count(409) == 23


def test_scan_merges_every_shard_and_filters(cluster):
    records = {
        "request:11111111-1111-4111-8111-111111111111": {"type": "water", "status": "PENDING"},
        "request:22222222-2222-4222-8222-222222222222": {"type": "food", "status": "PENDING"},
        "request:44444444-4444-4444-8444-444444444444": {"type": "water", "status": "MATCHED"},
        "resource:33333333-3333-4333-8333-333333333333": {"type": "water", "status": "AVAILABLE"},
    }
    for key, value in records.items():
        put(cluster.url, key, json.dumps(value))

    body = scan(cluster.url, prefix="request:").json()
    assert body["count"] == 3
    assert {record["key"] for record in body["records"]} == {k for k in records if k.startswith("request:")}
    assert all(isinstance(record["value"], str) for record in body["records"])

    water = scan(cluster.url, prefix="request:", type="water").json()
    assert water["count"] == 2
    pending_water = scan(cluster.url, prefix="request:", type="water", status="PENDING").json()
    assert [r["key"] for r in pending_water["records"]] == ["request:11111111-1111-4111-8111-111111111111"]

    delete(cluster.url, "request:22222222-2222-4222-8222-222222222222")
    assert scan(cluster.url, prefix="request:").json()["count"] == 2
    assert scan(cluster.url, prefix="resource:").json()["count"] == 1


def test_scan_filters_match_string_fields_only(cluster):
    """A filter keeps a record only if its value is a JSON object whose
    top-level field is a string equal to the parameter."""
    records = {
        "request:11111111-1111-4111-8111-111111111111": '{"type":"water"}',
        "request:22222222-2222-4222-8222-222222222222": '{"type":1}',
        "request:44444444-4444-4444-8444-444444444444": '["type","water"]',
        "request:55555555-5555-4555-8555-555555555555": '{"type":"water","n":NaN}',  # not standard JSON
        "resource:33333333-3333-4333-8333-333333333333": "not json at all",
    }
    for key, value in records.items():
        put(cluster.url, key, value)
    assert scan(cluster.url, prefix="request:").json()["count"] == 4  # no filter: every live record
    assert [r["key"] for r in scan(cluster.url, prefix="request:", type="water").json()["records"]] == [
        "request:11111111-1111-4111-8111-111111111111"
    ]
    assert scan(cluster.url, prefix="request:", type="1").json()["count"] == 0
    assert scan(cluster.url, prefix="resource:").json()["count"] == 1
    assert scan(cluster.url, prefix="resource:", type="water").json()["count"] == 0


def test_pages_run_through_all_shards_in_key_order(cluster):
    stored = {f"request:{n:08x}-0000-4000-8000-000000000000": "OPEN" if n % 5 == 0 else "DONE" for n in range(60)}
    with ThreadPoolExecutor(max_workers=8) as pool:
        for reply in pool.map(lambda item: put(cluster.url, item[0], json.dumps({"status": item[1]})), stored.items()):
            assert reply.status_code == 200
    for status, limit in ((None, 7), (None, 5000), ("DONE", 10), ("OPEN", 3)):
        keys, params = [], {"prefix": "request:", "status": status, "limit": limit}
        while True:
            body = scan(cluster.url, **params).json()
            assert body["count"] == len(body["records"]) <= limit
            keys += [record["key"] for record in body["records"]]
            if "next" not in body:
                break
            params["after"] = body["next"]
        assert keys == [key for key in stored if status in (None, stored[key])]


def test_newest_merges_every_shard(cluster):
    for _ in range(2):  # the second round decides
        for key in SHARD_EXAMPLES:
            put(cluster.url, key, '{"status":"DONE"}')
            time.sleep(.005)  # updated_at has milliseconds
    body = scan(cluster.url, prefix="request:", status="DONE", newest=2).json()
    assert [record["key"] for record in body["records"]] == list(SHARD_EXAMPLES)[2:0:-1]
    assert (body["count"], body["total"]) == (2, 3)


@pytest.mark.parametrize("params", [
    {}, {"prefix": "order:"}, {"prefix": "request:", "type": ""}, {"prefix": "request:", "limit": 0},
    {"prefix": "resource:", "after": KEY}, {"prefix": "request:", "newest": 5},
])
def test_scan_rejects_bad_parameters(cluster, params):
    assert scan(cluster.url, **params).status_code == 400


def test_scan_fails_whole_when_a_shard_has_no_node(start_cluster):
    cluster = start_cluster(replicas=1, shards=(0, 1))
    response = scan(cluster.url, prefix="request:")
    assert response.status_code == 503
    assert response.json()["error"]["code"] == "STORAGE_UNAVAILABLE"


def test_shard_without_nodes_is_503(start_coordinator):
    coordinator = start_coordinator()
    for response in (put(coordinator.url, KEY, '{"n":1}'), get(coordinator.url, KEY), delete(coordinator.url, KEY)):
        assert response.status_code == 503
        assert response.json()["error"]["code"] == "STORAGE_UNAVAILABLE"


@pytest.mark.parametrize(
    "key,body",
    [
        ("request:not-a-uuid", {"value": "{}"}),
        (KEY, {"value": ""}),
        (KEY, {"value": {"nested": True}}),
        (KEY, {"value": "{}", "if_version": -1}),
        (KEY, {"value": "{}", "if_version": "1"}),
        (KEY, {"value": "{}", "if_version": 2**63}),
        (KEY, {}),
        (KEY + "%0A", {"value": "{}"}),
    ],
)
def test_bad_writes_are_rejected_before_routing(start_coordinator, key, body):
    coordinator = start_coordinator()  # no nodes at all: validation must come first
    response = requests.put(f"{coordinator.url}/data/{key}", json=body, timeout=5)
    assert response.status_code == 400
    assert response.json()["error"]["code"] == "INVALID_REQUEST"


@pytest.mark.parametrize(
    "raw",
    [
        b'{"value":"{}","extra":NaN}',
        '{"value":"{}"}'.encode("utf-16"),
        b'{"value":"\xff"}',
        b'{"value":"{}","extra":"\\ud800"}',
    ],
    ids=["nan", "utf-16", "invalid-utf-8", "lone-surrogate-elsewhere"],
)
def test_non_standard_bodies_are_rejected_before_routing(start_coordinator, raw):
    coordinator = start_coordinator()
    for path in (f"/data/{KEY}", "/internal/nodes/register", "/internal/nodes/heartbeat"):
        method = requests.put if path.startswith("/data") else requests.post
        response = method(f"{coordinator.url}{path}", data=raw, headers={"Content-Type": "application/json"}, timeout=5)
        assert response.status_code == 400, path
        assert response.json()["error"]["code"] == "INVALID_REQUEST"


@pytest.mark.parametrize("if_version", ["1\n", str(2**63), "-1", ""])
def test_bad_delete_versions_and_keys_are_rejected_before_routing(start_coordinator, if_version):
    coordinator = start_coordinator()
    assert delete(coordinator.url, KEY, if_version=if_version).status_code == 400
    assert get(coordinator.url, KEY + "%0A").status_code == 400
    assert delete(coordinator.url, KEY + "%0A").status_code == 400


def test_malformed_query_parameters_are_not_ignored(cluster):
    """Ignoring one would delete unconditionally, or scan without the filter."""
    put(cluster.url, KEY, '{"type":"water"}')
    for query in ("if_version=%zz", "if_version=1%", "if_version=1;x=2"):
        status, body = send_exactly(cluster.coordinator, "DELETE", f"/data/{KEY}?{query}")
        assert (status, body["error"]["code"]) == (400, "INVALID_REQUEST"), query
    assert get(cluster.url, KEY).json()["version"] == 1  # still there

    for type_filter, count in (("water", 1), ("water;x", 0), ("%zz", 0)):  # no record has the last two types
        status, body = send_exactly(cluster.coordinator, "GET", f"/data?prefix=request:&type={type_filter}")
        assert (status, body["count"]) == (200, count), type_filter


def test_request_id_reaches_the_nodes_on_writes_reads_and_scans(cluster):
    """Scans fan out on pool threads, which have no request context of their
    own; the id must still reach every shard so a request can be traced."""
    from tests.integration.conftest import wait_until

    def logged_on(node, request_id):
        return request_id in node.log_path.read_text(errors="replace")

    trace = {"X-Request-ID": "trace-write-0001"}
    requests.put(f"{cluster.url}/data/{KEY}", json={"value": "{}"}, headers=trace, timeout=5)
    requests.get(f"{cluster.url}/data/{KEY}", headers={"X-Request-ID": "trace-read-0001"}, timeout=5)
    owner = cluster.nodes["s1-a"]  # KEY lives on shard 1
    assert wait_until(lambda: logged_on(owner, "trace-write-0001"), timeout=5)
    assert wait_until(lambda: logged_on(owner, "trace-read-0001"), timeout=5)

    response = requests.get(
        f"{cluster.url}/data", params={"prefix": "request:"}, headers={"X-Request-ID": "trace-scan-0001"}, timeout=10
    )
    assert response.status_code == 200
    assert response.headers["X-Request-ID"] == "trace-scan-0001"
    for node_id, node in cluster.nodes.items():
        assert wait_until(lambda: logged_on(node, "trace-scan-0001"), timeout=5), node_id

    requests.get(f"{cluster.url}/cluster", headers={"X-Request-ID": "trace-cluster-0001"}, timeout=10)
    for node_id, node in cluster.nodes.items():
        assert wait_until(lambda: logged_on(node, "trace-cluster-0001"), timeout=5), node_id

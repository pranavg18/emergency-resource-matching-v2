"""Storage node data API (contract §4.4), tested over HTTP."""

import hashlib
import json
import re
import time

import pytest
import requests

from tests.integration.conftest import send_exactly

KEY = "request:11111111-1111-4111-8111-111111111111"
OTHER_KEY = "request:22222222-2222-4222-8222-222222222222"
RESOURCE_KEY = "resource:33333333-3333-4333-8333-333333333333"
# RFC 3339, UTC, exactly milliseconds (contract §1). ASCII digits only.
TIMESTAMP = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{3}Z")
MAX_INTEGER = 2**63 - 1  # contract §1: integers must fit in a signed 64-bit integer


@pytest.fixture
def node(start_storage_node):
    return start_storage_node()


def put(node, key, value, **extra):
    return requests.put(f"{node.url}/internal/data/{key}", json={"value": value, **extra}, timeout=2)


def get(node, key, **params):
    return requests.get(f"{node.url}/internal/data/{key}", params=params, timeout=2)


def delete(node, key, **params):
    return requests.delete(f"{node.url}/internal/data/{key}", params=params, timeout=2)


def test_first_write_is_version_1(node):
    response = put(node, KEY, '{"status":"PENDING"}')
    assert response.status_code == 200
    body = response.json()
    assert body["key"] == KEY
    assert body["version"] == 1
    assert TIMESTAMP.fullmatch(body["updated_at"])


def test_each_write_bumps_the_version(node):
    put(node, KEY, '{"n":1}')
    put(node, KEY, '{"n":2}')
    assert put(node, KEY, '{"n":3}').json()["version"] == 3
    assert get(node, KEY).json()["version"] == 3


def test_get_returns_the_envelope(node):
    put(node, KEY, '{"status":"PENDING"}')
    body = get(node, KEY).json()
    assert body["key"] == KEY
    assert body["value"] == '{"status":"PENDING"}'
    assert body["version"] == 1
    assert body["deleted"] is False
    assert TIMESTAMP.fullmatch(body["updated_at"])


@pytest.mark.parametrize(
    "value",
    [
        '{"label":"Café","details":"spaces  and\\nnewlines kept"}',
        '{ "b": 1,   "a": 2 }',
        '{"emoji":"🌊","quote":"\\"x\\""}',
        # Characters some JSON encoders escape differently (<, >, &, U+2028/9):
        # what must survive is the decoded string, not the escaped form.
        '{"html":"<b>&amp;</b>","separators":"\u2028\u2029"}',
        "a\x00b",  # a NUL character is stored and returned like any other
    ],
)
def test_value_bytes_round_trip_exactly(node, value):
    put(node, KEY, value)
    stored = get(node, KEY).json()["value"]
    assert stored == value
    assert hashlib.sha256(stored.encode("utf-8")).digest() == hashlib.sha256(value.encode("utf-8")).digest()


def test_get_missing_key_is_404(node):
    response = get(node, KEY)
    assert response.status_code == 404
    assert response.json()["error"]["code"] == "NOT_FOUND"


def test_delete_leaves_a_tombstone(node):
    put(node, KEY, '{"n":1}')
    response = delete(node, KEY)
    assert response.status_code == 200
    body = response.json()
    assert body["key"] == KEY
    assert body["version"] == 2
    assert body["deleted"] is True
    assert TIMESTAMP.fullmatch(body["updated_at"])

    assert get(node, KEY).status_code == 404
    tombstone = get(node, KEY, include_deleted="true").json()
    assert tombstone["deleted"] is True
    assert tombstone["value"] == ""
    assert tombstone["version"] == 2


def test_write_after_delete_continues_the_version(node):
    put(node, KEY, '{"n":1}')
    delete(node, KEY)
    response = put(node, KEY, '{"n":2}')
    assert response.json()["version"] == 3
    assert get(node, KEY).json()["deleted"] is False


def test_delete_missing_or_deleted_key_is_404(node):
    assert delete(node, KEY).status_code == 404
    put(node, KEY, '{"n":1}')
    delete(node, KEY)
    assert delete(node, KEY).status_code == 404


def test_include_deleted_must_be_a_boolean(node):
    response = get(node, KEY, include_deleted="maybe")
    assert response.status_code == 400


def test_malformed_query_parameters_are_refused_not_ignored(node):
    """Ignoring a bad if_version would turn the delete into an unconditional one."""
    put(node, KEY, '{"n":1}')
    path = f"/internal/data/{KEY}"
    for query in ("if_version=%zz", "if_version=1%", "if_version=1;x=2"):
        status, body = send_exactly(node, "DELETE", f"{path}?{query}")
        assert (status, body["error"]["code"]) == (400, "INVALID_REQUEST"), query
    assert get(node, KEY).json()["version"] == 1  # still there
    for query in ("include_deleted=%zz", "include_deleted=true;"):
        assert send_exactly(node, "GET", f"{path}?{query}")[0] == 400, query


@pytest.mark.parametrize(
    "key",
    [
        "request:not-a-uuid",
        "order:11111111-1111-4111-8111-111111111111",
        "request:11111111-1111-4111-8111-11111111111G",
        "REQUEST:11111111-1111-4111-8111-111111111111",
        "request:11111111-1111-4111-8111-111111111111%0A",  # a trailing newline is not part of a key
    ],
)
def test_malformed_key_is_400(node, key):
    assert put(node, key, '{"n":1}').status_code == 400
    assert get(node, key).status_code == 400
    assert delete(node, key).status_code == 400


@pytest.mark.parametrize(
    "body",
    [
        {"value": ""},
        {"value": {"status": "PENDING"}},
        {"value": 5},
        {},
        ["value"],
    ],
)
def test_bad_value_is_400(node, body):
    response = requests.put(f"{node.url}/internal/data/{KEY}", json=body, timeout=2)
    assert response.status_code == 400
    assert response.json()["error"]["code"] == "INVALID_REQUEST"


def test_invalid_json_is_400(node):
    response = requests.put(
        f"{node.url}/internal/data/{KEY}", data="{not json", headers={"Content-Type": "application/json"}, timeout=2
    )
    assert response.status_code == 400


@pytest.mark.parametrize(
    "raw",
    [
        b'{"value":"{}","extra":NaN}',
        b'{"value":"{}","extra":Infinity}',
        b'{"value":"{}","extra":-Infinity}',
        '{"value":"{}"}'.encode("utf-16"),
        b'{"value":"\xff"}',  # not UTF-8
        b'\xef\xbb\xbf{"value":"{}"}',  # UTF-8 byte order mark
        b'{"value":"{}","extra":"\\udc00"}',  # lone surrogate outside the value
        b'{"value":"{}"} trailing',
        b"",
    ],
    ids=["nan", "infinity", "minus-infinity", "utf-16", "invalid-utf-8", "bom", "lone-surrogate-elsewhere",
         "trailing-data", "empty"],
)
def test_bodies_must_be_standard_json_in_utf8(node, raw):
    response = requests.put(
        f"{node.url}/internal/data/{KEY}", data=raw, headers={"Content-Type": "application/json"}, timeout=2
    )
    assert response.status_code == 400
    assert response.json()["error"]["code"] == "INVALID_REQUEST"
    assert get(node, KEY).status_code == 404


def test_lone_surrogate_is_400(node):
    raw = json.dumps({"value": "x"}).replace('"x"', '"\\ud800"')
    response = requests.put(
        f"{node.url}/internal/data/{KEY}", data=raw, headers={"Content-Type": "application/json"}, timeout=2
    )
    assert response.status_code == 400


def test_data_survives_a_restart(node):
    put(node, KEY, '{"n":1}')
    put(node, OTHER_KEY, '{"n":2}')
    delete(node, OTHER_KEY)
    node.restart()
    assert get(node, KEY).json()["value"] == '{"n":1}'
    assert get(node, OTHER_KEY).status_code == 404
    assert get(node, OTHER_KEY, include_deleted="true").json()["version"] == 2


def test_survives_a_hard_kill(node):
    put(node, RESOURCE_KEY, '{"availability":5}')
    node.kill()
    node.start()
    assert get(node, RESOURCE_KEY).json()["value"] == '{"availability":5}'


# --- Conditional writes ------------------------------------------------------


def test_if_version_zero_creates_only_once(node):
    assert put(node, KEY, '{"n":1}', if_version=0).status_code == 200
    response = put(node, KEY, '{"n":2}', if_version=0)
    assert response.status_code == 409
    error = response.json()["error"]
    assert error["code"] == "VERSION_CONFLICT"
    assert error["current_version"] == 1
    assert get(node, KEY).json()["value"] == '{"n":1}'


def test_if_version_match_writes(node):
    put(node, KEY, '{"n":1}')
    response = put(node, KEY, '{"n":2}', if_version=1)
    assert response.status_code == 200
    assert response.json()["version"] == 2


def test_if_version_mismatch_reports_current_version(node):
    put(node, KEY, '{"n":1}')
    put(node, KEY, '{"n":2}')
    response = put(node, KEY, '{"n":3}', if_version=1)
    assert response.status_code == 409
    assert response.json()["error"]["current_version"] == 2


def test_tombstone_version_counts_as_current(node):
    put(node, KEY, '{"n":1}')
    delete(node, KEY)
    assert put(node, KEY, '{"n":2}', if_version=0).status_code == 409
    assert put(node, KEY, '{"n":2}', if_version=2).json()["version"] == 3


def test_null_if_version_is_unconditional(node):
    put(node, KEY, '{"n":1}')
    assert put(node, KEY, '{"n":2}', if_version=None).status_code == 200


@pytest.mark.parametrize("bad", ["1", 1.5, -1, True, MAX_INTEGER + 1])
def test_bad_if_version_in_body_is_400(node, bad):
    assert put(node, KEY, '{"n":1}', if_version=bad).status_code == 400


def test_largest_if_version_is_a_conflict_not_an_error(node):
    response = put(node, KEY, '{"n":1}', if_version=MAX_INTEGER)
    assert response.status_code == 409
    assert response.json()["error"]["current_version"] == 0


def test_delete_with_if_version(node):
    put(node, KEY, '{"n":1}')
    put(node, KEY, '{"n":2}')
    conflict = delete(node, KEY, if_version=1)
    assert conflict.status_code == 409
    assert conflict.json()["error"]["current_version"] == 2
    assert delete(node, KEY, if_version=2).status_code == 200


@pytest.mark.parametrize("bad", ["abc", "-1", "1.0", "", "1\n", str(MAX_INTEGER + 1)])
def test_bad_if_version_in_query_is_400(node, bad):
    put(node, KEY, '{"n":1}')
    assert delete(node, KEY, if_version=bad).status_code == 400


def test_concurrent_conditional_writes_have_one_winner(node):
    from concurrent.futures import ThreadPoolExecutor

    put(node, RESOURCE_KEY, '{"availability":1}')

    def claim(i):
        return put(node, RESOURCE_KEY, json.dumps({"availability": 0, "claimed_by": i}), if_version=1).status_code

    with ThreadPoolExecutor(max_workers=16) as pool:
        statuses = list(pool.map(claim, range(32)))

    assert statuses.count(200) == 1
    assert statuses.count(409) == 31
    assert get(node, RESOURCE_KEY).json()["version"] == 2


# --- Scan and stats ----------------------------------------------------------


def test_scan_returns_live_records_for_the_prefix(node):
    put(node, KEY, '{"n":1}')
    put(node, OTHER_KEY, '{"n":2}')
    put(node, RESOURCE_KEY, '{"n":3}')
    delete(node, OTHER_KEY)

    response = requests.get(f"{node.url}/internal/data", params={"prefix": "request:"}, timeout=2)
    assert response.status_code == 200
    body = response.json()
    assert body["count"] == 1
    assert [record["key"] for record in body["records"]] == [KEY]
    assert body["records"][0]["value"] == '{"n":1}'

    resources = requests.get(f"{node.url}/internal/data", params={"prefix": "resource:"}, timeout=2).json()
    assert [record["key"] for record in resources["records"]] == [RESOURCE_KEY]


def test_scan_of_empty_store(node):
    body = requests.get(f"{node.url}/internal/data", params={"prefix": "resource:"}, timeout=2).json()
    assert body == {"count": 0, "records": []}


@pytest.mark.parametrize("params", [{}, {"prefix": "order:"}, {"prefix": "req"}, {"prefix": ""}])
def test_scan_needs_a_known_prefix(node, params):
    assert requests.get(f"{node.url}/internal/data", params=params, timeout=2).status_code == 400


def lookup(node, **params):
    return requests.get(f"{node.url}/internal/data", params={"prefix": "request:", **params}, timeout=2)


def test_scan_by_status_type_and_page(node):
    keys = [f"request:{n}0000000-0000-4000-8000-000000000000" for n in range(6)]
    for n, key in enumerate(keys):
        put(node, key, json.dumps({"status": "DONE" if n % 2 else "OPEN", "type": "food" if n == 4 else "water"}))
    put(node, RESOURCE_KEY, '{"status":"OPEN"}')

    def found(**params):
        body = lookup(node, **params).json()
        assert body["count"] == len(body["records"])
        return [record["key"] for record in body["records"]], body.get("next")

    assert found(status="OPEN") == ([keys[0], keys[2], keys[4]], None)
    assert found(status="OPEN", type="food") == ([keys[4]], None)
    assert found(limit=4) == (keys[:4], keys[3])
    assert found(limit=4, after=keys[3]) == (keys[4:], None)
    assert found(status="DONE", limit=2) == ([keys[1], keys[3]], keys[3])
    # A page may hold nothing and still not be the last one.
    assert found(type="food", limit=3) == ([], keys[2])


def test_newest_returns_the_last_written_first(node):
    keys = [f"request:{n}0000000-0000-4000-8000-000000000000" for n in range(4)]
    for key in keys:
        put(node, key, '{"status":"DONE"}')
        time.sleep(.005)  # updated_at has milliseconds
    put(node, keys[1], '{"status":"DONE","again":true}')
    body = lookup(node, status="DONE", newest=2).json()
    assert [record["key"] for record in body["records"]] == [keys[1], keys[3]]
    assert (body["count"], body["total"]) == (2, 4)
    assert "next" not in body


@pytest.mark.parametrize("params", [
    {"status": ""}, {"type": ""}, {"limit": 0}, {"limit": 5001}, {"limit": "x"}, {"after": "request:"},
    {"after": RESOURCE_KEY}, {"newest": 5}, {"newest": 0, "status": "A"}, {"newest": 5, "status": "A", "limit": 5},
])
def test_scan_refuses_bad_lookups(node, params):
    assert lookup(node, **params).status_code == 400


# --- Coordinator generations --------------------------------------------------


def as_coordinator(node, generation, method, path, **kwargs):
    headers = {} if generation is None else {"X-Coordinator-Generation": str(generation)}
    return requests.request(method, node.url + path, headers=headers, timeout=5, **kwargs)


REPLICA = {"value": "{}", "version": 9, "updated_at": "2026-11-18T09:00:00.000Z"}
CHANGES = [("PUT", f"/internal/data/{KEY}", {"value": "{}"}), ("DELETE", f"/internal/data/{KEY}", None),
           ("PUT", f"/internal/replica/{KEY}", REPLICA),
           ("POST", "/internal/sync/run", {"source_url": "http://127.0.0.1:1", "final": True, "epoch": 2**62})]
READS = [f"/internal/data/{KEY}", "/internal/data?prefix=request:"]


def test_a_replaced_coordinator_is_refused_everywhere(node):
    assert as_coordinator(node, 5, "PUT", f"/internal/data/{KEY}", json={"value": '{"n":1}'}).status_code == 200
    assert as_coordinator(node, 6, "GET", READS[0]).status_code == 200  # a read is enough to be known
    node.restart()
    replies = [as_coordinator(node, old, method, path, json=body) for old in (5, None) for method, path, body in CHANGES]
    replies += [as_coordinator(node, 5, "GET", path) for path in READS]
    for reply in replies:
        assert reply.status_code == 409, reply.request.url
        assert reply.json()["error"]["code"] == "STALE_COORDINATOR"
        assert reply.json()["error"]["current_generation"] == 6
    # Other nodes sync from this one, and people look into it, without a generation.
    assert as_coordinator(node, None, "GET", READS[0]).json()["value"] == '{"n":1}'
    assert as_coordinator(node, 6, "PUT", f"/internal/data/{KEY}", json={"value": "{}"}).json()["version"] == 2


def test_a_new_coordinator_takes_over_with_one_call(node):
    assert as_coordinator(node, 5, "POST", "/internal/takeover", json={}).status_code == 200
    assert as_coordinator(node, 4, "POST", "/internal/takeover", json={}).status_code == 409
    assert as_coordinator(node, 4, "GET", READS[1]).status_code == 409


@pytest.mark.parametrize("generation", ["-1", "x", "1.5", str(MAX_INTEGER + 1)])
def test_a_malformed_generation_is_400(node, generation):
    assert as_coordinator(node, generation, "PUT", f"/internal/data/{KEY}", json={"value": "{}"}).status_code == 400
    assert as_coordinator(node, generation, "GET", READS[1]).status_code == 400


def test_stats(start_storage_node):
    node = start_storage_node(node_id="s2-b", shard=2)
    assert requests.get(f"{node.url}/internal/stats", timeout=2).json() == {
        "node_id": "s2-b", "shard": 2, "keys": 0, "tombstones": 0, "max_version": 0,
    }
    put(node, KEY, '{"n":1}')
    put(node, KEY, '{"n":2}')
    put(node, OTHER_KEY, '{"n":1}')
    delete(node, OTHER_KEY)
    assert requests.get(f"{node.url}/internal/stats", timeout=2).json() == {
        "node_id": "s2-b", "shard": 2, "keys": 1, "tombstones": 1, "max_version": 2,
    }

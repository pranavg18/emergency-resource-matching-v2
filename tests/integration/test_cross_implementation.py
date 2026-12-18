"""A storage node opens a node.db written by the other implementation.

The SQLite schema and file location are part of the contract (§4.5), so one
implementation can take over the other's volume, as when a Kubernetes
StatefulSet is rolled from the Python image to the Go image, or back.
"""

import shutil

import pytest
import requests

KEYS = [
    "request:11111111-1111-4111-8111-111111111111",
    "request:22222222-2222-4222-8222-222222222222",
    "resource:33333333-3333-4333-8333-333333333333",
]
TS = "2026-11-18T09:00:00.000Z"

pytestmark = pytest.mark.skipif(shutil.which("go") is None, reason="needs Go to build the Go storage node")


def row(node, key):
    response = requests.get(f"{node.url}/internal/data/{key}", params={"include_deleted": "true"}, timeout=2)
    return response.json() if response.status_code == 200 else None


def snapshot(node):
    return {
        "rows": {key: row(node, key) for key in KEYS},
        "digest": requests.get(f"{node.url}/internal/sync/digest", timeout=2).json()["entries"],
        "stats": {k: v for k, v in requests.get(f"{node.url}/internal/stats", timeout=2).json().items()},
        "scan": requests.get(f"{node.url}/internal/data", params={"prefix": "request:"}, timeout=2).json(),
    }


@pytest.mark.parametrize("writer,reader", [("python", "go"), ("go", "python")])
def test_a_node_reads_the_file_the_other_implementation_wrote(start_storage_node, tmp_path, writer, reader):
    data_dir = tmp_path / "volume"
    first = start_storage_node(node_id="s1-a", shard=1, data_dir=data_dir, impl=writer)
    url = f"{first.url}/internal"
    assert requests.put(f"{url}/data/{KEYS[0]}", json={"value": '{"label":"Café 🌊","x":"a\u0000b"}'},
                        timeout=2).status_code == 200
    assert requests.put(f"{url}/data/{KEYS[1]}", json={"value": "{}"}, timeout=2).status_code == 200
    assert requests.delete(f"{url}/data/{KEYS[1]}", timeout=2).status_code == 200  # a tombstone
    assert requests.put(f"{url}/replica/{KEYS[2]}", json={"value": '{"type":"water"}', "version": 7,
                        "deleted": False, "updated_at": TS}, timeout=2).status_code == 200
    before = snapshot(first)
    first.stop()

    second = start_storage_node(node_id="s1-a", shard=1, data_dir=data_dir, impl=reader)
    assert snapshot(second) == before
    # Versions carry on from the other implementation's rows.
    response = requests.put(f"{second.url}/internal/data/{KEYS[2]}", json={"value": "{}", "if_version": 7}, timeout=2)
    assert response.json()["version"] == 8

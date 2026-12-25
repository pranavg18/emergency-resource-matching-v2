"""The services' storage client against the real storage layer.

`common.storage.StorageClient` is how every service reaches the coordinator.
Here it talks to a coordinator and storage nodes started as processes, so the
services' side of the contract is checked against whichever implementation
of the storage layer is running.
"""

import json

import pytest
import requests

from common.config import INTERNAL_HTTP_TIMEOUT_S
from common.core import APIError, Conflict
from common.storage import StorageClient

KEY = "resource:00000000-0000-0000-0000-000000000001"
SECOND_KEY = "resource:00000000-0000-0000-0000-000000000002"


@pytest.fixture
def cluster(start_cluster):
    return start_cluster(replicas=1)


@pytest.fixture
def calls(monkeypatch):
    """Timeouts of every call the client makes; the calls still go out."""
    timeouts = []
    real_request = requests.request

    def spy(method, url, **kwargs):
        timeouts.append(kwargs.get("timeout"))
        return real_request(method, url, **kwargs)

    monkeypatch.setattr(requests, "request", spy)
    return timeouts


def test_wire_format_cas_round_trip_and_filter(cluster, calls):
    client = StorageClient(cluster.url)
    value = {"type": "water", "details": "Hindi: पानी", "availability": 2}
    created = client.put(KEY, value, 0)
    assert created["key"] == KEY and created["version"] == 1
    assert created["value"] == value and created["deleted"] is False
    wire = requests.get(f"{cluster.url}/data/{KEY}", timeout=5).json()
    assert isinstance(wire["value"], str) and json.loads(wire["value"]) == value
    assert client.get(KEY)["value"] == value
    client.put(SECOND_KEY, {"type": "food"}, 0)
    assert [record["key"] for record in client.scan("resource:", "water")] == [KEY]
    assert client.scan("resource:", "water", "AVAILABLE") == []
    with pytest.raises(Conflict):
        client.put(KEY, {"type": "water", "availability": 0}, 0)
    assert client.put(KEY, {**value, "availability": 1}, 1)["version"] == 2
    assert client.ready()
    assert calls and all(timeout == INTERNAL_HTTP_TIMEOUT_S for timeout in calls)


def test_a_scan_returns_every_record_whatever_the_page_size(cluster, calls, monkeypatch):
    client = StorageClient(cluster.url)
    keys = [f"resource:{n:08x}-0000-4000-8000-000000000000" for n in range(20)]
    for n, key in enumerate(keys):
        client.put(key, {"status": "BUSY" if n % 4 else "AVAILABLE"}, 0)
    calls.clear()
    monkeypatch.setattr("common.storage.PAGE", 6)
    assert [record["key"] for record in client.scan("resource:")] == keys
    assert [record["key"] for record in client.scan("resource:", status="AVAILABLE")] == keys[::4]
    assert len(calls) >= 5


def test_not_found_and_tombstone_are_404(cluster):
    client = StorageClient(cluster.url)
    with pytest.raises(APIError) as missing:
        client.get(KEY)
    assert missing.value.status == 404
    client.put(KEY, {"type": "water"}, 0)
    assert requests.delete(f"{cluster.url}/data/{KEY}", params={"if_version": 1}, timeout=5).status_code == 200
    assert client.scan("resource:") == []
    with pytest.raises(APIError) as deleted:
        client.get(KEY)
    assert deleted.value.status == 404


def test_service_lifecycle_through_the_real_storage_layer(cluster):
    from services.matching_service.app import create_app as matching_app
    from services.request_service.app import create_app as request_app
    from services.resource_service.app import create_app as resource_app

    storage = StorageClient(cluster.url)
    events = []
    requests_api = request_app(storage, lambda *event: events.append(event)).test_client()
    resources_api = resource_app(storage, lambda *a: None).test_client()
    matcher_app = matching_app(storage)
    matching_api = matcher_app.test_client()
    location = {"lat": 28.61, "lon": 77.20}
    resource = resources_api.post("/resources", json={
        "type": "water", "location": location, "availability": 1,
    })
    assert resource.status_code == 201
    request = requests_api.post("/requests", json={
        "type": "water", "location": location, "details": "clean water",
    })
    assert request.status_code == 201 and request.json["queued"]
    request_id, resource_id = request.json["id"], resource.json["id"]
    assert events[0][0] == "request.created"
    assert events[0][1]["request_id"] == request_id

    first = matching_api.post("/match/" + request_id)
    repeated = matching_api.post("/match/" + request_id)
    assert first.status_code == repeated.status_code == 200
    assert first.json["matched"] and repeated.json["matched"]
    assert first.json["resource"]["id"] == resource_id
    claimed = storage.get("resource:" + resource_id)
    assert claimed["value"]["availability"] == 0
    assert list(claimed["value"]["assigned_request_ids"]) == [request_id]
    wire = requests.get(f"{cluster.url}/data/resource:{resource_id}", timeout=5).json()
    assert isinstance(wire["value"], str)
    assert json.loads(wire["value"]) == claimed["value"]
    assert requests_api.get("/requests/" + request_id).json["status"] == "MATCHED"

    status_url = f"/requests/{request_id}/status"
    assert requests_api.put(status_url, json={"status": "IN_PROGRESS"}).status_code == 200
    assert requests_api.put(status_url, json={"status": "COMPLETED"}).status_code == 200
    assert events[-1][0] == "request.closed"
    # Exercise the recovery path too: cleanup works even if the close message
    # has not been consumed, and repeating reconciliation cannot over-release.
    matcher_app.extensions["matcher"].sweep(lambda *event: events.append(event))
    matcher_app.extensions["matcher"].sweep(lambda *event: events.append(event))
    restored = storage.get("resource:" + resource_id)
    assert restored["version"] > claimed["version"]
    assert restored["value"]["availability"] == 1
    assert restored["value"]["assigned_request_ids"] == {}
    listed = resources_api.get("/resources?type=water").json["resources"]
    assert listed == [restored["value"]]

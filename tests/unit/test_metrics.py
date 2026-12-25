"""GET /metrics on the Python services, and what the matcher records."""
import json
import logging
import uuid
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import Mock

import pytest
from prometheus_client import REGISTRY

from common.core import TYPES, Unavailable, new_record
from common.storage import FakeStorage
from services.matching_service.app import create_app as matching_app
from services.matching_service.engine import Matcher
from services.request_service.app import create_app as request_app
from services.resource_service.app import create_app as resource_app

HERE = {"lat": 28.6139, "lon": 77.2090, "label": "Ward 12"}
SECONDS = "emergency_http_request_duration_seconds_count"


def sample(name, **labels):
    return REGISTRY.get_sample_value(name, labels) or 0


def seed(storage, kind="shelter", resource=False, **fields):
    value = new_record({"type": kind, "details": "two adults", "location": HERE, "availability": 1}, resource)
    value.update(fields)
    storage.put(("resource:" if resource else "request:") + value["id"], value, 0)
    return value["id"]


@pytest.mark.parametrize("build", [lambda s: request_app(s, lambda *a: None),
                                   lambda s: resource_app(s, lambda *a: None), matching_app])
def test_every_service_serves_its_metrics_quietly(build, caplog):
    caplog.set_level(logging.INFO, logger="emergency")
    client = build(FakeStorage()).test_client()
    before = sample(SECONDS, method="GET", route="/metrics", status="200")
    reply = client.get("/metrics")
    assert reply.status_code == 200 and reply.content_type.startswith("text/plain")
    assert "# TYPE emergency_http_request_duration_seconds histogram" in reply.text
    assert not caplog.records
    assert sample(SECONDS, method="GET", route="/metrics", status="200") == before


def test_ids_and_locations_never_appear_and_never_add_series():
    storage = FakeStorage()
    client = request_app(storage, lambda *a: None).test_client()

    def use(times):
        for _ in range(times):
            created = client.post("/requests", json={"type": "water", "details": "two adults", "location": HERE})
            client.get("/requests/" + created.json["id"])
            client.get("/requests/" + str(uuid.uuid4()))
            client.get("/" + uuid.uuid4().hex)
            client.open("/requests", method="X" + uuid.uuid4().hex)
        text = client.get("/metrics").text
        for secret in ("28.6139", "77.209", "Ward 12", "two adults", created.json["id"]):
            assert secret not in text
        return {line.rsplit(" ", 1)[0] for line in text.splitlines()}

    found = sample(SECONDS, method="GET", route="/requests/<request_id>", status="200")
    series = use(3)
    assert use(20) == series
    assert sample(SECONDS, method="GET", route="/requests/<request_id>", status="200") == found + 23


def test_rare_events_have_a_series_before_they_first_happen():
    """Prometheus sees no increase in a counter that first appears at 1."""
    text = matching_app(FakeStorage()).test_client().get("/metrics").text
    names = {line.split(" ")[0] for line in text.splitlines()}
    assert "emergency_http_server_errors_total" in names
    assert {f'emergency_match_seconds_count{{type="{kind}"}}' for kind in TYPES} <= names
    assert {f'emergency_background_task_seconds_count{{task="{task}"}}' for task in ("sweep", "rematch")} <= names


def test_server_errors_are_counted_and_client_errors_are_not():
    storage = FakeStorage()
    client = resource_app(storage, lambda *a: None).test_client()
    before = sample("emergency_http_server_errors_total")
    assert client.get("/resources?type=fire").status_code == 400
    assert sample("emergency_http_server_errors_total") == before
    storage.scan = Mock(side_effect=Unavailable())
    assert client.get("/resources").status_code == 503
    assert sample("emergency_http_server_errors_total") == before + 1


def test_a_match_is_timed_once_however_many_workers_race():
    storage = FakeStorage()
    seed(storage, resource=True, availability=5)
    request_id = seed(storage)
    before = sample("emergency_match_seconds_count", type="shelter")
    with ThreadPoolExecutor(8) as pool:
        assert all(pool.map(lambda _: Matcher(storage).match(request_id)["matched"], range(24)))
    assert sample("emergency_match_seconds_count", type="shelter") == before + 1


def test_the_time_runs_from_the_creation_of_the_request():
    storage = FakeStorage()
    seed(storage, resource=True)
    request_id = seed(storage, created_at="2026-01-01T00:00:00.000Z")
    before = sample("emergency_match_seconds_sum", type="shelter")
    Matcher(storage).match(request_id)
    assert sample("emergency_match_seconds_sum", type="shelter") - before > 24 * 3600


def test_waiting_requests_are_counted_after_each_pass():
    storage = FakeStorage()
    seed(storage, "food", resource=True)
    for kind, count in (("food", 3), ("shelter", 2)):
        for _ in range(count):
            seed(storage, kind, status="UNMATCHED")
    matcher = Matcher(storage)
    matcher.rematch()
    waiting = {kind: sample("emergency_requests_waiting", type=kind) for kind in TYPES}
    assert waiting == {"food": 2, "shelter": 2, "water": 0, "medicine": 0, "transportation": 0}
    for record in storage.scan("request:"):
        storage.put(record["key"], {**record["value"], "status": "CANCELLED"}, record["version"])
    matcher.rematch()
    assert all(sample("emergency_requests_waiting", type=kind) == 0 for kind in TYPES)


def test_access_logs_are_unchanged(caplog):
    caplog.set_level(logging.INFO, logger="emergency")
    resource_app(FakeStorage(), lambda *a: None).test_client().get("/resources")
    record = json.loads(caplog.records[-1].message)
    assert record["path"] == "/resources" and record["duration_ms"] >= 0

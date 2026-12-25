"""An UNMATCHED request keeps waiting: it is matched once a suitable unit is free."""
import json
import queue
import threading
import time
from contextlib import contextmanager
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from common.core import Unavailable, new_record
from common.messaging import topology
from common.storage import FakeStorage
from services.matching_service.engine import Matcher
from services.matching_service.worker import Worker
from services.request_service.app import create_app as request_app
from services.resource_service.app import create_app as resource_app

HERE = {"lat": 28.61, "lon": 77.20}
FAR = {"lat": 12.97, "lon": 77.59}
QUEUES = {"request.created": "match.requests", "request.closed": "match.released",
          "resource.available": "match.available"}


class Broker:
    """RabbitMQ's part, in memory: hands each published event to its consumer."""

    is_open = True

    def __init__(self):
        self.events = queue.Queue()
        self.down = False

    def publish(self, event, message):
        if self.down:
            raise OSError("broker down")
        self.events.put(("request.created" if event == "retry" else event, json.dumps(message)))

    def connection(self):
        if self.down:
            raise OSError("broker down")
        callbacks = {}

        def deliver(**kwargs):
            try:
                event, raw = self.events.get(timeout=.05)
            except queue.Empty:
                return
            callbacks[QUEUES[event]](Mock(), SimpleNamespace(routing_key=event, delivery_tag=1,
                                     redelivered=False), SimpleNamespace(correlation_id="t"), raw)

        channel = Mock(basic_consume=lambda name, callback: callbacks.update({name: callback}))
        return Mock(is_open=True, channel=lambda: channel, process_data_events=deliver)


@pytest.fixture
def broker(monkeypatch):
    broker = Broker()
    module = "services.matching_service.worker."
    monkeypatch.setattr(module + "connection", broker.connection)
    monkeypatch.setattr(module + "topology", lambda channel: None)
    monkeypatch.setattr(module + "publish", broker.publish)
    return broker


@contextmanager
def matching(storage, monkeypatch, sweep_every, workers=1):
    """Run the matching service's real background threads."""
    monkeypatch.setenv("SWEEP_INTERVAL_S", str(sweep_every))
    running = [Worker(Matcher(storage)) for _ in range(workers)]
    for worker in running:
        worker.start()
    try:
        yield running
    finally:
        for worker in running:
            assert worker.shutdown(timeout=10)


def until(condition, timeout=6):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return True
        time.sleep(.02)
    return False


def waiting(storage, created_at=None, **fields):
    value = new_record({"type": "water", "details": "water needed", "location": HERE, **fields})
    value.update(status="UNMATCHED", queued=True, created_at=created_at or value["created_at"])
    value.update({name: fields[name] for name in ("status", "queued") if name in fields})
    storage.put("request:" + value["id"], value, 0)
    return value["id"]


def resource(storage, **fields):
    value = new_record({"type": "water", "location": HERE, "availability": 1, **fields}, resource=True)
    value["status"] = fields.get("status", value["status"])
    storage.put("resource:" + value["id"], value, 0)
    return value["id"]


def request_status(storage, request_id):
    return storage.get("request:" + request_id)["value"]["status"]


def test_sweep_matches_a_waiting_request_while_the_broker_is_down(broker, monkeypatch):
    storage = FakeStorage()
    request_id = waiting(storage)
    broker.down = True
    with matching(storage, monkeypatch, sweep_every=1):
        time.sleep(.5)
        resource_id = resource(storage)
        assert until(lambda: request_status(storage, request_id) == "MATCHED")
    assert storage.get("request:" + request_id)["value"]["assigned_resource_id"] == resource_id


@pytest.mark.parametrize("change", ["registered", "raised", "online", "released"])
def test_a_waiting_request_does_not_wait_for_the_next_sweep(broker, monkeypatch, change):
    storage = FakeStorage()
    resources = resource_app(storage, broker.publish).test_client()
    requests = request_app(storage, broker.publish).test_client()
    if change == "raised":
        path = f"/resources/{resource(storage, availability=0)}/status"
        act = lambda: resources.put(path, json={"availability": 1})  # noqa: E731
    elif change == "online":
        path = f"/resources/{resource(storage, status='OFFLINE')}/status"
        act = lambda: resources.put(path, json={"status": "AVAILABLE"})  # noqa: E731
    elif change == "released":
        resource(storage)
        served = waiting(storage)
        assert Matcher(storage).match(served)["matched"]
        act = lambda: requests.put(f"/requests/{served}/status", json={"status": "CANCELLED"})  # noqa: E731
    else:
        act = lambda: resources.post(  # noqa: E731
            "/resources", json={"type": "water", "location": HERE, "availability": 1})
    request_id = waiting(storage)
    with matching(storage, monkeypatch, sweep_every=3600):
        time.sleep(1.3)  # Let the sweep at startup finish, so that it cannot do the work.
        assert request_status(storage, request_id) == "UNMATCHED"
        assert act().status_code in (200, 201)
        assert until(lambda: request_status(storage, request_id) == "MATCHED")


def test_the_longest_wait_is_served_first(broker, monkeypatch):
    storage = FakeStorage()
    ids = [waiting(storage, created_at=f"2026-01-01T00:00:0{second}.000Z") for second in (4, 1, 3, 0, 2)]
    resource_id = resource(storage, availability=2)
    with matching(storage, monkeypatch, sweep_every=1):
        assert until(lambda: storage.get("resource:" + resource_id)["value"]["availability"] == 0)
        time.sleep(1.5)  # Another sweep must not change the outcome.
    assert [request_status(storage, i) for i in ids] == [
        "UNMATCHED", "MATCHED", "UNMATCHED", "MATCHED", "UNMATCHED"]


def test_two_matchers_never_give_a_unit_out_twice(broker, monkeypatch):
    storage = FakeStorage()
    ids = [waiting(storage) for _ in range(40)]
    resource_id = resource(storage, availability=10)
    with matching(storage, monkeypatch, sweep_every=1, workers=2):
        assert until(lambda: sum(request_status(storage, i) == "MATCHED" for i in ids) == 10)
        time.sleep(1.5)
    value = storage.get("resource:" + resource_id)["value"]
    matched = {i for i in ids if request_status(storage, i) == "MATCHED"}
    assert value["availability"] == 0 and set(value["assigned_request_ids"]) == matched
    assert len(matched) == 10


@pytest.mark.parametrize("status", ["PENDING", "UNMATCHED"])
def test_a_match_cut_off_halfway_is_finished(broker, monkeypatch, status):
    """The matcher dies after it takes the last unit and before it saves the match."""
    class Killed(BaseException):
        pass

    storage = FakeStorage()
    request_id, resource_id = waiting(storage, status=status), resource(storage)
    matcher = Matcher(storage)
    claim = matcher.claim

    def die(*args):
        claim(*args)
        raise Killed

    matcher.claim = die
    with pytest.raises(Killed):
        matcher.match(request_id)
    assert request_status(storage, request_id) == status
    with matching(storage, monkeypatch, sweep_every=1):
        assert until(lambda: request_status(storage, request_id) == "MATCHED")
    value = storage.get("resource:" + resource_id)["value"]
    assert value["availability"] == 0 and set(value["assigned_request_ids"]) == {request_id}


def test_only_requests_that_a_free_unit_can_serve_are_searched():
    storage = FakeStorage()
    for fields in ({"type": "food"}, {"location": FAR}, {"status": "OFFLINE"}, {"availability": 0}):
        resource(storage, **fields)
    waiting(storage)
    matcher = Matcher(storage)
    matcher.match = Mock(return_value={"matched": True})
    matcher.rematch()
    matcher.match.assert_not_called()
    for _ in range(5):
        waiting(storage)
    resource(storage, availability=2)
    matcher.rematch()
    assert matcher.match.call_count == 2  # One search for each free unit, not for each request.


def test_records_that_are_not_resources_are_skipped():
    storage = FakeStorage()
    storage.put("resource:stray", {"note": "written by hand"}, 0)
    request_id = waiting(storage)
    resource(storage)
    Matcher(storage).rematch()
    assert request_status(storage, request_id) == "MATCHED"


def test_no_waiting_requests_cost_one_scan():
    storage = FakeStorage()
    resource(storage)
    storage.scan = Mock(wraps=storage.scan)
    Matcher(storage).rematch()
    storage.scan.assert_called_once_with("request:", status="UNMATCHED")


def test_no_pass_reads_closed_requests():
    storage = FakeStorage()
    for status in ("PENDING", "UNMATCHED"):
        waiting(storage, status=status)
    resource(storage)
    storage.scan = Mock(wraps=storage.scan)
    matcher = Matcher(storage)
    matcher.sweep(Mock())
    matcher.rematch()
    reads = [call.kwargs.get("status") for call in storage.scan.call_args_list if call.args == ("request:",)]
    assert reads == ["PENDING", "UNMATCHED"]


@pytest.mark.parametrize("queued", [True, False])
def test_a_pending_request_without_a_message_is_matched(broker, monkeypatch, queued):
    """Its message is lost, or could never be sent. Only the sweep can find it."""
    storage = FakeStorage()
    lost = waiting(storage, "2026-01-01T00:00:00.000Z", status="PENDING", queued=queued)
    recent = waiting(storage, status="PENDING")  # Its message may still arrive.
    resource(storage, availability=2)
    broker.down = True
    with matching(storage, monkeypatch, sweep_every=1):
        assert until(lambda: request_status(storage, lost) == "MATCHED")
        time.sleep(1.5)
    assert request_status(storage, recent) == "PENDING"


def test_a_late_message_after_the_sweep_gave_up_changes_nothing():
    storage = FakeStorage()
    request_id = waiting(storage, "2026-01-01T00:00:00.000Z", status="PENDING")
    resource_id = resource(storage, availability=2)
    matcher = Matcher(storage)
    matcher.sweep(Mock())
    matcher.rematch()
    Worker(matcher).handle({"request_id": request_id, "attempt": 0})
    value = storage.get("resource:" + resource_id)["value"]
    assert value["availability"] == 1 and set(value["assigned_request_ids"]) == {request_id}


def test_a_request_that_fails_does_not_hold_up_the_others():
    storage = FakeStorage()
    ids = [waiting(storage, created_at=f"2026-01-01T00:00:0{second}.000Z") for second in range(3)]
    resource(storage, availability=3)
    matcher = Matcher(storage)
    match = matcher.match

    def first_is_busy_second_is_cancelled(request_id):
        if request_id == ids[0]:
            raise Unavailable("matching contention; retry")
        if request_id == ids[1]:
            request_app(storage, Mock()).test_client().put(
                f"/requests/{request_id}/status", json={"status": "CANCELLED"})
        return match(request_id)

    matcher.match = first_is_busy_second_is_cancelled
    matcher.rematch()
    assert [request_status(storage, i) for i in ids] == ["UNMATCHED", "CANCELLED", "MATCHED"]


def test_a_damaged_request_does_not_hold_up_the_others():
    """The queue drops it as a dead letter. The sweep then finds it PENDING for too long."""
    storage = FakeStorage()
    resource(storage, availability=2)
    damaged = waiting(storage, "2026-01-01T00:00:00.000Z", status="PENDING")
    record = storage.get("request:" + damaged)
    del record["value"]["location"]
    storage.put(record["key"], record["value"], record["version"])
    healthy = waiting(storage)
    matcher = Matcher(storage)
    matcher.sweep(Mock())
    matcher.rematch()
    assert request_status(storage, healthy) == "MATCHED"


def test_shutdown_stops_between_two_requests():
    storage = FakeStorage()
    ids = [waiting(storage) for _ in range(3)]
    resource(storage, availability=3)
    stop = threading.Event()
    matcher = Matcher(storage)
    match = matcher.match

    def shut_down_after_the_first(request_id):
        stop.set()
        return match(request_id)

    matcher.match = shut_down_after_the_first
    matcher.rematch(stop.is_set)
    assert sum(request_status(storage, i) == "MATCHED" for i in ids) == 1


def test_a_burst_of_changes_shares_a_few_passes(broker, monkeypatch):
    matcher = Mock()
    monkeypatch.setenv("SWEEP_INTERVAL_S", "3600")
    worker = Worker(matcher)
    began = time.monotonic()
    worker.start()
    for _ in range(200):
        broker.publish("resource.available", {"resource_id": "r"})
    assert until(broker.events.empty)
    time.sleep(1.5)
    started = time.monotonic()
    worker.stop.set()  # All that the signal handler does; idle threads must notice.
    for thread in worker.threads:
        thread.join(5)
    assert not any(thread.is_alive() for thread in worker.threads)
    assert time.monotonic() - started < 4
    # Passes start at least a second apart, however many events there were.
    assert 1 <= matcher.rematch.call_count <= time.monotonic() - began + 1


def test_resources_are_announced_only_when_they_can_serve():
    storage, publish = FakeStorage(), Mock()
    client = resource_app(storage, publish).test_client()
    body = {"type": "water", "location": HERE}
    assert client.post("/resources", json={**body, "availability": 0}).status_code == 201
    publish.assert_not_called()
    created = client.post("/resources", json={**body, "availability": 2}, headers={"X-Request-ID": "trace"})
    message = {"resource_id": created.json["id"], "correlation_id": "trace"}
    publish.assert_called_once_with("resource.available", message)
    path = f"/resources/{created.json['id']}/status"
    for payload in ({"status": "OFFLINE"}, {"availability": 0}, {"availability": -1}):
        client.put(path, json=payload)
    publish.assert_called_once()
    client.put(path, json={"availability": 3, "status": "AVAILABLE"})
    assert publish.call_count == 2


def test_a_broker_failure_does_not_fail_the_resource_calls():
    storage = FakeStorage()
    client = resource_app(storage, Mock(side_effect=OSError("broker down"))).test_client()
    created = client.post("/resources", json={"type": "water", "location": HERE, "availability": 1})
    assert created.status_code == 201
    reply = client.put(f"/resources/{created.json['id']}/status", json={"availability": 2})
    assert reply.status_code == 200 and reply.json["availability"] == 2


def test_the_event_has_a_durable_queue():
    channel = Mock()
    topology(channel)
    arguments = {"x-dead-letter-exchange": "", "x-dead-letter-routing-key": "match.dead"}
    channel.queue_declare.assert_any_call(queue="match.available", durable=True, arguments=arguments)
    channel.queue_bind.assert_any_call(queue="match.available", exchange="emergency",
                                       routing_key="resource.available")

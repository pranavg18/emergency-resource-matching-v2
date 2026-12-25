"""client.demo only looks at its own run's requests, whatever else is stored."""

from types import SimpleNamespace

from client.demo import Demo


def test_settled_skips_foreign_and_malformed_request_records(monkeypatch):
    demo = Demo(SimpleNamespace(coordinator="http://coordinator.invalid"))
    stored = [
        {"id": "a", "status": "MATCHED"},
        {"id": "b", "status": "PENDING"},
        {"type": "water", "status": "MATCHED", "phase": "left by another tool"},
        {"id": "y", "status": "UNMATCHED"},
    ]
    monkeypatch.setattr(demo.storage, "scan", lambda prefix, status: [
        {"key": "request:x", "value": value} for value in stored if value["status"] == status])

    assert demo.settled({"a", "b"}) is None  # b is still pending
    stored[1]["status"] = "UNMATCHED"
    settled = demo.settled({"a", "b"})
    assert {i: value["status"] for i, value in settled.items()} == {"a": "MATCHED", "b": "UNMATCHED"}

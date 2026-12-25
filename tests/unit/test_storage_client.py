"""The services' storage client against scripted replies.

Its behaviour against a real coordinator and storage nodes is tested in
tests/integration/test_storage_client_contract.py.
"""

import json

import pytest
import requests
from urllib3.exceptions import ConnectTimeoutError, MaxRetryError, NewConnectionError, ProtocolError

from common.config import INTERNAL_HTTP_TIMEOUT_S
from common.core import Unavailable, app_base
from common.storage import PAGE, StorageClient

KEY = "resource:00000000-0000-0000-0000-000000000001"
SECOND_KEY = "resource:00000000-0000-0000-0000-000000000002"


def test_request_id_propagation_and_environment_url(monkeypatch):
    calls = []

    def transport(method, url, *, timeout, headers, **kwargs):
        calls.append((method, url, timeout, headers))
        response = requests.Response()
        response.status_code = 200
        response._content = b'{"status": "ready"}'
        return response

    monkeypatch.setattr(requests, "request", transport)
    monkeypatch.setenv("COORDINATOR_URL", "http://configured/")
    app = app_base("test")
    with app.test_request_context(headers={"X-Request-ID": "trace-day2"}):
        app.preprocess_request()
        StorageClient().ready()
    assert calls[-1][1] == "http://configured/readyz"
    assert calls[-1][2] == INTERNAL_HTTP_TIMEOUT_S
    assert calls[-1][3]["X-Request-ID"] == "trace-day2"


def reply(monkeypatch, body, status=200):
    response = requests.Response()
    response.status_code = status
    response._content = json.dumps(body).encode()
    monkeypatch.setattr(requests, "request", lambda *args, **kwargs: response)
    return response


@pytest.mark.parametrize("body", [
    [], {}, {"key": KEY, "version": True, "value": "{}"},
    {"key": KEY, "version": 1, "value": {}},
    {"key": KEY, "version": 1, "value": "not-json"},
    {"key": KEY, "version": 1, "value": "[]"},
    {"key": SECOND_KEY, "version": 1, "value": "{}"},
    {"key": KEY, "version": 1, "value": "{}", "deleted": "false"},
])
def test_malformed_record_is_unavailable(monkeypatch, body):
    reply(monkeypatch, body)
    with pytest.raises(Unavailable):
        StorageClient().get(KEY)


@pytest.mark.parametrize("body", [{}, {"records": {}}, {"records": [None]}])
def test_malformed_scan_is_unavailable(monkeypatch, body):
    reply(monkeypatch, body)
    with pytest.raises(Unavailable):
        StorageClient().scan("resource:")


def pages(monkeypatch, *bodies):
    """Answer each call with the next body, and return the parameters of every call."""
    sent, bodies = [], iter(bodies)

    def transport(method, url, *, params, **kwargs):
        sent.append(dict(params))
        response = requests.Response()
        response.status_code = 200
        response._content = json.dumps(next(bodies)).encode()
        return response

    monkeypatch.setattr(requests, "request", transport)
    return sent


def record(key, **value):
    return {"key": key, "version": 1, "value": json.dumps(value)}


def test_a_scan_reads_page_after_page(monkeypatch):
    sent = pages(monkeypatch, {"records": [record(KEY)], "next": KEY},
                 {"records": [], "next": SECOND_KEY}, {"records": [record(SECOND_KEY[:-1] + "3")]})
    assert [r["key"] for r in StorageClient().scan("resource:")] == [KEY, SECOND_KEY[:-1] + "3"]
    assert [call.get("after") for call in sent] == [None, KEY, SECOND_KEY]
    assert all(call["limit"] == PAGE and call["prefix"] == "resource:" for call in sent)


def test_a_scan_passes_its_filters_on_and_checks_the_answer(monkeypatch):
    """A coordinator from before these filters sends more than was asked for."""
    sent = pages(monkeypatch, {"records": [
        record(KEY, type="water", status="AVAILABLE"), record(SECOND_KEY, type="water", status="BUSY"),
        record(SECOND_KEY[:-1] + "3", type="food", status="AVAILABLE")]})
    assert [r["key"] for r in StorageClient().scan("resource:", "water", "AVAILABLE")] == [KEY]
    assert sent == [{"prefix": "resource:", "limit": PAGE, "type": "water", "status": "AVAILABLE"}]


@pytest.mark.parametrize("following", [KEY, "", 7])
def test_a_scan_that_would_never_end_is_unavailable(monkeypatch, following):
    pages(monkeypatch, {"records": [], "next": SECOND_KEY}, {"records": [], "next": following})
    with pytest.raises(Unavailable):
        StorageClient().scan("resource:")


@pytest.mark.parametrize("status", [500, 502, 503, 504])
def test_upstream_server_errors_are_503(monkeypatch, status):
    reply(monkeypatch, "internal details must stay private", status)
    with pytest.raises(Unavailable) as error:
        StorageClient().get(KEY)
    assert error.value.status == 503
    assert "internal details" not in str(error.value)


def test_bad_json_and_network_failure_are_503(monkeypatch):
    response = reply(monkeypatch, None)
    response._content = b"<html>proxy error</html>"
    with pytest.raises(Unavailable):
        StorageClient().ready()

    def offline(*args, **kwargs):
        raise requests.Timeout("private connection details")
    monkeypatch.setattr(requests, "request", offline)
    with pytest.raises(Unavailable):
        StorageClient().ready()


def test_a_refused_connection_is_tried_again_but_a_broken_one_is_not(monkeypatch):
    """Only a call that never arrived can be repeated without knowing what became of it."""
    def failing(errors, body):
        left = list(errors)

        def transport(*args, **kwargs):
            if left:
                raise left.pop(0)
            response = requests.Response()
            response.status_code, response._content = 200, json.dumps(body).encode()
            return response
        monkeypatch.setattr(requests, "request", transport)
        return left

    refused = requests.ConnectionError(MaxRetryError(None, "/", NewConnectionError(None, "refused")))
    gone = requests.ConnectTimeout(MaxRetryError(None, "/", ConnectTimeoutError()))
    failing([refused, gone], {"key": KEY, "version": 1})
    assert StorageClient().put(KEY, {}, 0)["version"] == 1
    left = failing([refused] * 9, {})
    with pytest.raises(Unavailable):
        StorageClient().ready()
    assert len(left) == 5
    for unclear in (requests.ConnectionError(ProtocolError("Connection aborted.")), requests.ReadTimeout()):
        left = failing([unclear, refused], {})
        with pytest.raises(Unavailable):
            StorageClient().put(KEY, {}, 0)
        assert len(left) == 1


def test_put_rejects_mismatched_metadata(monkeypatch):
    reply(monkeypatch, {"key": SECOND_KEY, "version": 1})
    with pytest.raises(Unavailable):
        StorageClient().put(KEY, {"type": "water"}, 0)

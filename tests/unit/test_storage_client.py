"""The services' storage client against scripted replies.

Its behaviour against a real coordinator and storage nodes is tested in
tests/integration/test_storage_client_contract.py.
"""

import json

import pytest
import requests

from common.config import INTERNAL_HTTP_TIMEOUT_S
from common.core import Unavailable, app_base
from common.storage import StorageClient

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


def test_put_rejects_mismatched_metadata(monkeypatch):
    reply(monkeypatch, {"key": SECOND_KEY, "version": 1})
    with pytest.raises(Unavailable):
        StorageClient().put(KEY, {"type": "water"}, 0)

"""GET /metrics on the real coordinator and storage nodes."""
import json
import re
import uuid

import requests

from tests.integration.conftest import wait_until

LINE = re.compile(r"^(\w+)(?:\{(.*)\})? (\S+)$")
LABEL = re.compile(r'(\w+)="([^"]*)"')


def scrape(url):
    """{(name, frozenset of labels): value}"""
    reply = requests.get(url + "/metrics", timeout=5)
    assert reply.status_code == 200 and reply.headers["Content-Type"].startswith("text/plain")
    series = {}
    for line in reply.text.splitlines():
        if not line.startswith("#"):
            name, labels, value = LINE.match(line).groups()
            series[name, frozenset(LABEL.findall(labels or ""))] = float(value)
    return series


def value(series, name, **labels):
    """The sum of the series that have these labels; None if there are none."""
    found = [v for (n, have), v in series.items() if n == name and have >= set(labels.items())]
    return sum(found) if found else None


def put(url, key):
    return requests.put(f"{url}/data/{key}", json={"value": "{}"}, timeout=10)


def test_keys_never_appear_and_never_add_series(start_cluster):
    cluster = start_cluster(replicas=2)
    urls = [cluster.url, cluster.nodes["s0-a"].url, cluster.nodes["s0-b"].url]
    keys = [f"request:{uuid.uuid4()}" for _ in range(60)]
    for key in keys[:30]:
        assert put(cluster.url, key).status_code == 200
    requests.request("BREW", f"{cluster.url}/{keys[0]}", timeout=5)
    before = [set(scrape(url)) for url in urls]
    for key in keys[30:]:
        assert put(cluster.url, key).status_code == 200
        requests.request("X" + uuid.uuid4().hex, f"{cluster.url}/{key}", timeout=5)
    for url, known in zip(urls, before):
        assert set(scrape(url)) == known
        text = requests.get(url + "/metrics", timeout=5).text
        assert "request:" not in text.replace('prefix="request:"', "")
        assert not any(key.split(":")[1] in text for key in keys)
    assert value(scrape(cluster.url), "emergency_http_request_duration_seconds_count",
                 method="PUT", route="/data/{key}", status="200") == 60


def test_scans_are_timed_and_counted(start_cluster):
    cluster = start_cluster()
    for _ in range(12):
        put(cluster.url, f"resource:{uuid.uuid4()}")
    for _ in range(3):
        assert requests.get(cluster.url + "/data", params={"prefix": "resource:"}, timeout=5).json()["count"] == 12
    series = scrape(cluster.url)
    assert value(series, "emergency_scan_duration_seconds_count", prefix="resource:") == 3
    assert value(series, "emergency_scan_records_sum", prefix="resource:") == 36


def test_errors_and_scans_have_a_series_before_they_first_happen(start_coordinator):
    """Prometheus sees no increase in a counter that first appears at 1."""
    url = start_coordinator().url
    series = scrape(url)
    assert value(series, "emergency_http_server_errors_total") == 0
    assert value(series, "emergency_scan_duration_seconds_count", prefix="request:") == 0
    assert value(series, "emergency_sync_duration_seconds_count", shard="2") == 0
    assert requests.get(url + "/data", params={"prefix": "request:"}, timeout=5).status_code == 503
    assert value(scrape(url), "emergency_http_server_errors_total") == 1


def test_a_failover_and_a_recovery_show(start_cluster):
    cluster = start_cluster(replicas=2, shards=(0,))
    assert wait_until(lambda: value(scrape(cluster.url), "emergency_shard_ready_copies", shard="0") == 2)
    assert value(scrape(cluster.url), "emergency_shard_primary", node="s0-a") == 1
    syncs = value(scrape(cluster.url), "emergency_sync_duration_seconds_count", shard="0")

    cluster.nodes["s0-a"].kill()
    assert wait_until(lambda: value(scrape(cluster.url), "emergency_node_state", node="s0-a", state="DOWN") == 1)
    series = scrape(cluster.url)
    assert value(series, "emergency_shard_ready_copies", shard="0") == 1
    assert value(series, "emergency_shard_failovers_total", shard="0") == 1
    assert value(series, "emergency_node_downs_total", node="s0-a") == 1
    assert value(series, "emergency_shard_primary", node="s0-b") == 1

    cluster.nodes["s0-a"].start()
    assert wait_until(lambda: value(scrape(cluster.url), "emergency_shard_ready_copies", shard="0") == 2)
    assert wait_until(lambda: value(
        scrape(cluster.url), "emergency_sync_duration_seconds_count", shard="0") == syncs + 1)


def test_metrics_do_not_wait_for_a_busy_shard(start_cluster):
    """A frozen primary holds up its shard's writes for 2 s, but not the metrics."""
    import threading
    import time
    cluster = start_cluster(replicas=2, shards=(0,), heartbeat_timeout_ms=5000)
    key = next(k for k in (f"request:{uuid.uuid4()}" for _ in range(100))
               if put(cluster.url, k).status_code == 200)
    cluster.nodes["s0-a"].pause()
    try:
        write = threading.Thread(target=put, args=(cluster.url, key))
        write.start()
        time.sleep(.3)
        started = time.monotonic()
        scrape(cluster.url)
        assert time.monotonic() - started < 1
        assert write.is_alive(), "the write was meant to be waiting for the frozen node"
        write.join()
    finally:
        cluster.nodes["s0-a"].resume()


def test_scrapes_stay_out_of_the_log(start_cluster):
    cluster = start_cluster(shards=(0,))
    cluster.coordinator.env["LOG_LEVEL"] = "INFO"
    cluster.coordinator.restart()
    scrape(cluster.url)
    requests.get(cluster.url + "/cluster", timeout=5)
    logged = [json.loads(line) for line in cluster.coordinator.logs().splitlines()[-20:]]
    assert any("/cluster" in str(entry) for entry in logged)
    assert not any("/metrics" in str(entry) for entry in logged)

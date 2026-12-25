"""Prometheus metrics of the Python services, served by each at GET /metrics.

Every service runs one gunicorn worker process, so the client library's default
in-process registry sees all of its requests.

Labels take values from small fixed sets: routes, not paths, and never an id or
a location, so nobody can be identified and the number of series stays bounded.
"""
from datetime import datetime, timezone

from prometheus_client import Counter, Gauge, Histogram, disable_created_metrics

disable_created_metrics()  # an extra series per series, which nothing here uses

METHODS = frozenset({"GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"})

# The same name and buckets as the Go components, so that one query covers both.
HTTP_SECONDS = Histogram(
    "emergency_http_request_duration_seconds", "Time to answer an HTTP request.",
    ["method", "route", "status"],
    buckets=(.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10))
# Without labels, so that it exists, at 0, before the first error. Prometheus sees
# no increase in a series that starts at 1.
SERVER_ERRORS = Counter(
    "emergency_http_server_errors", "HTTP requests answered with a 5xx status.")
MATCH_SECONDS = Histogram(
    "emergency_match_seconds", "Time from creating a request until it was matched.", ["type"],
    buckets=(.05, .1, .25, .5, 1, 2.5, 5, 10, 20, 30, 60, 300, 900, 3600, 6 * 3600, 24 * 3600))
WAITING = Gauge(
    "emergency_requests_waiting",
    "UNMATCHED requests, as of this matcher's last pass (at least one per sweep).", ["type"])
TASK_SECONDS = Histogram(
    "emergency_background_task_seconds", "Time taken by the matcher's sweeps and rematch passes.",
    ["task"], buckets=(.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 300))


def observe_http(method, route, status, seconds):
    """`route` is None if no route matched. A client may send any word as the method."""
    HTTP_SECONDS.labels(method if method in METHODS else "other", route or "none", status).observe(seconds)
    if status >= 500:
        SERVER_ERRORS.inc()


def start_matcher(types):
    """Create the matcher's series at 0, so that the first match and sweep count too."""
    for kind in types:
        MATCH_SECONDS.labels(kind)
    for task in ("sweep", "rematch"):
        TASK_SECONDS.labels(task)


def matched(value):
    created = datetime.fromisoformat(value["created_at"])
    MATCH_SECONDS.labels(value["type"]).observe(
        max(0, (datetime.now(timezone.utc) - created).total_seconds()))

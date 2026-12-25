"""Map-based web client: `python -m client.web`, then open http://localhost:5050.

A local client, like the CLI, not a service in the cluster. It serves one page
and forwards that page's API calls to the same endpoints the CLI uses (the
Ingress or Compose gateway on :8088, and the coordinator on :8008). The
browser therefore only ever talks to this one origin: no cross-origin requests,
and nothing in the cluster or the services changes.

  /api/requests, /api/resources, /api/match/...  ->  the public API (--api)
  /api/cluster                                   ->  coordinator /cluster
  /api/all-requests                              ->  the stored requests: the open
                                                     ones, a count of the closed
                                                     ones, and with ?closed=true
                                                     the newest of those, read
                                                     through the coordinator

The public API has no "list requests" endpoint (only GET /requests/{id}), so
the map reads the request list from storage through the coordinator, as
client.check does. That path is read-only; every change goes through the
services. The page asks every two seconds, so each read is a lookup by status
and never goes through the closed history.

Other web pages open in the same browser can also reach this loopback port, so
the proxy only answers its own page: the Host header must name this machine
(which defeats DNS rebinding), a write that carries an Origin must come from
this page's origin, and a write must be sent as JSON. A cross-site page cannot
send a JSON body without a CORS preflight, which this server never approves.
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
from typing import Iterable, Optional
from urllib.parse import urlsplit

import requests
from flask import Flask, Response, jsonify, request, send_from_directory

STATIC_DIR = Path(__file__).with_name("web_static")
PROXIED_PREFIXES = ("requests", "resources", "match")
UPSTREAM_TIMEOUT_S = 15
MAX_LISTED_CLOSED = 500  # closed history shown on the map; open requests are never capped
# A request only ever moves to a later status, so reading them in this order cannot
# miss one that moves meanwhile. It can see one twice; the later status is right.
OPEN_STATUSES = ("PENDING", "UNMATCHED", "MATCHED", "IN_PROGRESS")
CLOSED_STATUSES = ("COMPLETED", "CANCELLED")
PAGE = 3000  # open requests per read
LOOPBACK_HOSTS = ("localhost", "127.0.0.1", "::1")
DEFAULT_PORTS = {"http": 80, "https": 443}


class _Refused(Exception):
    """The coordinator answered with an error."""

    def __init__(self, reply):
        super().__init__(reply.status_code)
        self.reply = reply


def _error(status: int, code: str, message: str):
    return jsonify(error={"code": code, "message": message}), status


def _hostname(netloc: str) -> str:
    return (urlsplit(f"//{netloc}").hostname or "").lower()


def _origin(scheme: str, netloc: str) -> Optional[tuple]:
    """(scheme, hostname, effective port), or None when it is not a usable origin (e.g. "null")."""
    scheme = scheme.lower()
    try:
        parts = urlsplit(f"{scheme}://{netloc}")
        port = parts.port or DEFAULT_PORTS.get(scheme)
    except ValueError:
        return None
    if scheme not in DEFAULT_PORTS or not parts.hostname:
        return None
    return scheme, parts.hostname.lower(), port


def create_app(api_url: str = "http://localhost:8088", coordinator_url: str = "http://localhost:8008",
               session: Optional[requests.Session] = None, allowed_hosts: Iterable[str] = ()) -> Flask:
    api_url, coordinator_url = api_url.rstrip("/"), coordinator_url.rstrip("/")
    http = session or requests.Session()
    hosts = {*LOOPBACK_HOSTS, *(h.lower() for h in allowed_hosts)}
    app = Flask(__name__, static_folder=None)
    app.json.sort_keys = False

    @app.before_request
    def only_this_page():
        if _hostname(request.host) not in hosts:
            return _error(403, "FORBIDDEN_HOST", f"this client only answers on {', '.join(sorted(hosts))}")
        if request.method in ("POST", "PUT"):
            origin = request.headers.get("Origin")
            if origin is not None:
                parts = urlsplit(origin)
                sent = _origin(parts.scheme, parts.netloc)
                if sent is None or sent != _origin(request.scheme, request.host):
                    return _error(403, "FORBIDDEN_ORIGIN", "writes are accepted only from this client's own page")
            # Every write carries a JSON body (the page sends {} where the API needs none).
            if request.mimetype != "application/json":
                return _error(415, "UNSUPPORTED_MEDIA_TYPE", "send the body as application/json")
        return None

    def upstream_unavailable(what: str, exc: Exception):
        return _error(502, "UPSTREAM_UNAVAILABLE", f"cannot reach the {what}: {exc.__class__.__name__}. "
                      "Is the port-forward (or Compose stack) running?")

    @app.get("/")
    def index():
        return send_from_directory(STATIC_DIR, "index.html")

    @app.get("/static/<path:name>")
    def static_file(name: str):
        return send_from_directory(STATIC_DIR, name)

    @app.get("/healthz")
    def healthz():
        return {"status": "ok"}

    @app.get("/api/config")
    def config():
        return {"api_url": api_url, "coordinator_url": coordinator_url,
                "max_radius_km": float(os.environ.get("MAX_RADIUS_KM", "50"))}

    @app.route("/api/<path:path>", methods=["GET", "POST", "PUT"])
    def proxy(path: str):
        """Forward one call to the public API and relay its answer unchanged."""
        if path.split("/", 1)[0] not in PROXIED_PREFIXES:
            return _error(404, "NOT_FOUND", f"no route for {request.method} /api/{path}")
        headers = {"Content-Type": "application/json"}
        if "X-Request-ID" in request.headers:
            headers["X-Request-ID"] = request.headers["X-Request-ID"]
        try:
            reply = http.request(request.method, f"{api_url}/{path}", params=request.args,
                                 data=request.get_data() or None, headers=headers,
                                 timeout=UPSTREAM_TIMEOUT_S)
        except requests.RequestException as exc:
            return upstream_unavailable("API", exc)
        relayed = {k: v for k, v in reply.headers.items() if k.lower() in ("content-type", "x-request-id")}
        return Response(reply.content, status=reply.status_code, headers=relayed)

    @app.get("/api/cluster")
    def cluster():
        try:
            reply = http.get(f"{coordinator_url}/cluster", timeout=UPSTREAM_TIMEOUT_S)
        except requests.RequestException as exc:
            return upstream_unavailable("coordinator", exc)
        return Response(reply.content, status=reply.status_code,
                        headers={"Content-Type": reply.headers.get("Content-Type", "application/json")})

    def stored(status: str, **params) -> tuple:
        """The requests with one status, and how many there are: more, if `newest` is given."""
        params = {"prefix": "request:", "status": status, **params}
        values = []
        while True:
            reply = http.get(f"{coordinator_url}/data", params=dict(params), timeout=UPSTREAM_TIMEOUT_S)
            if reply.status_code != 200:
                raise _Refused(reply)
            body = reply.json()
            for record in body.get("records", []):
                try:
                    value = json.loads(record["value"])
                except (KeyError, TypeError, ValueError):
                    continue
                # Skip anything that is not a request record (e.g. left by another tool).
                if (isinstance(value, dict) and isinstance(value.get("id"), str)
                        and isinstance(value.get("location"), dict)):
                    values.append(value)
            if "next" not in body:
                return values, body.get("total", len(values))
            params["after"] = body["next"]

    @app.get("/api/all-requests")
    def all_requests():
        """Every open request, then the last closed ones if the page shows those.

        Only closed history is capped, so a request that still needs action is
        always on the map and selectable, however many requests exist.
        """
        listed = MAX_LISTED_CLOSED if request.args.get("closed") == "true" else 0
        latest, closed, closed_count = {}, [], 0
        try:
            for status in OPEN_STATUSES:
                latest.update((value["id"], value) for value in stored(status, limit=PAGE)[0])
            for status in CLOSED_STATUSES:
                values, total = stored(status, newest=listed or 1)  # at least 1, to get the count
                closed += values
                closed_count += total
        except requests.RequestException as exc:
            return upstream_unavailable("coordinator", exc)
        except _Refused as exc:
            return Response(exc.reply.content, status=exc.reply.status_code,
                            headers={"Content-Type": exc.reply.headers.get("Content-Type", "application/json")})
        for value in closed:
            latest.pop(value["id"], None)
        open_requests = sorted(latest.values(), key=lambda v: str(v.get("created_at", "")), reverse=True)
        closed.sort(key=lambda v: str(v.get("updated_at", "")), reverse=True)
        return {"count": len(open_requests) + closed_count, "open": len(open_requests), "closed": closed_count,
                "requests": open_requests + closed[:listed],
                "closed_omitted": max(0, closed_count - listed) if listed else 0}

    return app


def main() -> None:
    parser = argparse.ArgumentParser(description="Map-based web client for the emergency matching system")
    parser.add_argument("--api", default=os.environ.get("API_URL", "http://localhost:8088"),
                        help="public API: the Ingress or Compose gateway (default %(default)s)")
    parser.add_argument("--coordinator", default="http://localhost:8008",
                        help="coordinator, for the cluster panel and request list (default %(default)s)")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=5050)
    args = parser.parse_args()
    app = create_app(args.api, args.coordinator, allowed_hosts=[args.host])
    print(f"Open http://{args.host}:{args.port}  (API {args.api}, coordinator {args.coordinator})", flush=True)
    app.run(host=args.host, port=args.port, threaded=True)


if __name__ == "__main__":
    main()

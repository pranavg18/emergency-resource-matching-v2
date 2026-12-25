from common.config import Settings
from flask import g, request

from common.core import (TYPES, APIError, Conflict, Unavailable, app_base, body, integer, log,
                         new_record, now)
from common.messaging import publish
from common.storage import StorageClient


def create_app(storage=None, publisher=None):
    storage = storage or StorageClient()
    publisher = publisher or publish
    app = app_base("resource-service", storage.ready)
    app.config["SETTINGS"] = Settings.from_env()

    def announce(value):
        """Tell the matcher that a waiting request may be served now."""
        if value["status"] != "AVAILABLE":
            return
        try:
            publisher("resource.available", {"resource_id": value["id"],
                                             "correlation_id": g.correlation_id})
        except Exception as exc:
            # The resource is stored, and the matcher's next sweep finds it anyway.
            log("announce_failed", resource_id=value["id"], error=type(exc).__name__)

    @app.post("/resources")
    def create():
        value = new_record(body(), resource=True)
        storage.put("resource:" + value["id"], value, 0)
        announce(value)
        return value, 201

    @app.get("/resources")
    def resources():
        kind, status = request.args.get("type"), request.args.get("status")
        if kind is not None and kind not in TYPES:
            raise APIError("invalid resource type")
        if status is not None and status not in {"AVAILABLE", "BUSY", "OFFLINE"}:
            raise APIError("invalid resource status")
        values = [r["value"] for r in storage.scan("resource:", kind)]
        values = [v for v in values if status is None or v["status"] == status]
        return {"count": len(values), "resources": values}

    @app.put("/resources/<resource_id>/status")
    def status(resource_id):
        payload = body()
        if not {"availability", "status"} & payload.keys():
            raise APIError("provide status and/or availability")
        if "availability" in payload:
            integer(payload["availability"], "availability")
        if "status" in payload and (not isinstance(payload["status"], str)
                                    or payload["status"] not in {"AVAILABLE", "BUSY", "OFFLINE"}):
            raise APIError("invalid resource status")
        for _ in range(5):
            record = storage.get("resource:" + resource_id)
            value = record["value"]
            value.update({k: payload[k] for k in ("availability", "status") if k in payload})
            if payload.get("status") == "AVAILABLE" and value["availability"] == 0:
                raise Conflict("AVAILABLE requires positive availability", "ILLEGAL_TRANSITION")
            if payload.get("status") == "BUSY":
                raise Conflict("BUSY cannot be set by a client", "ILLEGAL_TRANSITION")
            if value["status"] != "OFFLINE":
                value["status"] = "AVAILABLE" if value["availability"] else "BUSY"
            value["updated_at"] = now()
            try:
                storage.put(record["key"], value, record["version"])
            except Conflict:
                continue
            announce(value)
            return value
        raise Unavailable("resource is busy; retry")

    return app

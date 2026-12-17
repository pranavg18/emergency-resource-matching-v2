"""Routes storage operations to the shard that owns each key.

Callers never learn a shard number or a node address. A write goes to the
shard's primary under that shard's lock; a scan asks every shard in parallel
and fails as a whole (503) if any shard cannot answer, rather than returning a
silently partial list.
"""

from __future__ import annotations

import json
import logging
import threading
from concurrent.futures import ThreadPoolExecutor
from typing import Optional

from . import nodes
from .nodes import NodeReply, NodeUnreachable
from .registry import NodeInfo, Registry
from .sharding import shard_for_key
from .web import ApiError

log = logging.getLogger(__name__)


def _unavailable(shard: int, why: str) -> ApiError:
    return ApiError(503, "STORAGE_UNAVAILABLE", f"shard {shard} is unavailable: {why}")


def _relay(reply: NodeReply) -> ApiError:
    """Pass a node's 4xx error through unchanged."""
    error = reply.body.get("error") if isinstance(reply.body.get("error"), dict) else {}
    code = error.get("code", "INVALID_REQUEST")
    message = error.get("message", f"storage node answered {reply.status}")
    extra = {k: v for k, v in error.items() if k not in ("code", "message")}
    return ApiError(reply.status, code, message, **extra)


def _no_constants(name: str):
    raise ValueError(f"{name} is not standard JSON")


def _matches(value: str, filters: dict[str, str]) -> bool:
    """Whether a stored value passes the scan filters: it must parse as a
    standard JSON object (no NaN or Infinity) whose top-level fields are
    strings equal to the filters."""
    if not filters:
        return True
    try:
        record = json.loads(value, parse_constant=_no_constants)
    except (ValueError, RecursionError):
        return False
    return isinstance(record, dict) and all(record.get(k) == v for k, v in filters.items())


class Router:
    def __init__(self, registry: Registry, pool: ThreadPoolExecutor):
        self._registry = registry
        self._pool = pool
        # Re-entrant: a write that discovers its primary has failed can apply
        # the resulting role change while still holding the lock.
        self._locks = [threading.RLock() for _ in range(registry.shard_count)]

    def shard_of(self, key: str) -> int:
        return shard_for_key(key, self._registry.shard_count)

    def shard_lock(self, shard: int) -> threading.RLock:
        return self._locks[shard]

    # --- writes ----------------------------------------------------------

    def _primary_or_503(self, shard: int) -> NodeInfo:
        primary = self._registry.primary(shard)
        if primary is None:
            raise _unavailable(shard, "no primary is up")
        return primary

    def put(self, key: str, value: str, if_version: Optional[int]) -> dict:
        shard = self.shard_of(key)
        body: dict = {"value": value}
        if if_version is not None:
            body["if_version"] = if_version
        with self._locks[shard]:
            primary = self._primary_or_503(shard)
            reply = self._on_primary(shard, primary, "PUT", f"/internal/data/{key}", json=body)
            version, updated_at = reply.body["version"], reply.body["updated_at"]
            self._replicate(shard, key, {"value": value, "version": version, "deleted": False, "updated_at": updated_at})
            return {"key": key, "version": version, "updated_at": updated_at}

    def delete(self, key: str, if_version: Optional[int]) -> dict:
        shard = self.shard_of(key)
        params = {"if_version": str(if_version)} if if_version is not None else None
        with self._locks[shard]:
            primary = self._primary_or_503(shard)
            reply = self._on_primary(shard, primary, "DELETE", f"/internal/data/{key}", params=params)
            version, updated_at = reply.body["version"], reply.body["updated_at"]
            self._replicate(shard, key, {"value": "", "version": version, "deleted": True, "updated_at": updated_at})
            return {"key": key, "version": version, "deleted": True, "updated_at": updated_at}

    def _replicate(self, shard: int, key: str, row: dict) -> None:
        """Copy the primary's row to every other live node, still under the shard lock.

        Synchronous, so an acknowledged write is on every replica that is up.
        Holding the lock means two writes to one key reach a replica in the
        same order they reached the primary.
        """
        for replica in self._registry.replicas(shard):
            try:
                reply = nodes.call("PUT", replica.url, f"/internal/replica/{key}", json=row)
                if reply.status != 200:
                    raise NodeUnreachable(f"replica write answered {reply.status}: {reply.body}")
            except NodeUnreachable as exc:
                self._replica_failed(shard, replica, exc)

    def _replica_failed(self, shard: int, replica: NodeInfo, exc: Exception) -> None:
        # The write stands on the primary. The replica now lacks it, so it
        # goes DOWN at once and must sync before it can serve reads again.
        self._registry.mark_down(replica.node_id, f"replica write failed: {exc}")

    def _on_primary(self, shard: int, primary: NodeInfo, method: str, path: str, **kwargs) -> NodeReply:
        """Run a write on the primary. Caller holds the shard lock.

        If the primary does not answer, it is marked DOWN, which promotes an
        in-sync replica when there is one, and the write is retried once on
        that new primary. So a write in flight while the primary dies still
        succeeds instead of returning 503. The replica had every acknowledged
        write, so applying this one there (with the same if_version) is safe.
        If the old primary did commit it before dying, recovery sync replaces
        its copy with the new primary's when it returns.
        """
        try:
            reply = nodes.call(method, primary.url, path, **kwargs)
        except NodeUnreachable as exc:
            self._registry.mark_down(primary.node_id, f"primary call failed: {exc}")
            successor = self._registry.primary(shard)
            if successor is None or successor.node_id == primary.node_id:
                raise _unavailable(shard, f"primary {primary.node_id} did not answer") from None
            log.warning("primary %s failed mid-write; retrying on %s", primary.node_id, successor.node_id)
            try:
                reply = nodes.call(method, successor.url, path, **kwargs)
            except NodeUnreachable as retry_exc:
                self._registry.mark_down(successor.node_id, f"primary call failed: {retry_exc}")
                raise _unavailable(shard, "primary and its successor did not answer") from None
        if reply.status != 200:
            raise _relay(reply)
        return reply

    # --- reads -----------------------------------------------------------

    def _readable(self, shard: int) -> list[NodeInfo]:
        return self._registry.readable(shard)

    def _read_failed(self, shard: int, node: NodeInfo, exc: Exception) -> None:
        with self._locks[shard]:
            self._registry.mark_down(node.node_id, f"read failed: {exc}")

    def get(self, key: str) -> dict:
        shard = self.shard_of(key)
        for node in self._readable(shard):
            try:
                reply = nodes.call("GET", node.url, f"/internal/data/{key}")
            except NodeUnreachable as exc:
                self._read_failed(shard, node, exc)
                continue
            if reply.status == 200:
                return reply.body
            raise _relay(reply)
        raise _unavailable(shard, "no readable node is up")

    def _scan_shard(self, shard: int, prefix: str, request_id: Optional[str]) -> list[dict]:
        for node in self._readable(shard):
            try:
                reply = nodes.call(
                    "GET", node.url, "/internal/data", params={"prefix": prefix}, request_id=request_id
                )
            except NodeUnreachable as exc:
                self._read_failed(shard, node, exc)
                continue
            if reply.status == 200 and isinstance(reply.body.get("records"), list):
                return reply.body["records"]
        raise _unavailable(shard, "no readable node is up")

    def scan(self, prefix: str, filters: dict[str, str]) -> dict:
        shards = range(self._registry.shard_count)
        # Read the id here: pool threads have no request context of their own.
        request_id = nodes.current_request_id()
        results = list(self._pool.map(lambda shard: self._scan_shard(shard, prefix, request_id), shards))
        records = [
            record
            for shard_records in results
            for record in shard_records
            if _matches(record.get("value", ""), filters)
        ]
        return {"count": len(records), "records": records}

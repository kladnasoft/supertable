# route: supertable.audit.writer_redis
"""
Hot-tier audit writer using Redis Streams.

Provides real-time queryability (XRANGE), consumer groups for external
SIEM tools (Splunk, Sentinel, ELK), and TTL-based eviction.

Each organization gets its own stream:
    supertable:{org}:system:audit:stream

The internal archival consumer group ("__archival__") is created
automatically. External SIEM consumer groups are managed via the
consumers API.

Compliance: DORA Art. 10 (real-time detection), SOC 2 CC7.1 (monitoring).
"""
from __future__ import annotations

import hashlib
import json
import logging
import re
import time
from typing import Any, Dict, List, Optional, Tuple

import redis

from supertable import redis_keys as RK

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Key helpers — delegate to supertable.redis_keys for namespace consistency
# ---------------------------------------------------------------------------

ARCHIVAL_GROUP = "__archival__"


def audit_redis():
    """The Redis client of the audit package: the one the catalog uses.

    ``supertable.redis_infra`` is not asked for it. That module serves the
    API servers and refuses to connect without ``SUPERTABLE_ORGANIZATION``
    and ``SUPERTABLE_SUPERUSER_TOKEN``, which a process that only reads and
    writes tables does not have; it then had no audit log and saw no legal
    hold.
    """
    from supertable.redis_connector import RedisConnector
    return RedisConnector().r


_LUA_XDEL_DEDUP = """
local removed = redis.call('XDEL', KEYS[1], ARGV[1])
redis.call('ZREM', KEYS[2], ARGV[2])
return removed
"""

# The events delivered within the last ttl seconds are one sorted set beside
# the stream, scored with the clock of the server. Every delivery drops up to
# 100 older ones, so none has a long clean-up to do.
_LUA_XADD_DEDUP = """
local stream = KEYS[1]
local dedup = KEYS[2]
local id = ARGV[1]
local ttl = tonumber(ARGV[2])
local maxlen = tonumber(ARGV[3])
local now = tonumber(redis.call('TIME')[1])
if redis.call('ZADD', dedup, 'NX', now, id) == 0 then return 'duplicate' end
local fields = {}
for i = 4, #ARGV, 2 do
    fields[#fields + 1] = ARGV[i]
    fields[#fields + 1] = ARGV[i + 1]
end
local ok, stream_id = pcall(redis.call, 'XADD', stream, 'MAXLEN', '~', maxlen, '*', unpack(fields))
if not ok then
    redis.call('ZREM', dedup, id)
    error(stream_id)
end
redis.call('EXPIRE', dedup, ttl)
local old = redis.call('ZCOUNT', dedup, '-inf', '(' .. (now - ttl))
if old > 0 then redis.call('ZREMRANGEBYRANK', dedup, 0, math.min(old, 100) - 1) end
return stream_id
"""


def _dedup_member(event_id: str) -> str:
    """What stands for an event in the sorted set: 128 bits of a hash, since an
    event ID can be of any length and up to a day of them is kept."""
    return hashlib.sha256(event_id.encode("utf-8")).hexdigest()[:32]


# ---------------------------------------------------------------------------
# RedisAuditWriter
# ---------------------------------------------------------------------------

class RedisAuditWriter:
    """Write audit events to a Redis Stream and manage chain state.

    Thread-safety: this class is NOT thread-safe. The AuditLogger
    serializes access through its background worker thread.
    """

    def __init__(
        self,
        redis_client,
        org: str,
        instance_id: str,
        maxlen: int = 100_000,
        dedup_ttl_sec: int = 86_400,
    ):
        self._r = redis_client
        self._org = org
        self._instance_id = instance_id
        self._maxlen = maxlen
        self._dedup_ttl_sec = max(1, int(dedup_ttl_sec))
        self._stream = RK.audit_stream(org)
        self._xadd_dedup = redis_client.register_script(_LUA_XADD_DEDUP)
        self._xdel_dedup = redis_client.register_script(_LUA_XDEL_DEDUP)
        # The chain-head key is lazy: read-only callers (e.g. the
        # audit reader) instantiate this class purely to use
        # ``query()`` and pass instance_id="". Building the
        # chain-head key with an empty instance_id would fail v2's
        # segment validator, so defer construction until a method
        # that actually needs it is called.
        self._ensure_stream()

    @staticmethod
    def _key_safe_instance_id(instance_id: str) -> str:
        """Coerce an instance id into a valid Redis key segment.

        ``INSTANCE_ID`` is ``f"{hostname}-{pid}"``, but key segments must match
        ``^[a-z0-9][a-z0-9_-]{0,63}$``.  A host whose name carries an uppercase
        letter or a dot (an FQDN) made the key builder raise — swallowed by the
        save/load callers — so the chain head silently never persisted and
        every restart began from genesis.  Lowercasing and remapping the
        remaining invalid characters keeps the id stable and per-host distinct,
        and is an identity transform for names that were already valid.
        """
        cleaned = re.sub(r"[^a-z0-9_-]", "-", (instance_id or "").lower())
        cleaned = cleaned.lstrip("-_")[:64]
        return cleaned or "unknown"

    @property
    def _chain_key(self) -> str:
        if not self._instance_id:
            raise RuntimeError(
                "RedisAuditWriter._chain_key requires a non-empty "
                "instance_id; this writer was instantiated for "
                "read-only use (query) and cannot save/load chain head."
            )
        return RK.audit_chain_head(
            self._org, self._key_safe_instance_id(self._instance_id)
        )

    def _ensure_stream(self) -> None:
        """Create the stream and archival consumer group if they don't exist."""
        try:
            self._r.xgroup_create(
                self._stream, ARCHIVAL_GROUP, id="0", mkstream=True,
            )
            logger.info("[audit-redis] Created stream %s with group %s", self._stream, ARCHIVAL_GROUP)
        except Exception as e:
            err_msg = str(e).lower()
            if "busygroup" in err_msg:
                pass  # Group already exists — expected on restart
            else:
                logger.warning("[audit-redis] xgroup_create: %s (non-fatal)", e)

    # ── Write ──────────────────────────────────────────────

    def write_batch(self, events: List[Dict[str, Any]]) -> List[str]:
        """Write a batch of events to the Redis Stream.

        Each event dict is flattened into a Redis Stream entry.
        Returns the list of Redis Stream IDs assigned.

        Uses XADD with MAXLEN~ (approximate trimming) to keep the
        stream bounded without blocking on exact trimming.
        """
        if not events:
            return []

        pipe = self._r.pipeline()
        for event in events:
            event_id = str(event.get("event_id") or "")
            if not event_id:
                raise ValueError("Audit events require an event_id for idempotent delivery")
            flat = {k: str(v) if not isinstance(v, str) else v for k, v in event.items()}
            args = [_dedup_member(event_id), str(self._dedup_ttl_sec), str(self._maxlen)]
            for field, value in flat.items():
                args.extend((field, value))
            self._xadd_dedup(
                keys=[self._stream, RK.audit_event_dedup(self._org)],
                args=args,
                client=pipe,
            )
        ids = pipe.execute()
        if len(ids) != len(events):
            raise redis.ResponseError("Redis audit write returned an incomplete batch")
        return [sid.decode("utf-8") if isinstance(sid, bytes) else str(sid) for sid in ids]

    # ── Chain state persistence ────────────────────────────

    def save_chain_head(self, head: str, batch_count: int) -> None:
        """Persist the current chain head for this instance."""
        self._r.hset(self._chain_key, mapping={
            "head": head,
            "batch_count": str(batch_count),
            "updated_ms": str(int(time.time() * 1000)),
        })

    def load_chain_head(self) -> Tuple[str, int]:
        """Load the persisted chain head. Returns (head_hash, batch_count)."""
        data = self._r.hgetall(self._chain_key)
        if not data:
            return "", 0
        head = data.get("head", "")
        if isinstance(head, bytes):
            head = head.decode("utf-8")
        count_raw = data.get("batch_count", "0")
        if isinstance(count_raw, bytes):
            count_raw = count_raw.decode("utf-8")
        return head, int(count_raw)

    # ── Query (hot tier) ───────────────────────────────────

    def query(
        self,
        *,
        start_ms: Optional[int] = None,
        end_ms: Optional[int] = None,
        count: int = 500,
        before_id: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        """Read one reverse-chronological page from the Redis Stream.

        ``before_id`` is an exclusive cursor supplied by the reader as the
        decremented last stream ID of the previous page. Storage errors are
        propagated so they cannot be mistaken for an empty audit history.
        """
        if count <= 0:
            return []
        min_id = f"{start_ms}-0" if start_ms else "-"
        max_id = before_id or (f"{end_ms}-18446744073709551615" if end_ms else "+")

        entries = self._r.xrevrange(self._stream, max=max_id, min=min_id, count=count)
        results = []
        for stream_id, fields in entries:
            sid = stream_id if isinstance(stream_id, str) else stream_id.decode("utf-8")
            row = {
                k if isinstance(k, str) else k.decode("utf-8"):
                v if isinstance(v, str) else v.decode("utf-8")
                for k, v in fields.items()
            }
            row["_stream_id"] = sid
            results.append(row)
        return results

    def oldest_entry_ms(self) -> Optional[int]:
        """When the oldest event still in the stream was recorded, or None
        for an empty stream. Everything recorded before is only in Parquet.

        The entry ID is the clock of the Redis server and ``timestamp_ms`` the
        clock of the writer; the later one counts.
        """
        entries = self._r.xrange(self._stream, count=1)
        if not entries:
            return None
        stream_id, fields = entries[0]
        sid = stream_id if isinstance(stream_id, str) else stream_id.decode("utf-8")
        recorded = int(sid.split("-", 1)[0])
        try:
            own = fields.get("timestamp_ms", fields.get(b"timestamp_ms", 0))
            return max(recorded, int(own))
        except (TypeError, ValueError):
            return recorded

    # ── Stream management ──────────────────────────────────

    def stream_length(self) -> int:
        """Current number of entries in the stream."""
        try:
            return int(self._r.xlen(self._stream) or 0)
        except Exception:
            return 0

    def trim_acknowledged(self, ttl_hours: int = 24) -> int:
        """Delete expired entries only when every consumer group is caught up."""
        try:
            cutoff_ms = int((time.time() - ttl_hours * 3600) * 1000)
            groups = self._r.xinfo_groups(self._stream) or []
            for group in groups:
                pending = int(group.get("pending", 0) or 0)
                lag = group.get("lag", 0)
                if pending > 0 or lag is None or int(lag) > 0:
                    return 0

            max_id = f"{cutoff_ms - 1}-18446744073709551615"
            trimmed = 0
            while True:
                entries = self._r.xrange(self._stream, min="-", max=max_id, count=1000)
                if not entries:
                    return trimmed
                pipe = self._r.pipeline()
                for stream_id, fields in entries:
                    sid = stream_id if isinstance(stream_id, str) else stream_id.decode("utf-8")
                    event_id = fields.get("event_id", fields.get(b"event_id", ""))
                    if isinstance(event_id, bytes):
                        event_id = event_id.decode("utf-8")
                    if event_id:
                        self._xdel_dedup(
                            keys=[self._stream, RK.audit_event_dedup(self._org)],
                            args=[sid, _dedup_member(str(event_id))],
                            client=pipe,
                        )
                    else:
                        pipe.xdel(self._stream, sid)
                replies = pipe.execute()
                trimmed += sum(int(reply or 0) for reply in replies)
        except Exception as e:
            logger.warning("[audit-redis] trim_acknowledged failed: %s", e)
            return 0

    # ── Consumer group management ──────────────────────────

    def create_consumer_group(self, group_name: str, start_from: str = "$") -> bool:
        """Create an external SIEM consumer group."""
        try:
            self._r.xgroup_create(self._stream, group_name, id=start_from, mkstream=True)
            logger.info("[audit-redis] Created consumer group: %s (start=%s)", group_name, start_from)
            return True
        except Exception as e:
            err_msg = str(e).lower()
            if "busygroup" in err_msg:
                logger.info("[audit-redis] Consumer group %s already exists", group_name)
                return True
            logger.error("[audit-redis] create_consumer_group failed: %s", e)
            return False

    def delete_consumer_group(self, group_name: str) -> bool:
        """Remove an external SIEM consumer group."""
        if group_name == ARCHIVAL_GROUP:
            logger.warning("[audit-redis] Cannot delete internal archival group")
            return False
        try:
            self._r.xgroup_destroy(self._stream, group_name)
            logger.info("[audit-redis] Deleted consumer group: %s", group_name)
            return True
        except Exception as e:
            logger.error("[audit-redis] delete_consumer_group failed: %s", e)
            return False

    def list_consumer_groups(self) -> List[Dict[str, Any]]:
        """List all consumer groups with lag info."""
        try:
            groups = self._r.xinfo_groups(self._stream) or []
            result = []
            for g in groups:
                name = g.get("name", "")
                if isinstance(name, bytes):
                    name = name.decode("utf-8")
                result.append({
                    "name": name,
                    "consumers": int(g.get("consumers", 0)),
                    "pending": int(g.get("pending", 0)),
                    "last_delivered_id": str(g.get("last-delivered-id", "")),
                    "lag": int(g.get("lag", 0)) if g.get("lag") is not None else None,
                    "is_internal": name == ARCHIVAL_GROUP,
                })
            return result
        except Exception as e:
            logger.error("[audit-redis] list_consumer_groups failed: %s", e)
            return []

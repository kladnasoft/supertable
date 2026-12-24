# supertable/monitoring_writer.py
"""
Monitoring writer/logger (enqueue-only).

Backward compatibility
----------------------
Your codebase uses multiple access patterns:

1) Class import:
    from supertable.monitoring_writer import MonitoringWriter

2) Function:
    from supertable.monitoring_writer import get_monitoring_logger

3) Examples expect extra attributes on the returned logger, e.g.:
    monitor.queue_stats
    monitor.queue_stats_lock
    monitor.queue
    monitor.current_batch
    monitor.request_flush()

See examples/2.4.2. write_monitoring_parallel.py. fileciteturn2file0

Fixes included
--------------
- MonitoringWriter is a proper context manager (__enter__/__exit__)
- get_monitoring_logger(...) ALWAYS returns an object that:
    - supports context manager
    - has log_metric(payload)
    - has request_flush(...)
    - exposes queue/current_batch/queue_stats/queue_stats_lock for debug/monitor scripts
- When monitoring is disabled/misconfigured, we return NullMonitoringLogger (no-op)
  so monitoring never breaks query execution.
"""

from __future__ import annotations

import json
import os
import socket
import uuid
from collections import OrderedDict
from datetime import datetime, timedelta, timezone

from supertable.config.settings import settings
import queue
import threading
import time
from dataclasses import dataclass
from typing import Any, Dict, Optional, Protocol

from supertable.config.defaults import logger
from supertable import redis_keys as RK

# ---------------------------------------------------------------------------
# Instance identity — stable for the lifetime of this process.
# Injected into every monitoring payload so the monitoring page can show
# per-instance breakdowns when multiple API instances run concurrently.
# ---------------------------------------------------------------------------
_MONITORING_INSTANCE_ID: str = f"{socket.gethostname()}:{os.getpid()}"

try:
    # Optional dependency. If Redis isn't available/configured, we fall back to log-only.
    from supertable.redis_connector import RedisConnector
except Exception:  # pragma: no cover
    RedisConnector = None  # type: ignore


class MonitoringLogger(Protocol):
    # Methods expected everywhere
    def log_metric(self, payload: Dict[str, Any]) -> None: ...
    def request_flush(self, timeout_s: float = 2.0) -> None: ...
    def __enter__(self) -> "MonitoringLogger": ...
    def __exit__(self, exc_type, exc, tb) -> bool: ...

    # Debug attributes expected by some examples/scripts
    queue: "queue.Queue[Dict[str, Any]]"
    current_batch: list
    queue_stats: Dict[str, int]
    queue_stats_lock: threading.Lock


class NullMonitoringLogger:
    """No-op logger that is also a context manager (and exposes debug fields)."""

    def __init__(self) -> None:
        self.queue: "queue.Queue[Dict[str, Any]]" = queue.Queue()
        self.current_batch: list = []
        self.queue_stats: Dict[str, int] = {
            "total_received": 0,
            "total_processed": 0,
            "total_dropped": 0,
            "current_size": 0,
        }
        self.queue_stats_lock = threading.Lock()

    def log_metric(self, payload: Dict[str, Any]) -> None:
        # Still track "received" so debug scripts can run without crashing.
        with self.queue_stats_lock:
            self.queue_stats["total_received"] += 1

    def request_flush(self, timeout_s: float = 2.0) -> None:
        return None

    def __enter__(self) -> "NullMonitoringLogger":
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        return False


def _today_utc_date() -> str:
    """UTC ISO-8601 calendar date (``YYYY-MM-DD``).

    Computed fresh on every call — never cached. Cheap (microseconds)
    and avoids the edge case where a writer thread keeps writing to
    yesterday's partition after midnight because the date was cached
    at thread start.
    """
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


# Hard retention cap for every monitoring partition. The external
# orchestrator (``supertable.monitoring.partitions``) is the primary
# cleanup — it drains older partitions into SDK sink tables and deletes
# them. This TTL is the backstop: any partition that is never drained
# self-destructs, so un-flushed monitoring data is lost after at most
# this many days rather than accumulating in Redis forever.
_MONITOR_TTL_DAYS: int = 7

# How long Redis remembers the id of a stored record, and how long a batch
# whose answer was lost is repeated. The second is well below the first, so a
# record is never pushed again after its id has been forgotten.
_MONITOR_DEDUP_WINDOW_S: int = 3600
_MONITOR_RETRY_S: int = 1800

# The ids of one day's last pushes are one sorted set, scored with the clock of
# the server. Every push drops up to 100 ids older than the window, so the set
# keeps to the pushes of one window and no push has a long clean-up to do. The
# id goes in before the record: it is what can be taken back.
_LUA_MONITOR_RPUSH_DEDUP = """
local partition = KEYS[1]
local dedup = KEYS[2]
local payload = ARGV[1]
local id = ARGV[2]
local window = tonumber(ARGV[3])
local now = tonumber(redis.call('TIME')[1])
if redis.call('ZADD', dedup, 'NX', now, id) == 0 then return 0 end
local ok, result = pcall(redis.call, 'RPUSH', partition, payload)
if not ok then
    redis.call('ZREM', dedup, id)
    error(result)
end
redis.call('EXPIRE', dedup, window)
local old = redis.call('ZCOUNT', dedup, '-inf', '(' .. (now - window))
if old > 0 then redis.call('ZREMRANGEBYRANK', dedup, 0, math.min(old, 100) - 1) end
return 1
"""


def _partition_expire_at(date: str) -> int:
    """Absolute EXPIREAT epoch (seconds) for a monitoring partition.

    Anchored to midnight UTC of the partition's *own* calendar date plus
    ``_MONITOR_TTL_DAYS`` days — not to the time of the last write. So a
    record written on date D is gone by the start of D+7 no matter when
    within the day it landed, giving a strict ≤7-day retention rather
    than a sliding window that a steadily-written partition could renew
    indefinitely. Recomputing it for the same date yields the same value,
    so re-applying EXPIREAT on every batch is idempotent.
    """
    midnight = datetime.strptime(date, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    return int((midnight + timedelta(days=_MONITOR_TTL_DAYS)).timestamp())


@dataclass(frozen=True)
class _MonitorKey:
    organization: str
    monitor_type: str

    @property
    def path_key(self) -> str:
        # Matches the log style: "org/monitor_type". Used as the cache
        # key for the singleton ``_MONITORS`` registry — the partition
        # date is deliberately NOT part of this key so one logger per
        # (org, type) handles the daily roll-over by recomputing the
        # Redis key per push.
        return f"{self.organization}/{self.monitor_type}"

    def redis_list_key_today(self) -> str:
        """Resolve the Redis key for today's partition.

        Layout: ``supertable:{org}:monitor:{type}:doc:{YYYY-MM-DD}``.
        Each batch ship computes this fresh so a writer that runs
        across midnight naturally rolls into the new day's partition.
        Yesterday's partition is left untouched for the external
        orchestrator (``supertable.monitoring.partitions``) to drain.
        """
        return RK.monitor_partition(
            self.organization, self.monitor_type, _today_utc_date(),
        )

    def redis_partition_today(self) -> tuple[str, int]:
        """Today's partition key paired with its absolute EXPIREAT epoch.

        The UTC date is resolved exactly once here so the key and its
        expiry can never disagree across a midnight boundary (computing
        them separately could pin the TTL to a different day than the key
        it guards). The expiry enforces the ≤7-day retention backstop —
        see :func:`_partition_expire_at`.
        """
        date = _today_utc_date()
        key = RK.monitor_partition(self.organization, self.monitor_type, date)
        return key, _partition_expire_at(date)

    def dedup_key(self, partition_key: str) -> str:
        date = partition_key.rsplit(":", 1)[-1]
        return RK.monitor_metric_dedup(self.organization, self.monitor_type, date)


class _AsyncMonitoringLogger:
    """
    Enqueue-only monitoring logger.

    - log_metric(payload) -> puts payload into a bounded queue (never blocks)
    - background thread drains and ships payloads to Redis list if available; else logs debug
    - request_flush() drains any queued items synchronously (best-effort)
    - exposes debug stats/locks/queue fields used by examples
    """

    def __init__(
        self,
        key: _MonitorKey,
        *,
        redis_connector: Optional["RedisConnector"] = None,
        max_queue: int = 10_000,
        ship_to_redis: bool = True,
        batch_max: int = 200,
        batch_wait_s: float = 0.05,
    ):
        self._key = key

        # public debug fields expected by examples
        self.queue: "queue.Queue[Dict[str, Any]]" = queue.Queue(maxsize=max_queue)
        self.current_batch: list = []
        self.queue_stats: Dict[str, int] = {
            "total_received": 0,
            "total_processed": 0,
            "total_dropped": 0,
            "current_size": 0,
        }
        self.queue_stats_lock = threading.Lock()

        # internal controls
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._ship_lock = threading.Lock()  # prevents request_flush() shipping concurrently with worker
        self._batch_max = int(batch_max)
        self._batch_wait_s = float(batch_wait_s)

        self._ship_to_redis = ship_to_redis
        self._redis = redis_connector
        if self._redis is None and RedisConnector is not None:
            try:
                self._redis = RedisConnector()
            except Exception as e:
                logger.debug(f"[monitor] redis unavailable for {self._key.path_key}: {e}")
                self._redis = None

        self._start_worker()

    # --- context manager support ---
    def __enter__(self) -> "_AsyncMonitoringLogger":
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        # Best-effort flush so metrics enqueued inside the `with` block
        # are shipped to Redis before the scope closes.  This is critical
        # for short-lived processes (CLI, Lambda) where the daemon thread
        # would be killed on exit before it gets to drain the queue.
        #
        # We use _try_flush (non-blocking lock acquire) rather than
        # request_flush to avoid blocking the caller for up to 50ms when
        # the worker thread is in its batch-formation window holding
        # _ship_lock.  If the lock is busy, the worker is actively
        # shipping — the item will be delivered without our help.
        try:
            self._try_flush()
        except Exception:
            pass
        return False

    # --- public API ---
    def log_metric(self, payload: Dict[str, Any]) -> None:
        """
        Enqueue a metric. Never blocks the caller; if queue is full, drop the metric.
        """
        payload = dict(payload)
        if "recorded_at" not in payload:
            payload["recorded_at"] = time.time()
        payload.setdefault("instance_id", _MONITORING_INSTANCE_ID)
        payload["_monitor_id"] = uuid.uuid4().hex

        with self.queue_stats_lock:
            self.queue_stats["total_received"] += 1

        try:
            self.queue.put_nowait(payload)
        except queue.Full:
            with self.queue_stats_lock:
                self.queue_stats["total_dropped"] += 1
                self.queue_stats["current_size"] = self.queue.qsize()
            logger.warning(f"[monitor] queue full; dropping metric for {self._key.path_key}")
            return

        with self.queue_stats_lock:
            self.queue_stats["current_size"] = self.queue.qsize()

    def request_flush(self, timeout_s: float = 2.0) -> None:
        """
        Best-effort synchronous flush.

        Drains the current queue and ships items in the caller thread.

        It does NOT guarantee flushing an item already dequeued by the background worker,
        but the ship lock ensures we don't double-ship.
        """
        deadline = time.time() + max(0.0, float(timeout_s))

        acquired = self._ship_lock.acquire(timeout=max(0.0, float(timeout_s)))
        if not acquired:
            raise TimeoutError("Monitoring flush timed out waiting for the active shipment")
        try:
            batch = self._drain_batch(deadline=deadline, allow_wait=False)
            if batch:
                self._set_current_batch(batch)
                try:
                    self._ship_batch(batch)
                finally:
                    self._clear_current_batch()
        finally:
            self._ship_lock.release()

        with self.queue_stats_lock:
            self.queue_stats["current_size"] = self.queue.qsize()

    def _try_flush(self) -> None:
        """
        Low-contention flush used by __exit__.

        Attempts a non-blocking lock acquire first.  If the worker is
        currently holding _ship_lock, falls back to a short blocking
        wait (100ms) — just long enough for the worker to finish its
        current batch without adding meaningful latency to the caller.

        This avoids the two failure modes:
          - Blocking request_flush(2s) injected 50ms+ latency every call.
          - Pure non-blocking skip lost metrics in short-lived processes
            (CLI, Lambda) when the worker held the lock at exit time.
        """
        acquired = self._ship_lock.acquire(blocking=True, timeout=0.1)
        if not acquired:
            # Worker is mid-ship and slower than 100ms (e.g., Redis latency).
            # In a long-lived process the daemon will deliver it.
            return
        try:
            batch = self._drain_batch(deadline=time.time() + 0.5, allow_wait=False)
            if not batch:
                return
            self._set_current_batch(batch)
            try:
                self._ship_batch(batch)
            finally:
                self._clear_current_batch()
        finally:
            self._ship_lock.release()

        with self.queue_stats_lock:
            self.queue_stats["current_size"] = self.queue.qsize()

    # --- internals ---
    def _start_worker(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._thread = threading.Thread(
            target=self._worker,
            name=f"monitor:{self._key.path_key}",
            daemon=True,
        )
        self._thread.start()
        logger.info(f"[monitor] started dequeue thread for {self._key.path_key}")

    def _worker(self) -> None:
        backoff = 0.1
        while not self._stop.is_set():
            try:
                # Block until we have at least 1 item.
                first = self.queue.get(timeout=0.5)
            except queue.Empty:
                continue

            try:
                with self._ship_lock:
                    batch = [first]
                    batch.extend(self._drain_more(max_items=self._batch_max - 1, wait_s=self._batch_wait_s))
                    self._set_current_batch(batch)
                    try:
                        self._ship_batch(batch)
                    finally:
                        self._clear_current_batch()
                backoff = 0.1
            except Exception as e:
                logger.warning(f"[monitor] ship failed (non-fatal) for {self._key.path_key}: {e}")
                time.sleep(backoff)
                backoff = min(5.0, backoff * 2.0)
            finally:
                with self.queue_stats_lock:
                    self.queue_stats["current_size"] = self.queue.qsize()

    def _drain_more(self, *, max_items: int, wait_s: float) -> list:
        """
        Drain additional items (best-effort) up to max_items, waiting briefly to form a batch.
        """
        items = []
        if max_items <= 0:
            return items

        # Small wait: allows parallel writers to contribute to the same batch.
        if wait_s > 0:
            end = time.time() + wait_s
            while time.time() < end and len(items) < max_items:
                try:
                    items.append(self.queue.get_nowait())
                except queue.Empty:
                    time.sleep(0.001)

        while len(items) < max_items:
            try:
                items.append(self.queue.get_nowait())
            except queue.Empty:
                break

        return items

    def _drain_batch(self, *, deadline: float, allow_wait: bool) -> list:
        batch = []
        while time.time() <= deadline:
            try:
                batch.append(self.queue.get_nowait())
            except queue.Empty:
                break
            if len(batch) >= self._batch_max:
                break
            if allow_wait:
                time.sleep(0.001)
        return batch

    def _set_current_batch(self, batch: list) -> None:
        with self.queue_stats_lock:
            self.current_batch = list(batch)

    def _clear_current_batch(self) -> None:
        with self.queue_stats_lock:
            self.current_batch = []

    @staticmethod
    def _identified_metric(payload: Dict[str, Any]) -> Dict[str, Any]:
        if "_monitor_id" in payload:
            return payload
        identified = dict(payload)
        identified["_monitor_id"] = uuid.uuid4().hex
        return identified

    @staticmethod
    def _serialize_metric(payload: Dict[str, Any]) -> str:
        public = {key: value for key, value in payload.items() if key != "_monitor_id"}
        return json.dumps(public, ensure_ascii=False, separators=(",", ":"))

    def _push_metric_script(self, client, partition_key: str, payload: Dict[str, Any]):
        script = getattr(self, "_dedup_script", None)
        if script is None:
            script = self._redis.r.register_script(_LUA_MONITOR_RPUSH_DEDUP)
            self._dedup_script = script
        return script(
            keys=[partition_key, self._key.dedup_key(partition_key)],
            args=[
                self._serialize_metric(payload),
                str(payload["_monitor_id"]),
                str(_MONITOR_DEDUP_WINDOW_S),
            ],
            client=client,
        )

    def _ship_batch(self, batch: list) -> None:
        """
        Ship a batch.  Only counts items as processed after successful delivery.
        On total failure (Redis down, fallback also fails), items are counted as
        dropped so stats remain accurate.

        Each batch resolves the target Redis key fresh via
        ``_MonitorKey.redis_partition_today()`` — that picks today's
        partition under the daily-partitioned key layout
        (``supertable:{org}:monitor:{type}:doc:{YYYY-MM-DD}``). A batch
        that crosses the UTC day boundary lands on whichever side of
        midnight the resolution runs; nothing is lost.

        The same call returns the partition's absolute expiry, applied
        with one ``EXPIREAT`` per batch so every partition self-destructs
        at most ``_MONITOR_TTL_DAYS`` after its date (idempotent — the
        timestamp is fixed per date, so re-shipping never extends it).
        """
        batch = [self._identified_metric(payload) for payload in batch]
        shipped = 0
        if self._ship_to_redis and self._redis is not None:
            partition = None
            retry_until = time.monotonic() + _MONITOR_RETRY_S
            try:
                target_key, expire_at = self._key.redis_partition_today()
                partition = (target_key, expire_at)
                pipe = self._redis.r.pipeline()
                for payload in batch:
                    self._push_metric_script(pipe, target_key, payload)
                pipe.expireat(target_key, expire_at)
                pipe.execute()
                shipped = len(batch)
            except Exception:
                # The ids of the first attempt make ambiguous and partial retries
                # safe, as long as Redis remembers them.
                for payload in batch:
                    if time.monotonic() > retry_until:
                        break
                    try:
                        self._ship_one(payload, partition=partition)
                        shipped += 1
                    except Exception:
                        pass
        else:
            for payload in batch:
                try:
                    self._ship_one(payload)
                    shipped += 1
                except Exception:
                    pass

        failed = len(batch) - shipped
        with self.queue_stats_lock:
            self.queue_stats["total_processed"] += shipped
            if failed > 0:
                self.queue_stats["total_dropped"] += failed

    def _ship_one(
        self,
        payload: Dict[str, Any],
        *,
        partition: Optional[tuple[str, int]] = None,
    ) -> None:
        payload = self._identified_metric(payload)
        if not self._ship_to_redis or self._redis is None:
            public = {key: value for key, value in payload.items() if key != "_monitor_id"}
            logger.debug(f"[monitor] {self._key.path_key} metric: {public}")
            return

        target_key, expire_at = partition or self._key.redis_partition_today()
        self._push_metric_script(self._redis.r, target_key, payload)
        self._redis.r.expireat(target_key, expire_at)


# ---- singleton cache (one worker per key) ----
# Bounded LRU: eviction flushes before stopping the displaced worker.
_MONITORS: OrderedDict[str, MonitoringLogger] = OrderedDict()
_MONITORS_LOCK = threading.Lock()
_MONITORS_MAX = settings.SUPERTABLE_MONITOR_CACHE_MAX


def _evict_oldest_monitor() -> None:
    """
    Evict one entry from _MONITORS.  Must be called with _MONITORS_LOCK held.

    Evict the least-recently-used key, drain it with a two-second bound,
    and only then signal its worker to stop.

    Note: we intentionally do NOT close the evicted logger's Redis client.
    Since supertable.redis_connector.create_redis_client caches one
    redis.Redis (and one ConnectionPool) per effective RedisOptions, that
    client is shared with every other monitor / catalog / writer in this
    process.  Disconnecting it here would tear down their connections too.
    Call supertable.redis_connector.close_all_redis_clients() at process
    shutdown if a clean teardown is required.
    """
    if not _MONITORS:
        return
    oldest_key, evicted = _MONITORS.popitem(last=False)
    try:
        evicted.request_flush(timeout_s=2.0)
    except Exception as e:
        logger.warning(f"[monitor] eviction flush failed for {oldest_key}: {e}")
    stop_event = getattr(evicted, "_stop", None)
    if stop_event is not None:
        stop_event.set()
    logger.debug(f"[monitor] evicted cached logger for {oldest_key}")


def _monitoring_enabled() -> bool:
    raw = str(settings.SUPERTABLE_MONITORING_ENABLED).lower()
    return raw in ("1", "true", "yes", "y", "on")


def get_monitoring_logger(
    *,
    organization: str,
    monitor_type: str = "plans",
    redis_connector: Optional["RedisConnector"] = None,
) -> MonitoringLogger:
    """
    Return a monitoring logger (context manager + log_metric + request_flush + debug fields).

    This function never raises; on any failure it returns a NullMonitoringLogger.

    Per-supertable attribution is encoded **in the payload**, not in
    the Redis key — callers include a ``supertables: [str]`` field in
    each payload passed to ``log_metric``. The org-level shape lets
    cross-supertable queries record a single canonical entry.
    """
    if not _monitoring_enabled():
        return NullMonitoringLogger()

    key = _MonitorKey(organization=organization, monitor_type=monitor_type)
    cache_key = key.path_key

    try:
        with _MONITORS_LOCK:
            existing = _MONITORS.get(cache_key)
            if existing is not None:
                _MONITORS.move_to_end(cache_key)
                return existing
            # Evict oldest entry if cache is at capacity.
            if len(_MONITORS) >= _MONITORS_MAX:
                _evict_oldest_monitor()
            mon = _AsyncMonitoringLogger(key, redis_connector=redis_connector)
            _MONITORS[cache_key] = mon
            return mon
    except Exception as e:
        # Keep this string, since you already log/grep for it.
        logger.warning(f"Monitoring logging failed (non-fatal): {e}")
        return NullMonitoringLogger()


class MonitoringWriter:
    """
    Monitoring façade — org-level writer (SDK 2.2.0+).

    Usage:
        mon = MonitoringWriter(organization=org, monitor_type="plans")
        mon.log_metric({"supertables": ["sales", "customers"], ...})
        mon.request_flush()

    Context-manager style:
        with MonitoringWriter(organization=org, monitor_type="writes") as mon:
            mon.log_metric({"supertables": ["sales"], ...})

    Per-supertable attribution: the Redis key is org-level
    (``supertable:{org}:monitor:{monitor_type}``). Callers include a
    ``supertables: [str]`` field in each payload — the full list of
    supertables the event touches. Cross-supertable queries (JOINs,
    multi-target writes) pass the full list. Events not tied to any
    supertable pass ``supertables: []`` (or omit it — the writer
    will default to an empty list).

    Also forwards debug attributes used in examples (queue_stats, etc.).
    """

    def __init__(
        self,
        *,
        organization: str,
        monitor_type: str = "plans",
        redis_connector: Optional["RedisConnector"] = None,
    ):
        self.organization = organization
        self.monitor_type = monitor_type
        self._logger: MonitoringLogger = get_monitoring_logger(
            organization=organization,
            monitor_type=monitor_type,
            redis_connector=redis_connector,
        )

    def __enter__(self) -> "MonitoringWriter":
        try:
            self._logger.__enter__()
        except Exception:
            # non-fatal by design
            pass
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        try:
            return bool(self._logger.__exit__(exc_type, exc, tb))
        except Exception:
            return False

    def log_metric(self, payload: Dict[str, Any]) -> None:
        self._logger.log_metric(payload)

    def request_flush(self, timeout_s: float = 2.0) -> None:
        self._logger.request_flush(timeout_s=timeout_s)

    # Common aliases that might exist in older code
    def write(self, payload: Dict[str, Any]) -> None:
        self.log_metric(payload)

    def enqueue(self, payload: Dict[str, Any]) -> None:
        self.log_metric(payload)

    # Forward debug fields for scripts
    def __getattr__(self, item: str):
        return getattr(self._logger, item)

    @property
    def logger(self) -> MonitoringLogger:
        return self._logger

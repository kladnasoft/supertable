# route: supertable.audit.logger
"""
AuditLogger — thread-safe, non-blocking audit event emitter.

Follows the same architectural pattern as monitoring_writer.py:
  - emit() enqueues and returns immediately (< 50μs)
  - Background worker thread drains the queue in batches
  - Batches are written to Redis Streams (hot) and Parquet (warm)
  - One logger instance per organization (singleton cache)

Thread-safety: emit() is safe to call from any thread. The background
worker serializes all I/O.

Compliance: DORA Art. 6(5), 10; SOC 2 CC7.1.
"""
from __future__ import annotations

import atexit
import json
import logging
import os
import queue
import threading
import time
import uuid
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field, replace
from enum import Enum
from typing import Any, Dict, List, Optional
from urllib.parse import urlsplit

from supertable import redis_keys as RK
from supertable.audit.events import AuditEvent, INSTANCE_ID, _build_instance_id, _uuid7
from supertable.audit.chain import (
    InstanceChain,
    compute_batch_hash,
    compute_content_hash,
)

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Configuration (loaded lazily from settings)
# ---------------------------------------------------------------------------

@dataclass
class AuditConfig:
    # Default to OFF.  Real values come from env (from_settings) and are
    # overridden per-organization via the Redis-backed admin layer.
    enabled: bool = False
    batch_size: int = 1000
    flush_interval_sec: int = 60
    redis_stream_ttl_hours: int = 24
    redis_stream_maxlen: int = 100_000
    hash_chain: bool = False
    log_queries: bool = False
    log_reads: bool = False
    alert_webhook: str = field(default="", repr=False)  # both are secrets
    fernet_key: str = field(default="", repr=False)
    siem_enabled: bool = False
    siem_max_consumers: int = 10

    @classmethod
    def from_settings(cls) -> "AuditConfig":
        try:
            from supertable.config.settings import settings as _cfg
            return cls(
                enabled=getattr(_cfg, "SUPERTABLE_AUDIT_ENABLED", False),
                batch_size=getattr(_cfg, "SUPERTABLE_AUDIT_BATCH_SIZE", 1000),
                flush_interval_sec=getattr(_cfg, "SUPERTABLE_AUDIT_FLUSH_INTERVAL_SEC", 60),
                redis_stream_ttl_hours=getattr(_cfg, "SUPERTABLE_AUDIT_REDIS_STREAM_TTL_HOURS", 24),
                redis_stream_maxlen=getattr(_cfg, "SUPERTABLE_AUDIT_REDIS_STREAM_MAXLEN", 100_000),
                hash_chain=getattr(_cfg, "SUPERTABLE_AUDIT_HASH_CHAIN", False),
                log_queries=getattr(_cfg, "SUPERTABLE_AUDIT_LOG_QUERIES", False),
                log_reads=getattr(_cfg, "SUPERTABLE_AUDIT_LOG_READS", False),
                alert_webhook=getattr(_cfg, "SUPERTABLE_AUDIT_ALERT_WEBHOOK", ""),
                fernet_key=getattr(_cfg, "SUPERTABLE_AUDIT_FERNET_KEY", ""),
                siem_enabled=getattr(_cfg, "SUPERTABLE_AUDIT_SIEM_ENABLED", False),
                siem_max_consumers=getattr(_cfg, "SUPERTABLE_AUDIT_SIEM_MAX_CONSUMERS", 10),
            )
        except Exception:
            return cls()

    def with_overrides(self, overrides: Dict[str, Any]) -> "AuditConfig":
        """Return a copy with select fields replaced from a dict (e.g., from
        the Redis-backed audit:config HASH).  Unknown keys are ignored."""
        kw: Dict[str, Any] = {}
        for k in (
            "enabled",
            "hash_chain",
            "log_queries",
            "log_reads",
            "siem_enabled",
        ):
            if k in overrides and overrides[k] is not None:
                kw[k] = bool(overrides[k])
        return replace(self, **kw) if kw else self


class AuditDeliveryError(RuntimeError):
    """An audit event was refused, could not be delivered, or flush timed out."""


class AuditLoggerStopped(AuditDeliveryError):
    """The event was refused because this logger has been stopped."""


# ---------------------------------------------------------------------------
# NullAuditLogger (no-op when auditing is disabled)
# ---------------------------------------------------------------------------

class NullAuditLogger:
    """No-op logger returned when auditing is disabled."""

    def emit(self, event: AuditEvent) -> None:
        pass

    def flush(self, timeout_s: float = 2.0) -> None:
        pass

    def stop(self) -> None:
        pass


# ---------------------------------------------------------------------------
# AuditLogger
# ---------------------------------------------------------------------------

_QUEUE_MAX = 10_000  # Bounded queue — backpressure at this depth
_STOP_TIMEOUT_S = 7.0  # How long stop() waits for the queued events
_REDIS_RETRY_S = 30.0  # Pause between two attempts to set up the Redis writer
_OWNER_PID = os.getpid()  # The process INSTANCE_ID names
# By organization: the worker that writes the hash chain of this process.
_CHAIN_WORKERS: Dict[str, threading.Thread] = {}
_WEBHOOK_EXECUTOR = ThreadPoolExecutor(max_workers=4, thread_name_prefix="audit-webhook")
_WEBHOOK_SLOTS = threading.BoundedSemaphore(16)


def _storable(event: AuditEvent) -> AuditEvent:
    """*event* as both sinks can hold it; raises where they cannot.

    A batch is hashed and stored as one: an event that cannot be is found
    here, or the other events of its batch would be lost with it. Half of a
    surrogate pair, which a JSON text may hold, is no UTF-8: it is written out
    as its escape (``\\ud800``). An object, such as the exception that is the
    reason, becomes the text the archive has of it: the batch is made of
    copies, and not every object can be copied. Redis takes no event without
    an ID, so one that has none gets one here.
    """
    time_ms = int(event.timestamp_ms or 0)
    if not -2**63 <= time_ms < 2**63:
        raise ValueError("its time does not fit 64 bits")
    changed = {} if type(event.timestamp_ms) is int else {"timestamp_ms": time_ms}
    if not event.event_id:
        changed["event_id"] = _uuid7()
    for name in event.__dataclass_fields__:
        text = getattr(event, name)
        if text is None or name in changed or name == "timestamp_ms":
            continue
        if not isinstance(text, str):
            text = changed[name] = str(text.value if isinstance(text, Enum) else text)
        if text.isascii():
            continue
        try:
            text.encode("utf-8")
        except UnicodeEncodeError:
            changed[name] = text.encode("utf-8", "backslashreplace").decode("utf-8")
    return replace(event, **changed) if changed else event


class AuditLogger:
    """Production audit logger with background worker.

    Lifecycle:
      1. get_audit_logger(org) → returns cached AuditLogger
      2. emit(event) → enqueues, returns immediately
      3. Background worker drains queue → writes to Redis and Parquet
      4. stop() → no further events; the worker drains the queue and exits
    """

    # The name of this logger's hash chain, stamped on its events. It differs
    # from INSTANCE_ID in a forked child, and in a logger that could not read
    # where its chain had got to.
    _instance_id = INSTANCE_ID
    _redis_retry_at = 0.0
    _continues_chain = False
    _failure_count = 0  # all since the start; _delivery_failures holds the last ones
    _failures_reported = 0  # of these, how many a flush() has named

    def __init__(self, organization: str, config: Optional[AuditConfig] = None):
        # Refuses a name that is no organization before anything is stored
        # under it.
        RK.audit_stream(organization)
        self._org = organization
        if os.getpid() != _OWNER_PID:
            self._instance_id = _build_instance_id()
        self._config = config or AuditConfig.from_settings()
        self._queue: queue.Queue[Optional[AuditEvent]] = queue.Queue(maxsize=_QUEUE_MAX)
        self._stop_event = threading.Event()
        self._chain = InstanceChain(instance_id=self._instance_id)
        self._chain_lock = threading.Lock()
        self._delivery_lock = threading.Lock()
        self._completion = threading.Condition()
        self._pending_events = 0
        self._delivery_failures: List[str] = []
        self._redis_writer = None
        self._parquet_writer = None
        self._thread: Optional[threading.Thread] = None
        self._stats_lock = threading.Lock()
        self._stats = {
            "total_emitted": 0,
            "total_written": 0,
            "total_fully_written": 0,
            "total_partial": 0,
            "total_dropped": 0,
            "total_delivery_errors": 0,
            "total_retries": 0,
            "batches_written": 0,
            "batches_failed": 0,
        }

        self._init_redis()
        self._init_parquet()
        self._restore_chain()
        self._start_worker()

    # ── Initialization ─────────────────────────────────────

    def _init_redis(self) -> None:
        """Initialize Redis Stream writer."""
        try:
            from supertable.audit.writer_redis import RedisAuditWriter, audit_redis
            self._redis_writer = RedisAuditWriter(
                redis_client=audit_redis(),
                org=self._org,
                instance_id=self._instance_id,
                maxlen=self._config.redis_stream_maxlen,
                dedup_ttl_sec=self._config.redis_stream_ttl_hours * 3600,
            )
        except Exception as e:
            self._redis_retry_at = time.monotonic() + _REDIS_RETRY_S
            logger.error(
                "[audit] Failed to initialize the Redis writer for %s: %s — until Redis answers, "
                "events are written to Parquet only", self._org, e,
            )

    def _init_parquet(self) -> None:
        """Initialize Parquet writer (warm tier)."""
        try:
            from supertable.audit.writer_parquet import ParquetAuditWriter
            self._parquet_writer = ParquetAuditWriter()
        except Exception as e:
            logger.error("[audit] Failed to initialize Parquet writer: %s", e)

    def _restore_chain(self) -> None:
        """Restore chain state from Redis on startup.

        If Redis cannot say where the chain had got to, or a stopped logger
        still adds its last events to it, this logger begins a chain of its
        own, under an instance ID of its own: its events are recorded and can
        be verified, and the earlier chain keeps its head.
        """
        if not self._config.hash_chain:
            return
        stopped = _CHAIN_WORKERS.get(self._org)
        still_writing = stopped is not None and stopped.is_alive()
        try:
            if still_writing:
                raise RuntimeError("the logger stopped before still delivers its events")
            if self._redis_writer is None:
                raise ConnectionError("no Redis writer")
            head, count = self._redis_writer.load_chain_head()
        except Exception as e:
            earlier = self._instance_id
            # Cut, so that a long host name does not push the new part out of
            # the Redis key of the chain head (64 characters).
            self._instance_id = f"{earlier[:55]}-{uuid.uuid4().hex[:8]}"
            self._chain = InstanceChain(instance_id=self._instance_id)
            if self._redis_writer is not None:
                self._redis_writer._instance_id = self._instance_id
            logger.log(
                logging.WARNING if still_writing else logging.ERROR,
                "[audit] Cannot continue the chain of %s/%s: %s — a new chain begins as %s",
                self._org, earlier, e, self._instance_id,
            )
            return
        self._continues_chain = True
        if head:
            self._chain.head = head
            self._chain.batch_count = count
            logger.info(
                "[audit] Restored chain for %s/%s: head=%s, batches=%d",
                self._org, self._instance_id, head[:16] + "...", count,
            )

    # ── Public API ─────────────────────────────────────────

    def emit(self, event: AuditEvent) -> None:
        """Enqueue an event or raise :class:`AuditDeliveryError` when the
        queue is full, the event cannot be stored or the logger has been
        stopped."""
        try:
            event = _storable(event)
        except Exception as e:
            message = f"an event cannot be stored: {type(e).__name__}: {e}"
            self._count_refusal(message)
            raise AuditDeliveryError(
                f"{message}; event {event.event_id} of {self._org} was not accepted"
            ) from e
        accepted = True
        # One lock for the stop flag and the queue: after stop() has set the
        # flag nothing is added, so the worker leaves no event behind.
        with self._completion:
            if self._stop_event.is_set():
                raise AuditLoggerStopped(
                    f"The audit logger of {self._org} is stopped; "
                    f"event {event.event_id} was not accepted"
                )
            try:
                self._queue.put_nowait(event)
                self._pending_events += 1
            except queue.Full:
                accepted = False
        if not accepted:
            self._count_refusal("audit queue is full")
            raise AuditDeliveryError(
                f"Audit queue is full for {self._org}; event {event.event_id} was not accepted"
            )
        with self._stats_lock:
            self._stats["total_emitted"] += 1

    def _count_refusal(self, message: str) -> None:
        with self._stats_lock:
            self._stats["total_dropped"] += 1
            self._stats["total_delivery_errors"] += 1
        self._record_failure(message)

    def _mark_complete(self, count: int) -> None:
        with self._completion:
            self._pending_events = max(0, self._pending_events - count)
            if not self._pending_events:
                self._completion.notify_all()

    def flush(self, timeout_s: float = 2.0) -> None:
        """Wait until every accepted event is delivered, then report the
        failures since the last report; once stopped, all there were.

        The worker delivers them, so that a sink that hangs cannot hold the
        caller longer than *timeout_s*. Without a worker the events are
        delivered here.
        """
        # Taken before the wait: of two threads that wait for the same batch,
        # both hear that it failed.
        reported = 0 if self._stop_event.is_set() else self._failures_reported
        deadline = time.monotonic() + max(0.0, timeout_s)
        while not (self._thread and self._thread.is_alive()):
            events = self._drain_queue(
                max_items=max(1, self._config.batch_size),
                deadline=deadline,
            )
            if not events:
                break
            try:
                self._write_batch(events)
            except AuditDeliveryError:
                pass  # The final report below includes every failed sink.
            finally:
                self._mark_complete(len(events))

        with self._completion:
            while self._pending_events:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise AuditDeliveryError(
                        f"Audit flush timed out with events in flight: {self._pending_events} "
                        f"event(s) of {self._org} not delivered after {timeout_s:g} s"
                    )
                self._completion.wait(remaining)

        with self._stats_lock:
            new = self._failure_count - reported
            failures = self._delivery_failures[-new:] if new else []
            self._failures_reported = self._failure_count
        if failures:
            raise AuditDeliveryError("Audit delivery failed: " + "; ".join(failures))

    def _begin_stop(self) -> None:
        """Accept no further event; the worker delivers what is queued and ends."""
        with self._completion:
            self._stop_event.set()
        try:
            self._queue.put_nowait(None)
        except queue.Full:
            pass  # The worker has events to take and sees the stop event then.

    def stop(self, timeout_s: float = _STOP_TIMEOUT_S) -> None:
        """Stop accepting events, wait for the queued ones, and report every
        failure of this logger, also one that a ``flush`` has reported.

        Raises :class:`AuditDeliveryError` with the number of events left when
        they are not delivered within *timeout_s*; the worker goes on with them
        as long as the process lives.
        """
        self._begin_stop()
        self.flush(timeout_s=timeout_s)
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=1.0)  # Nothing is left; it is on its way out.

    @property
    def stats(self) -> Dict[str, int]:
        with self._stats_lock:
            return dict(self._stats)

    # ── Background worker ──────────────────────────────────

    def _start_worker(self) -> None:
        self._thread = threading.Thread(
            target=self._worker_loop,
            name=f"audit:{self._org}",
            daemon=True,
        )
        self._thread.start()
        if self._continues_chain:
            for org in [org for org, worker in list(_CHAIN_WORKERS.items()) if not worker.is_alive()]:
                _CHAIN_WORKERS.pop(org, None)
            _CHAIN_WORKERS[self._org] = self._thread
        logger.info("[audit] Started worker for org=%s instance=%s", self._org, self._instance_id)

    def _worker_loop(self) -> None:
        batch_wait = min(self._config.flush_interval_sec, 5.0)
        backoff = 0.1

        while True:
            # Asked before the queue: nothing is added once it is set, so an
            # empty queue after that is the end.
            stopping = self._stop_event.is_set()
            try:
                first = self._queue.get(block=not stopping, timeout=batch_wait)
                if first is None:
                    continue  # Sentinel — check stop flag

                events = [first]
                events.extend(self._drain_queue(
                    max_items=self._config.batch_size - 1,
                    deadline=time.monotonic() + 0.05,
                ))
                try:
                    self._write_batch(events)
                finally:
                    self._mark_complete(len(events))
                backoff = 0.1
            except queue.Empty:
                if stopping:
                    return
            except Exception as e:
                logger.error("[audit] Worker error for %s: %s", self._org, e)
                self._stop_event.wait(backoff)
                backoff = min(5.0, backoff * 2.0)

    def _drain_queue(self, max_items: int, deadline: float) -> List[AuditEvent]:
        """Take up to *max_items* events until *deadline* (``time.monotonic``)."""
        items: List[AuditEvent] = []
        while len(items) < max_items and time.monotonic() < deadline:
            try:
                item = self._queue.get_nowait()
                if item is not None:
                    items.append(item)
            except queue.Empty:
                break
        return items

    # ── Batch writing ──────────────────────────────────────

    _DELIVERY_ATTEMPTS = 3
    _RETRY_PAUSES_S = (0.05, 0.2)

    def _record_failure(self, message: str) -> None:
        with self._stats_lock:
            self._delivery_failures.append(message)
            self._failure_count += 1
            if len(self._delivery_failures) > 16:
                del self._delivery_failures[:-16]

    def _delivery_failed(self, sink: str, error: BaseException) -> "AuditDeliveryError":
        message = f"{sink}: {type(error).__name__}: {error}"
        with self._stats_lock:
            self._stats["total_delivery_errors"] += 1
        self._record_failure(message)
        return AuditDeliveryError(message)

    def _deliver_with_retry(self, sink: str, operation):
        last_error = None
        for attempt in range(self._DELIVERY_ATTEMPTS):
            try:
                return operation()
            except Exception as e:
                last_error = e
                if attempt + 1 >= self._DELIVERY_ATTEMPTS:
                    break
                with self._stats_lock:
                    self._stats["total_retries"] += 1
                pause = self._RETRY_PAUSES_S[min(attempt, len(self._RETRY_PAUSES_S) - 1)]
                if pause:
                    time.sleep(pause)
        raise self._delivery_failed(sink, last_error) from last_error

    def _write_batch(self, events: List[AuditEvent]) -> None:
        if events:
            with self._delivery_lock:
                self._deliver_batch(events)

    def _deliver_batch(self, events: List[AuditEvent]) -> None:
        """Deliver one stable batch to both tiers, with idempotent retries."""
        try:
            event_dicts = [event.to_dict() for event in events]
            event_ids = [event.event_id for event in events]
            content_hash = compute_content_hash([event.event_hash() for event in events])
            batch_id = compute_batch_hash(event_ids, content_hash)
        except Exception as e:
            error = self._delivery_failed("content hashing", e)
            with self._stats_lock:
                self._stats["total_dropped"] += len(events)
                self._stats["batches_failed"] += 1
            raise error from e
        partition_ms = int(time.time() * 1000)
        if self._redis_writer is None and time.monotonic() >= self._redis_retry_at:
            self._init_redis()
        if self._instance_id != INSTANCE_ID:
            for value in event_dicts:
                value["instance_id"] = self._instance_id

        if self._config.hash_chain:
            with self._chain_lock:
                chain_hash = self._chain.advance(event_ids, content_hash)
            for value in event_dicts:
                value["chain_hash"] = chain_hash

        errors: List[AuditDeliveryError] = []
        redis_ok = False
        parquet_ok = False

        if self._redis_writer is None:
            errors.append(self._delivery_failed("Redis", RuntimeError("writer unavailable")))
        else:
            try:
                stream_ids = self._deliver_with_retry(
                    "Redis", lambda: self._redis_writer.write_batch(event_dicts),
                )
                if len(stream_ids) != len(events):
                    raise RuntimeError("Redis returned an incomplete audit batch")
                redis_ok = True
            except AuditDeliveryError as e:
                errors.append(e)

        if self._config.hash_chain and self._redis_writer is not None:
            try:
                self._deliver_with_retry(
                    "chain head",
                    lambda: self._redis_writer.save_chain_head(
                        self._chain.head, self._chain.batch_count,
                    ),
                )
            except AuditDeliveryError as e:
                errors.append(e)

        if self._parquet_writer is None:
            errors.append(self._delivery_failed("Parquet", RuntimeError("writer unavailable")))
        else:
            try:
                result = self._deliver_with_retry(
                    "Parquet",
                    lambda: self._parquet_writer.write_batch(
                        self._org,
                        event_dicts,
                        batch_id=batch_id,
                        partition_ms=partition_ms,
                    ),
                )
                if not result.get("path"):
                    raise RuntimeError("Parquet returned no persistence path")
                parquet_ok = True
            except AuditDeliveryError as e:
                errors.append(e)

        delivered_sinks = int(redis_ok) + int(parquet_ok)
        with self._stats_lock:
            if delivered_sinks:
                self._stats["total_written"] += len(events)
                self._stats["batches_written"] += 1
            if delivered_sinks == 2:
                self._stats["total_fully_written"] += len(events)
            elif delivered_sinks == 1:
                self._stats["total_partial"] += len(events)
            else:
                self._stats["total_dropped"] += len(events)
                self._stats["batches_failed"] += 1

        for event in events:
            if event.severity == "critical":
                logger.warning(
                    "[audit] CRITICAL event: org=%s action=%s actor=%s resource=%s",
                    self._org, event.action, event.actor_username or event.actor_id,
                    event.resource_id,
                )
                if self._config.alert_webhook:
                    self._fire_webhook(event)

        if errors:
            raise AuditDeliveryError("; ".join(str(error) for error in errors))

    # ── Alert webhook ─────────────────────────────────────

    def _fire_webhook(self, event: AuditEvent) -> None:
        """POST a critical event to the configured alert webhook.

        Uses a shared four-worker executor with sixteen total admission slots,
        so alerts cannot create an unbounded number of threads. Timeouts are
        aggressive (5s connect, 10s total) to protect the audit pipeline.
        """
        url = self._config.alert_webhook
        if not url:
            return

        # For the log: the path of a webhook URL often holds its token.
        try:
            host = f"{urlsplit(url).scheme}://{urlsplit(url).hostname}"
        except ValueError:
            host = "<no URL>"

        payload = {
            "event_id": event.event_id,
            "timestamp_ms": event.timestamp_ms,
            "organization": self._org,
            "category": event.category,
            "action": event.action,
            "severity": event.severity,
            "actor_id": event.actor_id,
            "actor_username": event.actor_username,
            "resource_type": event.resource_type,
            "resource_id": event.resource_id,
            "outcome": event.outcome,
            "detail": event.detail,
            "instance_id": self._instance_id,
        }

        def _send():
            try:
                import httpx
                with httpx.Client(timeout=httpx.Timeout(10.0, connect=5.0)) as client:
                    resp = client.post(
                        url,
                        json=payload,
                        headers={"Content-Type": "application/json",
                                 "User-Agent": "SuperTable-Audit/1.0"},
                    )
                    if resp.status_code >= 400:
                        logger.warning(
                            "[audit-webhook] POST %s returned %d",
                            host, resp.status_code,
                        )
            except ImportError:
                logger.warning("[audit-webhook] httpx not installed — webhook disabled")
            except Exception as e:
                logger.warning("[audit-webhook] POST %s failed: %s", host, str(e).replace(url, host))

        if not _WEBHOOK_SLOTS.acquire(blocking=False):
            logger.warning("[audit-webhook] Alert capacity exhausted for event %s", event.event_id)
            return

        def _bounded_send():
            try:
                _send()
            finally:
                _WEBHOOK_SLOTS.release()

        try:
            _WEBHOOK_EXECUTOR.submit(_bounded_send)
        except Exception as e:
            _WEBHOOK_SLOTS.release()
            logger.warning("[audit-webhook] Submission failed: %s", e)


# ---------------------------------------------------------------------------
# Singleton cache (one logger per organization)
# ---------------------------------------------------------------------------

_LOGGER_CACHE_MAX = 32
_ORG_CFG_CACHE_MAX = 256
_LOGGERS: OrderedDict[str, "AuditLogger | NullAuditLogger"] = OrderedDict()
_LOGGERS_LOCK = threading.Lock()

# Per-org config cache: org → (config, expires_at_seconds).
# Resolved against env defaults + Redis override (supertable:{org}:system:audit:config).
_ORG_CFG_CACHE: OrderedDict[str, "tuple[AuditConfig, float]"] = OrderedDict()
_ORG_CFG_LOCK = threading.Lock()
_ORG_CFG_TTL_S: float = 30.0  # toggle takes effect within this many seconds


def _forget_loggers_after_fork() -> None:
    """In a forked child: the parent's loggers have no worker here, their
    queued events are the parent's to deliver, and their locks may be held."""
    global _LOGGERS_LOCK, _ORG_CFG_LOCK, _WEBHOOK_EXECUTOR, _WEBHOOK_SLOTS
    _LOGGERS_LOCK = threading.Lock()
    _ORG_CFG_LOCK = threading.Lock()
    _WEBHOOK_EXECUTOR = ThreadPoolExecutor(max_workers=4, thread_name_prefix="audit-webhook")
    _WEBHOOK_SLOTS = threading.BoundedSemaphore(16)
    _LOGGERS.clear()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_forget_loggers_after_fork)


def _resolve_config_for(organization: str) -> AuditConfig:
    """Resolve the effective AuditConfig for *organization*.

    Merges the Redis override at ``supertable:{org}:system:audit:config`` over the
    env-var defaults.  Cached for _ORG_CFG_TTL_S seconds.
    """
    now = time.time()
    with _ORG_CFG_LOCK:
        cached = _ORG_CFG_CACHE.get(organization)
        if cached is not None and cached[1] > now:
            _ORG_CFG_CACHE.move_to_end(organization)
            return cached[0]

    base = AuditConfig.from_settings()
    try:
        from supertable.audit.admin import get_audit_config as _get_redis_cfg
        overrides = _get_redis_cfg(organization)
    except Exception:
        overrides = {}

    cfg = base.with_overrides(overrides) if overrides else base
    with _ORG_CFG_LOCK:
        _ORG_CFG_CACHE[organization] = (cfg, now + _ORG_CFG_TTL_S)
        _ORG_CFG_CACHE.move_to_end(organization)
        while len(_ORG_CFG_CACHE) > _ORG_CFG_CACHE_MAX:
            _ORG_CFG_CACHE.popitem(last=False)
    return cfg


def invalidate_audit_config_cache(organization: Optional[str] = None) -> None:
    """Drop the cached config for *organization* (or all orgs).  Called by the
    admin endpoint after a toggle so the change takes effect immediately."""
    with _ORG_CFG_LOCK:
        if organization is None:
            _ORG_CFG_CACHE.clear()
        else:
            _ORG_CFG_CACHE.pop(organization, None)


def get_audit_logger(organization: str) -> "AuditLogger | NullAuditLogger":
    """Return a cached AuditLogger for the organization.

    Both the logger and configuration caches are bounded LRU caches. Evicted
    workers are stopped outside the cache lock so cleanup does not block
    unrelated organizations.
    """
    config = _resolve_config_for(organization)
    to_stop = []

    with _LOGGERS_LOCK:
        existing = _LOGGERS.get(organization)
        if not config.enabled:
            if existing is not None and not isinstance(existing, NullAuditLogger):
                to_stop.append((organization, existing))
                selected = NullAuditLogger()
                _LOGGERS[organization] = selected
            elif existing is None:
                selected = NullAuditLogger()
                _LOGGERS[organization] = selected
            else:
                selected = existing
                _LOGGERS.move_to_end(organization)
        elif existing is not None and not isinstance(existing, NullAuditLogger):
            selected = existing
            _LOGGERS.move_to_end(organization)
        else:
            selected = AuditLogger(organization, config)
            _LOGGERS[organization] = selected

        _LOGGERS.move_to_end(organization)
        while len(_LOGGERS) > _LOGGER_CACHE_MAX:
            evicted_org, evicted = _LOGGERS.popitem(last=False)
            if not isinstance(evicted, NullAuditLogger):
                to_stop.append((evicted_org, evicted))

    for displaced_org, displaced in to_stop:
        try:
            displaced.stop()
        except Exception as e:
            logger.error("[audit] graceful stop failed for %s: %s", displaced_org, e)

    return selected


def shutdown_all(timeout_s: float = 10.0) -> Dict[str, str]:
    """Stop all audit loggers. Called on application shutdown.

    All of them deliver their queued events at the same time, within one
    *timeout_s*. Returns the organizations whose events were not all delivered,
    with the reason; an empty dict means that nothing was lost.
    """
    with _LOGGERS_LOCK:
        loggers = [
            (org, audit_logger) for org, audit_logger in _LOGGERS.items()
            if not isinstance(audit_logger, NullAuditLogger)
        ]
        _LOGGERS.clear()
    failures: Dict[str, str] = {}
    if not loggers:
        return failures
    deadline = time.monotonic() + max(0.0, timeout_s)
    for _org, audit_logger in loggers:
        audit_logger._begin_stop()
    for org, audit_logger in loggers:
        try:
            audit_logger.stop(timeout_s=max(0.0, deadline - time.monotonic()))
        except Exception as e:
            failures[org] = str(e)
            logger.error("[audit] Shutdown error for %s: %s", org, e)
    logger.info("[audit] All audit loggers stopped")
    return failures


# The worker is a daemon thread and ends with the interpreter: without this, a
# script that writes a table and ends loses the event of its write.
atexit.register(shutdown_all, timeout_s=5.0)

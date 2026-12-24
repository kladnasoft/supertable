from __future__ import annotations

import threading
import time
from unittest.mock import MagicMock

import pytest
from fakeredis import FakeRedis

from supertable import redis_keys as RK
from supertable.audit.chain import InstanceChain
from supertable.audit.events import AuditEvent
from supertable.audit.logger import AuditConfig, AuditDeliveryError, AuditLogger
from supertable.audit.reader import query_audit_log
from supertable.audit.writer_parquet import ParquetAuditWriter
from supertable.audit.writer_redis import ARCHIVAL_GROUP, RedisAuditWriter


def _event(event_id="event-1", **fields):
    values = {
        "event_id": event_id,
        "timestamp_ms": fields.pop("timestamp_ms", 1000),
        "category": fields.pop("category", "system"),
        "action": "service_start",
        "organization": "org",
    }
    values.update(fields)
    return AuditEvent(**values)


def _logger(redis_writer=None, parquet_writer=None):
    writer = AuditLogger.__new__(AuditLogger)
    writer._org = "org"
    writer._config = AuditConfig(hash_chain=False)
    writer._queue = __import__("queue").Queue(maxsize=10)
    writer._stop_event = threading.Event()
    writer._chain = InstanceChain(instance_id="test-instance")
    writer._chain_lock = threading.Lock()
    writer._delivery_lock = threading.Lock()
    writer._completion = threading.Condition()
    writer._pending_events = 0
    writer._delivery_failures = []
    writer._redis_writer = redis_writer
    writer._parquet_writer = parquet_writer
    writer._thread = None
    writer._stats_lock = threading.Lock()
    writer._stats = {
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
    writer._RETRY_PAUSES_S = (0.0, 0.0)
    return writer


def _parquet_success():
    writer = MagicMock()
    writer.write_batch.return_value = {
        "path": "org/__audit__/batch.parquet",
        "event_count": 1,
        "bytes_written": 100,
    }
    return writer


def test_full_queue_raises_a_dedicated_delivery_error():
    writer = _logger()
    writer._queue = __import__("queue").Queue(maxsize=1)
    writer.emit(_event("accepted"))

    with pytest.raises(AuditDeliveryError, match="not accepted"):
        writer.emit(_event("refused"))

    assert writer.stats["total_emitted"] == 1
    assert writer.stats["total_dropped"] == 1
    assert writer.stats["total_delivery_errors"] == 1


def test_public_emit_does_not_silently_acknowledge_queue_overflow(monkeypatch):
    import supertable.audit as audit_package

    writer = _logger()
    writer._queue = __import__("queue").Queue(maxsize=1)
    writer._queue.put(_event("occupied"))
    monkeypatch.setattr(audit_package, "get_audit_logger", lambda organization: writer)

    with pytest.raises(AuditDeliveryError):
        audit_package.emit(category="system", action="service_start", organization="org")


def test_sink_retries_are_bounded_and_flush_reports_final_failure():
    redis_writer = MagicMock()
    redis_writer.write_batch.side_effect = ConnectionError("no answer")
    parquet_writer = _parquet_success()
    writer = _logger(redis_writer, parquet_writer)

    with pytest.raises(AuditDeliveryError, match="Redis"):
        writer._write_batch([_event()])

    assert redis_writer.write_batch.call_count == 3
    assert parquet_writer.write_batch.call_count == 1
    assert writer.stats["total_retries"] == 2
    assert writer.stats["total_delivery_errors"] == 1
    assert writer.stats["total_written"] == 1
    assert writer.stats["total_partial"] == 1
    assert writer.stats["total_dropped"] == 0

    with pytest.raises(AuditDeliveryError, match="Redis"):
        writer.flush()
    with pytest.raises(AuditDeliveryError, match="Redis"):
        writer.stop()


def test_failure_of_every_sink_is_counted_as_a_final_drop():
    redis_writer = MagicMock()
    redis_writer.write_batch.side_effect = ConnectionError("Redis unavailable")
    parquet_writer = MagicMock()
    parquet_writer.write_batch.side_effect = OSError("storage unavailable")
    writer = _logger(redis_writer, parquet_writer)

    with pytest.raises(AuditDeliveryError):
        writer._write_batch([_event()])

    assert writer.stats["total_delivery_errors"] == 2
    assert writer.stats["total_written"] == 0
    assert writer.stats["total_dropped"] == 1
    assert writer.stats["batches_failed"] == 1


def test_hashing_failure_aborts_delivery_instead_of_degrading_the_chain(monkeypatch):
    writer = _logger(MagicMock(), _parquet_success())
    monkeypatch.setattr(
        AuditEvent,
        "event_hash",
        lambda self: (_ for _ in ()).throw(ValueError("unhashable event")),
    )

    with pytest.raises(AuditDeliveryError, match="content hashing"):
        writer._write_batch([_event()])

    writer._redis_writer.write_batch.assert_not_called()
    writer._parquet_writer.write_batch.assert_not_called()
    assert writer.stats["total_dropped"] == 1


def test_flush_waits_for_a_worker_owned_batch():
    writer = _logger()
    writer._pending_events = 1

    def complete():
        time.sleep(0.08)
        writer._mark_complete(1)

    threading.Thread(target=complete, daemon=True).start()
    started = time.monotonic()
    writer.flush(timeout_s=1.0)

    assert time.monotonic() - started >= 0.05


def test_flush_timeout_is_explicit():
    writer = _logger()
    writer._pending_events = 1

    with pytest.raises(AuditDeliveryError, match="timed out"):
        writer.flush(timeout_s=0.01)


@pytest.mark.parametrize("redis_version", [(5,), (6,), (7,)])
def test_redis_event_id_deduplication_prevents_duplicate_retries(redis_version):
    client = FakeRedis(decode_responses=True, version=redis_version)
    writer = RedisAuditWriter(client, "org", "instance")
    events = [_event("stable-event").to_dict()]

    first = writer.write_batch(events)
    second = writer.write_batch(events)

    assert len(first) == len(second) == 1
    assert second == ["duplicate"]
    assert client.xlen(RK.audit_stream("org")) == 1


def test_the_number_of_keys_does_not_grow_with_the_number_of_events():
    client = FakeRedis(decode_responses=True)
    writer = RedisAuditWriter(client, "org", "instance", dedup_ttl_sec=7200)

    writer.write_batch([_event(f"event-{index}").to_dict() for index in range(200)])

    assert len(client.keys("*")) == 2
    dedup = RK.audit_event_dedup("org")
    assert set(client.keys("*")) == {RK.audit_stream("org"), dedup}
    assert client.zcard(dedup) == 200
    assert 7190 <= client.ttl(dedup) <= 7200


def test_deliveries_older_than_the_window_are_forgotten_a_hundred_at_a_time():
    client = FakeRedis(decode_responses=True)
    writer = RedisAuditWriter(client, "org", "instance", dedup_ttl_sec=7200)
    writer.write_batch([_event("within the window").to_dict()])
    dedup = RK.audit_event_dedup("org")
    client.zadd(dedup, {client.zrange(dedup, 0, -1)[0]: time.time() - 7100}, xx=True)
    client.zadd(dedup, {f"old-{index}": time.time() - 7300 for index in range(150)})

    writer.write_batch([_event("first").to_dict()])
    assert client.zcard(dedup) == 52
    writer.write_batch([_event("second").to_dict()])

    assert client.zcard(dedup) == 3
    assert writer.write_batch([_event("within the window").to_dict()]) == ["duplicate"]


def test_an_event_the_stream_refused_can_be_delivered_again():
    client = FakeRedis(decode_responses=True)
    writer = RedisAuditWriter(client, "org", "instance")
    stream = RK.audit_stream("org")
    client.delete(stream)
    client.set(stream, "no stream")

    with pytest.raises(Exception):
        writer.write_batch([_event("refused").to_dict()])
    client.delete(stream)

    assert writer.write_batch([_event("refused").to_dict()]) != ["duplicate"]
    assert client.xlen(stream) == 1


def test_ambiguous_redis_success_is_retried_without_a_duplicate():
    client = FakeRedis(decode_responses=True)
    inner = RedisAuditWriter(client, "org", "instance")

    class AmbiguousRedis:
        def __init__(self):
            self.calls = 0

        def write_batch(self, events):
            self.calls += 1
            ids = inner.write_batch(events)
            if self.calls == 1:
                raise ConnectionError("response lost after commit")
            return ids

    redis_writer = AmbiguousRedis()
    writer = _logger(redis_writer, _parquet_success())

    writer._write_batch([_event("ambiguous-event")])

    assert redis_writer.calls == 2
    assert client.xlen(RK.audit_stream("org")) == 1
    assert writer.stats["total_fully_written"] == 1


def test_ambiguous_parquet_success_reuses_the_same_path():
    client = FakeRedis(decode_responses=True)
    redis_writer = RedisAuditWriter(client, "org", "instance")

    class AmbiguousStorage:
        def __init__(self):
            self.files = {}
            self.calls = 0

        def write_bytes(self, path, content):
            self.calls += 1
            self.files[path] = content
            if self.calls == 1:
                raise ConnectionError("response lost after write")

    storage = AmbiguousStorage()
    parquet_writer = ParquetAuditWriter(storage=storage)
    writer = _logger(redis_writer, parquet_writer)

    writer._write_batch([_event("stable-parquet-event")])

    assert storage.calls == 2
    assert len(storage.files) == 1
    assert writer.stats["total_fully_written"] == 1
    assert client.xlen(RK.audit_stream("org")) == 1


def test_redis_filtering_scans_past_nonmatching_raw_pages(monkeypatch):
    client = FakeRedis(decode_responses=True)
    writer = RedisAuditWriter(client, "org", "instance")
    events = [
        _event("target-1", timestamp_ms=1001, category="wanted").to_dict(),
        _event("target-2", timestamp_ms=1002, category="wanted").to_dict(),
    ]
    events.extend(
        _event(f"other-{index}", timestamp_ms=2000 + index, category="other").to_dict()
        for index in range(6)
    )
    writer.write_batch(events)
    monkeypatch.setattr("supertable.audit.writer_redis.audit_redis", lambda: client)

    results = query_audit_log(
        "org", start_ms=1, category="wanted", limit=2, source="redis",
    )

    assert [event["event_id"] for event in results] == ["target-2", "target-1"]


def test_redis_query_failure_is_not_an_empty_result(monkeypatch):
    client = MagicMock()
    client.xrevrange.side_effect = ConnectionError("Redis unavailable")
    monkeypatch.setattr("supertable.audit.writer_redis.audit_redis", lambda: client)

    with pytest.raises(ConnectionError, match="Redis unavailable"):
        query_audit_log("org", start_ms=1, limit=2, source="redis")


def test_parquet_filtering_scans_batches_until_the_filtered_limit(monkeypatch):
    batches = [
        {"events": [
            _event("other-1", timestamp_ms=1000, category="other").to_dict(),
            _event("other-2", timestamp_ms=1001, category="other").to_dict(),
        ]},
        {"events": [
            _event("target-1", timestamp_ms=10, category="wanted").to_dict(),
            _event("target-2", timestamp_ms=11, category="wanted").to_dict(),
        ]},
    ]
    calls = []

    def iterate(self, *args, **kwargs):
        calls.append(kwargs)
        yield from batches

    monkeypatch.setattr(ParquetAuditWriter, "iter_batch_events", iterate)

    results = query_audit_log(
        "org", start_ms=1, end_ms=2000, category="wanted", limit=2, source="parquet",
    )

    assert [event["event_id"] for event in results] == ["target-2", "target-1"]
    assert calls and calls[0]["reverse"] is True


def test_parquet_read_failure_after_a_batch_is_not_hidden(monkeypatch):
    def iterate(self, *args, **kwargs):
        yield {"events": [_event("other", category="other").to_dict()]}
        raise OSError("corrupt Parquet")

    monkeypatch.setattr(ParquetAuditWriter, "iter_batch_events", iterate)

    with pytest.raises(OSError, match="corrupt Parquet"):
        query_audit_log(
            "org", start_ms=1, end_ms=2000, category="wanted", limit=1, source="parquet",
        )


def test_auto_query_deduplicates_and_preserves_newest_matches(monkeypatch):
    import supertable.audit.reader as reader_module
    import importlib
    reader_module = importlib.import_module("supertable.audit.reader")
    now_ms = int(time.time() * 1000)
    old = _event("old", timestamp_ms=now_ms - 100_000).to_dict()
    shared = _event("shared", timestamp_ms=now_ms - 50_000).to_dict()
    new = _event("new", timestamp_ms=now_ms).to_dict()
    monkeypatch.setattr(
        reader_module,
        "_query_parquet",
        lambda *args: [shared, old],
    )
    monkeypatch.setattr(
        reader_module,
        "_query_redis",
        lambda *args: [new, shared],
    )

    results = query_audit_log("org", start_ms=1, limit=2, source="auto")

    assert [event["event_id"] for event in results] == ["new", "shared"]


def test_public_audit_trim_removes_entries_and_their_dedup_markers(monkeypatch):
    import importlib
    client = FakeRedis(decode_responses=True)
    writer = RedisAuditWriter(client, "org", "instance")
    writer.write_batch([_event(f"trim-{index}").to_dict() for index in range(4)])
    assert client.zcard(RK.audit_event_dedup("org")) == 4
    stream = RK.audit_stream("org")
    delivered = client.xreadgroup(ARCHIVAL_GROUP, "archive-test", {stream: ">"}, count=4)
    ids = [entry_id for _stream, entries in delivered for entry_id, _fields in entries]
    assert len(ids) == 4
    assert client.xack(stream, ARCHIVAL_GROUP, *ids) == 4
    redis_module = importlib.import_module("supertable.audit.writer_redis")
    expiry_time = time.time() + 10
    monkeypatch.setattr(redis_module.time, "time", lambda: expiry_time)

    assert writer.trim_acknowledged(ttl_hours=0) == 4
    assert client.xlen(stream) == 0
    assert not client.exists(RK.audit_event_dedup("org"))


@pytest.mark.parametrize("group", [
    {"pending": 1, "lag": 0},
    {"pending": 0, "lag": 1},
    {"pending": 0, "lag": None},
])
def test_audit_trim_preserves_entries_until_consumers_are_caught_up(monkeypatch, group):
    import importlib
    client = FakeRedis(decode_responses=True)
    writer = RedisAuditWriter(client, "org", "instance")
    writer.write_batch([_event("retained").to_dict()])
    monkeypatch.setattr(client, "xinfo_groups", lambda _stream: [group])
    redis_module = importlib.import_module("supertable.audit.writer_redis")
    expiry_time = time.time() + 10
    monkeypatch.setattr(redis_module.time, "time", lambda: expiry_time)

    assert writer.trim_acknowledged(ttl_hours=0) == 0
    assert client.xlen(RK.audit_stream("org")) == 1
    assert client.zcard(RK.audit_event_dedup("org")) == 1


def test_audit_trim_retains_safe_error_return(monkeypatch):
    client = FakeRedis(decode_responses=True)
    writer = RedisAuditWriter(client, "org", "instance")
    monkeypatch.setattr(client, "xinfo_groups", MagicMock(side_effect=RuntimeError("Redis unavailable")))

    assert writer.trim_acknowledged() == 0

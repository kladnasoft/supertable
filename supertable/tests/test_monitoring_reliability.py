from __future__ import annotations

import json
import queue
import threading
import time
from collections import OrderedDict
from types import SimpleNamespace

import pytest
import redis
from fakeredis import FakeRedis

import supertable.monitoring_writer as module
from supertable import redis_keys as RK
from supertable.monitoring_writer import _AsyncMonitoringLogger, _MonitorKey
from supertable.monitoring.partitions import acknowledge_monitoring_drain, drain_partition


def _bare_logger(client, key=None):
    writer = _AsyncMonitoringLogger.__new__(_AsyncMonitoringLogger)
    writer._key = key or _MonitorKey(organization="org", monitor_type="plans")
    writer._ship_to_redis = True
    writer._redis = SimpleNamespace(r=client)
    writer.queue_stats = {
        "total_received": 0,
        "total_processed": 0,
        "total_dropped": 0,
        "current_size": 0,
    }
    writer.queue_stats_lock = threading.Lock()
    return writer


class _AmbiguousPipeline:
    def __init__(self, inner):
        self._inner = inner

    def __getattr__(self, name):
        return getattr(self._inner, name)

    def execute(self):
        result = self._inner.execute()
        raise ConnectionError("response lost after pipeline commit")


class _AmbiguousRedis:
    def __init__(self, inner):
        self._inner = inner

    def __getattr__(self, name):
        return getattr(self._inner, name)

    def pipeline(self):
        return _AmbiguousPipeline(self._inner.pipeline())


@pytest.mark.parametrize("redis_version", [(5,), (6,), (7,)])
def test_ambiguous_pipeline_commit_does_not_duplicate_or_change_metric_schema(redis_version):
    client = FakeRedis(decode_responses=True, version=redis_version)
    client.script_load(module._LUA_MONITOR_RPUSH_DEDUP)
    writer = _bare_logger(_AmbiguousRedis(client))
    batch = [
        {"_monitor_id": "metric-a", "value": 1},
        {"_monitor_id": "metric-b", "value": 2},
    ]

    writer._ship_batch(batch)

    date = module._today_utc_date()
    partition = writer._key.redis_partition_today()[0]
    rows = client.lrange(partition, 0, -1)
    assert len(rows) == 2
    assert [json.loads(row)["value"] for row in rows] == [1, 2]
    assert all("_monitor_id" not in json.loads(row) for row in rows)
    assert client.ttl(partition) > 0
    dedup = RK.monitor_metric_dedup("org", "plans", date)
    assert set(client.zrange(dedup, 0, -1)) == {"metric-a", "metric-b"}
    assert 0 < client.ttl(dedup) <= module._MONITOR_DEDUP_WINDOW_S
    assert writer.queue_stats["total_processed"] == 2
    assert writer.queue_stats["total_dropped"] == 0


def test_partial_pipeline_failure_retries_only_the_uncommitted_metric():
    client = FakeRedis(decode_responses=True)
    key = _MonitorKey(organization="org", monitor_type="plans")
    target, expire_at = key.redis_partition_today()
    dedup = RK.monitor_metric_dedup("org", "plans", module._today_utc_date())
    client.script_load(module._LUA_MONITOR_RPUSH_DEDUP)
    client.set("no-list", "a push to this key fails")
    left_by_the_pipeline = []

    class PartialPipeline:
        def __init__(self, inner):
            self._inner = inner

        def __getattr__(self, name):
            return getattr(self._inner, name)

        def evalsha(self, sha, numkeys, partition, *rest):
            if "metric-b" in rest:
                partition = "no-list"
            return self._inner.evalsha(sha, numkeys, partition, *rest)

        def execute(self):
            try:
                return self._inner.execute()
            finally:
                left_by_the_pipeline.append((client.llen(target), client.zrange(dedup, 0, -1)))

    class PartialRedis:
        def __getattr__(self, name):
            return getattr(client, name)

        def pipeline(self):
            return PartialPipeline(client.pipeline())

    writer = _bare_logger(PartialRedis(), key=key)
    writer._ship_batch([
        {"_monitor_id": "metric-a", "value": "first"},
        {"_monitor_id": "metric-b", "value": "second"},
    ])

    # The refused record left no id behind, or its repeat would be lost.
    assert left_by_the_pipeline == [(1, ["metric-a"])]
    rows = client.lrange(target, 0, -1)
    assert [json.loads(row)["value"] for row in rows] == ["first", "second"]
    assert client.ttl(target) > 0
    assert writer.queue_stats["total_processed"] == 2
    assert writer.queue_stats["total_dropped"] == 0


def test_enqueue_assigns_private_identity_without_mutating_the_caller():
    writer = _bare_logger(FakeRedis(decode_responses=True))
    writer.queue = queue.Queue()
    payload = {"value": 1}

    writer.log_metric(payload)
    queued = writer.queue.get_nowait()

    assert "_monitor_id" not in payload
    assert queued["_monitor_id"]
    assert "_monitor_id" not in writer._serialize_metric(queued)
    assert json.loads(writer._serialize_metric(queued))["value"] == 1


def test_monitor_lru_eviction_flushes_before_stopping_the_least_recent(monkeypatch):
    events = []

    class FakeMonitor:
        def __init__(self, key, redis_connector=None):
            self.key = key
            self._stop = threading.Event()

        def request_flush(self, timeout_s=2.0):
            assert not self._stop.is_set()
            events.append(("flush", self.key.path_key, timeout_s))

    monkeypatch.setattr(module, "_MONITORS", OrderedDict())
    monkeypatch.setattr(module, "_MONITORS_MAX", 2)
    monkeypatch.setattr(module, "_monitoring_enabled", lambda: True)
    monkeypatch.setattr(module, "_AsyncMonitoringLogger", FakeMonitor)

    first = module.get_monitoring_logger(organization="org-a")
    second = module.get_monitoring_logger(organization="org-b")
    assert module.get_monitoring_logger(organization="org-a") is first
    third = module.get_monitoring_logger(organization="org-c")

    assert events == [("flush", "org-b/plans", 2.0)]
    assert second._stop.is_set()
    assert not first._stop.is_set()
    assert not third._stop.is_set()
    assert list(module._MONITORS) == ["org-a/plans", "org-c/plans"]


def test_the_number_of_keys_does_not_grow_with_the_number_of_records():
    client = FakeRedis(decode_responses=True)
    writer = _bare_logger(client)

    for batch in range(3):
        writer._ship_batch([{"value": row} for row in range(100)])

    partition = writer._key.redis_partition_today()[0]
    assert client.llen(partition) == 300
    assert len(client.keys("*")) == 2
    dedup = RK.monitor_metric_dedup("org", "plans", module._today_utc_date())
    assert set(client.keys("*")) == {partition, dedup}
    assert RK.parse_monitor_partition_key(dedup) is None


def test_ids_older_than_the_window_are_dropped_a_hundred_at_a_time():
    client = FakeRedis(decode_responses=True)
    writer = _bare_logger(client)
    dedup = RK.monitor_metric_dedup("org", "plans", module._today_utc_date())
    now = time.time()
    client.zadd(dedup, {f"old-{i}": now - module._MONITOR_DEDUP_WINDOW_S - 60 for i in range(150)})
    client.zadd(dedup, {"recent": now - module._MONITOR_DEDUP_WINDOW_S + 60})

    writer._ship_batch([{"_monitor_id": "metric-a", "value": 1}])
    assert client.zcard(dedup) == 52
    writer._ship_batch([{"_monitor_id": "metric-b", "value": 2}])

    assert set(client.zrange(dedup, 0, -1)) == {"recent", "metric-a", "metric-b"}


def test_a_batch_is_not_repeated_after_redis_may_have_forgotten_its_ids(monkeypatch):
    assert module._MONITOR_RETRY_S < module._MONITOR_DEDUP_WINDOW_S
    client = FakeRedis(decode_responses=True)
    client.script_load(module._LUA_MONITOR_RPUSH_DEDUP)
    writer = _bare_logger(_AmbiguousRedis(client))
    dedup = RK.monitor_metric_dedup("org", "plans", module._today_utc_date())
    started = time.monotonic()

    class LateAnswer(_AmbiguousPipeline):
        def execute(self):
            try:
                super().execute()
            finally:
                client.delete(dedup)
                monkeypatch.setattr(
                    module.time, "monotonic", lambda: started + module._MONITOR_DEDUP_WINDOW_S,
                )

    writer._redis.r.pipeline = lambda: LateAnswer(client.pipeline())
    writer._ship_batch([{"value": 1}, {"value": 2}])

    assert client.llen(writer._key.redis_partition_today()[0]) == 2
    assert writer.queue_stats["total_dropped"] == 2


def test_a_drain_redis_did_not_answer_loses_no_record_when_it_is_repeated():
    """Drain, store, acknowledge: the read failed, an empty list was stored,
    and the acknowledgment deleted the records nobody had read."""
    client = FakeRedis(decode_responses=True)
    writer = _bare_logger(client)
    writer._ship_batch([{"_monitor_id": "metric-outage", "value": 1}])
    where = dict(organization="org", monitor_type="plans", date=module._today_utc_date())

    def no_answer(*_args):
        raise redis.TimeoutError("Timeout reading from socket")

    out = SimpleNamespace(renamenx=client.renamenx, lrange=no_answer, delete=client.delete)
    with pytest.raises(redis.TimeoutError):
        drain_partition(SimpleNamespace(r=out), **where)
        acknowledge_monitoring_drain(SimpleNamespace(r=out), **where)

    assert drain_partition(SimpleNamespace(r=client), **where) == [{"value": 1}]


def test_acknowledged_drain_removes_the_handle_without_a_scan():
    client = FakeRedis(decode_responses=True)
    writer = _bare_logger(client)
    batch = [{"_monitor_id": "metric-cleanup", "value": 1}]
    writer._ship_batch(batch)
    date = module._today_utc_date()
    where = dict(organization="org", monitor_type="plans", date=date)
    assert drain_partition(SimpleNamespace(r=client), **where) == [{"value": 1}]

    only_delete = SimpleNamespace(delete=client.delete)
    assert acknowledge_monitoring_drain(SimpleNamespace(r=only_delete), **where) is True

    assert not client.exists(RK.monitor_partition_drain("org", "plans", date))
    # A push whose answer was lost before the drain may be repeated after it.
    writer._ship_batch(batch)
    assert not client.exists(RK.monitor_partition("org", "plans", date))
    assert 0 < client.ttl(RK.monitor_metric_dedup("org", "plans", date)) <= module._MONITOR_DEDUP_WINDOW_S

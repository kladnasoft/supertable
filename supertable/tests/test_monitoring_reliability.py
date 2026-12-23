from __future__ import annotations

import json
import queue
import threading
from collections import OrderedDict
from types import SimpleNamespace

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


def test_ambiguous_pipeline_commit_does_not_duplicate_or_change_metric_schema():
    client = FakeRedis(decode_responses=True)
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
    for metric_id in ("metric-a", "metric-b"):
        dedup = RK.monitor_metric_dedup("org", "plans", date, metric_id)
        assert client.get(dedup) == "1"
        assert 0 < client.ttl(dedup) <= module._MONITOR_TTL_DAYS * 86400
    assert writer.queue_stats["total_processed"] == 2
    assert writer.queue_stats["total_dropped"] == 0


def test_partial_pipeline_failure_retries_only_the_uncommitted_metric():
    client = FakeRedis(decode_responses=True)
    key = _MonitorKey(organization="org", monitor_type="plans")
    target, expire_at = key.redis_partition_today()
    date = module._today_utc_date()
    bad_dedup = RK.monitor_metric_dedup("org", "plans", date, "metric-b")
    client.hset(bad_dedup, mapping={"wrong": "type"})

    class PartialPipeline:
        def __init__(self, inner):
            self._inner = inner

        def __getattr__(self, name):
            return getattr(self._inner, name)

        def execute(self):
            try:
                return self._inner.execute()
            except Exception:
                client.delete(bad_dedup)
                raise ConnectionError("partial pipeline failure")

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


def test_acknowledged_drain_removes_handle_and_dedup_markers():
    client = FakeRedis(decode_responses=True)
    writer = _bare_logger(client)
    writer._ship_batch([{"_monitor_id": "metric-cleanup", "value": 1}])
    date = module._today_utc_date()
    dedup = RK.monitor_metric_dedup("org", "plans", date, "metric-cleanup")
    assert client.exists(dedup)

    rows = drain_partition(
        SimpleNamespace(r=client), organization="org", monitor_type="plans", date=date,
    )

    assert rows == [{"value": 1}]
    assert client.exists(dedup)
    assert acknowledge_monitoring_drain(
        SimpleNamespace(r=client), organization="org", monitor_type="plans", date=date,
    ) is True
    assert not client.exists(dedup)
    assert not client.exists(RK.monitor_partition_drain("org", "plans", date))

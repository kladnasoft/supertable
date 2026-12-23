from __future__ import annotations

import json
import threading

import fakeredis

from supertable import redis_keys as RK
from supertable.redis_catalog import RedisCatalog


class _Pipeline:
    def __init__(self, pipeline, on_get):
        self._pipeline = pipeline
        self._on_get = on_get

    def __enter__(self):
        self._pipeline.__enter__()
        return self

    def __exit__(self, *args):
        return self._pipeline.__exit__(*args)

    def get(self, key):
        value = self._pipeline.get(key)
        self._on_get()
        return value

    def __getattr__(self, name):
        return getattr(self._pipeline, name)


class _Redis:
    def __init__(self, raw, on_get):
        self.raw = raw
        self._on_get = on_get
        self._lock = threading.Lock()
        self._called = False

    def _once(self):
        with self._lock:
            if self._called:
                return
            self._called = True
        self._on_get()

    def pipeline(self, **kwargs):
        return _Pipeline(self.raw.pipeline(**kwargs), self._once)

    def __getattr__(self, name):
        return getattr(self.raw, name)


def _catalog(raw, on_get):
    catalog = RedisCatalog.__new__(RedisCatalog)
    catalog.r = _Redis(raw, on_get)
    return catalog


def _run_threads(*calls):
    errors = []

    def run(call):
        try:
            call()
        except Exception as error:
            errors.append(error)

    threads = [threading.Thread(target=run, args=(call,)) for call in calls]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=10)
    assert not any(thread.is_alive() for thread in threads)
    assert not errors


def test_root_flag_merges_survive_a_forced_conflict():
    raw = fakeredis.FakeStrictRedis(decode_responses=True)
    raw.set(RK.meta_root("org", "lake"), json.dumps({"version": 0}))
    barrier = threading.Barrier(2)
    left = _catalog(raw, lambda: barrier.wait(timeout=5))
    right = _catalog(raw, lambda: barrier.wait(timeout=5))

    _run_threads(
        lambda: left.update_root_flags("org", "lake", {"read_only": True}),
        lambda: right.update_root_flags("org", "lake", {"clone_type": "replica"}),
    )

    root = json.loads(raw.get(RK.meta_root("org", "lake")))
    assert root["read_only"] is True and root["clone_type"] == "replica"


def test_mirror_enables_survive_a_forced_conflict():
    raw = fakeredis.FakeStrictRedis(decode_responses=True)
    barrier = threading.Barrier(2)
    left = _catalog(raw, lambda: barrier.wait(timeout=5))
    right = _catalog(raw, lambda: barrier.wait(timeout=5))

    _run_threads(
        lambda: left.enable_mirror("org", "lake", "DELTA"),
        lambda: right.enable_mirror("org", "lake", "PARQUET"),
    )

    formats = json.loads(raw.get(RK.meta_mirrors("org", "lake")))["formats"]
    assert set(formats) == {"DELTA", "PARQUET"}


def test_engine_update_recovers_when_another_field_changes_after_its_read():
    raw = fakeredis.FakeStrictRedis(decode_responses=True)
    key = RK.engine_duckdb("org")

    def concurrent_change():
        raw.set(key, json.dumps({
            "engine_spark_min_bytes": 12345,
            "lite": {"duckdb_threads": 4},
        }))

    catalog = _catalog(raw, concurrent_change)
    assert catalog.set_engine_config("org", "lite", {"duckdb_memory_limit": "64MB"})

    document = json.loads(raw.get(key))
    assert document["engine_spark_min_bytes"] == 12345
    assert document["lite"] == {"duckdb_memory_limit": "64MB"}


def test_mirror_noops_do_not_write_or_lose_the_existing_formats():
    raw = fakeredis.FakeStrictRedis(decode_responses=True)
    catalog = _catalog(raw, lambda: None)

    assert catalog.enable_mirror("org", "lake", "DELTA") == ["DELTA"]
    assert catalog.enable_mirror("org", "lake", "DELTA") == ["DELTA"]
    assert catalog.disable_mirror("org", "lake", "ICEBERG") == ["DELTA"]
    assert catalog.disable_mirror("org", "lake", "DELTA") == []
    assert catalog.disable_mirror("org", "lake", "DELTA") == []
    assert json.loads(raw.get(RK.meta_mirrors("org", "lake")))["formats"] == []

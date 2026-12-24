"""KIMI-09: primary publication and secondary-output failure are distinct."""

import json
import uuid

import pytest

from supertable import errors, redis_keys as RK
from supertable.data_writer import DataWriter
from supertable.mirroring.mirror_formats import MirrorFormats
from supertable.redis_catalog import RedisCatalog
from supertable.storage.tests.fake_object_store import FakeObjectStore


@pytest.fixture
def catalog():
    instance = RedisCatalog()
    yield instance
    instance.r.close()


def _writer(catalog, storage, org, lake):
    writer = DataWriter.__new__(DataWriter)
    writer.catalog = catalog
    writer.super_table = type("Super", (), {})()
    writer.super_table.organization = org
    writer.super_table.super_name = lake
    writer.super_table.storage = storage
    return writer


def _cleanup(catalog, org):
    keys = catalog.r.keys(f"*{org}*")
    if keys:
        catalog.r.delete(*keys)


@pytest.mark.parametrize("failed", ["schema", "DELTA", "ICEBERG", "PARQUET"])
def test_output_failure_is_explicit_published_and_leaves_a_durable_marker(catalog, failed, monkeypatch):
    org, lake, table = "output-" + uuid.uuid4().hex[:10], "lake", "events"
    operation = "operation-" + uuid.uuid4().hex[:8]
    path = f"{org}/{lake}/snapshots/one.json"
    snapshot = {"resources": [{"file": "data.parquet"}], "schema": {"id": "Int64"}}
    writer = _writer(catalog, FakeObjectStore().seed("data.parquet"), org, lake)

    if failed == "schema":
        def store(*_args, **_kwargs):
            raise RuntimeError("schema output failed")
        catalog.store_schema_and_read_mirrors = store
    else:
        catalog.store_schema_and_read_mirrors = lambda *_args, **_kwargs: [failed]
        def mirror(*_args, **_kwargs):
            raise RuntimeError(f"{failed} output failed")
        monkeypatch.setattr(MirrorFormats, "mirror_if_enabled", staticmethod(mirror))

    try:
        error_type = getattr(errors, "SecondaryOutputError", RuntimeError)
        with pytest.raises(error_type) as raised:
            writer._sync_snapshot_outputs(
                table, snapshot, {}, lambda text: text,
                token="token", snapshot_path=path, operation_id=operation,
            )
        error = raised.value
        assert errors.commit_outcome(error) is errors.CommitOutcome.PUBLISHED
        assert error.supertable_operation_id == operation
        assert error.snapshot_path == path
        assert failed in str(error)
        marker = catalog.r.get(RK.meta_output_repair(org, lake, table, operation, path))
        assert marker is not None
        record = json.loads(marker)
        assert record["snapshot_path"] == path and record["operation_id"] == operation
        assert failed in record["failed_outputs"]
    finally:
        _cleanup(catalog, org)


def test_locked_output_recovery_is_idempotent_and_never_repeats_the_append(catalog, monkeypatch):
    org, lake, table = "recover-" + uuid.uuid4().hex[:10], "lake", "events"
    operation = "operation-recovery"
    path = f"{org}/{lake}/snapshots/committed.json"
    snapshot = {"resources": [{"file": "data.parquet"}], "schema": {"id": "Int64"}}
    storage = FakeObjectStore().seed("data.parquet", payload=b"original-rows")
    writer = _writer(catalog, storage, org, lake)
    key = RK.meta_output_repair(org, lake, table, operation, path)

    try:
        # Seed the durable marker and the already-published current leaf. No
        # write path is invoked during either recovery attempt.
        catalog.r.set(key, json.dumps({"operation_id": operation, "snapshot_path": path}))
        catalog.r.set(RK.meta_leaf(org, lake, table), json.dumps({
            "version": 1, "path": path, "payload": snapshot,
        }))
        calls = []
        catalog.store_schema_and_read_mirrors = lambda *_args, **_kwargs: []
        monkeypatch.setattr(MirrorFormats, "mirror_if_enabled", staticmethod(
            lambda *args, **kwargs: calls.append((args, kwargs))
        ))
        before = storage.keys()

        writer._recover_snapshot_outputs(
            table, {}, lambda text: text, operation_id=operation,
        )
        writer._recover_snapshot_outputs(
            table, {}, lambda text: text, operation_id=operation,
        )

        assert len(calls) == 2
        assert storage.keys() == before
        assert storage.read_bytes("data.parquet") == b"original-rows"
        assert catalog.r.exists(key) == 0
    finally:
        _cleanup(catalog, org)

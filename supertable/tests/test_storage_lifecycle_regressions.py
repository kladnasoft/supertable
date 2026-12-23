from __future__ import annotations

import threading
from types import SimpleNamespace

import fakeredis
import polars as pl
import pyarrow as pa
import pytest

from supertable import redis_keys as RK
from supertable.data_writer import DataWriter
from supertable.errors import LockLostError
from supertable.staging_area import Staging
from supertable.storage.local_storage import LocalStorage
from supertable.storage.storage_factory import reset_storage_cache
from supertable.streaming.jobs import ChunkRef, JobState, JobStore


class _Locker:
    def __init__(self):
        self.held = True
        self.acquired = None

    def acquire(self, key, ttl_s, timeout_s, token):
        self.acquired = key, ttl_s, timeout_s, token
        return token

    def is_held(self, _key, _token):
        return self.held

    def release(self, _key, _token):
        return True


def test_a_staging_lease_lost_during_upload_cannot_replace_the_index(tmp_path, monkeypatch):
    import supertable.staging_area as module

    monkeypatch.setattr(module, "check_write_access", lambda **_kwargs: None)
    storage = LocalStorage(root=str(tmp_path))
    stage = Staging.__new__(Staging)
    stage.organization = "org"
    stage.super_name = "lake"
    stage.staging_name = "inbox"
    stage._is_manager = False
    stage.base_staging_dir = "org/lake/staging"
    stage.stage_dir = "org/lake/staging/inbox"
    stage.files_index_path = "org/lake/staging/inbox_files.json"
    stage.storage = storage
    stage.catalog = SimpleNamespace(r=fakeredis.FakeStrictRedis())
    stage._stage_local = threading.local()
    locker = _Locker()
    stage._stage_locker = locker

    storage.makedirs(stage.stage_dir)
    storage.write_json(stage.files_index_path, [])
    original = storage.write_parquet

    def upload_then_lose_lease(table, path):
        original(table, path)
        locker.held = False

    monkeypatch.setattr(storage, "write_parquet", upload_then_lose_lease)
    with pytest.raises(LockLostError):
        stage.save_as_parquet(
            role_name="admin", arrow_table=pa.table({"id": [1]}),
            base_file_name="incoming.parquet",
        )

    assert locker.acquired[1] == 30
    assert storage.read_json(stage.files_index_path) == []


def test_output_failure_is_explicit_and_success_clears_its_repair_record(tmp_path, monkeypatch):
    writer = DataWriter.__new__(DataWriter)
    writer.super_table = SimpleNamespace(
        organization="org", super_name="lake",
        storage=LocalStorage(root=str(tmp_path)),
    )
    signed = "snapshot.json?X-Amz-Signature=synthetic-signature"
    writer._record_output_failure(
        "t", signed, RuntimeError(f"could not read {signed}"), lambda text: text,
    )

    status = writer.last_output_status
    path = status["repair_path"]
    assert status["native"] == "published" and status["secondary"] == "failed"
    assert status["repair_recorded"] is True
    repair = writer.super_table.storage.read_json(path)
    assert repair["needs_repair"] is True and repair["native"] == "published"
    assert "synthetic-signature" not in repair["message"]
    assert "synthetic-signature" not in repair["snapshot_path"]

    from supertable.mirroring.mirror_formats import MirrorFormats
    monkeypatch.setattr(
        MirrorFormats, "mirror_if_enabled", lambda **_kwargs: None,
    )
    writer._sync_snapshot_outputs(
        "t", {"schema": {}, "resources": []}, [], lambda text: text,
        store_schema=False,
    )

    assert not writer.super_table.storage.exists(path)
    assert writer.last_output_status["secondary"] == "ok"
    assert writer.last_output_status["errors"] == []


def test_statistics_backlog_counts_only_successful_footer_reads(monkeypatch):
    from supertable import processing

    def extract(paths, **_kwargs):
        _kwargs["described_paths"].add("good.parquet")
        return pl.DataFrame({"file_path": ["good.parquet"]})

    monkeypatch.setattr(processing, "extract_stats_rows", extract)
    rows, left = processing._rows_for_files_not_described(
        None, [("good.parquet", 10), ("bad.parquet", 10)],
    )
    assert rows.height == 1 and left == 1


def test_a_valid_footer_with_no_statistics_rows_is_still_described(monkeypatch):
    from supertable import processing

    def extract(paths, **_kwargs):
        _kwargs["described_paths"].update(paths)
        return pl.DataFrame()

    monkeypatch.setattr(processing, "extract_stats_rows", extract)
    rows, left = processing._rows_for_files_not_described(
        None, [("system-only.parquet", 10)],
    )
    assert rows is None and left == 0


def test_processing_uses_the_factory_again_after_its_reset(monkeypatch):
    from supertable import processing

    first, second = object(), object()
    answers = iter((first, second))
    monkeypatch.setattr(processing, "_storage", None, raising=False)
    monkeypatch.setattr(processing, "get_storage", lambda: next(answers))

    assert processing._get_storage() is first
    reset_storage_cache()
    assert processing._get_storage() is second


def test_stream_reap_preserves_chunk_inventory_until_storage_deletion_succeeds(monkeypatch):
    raw = fakeredis.FakeStrictRedis(decode_responses=True)
    store = JobStore(catalog=SimpleNamespace(r=raw))
    rec = store.create(
        "org", "lake", "SELECT 1", "reader", deadline_sec=0,
    )
    paths = [f"{rec.organization}/_query_jobs/{rec.job_id}/{name}" for name in ("a", "b")]

    class Storage:
        def __init__(self):
            self.objects = {paths[0]: b"a", paths[1]: b"b"}
            self.fail = True

        def delete(self, path):
            if path == paths[1] and self.fail:
                raise RuntimeError("storage unavailable")
            if path not in self.objects:
                raise FileNotFoundError(path)
            del self.objects[path]

    storage = Storage()
    for index, path in enumerate(paths):
        store.append_chunk(rec, ChunkRef(index=index, path=path, rows=1, bytes=1))

    import supertable.streaming.jobs as jobs_module
    monkeypatch.setattr(jobs_module, "get_storage", lambda: storage)
    with pytest.raises(RuntimeError, match="storage unavailable"):
        store.delete("org", rec.job_id)
    assert store.get("org", rec.job_id) is not None

    store.set_state(rec, JobState.DONE)
    chunks_key = RK.query_job_chunks("org", rec.job_id)
    assert raw.ttl(chunks_key) == -1
    raw.delete(RK.query_job_doc("org", rec.job_id))

    with pytest.raises(RuntimeError, match="storage unavailable"):
        store.reap("org", storage=storage)
    assert len(store.chunks("org", rec.job_id)) == 2
    assert store.list_jobs("org") == [rec.job_id]
    assert list(storage.objects) == [paths[1]]

    storage.fail = False
    assert store.reap("org", storage=storage) == 1
    assert storage.objects == {}
    assert store.chunks("org", rec.job_id) == []
    assert store.list_jobs("org") == []

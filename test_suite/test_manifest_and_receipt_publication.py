"""Verify manifest and receipt publication through the LOCAL public APIs."""

import dataclasses
from concurrent.futures import ThreadPoolExecutor
import io
import json
import logging
import os
from pathlib import Path
import subprocess
import sys
import threading
import uuid

import polars as pl
import pyarrow as pa
import pytest
import redis

from supertable import (
    DataReader, DataWriter, DeletionInProgressError, OperationReceiptError, RoleManager, SimpleTable, SuperTable,
)
from supertable.errors import LockLostError
from supertable import redis_keys as RK
from supertable.data_reader import Status, engine
from supertable.mirroring import mirror_common, mirror_manifest
from supertable.mirroring.mirror_formats import FormatMirror, MirrorFormats
from supertable.redis_catalog import RedisCatalog


ORG, ROLE, TABLE = "kladna-soft", "superadmin", "facts"


class Lake:
    def __init__(self):
        self.name = f"publication_{uuid.uuid4().hex[:12]}"
        self.table = SuperTable(self.name, ORG)
        self.writer = self.new_writer()
        self.catalog = self.writer.catalog
        self.storage = self.table.storage

    def new_writer(self):
        return DataWriter(super_name=self.name, organization=ORG)

    def write(self, values, keys=(), **options):
        data = pl.DataFrame({"k": list(values)}, schema={"k": pl.Int64})
        return self.writer.write(ROLE, TABLE, data, list(keys), **options)

    def prepare(self, operation="write"):
        return self.writer.prepare_operation(ROLE, TABLE, operation)

    def receipt(self, operation_id):
        return self.new_writer().get_operation_receipt(ROLE, TABLE, operation_id)

    def root_version(self):
        return self.catalog.get_root(ORG, self.name)["version"]

    def leaf(self):
        return self.catalog.get_own_leaf(ORG, self.name, TABLE)

    def read(self):
        rows, status, message = DataReader(
            super_name=self.name, organization=ORG, query=f"SELECT k FROM {TABLE} ORDER BY k",
        ).execute(role_name=ROLE, engine=engine.DUCKDB)
        assert status is Status.OK, message
        return rows["k"].to_list()

    def enable(self):
        assert "PARQUET_MANIFEST" in MirrorFormats.enable_with_lock(self.table, FormatMirror.PARQUET_MANIFEST)

    def manifest(self):
        return MirrorFormats.resolve_parquet_manifest(self.table, TABLE, ROLE)

    def refresh(self):
        return MirrorFormats.refresh_parquet_manifest(self.table, TABLE, ROLE)

    def mirror_rows(self, manifest):
        return sorted(
            value for file in manifest["files"]
            for value in self.storage.read_parquet(os.path.join(manifest["base_path"], file["file"]))["k"].to_pylist()
        )


@pytest.fixture
def lake():
    return Lake()


@pytest.mark.parametrize("when,first", [("before", True), ("after", True), ("after", False)])
def test_process_exit_and_retry_recover_one_receipt(lake, when, first):
    if not first:
        lake.write([0])
    operation_id = lake.prepare()
    before = lake.root_version()
    assert lake.receipt(operation_id)["state"] == "prepared"
    if first:
        assert lake.leaf() is None

    code = """
import os
import sys
sys.path.insert(0, sys.argv.pop(1))
import polars as pl
from supertable import DataWriter
lake, operation_id, when = sys.argv[1:]
writer = DataWriter(super_name=lake, organization="kladna-soft")
commit = writer.catalog.commit_leaf_and_bump_root
def exit_at_commit(*args, **kwargs):
    if when == "after":
        commit(*args, **kwargs)
    os._exit(79)
writer.catalog.commit_leaf_and_bump_root = exit_at_commit
writer.write("superadmin", "facts", pl.DataFrame({"k": [1, 2]}), [], operation_id=operation_id)
"""
    source = str(Path(__file__).resolve().parents[1])
    completed = subprocess.run(
        [sys.executable, "-I", "-B", "-c", code, source, lake.name, operation_id, when],
        capture_output=True, timeout=30, check=False,
    )
    assert completed.returncode == 79, completed.stderr.decode()
    # Expire the dead process's lease without waiting for its full TTL.
    expected = "pending" if when == "before" else "published"
    assert lake.receipt(operation_id)["state"] == expected
    lake.catalog.r.delete(RK.lock_leaf(ORG, lake.name, TABLE))
    if when == "before":
        assert lake.receipt(operation_id)["state"] == "fenced"
        assert lake.leaf() is None and lake.root_version() == before
    else:
        assert lake.root_version() == before + 1
        lake.write([3])

    result = lake.write([1, 2], operation_id=operation_id)
    receipt = lake.receipt(operation_id)
    assert receipt["state"] == "published" and receipt["result"] == result
    assert receipt["leaf_version"] == (1 if first else 2)
    assert receipt["root_version"] == before + 1
    assert lake.root_version() == before + (1 if when == "before" else 2)
    assert lake.read() == ([0] if not first else []) + [1, 2] + ([3] if when == "after" else [])
    assert lake.catalog.r.pttl(RK.meta_operation_receipt(ORG, lake.name, TABLE, operation_id)) > 0


def test_replay_is_typed_and_independent_of_arrow_batch_boundaries(lake):
    operation_id = lake.prepare()
    data = pa.table({"k": [None, 2, 3], "value": ["a", None, "c"]})
    write = lambda frame: lake.writer.write(ROLE, TABLE, frame, [], operation_id=operation_id)
    assert write(data) == write(data.to_batches(max_chunksize=1))
    with pytest.raises(OperationReceiptError, match="different request"):
        write(data.set_column(0, "k", pa.array([None, 2, 4], type=pa.int64())))
    with pytest.raises(OperationReceiptError, match="different request"):
        write(data.set_column(0, "k", pa.array([None, 2, 3], type=pa.int32())))
    assert lake.read() == [2, 3, None]


def test_enum_order_and_literal_name_are_part_of_the_fingerprint(lake):
    operation_id = lake.prepare()
    kind = pl.Enum(["new", "old"])
    frame = pl.DataFrame({"*": pl.Series(["new", "old"], dtype=kind), "k": [1, 2]})
    write = lambda data: lake.writer.write(ROLE, TABLE, data, ["*"], operation_id=operation_id)
    assert write(frame) == write(frame.rechunk())
    with pytest.raises(OperationReceiptError, match="different request"):
        write(frame.with_columns(pl.selectors.by_name("*").cast(pl.Enum(["old", "new"]))))


def test_stale_write_delete_and_compact_replay(lake):
    lake.writer.write(ROLE, TABLE, pl.DataFrame({"k": [1, 2], "v": [5, 6]}), [])
    operation_id = lake.prepare()
    root = lake.root_version()
    stale = pl.DataFrame({"k": [1], "v": [4]})
    write = lambda: lake.writer.write(ROLE, TABLE, stale, ["k"], newer_than="v", operation_id=operation_id)
    assert write() == write() == (2, 0, 0, 0)
    assert lake.root_version() == root
    assert lake.receipt(operation_id)["state"] == "no_op"
    assert lake.write([1], ["k"], delete_only=True, operation_id=(delete_id := lake.prepare()))[3] == 1
    assert lake.write([1], ["k"], delete_only=True, operation_id=delete_id)[3] == 1

    compact_id = lake.prepare("compact")
    compact = lambda: lake.writer.compact(ROLE, TABLE, small_only=False, operation_id=compact_id)
    result = compact()
    assert result == compact() == lake.receipt(compact_id)["result"]
    assert lake.receipt(compact_id)["state"] == "published"
    assert lake.root_version() == root + 2
    assert lake.read() == [2]


def test_empty_and_expired_receipts_leave_no_leaf(lake):
    operation_id = lake.prepare()
    result = lake.writer.write(ROLE, TABLE, pl.DataFrame(), [], operation_id=operation_id)
    assert result == lake.receipt(operation_id)["result"] == (0, 0, 0, 0)
    assert lake.receipt(operation_id)["state"] == "no_op"
    key = RK.meta_operation_receipt(ORG, lake.name, TABLE, operation_id)
    lake.catalog.r.pexpire(key, 0)
    assert lake.receipt(operation_id)["state"] == "unknown"
    with pytest.raises(OperationReceiptError, match="unavailable or expired"):
        lake.writer.write(ROLE, TABLE, pl.DataFrame(), [], operation_id=operation_id)
    assert lake.leaf() is None


def test_path_only_commit_and_role_bound_receipt(lake, monkeypatch):
    from supertable.redis_catalog import LeafPayloadNotStorable

    def path_only(_):
        raise LeafPayloadNotStorable("force path-only publication")

    monkeypatch.setattr(lake.catalog, "_leaf_payload_text", path_only)
    operation_id = lake.prepare()
    before = lake.root_version()
    result = lake.write([1], operation_id=operation_id)
    leaf = lake.leaf()
    assert "payload" not in leaf and lake.root_version() == before + 1
    receipt = lake.receipt(operation_id)
    assert receipt["snapshot_path"] == leaf["path"] and receipt["result"] == result
    assert lake.read() == [1]

    RoleManager(lake.name, ORG, actor_role_name=ROLE).create_role({
        "role": "writer", "role_name": "other", "tables": {"*": {}},
    })
    with pytest.raises(PermissionError, match="another role"):
        lake.writer.get_operation_receipt("other", TABLE, operation_id)
    with pytest.raises(PermissionError):
        MirrorFormats.resolve_parquet_manifest(lake.table, TABLE, "other")


@pytest.mark.parametrize("fault", ["copy", "truncated", "checksum", "manifest", "pointer", "lost reply"])
def test_a_failed_mirror_stage_keeps_the_pinned_generation(lake, monkeypatch, fault):
    lake.enable()
    lake.write([1, 2])
    pinned = lake.manifest()
    lake.catalog.disable_mirror(ORG, lake.name, "PARQUET_MANIFEST")
    lake.write([3])
    lake.write([4])
    lake.enable()
    real_copy = mirror_manifest._binary_copy_if_possible
    real_put = mirror_manifest.put_whole
    real_eval = redis.Redis.eval
    copies = []

    def copy(storage, source, destination):
        copies.append(destination)
        if len(copies) != 2 or fault not in ("copy", "truncated", "checksum"):
            return real_copy(storage, source, destination)
        assert lake.manifest()["generation"] == pinned["generation"]
        if fault == "copy":
            raise OSError("second copy interrupted")
        data = bytearray(storage.read_bytes(source))
        if fault == "truncated":
            data.pop()
        else:
            data[len(data) // 2] ^= 1
        real_put(storage, destination, bytes(data))
        return True

    def put(storage, path, data):
        if fault == "manifest":
            raise OSError("manifest write interrupted")
        return real_put(storage, path, data)

    def evaluate(client, script, count, *args):
        if script.find("config['formats']") >= 0:
            if fault == "pointer":
                raise redis.TimeoutError("pointer update interrupted")
            if fault == "lost reply":
                real_eval(client, script, count, *args)
                raise redis.TimeoutError("pointer reply lost")
        return real_eval(client, script, count, *args)

    with monkeypatch.context() as inject:
        inject.setattr(mirror_manifest, "_binary_copy_if_possible", copy)
        inject.setattr(mirror_manifest, "put_whole", put)
        inject.setattr(redis.Redis, "eval", evaluate)
        if fault == "lost reply":
            current = lake.refresh()
        else:
            with pytest.raises((OSError, ValueError, redis.TimeoutError)):
                lake.refresh()
            assert lake.manifest()["generation"] == pinned["generation"]
    if fault != "lost reply":
        current = lake.refresh()
    assert current["generation"] != pinned["generation"]
    assert current["rows"] == 4 and lake.mirror_rows(current) == [1, 2, 3, 4]
    assert pinned["files"][0] in current["files"]
    assert lake.mirror_rows(pinned) == [1, 2]


def test_an_old_generation_cannot_move_the_pointer_back(lake):
    lake.enable()
    lake.write([1])
    pointer = lake.catalog.get_parquet_manifest(ORG, lake.name, TABLE)
    lake.write([2])
    current = lake.manifest()
    assert lake.catalog.publish_parquet_manifest(
        ORG, lake.name, TABLE, "expired", pointer["snapshot_path"], pointer["generation"], pointer,
    )
    stale = {**pointer, "generation": "never_published"}
    assert not lake.catalog.publish_parquet_manifest(
        ORG, lake.name, TABLE, "expired", stale["snapshot_path"], stale["generation"], stale,
    )
    assert lake.manifest()["generation"] == current["generation"]


def test_manifest_can_verify_a_legacy_file_with_no_snapshot_row_count(lake):
    lake.write([1, 2])
    leaf = lake.leaf()
    snapshot = leaf["payload"]
    snapshot["resources"][0].pop("rows")
    path = leaf["path"] + ".legacy"
    lake.storage.write_json(path, snapshot)
    lake.catalog.set_leaf_payload_cas(ORG, lake.name, TABLE, snapshot, path)
    lake.enable()

    manifest = lake.refresh()
    assert manifest["rows"] == 2 and lake.mirror_rows(manifest) == [1, 2]


def test_same_size_vector_change_and_empty_generation(lake, monkeypatch):
    from supertable import processing
    from supertable.config import settings as config

    monkeypatch.setattr(config, "settings", dataclasses.replace(
        config.settings, SUPERTABLE_MIRROR_LIVE_ROWS=False,
    ))
    lake.enable()
    lake.write([1, 2, 3])
    simple = SimpleTable(lake.table, TABLE)
    snapshot, _ = simple.get_simple_table_snapshot()
    source = snapshot["resources"][0]["file"]
    rowids = dict((row["k"], row["__rowid__"]) for row in lake.storage.read_parquet(source).to_pylist())

    def change_vector(values):
        pointer, _ = processing.build_tombstone_file(
            simple.simple_dir + "/tombstone", None, [(source, rowids[k]) for k in values], 1,
        )
        current = lake.leaf()
        updated = {**snapshot, "tombstone": pointer, "tombstone_rows": len(values),
                   "snapshot_version": current["version"] + 1}
        processing.mark_the_vector(updated, True)
        path = simple.simple_dir + f"/snapshots/membership_{current['version']}.json"
        lake.storage.write_json(path, updated)
        lake.catalog.set_leaf_payload_cas(ORG, lake.name, TABLE, updated, path)
        return lake.refresh()

    earlier = change_vector([1])
    current = change_vector([2])
    assert lake.mirror_rows(earlier) == [2, 3]
    assert lake.mirror_rows(current) == lake.read() == [1, 3]
    empty = change_vector([1, 2, 3])
    assert empty["files"] == [] and empty["rows"] == 0 and "k" in empty["schema"]
    assert lake.mirror_rows(earlier) == [2, 3]


def test_lost_native_reply_and_mirror_failure_recover_independently(lake, monkeypatch):
    from supertable import data_writer, processing

    lake.enable()
    real_storage = processing._get_storage

    class LegacyEncoder:
        def __getattr__(self, attr):
            if attr == "write_bytes":
                raise AttributeError(attr)
            return getattr(real_storage(), attr)

    def frame(keys, ticks, versions, values):
        return pl.DataFrame({"k": keys, "*": pl.Series(ticks).cast(pl.Time),
                             "version": versions, "value": values})

    with monkeypatch.context() as legacy:
        legacy.setattr(processing, "_get_storage", LegacyEncoder)
        legacy.setattr(data_writer, "_refuse_times_finer_than_a_microsecond", lambda _frame: None)
        lake.writer.write(ROLE, TABLE, frame([1, 2, 3], [1, 1000, 2000], [1, 1, 1],
                                           [float("nan"), 5.0, float("nan")]), [])
    original = lake.manifest()
    stats_path = lake.leaf()["payload"]["stats_file"]
    stats = processing.load_stats(stats_path, allow_cache=False)
    stats = stats.with_columns(pl.when(pl.col("column_name") == "value").then(pl.col("row_group_rows") + 1)
                               .otherwise(pl.col("row_group_rows")).alias("row_group_rows"))
    buffer = io.BytesIO()
    stats.write_parquet(buffer)
    lake.storage.write_bytes(stats_path, buffer.getvalue())
    processing._STATS_CACHE.clear()
    processing.forget_stats_derived()

    operation_id = lake.prepare()
    before = lake.root_version()
    real_commit = lake.catalog.commit_leaf_and_bump_root
    sent = False
    upsert = lambda: lake.writer.write(ROLE, TABLE, frame([10], [0], [2], [1.0]),
                                       ["*"], newer_than="version", operation_id=operation_id)

    def commit(*args, **kwargs):
        nonlocal sent
        real_commit(*args, **kwargs)
        if not sent:
            sent = True
            lake.catalog.give_up_simple_lock(ORG, lake.name, TABLE, kwargs["lock_token"])
            lake.new_writer().write(ROLE, TABLE, frame([4], [3000], [1], [8.0]), [])
        raise redis.TimeoutError("native reply lost")

    def copy(*_args):
        raise OSError("secondary storage is down")

    with monkeypatch.context() as faults:
        faults.setattr(lake.catalog, "commit_leaf_and_bump_root", commit)
        faults.setattr(mirror_manifest, "_binary_copy_if_possible", copy)
        faults.setattr(DataWriter, "_COMMIT_PAUSES_S", (0, 0, 0))
        returned = upsert()
    status = lake.writer.last_output_status
    assert (status["native"], status["secondary"]) == ("published", "failed")
    # The primary receipt is authoritative; repair outputs after the fault is
    # gone, without running either data append again.
    result = lake.receipt(operation_id)["result"]
    assert returned == result
    lake.writer._recover_snapshot_outputs(TABLE, {}, lambda text: text, operation_id=operation_id)
    assert result[2:] == (1, 1)
    assert lake.root_version() == before + 2
    assert lake.receipt(operation_id)["root_version"] == before + 1
    assert upsert() == result
    repaired = lake.manifest()
    assert repaired["snapshot_path"] == lake.leaf()["path"]
    assert lake.mirror_rows(repaired) == lake.read()
    assert lake.mirror_rows(original) == [1, 2, 3]
    assert lake.mirror_rows(lake.refresh()) == lake.read() == [2, 3, 4, 10]
    for fullscan in (False, True):
        rows, status, message = DataReader(
            lake.name, ORG, "SELECT k FROM facts WHERE value > 5 ORDER BY k",
        ).execute(ROLE, engine=engine.DUCKDB, fullscan=fullscan)
        assert status is Status.OK, message
        assert rows["k"].to_list() == [3, 4]


def test_drop_retires_pointer_and_pending_operations_but_retains_a_completed_receipt(lake):
    lake.enable()
    completed = lake.prepare()
    result = lake.write([1], operation_id=completed)
    pending = lake.prepare()
    pinned = lake.manifest()
    SimpleTable(lake.table, TABLE).delete(ROLE)
    with pytest.raises(FileNotFoundError):
        lake.manifest()
    assert not lake.storage.exists(pinned["base_path"])
    assert lake.receipt(pending)["state"] == "unknown"
    assert lake.receipt(completed)["result"] == result
    assert lake.receipt(completed)["retired"] is True
    lake.write([2])
    with pytest.raises(OperationReceiptError, match="retired"):
        lake.write([3], operation_id=pending)
    with pytest.raises(OperationReceiptError, match="retired"):
        lake.write([1], operation_id=completed)
    assert lake.receipt(completed)["result"] == result
    assert lake.mirror_rows(lake.manifest()) == lake.read() == [2]


def test_drop_retires_indexed_publication_acknowledgements_without_scanning(lake, monkeypatch):
    lake.enable()
    lake.write([1])
    first = lake.manifest()["generation"]
    lake.write([2])
    last = lake.manifest()["generation"]
    keys = [RK.meta_parquet_generation(ORG, lake.name, TABLE, generation) for generation in (first, last)]
    assert 0 < lake.catalog.r.ttl(keys[0]) <= 86_400
    assert 0 < lake.catalog.r.ttl(keys[1]) <= 86_400
    assert lake.catalog.r.ttl(RK.meta_parquet_manifest(ORG, lake.name, TABLE)) == -1
    # A generation written by the previous version carried no expiration.
    assert lake.catalog.r.persist(keys[0])

    def refuse_scan(*args, **kwargs):
        pytest.fail("Dropping a table scanned the Redis database")

    monkeypatch.setattr(type(lake.catalog.r), "scan", refuse_scan)
    SimpleTable(lake.table, TABLE).delete(ROLE)
    assert lake.catalog.r.exists(*keys) == 0
    assert lake.catalog.r.exists(RK.meta_parquet_generation_index(ORG, lake.name, TABLE)) == 0


def test_a_nan_and_nested_categories_remain_polars_readable_after_mirroring(lake):
    lake.enable()
    lake.writer.write(ROLE, TABLE, pl.DataFrame({
        "k": [1, 2, 3], "f": [float("nan"), 2.0, 3.0],
        "label": pl.Series(["a", "b", "c"], dtype=pl.Categorical),
        "labels": pl.Series([["a"], None, ["c"]], dtype=pl.List(pl.Categorical)),
    }), [])
    lake.write([2], keys=["k"], delete_only=True)
    manifest = lake.manifest()
    rows = []
    for entry in manifest["files"]:
        data = lake.storage.read_bytes(os.path.join(manifest["base_path"], entry["file"]))
        rows.extend(pl.read_parquet(io.BytesIO(data)).select("k", "label", "labels").rows())
    assert sorted(rows) == [(1, "a", ["a"]), (3, "c", ["c"])]


def test_persistent_parquet_folder_removal_failure_keeps_the_manifest_exact(lake, monkeypatch, caplog):
    from supertable.data_writer import logger

    lake.enable()
    MirrorFormats.enable_with_lock(lake.table, FormatMirror.PARQUET)
    lake.write([1, 2, 3], keys=["k"])
    folder = os.path.join(ORG, lake.name, "parquet", TABLE, "files")
    remove = lake.storage.delete

    def blocked(path):
        if os.path.dirname(str(path)) == folder:
            raise OSError("legacy mirror removal blocked")
        return remove(path)

    def folder_rows():
        return sorted(k for name in lake.storage.list_files(folder, "*.parquet")
                      for k in lake.storage.read_parquet(os.path.join(folder, os.path.basename(name)))["k"].to_pylist())

    preliminary = lake.manifest()
    with monkeypatch.context() as inaccessible, caplog.at_level(logging.ERROR, logger=logger.name):
        inaccessible.setattr(lake.storage, "delete", blocked)
        lake.write([2], keys=["k"], delete_only=True)
    assert lake.writer.last_output_status["secondary"] == "failed"
    current = lake.manifest()
    assert current["generation"] != preliminary["generation"]
    assert lake.read() == [1, 3]
    assert 2 in folder_rows(), "the failed mirror still contains the old row"
    lake.writer._recover_snapshot_outputs(TABLE, {}, lambda text: text)
    assert 2 not in folder_rows(), "repair removes the stale mirror row without another append"
    assert lake.mirror_rows(current) == lake.read() == [1, 3]
    lake.write([4], keys=["k"])
    assert folder_rows() == lake.mirror_rows(lake.manifest()) == lake.read() == [1, 3, 4]


@pytest.mark.parametrize("scope", ["table", "lake"])
def test_n05_a_failed_drop_reports_how_to_resume(lake, monkeypatch, scope):
    lake.write([1])
    table = SimpleTable(lake.table, TABLE)
    drop = table.delete if scope == "table" else lake.table.delete
    native = table.simple_dir if scope == "table" else os.path.join(ORG, lake.name)
    real_delete = lake.storage.delete_tree

    def fail(path):
        if path == native:
            raise OSError("storage interrupted the drop")
        return real_delete(path)

    with monkeypatch.context() as interrupted:
        interrupted.setattr(lake.storage, "delete_tree", fail)
        with pytest.raises(OSError, match="storage interrupted"):
            drop(ROLE)
    method = "SimpleTable.resume_delete" if scope == "table" else "SuperTable.delete"
    with pytest.raises(DeletionInProgressError, match=method):
        lake.write([2])
    with pytest.raises(DeletionInProgressError, match=method):
        lake.prepare()
    drop(ROLE)
    assert not lake.catalog.r.exists(RK.meta_table_deletion_intent(ORG, lake.name, TABLE),
                                     RK.meta_namespace_deletion_intent(ORG, lake.name))
    if scope == "table":
        lake.write([3])
        assert lake.read() == [3]


@pytest.mark.parametrize("scope", ["table", "manifest", "lake"])
def test_a_paused_drop_keeps_exclusive_cleanup_until_storage_returns(lake, monkeypatch, scope):
    lake.enable()
    lake.write([1, 2])
    table = SimpleTable(lake.table, TABLE)
    paths = {
        "table": table.simple_dir,
        "manifest": os.path.join(ORG, lake.name, mirror_manifest.FOLDER, TABLE),
        "lake": os.path.join(ORG, lake.name),
    }
    drop = lake.table.delete if scope == "lake" else table.delete
    client = lake.catalog.r
    lock = RK.lock_leaf(ORG, lake.name, TABLE)
    workers = RK.meta_storage_workers(ORG, lake.name)
    delete_tree = lake.storage.delete_tree
    entered, finish = threading.Event(), threading.Event()

    def pause_in_storage(path):
        if path == paths[scope] and not entered.is_set():
            entered.set()
            assert finish.wait(30)
        return delete_tree(path)

    monkeypatch.setattr(lake.storage, "delete_tree", pause_in_storage)
    with ThreadPoolExecutor(max_workers=1) as pool:
        original = pool.submit(drop, ROLE)
        try:
            assert entered.wait(30)
            # The claim lasts while its worker lives, and no longer.
            assert 0 < client.pttl(workers) <= 30_000
            if scope != "lake":
                # The network/storage operation can outlast the Redis lease.
                assert client.pexpire(lock, 0)
            with pytest.raises(DeletionInProgressError):
                drop(ROLE)
            with pytest.raises(DeletionInProgressError):
                if scope == "lake":
                    table.delete(ROLE)
                else:
                    lake.table.delete(ROLE)
            with pytest.raises(DeletionInProgressError):
                lake.write([9])
        finally:
            finish.set()
        # The drop whose lock ran out while its claim stood is the only
        # worker the name has had since: it finishes, and leaves no table
        # half removed for a retry to find.
        original.result(timeout=30)

    assert not client.exists(workers, lock, RK.meta_table_deletion_intent(ORG, lake.name, TABLE))
    assert lake.leaf() is None
    lake.table = SuperTable(lake.name, ORG)
    lake.writer = lake.new_writer()
    lake.enable()
    assert lake.write([70, 71])[2:] == (2, 0)
    assert lake.read() == lake.mirror_rows(lake.manifest()) == [70, 71]


def test_a_drop_cannot_cross_a_delta_publication_in_storage(lake, monkeypatch):
    MirrorFormats.enable_with_lock(lake.table, "DELTA")
    base = os.path.join(ORG, lake.name, "delta", TABLE)
    first_commit = os.path.join(base, "_delta_log", "00000000000000000000.json")
    entered, finish = threading.Event(), threading.Event()
    put = mirror_common.put_whole

    def pause_at_delta_log(storage, path, data):
        if path == first_commit and not entered.is_set():
            entered.set()
            assert finish.wait(30)
        return put(storage, path, data)

    monkeypatch.setattr(mirror_common, "put_whole", pause_at_delta_log)
    with ThreadPoolExecutor(max_workers=1) as pool:
        old = pool.submit(lake.write, [11])
        try:
            assert entered.wait(30)
            assert lake.catalog.r.pexpire(RK.lock_leaf(ORG, lake.name, TABLE), 0)
            with pytest.raises(DeletionInProgressError):
                SimpleTable(lake.table, TABLE).delete(ROLE)
            with pytest.raises(DeletionInProgressError):
                lake.table.delete(ROLE)
        finally:
            finish.set()
        assert old.result(timeout=30)[2:] == (1, 0)

    lake.table.delete(ROLE)
    lake.table = SuperTable(lake.name, ORG)
    lake.writer = lake.new_writer()
    MirrorFormats.enable_with_lock(lake.table, "DELTA")
    lake.write([70, 71])
    lines = lake.storage.read_bytes(first_commit).splitlines()
    actions = [json.loads(line) for line in lines]
    assert [value for action in actions if "add" in action for value in lake.storage.read_parquet(
        os.path.join(base, action["add"]["path"]))["k"].to_pylist()] == lake.read() == [70, 71]


def test_delayed_bookkeeping_cannot_replace_the_new_tables_schema(lake, monkeypatch):
    writer = lake.writer
    stored = writer.catalog.store_schema_and_read_mirrors
    entered, finish = threading.Event(), threading.Event()

    def pause_at_schema(*args, **kwargs):
        entered.set()
        assert finish.wait(30)
        return stored(*args, **kwargs)

    monkeypatch.setattr(writer.catalog, "store_schema_and_read_mirrors", pause_at_schema)
    with ThreadPoolExecutor(max_workers=1) as pool:
        old = pool.submit(writer.write, ROLE, TABLE, pl.DataFrame({"k": [1], "prior": [6]}), [])
        try:
            assert entered.wait(30)
            lake.table.delete(ROLE)
            lake.table = SuperTable(lake.name, ORG)
            lake.writer = lake.new_writer()
            lake.write([70])
            key = RK.schema(ORG, lake.name, TABLE)
            schema = lake.catalog.r.get(key)
            assert set(json.loads(schema)) == {"k", "__rowid__", "__timestamp__"}
        finally:
            finish.set()
        assert old.result(timeout=30)[2] == 1, "its row was in, and went with the table it was in"
    assert writer.last_output_status["secondary"] == "failed"
    assert lake.catalog.r.get(key) == schema
    assert lake.read() == [70]


def test_a_row_id_allocation_cannot_publish_across_a_lake_drop(lake, monkeypatch):
    lake.write([0])
    writer = lake.writer
    reserve = writer.catalog.reserve_rowids
    allocated, finish = threading.Event(), threading.Event()

    def pause_after_allocation(*args, **kwargs):
        start = reserve(*args, **kwargs)
        allocated.set()
        assert finish.wait(30)
        return start

    monkeypatch.setattr(writer.catalog, "reserve_rowids", pause_after_allocation)
    with ThreadPoolExecutor(max_workers=1) as pool:
        stale = pool.submit(lake.write, [99])
        try:
            assert allocated.wait(30)
            lake.table.delete(ROLE)
            lake.table = SuperTable(lake.name, ORG)
            lake.writer = lake.new_writer()
            lake.write([70, 71])
        finally:
            finish.set()
        with pytest.raises(LockLostError):
            stale.result(timeout=30)
    assert lake.read() == [70, 71]


def test_a_concurrent_initializer_cannot_reset_the_replacement_root(lake, monkeypatch):
    lake.table.delete(ROLE)
    lake.writer = lake.new_writer()
    lake.write([70])
    root = RK.meta_root(ORG, lake.name)
    client = lake.catalog.r
    current = client.get(root)
    real_exists = type(client).exists

    def stale_root_check(connection, *keys):
        return 0 if connection is client and keys == (root,) else real_exists(connection, *keys)

    with monkeypatch.context() as race:
        race.setattr(type(client), "exists", stale_root_check)
        lake.catalog.ensure_root(ORG, lake.name)
    assert client.get(root) == current
    assert lake.catalog._table_reads_are_its_own()


@pytest.mark.parametrize("scope", ["table", "lake"])
def test_cleanup_resumes_after_the_deletion_fence_reply_is_lost(lake, monkeypatch, scope):
    lake.write([1])
    target = SimpleTable(lake.table, TABLE) if scope == "table" else lake.table
    method = "begin_table_deletion" if scope == "table" else "begin_namespace_deletion"
    begin = getattr(target.catalog, method)

    def lose_reply(*args, **kwargs):
        begin(*args, **kwargs)
        raise redis.TimeoutError("deletion fence reply lost")

    with monkeypatch.context() as fault:
        fault.setattr(target.catalog, method, lose_reply)
        with pytest.raises(redis.TimeoutError, match="deletion fence reply lost"):
            target.delete(ROLE)
    assert not lake.catalog.r.exists(RK.meta_storage_workers(ORG, lake.name))
    assert lake.leaf() is not None
    with pytest.raises(DeletionInProgressError):
        lake.write([2])
    target.delete(ROLE)
    assert lake.leaf() is None


def test_resume_delete_clears_an_intent_after_the_catalog_entry_is_gone(lake, monkeypatch):
    lake.write([1, 2])
    lake.writer.write(ROLE, TABLE, pl.DataFrame({"k": [2]}), ["k"], delete_only=True)
    intent = RK.meta_table_deletion_intent(ORG, lake.name, TABLE)

    def interrupted(*args, **kwargs):
        raise OSError("catalog cleanup interrupted")

    with monkeypatch.context() as fault:
        fault.setattr(RedisCatalog, "delete_simple_table", interrupted)
        with pytest.raises(OSError, match="catalog cleanup interrupted"):
            SimpleTable(lake.table, TABLE).delete(ROLE)
    assert lake.catalog.r.exists(intent)
    with pytest.raises(DeletionInProgressError, match="resume_delete"):
        lake.writer.write(ROLE, TABLE, pl.DataFrame({"k": [1]}), ["k"], delete_only=True)
    with pytest.raises(DeletionInProgressError, match="resume_delete"):
        lake.writer.compact(ROLE, TABLE, small_only=False)
    # Older writers can drop the catalog entry without clearing the fence.
    lake.catalog.r.delete(RK.meta_leaf(ORG, lake.name, TABLE))
    SimpleTable.resume_delete(lake.table, TABLE, ROLE)
    assert not lake.catalog.r.exists(intent)
    lake.write([2])
    SimpleTable.resume_delete(lake.table, TABLE, ROLE)
    assert lake.read() == [2]


@pytest.mark.parametrize("operation,window", [
    ("append", "acquire"), ("compact", "acquire"), ("drop", "acquire"),
    ("append", "release"), ("compact", "release"),
])
def test_interrupted_table_lock_handoff_leaves_no_renewed_lock(lake, monkeypatch, operation, window):
    lake.write([1])
    method = f"{window}_simple_lock"
    original = getattr(RedisCatalog, method)
    interrupted = False

    def interrupt(*args, **kwargs):
        nonlocal interrupted
        if not interrupted:
            interrupted = True
            if window == "acquire":
                assert original(*args, **kwargs)
            raise KeyboardInterrupt(window)
        return original(*args, **kwargs)

    with monkeypatch.context() as fault:
        fault.setattr(RedisCatalog, method, interrupt)
        with pytest.raises(KeyboardInterrupt, match=window):
            if operation == "append":
                lake.write([2])
            elif operation == "compact":
                lake.writer.compact(ROLE, TABLE, small_only=False)
            else:
                SimpleTable(lake.table, TABLE).delete(ROLE)
    key = RK.lock_leaf(ORG, lake.name, TABLE)
    assert lake.catalog.r.get(key) is None
    assert key not in lake.catalog._locker._held
    assert lake.write([3])[2:] == (1, 0)


def test_b50_a_write_checks_the_root_at_publication(lake, monkeypatch):
    source = Lake()
    lake.write([1])
    leaf = lake.leaf()
    commit = lake.catalog.commit_leaf_and_bump_root

    def make_replica_before_commit(*args, **kwargs):
        lake.catalog.update_root_flags(ORG, lake.name, {"clone_type": "replica", "cloned_from": source.name})
        return commit(*args, **kwargs)

    monkeypatch.setattr(lake.catalog, "commit_leaf_and_bump_root", make_replica_before_commit)
    with pytest.raises(PermissionError, match="live replica"):
        lake.write([2])
    assert lake.leaf() == leaf


def test_lake_drop_fences_in_flight_work_and_retires_receipts(lake):
    lake.enable()
    completed = lake.prepare()
    lake.write([1], operation_id=completed)
    pending = lake.prepare()
    leaf = lake.leaf()
    token = lake.catalog.acquire_simple_lock(ORG, lake.name, TABLE, timeout_s=2)
    assert token
    try:
        lake.catalog.set_namespace_deletion_intent(ORG, lake.name)
        with pytest.raises(FileNotFoundError):
            lake.manifest()
        with pytest.raises(DeletionInProgressError, match="SuperTable.delete"):
            lake.prepare()
        with pytest.raises(DeletionInProgressError, match="SuperTable.delete"):
            lake.catalog.commit_leaf_and_bump_root(
                ORG, lake.name, TABLE, leaf["payload"], "fenced.json", lock_token=token,
                expected_version=leaf["version"],
            )
        assert lake.leaf() == leaf
    finally:
        lake.catalog.release_simple_lock(ORG, lake.name, TABLE, token)
    lake.table.delete(ROLE)
    assert lake.catalog.get_operation_receipt(ORG, lake.name, TABLE, ROLE, completed)["state"] == "unknown"
    assert lake.catalog.get_operation_receipt(ORG, lake.name, TABLE, ROLE, pending)["state"] == "unknown"

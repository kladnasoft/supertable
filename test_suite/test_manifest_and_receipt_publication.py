"""Verify manifest and receipt publication through the LOCAL public APIs."""

import dataclasses
import io
import os
from pathlib import Path
import subprocess
import sys
import uuid

import polars as pl
import pyarrow as pa
import pytest
import redis

from supertable import DataReader, DataWriter, OperationReceiptError, RoleManager, SimpleTable, SuperTable
from supertable import redis_keys as RK
from supertable.data_reader import Status, engine
from supertable.mirroring import mirror_manifest
from supertable.mirroring.mirror_formats import FormatMirror, MirrorFormats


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
        result = upsert()
    assert result[2:] == (1, 1)
    assert lake.root_version() == before + 2
    assert lake.receipt(operation_id)["root_version"] == before + 1
    assert upsert() == result
    assert lake.manifest()["generation"] == original["generation"]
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
    lake.write([2])
    with pytest.raises(OperationReceiptError, match="retired"):
        lake.write([3], operation_id=pending)
    assert lake.write([1], operation_id=completed) == result
    assert lake.mirror_rows(lake.manifest()) == lake.read() == [2]


def test_lake_drop_fences_in_flight_work_and_retires_receipts(lake):
    from supertable import LockLostError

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
        with pytest.raises(OperationReceiptError):
            lake.prepare()
        with pytest.raises(LockLostError):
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

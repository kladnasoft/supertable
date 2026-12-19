"""Public write and read errors retain their causes without disclosing storage details."""
from uuid import uuid4

import polars as pl
import pyarrow as pa
import pytest
import redis

from supertable.data_reader import DataReader, Status, engine, query_sql
from supertable.data_writer import DataWriter
from supertable.engine.data_estimator import DataEstimator
from supertable.errors import CommitOutcome, CommitOutcomeUnknownError, commit_outcome
from supertable.rbac.role_manager import RoleManager
from supertable.simple_table import SimpleTable
from supertable.super_table import SuperTable


ORG, ADMIN = "kladna-soft", "superadmin"


@pytest.fixture
def lake():
    name = "errors_" + uuid4().hex[:12]
    table = SuperTable(name, ORG)
    return name, table, DataWriter(name, ORG)


def read(name, role, route):
    sql = "SELECT k FROM facts ORDER BY k"
    if route == "stream":
        with DataReader(name, ORG, sql).stream(role, engine=engine.DUCKDB) as handle:
            return [row["k"] for batch in handle.batches() for row in batch.to_pylist()]
    if route == "query_sql":
        return [row[0] for row in query_sql(ORG, name, sql, 1000, engine.DUCKDB, role)[1]]
    frame, status, message = DataReader(name, ORG, sql).execute(role, engine=engine.DUCKDB, fullscan=route == "fullscan")
    if status is not Status.OK:
        assert frame.is_empty()
        raise RuntimeError(message)
    return frame["k"].to_list()


def check_message(error, lake_name):
    for text in ("SUPERTABLE_HOME", "/", "IO Error", ".parquet", "redis.internal", lake_name):
        assert text not in str(error)


@pytest.mark.parametrize("route", ["execute", "fullscan", "stream", "query_sql"])
def test_a_drop_after_file_selection_reports_unavailable_files(lake, monkeypatch, route):
    name, table, writer = lake
    writer.write(ADMIN, "facts", pl.DataFrame({"k": [1, 2]}), [])
    estimate = DataEstimator.estimate
    dropped = []

    def interrupted(*args, **kwargs):
        result = estimate(*args, **kwargs)
        SimpleTable(table, "facts").delete(ADMIN)
        dropped.append(True)
        return result

    with monkeypatch.context() as faults:
        faults.setattr(DataEstimator, "estimate", interrupted)
        with pytest.raises(Exception, match="data files for table alias 'facts'") as failure:
            read(name, ADMIN, route)
    assert dropped == [True]
    check_message(failure.value, name)
    writer.write(ADMIN, "facts", pl.DataFrame({"k": [3]}), [])
    assert read(name, ADMIN, route) == [3]


@pytest.mark.parametrize("failed", ["HGETALL", "HGET", "SMEMBERS"])
def test_a_role_lookup_outage_is_distinct_from_a_missing_role(lake, monkeypatch, failed):
    name, _table, writer = lake
    writer.write(ADMIN, "facts", pl.DataFrame({"k": [1, 2]}), [])
    RoleManager(name, ORG, actor_role_name=ADMIN).create_role({
        "role_name": "limited", "role": "reader", "tables": {"facts": {"columns": ["k"]}}})
    original = redis.Redis.execute_command
    hit = []

    def interrupted(client, *args, **kwargs):
        command = str(args[0]).upper()
        if command in ("EVAL_RO", failed):
            hit.append(command)
            raise redis.ConnectionError("redis.internal /private/role")
        return original(client, *args, **kwargs)

    with monkeypatch.context() as faults:
        faults.setattr(redis.Redis, "execute_command", interrupted)
        with pytest.raises(redis.RedisError, match="role from Redis") as failure:
            read(name, "limited", "execute")
    assert failed in hit
    check_message(failure.value, name)
    with pytest.raises(PermissionError, match="missing"):
        read(name, "missing", "execute")
    assert read(name, "limited", "execute") == [1, 2]


@pytest.mark.parametrize("cause", [ConnectionError, OSError, RuntimeError])
def test_a_lost_reply_with_no_history_is_explicitly_unknown(lake, monkeypatch, cause):
    name, table, writer = lake
    writer.write(ADMIN, "facts", pl.DataFrame({"k": [1]}), [])
    catalog = writer.catalog
    commit = catalog.commit_leaf_and_bump_root
    removed = []

    def interrupted(*args, **kwargs):
        if not removed:
            reply = commit(*args, **kwargs)
            catalog.give_up_simple_lock(ORG, name, "facts", kwargs["lock_token"])
            SimpleTable(table, "facts").delete(ADMIN)
            removed.append(reply[0])
        raise cause("lost reply")

    with monkeypatch.context() as faults:
        faults.setattr(DataWriter, "_COMMIT_PAUSES_S", (0, 0, 0))
        faults.setattr(catalog, "commit_leaf_and_bump_root", interrupted)
        with pytest.raises(CommitOutcomeUnknownError, match="Check the operation receipt") as failure:
            writer.write(ADMIN, "facts", pl.DataFrame({"k": [2]}), [])
    assert removed == [2]
    assert commit_outcome(failure.value) is CommitOutcome.UNKNOWN
    assert catalog.get_own_leaf(ORG, name, "facts") is None


@pytest.mark.parametrize("path", ["/private/snapshot", "s3://bucket/private", "C:\\private\\snapshot"])
def test_an_unknown_outcome_keeps_the_path_out_of_its_message(path):
    error = CommitOutcomeUnknownError(ORG, "lake", "facts", path)
    assert path not in str(error) and error.snapshot_path == path
    assert "before writing these rows again" in str(error)


@pytest.mark.parametrize("wide", [False, True])
def test_a_list_view_of_nullable_maps_is_refused_before_anything_is_published(lake, wide):
    name, _table, writer = lake
    cls, dtype = (pa.LargeListViewArray, pa.int64()) if wide else (pa.ListViewArray, pa.int32())
    maps = pa.array([[("a", 1)], None], pa.map_(pa.string(), pa.int64()))
    column = cls.from_arrays(pa.array([0, 1], dtype), pa.array([1, 1], dtype), maps)
    with pytest.raises(ValueError, match="column 'v'.*list view.*ordinary list") as failure:
        writer.write(ADMIN, "facts", pa.table({"k": [1, 2], "v": column}), [])
    assert commit_outcome(failure.value) is None
    assert writer.catalog.get_own_leaf(ORG, name, "facts") is None
    regular = pa.array([[[("a", 1)]], [None]], type=pa.list_(maps.type))
    writer.write(ADMIN, "facts", pa.table({"k": [1, 2], "v": regular}), [])
    frame, status, message = DataReader(name, ORG, "SELECT v FROM facts ORDER BY k").execute(ADMIN, engine=engine.DUCKDB)
    assert status is Status.OK, message
    assert frame["v"].to_list() == [[[{"key": "a", "value": 1}]], [None]]


@pytest.mark.parametrize("binary", [False, True])
@pytest.mark.parametrize("dictionary", [False, True])
@pytest.mark.parametrize("outer", ["plain", "extension", "struct"])
def test_fixed_size_list_slices_keep_parent_and_child_validity(lake, binary, dictionary, outer):
    name, _table, writer = lake
    values = ["a", "z" * 57, None, "範" * 18, "🙂" * 9, "q" * 27, "è" * 12, None]
    if binary:
        values = [value.encode() if value is not None else None for value in values]
    raw = pa.array(values, type=pa.binary_view() if binary else pa.string_view())
    inner = pa.ExtensionArray.from_storage(pa.opaque(raw.type, "text", "example"), raw)
    if dictionary:
        indices = [1, 4, None, 2, 5, 3, 7, 6]
        inner = pa.DictionaryArray.from_arrays(pa.array(indices, type=pa.uint16()), inner)
        values = [values[i] if i is not None else None for i in indices]
    fixed = pa.FixedSizeListArray.from_arrays(inner, 2, mask=pa.array([True, False, True, False]))
    expected = [None, values[2:4], None, values[6:8]]
    if outer == "extension":
        fixed = pa.ExtensionArray.from_storage(pa.opaque(fixed.type, "pairs", "example"), fixed)
    if outer == "struct":
        fixed = pa.StructArray.from_arrays([fixed.slice(1)], names=["value"])
        expected = [{"value": value} for value in expected[1:]]
    chunks = pa.chunked_array([fixed.slice(1, 1), fixed.slice(2)])
    writer.write(ADMIN, "facts", pa.table({"k": range(len(chunks)), "v": chunks}), [])
    frame, status, message = DataReader(name, ORG, "SELECT v FROM facts ORDER BY k").execute(ADMIN, engine=engine.DUCKDB)
    assert status is Status.OK, message
    assert frame["v"].to_list() == expected[1:]


@pytest.mark.parametrize("failed", ["HGETALL", "HGET", "SMEMBERS", "EXISTS"])
@pytest.mark.parametrize("cause", [redis.TimeoutError, redis.exceptions.NoPermissionError])
def test_role_failure_before_writing_does_not_expose_the_redis_endpoint(lake, monkeypatch, failed, cause):
    name, _table, writer = lake
    writer.write(ADMIN, "facts", pl.DataFrame({"k": [1]}), [])
    original = redis.Redis.execute_command
    hit = []

    def interrupted(client, *args, **kwargs):
        command = str(args[0]).upper()
        if command == "EVAL_RO" or (command == failed and "rbac" in str(args[1]).lower()):
            hit.append(command)
            raise cause("redis.internal /private/role")
        return original(client, *args, **kwargs)

    denied = cause is redis.exceptions.NoPermissionError
    with monkeypatch.context() as faults:
        faults.setattr(redis.Redis, "execute_command", interrupted)
        with pytest.raises(PermissionError if denied else redis.TimeoutError,
                           match="Redis denied access" if denied else "role from Redis") as failure:
            writer.write(ADMIN, "facts", pl.DataFrame({"k": [2]}), [])
    assert failed in hit
    check_message(failure.value, name)
    assert read(name, ADMIN, "execute") == [1]


@pytest.mark.parametrize("route", ["execute", "stream", "query_sql"])
def test_a_damaged_role_record_is_distinct_from_a_missing_role(lake, route):
    from supertable import redis_keys as RK

    name, _table, writer = lake
    writer.write(ADMIN, "facts", pl.DataFrame({"k": [1]}), [])
    RoleManager(name, ORG, actor_role_name=ADMIN).create_role({
        "role_name": "limited", "role": "reader", "tables": {"facts": {"columns": ["k"]}}})
    catalog = writer.catalog
    key = RK.rbac_role_doc(ORG, name, catalog.rbac_get_role_id_by_name(ORG, name, "limited"))
    role = catalog.r.hgetall(key)
    assert role
    catalog.r.set(key, "damaged")
    with pytest.raises(ValueError, match="role record in Redis has an invalid type") as failure:
        read(name, "limited", route)
    check_message(failure.value, name)
    catalog.r.delete(key)
    with pytest.raises(PermissionError, match="nonexistent role"):
        read(name, "limited", route)
    catalog.r.hset(key, mapping=role)
    assert read(name, "limited", route) == [1]


@pytest.mark.parametrize("value", ["/private/example.parquet", "s3://bucket/private", r"C:\private\file"])
def test_a_conversion_error_cannot_repeat_an_absolute_path_from_a_value(lake, value):
    name, _table, writer = lake
    writer.write(ADMIN, "facts", pl.DataFrame({"k": [value]}), [])
    frame, status, message = DataReader(name, ORG, "SELECT CAST(k AS INT) FROM facts").execute(
        ADMIN, engine=engine.DUCKDB)
    assert status is Status.ERROR and frame.is_empty()
    assert "Conversion Error" in message and "column type" in message
    assert value not in message and "bucket" not in message and "\\" not in message
    check_message(message, name)
    assert read(name, ADMIN, "execute") == [value]


@pytest.mark.parametrize("route", ["schema", "batches"])
@pytest.mark.parametrize("reason", [
    "[Errno 2] No such file or directory: '/private/data.parquet'",
    "[Errno 2] Failed to open local file '/tmp/example.parquet'. Detail: [errno 2] No such file or directory",
])
def test_a_file_error_raised_as_text_while_streaming_is_sanitized(lake, route, reason):
    name, _table, writer = lake
    writer.write(ADMIN, "facts", pl.DataFrame({"k": [1]}), [])
    query = "SELECT CAST(k AS DECIMAL(20,0)) AS wide FROM facts"
    with DataReader(name, ORG, query).stream(ADMIN, engine=engine.DUCKDB) as handle:
        reader = handle.reader

        class FailedRead:
            schema = reader.schema

            def __iter__(self):
                raise OSError(reason)

            def close(self):
                reader.close()

        handle.reader = FailedRead()
        with pytest.raises(OSError, match="data files") as failure:
            if route == "schema":
                _ = handle.schema
            else:
                list(handle.batches())
        check_message(failure.value, name)
    assert read(name, ADMIN, "execute") == [1]

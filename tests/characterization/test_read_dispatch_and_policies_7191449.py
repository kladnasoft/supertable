"""LOCAL contracts for named reads, stream dispatch and effective policies."""

from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
from io import BytesIO
from threading import Event
from uuid import uuid4

import polars as pl
import pyarrow.parquet as pq
import pytest

from supertable.data_classes import RbacViewDef
from supertable.data_reader import DataReader, Status, engine
from supertable.data_writer import DataWriter
from supertable.engine.executor import Executor
from supertable.meta_reader import MetaReader
from supertable.rbac.role_manager import RoleManager
from supertable.redis_catalog import RedisCatalog
from supertable.super_table import SuperTable

ORG = "kladna-soft"
ADMIN = "superadmin"
NORTH = {"region": {"operation": "=", "type": "value", "value": "north"}}


@pytest.fixture
def lake():
    name = f"policies_{uuid4().hex[:8]}"
    SuperTable(name, ORG)
    write(name, "numbers", pl.DataFrame({
        "id": [1, 2, 3], "region": ["north", "south", "north"], "amount": [10, 20, 30],
    }))
    return name


def write(lake, table, frame):
    return DataWriter(lake, ORG).write(ADMIN, table, frame, [])


def read(lake, sql, role=ADMIN):
    frame, status, message = DataReader(lake, ORG, sql).execute(role, engine=engine.DUCKDB)
    assert status is Status.OK, message
    return frame


def roles(lake):
    return RoleManager(lake, ORG, actor_role_name=ADMIN)


def test_padded_role_identifiers_keep_their_spelling_across_role_edits(lake):
    write(lake, "labels", pl.DataFrame({
        "id": [1, 2], " id ": [10, 20],
        "region": ["north", "south"], " region": ["south", "north"],
    }))
    table_policy = {
        "columns": [" id "],
        "filters": [{" region": {"operation": "=", "type": "value", "value": "north"}}],
    }
    manager = roles(lake)
    old = uuid4().hex
    RedisCatalog().rbac_create_role(ORG, lake, old, {
        "role": "reader", "role_name": "legacy", "tables": {"labels": table_policy},
    })
    exact = manager.create_role({"role": "reader", "role_name": "exact", "tables": {"labels": {}}})
    # Older role managers replace the tables field and leave the other fields intact.
    RedisCatalog().rbac_update_role(ORG, lake, exact, {"tables": {"labels": table_policy}})
    manager.update_role(old, {"role_name": "renamed"})
    for role in ("renamed", "exact"):
        result = read(lake, "SELECT * FROM labels", role)
        assert result.columns == [" id "]
        assert result.rows() == [(20,)]
        with pytest.raises(PermissionError, match="columns"):
            read(lake, "SELECT id FROM labels", role)


def test_plain_limits_and_exists_bound_the_row_policy_copy(lake, monkeypatch):
    from supertable.engine import duckdb as engine_duckdb

    roles(lake).create_role({
        "role": "reader", "role_name": "north", "tables": {"numbers": {"filters": [NORTH]}},
    })
    materialize = engine_duckdb._materialize_row_policy
    policies = []

    def observe(cursor, database, connection, table, source, alias, base_view):
        policies.append(source)
        return materialize(cursor, database, connection, table, source, alias, base_view)

    monkeypatch.setattr(engine_duckdb, "_materialize_row_policy", observe)
    assert read(lake, "SELECT id FROM numbers LIMIT 1 OFFSET 1", "north").rows() == [(3,)]
    assert policies[-1].endswith("LIMIT 2")
    assert read(lake, "SELECT EXISTS (SELECT 1 FROM numbers)", "north").rows() == [(True,)]
    assert policies[-1].endswith("LIMIT 1")
    assert read(lake, "SELECT count(*) FROM numbers LIMIT 1", "north").rows() == [(2,)]
    assert "1 AS row_present" in policies[-1]
    assert read(lake, "SELECT id FROM numbers WHERE id > 1 LIMIT 1", "north").rows() == [(3,)]
    assert "LIMIT" not in policies[-1]


def test_an_old_role_edit_with_padding_can_be_corrected_explicitly(lake):
    from supertable.rbac.row_column_security import RowColumnSecurity

    manager = roles(lake)
    policy = {"numbers": {"columns": ["id"]}}
    role_id = manager.create_role({"role": "reader", "role_name": "named", "tables": policy})
    legacy = RowColumnSecurity("reader", {"numbers": {"columns": ["id "], "filters": [
        {" region": {"operation": "=", "type": "value", "value": "north"}},
    ]}})
    legacy.prepare()
    RedisCatalog().rbac_update_role(ORG, lake, role_id, {**legacy.to_json(), "content_hash": legacy.content_hash})
    assert read(lake, "SELECT id FROM numbers ORDER BY id", "named").rows() == [(1,), (3,)]
    manager.update_role(role_id, {"tables": legacy.tables})
    with pytest.raises(PermissionError, match="update the policy with the intended column spellings"):
        read(lake, "SELECT id FROM numbers", "named")
    manager.update_role(role_id, {"tables": policy})
    assert read(lake, "SELECT id FROM numbers ORDER BY id", "named").rows() == [(1,), (2,), (3,)]


def test_legacy_padding_and_the_data_read_use_the_same_snapshot(lake, monkeypatch):
    from supertable.engine.data_estimator import DataEstimator

    RedisCatalog().rbac_create_role(ORG, lake, uuid4().hex, {
        "role": "reader", "role_name": "legacy", "tables": {"numbers": {"columns": ["id "]}},
    })
    estimate = DataEstimator.estimate

    def publish_twin(self):
        write(lake, "numbers", pl.DataFrame({"id": [4], "id ": [400]}))
        return estimate(self)

    with monkeypatch.context() as concurrent:
        concurrent.setattr(DataEstimator, "estimate", publish_twin)
        assert read(lake, "SELECT id FROM numbers ORDER BY id", "legacy").rows() == [(1,), (2,), (3,)]
    with pytest.raises(PermissionError, match="columns"):
        read(lake, "SELECT id FROM numbers", "legacy")
    assert read(lake, 'SELECT "id " FROM numbers WHERE "id " IS NOT NULL', "legacy").rows() == [(400,)]


def test_a_damaged_column_chunk_under_a_role_is_reported_as_a_file_error(lake):
    size = 5_000
    writer = DataWriter(lake, ORG)
    writer.write(ADMIN, "text_data", pl.DataFrame({
        "id": range(size),
        "txt": [sha256(str(key).encode()).hexdigest() for key in range(size)],
        "region": ["north", "south"] * (size // 2),
    }), [])
    roles(lake).create_role({"role": "reader", "role_name": "north", "tables": {
        "text_data": {"filters": [NORTH]},
    }})
    sql = "SELECT max(length(txt)) FROM text_data"
    assert read(lake, sql, "north").rows() == [(64,)]
    leaf = writer.catalog.get_leaf(ORG, lake, "text_data")["payload"]
    resource, = leaf["resources"]
    path = resource["file"]
    storage = writer.super_table.storage
    data = bytearray(storage.read_bytes(path))
    group = pq.read_metadata(BytesIO(data)).row_group(0)
    column = next(group.column(index) for index in range(group.num_columns)
                  if group.column(index).path_in_schema == "txt")
    start = column.dictionary_page_offset or column.data_page_offset
    first = start + column.total_compressed_size // 4
    last = start + column.total_compressed_size * 3 // 4
    data[first:last] = bytes(last - first)
    assert pq.read_metadata(BytesIO(data)).num_rows == size
    storage.write_bytes(path, bytes(data))

    _, status, message = DataReader(lake, ORG, sql).execute("north", engine=engine.DUCKDB)
    assert status is Status.ERROR
    assert message == "Could not read the data files for table alias 'text_data'."
    assert all(word not in message for word in ("SUPERTABLE_HOME", "IO Error", "/", ".parquet", lake))


@pytest.mark.parametrize("command", ["EXPLAIN", "EXPLAIN ANALYZE"])
def test_stream_returns_an_explanation(lake, command):
    sql = f"{command} SELECT id FROM numbers ORDER BY id"
    expected = read(lake, sql)
    with DataReader(lake, ORG, sql).stream(ADMIN, engine=engine.DUCKDB) as handle:
        assert handle.schema.names == expected.columns == ["explain_key", "explain_value"]
        rows = [row for batch in handle.batches() for row in batch.to_pylist()]
        assert rows and [row["explain_key"] for row in rows] == expected["explain_key"].to_list()


def test_streamed_statistics_are_used_like_any_other_stream(lake):
    """Their handle could not be used in a ``with`` statement or cancelled, as
    the handle of a SELECT can and a stored job does."""
    def statistics():
        return DataReader(lake, ORG, "SHOW STATS numbers")

    frame, status, message = statistics().execute(ADMIN)
    assert status is Status.OK, message
    with statistics().stream(ADMIN) as handle:
        rows = [row for batch in handle.batches() for row in batch.to_pylist()]
    assert rows == frame.to_dicts() and rows

    with pytest.raises(ZeroDivisionError):
        with statistics().stream(ADMIN):
            1 / 0
    handle = statistics().stream(ADMIN)
    handle.cancel()
    handle.cancel("deadline exceeded")
    handle.close()


def test_a_stream_and_buffered_read_on_one_reader_have_separate_results(lake, monkeypatch):
    ready = Event()
    meanwhile = Event()
    stream = Executor.stream

    def held(self, *args, **kwargs):
        if not ready.is_set():
            ready.set()
            assert meanwhile.wait(10)
        return stream(self, *args, **kwargs)

    monkeypatch.setattr(Executor, "stream", held)
    reader = DataReader(lake, ORG, "SELECT id FROM numbers ORDER BY id")

    def consume_stream():
        with reader.stream(ADMIN, engine=engine.DUCKDB) as handle:
            return [row["id"] for batch in handle.batches() for row in batch.to_pylist()]

    with ThreadPoolExecutor(max_workers=1) as pool:
        first = pool.submit(consume_stream)
        try:
            assert ready.wait(10)
            buffered, status, message = reader.execute(ADMIN, engine=engine.DUCKDB)
            assert status is Status.OK, message
            assert buffered["id"].to_list() == [1, 2, 3]
        finally:
            meanwhile.set()
        assert first.result(timeout=10) == [1, 2, 3]


def test_the_lake_named_table_reads_its_own_snapshot(lake):
    source = f"source_{uuid4().hex[:8]}"
    SuperTable(source, ORG)
    write(source, "source_data", pl.DataFrame({"id": [4, 5]}))
    catalog = RedisCatalog()
    leaf = catalog.get_leaf(ORG, source, "source_data")
    catalog.set_leaf_payload_cas(ORG, lake, lake, leaf["payload"], leaf["path"])

    assert read(lake, f"SELECT id FROM {lake} ORDER BY id")["id"].to_list() == [4, 5]
    roles(lake).create_role({
        "role": "reader", "role_name": "limited",
        "tables": {"*": {}, lake: {"access": "deny"}},
    })
    with pytest.raises(PermissionError):
        MetaReader(lake, ORG).collect_simple_table_schema(set(), lake, "limited")


def test_a_local_write_after_chdir_remains_readable(lake, tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    DataWriter(lake, ORG).write(
        ADMIN, "numbers", pl.DataFrame({"id": [1, 4], "region": ["north", "north"], "amount": [11, 40]}),
        ["id"],
    )
    assert read(lake, "SELECT id, amount FROM numbers ORDER BY id").rows() == [
        (1, 11), (2, 20), (3, 30), (4, 40),
    ]
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize("flag", [{}, {"read_only": False}])
def test_a_replica_refuses_table_mutations_without_the_read_only_flag(lake, flag):
    replica = f"replica_{uuid4().hex[:8]}"
    SuperTable(replica, ORG)
    catalog = RedisCatalog()
    catalog.update_root_flags(ORG, replica, {"clone_type": "replica", "cloned_from": lake, **flag})
    assert read(replica, "SELECT id FROM numbers ORDER BY id")["id"].to_list() == [1, 2, 3]
    with pytest.raises(PermissionError, match="live replica"):
        write(replica, "new_table", pl.DataFrame({"id": [4]}))
    assert catalog.get_own_leaf(ORG, replica, "new_table") is None


def test_denial_applies_to_queries_writes_and_cached_aggregate_metadata(lake):
    manager = roles(lake)
    write(lake, "summary", pl.DataFrame({"day": [1]}))
    role_id = manager.create_role({"role": "writer", "role_name": "limited", "tables": {"*": {}}})
    meta = MetaReader(lake, ORG)
    assert {t["name"] for t in meta.get_super_meta("limited")["super"]["tables"]} == {"numbers", "summary"}
    manager.update_role(role_id, {"tables": {"*": {}, "numbers": {"access": "deny"}}})
    assert meta.get_tables("limited") == ["summary"]
    assert [t["name"] for t in meta.get_super_meta("limited")["super"]["tables"]] == ["summary"]
    assert "id" not in meta.get_table_schema(lake, "limited")[0]
    with pytest.raises(PermissionError):
        read(lake, "SELECT id FROM numbers", "limited")
    with pytest.raises(PermissionError):
        DataWriter(lake, ORG).write("limited", "numbers", pl.DataFrame({"id": [4]}), [])


def test_column_exclusion_and_row_policy_compose_for_buffered_and_streamed_reads(lake):
    roles(lake).create_role({
        "role": "reader", "role_name": "limited",
        "tables": {"*": {"exclude_columns": ["AMOUNT"], "filters": [NORTH]}},
    })
    sql = "SELECT * FROM numbers ORDER BY id"
    assert read(lake, sql, "limited").to_dicts() == [
        {"id": 1, "region": "north"}, {"id": 3, "region": "north"},
    ]
    with DataReader(lake, ORG, sql).stream("limited") as handle:
        assert handle.schema.names == ["id", "region"]
        assert [row["id"] for batch in handle.batches() for row in batch.to_pylist()] == [1, 3]
    joined = read(lake, "SELECT a.id FROM numbers a JOIN numbers b ON a.id = b.id ORDER BY a.id", "limited")
    assert joined.rows() == [(1,), (3,)]
    with pytest.raises(PermissionError):
        read(lake, "SELECT amount FROM numbers", "limited")


@pytest.mark.parametrize("bad_element", [None, {"OR": []}, {}, [], {"region": {"range": []}}])
def test_an_unusable_nested_filter_is_refused_when_saving_a_role(lake, bad_element):
    with pytest.raises(ValueError, match="Invalid filters"):
        roles(lake).create_role({
            "role": "reader", "role_name": "limited",
            "tables": {"numbers": {"filters": [NORTH, {"AND": [NORTH, bad_element]}]}},
        })


@pytest.mark.parametrize("path_only", [False, True])
def test_show_stats_follows_the_snapshots_share_policy(lake, path_only):
    catalog = RedisCatalog()
    leaf = catalog.get_leaf(ORG, lake, "numbers")
    snapshot = {**leaf["payload"], "_allowed_columns": ["id"], "_row_filter": "region = 'north'"}
    if path_only:
        path = f"{leaf['path']}.shared"
        SuperTable(lake, ORG).storage.write_json(path, snapshot)
        catalog.set_leaf_path_cas(ORG, lake, "numbers", path)
    else:
        catalog.set_leaf_payload_cas(ORG, lake, "numbers", snapshot, leaf["path"])

    frame = read(lake, "SHOW STATS numbers")
    assert set(frame["column_name"]) == {"id"}
    assert frame["min_bigint"].null_count() == frame.height
    assert frame["max_bigint"].null_count() == frame.height


def test_stats_mask_distinguishes_exact_and_ambiguous_leaf_names():
    stats = pl.DataFrame({
        "column_name": ["detail.amount", "detail.amount", "detail.amount", "É", "é"],
        "exact_type": ['INT64 in ["detail","amount"]', "INT64", None, "INT64", "INT64"],
        "value": [1, 2, 3, 4, 5],
    })
    masked = DataReader._mask_stats_columns(stats, RbacViewDef(["detail.amount", "é"]))
    assert masked["value"].to_list() == [2, 5]
    masked = DataReader._mask_stats_columns(stats, RbacViewDef(excluded_columns=["detail", "É"]))
    assert masked["value"].to_list() == [2, 5]


@pytest.mark.parametrize("command", ["EXPLAIN", "EXPLAIN ANALYZE"])
def test_a_scoped_read_refuses_engine_plan_commands(lake, command):
    roles(lake).create_role({
        "role": "reader", "role_name": "limited",
        "tables": {"numbers": {"columns": ["id"], "filters": [NORTH]}},
    })
    reader = DataReader(lake, ORG, f"{command} SELECT id FROM numbers")
    frame, status, message = reader.execute("limited")
    assert status is Status.ERROR and frame.is_empty()
    assert "EXPLAIN is unavailable" in message
    with pytest.raises(RuntimeError, match="EXPLAIN is unavailable"):
        reader.stream("limited")

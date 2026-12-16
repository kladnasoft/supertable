"""
A role with a row filter reads ``SELECT *`` of a legacy table as anyone else
does, less the rows its filter hides, through the public reader.

Until a5c33c3 a frame could hold a user column under two spellings of one
name (``__ROWID__`` and ``__RowId__``; ``Amt`` and ``amt``).  Where a row
holds a value in both, a read that names the column is refused, and
``SELECT *`` shows each spelling under a name of its own, so that the values
can be recovered (docs/17).  A role with a row filter was refused its
``SELECT *`` and its ``count(*)`` too, since its filter might name such a
column:

    Legacy file '...' has multiple physical columns for '__rowid__'

The reader now asks the filter, and the role's column lists, which names they
hold (``engine_common.row_filter_names``).  A policy that names such a column
is still refused: nothing it hides is shown.  So is one that names a system
column in any spelling (``__RowId__``) or under a suffix (``__ROWID___1``):
the names a read shows such a column under are decided by the files, and the
policy's names are not compared with them, so it is refused as on a5c33c3.
"""
from __future__ import annotations

import json
import uuid

import polars as pl
import pyarrow as pa
import pytest

from supertable import redis_keys as RK
from supertable import system_query
from supertable.data_reader import DataReader, engine, query_sql
from supertable.data_writer import DataWriter
from supertable.rbac.role_manager import RoleManager
from supertable.redis_catalog import RedisCatalog
from supertable.super_table import SuperTable
from tests.characterization.raw_files_oracle import ORG

ADMIN = "superadmin"
K_ABOVE_1 = [{"k": {"operation": ">", "type": "value", "value": "1"}}]


def policy(columns=("*",), filters=K_ABOVE_1, **more):
    return {"columns": list(columns), "filters": filters, **more}


def on(column):
    return [{column: {"operation": ">", "type": "value", "value": "0"}}]


ROLES = {
    "filtered": policy(),
    "two_columns": policy(("k", "v")),
    "without_v": policy(exclude_columns=["v"]),
    "by_a_suffixed_name": policy(filters=on("__ROWID___1")),
    "shown_a_suffixed_name": policy(("k", "__RowId___2")),
    "hidden_a_suffixed_name": policy(exclude_columns=["__ROWID___1"]),
    "hidden_by_its_spelling": policy(exclude_columns=["__RowId__"]),
    "hidden_by_another_spelling": policy(exclude_columns=["__ROWID__"]),
    "hidden_a_system_spelling": policy(exclude_columns=["__TimeStamp__"]),
    "shown_by_its_spelling": policy(("k", "__RowId__")),
    "by_amt": policy(filters=on("Amt")),
    "shown_amt": policy(("k", "Amt")),
    "hidden_amt": policy(exclude_columns=["amt"]),
    "split_no_filter": {"columns": ["*"], "exclude_columns": ["__RowId__"]},
}


@pytest.fixture
def lake(hermetic_fakeredis, monkeypatch):
    system_query._admit_row_predicate.cache_clear()
    sup = f"legacy_role_{uuid.uuid4().hex[:10]}"
    SuperTable(sup, ORG)
    writer = DataWriter(super_name=sup, organization=ORG)
    with monkeypatch.context() as before:
        before.setattr(DataWriter, "_refuse_columns_a_read_takes_for_one", staticmethod(lambda columns: None))
        for frame in ({"k": [1, 2], "__ROWID__": [101, None], "__RowId__": [201, 202], "v": ["a", "b"]},
                      {"k": [3, 4], "__ROWID__": [None, 104], "__RowId__": [203, None], "v": ["c", "d"]}):
            writer.write(ADMIN, "reserved", pl.DataFrame(frame), [])
        for frame in ({"k": [1, 2], "Amt": [11, None], "amt": [21, 22], "v": ["a", "b"]},
                      {"k": [3, 4], "Amt": [None, 14], "amt": [23, None], "v": ["c", "d"]}):
            writer.write(ADMIN, "ordinary", pl.DataFrame(frame), [])
    manager = RoleManager(super_name=sup, organization=ORG, actor_role_name=ADMIN)
    for name, entry in ROLES.items():
        manager.create_role({"role_name": name, "role": "reader",
                             "tables": {"reserved": entry, "ordinary": entry}})
    yield sup
    system_query._admit_row_predicate.cache_clear()


def read(sup, sql, role=ADMIN, **options) -> pl.DataFrame:
    frame, status, message = DataReader(super_name=sup, organization=ORG, query=sql).execute(
        role_name=role, engine=engine.DUCKDB, **options)
    assert str(status).endswith("OK"), message
    return frame


def streamed(sup, sql, role) -> pl.DataFrame:
    handle = DataReader(super_name=sup, organization=ORG, query=sql).stream(role_name=role, engine=engine.DUCKDB)
    try:
        return pl.from_arrow(pa.Table.from_batches(list(handle.batches()), schema=handle.schema))
    finally:
        handle.close()


@pytest.mark.parametrize("table, shown", [
    ("reserved", ["k", "__ROWID___1", "__RowId___2", "v"]),
    ("ordinary", ["k", "Amt", "amt_1", "v"]),
])
@pytest.mark.parametrize("role, hidden", [("filtered", set()), ("two_columns", {"__ROWID___1", "__RowId___2", "Amt",
                                                                                "amt_1"}), ("without_v", {"v"})])
def test_the_role_is_shown_the_admins_rows_its_filter_lets_through(lake, table, shown, role, hidden):
    sql = f"SELECT * FROM {table} ORDER BY k"
    admins = read(lake, sql)
    assert admins.columns == shown
    expected = admins.filter(pl.col("k") > 1).select([c for c in shown if c not in hidden])

    for frame in (read(lake, sql, role), read(lake, sql, role, fullscan=True), streamed(lake, sql, role)):
        assert frame.equals(expected), frame
    columns, rows, _meta = query_sql(ORG, lake, sql, 100, engine.DUCKDB, role)
    assert list(columns) == expected.columns and [tuple(row) for row in rows] == expected.rows()
    assert read(lake, f"SELECT count(*) AS n FROM {table}", role).rows() == [(3,)]
    assert read(lake, f"SELECT * FROM {table} WHERE k < 4 ORDER BY k", role).equals(expected.head(2))


@pytest.mark.parametrize("role, table, saying", [
    ("by_a_suffixed_name", "reserved", "multiple physical columns for '__rowid__'"),
    ("shown_a_suffixed_name", "reserved", "multiple physical columns for '__rowid__'"),
    ("hidden_a_suffixed_name", "reserved", "multiple physical columns for '__rowid__'"),
    ("hidden_by_its_spelling", "reserved", "multiple physical columns for '__rowid__'"),
    ("hidden_by_another_spelling", "reserved", "multiple physical columns for '__rowid__'"),
    ("hidden_a_system_spelling", "reserved", "multiple physical columns for '__rowid__'"),
    ("shown_by_its_spelling", "reserved", "multiple physical columns for '__rowid__'"),
    ("by_amt", "ordinary", "multiple physical columns for 'amt'"),
    ("shown_amt", "ordinary", "multiple physical columns for 'amt'"),
    ("hidden_amt", "ordinary", "multiple physical columns for 'amt'"),
])
def test_a_policy_that_names_the_column_is_refused(lake, role, table, saying):
    for sql in (f"SELECT * FROM {table}", f"SELECT count(*) AS n FROM {table}"):
        with pytest.raises(AssertionError, match=saying):
            read(lake, sql, role)
    with pytest.raises(Exception, match=saying):
        streamed(lake, f"SELECT * FROM {table}", role)



@pytest.mark.parametrize("predicate, answered", [
    ("k > 1", True), ("v IN ('b', 'c', 'd')", True),
    ('"__RowId___2" > 0', False), ("COLUMNS('__RowId.*') > 0", False), ("k = 2 OR * IS NULL", False),
])
def test_so_is_a_shares_filter(lake, predicate, answered):
    catalog = RedisCatalog()
    key = RK.meta_leaf(ORG, lake, "reserved")
    entry = json.loads(catalog.r.get(key))
    entry["payload"]["_row_filter"] = predicate
    catalog.r.set(key, json.dumps(entry))

    sql = "SELECT * FROM reserved ORDER BY k"
    if answered:
        assert read(lake, sql).rows() == [(2, None, 202, "b"), (3, None, 203, "c"), (4, 104, None, "d")]
    else:
        with pytest.raises(AssertionError, match="physical"):
            read(lake, sql)


def test_exclusion_by_physical_spelling_also_hides_the_split_name(lake):
    sql = "SELECT * FROM reserved ORDER BY k"
    for frame in (read(lake, sql, "split_no_filter"), streamed(lake, sql, "split_no_filter")):
        assert "__RowId___2" not in frame.columns
        assert frame.select("k", "v").rows() == [(1, "a"), (2, "b"), (3, "c"), (4, "d")]


@pytest.mark.parametrize("keys", [[], ["k"]])
def test_new_suffix_cannot_move_a_live_legacy_column(lake, keys):
    writer = DataWriter(super_name=lake, organization=ORG)
    sql = "SELECT * FROM reserved ORDER BY k"
    before = read(lake, sql)
    with pytest.raises(ValueError, match="displayed name"):
        writer.write(ADMIN, "reserved", pl.DataFrame({"k": [5], "__ROWID___1": [51]}), keys)
    assert before.equals(read(lake, sql))

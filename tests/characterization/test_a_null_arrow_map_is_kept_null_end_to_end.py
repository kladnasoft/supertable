"""
A NULL in an Arrow MAP column is written, and read back, as NULL.

``supertable/tests/test_a_null_arrow_map_is_kept_null.py`` says what was
wrong: polars reads an Arrow map as a list of key/value structs and takes a
NULL map for an empty one, and the writer handed what it was given straight
to polars.  A table handed over with ``[[('a', 1)], [], None]`` read back as
``[[{a: 1}], [], []]``, with ``m IS NULL`` false for the row that had no map.

Here the real writer is handed pyarrow tables and record batches with map
columns, and the rows are read back three ways: from the file with pyarrow,
through ``DataReader``, and by a keyed write that follows.
"""
from __future__ import annotations

import os
import uuid

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.simple_table import SimpleTable
from supertable.super_table import SuperTable
from tests.characterization.raw_files_oracle import ORG

ROLE = "superadmin"
M = pa.map_(pa.string(), pa.int64())
A1 = [{"key": "a", "value": 1}]


@pytest.fixture
def lake():
    sup = f"maps_{uuid.uuid4().hex[:10]}"
    SuperTable(sup, ORG)
    return sup, DataWriter(super_name=sup, organization=ORG)


def read(sup, sql):
    frame, status, message = DataReader(super_name=sup, organization=ORG, query=sql).execute(
        role_name=ROLE, engine=engine.DUCKDB)
    assert str(status).endswith("OK"), f"{message} :: {sql}"
    return frame


def in_the_files(sup, table, column):
    """``[(id, value)]`` of *column*, read from the table's files with pyarrow."""
    snapshot, _path = SimpleTable(SuperTable(sup, ORG), table).get_simple_table_snapshot()
    out = []
    for resource in snapshot["resources"]:
        held = pq.ParquetFile(os.path.join(os.environ["SUPERTABLE_HOME"], resource["file"])).read()
        out.extend(zip(held.column("id").to_pylist(), held.column(column).to_pylist()))
    return sorted(out, key=lambda row: row[0])


def given(how, column):
    ids = pa.array(range(len(column)), pa.int64())
    if how == "a record batch":
        return pa.record_batch({"id": ids, "m": column})
    if how == "a table of two chunks":
        cut = len(column) // 2
        return pa.table({"id": pa.chunked_array([ids.slice(0, cut), ids.slice(cut)]),
                         "m": pa.chunked_array([column.slice(0, cut), column.slice(cut)])})
    return pa.table({"id": ids, "m": column})


@pytest.mark.parametrize("how", ["a table", "a record batch", "a table of two chunks"])
def test_the_reported_column(lake, how):
    sup, writer = lake
    column = pa.array([[("a", 1)], [], None], M)

    done = writer.write(role_name=ROLE, simple_name="t", overwrite_columns=[], data=given(how, column))

    assert tuple(done)[1:] == (3, 3, 0)
    assert in_the_files(sup, "t", "m") == [(0, A1), (1, []), (2, None)]                 # (2, []) before
    assert read(sup, "SELECT id, m, m IS NULL AS no_map FROM t ORDER BY id").rows() == [
        (0, A1, False), (1, [], False), (2, None, True)]                               # (2, [], False) before
    assert read(sup, "SELECT count(*) AS n FROM t WHERE m IS NULL").row(0) == (1,)       # 0 before
    assert read(sup, "SELECT id FROM t WHERE len(m) = 0").rows() == [(1,)]               # ids 1 and 2 before


#: name -> (the Arrow column, what the table is to hold of it)
NESTED = {
    "a map in a struct": (
        pa.array([{"m": [("a", 1)]}, {"m": None}, None, {"m": []}], pa.struct([("m", M)])),
        [{"m": A1}, {"m": None}, None, {"m": []}]),
    "a map in a list": (
        pa.array([[[("a", 1)], None, []], None, []], pa.list_(M)),
        [[A1, None, []], None, []]),
    "a map whose values are maps": (
        pa.array([[("x", [("a", 1)]), ("y", None)], None], pa.map_(pa.string(), M)),
        [[{"key": "x", "value": A1}, {"key": "y", "value": None}], None]),
    "a map of every value NULL": (
        pa.array([None, None], M),
        [None, None]),
}


@pytest.mark.parametrize("name", list(NESTED))
def test_a_map_inside_another_column(lake, name):
    sup, writer = lake
    column, meant = NESTED[name]

    writer.write(role_name=ROLE, simple_name="t", overwrite_columns=[], data=given("a table", column))

    assert [value for _id, value in in_the_files(sup, "t", "m")] == meant
    assert read(sup, "SELECT m FROM t ORDER BY id").get_column("m").to_list() == meant


def test_a_keyed_write_after_it_and_a_table_that_had_maps_before(lake):
    """The type a map is stored as is the one it always was: a file written
    by polars' own reading of a map and one written now are one column."""
    sup, writer = lake
    as_polars_reads_it = pl.from_arrow(pa.table({"id": pa.array([0, 1], pa.int64()),
                                                 "m": pa.array([[("a", 1)], []], M)}))
    writer.write(role_name=ROLE, simple_name="t", overwrite_columns=["id"], data=as_polars_reads_it)
    writer.write(role_name=ROLE, simple_name="t", overwrite_columns=["id"],
                 data=pa.table({"id": pa.array([1, 2], pa.int64()), "m": pa.array([None, [("b", 2)]], M)}))

    rows = read(sup, "SELECT id, m FROM t ORDER BY id").rows()
    assert rows == [(0, A1), (1, None), (2, [{"key": "b", "value": 2}])]
    # one list of key/value structs, in the file written before and in the one written now
    kinds = read(sup, "SELECT DISTINCT typeof(m) AS kind FROM t").get_column("kind").to_list()
    assert len(kinds) == 1 and kinds[0].startswith("STRUCT(") and kinds[0].endswith("[]")
    snapshot, _path = SimpleTable(SuperTable(sup, ORG), "t").get_simple_table_snapshot()
    types = {str(pq.read_schema(os.path.join(os.environ["SUPERTABLE_HOME"], resource["file"])).field("m").type)
             for resource in snapshot["resources"]}
    assert len(types) == 1, types


def test_a_table_without_a_map_is_written_as_it_was(lake):
    sup, writer = lake
    table = pa.table({"id": pa.array([1, 2], pa.int64()),
                      "l": pa.array([[1, 2], None], pa.list_(pa.int64())),
                      "s": pa.array([{"a": 1}, None], pa.struct([("a", pa.int64())]))})

    writer.write(role_name=ROLE, simple_name="t", overwrite_columns=[], data=table)

    assert read(sup, "SELECT id, l, s FROM t ORDER BY id").rows() == [(1, [1, 2], {"a": 1}), (2, None, None)]

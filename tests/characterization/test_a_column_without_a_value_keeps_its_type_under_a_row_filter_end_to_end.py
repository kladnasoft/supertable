"""A column without any value is read the same with and without a row filter.

The rows a role's filter allows are copied to a table of DuckDB, and such a
table has no column of the type NULL: a column that holds only NULL was an
INTEGER there, and so were the values of a list, struct or map of nothing but
NULL.  A query that takes the column as text, a list or a date was then
refused, for that role alone.
"""

from datetime import date
from uuid import uuid4

import polars as pl
import pytest

from supertable.data_reader import DataReader, Status, engine, query_sql
from supertable.data_writer import DataWriter
from supertable.engine import duckdb as engine_duckdb
from supertable.rbac.role_manager import RoleManager
from supertable.super_table import SuperTable

ORG = "kladna-soft"
ADMIN = "superadmin"
ROWS = pl.DataFrame({
    "id": [1, 2, 3], "region": ["eu", "eu", "us"],
    "note": pl.Series([None] * 3, dtype=pl.Null),
    "tags": pl.Series([[], [], []], dtype=pl.List(pl.Null)),
    "place": pl.Series([{"town": None, "nr": 1}] * 3, dtype=pl.Struct({"town": pl.Null, "nr": pl.Int64})),
    "small": pl.Series([7, 8, 9], dtype=pl.Int32),
})
QUERIES = [
    "SELECT id, coalesce(note, 'none') AS note FROM t WHERE region = 'eu' ORDER BY id",
    "SELECT id FROM t WHERE region = 'eu' AND note = 'x'",
    "SELECT id FROM t WHERE region = 'eu' AND note LIKE 'x%'",
    "SELECT upper(note) AS up, note < DATE '2026-01-01' AS before FROM t WHERE region = 'eu'",
    "SELECT list_append(tags, 'a') AS tags, len(tags) AS n FROM t WHERE region = 'eu'",
    "SELECT coalesce(place.town, 'nowhere') AS town, place.nr + small AS sum FROM t WHERE region = 'eu' ORDER BY id",
    "SELECT typeof(note) AS a, typeof(tags) AS b, typeof(place) AS c, typeof(small) AS d FROM t WHERE region = 'eu'",
    "SELECT * FROM t WHERE region = 'eu' ORDER BY id",
    "SELECT count(*) AS n FROM t WHERE region = 'eu'",
    "SELECT a.id, coalesce(b.note, a.note, '-') AS note FROM t a JOIN t b USING (id) WHERE a.region = 'eu' "
    "AND b.region = 'eu' ORDER BY 1",
    "SELECT id FROM t WHERE region = 'eu' AND ((note IS DISTINCT FROM 'x') OR (id > 6)) ORDER BY id",
]


@pytest.fixture
def lake():
    name = f"nulls_{uuid4().hex[:8]}"
    SuperTable(name, ORG)
    DataWriter(name, ORG).write(ADMIN, "t", ROWS, [])
    RoleManager(name, ORG, actor_role_name=ADMIN).create_role({"role": "reader", "role_name": "eu", "tables": {
        "t": {"filters": [{"region": {"operation": "=", "type": "value", "value": "eu"}}]}}})
    return name


def answers(lake, sql, role):
    frame, status, message = DataReader(lake, ORG, sql).execute(role, engine=engine.DUCKDB)
    assert status is Status.OK, (role, sql, message)
    with DataReader(lake, ORG, sql).stream(role, engine=engine.DUCKDB) as handle:
        streamed = [row for batch in handle.batches() for row in batch.to_pylist()]
    assert streamed == frame.to_dicts() or len(streamed) == frame.height
    return frame


@pytest.mark.parametrize("state", ["written", "a deletion vector", "emptied"])
def test_the_role_is_answered_as_one_that_sees_every_row(lake, state):
    if state != "written":
        gone = [2] if state == "a deletion vector" else [1, 2, 3]
        DataWriter(lake, ORG).write(ADMIN, "t", pl.DataFrame({"id": gone}), ["id"], delete_only=True)
    for sql in QUERIES:
        seen, all_seen = answers(lake, sql, "eu"), answers(lake, sql, ADMIN)
        assert seen.equals(all_seen) and seen.schema == all_seen.schema, sql


def test_a_column_whose_last_value_was_deleted_is_read_the_same(lake):
    """The snapshot goes on naming the type the deleted file gave the column."""
    DataWriter(lake, ORG).write(ADMIN, "t", ROWS.with_columns(
        id=pl.col("id") + 10, note=pl.lit(date(2026, 7, 1)), small=pl.lit(None, pl.Null),
        tags=pl.Series([["x"]] * 3)), [])
    sql = "SELECT id FROM t WHERE region = 'eu' AND (note IS NULL OR note > DATE '2026-06-01') ORDER BY id"
    assert answers(lake, sql, "eu").rows() == [(1,), (2,), (11,), (12,)]
    DataWriter(lake, ORG).write(ADMIN, "t", pl.DataFrame({"id": [11, 12, 13]}), ["id"], delete_only=True)
    assert answers(lake, sql, "eu").rows() == [(1,), (2,)]
    for query in QUERIES:
        seen, all_seen = answers(lake, query, "eu"), answers(lake, query, ADMIN)
        assert seen.equals(all_seen) and seen.schema == all_seen.schema, query


def test_a_file_that_is_gone_once_the_rows_are_copied_does_not_fail_the_read(lake, monkeypatch):
    real = engine_duckdb._types_shown

    def files_gone(cursor, database, connection, source, alias):
        return real(cursor, database, connection, "SELECT * FROM parquet_scan('/no/such/file.parquet')", alias)

    monkeypatch.setattr(engine_duckdb, "_types_shown", files_gone)
    assert answers(lake, "SELECT id, note, small FROM t ORDER BY id", "eu").rows() == [(1, None, 7), (2, None, 8)]


def test_the_number_of_a_row_in_the_copy_is_no_column(lake):
    for role in (ADMIN, "eu"):
        with pytest.raises(Exception, match="rowid"):
            query_sql(ORG, lake, "SELECT rowid, * FROM t", 10, engine.DUCKDB, role)


def test_a_column_that_gets_a_value_has_its_type(lake):
    DataWriter(lake, ORG).write(ADMIN, "t", ROWS.with_columns(note=pl.lit("said"), id=pl.col("id") + 10), [])
    sql = "SELECT id, upper(note) AS note FROM t WHERE region = 'eu' ORDER BY id"
    assert answers(lake, sql, "eu").rows() == [(1, None), (2, None), (11, "SAID"), (12, "SAID")]


def test_a_table_of_unsigned_numbers_is_not_asked_for_its_types(lake, monkeypatch):
    """That opens every data file once more, and was done for each read of a
    table with a UINTEGER column, which is none that NULL turns into."""
    asked, real = [], engine_duckdb._types_shown
    monkeypatch.setattr(engine_duckdb, "_types_shown", lambda *args: asked.append(args[-1]) or real(*args))
    numbers = pl.DataFrame({
        "id": [1, 2], "region": ["eu", "us"], "u": pl.Series([1, None], dtype=pl.UInt32),
        "us": pl.Series([[1], [2]], dtype=pl.List(pl.UInt32)), "i": pl.Series([1, 2], dtype=pl.Int32)})
    DataWriter(lake, ORG).write(ADMIN, "numbers", numbers, [])
    RoleManager(lake, ORG, actor_role_name=ADMIN).create_role({"role": "reader", "role_name": "eu_numbers", "tables": {
        "numbers": {"filters": [{"region": {"operation": "=", "type": "value", "value": "eu"}}]}}})
    assert answers(lake, "SELECT u, us, i FROM numbers", "eu_numbers").rows() == [(1, [1], 1)]
    assert asked == []

    answers(lake, "SELECT id, tags FROM t", "eu")
    assert asked == ["t", "t"], "executed and streamed: a list of nothing but NULL is one of INTEGER in the copy"

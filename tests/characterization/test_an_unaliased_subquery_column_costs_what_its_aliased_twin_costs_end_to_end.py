"""
A column without an alias that holds a subquery on a stored table is read on
the same databases, and reads the same columns, as one with an alias.

Such a query runs as the caller wrote it, each stored table bound to the
view the reader made of it under the table's own name, so that DuckDB gives
the column the name it gives it and looks every name up as it does.  The
reader gave each such read a database of its own: a new DuckDB opened,
configured and closed for one read, with nothing kept of the files between
reads.  And it read every column of the tables: under a role with a row
filter the rows the role may see were copied with all their columns, whatever
the query named.

The names are temporary views of the read's own connection now, on a
database of the pool like any other read's; only a table written with its
lake (``lake.t``) needs a schema, and so a database of the read's own.  And
the view of a table shows what any of the places the query names it in asks
of it.

Here the databases opened and the columns copied are counted, and every
answer is held against plain DuckDB reading the same text over the table's
files.
"""
from __future__ import annotations

import dataclasses
import uuid

import duckdb
import polars as pl
import pytest

from supertable.config.settings import settings as real_settings
from supertable.data_reader import DataReader, engine, query_sql
from supertable.data_writer import DataWriter
from supertable.engine import duckdb as engine_duckdb
from supertable.engine import engine_common
from supertable.rbac.role_manager import RoleManager
from supertable.super_table import SuperTable
from tests.characterization.engine_zone import the_engine_is_given_back  # noqa: F401
from tests.characterization.raw_files_oracle import ORG, add_table, names_of, oracle

ADMIN = "superadmin"

pytestmark = pytest.mark.usefixtures("the_engine_is_given_back")


def lake_of(first: int = 1) -> str:
    """``ev`` of eight rows from *first* on, half of them in the north,
    with four columns no query here names; ``u`` of three rows."""
    sup = f"as_its_twin_{uuid.uuid4().hex[:10]}"
    SuperTable(sup, ORG)
    writer = DataWriter(sup, ORG)
    keys = list(range(first, first + 8))
    writer.write(ADMIN, "ev", pl.DataFrame({
        "k": keys, "n": [key * 10 for key in keys], "code": [f"c{key}" for key in keys],
        "region": ["north" if key % 2 else "south" for key in keys],
        **{f"unused_{i}": [float(key + i) for key in keys] for i in range(4)},
    }), ["k"])
    writer.write(ADMIN, "ev", pl.DataFrame({"k": [first + 7]}), ["k"], delete_only=True)
    writer.write(ADMIN, "u", pl.DataFrame({"k": [first, first + 2, 99], "w": [1, 2, 3]}), ["k"])
    RoleManager(sup, ORG, actor_role_name=ADMIN).create_role({
        "role": "reader", "role_name": "north", "tables": {
            "ev": {"filters": [{"region": {"operation": "=", "type": "value", "value": "north"}}]}, "u": {}}})
    return sup


def read(sup: str, sql: str, role: str = ADMIN):
    frame, status, message = DataReader(sup, ORG, sql).execute(role, engine=engine.DUCKDB)
    assert str(status).endswith("OK"), f"{message} :: {sql}"
    return frame


@pytest.fixture
def opened(monkeypatch):
    """The DuckDB databases opened, counted."""
    databases = []
    connect = duckdb.connect

    def counting(*args, **kwargs):
        databases.append(args)
        return connect(*args, **kwargs)

    monkeypatch.setattr(engine_common.duckdb, "connect", counting)
    return databases


#: (unaliased query, aliased twin).  The places a query names ``ev`` in ask
#: different columns of it.
TWINS = [
    ("SELECT k, (SELECT max(n) FROM ev) FROM ev WHERE k = 3",
     "SELECT k, (SELECT max(n) FROM ev) AS m FROM ev WHERE k = 3"),
    ("SELECT k, EXISTS (SELECT 1 FROM u WHERE u.k = ev.k) FROM ev ORDER BY k",
     "SELECT k, EXISTS (SELECT 1 FROM u WHERE u.k = ev.k) AS m FROM ev ORDER BY k"),
    ("SELECT code, k IN (SELECT k FROM u) FROM ev ORDER BY k",
     "SELECT code, k IN (SELECT k FROM u) AS m FROM ev ORDER BY k"),
    ("SELECT k, (SELECT count(*) FROM ev e2 WHERE e2.n < ev.n) FROM ev ORDER BY k",
     "SELECT k, (SELECT count(*) FROM ev e2 WHERE e2.n < ev.n) AS m FROM ev ORDER BY k"),
]


def expected_of(sup: str, sql: str, others=()):
    """Names and rows of *sql* in plain DuckDB over the tables' files."""
    result = oracle(sup, ["ev", "u"], others=others).execute(sql)
    return names_of(result), result.fetchall()


def test_an_unaliased_subquery_column_opens_no_database_of_its_own(opened):
    sup = lake_of()
    for unaliased, twin in TWINS:
        expected = {sql: expected_of(sup, sql) for sql in (unaliased, twin)}
        read(sup, twin)                                  # the pool's database is there
        opened.clear()
        for sql in (unaliased, twin):
            frame = read(sup, sql)
            assert (frame.columns, frame.rows()) == expected[sql], sql
        with DataReader(sup, ORG, unaliased).stream(ADMIN, engine=engine.DUCKDB) as handle:
            names = handle.schema.names
            rows = [tuple(row.values()) for batch in handle.batches() for row in batch.to_pylist()]
        assert (names, rows) == expected[unaliased]
        assert opened == [], unaliased


def test_a_row_filter_copies_the_columns_the_query_names_and_no_other(monkeypatch):
    copied = []
    materialises = engine_duckdb._materialize_row_policy

    def spy(cursor, database, connection, table, source, alias, base_view=None):
        materialises(cursor, database, connection, table, source, alias, base_view)
        copied.append({row[0] for row in cursor.execute(f"DESCRIBE {table}").fetchall()})

    monkeypatch.setattr(engine_duckdb, "_materialize_row_policy", spy)
    sup = lake_of()
    reference = duckdb.connect()
    add_table(reference, sup, "ev")
    add_table(reference, sup, "u")
    reference.execute("DELETE FROM ev WHERE region <> 'north'")
    for sql, named in (
        ("SELECT k, (SELECT max(n) FROM ev) FROM ev WHERE k = 3", [{"k", "n"}]),
        ("SELECT k, EXISTS (SELECT 1 FROM u WHERE u.k = ev.k) FROM ev ORDER BY k", [{"k"}]),
        # The places ``ev`` is named in ask for k and n, and for n: one copy.
        ("SELECT k, (SELECT count(*) FROM ev e2 WHERE e2.n < ev.n) FROM ev ORDER BY k", [{"k", "n"}]),
    ):
        copied.clear()
        frame = read(sup, sql, role="north")
        expected = reference.execute(sql)
        assert frame.columns == names_of(expected) and frame.rows() == expected.fetchall(), sql
        assert copied == named, sql


def test_reads_of_two_lakes_under_one_table_name_on_one_database_see_their_own(monkeypatch):
    monkeypatch.setattr(engine_duckdb, "settings",
                        dataclasses.replace(real_settings, SUPERTABLE_DUCKDB_POOL_MAX=1))
    here, there = lake_of(1), lake_of(101)
    sql = "SELECT k, (SELECT max(n) FROM ev) FROM ev ORDER BY k"
    with DataReader(here, ORG, sql).stream(ADMIN, engine=engine.DUCKDB) as handle:
        batches = handle.batches()
        first = next(batches)
        assert read(there, sql).rows() == [(key, 1070) for key in range(101, 108)]
        bounded = query_sql(ORG, there, sql, 100, engine.DUCKDB, "north")[1]
        assert [tuple(row) for row in bounded] == [(key, 1070) for key in (101, 103, 105, 107)]
        assert len(engine_duckdb._POOL.snapshot()) == 1
        rows = [tuple(row.values()) for batch in [first, *batches] for row in batch.to_pylist()]
    assert rows == [(key, 70) for key in range(1, 8)]
    assert read(here, sql).rows() == rows


def test_a_table_written_with_its_lake_is_still_bound_by_that_name():
    sup = lake_of()
    for sql in (f"SELECT k, (SELECT max(n) FROM {sup}.ev) FROM {sup}.ev ORDER BY k",
                f"SELECT k, (SELECT max(w) FROM u) FROM {sup}.ev ORDER BY k"):
        frame = read(sup, sql)
        assert (frame.columns, frame.rows()) == expected_of(sup, sql, others=[(sup, "ev")]), sql


def test_a_row_read_whole_in_one_place_is_read_whole_wherever_the_table_is_named():
    """The places a query names ``ev`` in bind one view of it.  Where one of
    them reads a row of it whole, the view shows every column, whichever of
    the places the planner lists first."""
    sup = lake_of()
    sql = "SELECT k, (SELECT to_json(e2) FROM ev e2 WHERE e2.k = 1) FROM ev WHERE k = 3"
    expected = expected_of(sup, sql)
    for role in (ADMIN, "north"):
        frame = read(sup, sql, role=role)
        assert (frame.columns, frame.rows()) == expected, role

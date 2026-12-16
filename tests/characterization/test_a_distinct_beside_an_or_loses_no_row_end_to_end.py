"""
A condition that holds an IS DISTINCT FROM beside an OR returns every row it
holds for.

``supertable/engine/tests/test_a_distinct_beside_an_or_is_decided_as_it_is_read.py``
says what was wrong: DuckDB (1.5.5) decides such a condition from a column's
least and greatest value, which say nothing of the NULLs the IS DISTINCT FROM
lets through.  A file that held NULLs and one value, and a file written
before the column existed, lost their rows under Status OK, pruned and with
``fullscan``, through ``execute``, ``stream`` and ``query_sql``.

Here the real writer makes such tables and the real reader reads them:

  * one file holding a NULL and a 5; three files, the second written before
    the columns existed; the same after an upsert and a delete, so that the
    read stands on a deletion vector; and the first two compacted into one;
  * every condition, on every route, against the rows that were written;
  * a role shown some columns, a role shown some rows, and a share whose row
    filter is itself such a condition;
  * the reflection a table (``SUPERTABLE_DUCKDB_MATERIALIZE=table``), and a
    session outside UTC;
  * a WITH query used twice, one use with the IS DISTINCT FROM and the other
    with another test: DuckDB ORs the two into the WITH query and hands the
    OR to the scan, though the statement holds none;
  * an error under a role of rows quotes the query as it did;
  * a read without such a condition reads its columns as they are.
"""
from __future__ import annotations

import dataclasses
import datetime as dt
import uuid

import polars as pl
import pyarrow as pa
import pytest

from supertable import system_query
from supertable.config.settings import settings as real_settings
from supertable.data_reader import DataReader, engine, query_sql
from supertable.data_writer import DataWriter
from supertable.engine import duckdb as engine_duckdb
from supertable.engine import engine_common
from supertable.rbac.role_manager import RoleManager
from supertable.redis_catalog import RedisCatalog
from supertable.super_table import SuperTable
from tests.characterization.engine_zone import engine_in, the_engine_is_given_back  # noqa: F401
from tests.characterization.raw_files_oracle import ORG

ADMIN = "superadmin"
UTC = dt.timezone.utc

#: (k, c, b, d, z): the second write has only ``k``
FIRST = [(1, None, None, None, None), (2, 5, True, dt.date(2024, 1, 5), dt.datetime(2024, 1, 5, tzinfo=UTC))]
SECOND = [(3, None, None, None, None)]
THIRD = [(4, 7, False, dt.date(2024, 1, 7), dt.datetime(2024, 1, 7, tzinfo=UTC)),
         (5, 9, True, dt.date(2024, 1, 9), dt.datetime(2024, 1, 9, tzinfo=UTC))]
TYPES = {"k": pl.Int64, "c": pl.Int64, "b": pl.Boolean, "d": pl.Date, "z": pl.Datetime("us", "UTC")}

pytestmark = pytest.mark.usefixtures("the_engine_is_given_back")


def OR(*values):
    if any(v is True for v in values):
        return True
    return None if any(v is None for v in values) else False


def greater(a, b):
    return None if a is None or b is None else a > b


def equal(a, b):
    return None if a is None or b is None else a == b


#: condition -> whether it holds for (k, c, b, d, z)
CONDITIONS = {
    "(c IS DISTINCT FROM 5) OR (c > 6)": lambda k, c, b, d, z: OR(c != 5, greater(c, 6)),
    "(c IS DISTINCT FROM 5) OR (c = 5)": lambda k, c, b, d, z: OR(c != 5, equal(c, 5)),
    "NOT (c IS NOT DISTINCT FROM 5) OR (c > 6)": lambda k, c, b, d, z: OR(c != 5, greater(c, 6)),
    "(c IS DISTINCT FROM 5) OR (c > 8 AND k > 0)": lambda k, c, b, d, z: OR(c != 5, greater(c, 8)),
    "c IS DISTINCT FROM 5 OR c IS DISTINCT FROM 7": lambda k, c, b, d, z: OR(c != 5, c != 7),
    "(b IS NOT TRUE) OR (b = false)": lambda k, c, b, d, z: OR(b is not True, equal(b, False)),
    "(b IS NOT FALSE) OR (b = false)": lambda k, c, b, d, z: OR(b is not False, equal(b, False)),
    "(d IS DISTINCT FROM DATE '2024-01-05') OR (d > DATE '2024-01-08')":
        lambda k, c, b, d, z: OR(d != dt.date(2024, 1, 5), greater(d, dt.date(2024, 1, 8))),
    "(z IS DISTINCT FROM TIMESTAMPTZ '2024-01-05 00:00:00+00') OR (z > TIMESTAMPTZ '2024-01-08 00:00:00+00')":
        lambda k, c, b, d, z: OR(z != dt.datetime(2024, 1, 5, tzinfo=UTC), greater(z, dt.datetime(2024, 1, 8, tzinfo=UTC))),
}
REPORTED = "(c IS DISTINCT FROM 5) OR (c > 6)"


def meant(condition, rows) -> list:
    return sorted(row[0] for row in rows if CONDITIONS[condition](*row) is True)


def frame(rows) -> pl.DataFrame:
    columns = list(TYPES) if any(value is not None for row in rows for value in row[1:]) else ["k"]
    return pl.DataFrame({name: [row[place] for row in rows] for place, name in enumerate(TYPES) if name in columns},
                        schema={name: TYPES[name] for name in columns})


def a_table(how: str):
    """A lake with one table ``t``; returns it and the rows the table holds."""
    sup = f"dor_{uuid.uuid4().hex[:10]}"
    SuperTable(sup, ORG)
    writer = DataWriter(super_name=sup, organization=ORG)

    def append(rows):
        writer.write(role_name=ADMIN, simple_name="t", data=frame(rows), overwrite_columns=[])

    append(FIRST)
    if how == "one file":
        return sup, FIRST
    append(SECOND)
    if how == "compacted":                       # one file again: NULL, 5 and NULL
        writer.compact(role_name=ADMIN, simple_name="t", small_only=False)
        return sup, FIRST + SECOND
    append(THIRD)
    if how == "three files":
        return sup, FIRST + SECOND + THIRD
    # an upsert that replaces a row by itself, and a delete: the read stands on a deletion vector
    writer.write(role_name=ADMIN, simple_name="t", data=frame(FIRST[1:]), overwrite_columns=["k"])
    writer.write(role_name=ADMIN, simple_name="t", data=pl.DataFrame({"k": [5]}), overwrite_columns=["k"], delete_only=True)
    return sup, FIRST + SECOND + THIRD[:1]


TABLES = ["one file", "three files", "deletion vector", "compacted"]


def keys_on_every_route(sup, sql, role=ADMIN) -> dict:
    answers = {}
    for name, how in (("execute", {}), ("execute, fullscan", {"fullscan": True})):
        answered, status, message = DataReader(super_name=sup, organization=ORG, query=sql).execute(
            role_name=role, engine=engine.DUCKDB, **how)
        assert str(status).endswith("OK"), message
        answers[name] = answered.get_column("k").to_list()
    with DataReader(super_name=sup, organization=ORG, query=sql).stream(role_name=role, engine=engine.DUCKDB) as handle:
        answers["stream"] = pa.Table.from_batches(list(handle.batches()), schema=handle.schema).column("k").to_pylist()
    _columns, rows, _meta = query_sql(ORG, sup, sql, 1000, engine.DUCKDB, role)
    answers["query_sql"] = [row[0] for row in rows]
    return answers


def assert_meant(sup, rows, role=ADMIN, conditions=tuple(CONDITIONS)):
    for condition in conditions:
        want = meant(condition, rows)
        answers = keys_on_every_route(sup, f"SELECT k FROM t WHERE {condition} ORDER BY k", role)
        assert answers == {route: want for route in answers}, condition
        answered, status, message = DataReader(
            super_name=sup, organization=ORG, query=f"SELECT count(*) AS n FROM t WHERE {condition}",
        ).execute(role_name=role, engine=engine.DUCKDB)
        assert str(status).endswith("OK"), message
        assert answered.row(0) == (len(want),), condition


@pytest.mark.parametrize("how", TABLES)
def test_every_condition_returns_the_rows_it_holds_for(how):
    sup, rows = a_table(how)
    assert_meant(sup, rows)


def test_the_reported_rows():
    sup, _rows = a_table("one file")
    assert keys_on_every_route(sup, f"SELECT k FROM t WHERE {REPORTED}") == {
        "execute": [1], "execute, fullscan": [1], "stream": [1], "query_sql": [1]}               # each was []
    sup, _rows = a_table("three files")
    assert keys_on_every_route(sup, f"SELECT k FROM t WHERE {REPORTED} ORDER BY k")["execute"] == [1, 3, 4, 5]   # was [4, 5]
    # a condition that holds for every row
    assert keys_on_every_route(sup, "SELECT k FROM t WHERE (c IS DISTINCT FROM 5) OR (c = 5) ORDER BY k")[
        "execute"] == [1, 2, 3, 4, 5]                                                               # was [1, 2, 4, 5]


def test_wherever_the_condition_stands():
    sup, rows = a_table("three files")
    want = meant(REPORTED, rows)
    for sql in (
        "SELECT k FROM (SELECT k, c, (c IS DISTINCT FROM 5) AS f FROM t) q WHERE q.f OR q.c > 6 ORDER BY k",
        f"SELECT k FROM (SELECT k, ({REPORTED}) AS f FROM t) q WHERE q.f ORDER BY k",
        "WITH w AS (SELECT k, c AS y FROM t) SELECT k FROM w WHERE y IS DISTINCT FROM 5 OR y > 6 ORDER BY k",
        "SELECT a.k FROM t a JOIN t b ON a.k = b.k WHERE (a.c IS DISTINCT FROM 5) OR (a.c > 6) ORDER BY 1",
        "SELECT a.k FROM t a JOIN t b ON a.k = b.k AND ((b.c IS DISTINCT FROM 5) OR (b.c > 6)) ORDER BY 1",
        "SELECT k FROM t a WHERE EXISTS (SELECT 1 FROM t b WHERE b.k = a.k AND ((b.c IS DISTINCT FROM 5) OR (b.c > 6))) ORDER BY k",
        f"SELECT k FROM t GROUP BY k, c HAVING {REPORTED} ORDER BY k",
    ):
        assert keys_on_every_route(sup, sql) == {route: want for route in (
            "execute", "execute, fullscan", "stream", "query_sql")}, sql
    # rows lost in a subquery are rows too many of the query around its NOT IN
    assert keys_on_every_route(sup, f"SELECT k FROM t WHERE k NOT IN (SELECT k FROM t WHERE {REPORTED}) ORDER BY k")[
        "execute"] == [2]                                                                           # was [1, 2, 3]


def test_the_names_and_the_types_of_the_result():
    sup, _rows = a_table("three files")

    def read(sql):
        answered, status, message = DataReader(super_name=sup, organization=ORG, query=sql).execute(
            role_name=ADMIN, engine=engine.DUCKDB)
        assert str(status).endswith("OK"), message
        return answered

    asked, plain = read(f"SELECT * FROM t WHERE {REPORTED} ORDER BY k"), read("SELECT * FROM t WHERE c > 0")
    assert asked.schema == plain.schema
    assert asked.get_column("k").to_list() == [1, 3, 4, 5]                                         # was [4, 5]
    # a column without an alias is called what DuckDB calls it in the statement as it was written
    unnamed = read(f"SELECT k, {REPORTED} FROM t WHERE (c IS DISTINCT FROM 5) OR (c = 5) ORDER BY k")
    assert unnamed.columns == ["k", "((c IS DISTINCT FROM 5) OR (c > 6))"]
    assert unnamed.rows() == [(1, True), (2, False), (3, True), (4, True), (5, True)]           # was no row 3


@pytest.fixture(params=["one file", "three files", "deletion vector"])
def lake_with_roles(request):
    sup, rows = a_table(request.param)
    manager = RoleManager(super_name=sup, organization=ORG, actor_role_name=ADMIN)
    manager.create_role({"role_name": "some_columns", "role": "reader",
                         "tables": {"t": {"columns": ["k", "c", "b"], "filters": ["*"]}}})
    # its rows are a table of their own, and a table is decided from its bounds as a file is
    manager.create_role({"role_name": "some_rows", "role": "reader", "tables": {"t": {
        "columns": ["*"], "filters": [{"k": {"operation": "<=", "type": "value", "value": "4"}}]}}})
    return sup, rows


def test_a_role_is_shown_every_row_it_may_see(lake_with_roles):
    sup, rows = lake_with_roles
    of_c_and_b = [condition for condition in CONDITIONS if "(d " not in condition and "(z " not in condition]
    assert_meant(sup, rows, "some_columns", of_c_and_b)
    assert_meant(sup, [row for row in rows if row[0] <= 4], "some_rows")


def with_queries(rows) -> dict:
    """WITH queries whose two uses DuckDB ORs together -> the rows each returns."""
    distinct = [row[0] for row in rows if row[1] != 5]
    above = [row[0] for row in rows if row[1] is not None and row[1] > 6]
    not_seven = [row[0] for row in rows if row[1] != 7]
    return {
        "WITH m AS (SELECT * FROM t) SELECT k FROM m WHERE c IS DISTINCT FROM 5 "
        "UNION ALL SELECT k FROM m WHERE c > 6 ORDER BY k": sorted(distinct + above),
        "WITH m AS MATERIALIZED (SELECT * FROM t) SELECT k FROM m WHERE c IS DISTINCT FROM 5 "
        "UNION ALL SELECT k FROM m WHERE c > 6 ORDER BY k": sorted(distinct + above),
        "WITH m AS (SELECT k, c FROM t) SELECT k FROM m WHERE c IS DISTINCT FROM 5 "
        "UNION SELECT k FROM m WHERE c > 6 ORDER BY k": sorted(set(distinct + above)),
        "WITH m AS (SELECT * FROM t) SELECT k FROM m WHERE c IS DISTINCT FROM 5 "
        "UNION ALL SELECT k FROM m WHERE c IS DISTINCT FROM 7 ORDER BY k": sorted(distinct + not_seven),
    }


@pytest.mark.parametrize("how", ["one file", "three files", "deletion vector"])
def test_a_with_query_used_twice(how):
    sup, rows = a_table(how)
    for sql, want in with_queries(rows).items():
        assert keys_on_every_route(sup, sql) == {route: want for route in (
            "execute", "execute, fullscan", "stream", "query_sql")}, sql
    answered, status, message = DataReader(super_name=sup, organization=ORG, query=(
        "WITH m AS (SELECT * FROM t) SELECT (SELECT count(*) FROM m WHERE c IS DISTINCT FROM 5) AS a, "
        "(SELECT count(*) FROM m WHERE c = 7) AS b")).execute(role_name=ADMIN, engine=engine.DUCKDB)
    assert str(status).endswith("OK"), message
    assert answered.row(0) == (len([row for row in rows if row[1] != 5]), len([row for row in rows if row[1] == 7]))


def test_a_with_query_under_a_role(lake_with_roles):
    sup, rows = lake_with_roles
    for role, seen in (("some_rows", [row for row in rows if row[0] <= 4]), ("some_columns", rows)):
        for sql, want in with_queries(seen).items():
            assert keys_on_every_route(sup, sql, role) == {route: want for route in (
                "execute", "execute, fullscan", "stream", "query_sql")}, (role, sql)


def test_an_error_under_a_role_of_rows_quotes_the_query_as_it_did(lake_with_roles):
    sup, _rows = lake_with_roles
    sql = "SELECT k FROM t a JOIN t b ON a.k = b.k WHERE (a.c IS DISTINCT FROM 5) OR (a.c > 6)"
    answered, status, message = DataReader(super_name=sup, organization=ORG, query=sql).execute(
        role_name="some_rows", engine=engine.DUCKDB)
    assert not str(status).endswith("OK")
    assert "Ambiguous reference" in str(message)
    assert "LINE 1: SELECT k FROM rbac_" in str(message) and "read_rbac_" not in str(message), message


def test_a_statement_that_fails_on_a_row_a_role_shows_fails_on_every_route():
    """The role's rows of one file are a table whose bounds a NULL and a 5
    make: a statement that fails on the row whose c is NULL fails, because
    that row is read (it was left out before, and the statement answered)."""
    sup, _rows = a_table("one file")
    RoleManager(super_name=sup, organization=ORG, actor_role_name=ADMIN).create_role(
        {"role_name": "some_rows", "role": "reader", "tables": {"t": {
            "columns": ["*"], "filters": [{"k": {"operation": "<=", "type": "value", "value": "4"}}]}}})
    sql = (f"SELECT k, CAST(CASE WHEN c IS NULL THEN 'x' ELSE '1' END AS INTEGER) AS n FROM t "
           f"WHERE {REPORTED}")
    answered, status, message = DataReader(super_name=sup, organization=ORG, query=sql).execute(
        role_name="some_rows", engine=engine.DUCKDB)
    assert not str(status).endswith("OK"), answered
    assert "Could not convert string" in str(message) and "read_rbac_" not in str(message), message
    with pytest.raises(Exception, match="Could not convert string"):
        handle = DataReader(super_name=sup, organization=ORG, query=sql).stream(
            role_name="some_rows", engine=engine.DUCKDB)
        try:
            list(handle.batches())
        finally:
            handle.close()
    with pytest.raises(Exception, match="Could not convert string"):
        query_sql(ORG, sup, sql, 1000, engine.DUCKDB, "some_rows")


@pytest.mark.parametrize("condition", [REPORTED, "(b IS NOT TRUE) OR (b = false)"])
def test_a_share_whose_row_filter_is_such_a_condition(condition):
    system_query._admit_row_predicate.cache_clear()
    sup, rows = a_table("three files")
    leaf = RedisCatalog().get_leaf(ORG, sup, "t")
    payload = dict(leaf["payload"], _row_filter=condition)
    RedisCatalog().set_leaf_payload_cas(ORG, sup, "t", payload, leaf["path"])
    want = meant(condition, rows)
    assert keys_on_every_route(sup, "SELECT k FROM t ORDER BY k") == {
        route: want for route in ("execute", "execute, fullscan", "stream", "query_sql")}
    answered, status, message = DataReader(super_name=sup, organization=ORG, query="SELECT count(*) AS n FROM t").execute(
        role_name=ADMIN, engine=engine.DUCKDB)
    assert str(status).endswith("OK"), message
    assert answered.row(0) == (len(want),)
    # the query is applied to the share's rows in a statement of its own: one
    # that holds such a condition too, and one that holds none
    both = [k for k in want if k in meant(REPORTED, rows)]
    assert keys_on_every_route(sup, f"SELECT k FROM t WHERE {REPORTED} ORDER BY k") == {
        route: both for route in ("execute", "execute, fullscan", "stream", "query_sql")}
    assert keys_on_every_route(sup, "SELECT k FROM t WHERE c > 6 ORDER BY k") == {
        route: [k for k in want if k in (4, 5)] for route in ("execute", "execute, fullscan", "stream", "query_sql")}
    system_query._admit_row_predicate.cache_clear()


@pytest.mark.parametrize("how", ["one file", "compacted"])
def test_the_reflection_a_table(monkeypatch, how):
    """A table of the rows of three files has bounds a NULL and a 5 do not
    make: that one was right before."""
    replaced = dataclasses.replace(real_settings, SUPERTABLE_DUCKDB_MATERIALIZE="table")
    monkeypatch.setattr(engine_common, "settings", replaced)
    monkeypatch.setattr(engine_duckdb, "settings", replaced)
    sup, rows = a_table(how)
    assert_meant(sup, rows)


@pytest.mark.parametrize("zone", ["Europe/Budapest", "America/Los_Angeles"])
def test_a_session_outside_utc(monkeypatch, zone):
    """Its DATE columns are read through the expression for a reason of their
    own (a value with a zone beside them); the two guards meet here."""
    engine_in(monkeypatch, zone)
    sup, rows = a_table("three files")
    assert_meant(sup, rows)


# ---------------------------------------------------------------------------
# A read without such a condition is read as it was
# ---------------------------------------------------------------------------

@pytest.fixture
def told(monkeypatch):
    """What the reads of a test were asked to show through the expression."""
    asked = []
    real = engine_common.files_read

    def files_read(files, several=None, **options):
        asked.append(tuple(several or ()))
        return real(files, several, **options)

    monkeypatch.setattr(engine_common, "files_read", files_read)
    return asked


def test_an_ordinary_read_is_shown_its_columns_as_they_are(told):
    sup, _rows = a_table("three files")
    for sql in ("SELECT k FROM t ORDER BY k", "SELECT k FROM t WHERE c = 5 OR c > 6 ORDER BY k",
                "SELECT k FROM t WHERE c IS DISTINCT FROM 5 ORDER BY k",
                "SELECT k FROM t WHERE b IS NOT TRUE AND c > 6 ORDER BY k",
                "SELECT a.k FROM t a JOIN t b ON a.c IS NOT DISTINCT FROM b.c ORDER BY 1"):
        told.clear()
        keys_on_every_route(sup, sql)
        assert told == [] or set(told) == {()}, sql
    told.clear()
    keys_on_every_route(sup, f"SELECT k FROM t WHERE {REPORTED} ORDER BY k")
    assert set(told) == {("*",)}

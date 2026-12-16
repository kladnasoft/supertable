"""
A time of day with its offset is refused by every read, through the public
reader.

DuckDB hands a ``TIME WITH TIME ZONE`` to Arrow as a time of day and leaves
the offset behind.  ``'12:00:00+02'``, ``'12:00:00+00'`` and
``'12:00:00-15:59:59'``, three moments eighteen hours apart, all came back as
12:00:00 under ``Status.OK`` (B09 of the 7191449 audit): a ``SELECT DISTINCT``
returned three equal rows.  No file holds such a value.  A query makes it:
``CAST(... AS TIMETZ)``, ``current_time``, ``timezone(zone, ...)``.

A result that holds one is refused, at the top of a column and inside a list,
a struct, a map, an array or a union, by ``execute``, ``stream`` and
``query_sql`` alike, and to a role or through a share as to the administrator.  The refusal names the column and says what to write:
``CAST(... AS VARCHAR)`` keeps the offset.  A query that only uses such a
value (in a WHERE, as text, under a count) is answered.

``supertable/engine/tests/test_exact_reads_regressions.py`` holds the check
itself, on a description (``_refuse_time_with_zone``).  That the engine asks
it of every result it hands on is held here: the one call can be taken out
of the engine with that file passing.
"""
from __future__ import annotations

import dataclasses
import datetime as dt
import uuid

import polars as pl
import pyarrow as pa
import pytest

from supertable.config.settings import settings as real_settings
from supertable.data_reader import DataReader, engine, query_sql
from supertable.data_writer import DataWriter
from supertable.engine import duckdb as engine_duckdb
from supertable.engine import engine_common
from supertable.rbac.role_manager import RoleManager
from supertable.redis_catalog import RedisCatalog
from supertable.super_table import SuperTable
from tests.characterization.raw_files_oracle import ORG

ADMIN = "superadmin"
UTC = dt.timezone.utc
#: Three moments: 10:00, 12:00 and 03:59:59 of the next day, in UTC.
TEXTS = ["12:00:00+02", "12:00:00+00", "12:00:00-15:59:59"]
E = "CAST(s AS TIMETZ)"

#: Every way a result holds the value; the column is ``t``.
HOLDS = {
    "the top of a column": f"SELECT k, {E} AS t FROM tz",
    "a list": f"SELECT k, [{E}] AS t FROM tz",
    "a struct": f"SELECT k, {{'at': {E}}} AS t FROM tz",
    "the value of a map": f"SELECT k, MAP {{k: {E}}} AS t FROM tz",
    "the key of a map": f"SELECT k, MAP {{{E}: k}} AS t FROM tz",
    "an array": f"SELECT k, [{E}, {E}]::TIMETZ[2] AS t FROM tz",
    "a union": f"SELECT k, union_value(a := {E}) AS t FROM tz",
    "a list of structs of maps": f"SELECT k, [{{'m': MAP {{k: {E}}}}}] AS t FROM tz",
    "a struct of a list of lists": f"SELECT k, {{'l': [[{E}]]}} AS t FROM tz",
    "distinct values": f"SELECT DISTINCT {E} AS t FROM tz",
    "the greatest of a group": f"SELECT grp, max({E}) AS t FROM tz GROUP BY grp",
    "a stored moment": "SELECT k, CAST(moment AS TIMETZ) AS t FROM tz",
    "the time it is": "SELECT k, current_time AS t FROM tz",
    "the time it is, by the function": "SELECT k, get_current_time() AS t FROM tz",
    "moved to a zone": f"SELECT k, timezone('America/Los_Angeles', {E}) AS t FROM tz",
    "no value": "SELECT k, CAST(NULL AS TIMETZ) AS t FROM tz",
    "no row": f"SELECT k, {E} AS t FROM tz WHERE false",
    "out of a CTE": f"WITH x AS (SELECT k, {E} AS t FROM tz) SELECT * FROM x",
    "out of a join": f"SELECT a.k, CAST(b.s AS TIMETZ) AS t FROM tz AS a JOIN tz AS b ON a.k = b.k",
    "a subquery in the list": f"SELECT k, (SELECT max({E}) FROM tz) AS t FROM tz",
}


@pytest.fixture
def sup():
    """A table of two files with a row replaced (so a vector stands over
    it), the same rows in a table of one file, and two roles: one sees some
    rows, the other some columns."""
    name = f"timetz_{uuid.uuid4().hex[:10]}"
    SuperTable(name, ORG)
    writer = DataWriter(super_name=name, organization=ORG)
    moments = [dt.datetime(2024, 1, 15, 11, 0, tzinfo=UTC), dt.datetime(2024, 7, 15, 10, 0, tzinfo=UTC),
               dt.datetime(2024, 7, 15, 22, 30, tzinfo=UTC)]
    frame = pl.DataFrame({"k": [1, 2, 3], "s": TEXTS, "grp": ["a", "a", "b"],
                          "moment": pl.Series(moments, dtype=pl.Datetime("us", "UTC"))})
    writer.write(role_name=ADMIN, simple_name="tz", overwrite_columns=["k"], data=frame.head(2))
    writer.write(role_name=ADMIN, simple_name="tz", overwrite_columns=["k"],
                 data=pl.concat([frame.tail(1), frame.head(1)]))
    # and one no vector stands over: only such a table's reads are explained
    writer.write(role_name=ADMIN, simple_name="plain", overwrite_columns=[], data=frame)
    manager = RoleManager(super_name=name, organization=ORG, actor_role_name=ADMIN)
    manager.create_role({"role_name": "some_rows", "role": "reader", "tables": {"tz": {
        "columns": ["*"], "filters": [{"k": {"operation": "<=", "type": "value", "value": 2}}]}}})
    manager.create_role({"role_name": "some_columns", "role": "reader", "tables": {"tz": {
        "columns": ["k", "s", "grp", "moment"], "filters": ["*"]}}})
    return name


def _execute(sup, sql, role, **options):
    frame, status, message = DataReader(super_name=sup, organization=ORG, query=sql).execute(
        role_name=role, engine=engine.DUCKDB, **options)
    if str(status).endswith("OK"):
        return ("answered", frame.rows())
    assert frame.height == 0
    return ("refused", str(message))


def _stream(sup, sql, role):
    try:
        handle = DataReader(super_name=sup, organization=ORG, query=sql).stream(
            role_name=role, engine=engine.DUCKDB)
    except Exception as error:   # noqa: BLE001 - whatever it raises is the refusal
        return ("refused", str(error))
    try:
        table = pa.Table.from_batches(list(handle.batches()), schema=handle.schema)
        return ("answered", [tuple(row.values()) for row in table.to_pylist()])
    finally:
        handle.close()


def _query_sql(sup, sql, role):
    try:
        _columns, rows, _meta = query_sql(ORG, sup, sql, 100, engine.DUCKDB, role)
    except Exception as error:   # noqa: BLE001
        return ("refused", str(error))
    return ("answered", [tuple(row) for row in rows])


#: Every way the public reader returns a result.
READS = {
    "execute": lambda sup, sql, role: _execute(sup, sql, role),
    "execute, every file": lambda sup, sql, role: _execute(sup, sql, role, fullscan=True),
    "stream": _stream,
    "query_sql": _query_sql,
}
EVERY_READ = pytest.mark.parametrize("read", list(READS))


def _not_refused_for_the_offset(outcome) -> str:
    """Empty when *outcome* is the refusal; what it is otherwise."""
    kind, said = outcome
    if kind != "refused":
        return f"answered {said!r}"                           # was 12:00:00, three times
    if ("column 't' of the result contains a TIME WITH TIME ZONE" not in said
            or "cast the value to VARCHAR to preserve its offset" not in said):
        return f"refused with {said!r}"
    return ""


def _answered_or_refused_otherwise(sup, read, role, labels) -> dict:
    found = {label: _not_refused_for_the_offset(READS[read](sup, HOLDS[label], role)) for label in labels}
    return {f"{label}: {HOLDS[label]}": what for label, what in found.items() if what}


@EVERY_READ
def test_a_result_that_holds_one_is_refused(sup, read):
    assert _answered_or_refused_otherwise(sup, read, ADMIN, HOLDS) == {}


@EVERY_READ
def test_it_is_refused_to_a_role_as_to_the_administrator(sup, read):
    """A role with a row filter reads through a copy of its rows, on a
    database of its own: another way to the same result."""
    held = ["the top of a column", "a list", "distinct values", "a subquery in the list"]

    assert _answered_or_refused_otherwise(sup, read, "some_rows", held) == {}
    assert _answered_or_refused_otherwise(sup, read, "some_columns", held) == {}


@EVERY_READ
def test_it_is_refused_through_a_share_as_to_the_administrator(sup, read):
    """A share's row filter, kept in the table's snapshot (``_row_filter``),
    is read through a copy of its rows as a role's filter is."""
    catalog = RedisCatalog()
    leaf = catalog.get_leaf(ORG, sup, "tz")
    payload = dict(leaf["payload"])
    payload["_row_filter"] = "k <= 2"
    catalog.set_leaf_payload_cas(ORG, sup, "tz", payload, leaf["path"])
    assert _execute(sup, "SELECT k FROM tz ORDER BY k", ADMIN) == ("answered", [(1,), (2,)]), "the share's filter holds"

    held = ["the top of a column", "a list", "distinct values", "a subquery in the list"]
    assert _answered_or_refused_otherwise(sup, read, ADMIN, held) == {}


@EVERY_READ
def test_an_item_without_a_name_is_refused_under_the_name_duckdb_gives_it(sup, read):
    """An unnamed subquery in the list is read on a database of its own, over
    the caller's own text."""
    kind, said = READS[read](sup, f"SELECT (SELECT {E} FROM tz WHERE k = 1)", ADMIN)

    assert kind == "refused", said
    assert "of the result contains a TIME WITH TIME ZONE" in said and "VARCHAR" in said


@EVERY_READ
def test_it_is_refused_where_the_table_is_copied_before_it_is_read(sup, read, monkeypatch):
    replaced = dataclasses.replace(real_settings, SUPERTABLE_DUCKDB_MATERIALIZE="table")
    monkeypatch.setattr(engine_common, "settings", replaced)
    monkeypatch.setattr(engine_duckdb, "settings", replaced)
    engine_duckdb.reset_shared_duckdb_state()
    try:
        assert _answered_or_refused_otherwise(
            sup, read, ADMIN, ["the top of a column", "a struct", "distinct values"]) == {}
    finally:
        engine_duckdb.reset_shared_duckdb_state()


@EVERY_READ
def test_a_query_that_only_uses_one_is_answered(sup, read):
    """And the text of each value keeps the offset the result would lose."""
    def answer(sql, role=ADMIN):
        kind, rows = READS[read](sup, sql, role)
        assert kind == "answered", f"{rows} :: {sql}"
        return rows

    assert answer(f"SELECT k, CAST({E} AS VARCHAR) AS t FROM tz ORDER BY k") == [
        (1, "12:00:00+02"), (2, "12:00:00+00"), (3, "12:00:00-15:59:59")]
    assert answer(f"SELECT count(DISTINCT {E}) AS n FROM tz") == [(3,)]
    # 10:00, 12:00 and 03:59:59 of the next day in UTC: two of them are after 11:00
    assert answer(f"SELECT k FROM tz WHERE {E} > TIMETZ '11:00:00+00' ORDER BY k") == [(2,), (3,)]
    assert answer(f"SELECT k, [CAST({E} AS VARCHAR)] AS t FROM tz ORDER BY k", "some_rows") == [
        (1, ["12:00:00+02"]), (2, ["12:00:00+00"])]
    assert answer(f"SELECT k, CAST({E} AS TIME) AS t FROM tz WHERE k = 3") == [(3, dt.time(12, 0))], (
        "a time of day without an offset is a result as before: the query itself took the offset off")


def test_a_refusal_leaves_the_reader_as_it_was(sup):
    """The database the refused read ran on is handed back: the reads after
    it are answered, and refused again."""
    for _again in range(3):
        for read in READS:
            assert _answered_or_refused_otherwise(sup, read, ADMIN, ["a list"]) == {}
        assert _execute(sup, "SELECT k FROM tz ORDER BY k", ADMIN) == ("answered", [(1,), (2,), (3,)])
        assert _execute(sup, "SELECT k FROM tz ORDER BY k", "some_rows") == ("answered", [(1,), (2,)])


def test_an_explanation_of_such_a_query_is_a_plan_and_is_returned(sup):
    """Its result is the plan's text; no time of day is in it."""
    kind, rows = _execute(sup, f"EXPLAIN SELECT k, {E} AS t FROM plain", ADMIN)

    assert kind == "answered" and rows, rows
    assert _not_refused_for_the_offset(_execute(sup, f"SELECT k, {E} AS t FROM plain", ADMIN)) == ""

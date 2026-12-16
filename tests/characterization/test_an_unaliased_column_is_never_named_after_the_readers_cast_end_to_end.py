"""
A column without an alias is called what the query writes, or the read is
refused.

DuckDB names a column without an alias after its expression, as it writes the
expression of the statement it runs.  In a session that is not in UTC the
reader writes a cast into a quantified comparison of a zoned column with a
DATE or a timestamp without a zone (``ts IN (SELECT DATE '2024-03-31')``),
because DuckDB 1.5.5 compares the two in UTC.  Where the comparison stands in
a column without an alias, that cast was in the column's name:

    (ts = ANY(SELECT CAST(v AS "TIMESTAMP WITH TIME ZONE") FROM (SELECT
     CAST('2024-03-31' AS "DATE")) AS __st_0ed384fd89c7(v)))

where DuckDB calls it ``(ts = ANY(SELECT CAST('2024-03-31' AS "DATE")))``.
The name held a marker that is another one in every process, and the column of
one query had another name in Budapest than in UTC.  Read by name it was not
found: ``UNION ALL BY NAME`` with the same column of another table gave three
columns where the query has two, the values of each side in one and NULL in
the other.

The implicit name comes from DuckDB before the cast. Values are the
session-zone comparison, including the NULL and both arms of UNION BY NAME.
"""
from __future__ import annotations

import datetime as dt
import uuid
from zoneinfo import ZoneInfo

import duckdb
import polars as pl
import pytest

from supertable.data_reader import DataReader, engine, query_sql
from supertable.data_writer import DataWriter
from supertable.super_table import SuperTable
from tests.characterization.engine_zone import engine_in, the_engine_is_given_back  # noqa: F401
from tests.characterization.raw_files_oracle import ORG

ADMIN = "superadmin"
T = dt.datetime
DAY = dt.date(2024, 3, 31)
ZONES = ["Europe/Budapest", "America/Los_Angeles"]

pytestmark = pytest.mark.usefixtures("the_engine_is_given_back")


def lake_of(zone: str):
    """``z``: local midnight of the day, UTC midnight of it, and no time;
    ``n``: the same wall time without a zone."""
    sup = f"never_named_{uuid.uuid4().hex[:10]}"
    SuperTable(sup, ORG)
    local = T(2024, 3, 31, tzinfo=ZoneInfo(zone)).astimezone(dt.timezone.utc)
    utc = T(2024, 3, 31, tzinfo=dt.timezone.utc)
    writer = DataWriter(sup, ORG)
    writer.write(ADMIN, "z", pl.DataFrame({
        "id": [1, 2, 3], "ts": pl.Series([local, utc, None], dtype=pl.Datetime("us", "UTC"))}), [])
    writer.write(ADMIN, "n", pl.DataFrame({
        "id": [11, 12], "ts": [T(2024, 3, 31), T(2024, 4, 1)]}), [])
    at_midnight = {1: True, 2: local == utc, 3: None}
    return sup, at_midnight


def named_by_duckdb(sql: str) -> list:
    """What plain DuckDB calls the columns of *sql*: a name does not depend
    on the rows, nor on the zone."""
    con = duckdb.connect()
    con.execute("CREATE TABLE z (id BIGINT, ts TIMESTAMPTZ)")
    con.execute("CREATE TABLE n (id BIGINT, ts TIMESTAMP)")
    return [column[0] for column in con.execute(sql).description]


def answers_of(sup: str, sql: str) -> dict:
    """What each route answers: names and rows, or the error."""
    got = {}
    for fullscan in (False, True):
        frame, status, message = DataReader(sup, ORG, sql).execute(ADMIN, engine=engine.DUCKDB, fullscan=fullscan)
        got[f"execute fullscan={fullscan}"] = (
            (frame.columns, frame.rows()) if str(status).endswith("OK") else message)
    try:
        with DataReader(sup, ORG, sql).stream(ADMIN, engine=engine.DUCKDB) as handle:
            rows = [tuple(row.values()) for batch in handle.batches() for row in batch.to_pylist()]
            got["stream"] = (handle.schema.names, rows)
    except RuntimeError as refused:
        got["stream"] = str(refused)
    try:
        columns, rows, _ = query_sql(ORG, sup, sql, 1000, engine.DUCKDB, ADMIN)
        got["query_sql"] = (list(columns), [tuple(row) for row in rows])
    except RuntimeError as refused:
        got["query_sql"] = str(refused)
    return got


IN_DAY = "ts IN (SELECT DATE '2024-03-31')"

#: Columns without an alias the reader's cast would be written into, and the
#: queries that read such a column by its name.
NAMED_AFTER_THE_COMPARISON = [
    f"SELECT id, {IN_DAY} FROM z ORDER BY id",
    "SELECT id, ts NOT IN (SELECT DATE '2024-04-01') FROM z ORDER BY id",
    f"SELECT id, CASE WHEN {IN_DAY} THEN 1 ELSE 0 END FROM z ORDER BY id",
    f"SELECT * FROM (SELECT id, {IN_DAY} FROM z) ORDER BY id",
    f"WITH c AS (SELECT id, {IN_DAY} FROM z) SELECT * FROM c ORDER BY id",
    f"SELECT id, {IN_DAY} FROM z UNION ALL BY NAME SELECT id, {IN_DAY} FROM n ORDER BY id",
    f"SELECT id, {IN_DAY} FROM z UNION ALL SELECT id, true FROM n ORDER BY id",
]


@pytest.mark.parametrize("zone", ZONES)
@pytest.mark.parametrize("sql", NAMED_AFTER_THE_COMPARISON)
def test_an_implicit_name_is_the_one_duckdb_gives_the_original_query(monkeypatch, zone, sql):
    sup, at_midnight = lake_of(zone)
    engine_in(monkeypatch, zone)
    names = named_by_duckdb(sql)
    rows = list(at_midnight.items())
    if "NOT IN" in sql:
        rows = [(1, True), (2, True), (3, None)]
    elif "CASE WHEN" in sql:
        rows = [(1, 1), (2, 0), (3, 0)]
    if "UNION" in sql:
        rows += [(11, True), (12, "BY NAME" not in sql)]
    for route, answer in answers_of(sup, sql).items():
        assert answer == (names, rows), (route, answer)


@pytest.mark.parametrize("zone", ZONES)
def test_a_column_is_answered_under_the_name_the_query_writes(monkeypatch, zone):
    sup, at_midnight = lake_of(zone)
    engine_in(monkeypatch, zone)
    column = [(key, at_midnight[key]) for key in (1, 2, 3)]
    for sql, rows in (
        # SQL alias() must see the expression itself even under a cast.
        (f"SELECT id, alias({IN_DAY}) FROM z ORDER BY id", [(k, "SUBQUERY") for k in (1, 2, 3)]),
        (f"SELECT id, alias({IN_DAY})::VARCHAR FROM z ORDER BY id", [(k, "SUBQUERY") for k in (1, 2, 3)]),
        # An explicit name and an explicit cast.
        (f"SELECT id, {IN_DAY} AS m FROM z ORDER BY id", column),
        ("SELECT id, ts IN (SELECT CAST(DATE '2024-03-31' AS TIMESTAMPTZ)) FROM z ORDER BY id", column),
        # A column whose name nobody sees: the branch of a UNION that does
        # not name it, the one column of a subquery in an expression.
        (f"SELECT 0 AS id, NULL::BOOLEAN AS m WHERE false UNION ALL SELECT id, {IN_DAY} FROM z ORDER BY id", column),
        (f"SELECT id FROM n WHERE EXISTS (SELECT {IN_DAY} FROM z) ORDER BY id", [(11,), (12,)]),
        # A column of a subquery or a CTE that the query around it does not
        # read by its name (no star, no #2, no row of it as a whole): its
        # value orders and counts, compared in the session's zone.
        (f"SELECT q.id FROM (SELECT id, {IN_DAY} FROM z ORDER BY 2 DESC NULLS LAST, id LIMIT 1) q", [(1,)]),
        (f"SELECT count(*) AS n FROM (SELECT {IN_DAY} FROM z WHERE id = 1 UNION SELECT true) q", [(1,)]),
        (f"WITH c AS (SELECT {IN_DAY} FROM z WHERE id = 1 UNION SELECT true) SELECT count(*) AS n FROM c", [(1,)]),
        # Names the rewrite does not touch, and alias(), to which a subquery
        # is SUBQUERY whatever is written in it.
        (f"SELECT id, upper(alias({IN_DAY})) AS called FROM z ORDER BY id", [(key, "SUBQUERY") for key in (1, 2, 3)]),
        (f"SELECT id, ts > TIMESTAMPTZ '2024-03-01 00:00:00+00' FROM z WHERE {IN_DAY} ORDER BY id",
         [(key, True) for key in (1, 2) if at_midnight[key]]),
    ):
        names = named_by_duckdb(sql)
        for route, answer in answers_of(sup, sql).items():
            assert answer == (names, rows), (route, sql, answer)


def test_in_utc_the_same_columns_are_answered_and_named_as_duckdb_names_them(monkeypatch):
    sup, at_midnight = lake_of("UTC")
    engine_in(monkeypatch, "UTC")
    assert at_midnight == {1: True, 2: True, 3: None}
    sql = f"SELECT id, {IN_DAY} FROM z ORDER BY id"
    for route, answer in answers_of(sup, sql).items():
        assert answer == (named_by_duckdb(sql), [(1, True), (2, True), (3, None)]), (route, answer)
    by_name = f"SELECT id, {IN_DAY} FROM z UNION ALL BY NAME SELECT id, {IN_DAY} FROM n ORDER BY id"
    for route, answer in answers_of(sup, by_name).items():
        assert answer == (named_by_duckdb(by_name),
                          [(1, True), (2, True), (3, None), (11, True), (12, False)]), (route, answer)

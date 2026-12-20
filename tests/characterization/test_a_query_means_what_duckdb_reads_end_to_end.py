"""
A query is answered as DuckDB reads it.

The engine is sent a query with its tables replaced by the views the reader
built.  What it was sent until 3.5.9 was SQLGlot's writing of SQLGlot's
reading of the query, and that writing is not always the query:

    d + INTERVAL 1 QUARTER       became  d + (90 * INTERVAL '1' DAY)
    code ~ 'abc'                 became  REGEXP_MATCHES(code, 'abc')   (any part)
    list_sort(l, 'DESC')         became  ARRAY_SORT(l)                 (ascending)
    (n)!                         became  NOT (n)
    n::INT8                      became  CAST(n AS TINYINT)
    MAP {n: code}                became  MAP {'n': code}

Each ran and answered, and a pruned read and a full scan answered alike, so
nothing that compares the two could see it.  The statement is DuckDB's own
writing of DuckDB's own reading now (``supertable.utils.engine_reading``).

Here the real writer and reader run over the hermetic fake Redis, on a table
with a deletion vector, and every answer is held against plain DuckDB reading
the same text over the table's files (``raw_files_oracle``).  The row bound
of ``query_sql`` is here too: it used to be put on the query by writing the
whole query out again, the same way.
"""
from __future__ import annotations

import datetime as dt
import uuid

import duckdb
import polars as pl
import pytest

from supertable.data_reader import DataReader, _json_transport_value, engine, query_sql
from supertable.data_writer import DataWriter
from supertable.super_table import SuperTable
from tests.characterization.raw_files_oracle import (
    ORG, names_of, oracle, pins_its_order, rows_of,
)

ROLE = "superadmin"


@pytest.fixture
def lake():
    sup = f"means_{uuid.uuid4().hex[:10]}"
    SuperTable(sup, ORG)
    writer = DataWriter(super_name=sup, organization=ORG)
    writer.write(role_name=ROLE, simple_name="ev", overwrite_columns=["k"], data=pl.DataFrame({
        "k": [1, 2, 3, 4],
        "d": [dt.date(2024, 1, 31), dt.date(2023, 11, 30), dt.date(2024, 2, 29), dt.date(2020, 12, 31)],
        "ts": [dt.datetime(2024, 1, 31, 23, 59, 58), dt.datetime(2023, 11, 30, 1, 2, 3),
               dt.datetime(2024, 2, 29, 12), dt.datetime(2020, 12, 31)],
        "code": ["abc", "xabcx", "ABC", "b"],
        "n": [3, 4, 5, 2],
        "lst": [[3, 1, 2], [5, 9], [1], [2, 8, 4]],
        "f": [1000.0, 2.5, 1000.0, 0.0],
        "flag": [True, False, None, True],
    }))
    writer.write(role_name=ROLE, simple_name="ev", overwrite_columns=["k"], data=pl.DataFrame({
        "k": [5], "d": [dt.date(2025, 5, 31)], "ts": [dt.datetime(2025, 5, 31, 8)],
        "code": ["zabc"], "n": [6], "lst": [[7, 6]], "f": [0.5], "flag": [False]}))
    writer.write(role_name=ROLE, simple_name="ev", overwrite_columns=["k"],
                 data=pl.DataFrame({"k": [4]}), delete_only=True)
    return sup


def read(sup, sql, fullscan=False):
    frame, status, message = DataReader(super_name=sup, organization=ORG, query=sql).execute(
        role_name=ROLE, engine=engine.DUCKDB, fullscan=fullscan)
    assert str(status).endswith("OK"), f"{message} :: {sql}"
    return frame


#: Each of these answered otherwise, or raised.
CHANGED = [
    "SELECT k, d + INTERVAL 1 QUARTER AS next_quarter FROM ev ORDER BY k",
    "SELECT k FROM ev WHERE d + INTERVAL 1 QUARTER >= DATE '2024-05-30' ORDER BY k",
    "SELECT time_bucket(INTERVAL 1 QUARTER, ts) AS q, COUNT(*) AS c FROM ev GROUP BY 1 ORDER BY 1",
    "SELECT k FROM ev WHERE code ~ 'abc' ORDER BY k",
    "SELECT k, code ~ 'b' AS is_b FROM ev ORDER BY k",
    "SELECT k, list_sort(lst, 'DESC') AS top FROM ev ORDER BY k",
    "SELECT k, list_sort(lst, 'DESC')[1] AS largest FROM ev ORDER BY k",
    "SELECT k, (n::INT)! AS factorial FROM ev ORDER BY k",
    "SELECT k, MAP {n: code}[n] AS by_key FROM ev ORDER BY k",
    "SELECT k, n::INT8 * 100 AS cents FROM ev ORDER BY k",
    "SELECT k, typeof(n::INT8) AS t FROM ev ORDER BY k",
    "SELECT k, regexp_extract_all(code, 'B', 0, 'i') AS found FROM ev ORDER BY k",
    "SELECT k, code.upper() AS upper_code FROM ev ORDER BY k",
]

#: Written otherwise by SQLGlot, to the same effect: these have to stay right.
EVERYDAY = [
    "SELECT k, d FROM ev ORDER BY d DESC NULLS LAST, k",
    "SELECT k FROM ev WHERE flag IS NOT NULL AND flag IS TRUE ORDER BY k",
    "SELECT k, d + INTERVAL 1 MONTH AS m, date_trunc('month', d) AS t FROM ev ORDER BY k",
    "SELECT k, date_diff('day', d, DATE '2025-01-01') AS days FROM ev ORDER BY k",
    "SELECT string_agg(code, ',' ORDER BY k) AS codes, SUM(n) AS total FROM ev",
    "SELECT k, f = 1e3 AS big, typeof(1e3) AS t, typeof(1.) AS u FROM ev ORDER BY k",
    "SELECT k, list_transform(lst, x -> x * 2) AS doubled FROM ev ORDER BY k",
    "WITH big AS (SELECT * FROM ev WHERE n > 3) SELECT a.k, b.code FROM big a JOIN ev b ON a.k = b.k ORDER BY a.k",
    "SELECT k FROM ev WHERE k >= 2 AND d < DATE '2025-01-01' AND code IN ('abc', 'ABC', 'xabcx') ORDER BY k",
    "SELECT k, row_number() OVER (PARTITION BY flag ORDER BY n DESC NULLS FIRST) AS rn FROM ev QUALIFY rn = 1 ORDER BY k",
]

#: No alias: the column is named by DuckDB, after the expression.
UNNAMED = [
    "SELECT count(*), max(n) - min(n) FROM ev",
    "SELECT k, n IS NOT NULL, k + 1, lst[1], upper(code), code ~ 'b' FROM ev ORDER BY k",
]


@pytest.mark.parametrize("sql", CHANGED + EVERYDAY + UNNAMED)
def test_the_reader_answers_as_duckdb_does_over_the_tables_files(lake, sql):
    expected = oracle(lake, ["ev"]).execute(sql)
    ordered = pins_its_order(sql)
    for fullscan in (False, True):
        frame = read(lake, sql, fullscan=fullscan)
        assert rows_of(frame, ordered) == rows_of(expected.execute(sql), ordered)
        assert names_of(frame) == names_of(expected)


@pytest.mark.parametrize("sql", [
    "SELECT COLUMNS('^k$|10, 2') FROM (SELECT k, (SELECT max(n) FROM ev)::DECIMAL(10, 2) FROM ev) s ORDER BY k",
    "SELECT alias((SELECT max(n) FROM ev)) FROM ev ORDER BY k",
    'SELECT k, (SELECT max(n) FROM ev) FROM (SELECT k, n AS "(SELECT max(n) FROM ev)" FROM ev) s '
    'ORDER BY "(SELECT max(n) FROM ev)" DESC, k',
    "SELECT k, (SELECT max(n) * 1e400 FROM ev) FROM ev ORDER BY k",
    "SELECT k, (SELECT max(n) FROM ev WHERE d >= DATE '2024-01-01') FROM ev ORDER BY k",
    "SELECT k, (SELECT max(n) FROM ev)::DOUBLE AS stated FROM ev ORDER BY k",
    "SELECT m FROM (SELECT (SELECT max(n) FROM ev) AS m) q",
])
def test_implicit_subquery_projections_keep_names_and_binding_on_each_route(lake, sql):
    expected = oracle(lake, ["ev"]).execute(sql)
    columns = names_of(expected)
    rows = expected.fetchall()
    for fullscan in (False, True):
        frame = read(lake, sql, fullscan=fullscan)
        assert frame.columns == columns
        assert frame.rows() == rows
    with DataReader(lake, ORG, sql).stream(ROLE, engine=engine.DUCKDB) as handle:
        assert handle.schema.names == columns
        assert [tuple(row.values()) for batch in handle.batches() for row in batch.to_pylist()] == rows
    transport_rows = [
        tuple(_json_transport_value(value) for value in row) for row in rows[:1]
    ]
    assert bounded(lake, sql, 1) == (columns, transport_rows)


def test_an_unbound_overflow_literal_keeps_its_name_or_refuses_the_rewrite(lake):
    sql = "SELECT * FROM (SELECT k, 1e400 FROM ev) q ORDER BY k"
    expected = oracle(lake, ["ev"]).execute(sql)
    frame, status, message = DataReader(lake, ORG, sql).execute(ROLE, engine=engine.DUCKDB)
    if str(status).endswith("OK"):
        assert frame.columns == names_of(expected)
        assert frame.rows() == expected.fetchall()
    else:
        assert str(status).endswith("ERROR") and "keeping its name" in message


def test_implicit_subquery_projection_does_not_create_an_order_by_alias(lake):
    sql = 'SELECT (SELECT max(n) FROM ev) FROM ev ORDER BY "(SELECT max(n) FROM ev)"'
    with pytest.raises(duckdb.BinderException):
        oracle(lake, ["ev"]).execute(sql)
    _, status, message = DataReader(lake, ORG, sql).execute(ROLE, engine=engine.DUCKDB)
    assert str(status).endswith("ERROR")
    assert "(SELECT max(n) FROM ev)" in message


@pytest.mark.parametrize("sql", [
    "SELECT k, 'a' 'b' AS r FROM ev",
    "SELECT k, ts + INTERVAL 1.5 DAY AS r FROM ev",
])
def test_a_query_duckdb_cannot_read_is_refused_and_says_so(lake, sql):
    """SQLGlot read these and wrote something DuckDB ran.  There is no
    reading of DuckDB's to answer by, so there is no answer."""
    frame, status, message = DataReader(super_name=lake, organization=ORG, query=sql).execute(
        role_name=ROLE, engine=engine.DUCKDB)
    assert str(status).endswith("ERROR") and frame.height == 0
    assert "DuckDB cannot read this query" in message


# --------------------------------------------------------------------------
# The row bound of query_sql
# --------------------------------------------------------------------------

def bounded(sup, sql, limit):
    columns, rows, _meta = query_sql(ORG, sup, sql, limit, engine.DUCKDB, ROLE)
    return columns, [tuple(row) for row in rows]


@pytest.mark.parametrize("sql", CHANGED[:3] + [CHANGED[5], CHANGED[7], EVERYDAY[0]])
def test_a_bounded_query_means_what_it_meant(lake, sql):
    """The bound is put on the statement the engine runs.  It was put on the
    query by writing the whole query out again, so every query without a
    small enough LIMIT of its own was changed before it was read."""
    expected = oracle(lake, ["ev"])
    columns, rows = bounded(lake, sql, 100_000)
    assert [tuple(row) for row in rows_of(expected.execute(sql), ordered=True)] == [
        tuple(row) for row in rows_of(pl.DataFrame(rows, schema=columns, orient="row"), ordered=True)]
    assert columns == names_of(expected)


@pytest.mark.parametrize("sql,limit,keys", [
    ("SELECT k FROM ev ORDER BY k", 2, [1, 2]),
    ("SELECT k FROM ev ORDER BY k LIMIT 3", 2, [1, 2]),
    ("SELECT k FROM ev ORDER BY k LIMIT 1", 2, [1]),
    ("SELECT k FROM ev ORDER BY k DESC FETCH FIRST 3 ROWS ONLY", 2, [5, 3]),
    ("SELECT k FROM ev ORDER BY k OFFSET 1", 2, [2, 3]),
    ("SELECT k FROM ev ORDER BY k LIMIT ALL", 3, [1, 2, 3]),
    ("SELECT k FROM ev WHERE n > 3 UNION ALL SELECT k + 10 FROM ev ORDER BY 1", 3, [2, 3, 5]),
])
def test_the_bound_holds_and_a_smaller_one_of_the_querys_own_stands(lake, sql, limit, keys):
    assert [row[0] for row in bounded(lake, sql, limit)[1]] == keys


def test_a_bound_that_is_not_a_number_of_rows_is_refused(lake):
    """``LIMIT 1 + 1`` was replaced with the bound and returned every row."""
    with pytest.raises(RuntimeError, match="not a plain number of rows"):
        bounded(lake, "SELECT k FROM ev ORDER BY k LIMIT 1 + 1", 100)
    # without a bound the query's own is the engine's to read
    assert rows_of(read(lake, "SELECT k FROM ev ORDER BY k LIMIT 1 + 1"), True) == [(1,), (2,)]


def test_explain_and_show_stats_take_no_bound(lake):
    DataWriter(super_name=lake, organization=ORG).write(
        role_name=ROLE, simple_name="explainable", overwrite_columns=[],
        data=pl.DataFrame({"k": [1, 2]}),
    )
    columns, rows = bounded(lake, "EXPLAIN SELECT k FROM explainable", 1)
    assert rows and "LIMIT" not in " ".join(str(v) for row in rows for v in row).upper().replace("STREAMING_LIMIT", "")
    columns, rows = bounded(lake, f"SHOW STATS {lake}.ev", 1)
    assert "column_name" in columns and len(rows) > 1


def test_show_stats_through_query_sql_is_not_row_capped(lake):
    columns, rows, metadata = query_sql(
        ORG, lake, "SHOW STATS ev", 1, engine.DUCKDB, ROLE,
    )
    assert "file_path" in columns
    assert len(rows) > 1  # SHOW STATS is diagnostic, not a capped SELECT.
    assert [item["name"] for item in metadata] == columns
    assert all(item["nullable"] is True for item in metadata)

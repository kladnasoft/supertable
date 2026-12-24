"""
A comparison that is IS DISTINCT FROM, beside an OR, is decided on the value
read and not from a column's bounds.

DuckDB (1.5.5) hands an OR of comparisons of one column with constants down
to the scan as one filter, and the scan leaves out every file, row group and
table segment whose least and greatest value of the column pass none of
them.  ``c IS DISTINCT FROM 5`` is handed down that way too, and a NULL
passes it, of which the bounds say nothing:

    -- one file holding (k=1, c=NULL), (k=2, c=5)
    WHERE c IS DISTINCT FROM 5 OR c > 6        nothing      (row 1 is right)

    -- a second file written before the column existed (k=3), a third (k=4, c=7)
    WHERE c IS DISTINCT FROM 5 OR c = 5        1, 2, 4      (every row is right)

A table in memory answers the same.  ``IS NOT TRUE`` and ``IS NOT FALSE`` are
such comparisons to DuckDB, and the OR may stand in a subquery, a join's ON,
a HAVING, or be put together from a column of a subquery.  Under a NOT IN the
lost rows of the subquery are rows too many of the query.

The reader shows such a read every column through an expression of its own
value (``engine_common.files_read``): the filter is then no comparison of a
column, and is decided row by row.  Which tables of a read are is
``_aliases_decided_as_read``: every one when the query holds such a
comparison, else the one whose row filter (of a role or of a share) holds
one (``engine_reading`` says what it asks of the statement).  A role's
filtered rows are a table, so a query that holds one reads them through a
view that shows them the same way; another query reads them as it did.

Held here:

  * plain DuckDB still decides it wrongly, over a file and over a table (the
    day it does not, the first test fails and says what can go);
  * which reads, and which tables of a read, are shown their columns that
    way, and that no other is;
  * the engine, from the statement to the rows: a view, a table
    (``SUPERTABLE_DUCKDB_MATERIALIZE=table``), a role's columns, a role's
    rows, a role's filter that is such a condition, and nothing left on the
    connection.

Every test but the first fails on a5c33c3; the first holds on any version of
the reader and is about DuckDB alone.

``tests/characterization`` holds the reader against real tables.
"""
from __future__ import annotations

import dataclasses
import os
import re
from types import SimpleNamespace

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

os.environ.setdefault("SUPERTABLE_ORGANIZATION", "test_org")
os.environ.setdefault("SUPERTABLE_SUPERUSER_TOKEN", "test_token")

import supertable.engine.duckdb as engine_duckdb  # noqa: E402
import supertable.engine.engine_common as ec  # noqa: E402
from supertable.config.settings import settings as real_settings  # noqa: E402
from supertable.data_classes import RbacViewDef, Reflection, SuperSnapshot  # noqa: E402
from supertable.engine.duckdb import DuckDBEngine  # noqa: E402
from supertable.engine.engine_config import EngineRuntimeConfig  # noqa: E402
from supertable.utils import engine_reading  # noqa: E402
from supertable.utils.sql_parser import SQLParser  # noqa: E402

#: (k, c, b): the rows of the three files.  The second file has no ``c`` and
#: no ``b``: it was written before the columns existed.
FIRST = [(1, None, None), (2, 5, True)]
SECOND = [(3, None, None)]
THIRD = [(4, 7, False)]


def write(path, rows, columns=("k", "c", "b"), rowid_from=1) -> str:
    types = {"k": pa.int64(), "c": pa.int64(), "b": pa.bool_()}
    held = {name: pa.array([row[position] for row in rows], types[name])
            for position, name in enumerate(("k", "c", "b")) if name in columns}
    held["__rowid__"] = pa.array(range(rowid_from, rowid_from + len(rows)), pa.int64())
    held["__timestamp__"] = pa.array([0] * len(rows), pa.int64())
    pq.write_table(pa.table(held), str(path))
    return str(path)


def one_file(tmp_path):
    return [write(tmp_path / "first.parquet", FIRST)]


def three_files(tmp_path):
    return [write(tmp_path / "first.parquet", FIRST),
            write(tmp_path / "second.parquet", SECOND, columns=("k",), rowid_from=3),
            write(tmp_path / "third.parquet", THIRD, rowid_from=4)]


# SQL's three values, in Python: what each condition holds for.
def OR(*values):
    if any(v is True for v in values):
        return True
    return None if any(v is None for v in values) else False


def AND(*values):
    if any(v is False for v in values):
        return False
    return None if any(v is None for v in values) else True


def compared(op, a, b):
    if a is None or b is None:
        return None
    return {"=": a == b, ">": a > b, "<=": a <= b}[op]


#: condition -> what it gives for (k, c, b)
CONDITIONS = {
    "(c IS DISTINCT FROM 5) OR (c > 6)": lambda k, c, b: OR(c != 5, compared(">", c, 6)),
    "(c IS DISTINCT FROM 5) OR (c = 5)": lambda k, c, b: OR(c != 5, compared("=", c, 5)),
    "NOT (c IS NOT DISTINCT FROM 5) OR (c > 6)": lambda k, c, b: OR(c != 5, compared(">", c, 6)),
    "(5 IS DISTINCT FROM c) OR (6 < c)": lambda k, c, b: OR(c != 5, compared(">", c, 6)),
    "c IS DISTINCT FROM 5 OR c IS DISTINCT FROM 7": lambda k, c, b: OR(c != 5, c != 7),
    "((c IS DISTINCT FROM 5) OR (c > 6)) AND k > 0": lambda k, c, b: AND(OR(c != 5, compared(">", c, 6)), k > 0),
    "(c IS DISTINCT FROM 5) OR (c > 6 AND k > 0)": lambda k, c, b: OR(c != 5, AND(compared(">", c, 6), k > 0)),
    "(c IS DISTINCT FROM 2 + 3) OR (c > 6)": lambda k, c, b: OR(c != 5, compared(">", c, 6)),
    "(b IS NOT TRUE) OR (b = false)": lambda k, c, b: OR(b is not True, compared("=", b, False)),
    "(b IS NOT FALSE) OR (b = false)": lambda k, c, b: OR(b is not False, compared("=", b, False)),
}


def held_for(condition, rows):
    return sorted(k for k, c, b in rows if CONDITIONS[condition](k, c, b) is True)


# ---------------------------------------------------------------------------
# 1. DuckDB itself
# ---------------------------------------------------------------------------

def test_duckdb_decides_a_distinct_beside_an_or_from_bounds(tmp_path):
    """The bug, in DuckDB alone: no view of the reader's.  Four shapes, each
    wrong on 1.5.5: one file; files of which one lacks the column; a table
    in memory; a WITH query used twice, whose uses DuckDB ORs together
    (there turning ``filter_pushdown`` off does not help).

    This test FAILS the day DuckDB answers every shape right, and names
    them.  That is its purpose: the guard can go then
    (``engine_reading._distinct_beside_or`` and
    ``condition_holds_distinct_beside_or``, ``SQLParser.distinct_beside_or``,
    ``duckdb._query_decides_distinct_as_read`` and
    ``duckdb._aliases_decided_as_read`` and their uses), and this file
    with it, once the version that answers right is the oldest one the
    library runs on.  While one shape is still wrong it passes: the guard
    is still needed.
    """
    files = [write(tmp_path / "first.parquet", FIRST),
             write(tmp_path / "second.parquet", SECOND, columns=("k",), rowid_from=3),
             write(tmp_path / "third.parquet", THIRD, rowid_from=4)]
    listed = ", ".join(f"'{path}'" for path in files)
    every_file = f"read_parquet([{listed}], union_by_name=true)"
    con = duckdb.connect()
    con.execute(f"CREATE TABLE held AS SELECT * FROM read_parquet('{files[0]}')")
    shapes = {
        "one Parquet file": f"SELECT k FROM read_parquet('{files[0]}') WHERE c IS DISTINCT FROM 5 OR c > 6",
        "Parquet files, one without the column":
            f"SELECT k FROM {every_file} WHERE c IS DISTINCT FROM 5 OR c = 5",
        "a table": "SELECT k FROM held WHERE c IS DISTINCT FROM 5 OR c > 6",
        "a WITH query used twice":
            f"WITH m AS (SELECT * FROM {every_file}) SELECT k FROM m WHERE c IS DISTINCT FROM 5 "
            "UNION ALL SELECT k FROM m WHERE c > 6",
    }
    every_optimizer = ",".join(name for (name,) in con.execute("SELECT name FROM duckdb_optimizers()").fetchall())
    right = {}
    for shape, asked in shapes.items():
        con.execute(f"SET disabled_optimizers = '{every_optimizer}'")
        meant = sorted(con.execute(asked).fetchall())
        con.execute("SET disabled_optimizers = ''")
        assert meant == {"one Parquet file": [(1,)], "a table": [(1,)],
                         "Parquet files, one without the column": [(1,), (2,), (3,), (4,)],
                         "a WITH query used twice": [(1,), (3,), (4,), (4,)]}[shape], shape
        right[shape] = sorted(con.execute(asked).fetchall()) == meant
    assert not all(right.values()), (
        f"DuckDB {duckdb.__version__} answers every shape right ({', '.join(right)}): the bug the "
        "reader works around (N38) is gone from this version.  See this test's text for what can be removed."
    )


# ---------------------------------------------------------------------------
# 2. Which reads are shown their columns that way
# ---------------------------------------------------------------------------

def decided(sql, filters=None) -> set:
    """The aliases of *sql* whose every column is shown through the
    expression; *filters* are the row filters of a role or a share, by alias."""
    parser = SQLParser("lake", sql, "duckdb")
    aliases = [table.alias for table in parser.get_table_tuples()]
    reflection = Reflection("LOCAL", 0, 1, [SuperSnapshot("lake", "t", 1, files=["a.parquet"]),
                                            SuperSnapshot("lake", "u", 1, files=["b.parquet"])],
                            rbac_views={alias: RbacViewDef(where_clause=text)
                                        for alias, text in (filters or {}).items()})
    from supertable.engine.duckdb import _aliases_decided_as_read
    return _aliases_decided_as_read(reflection, parser, aliases)


@pytest.mark.parametrize("sql,aliases", [
    ("SELECT k FROM t WHERE c IS DISTINCT FROM 5 OR c > 6", {"t"}),
    ("SELECT k FROM t WHERE NOT (c IS NOT DISTINCT FROM 5) OR c > 6", {"t"}),
    ("SELECT k FROM t WHERE b IS NOT TRUE OR b = false", {"t"}),
    ("SELECT k FROM (SELECT k, c, (c IS DISTINCT FROM 5) AS f FROM t) WHERE f OR c > 6", {"t"}),
    ("SELECT k FROM t WHERE k NOT IN (SELECT k FROM t WHERE c IS DISTINCT FROM 5 OR c > 6)", {"t"}),
    # every table of the query: which column the comparison is of is not asked
    ("SELECT t.k FROM t JOIN u ON t.k = u.k WHERE t.c IS DISTINCT FROM 5 OR t.c > 6", {"t", "u"}),
])
def test_a_query_with_such_a_comparison_and_an_or(sql, aliases):
    assert decided(sql) == aliases


@pytest.mark.parametrize("sql", [
    "SELECT k FROM t",
    "SELECT k FROM t WHERE c = 5 OR c > 6",
    "SELECT k FROM t WHERE c IS DISTINCT FROM 5",
    "SELECT k FROM t WHERE b IS NOT TRUE AND c > 6",
    "SELECT a.k FROM t a JOIN t b ON a.k IS NOT DISTINCT FROM b.k WHERE a.c > 6",
    "SELECT count(*) FROM t",
])
def test_no_other_query(sql):
    assert decided(sql) == set()


def test_the_row_filter_of_a_role_or_of_a_share():
    assert decided("SELECT k FROM t", {"t": "c IS DISTINCT FROM 5 OR c > 6"}) == {"t"}
    assert decided("SELECT k FROM t", {"t": "(\"region\" = 'eu') AND (b IS NOT TRUE OR b = false)"}) == {"t"}
    assert decided("SELECT k FROM t", {"t": "\"region\" = 'eu' OR \"region\" = 'us'"}) == set()
    assert decided("SELECT k FROM t", {"t": "c IS DISTINCT FROM 5"}) == set()
    assert decided("SELECT k FROM t", {"t": ""}) == set()


def test_only_the_table_whose_row_filter_holds_one():
    """The filter is applied in a statement of its own, which reads that
    table's view; the query reads the filtered rows and the other tables."""
    from supertable.engine.duckdb import _query_decides_distinct_as_read
    asked = "SELECT t.k FROM t JOIN u ON t.k = u.k"
    assert decided(asked, {"t": "c IS DISTINCT FROM 5 OR c > 6", "u": "k > 0"}) == {"t"}
    assert decided(asked, {"u": "b IS NOT TRUE OR b = false"}) == {"u"}
    assert _query_decides_distinct_as_read(SQLParser("lake", asked, "duckdb")) is False


def test_the_query_and_the_filter_are_asked_each_on_its_own():
    # the filter is applied in a statement of its own, before the query's:
    # a comparison in one and an OR in the other are never one condition
    assert decided("SELECT k FROM t WHERE c IS DISTINCT FROM 5", {"t": "k = 1 OR k = 2"}) == set()
    assert decided("SELECT k FROM t WHERE c = 5 OR c > 6", {"t": "b IS NOT TRUE"}) == set()


def test_a_parser_that_does_not_say_is_read_as_it_always_was():
    from supertable.engine.duckdb import _aliases_decided_as_read, _query_decides_distinct_as_read
    reflection = Reflection("LOCAL", 0, 1, [SuperSnapshot("lake", "t", 1, files=["a.parquet"])])
    assert _aliases_decided_as_read(reflection, SimpleNamespace(), ["t"]) == set()
    assert _aliases_decided_as_read(reflection, SimpleNamespace(distinct_beside_or=lambda: "yes"), ["t"]) == set()
    assert _query_decides_distinct_as_read(SimpleNamespace(distinct_beside_or=lambda: "yes")) is False


# ---------------------------------------------------------------------------
# 3. The engine, from the statement to the rows
# ---------------------------------------------------------------------------

RUNTIME = EngineRuntimeConfig(
    engine_lite_max_bytes=0, engine_spark_min_bytes=0, engine_freshness_sec=0,
    duckdb_memory_limit="256MB", duckdb_io_multiplier=1.0, duckdb_threads=2,
    duckdb_http_timeout=7, duckdb_external_cache_size="",
)


@pytest.fixture
def lake(tmp_path, monkeypatch):
    home = tmp_path / "home"
    (home / "data").mkdir(parents=True)
    monkeypatch.setattr(ec, "get_app_home", lambda: str(home))
    monkeypatch.chdir(home)
    monkeypatch.setattr(ec, "settings", dataclasses.replace(
        real_settings, STORAGE_TYPE="LOCAL", SUPERTABLE_DUCKDB_MATERIALIZE="view",
        SUPERTABLE_DUCKDB_ALLOW_EXTENSION_DOWNLOAD=False))
    engine_duckdb.reset_shared_duckdb_state()
    engine_reading.reset_engine_reading()
    yield SimpleNamespace(home=home, files=three_files(home / "data"))
    engine_duckdb.reset_shared_duckdb_state()


def read(lake, sql, role=None):
    snapshot = SuperSnapshot(
        super_name="lake", simple_name="t", simple_version=1, files=list(lake.files),
        columns={"k", "c", "b"}, column_types={"k": "Int64", "c": "Int64", "b": "Boolean"},
    )
    reflection = Reflection(storage_type="LOCAL", reflection_bytes=0, total_reflections=1, supers=[snapshot])
    parser = SQLParser("lake", sql, "duckdb")
    if role is not None:
        for table in parser.get_table_tuples():
            reflection.rbac_views[table.alias] = role
    handle = DuckDBEngine().stream(
        reflection, parser, SimpleNamespace(temp_dir=str(lake.home / "tmp" / "spill")), lambda *_: None,
        engine_config=RUNTIME,
    )
    table = pa.Table.from_batches(list(handle.batches()), schema=handle.schema)
    return table


def keys(lake, sql, role=None):
    return read(lake, sql, role).column("k").to_pylist()


def left_on_the_connection():
    con = engine_duckdb._shared_state()["con"]
    views = sorted(name for (name,) in con.execute(
        "SELECT view_name FROM duckdb_views() WHERE NOT internal").fetchall())
    tables = sorted(name for (name,) in con.execute("SELECT table_name FROM duckdb_tables()").fetchall())
    return views, tables


EVERY_ROW = FIRST + SECOND + THIRD


@pytest.mark.parametrize("condition", list(CONDITIONS))
def test_the_engine_returns_the_rows_each_condition_holds_for(lake, condition):
    assert keys(lake, f"SELECT k FROM t WHERE {condition} ORDER BY k") == held_for(condition, EVERY_ROW)


def test_a_count_and_the_other_ways_of_asking(lake):
    asked = "(c IS DISTINCT FROM 5) OR (c > 6)"
    assert read(lake, f"SELECT count(*) AS n FROM t WHERE {asked}").column("n").to_pylist() == [3]
    assert keys(lake, "SELECT a.k FROM t a JOIN t b ON a.k = b.k WHERE (a.c IS DISTINCT FROM 5) OR (a.c > 6) ORDER BY 1") == [1, 3, 4]
    assert keys(lake, f"SELECT k FROM t WHERE k NOT IN (SELECT k FROM t WHERE {asked}) ORDER BY k") == [2]


def test_a_reflection_that_is_a_table(lake, monkeypatch):
    monkeypatch.setattr(ec, "settings", dataclasses.replace(ec.settings, SUPERTABLE_DUCKDB_MATERIALIZE="table"))
    lake.files = lake.files[:1]                     # the one file: a table of it is decided from its bounds
    for condition in CONDITIONS:
        assert keys(lake, f"SELECT k FROM t WHERE {condition} ORDER BY k") == held_for(condition, FIRST), condition
    assert left_on_the_connection() == ([], [])


def test_a_role_that_is_shown_some_columns(lake):
    role = RbacViewDef(allowed_columns=["k", "c"], where_clause="")
    assert keys(lake, "SELECT k FROM t WHERE (c IS DISTINCT FROM 5) OR (c > 6) ORDER BY k", role) == [1, 3, 4]
    assert read(lake, "SELECT * FROM t WHERE (c IS DISTINCT FROM 5) OR (c > 6) ORDER BY k", role).column_names == ["k", "c"]


@pytest.mark.parametrize("files", ["one file", "three files"])
def test_the_query_over_a_roles_filtered_rows(lake, monkeypatch, files):
    """The role's rows are a table: the query's own condition is decided from
    that table's bounds unless it reads the table through the expression.
    The role sees the rows of NULL and of 5, whichever files they are in."""
    if files == "one file":
        lake.files = lake.files[:1]
    rows = [row for row in EVERY_ROW if row[0] <= 2]
    role = RbacViewDef(allowed_columns=["*"], where_clause="k <= 2")
    for condition in CONDITIONS:
        assert keys(lake, f"SELECT k FROM t WHERE {condition} ORDER BY k", role) == held_for(condition, rows), condition
    # a table named twice has one table of the role's rows, and one view over it
    assert keys(lake, "SELECT a.k FROM t a JOIN t b ON a.k = b.k WHERE (a.c IS DISTINCT FROM 5) OR (a.c > 6) ORDER BY 1",
                role) == held_for("(c IS DISTINCT FROM 5) OR (c > 6)", rows)
    # the view and the table are the read's own, and go with it
    assert [name for names in left_on_the_connection() for name in names
            if name.startswith(("rbac_", "read_rbac_"))] == []
    # a query that holds no such comparison reads the role's table as it is
    shown = _Shown(monkeypatch)
    assert keys(lake, "SELECT k FROM t WHERE c >= 5 ORDER BY k", role) == [2]
    assert shown.tables == []


#: a WITH query used twice, over the three files: (1, NULL), (2, 5), (3, -), (4, 7)
WITH_QUERIES = {
    "WITH m AS (SELECT * FROM t) SELECT k FROM m WHERE c IS DISTINCT FROM 5 "
    "UNION ALL SELECT k FROM m WHERE c > 6 ORDER BY k": [1, 3, 4, 4],
    "WITH m AS MATERIALIZED (SELECT * FROM t) SELECT k FROM m WHERE c IS DISTINCT FROM 5 "
    "UNION ALL SELECT k FROM m WHERE c > 6 ORDER BY k": [1, 3, 4, 4],
    "WITH m AS (SELECT k, c FROM t) SELECT k FROM m WHERE c IS DISTINCT FROM 5 "
    "UNION SELECT k FROM m WHERE c > 6 ORDER BY k": [1, 3, 4],
    "WITH m AS (SELECT * FROM t) SELECT k FROM m WHERE c IS DISTINCT FROM 5 "
    "UNION ALL SELECT k FROM m WHERE c IS DISTINCT FROM 7 ORDER BY k": [1, 1, 2, 3, 3, 4],
    "WITH m AS (SELECT * FROM t) SELECT k FROM m WHERE b IS NOT TRUE "
    "UNION ALL SELECT k FROM m WHERE b = false ORDER BY k": [1, 3, 4, 4],
}


@pytest.mark.parametrize("sql", list(WITH_QUERIES))
def test_a_with_query_whose_uses_duckdb_puts_together(lake, sql):
    assert keys(lake, sql) == WITH_QUERIES[sql]


def test_a_with_query_counted_twice(lake):
    counted = read(lake, "WITH m AS (SELECT * FROM t) SELECT (SELECT count(*) FROM m WHERE c IS DISTINCT FROM 5) AS a, "
                         "(SELECT count(*) FROM m WHERE c = 7) AS b")
    assert counted.to_pylist() == [{"a": 3, "b": 1}]                                    # was a = 1


def test_a_with_query_over_a_roles_filtered_rows(lake):
    role = RbacViewDef(allowed_columns=["*"], where_clause="k <= 3")
    assert keys(lake, "WITH m AS (SELECT * FROM t) SELECT k FROM m WHERE c IS DISTINCT FROM 5 "
                      "UNION ALL SELECT k FROM m WHERE c > 6 ORDER BY k", role) == [1, 3]


def test_an_error_names_the_rows_of_a_role_as_it_did(lake):
    """The query over a role's rows reads them through a view of the read's
    own (and so has the row of the NULL, which a5c33c3 lost).  DuckDB quotes
    the query in an error: the view is named as the table of the rows was,
    ``rbac_<view>_<hex>``, so the error reads as it did."""
    role = RbacViewDef(allowed_columns=["*"], where_clause="k <= 2")
    lake.files = lake.files[:1]
    assert keys(lake, "SELECT k FROM t WHERE (c IS DISTINCT FROM 5) OR (c > 6)", role) == [1]    # was []
    with pytest.raises(Exception) as caught:
        read(lake, "SELECT k FROM t a JOIN t b ON a.k = b.k WHERE (a.c IS DISTINCT FROM 5) OR (a.c > 6)", role)
    message = str(caught.value)
    assert "Ambiguous reference" in message
    assert re.search(r"LINE 1: SELECT k FROM rbac_st_", message), message
    assert "read_rbac_" not in message
    assert [name for names in left_on_the_connection() for name in names if "rbac_" in name] == []


def test_a_caller_that_makes_the_roles_rows_itself_is_handed_the_views(lake, monkeypatch):
    """``_build_view_chain`` given ``row_policies`` (the tables are made by
    the caller) and no ``policy_views`` has nowhere to put the view over
    them, which must come after the table: it says so."""
    real = DuckDBEngine._build_view_chain

    def without_the_list(self, *args, **kwargs):
        kwargs["policy_views"] = None
        return real(self, *args, **kwargs)

    monkeypatch.setattr(DuckDBEngine, "_build_view_chain", without_the_list)
    role = RbacViewDef(allowed_columns=["*"], where_clause="k <= 2")
    for query in ("SELECT k FROM t WHERE (c IS DISTINCT FROM 5) OR (c > 6)", "SELECT k FROM t WHERE c >= 5"):
        with pytest.raises(RuntimeError, match="Cannot establish a view over a query-owned row filter table"):
            read(lake, query, role)
    # a role without a row filter has no such table
    assert keys(lake, "SELECT k FROM t WHERE c >= 5 ORDER BY k",
                RbacViewDef(allowed_columns=["*"], where_clause="")) == [2, 4]


def test_a_roles_filter_that_is_such_a_condition(lake):
    for condition in CONDITIONS:
        role = RbacViewDef(allowed_columns=["*"], where_clause=condition)
        assert keys(lake, "SELECT k FROM t ORDER BY k", role) == held_for(condition, EVERY_ROW), condition
        assert read(lake, "SELECT count(*) AS n FROM t", role).column("n").to_pylist() == [
            len(held_for(condition, EVERY_ROW))]


def test_the_names_and_the_types_of_the_result_are_what_they_were(lake):
    asked = read(lake, "SELECT * FROM t WHERE (c IS DISTINCT FROM 5) OR (c > 6) ORDER BY k")
    plain = read(lake, "SELECT * FROM t WHERE c > 0 ORDER BY k")
    assert asked.schema == plain.schema
    assert asked.column("k").to_pylist() == [1, 3, 4]                                  # was [4]
    unnamed = read(lake, "SELECT k, (c IS DISTINCT FROM 5) OR (c > 6) FROM t "
                         "WHERE (c IS DISTINCT FROM 5) OR (c = 5) ORDER BY k")
    assert unnamed.column_names == ["k", "((c IS DISTINCT FROM 5) OR (c > 6))"]
    assert unnamed.column(1).to_pylist() == [True, False, True, True]                   # was no row 3


# ---------------------------------------------------------------------------
# 4. A read that holds no such comparison is sent what it was always sent
# ---------------------------------------------------------------------------

class _Told:
    """What the engine asks of ``engine_common`` for a read's views."""

    def __init__(self, monkeypatch):
        self.selects = []
        real = ec.reflection_view_select

        def select(*args, **kwargs):
            text = real(*args, **kwargs)
            self.selects.append(text)
            return text

        monkeypatch.setattr(ec, "reflection_view_select", select)
        monkeypatch.setattr(engine_duckdb, "reflection_view_select", select)


ORDINARY = [
    "SELECT k FROM t ORDER BY k",
    "SELECT k FROM t WHERE c = 5 OR c > 6 ORDER BY k",
    "SELECT k FROM t WHERE c IS DISTINCT FROM 5 ORDER BY k",
    "SELECT k FROM t WHERE b IS NOT TRUE ORDER BY k",
    "SELECT a.k FROM t a JOIN t b ON a.k IS NOT DISTINCT FROM b.k ORDER BY 1",
]


def test_only_a_read_that_holds_one_is_shown_them_through_the_expression(lake, monkeypatch):
    told = _Told(monkeypatch)
    for sql in ORDINARY:
        told.selects.clear()
        keys(lake, sql)
        assert told.selects and not any("CASE WHEN" in text for text in told.selects), sql
    told.selects.clear()
    keys(lake, "SELECT k FROM t WHERE (c IS DISTINCT FROM 5) OR (c > 6) ORDER BY k")
    assert told.selects and all(
        "CASE WHEN COLUMNS(*) IS NULL THEN NULL ELSE COLUMNS(*) END" in text for text in told.selects)


def test_the_two_reads_keep_a_view_each_and_neither_reads_the_others(lake):
    """A view of a table's files is kept on the connection and found again by
    its SELECT: the two kinds of read have two, and each is right."""
    asked = "SELECT k FROM t WHERE (c IS DISTINCT FROM 5) OR (c > 6) ORDER BY k"
    plain = "SELECT k FROM t WHERE c > 6 ORDER BY k"
    for _ in range(2):
        assert keys(lake, plain) == [4]
        assert keys(lake, asked) == [1, 3, 4]
    views, tables = left_on_the_connection()
    assert len(views) == 2 and tables == []


# ---------------------------------------------------------------------------
# 5. A row filter that holds one, under a query that holds none
# ---------------------------------------------------------------------------

def read_two(lake, sql, roles):
    """*sql* over ``t`` (the three files) and ``u`` (a file of its own),
    each alias shown through the role *roles* names for it, if any."""
    other = write(lake.home / "data" / "other.parquet", [(1, 5, True), (4, None, None)], rowid_from=1)
    snapshots = [
        SuperSnapshot(super_name="lake", simple_name="t", simple_version=1, files=list(lake.files),
                      columns={"k", "c", "b"}, column_types={"k": "Int64", "c": "Int64", "b": "Boolean"}),
        SuperSnapshot(super_name="lake", simple_name="u", simple_version=1, files=[other],
                      columns={"k", "c", "b"}, column_types={"k": "Int64", "c": "Int64", "b": "Boolean"}),
    ]
    reflection = Reflection(storage_type="LOCAL", reflection_bytes=0, total_reflections=2, supers=snapshots)
    parser = SQLParser("lake", sql, "duckdb")
    for table in parser.get_table_tuples():
        if table.simple_name in roles:
            reflection.rbac_views[table.alias] = roles[table.simple_name]
    handle = DuckDBEngine().stream(
        reflection, parser, SimpleNamespace(temp_dir=str(lake.home / "tmp" / "spill")), lambda *_: None,
        engine_config=RUNTIME,
    )
    return pa.Table.from_batches(list(handle.batches()), schema=handle.schema), other


class _Shown:
    """The tables of a role's rows the engine reads through the expression."""

    def __init__(self, monkeypatch):
        self.tables = []
        real = ec.shown_as_read

        def shown(relation, columns):
            self.tables.append(relation)
            return real(relation, columns)

        # (a reader without the view over a role's rows has no such name)
        monkeypatch.setattr(engine_duckdb, "shown_as_read", shown, raising=False)


def test_only_the_table_whose_filter_holds_one_is_shown_through_the_expression(lake, monkeypatch):
    """The role's filter on ``t`` is applied in a statement of its own, over
    ``t`` shown through the expression; the query, which holds no such
    comparison, reads the filtered rows and ``u`` as every read does."""
    told, shown = _Told(monkeypatch), _Shown(monkeypatch)
    condition = "(c IS DISTINCT FROM 5) OR (c > 6)"
    role = RbacViewDef(allowed_columns=["*"], where_clause=condition)
    got, other = read_two(lake, "SELECT t.k FROM t JOIN u ON t.k = u.k ORDER BY 1", {"t": role})
    assert got.column("k").to_pylist() == [k for k in held_for(condition, EVERY_ROW) if k in (1, 4)]
    of_t = [text for text in told.selects if lake.files[0] in text]
    of_u = [text for text in told.selects if other in text]
    assert of_t and all("CASE WHEN COLUMNS(*) IS NULL" in text for text in of_t)
    assert of_u and not any("CASE WHEN" in text for text in of_u)
    assert shown.tables == []


def test_a_query_that_holds_one_reads_every_table_through_it(lake, monkeypatch):
    told, shown = _Told(monkeypatch), _Shown(monkeypatch)
    role = RbacViewDef(allowed_columns=["*"], where_clause="k >= 1")
    got, other = read_two(
        lake, "SELECT t.k FROM t JOIN u ON t.k = u.k WHERE (u.c IS DISTINCT FROM 5) OR (u.c > 6) ORDER BY 1",
        {"t": role})
    assert got.column("k").to_pylist() == [4]
    assert told.selects and all("CASE WHEN COLUMNS(*) IS NULL" in text for text in told.selects)
    assert len(shown.tables) == 1 and shown.tables[0].startswith("rbac_")

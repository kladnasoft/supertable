"""
The first rows of something, by ``row_number()``, are those the query asks for.

``SELECT id FROM orders WHERE customer = 99 QUALIFY row_number() OVER (ORDER BY
id DESC) = 1`` is the latest order of a customer, and there is none when the
customer has none.  DuckDB answered it with one row of NULLs, and other
queries of this kind with other rows than asked for, or an INTERNAL error: its
``top_n_window_elimination`` makes an aggregate of the window
(``engine_reading``: "The first rows, or the first rows of each group").  A
query one of its faults can meet is read on a database that has the step off.

Here: DuckDB by itself, what the reading of a query says, and which database a
read is given.  The real writer and reader, with roles, are in
``tests/characterization/test_the_first_rows_are_those_of_the_query_end_to_end.py``.
"""
from __future__ import annotations

import dataclasses
from types import SimpleNamespace

import duckdb
import pytest

import supertable.engine.duckdb as engine_duckdb
from supertable.config.settings import settings as real_settings
from supertable.data_classes import Reflection, SuperSnapshot
from supertable.utils.engine_reading import engine_reading

STEP = "top_n_window_elimination"

ORDERS = ("CREATE TABLE orders AS SELECT i * 37 % 100 AS amount, i * 7 % 5 AS customer, i AS id, i + 100 AS later, "
          "i * 3 % 11 AS qty FROM range(1, 60) r(i)")
FLOATS = ("CREATE TABLE floats AS SELECT 1 AS g, d::DOUBLE AS d "
          "FROM (VALUES (NULL), ('nan'::DOUBLE), ('nan'::DOUBLE), (1.0)) v(d)")

#: A query, and the rows it asks for: DuckDB gives others.
WRONG_IN_DUCKDB = [
    ("SELECT id FROM orders WHERE customer = 99 QUALIFY row_number() OVER (ORDER BY id DESC) = 1", []),
    ("SELECT count(*) FROM (SELECT id, row_number() OVER (ORDER BY id) AS rn FROM orders WHERE customer = 99) "
     "WHERE rn = 1", ["(0,)"]),
    ("WITH o AS (SELECT * FROM orders) SELECT id, later FROM o WHERE qty > 4 "
     "QUALIFY row_number() OVER (PARTITION BY customer ORDER BY id) = 1",
     ["(10, 110)", "(2, 102)", "(3, 103)", "(6, 106)", "(9, 109)"]),
    ("SELECT CAST(d AS VARCHAR) FROM floats QUALIFY row_number() OVER (PARTITION BY g ORDER BY d) <= 2",
     ["('1.0',)", "('nan',)"]),
]


@pytest.mark.parametrize("query, expected", WRONG_IN_DUCKDB)
def test_the_first_rows_by_row_number_are_those_of_the_query(query, expected):
    """DuckDB by itself.  When the first assertion fails DuckDB answers the
    query right: look at the others, and take the guard out when all are."""
    def rows(switched_off):
        with duckdb.connect() as con:
            con.execute(ORDERS)
            con.execute(FLOATS)
            con.execute(f"SET disabled_optimizers = '{switched_off}'")
            return sorted(str(row) for row in con.execute(query).fetchall())

    if duckdb.connect().execute(f"SELECT 1 FROM duckdb_optimizers() WHERE name = '{STEP}'").fetchone() is None:
        pytest.skip("this DuckDB has no such step")
    try:
        assert rows("") != expected, "DuckDB answers this right now"
    except duckdb.InternalException:
        pass
    assert rows(STEP) == expected
    assert engine_reading(query).first_rows_sorted_by in (None, frozenset({"d"}))


@pytest.mark.parametrize("query", [
    # no PARTITION BY, wherever the window is
    "SELECT id FROM orders QUALIFY row_number() OVER (ORDER BY id DESC) = 1",
    "SELECT id FROM (SELECT id, row_number() OVER (ORDER BY id) AS rn FROM orders) WHERE rn <= 3",
    "WITH o AS (SELECT id, row_number() OVER (ORDER BY id) AS rn FROM orders) SELECT id FROM o WHERE rn = 1",
    "SELECT id, (SELECT id FROM orders QUALIFY ROW_NUMBER() OVER (ORDER BY id) = 1) FROM orders",
    "SELECT * FROM (SELECT id, row_number() OVER (ORDER BY id) AS rn FROM orders) JOIN (SELECT 1 AS rn) USING (rn)",
    "SELECT id FROM orders UNION ALL (SELECT id FROM orders WINDOW w AS (ORDER BY id) QUALIFY row_number() OVER w = 1)",
    # a condition beside the one that keeps the first rows
    "SELECT id FROM orders WHERE qty > 4 QUALIFY row_number() OVER (PARTITION BY customer ORDER BY id) = 1",
    "SELECT id FROM (SELECT *, row_number() OVER (PARTITION BY customer ORDER BY id) AS rn FROM orders) "
    "WHERE rn = 1 AND qty > 4",
    "SELECT c.id, l.id FROM customers c, LATERAL (SELECT id, ts FROM orders o WHERE o.customer = c.id AND qty > 4 "
    "ORDER BY id LIMIT 2) l",
    # a sort key that is no column of a table, or may be none
    "SELECT id FROM orders QUALIFY row_number() OVER (PARTITION BY customer ORDER BY lower(name)) = 1",
    "SELECT id FROM (SELECT id, customer, name AS ts FROM orders) "
    "QUALIFY row_number() OVER (PARTITION BY customer ORDER BY ts) = 1",
    "WITH o(id, customer, ts) AS (SELECT id, customer, name FROM orders) SELECT id FROM o "
    "QUALIFY row_number() OVER (PARTITION BY customer ORDER BY ts) = 1",
    "SELECT id FROM (SELECT * REPLACE (name AS ts) FROM orders) "
    "QUALIFY row_number() OVER (PARTITION BY customer ORDER BY ts) = 1",
    "SELECT id FROM (SELECT id, customer, ts FROM orders UNION ALL SELECT id, customer, name FROM orders) "
    "QUALIFY row_number() OVER (PARTITION BY customer ORDER BY ts) = 1",
])
def test_a_query_the_step_can_answer_wrongly_is_known(query):
    assert engine_reading(query).first_rows_sorted_by is None


@pytest.mark.parametrize("query, names", [
    ("SELECT id FROM orders QUALIFY row_number() OVER (PARTITION BY customer ORDER BY ts DESC) = 1", {"ts"}),
    ("SELECT id FROM (SELECT *, row_number() OVER (PARTITION BY customer ORDER BY o.TS) AS rn FROM orders o) "
     "WHERE rn = 1", {"ts"}),
    ("SELECT c.id, (SELECT id FROM orders o WHERE o.customer = c.id ORDER BY ts DESC LIMIT 1) FROM customers c",
     {"ts"}),
    # never made an aggregate, and no window at all
    ("SELECT id FROM orders QUALIFY row_number() OVER (ORDER BY ts, id) = 1", set()),
    ("SELECT id FROM orders QUALIFY row_number() OVER () = 1", set()),
    ("SELECT id FROM orders QUALIFY rank() OVER (ORDER BY id) = 1", set()),
    ("SELECT id FROM orders WHERE qty > 4 AND customer = 1 ORDER BY id LIMIT 3", set()),
    ("SELECT id FROM orders", set()),
    # A running number of which nothing is asked.
    ("SELECT id, row_number() OVER (ORDER BY id) AS n FROM orders ORDER BY id DESC LIMIT 5", set()),
])
def test_what_the_first_rows_are_sorted_by_is_known(query, names):
    assert engine_reading(query).first_rows_sorted_by == names


def _reflection(types, **facts):
    snapshot = SuperSnapshot(super_name="s", simple_name="orders", simple_version=1, files=["f"],
                             columns=set(types), column_types=types, **facts)
    return Reflection(storage_type="local", reflection_bytes=1, total_reflections=1, supers=[snapshot])


def _guarded(names, types, **facts):
    parser = SimpleNamespace(first_rows_sorted_by=lambda: names)
    return engine_duckdb._must_guard_first_rows(_reflection(types, **facts), parser)


@pytest.mark.parametrize("kind", ["Int64", "UInt8", "Date", "Datetime(time_unit='us', time_zone='UTC')",
                                  "Decimal(precision=38, scale=2)", "Boolean", "Time"])
def test_a_column_both_sort_alike_keeps_the_step(kind):
    assert not _guarded(frozenset({"ts"}), {"TS": kind, "name": "String"})


@pytest.mark.parametrize("kind", ["String", "Categorical", "Float64", "Float32", "List(Int64)",
                                  "Struct({'a': Int64})", "Duration(time_unit='us')", "Binary", "Null"])
def test_a_column_they_may_sort_otherwise_does_not(kind):
    assert _guarded(frozenset({"ts"}), {"ts": kind})


def test_a_type_that_is_not_known_does_not_either():
    ts = frozenset({"ts"})
    assert _guarded(ts, {})
    assert _guarded(ts, {"id": "Int64"})
    assert _guarded(ts, {"ts": "Int64"}, columns_of_several_types=("ts",))
    assert _guarded(ts, {"ts": "Int64"}, columns_of_several_types=None)
    assert _guarded(ts, {"ts": "Int64", "detail": "Struct({'TS': String})"})
    assert not _guarded(frozenset(), {})


# --------------------------------------------------------------------------
# The databases
# --------------------------------------------------------------------------

@pytest.fixture(autouse=True)
def _databases_of_its_own():
    engine_duckdb.reset_shared_duckdb_state()
    yield
    engine_duckdb.reset_shared_duckdb_state()


def _switched_off(lease, temp_dir):
    """What is off on the database of *lease*, opened as a read opens it."""
    engine_duckdb._ACTIVE.database = lease.database
    try:
        con = engine_duckdb.DuckDBEngine()._get_connection(str(temp_dir))
        with con.cursor() as cursor:
            return cursor.execute("SELECT current_setting('disabled_optimizers')").fetchone()[0]
    finally:
        engine_duckdb._ACTIVE.database = None
        lease.release()


@pytest.mark.parametrize("pooled", [True, False])
@pytest.mark.parametrize("guards, expected", [
    ({}, ""), ({"guard_windows": True}, STEP),
    ({"guard_dates": True}, f"statistics_propagation,{STEP}"),
    ({"guard_dates": True, "guard_windows": True}, f"statistics_propagation,{STEP}"),
])
def test_each_kind_of_read_has_databases_of_its_own(monkeypatch, tmp_path, pooled, guards, expected):
    monkeypatch.setattr(engine_duckdb, "settings",
                        dataclasses.replace(real_settings, SUPERTABLE_DUCKDB_POOL_ENABLED=pooled))
    for _ in range(2):
        assert _switched_off(engine_duckdb._checkout(**guards), tmp_path) == expected
    assert _switched_off(engine_duckdb._checkout(), tmp_path) == ""


def test_a_read_that_needs_both_is_on_a_database_that_is_kept(tmp_path):
    """Not on one it opens for itself, which would read the footers and the
    deletion vector again every time."""
    for guard_windows in (False, True, True):
        lease = engine_duckdb._checkout(guard_dates=True, guard_windows=guard_windows)
        assert _switched_off(lease, tmp_path) == f"statistics_propagation,{STEP}"
    assert (len(engine_duckdb._DATE_POOL.snapshot()), len(engine_duckdb._WINDOW_POOL.snapshot())) == (1, 0)

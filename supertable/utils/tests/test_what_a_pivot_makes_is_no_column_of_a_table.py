# route: supertable.utils.tests.test_what_a_pivot_makes_is_no_column_of_a_table
"""
The columns of a PIVOT are named by the values it turns, and SQLGlot takes
such a name for a column of the table under it.  The table was then said to
lack it.  And a condition on what a PIVOT makes says nothing of the rows of
the table.
"""
from __future__ import annotations

from types import SimpleNamespace

import pytest

from supertable.engine.float_scan import tables_needing_float_materialization
from supertable.utils.sql_parser import SQLParser

PIVOT = "PIVOT (sum(amt) FOR st IN ('new' AS a, 'paid'))"


def parsed(sql):
    return SQLParser("lake", sql, "duckdb")


def asked(sql):
    return {table.simple_name: table.columns for table in parsed(sql).get_physical_tables()}


@pytest.mark.parametrize("sql, columns", [
    (f"SELECT cust, a, paid FROM (SELECT cust, st, amt FROM o) {PIVOT}", {"o": ["amt", "cust", "st"]}),
    (f"SELECT p.a FROM (SELECT cust, st, amt FROM o) z {PIVOT} AS p WHERE p.a > 1", {"o": ["amt", "cust", "st"]}),
    (f"SELECT o.a FROM (SELECT cust, st, amt FROM o) {PIVOT} AS o", {"o": ["amt", "cust", "st"]}),
    (f"WITH q AS (SELECT cust, st, amt FROM o) SELECT cust, a FROM q {PIVOT}", {"o": ["amt", "cust", "st"]}),
    (f"WITH q AS (SELECT cust, a FROM (SELECT cust, st, amt FROM o) {PIVOT}) SELECT a FROM q",
     {"o": ["amt", "cust", "st"]}),
    ("SELECT cust, name, val FROM (SELECT cust, q1, q2 FROM o) UNPIVOT (val FOR name IN (q1, q2))",
     {"o": ["cust", "q1", "q2"]}),
    # Every column of the table counts: it is what the rows are grouped by.
    (f"SELECT cust, a FROM o {PIVOT}", {"o": []}),
    # Beside a table of the query, a name with no qualifier can be either's.
    (f"SELECT note, p.a FROM o JOIN (SELECT cust AS c, st, amt FROM o) {PIVOT} p ON p.c = o.cust", {"o": []}),
])
def test_the_columns_asked_of_the_tables(sql, columns):
    assert asked(sql) == columns


@pytest.mark.parametrize("sql, bounded", [
    (f"SELECT * FROM o {PIVOT} WHERE amt > 5", set()),
    (f"SELECT * FROM o {PIVOT} WHERE cust = 5", set()),
    (f"SELECT * FROM o {PIVOT} AS o WHERE o.cust = 5", set()),
    (f"SELECT * FROM (SELECT cust, st, amt FROM o) {PIVOT} WHERE amt > 5", set()),
    (f"SELECT * FROM (SELECT cust, st, amt FROM o WHERE day > 7) {PIVOT} WHERE cust > 5", {"day"}),
    ("SELECT * FROM o UNPIVOT (day FOR name IN (q1, q2)) WHERE day > 5", set()),
])
def test_only_a_condition_on_the_rows_of_the_table_rules_out_a_file(sql, bounded):
    scans = parsed(sql).get_predicate_constraints()[("lake", "o")]
    assert [set(scan) for scan in scans] == [bounded]


def test_a_file_is_not_left_out_for_another_read_of_the_table():
    scans = parsed(f"SELECT * FROM (SELECT cust FROM o WHERE cust = 5) x, o {PIVOT} "
                   "WHERE o.cust = 5").get_predicate_constraints()[("lake", "o")]
    assert {} in scans


def test_the_order_of_what_a_pivot_makes_orders_no_file():
    assert parsed("SELECT val FROM o UNPIVOT (val FOR name IN (q1, q2)) ORDER BY val LIMIT 3").get_scan_order() == {}


@pytest.mark.parametrize("sql, held", [
    ("SELECT cust, q1 FROM o WHERE cust = 1", False),
    ("SELECT cust, val FROM o UNPIVOT (val FOR name IN (q1, q2)) WHERE val > 1.5", True),
    (f"SELECT * FROM o {PIVOT}", True),
])
def test_a_float_with_bounds_that_leave_rows_out_is_decoded_before_a_pivot(sql, held):
    """``q1`` is compared here under another name, or grouped by."""
    table = SimpleNamespace(super_name="lake", simple_name="o", unsafe_float_columns=("q1",))
    reflection = SimpleNamespace(supers=[table], rbac_views={})
    assert tables_needing_float_materialization(reflection, parsed(sql)) == ({("lake", "o")} if held else set())

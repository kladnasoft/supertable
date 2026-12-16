"""
A row bound goes into a row filter's copy only for a plain SELECT.

Under a row filter (a role's, or a share's) the caller's statement is run
over a copy of the rows the filter lets through (``engine.duckdb``).  A
statement that asks for ``n`` rows of a table and does nothing else is
answered from a copy of ``n`` of those rows, whichever they are
(``EngineReading.row_policy_limit``); one that asks only whether the table
has a row, from one row; one that only counts rows, from one constant for
each row (``counts_rows_only``).

A bound inside the copy is taken before everything the statement does to the
rows, so it may be put there only when the statement does nothing to them: a
grouping, a DISTINCT, an ORDER BY, a sample, an aggregate, a join or a
subquery between the table and the bound makes the bounded copy another
table.  ``GROUP BY ALL`` is such a grouping, and DuckDB's parser lists no
grouping column for it: ``SELECT grp FROM t GROUP BY ALL FETCH FIRST 3 ROWS
ONLY`` gave one group of three.

So the statement is not searched for the clauses that forbid the bound.  It
is compared with what DuckDB's parser gives for a SELECT that has none: every
field of the node at the value it has there, and no field besides.
"""
from __future__ import annotations

import os

import pytest

os.environ.setdefault("SUPERTABLE_ORGANIZATION", "test_org")
os.environ.setdefault("SUPERTABLE_SUPERUSER_TOKEN", "test_token")

from supertable.utils import engine_reading as reading  # noqa: E402


def _node(sql):
    return reading._statement_of(reading._ask(reading._READ, sql)[0], "a test")["node"]


def _bound(sql):
    return reading._limit_for_row_policy(_node(sql))


@pytest.mark.parametrize("sql,rows", [
    ("SELECT k FROM t LIMIT 2", 2),
    ("SELECT k, grp FROM t LIMIT 3 OFFSET 4", 7),
    ("SELECT * FROM t FETCH FIRST 3 ROWS ONLY", 3),
    ("SELECT x.* FROM t AS x LIMIT 5", 5),
    ("SELECT 1 AS one, 'a' AS text FROM t LIMIT 1", 1),
    ("SELECT k FROM s.t LIMIT 0", 0),
    ("FROM t LIMIT 3", 3),
    ("SELECT EXISTS (SELECT 1 FROM t)", 1),
    ("SELECT EXISTS (SELECT k FROM t) AS e", 1),
])
def test_a_select_that_only_hands_rows_on_is_answered_from_as_many_rows_as_it_asks_for(sql, rows):
    assert _bound(sql) == rows
    assert reading.engine_reading(sql).row_policy_limit == rows


#: What stands between a table and a row bound, or reads the table a second
#: time.  The bound of none of these may go into the copy.
NOT_PLAIN = [
    # A grouping DuckDB's parser lists no column for.
    "SELECT grp FROM t GROUP BY ALL FETCH FIRST 3 ROWS ONLY",
    "SELECT grp FROM t GROUP BY ALL LIMIT 3",
    "SELECT grp, vis FROM t GROUP BY ALL LIMIT 5 OFFSET 1",
    "SELECT * FROM t GROUP BY ALL FETCH FIRST 2 ROWS ONLY",
    "SELECT 1 AS one FROM t GROUP BY ALL LIMIT 3",
    # And every other one.
    "SELECT grp FROM t GROUP BY grp LIMIT 3",
    "SELECT grp FROM t GROUP BY GROUPING SETS ((grp), ()) LIMIT 3",
    "SELECT grp FROM t GROUP BY CUBE (grp) LIMIT 3",
    "SELECT 1 AS one FROM t HAVING true LIMIT 3",
    "SELECT count(*) AS n, grp FROM t GROUP BY ALL LIMIT 3",
    "SELECT max(k) AS m FROM t LIMIT 1",
    # Rows taken out, put in order, or made of other rows.
    "SELECT DISTINCT grp FROM t LIMIT 3",
    "SELECT DISTINCT ON (grp) grp, k FROM t LIMIT 3",
    "SELECT grp FROM t ORDER BY grp LIMIT 3",
    "SELECT grp FROM t ORDER BY ALL LIMIT 3",
    "SELECT k FROM t WHERE k > 1 LIMIT 3",
    "SELECT k FROM t QUALIFY row_number() OVER (ORDER BY k) > 1 LIMIT 3",
    "SELECT k, row_number() OVER () AS n FROM t LIMIT 3",
    "SELECT unnest(lst) AS u FROM t LIMIT 3",
    "SELECT k + 1 AS k1 FROM t LIMIT 3",
    "SELECT (SELECT max(k) FROM t) AS m FROM t LIMIT 3",
    "SELECT * EXCLUDE (k) FROM t LIMIT 3",
    "SELECT * REPLACE (k + 1 AS k) FROM t LIMIT 3",
    "SELECT COLUMNS('g.*') FROM t LIMIT 3",
    # A bound that is no plain number of rows.
    "SELECT k FROM t OFFSET 2",
    "SELECT k FROM t LIMIT 2 + 1",
    "SELECT k FROM t LIMIT (SELECT 2)",
    "SELECT k FROM t LIMIT 3 OFFSET (SELECT 1)",
    "SELECT k FROM t LIMIT 10 PERCENT",
    "SELECT k FROM t LIMIT 50%",
    "SELECT k FROM t LIMIT NULL",
    "SELECT k FROM t LIMIT ALL",
    # Another relation than the table itself.
    "SELECT k FROM t USING SAMPLE 5 ROWS LIMIT 3",
    "SELECT k FROM t TABLESAMPLE (5 ROWS) LIMIT 3",
    "SELECT k FROM t AS x(a, b) LIMIT 3",
    "SELECT a.k FROM t a JOIN t b ON a.k = b.k LIMIT 3",
    "SELECT k FROM t, t u LIMIT 3",
    "SELECT k FROM (SELECT k FROM t) s LIMIT 3",
    "SELECT k FROM t UNION ALL SELECT k FROM t LIMIT 3",
    "(SELECT k FROM t LIMIT 2) UNION ALL (SELECT k FROM t LIMIT 2)",
    "WITH c AS (SELECT k FROM t) SELECT k FROM c LIMIT 3",
    "WITH c AS (SELECT 1 AS z) SELECT k FROM t LIMIT 3",
    # EXISTS over more than the table, or beside another reading of it.
    "SELECT NOT EXISTS (SELECT 1 FROM t)",
    "SELECT EXISTS (SELECT 1 FROM t WHERE k > 1)",
    "SELECT EXISTS (SELECT 1 FROM t LIMIT 0)",
    "SELECT EXISTS (SELECT count(*) FROM t)",
    "SELECT EXISTS (SELECT 1 FROM t HAVING count(*) > 5)",
    "SELECT EXISTS (SELECT 1 FROM t), (SELECT count(*) FROM t)",
    "SELECT EXISTS (SELECT 1 FROM t) WHERE (SELECT count(*) FROM t) > 1",
    "SELECT EXISTS (SELECT 1 FROM t) GROUP BY (SELECT count(*) FROM t)",
    "SELECT EXISTS (SELECT 1 FROM t) GROUP BY CUBE ((SELECT k FROM t))",
    "SELECT EXISTS (SELECT 1 FROM t) HAVING (SELECT count(*) FROM t) > 1",
    "SELECT EXISTS (SELECT 1 FROM t) QUALIFY (SELECT count(*) FROM t) > 1",
    "SELECT EXISTS (SELECT 1 FROM t) ORDER BY (SELECT count(*) FROM t)",
    "SELECT EXISTS (SELECT 1 FROM t) LIMIT (SELECT count(*) FROM t)",
    "SELECT EXISTS (SELECT 1 FROM t) USING SAMPLE 1 ROWS",
    "WITH c AS (SELECT count(*) AS n FROM t) SELECT EXISTS (SELECT 1 FROM t)",
    "SELECT EXISTS (SELECT 1 FROM t) FROM t LIMIT 2",
]


@pytest.mark.parametrize("sql", NOT_PLAIN)
def test_a_select_that_does_anything_else_to_its_rows_needs_them_all(sql):
    assert _bound(sql) is None
    assert reading.engine_reading(sql).row_policy_limit is None


@pytest.mark.parametrize("field,value", [
    ("aggregate_handling", "FORCE_AGGREGATES"),
    ("where_clause", {"class": "CONSTANT"}),
    ("group_expressions", [{"class": "CONSTANT"}]),
    ("group_sets", [[0]]),
    ("having", {"class": "CONSTANT"}),
    ("qualify", {"class": "CONSTANT"}),
    ("sample", {"is_percentage": False}),
    ("cte_map", {"map": [{"key": "c"}]}),
    ("a_clause_of_a_later_duckdb", None),
    ("a_clause_of_a_later_duckdb", {"class": "CONSTANT"}),
])
def test_a_field_that_is_not_as_a_plain_select_has_it_keeps_the_bound_out(field, value):
    """The statement is held against the plain SELECT field by field: one this
    module was never told of is not taken for one that changes nothing."""
    node = _node("SELECT k FROM t LIMIT 2")
    assert reading._limit_for_row_policy(node) == 2
    node[field] = value
    assert reading._limit_for_row_policy(node) is None
    assert reading._counts_rows_only(_node("SELECT count(*) FROM t")) is True
    counted = _node("SELECT count(*) FROM t")
    counted[field] = value
    # A count of rows is the same count under GROUP BY ALL, and under nothing else.
    assert reading._counts_rows_only(counted) is (value == "FORCE_AGGREGATES")


@pytest.mark.parametrize("field,value", [
    ("sample", {"is_percentage": False}),
    ("column_name_alias", ["a", "b"]),
    ("at_clause", {"unit": "VERSION"}),
    ("a_field_of_a_later_duckdb", None),
])
def test_a_table_that_is_not_read_as_it_stands_keeps_the_bound_out(field, value):
    node = _node("SELECT k FROM s.t AS x LIMIT 2")
    assert reading._limit_for_row_policy(node) == 2
    node["from_table"][field] = value
    assert reading._limit_for_row_policy(node) is None


@pytest.mark.parametrize("sql,counts", [
    ("SELECT count(*) FROM t", True),
    ("SELECT count(*) AS n, count(*) FROM t LIMIT 1", True),
    ("SELECT count(*) FROM t LIMIT 1 OFFSET 1", True),
    # Over aggregates alone GROUP BY ALL groups by nothing.
    ("SELECT count(*) FROM t GROUP BY ALL", True),
    ("SELECT count(*) FROM t GROUP BY ALL FETCH FIRST 1 ROWS ONLY", True),
    ("SELECT count(*) FROM t WHERE k > 1", False),
    ("SELECT count(*) FROM t GROUP BY grp", False),
    ("SELECT count(*) FROM t HAVING count(*) > 1", False),
    ("SELECT count(*), grp FROM t GROUP BY ALL", False),
    ("SELECT count(k) FROM t", False),
    ("SELECT count(*) FILTER (WHERE k > 1) FROM t", False),
    ("SELECT count(*) OVER () FROM t", False),
    ("SELECT DISTINCT count(*) FROM t", False),
    ("SELECT count(*) FROM t ORDER BY 1", False),
    ("SELECT count(*) FROM t USING SAMPLE 5 ROWS", False),
])
def test_a_count_of_rows_is_known_as_before_and_is_never_bounded(sql, counts):
    found = reading.engine_reading(sql)
    assert found.counts_rows_only is counts
    assert found.row_policy_limit is None


@pytest.mark.parametrize("sql", [
    "SELECT EXISTS (SELECT grp FROM t GROUP BY ALL)",
    "SELECT EXISTS (SELECT 1 FROM t GROUP BY ALL) AS e",
    "SELECT EXISTS (SELECT 1 FROM t) AS e GROUP BY ALL",
])
def test_whether_a_table_has_a_row_is_the_same_under_group_by_all(sql):
    """Grouped by all its columns a table has a row exactly when it has one:
    these were answered from one row, are right, and still are."""
    assert _bound(sql) == 1

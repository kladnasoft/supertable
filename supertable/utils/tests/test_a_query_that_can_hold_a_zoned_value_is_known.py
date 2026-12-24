"""
Whether a query can hold a value with a zone is known from DuckDB's reading
of it.

The reader shows a table's DATE columns through an expression when a query
may compare one with a TIMESTAMP WITH TIME ZONE in a session that is not in
UTC (``engine_common.files_read`` says what DuckDB does otherwise).  That
costs a read by a DATE column some of its speed, so it is done only for a
query that can hold such a value: ``EngineReading.may_hold_a_zone``, and
``condition_may_hold_a_zone`` for the row filter of a role or a share.

A value with a zone comes into a query by a cast to a zoned type (which is
how a typed constant is read), by a function that gives one without being
handed one, or by CURRENT_TIMESTAMP, which DuckDB reads as a column.  A
column that has a zone is the reader's to know, not this module's.

Erring towards "it can" costs speed; erring the other way leaves the wrong
answer where it was.  What is not understood is taken to hold one.
"""
from __future__ import annotations

import os

import pytest

os.environ.setdefault("SUPERTABLE_ORGANIZATION", "test_org")
os.environ.setdefault("SUPERTABLE_SUPERUSER_TOKEN", "test_token")

from supertable.utils import engine_reading as reading  # noqa: E402
from supertable.utils.sql_parser import SQLParser  # noqa: E402

@pytest.mark.parametrize("sql,makes_date", [
    ("SELECT id FROM z JOIN (SELECT DATE '2024-03-31' AS day) d ON z.ts = d.day", True),
    ("WITH c AS (SELECT DATE '2024-03-31' AS day) SELECT id FROM z JOIN c ON z.ts = c.day", True),
    ("WITH c AS (SELECT DATE '2024-03-31' AS day) SELECT id FROM z JOIN c ON z.ts < c.day + 1", True),
    ("SELECT id FROM z WHERE ts = CAST(naive AS DATE)", True),
    ('''SELECT from_json('"2024-03-31"', '"DATE"') FROM z''', True),
    ('''SELECT json_transform_strict('{"day":"2024-03-31"}', '{"day":"DATE"}').day FROM z''', True),
    ("SELECT id FROM z WHERE d = DATE '2024-03-31'", False),
    ("SELECT CURRENT_DATE AS day FROM t", True),
    ("WITH p AS (SELECT Current_Date - 7 AS a) SELECT * FROM t, p WHERE t.ts >= p.a", True),
])
def test_a_date_made_by_a_query_requires_a_separate_guard(sql, makes_date):
    assert SQLParser("lake", sql, "duckdb").makes_date() is makes_date


HOLDS_ONE = [
    "k = TIMESTAMPTZ '2024-03-31 00:00:00'",
    "k = TIMESTAMP WITH TIME ZONE '2024-03-31 00:00:00'",
    "k = timestamp with\n time   zone '2024-03-31'",
    "k = '2024-03-31'::timestamptz",
    "k = CAST('2024-03-31' AS TIMESTAMP WITH TIME ZONE)",
    "k = TRY_CAST(v AS TIMESTAMPTZ)",
    "k > now()",
    "k > NOW() - INTERVAL 7 DAY",
    "k > current_timestamp",
    "k > CURRENT_TIMESTAMP - INTERVAL '7 days'",
    "k > get_current_timestamp()",
    "k > transaction_timestamp()",
    "k > to_timestamp(1700000000)",
    "k > make_timestamptz(2024, 1, 1, 0, 0, 0)",
    "k > t AT TIME ZONE 'UTC'",
    "k > timezone('Europe/Budapest', t)",
    "k BETWEEN now() - INTERVAL 1 DAY AND now()",
    "k IN (SELECT max(seen)::TIMESTAMPTZ FROM t)",
    "k > CASE WHEN v > 0 THEN now() ELSE NULL END",
    "k > coalesce(NULL, ['2024-01-01'::TIMESTAMPTZ][1])",
    "k > CAST(v AS TIMESTAMPTZ[])[1]",
    "k > strptime(v, '%Y-%m-%d %z')",
    "k > ago(INTERVAL 1 DAY)",
    """k = from_json('"2024-01-01 10:00:00+00"', '"TIMESTAMPTZ"')""",
    "k > v::some_type_of_a_name",
]

HOLDS_NONE = [
    "k = DATE '2024-03-31'",
    "k = '2024-03-31'",
    "k >= '2024-03-01' AND k < '2024-04-01'",
    "k BETWEEN DATE '2024-01-01' AND DATE '2024-01-31'",
    "k = TIMESTAMP '2024-03-31 00:00:00'",
    "k = CAST('2024-03-31' AS TIMESTAMP)",
    "k = TIMESTAMP_NS '2024-03-31 00:00:00'",
    "k > current_date - 7",
    "k > today() - INTERVAL 7 DAY",
    "k > epoch_ms(1700000000000)",
    "k > make_timestamp(2024, 1, 1, 0, 0, 0)",
    "k > date_trunc('month', DATE '2024-03-31')",
    "year(k) = 2024 AND v IN (1, 2, 3)",
    "k IS NOT NULL AND lower(s) LIKE 'a%'",
    "k > localtimestamp",
    "v = 1.5 AND s = 'timestamptz' AND s <> 'now()'",
]


@pytest.mark.parametrize("condition", HOLDS_ONE)
def test_a_query_with_such_a_value_is_one_that_can(condition):
    assert reading.engine_reading(f"SELECT src FROM t WHERE {condition}").may_hold_a_zone is True
    assert reading.condition_may_hold_a_zone(condition) is True


@pytest.mark.parametrize("condition", HOLDS_NONE)
def test_a_query_of_dates_text_and_timestamps_without_a_zone_cannot(condition):
    assert reading.engine_reading(f"SELECT src FROM t WHERE {condition}").may_hold_a_zone is False
    assert reading.condition_may_hold_a_zone(condition) is False


@pytest.mark.parametrize("sql", [
    "SELECT now() AS at, src FROM t",
    "SELECT src FROM t ORDER BY k - now()",
    "SELECT src FROM t GROUP BY src HAVING max(k) > now()",
    "WITH c AS (SELECT TIMESTAMPTZ '2024-01-01' AS z) SELECT src FROM t, c WHERE k > c.z",
    "SELECT src FROM t JOIN u ON t.k > u.seen AND u.seen < now()",
    "SELECT src FROM t WHERE k > (SELECT current_timestamp)",
    "SELECT src FROM t UNION ALL SELECT src FROM u WHERE k > to_timestamp(0)",
    "SELECT src, max(k) FILTER (WHERE k < now()) OVER () FROM t",
])
def test_wherever_in_the_query_it_stands(sql):
    assert reading.engine_reading(sql).may_hold_a_zone is True


@pytest.mark.parametrize("sql", [
    "SELECT src, count(*) FROM t WHERE k >= DATE '2024-01-01' GROUP BY src ORDER BY 2 DESC LIMIT 5",
    "SELECT a.src FROM t a JOIN u b ON a.k = b.k WHERE b.k < '2024-06-01'",
    "WITH c AS (SELECT max(k) AS m FROM t) SELECT src FROM t, c WHERE k = c.m",
    "SELECT * FROM t",
])
def test_a_query_without_one_anywhere_cannot(sql):
    assert reading.engine_reading(sql).may_hold_a_zone is False


def test_the_functions_are_those_the_engine_lists_and_those_named_here():
    functions = reading._zoned_functions()
    assert {"now", "get_current_timestamp", "to_timestamp", "make_timestamptz", "timezone"} <= functions
    # given a value with a zone they give one; that is no source of one
    assert "date_trunc" not in functions and "max" not in functions and "+" not in functions


def test_a_condition_that_is_not_one_expression_is_taken_to_hold_one():
    assert reading.condition_may_hold_a_zone("k = 1; DROP") is True
    assert reading.condition_may_hold_a_zone("k = ") is True
    assert reading.condition_may_hold_a_zone("") is False
    assert reading.condition_may_hold_a_zone(None) is False


def test_the_parser_says_it_for_its_query():
    assert SQLParser(super_name="lake1", query="SELECT src FROM t WHERE k > now()",
                     dialect="duckdb").may_hold_a_zone() is True
    assert SQLParser(super_name="lake1", query="SELECT src FROM t WHERE k > DATE '2024-01-01'",
                     dialect="duckdb").may_hold_a_zone() is False


def test_a_reading_that_does_not_say_is_taken_to_hold_one():
    assert reading.EngineReading(template="", tables=(), names=frozenset()).may_hold_a_zone is True

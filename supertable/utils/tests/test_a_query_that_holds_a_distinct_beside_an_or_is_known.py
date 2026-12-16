"""
Whether a query holds an IS DISTINCT FROM comparison beside an OR is known
from DuckDB's reading of it.

DuckDB (1.5.5) hands ``c IS DISTINCT FROM 5 OR c > 6`` down to the scan as
one filter and decides it from the column's least and greatest value, which
say nothing of the NULLs the first comparison lets through: the rows of a
file that holds only NULLs and fives are lost (``engine_reading``: "A
comparison decided wrongly from a column's bounds").  The reader shows such
a read its columns through an expression, which costs the read what the
bounds are good for inside a file, so it is done only for a statement that
can hold such a filter: ``EngineReading.distinct_beside_or``, and
``condition_holds_distinct_beside_or`` for the row filter of a role or of a
share.

The statement needs two things, wherever in it they stand: a comparison
DuckDB reads as IS [NOT] DISTINCT FROM (IS [NOT] TRUE and IS [NOT] FALSE are
read so), and an OR, a NOT or a WITH query (DuckDB ORs the filters of the
uses of a WITH query it keeps into that query).

Erring towards "it does" costs speed; erring the other way leaves the lost
rows where they were.  A text that is not understood is taken to hold both,
unless it has none of the words a DISTINCT comparison is written with.  A
role's or a share's filter is parsed once a process, however long it is.
"""
from __future__ import annotations

import os

import pytest

os.environ.setdefault("SUPERTABLE_ORGANIZATION", "test_org")
os.environ.setdefault("SUPERTABLE_SUPERUSER_TOKEN", "test_token")

from supertable.utils import engine_reading as reading  # noqa: E402
from supertable.utils.sql_parser import SQLParser  # noqa: E402

HOLDS_BOTH = [
    "c IS DISTINCT FROM 5 OR c > 6",
    "(c IS DISTINCT FROM 5) OR (c = 5)",
    "5 IS DISTINCT FROM c OR 6 < c",
    "NOT (c IS NOT DISTINCT FROM 5) OR c > 6",
    "c IS NOT DISTINCT FROM 5 OR c > 6",                    # a NOT around it makes it the other
    "(c IS DISTINCT FROM 5 OR c > 6) AND k > 0",
    "c IS DISTINCT FROM 5 OR (c > 6 AND k > 0)",
    "c IS DISTINCT FROM 2 + 3 OR c > 6",
    "c::INTEGER IS DISTINCT FROM 5 OR c > 6",
    "c IS DISTINCT FROM CAST('5' AS BIGINT) OR c IN (8, 9)",
    "b IS NOT TRUE OR b = false",
    "b IS NOT FALSE OR b = false",
    "b IS TRUE OR b = false",
    "NOT (b IS TRUE) OR b = false",
    "s IS DISTINCT FROM 'x' OR s > 'z'",
    "d IS DISTINCT FROM DATE '2024-01-05' OR d > DATE '2024-01-06'",
    # a NOT stands for an OR: NOT (a AND b) is one
    "NOT (c IS NOT DISTINCT FROM 5 AND c <= 6)",
    "c IS DISTINCT FROM 5 AND c NOT BETWEEN 6 AND 8",
    "c IS DISTINCT FROM 5 AND k NOT IN (SELECT k FROM u)",
    # the two need not be about one column: that is not asked here
    "c IS DISTINCT FROM 5 OR k = 99",
    "c IS DISTINCT FROM 5 AND (k = 1 OR k = 2)",
]

HOLDS_ONE_OR_NEITHER = [
    "c IS DISTINCT FROM 5",
    "c IS NOT DISTINCT FROM 5",
    "c IS DISTINCT FROM 5 AND c IS DISTINCT FROM 7",
    "c IS DISTINCT FROM 5 AND k > 0 AND s LIKE 'a%'",
    "b IS NOT TRUE",
    "b IS TRUE AND k IN (1, 2, 3)",
    "(c IS NOT DISTINCT FROM 5 AND c <= 6) IS NOT TRUE",
    "c IS DISTINCT FROM 5 AND c NOT IN (6, 8)",
    "c IS DISTINCT FROM 5 AND s NOT LIKE 'a%'",
    "CASE WHEN c IS DISTINCT FROM 5 THEN true ELSE c > 6 END",
    "(c, c) IS DISTINCT FROM (5, 6)",
    # an OR, a NOT, and no such comparison
    "c = 5 OR c > 6",
    "(c <> 5 OR c IS NULL) OR c > 6",
    "coalesce(c, -1) <> 5 OR c > 6",
    "NOT (c = 5) OR c IS NULL",
    "c IS NULL OR c IS NOT NULL",
    "c NOT BETWEEN 1 AND 6 OR k = 2",
    "k NOT IN (SELECT k FROM u) OR c > 6",
    "s = 'IS DISTINCT FROM' OR s = 'IS NOT TRUE'",
    "k = 1",
]


@pytest.mark.parametrize("condition", HOLDS_BOTH)
def test_a_statement_with_such_a_comparison_and_an_or_is_one_that_does(condition):
    assert reading.engine_reading(f"SELECT k FROM t WHERE {condition}").distinct_beside_or is True
    assert reading.condition_holds_distinct_beside_or(condition) is True
    assert SQLParser("lake", f"SELECT k FROM t WHERE {condition}", "duckdb").distinct_beside_or() is True


@pytest.mark.parametrize("condition", HOLDS_ONE_OR_NEITHER)
def test_a_statement_with_one_of_the_two_or_neither_is_not(condition):
    assert reading.engine_reading(f"SELECT k FROM t WHERE {condition}").distinct_beside_or is False
    assert reading.condition_holds_distinct_beside_or(condition) is False
    assert SQLParser("lake", f"SELECT k FROM t WHERE {condition}", "duckdb").distinct_beside_or() is False


@pytest.mark.parametrize("sql", [
    # the comparison is a column of a subquery, the OR is around it
    "SELECT k FROM (SELECT k, c, (c IS DISTINCT FROM 5) AS f FROM t) WHERE f OR c > 6",
    "SELECT k FROM (SELECT k, (c IS DISTINCT FROM 5 OR c > 6) AS f FROM t) WHERE f",
    "WITH w AS (SELECT k, c AS z FROM t) SELECT k FROM w WHERE z IS DISTINCT FROM 5 OR z > 6",
    "SELECT c AS z, k FROM t WHERE z IS DISTINCT FROM 5 OR z > 6",
    "SELECT a.k FROM t a JOIN u b ON a.k = b.k AND (b.c IS DISTINCT FROM 5 OR b.c > 6)",
    "SELECT a.k FROM t a JOIN u b ON a.k IS NOT DISTINCT FROM b.k WHERE a.c = 1 OR a.c = 2",
    "SELECT k FROM t a WHERE EXISTS (SELECT 1 FROM u b WHERE b.k = a.k AND (b.c IS DISTINCT FROM 5 OR b.c > 6))",
    "SELECT k FROM t WHERE k NOT IN (SELECT k FROM u WHERE c IS DISTINCT FROM 5 OR c > 6)",
    "SELECT k FROM t GROUP BY k, c HAVING c IS DISTINCT FROM 5 OR c > 6",
    "SELECT k, count(*) FILTER (WHERE c IS DISTINCT FROM 5 OR c > 6) FROM t GROUP BY k",
    "SELECT k FROM t WHERE c IS DISTINCT FROM 5 UNION ALL SELECT k FROM u WHERE c = 1 OR c = 2",
    "SELECT k, (c IS DISTINCT FROM 5 OR c > 6) FROM t",
    "SELECT k FROM t ORDER BY (c IS DISTINCT FROM 5 OR c > 6)",
])
def test_wherever_in_the_query_the_two_stand(sql):
    assert reading.engine_reading(sql).distinct_beside_or is True


@pytest.mark.parametrize("sql", [
    "SELECT k, count(*) FROM t WHERE c >= 1 GROUP BY k ORDER BY 2 DESC LIMIT 5",
    "SELECT a.k FROM t a JOIN u b ON a.k IS NOT DISTINCT FROM b.k WHERE a.c = 1",
    "SELECT k FROM t WHERE c IS DISTINCT FROM 5 AND k IN (SELECT k FROM u WHERE c = 1)",
    "SELECT k FROM t WHERE flag IS NOT TRUE",
    "SELECT * FROM t",
    "SELECT k FROM t WHERE c = 1 OR c = 2",
])
def test_an_ordinary_query_is_not_one(sql):
    assert reading.engine_reading(sql).distinct_beside_or is False


def test_what_duckdb_reads_decides_not_the_words():
    # a text that names the words, a column called by them
    assert reading.engine_reading(
        "SELECT k FROM t WHERE s = 'a IS DISTINCT FROM b OR c' AND \"IS DISTINCT FROM\" = 1"
    ).distinct_beside_or is False
    # written in any case, over several lines, with a comment between
    assert reading.engine_reading(
        "SELECT k FROM t WHERE c is\n distinct /* x */ from 5 oR c > 6").distinct_beside_or is True


def test_a_condition_that_is_not_understood_is_taken_to_hold_both():
    assert reading.condition_holds_distinct_beside_or("c IS DISTINCT FROM") is True
    assert reading.condition_holds_distinct_beside_or("k = 1; DROP TABLE t OR b IS NOT TRUE") is True


def test_no_condition_holds_neither():
    for nothing in ("", "   ", None, 7):
        assert reading.condition_holds_distinct_beside_or(nothing) is False


def test_a_reading_that_does_not_say_is_taken_to_hold_both():
    # the field's default: a reading built without it (kept by a process
    # from before, or made by hand) is not one that says "no"
    bare = reading.EngineReading(template="SELECT 1", tables=(), names=frozenset())
    assert bare.distinct_beside_or is True


def test_a_parser_without_the_engines_reading_asks_for_it():
    for sql, holds in (("SELECT k FROM t WHERE c IS DISTINCT FROM 5 OR c > 6", True), ("SELECT k FROM t WHERE k = 1", False)):
        parser = SQLParser("lake", sql, "duckdb")
        parser._reading = None
        assert parser.distinct_beside_or() is holds, sql


@pytest.mark.parametrize("sql", [
    "SELECT current_setting('threads') FROM t WHERE c IS DISTINCT FROM 5 OR c > 6",
    "SELECT * FROM read_parquet('x.parquet') WHERE c IS DISTINCT FROM 5 OR c > 6",
])
def test_a_text_the_engine_does_not_read_holds_neither(sql):
    """It is refused where the statement is written, with its own error; what
    is done for it before that is what was always done."""
    parser = SQLParser("lake", "SELECT k FROM t", "duckdb")
    parser.original_query, parser._reading = sql, None
    with pytest.raises(ValueError):
        reading.engine_reading(sql)
    assert parser.distinct_beside_or() is False


def test_a_condition_is_read_once(monkeypatch):
    reading.reset_engine_reading()
    asked = []
    real = reading._ask

    def counting(statement, *parameters):
        asked.append(parameters)
        return real(statement, *parameters)

    monkeypatch.setattr(reading, "_ask", counting)
    text = "region IS DISTINCT FROM 'eu' OR region = 'us'"
    assert reading.condition_holds_distinct_beside_or(text) is True
    assert reading.condition_holds_distinct_beside_or(text) is True
    assert len(asked) == 1
    reading.reset_engine_reading()
    assert reading.condition_holds_distinct_beside_or(text) is True
    assert len(asked) == 2


# ---------------------------------------------------------------------------
# A WITH query: DuckDB ORs the filters of its uses into it
# ---------------------------------------------------------------------------
# ``WITH m AS (SELECT * FROM t) SELECT k FROM m WHERE c IS DISTINCT FROM 5
# UNION ALL SELECT k FROM m WHERE c > 6`` holds no OR, and DuckDB 1.5.5 hands
# ``c IS DISTINCT FROM 5 OR c > 6`` to the scan of ``t`` (its
# ``cte_filter_pusher``, for a WITH query used twice or written AS
# MATERIALIZED).  Whether it is used twice is not asked.

WITH_AND_DISTINCT = [
    "WITH m AS (SELECT * FROM t) SELECT k FROM m WHERE c IS DISTINCT FROM 5 UNION ALL SELECT k FROM m WHERE c > 6",
    "WITH m AS MATERIALIZED (SELECT * FROM t) SELECT k FROM m WHERE c IS DISTINCT FROM 5",
    "WITH m AS (SELECT * FROM t) SELECT (SELECT count(*) FROM m WHERE c IS DISTINCT FROM 5), "
    "(SELECT count(*) FROM m WHERE c = 7)",
    "WITH m AS (SELECT * FROM t) SELECT k FROM m WHERE c IS DISTINCT FROM 5 "
    "UNION ALL SELECT k FROM m WHERE c IS DISTINCT FROM 7",
    "WITH m AS (SELECT * FROM t) SELECT k FROM m WHERE c IS DISTINCT FROM 5",
    "WITH m AS (SELECT * FROM t WHERE c IS DISTINCT FROM 5) SELECT k FROM m WHERE c > 6 "
    "UNION ALL SELECT k FROM m WHERE k > 0",
    "SELECT * FROM (WITH m AS (SELECT * FROM t) SELECT k FROM m WHERE b IS NOT TRUE) q",
    "SELECT k FROM t WHERE k IN (WITH m AS (SELECT * FROM u) SELECT k FROM m WHERE c IS DISTINCT FROM 5)",
    "WITH RECURSIVE r AS (SELECT k, c FROM t WHERE c IS DISTINCT FROM 5 UNION ALL "
    "SELECT k, c FROM r WHERE false) SELECT k FROM r",
]

WITH_AND_NO_DISTINCT = [
    "WITH m AS (SELECT * FROM t) SELECT k FROM m WHERE c = 5 UNION ALL SELECT k FROM m WHERE c > 6",
    "WITH m AS (SELECT * FROM t) SELECT DISTINCT k FROM m",
    "WITH m AS (SELECT * FROM t) SELECT count(DISTINCT k) FROM m WHERE c > 6",
]


@pytest.mark.parametrize("sql", WITH_AND_DISTINCT)
def test_a_with_query_counts_as_an_or(sql):
    assert reading.engine_reading(sql).distinct_beside_or is True
    assert SQLParser("lake", sql, "duckdb").distinct_beside_or() is True


@pytest.mark.parametrize("sql", WITH_AND_NO_DISTINCT + [
    "SELECT k FROM t WHERE c IS DISTINCT FROM 5",
    "SELECT DISTINCT k FROM t WHERE c > 5 OR c < 2",
    "SELECT count(DISTINCT k) FROM t WHERE c > 5 OR c < 2",
])
def test_a_with_query_without_such_a_comparison_is_not_one(sql):
    assert reading.engine_reading(sql).distinct_beside_or is False


def test_a_with_query_in_a_row_filter():
    assert reading.condition_holds_distinct_beside_or(
        "k IN (WITH m AS (SELECT 1 AS k) SELECT k FROM m WHERE k IS DISTINCT FROM 5)") is True
    assert reading.condition_holds_distinct_beside_or(
        "k IN (WITH m AS (SELECT 1 AS k) SELECT k FROM m WHERE k = 5)") is False


# ---------------------------------------------------------------------------
# What a filter costs a read
# ---------------------------------------------------------------------------

def _counting(monkeypatch) -> list:
    asked = []
    real = reading._ask

    def counting(statement, *parameters):
        asked.append(parameters)
        return real(statement, *parameters)

    monkeypatch.setattr(reading, "_ask", counting)
    return asked


@pytest.mark.parametrize("text", [
    "region = 'eu' OR region = 'us'",
    "k = 1; DROP TABLE t",
    "\"Distinctness\" > 0 OR k < 0",                    # a word inside a word is a word: parsed, says no
])
def test_a_filter_without_the_words_of_such_a_comparison_is_not_parsed(monkeypatch, text):
    reading.reset_engine_reading()
    asked = _counting(monkeypatch)
    answer = reading.condition_holds_distinct_beside_or(text)
    assert answer is False
    if "istinct" not in text:
        assert asked == []


@pytest.mark.parametrize("words", ["IS DISTINCT FROM", "is not distinct from", "IS TRUE", "Is Not True",
                                   "IS FALSE", "IS NOT FALSE"])
def test_each_spelling_of_such_a_comparison_is_found(words):
    reading.reset_engine_reading()
    value = "" if "TRUE" in words.upper() or "FALSE" in words.upper() else " 5"
    assert reading.condition_holds_distinct_beside_or(f"c {words}{value} OR c > 6") is True


def _long(condition: str) -> str:
    """*condition* beside a list of values longer than a text the readings keep."""
    text = f"({condition}) AND k IN ({', '.join(str(i) for i in range(6000))})"
    assert len(text) > reading._REMEMBERED_CHARS
    return text


def test_a_long_filter_is_parsed_once(monkeypatch):
    """A role's filter can list thousands of values, and it is asked of on
    every read under the role (a5c33c3 parses it again on every read for
    the zone it may hold; this question adds no parse of its own)."""
    reading.reset_engine_reading()
    asked = _counting(monkeypatch)
    holds, spelt_true = _long("c IS DISTINCT FROM 5 OR c > 6"), _long("c = 5 OR c > 6 OR b IS NOT TRUE")
    for _ in range(4):
        assert reading.condition_holds_distinct_beside_or(holds) is True
        assert reading.condition_holds_distinct_beside_or(spelt_true) is True
    assert len(asked) == 2
    # a long one without the words is never parsed
    assert reading.condition_holds_distinct_beside_or(_long("c = 5 OR c > 6")) is False
    assert len(asked) == 2
    # and the answers go with the others
    reading.reset_engine_reading()
    assert reading.condition_holds_distinct_beside_or(holds) is True
    assert len(asked) == 3


def test_a_long_filter_is_kept_by_its_digest_not_its_text():
    reading.reset_engine_reading()
    text = _long("c IS DISTINCT FROM 5 OR c > 6")
    assert reading.condition_holds_distinct_beside_or(text) is True
    assert text not in reading._DISTINCT_OF_CONDITIONS
    assert all(len(repr(key)) < 200 for key in reading._DISTINCT_OF_CONDITIONS)
    # a text one character apart is another text
    other = text[:-1] + " )"
    assert reading.condition_holds_distinct_beside_or(other) is True
    assert len(reading._DISTINCT_OF_CONDITIONS) == 2

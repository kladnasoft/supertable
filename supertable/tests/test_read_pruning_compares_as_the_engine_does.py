"""
A file is ruled out only by the comparison the engine makes.

Read pruning drops the files whose stored bounds show that no row of theirs
can meet the query's ``WHERE``.  It is right only if "can meet" means what the
engine means by it, and for numbers the engine's meaning depends on how the
literal is written:

* ``k = 9007199254740992e0`` compares a BIGINT column as DOUBLE, and past 2^53
  a DOUBLE holds every second whole number: 9007199254740993 equals it;
* ``f = 0.1`` compares a FLOAT column with the FLOAT that 0.1 becomes, which is
  0.100000001490116, and not with the DOUBLE 0.1;
* ``k >= CAST(1.1 AS INTEGER)`` compares with 1, and
  ``t >= CAST('2024-01-01 23:59:59' AS DATE)`` with that day's midnight.

The pruner compared every number exactly and took the value under a cast for
the value of the cast, so in each of these a file whose rows the engine
returns was left out of the read, and the query came back short without an
error.  An audit of 3.5.9 reproduced the first and the third through the
public reader; the second is the same mistake on another column type.

Here the oracle is DuckDB itself.  Every table has one file a value, each row
carrying the number of its file, so "the files holding a row the engine
returns" is one query.  For thousands of predicates built from the stored
values, their neighbours and every way of writing them, each of those files
must be among the files the pruner keeps.
"""
from __future__ import annotations

import decimal
import itertools
import os
import random
from datetime import date, datetime

import duckdb
import polars as pl
import pyarrow.parquet as pq
import pytest

from supertable import processing
from supertable.data_classes import PredInterval
from supertable.processing import (
    STATS_SCHEMA,
    _pred_overlaps_stored,
    _stats_rows_for_metadata,
    prune_files_by_predicates,
)
from supertable.utils import sql_parser
from supertable.utils.sql_parser import SQLParser

SUPER = "maindb"
TWO_53 = 2 ** 53
TWO_24 = 2 ** 24


# ---------------------------------------------------------------------------
# One file a value, and the two answers
# ---------------------------------------------------------------------------

class _Table:
    """A table of one-row files, written as the library writes them."""

    def __init__(self, folder, dtype, values):
        self.values = list(values)
        self.paths = []
        for number, value in enumerate(self.values):
            path = str(folder / f"file_{number}.parquet")
            pl.DataFrame({"k": pl.Series([value], dtype=dtype), "src": [number]}).write_parquet(
                path, statistics=True)
            self.paths.append(path)
        rows = []
        for path in self.paths:
            rows.extend(_stats_rows_for_metadata(path, pq.read_metadata(path)))
        self.stats = pl.DataFrame(rows, schema=STATS_SCHEMA)
        self.engine = duckdb.connect()
        files = "[" + ", ".join(f"'{p}'" for p in self.paths) + "]"
        self.engine.execute(f"CREATE TABLE t AS SELECT * FROM read_parquet({files})")
        self.column_type = self.engine.execute("SELECT typeof(k) FROM t LIMIT 1").fetchone()[0]

    def files_the_engine_returns_rows_of(self, predicate: str):
        """The numbers of the files holding a matching row, or ``None`` when
        the engine refuses the query (then there is nothing to compare)."""
        try:
            rows = self.engine.execute(f"SELECT DISTINCT src FROM t WHERE {predicate}").fetchall()
        except duckdb.Error:
            return None
        return {row[0] for row in rows}

    def files_kept(self, predicate: str) -> set:
        query = f"SELECT src FROM t WHERE {predicate}"
        occurrences = SQLParser(SUPER, query, "duckdb").get_predicate_constraints().get((SUPER, "t"))
        kept = prune_files_by_predicates(self.paths, self.stats, occurrences) if occurrences else self.paths
        return {self.paths.index(path) for path in kept}

    def lost_by(self, predicates) -> list:
        """Every predicate for which a file with a matching row is not kept."""
        lost, compared = [], 0
        for predicate in predicates:
            wanted = self.files_the_engine_returns_rows_of(predicate)
            if wanted is None:
                continue
            compared += 1
            kept = self.files_kept(predicate)
            if not wanted <= kept:
                lost.append((predicate, sorted(self.values[n] for n in wanted - kept)))
        assert compared > len(predicates) // 3, "most of these the engine must accept"
        return lost


def _written(number) -> list:
    """*number* in the ways a query can write it."""
    forms = []
    if isinstance(number, int):
        forms += [str(number), f"{number}.0", f"{number}e0", f"{number}.5"]
        if abs(number) < 10 ** 15:
            forms.append(f"{number}.25e0")
    else:
        text = repr(number)
        if "e" in text or "inf" in text or "nan" in text:
            forms.append(text if "e" in text else f"'{text}'::DOUBLE")
        else:
            forms += [text, f"{text}e0"]
            if number == int(number) and abs(number) < 1e18:
                forms.append(str(int(number)))
    return forms


CASTS = ["INTEGER", "BIGINT", "HUGEINT", "TINYINT", "UBIGINT", "DOUBLE", "FLOAT", "REAL",
         "DECIMAL(20,1)", "DECIMAL(38,0)", "VARCHAR"]
OPERATORS = ["=", "<", "<=", ">", ">="]


#: The predicates of one table are a few thousand.  All of them are compared
#: with ``SUPERTABLE_PRUNING_GRID=full``; otherwise a fixed sample of them is,
#: the same every run.
FULL_GRID = os.environ.get("SUPERTABLE_PRUNING_GRID", "").lower() == "full"
SAMPLE = 350


def _predicates(numbers, seed: int) -> list:
    every = _every_predicate(numbers, seed)
    if FULL_GRID or len(every) <= SAMPLE:
        return every
    return random.Random(seed + 7).sample(every, SAMPLE)


def _every_predicate(numbers, seed: int) -> list:
    literals = sorted({form for number in numbers for form in _written(number)})
    random.Random(seed).shuffle(literals)
    out = []
    for literal in literals:
        for operator in OPERATORS:
            out.append(f"k {operator} {literal}")
        out.append(f"{literal} < k")
        out.append(f"{literal} >= k")
        out.append(f"k = -({literal})")
    for literal in literals[:40]:
        for cast in CASTS:
            out.append(f"k = CAST({literal} AS {cast})")
            out.append(f"k >= {literal}::{cast}")
            out.append(f"k < TRY_CAST({literal} AS {cast})")
            out.append(f"k <= CAST('{literal}' AS {cast})")
    pairs = list(itertools.combinations(literals, 2))
    random.Random(seed + 1).shuffle(pairs)
    for low, high in pairs[:260]:
        out.append(f"k BETWEEN {low} AND {high}")
        out.append(f"k BETWEEN {high} AND {low}")
        out.append(f"k IN ({low}, {high})")
        out.append(f"k >= {low} AND k <= {high}")
        out.append(f"k > {low} AND k < {high}")
        out.append(f"k >= {low} AND k > {high}")
        out.append(f"k <= {low} AND k < {high}")
    for trio in list(itertools.combinations(literals, 3))[:120]:
        out.append("k IN (" + ", ".join(trio) + ")")
    return out


def _around(values, step=1) -> list:
    return sorted({v + d for v in values for d in (-2 * step, -step, 0, step, 2 * step)})


BIG = [TWO_53 - 1, TWO_53, TWO_53 + 1, TWO_53 + 2, TWO_53 + 3, TWO_53 + 4, TWO_53 + 5,
       2 ** 62 + 1, 2 ** 63 - 1]
WHOLE = [0, 1, 2, 3, 100] + BIG + [-v for v in BIG] + [-(2 ** 63)]


# ---------------------------------------------------------------------------
# Whole numbers
# ---------------------------------------------------------------------------

def test_a_bigint_column_keeps_every_file_the_engine_returns_rows_of(tmp_path):
    table = _Table(tmp_path, pl.Int64, WHOLE)
    assert table.column_type == "BIGINT"

    assert table.lost_by(_predicates(_around(WHOLE[:16]) + WHOLE, seed=1)) == []


def test_the_audit_s_two_queries():
    """As found: ``k = 9007199254740992e0`` returned one row of two, and
    ``k >= CAST(1.1 AS INTEGER)`` the row of 2 without the row of 1."""
    def kept(predicate, low, high):
        occurrence = SQLParser(SUPER, f"SELECT * FROM t WHERE {predicate}", "duckdb") \
            .get_predicate_constraints()[(SUPER, "t")][0]
        if not occurrence:
            return True
        return _pred_overlaps_stored(occurrence["k"], ("bigint", low, high))

    assert kept("k = 9007199254740992e0", TWO_53 + 1, TWO_53 + 1), "the rounded one"
    assert kept("k = 9007199254740992e0", TWO_53, TWO_53)
    assert not kept("k = 9007199254740992e0", TWO_53 + 2, TWO_53 + 2)
    assert not kept("k = 9007199254740992", TWO_53 + 1, TWO_53 + 1), "a whole number is exact"
    assert not kept("k = 9007199254740992.0", TWO_53 + 1, TWO_53 + 1), "and so is a DECIMAL"

    assert kept("k >= CAST(1.1 AS INTEGER)", 1, 1)
    assert kept("k >= CAST(1.1 AS INTEGER)", 2, 2)


@pytest.mark.parametrize("dtype, kind, values", [
    (pl.Int32, "INTEGER", [0, 1, 2, TWO_24, TWO_24 + 1, 2 ** 31 - 1, -(2 ** 31), -TWO_24 - 1]),
    (pl.Int8, "TINYINT", [-128, -1, 0, 1, 127]),
    (pl.UInt32, "UINTEGER", [0, 1, TWO_24 + 1, 2 ** 32 - 1]),
    (pl.UInt64, "UBIGINT", [0, 1, TWO_53 + 1, 2 ** 63 - 1]),
])
def test_the_other_whole_number_columns_do_too(tmp_path, dtype, kind, values):
    table = _Table(tmp_path, dtype, values)
    assert table.column_type == kind

    assert table.lost_by(_predicates(_around(values), seed=2)) == []


def test_a_boolean_column_does_too(tmp_path):
    table = _Table(tmp_path, pl.Boolean, [True, False])
    assert table.column_type == "BOOLEAN"
    predicates = ["k = TRUE", "k = FALSE", "k", "NOT k", "k = 1", "k = 0", "k > 0", "k >= 1",
                  "k < 1", "k = 'true'", "k = CAST(1 AS BOOLEAN)", "k IN (TRUE, FALSE)",
                  "k = 1e0", "k = 0.0", "k BETWEEN FALSE AND TRUE", "k > FALSE", "k < TRUE"]

    assert table.lost_by(predicates) == []
    assert table.files_kept("k = TRUE") == {0} and table.files_kept("k = FALSE") == {1}


# ---------------------------------------------------------------------------
# FLOAT and DOUBLE
# ---------------------------------------------------------------------------

def _as_float32(number: float) -> float:
    return pl.Series([number], dtype=pl.Float32)[0]


DOUBLES = [0.0, 0.1, 0.2, 0.30000000000000004, 0.5, 1.0, 1.5, -0.1, 1e-300, 1e300, 3.4e38,
           float(TWO_53), float(TWO_53 + 2), float(TWO_24), float(TWO_24 + 1), 123456.789]


def test_a_double_column_keeps_every_file_the_engine_returns_rows_of(tmp_path):
    table = _Table(tmp_path, pl.Float64, DOUBLES)
    assert table.column_type == "DOUBLE"
    numbers = DOUBLES + [TWO_53 - 1, TWO_53, TWO_53 + 1, TWO_53 + 2, TWO_53 + 3, TWO_24, TWO_24 + 1,
                         0, 1, 2, -1, 0.25, 0.3, 0.10000000149011612, 123456.789, 123456.79]

    assert table.lost_by(_predicates(numbers, seed=3)) == []


def test_a_float_column_keeps_every_file_the_engine_returns_rows_of(tmp_path):
    """The FLOAT that a literal becomes is not the DOUBLE it is written as."""
    floats = [0.0, 0.1, 0.2, 0.3, 0.5, 1.0, 1.5, -0.1, 1e-30, 1e30, 3.4e38, float(TWO_24),
              float(TWO_24 + 2), 123456.789, 16777217.0]
    table = _Table(tmp_path, pl.Float32, floats)
    assert table.column_type == "FLOAT"
    numbers = floats + [_as_float32(f) for f in floats] + [
        TWO_24 - 1, TWO_24, TWO_24 + 1, TWO_24 + 2, TWO_24 + 3, 0, 1, 2, -1, 0.25,
        0.10000000149011612, 0.1000000015, 0.100000001, 123456.79, 123456.7890625]

    assert table.lost_by(_predicates(numbers, seed=4)) == []


def test_the_float_that_a_tenth_becomes(tmp_path):
    """One query of the above, by itself: it lost its only row."""
    table = _Table(tmp_path, pl.Float32, [0.1, 0.2])

    assert table.files_the_engine_returns_rows_of("k = 0.1") == {0}
    assert 0 in table.files_kept("k = 0.1")
    assert table.files_kept("k = 0.1") == {0}, "and the other file is still ruled out"
    assert table.files_the_engine_returns_rows_of("k = 1e-1") == set(), "as a DOUBLE it is another number"


def test_a_file_whose_bounds_are_not_numbers_is_kept():
    nan = float("nan")
    for pred in (PredInterval("numeric", 1.0, True, None, True),
                 PredInterval("numeric", decimal.Decimal("1.5"), True, 2, True)):
        assert _pred_overlaps_stored(pred, ("double", nan, nan)) is True
        assert _pred_overlaps_stored(pred, ("double", 0.0, nan)) is True


def test_bounds_that_cannot_be_compared_rule_nothing_out():
    for stored in (("bigint", "a", "b"), ("double", "a", "b"), ("bigint", None, None)):
        assert _pred_overlaps_stored(PredInterval("numeric", 1, True, 2, True), stored) is True
        assert _pred_overlaps_stored(PredInterval("numeric", 1.0, True, 2.0, True), stored) is True
    huge = 10 ** 400     # no DOUBLE holds it
    assert _pred_overlaps_stored(PredInterval("numeric", huge, True, None, True), ("double", 1.0, 2.0)) is True


# ---------------------------------------------------------------------------
# Pruning is still what it was where it was right
# ---------------------------------------------------------------------------

def test_whole_numbers_are_still_ruled_out_to_the_file(tmp_path):
    values = [1, 2, 3, 100, TWO_53, TWO_53 + 1, TWO_53 + 2]
    table = _Table(tmp_path, pl.Int64, values)

    def kept(predicate):
        return sorted(values[n] for n in table.files_kept(predicate))

    assert kept("k = 2") == [2]
    assert kept("k = 2.0") == [2]
    assert kept("k = 2e0") == [2]
    assert kept("k > 3") == [100, TWO_53, TWO_53 + 1, TWO_53 + 2]
    assert kept("k > 2.5 AND k < 100.5") == [3, 100]
    assert kept("k BETWEEN 2 AND 3") == [2, 3]
    assert kept("k IN (1, 100)") == [1, 2, 3, 100], "the least and the greatest of the list"
    assert kept(f"k = {TWO_53 + 1}") == [TWO_53 + 1], "exact to the last whole number"
    assert kept(f"k > {TWO_53}") == [TWO_53 + 1, TWO_53 + 2]
    assert kept(f"k = {TWO_53}e0") == [TWO_53, TWO_53 + 1], "as DOUBLE, two of them are one"
    assert kept(f"k > {TWO_53}e0") == [TWO_53 + 2]
    assert kept("k = CAST(2 AS BIGINT)") == [2]
    assert kept("k = CAST(2 AS DOUBLE)") == [2]
    assert kept("k > 5 AND k < 3") != values, "a predicate nothing can meet still rules files out"


def test_doubles_are_still_ruled_out_to_the_file(tmp_path):
    values = [0.1, 0.2, 0.5, 1.5, 100.0]
    table = _Table(tmp_path, pl.Float64, values)

    def kept(predicate):
        return sorted(values[n] for n in table.files_kept(predicate))

    assert kept("k = 0.5") == [0.5]
    assert kept("k = 0.1") == [0.1]
    assert kept("k = 1e-1") == [0.1]
    assert kept("k > 1") == [1.5, 100.0]
    assert kept("k BETWEEN 0.15 AND 0.6") == [0.2, 0.5]
    assert kept("k <= 2e-1") == [0.1, 0.2]
    assert kept("k < 2e-1") == [0.1], "a DOUBLE literal is compared as it is"
    assert kept("k < 0.2") == [0.1, 0.2], "any other is moved outwards: the file at the bound stays"
    assert kept("k < 0.19") == [0.1]
    assert kept("k > 100") == [100.0] and kept("k > 100.01") != values


# ---------------------------------------------------------------------------
# What a literal is read as
# ---------------------------------------------------------------------------

def _value(text: str):
    predicate = SQLParser(SUPER, f"SELECT * FROM t WHERE k = {text}", "duckdb") \
        .get_predicate_constraints()[(SUPER, "t")][0]
    return predicate["k"].lo if predicate else None


@pytest.mark.parametrize("text, expected", [
    ("5", 5), ("-5", -5), ("0", 0), ("9223372036854775808", 2 ** 63),
    ("1_000", 1000), ("TRUE", 1), ("FALSE", 0),
    ("1.5", decimal.Decimal("1.5")), ("0.1", decimal.Decimal("0.1")), ("-0.1", decimal.Decimal("-0.1")),
    (".5", decimal.Decimal("0.5")), ("2.", decimal.Decimal("2")),
    ("9007199254740993.0", decimal.Decimal("9007199254740993.0")),
    ("1e3", 1000.0), ("1E3", 1000.0), ("-1e3", -1000.0), ("9007199254740993e0", 9007199254740992.0),
    ("1.5e0", 1.5),
])
def test_a_number_is_kept_as_the_kind_it_is_written_as(text, expected):
    value = _value(text)

    assert type(value) is type(expected) and value == expected


@pytest.mark.parametrize("text", [
    "1e999", "-1e999",                                  # no DOUBLE
    "1." + "0" * 34, "0." + "1" * 40,                   # too long to be told a DECIMAL from a DOUBLE
    str(2 ** 127), str(2 ** 128), "-" + str(2 ** 127 + 1),   # unsigned 128 bits, or a DOUBLE
    "340282366920938463463374607431768211455",          # becomes infinity as a FLOAT
])
def test_a_number_that_cannot_be_told_gives_no_bound(text):
    assert _value(text) is None


@pytest.mark.parametrize("text, expected", [
    ("CAST(5 AS INTEGER)", 5), ("CAST(5 AS BIGINT)", 5), ("5::UINTEGER", 5), ("CAST(-5 AS SMALLINT)", -5),
    ("TRY_CAST(5 AS UBIGINT)", 5), ("CAST(TRUE AS INTEGER)", 1), ("-(5)", -5), ("- -5", 5),
    ("CAST(5 AS DOUBLE)", 5.0), ("CAST(1.5 AS DOUBLE)", 1.5), ("CAST(1e3 AS DOUBLE)", 1000.0),
    ("CAST(9007199254740993 AS DOUBLE)", 9007199254740992.0),
    ("CAST('abc' AS VARCHAR)", "abc"), ("'abc'::TEXT", "abc"),
    ("CAST('2024-01-01' AS DATE)", datetime(2024, 1, 1)),
    ("CAST('2024-01-01 23:59:59' AS DATE)", datetime(2024, 1, 1)),
    ("DATE '2024-01-01'", datetime(2024, 1, 1)),
    ("CAST('2024-01-01 10:20:30' AS TIMESTAMP)", datetime(2024, 1, 1, 10, 20, 30)),
    ("TIMESTAMP '2024-01-01 10:20:30.123456'", datetime(2024, 1, 1, 10, 20, 30, 123456)),
    ("CAST('2024-01-01 10:20:30' AS TIMESTAMP_S)", datetime(2024, 1, 1, 10, 20, 30)),
    ("CAST('2024-01-01 10:20:30.123' AS TIMESTAMP_MS)", datetime(2024, 1, 1, 10, 20, 30, 123000)),
    ("CAST('2024-01-01 10:20:30' AS TIMESTAMPTZ)", datetime(2024, 1, 1, 10, 20, 30)),
])
def test_a_cast_that_leaves_no_doubt_gives_its_value(text, expected):
    value = _value(text)

    assert type(value) is type(expected) and value == expected


@pytest.mark.parametrize("text", [
    "CAST(1.1 AS INTEGER)", "CAST(1.5 AS BIGINT)", "CAST(2.5e0 AS INTEGER)", "1.9::INT",     # rounded
    "TRY_CAST(1.1 AS INTEGER)",
    "CAST('5' AS INTEGER)", "'5'::BIGINT",                # a text column is then compared as numbers
    "CAST(5 AS VARCHAR)", "CAST(1.5 AS VARCHAR)",
    "CAST(0.1 AS DOUBLE)",                                # how it is converted is the engine's
    "CAST(0.1 AS FLOAT)", "CAST(5 AS REAL)", "CAST(16777217 AS FLOAT)",
    "CAST(1.15 AS DECIMAL(3,1))", "CAST(5 AS DECIMAL(10,2))",
    "CAST(170141183460469231731687303715884105728 AS DOUBLE)",
    "CAST(5 AS BOOLEAN)", "CAST('abc' AS INTEGER)", "CAST('x' AS BLOB)",
    "CAST('2024-01-01 10:20:30.5' AS TIMESTAMP_S)",       # rounded to the second
    "CAST('2024-01-01 10:20:30.1234' AS TIMESTAMP_MS)",
    "CAST(20240101 AS DATE)", "CAST('not a date' AS DATE)", "CAST('2024-01-01' AS TIME)",
    "CAST(CAST('2024-01-01' AS DATE) AS TIMESTAMP)",
    # a precision on the type cuts or rounds the text
    "CAST('2024-01-01 10:20:30.123456' AS TIMESTAMP(3))", "'2024-01-01 10:20:30.9'::DATETIME(0)",
    "CAST('2024-01-01 10:20:30' AS TIMESTAMP(6))",
    # a minus in front of a cast is taken in the type cast to, and an unsigned one wraps
    "-CAST(5 AS UTINYINT)", "-5::UINTEGER", "-CAST(5 AS INTEGER)", "CAST(-CAST(5 AS UTINYINT) AS DOUBLE)",
    # the 128-bit types: compared as DOUBLE between two ends, and not the nearest DOUBLE when cast
    "CAST(5 AS HUGEINT)", "5::UHUGEINT", "CAST(CAST(-9007199254740994 AS HUGEINT) AS DOUBLE)",
    # a DECIMAL of many decimals is not converted to the nearest DOUBLE by the engine
    "CAST(0.8750000000000000000000000000000 AS DOUBLE)", "CAST(0.5000000000000000 AS DOUBLE)",
])
def test_a_cast_that_can_change_the_value_gives_no_bound(text):
    assert _value(text) is None


def test_the_values_of_one_comparison_are_one_type():
    """``IN`` and ``BETWEEN`` are compared as DOUBLE once one end is a DOUBLE."""
    def interval(predicate):
        occurrence = SQLParser(SUPER, f"SELECT * FROM t WHERE {predicate}", "duckdb") \
            .get_predicate_constraints()[(SUPER, "t")][0]
        return occurrence.get("k")

    both = interval(f"k BETWEEN 1 AND {TWO_53}e0")
    assert (type(both.lo), type(both.hi)) == (float, float) and (both.lo, both.hi) == (1.0, float(TWO_53))
    exact = interval("k BETWEEN 1 AND 2.5")
    assert (type(exact.lo), type(exact.hi)) == (int, decimal.Decimal)
    listed = interval(f"k IN ({TWO_53 + 3}, 1e0, 2)")
    assert (type(listed.lo), type(listed.hi)) == (float, float)
    assert listed.hi == float(TWO_53 + 4), "the DOUBLE that whole number becomes"

    assert interval("k BETWEEN 0.1 AND 1e3") is None, "0.1 as a DOUBLE is the engine's to make"
    assert interval(f"k IN ({2 ** 64}, 1e0)") is None
    assert interval("k IN (0.5, 1e0)").lo == 0.5, "a DECIMAL a DOUBLE holds exactly is taken"
    assert interval("k IN (0.50000000000000000000000, 1e0)") is None, "but not one of many decimals"
    assert interval(f"k IN ({TWO_53 + 1}, {2 ** 128})") is None, "a number that large is a DOUBLE"


def test_two_bounds_of_one_value_are_merged_only_when_they_are_compared_alike():
    """``k >= 2^53`` as a DOUBLE and ``k > 2^53`` as a whole number are both
    met by 2^53 + 1.  Merged into "above 2^53 as a DOUBLE" they are not."""
    as_double, exactly = float(TWO_53), TWO_53

    assert sql_parser._max_lower(5, True, 5, False) == (5, False)
    assert sql_parser._max_lower(5.0, True, 5.0, False) == (5.0, False)
    assert sql_parser._min_upper(5, False, 5, True) == (5, False)

    low, inclusive = sql_parser._max_lower(as_double, True, exactly, False)
    assert (type(low), low, inclusive) == (int, exactly, False), "one of the two, as it is"
    low, inclusive = sql_parser._max_lower(exactly, False, as_double, True)
    assert (type(low), low, inclusive) == (int, exactly, False)
    low, inclusive = sql_parser._max_lower(exactly, True, as_double, False)
    assert (type(low), low, inclusive) == (float, as_double, False)
    high, inclusive = sql_parser._min_upper(as_double, True, exactly, False)
    assert (type(high), high, inclusive) == (int, exactly, False)
    high, inclusive = sql_parser._min_upper(as_double, True, exactly, True)
    assert (high, inclusive) == (as_double, True)

    occurrence = SQLParser(
        SUPER, f"SELECT * FROM t WHERE k >= {TWO_53}e0 AND k > {TWO_53}", "duckdb",
    ).get_predicate_constraints()[(SUPER, "t")][0]
    assert _pred_overlaps_stored(occurrence["k"], ("bigint", TWO_53 + 1, TWO_53 + 1)) is True


# ---------------------------------------------------------------------------
# Points in time under a cast
# ---------------------------------------------------------------------------

@pytest.fixture
def in_utc():
    """The session's zone is known, so no hours are added around a bound and
    a bound that is off by some hours shows."""
    processing.reset_session_timezone()
    processing.set_session_timezone("UTC")
    yield
    processing.reset_session_timezone()


MOMENTS = [datetime(2024, 1, 1, 0, 0, 0), datetime(2024, 1, 1, 5, 0, 0), datetime(2024, 1, 1, 10, 0, 0),
           datetime(2024, 1, 1, 10, 0, 0, 400000), datetime(2024, 1, 1, 10, 0, 0, 600000),
           datetime(2024, 1, 1, 10, 0, 1), datetime(2024, 1, 1, 23, 59, 59),
           datetime(2024, 1, 2, 0, 0, 0), datetime(2024, 1, 2, 0, 0, 0, 1), datetime(2023, 12, 31, 23, 59, 59)]
TEXTS = ["2024-01-01", "2024-01-02", "2024-01-01 10:00:00", "2024-01-01 23:59:59",
         "2024-01-01 10:00:00.5", "2024-01-01 10:00:00.6", "2024-01-01 10:00:00.4",
         "2024-01-01 10:00:00.123456", "2024-01-01 00:00:00", "2024-01-01 10:00:00.1234"]
MOMENT_TYPES = ["DATE", "TIMESTAMP", "TIMESTAMP_S", "TIMESTAMP_MS", "TIMESTAMP_NS", "DATETIME"]


def _moment_predicates() -> list:
    out = []
    for text, kind, operator in itertools.product(TEXTS, MOMENT_TYPES, OPERATORS):
        out.append(f"k {operator} CAST('{text}' AS {kind})")
        out.append(f"CAST('{text}' AS {kind}) {operator} k")
    for text, operator in itertools.product(TEXTS, OPERATORS):
        out.append(f"k {operator} '{text}'")
        out.append(f"k {operator} TIMESTAMP '{text}'")
        out.append(f"k {operator} DATE '{text[:10]}'")
    for low, high in itertools.combinations(TEXTS, 2):
        out.append(f"k BETWEEN CAST('{low}' AS DATE) AND CAST('{high}' AS TIMESTAMP_S)")
        out.append(f"k BETWEEN DATE '{low[:10]}' AND TIMESTAMP '{high}'")
    return out


def test_a_timestamp_column_keeps_every_file_the_engine_returns_rows_of(tmp_path, in_utc):
    table = _Table(tmp_path, pl.Datetime("us"), MOMENTS)
    assert table.column_type == "TIMESTAMP"

    assert table.lost_by(_moment_predicates()) == []


def test_a_date_column_does_too(tmp_path, in_utc):
    days = [date(2023, 12, 31), date(2024, 1, 1), date(2024, 1, 2), date(2024, 1, 3)]
    table = _Table(tmp_path, pl.Date, days)
    assert table.column_type == "DATE"

    assert table.lost_by(_moment_predicates()) == []


def test_the_time_of_day_a_date_cast_drops(tmp_path, in_utc):
    """One query of the above, by itself: five in the morning is not before
    ``CAST('2024-01-01 23:59:59' AS DATE)``, which is that day's midnight."""
    table = _Table(tmp_path, pl.Datetime("us"), [datetime(2024, 1, 1, 5), datetime(2023, 12, 31, 5)])

    assert table.files_the_engine_returns_rows_of("k >= CAST('2024-01-01 23:59:59' AS DATE)") == {0}
    assert table.files_kept("k >= CAST('2024-01-01 23:59:59' AS DATE)") == {0}


# ---------------------------------------------------------------------------
# What a second look at the pruner found (a review of the change above)
# ---------------------------------------------------------------------------

class _Mixed(_Table):
    """A table whose files do not agree about the type of ``k``: a file a
    value, the types in turn.  Read together, ``k`` has a type none of the
    files may have."""

    def __init__(self, folder, groups, zone=None, nocase=False):
        self.values, self.paths = [], []
        for dtype, values in groups:
            for value in values:
                number = len(self.paths)
                path = str(folder / f"file_{number}.parquet")
                pl.DataFrame({"k": pl.Series([value], dtype=dtype), "src": [number],
                              "other": [number]}).write_parquet(path, statistics=True)
                self.paths.append(path)
                self.values.append(value)
        rows = []
        for path in self.paths:
            rows.extend(_stats_rows_for_metadata(path, pq.read_metadata(path)))
        self.stats = pl.DataFrame(rows, schema=STATS_SCHEMA)
        self.engine = duckdb.connect()
        if nocase:
            self.engine.execute("PRAGMA default_collation='nocase'")
        if zone:
            self.engine.execute(f"SET TimeZone='{zone}'")
        files = "[" + ", ".join(f"'{p}'" for p in self.paths) + "]"
        self.engine.execute(f"CREATE VIEW t AS SELECT * FROM parquet_scan({files}, union_by_name=TRUE)")
        self.column_type = self.engine.execute("SELECT typeof(k) FROM t LIMIT 1").fetchone()[0]


MIXED = {
    "whole numbers and FLOAT": (
        [(pl.Int64, [TWO_24 + 1, TWO_24 + 3, 2 * TWO_24 + 3]), (pl.Float32, [1.5])],
        ["k = 16777220e0", "k < 16777219", "k > 16777217", "k = 16777217", "k BETWEEN 16777217 AND 16777218"]),
    "FLOAT and DOUBLE": (
        [(pl.Float32, [0.1, 0.2, 0.7]), (pl.Float64, [5.0])],
        ["k = 2e-1", "k BETWEEN 7e-1 AND 7e-1", "k = 0.2", "k < 0.7"]),
    "whole numbers and DOUBLE": (
        [(pl.Int64, [TWO_53 + 1, TWO_53 + 3, 5]), (pl.Float64, [1.5])],
        [f"k > {TWO_53 + 1}", f"k = {TWO_53 + 1}", f"k < {TWO_53 + 3}"]),
    "DATE and TIMESTAMP": (
        [(pl.Date, [date(2024, 1, 1), date(2024, 1, 5)]), (pl.Datetime("us"), [datetime(2024, 1, 2, 0, 0, 0, 1)])],
        ["k >= TIMESTAMP '2024-01-05 10:00:00'", "k > DATE '2024-01-04'", "k = TIMESTAMP '2024-01-05 00:00:00'"]),
    "whole numbers and DECIMAL": (
        [(pl.Int64, [1, 2, 150]), (pl.Decimal(10, 2), [decimal.Decimal("1.50")])],
        ["k = 1.5", "k > 1.5", "k < 2"]),
    "TIMESTAMP and text": (
        [(pl.Datetime("us"), [datetime(2024, 1, 1), datetime(2024, 1, 5)]), (pl.Utf8, ["zzz"])],
        ["k > '2024-01-05'", "k = '2024-01-01 00:00:00'"]),
}


@pytest.mark.parametrize("table", sorted(MIXED))
def test_a_column_that_is_not_of_one_type_in_every_file_rules_no_file_out(tmp_path, in_utc, table):
    """The engine compares it in the type the files have together, which
    none of them may have: a BIGINT file's 16777219 is 16777220 once the
    table is read as FLOAT.  A file's own bounds do not say that."""
    groups, predicates = MIXED[table]
    mixed = _Mixed(tmp_path, groups)

    assert mixed.lost_by(predicates) == []
    for predicate in predicates:
        assert mixed.files_kept(predicate) == set(range(len(mixed.paths))), predicate


def test_the_other_columns_of_such_a_table_still_rule_files_out(tmp_path):
    groups, _predicates = MIXED["whole numbers and FLOAT"]
    mixed = _Mixed(tmp_path, groups)

    # File 3 is the FLOAT one: it is read with whatever else is, so that ``k``
    # has the type it has over all the files.
    assert mixed.files_kept("other = 2") == {2, 3}
    assert mixed.files_kept("other = 2 AND k > 0") == {2, 3}, "the condition on k is passed over, no more"
    assert mixed.files_kept("other = 3") == {0, 3}, "and a whole-number file with the FLOAT one"
    assert mixed.files_kept("k > 0") == {0, 1, 2, 3}


def test_a_name_that_is_two_columns_of_one_file_rules_no_file_out(tmp_path):
    """A struct's field ``s.a`` and a column named ``"s.a"`` have one name in
    the statistics; with both in a file, the bounds of the name are those of
    whichever was recorded last."""
    frames = [pl.DataFrame({"s.a": [5], "s": [{"a": 7}], "src": [0]}),
              pl.DataFrame({"s.a": [6], "s": [{"a": 5}], "src": [1]})]
    paths = []
    for number, frame in enumerate(frames):
        paths.append(str(tmp_path / f"f{number}.parquet"))
        frame.write_parquet(paths[-1], statistics=True)
    rows = [r for p in paths for r in _stats_rows_for_metadata(p, pq.read_metadata(p))]
    stats = pl.DataFrame(rows, schema=STATS_SCHEMA)
    occurrences = SQLParser(SUPER, 'SELECT * FROM t WHERE "s.a" = 5', "duckdb") \
        .get_predicate_constraints()[(SUPER, "t")]

    assert prune_files_by_predicates(paths, stats, occurrences) == paths


def test_a_greatest_timestamp_recorded_by_an_earlier_release_still_bounds(tmp_path, in_utc):
    """Rows written before the bounds were rounded outwards stay in the
    artifact for as long as their files do, with the greatest value of a
    nanosecond column cut to the microsecond below it.  Read as a microsecond
    more than recorded, it bounds."""
    base = 1_704_067_200_000_000_000
    table = _Table(tmp_path, pl.Datetime("ns"), [base + 5_000_000_999, base + 5_000_000_000, base + 9_000_000_000])
    as_it_was = table.stats.with_columns(
        pl.col("max_timestamp").dt.truncate("1s").alias("max_timestamp"))
    assert as_it_was["max_timestamp"][0] == datetime(2024, 1, 1, 0, 0, 5), "under the value, as recorded then"
    table.stats = as_it_was

    predicate = "k > TIMESTAMP '2024-01-01 00:00:05'"

    assert table.files_the_engine_returns_rows_of(predicate) == {0, 2}
    assert table.files_kept(predicate) >= {0, 2}
    assert table.lost_by(_moment_predicates()) == []


def test_a_date_s_greatest_value_is_read_as_recorded(tmp_path, in_utc):
    table = _Table(tmp_path, pl.Date, [date(2024, 1, 1), date(2024, 1, 5), date(2024, 1, 9)])

    assert table.files_kept("k > DATE '2024-01-05'") == {2}, "whole days: nothing to round"


@pytest.mark.parametrize("query", [
    "SELECT a.q, t.ts FROM a ASOF JOIN t ON a.q >= t.ts WHERE t.k = 1",
    "SELECT * FROM a ASOF LEFT JOIN t ON a.q >= t.ts WHERE t.k = 1",
    "SELECT a.q, t.ts FROM a POSITIONAL JOIN t WHERE t.k = 2",
    "SELECT count(*) FROM t TABLESAMPLE reservoir(5 ROWS) REPEATABLE (7) WHERE k < 5",
    "SELECT count(*) FROM t USING SAMPLE 10 PERCENT (bernoulli) WHERE k < 5",
    "SELECT * FROM t AS u(j, k) WHERE k = 9",
])
def test_a_condition_that_is_not_one_on_the_table_s_rows_one_by_one_gives_no_bound(query):
    """The looked-up side of an ASOF join gives its latest row before the
    WHERE is applied, a positional join pairs rows by their place, a sample is
    drawn from all rows, and an alias can rename the columns: without the
    files the condition "rules out", the query returns other rows."""
    constraints = SQLParser(SUPER, query, "duckdb").get_predicate_constraints()

    assert constraints[(SUPER, "t")] == [{}]


def test_an_asof_join_reads_every_file_of_the_table_it_looks_up(tmp_path):
    """As found: pruned, it returned rows the full read does not return."""
    frames = [pl.DataFrame({"ts": [10 * (n + 1)], "k": [1 + n % 2], "src": [n]}) for n in range(4)]
    paths = []
    for number, frame in enumerate(frames):
        paths.append(str(tmp_path / f"f{number}.parquet"))
        frame.write_parquet(paths[-1], statistics=True)
    stats = pl.DataFrame([r for p in paths for r in _stats_rows_for_metadata(p, pq.read_metadata(p))],
                         schema=STATS_SCHEMA)
    query = "SELECT a.q, t.ts, t.k FROM a ASOF JOIN t ON a.q >= t.ts WHERE t.k = 1"
    occurrences = SQLParser(SUPER, query, "duckdb").get_predicate_constraints()[(SUPER, "t")]

    assert prune_files_by_predicates(paths, stats, occurrences) == paths

    def rows(files):
        con = duckdb.connect()
        con.execute("CREATE TABLE a AS SELECT * FROM (VALUES (25), (45)) AS x(q)")
        listed = "[" + ", ".join(f"'{p}'" for p in files) + "]"
        con.execute(f"CREATE VIEW t AS SELECT * FROM parquet_scan({listed})")
        return sorted(con.execute(query).fetchall())

    assert rows(paths) == [], "the latest row at or before 25 and 45 has k = 2"
    assert rows([paths[0], paths[2]]) != [], "which is what reading only the files of k = 1 would not know"


def test_an_ordinary_join_still_gives_its_bounds():
    constraints = SQLParser(
        SUPER, "SELECT * FROM a JOIN t ON a.x = t.x LEFT JOIN u ON u.y = t.y WHERE t.k = 1 AND u.z > 2",
        "duckdb").get_predicate_constraints()

    assert set(constraints[(SUPER, "t")][0]) == {"k"} and set(constraints[(SUPER, "u")][0]) == {"z"}


TEXTS_IN_FILES = ["a", "B", "b", "apple", "zebra", "Apple", "ZZZ", "~", "0"]


def test_a_list_of_texts_is_bounded_as_the_engine_orders_text(tmp_path):
    """Without regard to case.  By code point the least of ('B', 'a') is 'B'
    and the greatest 'a', which fold to a range nothing is in."""
    table = _Mixed(tmp_path, [(pl.Utf8, TEXTS_IN_FILES)], nocase=True)
    predicates = [f"k IN ('{a}', '{b}')" for a, b in itertools.permutations(
        ["B", "a", "Z", "apple", "b", "APPLE", "zebra", "A", "~", "0", "aZ"], 2)]
    predicates += ["k IN ('B', 'a', 'Zebra')", "k IN ('é', 'a')", "k IN ('a')", "k NOT IN ('a', 'B')"]

    assert table.lost_by(predicates) == []
    assert table.files_kept("k IN ('B', 'a')") == {0, 1, 2, 3, 5}, "what is between a and b, and no more"


def test_a_wall_clock_time_that_does_not_exist_in_the_session_s_zone(tmp_path):
    """The night the clocks go forward, 02:15 is no time in New York, and the
    engine reads a naive 02:15 as 03:15 when it compares it with an instant."""
    processing.reset_session_timezone()
    processing.set_session_timezone("America/New_York")
    try:
        moments = [datetime(2024, 3, 10, 1, 30), datetime(2024, 3, 10, 2, 15),
                   datetime(2024, 3, 10, 2, 45), datetime(2024, 3, 10, 3, 30)]
        table = _Mixed(tmp_path, [(pl.Datetime("us"), moments)], zone="America/New_York")
        predicates = [f"k {op} TIMESTAMPTZ '2024-03-10 {clock}'"
                      for op in OPERATORS for clock in ("03:10:00", "02:30:00", "01:45:00", "03:30:00", "04:00:00")]
        predicates += [f"k {op} TIMESTAMP '2024-03-10 {clock}'"
                       for op in OPERATORS for clock in ("03:10:00", "02:30:00", "03:30:00")]

        assert table.lost_by(predicates) == []
    finally:
        processing.reset_session_timezone()


def test_the_last_day_there_is_does_not_stop_the_other_conditions(tmp_path, in_utc):
    """``valid_to = DATE '9999-12-31'`` is how an open end is written.  The
    day after it does not exist, and looking for it raised: the query then
    read every file, whatever its other conditions ruled out."""
    paths = []
    for number in range(3):
        paths.append(str(tmp_path / f"f{number}.parquet"))
        pl.DataFrame({"id": [number], "valid_to": [date(9999, 12, 31)]}).write_parquet(paths[-1], statistics=True)
    stats = pl.DataFrame([r for p in paths for r in _stats_rows_for_metadata(p, pq.read_metadata(p))],
                         schema=STATS_SCHEMA)

    for query in ("SELECT * FROM t WHERE valid_to = DATE '9999-12-31' AND id = 1",
                  "SELECT * FROM t WHERE valid_to <= TIMESTAMP '9999-12-31 23:59:59.999999' AND id = 1",
                  "SELECT * FROM t WHERE valid_to >= DATE '9999-12-31' AND id = 1",
                  "SELECT * FROM t WHERE valid_to > DATE '0001-01-01' AND id = 1"):
        occurrences = SQLParser(SUPER, query, "duckdb").get_predicate_constraints()[(SUPER, "t")]
        assert prune_files_by_predicates(paths, stats, occurrences) == [paths[1]], query

"""
A column that is not of one type in every file is compared as it is read.

A table's files need not agree on a column's type: one write brings whole
numbers and the next fractions.  The files are read together by name and the
column gets one type all of them can be read as (BIGINT and DOUBLE are DOUBLE,
DATE and TIMESTAMP are TIMESTAMP, DECIMAL(10,2) and DECIMAL(10,4) are
DECIMAL(12,4)).  DuckDB hands a comparison of a column with a constant down
to the files, and into a file whose own type is another it hands the constant
turned into that type:

    files: n BIGINT [-16, 0, 7]   and   n DOUBLE [-15.5, 0.25]

    WHERE n = -15.5    asked of the BIGINT file as  n = -16   ->  -16 came back
    WHERE n < 0.5      asked of the BIGINT file as  n < 0     ->  0 was lost

A role's or a share's row filter is such a comparison, and showed rows it was
to hide.  Plain DuckDB over the files does the same; the same rows held as
one table are compared as read.

The reader is told which columns these are by the statistics
(``processing.columns_of_several_types``) and shows each through an
expression of its own value (``engine_common.files_read``): a comparison with
an expression is evaluated on the value the column is read as.

Held here against real files read by DuckDB:

  * the statistics name these columns and no other, as the scan spells them;
  * the SELECT a reflection is made with, for none, some and all columns;
  * read through that SELECT, every comparison returns the rows that the same
    rows return as one table: for each pair of types, in both orders of the
    files;
  * the names, the order and the types of the columns stay those of the scan;
  * and the check can fail: without the expression the rows are wrong.

``tests/characterization`` holds the reader against the same tables.
"""
from __future__ import annotations

import datetime as dt
import decimal
import os

import duckdb
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

os.environ.setdefault("SUPERTABLE_ORGANIZATION", "test_org")
os.environ.setdefault("SUPERTABLE_SUPERUSER_TOKEN", "test_token")

from supertable import processing  # noqa: E402
from supertable.data_classes import SuperSnapshot  # noqa: E402
from supertable.engine import engine_common  # noqa: E402
from supertable.engine.engine_common import (  # noqa: E402
    EVERY_COLUMN,
    files_read,
    reflection_view_select,
    tombstone_select,
)
from supertable.processing import columns_of_several_types  # noqa: E402

D = decimal.Decimal
T = dt.datetime


# ---------------------------------------------------------------------------
# Files, their statistics, and the two readings of them
# ---------------------------------------------------------------------------

def write(path, **columns) -> str:
    pq.write_table(pa.table(columns), str(path))
    return str(path)


def statistics(*files, before_the_exact_type=()) -> pl.DataFrame:
    """The statistics of *files* as a write records them; for the files in
    *before_the_exact_type*, as a library from before ``exact_type`` did."""
    frame = processing.extract_stats_rows(
        list(files), footer_md_cache={f: pq.read_metadata(f) for f in files})
    old = [f for f in before_the_exact_type]
    if old:
        frame = frame.with_columns(
            pl.when(pl.col("file_path").is_in(old)).then(pl.lit(None, dtype=pl.Utf8))
            .otherwise(pl.col("exact_type")).alias("exact_type"))
    return frame


def connection():
    con = duckdb.connect()
    con.execute("PRAGMA default_collation='nocase'")      # as the library's own
    return con


def as_one_table(con, files, name="held"):
    """The rows of *files* in a table: every column in the one type it is
    read as, and nothing compared inside a file."""
    con.execute(f"CREATE OR REPLACE TABLE {name} AS {reflection_view_select('x', list(files))}")
    return name


def as_the_reader_reads(con, files, several, name="shown", columns=None):
    con.execute(
        f"CREATE OR REPLACE VIEW {name} AS "
        f"{reflection_view_select('x', list(files), columns, several=several)}")
    return name


def rows(con, sql):
    return sorted(con.execute(sql).fetchall(), key=repr)


def described(con, relation):
    return [(r[0], r[1]) for r in con.execute(f"DESCRIBE {relation}").fetchall()]


# ---------------------------------------------------------------------------
# Pairs of types, and constants to compare the column with
# ---------------------------------------------------------------------------

def _a(values, arrow_type):
    return pa.array(values, arrow_type)


#: name -> (the column in the first file, in the second, constants, whether
#: DuckDB compares it wrongly inside the files)
PAIRS = {
    "a whole number and a fraction": (
        _a([-16, 0, 7, None], pa.int64()), _a([-15.5, 0.25, None], pa.float64()),
        ["-15.5", "0.5", "0.25", "6.5", "7", "0", "0.4", "-16"], True),
    "a whole number and a float": (
        _a([-16, 0, 7], pa.int64()), _a([-15.5, 0.25], pa.float32()),
        ["-15.5", "0.5", "7"], True),
    "a float and a double": (
        _a([0.1, 1.5], pa.float32()), _a([0.1, 2.5], pa.float64()),
        ["0.1", "0.10000000149011612", "1.5", "0.2"], True),
    "a date and a timestamp": (
        _a([dt.date(2024, 1, 1), dt.date(2024, 1, 2)], pa.date32()),
        _a([T(2024, 1, 1, 12), T(2024, 1, 3)], pa.timestamp("us")),
        ["TIMESTAMP '2024-01-01 12:00:00'", "TIMESTAMP '2024-01-01 00:00:00'",
         "TIMESTAMP '2024-01-02 00:00:01'", "DATE '2024-01-02'"], True),
    "two scales of a decimal": (
        _a([D("1.23"), D("2.00")], pa.decimal128(10, 2)), _a([D("1.2345"), D("1.2300")], pa.decimal128(10, 4)),
        ["1.234", "1.23", "1.2345", "1.235", "2"], True),
    "a decimal and a whole number": (
        _a([D("1.50"), D("2.00")], pa.decimal128(10, 2)), _a([2, 1], pa.int64()),
        ["1.5", "2", "1.4", "1"], True),
    "a decimal and a fraction": (
        _a([D("1.23"), D("2.00")], pa.decimal128(10, 2)), _a([1.234, 0.1], pa.float64()),
        ["1.234", "1.23", "1.2349", "2", "0.1"], True),
    # compared as read by DuckDB already; shown through the expression all the
    # same (the statistics do not judge which difference is which)
    "whole numbers of two widths": (
        _a([1, 100, -128], pa.int8()), _a([300, 1, 127], pa.int16()),
        ["300", "1", "127", "128", "100.5"], False),
    "timestamps in two units": (
        _a([T(2024, 1, 1), T(2024, 1, 1, 0, 0, 0, 1000)], pa.timestamp("ms")),
        _a([T(2024, 1, 1, 0, 0, 0, 500), T(2024, 1, 1, 0, 0, 0, 1000)], pa.timestamp("us")),
        ["TIMESTAMP '2024-01-01 00:00:00.0005'", "TIMESTAMP '2024-01-01 00:00:00.001'"], False),
    "a whole number and a text": (
        _a([7, 10], pa.int64()), _a(["7", "07", "9"], pa.string()),
        ["'7'", "'07'", "'10'"], False),
}

COMPARISONS = [
    "n = {c}", "n <> {c}", "n < {c}", "n <= {c}", "n > {c}", "n >= {c}",
    "n IS DISTINCT FROM {c}", "n IS NOT DISTINCT FROM {c}",
    "n IN ({c})", "n NOT IN ({c})", "n BETWEEN {c} AND {c}", "NOT (n = {c})",
    "n = {c} OR id = 101", "id < 102 AND n >= {c}",
]


def pair(tmp_path, name, second_first=False):
    first, second, constants, wrong = PAIRS[name]
    a = write(tmp_path / "a.parquet", id=pa.array(range(1, len(first) + 1), pa.int64()), n=first)
    b = write(tmp_path / "b.parquet", id=pa.array(range(101, len(second) + 101), pa.int64()), n=second)
    return ([b, a] if second_first else [a, b]), constants, wrong


def wrong_answers(con, held, shown, constants):
    """The comparisons that return other rows from *shown* than from *held*."""
    out = []
    for constant in constants:
        for comparison in COMPARISONS:
            where = comparison.format(c=constant)
            try:
                meant = rows(con, f"SELECT id FROM {held} WHERE {where}")
            except duckdb.Error:
                continue                  # not a comparison of these two types
            got = rows(con, f"SELECT id FROM {shown} WHERE {where}")
            if got != meant:
                out.append((where, meant, got))
    return out


# ---------------------------------------------------------------------------
# 1. What the statistics name
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("name", list(PAIRS))
@pytest.mark.parametrize("second_first", [False, True])
def test_a_column_of_two_types_is_named(tmp_path, name, second_first):
    files, _constants, _wrong = pair(tmp_path, name, second_first)
    assert columns_of_several_types(files, statistics(*files)) == ("n",)


def test_files_that_agree_name_none(tmp_path):
    a = write(tmp_path / "a.parquet", id=_a([1], pa.int64()), n=_a([1.5], pa.float64()), s=_a(["x"], pa.string()))
    b = write(tmp_path / "b.parquet", id=_a([2], pa.int64()), n=_a([2.5], pa.float64()), s=_a(["y"], pa.string()))
    assert columns_of_several_types([a, b], statistics(a, b)) == ()


def test_a_column_that_only_some_files_hold_is_not_one(tmp_path):
    a = write(tmp_path / "a.parquet", id=_a([1], pa.int64()))
    b = write(tmp_path / "b.parquet", id=_a([2], pa.int64()), added=_a([2.5], pa.float64()))
    c = write(tmp_path / "c.parquet", added=_a([3.5], pa.float64()), id=_a([3], pa.int64()))
    assert columns_of_several_types([a, b, c], statistics(a, b, c)) == ()


def test_one_file_has_one_type_for_a_column(tmp_path):
    a = write(tmp_path / "a.parquet", id=_a([1], pa.int64()), n=_a([1], pa.int64()))
    assert columns_of_several_types([a], statistics(a)) == ()
    assert columns_of_several_types([a], None) == ()
    assert columns_of_several_types([], None) == ()


def test_only_the_files_of_the_read_are_asked(tmp_path):
    """The statistics describe the table; a read is handed some of its files."""
    a = write(tmp_path / "a.parquet", n=_a([1], pa.int64()))
    b = write(tmp_path / "b.parquet", n=_a([2], pa.int64()))
    c = write(tmp_path / "c.parquet", n=_a([2.5], pa.float64()))
    stats = statistics(a, b, c)
    assert columns_of_several_types([a, b], stats) == ()
    assert columns_of_several_types([a, c], stats) == ("n",)
    assert columns_of_several_types([a, b, c], stats) == ("n",)


def test_each_column_is_named_once_and_the_others_are_not(tmp_path):
    a = write(tmp_path / "a.parquet", id=_a([1], pa.int64()), n=_a([1], pa.int64()),
              same=_a(["x"], pa.string()), d=_a([dt.date(2024, 1, 1)], pa.date32()))
    b = write(tmp_path / "b.parquet", id=_a([2], pa.int64()), n=_a([1.5], pa.float64()),
              same=_a(["y"], pa.string()), d=_a([T(2024, 1, 1, 12)], pa.timestamp("us")))
    c = write(tmp_path / "c.parquet", id=_a([3], pa.int64()), n=_a([2.5], pa.float32()),
              same=_a(["z"], pa.string()), d=_a([T(2024, 1, 2)], pa.timestamp("us")))
    assert columns_of_several_types([a, b, c], statistics(a, b, c)) == ("n", "d")


def test_a_column_inside_a_nested_one_is_named_by_the_column_it_is_in(tmp_path):
    a = write(tmp_path / "a.parquet", id=_a([1], pa.int64()),
              s=_a([{"a": 1, "b": "x"}], pa.struct([("a", pa.int64()), ("b", pa.string())])),
              tags=_a([[1, 2]], pa.list_(pa.int64())))
    b = write(tmp_path / "b.parquet", id=_a([2], pa.int64()),
              s=_a([{"a": 1.5, "b": "y"}], pa.struct([("a", pa.float64()), ("b", pa.string())])),
              tags=_a([[1.5]], pa.list_(pa.float64())))
    assert columns_of_several_types([a, b], statistics(a, b)) == ("s", "tags")


def test_a_name_is_spelled_as_the_first_file_spells_it(tmp_path):
    """DuckDB names a column as the first file that holds it does, and a
    ``REPLACE`` under another spelling would rename it."""
    a = write(tmp_path / "a.parquet", id=_a([1], pa.int64()), Val=_a([1], pa.int64()))
    b = write(tmp_path / "b.parquet", id=_a([2], pa.int64()), val=_a([1.5], pa.float64()))
    stats = statistics(a, b)
    con = connection()
    for files, spelled in (([a, b], "Val"), ([b, a], "val")):
        several = columns_of_several_types(files, stats)
        assert several == (spelled,)
        shown = as_the_reader_reads(con, files, several)
        assert described(con, shown) == described(con, as_one_table(con, files)) == [
            ("id", "BIGINT"), (spelled, "DOUBLE")]


def test_what_the_statistics_cannot_say_is_not_known(tmp_path):
    a = write(tmp_path / "a.parquet", n=_a([1], pa.int64()))
    b = write(tmp_path / "b.parquet", n=_a([1.5], pa.float64()))
    assert columns_of_several_types([a, b], None) is None                    # no statistics
    assert columns_of_several_types([a, b], statistics(a, b).clear()) is None
    assert columns_of_several_types([a, b], statistics(a)) is None           # a file not described


# -- files described before the exact type was recorded -----------------------

def test_a_file_described_before_the_exact_type_agrees_where_its_type_names_do(tmp_path):
    a = write(tmp_path / "a.parquet", id=_a([1], pa.int64()), s=_a(["x"], pa.string()),
              t=_a([T(2024, 1, 1)], pa.timestamp("us")), small=_a([1], pa.int8()))
    b = write(tmp_path / "b.parquet", id=_a([2], pa.int64()), s=_a(["y"], pa.string()),
              t=_a([T(2024, 1, 2)], pa.timestamp("us")), small=_a([2], pa.int8()))
    assert columns_of_several_types([a, b], statistics(a, b, before_the_exact_type=[a])) == ()
    assert columns_of_several_types([a, b], statistics(a, b, before_the_exact_type=[a, b])) == ()


def test_and_does_not_where_they_differ(tmp_path):
    files, _constants, _wrong = pair(tmp_path, "a whole number and a fraction")
    for old in ([files[0]], [files[1]], files):
        assert columns_of_several_types(files, statistics(*files, before_the_exact_type=old)) == ("n",)


def test_a_decimal_of_no_recorded_scale_is_one_of_them(tmp_path):
    """Its two type names are those of every other decimal, whatever its scale."""
    files, _constants, _wrong = pair(tmp_path, "two scales of a decimal")
    for old in ([files[0]], [files[1]], files):
        assert columns_of_several_types(files, statistics(*files, before_the_exact_type=old)) == ("n",)
    # and with one scale in every file too: nothing says that it is one
    a = write(tmp_path / "c.parquet", id=_a([1], pa.int64()), n=_a([D("1.23")], pa.decimal128(10, 2)))
    b = write(tmp_path / "d.parquet", id=_a([2], pa.int64()), n=_a([D("4.56")], pa.decimal128(10, 2)))
    assert columns_of_several_types([a, b], statistics(a, b)) == ()
    assert columns_of_several_types([a, b], statistics(a, b, before_the_exact_type=[a])) == ("n",)
    assert columns_of_several_types([a, b], statistics(a, b, before_the_exact_type=[a, b])) == ("n",)


def test_a_dotted_name_of_two_types_described_before_the_exact_type_is_not_known(tmp_path):
    """``s.a`` is the field of a struct or a column of that name, and the
    reader would have to be given the name of a column it has."""
    a = write(tmp_path / "a.parquet", s=_a([{"a": 1}], pa.struct([("a", pa.int64())])))
    b = write(tmp_path / "b.parquet", s=_a([{"a": 1.5}], pa.struct([("a", pa.float64())])))
    assert columns_of_several_types([a, b], statistics(a, b)) == ("s",)
    assert columns_of_several_types([a, b], statistics(a, b, before_the_exact_type=[a, b])) is None
    # one that agrees is no question
    c = write(tmp_path / "c.parquet", s=_a([{"a": 2}], pa.struct([("a", pa.int64())])))
    assert columns_of_several_types([a, c], statistics(a, c, before_the_exact_type=[a, c])) == ()


def test_a_footer_without_bounds_for_a_column_does_not_make_it_one(tmp_path):
    """Such a file records no logical type for the column; its exact type
    says what it is."""
    a = str(tmp_path / "a.parquet")
    b = str(tmp_path / "b.parquet")
    pq.write_table(pa.table({"id": _a([1], pa.int64()), "s": _a(["x"], pa.string())}), a)
    pq.write_table(pa.table({"id": _a([2], pa.int64()), "s": _a(["y"], pa.string())}), b, write_statistics=False)
    stats = statistics(a, b)
    logical = dict(stats.filter(pl.col("column_name") == "s").select("file_path", "logical_type").rows())
    assert logical[a] != logical[b], "the two files are to differ in what they record"
    assert columns_of_several_types([a, b], stats) == ()


# ---------------------------------------------------------------------------
# 2. The SELECT a reflection is made with
# ---------------------------------------------------------------------------

SCAN = "parquet_scan(['/d/a.parquet', '/d/b.parquet'], union_by_name=TRUE, HIVE_PARTITIONING=FALSE)"
FILES = ["/d/a.parquet", "/d/b.parquet"]
SYSTEM_COLUMNS = f"COLUMNS(c -> {engine_common._is_one_of(['__rowid__', '__timestamp__'])})"


def test_without_such_a_column_the_select_is_what_it_was():
    assert files_read(FILES) == files_read(FILES, ()) == files_read(FILES, None) == SCAN
    assert reflection_view_select("v", FILES) == f"SELECT * FROM {SCAN}"
    assert reflection_view_select("v", FILES, several=()) == f"SELECT * FROM {SCAN}"
    assert reflection_view_select("v", FILES, ["k", "__rowid__"]) == (
        f'SELECT "k", {SYSTEM_COLUMNS} FROM {SCAN}')


def test_such_a_column_is_shown_through_an_expression_of_its_own_value():
    replaced = 'CASE WHEN "n" IS NULL THEN NULL ELSE "n" END AS "n"'
    assert files_read(FILES, ("n",)) == f"(SELECT * REPLACE ({replaced}) FROM {SCAN})"
    assert reflection_view_select("v", FILES, several=["n"]) == (
        f"SELECT * FROM (SELECT * REPLACE ({replaced}) FROM {SCAN})")
    # whatever the query reads of the table, the files are read the same way
    assert reflection_view_select("v", FILES, ["k", "__rowid__"], several=["n"]) == (
        f'SELECT "k", {SYSTEM_COLUMNS} '
        f"FROM (SELECT * REPLACE ({replaced}) FROM {SCAN})")


def test_a_column_is_given_once_and_its_name_is_quoted():
    text = files_read(FILES, ("Val", "val", 'a "b" c', "order"))
    assert text.count(" AS ") == 3
    assert 'CASE WHEN "Val" IS NULL THEN NULL ELSE "Val" END AS "Val"' in text
    assert '"val"' not in text
    assert 'CASE WHEN "a ""b"" c" IS NULL THEN NULL ELSE "a ""b"" c" END AS "a ""b"" c"' in text
    assert 'END AS "order"' in text


def test_where_the_columns_are_not_known_every_column_is_shown_that_way():
    assert files_read(FILES, (EVERY_COLUMN,)) == (
        f"(SELECT CASE WHEN COLUMNS(*) IS NULL THEN NULL ELSE COLUMNS(*) END FROM {SCAN})")
    assert files_read(FILES, ("n", EVERY_COLUMN)) == files_read(FILES, (EVERY_COLUMN,))


def test_a_snapshot_that_says_nothing_is_read_as_it_was():
    assert SuperSnapshot(super_name="s", simple_name="t", simple_version=1).columns_of_several_types == ()


# ---------------------------------------------------------------------------
# 3. Read through it, a comparison returns the rows it holds for
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("name", list(PAIRS))
@pytest.mark.parametrize("second_first", [False, True])
def test_every_comparison_returns_the_rows_of_the_same_rows_as_one_table(tmp_path, name, second_first):
    files, constants, _wrong = pair(tmp_path, name, second_first)
    con = connection()
    held = as_one_table(con, files)
    several = columns_of_several_types(files, statistics(*files))
    shown = as_the_reader_reads(con, files, several)
    assert described(con, shown) == described(con, held)
    assert rows(con, f"SELECT * FROM {shown}") == rows(con, f"SELECT * FROM {held}")
    assert wrong_answers(con, held, shown, constants) == []
    # and where the columns are not known
    shown = as_the_reader_reads(con, files, (EVERY_COLUMN,))
    assert described(con, shown) == described(con, held)
    assert wrong_answers(con, held, shown, constants) == []


@pytest.mark.parametrize("name", [n for n, pair_ in PAIRS.items() if pair_[3]])
def test_the_check_can_fail(tmp_path, name):
    """Read as it was (the column itself, compared inside the files), these
    pairs return other rows than the same rows as one table.  A DuckDB that
    compares them as read is no failure of the library: the test is skipped
    then, and says so."""
    files, constants, _wrong = pair(tmp_path, name)
    con = connection()
    held = as_one_table(con, files)
    as_it_was = as_the_reader_reads(con, files, None)
    if not wrong_answers(con, held, as_it_was, constants):
        pytest.skip(f"DuckDB {duckdb.__version__} compares {name} as it reads them")


def test_the_reported_rows(tmp_path):
    a = write(tmp_path / "a.parquet", id=_a([1, 2, 3], pa.int64()), n=_a([-16, 0, 7], pa.int64()))
    b = write(tmp_path / "b.parquet", id=_a([4, 5], pa.int64()), n=_a([-15.5, 0.25], pa.float64()))
    con = connection()
    shown = as_the_reader_reads(con, [a, b], columns_of_several_types([a, b], statistics(a, b)))

    def ids(where):
        return [r[0] for r in rows(con, f"SELECT id FROM {shown} WHERE {where}")]

    assert ids("n = -15.5") == [4]
    assert ids("n < 0.5") == [1, 2, 4, 5]
    assert ids("n <> 0.25") == [1, 2, 3, 4]
    assert ids("n BETWEEN -15.9 AND -15.1") == [4]
    assert ids("n = 0.4") == []
    assert ids("n >= '-15.5'") == [2, 3, 4, 5]          # as a role's filter writes it


def test_a_whole_number_past_2_53_is_compared_as_the_double_it_is_read_as(tmp_path):
    """Read beside a file of fractions, 2^53 + 1 is the DOUBLE 2^53: that is
    the value a read returns, and the value a comparison is made on.  Inside
    the file it was compared as the whole number it is stored as, so the row
    a read shows with ``x = 9007199254740992.0`` was not returned for
    ``WHERE x = 9007199254740992``, and was for ``x > 9007199254740992``."""
    a = write(tmp_path / "a.parquet", id=_a([1, 2], pa.int64()), x=_a([7, 2 ** 53 + 1], pa.int64()))
    b = write(tmp_path / "b.parquet", id=_a([3, 4], pa.int64()), x=_a([1.5, 2 ** 53 + 2.0], pa.float64()))
    files = [a, b]
    con = connection()
    held = as_one_table(con, files)
    shown = as_the_reader_reads(con, files, columns_of_several_types(files, statistics(a, b)))
    assert rows(con, f"SELECT id, x FROM {shown}") == rows(con, f"SELECT id, x FROM {held}")
    assert (2, 9007199254740992.0) in con.execute(f"SELECT id, x FROM {shown}").fetchall()
    for where, ids_ in (("x = 9007199254740992", [(2,)]), ("x = 9007199254740993", [(2,)]),
                        ("x > 9007199254740992", [(4,)]), ("x = 9007199254740994", [(4,)])):
        assert rows(con, f"SELECT id FROM {held} WHERE {where}") == ids_
        assert rows(con, f"SELECT id FROM {shown} WHERE {where}") == ids_


def test_the_columns_stay_those_of_the_scan(tmp_path):
    """Names, order and types, for a star and for listed columns; the value
    of every row, NULL, NaN and a negative zero among them."""
    nested = pa.struct([("a", pa.int64())]), pa.struct([("a", pa.float64())])
    a = write(tmp_path / "a.parquet",
              __rowid__=_a([1, 2, 3], pa.int64()), id=_a([1, 2, 3], pa.int64()),
              n=_a([-16, None, 7], pa.int64()), s=_a([{"a": -16}, None, {"a": 7}], nested[0]),
              **{"Odd Name": _a([1, 2, 3], pa.int64())}, txt=_a(["a", "b", None], pa.string()))
    b = write(tmp_path / "b.parquet",
              __rowid__=_a([4, 5, 6, 7], pa.int64()), id=_a([4, 5, 6, 7], pa.int64()),
              n=_a([-0.0, float("nan"), None, float("-inf")], pa.float64()),
              s=_a([{"a": -15.5}, {"a": None}, None, {"a": 0.25}], nested[1]),
              **{"Odd Name": _a([0.5, 1.5, 2.5, 3.5], pa.float64())}, txt=_a(["c", None, "e", "f"], pa.string()),
              later=_a([[1], [], None, [2, 3]], pa.list_(pa.int64())))
    files = [a, b]
    several = columns_of_several_types(files, statistics(a, b))
    assert several == ("n", "s", "Odd Name")
    con = connection()
    held = as_one_table(con, files)
    for how in (several, (EVERY_COLUMN,)):
        shown = as_the_reader_reads(con, files, how)
        assert described(con, shown) == described(con, held)
        probe = "SELECT *, signbit(n), isnan(n), n IS NULL, s.a FROM {} ORDER BY id"
        assert repr(con.execute(probe.format(shown)).fetchall()) == repr(con.execute(probe.format(held)).fetchall())
        assert rows(con, f"SELECT id FROM {shown} WHERE s.a = -15.5") == [(4,)]
        assert rows(con, f"SELECT id FROM {shown} WHERE s.a < 0.5 AND s.a > -20") == [(1,), (4,), (7,)]
        assert rows(con, f'SELECT id FROM {shown} WHERE "Odd Name" > 2.4') == [(3,), (6,), (7,)]
        assert rows(con, f"SELECT id FROM {shown} WHERE txt = 'A' OR txt = 'f'") == [(1,), (7,)]
        # a narrowed reflection, as a query that names its columns is given
        narrowed = as_the_reader_reads(con, files, how, name="narrowed", columns=["id", "n", "__rowid__"])
        assert described(con, narrowed) == [("id", "BIGINT"), ("n", "DOUBLE"), ("__rowid__", "BIGINT")]
        assert rows(con, f"SELECT id FROM {narrowed} WHERE n < 0.5") == [(1,), (4,), (7,)]


def test_under_the_deletion_vector_and_in_a_join(tmp_path):
    a = write(tmp_path / "a.parquet", __rowid__=_a([1, 2, 3], pa.int64()), id=_a([1, 2, 3], pa.int64()),
              n=_a([-16, 0, 7], pa.int64()))
    b = write(tmp_path / "b.parquet", __rowid__=_a([4, 5], pa.int64()), id=_a([4, 5], pa.int64()),
              n=_a([-15.5, 0.25], pa.float64()))
    files = [a, b]
    several = columns_of_several_types(files, statistics(a, b))
    con = connection()
    con.execute("CREATE TABLE dv AS SELECT 2::BIGINT AS __rowid__")
    select = reflection_view_select("t", files, several=several)
    con.execute(f"CREATE VIEW live AS {tombstone_select(f'({select}) AS t', 't', dv_table='dv')}")
    assert described(con, "live") == [("id", "BIGINT"), ("n", "DOUBLE")]
    assert rows(con, "SELECT id FROM live WHERE n = -15.5") == [(4,)]
    assert rows(con, "SELECT id FROM live WHERE n < 0.5") == [(1,), (4,), (5,)]       # 2 is deleted
    assert rows(con, "SELECT x.id FROM live x JOIN live y ON x.n = y.n WHERE y.n = -15.5") == [(4,)]
    assert rows(con, "SELECT x.id FROM live x JOIN (SELECT 0.5 AS c) y ON x.n < y.c AND x.n > -16") == [(4,), (5,)]
    assert con.execute("SELECT id FROM live WHERE n > -15.9 ORDER BY n LIMIT 2").fetchall() == [(4,), (5,)]


@pytest.mark.parametrize("several", [("n",), (EVERY_COLUMN,)], ids=["named", "every column"])
def test_files_without_row_ids_are_still_told_apart_by_the_refusal(tmp_path, several):
    """A deletion vector over files written before row ids is refused by
    DuckDB, and the engine reads that refusal to make the view without the
    vector (``source_has_no_rowid``).  It is the same refusal."""
    a = write(tmp_path / "a.parquet", id=_a([1, 2, 3], pa.int64()), n=_a([-16, 0, 7], pa.int64()))
    b = write(tmp_path / "b.parquet", id=_a([4, 5], pa.int64()), n=_a([-15.5, 0.25], pa.float64()))
    con = connection()
    con.execute("CREATE TABLE dv AS SELECT 2::BIGINT AS __rowid__")
    select = reflection_view_select("t", [a, b], several=several)
    with pytest.raises(duckdb.BinderException) as refused:
        con.execute(f"CREATE VIEW live AS {tombstone_select(f'({select}) AS t', 't', dv_table='dv')}")
    assert engine_common.source_has_no_rowid(refused.value, "t")
    con.execute(f"CREATE VIEW live AS {tombstone_select(f'({select}) AS t', 't')}")
    assert rows(con, "SELECT id FROM live WHERE n = -15.5") == [(4,)]


def test_a_comparison_with_another_column_is_still_handed_to_the_files(tmp_path):
    """Only the columns named lose that: the plan of a read by ``id`` has the
    comparison where it was, in the scan."""
    files, _constants, _wrong = pair(tmp_path, "a whole number and a fraction")
    con = connection()
    shown = as_the_reader_reads(con, files, ("n",))
    plan = "\n".join(r[1] for r in con.execute(f"EXPLAIN SELECT n FROM {shown} WHERE id = 2").fetchall())
    as_it_was = as_the_reader_reads(con, files, None, name="as_it_was")
    before = "\n".join(r[1] for r in con.execute(f"EXPLAIN SELECT n FROM {as_it_was} WHERE id = 2").fetchall())
    assert "id=2" in before.replace(" ", ""), "the plan does not show a comparison in the scan as expected"
    assert "id=2" in plan.replace(" ", "")

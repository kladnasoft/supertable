"""An INTERVAL in a result is returned as a length of time, or refused.

DuckDB's INTERVAL reaches Arrow as months, days and nanoseconds, a type
polars does not take: a result with such a column was an error, and one with
no rows a Rust panic that is no ``Exception`` and went past every handler of
the read path.  ``arrow_result`` turns an interval of days and time into
``Duration('us')`` and refuses one that holds months; and a panic of polars'
over any other type it does not know is an ordinary error.

The end-to-end side is
tests/characterization/test_an_interval_and_an_emptied_table_are_returned_end_to_end.py.
"""
from __future__ import annotations

import datetime as dt

import duckdb
import polars as pl
import pyarrow as pa
import pytest

from supertable.engine import arrow_result as ar


def arrow_of(sql: str) -> pa.Table:
    con = duckdb.connect()
    try:
        return con.execute(sql).to_arrow_table()
    finally:
        con.close()


def test_duckdbs_interval_is_what_is_converted():
    table = arrow_of("SELECT INTERVAL 1 HOUR AS i")
    assert table.schema.field("i").type == pa.month_day_nano_interval()
    schema, changed = ar.normalize_arrow_schema(table.schema)
    assert changed and schema.field("i").type == pa.duration("us")


@pytest.mark.parametrize("sql,expected", [
    ("SELECT INTERVAL 90 MINUTE AS i", [dt.timedelta(minutes=90)]),
    ("SELECT INTERVAL '2 days 3 seconds 5 microseconds' AS i", [dt.timedelta(days=2, seconds=3, microseconds=5)]),
    ("SELECT TIMESTAMP '2024-01-01' - TIMESTAMP '2024-03-01 00:00:01' AS i", [-dt.timedelta(days=60, seconds=1)]),
    ("SELECT * FROM (VALUES (INTERVAL 1 DAY), (NULL), (INTERVAL 0 SECOND)) v(i)",
     [dt.timedelta(days=1), None, dt.timedelta(0)]),
    ("SELECT i FROM (SELECT INTERVAL 1 DAY AS i) WHERE FALSE", []),
])
def test_days_and_time_become_a_duration(sql, expected):
    frame = ar.batches_to_polars(arrow_of(sql).to_batches(), arrow_of(sql).schema)
    assert frame.schema["i"] == pl.Duration("us")
    assert frame["i"].to_list() == expected


def test_many_values_and_a_slice_of_them():
    """Read from the buffer, sixteen bytes a value: a slice starts further in."""
    table = arrow_of("SELECT CASE WHEN x % 7 = 0 THEN NULL ELSE to_seconds(x) + to_days(x % 3) END AS i, "
                     "x FROM range(5000) r(x)")
    whole = ar.conform_column(table.column("i"), pa.duration("us"), "i").to_pylist()
    expected = [None if x % 7 == 0 else dt.timedelta(days=x % 3, seconds=x) for x in range(5000)]
    assert whole == expected
    part = table.column("i").combine_chunks().slice(1234, 100)
    assert ar.conform_column(part, pa.duration("us"), "i").to_pylist() == expected[1234:1334]


def test_the_buffer_and_the_slow_way_agree(monkeypatch):
    table = arrow_of("SELECT * FROM (VALUES (INTERVAL 1 DAY), (NULL), (INTERVAL '-3 hours')) v(i)")
    quick = ar.conform_column(table.column("i"), pa.duration("us"), "i").to_pylist()
    monkeypatch.setattr(ar, "_interval_chunk_as_duration", lambda chunk, name: None)
    assert ar.conform_column(table.column("i"), pa.duration("us"), "i").to_pylist() == quick


@pytest.mark.parametrize("sql", [
    "SELECT INTERVAL 1 MONTH AS how_long",
    "SELECT * FROM (VALUES (INTERVAL 1 DAY), (INTERVAL '1 year 2 days')) v(how_long)",
    "SELECT age(TIMESTAMP '2025-03-01', TIMESTAMP '2024-01-01') AS how_long",
])
def test_months_are_refused_and_the_column_is_named(sql):
    table = arrow_of(sql)
    with pytest.raises(ar.IntervalHasMonths, match="'how_long'.*months"):
        ar.batches_to_polars(table.to_batches(), table.schema)
    with pytest.raises(ar.IntervalHasMonths):
        ar.conform_column(table.column("how_long"), pa.duration("us"), "how_long")


def test_the_other_columns_of_such_a_result_are_as_they_were():
    """A whole-number SUM is still an integer beside it, and one past 2**63
    still the exact decimal."""
    table = arrow_of("SELECT SUM(x) AS total, SUM(x::HUGEINT * 9223372036854775807) AS huge, "
                     "INTERVAL 5 SECOND AS i, 1.5::DECIMAL(4, 1) AS d FROM range(4) r(x)")
    frame = ar.batches_to_polars(table.to_batches(), table.schema)
    assert frame.schema["total"] == pl.Int64 and frame["total"].to_list() == [6]
    assert frame["huge"].to_list()[0] == 6 * 9223372036854775807
    assert frame["i"].to_list() == [dt.timedelta(seconds=5)]
    assert frame.schema["d"] == pl.Decimal(4, 1)


def test_a_panic_of_polars_is_an_error_like_any_other(monkeypatch):
    class PanicException(BaseException):
        pass

    def panics(table):
        raise PanicException("called `Result::unwrap()` on an `Err` value")

    monkeypatch.setattr(pl, "from_arrow", panics)
    table = pa.table({"a": [1]})
    with pytest.raises(ValueError, match="cannot be returned as a frame"):
        ar.batches_to_polars(table.to_batches(), table.schema)

    def interrupted(table):
        raise KeyboardInterrupt()

    monkeypatch.setattr(pl, "from_arrow", interrupted)
    with pytest.raises(KeyboardInterrupt):                 # only a panic is taken for one
        ar.batches_to_polars(table.to_batches(), table.schema)

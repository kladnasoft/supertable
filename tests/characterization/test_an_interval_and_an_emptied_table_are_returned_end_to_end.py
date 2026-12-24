"""
A result with an INTERVAL in it is returned, and an emptied table keeps the
types it had.

  * DuckDB's INTERVAL (``ts - ts``, ``MAX(ts) - MIN(ts)``, ``INTERVAL 1
    HOUR``) reaches the reader as an Arrow type polars does not take.  A
    query with such a column was an error, and one that returned no row
    raised a panic out of ``execute`` that is not even an ``Exception``.
    An interval of days and time is returned as ``Duration('us')`` now; one
    that holds months, which have no length, is refused by name.
  * A table with no file left (every row deleted and compacted away, or
    never written to) is read as a relation typed from its schema.  A column
    polars calls ``Duration`` was typed INTERVAL there, a list or a struct
    VARCHAR, a column of nothing but nulls VARCHAR: the emptied table had
    other types than the day before, and for the first the read raised.
    They are typed as DuckDB types them from the table's files.

The real writer and reader run over the hermetic fake Redis; the values are
held against plain DuckDB reading the same text over the table's files.
"""
from __future__ import annotations

import datetime as dt
import uuid
from decimal import Decimal

import polars as pl
import pytest

from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.super_table import SuperTable
from tests.characterization.raw_files_oracle import ORG, oracle, rows_of

ROLE = "superadmin"


def new_lake(table, frame, keys=()):
    sup = f"iv_{uuid.uuid4().hex[:10]}"
    SuperTable(sup, ORG)
    writer = DataWriter(super_name=sup, organization=ORG)
    writer.write(role_name=ROLE, simple_name=table, data=frame, overwrite_columns=list(keys))
    return sup, writer


def execute(sup, sql):
    return DataReader(super_name=sup, organization=ORG, query=sql).execute(
        role_name=ROLE, engine=engine.DUCKDB)


def read(sup, sql):
    frame, status, message = execute(sup, sql)
    assert str(status).endswith("OK"), f"{message} :: {sql}"
    return frame


@pytest.fixture
def lake():
    sup, _writer = new_lake("t", pl.DataFrame({
        "k": [1, 2, 3],
        "ts": [dt.datetime(2024, 1, 1, 5), dt.datetime(2024, 1, 2, 7, 30, 0, 250), None]}))
    return sup


@pytest.mark.parametrize("sql,column", [
    ("SELECT k, ts - TIMESTAMP '2024-01-01 00:00:00' AS since FROM t ORDER BY k", "since"),
    ("SELECT MAX(ts) - MIN(ts) AS span FROM t", "span"),
    ("SELECT k, INTERVAL 1 HOUR AS step, INTERVAL '2 days 3 seconds' AS longer FROM t ORDER BY k", "step"),
    ("SELECT k, TIMESTAMP '2024-01-01 00:00:00' - ts AS before FROM t ORDER BY k", "before"),
])
def test_an_interval_of_days_and_time_is_a_duration(lake, sql, column):
    frame = read(lake, sql)
    assert frame.schema[column] == pl.Duration("us")
    # DuckDB hands the same values over as timedelta
    assert rows_of(frame, ordered=True) == rows_of(oracle(lake, ["t"]).execute(sql), ordered=True)


def test_a_result_with_no_row_has_the_column_all_the_same(lake):
    """This one raised ``pyo3_runtime.PanicException`` out of ``execute``."""
    frame = read(lake, "SELECT k, ts - TIMESTAMP '2024-01-01 00:00:00' AS since FROM t WHERE k < 0")
    assert frame.height == 0 and frame.schema["since"] == pl.Duration("us")


def test_an_interval_that_holds_months_is_refused_by_name(lake):
    """A month has no length: it is not made 30 days."""
    frame, status, message = execute(lake, "SELECT k, age(TIMESTAMP '2025-03-01', ts) AS how_old FROM t")
    assert str(status).endswith("ERROR") and frame.height == 0
    assert "how_old" in message and "months" in message and "CAST" in message
    # its text, and its parts, are there for the asking
    assert read(lake, "SELECT CAST(age(TIMESTAMP '2025-03-01', ts) AS VARCHAR) AS how_old "
                      "FROM t WHERE k = 1")["how_old"].to_list() == ["1 year 1 month 30 days 19:00:00"]
    assert read(lake, "SELECT date_diff('month', ts, TIMESTAMP '2025-03-01') AS months "
                      "FROM t WHERE k = 1")["months"].to_list() == [14]


COLUMNS = {
    "i8": pl.Series([1, 2], dtype=pl.Int8), "u16": pl.Series([1, 2], dtype=pl.UInt16),
    "u64": pl.Series([1, 2], dtype=pl.UInt64), "f32": pl.Series([1.5, 2.5], dtype=pl.Float32),
    "dec": pl.Series([Decimal("1.25"), Decimal("2.5")], dtype=pl.Decimal(18, 2)),
    "d": pl.Series([dt.date(2024, 1, 1)] * 2, dtype=pl.Date),
    "tm": pl.Series([dt.time(1, 2)] * 2, dtype=pl.Time),
    "ts_ms": pl.Series([dt.datetime(2024, 1, 1)] * 2, dtype=pl.Datetime("ms")),
    "ts_ns": pl.Series([dt.datetime(2024, 1, 1)] * 2, dtype=pl.Datetime("ns")),
    "ts_tz": pl.Series([dt.datetime(2024, 1, 1, tzinfo=dt.timezone.utc)] * 2, dtype=pl.Datetime("us", "UTC")),
    "dur_us": pl.Series([dt.timedelta(seconds=5)] * 2, dtype=pl.Duration("us")),
    "dur_ms": pl.Series([dt.timedelta(seconds=5)] * 2, dtype=pl.Duration("ms")),
    "b": pl.Series([True, None], dtype=pl.Boolean), "s": pl.Series(["x", None], dtype=pl.String),
    "cat": pl.Series(["x", "y"], dtype=pl.Categorical), "bin": pl.Series([b"a", b"b"], dtype=pl.Binary),
    "lst": pl.Series([[1], [2, 3]], dtype=pl.List(pl.Int64)),
    "lst_of_text": pl.Series([["a"], ["b", "c"]], dtype=pl.List(pl.String)),
    "lst_of_lst": pl.Series([[[1.5]], [[2.5], []]], dtype=pl.List(pl.List(pl.Float64))),
    "arr": pl.Series([[1, 2], [2, 3]], dtype=pl.Array(pl.Int64, 2)),
    "st": pl.Series([{"a": 1, "b c": "x"}, {"a": 2, "b c": "y"}],
                    dtype=pl.Struct({"a": pl.Int64, "b c": pl.String})),
    "st_of_lst": pl.Series([{"l": [1], "s": {"d": dt.date(2024, 1, 1)}}] * 2,
                           dtype=pl.Struct({"l": pl.List(pl.Int32), "s": pl.Struct({"d": pl.Date})})),
    "nul": pl.Series([None, None], dtype=pl.Null),
}


@pytest.mark.parametrize("name", sorted(COLUMNS))
def test_an_emptied_table_has_the_types_it_had(name):
    sup, writer = new_lake("one", pl.DataFrame({"k": [1, 2], name: COLUMNS[name]}), keys=["k"])
    sql = f'SELECT "{name}" FROM one'
    before = read(sup, sql)
    assert before.height == 2
    writer.write(role_name=ROLE, simple_name="one", data=pl.DataFrame({"k": [0]}),
                 overwrite_columns=[], delete_only=True)             # every row
    after = read(sup, sql)
    assert after.height == 0
    assert after.schema == before.schema


def test_a_query_binds_over_an_emptied_table_as_it_did_before():
    """Not only the types of a bare column: what is done with them."""
    sup, writer = new_lake("one", pl.DataFrame({
        "k": [1, 2], **{name: COLUMNS[name] for name in ("lst", "st", "dur_us", "tm", "nul")}}), keys=["k"])
    sql = ("SELECT len(lst) AS n, lst[1] + 1 AS first, st.a * 2 AS twice, dur_us // 1000 AS ms, "
           "(SELECT avg(tm) FROM one) AS at, lower(nul) AS low, nul > DATE '2024-01-01' AS later FROM one")
    before = read(sup, sql)
    writer.write(role_name=ROLE, simple_name="one", data=pl.DataFrame({"k": [0]}),
                 overwrite_columns=[], delete_only=True)
    after = read(sup, sql)
    assert after.height == 0 and after.schema == before.schema

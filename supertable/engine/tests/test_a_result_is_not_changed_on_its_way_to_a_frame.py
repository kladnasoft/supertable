"""
A result is not changed on its way from the engine to a frame, or the read is
refused.

Three values DuckDB returns and polars does not hold as they are came back as
something else under ``Status.OK``:

* a MAP that is NULL as an empty list (``CAST(NULL AS MAP(...))``, a
  ``histogram()`` over no rows): polars reads a map as a list of key/value
  structs and takes a NULL one for an empty one;
* a TIME of ``24:00:00`` as NULL;
* a BIGNUM as raw bytes: DuckDB hands it to Arrow as an opaque value.

The first is kept as it is (pyarrow turns the map into the list polars would
make of it, and keeps which are NULL).  The other two are refused, with an
error that names the column and says what to write.

Held here on ``arrow_result`` and a ``StreamHandle`` over a DuckDB of its own;
``tests/characterization`` reads a table.
"""
from __future__ import annotations

import datetime as dt

import duckdb
import polars as pl
import pyarrow as pa
import pytest

from supertable.engine import arrow_result as ar
from supertable.engine.duckdb import StreamHandle, _columns_typed_uhugeint

BIG = 12345678901234567890123456789012345678901234567890


def handle_of(sql: str, rows: int = 1000) -> StreamHandle:
    con = duckdb.connect()
    cursor = con.cursor()
    result = cursor.execute(sql)
    unsigned = _columns_typed_uhugeint(result)
    reader = (result.to_arrow_reader(rows) if hasattr(result, "to_arrow_reader")
              else result.fetch_record_batch(rows))
    return StreamHandle(reader=reader, cursor=cursor, connection=con, views=[], dv_keys=[],
                        cache=None, unsigned=unsigned)


def frame_of(sql: str) -> pl.DataFrame:
    return ar.materialize(handle_of(sql))


# ---------------------------------------------------------------------------
# A MAP that is NULL
# ---------------------------------------------------------------------------

def test_a_null_map_is_null():
    frame = frame_of("SELECT CAST(NULL AS MAP(VARCHAR, INTEGER)) AS m, MAP {'a': 1} AS n, "
                     "MAP([]::VARCHAR[], []::INTEGER[]) AS e")

    assert frame["m"].to_list() == [None]                    # was [[]]
    assert frame["n"].to_list() == [[{"key": "a", "value": 1}]]
    assert frame["e"].to_list() == [[]], "an empty map is still empty"
    assert frame.schema["m"] == frame.schema["n"] == pl.List(pl.Struct({"key": pl.Utf8, "value": pl.Int32}))


def test_a_histogram_of_no_rows_is_null():
    frame = frame_of("SELECT histogram(i) FILTER (WHERE i < 0) AS none, histogram(i) AS some FROM range(3) t(i)")

    assert frame["none"].to_list() == [None]                 # was [[]]
    assert sorted(entry["key"] for entry in frame["some"].to_list()[0]) == [0, 1, 2]


def test_a_null_map_inside_a_struct_and_a_list():
    frame = frame_of("SELECT {'m': CAST(NULL AS MAP(VARCHAR, INTEGER))} AS s, "
                     "[CAST(NULL AS MAP(VARCHAR, INTEGER)), MAP {'a': 1}] AS l")

    assert frame["s"].to_list() == [{"m": None}]
    assert frame["l"].to_list() == [[None, [{"key": "a", "value": 1}]]]


# ---------------------------------------------------------------------------
# A time of day of 24:00:00
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("sql", [
    "SELECT CAST('24:00:00' AS TIME) AS late",
    "SELECT * FROM (VALUES (TIME '12:00:00'), (NULL), (CAST('24:00:00' AS TIME))) v(late)",
])
def test_a_time_of_24_hours_is_refused(sql):
    with pytest.raises(ValueError, match="column 'late' of the result holds the time of day 24:00:00"):
        frame_of(sql)                                        # was NULL


def test_every_other_time_of_day_is_returned():
    frame = frame_of("SELECT * FROM (VALUES (TIME '23:59:59.999999'), (TIME '00:00:00'), (NULL)) v(t)")

    assert frame["t"].to_list() == [dt.time(23, 59, 59, 999999), dt.time(0, 0), None]
    assert frame_of("SELECT TIME '12:00:00' AS t WHERE false").height == 0


# ---------------------------------------------------------------------------
# A type that has no form outside the engine
# ---------------------------------------------------------------------------

def test_a_bignum_is_refused_for_a_frame_and_for_a_stream():
    sql = f"SELECT '{BIG}'::BIGNUM AS big, 1 AS k"

    with pytest.raises(ValueError, match="column 'big' of the result is of a type that has no form outside the engine"):
        frame_of(sql)                                        # was 24 raw bytes
    with pytest.raises(ValueError, match="'big'.*bignum"):
        list(handle_of(sql).batches())
    assert frame_of(f"SELECT '{BIG}'::BIGNUM::VARCHAR AS big")["big"].to_list() == [str(BIG)]


def test_the_check_of_a_schema():
    ar.refuse_types_no_result_holds(pa.schema([("a", pa.int64()), ("b", pa.binary()), ("c", pa.string())]))
    ar.refuse_types_no_result_holds(None)


# ---------------------------------------------------------------------------
# What is as it was
# ---------------------------------------------------------------------------

def test_the_types_that_change_and_keep_their_values_are_as_they_were():
    frame = frame_of("SELECT '00000000-0000-0000-0000-000000000001'::UUID AS id, '101'::BIT AS bits, "
                     "TIMESTAMP_S '2024-01-02 03:04:05' AS s, 'b'::ENUM('a', 'b') AS e")

    assert frame["id"].to_list() == ["00000000-0000-0000-0000-000000000001"]
    assert frame["s"].to_list() == [dt.datetime(2024, 1, 2, 3, 4, 5)]
    assert frame["e"].to_list() == ["b"]

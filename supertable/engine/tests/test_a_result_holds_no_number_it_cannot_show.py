"""
A result holds no number it cannot show: it is exact, or the read is refused.

Three ways in which a result came back as another number, or was refused for
where its rows lay:

* **A whole number of more than 38 digits.**  DuckDB hands a HUGEINT and a
  UHUGEINT to Arrow as ``decimal128(38, 0)``.  A HUGEINT can have 39 digits,
  and polars gave such a value back rounded to 38.  A UHUGEINT from 2**127 is
  handed over with its top bit read as a sign: ``md5_number('b')`` came back
  negative, and 2**128 - 1 as -1.  Such a result is refused
  (``WholeNumberTooWide``); what fits in 38 digits is returned as it was.

* **An INTERVAL longer than 64 bits of microseconds.**  Its days were
  multiplied out in 64 bits and wrapped: ``106751992 * INTERVAL 1 DAY`` came
  back as minus 106,751,991 days.  It is refused (``IntervalTooLong``).

* **A whole number past 2**63 that is not in the first batch.**  A stream
  settles its types on its first batch, and ``execute`` was handed the
  batches the stream had cast: the same rows were an error in one order and an
  answer in another.  ``materialize`` takes the batches as the engine gave
  them and settles each column on all of its values.

Held here on ``arrow_result`` and on a ``StreamHandle`` over a DuckDB of its
own; ``tests/characterization`` reads a table.
"""
from __future__ import annotations

import datetime as dt
from decimal import Decimal

import duckdb
import polars as pl
import pyarrow as pa
import pytest

from supertable.engine import arrow_result as ar
from supertable.engine.duckdb import StreamHandle, _columns_typed_uhugeint

WIDE = pa.decimal128(38, 0)
MOST = 10 ** 38 - 1                     # the last number of 38 digits


def handle_of(sql: str, rows: int = 1000) -> StreamHandle:
    """A stream over *sql*, in batches of *rows*, as the engine makes one."""
    con = duckdb.connect()
    cursor = con.cursor()
    result = cursor.execute(sql)
    unsigned = _columns_typed_uhugeint(result)
    reader = (result.to_arrow_reader(rows) if hasattr(result, "to_arrow_reader")
              else result.fetch_record_batch(rows))
    return StreamHandle(reader=reader, cursor=cursor, connection=con, views=[], dv_keys=[],
                        cache=None, unsigned=unsigned)


def frame_of(sql: str, rows: int = 1000) -> pl.DataFrame:
    return ar.materialize(handle_of(sql, rows))


# ---------------------------------------------------------------------------
# A whole number of more than 38 digits
# ---------------------------------------------------------------------------

def test_which_columns_are_unsigned_is_asked_of_duckdb():
    cursor = duckdb.connect().cursor()
    result = cursor.execute(
        "SELECT 5::HUGEINT AS h, 5::UHUGEINT AS u, 5::DECIMAL(38,0) AS d, 5::UBIGINT AS b, 6::UHUGEINT AS v")

    assert _columns_typed_uhugeint(result) == (1, 4)
    # to Arrow they are all one type
    assert {str(field.type) for field in result.to_arrow_table().schema} >= {"decimal128(38, 0)"}
    assert _columns_typed_uhugeint(object()) == ()


@pytest.mark.parametrize("sql", [
    f"SELECT {2 ** 128 - 1}::UHUGEINT AS wide",             # came back as -1
    f"SELECT {2 ** 127}::UHUGEINT AS wide",
    "SELECT md5_number('b') AS wide",                        # came back negative
    "SELECT md5_number('a') AS wide",                        # 39 digits: came back rounded
    f"SELECT {MOST + 1}::HUGEINT AS wide",
    f"SELECT {MOST + 2}::HUGEINT AS wide",                   # came back as MOST + 1
    f"SELECT {2 ** 127 - 1}::HUGEINT AS wide",
    f"SELECT -{2 ** 127 - 1}::HUGEINT - 1 AS wide",          # -2**127, which Arrow's own validation lets through
    f"SELECT -{MOST + 1}::HUGEINT AS wide",
    f"SELECT * FROM (VALUES (1::UHUGEINT), (NULL), ({2 ** 127 + 5}::UHUGEINT)) v(wide)",
])
def test_a_number_of_more_than_38_digits_is_refused(sql):
    with pytest.raises(ar.WholeNumberTooWide, match="column 'wide' of the result .* more than 38 digits"):
        frame_of(sql)
    with pytest.raises(ar.WholeNumberTooWide, match="'wide'"):
        list(handle_of(sql).batches())


@pytest.mark.parametrize("sql, expected, kind", [
    ("SELECT 5::UHUGEINT AS n", [5], pl.Int64),
    ("SELECT * FROM (VALUES (5::UHUGEINT), (NULL)) v(n)", [5, None], pl.Int64),
    (f"SELECT {2 ** 64}::UHUGEINT AS n", [Decimal(2 ** 64)], pl.Decimal(38, 0)),
    (f"SELECT {MOST}::UHUGEINT AS n", [Decimal(MOST)], pl.Decimal(38, 0)),
    (f"SELECT {MOST}::HUGEINT AS n", [Decimal(MOST)], pl.Decimal(38, 0)),
    (f"SELECT -{MOST}::HUGEINT AS n", [Decimal(-MOST)], pl.Decimal(38, 0)),
    ("SELECT -7::HUGEINT AS n", [-7], pl.Int64),
    ("SELECT md5_number('b')::VARCHAR AS n", ["190532336368564675417118094528692087698"], pl.Utf8),
    ("SELECT sum(i) AS n FROM range(10) t(i)", [45], pl.Int64),
])
def test_what_fits_is_returned_as_it_was(sql, expected, kind):
    frame = frame_of(sql)

    assert frame["n"].to_list() == expected
    assert frame.schema["n"] == kind


def test_the_two_checks_on_a_column():
    wide = pa.array([Decimal(MOST), None, Decimal(-MOST)], type=WIDE)
    ar.refuse_more_digits_than_held(wide, "c")
    ar.refuse_more_digits_than_held(pa.chunked_array([wide, wide]), "c")
    ar.refuse_more_digits_than_held(pa.array([], type=WIDE), "c")
    ar.refuse_more_digits_than_held(pa.array([1, 2]), "c")          # no decimal: not asked
    ar.refuse_unsigned_past_the_sign(pa.array([Decimal(0), None, Decimal(MOST)], type=WIDE), "c")
    ar.refuse_unsigned_past_the_sign(pa.array([None], type=WIDE), "c")
    with pytest.raises(ar.WholeNumberTooWide, match="'c'"):
        ar.refuse_unsigned_past_the_sign(pa.array([Decimal(3), Decimal(-1)], type=WIDE), "c")
    # a decimal with a scale has as many digits before the point as its type says
    ar.refuse_more_digits_than_held(pa.array([Decimal("99.99")], type=pa.decimal128(4, 2)), "c")


def test_a_number_too_wide_in_a_later_batch_of_a_stream_is_refused():
    """The first batch settled the column as whole numbers of 64 bits, and
    2**128 - 1 reaches Arrow as -1, which fits them."""
    sql = (f"SELECT CASE WHEN i = 4999 THEN {2 ** 128 - 1}::UHUGEINT ELSE i::UHUGEINT END AS wide "
           "FROM range(5000) t(i) ORDER BY i")

    with pytest.raises(ar.WholeNumberTooWide, match="'wide'"):
        list(handle_of(sql).batches())
    with pytest.raises(ar.WholeNumberTooWide, match="'wide'"):
        frame_of(sql)


def test_a_stream_of_decimals_as_they_are_is_asked_batch_by_batch():
    """Its first batch holds a number past 2**63, so the column is streamed
    as the decimal it is; a later batch holds one of 39 digits."""
    sql = (f"SELECT CASE WHEN i = 0 THEN {2 ** 64}::HUGEINT WHEN i = 4999 THEN {MOST + 1}::HUGEINT "
           "ELSE i::HUGEINT END AS wide FROM range(5000) t(i) ORDER BY i")
    handle = handle_of(sql)

    assert handle.schema.field("wide").type == WIDE
    with pytest.raises(ar.WholeNumberTooWide, match="'wide'"):
        list(handle.batches())


# ---------------------------------------------------------------------------
# A type for a whole column
# ---------------------------------------------------------------------------

PAST = 2 ** 63


def late(order: str) -> str:
    return (f"SELECT CASE WHEN i = 4999 THEN {PAST}::HUGEINT ELSE i::HUGEINT END AS d, i "
            f"FROM range(5000) t(i) ORDER BY i {order}")


@pytest.mark.parametrize("order", ["ASC", "DESC"])
def test_a_number_past_bigint_is_answered_wherever_it_lies(order):
    frame = frame_of(late(order))                            # ASC: "a streamed value does not fit ..."

    assert frame.height == 5000
    assert frame.schema["d"] == pl.Decimal(38, 0) and frame.schema["i"] == pl.Int64
    assert frame.filter(pl.col("i") == 4999)["d"].to_list() == [Decimal(PAST)]
    assert frame.filter(pl.col("i") == 7)["d"].to_list() == [Decimal(7)]


def test_a_result_that_fits_is_whole_numbers_of_64_bits_as_before():
    frame = frame_of("SELECT i::HUGEINT AS d FROM range(5000) t(i)")

    assert frame.schema["d"] == pl.Int64 and frame["d"].sum() == sum(range(5000))


def test_the_batch_a_look_at_the_schema_took_is_not_lost():
    handle = handle_of(late("ASC"))
    assert handle.schema.field("d").type == pa.int64()       # settled on the first batch

    frame = ar.materialize(handle)

    assert frame.height == 5000 and frame["i"].to_list() == list(range(5000))
    assert frame.schema["d"] == pl.Decimal(38, 0)
    assert handle.rows_streamed == 5000 and handle._closed


def test_batches_as_read_are_what_the_engine_gave():
    handle = handle_of("SELECT sum(i) AS s, 'x' AS t FROM range(10) t(i)")

    batches = list(handle.batches_as_read())

    assert handle.schema_as_read.field("s").type == WIDE
    assert [batch.schema.field("s").type for batch in batches] == [WIDE]
    assert batches[0].column("s").to_pylist() == [Decimal(45)]
    assert handle._closed and handle.rows_streamed == 1


def test_a_stream_still_has_its_types_from_its_first_batch():
    """It cannot have them from what it has not read: a consumer that reads
    batch by batch is told so by the error, as before."""
    with pytest.raises(ValueError, match="does not fit the column type this result already declared"):
        list(handle_of(late("ASC")).batches())
    batches = list(handle_of(late("DESC")).batches())
    assert sum(batch.num_rows for batch in batches) == 5000
    assert {batch.schema.field("d").type for batch in batches} == {WIDE}


def test_a_handle_that_has_only_batches_is_drained_as_before():
    class Plain:
        def __init__(self):
            self.table = pa.table({"n": pa.array([Decimal(1), Decimal(2)], type=WIDE)})
            self.schema = self.table.schema
            self.closed = False

        def batches(self):
            yield from self.table.to_batches()

        def close(self):
            self.closed = True

    handle = Plain()

    frame = ar.materialize(handle)

    assert frame["n"].to_list() == [1, 2] and frame.schema["n"] == pl.Int64 and handle.closed


def test_materialize_processes_a_batch_before_asking_for_the_next(monkeypatch):
    class Plain:
        def __init__(self):
            self.table = pa.table({"n": [1, 2, 3]})
            self.schema = self.table.schema
            self.closed = False
            self.waiting = False

        def batches(self):
            for batch in self.table.to_batches(max_chunksize=1):
                if self.waiting:
                    raise AssertionError("the previous batch was retained instead of processed")
                self.waiting = True
                yield batch

        def close(self):
            self.closed = True

    handle = Plain()
    original = ar.batches_to_polars

    def process(batch_list, *args, **kwargs):
        assert len(batch_list) == 1
        handle.waiting = False
        return original(batch_list, *args, **kwargs)

    monkeypatch.setattr(ar, "batches_to_polars", process)
    frame = ar.materialize(handle)

    assert frame["n"].to_list() == [1, 2, 3] and handle.closed


def test_an_empty_result_has_its_columns():
    frame = frame_of("SELECT sum(i) AS s, i::UHUGEINT AS u FROM range(3) t(i) WHERE i > 5 GROUP BY i")

    assert frame.height == 0 and dict(frame.schema) == {"s": pl.Int64, "u": pl.Int64}


# ---------------------------------------------------------------------------
# An INTERVAL longer than a duration holds
# ---------------------------------------------------------------------------

LONGEST_DAYS = 106_751_991               # 2**63 microseconds is this many days and 4:00:54.775808
REST = "INTERVAL '4 hours 54 seconds 775807 microseconds'"


@pytest.mark.parametrize("sql", [
    "SELECT 106751992 * INTERVAL 1 DAY AS span",             # came back as minus 106,751,991 days
    "SELECT -106751992 * INTERVAL 1 DAY AS span",
    "SELECT to_days(2000000000) AS span",
    f"SELECT {LONGEST_DAYS} * INTERVAL 1 DAY + {REST} + INTERVAL 1 MICROSECOND AS span",
    "SELECT * FROM (VALUES (INTERVAL 1 DAY), (NULL), (106751992 * INTERVAL 1 DAY)) v(span)",
])
def test_an_interval_too_long_is_refused(sql):
    with pytest.raises(ar.IntervalTooLong, match="column 'span' of the result is an INTERVAL longer"):
        frame_of(sql)
    with pytest.raises(ar.IntervalTooLong, match="'span'"):
        list(handle_of(sql).batches())


def test_the_longest_interval_is_held_to_the_microsecond():
    longest = dt.timedelta(days=LONGEST_DAYS, hours=4, seconds=54, microseconds=775_807)

    assert frame_of(f"SELECT {LONGEST_DAYS} * INTERVAL 1 DAY + {REST} AS span")["span"].to_list() == [longest]
    assert frame_of(f"SELECT {LONGEST_DAYS} * INTERVAL 1 DAY AS span")["span"].to_list() == [
        dt.timedelta(days=LONGEST_DAYS)]
    assert frame_of(f"SELECT -{LONGEST_DAYS} * INTERVAL 1 DAY AS span")["span"].to_list() == [
        dt.timedelta(days=-LONGEST_DAYS)]


def test_many_intervals_one_of_them_too_long():
    sql = ("SELECT CASE WHEN i = 700 THEN 106751992 * INTERVAL 1 DAY WHEN i % 7 = 0 THEN NULL "
           "ELSE i * INTERVAL 1 HOUR END AS span FROM range(1000) t(i)")

    with pytest.raises(ar.IntervalTooLong):
        frame_of(sql)
    whole = frame_of(sql.replace("106751992", "106751991"))
    assert whole.height == 1000 and whole["span"][700] == dt.timedelta(days=LONGEST_DAYS)
    assert whole["span"][7] is None and whole["span"][5] == dt.timedelta(hours=5)


def test_the_slow_way_refuses_it_too(monkeypatch):
    monkeypatch.setattr(ar, "_interval_chunk_as_duration", lambda chunk, name: None)

    with pytest.raises(ar.IntervalTooLong, match="'span'"):
        frame_of("SELECT 106751992 * INTERVAL 1 DAY AS span")
    assert frame_of("SELECT INTERVAL 36 HOUR AS span")["span"].to_list() == [dt.timedelta(hours=36)]


def test_months_are_refused_as_they_were():
    with pytest.raises(ar.IntervalHasMonths, match="'span'"):
        frame_of("SELECT INTERVAL 1 MONTH AS span")

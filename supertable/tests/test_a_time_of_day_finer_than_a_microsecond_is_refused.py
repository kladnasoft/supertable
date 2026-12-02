"""
A time of day finer than a microsecond is refused at the write.

A polars ``Time`` counts nanoseconds and is written so.  The engine's ``TIME``
counts microseconds and reads the file's value cut to them: a column given
``[0, 1, 86399999999999]`` nanoseconds was stored as given and read back as
``[0, 0, 86399999999000]``.  ``WHERE t = TIME '00:00:00'`` then counted two
rows, where a keyed write on ``t`` at midnight replaced one: the writer and a
read took the same value for two keys.

Nothing a read can do gives the cut digits back, so the frame is refused
before anything is written.  A time on the microsecond (all a Python
``datetime.time`` can hold) is written as it always was.

Held here on the check and on ``validation``; ``tests/characterization``
writes and reads such a table.
"""
from __future__ import annotations

import datetime as dt
from types import SimpleNamespace

import polars as pl
import pytest

from supertable.data_writer import DataWriter, _holds_a_time, _refuse_times_finer_than_a_microsecond

REFUSAL = "holds a time of day finer than a microsecond"
LAST = 86_399_999_999_999               # the last nanosecond of a day


def times(*nanoseconds, name="t") -> pl.Series:
    return pl.Series(name, list(nanoseconds), dtype=pl.Int64).cast(pl.Time)


@pytest.mark.parametrize("nanoseconds", [1, 999, 1_001, 43_200_000_000_500, LAST])
def test_a_time_off_the_microsecond_is_refused(nanoseconds):
    frame = pl.DataFrame({"id": [1, 2, 3], "t": times(0, nanoseconds, None)})

    with pytest.raises(ValueError, match=f"Column 't' {REFUSAL}"):
        _refuse_times_finer_than_a_microsecond(frame)


def test_a_time_on_the_microsecond_is_taken():
    frame = pl.DataFrame({
        "t": times(0, 1_000, LAST - 999, None),
        "py": [dt.time(0, 0), dt.time(12, 0, 0, 1), dt.time(23, 59, 59, 999_999), None],
    })

    _refuse_times_finer_than_a_microsecond(frame)
    _refuse_times_finer_than_a_microsecond(frame.clear())


def test_inside_a_list_and_a_struct():
    fine_list = pl.DataFrame({"l": pl.Series([[0, 1_000], None, [5]], dtype=pl.List(pl.Int64)).cast(pl.List(pl.Time))})
    fine_struct = pl.DataFrame({"s": pl.Series([{"t": 7, "n": 1}, None], dtype=pl.Struct({"t": pl.Int64, "n": pl.Int64}))
                                .cast(pl.Struct({"t": pl.Time, "n": pl.Int64}))})
    whole = pl.DataFrame({
        "l": pl.Series([[0, 1_000], None, []], dtype=pl.List(pl.Int64)).cast(pl.List(pl.Time)),
        "s": pl.Series([{"t": 7_000}, None, {"t": None}], dtype=pl.Struct({"t": pl.Int64})).cast(pl.Struct({"t": pl.Time})),
    })

    with pytest.raises(ValueError, match=f"Column 'l' {REFUSAL}"):
        _refuse_times_finer_than_a_microsecond(fine_list)
    with pytest.raises(ValueError, match=f"Column 's' {REFUSAL}"):
        _refuse_times_finer_than_a_microsecond(fine_struct)
    _refuse_times_finer_than_a_microsecond(whole)


def test_only_a_time_of_day_is_asked():
    """A timestamp or a duration in nanoseconds is another matter (a
    timestamp without a zone is read in nanoseconds), and no other column is
    turned into Arrow to be looked at."""
    frame = pl.DataFrame({
        "ts": pl.Series([1_700_000_000_000_000_001], dtype=pl.Int64).cast(pl.Datetime("ns")),
        "length": pl.Series([1], dtype=pl.Int64).cast(pl.Duration("ns")),
        "n": [1],
    })

    _refuse_times_finer_than_a_microsecond(frame)
    assert not any(_holds_a_time(dtype) for dtype in frame.schema.values())
    assert _holds_a_time(pl.Time) and _holds_a_time(pl.List(pl.Struct({"t": pl.Time})))


def validation(frame, keys, delete_only):
    writer = SimpleNamespace(
        super_table=SimpleNamespace(super_name="lake"),
        _refuse_columns_a_read_takes_for_one=DataWriter._refuse_columns_a_read_takes_for_one)
    return DataWriter.validation(writer, frame, "facts", keys, None, delete_only)


def test_a_write_is_refused_and_a_delete_may_name_such_a_time():
    """A delete stores nothing, and has to be able to name what a file
    written before holds."""
    frame = pl.DataFrame({"t": times(1)})

    with pytest.raises(ValueError, match=REFUSAL):
        validation(frame, ["t"], delete_only=False)
    with pytest.raises(ValueError, match=REFUSAL):
        validation(frame, [], delete_only=False)
    validation(frame, ["t"], delete_only=True)
    validation(pl.DataFrame({"t": times(1_000)}), ["t"], delete_only=False)

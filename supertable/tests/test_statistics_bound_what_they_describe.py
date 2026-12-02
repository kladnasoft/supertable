"""
A statistics row bounds the values it describes, and says what it does not know.

The statistics artifact holds, for every column of every row group, the least
and the greatest value as the Parquet footer gives them.  Reads rule files out
by those two, so a "greatest value" that is below a value of the column loses
that value's row.  An audit of 3.5.9 found the artifact wrong in four ways:

* a nanosecond timestamp was cut to the microsecond below, both ends, so the
  upper bound of ``00:00:05.000000999`` was ``00:00:05``, below it;
* a text bound that the writer had cut to 64 bytes was recorded as a value of
  the column;
* a column whose footer has no statistics was recorded as having no NULLs;
* an unsigned 64-bit bound above the signed range could not be put into the
  artifact at all, and the write that carried the value failed.

And one way in which it stayed wrong: once the artifact could not be read, the
next one described the files of that write and nothing else.
"""
from __future__ import annotations

import io
from datetime import date, datetime, timedelta

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from supertable import processing
from supertable.processing import (
    STATS_SCHEMA,
    _rows_for_files_not_described,
    _route_stats,
    _stats_rows_for_metadata,
    build_stats_file,
    extract_stats_rows,
)
from supertable.storage.local_storage import LocalStorage


def _footer(series: pl.Series, **options):
    """The footer of a file polars wrote, as the library writes them."""
    buffer = io.BytesIO()
    options.setdefault("statistics", True)
    pl.DataFrame({"c": series}).write_parquet(buffer, **options)
    buffer.seek(0)
    return pq.read_metadata(buffer)


def _row(series: pl.Series, **options) -> dict:
    rows = _stats_rows_for_metadata("f.parquet", _footer(series, **options))
    assert len(rows) == 1
    return rows[0]


def _as_frame(rows) -> pl.DataFrame:
    return pl.DataFrame(rows, schema=STATS_SCHEMA)


# ---------------------------------------------------------------------------
# Nanoseconds are rounded outwards
# ---------------------------------------------------------------------------

BASE_NS = 1_704_067_200_000_000_000          # 2024-01-01 00:00:00
MIDNIGHT = datetime(2024, 1, 1)


@pytest.mark.parametrize("zone", [None, "UTC", "Europe/Budapest"])
def test_a_nanosecond_bound_is_rounded_down_below_and_up_above(zone):
    values = [BASE_NS + 5_000_000_999, BASE_NS + 1, BASE_NS + 1_500]
    row = _row(pl.Series(values, dtype=pl.Datetime("ns", zone)))

    assert row["min_timestamp"] == MIDNIGHT, "1 ns after midnight: the microsecond below"
    assert row["max_timestamp"] == MIDNIGHT + timedelta(seconds=5, microseconds=1), (
        "999 ns past the fifth second: the microsecond above, which the value does not reach")
    assert (row["min_is_exact"], row["max_is_exact"]) == (False, False)
    assert row["stats_available"] is True
    for value in values:
        moment = MIDNIGHT + timedelta(microseconds=value // 1000 - BASE_NS // 1000)
        assert row["min_timestamp"] <= moment < row["max_timestamp"]


def test_a_nanosecond_bound_on_a_whole_microsecond_is_exact():
    row = _row(pl.Series([BASE_NS, BASE_NS + 7_000], dtype=pl.Datetime("ns")))

    assert (row["min_timestamp"], row["max_timestamp"]) == (MIDNIGHT, MIDNIGHT + timedelta(microseconds=7))
    assert (row["min_is_exact"], row["max_is_exact"]) == (True, True)


def test_before_1970_down_is_still_down():
    """Cut towards zero, a bound before the epoch moves the wrong way."""
    row = _row(pl.Series([-1, -1_001, -2_500], dtype=pl.Datetime("ns")))
    epoch = datetime(1970, 1, 1)

    assert row["min_timestamp"] == epoch - timedelta(microseconds=3), "-2500 ns: down to -3 us"
    assert row["max_timestamp"] == epoch, "-1 ns: up to 0"


@pytest.mark.parametrize("unit, value, expected", [
    ("us", BASE_NS // 1000 + 3, MIDNIGHT + timedelta(microseconds=3)),
    ("ms", BASE_NS // 1_000_000 + 3, MIDNIGHT + timedelta(milliseconds=3)),
])
def test_coarser_timestamps_are_what_they_were(unit, value, expected):
    row = _row(pl.Series([value], dtype=pl.Datetime(unit)))

    assert (row["min_timestamp"], row["max_timestamp"]) == (expected, expected)
    assert (row["min_is_exact"], row["max_is_exact"]) == (True, True)


def test_a_date_is_its_midnight():
    row = _row(pl.Series([date(2024, 1, 1), date(2024, 3, 1)]))

    assert (row["min_timestamp"], row["max_timestamp"]) == (MIDNIGHT, datetime(2024, 3, 1))
    assert (row["min_is_exact"], row["max_is_exact"]) == (True, True)


def test_the_artifact_holds_what_the_rows_say():
    """The rows go into a frame of the artifact's schema as they are."""
    frame = _as_frame(_stats_rows_for_metadata(
        "f.parquet", _footer(pl.Series([BASE_NS + 999], dtype=pl.Datetime("ns")))))

    assert frame["max_timestamp"][0] == MIDNIGHT + timedelta(microseconds=1)
    assert frame["min_timestamp"][0] == MIDNIGHT


# ---------------------------------------------------------------------------
# Whole numbers the artifact cannot hold
# ---------------------------------------------------------------------------

def test_an_unsigned_bound_above_the_signed_range_gives_no_range_and_no_error(tmp_path):
    """It raised: the bound did not fit the artifact's column, and the append
    of a valid value failed with it."""
    row = _row(pl.Series([2 ** 64 - 1, 1], dtype=pl.UInt64))

    assert row["stats_available"] is False
    assert (row["min_bigint"], row["max_bigint"]) == (None, None)
    assert (row["min_is_exact"], row["max_is_exact"]) == (None, None)
    assert _as_frame([row]).height == 1, "and the row goes into the artifact"


@pytest.mark.parametrize("values, expected", [
    ([1, 2 ** 63 - 1], (1, 2 ** 63 - 1)),
    ([0, 7], (0, 7)),
])
def test_an_unsigned_bound_within_it_is_kept(values, expected):
    row = _row(pl.Series(values, dtype=pl.UInt64))

    assert (row["min_bigint"], row["max_bigint"]) == expected and row["stats_available"] is True


def test_the_signed_ends_are_kept():
    row = _row(pl.Series([-(2 ** 63), 2 ** 63 - 1], dtype=pl.Int64))

    assert (row["min_bigint"], row["max_bigint"]) == (-(2 ** 63), 2 ** 63 - 1)
    assert (row["min_is_exact"], row["max_is_exact"]) == (True, True)


# ---------------------------------------------------------------------------
# What is not known is not made up
# ---------------------------------------------------------------------------

def test_a_text_bound_the_writer_cut_is_a_bound_and_not_a_value():
    long_text = "z" * 7200
    row = _row(pl.Series([long_text, long_text + "A"]))

    assert len(row["min_string"]) < 100 and len(row["max_string"]) < 100, "cut by the writer"
    assert row["min_string"] <= long_text <= row["max_string"], "and they bound all the same"
    assert (row["min_is_exact"], row["max_is_exact"]) == (False, False)


def test_a_short_lower_text_bound_is_a_value():
    """The upper one was said to be one as well.  The writer moves the upper
    bound of a long text up to a text that can be short, and the footer does
    not say that it did
    (``test_a_bound_is_called_a_value_only_where_it_is_one.py``)."""
    row = _row(pl.Series(["apple", "pear"]))

    assert (row["min_string"], row["max_string"]) == ("apple", "pear")
    assert (row["min_is_exact"], row["max_is_exact"]) == (True, False)
    one = _row(pl.Series(["apple", "apple"]))
    assert (one["min_is_exact"], one["max_is_exact"]) == (True, True)


def test_a_column_without_footer_statistics_has_no_count_of_nulls():
    """It was recorded as 0: no NULLs, in a column that had one."""
    row = _row(pl.Series([None, 2], dtype=pl.Int64), statistics=False)

    assert row["null_count"] is None
    assert row["stats_available"] is False
    assert (row["min_is_exact"], row["max_is_exact"]) == (None, None)
    assert _as_frame([row])["null_count"][0] is None


def test_a_column_with_footer_statistics_has_its_count():
    row = _row(pl.Series([None, 2, None], dtype=pl.Int64))

    assert row["null_count"] == 2 and row["row_group_rows"] == 3


def test_bounds_that_are_not_numbers_give_no_range():
    table = pa.table({"c": pa.array([1.0, 2.0])})
    buffer = io.BytesIO()
    pq.write_table(table, buffer)
    buffer.seek(0)
    stat = pq.read_metadata(buffer).row_group(0).column(0).statistics

    class _NotANumber:
        logical_type = stat.logical_type
        min, max = float("nan"), 2.0

    assert _route_stats(stat) == ("double", 1.0, 2.0)
    assert _route_stats(_NotANumber()) == (None, None, None)


@pytest.mark.parametrize("series", [
    pl.Series([253402300800 * 10 ** 6], dtype=pl.Int64).cast(pl.Datetime("us")),                # the year 10000
    pl.Series([datetime(9999, 12, 31, 23)]).dt.replace_time_zone("America/New_York"),           # is one, in UTC
    pl.Series([-719163], dtype=pl.Int32).cast(pl.Date),                                         # before the year 1
], ids=["past the year 9999", "the last day, west of UTC", "before the year 1"])
def test_a_bound_no_python_value_holds_gives_no_range_and_no_error(series):
    """It raised, and the write that carried the value failed with it: the
    last day of the year 9999 is how an open end is written."""
    row = _row(series)

    assert row["stats_available"] is False
    assert (row["min_timestamp"], row["max_timestamp"]) == (None, None)
    assert _as_frame([row]).height == 1


def test_a_text_bound_cut_at_a_character_is_not_taken_for_a_value():
    """A bound is cut to 64 bytes less the bytes of a character that would be
    cut in two, so a cut bound can be shorter than 64."""
    row = _row(pl.Series(["x" * 63 + "é" + "tail", "x" * 63 + "é" + "tail2"]))

    assert len(row["min_string"].encode()) < 64
    assert (row["min_is_exact"], row["max_is_exact"]) == (False, False)


# ---------------------------------------------------------------------------
# An artifact that cannot be read is made again
# ---------------------------------------------------------------------------

@pytest.fixture
def table(tmp_path, monkeypatch):
    """Four data files in a storage of their own, and the artifact describing them."""
    storage = LocalStorage()
    monkeypatch.setattr(processing, "_get_storage", lambda: storage)
    processing._STATS_CACHE.clear()
    files = []
    for number in range(4):
        path = str(tmp_path / "data" / f"file_{number}.parquet")
        (tmp_path / "data").mkdir(exist_ok=True)
        pl.DataFrame({"k": [number], "v": [f"v{number}"]}).write_parquet(path, statistics=True)
        files.append(path)
    stats_dir = str(tmp_path / "stats")
    path, frame = build_stats_file(stats_dir, None, extract_stats_rows(files), None, 1)
    yield {"files": files, "stats_dir": stats_dir, "path": path, "frame": frame, "folder": tmp_path}
    processing._STATS_CACHE.clear()


def _described(frame: pl.DataFrame) -> list:
    return sorted(set(frame["file_path"].to_list()))


def _one_more(table, name="file_new.parquet") -> tuple:
    path = str(table["folder"] / "data" / name)
    pl.DataFrame({"k": [99], "v": ["new"]}).write_parquet(path, statistics=True)
    return path, extract_stats_rows([path])


def _sizes(files) -> list:
    return [(path, 1000) for path in files]


def test_an_artifact_that_is_gone_is_made_again_from_the_footers(table):
    import os
    os.remove(table["path"])
    processing._STATS_CACHE.clear()
    new_file, new_rows = _one_more(table)

    path, frame = build_stats_file(table["stats_dir"], table["path"], new_rows, None, 1,
                                   surviving=lambda: _sizes(table["files"]))

    assert _described(frame) == sorted(table["files"] + [new_file])
    assert _described(pl.read_parquet(path)) == sorted(table["files"] + [new_file])
    again = frame.filter(pl.col("file_path") == table["files"][2]).sort("column_name")
    before = table["frame"].filter(pl.col("file_path") == table["files"][2]).sort("column_name")
    assert again.equals(before), "the rows it had"


def test_an_artifact_that_cannot_be_read_is_made_again_too(table):
    with open(table["path"], "wb") as damaged:
        damaged.write(b"not a parquet file")
    processing._STATS_CACHE.clear()
    new_file, new_rows = _one_more(table)

    _path, frame = build_stats_file(table["stats_dir"], table["path"], new_rows, None, 1,
                                    surviving=lambda: _sizes(table["files"]))

    assert _described(frame) == sorted(table["files"] + [new_file])


def test_without_the_files_that_stay_it_is_what_it_was(table):
    """A caller that does not say which files stay gets the write's own rows."""
    import os
    os.remove(table["path"])
    processing._STATS_CACHE.clear()
    new_file, new_rows = _one_more(table)

    _path, frame = build_stats_file(table["stats_dir"], table["path"], new_rows, None, 1)

    assert _described(frame) == [new_file]


def test_an_artifact_that_was_read_costs_a_write_nothing_more(table):
    """The files that stay are not even asked for."""
    asked = []
    new_file, new_rows = _one_more(table)

    _path, frame = build_stats_file(table["stats_dir"], table["path"], new_rows, None, 1,
                                    surviving=lambda: asked.append(1) or _sizes(table["files"]))

    assert asked == []
    assert _described(frame) == sorted(table["files"] + [new_file])


def test_a_table_that_never_had_an_artifact_is_not_read_through_by_a_write(table):
    """No artifact named by the snapshot: nothing was lost, and a write does
    not start reading a table that may be large.  A compaction does."""
    asked = []
    new_file, new_rows = _one_more(table)

    _path, frame = build_stats_file(table["stats_dir"], None, new_rows, None, 1,
                                    surviving=lambda: asked.append(1) or _sizes(table["files"]))
    assert asked == [] and _described(frame) == [new_file]

    _path, frame = build_stats_file(table["stats_dir"], None, new_rows, None, 1,
                                    surviving=lambda: _sizes(table["files"]), verify=True)
    assert _described(frame) == sorted(table["files"] + [new_file])


def test_a_compaction_describes_the_files_an_artifact_has_no_row_for(table):
    """An artifact that was read and is incomplete: made so by an earlier
    release, or by a write that could not read a footer."""
    partial = table["frame"].filter(pl.col("file_path").is_in(table["files"][:2]))
    path, _ = build_stats_file(table["stats_dir"], None, partial, None, 1)
    processing._STATS_CACHE.clear()
    new_file, new_rows = _one_more(table)

    _path, frame = build_stats_file(table["stats_dir"], path, new_rows, None, 1,
                                    surviving=lambda: _sizes(table["files"]), verify=True)

    assert _described(frame) == sorted(table["files"] + [new_file])
    assert frame.height == frame.unique().height, "no file is described twice"


def test_a_file_that_leaves_the_table_is_not_described_again(table):
    import os
    os.remove(table["path"])
    processing._STATS_CACHE.clear()
    new_file, new_rows = _one_more(table)
    stays = table["files"][1:]

    _path, frame = build_stats_file(table["stats_dir"], table["path"], new_rows, {table["files"][0]}, 1,
                                    surviving=lambda: _sizes(stays))

    assert _described(frame) == sorted(stays + [new_file])


def test_one_write_reads_only_so_much_again(table, monkeypatch, caplog):
    """A footer is read with its whole file."""
    monkeypatch.setattr(processing, "_STATS_REBUILD_MAX_FILES", 2)
    rows, left = _rows_for_files_not_described(None, _sizes(table["files"]))
    assert _described(rows) == sorted(table["files"][:2]) and left == 2

    monkeypatch.setattr(processing, "_STATS_REBUILD_MAX_FILES", 256)
    monkeypatch.setattr(processing, "_STATS_REBUILD_MAX_BYTES", 2500)
    rows, left = _rows_for_files_not_described(None, _sizes(table["files"]))
    assert _described(rows) == sorted(table["files"][:2]) and left == 2

    monkeypatch.setattr(processing, "_STATS_REBUILD_MAX_BYTES", 1)
    rows, left = _rows_for_files_not_described(None, _sizes(table["files"]))
    assert _described(rows) == table["files"][:1] and left == 3, "one file always is"

    rows, left = _rows_for_files_not_described(table["frame"], _sizes(table["files"]))
    assert rows is None and left == 0, "nothing to describe"


def test_what_is_left_for_later_is_said(table, monkeypatch, caplog):
    import logging
    import os
    os.remove(table["path"])
    processing._STATS_CACHE.clear()
    monkeypatch.setattr(processing, "_STATS_REBUILD_MAX_FILES", 1)
    _new_file, new_rows = _one_more(table)

    with caplog.at_level(logging.WARNING):
        _path, frame = build_stats_file(table["stats_dir"], table["path"], new_rows, None, 1,
                                        surviving=lambda: _sizes(table["files"]))

    assert len(_described(frame)) == 2
    messages = " ".join(record.getMessage() for record in caplog.records)
    assert "could not be read" in messages and "3 data file(s) are still without statistics" in messages


def test_a_file_whose_footer_cannot_be_read_stays_without_statistics(table):
    import os
    os.remove(table["path"])
    os.remove(table["files"][3])
    processing._STATS_CACHE.clear()
    new_file, new_rows = _one_more(table)

    _path, frame = build_stats_file(table["stats_dir"], table["path"], new_rows, None, 1,
                                    surviving=lambda: _sizes(table["files"]))

    assert _described(frame) == sorted(table["files"][:3] + [new_file])

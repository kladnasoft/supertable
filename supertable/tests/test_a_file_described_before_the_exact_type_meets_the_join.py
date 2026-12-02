"""
A keyed write whose key the join refuses is refused wherever its keys lie, also
over files described before the exact type was recorded.

The join refuses a key of another kind than a file's (a timestamp with a zone
beside one without, a truth value beside a whole number).  A file whose key
the join would refuse is therefore not ruled out before the join, so that the
write meets the refusal whichever files the bounds would have left.  That was
asked of the statistics' ``exact_type`` alone, and a file an earlier release
described has none: it was ruled out by its bounds first.  Over such tables

    keys without a zone in the files, an upsert of a key with a zone
        inside a file's bounds      refused (SchemaError)
        outside them                went through: (1, 0), and the key column
                                    was of two kinds from then on
    whole numbers in the files, an upsert of a truth value
                                    went through either way

A row without the exact type still says the physical type and the name of the
logical type.  The join is asked about every type that can be; the file is
ruled out only if it takes them all.  Where they do not settle it (the unit
and the zone of a timestamp, the width of a whole number) the file is left for
the join, and the frame it is read into then says what the column is: that is
kept, and put into the statistics, so the file is read for this once.

Held here on ``prune_overlapping_files_by_stats`` and its parts;
``tests/characterization`` writes to a table described before.
"""
from __future__ import annotations

import datetime as dt

import polars as pl
import pyarrow.parquet as pq
import pytest

import supertable.processing as processing
from supertable.processing import (
    STATS_SCHEMA,
    _exact_type_a_frame_tells,
    _exact_types_a_row_may_be,
    _learn_kinds_from_a_frame,
    _stats_rows_for_metadata,
    _the_join_takes,
    _with_the_kinds_the_scan_told,
    probe_kinds_from_df,
    probe_ranges_from_df,
    prune_overlapping_files_by_stats,
)

MOMENT = dt.datetime(2024, 1, 3)
FAR = dt.datetime(2030, 1, 1)


@pytest.fixture(autouse=True)
def nothing_is_remembered():
    def forget():
        for kept in (processing._KINDS_TOLD_BY_THE_SCAN, processing._KINDS_TO_RECORD, processing._KINDS_TO_LEARN):
            kept.clear()
    forget()
    yield
    forget()


def described(folder, frames, before=True) -> tuple:
    """Files written from *frames* and the statistics describing them, as
    before the exact type was recorded (or with it)."""
    files, rows = [], []
    for number, frame in enumerate(frames):
        path = str(folder / f"file_{number}.parquet")
        frame.write_parquet(path, statistics=True)
        files.append(path)
        of_file = _stats_rows_for_metadata(path, pq.read_metadata(path))
        rows.extend({**row, "exact_type": None} for row in of_file) if before else rows.extend(of_file)
    return files, pl.DataFrame(rows, schema=STATS_SCHEMA)


def kept(files, stats, incoming: pl.DataFrame, keys=("k",)) -> list:
    keys = list(keys)
    probe = probe_ranges_from_df(incoming, keys)
    left = prune_overlapping_files_by_stats(
        {(path, True, 1000) for path in files}, stats, probe,
        probe_kinds=probe_kinds_from_df(incoming, probe),
        incoming_types={key: incoming.schema[key] for key in keys})
    return sorted(files.index(path) for path, _overlap, _size in left)


def moments(dtype, *values) -> pl.Series:
    return pl.Series("k", list(values), dtype=pl.Datetime("us")).cast(dtype)


# ---------------------------------------------------------------------------
# The audit's two tables
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("where", [MOMENT, FAR], ids=["inside the bounds", "outside them"])
def test_a_key_with_a_zone_meets_a_file_of_keys_without_one_wherever_it_lies(tmp_path, where):
    files, stats = described(tmp_path, [pl.DataFrame({"k": moments(pl.Datetime("us"), MOMENT)})])
    incoming = pl.DataFrame({"k": moments(pl.Datetime("us", "UTC"), where)})

    assert kept(files, stats, incoming) == [0]               # outside: was [], and the write went through


@pytest.mark.parametrize("value", [True, False])
def test_a_truth_value_meets_a_file_of_whole_numbers(tmp_path, value):
    files, stats = described(tmp_path, [pl.DataFrame({"k": [5, 6, 7]})])

    assert kept(files, stats, pl.DataFrame({"k": [value]})) == [0]              # was []


# ---------------------------------------------------------------------------
# What a row without the exact type says
# ---------------------------------------------------------------------------

def test_the_types_a_row_may_stand_for():
    assert _exact_types_a_row_may_be("k", "INT64", "") == ("INT64",)
    assert _exact_types_a_row_may_be("k", "BOOLEAN", "") == ("BOOLEAN",)
    assert _exact_types_a_row_may_be("k", "BYTE_ARRAY", "STRING") == ("BYTE_ARRAY STRING",)
    assert _exact_types_a_row_may_be("k", "INT32", "DATE") == ("INT32 DATE",)
    assert set(_exact_types_a_row_may_be("k", "INT64", "TIMESTAMP")) == {
        f"INT64 TIMESTAMP({unit},{zone})"
        for unit in ("milliseconds", "microseconds", "nanoseconds") for zone in ("utc", "local")}
    assert set(_exact_types_a_row_may_be("k", "INT32", "INT")) == {
        f"INT32 INT({width},{sign})" for width in (8, 16, 32) for sign in ("signed", "unsigned")}
    assert set(_exact_types_a_row_may_be("k", "INT64", "INT")) == {"INT64 INT(64,signed)", "INT64 INT(64,unsigned)"}
    # not known here: the file is left for the join
    assert _exact_types_a_row_may_be("k", "INT64", "DECIMAL") is None
    assert _exact_types_a_row_may_be("k", "INT64", "TIME") is None
    assert _exact_types_a_row_may_be("s.k", "INT64", "") is None, "a field inside a nested column, or a column"
    assert _exact_types_a_row_may_be("k", "SOMETHING", "") is None


KINDS = [pl.Int64, pl.Int32, pl.Int8, pl.UInt16, pl.UInt64, pl.Float64, pl.Boolean, pl.Utf8, pl.Date,
         pl.Datetime("us"), pl.Datetime("ms"), pl.Datetime("ns", "UTC"), pl.Datetime("us", "UTC")]


def a_value(dtype, far: bool) -> pl.Series:
    if dtype == pl.Boolean:
        return pl.Series("k", [far], dtype=dtype)
    if dtype == pl.Utf8:
        return pl.Series("k", ["zzz" if far else "b"], dtype=dtype)
    if dtype == pl.Date or isinstance(dtype, pl.Datetime):
        return pl.Series("k", [FAR if far else MOMENT], dtype=pl.Datetime("us")).cast(dtype)
    return pl.Series("k", [100 if far else 1], dtype=dtype)


@pytest.mark.parametrize("stored", KINDS, ids=str)
@pytest.mark.parametrize("incoming", KINDS, ids=str)
def test_a_file_described_before_is_ruled_out_no_sooner_than_one_described_now(tmp_path, stored, incoming):
    """Whatever the two types: a file the join would refuse is kept for it,
    and no file is ruled out that the exact type would have kept."""
    frames = [pl.DataFrame({"k": a_value(stored, far=False)})]
    files, before = described(tmp_path, frames)
    _same, now = described(tmp_path, frames, before=False)
    far = pl.DataFrame({"k": a_value(incoming, far=True)})

    kept_before, kept_now = kept(files, before, far), kept(files, now, far)

    assert set(kept_now) <= set(kept_before)
    if not _the_join_takes(stored, incoming):
        assert kept_before == [0], "the join would refuse it: the file has to meet the join"


@pytest.mark.parametrize("dtype", [pl.Int64, pl.Utf8, pl.Date, pl.Float64, pl.Boolean], ids=str)
def test_a_column_whose_row_says_all_there_is_is_ruled_out_as_before(tmp_path, dtype):
    files, stats = described(tmp_path, [pl.DataFrame({"k": a_value(dtype, far=False)})])

    assert kept(files, stats, pl.DataFrame({"k": a_value(dtype, far=True)})) == []
    assert kept(files, stats, pl.DataFrame({"k": a_value(dtype, far=False)})) == [0]
    assert not processing._KINDS_TO_LEARN


# ---------------------------------------------------------------------------
# A file that is left for the join is read for this once
# ---------------------------------------------------------------------------

def test_the_frame_the_file_is_read_into_says_what_the_column_is(tmp_path):
    files, stats = described(tmp_path, [pl.DataFrame({"k": moments(pl.Datetime("us"), MOMENT), "v": [1]})])
    far = pl.DataFrame({"k": moments(pl.Datetime("us"), FAR)})

    assert kept(files, stats, far) == [0]                    # a timestamp: with a zone or without, not said
    assert processing._KINDS_TO_LEARN == {files[0]: {"k": ("INT64", "TIMESTAMP")}}

    _learn_kinds_from_a_frame(files[0], pl.read_parquet(files[0]))

    told = "INT64 TIMESTAMP(microseconds,local)"
    assert processing._KINDS_TOLD_BY_THE_SCAN[files[0]] == {"k": told}
    assert processing._KINDS_TO_RECORD[files[0]] == {"k": told} and not processing._KINDS_TO_LEARN
    assert kept(files, stats, far) == []                     # ruled out by its bounds, as a file described now
    assert kept(files, stats, pl.DataFrame({"k": moments(pl.Datetime("us"), MOMENT)})) == [0]
    # and a key the join refuses beside what was told meets the join
    assert kept(files, stats, pl.DataFrame({"k": moments(pl.Datetime("us", "UTC"), FAR)})) == [0]


def test_what_was_told_is_put_into_the_statistics(tmp_path):
    files, stats = described(tmp_path, [pl.DataFrame({"k": moments(pl.Datetime("ms", "UTC"), MOMENT), "v": [1]})])
    kept(files, stats, pl.DataFrame({"k": moments(pl.Datetime("us", "UTC"), FAR)}))
    _learn_kinds_from_a_frame(files[0], pl.read_parquet(files[0]))

    filled = _with_the_kinds_the_scan_told(stats)

    assert dict(zip(filled["column_name"], filled["exact_type"])) == {
        "k": "INT64 TIMESTAMP(milliseconds,utc)", "v": None}
    assert not processing._KINDS_TO_RECORD


@pytest.mark.parametrize("dtype", [
    pl.Datetime("ms"), pl.Datetime("us"), pl.Datetime("ns"), pl.Datetime("ms", "UTC"), pl.Datetime("us", "UTC"),
    pl.Datetime("ns", "Europe/Budapest"), pl.Int8, pl.Int16, pl.UInt8, pl.UInt16, pl.UInt32, pl.UInt64,
], ids=str)
def test_what_a_frame_tells_is_what_the_footer_says(tmp_path, dtype):
    """The text is the one the statistics record from the footer itself."""
    path = str(tmp_path / "one.parquet")
    pl.DataFrame({"k": a_value(dtype, far=False)}).write_parquet(path, statistics=True)
    row = _stats_rows_for_metadata(path, pq.read_metadata(path))[0]

    told = _exact_type_a_frame_tells(row["physical_type"], row["logical_type"], pl.read_parquet(path).schema["k"])

    assert told == row["exact_type"]


def test_what_a_frame_does_not_settle_is_not_told(tmp_path):
    assert _exact_type_a_frame_tells("INT64", "DECIMAL", pl.Decimal(10, 2)) is None
    assert _exact_type_a_frame_tells("INT96", "TIMESTAMP", pl.Datetime("ns")) is None
    assert _exact_type_a_frame_tells("INT64", "TIMESTAMP", pl.Int64) is None
    assert _exact_type_a_frame_tells("INT32", "INT", pl.Int64) is None
    # a frame that does not hold the column leaves it waiting
    files, stats = described(tmp_path, [pl.DataFrame({"k": moments(pl.Datetime("us"), MOMENT), "v": [1]})])
    kept(files, stats, pl.DataFrame({"k": moments(pl.Datetime("us"), FAR)}))
    _learn_kinds_from_a_frame(files[0], pl.DataFrame({"v": [1]}))
    assert processing._KINDS_TO_LEARN == {files[0]: {"k": ("INT64", "TIMESTAMP")}}
    assert not processing._KINDS_TO_RECORD


def test_a_file_described_now_is_asked_as_before(tmp_path):
    files, stats = described(tmp_path, [pl.DataFrame({"k": moments(pl.Datetime("us"), MOMENT)})], before=False)

    assert kept(files, stats, pl.DataFrame({"k": moments(pl.Datetime("us"), FAR)})) == []
    assert kept(files, stats, pl.DataFrame({"k": moments(pl.Datetime("us", "UTC"), FAR)})) == [0]
    assert not processing._KINDS_TO_LEARN

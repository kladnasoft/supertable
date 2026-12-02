"""
The statistics rule a file out of a keyed write only by the bounds of the key
column itself, of the kind the incoming key is.

A keyed write (an upsert, a delete by key) opens the files that can hold one
of its keys.  ``prune_overlapping_files_by_stats`` rules the others out by the
bounds the statistics record for the key columns.  Three things it took for
those bounds were not:

* **A nested field of the same name.**  The statistics name a field inside a
  nested column by its path, and the path of the field ``x`` of a struct ``s``
  is the name of a column ``"s.x"``.  A file that has both has two rows under
  one name, and the bounds of whichever came last were taken for the key's:
  with the struct after the key column, a file holding the key 2 was ruled out
  by the struct's 1000 to 3000.  The upsert left the old row beside the new
  one; the delete deleted nothing and said so.

* **A timestamp the join refuses.**  A date and a timestamp of every unit,
  with a zone or without, are one lane of bounds.  The join that matches the
  rows compares most of them with each other exactly, and refuses a timestamp
  with a zone beside one without.  So a table whose key column is of both
  refuses a keyed write, unless the bounds had ruled the odd file out: the
  same write went through or failed by where its keys happened to lie.

* **A value Python cannot hold.**  Taking the least and the greatest of the
  incoming key column raised for a timestamp in the year 10000, before the
  year 1, or on the last day of 9999 west of UTC, and the write with it.
"""
from __future__ import annotations

import datetime as dt

import polars as pl
import pyarrow.parquet as pq
import pytest

from supertable.processing import (
    STATS_SCHEMA,
    _stats_rows_for_metadata,
    probe_kinds_from_df,
    probe_ranges_from_df,
    prune_overlapping_files_by_stats,
)


def _described(folder, frames, before=()) -> tuple:
    """Files written from *frames*, and the statistics describing them.  The
    files numbered in *before* are described as before the exact type."""
    files, rows = [], []
    for number, frame in enumerate(frames):
        path = str(folder / f"file_{number}.parquet")
        frame.write_parquet(path, statistics=True)
        files.append(path)
        described = _stats_rows_for_metadata(path, pq.read_metadata(path))
        if number in before:
            described = [{**row, "exact_type": None} for row in described]
        rows.extend(described)
    return files, pl.DataFrame(rows, schema=STATS_SCHEMA)


def _kept(files, stats, incoming: pl.DataFrame, keys) -> list:
    probe = probe_ranges_from_df(incoming, keys)
    kept = prune_overlapping_files_by_stats(
        {(path, True, 1000) for path in files}, stats, probe,
        probe_kinds=probe_kinds_from_df(incoming, probe))
    return sorted(files.index(path) for path, _overlap, _size in kept)


# ---------------------------------------------------------------------------
# A nested field of the same name
# ---------------------------------------------------------------------------

def _key_and_struct(struct_first: bool) -> pl.DataFrame:
    key = pl.Series("s.x", [1, 2, 3], dtype=pl.Int64)
    struct = pl.Series("s", [{"x": 1000}, {"x": 2000}, {"x": 3000}])
    columns = [struct, key] if struct_first else [key, struct]
    return pl.DataFrame(columns + [pl.Series("v", ["a", "b", "c"])])


@pytest.mark.parametrize("struct_first", [False, True])
def test_a_key_is_not_ruled_out_by_the_bounds_of_a_structs_field(tmp_path, struct_first):
    """With the struct after the key column, the file holding the key 2 was
    ruled out."""
    files, stats = _described(tmp_path, [_key_and_struct(struct_first), pl.DataFrame({"s.x": [50], "v": ["z"]})])
    assert stats.filter(pl.col("column_name") == "s.x").height == 3, "two rows of one name for the first file"

    assert _kept(files, stats, pl.DataFrame({"s.x": [2]}), ["s.x"]) == [0]
    assert _kept(files, stats, pl.DataFrame({"s.x": [50]}), ["s.x"]) == [1]
    assert _kept(files, stats, pl.DataFrame({"s.x": [2000]}), ["s.x"]) == [], "2000 is in the struct, not in the key"


@pytest.mark.parametrize("struct_first", [False, True])
def test_two_rows_of_one_name_and_nothing_to_tell_them_apart_rule_nothing_out(tmp_path, struct_first):
    """Statistics written before the exact type: which of the two is the
    column is not known, and the file stays a candidate."""
    files, stats = _described(
        tmp_path, [_key_and_struct(struct_first), pl.DataFrame({"s.x": [50], "v": ["z"]})], before={0, 1})

    assert _kept(files, stats, pl.DataFrame({"s.x": [2]}), ["s.x"]) == [0]
    assert _kept(files, stats, pl.DataFrame({"s.x": [777]}), ["s.x"]) == [0], "kept: not known"
    assert _kept(files, stats, pl.DataFrame({"s.x": [50]}), ["s.x"]) == [0, 1]


def test_a_file_that_has_only_the_structs_field_is_not_ruled_out_by_it(tmp_path):
    """It has no column of the key's name at all; the field's bounds say
    nothing about the key."""
    files, stats = _described(tmp_path, [
        pl.DataFrame({"s": [{"x": 1000}], "v": ["a"]}), pl.DataFrame({"s.x": [5], "v": ["b"]})])

    assert _kept(files, stats, pl.DataFrame({"s.x": [5]}), ["s.x"]) == [0, 1]


def test_a_list_and_a_struct_inside_a_struct_are_fields_too(tmp_path):
    frame = pl.DataFrame({
        "l.list.element": pl.Series([1, 2], dtype=pl.Int64), "l": [[100], [200]],
        "a.b.c": pl.Series([1, 2], dtype=pl.Int64), "a": [{"b": {"c": 100}}, {"b": {"c": 200}}],
    })
    files, stats = _described(tmp_path, [frame])

    for key in ("l.list.element", "a.b.c"):
        assert _kept(files, stats, pl.DataFrame({key: [2]}), [key]) == [0], key
        assert _kept(files, stats, pl.DataFrame({key: [150]}), [key]) == [], key


def test_ordinary_keys_are_ruled_out_as_before(tmp_path):
    files, stats = _described(tmp_path, [pl.DataFrame({"k": [1, 2, 3]}), pl.DataFrame({"k": [10, 11]})], before={1})

    assert _kept(files, stats, pl.DataFrame({"k": [2]}), ["k"]) == [0]
    assert _kept(files, stats, pl.DataFrame({"k": [10]}), ["k"]) == [1]
    assert _kept(files, stats, pl.DataFrame({"k": [5]}), ["k"]) == []


# ---------------------------------------------------------------------------
# A timestamp of another kind
# ---------------------------------------------------------------------------

MOMENT = dt.datetime(2024, 1, 1, 12)
FAR = dt.datetime(2030, 1, 1)
KINDS = {
    "us": pl.Datetime("us"), "ns": pl.Datetime("ns"), "ms": pl.Datetime("ms"),
    "us, UTC": pl.Datetime("us", "UTC"), "date": pl.Date,
}


def _of(kind: str, moment: dt.datetime) -> pl.Series:
    return pl.Series("k", [moment.date() if kind == "date" else moment], dtype=KINDS[kind])


def _refused(one: str, other: str) -> bool:
    """What the join does not compare: a zone on one side only, and a date
    beside nanoseconds (whose range does not hold every date)."""
    return ("UTC" in one) != ("UTC" in other) or {one, other} == {"date", "ns"}


@pytest.mark.parametrize("stored, incoming", [
    (a, b) for a in KINDS for b in KINDS if a != b and _refused(a, b)
])
def test_a_file_whose_key_the_join_refuses_stays_a_candidate(tmp_path, stored, incoming):
    """Far outside its bounds, and still not ruled out: the join that follows
    refuses the two kinds, and must be the one to say so."""
    files, stats = _described(tmp_path, [pl.DataFrame({"k": _of(stored, MOMENT)})])

    assert _kept(files, stats, pl.DataFrame({"k": _of(incoming, FAR)}), ["k"]) == [0]


@pytest.mark.parametrize("stored, incoming", [
    (a, b) for a in KINDS for b in KINDS if a != b and not _refused(a, b)
])
def test_a_file_whose_key_the_join_compares_is_ruled_out_by_its_bounds(tmp_path, stored, incoming):
    """Another unit, or a date beside a timestamp without a zone: the join
    compares them exactly, so the bounds say what they say for one kind."""
    midnight = dt.datetime(2024, 1, 1)                         # a moment every one of the kinds can hold
    files, stats = _described(tmp_path, [pl.DataFrame({"k": _of(stored, midnight)})])

    assert _kept(files, stats, pl.DataFrame({"k": _of(incoming, FAR)}), ["k"]) == []
    assert _kept(files, stats, pl.DataFrame({"k": _of(incoming, midnight)}), ["k"]) == [0]


def test_what_the_bounds_take_the_join_to_do_is_what_it_does():
    """Every pair of the kinds: compared (the keys that are equal match) or
    refused, as ``_refused`` says."""
    from supertable.processing import ROWID_COL, identify_deleted_rowids
    for stored in KINDS:
        for incoming in KINDS:
            cache = {"f": pl.DataFrame({"k": _of(stored, dt.datetime(2024, 1, 1)), ROWID_COL: [7]})}
            keys = pl.DataFrame({"k": _of(incoming, dt.datetime(2024, 1, 1))})
            try:
                found = identify_deleted_rowids(keys, [("f", True, 1)], ["k"], file_cache=cache).height
            except pl.exceptions.SchemaError:
                found = "refused"
            assert found == ("refused" if _refused(stored, incoming) else 1), (stored, incoming)


@pytest.mark.parametrize("kind", sorted(KINDS))
def test_a_file_of_the_incoming_kind_is_ruled_out_as_before(tmp_path, kind):
    files, stats = _described(tmp_path, [pl.DataFrame({"k": _of(kind, MOMENT)})])

    assert _kept(files, stats, pl.DataFrame({"k": _of(kind, FAR)}), ["k"]) == []
    assert _kept(files, stats, pl.DataFrame({"k": _of(kind, MOMENT)}), ["k"]) == [0]


def test_a_file_described_before_the_exact_type_is_ruled_out_as_it_was(tmp_path):
    """Its kind is not known; it is taken to be the incoming one, as before."""
    files, stats = _described(tmp_path, [pl.DataFrame({"k": _of("us", MOMENT)})], before={0})

    assert _kept(files, stats, pl.DataFrame({"k": _of("ns", FAR)}), ["k"]) == []


def test_without_the_incoming_kinds_the_lane_alone_decides():
    """A caller that gives none: as before."""
    rows = [{**{key: None for key in STATS_SCHEMA}, "file_path": "f", "row_group_id": 0, "column_name": "k",
             "min_timestamp": MOMENT, "max_timestamp": MOMENT, "stats_available": True,
             "exact_type": "INT64 TIMESTAMP(microseconds,utc)"}]
    stats = pl.DataFrame(rows, schema=STATS_SCHEMA)
    probe = {"k": ("timestamp", FAR, FAR)}

    assert prune_overlapping_files_by_stats({("f", True, 1)}, stats, probe) == set()
    assert prune_overlapping_files_by_stats(
        {("f", True, 1)}, stats, probe, probe_kinds={"k": "INT64 TIMESTAMP(microseconds,local)"}) == {("f", True, 1)}


def test_the_incoming_kinds_are_those_of_the_timestamp_keys():
    frame = pl.DataFrame({"t": _of("ns", MOMENT).alias("t"), "d": [MOMENT.date()], "n": [1], "s": ["x"]})
    probe = probe_ranges_from_df(frame, ["t", "d", "n", "s", "absent"])

    assert probe_kinds_from_df(frame, probe) == {
        "t": "INT64 TIMESTAMP(nanoseconds,local)", "d": "INT32 DATE"}
    assert probe_kinds_from_df(frame, {}) == {} and probe_kinds_from_df(frame, {"n": probe["n"]}) == {}


# ---------------------------------------------------------------------------
# A value Python cannot hold
# ---------------------------------------------------------------------------

def _beyond() -> list:
    year_10000 = 253_402_300_800_000_000                      # microseconds
    return [
        ("a timestamp in the year 10000", pl.Series("k", [year_10000], dtype=pl.Int64).cast(pl.Datetime("us"))),
        ("a date in the year 10000", pl.Series("k", [2_932_897], dtype=pl.Int32).cast(pl.Date)),
        ("a date before the year 1", pl.Series("k", [-800_000], dtype=pl.Int32).cast(pl.Date)),
        ("the last day of 9999, west of UTC", pl.Series(
            "k", [dt.datetime(9999, 12, 31, 23)], dtype=pl.Datetime("us")).dt.replace_time_zone("America/New_York")),
        ("the first day of the year 1, east of UTC", pl.Series(
            "k", [dt.datetime(1, 1, 1)], dtype=pl.Datetime("us")).dt.replace_time_zone("Europe/Budapest")),
        ("milliseconds far in the future", pl.Series("k", [2 ** 62], dtype=pl.Int64).cast(pl.Datetime("ms"))),
        ("the largest microsecond there is", pl.Series("k", [2 ** 63 - 1], dtype=pl.Int64).cast(pl.Datetime("us"))),
    ]


@pytest.mark.parametrize("name, column", _beyond(), ids=[name for name, _column in _beyond()])
def test_a_key_python_cannot_hold_has_no_range_and_raises_nothing(name, column):
    """It raised: ``OverflowError``, ``ValueError``, and for the largest value
    a panic that is not an ``Exception``."""
    frame = pl.DataFrame({"k": column, "other": [1]})

    probe = probe_ranges_from_df(frame, ["k", "other"])

    assert probe["k"] is None, "the column rules nothing out"
    assert probe["other"] == ("bigint", 1, 1), "and the others are what they were"


def test_a_key_python_holds_has_its_range():
    frame = pl.DataFrame({"k": pl.Series([MOMENT, FAR], dtype=pl.Datetime("us", "UTC"))})

    assert probe_ranges_from_df(frame, ["k"]) == {"k": ("timestamp", MOMENT, FAR)}


# ---------------------------------------------------------------------------
# A file whose key the join would refuse is not ruled out before it
# ---------------------------------------------------------------------------
# The join refuses a key of another type than a file's where the two do not
# hold the same kind of value.  Whether the file met the join was decided
# before it: the same write went through where the file's bounds, or another
# key column, happened to rule it out, and failed where they did not.

import decimal

from supertable import processing as proc
from supertable.processing import (
    _the_join_takes,
    _type_of_exact_type,
)


def _kept_knowing_the_types(files, stats, incoming: pl.DataFrame, keys) -> list:
    probe = probe_ranges_from_df(incoming, keys)
    kept = prune_overlapping_files_by_stats(
        {(path, True, 1000) for path in files}, stats, probe,
        probe_kinds=probe_kinds_from_df(incoming, probe),
        incoming_types={key: incoming.schema[key] for key in keys})
    return sorted(files.index(path) for path, _overlap, _size in kept)


@pytest.mark.parametrize("stored, incoming, taken", [
    (pl.Int64, pl.Int8, True), (pl.UInt64, pl.Int64, True), (pl.Float32, pl.Float64, True),
    (pl.Utf8, pl.Categorical, True), (pl.Categorical, pl.Utf8, True), (pl.Null, pl.Int64, True),
    (pl.Date, pl.Datetime("us"), True), (pl.Datetime("ms"), pl.Datetime("ns"), True),
    (pl.Datetime("us", "UTC"), pl.Datetime("ns", "Europe/Budapest"), True),
    (pl.Duration("us"), pl.Int64, True), (pl.Duration("ms"), pl.Duration("us"), True),
    (pl.Int64, pl.Boolean, False), (pl.Boolean, pl.Int64, False), (pl.Int64, pl.Float64, False),
    (pl.Utf8, pl.Int64, False), (pl.Binary, pl.Utf8, False), (pl.Date, pl.Datetime("ns"), False),
    (pl.Datetime("us"), pl.Datetime("us", "UTC"), False), (pl.Decimal(10, 2), pl.Decimal(12, 4), False),
    (pl.Decimal(10, 2), pl.Int64, False), (pl.Duration("us"), pl.Float64, False), (pl.Time, pl.Int64, False),
])
def test_what_the_join_takes_is_asked_of_the_join(stored, incoming, taken):
    assert _the_join_takes(stored, incoming) is taken
    assert _the_join_takes(stored, incoming) is taken, "and remembered"
    assert _the_join_takes(stored, stored) is True


def test_the_type_a_recorded_column_is_read_as(tmp_path):
    """For every kind a file can record: the type its exact type stands for
    is one the join takes beside the type the column was written from."""
    moment = dt.datetime(2024, 1, 1, 12)
    columns = {
        "i8": pl.Series([1], dtype=pl.Int8), "i32": pl.Series([1], dtype=pl.Int32), "i64": pl.Series([1], dtype=pl.Int64),
        "u16": pl.Series([1], dtype=pl.UInt16), "u64": pl.Series([1], dtype=pl.UInt64),
        "f32": pl.Series([1.5], dtype=pl.Float32), "f64": pl.Series([1.5]), "b": pl.Series([True]),
        "s": pl.Series(["x"]), "cat": pl.Series(["x"], dtype=pl.Categorical), "bin": pl.Series([b"x"]),
        "d": pl.Series([dt.date(2024, 1, 1)]), "ms": pl.Series([moment], dtype=pl.Datetime("ms")),
        "ns": pl.Series([moment], dtype=pl.Datetime("ns")), "tz": pl.Series([moment], dtype=pl.Datetime("us", "UTC")),
        "named": pl.Series([moment], dtype=pl.Datetime("ns")).dt.replace_time_zone("Asia/Tokyo"),
        "dec": pl.Series([decimal.Decimal("1.10")], dtype=pl.Decimal(10, 2)),
        "dec38": pl.Series([decimal.Decimal("1.10")], dtype=pl.Decimal(38, 9)),
        "dur": pl.Series([dt.timedelta(microseconds=5)]), "nul": pl.Series([None], dtype=pl.Null),
    }
    path = str(tmp_path / "kinds.parquet")
    pl.DataFrame(columns).write_parquet(path)
    md = pq.read_metadata(path)
    exact = dict(zip([str(md.schema.column(at).path) for at in range(md.num_columns)], proc._exact_types(md)))

    for name, column in columns.items():
        read_as = _type_of_exact_type(exact[name])
        assert read_as is not None, (name, exact[name])
        assert _the_join_takes(read_as, column.dtype), (name, exact[name], read_as)
    assert _type_of_exact_type(exact["tz"]) == pl.Datetime("us", "UTC")
    assert _type_of_exact_type(exact["dec38"]) == pl.Decimal(38, 9)
    assert _type_of_exact_type("FIXED_LEN_BYTE_ARRAY(5) DECIMAL(10,2)") == pl.Decimal(10, 2)
    assert _type_of_exact_type("INT64 TIMESTAMP(microseconds,utc,converted)") == pl.Datetime("us", "UTC")


@pytest.mark.parametrize("exact", [
    "", 'INT64 in ["s","a"]', "INT64 TIME(nanoseconds,local)", "BYTE_ARRAY ENUM", "INT96", "INT32 INT(7,signed)",
    "INT64 TIMESTAMP(seconds,utc)", "something else",
])
def test_a_text_that_is_not_known_is_no_type(exact):
    assert _type_of_exact_type(exact) is None


def test_a_truth_value_is_not_ruled_out_by_the_bounds_of_whole_numbers(tmp_path):
    """True is 1 to the bounds, and the file's whole numbers begin at 5: it
    was ruled out and the write went through; with the file read, the join
    refused it."""
    files, stats = _described(tmp_path, [pl.DataFrame({"k": [5, 6]}), pl.DataFrame({"k": [True, False]})])
    incoming = pl.DataFrame({"k": [True]})

    assert _kept(files, stats, incoming, ["k"]) == [1], "ruled out by its bounds"
    assert _kept_knowing_the_types(files, stats, incoming, ["k"]) == [0, 1]


def test_whole_numbers_of_another_width_are_ruled_out_as_before(tmp_path):
    files, stats = _described(tmp_path, [pl.DataFrame({"k": [5, 6]}), pl.DataFrame({"k": [50, 60]})])

    assert _kept_knowing_the_types(files, stats, pl.DataFrame({"k": pl.Series([50], dtype=pl.Int8)}), ["k"]) == [1]
    assert _kept_knowing_the_types(files, stats, pl.DataFrame({"k": pl.Series([6], dtype=pl.UInt64)}), ["k"]) == [0, 1], (
        "an unsigned 64-bit key has no range here, and rules nothing out")


def test_one_key_column_the_join_would_refuse_keeps_the_file_whatever_the_other_rules_out(tmp_path):
    """A date in the file, nanoseconds incoming: refused.  The second key
    column ruled the file out, and the write went through."""
    stored = pl.DataFrame({"k": [dt.date(2024, 1, 1)], "g": ["a"]})
    files, stats = _described(tmp_path, [stored, stored.with_columns(g=pl.lit("zzz"))])
    incoming = pl.DataFrame({"k": pl.Series([dt.datetime(2024, 1, 1)], dtype=pl.Datetime("ns")), "g": ["zzz"]})

    assert _kept(files, stats, incoming, ["k", "g"]) == [1]
    assert _kept_knowing_the_types(files, stats, incoming, ["k", "g"]) == [0, 1]
    # microseconds beside the date are compared by the join: ruled out as before
    in_microseconds = incoming.with_columns(pl.col("k").dt.cast_time_unit("us"))
    assert _kept_knowing_the_types(files, stats, in_microseconds, ["k", "g"]) == [1]


def test_a_key_column_with_a_null_counts_too(tmp_path):
    """It rules nothing out by itself (a NULL has no range); what it is in
    the file is asked all the same."""
    files, stats = _described(tmp_path, [pl.DataFrame({"k": ["text"], "g": [1]}), pl.DataFrame({"k": ["more"], "g": [9]})])
    incoming = pl.DataFrame({"k": pl.Series([None], dtype=pl.Int64), "g": [9]})

    assert _kept(files, stats, incoming, ["k", "g"]) == [1]
    assert _kept_knowing_the_types(files, stats, incoming, ["k", "g"]) == [0, 1], "text beside whole numbers"


def test_files_described_before_the_exact_type_are_asked_what_their_rows_do_say(tmp_path):
    """A row without the exact type still says the physical type and the
    name of the logical type, and for whole numbers of 64 bits that is all
    there is to say: the join refuses a truth value beside them, so the file
    is left for the join.  It used to be ruled out by its bounds, "nothing
    being known of what its key is exactly", and the write went through
    (``test_a_file_described_before_the_exact_type_meets_the_join.py``)."""
    files, stats = _described(tmp_path, [pl.DataFrame({"k": [5, 6]}), pl.DataFrame({"k": [True, False]})], before={0, 1})

    assert _kept_knowing_the_types(files, stats, pl.DataFrame({"k": [True]}), ["k"]) == [0, 1]
    assert _kept_knowing_the_types(files, stats.drop("exact_type"), pl.DataFrame({"k": [True]}), ["k"]) == [0, 1]
    # whole numbers beside whole numbers: ruled out by the bounds as before
    assert _kept_knowing_the_types(files[:1], stats, pl.DataFrame({"k": [99]}), ["k"]) == []
    assert _kept_knowing_the_types(files[:1], stats, pl.DataFrame({"k": [6]}), ["k"]) == [0]


def _met(files, stats, incoming: pl.DataFrame) -> list:
    """The files that are kept although ``far``, a key column they all hold
    as 1, rules every one of them out: the ones left for the join."""
    return _kept_knowing_the_types(files, stats, incoming.with_columns(far=pl.lit(999, dtype=pl.Int64)),
                                   incoming.columns + ["far"])


def test_which_files_must_meet_the_join(tmp_path):
    frames = [pl.DataFrame({"k": [5], "s": [{"k": "nested text"}], "far": [1]}), pl.DataFrame({"k": ["text"], "far": [1]}),
              pl.DataFrame({"k": [dt.time(1, 2, 3)], "far": [1]}), pl.DataFrame({"other": [1], "far": [1]})]
    files, stats = _described(tmp_path, frames)

    assert _met(files, stats, pl.DataFrame({"k": [5]})) == [1, 2], (
        "text, and a time of day, which is no type known here; not the file whose struct has a text field k, "
        "nor the one without the column")
    assert _met(files, stats, pl.DataFrame({"k": ["text"]})) == [0, 2]
    assert _met(files, stats, pl.DataFrame({"absent": [5]})) == []


def test_a_structs_field_of_the_keys_name_is_not_the_key(tmp_path):
    """A column ``"s.k"`` of whole numbers, and a struct ``s`` whose field
    ``k`` is text: two rows of one name, and only one is the key's."""
    frames = [pl.DataFrame({"s.k": [5], "s": [{"k": "nested text"}], "far": [1]}), pl.DataFrame({"s.k": [50], "far": [1]})]
    files, stats = _described(tmp_path, frames)
    assert stats.filter(pl.col("column_name") == "s.k").height == 3

    assert _met(files, stats, pl.DataFrame({"s.k": [7]})) == []
    assert _met(files, stats, pl.DataFrame({"s.k": ["text"]})) == [0, 1], "the column is whole numbers in both"


def test_when_what_a_file_holds_cannot_be_found_out_it_is_left_for_the_join(tmp_path, monkeypatch):
    files, stats = _described(tmp_path, [pl.DataFrame({"k": [5, 6]}), pl.DataFrame({"k": [50, 60]})])

    def broken(*args, **kwargs):
        raise RuntimeError("no answer")
    monkeypatch.setattr(proc, "_type_of_exact_type", broken)

    assert _kept_knowing_the_types(files, stats, pl.DataFrame({"k": [50]}), ["k"]) == [0, 1]

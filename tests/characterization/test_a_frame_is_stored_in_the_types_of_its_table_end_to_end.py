"""
A frame is stored in types that are read exactly beside the table's files.

A file whose column is of another type than the table's changes what every row
of the table is read as.  One append of a float column rounded the 64-bit ids
of all older rows (D-06), one batch with 'n/a' turned a number column into text
(D-07), a timestamp without a zone beside one with a zone was another moment on
another host (D-08), a list beside a number made the table unreadable (R-04),
and a Float32 rounded whole numbers and decimals to 24 bits (D-21).

The writer now compares the types once (``supertable/column_types.py``): it
stores a column in the table's type where every value fits it, takes what is
read exactly as it is, and refuses the rest before anything is written.

The real writer and reader run over the hermetic fake Redis on LOCAL storage.
"""

from __future__ import annotations

import datetime as dt
import io
import os
import uuid
from decimal import Decimal
from types import SimpleNamespace

import polars as pl
import pyarrow as pa
import pytest

from supertable import column_types, data_writer, processing
from supertable.config import settings as settings_module
from supertable.data_reader import DataReader, Status, engine
from supertable.data_writer import DataWriter
from supertable.simple_table import SimpleTable
from supertable.super_table import SuperTable

ORG = "kladna-soft"
ROLE = "superadmin"
TABLE = "facts"
BIG = 2 ** 53 + 1
NOON = dt.datetime(2024, 7, 1, 12)


@pytest.fixture
def lake():
    name = f"types_{uuid.uuid4().hex[:8]}"
    return SuperTable(name, ORG), DataWriter(super_name=name, organization=ORG)


@pytest.fixture
def unchecked(monkeypatch):
    """The old acceptance, which left the tables that are mixed today."""
    def switch(on):
        object.__setattr__(settings_module.settings, "SUPERTABLE_WRITE_TYPE_CHECK_ENABLED", on)

    before = settings_module.settings.SUPERTABLE_WRITE_TYPE_CHECK_ENABLED
    yield switch
    switch(before)


def _write(lake, data, keys=(), **more):
    return lake[1].write(role_name=ROLE, simple_name=TABLE, data=data, overwrite_columns=list(keys), **more)


def _x(values, dtype=None, start=0):
    return pl.DataFrame({"k": range(start, start + len(values)), "x": pl.Series(values, dtype=dtype)})


def _read(lake, query=f"SELECT k, x FROM {TABLE} ORDER BY k"):
    frame, status, message = DataReader(super_name=lake[0].super_name, organization=ORG, query=query).execute(
        role_name=ROLE, engine=engine.DUCKDB)
    assert status == Status.OK, message
    return frame


def _files(lake):
    snapshot, _path = SimpleTable(lake[0], TABLE).get_simple_table_snapshot()
    return sorted(resource["file"] for resource in snapshot["resources"])


# ---------------------------------------------------------------------------
# Stored in the table's type, or taken as it is: every value is read exactly
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("held, given, read_as", [
    # D-06: what pandas makes of whole numbers with a missing one, both ways round.
    (pl.Series([BIG, 5]), pl.Series([7.0, None]), pl.Int64),
    (pl.Series([0.5]), pl.Series([7, 2 ** 53]), pl.Float64),
    (pl.Series([5, 6]), pl.Series([0.5, float("inf")]), pl.Float64),
    # D-07: a column without a value has no type of its own.
    (pl.Series([BIG]), pl.Series([None, None], dtype=pl.String), pl.Int64),
    (pl.Series([Decimal("1.25")], dtype=pl.Decimal(10, 2)), pl.Series([None], dtype=pl.Null), pl.Decimal(10, 2)),
    (pl.Series([[1]]), pl.Series([None], dtype=pl.String), pl.List(pl.Int64)),
    (pl.Series(["a"]), pl.Series([5]), pl.String),
    # R-04: microseconds hold these nanoseconds, and nanoseconds do not hold the year 9999.
    (pl.Series([dt.datetime(9999, 12, 31)], dtype=pl.Datetime("us")), pl.Series([NOON], dtype=pl.Datetime("ns")),
     pl.Datetime("us")),
    # D-21: 24 bits are too few for whole numbers and for decimals.
    (pl.Series([16777217, 123456789]), pl.Series([1.5], dtype=pl.Float32), pl.Float64),
    (pl.Series([16777217, 123456789]), pl.Series([3.0], dtype=pl.Float32), pl.Int64),
    (pl.Series([Decimal("1234567.89")], dtype=pl.Decimal(12, 2)), pl.Series([0.25], dtype=pl.Float32),
     pl.Decimal(12, 2)),
    # A duration is stored as its count, which says nothing of its unit.
    (pl.Series([dt.timedelta(seconds=1)], dtype=pl.Duration("us")),
     pl.Series([dt.timedelta(seconds=1)], dtype=pl.Duration("ms")), pl.Int64),
])
def test_a_column_that_fits_is_read_with_every_value_as_it_was_given(lake, held, given, read_as):
    _write(lake, _x(held))
    _write(lake, _x(given, start=100))
    got = _read(lake)
    assert got.schema["x"] == read_as
    if isinstance(held.dtype, pl.Duration):
        assert got.get_column("x").to_list() == [1_000_000, 1_000_000]
        return
    wanted = [*held.to_list(), *given.to_list()]
    if read_as == pl.String:
        wanted = [None if value is None else str(value) for value in wanted]
    assert got.get_column("x").to_list() == wanted
    assert len(_files(lake)) == 2


def test_an_id_finds_its_own_row_after_a_float_append(lake):
    _write(lake, _x([BIG - 1, BIG, BIG + 1]))
    _write(lake, _x([7.0, None], start=100))
    assert _read(lake, f"SELECT k FROM {TABLE} WHERE x = {BIG}").rows() == [(1,)]
    assert _read(lake, f"SELECT count(DISTINCT x) FROM {TABLE}").rows() == [(4,)]


@pytest.mark.parametrize("held, given, wanted", [
    ([[1, BIG]], [[2.0, 3.0]], pl.List(pl.Int64)),
    ([{"a": BIG}], [{"a": 4.0}], pl.Struct({"a": pl.Int64})),
])
def test_a_value_inside_a_list_or_a_struct_is_stored_in_the_tables_type(lake, held, given, wanted):
    _write(lake, _x(held))
    _write(lake, _x(given, start=100))
    got = _read(lake)
    assert got.schema["x"] == wanted
    assert got.get_column("x").to_list() == [*held, *given]


# ---------------------------------------------------------------------------
# Refused, naming the column and both types, and nothing is written
# ---------------------------------------------------------------------------

UTC_NOON = pl.Series([NOON]).dt.replace_time_zone("UTC")


@pytest.mark.parametrize("held, given, names", [
    (pl.Series([BIG]), pl.Series([0.5]), ("Float64", "Int64")),                                  # D-06
    (pl.Series([0.5]), pl.Series([BIG]), ("Int64", "Float64")),
    (pl.Series([Decimal("1234567890123456.78")], dtype=pl.Decimal(18, 2)), pl.Series([1 / 3]), ("Float64", "Decimal")),
    (pl.Series([9, 100]), pl.Series(["n/a"]), ("text", "Int64")),                                # D-07
    (pl.Series([NOON]), UTC_NOON, ("with a time zone", "without a time zone")),                  # D-08
    (UTC_NOON, pl.Series([NOON]), ("without a time zone", "with a time zone")),
    (UTC_NOON, pl.Series([NOON.date()]), ("Date", "with a time zone")),
    (pl.Series([1]), pl.Series([[1]]), ("List(Int64)", "Int64")),                                # R-04
    (pl.Series([1]), pl.Series([{"a": 1}]), ("Struct", "Int64")),
    (pl.Series([NOON]), pl.Series([1]), ("Int64", "timestamp")),
    (pl.Series([True]), pl.Series([NOON]), ("timestamp", "Boolean")),
    (pl.Series([NOON.date()]), pl.Series([1]), ("Int64", "Date")),
    (pl.Series([dt.time(1)]), pl.Series([NOON]), ("timestamp", "Time")),
    (pl.Series([b"a"]), pl.Series([1]), ("Int64", "Binary")),
    (pl.Series([b"a"]), pl.Series(["a"]), ("text", "Binary")),
    (pl.Series([Decimal(10) ** 37], dtype=pl.Decimal(38, 0)), pl.Series([Decimal("1.25")], dtype=pl.Decimal(10, 2)),
     ("Decimal(precision=10, scale=2)", "Decimal(precision=38, scale=0)")),
    (pl.Series([NOON], dtype=pl.Datetime("ns")), pl.Series([dt.datetime(9999, 12, 31)], dtype=pl.Datetime("us")),
     ("(us)", "(ns)")),
    (pl.Series([[1]]), pl.Series([["a"]]), ("text", "Int64")),
])
def test_a_column_that_does_not_fit_is_refused_and_nothing_is_written(lake, held, given, names):
    _write(lake, _x(held))
    before = _files(lake), _read(lake).rows()
    with pytest.raises(ValueError) as refused:
        _write(lake, _x(given, start=100))
    told = str(refused.value)
    assert "'x'" in told and f"'{TABLE}'" in told and "SUPERTABLE_WRITE_TYPE_CHECK_ENABLED" in told
    assert all(name in told for name in names), told
    assert (_files(lake), _read(lake).rows()) == before
    # The table lock is free again: a frame that fits is taken.
    _write(lake, _x(held, start=200))


def test_the_setting_takes_every_frame_as_it_is(lake, unchecked):
    unchecked(False)
    _write(lake, _x([9, 100]))
    _write(lake, _x(["n/a"], start=100))
    assert _read(lake).get_column("x").to_list() == ["9", "100", "n/a"]


# ---------------------------------------------------------------------------
# Keyed writes, deletes and tables that are mixed already
# ---------------------------------------------------------------------------

def test_a_write_that_replaces_every_row_of_the_other_type_changes_the_columns_type(lake):
    _write(lake, _x([1, 2, 3]))
    with pytest.raises(ValueError, match="cannot take this frame"):
        _write(lake, _x(["a", "b"]), ["k"])                         # row 2 would stay a number
    assert _read(lake).rows() == [(0, 1), (1, 2), (2, 3)]
    _write(lake, _x(["a", "b", "c"]), ["k"])
    assert _read(lake).rows() == [(0, "a"), (1, "b"), (2, "c")]


@pytest.mark.parametrize("given", [pl.Series(["a", "b"]), pl.Series([[1], [2]])])
def test_replacing_the_rows_of_one_of_two_other_types_is_not_enough(lake, given):
    _write(lake, _x([1, 2], dtype=pl.Int32))
    _write(lake, _x([BIG, 5], start=10))
    with pytest.raises(ValueError, match="cannot take this frame"):
        _write(lake, _x(given), ["k"])                              # rows 10 and 11 would stay numbers
    assert _read(lake).rows() == [(0, 1), (1, 2), (10, BIG), (11, 5)]


def test_a_list_with_as_many_nulls_as_rows_still_holds_its_numbers(lake):
    held = [[BIG, None], [None, 5]]
    _write(lake, _x(held))
    with pytest.raises(ValueError, match="cannot take this frame"):
        _write(lake, _x([[0.5]], start=10))
    assert _read(lake).get_column("x").to_list() == held


def test_a_delete_by_a_float_key_finds_the_whole_numbers(lake):
    _write(lake, _x([BIG - 1, BIG, 7]))
    lake[1].write(role_name=ROLE, simple_name=TABLE, data=pl.DataFrame({"x": [7.0, None]}),
                  overwrite_columns=["x"], delete_only=True)
    assert _read(lake).rows() == [(0, BIG - 1), (1, BIG)]


def test_a_table_that_is_mixed_already_goes_on_taking_both_types(lake, unchecked):
    unchecked(False)
    _write(lake, _x([BIG]))
    _write(lake, _x([0.5], start=100))
    unchecked(True)
    _write(lake, _x([0.25], start=200))
    _write(lake, _x([4], start=300))
    assert _read(lake).get_column("x").to_list() == [float(BIG), 0.5, 0.25, 4.0]


@pytest.mark.parametrize("held, other, given", [
    (pl.Series([NOON]), UTC_NOON, pl.Series([NOON])),
    (pl.Series([dt.date(9999, 12, 31)]), pl.Series([NOON], dtype=pl.Datetime("ns")), pl.Series([dt.date(9999, 1, 1)])),
])
@pytest.mark.parametrize("older", [False, True])
def test_dates_and_timestamps_that_are_mixed_already_go_on_being_taken(lake, unchecked, held, other, given, older):
    unchecked(False)
    _write(lake, _x(held))
    _write(lake, _x(other, start=100))                                  # the schema has this type
    if older:
        _as_an_older_release_left_it(lake)
    unchecked(True)
    _write(lake, _x(given, start=200))
    _write(lake, _x(other, start=300))
    assert len(_read(lake)) == 4


def test_a_batch_of_text_can_be_taken_out_of_a_number_column_again(lake, unchecked):
    unchecked(False)
    _write(lake, _x([9, 100]))
    _write(lake, _x(["n/a", None], start=100))
    unchecked(True)
    assert _read(lake).schema["x"] == pl.String
    lake[1].write(role_name=ROLE, simple_name=TABLE, data=pl.DataFrame({"k": [100]}), overwrite_columns=["k"],
                  delete_only=True)
    lake[1].compact(role_name=ROLE, simple_name=TABLE, small_only=False)
    # What is left of the batch has no value, and so no type.
    assert _read(lake).rows() == [(0, 9), (1, 100), (101, None)]
    assert _read(lake, f"SELECT max(x), sum(x) FROM {TABLE}").rows() == [(100, 109)]
    _write(lake, _x([5], start=200))
    assert _read(lake).schema["x"] == pl.Int64


def _as_an_older_release_left_it(lake):
    """The table described as 3.5.8 did: statistics without the exact type."""
    snapshot, path = SimpleTable(lake[0], TABLE).get_simple_table_snapshot()
    stats = processing.load_stats(snapshot["stats_file"], allow_cache=False)
    described = io.BytesIO()
    stats.drop("exact_type").write_parquet(described)
    lake[0].storage.write_bytes(snapshot["stats_file"], described.getvalue())
    processing._STATS_CACHE.clear()
    processing.forget_stats_derived()
    lake[1].catalog.set_leaf_payload_cas(ORG, lake[0].super_name, TABLE, snapshot, path)


@pytest.mark.parametrize("held, fits, refused", [
    (pl.Series([BIG, 5]), pl.Series([7.0, None]), pl.Series([0.5])),
    (pl.Series([9, 100]), pl.Series([None], dtype=pl.String), pl.Series(["n/a"])),
    (pl.Series([Decimal("1.25")], dtype=pl.Decimal(10, 2)), pl.Series([4]), pl.Series([NOON])),
    (UTC_NOON, UTC_NOON, pl.Series([NOON])),
    (pl.Series([NOON]), pl.Series([NOON.date()]), UTC_NOON),
    (pl.Series([[1]]), pl.Series([[2]]), pl.Series([1])),
])
def test_a_table_of_an_older_release_is_held_to_the_same_rule(lake, held, fits, refused):
    _write(lake, _x(held))
    _as_an_older_release_left_it(lake)
    with pytest.raises(ValueError, match="cannot take this frame"):
        _write(lake, _x(refused, start=50))
    _write(lake, _x(fits, start=100))
    stored = _read(lake).get_column("x").to_list()
    assert stored[:len(held)] == held.to_list()
    assert stored[len(held):] == [
        dt.datetime(2024, 7, 1) if value == NOON.date() else value for value in fits.to_list()]


@pytest.mark.parametrize("one, other", [
    (UTC_NOON, pl.Series([NOON])),
    (UTC_NOON.dt.cast_time_unit("ns"), pl.Series([NOON]).dt.cast_time_unit("ns")),
    (pl.Series([b"a"]), pl.Series(["b"])),
    (pl.Series([[1]]), pl.Series([["a"]])),
    (pl.Series([{"at": NOON}]), pl.DataFrame({"at": UTC_NOON}).to_struct()),
])
@pytest.mark.parametrize("turned", [False, True])
def test_a_mixed_table_of_an_older_release_goes_on_taking_both_types(lake, unchecked, one, other, turned):
    # Its statistics have one name for some types, and its schema is the last frame's.
    one, other = (other, one) if turned else (one, other)
    unchecked(False)
    _write(lake, _x(one))
    _write(lake, _x(other, start=1))
    unchecked(True)
    _as_an_older_release_left_it(lake)
    _write(lake, _x(one, start=2))
    _write(lake, _x(other, start=3))
    assert _read(lake, f"SELECT count(*) FROM {TABLE}").item() == 4


@pytest.mark.parametrize("held, fits, refused", [
    (pl.Series([{"a": 1}]), pl.Series([{"a": 2, "b": "t"}]), pl.Series([{"a": [1]}])),
    (pl.Series([{"a": BIG}]), pl.Series([{"a": 7.0}]), pl.Series([{"a": 0.5}])),
    (pl.Series([[9, 100]]), pl.Series([[5]], dtype=pl.List(pl.Int32)), pl.Series([["n/a"]])),
])
def test_a_nested_column_of_an_older_release_is_held_to_the_same_rule(lake, monkeypatch, held, fits, refused):
    _write(lake, _x(held))
    _as_an_older_release_left_it(lake)
    footers = []
    real = type(lake[0].storage).read_parquet_metadata
    monkeypatch.setattr(type(lake[0].storage), "read_parquet_metadata",
                        lambda storage, path: footers.append(path) or real(storage, path))
    _write(lake, _x(held, start=10))
    assert not footers                              # the schema says this very type
    with pytest.raises(ValueError, match="cannot take this frame"):
        _write(lake, _x(refused, start=50))
    _write(lake, _x(fits, start=100))
    assert _read(lake).height == 3 and len(footers) == 1


@pytest.mark.parametrize("held, refused", [
    (pl.Series([9, 100]), pl.Series(["n/a"])),
    (UTC_NOON, pl.Series([NOON])),
])
def test_an_older_table_whose_last_frame_lacked_the_column_is_held_to_the_same_rule(lake, held, refused):
    _write(lake, _x(held))
    _as_an_older_release_left_it(lake)
    # The schema was the last frame's.
    snapshot, path = SimpleTable(lake[0], TABLE).get_simple_table_snapshot()
    snapshot["schema"] = {name: kind for name, kind in snapshot["schema"].items() if name != "x"}
    lake[1].catalog.set_leaf_payload_cas(ORG, lake[0].super_name, TABLE, snapshot, path)
    before = _files(lake)
    with pytest.raises(ValueError, match="cannot take this frame"):
        _write(lake, _x(refused, start=50))
    assert _files(lake) == before


@pytest.mark.parametrize("given", [
    pl.Series([7]), pl.Series([7.0]), pl.Series([Decimal("7.00")], dtype=pl.Decimal(10, 2)),
    pl.Series([7], dtype=pl.Int128),
])
def test_nothing_is_written_beside_the_raw_bytes_of_an_older_whole_number(lake, monkeypatch, given):
    with monkeypatch.context() as older:
        older.setattr(data_writer, "_wide_whole_numbers_as_decimals", lambda frame: frame)
        _write(lake, _x([5], dtype=pl.Int128))
    before = _files(lake)
    with pytest.raises(ValueError, match="128-bit|cannot take this frame"):
        _write(lake, _x(given, start=100))
    assert _files(lake) == before


# ---------------------------------------------------------------------------
# What the check costs
# ---------------------------------------------------------------------------

def test_an_append_reads_no_data_file_for_the_check(lake, monkeypatch):
    for start in (0, 10, 20):
        _write(lake, _x([BIG + start], start=start))
    read = []
    storage = type(lake[0].storage)
    for method in ("read_bytes", "read_parquet"):
        real = getattr(storage, method, None)
        if real is not None:
            monkeypatch.setattr(storage, method, lambda self, path, *a, _real=real, **k: (
                read.append(str(path)), _real(self, path, *a, **k))[1])
    monkeypatch.setattr(data_writer, "_footer_alone", lambda *a, **k: pytest.fail("a footer was read"))
    _write(lake, _x([7.0], start=100))
    assert [path for path in read if os.sep + "data" + os.sep in path and path.endswith("_data.parquet")] == []


def test_decimals_of_another_scale_are_taken_however_many_files_there_are(lake, monkeypatch):
    # Python's Decimals come with the scale of their batch: DECIMAL(38, 2), then (38, 4).
    monkeypatch.setattr(column_types, "_FOOTERS_MAX_FILES", 2)
    for start in range(4):
        _write(lake, _x([Decimal("10.25")], start=start))
    read, real = [], data_writer._footer_alone
    monkeypatch.setattr(data_writer, "_footer_alone", lambda storage, file: read.append(file) or real(storage, file))
    for start, footers in ((10, 2), (11, 4), (12, 4)):              # a few in one write, and each file once
        _write(lake, _x([Decimal("10.2525")], start=start))
        assert len(read) == len(set(read)) == footers
    assert _read(lake).get_column("x").to_list() == [Decimal("10.25")] * 4 + [Decimal("10.2525")] * 3


def test_a_float_stored_as_the_tables_decimal_reads_no_footer(lake, monkeypatch):
    _write(lake, _x([Decimal("1000.25")], dtype=pl.Decimal(18, 2)))
    monkeypatch.setattr(data_writer, "_footer_alone", lambda *a, **k: pytest.fail("a footer was read"))
    _write(lake, _x([0.5], start=1))
    assert _read(lake).get_column("x").to_list() == [Decimal("1000.25"), Decimal("0.50")]


def test_a_pyarrow_that_cannot_read_the_bounds_of_a_decimal_gets_a_refusal_with_a_reason(lake, monkeypatch):
    """pyarrow 18 raises on them, also inside a list: the write failed with that
    error.  Whether the column holds more digits than a DOUBLE is not known then."""
    held = _x([[Decimal("1.50")]], pl.List(pl.Decimal(18, 2)))
    _write(lake, held)

    class Statistics:
        has_min_max, has_null_count, null_count = True, True, 0

        @property
        def min(self):
            raise pa.ArrowNotImplementedError("Cannot extract statistics for type")

        max = min

    chunk = SimpleNamespace(num_values=1, statistics=Statistics())
    footer = SimpleNamespace(num_row_groups=1, row_group=lambda _: SimpleNamespace(column=lambda _: chunk))
    assert column_types._greatest_of_a_footer(footer, 0) is None
    monkeypatch.setattr(column_types, "_READ_FROM_FOOTERS", {})
    monkeypatch.setattr(column_types, "_greatest_of_a_footer", lambda *_: None)
    with pytest.raises(ValueError, match="could not be excluded. Nothing was written"):
        _write(lake, _x([[2.5]], pl.List(pl.Float64), start=1))
    assert _read(lake).rows() == [(0, [Decimal("1.50")])]


def test_an_arrow_table_is_held_to_the_same_rule(lake):
    _write(lake, pa.table({"k": [1], "x": pa.array([BIG], pa.int64())}))
    with pytest.raises(ValueError, match="cannot take this frame"):
        _write(lake, pa.table({"k": [2], "x": pa.array(["1"], pa.large_string())}))
    _write(lake, pa.table({"k": [2], "x": pa.array([None], pa.null())}))
    assert _read(lake).rows() == [(1, BIG), (2, None)]

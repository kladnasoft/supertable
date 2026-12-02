"""
Whether an incoming row is stale is decided by the files that hold its key,
and exactly.

A write with ``newer_than`` drops an incoming row when the table already
holds a version of its key that is not older.  ``filter_stale_incoming_rows``
put the key and version columns of all candidate files end to end, in a type
"wide enough" for all of them, and compared in that type:

    microseconds beside a file of milliseconds   ->  milliseconds
    nanoseconds beside microseconds              ->  microseconds
    a whole number beside a fraction             ->  a fraction

An incoming row that was newer by less than the coarser unit was then dropped
as stale, and the write reported success.  Which type it was depended on
every candidate file, also on one that holds none of the row's keys: so the
same write kept or dropped the row by what the statistics, or this process's
memory of small files, had ruled out before.

The files are now taken by the types of their key and version columns, each
such group is asked only about the incoming rows it holds the key of, and two
timestamps in different units are compared as the whole numbers they are
stored as.
"""
from __future__ import annotations

import polars as pl
import pytest

from supertable import processing
from supertable.processing import ROWID_COL, _is_newer, filter_stale_incoming_rows
from supertable.storage.local_storage import LocalStorage

T_US = 1_704_110_400_000_000                    # 2024-01-01 12:00:00 in microseconds


def _at(value: int, unit: str, zone=None) -> pl.Series:
    """The instant *value* (counted in *unit* from 1970 in UTC), shown in *zone*."""
    series = pl.Series([value], dtype=pl.Int64).cast(pl.Datetime(unit))
    return series.dt.replace_time_zone("UTC").dt.convert_time_zone(zone) if zone else series


@pytest.fixture
def table(tmp_path, monkeypatch):
    monkeypatch.setattr(processing, "_get_storage", lambda: LocalStorage())
    count = [0]

    def written(*frames) -> list:
        files = []
        for frame in frames:
            count[0] += 1
            path = tmp_path / f"file_{count[0]}.parquet"
            frame.write_parquet(str(path))
            files.append((str(path), True, path.stat().st_size))
        return files
    return written


def _file(k: int, rev: pl.Series, rowid: int = 0) -> pl.DataFrame:
    return pl.DataFrame({"k": [k], "rev": rev, ROWID_COL: [rowid]})


def _kept(incoming: pl.DataFrame, files) -> list:
    return filter_stale_incoming_rows(incoming, files, ["k"], "rev")["k"].to_list()


# ---------------------------------------------------------------------------
# A file that holds none of the keys
# ---------------------------------------------------------------------------

def test_a_file_of_another_unit_that_holds_another_key_changes_nothing(table):
    """Stored: key 1 at T (microseconds).  Incoming: key 1 at T + 500 us,
    newer.  Beside a file of milliseconds holding key 99 it was dropped: both
    became milliseconds, and T + 500 us is T in milliseconds."""
    mine = _file(1, _at(T_US, "us"))
    unrelated = _file(99, _at(T_US // 1000, "ms"), rowid=1)
    incoming = pl.DataFrame({"k": [1], "rev": _at(T_US + 500, "us")})

    assert _kept(incoming, table(mine)) == [1]
    assert _kept(incoming, table(mine, unrelated)) == [1], "it was []"
    assert _kept(incoming, table(unrelated, mine)) == [1]


def test_a_replay_is_stale_with_and_without_the_other_file(table):
    mine = _file(1, _at(T_US, "us"))
    unrelated = _file(99, _at(T_US // 1000, "ms"), rowid=1)
    replay = pl.DataFrame({"k": [1], "rev": _at(T_US, "us")})

    assert _kept(replay, table(mine)) == [] and _kept(replay, table(mine, unrelated)) == []


def test_a_version_that_cannot_be_compared_with_another_keys_does_not_fail_the_write(table):
    """Text versions in a file that holds none of the incoming keys: nothing
    is compared with them."""
    mine = _file(1, pl.Series([5], dtype=pl.Int64))
    unrelated = _file(99, pl.Series(["five"]), rowid=1)

    assert _kept(pl.DataFrame({"k": [1, 2], "rev": [9, 1]}), table(mine, unrelated)) == [1, 2]


def test_every_group_that_holds_the_key_is_asked(table):
    """Key 1 is in two files of two units: stale against either is stale."""
    older = _file(1, _at(T_US, "us"))
    newest = _file(1, _at(T_US * 1000 + 700, "ns"), rowid=1)
    files = table(older, newest)

    assert _kept(pl.DataFrame({"k": [1], "rev": _at(T_US * 1000 + 500, "ns")}), files) == [], "T + 700 ns is there"
    assert _kept(pl.DataFrame({"k": [1], "rev": _at(T_US * 1000 + 900, "ns")}), files) == [1]


def test_the_rows_and_their_order_are_those_of_the_incoming_frame(table):
    files = table(pl.DataFrame({"k": [2, 4], "rev": [5, 5], ROWID_COL: [0, 1]}))
    incoming = pl.DataFrame({"k": [5, 4, 3, 2, 1], "rev": [1, 9, 1, 1, 1], "payload": list("abcde")})

    kept = filter_stale_incoming_rows(incoming, files, ["k"], "rev")

    assert kept.rows() == [(5, 1, "a"), (4, 9, "b"), (3, 1, "c"), (1, 1, "e")]
    assert kept.schema == incoming.schema


def test_an_incoming_row_without_a_version_is_stale_where_the_table_has_one(table):
    """As before: nothing says it is newer."""
    files = table(pl.DataFrame({"k": [1, 2], "rev": [5, None], ROWID_COL: [0, 1]}, schema_overrides={"rev": pl.Int64}))
    incoming = pl.DataFrame({"k": [1, 2, 3], "rev": [None, None, None]}, schema={"k": pl.Int64, "rev": pl.Int64})

    assert _kept(incoming, files) == [2, 3], "the table has no version for 2, and no row for 3"


# ---------------------------------------------------------------------------
# Two units, compared exactly
# ---------------------------------------------------------------------------

UNITS = {"ms": 1, "us": 1_000, "ns": 1_000_000}        # per millisecond


def _cases():
    base_ms = T_US // 1000
    for incoming_unit, existing_unit in [("us", "ms"), ("ns", "us"), ("ns", "ms"), ("ms", "us"), ("us", "ns"), ("ms", "ns")]:
        for base in (base_ms, -base_ms, 0, -1, 1):           # also before 1970
            for incoming_off, existing_off in [(0, 0), (1, 0), (0, 1), (-1, 0), (0, -1), (999, 0), (0, 999)]:
                yield incoming_unit, existing_unit, base, incoming_off, existing_off


@pytest.mark.parametrize("incoming_unit, existing_unit, base, incoming_off, existing_off", list(_cases()))
def test_newer_is_newer_whatever_the_units(incoming_unit, existing_unit, base, incoming_off, existing_off):
    """The offsets are in each side's own unit.  The answer is that of the
    two instants as whole numbers of nanoseconds, in Python."""
    a = base * UNITS[incoming_unit] + incoming_off
    b = base * UNITS[existing_unit] + existing_off
    frame = pl.DataFrame({"a": _at(a, incoming_unit), "b": _at(b, existing_unit)})

    found = frame.select(_is_newer(pl.col("a"), pl.col("b"), frame.schema["a"], frame.schema["b"])).item()

    in_ns = lambda value, unit: value * (1_000_000 // UNITS[unit])
    assert found == (in_ns(a, incoming_unit) > in_ns(b, existing_unit))


def test_the_engines_own_comparison_loses_what_made_it_newer():
    """The premise: T + 500 us against T in milliseconds is not greater to
    the engine.  If this stops being so, the whole numbers are no longer
    needed."""
    frame = pl.DataFrame({"a": _at(T_US + 500, "us"), "b": _at(T_US // 1000, "ms")})

    assert frame.select(pl.col("a") > pl.col("b")).item() is False
    assert frame.select(_is_newer(pl.col("a"), pl.col("b"), frame.schema["a"], frame.schema["b"])).item() is True


def test_zoned_timestamps_of_two_units_too():
    frame = pl.DataFrame({"a": _at(T_US * 1000 + 1, "ns", "UTC"), "b": _at(T_US, "us", "Europe/Budapest")})

    assert frame.select(_is_newer(pl.col("a"), pl.col("b"), frame.schema["a"], frame.schema["b"])).item() is True


def test_one_unit_in_two_zones_is_the_same_instants():
    """``UTC`` against ``Europe/Budapest``: a file stores both as instants."""
    frame = pl.DataFrame({"a": _at(T_US + 1, "us", "UTC"), "b": _at(T_US, "us", "Europe/Budapest"),
                          "c": _at(T_US, "us", "UTC")})
    assert str(frame["b"][0]) != str(frame["c"][0]) and frame["b"].dt.timestamp("us")[0] == T_US

    for incoming, existing, expected in (("a", "b", True), ("b", "a", False), ("c", "b", False), ("b", "c", False)):
        assert frame.select(_is_newer(pl.col(incoming), pl.col(existing),
                                      frame.schema[incoming], frame.schema[existing])).item() is expected


def test_a_zoned_key_in_another_zone_than_the_files(table):
    """The same instant under another zone's name: the join refused the two."""
    files = table(pl.DataFrame({"k": _at(T_US, "us", "Europe/Budapest"), "rev": [5], ROWID_COL: [0]}))
    same_instant = pl.DataFrame({"k": _at(T_US, "us", "UTC"), "rev": [9]})
    another = pl.DataFrame({"k": _at(T_US + 1, "us", "UTC"), "rev": [1]})

    assert filter_stale_incoming_rows(same_instant, files, ["k"], "rev").height == 1
    assert filter_stale_incoming_rows(same_instant.with_columns(rev=pl.lit(5)), files, ["k"], "rev").height == 0
    pairs = processing.delete_pairs_to_list(processing.identify_deleted_rowids(same_instant, files, ["k"]))
    assert pairs == [(files[0][0], 0)]
    assert processing.identify_deleted_rowids(another, files, ["k"]).height == 0
    assert same_instant.schema["k"] == pl.Datetime("us", "UTC"), "the incoming frame is what it was"


def test_values_at_the_ends_of_their_range_do_not_overflow():
    frame = pl.DataFrame({"a": _at(2 ** 63 - 1, "us"), "b": _at(2 ** 63 - 1, "ns")})

    assert frame.select(_is_newer(pl.col("a"), pl.col("b"), frame.schema["a"], frame.schema["b"])).item() is True
    assert frame.select(_is_newer(pl.col("b"), pl.col("a"), frame.schema["b"], frame.schema["a"])).item() is False


def test_one_unit_and_everything_else_is_compared_as_before():
    frame = pl.DataFrame({"a": [2, 1, None], "b": [1, 1, 1]})

    assert frame.select(_is_newer(pl.col("a"), pl.col("b"), pl.Int64, pl.Int64)).to_series().to_list() == [True, False, None]


def test_through_the_filter_with_real_files(table):
    """Stored in microseconds, incoming in nanoseconds (what a pandas
    timestamp is): newer by 500 ns was dropped as stale."""
    files = table(pl.DataFrame({"k": [1, 2], "rev": pl.Series([T_US, T_US], dtype=pl.Int64).cast(pl.Datetime("us")),
                                ROWID_COL: [0, 1]}))
    incoming = pl.DataFrame({
        "k": [1, 2], "rev": pl.Series([T_US * 1000 + 500, T_US * 1000], dtype=pl.Int64).cast(pl.Datetime("ns"))})

    assert _kept(incoming, files) == [1], "key 1 is newer by 500 ns; key 2 is a replay"


# ---------------------------------------------------------------------------
# Keys stored as categories
# ---------------------------------------------------------------------------

def test_a_text_key_matches_a_file_that_stores_it_as_categories(table):
    """A file stores both as text, and the join refused the two."""
    files = table(pl.DataFrame({"k": pl.Series(["a", "b"], dtype=pl.Categorical), "rev": [5, 5], ROWID_COL: [0, 1]}))
    incoming = pl.DataFrame({"k": ["a", "b", "c"], "rev": [9, 1, 1]})

    kept = filter_stale_incoming_rows(incoming, files, ["k"], "rev")
    assert kept["k"].to_list() == ["a", "c"] and kept.schema["k"] == pl.Utf8

    pairs = processing.delete_pairs_to_list(processing.identify_deleted_rowids(kept, files, ["k"]))
    assert pairs == [(files[0][0], 0)]


def test_categories_against_text_the_other_way_round(table):
    files = table(pl.DataFrame({"k": ["a", "b"], ROWID_COL: [0, 1]}))
    incoming = pl.DataFrame({"k": pl.Series(["b", "z"], dtype=pl.Categorical)})

    pairs = processing.delete_pairs_to_list(processing.identify_deleted_rowids(incoming, files, ["k"]))

    assert pairs == [(files[0][0], 1)]


# ---------------------------------------------------------------------------
# Versions of two numeric types
# ---------------------------------------------------------------------------
# The engine compares two numeric types in one that is "wide enough" for
# both, and that one loses what made a version newer: a whole number past
# 2^53 beside a fraction is the nearest fraction, a whole number with a sign
# beside the largest ones without is a fraction too, and two DECIMALs that do
# not fit a common one compare as NULL, which reads as "not newer".  A newer
# row was dropped as stale, and the write reported success.

import datetime as _dt
import decimal as _decimal
import fractions as _fractions
import itertools as _itertools
import math as _math
import random as _random
import struct as _struct

from supertable.processing import VersionNotComparable

_WHOLE = {
    pl.Int8: (-2 ** 7, 2 ** 7 - 1), pl.Int16: (-2 ** 15, 2 ** 15 - 1), pl.Int32: (-2 ** 31, 2 ** 31 - 1),
    pl.Int64: (-2 ** 63, 2 ** 63 - 1), pl.UInt8: (0, 2 ** 8 - 1), pl.UInt16: (0, 2 ** 16 - 1),
    pl.UInt32: (0, 2 ** 32 - 1), pl.UInt64: (0, 2 ** 64 - 1),
}
_NEAR = [0, 1, -1, 2 ** 7, 2 ** 8, 2 ** 15, 2 ** 16, 2 ** 24, 2 ** 31, 2 ** 32, 2 ** 53, 2 ** 62, 2 ** 63, 2 ** 64,
         10 ** 15, 10 ** 18, -2 ** 53, -2 ** 63, -2 ** 31, 17 * 10 ** 17]
_DECIMALS = [(10, 2), (12, 4), (38, 0), (38, 10), (18, 0), (20, 0), (38, 18), (38, 19)]


def _whole_numbers(rng, dtype, n: int) -> list:
    low, high = _WHOLE[dtype]
    out = [low, low + 1, high, high - 1]
    while len(out) < n:
        value = rng.choice(_NEAR) + rng.randint(-3, 3)
        if low <= value <= high:
            out.append(value)
    return out


def _fractions_near(rng, n: int, single: bool = False) -> list:
    out = [float("nan"), float("inf"), float("-inf"), 0.0, -0.0]
    while len(out) < n:
        value = float(rng.choice(_NEAR) + rng.randint(-3, 3)) + rng.choice([0, 0, 0.5, -0.5, 0.25, 1e-9])
        if rng.random() < 0.3:
            value = _math.nextafter(value, rng.choice([_math.inf, -_math.inf]))
        out.append(value)
    if single:
        out = [_struct.unpack("f", _struct.pack("f", v))[0] if _math.isfinite(v) and abs(v) < 3e38 else v for v in out]
    return out


def _decimals_near(rng, precision: int, scale: int, n: int) -> list:
    top = 10 ** precision - 1
    out = [_decimal.Decimal(top).scaleb(-scale), _decimal.Decimal(-top).scaleb(-scale), _decimal.Decimal(0)]
    while len(out) < n:
        unscaled = (rng.choice(_NEAR) * 10 ** scale + rng.randint(-3, 3) * rng.choice([1, 10 ** scale])
                    if rng.random() < 0.8 else rng.randint(-top, top))
        if -top <= unscaled <= top:
            out.append(_decimal.Decimal(unscaled).scaleb(-scale))
    return out


def _in_order(value) -> tuple:
    """A value where the engine puts it: NaN the greatest, then the infinities."""
    if isinstance(value, float):
        if _math.isnan(value):
            return 2, 0
        if _math.isinf(value):
            return (1, 0) if value > 0 else (-1, 0)
    return 0, _fractions.Fraction(value)


def _numeric_kinds() -> dict:
    kinds = {str(dtype): (dtype, lambda rng, n, dtype=dtype: _whole_numbers(rng, dtype, n)) for dtype in _WHOLE}
    kinds["Float64"] = (pl.Float64, lambda rng, n: _fractions_near(rng, n))
    kinds["Float32"] = (pl.Float32, lambda rng, n: _fractions_near(rng, n, single=True))
    for precision, scale in _DECIMALS:
        kinds[f"Decimal({precision},{scale})"] = (
            pl.Decimal(precision, scale),
            lambda rng, n, precision=precision, scale=scale: _decimals_near(rng, precision, scale, n))
    return kinds


def _column(values: list, dtype) -> pl.Series:
    if isinstance(dtype, pl.Decimal):
        return pl.Series([None if v is None else format(v, "f") for v in values], dtype=pl.Utf8).cast(dtype)
    return pl.Series(values, dtype=dtype)


def test_two_numeric_types_are_compared_exactly_or_not_at_all():
    """Every pair of whole numbers, fractions and DECIMALs, on values chosen
    to lie next to each other: the answer is the one whole-number arithmetic
    gives, or the pair is refused."""
    rng = _random.Random(11)
    kinds = _numeric_kinds()
    taken, refused = [], []
    with _decimal.localcontext() as context:
        context.prec = 120
        for one, other in _itertools.product(kinds, kinds):
            (a_type, a_values), (b_type, b_values) = kinds[one], kinds[other]
            a, b = a_values(rng, 90), b_values(rng, 90)
            pairs = ([(x, rng.choice(b)) for x in a] + [(rng.choice(a), y) for y in b]
                     + [(x, y) for x in a[:6] for y in b[:6]] + [(None, b[0]), (a[0], None)])
            try:
                newer = _is_newer(pl.col("a"), pl.col("b"), a_type, b_type, column="rev")
            except VersionNotComparable:
                refused.append((one, other))
                continue
            frame = pl.DataFrame({"a": _column([p[0] for p in pairs], a_type), "b": _column([p[1] for p in pairs], b_type)})
            got = frame.select(newer.alias("newer")).to_series().to_list()
            stored = zip(frame["a"].to_list(), frame["b"].to_list())
            wrong = [(x, y, answer) for (x, y), answer in zip(stored, got)
                     if answer != (None if x is None or y is None else _in_order(x) > _in_order(y))]
            assert not wrong, (one, other, wrong[:3])
            taken.append((one, other))

    whole, fractions = [str(t) for t in _WHOLE], ["Float32", "Float64"]
    for one, other in _itertools.product(whole + fractions, whole + fractions):
        assert (one, other) in taken, "whole numbers and fractions are compared with one another, always"
    assert ("Decimal(10,2)", "Int64") in taken and ("UInt64", "Decimal(38,18)") in taken
    assert ("Decimal(10,2)", "Decimal(12,4)") in taken and ("Decimal(38,10)", "Decimal(18,0)") in taken
    # a DECIMAL beside a fraction, and DECIMALs no common DECIMAL holds
    assert all((d, f) in refused and (f, d) in refused
               for d in kinds if d.startswith("Decimal") for f in fractions)
    assert ("Decimal(38,0)", "Decimal(10,2)") in refused and ("UInt64", "Decimal(38,19)") in refused
    assert ("Decimal(38,19)", "Int64") in taken, "19 digits and 19 more fit 38"


@pytest.mark.parametrize("incoming_type, existing_type, incoming, existing, newer", [
    (pl.Int64, pl.Float64, 2 ** 53 + 1, float(2 ** 53), True),
    (pl.Int64, pl.Float64, 1_700_000_000_000_000_100, 1.7e18, True),
    (pl.Int64, pl.Float64, 1_699_999_999_999_999_900, 1.7e18, False),
    (pl.Float64, pl.Int64, float(2 ** 53), 2 ** 53 + 1, False),
    (pl.Float64, pl.Int64, 2.0 ** 53 + 2, 2 ** 53 + 1, True),
    (pl.Int64, pl.UInt64, 2 ** 53 + 1, 2 ** 53, True),
    (pl.Int64, pl.UInt64, -1, 0, False),
    (pl.UInt64, pl.Int64, 2 ** 64 - 1, 2 ** 63 - 1, True),
    (pl.UInt64, pl.Int64, 0, -1, True),
    (pl.Int64, pl.Float64, 5, float("nan"), False),
    (pl.Float64, pl.Int64, float("nan"), 2 ** 63 - 1, True),
    (pl.Int64, pl.Float64, -2 ** 63, float("-inf"), True),
    (pl.Float32, pl.UInt64, 1.8446744073709552e19, 2 ** 64 - 1, True),
])
def test_what_the_wider_type_lost(incoming_type, existing_type, incoming, existing, newer):
    frame = pl.DataFrame({"a": pl.Series([incoming], dtype=incoming_type), "b": pl.Series([existing], dtype=existing_type)})

    assert frame.select(_is_newer(pl.col("a"), pl.col("b"), incoming_type, existing_type)).item() is newer


def test_the_engines_own_comparison_of_such_types_is_not_exact():
    """What this is for: should the engine come to compare these exactly, the
    code above is no longer needed, and this says so."""
    frame = pl.DataFrame({"a": pl.Series([2 ** 53 + 1], dtype=pl.Int64), "b": pl.Series([float(2 ** 53)]),
                          "c": pl.Series([2 ** 53], dtype=pl.UInt64)})

    assert frame.select(pl.col("a") > pl.col("b")).item() is False
    assert frame.select(pl.col("a") > pl.col("c")).item() is False


def test_a_duration_is_the_whole_number_its_file_stores():
    """A file says of a duration that it holds whole numbers; the unit is a
    note of the writer's beside the schema.  Every read of the table shows
    the numbers, and the scan compares them: so does this, beside whole
    numbers and beside durations counted in another unit."""
    frame = pl.DataFrame({
        "us": pl.Series([_dt.timedelta(microseconds=5500), _dt.timedelta(microseconds=4)], dtype=pl.Duration("us")),
        "ms": pl.Series([_dt.timedelta(milliseconds=5), _dt.timedelta(milliseconds=6)], dtype=pl.Duration("ms")),
        "n": pl.Series([5499, 6], dtype=pl.Int64),
        "u": pl.Series([2 ** 64 - 1, 3], dtype=pl.UInt64),
    })
    us, ms = frame.schema["us"], frame.schema["ms"]

    def newer(a, b) -> list:
        return frame.select(_is_newer(pl.col(a), pl.col(b), frame.schema[a], frame.schema[b])).to_series().to_list()

    assert newer("us", "ms") == [True, False], "5500 beside 5, and 4 beside 6"
    assert newer("ms", "us") == [False, True]
    assert newer("us", "n") == [True, False] and newer("n", "us") == [False, True]
    assert newer("u", "us") == [True, False] and newer("us", "u") == [False, True]
    assert (us, ms) == (pl.Duration("us"), pl.Duration("ms"))


def test_a_date_beside_a_timestamp_is_its_midnight_in_every_unit():
    """Beside nanoseconds the engine gives NULL for a date outside their range: "not newer"."""
    dates = pl.Series([_dt.date(2024, 1, 1), _dt.date(9999, 12, 31), _dt.date(1, 1, 1)])
    for unit in ("ms", "us", "ns"):
        moment = pl.Series([_dt.datetime(2024, 1, 1, 0, 0, 0, 1000)] * 3, dtype=pl.Datetime(unit))
        frame = pl.DataFrame({"d": dates, "t": moment})
        d, t = frame.schema["d"], frame.schema["t"]

        assert frame.select(_is_newer(pl.col("d"), pl.col("t"), d, t)).to_series().to_list() == [False, True, False]
        assert frame.select(_is_newer(pl.col("t"), pl.col("d"), t, d)).to_series().to_list() == [True, False, True]


def test_text_beside_text_stored_as_categories_is_compared_as_text():
    frame = pl.DataFrame({"a": pl.Series(["b", "a"], dtype=pl.Categorical), "b": ["a", "b"]})

    assert frame.select(_is_newer(pl.col("a"), pl.col("b"), frame.schema["a"], pl.Utf8)).to_series().to_list() == [True, False]
    assert frame.select(_is_newer(pl.col("b"), pl.col("a"), pl.Utf8, frame.schema["a"])).to_series().to_list() == [False, True]


@pytest.mark.parametrize("incoming_type, existing_type", [
    (pl.Decimal(10, 2), pl.Float64), (pl.Float32, pl.Decimal(38, 10)),
    (pl.Decimal(38, 0), pl.Decimal(10, 2)), (pl.Decimal(38, 30), pl.Int64),
    (pl.Date, pl.Int64), (pl.Int32, pl.Date), (pl.Duration("us"), pl.Float64), (pl.Time, pl.Int64),
    (pl.Boolean, pl.Int64), (pl.Int8, pl.Boolean), (pl.Binary, pl.Utf8), (pl.Utf8, pl.Int64), (pl.Float64, pl.Utf8),
    (pl.Date, pl.Datetime("us", "UTC")), (pl.Datetime("us", "UTC"), pl.Datetime("us")),
    (pl.Datetime("ns"), pl.Datetime("ms", "Europe/Budapest")), (pl.Duration("us"), pl.Datetime("us")),
    # (An Enum beside text was here.  It is compared as the texts they are, as the scan compares
    #  them: test_a_keyed_write_is_refused_or_carried_out_whichever_way_its_rows_are_found.py.)
    (pl.Enum(["a", "b"]), pl.Enum(["b", "a"])), (pl.Int128, pl.Float64),
    (pl.List(pl.Int64), pl.List(pl.Int32)),
])
def test_what_cannot_be_compared_exactly_is_refused(incoming_type, existing_type):
    """The engine answers most of these, in a type of its choosing or by the
    numbers underneath: a date beside a whole number as the days since 1970."""
    with pytest.raises(VersionNotComparable) as refusal:
        _is_newer(pl.col("a"), pl.col("b"), incoming_type, existing_type, column="rev")

    assert "'rev'" in str(refusal.value)


def test_a_version_of_no_type_is_compared_to_nothing():
    frame = pl.DataFrame({"a": pl.Series([None], dtype=pl.Null), "b": [1]})

    assert frame.select(_is_newer(pl.col("a"), pl.col("b"), pl.Null, pl.Int64)).item() is None
    assert frame.select(_is_newer(pl.col("b"), pl.col("a"), pl.Int64, pl.Null)).item() is None


def test_a_newer_whole_number_replaces_an_older_fraction(table):
    """Versions as nanoseconds since 1970: a fraction in the table, a whole
    number incoming that is newer by 100.  It was dropped as stale."""
    at = 1_700_000_000_000_000_000
    files = table(pl.DataFrame({"k": [1, 2], "rev": [float(at), float(at)], ROWID_COL: [0, 1]}))
    incoming = pl.DataFrame({"k": [1, 2], "rev": pl.Series([at + 100, at - 100], dtype=pl.Int64)})

    assert _kept(incoming, files) == [1]


def test_a_newer_signed_number_replaces_an_older_unsigned_one(table):
    files = table(pl.DataFrame({"k": [1, 2], "rev": pl.Series([2 ** 53, 2 ** 53], dtype=pl.UInt64), ROWID_COL: [0, 1]}))
    incoming = pl.DataFrame({"k": [1, 2], "rev": pl.Series([2 ** 53 + 1, 2 ** 53], dtype=pl.Int64)})

    assert _kept(incoming, files) == [1]


def test_a_duration_beside_one_in_another_unit_is_newer_by_its_number(table):
    files = table(_file(1, pl.Series([_dt.timedelta(milliseconds=5)], dtype=pl.Duration("ms"))))
    incoming = pl.DataFrame({"k": [1], "rev": pl.Series([_dt.timedelta(microseconds=5500)], dtype=pl.Duration("us"))})

    assert _kept(incoming, files) == [1], "5500 beside 5"
    assert _kept(pl.DataFrame({"k": [1], "rev": pl.Series([5], dtype=pl.Int64)}), files) == [], "5 beside 5"
    assert _kept(pl.DataFrame({"k": [1], "rev": pl.Series([6], dtype=pl.Int64)}), files) == [1]


def test_a_write_whose_version_cannot_be_compared_with_the_tables_is_refused(table):
    """A DECIMAL in the table, a fraction incoming, the key in the table."""
    files = table(_file(1, pl.Series([_decimal.Decimal("5.50")], dtype=pl.Decimal(10, 2))))

    with pytest.raises(VersionNotComparable):
        _kept(pl.DataFrame({"k": [1], "rev": [5.75]}), files)
    assert _kept(pl.DataFrame({"k": [2], "rev": [5.75]}), files) == [2], "the key is not there: nothing to compare"


def test_a_key_the_join_refuses_is_what_the_write_is_refused_for_whichever_file_comes_first(table):
    """One file holds the key as text, another the version as text; the
    files come in no order.  The key is named in both orders: it used to be
    whichever of the two the first file met gave."""
    key_as_text = pl.DataFrame({"k": ["1"], "rev": [5], ROWID_COL: [0]})
    version_as_text = pl.DataFrame({"k": [1], "rev": ["five"], ROWID_COL: [1]})
    incoming = pl.DataFrame({"k": [1], "rev": [9]})

    for frames in ([key_as_text, version_as_text], [version_as_text, key_as_text]):
        with pytest.raises(pl.exceptions.SchemaError):
            filter_stale_incoming_rows(incoming, table(*frames), ["k"], "rev")
    with pytest.raises(VersionNotComparable):
        filter_stale_incoming_rows(incoming, table(version_as_text), ["k"], "rev")

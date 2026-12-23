"""
Each end of a timestamp range is padded with the offsets of its own date.

The statistics hold timestamps as instants in UTC.  A timestamp written
without a zone is an instant only in the session's zone, so before a bound
is compared with the statistics it is widened by the offsets that zone uses
(``processing._widen_naive_timestamp_bounds``; see
``test_prune_timezone_soundness`` for why).

Both ends of a range were widened by the offsets the zone uses around the
LOWER end.  A zone's offsets are not the same in every year:

    TZ America/Santiago: -3 all through 2015 (no winter time that year),
                         -4 in the winter of 2023

    seen BETWEEN '2015-06-01 00:00:00' AND '2023-07-01 00:00:00'
      the engine's upper end        2023-07-01 04:00:00 UTC
      the bound handed to pruning   2023-07-01 03:00:00 UTC

A file whose rows all lie in that last hour was ruled out, and a pruned read
lost them; a full scan did not.  So America/Los_Angeles with a lower end in
1974 (daylight time all year) and America/Caracas across December 2007.

Held here on the bounds themselves, against what the zone database says of
each end; ``tests/characterization`` reads such a table with the reader.
"""
from __future__ import annotations

import random
from datetime import datetime, timedelta, timezone
import duckdb
import pytest
import duckdb

from supertable.processing import (
    _widen_naive_timestamp_bounds,
    reset_session_timezone,
    set_session_timezone,
)


@pytest.fixture(autouse=True)
def _each_test_names_its_zone():
    reset_session_timezone()
    yield
    reset_session_timezone()


_ENGINE = duckdb.connect()


def instants_of(wall: datetime, zone: str):
    """The UTC instant(s) DuckDB itself reads for this wall time.

    The engine's timezone database can differ from the host's for future
    dates (Africa/Casablanca in 2032 is one observed example), so the pruning
    oracle must be the engine, not Python's zoneinfo.
    """
    out = []
    for _fold in (0, 1):
        instant = _ENGINE.execute(
            "SELECT timezone(?::VARCHAR, ?::TIMESTAMP)", [zone, wall],
        ).fetchone()[0]
        instant = instant.replace(tzinfo=None)
        if instant not in out:
            out.append(instant)
    return out


#: zone -> (lower end, upper end, what the upper end was short by)
REPORTED = {
    "America/Santiago": (datetime(2015, 6, 1), datetime(2023, 7, 1), timedelta(hours=1)),
    "America/Los_Angeles": (datetime(1974, 3, 1), datetime(2024, 1, 15), timedelta(hours=1)),
    "America/Caracas": (datetime(2006, 1, 1), datetime(2010, 6, 1), timedelta(minutes=30)),
}


@pytest.mark.parametrize("zone", sorted(REPORTED))
def test_the_upper_end_reaches_the_instant_the_engine_compares_with(zone):
    lower, upper, was_short_by = REPORTED[zone]
    set_session_timezone(zone)
    lo, hi = _widen_naive_timestamp_bounds(lower, upper)
    engine_upper = max(instants_of(upper, zone))
    assert hi >= engine_upper
    assert lo <= min(instants_of(lower, zone))
    # what it was: the offsets of the lower end's year, on both ends
    as_it_was = upper + (hi - upper) - was_short_by
    assert as_it_was < engine_upper


def test_the_reported_bound():
    set_session_timezone("America/Santiago")
    lo, hi = _widen_naive_timestamp_bounds(datetime(2015, 6, 1), datetime(2023, 7, 1))
    assert (lo, hi) == (datetime(2015, 6, 1), datetime(2023, 7, 1, 4))      # hi was 03:00


@pytest.mark.parametrize("zone", [
    "America/Santiago", "America/Los_Angeles", "America/Caracas", "America/Sao_Paulo",
    "Europe/Budapest", "Europe/Moscow", "Asia/Kolkata", "Asia/Tokyo", "Australia/Lord_Howe",
    "Pacific/Apia", "Africa/Casablanca", "UTC",
])
def test_a_range_covers_both_its_ends_wherever_they_lie(zone):
    """Ends drawn over eighty years, the two of a range years apart: each
    bound reaches every instant its end can be in the zone, and a column
    without a zone (the same text read as it is)."""
    set_session_timezone(zone)
    rng = random.Random(zone)
    first = datetime(1960, 1, 1)
    for _ in range(4000):
        lower = first + timedelta(minutes=rng.randrange(80 * 365 * 24 * 60))
        upper = lower + timedelta(minutes=rng.randrange(40 * 365 * 24 * 60))
        lo, hi = _widen_naive_timestamp_bounds(lower, upper)
        assert lo <= min(instants_of(lower, zone) + [lower]), (zone, lower, lo)
        assert hi >= max(instants_of(upper, zone) + [upper]), (zone, upper, hi)


@pytest.mark.parametrize("zone, lower, upper, pads", [
    # (hours taken off the lower end, hours added to the upper end)
    ("Europe/Budapest", datetime(2024, 1, 10), datetime(2024, 7, 10), (2, 1)),
    ("Asia/Tokyo", datetime(2001, 5, 5), datetime(2024, 5, 5), (9, 0)),
    ("America/New_York", datetime(2024, 1, 10), datetime(2024, 7, 10), (1, 5)),
    ("UTC", datetime(1999, 1, 1), datetime(2024, 1, 1), (0, 0)),
    # 1974: no summer time in Hungary, so the lower end moves by one hour only
    ("Europe/Budapest", datetime(1974, 3, 1), datetime(2024, 1, 15), (1, 1)),
])
def test_a_range_within_one_set_of_offsets_is_padded_as_it_was(zone, lower, upper, pads):
    set_session_timezone(zone)
    lo, hi = _widen_naive_timestamp_bounds(lower, upper)
    assert (lower - lo, hi - upper) == (timedelta(hours=pads[0]), timedelta(hours=pads[1]))


def test_one_end_alone_is_padded_as_it_was():
    set_session_timezone("America/Santiago")
    assert _widen_naive_timestamp_bounds(None, datetime(2023, 7, 1)) == (None, datetime(2023, 7, 1, 4))
    assert _widen_naive_timestamp_bounds(datetime(2015, 6, 1), None) == (datetime(2015, 6, 1), None)


def test_an_end_with_a_zone_is_left_alone_and_the_other_is_padded_by_its_own_date():
    set_session_timezone("America/Santiago")
    aware = datetime(2015, 6, 1, tzinfo=timezone.utc)
    lo, hi = _widen_naive_timestamp_bounds(aware, datetime(2023, 7, 1))
    assert lo is aware
    assert hi == datetime(2023, 7, 1, 4)


def test_without_a_zone_from_the_engine_both_ends_cover_every_zone():
    lo, hi = _widen_naive_timestamp_bounds(datetime(2015, 6, 1), datetime(2023, 7, 1))
    assert (lo, hi) == (datetime(2015, 5, 31, 10), datetime(2023, 7, 1, 12))

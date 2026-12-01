"""
A timestamp range whose two ends lie in years of other offsets loses no row.

``supertable/tests/test_each_end_of_a_range_is_padded_with_its_own_dates_offsets.py``
says what was wrong: both ends of a range written without a zone were moved
by the offsets the session's zone uses around the LOWER end, and a zone's
offsets change over the years.  In America/Santiago, with the lower end in
2015 (-3 all year) and the upper end in a winter (-4), the upper bound
handed to pruning was an hour short of the instant the engine compares with,
and a file whose rows all lie in that hour was ruled out.

Here the real writer makes such a table and the real reader reads it with
the engine in the zone (``engine_zone``): three files, the second holding
the last minutes before the upper end.  A pruned read returned the two rows
of the first file where six are in the range.
"""
from __future__ import annotations

import uuid
from datetime import datetime, timedelta

import polars as pl
import pytest

from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.super_table import SuperTable
from tests.characterization.engine_zone import engine_in, the_engine_is_given_back  # noqa: F401
from tests.characterization.raw_files_oracle import ORG

ADMIN = "superadmin"

pytestmark = pytest.mark.usefixtures("the_engine_is_given_back")

#: zone -> (lower end, upper end, the upper end as an instant in UTC, what the bound was short by)
CASES = {
    "America/Santiago": ("2015-06-01 00:00:00", "2023-07-01 00:00:00", datetime(2023, 7, 1, 4, 0), timedelta(hours=1)),
    "America/Los_Angeles": ("1974-03-01 00:00:00", "2024-01-15 00:00:00", datetime(2024, 1, 15, 8, 0), timedelta(hours=1)),
    "America/Caracas": ("2006-01-01 00:00:00", "2010-06-01 00:00:00", datetime(2010, 6, 1, 4, 30), timedelta(minutes=30)),
    # zones where both ends were padded enough already
    "Europe/Budapest": ("1974-03-01 00:00:00", "2024-01-15 00:00:00", datetime(2024, 1, 14, 23, 0), timedelta(hours=1)),
    "UTC": ("1974-03-01 00:00:00", "2024-01-15 00:00:00", datetime(2024, 1, 15, 0, 0), timedelta(hours=1)),
}


def lake(upper_instant: datetime, gap: timedelta) -> str:
    """``ev``: three files.  Ids 0-1 well inside the range, 2-5 in the last
    *gap* before the upper end (5 is the upper end itself), 6-7 after it."""
    sup = f"range_{uuid.uuid4().hex[:10]}"
    SuperTable(sup, ORG)
    writer = DataWriter(super_name=sup, organization=ORG)
    files = [
        [upper_instant - timedelta(days=400), upper_instant - timedelta(days=300)],
        [upper_instant - gap * 0.8, upper_instant - gap * 0.4, upper_instant - timedelta(minutes=5), upper_instant],
        [upper_instant + timedelta(minutes=1), upper_instant + timedelta(days=2)],
    ]
    first = 0
    for moments in files:
        writer.write(role_name=ADMIN, simple_name="ev", overwrite_columns=[], data=pl.DataFrame([
            pl.Series("id", list(range(first, first + len(moments))), dtype=pl.Int64),
            pl.Series("seen", moments, dtype=pl.Datetime("us")).dt.replace_time_zone("UTC"),
        ]))
        first += len(moments)
    return sup


def ids(sup, sql, **how):
    frame, status, message = DataReader(super_name=sup, organization=ORG, query=sql).execute(
        role_name=ADMIN, engine=engine.DUCKDB, **how)
    assert str(status).endswith("OK"), f"{message} :: {sql}"
    return sorted(frame.get_column("id").to_list())


@pytest.mark.parametrize("zone", list(CASES))
def test_the_rows_just_before_the_upper_end_are_returned(monkeypatch, zone):
    lower, upper, upper_instant, gap = CASES[zone]
    sup = lake(upper_instant, gap)
    engine_in(monkeypatch, zone)
    # A process's first read is pruned for every zone there is; the engine
    # says which one it reads in as it answers that read.
    assert ids(sup, "SELECT id FROM ev") == list(range(8))
    in_range = [0, 1, 2, 3, 4, 5]
    for sql in (
        f"SELECT id FROM ev WHERE seen BETWEEN '{lower}' AND '{upper}'",
        f"SELECT id FROM ev WHERE seen >= TIMESTAMP '{lower}' AND seen <= TIMESTAMP '{upper}'",
        f"SELECT id FROM ev WHERE seen >= '{lower}' AND seen <= '{upper}'",
        f"SELECT id FROM ev WHERE seen <= '{upper}'",
    ):
        assert ids(sup, sql, fullscan=True) == in_range, sql
        assert ids(sup, sql) == in_range, sql                       # was [0, 1] in the first three zones
    before = f"SELECT id FROM ev WHERE seen > '{lower}' AND seen < '{upper}'"
    assert ids(sup, before) == ids(sup, before, fullscan=True) == [0, 1, 2, 3, 4]


def test_files_past_the_upper_end_are_still_ruled_out(monkeypatch):
    """The bound is moved to the engine's instant and no further: a read up
    to the upper end does not open the file after it."""
    lower, upper, upper_instant, gap = CASES["America/Santiago"]
    sup = lake(upper_instant, gap)
    engine_in(monkeypatch, "America/Santiago")
    ids(sup, "SELECT id FROM ev")
    reader = DataReader(super_name=sup, organization=ORG,
                        query=f"SELECT id FROM ev WHERE seen BETWEEN '{lower}' AND '2023-06-30 23:00:00'")
    frame, status, message = reader.execute(role_name=ADMIN, engine=engine.DUCKDB)
    assert str(status).endswith("OK"), message
    assert sorted(frame.get_column("id").to_list()) == [0, 1]
    stats = {key: value for stat in reader.plan_stats.stats for key, value in stat.items()}
    assert (stats["FILES_BEFORE_PRUNE"], stats["FILES_KEPT"]) == (3, 1)

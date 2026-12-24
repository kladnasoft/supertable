"""
The range of a zoned timestamp key is taken from the instants the column
stores, whatever tz database is installed.

The range came through a Python datetime: its wall time from the zone rules
compiled into polars, its offset from the installed tz database.  Where the
two differ for the zone (a country that changed its rules, a database newer or
older than polars) the range was an hour off, the file that holds the key was
ruled out, an upsert left the old row beside the new one and a delete deleted
nothing.  Here the installed database is given a zone of its own making.
"""
from __future__ import annotations

import datetime as dt
import struct
import uuid
import zoneinfo

import polars as pl
import pytest

import supertable.processing as processing
from supertable.data_writer import DataWriter
from supertable.super_table import SuperTable

ORG = "kladna-soft"
ROLE = "superadmin"
ZONE = "Pacific/Tongatapu"
NOON = dt.datetime(2026, 12, 23, 12)


@pytest.fixture
def another_tz_database(tmp_path):
    """One in which the zone is seven hours west of UTC (polars has it east)."""
    file = tmp_path / ZONE
    file.parent.mkdir(parents=True)
    file.write_bytes(b"TZif" + b"\0" * 16 + struct.pack(">6l", 0, 0, 0, 0, 1, 4)
                     + struct.pack(">lbb", -7 * 3600, 0, 0) + b"XYZ\0")
    before = zoneinfo.TZPATH
    zoneinfo.reset_tzpath(to=[str(tmp_path)])
    zoneinfo.ZoneInfo.clear_cache(only_keys=[ZONE])
    try:
        yield
    finally:
        zoneinfo.reset_tzpath(to=before)
        zoneinfo.ZoneInfo.clear_cache(only_keys=[ZONE])


def _keys(unit: str = "us") -> pl.Series:
    at = pl.Series("at", [NOON + dt.timedelta(minutes=i) for i in range(3)], dtype=pl.Datetime(unit))
    return at.dt.replace_time_zone("UTC").dt.convert_time_zone(ZONE)


@pytest.mark.parametrize("unit", ["us", "ms", "ns"])
def test_the_range_is_the_one_a_file_written_from_the_frame_records(another_tz_database, unit):
    probe = processing.probe_ranges_from_df(pl.DataFrame({"at": _keys(unit)}), ["at"])
    assert probe["at"] == ("timestamp", NOON, NOON + dt.timedelta(minutes=2))


@pytest.mark.parametrize("keys", [["at"], ["device", "at"]])
def test_a_keyed_write_finds_the_rows_it_wrote(another_tz_database, hermetic_fakeredis, keys):
    sup = f"zoned_{uuid.uuid4().hex[:10]}"
    SuperTable(sup, ORG)
    writer = DataWriter(super_name=sup, organization=ORG)

    def write(frame, **options):
        return tuple(writer.write(role_name=ROLE, simple_name="t", data=frame, overwrite_columns=keys, **options))[2:]

    frame = pl.DataFrame({"at": _keys(), "device": [1, 1, 1], "v": [1, 2, 3]})
    assert write(frame) == (3, 0)
    assert write(frame) == (3, 3)
    assert write(frame.select(keys), delete_only=True) == (0, 3)

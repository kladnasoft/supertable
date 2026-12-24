"""
A pruned read finds the rows of an IN list of dates however they are written.

``supertable/tests/test_a_list_of_date_texts_is_bounded_by_its_moments.py``
says what was wrong: the files to read were chosen by the least and the
greatest text of the list, and ``day IN ('2025-9-30', '2025-10-1')`` returned
nothing.  Here the real writer makes a table with a file a day and the real
reader reads it, in the zone the test names.
"""
from __future__ import annotations

import datetime as dt
import uuid

import polars as pl
import pytest

from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.super_table import SuperTable
from tests.characterization.engine_zone import engine_in, the_engine_is_given_back  # noqa: F401
from tests.characterization.raw_files_oracle import ORG

ADMIN = "superadmin"
UTC = dt.timezone.utc
DAYS = [dt.date(2025, 9, 26) + dt.timedelta(days=n) for n in range(8)]

pytestmark = pytest.mark.usefixtures("the_engine_is_given_back")


def lake_of_days() -> str:
    sup = f"days_{uuid.uuid4().hex[:10]}"
    SuperTable(sup, ORG)
    writer = DataWriter(super_name=sup, organization=ORG)
    for n, day in enumerate(DAYS):
        noon = dt.datetime(day.year, day.month, day.day, 12)
        writer.write(ADMIN, "ev", pl.DataFrame({
            "id": [n], "d": [day], "ts": [noon], "tz": [noon.replace(tzinfo=UTC)], "s": [f"{day:%Y}-{day.month}-{day.day}"],
        }), [])
    return sup


def ids(sup, where, **how):
    frame, status, message = DataReader(super_name=sup, organization=ORG, query=f"SELECT id FROM ev WHERE {where}") \
        .execute(role_name=ADMIN, engine=engine.DUCKDB, **how)
    assert str(status).endswith("OK"), f"{message} :: {where}"
    return sorted(frame.get_column("id").to_list())


@pytest.mark.parametrize("zone", ["UTC", "Europe/Budapest", "America/Los_Angeles"])
def test_every_way_to_write_the_days(monkeypatch, zone):
    engine_in(monkeypatch, zone)
    sup = lake_of_days()
    ids(sup, "id = 0")                                   # the engine has said which zone it is in
    for where, expected in [
        ("d IN ('2025-9-30', '2025-10-1')", [4, 5]),
        ("d IN ('2025-10-1', '2025-09-30', '2025-9-29')", [3, 4, 5]),
        ("d IN ('2025-9-30', '2025/10/1')", [4, 5]),
        ("ts IN ('2025-9-30 12:00:00', '2025-10-1 12:00:00')", [4, 5]),
        ("ts IN ('2025-09-28T12:00:00', '2025-09-28 13:00:00', '2025-10-2 12:00')", [2, 6]),
        ("tz IN ('2025-9-30 12:00:00Z', '2025-10-1 12:00:00Z')", [4, 5]),
        ("tz IN ('2025-09-30T12:00:00Z', '2025-09-30 12:00:00Z', '2025-10-01 07:00:00-05')", [4, 5]),
        ("s IN ('2025-9-30', '2025-10-1')", [4, 5]),
        ("d IN ('2025-9-30', '2025-10-1') AND d >= '2025-10-1'", [5]),
    ]:
        assert ids(sup, where) == expected, where
        assert ids(sup, where, fullscan=True) == expected, where

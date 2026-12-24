"""
Under a role with a row filter a DATE is compared with a value that has a
zone as it is without one.

The rows a role is shown are a table of the read, and a table has each
column's least and greatest value as a file has.  DuckDB decides a comparison
of a DATE column with a value that has a zone from those, with midnight taken
in UTC.  The files were shown in a way that keeps it from doing so, and the
role's table was not: at the least and the greatest day the role sees, rows
were lost, or shown where the comparison does not hold.
"""
from __future__ import annotations

import datetime as dt
import operator
import uuid
from zoneinfo import ZoneInfo

import polars as pl
import pytest

from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.rbac.role_manager import RoleManager
from supertable.super_table import SuperTable
from tests.characterization.engine_zone import engine_in, the_engine_is_given_back  # noqa: F401
from tests.characterization.raw_files_oracle import ORG

ADMIN = "superadmin"
OPS = {"=": operator.eq, "<>": operator.ne, "<": operator.lt, "<=": operator.le, ">": operator.gt, ">=": operator.ge}
DAYS = [dt.date(2024, 3, 1) + dt.timedelta(days=at) for at in range(6)]
SEEN = [1, 3, 5]


@pytest.mark.parametrize("zone", ["America/New_York", "Asia/Tokyo", "UTC"])
@pytest.mark.parametrize("fullscan", [False, True])
def test_the_first_and_the_last_day_a_role_sees(monkeypatch, the_engine_is_given_back, zone, fullscan):  # noqa: F811
    engine_in(monkeypatch, zone)
    sup = f"roledate_{uuid.uuid4().hex[:10]}"
    SuperTable(sup, ORG)
    midnights = [dt.datetime.combine(day, dt.time(), ZoneInfo(zone)) for day in DAYS]
    DataWriter(super_name=sup, organization=ORG).write(
        role_name=ADMIN, simple_name="t", overwrite_columns=["id"], data=pl.DataFrame({
            "id": range(6), "day": DAYS, "region": ["us", "eu"] * 3}))
    RoleManager(super_name=sup, organization=ORG, actor_role_name=ADMIN).create_role({
        "role": "reader", "role_name": "eu", "tables": {"t": {"columns": ["*"], "filters": {
            "region": {"operation": "=", "type": "value", "value": "eu"}}}}})
    for role, ids in (("eu", SEEN), (ADMIN, range(6))):
        for at in (ids[0], ids[-1]):
            for written, holds in OPS.items():
                sql = f"SELECT id FROM t WHERE day {written} TIMESTAMPTZ '{midnights[at].isoformat()}' ORDER BY id"
                frame, status, message = DataReader(sup, ORG, sql).execute(
                    role_name=role, engine=engine.DUCKDB, fullscan=fullscan)
                assert str(status).endswith("OK"), message
                assert frame["id"].to_list() == [
                    other for other in ids if holds(midnights[other], midnights[at])], (role, sql)

"""
A DATE compared with a zoned value inside a legacy column outside UTC, through
the public reader.

Until a5c33c3 a frame could hold a user column spelled ``__ROWID__`` or
``__TIMESTAMP__``; a read shows it as ``__ROWID___1``.  A comparison of a DATE
with a zoned timestamp is the date's midnight in the session's zone, and the
reader keeps DuckDB from deciding it by the file's bounds with the date's
midnight in UTC where it knows that a column with a zone is read.  The
statistics of such files (3.5.9 recorded no exact type) name a struct's field
or a list's element by its leaf alone, and neither of the reader's guards
took the suffixed name for the column:

    Europe/Budapest, __ROWID__ STRUCT(t TIMESTAMPTZ), one row a file at
    22:30, 23:00 and 23:30 UTC on 2024-03-30 (local midnight at 23:00)
    z."__ROWID___1".t = DATE '2024-03-31'   through a derived table: []

``supertable/engine/tests/test_the_date_guards_see_a_zoned_value_inside_a_legacy_column.py``
asks the function the guards share.
"""
from __future__ import annotations

import datetime as dt
import uuid
from zoneinfo import ZoneInfo

import polars as pl
import pytest

import supertable.processing as processing
from supertable.data_reader import DataReader, engine, query_sql
from supertable.data_writer import DataWriter
from supertable.super_table import SuperTable
from tests.characterization.engine_zone import engine_in, the_engine_is_given_back  # noqa: F401
from tests.characterization.raw_files_oracle import ORG

ADMIN = "superadmin"
DAY = dt.date(2024, 3, 31)
TZT = pl.Datetime("us", "UTC")

#: column -> (its type, how a value is wrapped, how a query reaches the zoned value)
SHAPES = {
    "__ROWID__": (pl.Struct({"t": TZT}), lambda at: {"t": at}, '"__ROWID___1".t'),
    "__TIMESTAMP__": (pl.List(TZT), lambda at: [at], '"__TIMESTAMP___1"[1]'),
}


def described_by_359(monkeypatch):
    monkeypatch.setattr(processing, "_exact_types", lambda md: [None] * int(md.num_columns))
    monkeypatch.setattr(DataWriter, "_refuse_columns_a_read_takes_for_one", staticmethod(lambda columns: None))


def a_lake(monkeypatch, zone: str, column: str) -> str:
    """Three rows, a file a row: thirty minutes before the zone's midnight of
    the day, at it, and thirty minutes after it."""
    sup = f"legacy_inside_{uuid.uuid4().hex[:10]}"
    SuperTable(sup, ORG)
    midnight = dt.datetime.combine(DAY, dt.time(), ZoneInfo(zone)).astimezone(dt.timezone.utc)
    dtype, wrap, _ = SHAPES[column]
    with monkeypatch.context() as before:
        described_by_359(before)
        writer = DataWriter(sup, ORG)
        for identifier, minutes in enumerate((-30, 0, 30), 1):
            at = midnight + dt.timedelta(minutes=minutes)
            writer.write(ADMIN, "z", pl.DataFrame(
                {"id": [identifier], column: pl.Series([wrap(at)], dtype=dtype)}), [])
        writer.write(ADMIN, "days", pl.DataFrame({"d": [DAY]}), [])
    return sup


def ids_on_every_route(sup: str, sql: str) -> list:
    answers = []
    for options in ({}, {"fullscan": True}):
        frame, status, message = DataReader(super_name=sup, organization=ORG, query=sql).execute(
            role_name=ADMIN, engine=engine.DUCKDB, **options)
        assert str(status).endswith("OK"), message
        answers.append(frame.get_column("id").to_list())
    _columns, rows, _meta = query_sql(ORG, sup, sql, 100, engine.DUCKDB, ADMIN)
    answers.append([row[0] for row in rows])
    assert answers[0] == answers[1] == answers[2], answers
    return answers[0]


@pytest.mark.parametrize("column", list(SHAPES))
@pytest.mark.parametrize("zone", ["Europe/Budapest", "America/Los_Angeles", "UTC"])
def test_the_dates_midnight_is_the_sessions(monkeypatch, the_engine_is_given_back, zone, column):  # noqa: F811
    sup = a_lake(monkeypatch, zone, column)
    engine_in(monkeypatch, zone)
    value = f"z.{SHAPES[column][2]}"

    derived = f"SELECT id FROM z JOIN (SELECT DATE '{DAY}' AS x) v ON {value} = v.x ORDER BY id"
    assert ids_on_every_route(sup, derived) == [2]
    from_cte = f"WITH v AS (SELECT DATE '{DAY}' AS x) SELECT id FROM z, v WHERE {value} >= v.x ORDER BY id"
    assert ids_on_every_route(sup, from_cte) == [2, 3]
    stored = f"SELECT z.id FROM z JOIN days ON {value} = days.d ORDER BY id"
    assert ids_on_every_route(sup, stored) == [2]
    assert ids_on_every_route(sup, f"SELECT id FROM z WHERE {value} < DATE '{DAY}' ORDER BY id") == [1]

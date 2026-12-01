"""
A DATE column is compared with a value that has a zone as it is read.

``supertable/engine/tests/test_a_date_is_compared_with_a_zoned_value_as_it_is_read.py``
says what was wrong: in a session that is not in UTC, DuckDB decides such a
comparison from the column's least and greatest value with a date's midnight
taken in UTC, and row by row in the session's zone.  A table with a file a
day, read for one day, lost that day's row or returned one that did not
match; a table of one file did so under ``fullscan`` too.

Here the real writer makes such tables and the real reader reads them, with
the engine in a zone the test names (``engine_zone``):

  * the reported rows, pruned and with ``fullscan``, with the reflection a
    view and a table;
  * every comparison against what the zone database says of each day, in
    four zones;
  * ``now()``, a zoned column of another table, the row filter of a share;
  * a read that compares its dates with dates is read as it was, and so is
    every read in UTC.
"""
from __future__ import annotations

import dataclasses
import datetime as dt
import uuid
from zoneinfo import ZoneInfo

import polars as pl
import pytest

from supertable import system_query
from supertable.config.settings import settings as real_settings
from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.engine import duckdb as engine_duckdb
from supertable.engine import engine_common
from supertable.redis_catalog import RedisCatalog
from supertable.super_table import SuperTable
from tests.characterization.engine_zone import engine_in, the_engine_is_given_back  # noqa: F401
from tests.characterization.raw_files_oracle import ORG

ADMIN = "superadmin"
T = dt.datetime
DAYS = [dt.date(1970, 1, 1), dt.date(2024, 1, 1), dt.date(2024, 1, 2), dt.date(2024, 3, 31), dt.date(2024, 6, 15)]

pytestmark = pytest.mark.usefixtures("the_engine_is_given_back")


@pytest.fixture(autouse=True)
def _no_share_filter_kept():
    system_query._admit_row_predicate.cache_clear()
    yield
    system_query._admit_row_predicate.cache_clear()


def a_day_a_file(days=DAYS) -> str:
    """A lake whose table ``d`` has one file for each of *days* (``src`` is
    the day's place among them), and a table ``one`` of one file holding
    2024-03-31."""
    sup = f"dates_{uuid.uuid4().hex[:10]}"
    SuperTable(sup, ORG)
    writer = DataWriter(super_name=sup, organization=ORG)
    for n, day in enumerate(days):
        writer.write(role_name=ADMIN, simple_name="d", overwrite_columns=[],
                     data=pl.DataFrame({"k": pl.Series([day], dtype=pl.Date), "src": [n]}))
    writer.write(role_name=ADMIN, simple_name="one", overwrite_columns=[],
                 data=pl.DataFrame({"k": pl.Series([dt.date(2024, 3, 31)], dtype=pl.Date), "src": [0]}))
    return sup


def read(sup, sql, **how):
    frame, status, message = DataReader(super_name=sup, organization=ORG, query=sql).execute(
        role_name=ADMIN, engine=engine.DUCKDB, **how)
    assert str(status).endswith("OK"), f"{message} :: {sql}"
    return frame


def srcs(sup, where, table="d", **how):
    return sorted(read(sup, f"SELECT src FROM {table} WHERE {where}", **how).get_column("src").to_list())


def materialised(monkeypatch):
    replaced = dataclasses.replace(real_settings, SUPERTABLE_DUCKDB_MATERIALIZE="table")
    monkeypatch.setattr(engine_common, "settings", replaced)
    monkeypatch.setattr(engine_duckdb, "settings", replaced)


# ---------------------------------------------------------------------------
# The reported rows
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("reflection", ["a view", "a table"])
def test_the_reported_rows(monkeypatch, reflection):
    sup = a_day_a_file()
    if reflection == "a table":
        materialised(monkeypatch)
    engine_in(monkeypatch, "Europe/Budapest")
    for how in ({}, {"fullscan": True}):
        assert srcs(sup, "k = TIMESTAMPTZ '2024-03-31 00:00:00'", **how) == [3]            # pruned: was []
        assert srcs(sup, "k > TIMESTAMPTZ '2024-03-31 00:00:00'", **how) == [4]            # pruned: was [3, 4]
        assert srcs(sup, "TIMESTAMPTZ '2024-01-01' < k", **how) == [2, 3, 4]               # pruned: was [1, 2, 3, 4]
        assert srcs(sup, "k = CAST('2024-03-31 00:00:00' AS TIMESTAMP WITH TIME ZONE)", **how) == [3]
        assert srcs(sup, "k = TIMESTAMP '2024-03-31 00:00:00'", **how) == [3]
        assert srcs(sup, "k = DATE '2024-03-31'", **how) == [3]
        # a table of one file, where nothing is narrowed and the full scan was wrong as well
        assert srcs(sup, "k = TIMESTAMPTZ '2024-03-31 00:00:00'", "one", **how) == [0]     # was []
        assert srcs(sup, "k > TIMESTAMPTZ '2024-03-31 00:00:00'", "one", **how) == []      # was [0]
        assert srcs(sup, "k <= TIMESTAMPTZ '2024-03-31 00:00:00'", "one", **how) == [0]    # was []


# ---------------------------------------------------------------------------
# Every comparison, against the zone database
# ---------------------------------------------------------------------------

#: Values with a zone to compare with.  Written with their offset from UTC,
#: which gives the pruner no bound (every file is read, and a table of one
#: file shows what the engine does with it); and as wall-clock times, which
#: the engine reads in its own zone and the pruner narrows the files by.
INSTANTS = [
    "2024-03-30 22:00:00+00", "2024-03-30 23:00:00+00", "2024-03-31 00:00:00+00",
    "2024-03-31 04:00:00+00", "2024-03-30 15:00:00+00", "2024-03-30 10:00:00+00",
    "2023-12-31 23:00:00+00", "2024-01-01 05:00:00+00", "2024-06-14 22:00:00+00",
    "2024-03-31 00:00:00", "2024-03-31 00:30:00", "2024-03-30 23:59:59",
    "2024-01-01 00:00:00", "2024-01-02 00:00:00", "2024-06-15 00:00:00", "2024-06-14 12:00:00",
]
OPERATORS = {"=": lambda a, b: a == b, "<>": lambda a, b: a != b, "<": lambda a, b: a < b,
             "<=": lambda a, b: a <= b, ">": lambda a, b: a > b, ">=": lambda a, b: a >= b}


def meant(zone, days, operator, text):
    """The places in ``DAYS`` of the *days* the comparison holds for: each
    day's midnight in *zone*, from the zone database, against the instant
    *text* is.  No engine in it."""
    if "+" in text:
        instant = T.fromisoformat(text.replace("+00", "+00:00"))
    else:
        instant = T.fromisoformat(text).replace(tzinfo=ZoneInfo(zone))
    return [DAYS.index(day) for day in days
            if OPERATORS[operator](T(day.year, day.month, day.day, tzinfo=ZoneInfo(zone)), instant)]


@pytest.mark.parametrize("zone", ["Europe/Budapest", "America/New_York", "Asia/Tokyo", "UTC"])
def test_a_comparison_returns_the_days_it_holds_for(monkeypatch, zone):
    sup = a_day_a_file()
    engine_in(monkeypatch, zone)
    wrong = []
    for instant in INSTANTS:
        for operator in OPERATORS:
            where = f"k {operator} TIMESTAMPTZ '{instant}'"
            for table, days in (("d", DAYS), ("one", [dt.date(2024, 3, 31)])):
                want = meant(zone, days, operator, instant)
                if table == "one":
                    want = [0] if want else []
                for how in ({}, {"fullscan": True}):
                    got = srcs(sup, where, table, **how)
                    if got != want:
                        wrong.append((table, where, how, want, got))
    assert wrong == []


# ---------------------------------------------------------------------------
# Other ways a value with a zone comes into a read
# ---------------------------------------------------------------------------

def test_now_and_current_timestamp(monkeypatch):
    sup = a_day_a_file()
    engine_in(monkeypatch, "Europe/Budapest")
    at_midnight = "TIMESTAMPTZ '2024-03-31 00:00:00'"
    for clock in ("now()", "current_timestamp", "get_current_timestamp()"):
        # the clock, moved to the midnight of the day: what a read "since a week ago" compares with
        moved = f"{clock} - ({clock} - {at_midnight})"
        # every file of ``d`` is read for these (the clock gives the pruner no bound), and was right
        assert srcs(sup, f"k >= {moved}") == [3, 4], clock
        assert srcs(sup, f"k > {moved}") == [4], clock
        assert srcs(sup, f"k > {moved}", "one") == [], clock                              # was [0]
        assert srcs(sup, f"k = {moved}", "one") == [0], clock                             # was []


def test_a_zoned_column_of_another_table(monkeypatch):
    sup = a_day_a_file()
    # 2024-03-31 00:00 in Budapest is 23:00 UTC the day before
    DataWriter(super_name=sup, organization=ORG).write(
        role_name=ADMIN, simple_name="ev", overwrite_columns=[],
        data=pl.DataFrame({"id": [7], "seen": pl.Series([T(2024, 3, 30, 23)], dtype=pl.Datetime("us", "UTC"))}))
    engine_in(monkeypatch, "Europe/Budapest")
    assert read(sup, "SELECT one.src, ev.id FROM one JOIN ev ON one.k = ev.seen").rows() == [(0, 7)]     # was no row
    assert read(sup, "SELECT one.src FROM one JOIN ev ON one.k > ev.seen").rows() == []                   # was the row
    assert sorted(read(sup, "SELECT d.src FROM d JOIN ev ON d.k >= ev.seen").get_column("src").to_list()) == [3, 4]
    assert read(sup, "SELECT d.src FROM d JOIN ev ON d.k = ev.seen").rows() == [(3,)]


@pytest.mark.parametrize("row_filter, shown, of_one", [
    # the filter, the rows of ``d`` the share shows, and whether it shows the row of ``one``
    ("k > TIMESTAMPTZ '2024-03-31 00:00:00'", [4], []),              # of ``one``: was [0]
    ("k = TIMESTAMPTZ '2024-03-31 00:00:00'", [3], [0]),             # of ``one``: was []
    ("k >= '2024-03-31'", [3, 4], [0]),
])
def test_the_row_filter_of_a_share(monkeypatch, row_filter, shown, of_one):
    """The query holds no value with a zone; the share's filter does."""
    sup = a_day_a_file()
    for table in ("d", "one"):
        leaf = RedisCatalog().get_leaf(ORG, sup, table)
        payload = dict(leaf["payload"])
        payload["_row_filter"] = row_filter
        RedisCatalog().set_leaf_payload_cas(ORG, sup, table, payload, leaf["path"])
    engine_in(monkeypatch, "Europe/Budapest")
    for how in ({}, {"fullscan": True}):
        assert srcs(sup, "src >= 0", **how) == shown
        assert srcs(sup, "src >= 0", "one", **how) == of_one
        assert read(sup, "SELECT count(*) AS n FROM one", **how).row(0) == (len(of_one),)


# ---------------------------------------------------------------------------
# Which reads are shown their dates through the expression
# ---------------------------------------------------------------------------

@pytest.fixture
def told(monkeypatch):
    """What each reflection of a read was told to show through an expression."""
    seen = []
    real = engine_common.files_read

    def files_read(files, several=None):
        seen.append(tuple(several or ()))
        return real(files, several)

    monkeypatch.setattr(engine_common, "files_read", files_read)
    return seen


def test_a_read_that_can_hold_a_zoned_value_outside_utc(monkeypatch, told):
    sup = a_day_a_file()
    engine_in(monkeypatch, "Europe/Budapest")
    read(sup, "SELECT count(*) FROM d")                  # the engine has said which zone it reads in
    del told[:]
    assert srcs(sup, "k > TIMESTAMPTZ '2024-03-31 00:00:00'") == [4]
    assert srcs(sup, "k > now() - INTERVAL 1 DAY") == []
    assert told and set(told) == {("k",)}


def test_a_read_that_compares_dates_with_dates_is_read_as_it_was(monkeypatch, told):
    sup = a_day_a_file()
    engine_in(monkeypatch, "Europe/Budapest")
    read(sup, "SELECT count(*) FROM d")
    del told[:]
    assert srcs(sup, "k = DATE '2024-03-31'") == [3]
    assert srcs(sup, "k >= '2024-01-02' AND k < '2024-04-01'") == [2, 3]
    assert srcs(sup, "k > TIMESTAMP '2024-03-31 00:00:00'") == [4]
    assert read(sup, "SELECT max(k) AS last, count(*) AS n FROM d").row(0) == (dt.date(2024, 6, 15), 5)
    assert read(sup, "SELECT * FROM d ORDER BY k DESC LIMIT 1").rows() == [(dt.date(2024, 6, 15), 4)]
    assert told and set(told) == {()}


def test_in_utc_every_read_is_read_as_it_was(monkeypatch, told):
    sup = a_day_a_file()
    engine_in(monkeypatch, "UTC")
    read(sup, "SELECT count(*) FROM d")
    del told[:]
    assert srcs(sup, "k > TIMESTAMPTZ '2024-03-31 00:00:00'") == [4]
    assert srcs(sup, "k = TIMESTAMPTZ '2024-03-31 00:00:00'") == [3]
    assert srcs(sup, "k > now() - INTERVAL 1 DAY") == []
    assert srcs(sup, "k = TIMESTAMPTZ '2024-03-31 00:00:00'", "one") == [0]
    assert told and set(told) == {()}

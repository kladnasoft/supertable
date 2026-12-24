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
from supertable.data_reader import DataReader, engine, query_sql
from supertable.data_writer import DataWriter
from supertable.engine import duckdb as engine_duckdb
from supertable.engine import engine_common
from supertable.rbac.role_manager import RoleManager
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


def read(sup, sql, role_name=ADMIN, **how):
    frame, status, message = DataReader(super_name=sup, organization=ORG, query=sql).execute(
        role_name=role_name, engine=engine.DUCKDB, **how)
    assert str(status).endswith("OK"), f"{message} :: {sql}"
    return frame


def srcs(sup, where, table="d", **how):
    return sorted(read(sup, f"SELECT src FROM {table} WHERE {where}", **how).get_column("src").to_list())


def materialised(monkeypatch):
    replaced = dataclasses.replace(real_settings, SUPERTABLE_DUCKDB_MATERIALIZE="table")
    monkeypatch.setattr(engine_common, "settings", replaced)
    monkeypatch.setattr(engine_duckdb, "settings", replaced)


@pytest.mark.parametrize("date_expression", [
    """from_json('"2024-03-31"', '"DATE"')""",
    """json_transform_strict('{"day":"2024-03-31"}', '{"day":"DATE"}').day""",
])
def test_b03_json_date_joins_a_zoned_column_at_local_midnight(monkeypatch, date_expression):
    zone = "Europe/Budapest"
    sup = f"json_dates_{uuid.uuid4().hex[:10]}"
    SuperTable(sup, ORG)
    writer = DataWriter(sup, ORG)
    midnight = dt.datetime(2024, 3, 31, tzinfo=ZoneInfo(zone))
    writer.write(ADMIN, "z", pl.DataFrame({"id": [1], "ts": [midnight]}), [])
    engine_in(monkeypatch, zone)
    sql = f"SELECT id FROM z JOIN (SELECT {date_expression} AS day) d ON z.ts = d.day"

    for fullscan in (False, True):
        assert read(sup, sql, fullscan=fullscan).rows() == [(1,)]
        with DataReader(sup, ORG, sql).stream(ADMIN, engine=engine.DUCKDB, fullscan=fullscan) as handle:
            assert [row["id"] for batch in handle.batches() for row in batch.to_pylist()] == [1]
    assert len(engine_duckdb._DATE_POOL.snapshot()) == 1


def assert_ids_on_every_route(sup, sql, expected, role_name=ADMIN):
    reader = DataReader(sup, ORG, sql)
    for fullscan in (False, True):
        assert sorted(read(sup, sql, role_name=role_name, fullscan=fullscan)["id"].to_list()) == expected
    with reader.stream(role_name, engine=engine.DUCKDB) as handle:
        assert sorted(value for batch in handle.batches() for value in batch.column(0).to_pylist()) == expected
    columns, rows, _ = query_sql(ORG, sup, sql, 1000, engine.DUCKDB, role_name)
    assert columns == ["id"] and sorted(row[0] for row in rows) == expected


@pytest.mark.parametrize("zone", ["Europe/Budapest", "America/Los_Angeles"])
@pytest.mark.parametrize("as_table", [False, True])
def test_date_expressions_agree_with_local_midnight_across_query_routes(monkeypatch, zone, as_table):
    if as_table:
        materialised(monkeypatch)
    engine_in(monkeypatch, zone)
    sup = f"date_expression_{uuid.uuid4().hex[:10]}"
    writer = DataWriter(sup, ORG)
    day = dt.date(2024, 3, 31)
    tz = ZoneInfo(zone)
    midnight = T.combine(day, dt.time(), tz).astimezone(dt.timezone.utc)
    tomorrow = T.combine(day + dt.timedelta(days=1), dt.time(), tz).astimezone(dt.timezone.utc)
    statements = [
        ("SELECT id FROM {table} JOIN (SELECT DATE '2024-03-31' AS day) d ON ts = d.day", "eq"),
        ("SELECT id FROM {table}, (SELECT DATE '2024-03-31' AS day) d WHERE ts >= d.day", "ge"),
        ("WITH c AS (SELECT DATE '2024-03-31' AS day) SELECT id FROM {table} JOIN c ON ts = c.day", "eq"),
        ("WITH c AS (SELECT DATE '2024-03-31' AS day) SELECT id FROM {table} JOIN c "
         "ON ts >= c.day AND ts < c.day + 1", "day"),
        ("SELECT id FROM {table} WHERE ts = CAST(naive AS DATE)", "eq"),
        ("SELECT id FROM {table} WHERE ts >= CAST(naive AS DATE)", "ge"),
        ("SELECT id FROM {table} WHERE ts = DATE '2024-03-31'", "eq"),
        ("SELECT id FROM {table} WHERE ts >= DATE '2024-03-31'", "ge"),
        ("SELECT id FROM {table} WHERE ts = (SELECT DATE '2024-03-31')", "eq"),
        ("SELECT id FROM {table} JOIN dates ON ts = dates.day", "eq"),
        ("SELECT id FROM {table} JOIN dates ON ts >= dates.day", "ge"),
    ]
    writer.write(ADMIN, "dates", pl.DataFrame({"day": [day]}), [])
    live = [(1, T(2024, 3, 30, 23, tzinfo=dt.timezone.utc)),
            (2, T(2024, 3, 31, 7, tzinfo=dt.timezone.utc)),
            (3, T(2024, 3, 31, 3, tzinfo=dt.timezone.utc))]
    for key, stamp in live:
        frame = pl.DataFrame({"id": [key], "ts": [stamp], "naive": [T(2024, 3, 31, 5)]})
        writer.write(ADMIN, f"one_{key}", frame, [])
        writer.write(ADMIN, "many", pl.concat([
            frame, frame.with_columns(pl.col("id") + 10, pl.col("ts") + dt.timedelta(hours=1)),
        ]).with_columns(region=pl.when(pl.col("id") <= 3).then(pl.lit("north")).otherwise(pl.lit("south"))), [])

    def matches(stamp, comparison):
        if comparison == "eq":
            return stamp == midnight
        if comparison == "ge":
            return stamp >= midnight
        return midnight <= stamp < tomorrow

    for key, stamp in live:
        for sql, comparison in statements:
            assert_ids_on_every_route(sup, sql.format(table=f"one_{key}"), [key] if matches(stamp, comparison) else [])

    writer.write(ADMIN, "many", pl.DataFrame({"id": [11]}), ["id"], delete_only=True)
    snapshot = RedisCatalog().get_leaf(ORG, sup, "many")["payload"]
    assert len(snapshot["resources"]) == 3 and snapshot["tombstone"]
    RoleManager(sup, ORG, actor_role_name=ADMIN).create_role({
        "role": "reader", "role_name": "north", "tables": {
            "many": {"filters": [{"region": {"operation": "=", "type": "value", "value": "north"}}]},
        },
    })
    many_live = [*live, *((key + 10, stamp + dt.timedelta(hours=1)) for key, stamp in live[1:])]
    for sql, comparison in statements[:6]:
        query = sql.format(table="many")
        assert_ids_on_every_route(sup, query, sorted(key for key, stamp in many_live if matches(stamp, comparison)))
        assert_ids_on_every_route(sup, query, sorted(key for key, stamp in live if matches(stamp, comparison)), "north")


@pytest.mark.parametrize("zone", ["Europe/Budapest", "America/New_York"])
@pytest.mark.parametrize("today", ["current_date", "CURRENT_DATE", "Current_Date"])
def test_the_day_of_today_is_known_in_any_spelling(monkeypatch, zone, today):
    """DuckDB keeps the spelling of CURRENT_DATE, and only the small one was
    taken for a date: a join with it was decided from midnight in UTC."""
    engine_in(monkeypatch, zone)
    sup = f"today_{uuid.uuid4().hex[:10]}"
    tz = ZoneInfo(zone)
    midnight = T.combine(T.now(tz).date(), dt.time(), tz).astimezone(dt.timezone.utc)
    # east of UTC the newest event, west of it the oldest, lies between midnight here and midnight in UTC
    events = {n: midnight + dt.timedelta(minutes=30) - n * dt.timedelta(days=1) for n in range(8)}
    if zone.startswith("America"):
        events = {n: midnight - dt.timedelta(minutes=30) + n * dt.timedelta(days=1) for n in range(8)}
    DataWriter(sup, ORG).write(ADMIN, "ev", pl.DataFrame({"id": list(events), "seen": list(events.values())}), [])
    since = sorted(n for n, seen in events.items() if seen >= midnight)
    before = sorted(set(events) - set(since))
    assert since and before
    for sql, expected in (
        (f"WITH p AS (SELECT {today} AS d) SELECT id FROM ev, p WHERE ev.seen >= p.d", since),
        (f"SELECT id FROM ev JOIN (SELECT {today} AS d) p ON ev.seen < p.d", before),
        (f"WITH p AS (SELECT {today} - 30 AS a, {today} AS b) "
         "SELECT id FROM ev JOIN p ON ev.seen >= p.a AND ev.seen < p.b", before),
        (f"SELECT id FROM (SELECT *, {today} AS d FROM ev) WHERE seen >= d", since),
        (f"SELECT id FROM ev WHERE seen >= {today}", since),
    ):
        assert_ids_on_every_route(sup, sql, expected)


def test_date_pool_settings_are_isolated_while_an_ordinary_stream_is_open(monkeypatch):
    zone = "Europe/Budapest"
    engine_in(monkeypatch, zone)
    monkeypatch.setattr(engine_duckdb, "settings", dataclasses.replace(real_settings, SUPERTABLE_DUCKDB_POOL_MAX=1))
    sup = f"date_pool_{uuid.uuid4().hex[:10]}"
    DataWriter(sup, ORG).write(ADMIN, "z", pl.DataFrame({
        "id": [1], "ts": [T(2024, 3, 31, tzinfo=ZoneInfo(zone))],
    }), [])
    ordinary = DataReader(sup, ORG, "SELECT id FROM z")
    with ordinary.stream(ADMIN, engine=engine.DUCKDB) as handle:
        sql = "SELECT id FROM z JOIN (SELECT DATE '2024-03-31' AS day) d ON ts = d.day"
        assert read(sup, sql).rows() == [(1,)]
        for pool, expected in ((engine_duckdb._POOL, ""),
                               (engine_duckdb._DATE_POOL, "statistics_propagation,top_n_window_elimination")):
            assert len(pool.snapshot()) == 1
            con = pool._databases[0].state["con"]
            with con.cursor() as cursor:
                assert cursor.execute("SELECT current_setting('disabled_optimizers')").fetchone() == (expected,)
        assert [value for batch in handle.batches() for value in batch.column(0).to_pylist()] == [1]


@pytest.mark.parametrize("zone", ["Europe/Budapest", "America/Los_Angeles"])
@pytest.mark.parametrize("literal", ["DATE '2024-03-31'", "TIMESTAMP '2024-03-31 00:00:00'"])
@pytest.mark.parametrize("operator", ["IN", "= ANY", ">= ANY", "> ALL", "< ALL", "NOT IN"])
def test_quantified_local_dates_use_the_session_time_zone(monkeypatch, zone, literal, operator):
    sup = f"quantified_{uuid.uuid4().hex[:10]}"
    SuperTable(sup, ORG)
    local = T(2024, 3, 31, tzinfo=ZoneInfo(zone)).astimezone(dt.timezone.utc)
    utc = T(2024, 3, 31, tzinfo=dt.timezone.utc)
    DataWriter(sup, ORG).write(ADMIN, "z", pl.DataFrame({
        "id": [1, 2], "ts": [local, utc],
    }), [])
    engine_in(monkeypatch, zone)
    sql = f"SELECT id FROM z WHERE ts {operator} (SELECT {literal}) ORDER BY id"
    expected = {"IN": [1], "= ANY": [1], ">= ANY": [1, 2] if utc > local else [1],
                "> ALL": [2] if utc > local else [], "< ALL": [2] if utc < local else [], "NOT IN": [2]}
    assert_ids_on_every_route(sup, sql, expected[operator])


@pytest.mark.parametrize("zone", ["Europe/Budapest", "America/Los_Angeles"])
@pytest.mark.parametrize("source", ["cte", "stored_date", "stored_timestamp"])
def test_unproven_quantified_local_date_requires_an_explicit_cast(monkeypatch, zone, source):
    sup = f"quantified_cte_{uuid.uuid4().hex[:10]}"
    SuperTable(sup, ORG)
    instant = T(2024, 3, 31, tzinfo=ZoneInfo(zone)).astimezone(dt.timezone.utc)
    writer = DataWriter(sup, ORG)
    writer.write(ADMIN, "z", pl.DataFrame({"id": [1], "ts": [instant]}), [])
    day = dt.date(2024, 3, 31) if source != "stored_timestamp" else T(2024, 3, 31)
    writer.write(ADMIN, "days", pl.DataFrame({"id": [1], "day": [day]}), [])
    engine_in(monkeypatch, zone)
    prefix = "WITH c AS (SELECT DATE '2024-03-31' AS day) " if source == "cte" else ""
    relation = "c" if source == "cte" else "days"
    sql = f"{prefix}SELECT id FROM z WHERE ts IN (SELECT day FROM {relation})"
    assert_cast_required_on_every_route(sup, sql)
    explicit = sql.replace(f"SELECT day FROM {relation}", f"SELECT day::TIMESTAMPTZ FROM {relation}")
    assert_ids_on_every_route(sup, explicit, [1])
    assert_ids_on_every_route(sup, "SELECT id FROM z WHERE id IN (SELECT id FROM days)", [1])


def assert_cast_required_on_every_route(sup, sql):
    message = "Cast the subquery's output to TIMESTAMPTZ"
    for fullscan in (False, True):
        _, status, error = DataReader(sup, ORG, sql).execute(ADMIN, engine=engine.DUCKDB, fullscan=fullscan)
        assert str(status).endswith("ERROR") and message in error
    with pytest.raises(RuntimeError, match=message):
        DataReader(sup, ORG, sql).stream(ADMIN, engine=engine.DUCKDB)
    with pytest.raises(RuntimeError, match=message):
        query_sql(ORG, sup, sql, 10, engine.DUCKDB, ADMIN)


@pytest.mark.parametrize("zone", ["Europe/Budapest", "America/Los_Angeles"])
def test_quantified_types_follow_aliases_expressions_and_correlations(monkeypatch, zone):
    sup = f"quantified_binding_{uuid.uuid4().hex[:10]}"
    SuperTable(sup, ORG)
    day = dt.date(2024, 3, 31)
    local = T(2024, 3, 31, tzinfo=ZoneInfo(zone)).astimezone(dt.timezone.utc)
    utc = T(2024, 3, 31, tzinfo=dt.timezone.utc)
    writer = DataWriter(sup, ORG)
    writer.write(ADMIN, "z", pl.DataFrame({"id": [1, 2, 3], "ts": [local, utc, None]}), [])
    writer.write(ADMIN, "days", pl.DataFrame({"id": [1, 2, 3], "day": [day, day, None]}), [])
    engine_in(monkeypatch, zone)

    for sql, expected in (
        ("WITH renamed AS (SELECT id, ts AS moment FROM z) "
         "SELECT id FROM renamed WHERE moment IN (SELECT date '2024-03-31') ORDER BY id", [1]),
        ("SELECT id FROM (SELECT id, ts AS moment FROM z) AS d "
         "WHERE moment = ANY (SELECT date '2024-03-31') ORDER BY id", [1]),
        ("SELECT id FROM z WHERE coalesce(ts, ts) NOT IN (SELECT day FROM days) ORDER BY id", []),
        ("SELECT id FROM z AS outer_z WHERE (CASE WHEN id > 0 THEN ts ELSE NULL END) "
         "= ANY (SELECT day FROM days WHERE days.id = outer_z.id) ORDER BY id", [1]),
        ("SELECT id FROM z WHERE (ts + INTERVAL 0 SECOND) <= ALL (SELECT date '2024-03-31') "
         "ORDER BY id", [1, 2] if utc < local else [1]),
        ("SELECT id FROM z WHERE struct_pack(x := ts).x IN (SELECT day FROM days) ORDER BY id", [1]),
        ("SELECT id FROM z WHERE ROW(id, ts) IN (SELECT id, day FROM days) ORDER BY id", [1]),
        ("SELECT id FROM z WHERE [ts] IN (SELECT [day] FROM days WHERE day IS NOT NULL) ORDER BY id", [1]),
    ):
        assert_cast_required_on_every_route(sup, sql)
        explicit = sql.replace("date '2024-03-31'", "CAST(date '2024-03-31' AS TIMESTAMPTZ)")
        explicit = explicit.replace("SELECT day FROM days", "SELECT day::TIMESTAMPTZ FROM days")
        explicit = explicit.replace("SELECT id, day FROM days", "SELECT id, day::TIMESTAMPTZ FROM days")
        explicit = explicit.replace("SELECT [day] FROM days", "SELECT [day::TIMESTAMPTZ] FROM days")
        assert_ids_on_every_route(sup, explicit, expected)

    assert_ids_on_every_route(sup, "WITH renamed AS (SELECT id AS n, ts FROM z) "
                            "SELECT n AS id FROM renamed WHERE n IN (SELECT id FROM days) ORDER BY id", [1, 2, 3])


@pytest.mark.parametrize("legacy_name", ["__ROWID__", "__TIMESTAMP__"])
def test_suffixed_legacy_zoned_column_triggers_the_date_guard(monkeypatch, legacy_name):
    zone = "Europe/Budapest"
    sup = f"legacy_zoned_{uuid.uuid4().hex[:10]}"
    SuperTable(sup, ORG)
    instant = T(2024, 3, 31, tzinfo=ZoneInfo(zone)).astimezone(dt.timezone.utc)
    with monkeypatch.context() as legacy:
        legacy.setattr(DataWriter, "_refuse_columns_a_read_takes_for_one", staticmethod(lambda columns: None))
        DataWriter(sup, ORG).write(ADMIN, "z", pl.DataFrame({"id": [1], legacy_name: [instant]}), [])
    engine_in(monkeypatch, zone)
    sql = f'''SELECT id FROM z JOIN (SELECT DATE '2024-03-31' AS x) d ON z."{legacy_name}_1" = d.x'''
    for fullscan in (False, True):
        assert read(sup, sql, fullscan=fullscan).rows() == [(1,)]


def test_b02_pruned_local_time_bound_uses_duckdbs_zone(monkeypatch):
    sup = f"pruned_zone_{uuid.uuid4().hex[:10]}"
    SuperTable(sup, ORG)
    writer = DataWriter(sup, ORG)
    for identifier, hour in enumerate((10, 11, 19, 21)):
        stamp = dt.datetime(2027, 1, 15, hour, 15, tzinfo=dt.timezone.utc)
        writer.write(ADMIN, "z", pl.DataFrame({"id": [identifier], "seen": [stamp]}), [])
    engine_in(monkeypatch, "America/Vancouver")
    sql = "SELECT id FROM z WHERE seen <= '2027-01-15 12:00:00' ORDER BY id"

    expected = read(sup, sql, fullscan=True).rows()
    assert expected in ([(0,), (1,)], [(0,), (1,), (2,)])
    assert read(sup, sql).rows() == expected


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

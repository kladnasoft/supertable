"""
A DATE column is compared with a value that has a zone as it is read.

DuckDB (1.5.5) decides a comparison of a DATE column with a TIMESTAMP WITH
TIME ZONE from the column's least and greatest value where it can.  There it
takes a date's midnight for midnight in UTC; row by row it takes it for
midnight in the session's zone.  In a session that is not in UTC, with the
bounds close around the day compared with, the two disagree:

    SET TimeZone = 'Europe/Budapest';   -- k DATE, one file holding 2024-03-31
    WHERE k = TIMESTAMPTZ '2024-03-31 00:00:00'    nothing   (the row is that instant)
    WHERE k > TIMESTAMPTZ '2024-03-31 00:00:00'    the row   (it is not later)

A table in memory answers the same, so does ``now()`` for the constant, a
struct's field, and a zoned column in a join.  A reader that narrows a read
to the files of one day meets it on every such read.

The reader shows the DATE columns through an expression of their own value
(``engine_common.files_read``), which does not carry the column's bounds,
for a read that needs it (``DuckDBEngine._dates_compared_as_read``).

Held here:

  * the statistics name the DATE columns, and the columns that have a zone;
  * read through the expression, every comparison returns the rows it holds
    for, in five zones, from a file, from several, and from a table read
    under its tombstone view; and the check can fail;
  * which reads are shown their dates that way, and which are not;
  * ``session_timezone_is_utc``.

``tests/characterization`` holds the reader against the same tables.
"""
from __future__ import annotations

import datetime as dt
import os
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import duckdb
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

os.environ.setdefault("SUPERTABLE_ORGANIZATION", "test_org")
os.environ.setdefault("SUPERTABLE_SUPERUSER_TOKEN", "test_token")

from supertable import processing  # noqa: E402
from supertable.data_classes import RbacViewDef, Reflection, SuperSnapshot  # noqa: E402
from supertable.engine import duckdb as engine_duckdb, engine_common  # noqa: E402
from supertable.engine.data_estimator import DataEstimator  # noqa: E402
from supertable.engine.duckdb import DuckDBEngine  # noqa: E402
from supertable.engine.engine_common import (  # noqa: E402
    EVERY_COLUMN,
    create_tombstone_view,
    reflection_view_select,
    shown_as_read,
)
from supertable.processing import columns_of_dates_and_zones, session_timezone_is_utc  # noqa: E402
from supertable.utils.sql_parser import SQLParser  # noqa: E402

T = dt.datetime
ZONES = ["Europe/Budapest", "America/New_York", "Asia/Tokyo", "Pacific/Kiritimati", "UTC"]
DAYS = [dt.date(2024, 3, 30), dt.date(2024, 3, 31), dt.date(2024, 4, 1)]


@pytest.mark.parametrize("sql,options,guarded", [
    ("SELECT id FROM z WHERE d >= CAST(naive AS DATE)", {}, False),
    ("SELECT * FROM z WHERE d >= CAST(naive AS DATE)", {}, True),
    ("SELECT z.* FROM z WHERE d >= CAST(naive AS DATE)", {}, True),
    ("SELECT COLUMNS(*) FROM z WHERE d >= CAST(naive AS DATE)", {}, True),
    ("SELECT COLUMNS('t.*') FROM z WHERE d >= CAST(naive AS DATE)", {}, True),
    ("SELECT z.id FROM z NATURAL JOIN w WHERE z.d >= CAST(z.naive AS DATE)", {}, True),
    ("SELECT z.id FROM z JOIN w USING (ts) WHERE z.d >= CAST(z.naive AS DATE)", {}, True),
    ("SELECT z FROM z WHERE d >= CAST(naive AS DATE)", {}, True),
    ("SELECT id FROM z WHERE d >= CAST(naive AS DATE)", {"columns_with_a_zone": None}, True),
])
def test_date_guard_uses_the_columns_a_query_can_read(monkeypatch, sql, options, guarded):
    monkeypatch.setattr(engine_duckdb, "session_timezone_is_utc", lambda: False)
    zones = {"columns_with_a_zone": ("ts",), **options}
    snapshot = SuperSnapshot("lake", "z", 1, files=["z.parquet"], columns_of_dates=("d",), **zones)
    reflection = Reflection("LOCAL", 0, 1, [snapshot])
    assert engine_duckdb._must_guard_date_expressions(reflection, SQLParser("lake", sql, "duckdb")) is guarded


def test_date_guard_also_considers_the_roles_columns(monkeypatch):
    monkeypatch.setattr(engine_duckdb, "session_timezone_is_utc", lambda: False)
    snapshot = SuperSnapshot("lake", "z", 1, files=["z.parquet"], columns_with_a_zone=("ts",))
    parser = SQLParser("lake", "SELECT id FROM z AS f", "duckdb")
    reflection = Reflection("LOCAL", 0, 1, [snapshot], rbac_views={
        "f": RbacViewDef(where_clause="ts = CAST(naive AS DATE)"),
    })
    assert engine_duckdb._must_guard_date_expressions(reflection, parser) is True


@pytest.fixture(autouse=True)
def _each_test_names_its_zone():
    processing.reset_session_timezone()
    yield
    processing.reset_session_timezone()


def write(path, **columns) -> str:
    pq.write_table(pa.table(columns), str(path))
    return str(path)


def statistics(*files, before_the_exact_type=()) -> pl.DataFrame:
    frame = processing.extract_stats_rows(
        list(files), footer_md_cache={f: pq.read_metadata(f) for f in files})
    old = list(before_the_exact_type)
    if old:
        frame = frame.with_columns(
            pl.when(pl.col("file_path").is_in(old)).then(pl.lit(None, dtype=pl.Utf8))
            .otherwise(pl.col("exact_type")).alias("exact_type"))
    return frame


def connection(zone):
    con = duckdb.connect()
    con.execute("PRAGMA default_collation='nocase'")
    con.execute(f"SET TimeZone='{zone}'")
    return con


def a_day_a_file(tmp_path, days=DAYS):
    """One file for each day: ``src`` is the day's place in *days*."""
    return [write(tmp_path / f"day{n}.parquet",
                  __rowid__=pa.array([n + 1], pa.int64()), src=pa.array([n], pa.int64()),
                  k=pa.array([day], pa.date32()))
            for n, day in enumerate(days)]


def midnight_in(zone, day):
    """The instant of *day*'s midnight in *zone*: what the engine makes of a
    DATE when it compares it with a value that has a zone."""
    return T(day.year, day.month, day.day, tzinfo=ZoneInfo(zone))


#: instants to compare with, as text with their offset from UTC
INSTANTS = [
    "2024-03-30 22:00:00+00", "2024-03-30 23:00:00+00", "2024-03-31 00:00:00+00",
    "2024-03-31 04:00:00+00", "2024-03-30 15:00:00+00", "2024-03-30 10:00:00+00",
    "2024-03-31 21:59:59+00", "2024-04-01 05:00:00+00",
]
OPERATORS = {"=": lambda a, b: a == b, "<>": lambda a, b: a != b, "<": lambda a, b: a < b,
             "<=": lambda a, b: a <= b, ">": lambda a, b: a > b, ">=": lambda a, b: a >= b}


def meant(zone, days, operator, instant_text):
    """The rows the comparison holds for, worked out here from the zone
    database: no engine, and no column bounds, in it.  *days* are those of
    ``DAYS`` the relation holds; a row's ``src`` is its day's place there."""
    instant = T.fromisoformat(instant_text.replace("+00", "+00:00"))
    return [(DAYS.index(day),) for day in days
            if OPERATORS[operator](midnight_in(zone, day), instant)]


def wrong_answers(con, relation, zone, days):
    out = []
    for instant in INSTANTS:
        for operator in OPERATORS:
            got = sorted(con.execute(
                f"SELECT src FROM {relation} WHERE k {operator} TIMESTAMPTZ '{instant}'").fetchall())
            want = meant(zone, days, operator, instant)
            if got != want:
                out.append((f"k {operator} TIMESTAMPTZ '{instant}'", want, got))
    return out


# ---------------------------------------------------------------------------
# 1. What the statistics name
# ---------------------------------------------------------------------------

def test_the_date_columns_are_named_and_the_columns_with_a_zone(tmp_path):
    a = write(tmp_path / "a.parquet",
              id=pa.array([1], pa.int64()), Day=pa.array([dt.date(2024, 1, 1)], pa.date32()),
              at=pa.array([T(2024, 1, 1)], pa.timestamp("us")),
              seen=pa.array([T(2024, 1, 1)], pa.timestamp("us", "UTC")),
              s=pa.array([{"d": dt.date(2024, 1, 1), "n": 1}], pa.struct([("d", pa.date32()), ("n", pa.int64())])),
              days=pa.array([[dt.date(2024, 1, 1)]], pa.list_(pa.date32())),
              z=pa.array([{"w": T(2024, 1, 1)}], pa.struct([("w", pa.timestamp("ms", "Europe/Budapest"))])),
              small=pa.array([1], pa.int32()), text=pa.array(["2024-01-01"], pa.string()))
    b = write(tmp_path / "b.parquet", id=pa.array([2], pa.int64()), day=pa.array([dt.date(2024, 1, 2)], pa.date32()))
    dates, with_zone, not_recorded = columns_of_dates_and_zones([a, b], statistics(a, b))
    # each as the first file spells it; ``days`` is a list of dates (see the test of lists below)
    assert dates == ("Day", "s")
    assert with_zone == {"seen", "z"}
    assert not_recorded == frozenset()
    # one file is asked as several are
    assert columns_of_dates_and_zones([b], statistics(a, b))[0] == ("day",)
    assert columns_of_dates_and_zones([b, a], statistics(a, b))[0] == ("day", "s")


def test_a_table_without_a_date_names_none(tmp_path):
    a = write(tmp_path / "a.parquet", id=pa.array([1], pa.int64()), at=pa.array([T(2024, 1, 1)], pa.timestamp("us")))
    assert columns_of_dates_and_zones([a], statistics(a)) == ((), frozenset(), frozenset())
    assert columns_of_dates_and_zones([], None) == ((), frozenset(), frozenset())


def test_what_the_statistics_cannot_say_is_not_known(tmp_path):
    a = write(tmp_path / "a.parquet", k=pa.array([dt.date(2024, 1, 1)], pa.date32()))
    b = write(tmp_path / "b.parquet", k=pa.array([dt.date(2024, 1, 2)], pa.date32()))
    assert columns_of_dates_and_zones([a], None) is None
    assert columns_of_dates_and_zones([a], statistics(a).clear()) is None
    assert columns_of_dates_and_zones([a, b], statistics(a)) is None        # a file not described


def test_files_described_before_the_exact_type(tmp_path):
    """A DATE is told by its logical type there; of a timestamp only that it
    is one, not whether it has a zone."""
    a = write(tmp_path / "a.parquet", k=pa.array([dt.date(2024, 1, 1)], pa.date32()),
              at=pa.array([T(2024, 1, 1)], pa.timestamp("us")),
              seen=pa.array([T(2024, 1, 1)], pa.timestamp("us", "UTC")), n=pa.array([1], pa.int32()))
    dates, with_zone, not_recorded = columns_of_dates_and_zones([a], statistics(a, before_the_exact_type=[a]))
    assert dates == ("k",)
    assert with_zone == frozenset()
    assert not_recorded == {"at", "seen"}
    # a date inside a struct cannot be told from a column with a dot in its name
    b = write(tmp_path / "b.parquet", s=pa.array([{"d": dt.date(2024, 1, 1)}], pa.struct([("d", pa.date32())])))
    assert columns_of_dates_and_zones([b], statistics(b))[0] == ("s",)
    assert columns_of_dates_and_zones([b], statistics(b, before_the_exact_type=[b])) is None


def test_the_estimator_asks_the_schema_where_the_statistics_do_not_record_the_zone(tmp_path):
    a = write(tmp_path / "a.parquet", k=pa.array([dt.date(2024, 1, 1)], pa.date32()),
              at=pa.array([T(2024, 1, 1)], pa.timestamp("us")),
              seen=pa.array([T(2024, 1, 1)], pa.timestamp("us", "UTC")),
              other=pa.array([T(2024, 1, 1)], pa.timestamp("us")))
    old = statistics(a, before_the_exact_type=[a])
    schema = {"k": "Date", "at": "Datetime(time_unit='us', time_zone=None)",
              "seen": "Datetime(time_unit='us', time_zone='UTC')",
              "__timestamp__": "Datetime(time_unit='us', time_zone='UTC')"}
    # A recent declaration cannot establish the zone of either legacy file.
    assert DataEstimator._dates_and_zones([a], old, schema) == (("k",), ("at", "other", "seen"))
    assert DataEstimator._dates_and_zones([a], statistics(a), schema) == (("k",), ("seen",))
    assert DataEstimator._dates_and_zones([a], None, schema) == (None, None)
    # a struct with a field of each kind has a zone
    both = {"k": "Date", "at": "Struct({'a': Datetime(time_unit='us', time_zone=None), "
                               "'b': Datetime(time_unit='ms', time_zone='Europe/Budapest')})"}
    assert DataEstimator._dates_and_zones([a], old, both)[1] == ("at", "other", "seen")


# ---------------------------------------------------------------------------
# 2. Read through the expression, a comparison returns the rows it holds for
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("zone", ZONES)
def test_every_comparison_returns_the_rows_it_holds_for(tmp_path, zone):
    files = a_day_a_file(tmp_path)
    dates = columns_of_dates_and_zones(files, statistics(*files))[0]
    assert dates == ("k",)
    con = connection(zone)
    for these, days in ((files, DAYS), (files[1:2], DAYS[1:2]), (files[1:], DAYS[1:])):
        for how in (dates, (EVERY_COLUMN,)):
            con.execute(f"CREATE OR REPLACE VIEW shown AS "
                        f"{reflection_view_select('t', list(these), several=how)}")
            assert con.execute("DESCRIBE shown").fetchall()[2][:2] == ("k", "DATE")
            assert wrong_answers(con, "shown", zone, days) == []


@pytest.mark.parametrize("zone", [z for z in ZONES if z != "UTC"])
def test_the_check_can_fail(tmp_path, zone):
    """The column itself, over the file of one day: DuckDB decides from the
    file's bounds, in UTC.  A DuckDB that decides in the session's zone is
    no failure of the library, and the test says so and is skipped."""
    files = a_day_a_file(tmp_path)
    con = connection(zone)
    con.execute(f"CREATE VIEW as_it_was AS {reflection_view_select('t', files[1:2])}")
    if not wrong_answers(con, "as_it_was", zone, DAYS[1:2]):
        pytest.skip(f"DuckDB {duckdb.__version__} compares a DATE with a zoned value in the session's zone")


def test_in_utc_the_column_itself_is_compared_right(tmp_path):
    files = a_day_a_file(tmp_path)
    con = connection("UTC")
    for these, days in ((files, DAYS), (files[1:2], DAYS[1:2])):
        con.execute(f"CREATE OR REPLACE VIEW as_it_is AS {reflection_view_select('t', list(these))}")
        assert wrong_answers(con, "as_it_is", "UTC", days) == []


def test_the_reported_rows(tmp_path):
    files = a_day_a_file(tmp_path, [dt.date(2024, 3, 31)])
    con = connection("Europe/Budapest")
    con.execute(f"CREATE VIEW shown AS {reflection_view_select('t', files, several=('k',))}")

    def rows(where):
        return con.execute(f"SELECT src FROM shown WHERE {where}").fetchall()

    assert rows("k = TIMESTAMPTZ '2024-03-31 00:00:00'") == [(0,)]          # was []
    assert rows("k > TIMESTAMPTZ '2024-03-31 00:00:00'") == []              # was [(0,)]
    assert rows("k <= TIMESTAMPTZ '2024-03-31 00:00:00'") == [(0,)]         # was []
    assert rows("k = CAST('2024-03-31 00:00:00' AS TIMESTAMP WITH TIME ZONE)") == [(0,)]
    assert rows("k BETWEEN TIMESTAMPTZ '2024-03-31 00:00:00' AND TIMESTAMPTZ '2024-03-31 00:00:00'") == [(0,)]
    assert rows("k >= now() - (now() - TIMESTAMPTZ '2024-03-31 00:00:00')") == [(0,)]
    assert rows("k = DATE '2024-03-31'") == [(0,)]
    assert rows("k = TIMESTAMP '2024-03-31 00:00:00'") == [(0,)]


def test_a_field_of_a_struct_and_a_zoned_column_in_a_join(tmp_path):
    day = dt.date(2024, 3, 31)
    a = write(tmp_path / "a.parquet", src=pa.array([0], pa.int64()), k=pa.array([day], pa.date32()),
              s=pa.array([{"d": day}], pa.struct([("d", pa.date32())])))
    seen = write(tmp_path / "seen.parquet", id=pa.array([7], pa.int64()),
                 seen=pa.array([T(2024, 3, 30, 23)], pa.timestamp("us", "UTC")))
    assert columns_of_dates_and_zones([a], statistics(a))[0] == ("k", "s")
    # The day's midnight in Budapest is 23:00 UTC the day before (the clocks
    # go forward later that night).
    con = connection("Europe/Budapest")
    con.execute(f"CREATE VIEW shown AS {reflection_view_select('t', [a], several=('k', 's'))}")
    con.execute(f"CREATE VIEW ev AS {reflection_view_select('ev', [seen])}")
    assert con.execute("SELECT src FROM shown WHERE s.d = TIMESTAMPTZ '2024-03-31 00:00:00'").fetchall() == [(0,)]
    assert con.execute("SELECT src FROM shown WHERE s.d > TIMESTAMPTZ '2024-03-31 00:00:00'").fetchall() == []
    assert con.execute("SELECT count(*) FROM shown JOIN ev ON shown.k = ev.seen").fetchone() == (1,)
    assert con.execute("SELECT count(*) FROM shown JOIN ev ON shown.k > ev.seen").fetchone() == (0,)
    # the column itself: its midnight is taken for 00:00 UTC, an hour after ``seen``
    con.execute(f"CREATE VIEW as_it_was AS {reflection_view_select('t', [a])}")
    was = (con.execute("SELECT count(*) FROM as_it_was JOIN ev ON as_it_was.k = ev.seen").fetchone(),
           con.execute("SELECT count(*) FROM as_it_was JOIN ev ON as_it_was.k > ev.seen").fetchone())
    if was == ((1,), (0,)):
        pytest.skip(f"DuckDB {duckdb.__version__} joins a DATE with a zoned column in the session's zone")


def test_a_date_inside_a_list_is_not_helped_by_the_expression(tmp_path):
    """What is not covered.  DuckDB carries the bounds of a list's elements
    through the expression, and decides ``l[1] = <zoned>`` from them as it
    does without it, so the statistics do not name such a column: showing it
    through the expression would cost and cure nothing.  ``list_contains``
    over the same list is compared row by row, and is right as it is.  A
    DuckDB that compares the element right is no failure: the test then says
    so and is skipped."""
    day = dt.date(2024, 3, 31)
    a = write(tmp_path / "a.parquet", src=pa.array([0], pa.int64()),
              l=pa.array([[day]], pa.list_(pa.date32())),
              ls=pa.array([[{"d": day}]], pa.list_(pa.struct([("d", pa.date32())]))),
              sl=pa.array([{"l": [day]}], pa.struct([("l", pa.list_(pa.date32()))])),
              m=pa.array([[("a", day)]], pa.map_(pa.string(), pa.date32())))
    assert columns_of_dates_and_zones([a], statistics(a))[0] == ()
    con = connection("Europe/Budapest")
    at_midnight = "TIMESTAMPTZ '2024-03-31 00:00:00'"
    con.execute(f"CREATE VIEW shown AS {reflection_view_select('t', [a], several=(EVERY_COLUMN,))}")
    assert con.execute(f"SELECT src FROM shown WHERE list_contains(l, {at_midnight})").fetchall() == [(0,)]
    assert con.execute(f"SELECT src FROM shown WHERE m['a'] = {at_midnight}").fetchall() == [(0,)]
    if con.execute(f"SELECT src FROM shown WHERE l[1] = {at_midnight}").fetchall() == [(0,)]:
        pytest.skip(f"DuckDB {duckdb.__version__} compares the element of a list of dates in the session's zone")


@pytest.mark.parametrize("zone", ["Europe/Budapest", "Asia/Tokyo"])
def test_a_table_is_read_with_every_column_shown_that_way(tmp_path, zone):
    """``SUPERTABLE_DUCKDB_MATERIALIZE=table``: the rows are in a table, which
    has each column's bounds as a file has, and the view over it shows the
    columns through the expression."""
    files = a_day_a_file(tmp_path)
    con = connection(zone)
    con.execute(f"CREATE TABLE held AS {reflection_view_select('t', files[1:2])}")
    con.execute("CREATE TABLE dv AS SELECT 99::BIGINT AS __rowid__")
    create_tombstone_view(con, "held", "as_it_was", None, dv_table="dv")
    create_tombstone_view(con, "held", "shown", None, dv_table="dv", every_column_as_read=True)
    assert [row[:2] for row in con.execute("DESCRIBE shown").fetchall()] == [("src", "BIGINT"), ("k", "DATE")]
    assert wrong_answers(con, "shown", zone, DAYS[1:2]) == []
    assert wrong_answers(con, "as_it_was", zone, DAYS[1:2]) != [], "a table is decided from its bounds too"
    # without a vector, and with the rows the vector names left out
    create_tombstone_view(con, "held", "plain", None, every_column_as_read=True)
    assert wrong_answers(con, "plain", zone, DAYS[1:2]) == []
    con.execute("DROP VIEW as_it_was; DROP VIEW shown; DROP TABLE dv")
    con.execute("CREATE TABLE dv AS SELECT 2::BIGINT AS __rowid__")            # the row's own id
    create_tombstone_view(con, "held", "emptied", None, dv_table="dv", every_column_as_read=True)
    assert con.execute("SELECT count(*) FROM emptied").fetchone() == (0,)


def test_the_statement():
    assert shown_as_read("held") == "held"
    assert shown_as_read("held", ()) == "held"
    assert shown_as_read("held", ("k",)) == (
        '(SELECT * REPLACE (CASE WHEN "k" IS NULL THEN NULL ELSE "k" END AS "k") FROM held)')
    assert shown_as_read("held", (EVERY_COLUMN,)) == (
        "(SELECT CASE WHEN COLUMNS(*) IS NULL THEN NULL ELSE COLUMNS(*) END FROM held)")
    # a column of several types that is a date as well is given once
    assert shown_as_read("held", ("k", "n", "K")).count(" AS ") == 2


# ---------------------------------------------------------------------------
# 3. Which reads are shown their dates that way
# ---------------------------------------------------------------------------

def snapshot(dates=("k",), with_zone=()):
    return SuperSnapshot(super_name="lake", simple_name="t", simple_version=1, files=["a", "b"],
                         columns_of_dates=dates, columns_with_a_zone=with_zone)


def decided(zone, holds_a_zone, snapshots=None, columns=None, possible=None, filters=None):
    if zone:
        processing.set_session_timezone(zone)
    parser = SimpleNamespace(may_hold_a_zone=lambda: holds_a_zone)
    snapshots = snapshots or {"t": snapshot()}
    return DuckDBEngine._dates_compared_as_read(
        parser, snapshots, columns or {alias: ["k", "src"] for alias in snapshots},
        possible or {}, {alias: RbacViewDef(where_clause=text) for alias, text in (filters or {}).items()})


def test_a_query_that_can_hold_a_zoned_value_in_a_zone_that_is_not_utc():
    assert decided("Europe/Budapest", True) == {"t": ("k",)}
    assert decided("America/Santiago", True) == {"t": ("k",)}


def test_not_in_utc():
    for zone in ("UTC", "Etc/UTC", "utc", "GMT", "Etc/GMT", "Zulu"):
        processing.reset_session_timezone()
        assert decided(zone, True) == {}, zone


def test_not_a_query_of_dates_and_text():
    assert decided("Europe/Budapest", False) == {}


def test_while_the_engine_has_not_said_its_zone_it_is_taken_not_to_be_utc():
    assert decided(None, True) == {"t": ("k",)}
    assert decided(None, False) == {}


def test_two_zones_in_one_process_are_no_utc():
    processing.set_session_timezone("UTC")
    assert decided("Europe/Budapest", True) == {"t": ("k",)}


def test_a_zone_that_is_at_utc_today_is_not_utc():
    assert decided("Africa/Abidjan", True) == {"t": ("k",)}
    assert decided("Europe/London", True) == {"t": ("k",)}


def test_a_table_without_a_date_is_left_as_it_is():
    assert decided("Europe/Budapest", True, {"t": snapshot(dates=())}) == {}
    both = {"t": snapshot(), "u": snapshot(dates=())}
    assert decided("Europe/Budapest", True, both) == {"t": ("k",)}


def test_a_snapshot_that_says_nothing_is_read_as_it_was():
    bare = SuperSnapshot(super_name="lake", simple_name="t", simple_version=1, files=["a"])
    assert (bare.columns_of_dates, bare.columns_with_a_zone) == ((), ())
    assert decided("Europe/Budapest", True, {"t": bare}) == {}


def test_where_the_date_columns_are_not_known_every_column_is_shown():
    assert decided("Europe/Budapest", True, {"t": snapshot(dates=None)}) == {"t": (EVERY_COLUMN,)}


def test_a_column_with_a_zone_that_a_table_shows_the_read():
    zoned = {"t": snapshot(with_zone=("seen",))}
    assert decided("Europe/Budapest", False, zoned, {"t": ["k", "seen"]}) == {"t": ("k",)}
    assert decided("Europe/Budapest", False, zoned, {"t": ["k", "SEEN"]}) == {"t": ("k",)}
    assert decided("Europe/Budapest", False, zoned, {"t": ["k", "src"]}) == {}        # not read
    assert decided("Europe/Budapest", False, zoned, {"t": []}) == {"t": ("k",)}       # read in full
    assert decided("Europe/Budapest", False, zoned, {"t": ["k"]}, possible={"t": ["seen"]}) == {"t": ("k",)}
    # in another table of the query: a join can compare the two
    two = {"t": snapshot(), "ev": snapshot(dates=(), with_zone=("seen",))}
    assert decided("Europe/Budapest", False, two, {"t": ["k"], "ev": ["seen"]}) == {"t": ("k",)}
    assert decided("Europe/Budapest", False, two, {"t": ["k"], "ev": ["id"]}) == {}
    # and where it is not known which columns have one
    assert decided("Europe/Budapest", False, {"t": snapshot(with_zone=None)}) == {"t": ("k",)}


def test_the_row_filter_of_a_role_or_a_share():
    assert decided("Europe/Budapest", False, filters={"t": "k >= now() - INTERVAL 7 DAY"}) == {"t": ("k",)}
    assert decided("Europe/Budapest", False, filters={"t": "(\"region\" = 'eu') AND (k > TIMESTAMPTZ '2024-01-01')"}) == {"t": ("k",)}
    assert decided("Europe/Budapest", False, filters={"t": "\"k\" >= '2024-01-01' AND \"region\" = 'eu'"}) == {}
    assert decided("Europe/Budapest", False, filters={"t": ""}) == {}


# ---------------------------------------------------------------------------
# 4. The engine's zone
# ---------------------------------------------------------------------------

def test_the_session_is_in_utc_only_when_the_engine_said_so():
    assert session_timezone_is_utc() is False
    processing.set_session_timezone("UTC")
    assert session_timezone_is_utc() is True
    processing.set_session_timezone("Europe/Budapest")           # a second zone in the process
    assert session_timezone_is_utc() is False
    processing.reset_session_timezone()
    processing.set_session_timezone("Europe/Budapest")
    assert session_timezone_is_utc() is False

"""
A TIME column whose files mark it as one in UTC is read as a TIME (C27).

A Parquet file says of a time of day whether it is "adjusted to UTC" and has
no offset for it.  pyarrow 18 sets the mark on every one it writes (23 does
not), so the files a host wrote with it (a migrated table) and the ones this
package wrote with it have it.  DuckDB reads such a column as ``TIME WITH TIME ZONE``,
and since such a result is refused the table could not be shown at all.  In a
session that is not in UTC ``opens = '08:30'`` found nothing, without a word.

The column is cast where the file is scanned (``engine/decimal_scan.py``), so
a table with the mark, one without it, and one of both answer alike.  What a
query itself makes a ``TIME WITH TIME ZONE`` stays refused.

The real writer and reader run over the hermetic fake Redis on LOCAL storage.
"""

from __future__ import annotations

import copy
import dataclasses
import datetime as dt
import io
import uuid

import polars as pl
import pyarrow.parquet as pq
import pytest

from supertable import processing
from supertable.config import settings as settings_module
from supertable.data_reader import DataReader, Status, engine
from supertable.data_writer import DataWriter
from supertable.engine import data_estimator, decimal_scan
from supertable.rbac.role_manager import RoleManager
from supertable.redis_catalog import RedisCatalog
from supertable.simple_table import SimpleTable
from supertable.super_table import SuperTable
from tests.characterization.engine_zone import engine_in, the_engine_is_given_back  # noqa: F401

ORG = "kladna-soft"
ROLE = "superadmin"
T = dt.time
OPENS = [T(8, 30), None, T(17, 5, 1, 250)]
LATER = [T(9), T(8, 30)]

#: Which of the two files of a table have the mark.
ARRANGED = {"both": (True, True), "the first": (True, False), "the second": (False, True), "the only one": (True,)}
#: What the snapshot says of its files.
DESCRIBED = ["by this release", "by 3.5.8", "by nothing"]


def _with_the_mark(frame, destination, _compression_level, *, statistics_safe):
    """A file as pyarrow 18 writes it, which had no option to leave the mark out."""
    buffer = io.BytesIO()
    try:
        pq.write_table(frame.to_arrow(), buffer, write_time_adjusted_to_utc=True)
    except TypeError:
        pq.write_table(frame.to_arrow(), buffer)
    if isinstance(destination, io.BytesIO):
        destination.write(buffer.getvalue())
    else:
        with open(destination, "wb") as file:
            file.write(buffer.getvalue())
    return pq.read_metadata(io.BytesIO(buffer.getvalue()))


class Lake:
    def __init__(self, monkeypatch):
        self.monkeypatch, self.name = monkeypatch, f"times_{uuid.uuid4().hex[:8]}"
        self.super_table = SuperTable(self.name, ORG)
        self.writer = DataWriter(super_name=self.name, organization=ORG)

    def write(self, table, frame, mark, keys=(), **options):
        with self.monkeypatch.context() as patch:
            if mark:
                patch.setattr(processing, "write_parquet_with_safe_statistics", _with_the_mark)
            return self.writer.write(role_name=ROLE, simple_name=table, data=frame, overwrite_columns=list(keys),
                                     **options)[1:4:2]

    def answer(self, query, role=ROLE, **options):
        frame, status, message = DataReader(super_name=self.name, organization=ORG, query=query).execute(
            role_name=role, engine=engine.DUCKDB, **options)
        assert status == Status.OK, message
        return dict(frame.schema), frame.rows()

    def described(self, table, how):
        """Make the statistics those of 3.5.8, which do not say the mark, or
        take them away: a host that writes the files itself makes none."""
        snapshot, _path = SimpleTable(self.super_table, table).get_simple_table_snapshot()
        if how == "by 3.5.8":
            stats = io.BytesIO()
            processing.load_stats(snapshot["stats_file"], allow_cache=False).drop("exact_type").write_parquet(stats)
            self.super_table.storage.write_bytes(snapshot["stats_file"], stats.getvalue())
        elif how == "by nothing":
            catalog = RedisCatalog()
            leaf = catalog.get_leaf(ORG, self.name, table)
            payload = copy.deepcopy(leaf["payload"])
            payload["stats_file"] = None
            for key in ("schema_of_files_at", "float_statistics"):
                payload.pop(key, None)
            for resource in payload["resources"]:
                resource.pop("float_statistics", None)
            catalog.set_leaf_payload_cas(ORG, self.name, table, payload, leaf["path"])
        processing._STATS_CACHE.clear()
        processing.forget_stats_derived()


@pytest.fixture
def lake(monkeypatch):
    return Lake(monkeypatch)


@pytest.fixture
def types_are_not_compared():
    before = settings_module.settings.SUPERTABLE_WRITE_TYPE_CHECK_ENABLED
    object.__setattr__(settings_module.settings, "SUPERTABLE_WRITE_TYPE_CHECK_ENABLED", False)
    yield
    object.__setattr__(settings_module.settings, "SUPERTABLE_WRITE_TYPE_CHECK_ENABLED", before)


def _shops(ids, times):
    return pl.DataFrame({"id": ids, "opens": pl.Series(times, dtype=pl.Time)})


def _two_tables(lake, marks, how="by this release"):
    """``shops`` with the *marks*, and ``plain``, of the same rows without."""
    for table, marked in (("shops", marks), ("plain", [False] * len(marks))):
        for mark, frame in zip(marked, (_shops([1, 2, 3], OPENS), _shops([4, 5], LATER))):
            lake.write(table, frame, mark)
    lake.described("shops", how)
    snapshot, _path = SimpleTable(lake.super_table, "shops").get_simple_table_snapshot()
    assert len(snapshot["resources"]) == len(marks)


QUERIES = [
    "SELECT * FROM {} ORDER BY id",
    "SELECT opens FROM {} WHERE id = 1",
    "SELECT id FROM {} WHERE opens = '08:30' ORDER BY id",
    "SELECT id FROM {} WHERE opens > TIME '08:30' ORDER BY id",
    "SELECT id FROM {} WHERE opens IN ('09:00', '17:05:01.00025') ORDER BY id",
    "SELECT id FROM {} WHERE opens IS NULL",
    "SELECT min(opens), max(opens), count(DISTINCT opens) FROM {}",
    "SELECT CAST(opens AS VARCHAR) AS said FROM {} ORDER BY id",
    "SELECT id, opens FROM {} ORDER BY opens DESC NULLS LAST, id LIMIT 2",
    "SELECT a.id, b.opens FROM {0} AS a JOIN plain AS b ON a.opens = b.opens ORDER BY a.id, b.id",
    "WITH x AS (SELECT opens, id FROM {}) SELECT extract(hour FROM opens) AS h, sum(id) FROM x GROUP BY 1 ORDER BY 1",
    "SELECT count(*) FROM {}",
]


@pytest.mark.parametrize("zone", ["UTC", "Europe/Budapest"])
@pytest.mark.parametrize("how", DESCRIBED)
@pytest.mark.parametrize("marks", ARRANGED.values(), ids=ARRANGED)
def test_every_query_answers_as_over_files_without_the_mark(
        lake, monkeypatch, the_engine_is_given_back, marks, how, zone):  # noqa: F811
    _two_tables(lake, marks, how)
    engine_in(monkeypatch, zone)
    for query in QUERIES:
        for fullscan in (False, True):
            got = lake.answer(query.format("shops"), fullscan=fullscan)
            assert got == lake.answer(query.format("plain"), fullscan=fullscan), query
    schema, rows = lake.answer("SELECT * FROM shops ORDER BY id")
    assert schema == {"id": pl.Int64, "opens": pl.Time}
    assert [row[1] for row in rows] == [*OPENS, *LATER][:len(rows)]


@pytest.mark.parametrize("how", DESCRIBED)
def test_a_role_with_a_condition_on_it_sees_the_same_rows(lake, monkeypatch, the_engine_is_given_back, how):  # noqa: F811
    _two_tables(lake, (True, False), how)
    engine_in(monkeypatch, "Europe/Budapest")
    for number, value in enumerate(("08:30", "08:45")):
        name = f"r{number}_{uuid.uuid4().hex[:8]}"
        granted = {"columns": ["id"] if number else ["*"], "filters": [
            {"opens": {"operation": "<=", "type": "value", "value": value}}]}
        RoleManager(super_name=lake.name, organization=ORG, actor_role_name=ROLE).create_role({
            "role": "reader", "role_name": name, "tables": {"shops": granted, "plain": granted}})
        for query in ("SELECT id FROM {} ORDER BY id", "SELECT * FROM {} ORDER BY id", "SELECT count(*) FROM {}"):
            assert lake.answer(query.format("shops"), name) == lake.answer(query.format("plain"), name)
        assert lake.answer("SELECT id FROM shops ORDER BY id", name)[1] == [(1,), (5,)]


@pytest.mark.parametrize("beside", [
    pl.Series(["noon", None]), pl.Series([None, None]), pl.Series([None, None], dtype=pl.String),
    pl.Series([None, None], dtype=pl.Int64), pl.Series([None, None], dtype=pl.Time),
], ids=["text", "no type", "text without a value", "whole numbers without a value", "no value"])
@pytest.mark.parametrize("times", [[T(8, 30), T(9)], [None, None]], ids=["times", "no time"])
@pytest.mark.parametrize("turned", [False, True])
def test_beside_a_file_of_another_type_it_reads_as_without_the_mark(lake, types_are_not_compared, beside, times, turned):
    """As a table of an older release holds them: it did not compare types."""
    for table, mark in (("shops", True), ("plain", False)):
        files = [(_shops([1, 2], times), mark), (pl.DataFrame({"id": [3, 4], "opens": beside}), False)]
        for frame, marked in reversed(files) if turned else files:
            lake.write(table, frame, marked)
    for query in ("SELECT * FROM {} ORDER BY id", "SELECT id FROM {} WHERE opens IS NULL ORDER BY id"):
        assert lake.answer(query.format("shops")) == lake.answer(query.format("plain"))


def test_inside_a_struct_a_list_and_a_map(lake):
    at = pl.Struct({"n": pl.Int64, "at": pl.Time})
    frame = pl.DataFrame({
        "id": [1, 2],
        "s": pl.Series([{"n": 1, "at": T(8, 30)}, None], dtype=at),
        "l": pl.Series([[T(8, 30), None], []], dtype=pl.List(pl.Time)),
        "ls": pl.Series([[{"n": 2, "at": T(9)}], None], dtype=pl.List(at)),
    })
    for table, mark in (("shops", True), ("plain", False)):
        lake.write(table, frame, mark)
    schema, rows = lake.answer("SELECT * FROM shops ORDER BY id")
    assert (schema, rows) == lake.answer("SELECT * FROM plain ORDER BY id")
    assert (schema["s"], schema["l"], schema["ls"]) == (at, pl.List(pl.Time), pl.List(at))
    assert rows == frame.rows()
    assert lake.answer("SELECT id FROM shops WHERE s.at = '08:30'")[1] == [(1,)]
    assert lake.answer("SELECT l[1] AS a, s.at AS b, ls[1].at AS c FROM shops ORDER BY id")[1] == [
        (T(8, 30), T(8, 30), T(9)), (None, None, None)]


@pytest.mark.parametrize("probe", [False, True])
@pytest.mark.parametrize("marks", ARRANGED.values(), ids=ARRANGED)
def test_writes_keyed_on_it_a_vector_over_it_a_compaction_and_an_emptied_table(lake, monkeypatch, marks, probe):
    monkeypatch.setattr(processing, "settings", dataclasses.replace(
        processing.settings, SUPERTABLE_DUCKDB_WRITE_PROBE=probe))
    _two_tables(lake, marks)

    def both(step):
        done = [step("shops", True), step("plain", False)]
        assert done[0] == done[1]
        assert lake.answer("SELECT * FROM shops ORDER BY id") == lake.answer("SELECT * FROM plain ORDER BY id")
        return done[0]

    def write(frame, keys, **options):
        return both(lambda table, mark: lake.write(table, frame, mark, keys, **options))

    write(_shops([10], [T(8, 30)]), ["opens"])
    assert (10, T(8, 30)) in lake.answer("SELECT * FROM shops")[1]
    assert (1, T(8, 30)) not in lake.answer("SELECT * FROM shops")[1]
    write(_shops([3, 10], [T(17), T(9)]), ["id"], newer_than="opens")          # 3 is stale, 10 is not
    assert set(lake.answer("SELECT * FROM shops WHERE id IN (3, 10)")[1]) == {(3, T(17, 5, 1, 250)), (10, T(9))}
    write(pl.DataFrame({"opens": [T(17, 5, 1, 250)]}), ["opens"], delete_only=True)
    assert lake.answer("SELECT id FROM shops WHERE id = 3")[1] == []

    def compact(table, mark):
        with monkeypatch.context() as patch:
            if mark:
                patch.setattr(processing, "write_parquet_with_safe_statistics", _with_the_mark)
            lake.writer.compact(role_name=ROLE, simple_name=table)
    both(compact)
    write(pl.DataFrame({"id": range(20)}), ["id"], delete_only=True)
    assert lake.answer("SELECT * FROM shops") == ({"id": pl.Int64, "opens": pl.Time}, [])


def test_what_a_query_makes_a_time_with_its_offset_is_still_refused(lake):
    lake.write("shops", _shops([1], [T(8, 30)]), True)
    for made in ("CAST(opens AS TIMETZ)", "CAST('08:30:00+02' AS TIMETZ)"):
        _frame, status, message = DataReader(
            super_name=lake.name, organization=ORG, query=f"SELECT {made} AS t FROM shops").execute(
            role_name=ROLE, engine=engine.DUCKDB)
        assert status == Status.ERROR and "TIME WITH TIME ZONE" in str(message)


# ---------------------------------------------------------------------------
# What it costs
# ---------------------------------------------------------------------------

@pytest.fixture
def footers(monkeypatch, the_engine_is_given_back):  # noqa: F811
    """The files whose footers the queries of the test read."""
    engine_in(monkeypatch, "UTC")
    schemas = decimal_scan.OrderedDict()
    monkeypatch.setattr(decimal_scan, "_SCHEMAS", schemas)
    return schemas


@pytest.mark.parametrize("how", DESCRIBED)
def test_a_table_without_a_time_is_read_as_before(lake, footers, how):
    lake.write("shops", pl.DataFrame({"id": [1], "at": [dt.datetime(2024, 1, 1)], "day": [dt.date(2024, 1, 1)]}), True)
    lake.described("shops", how)
    assert lake.answer("SELECT * FROM shops")[1] == [(1, dt.datetime(2024, 1, 1), dt.date(2024, 1, 1))]
    assert not footers


def test_statistics_that_say_the_mark_need_no_footer(lake, footers):
    _two_tables(lake, (True, False))
    lake.answer("SELECT * FROM shops")
    assert not footers


@pytest.mark.parametrize("how", DESCRIBED[1:])
@pytest.mark.parametrize("marks", [(True, False), (True,)], ids=["two files", "one file"])
def test_where_they_do_not_each_footer_is_read_once(lake, footers, marks, how):
    _two_tables(lake, marks, how)
    if how == "by 3.5.8":
        lake.answer("SELECT id FROM shops")
        assert not footers                                                  # no time is asked for
    for _ in range(3):
        lake.answer("SELECT * FROM shops")
        assert len(footers) == len(marks)


@pytest.mark.parametrize("schema, version, columns, may", [
    ({"a": "Int64", "b": "Datetime(time_unit='us', time_zone='UTC')"}, 7, 2, False),
    ({"a": "Int64", "b": "Time"}, 7, 2, True),
    ({"a": "List(Struct({'at': Time}))"}, 7, 1, True),
    ({"a": "Int64"}, 6, 1, False),                       # the last writer's schema, of a file as wide
    ({"a": "Int64"}, 6, 2, True),                        # of another file: this one holds another column
    ({"a": "Int64"}, None, None, True),
    ([{"name": "a", "type": "string"}], 7, 1, True),     # an old snapshot calls a time a string
])
def test_which_schema_rules_a_time_out(schema, version, columns, may):
    snapshot = {"schema": schema, "schema_of_files_at": version, "snapshot_version": 7,
                "resources": [{"file": "f", "columns": columns}]}
    assert data_estimator.may_hold_a_time(snapshot) is may

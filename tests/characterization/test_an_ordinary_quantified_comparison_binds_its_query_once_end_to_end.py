"""
``id IN (SELECT id FROM other)`` binds its query once, whatever else the
tables hold.

In a session that is not in UTC, DuckDB (1.5.5) turns a DATE or a timestamp
without a zone into a TIMESTAMP WITH TIME ZONE on the subquery's side of IN,
ANY and ALL by taking it for UTC.  The reader writes the cast in where the
query shows both sides, and for every other such comparison it has DuckDB
bind the query once more, to see whether the bound plan does that, and
refuses the one that does.  Binding a query opens every file of every table
again.

It was bound again for every IN, ANY and ALL of a read whose tables had a
zoned column anywhere: one more open of each data file, for a comparison of
two whole numbers.  The second bind is made now only where the left side
could hold a zone by what is known without it:

  * a column of a stored table that has none, where DuckDB can take the name
    for nothing else, needs none;
  * a left side that may be a zoned value under another name (a CTE's or a
    subquery's column, an alias ORDER BY looks at first, a column of the
    query around) is checked as it was, and refused as it was.

The reader runs here over the hermetic fake Redis with the engine in a zone
the test names (``engine_zone``), and the bind is counted, not timed.
"""
from __future__ import annotations

import datetime as dt
import uuid
from zoneinfo import ZoneInfo

import polars as pl
import pytest

from supertable.data_reader import DataReader, engine, query_sql
from supertable.data_writer import DataWriter
from supertable.engine import duckdb as engine_duckdb
from supertable.rbac.role_manager import RoleManager
from supertable.super_table import SuperTable
from tests.characterization.engine_zone import engine_in, the_engine_is_given_back  # noqa: F401
from tests.characterization.raw_files_oracle import ORG

ADMIN = "superadmin"
T = dt.datetime
ZONES = ["Europe/Budapest", "America/Los_Angeles"]

pytestmark = pytest.mark.usefixtures("the_engine_is_given_back")


def lake_of(zone: str) -> str:
    """``z`` holds a zoned column beside its ids, ``o`` ids and the DATE of
    local midnight, ``p`` ids and no time at all."""
    sup = f"bound_once_{uuid.uuid4().hex[:10]}"
    SuperTable(sup, ORG)
    midnight = T(2024, 3, 31, tzinfo=ZoneInfo(zone)).astimezone(dt.timezone.utc)
    writer = DataWriter(sup, ORG)
    for key in (1, 2, 3):
        writer.write(ADMIN, "z", pl.DataFrame({
            "id": [key], "ts": [midnight if key == 1 else midnight + dt.timedelta(hours=key)],
            "name": [f"n{key}"], "region": ["north" if key < 3 else "south"]}), [])
    writer.write(ADMIN, "o", pl.DataFrame({
        "id": [1, 2, 7], "day": [dt.date(2024, 3, 31)] * 3, "code": ["n1", "n2", "x"]}), [])
    writer.write(ADMIN, "p", pl.DataFrame({"id": [2, 3], "v": [0.5, 1.5]}), [])
    RoleManager(sup, ORG, actor_role_name=ADMIN).create_role({
        "role": "reader", "role_name": "north", "tables": {
            "z": {"filters": [{"region": {"operation": "=", "type": "value", "value": "north"}}]},
            "o": {}, "p": {}}})
    return sup


@pytest.fixture
def binds(monkeypatch):
    """How often the query is bound again for its quantified comparisons."""
    counted = []
    checks = engine_duckdb._check_quantified_temporal_casts

    def counting(cursor, query):
        counted.append(query)
        return checks(cursor, query)

    monkeypatch.setattr(engine_duckdb, "_check_quantified_temporal_casts", counting)
    return counted


def ids_on_every_route(sup: str, sql: str, role: str = ADMIN):
    got = []
    for fullscan in (False, True):
        frame, status, message = DataReader(sup, ORG, sql).execute(role, engine=engine.DUCKDB, fullscan=fullscan)
        assert str(status).endswith("OK"), f"{message} :: {sql}"
        got.append(sorted(frame.to_series(0).to_list()))
    with DataReader(sup, ORG, sql).stream(role, engine=engine.DUCKDB) as handle:
        got.append(sorted(v for batch in handle.batches() for v in batch.column(0).to_pylist()))
    got.append(sorted(row[0] for row in query_sql(ORG, sup, sql, 1000, engine.DUCKDB, role)[1]))
    assert all(ids == got[0] for ids in got), f"{got} :: {sql}"
    return got[0]


#: Comparisons whose left side has no zone by what is known before the query
#: is bound: their rows, and for the role that sees the north alone.
ORDINARY = [
    ("SELECT id FROM z WHERE id IN (SELECT id FROM o)", [1, 2], [1, 2]),
    ("SELECT x.id FROM z AS x WHERE id IN (SELECT id FROM o)", [1, 2], [1, 2]),
    ("SELECT * FROM z WHERE id NOT IN (SELECT id FROM p)", [1], [1]),
    ("SELECT id, ts FROM z WHERE id IN (SELECT id FROM p)", [2, 3], [2]),
    ("SELECT id FROM z WHERE id > ALL (SELECT id FROM o WHERE id < 2)", [2, 3], [2]),
    ("SELECT id FROM z WHERE id = ANY (SELECT id FROM z WHERE id <= 2)", [1, 2], [1, 2]),
    ("SELECT id FROM z WHERE name IN (SELECT code FROM o)", [1, 2], [1, 2]),
    ("SELECT id FROM z WHERE ts >= TIMESTAMPTZ '2024-01-01 00:00:00+00' AND id IN (SELECT id FROM o)",
     [1, 2], [1, 2]),
    ("SELECT id FROM z WHERE CAST(id AS VARCHAR) IN (SELECT substr(code, 2) FROM o)", [1, 2], [1, 2]),
    ("SELECT id FROM z WHERE id IN (SELECT id FROM o WHERE id IN (SELECT id FROM p))", [2], [2]),
    ("SELECT x.id FROM z AS x JOIN o AS y ON x.id = y.id WHERE x.id IN (SELECT id FROM p)", [2], [2]),
    ("SELECT z.id FROM z JOIN p ON z.id = p.id WHERE name IN (SELECT code FROM o)", [2], [2]),
]


@pytest.mark.parametrize("zone", ZONES)
def test_a_comparison_whose_left_side_has_no_zone_is_not_bound_again(monkeypatch, binds, zone):
    sup = lake_of(zone)
    engine_in(monkeypatch, zone)
    for sql, everyone, north in ORDINARY:
        assert ids_on_every_route(sup, sql) == everyone, sql
        assert ids_on_every_route(sup, sql, role="north") == north, sql
    assert binds == []


#: Comparisons of a zoned value with the DATE column ``o.day``, whose left
#: side is reached under another name or another way.
REACHED_OTHERWISE = [
    "SELECT id FROM z WHERE ts IN (SELECT day FROM o)",
    "WITH c AS (SELECT id AS k, ts AS id FROM z) SELECT k FROM c WHERE id IN (SELECT day FROM o)",
    "SELECT k FROM (SELECT id AS k, ts AS id FROM z) q WHERE id IN (SELECT day FROM o)",
    "SELECT id, ts AS region FROM z ORDER BY region IN (SELECT day FROM o), id",
    "SELECT id, ts AS a, a IN (SELECT day FROM o) AS b FROM z",
    "SELECT id FROM z WHERE EXISTS (SELECT 1 FROM p WHERE ts IN (SELECT day FROM o))",
    "SELECT id FROM z WHERE coalesce(ts, ts) IN (SELECT day FROM o)",
    "SELECT id FROM z WHERE (id, ts) IN (SELECT id, day FROM o)",
    "SELECT id FROM z WHERE current_timestamp IN (SELECT day FROM o)",
    "SELECT id FROM z WHERE id IN (SELECT id FROM o) AND ts IN (SELECT day FROM o)",
]


@pytest.mark.parametrize("zone", ZONES)
@pytest.mark.parametrize("sql", REACHED_OTHERWISE)
def test_a_comparison_whose_left_side_may_hold_a_zone_is_still_checked(monkeypatch, binds, zone, sql):
    sup = lake_of(zone)
    engine_in(monkeypatch, zone)
    for fullscan in (False, True):
        _, status, message = DataReader(sup, ORG, sql).execute(ADMIN, engine=engine.DUCKDB, fullscan=fullscan)
        assert str(status).endswith("ERROR") and "Cast the subquery's output to TIMESTAMPTZ" in message, message
    assert len(binds) == 2


def test_in_utc_no_query_is_bound_again(monkeypatch, binds):
    sup = lake_of("UTC")
    engine_in(monkeypatch, "UTC")
    for sql, everyone, _north in ORDINARY:
        assert ids_on_every_route(sup, sql) == everyone, sql
    assert ids_on_every_route(sup, "SELECT id FROM z WHERE ts IN (SELECT day FROM o)") == [1]
    assert binds == []

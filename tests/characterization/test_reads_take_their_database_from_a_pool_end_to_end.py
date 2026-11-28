"""
Reads take their DuckDB database from a pool, and every read is still right.

Every thread that ever read used to have a DuckDB database of its own for as
long as the thread lived.  The databases are now a pool: a read is handed the
first database no other read is open on, a new one is made only when every
database has a read open, and a database nothing reads on for five minutes is
closed.  ``SUPERTABLE_DUCKDB_POOL_MAX`` bounds the pool (reads then share a
database), and ``SUPERTABLE_DUCKDB_POOL_ENABLED=false`` keeps a database per
thread.

Here the real writer appends, upserts and deletes and the real reader reads,
from several threads, over the hermetic fake Redis.  What is checked is that
every read returns what the table holds, whichever database it was handed and
whoever read on that database before: for the administrator and for two roles
with a column list and a row filter, without a bound, with bounds of one and
two, and with the pool off.  What is counted is the databases the process
opened.
"""

from __future__ import annotations

import dataclasses
import threading
import uuid
from types import SimpleNamespace

import duckdb
import polars as pl
import pytest

from supertable.config.settings import settings
from supertable.data_reader import DataReader, Status
from supertable.data_writer import DataWriter
from supertable.engine import duckdb as engine_duckdb
from supertable.engine.engine_enum import Engine
from supertable.rbac.role_manager import RoleManager
from supertable.super_table import SuperTable
import supertable.processing as processing

ORG = "kladna-soft"
ADMIN = "superadmin"
#: Reads ``id`` and ``amount`` of the rows whose region is ``eu``.
EU_READER = "eu_two_columns"
#: Reads ``id`` and ``amount`` of the rows whose region is ``us``.
US_READER = "us_two_columns"
FILES = 4
ROWS_A_FILE = 50
THREADS = 6


def _region(i: int) -> str:
    return ("eu", "us", "apac")[i % 3]


def _frame(ids, amount=10) -> pl.DataFrame:
    ids = list(ids)
    return pl.DataFrame({"id": ids, "region": [_region(i) for i in ids],
                         "amount": [i * amount for i in ids]})


class _Counted:
    """``duckdb`` as the engine sees it, counting the databases it opens."""

    def __init__(self):
        self.opened = 0
        self._count = threading.Lock()

    def connect(self, *args, **kwargs):
        with self._count:
            self.opened += 1
        return duckdb.connect(*args, **kwargs)

    def __getattr__(self, name):
        return getattr(duckdb, name)


def _forget_everything():
    engine_duckdb.reset_shared_duckdb_state()
    processing._STATS_CACHE.clear()
    processing.forget_stats_derived()


class _Model:
    """What the table holds, kept beside the writes: id -> amount."""

    def __init__(self):
        self.rows = {}

    def put(self, ids, amount=10):
        for i in ids:
            self.rows[i] = i * amount

    def drop(self, ids):
        for i in ids:
            self.rows.pop(i, None)

    def expected(self):
        """Every read of ``READS`` and what it has to return now."""
        ids = sorted(self.rows)
        of = lambda region: [i for i in ids if _region(i) == region]    # noqa: E731
        return {
            "count": [{"n": len(ids), "s": sum(self.rows.values())}],
            "top": [{"id": i, "amount": self.rows[i]} for i in ids[-5:][::-1]],
            "by_region": [{"region": region, "n": len(of(region))}
                          for region in ("apac", "eu", "us") if of(region)],
            "eu": [{"n": len(of("eu")), "s": sum(self.rows[i] for i in of("eu"))}],
            "us": [{"n": len(of("us")), "s": sum(self.rows[i] for i in of("us"))}],
            "join": [{"n": len(ids)}],
        }


#: name -> (query, role)
READS = {
    "count": ("SELECT COUNT(*) AS n, SUM(amount) AS s FROM orders", ADMIN),
    "top": ("SELECT id, amount FROM orders ORDER BY id DESC LIMIT 5", ADMIN),
    "by_region": ("SELECT region, COUNT(*) AS n FROM orders GROUP BY region ORDER BY region", ADMIN),
    "eu": ("SELECT COUNT(*) AS n, SUM(amount) AS s FROM orders", EU_READER),
    "us": ("SELECT COUNT(*) AS n, SUM(amount) AS s FROM orders", US_READER),
    "join": ("SELECT COUNT(*) AS n FROM orders a JOIN orders b ON a.id = b.id", ADMIN),
}


@pytest.fixture
def lake(hermetic_fakeredis, monkeypatch):
    _forget_everything()
    name = f"pool_{uuid.uuid4().hex[:10]}"
    SuperTable(name, ORG)
    writer = DataWriter(super_name=name, organization=ORG)
    model = _Model()
    for part in range(FILES):                                 # a file a write
        ids = range(part * ROWS_A_FILE, (part + 1) * ROWS_A_FILE)
        writer.write(role_name=ADMIN, simple_name="orders", overwrite_columns=[], data=_frame(ids))
        model.put(ids)
    roles = RoleManager(super_name=name, organization=ORG, actor_role_name=ADMIN)
    for role, region in ((EU_READER, "eu"), (US_READER, "us")):
        roles.create_role({
            "role_name": role, "role": "reader", "tables": {"orders": {
                "columns": ["id", "amount"],
                "filters": [{"region": {"operation": "=", "type": "value", "value": region}}]}}})
    counted = _Counted()

    def configure(enabled=True, bound=0, idle=300):
        monkeypatch.setattr(engine_duckdb, "settings", dataclasses.replace(
            settings, SUPERTABLE_DUCKDB_POOL_ENABLED=enabled,
            SUPERTABLE_DUCKDB_POOL_MAX=bound, SUPERTABLE_DUCKDB_POOL_TTL_SEC=idle))
        monkeypatch.setattr(engine_duckdb, "duckdb", counted)
        engine_duckdb.reset_shared_duckdb_state()
        counted.opened = 0

    def reader(sql: str) -> DataReader:
        return DataReader(super_name=name, organization=ORG, query=sql)

    def read(what: str, fullscan: bool = False):
        sql, role = READS[what]
        frame, status, message = reader(sql).execute(
            role_name=role, engine=Engine.DUCKDB, fullscan=fullscan)
        assert status == Status.OK, message
        return frame.to_dicts()

    def append(ids) -> None:
        writer.write(role_name=ADMIN, simple_name="orders", overwrite_columns=[], data=_frame(ids))
        model.put(ids)

    def upsert(ids, amount: int) -> None:
        writer.write(role_name=ADMIN, simple_name="orders", overwrite_columns=["id"],
                     data=_frame(ids, amount=amount))
        model.put(ids, amount)

    def delete(keys) -> None:
        writer.write(role_name=ADMIN, simple_name="orders", overwrite_columns=["id"],
                     data=pl.DataFrame({"id": list(keys)}), delete_only=True)
        model.drop(keys)

    configure()
    yield SimpleNamespace(name=name, read=read, reader=reader, append=append, upsert=upsert,
                          delete=delete, configure=configure, model=model, duckdb=counted,
                          monkeypatch=monkeypatch)
    _forget_everything()


def _in_thread(function, *args, **kwargs):
    out = {}

    def run():
        try:
            out["value"] = function(*args, **kwargs)
        except BaseException as error:        # noqa: BLE001 - handed to the caller
            out["error"] = error

    thread = threading.Thread(target=run)
    thread.start()
    thread.join(120)
    assert not thread.is_alive(), "the thread did not finish"
    if "error" in out:
        raise out["error"]
    return out["value"]


def _readers_at_once(lake, rounds=2):
    """``THREADS`` threads start together and each reads every read of
    ``READS`` *rounds* times, in an order of its own.  What was wrong."""
    expected = lake.model.expected()
    names = sorted(READS)
    start = threading.Barrier(THREADS)
    wrong = []
    record = threading.Lock()

    def reader(number):
        try:
            start.wait(60)
            for step in range(rounds * len(names)):
                what = names[(number + step) % len(names)]
                got = lake.read(what, fullscan=(number + step) % 5 == 0)
                if got != expected[what]:
                    with record:
                        wrong.append((what, got, expected[what]))
        except BaseException as error:        # noqa: BLE001
            with record:
                wrong.append(repr(error))

    workers = [threading.Thread(target=reader, args=(n,)) for n in range(THREADS)]
    for worker in workers:
        worker.start()
    for worker in workers:
        worker.join(180)
    assert not any(worker.is_alive() for worker in workers)
    return wrong


def test_reader_threads_one_after_another_use_one_database(lake):
    expected = lake.model.expected()
    for what in READS:
        assert lake.read(what) == expected[what]
    for _ in range(THREADS):
        for what in ("count", "eu", "top"):
            assert _in_thread(lake.read, what) == expected[what]
    assert lake.duckdb.opened == 1
    (database,) = engine_duckdb.pool_snapshot()
    assert database["reads"] == 0 and database["connected"]


def test_a_new_threads_read_is_sent_no_view_and_no_vector_another_thread_made(lake):
    lake.delete(range(0, 40, 2))
    expected = lake.model.expected()
    assert lake.read("count") == expected["count"]            # this thread makes view and vector
    state = engine_duckdb._shared_state()
    sent = []

    class _Recording:
        def __init__(self, con):
            self._con = con

        def execute(self, sql, *args, **kwargs):
            sent.append(str(sql).split()[0])
            return self._con.execute(sql, *args, **kwargs)

        def __getattr__(self, name):
            return getattr(self._con, name)

    state["con"] = _Recording(state["con"])
    assert _in_thread(lake.read, "count") == expected["count"]
    assert "CREATE" not in sent and "DROP" not in sent and lake.duckdb.opened == 1
    (database,) = engine_duckdb.pool_snapshot()
    assert database["vector_tables"] == 1 and database["kept_views"] >= 1


@pytest.mark.parametrize("enabled, bound", [(True, 0), (True, 1), (True, 2), (False, 0)],
                         ids=["no bound", "one database", "two databases", "pool off"])
def test_readers_at_once_read_what_the_table_holds_after_every_write(lake, enabled, bound):
    lake.configure(enabled=enabled, bound=bound)
    assert _readers_at_once(lake) == []
    lake.append(range(200, 230))
    assert _readers_at_once(lake) == []
    lake.upsert(range(10, 60, 5), amount=7)
    assert _readers_at_once(lake) == []
    lake.delete(range(100, 160, 3))
    assert _readers_at_once(lake) == []
    lake.delete(range(1, 30, 2))
    lake.append(range(300, 310))
    assert _readers_at_once(lake) == []

    if not enabled:
        assert engine_duckdb.pool_snapshot() == []
        assert 1 <= lake.duckdb.opened <= 5 * THREADS         # a database for each thread that read
        return
    snapshot = engine_duckdb.pool_snapshot()
    assert [database["reads"] for database in snapshot] == [0] * len(snapshot)
    assert 1 <= len(snapshot) <= (bound or THREADS)
    assert lake.duckdb.opened <= (bound or THREADS)           # never one for every thread that read
    # and one reader after the storm is handed the first database again
    assert lake.read("count") == lake.model.expected()["count"]
    assert engine_duckdb.pool_snapshot()[0]["reads"] == 0


def test_the_pool_and_a_database_for_each_thread_return_the_same_rows(lake):
    lake.delete(range(0, 200, 7))
    lake.upsert(range(3, 90, 11), amount=3)
    by_setting = {}
    for label, enabled, bound in (("each thread", False, 0), ("pool", True, 0), ("one", True, 1)):
        lake.configure(enabled=enabled, bound=bound)
        by_setting[label] = {what: _in_thread(lake.read, what) for what in sorted(READS)}
        by_setting[label + " fullscan"] = {what: lake.read(what, fullscan=True) for what in sorted(READS)}
    expected = lake.model.expected()
    for label, got in by_setting.items():
        assert got == expected, label


def test_streams_open_at_once_under_a_bound_of_one_are_both_right(lake):
    lake.configure(bound=1)
    lake.delete(range(0, 50, 5))
    ids = sorted(lake.model.rows)
    theirs = _in_thread(lambda: lake.reader("SELECT id FROM orders ORDER BY id").stream(
        role_name=ADMIN, engine=Engine.DUCKDB, batch_rows=16))
    mine = lake.reader("SELECT id, amount FROM orders ORDER BY id").stream(
        role_name=EU_READER, engine=Engine.DUCKDB, batch_rows=16)
    assert [entry["reads"] for entry in engine_duckdb.pool_snapshot()] == [2]
    got_mine = [row["id"] for batch in mine.batches() for row in batch.to_pylist()]
    assert got_mine == [i for i in ids if _region(i) == "eu"]
    assert [entry["reads"] for entry in engine_duckdb.pool_snapshot()] == [1]
    got_theirs = _in_thread(
        lambda: [row["id"] for batch in theirs.batches() for row in batch.to_pylist()])
    assert got_theirs == ids
    assert [entry["reads"] for entry in engine_duckdb.pool_snapshot()] == [0]
    assert lake.duckdb.opened == 1


def test_a_database_closed_for_being_idle_is_made_again_when_it_is_needed(lake):
    lake.configure(idle=300)

    class _Clock:
        now = 1000.0

        def __call__(self):
            return self.now

    clock = _Clock()
    lake.monkeypatch.setattr(engine_duckdb._POOL, "_time", clock)
    expected = lake.model.expected()
    assert _readers_at_once(lake, rounds=1) == []
    databases = len(engine_duckdb.pool_snapshot())
    assert 1 <= databases <= THREADS and lake.duckdb.opened == databases
    clock.now += 301
    assert lake.read("count") == expected["count"]
    assert len(engine_duckdb.pool_snapshot()) == 1            # all but the first were idle too long
    lake.append(range(400, 420))
    assert _readers_at_once(lake, rounds=1) == []             # made again as readers come at once
    assert lake.read("eu") == lake.model.expected()["eu"]

"""
Reads take their DuckDB database from a pool.

Every thread that ever read used to have a DuckDB database of its own for as
long as the thread lived: its own engine threads and buffer pool, its own copy
of every deletion-vector table, its own kept views.  A server with 64 worker
threads held 64 databases whatever its load, and a thread's first read met a
database that had never seen its table.

The databases are now a pool (``supertable.engine.duckdb._DatabasePool``).  A
read is handed one for as long as its stream is open:

1. the database this thread already has a read open on, when no other thread
   reads on it;
2. else the first database no read is open on;
3. else a new one, while the pool is under ``SUPERTABLE_DUCKDB_POOL_MAX``;
4. else the database with the fewest reads open on it.

A database nothing reads on for ``SUPERTABLE_DUCKDB_POOL_TTL_SEC`` is closed,
never the first.  Everything sent on a database's own connection is sent under
that database's lock; the query runs on a cursor, outside it.

Two groups: the pool by itself (a clock and a thread identity that are set,
no DuckDB), and the engine's real stream over real files, from several
threads.
"""

from __future__ import annotations

import dataclasses
import gc
import threading
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import duckdb
import pyarrow as pa
import pytest

import supertable.engine.duckdb as engine_duckdb
import supertable.engine.engine_common as ec
from supertable.config.settings import settings as real_settings
from supertable.data_classes import RbacViewDef, Reflection, SuperSnapshot, TombstoneDef
from supertable.engine.engine_config import EngineRuntimeConfig
from supertable.utils.sql_parser import SQLParser

RUNTIME = EngineRuntimeConfig(
    engine_lite_max_bytes=0, engine_spark_min_bytes=0, engine_freshness_sec=0,
    duckdb_memory_limit="256MB", duckdb_io_multiplier=1.0, duckdb_threads=2,
    duckdb_http_timeout=None, duckdb_external_cache_size="",
)


# --------------------------------------------------------------------------
# The pool by itself
# --------------------------------------------------------------------------

class _Clock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now


class _Closes:
    """Stands for a database's connection: counts how often it is closed, and
    whether the pool's lock was held while it was."""

    def __init__(self, pool=None):
        self.closed = 0
        self.under_the_pools_lock = []
        self._pool = pool

    def close(self):
        self.closed += 1
        if self._pool is not None:
            self.under_the_pools_lock.append(self._pool._lock.locked())


def _pool_settings(monkeypatch, **changes):
    values = dict(SUPERTABLE_DUCKDB_POOL_ENABLED=True, SUPERTABLE_DUCKDB_POOL_MAX=0,
                  SUPERTABLE_DUCKDB_POOL_TTL_SEC=300)
    values.update(changes)
    current = getattr(engine_duckdb, "settings", real_settings)
    monkeypatch.setattr(engine_duckdb, "settings", dataclasses.replace(current, **values))


@pytest.fixture
def pool(monkeypatch):
    """A pool of its own, with a clock and a thread identity the test sets."""
    _pool_settings(monkeypatch)
    clock, who = _Clock(), {"thread": 1}
    made = engine_duckdb._DatabasePool(time_fn=clock, ident_fn=lambda: who["thread"])

    taken = []

    def take(thread, keep=True):
        who["thread"] = thread
        lease = made.checkout()
        if keep:
            # a lease nothing refers to any more gives its hold back, like a
            # stream that was dropped: the tests' reads stay open until they
            # are given back in so many words
            taken.append(lease)
        return lease

    def order(lease):
        return made._databases.index(lease.database)

    return SimpleNamespace(pool=made, clock=clock, who=who, take=take, order=order,
                           monkeypatch=monkeypatch)


def test_a_read_after_another_is_handed_the_same_database(pool):
    first = pool.take(1)
    first.release()
    second = pool.take(2)                     # another thread, later
    assert second.database is first.database
    second.release()
    assert len(pool.pool._databases) == 1 and first.database.holders == {}


def test_reads_open_at_once_on_two_threads_have_a_database_each(pool):
    a, b, c = pool.take(1), pool.take(2), pool.take(3)
    assert [pool.order(lease) for lease in (a, b, c)] == [0, 1, 2]
    assert a.database.holders == {1: 1} and b.database.holders == {2: 1}


def test_a_threads_overlapping_reads_share_its_database(pool):
    first, second, third = pool.take(1), pool.take(1), pool.take(1)
    assert first.database is second.database is third.database
    assert first.database.holders == {1: 3} and len(pool.pool._databases) == 1
    second.release()
    assert first.database.holders == {1: 2}
    first.release()
    third.release()
    assert first.database.holders == {}


def test_the_first_free_database_is_handed_out(pool):
    a, b, c = pool.take(1), pool.take(2), pool.take(3)
    a.release()
    b.release()                               # the first two are free, the third is read on
    assert pool.order(pool.take(4)) == 0      # not the one used last, not a new one
    assert pool.order(pool.take(5)) == 1
    assert pool.order(pool.take(6)) == 3 and len(pool.pool._databases) == 4
    c.release()


def test_a_thread_stays_on_the_database_it_reads_on(pool):
    a = pool.take(1)
    b = pool.take(2)                          # the first was taken: thread 2 is on the second
    a.release()                               # the first is free again
    again = pool.take(2)                      # thread 2 has a read open on the second
    assert again.database is b.database and b.database.holders == {2: 2}
    b.release()
    again.release()
    assert pool.order(pool.take(2)) == 0      # with nothing open, the first free one


def test_a_database_two_threads_read_on_is_not_one_threads_own(pool):
    pool.monkeypatch.setattr(engine_duckdb, "settings", dataclasses.replace(
        engine_duckdb.settings, SUPERTABLE_DUCKDB_POOL_MAX=1))
    a, b = pool.take(1), pool.take(2)         # at a bound of one they share
    assert a.database is b.database and a.database.holders == {1: 1, 2: 1}
    pool.monkeypatch.setattr(engine_duckdb, "settings", dataclasses.replace(
        engine_duckdb.settings, SUPERTABLE_DUCKDB_POOL_MAX=0))
    # thread 1 reads on a database that is not its own alone: its next read
    # does not join it, it is handed one nobody reads on
    assert pool.order(pool.take(1)) == 1


def test_at_the_bound_a_read_shares_the_database_with_the_fewest_reads(pool):
    pool.monkeypatch.setattr(engine_duckdb, "settings", dataclasses.replace(
        engine_duckdb.settings, SUPERTABLE_DUCKDB_POOL_MAX=2))
    a, b = pool.take(1), pool.take(2)
    assert [pool.order(a), pool.order(b)] == [0, 1]
    c = pool.take(3)                          # both have one read: the first of them
    assert pool.order(c) == 0 and len(pool.pool._databases) == 2
    d = pool.take(4)                          # the second has fewer now
    assert pool.order(d) == 1
    e = pool.take(5)
    assert pool.order(e) == 0
    assert a.database.holders == {1: 1, 3: 1, 5: 1} and b.database.holders == {2: 1, 4: 1}
    for lease in (a, c, e):
        lease.release()
    assert pool.order(pool.take(6)) == 0      # free again: handed out whole


def test_a_bound_of_one_is_one_database_for_every_read(pool):
    pool.monkeypatch.setattr(engine_duckdb, "settings", dataclasses.replace(
        engine_duckdb.settings, SUPERTABLE_DUCKDB_POOL_MAX=1))
    leases = [pool.take(thread) for thread in range(1, 9)]
    assert len({id(lease.database) for lease in leases}) == 1
    assert sum(leases[0].database.holders.values()) == 8 and len(pool.pool._databases) == 1


def test_without_a_bound_no_read_shares_with_another_threads(pool):
    leases = [pool.take(thread) for thread in range(1, 41)]
    assert len({id(lease.database) for lease in leases}) == 40
    assert all(len(lease.database.holders) == 1 for lease in leases)


def test_the_bound_is_read_when_a_database_is_asked_for(pool):
    a, b = pool.take(1), pool.take(2)
    pool.monkeypatch.setattr(engine_duckdb, "settings", dataclasses.replace(
        engine_duckdb.settings, SUPERTABLE_DUCKDB_POOL_MAX=2))
    assert pool.order(pool.take(3)) == 0 and len(pool.pool._databases) == 2
    pool.monkeypatch.setattr(engine_duckdb, "settings", dataclasses.replace(
        engine_duckdb.settings, SUPERTABLE_DUCKDB_POOL_MAX=0))
    assert pool.order(pool.take(4)) == 2


def test_a_database_nothing_reads_on_is_closed_after_the_idle_time(pool):
    a, b, c = pool.take(1), pool.take(2), pool.take(3)
    connections = []
    for lease in (a, b, c):
        lease.database.state["con"] = _Closes()
        connections.append(lease.database.state["con"])
    kept_by_c = c.database.registries()
    for lease in (a, b, c):
        lease.release()
    pool.clock.now += 299
    pool.take(1).release()                    # just under the idle time: all three stay
    assert len(pool.pool._databases) == 3 and [con.closed for con in connections] == [0, 0, 0]
    pool.clock.now += 300                     # the second and third went unused for 599 s
    pool.take(1).release()
    assert len(pool.pool._databases) == 1 and [con.closed for con in connections] == [0, 1, 1]
    # what lived in a closed database is forgotten with it
    assert c.database.state == {"con": None, "httpfs": False, "file_access": None,
                                "tombstone_cache": None, "kept_views": None}
    assert kept_by_c[0] is not None


def test_the_first_database_is_never_closed_for_being_idle(pool):
    a, b = pool.take(1), pool.take(2)
    a.database.state["con"] = first = _Closes()
    b.database.state["con"] = second = _Closes()
    a.release()
    pool.clock.now += 100_000                 # the first idle for a day, the second read on
    # thread 2 reads on the database it has a read open on, so nothing has
    # used the first by the time the pool looks for idle databases
    pool.take(2).release()
    assert first.closed == 0 and second.closed == 0 and len(pool.pool._databases) == 2
    assert a.database.holders == {} and pool.pool.snapshot()[0]["idle_seconds"] == 100_000
    b.release()
    pool.clock.now += 100_000
    pool.take(3).release()                    # on the first; the second has had its idle time
    assert first.closed == 0 and second.closed == 1 and len(pool.pool._databases) == 1


def test_a_database_with_a_read_open_is_not_closed_however_long(pool):
    a, b = pool.take(1), pool.take(2)
    b.database.state["con"] = con = _Closes()
    pool.clock.now += 100_000
    a.release()
    pool.take(1).release()
    assert con.closed == 0 and len(pool.pool._databases) == 2
    b.release()                               # idle from now, not from when it was taken
    pool.clock.now += 299
    pool.take(1).release()
    assert con.closed == 0
    pool.clock.now += 2
    pool.take(1).release()
    assert con.closed == 1


def test_an_idle_time_of_nothing_closes_a_database_with_its_last_read(pool):
    pool.monkeypatch.setattr(engine_duckdb, "settings", dataclasses.replace(
        engine_duckdb.settings, SUPERTABLE_DUCKDB_POOL_TTL_SEC=0))
    a, b = pool.take(1), pool.take(2)
    again = pool.take(2)
    b.database.state["con"] = con = _Closes()
    b.release()
    assert con.closed == 0                    # one read of its two is still open
    again.release()
    assert con.closed == 1 and len(pool.pool._databases) == 1
    a.release()
    assert len(pool.pool._databases) == 1     # the first stays


def test_a_database_whose_connection_is_in_use_is_left_for_the_next_sweep(pool):
    """A stream closing on another thread gives its hold back only after its
    teardown; a sweep that finds the connection's lock taken does not wait
    for it and does not close the database under it."""
    a, b = pool.take(1), pool.take(2)
    b.database.state["con"] = con = _Closes()
    b.release()
    pool.clock.now += 1000
    taken, let_go = threading.Event(), threading.Event()

    def use_the_connection():
        with b.database.lock:
            taken.set()
            let_go.wait(10)

    thread = threading.Thread(target=use_the_connection)
    thread.start()
    assert taken.wait(10)
    try:
        pool.take(1).release()                # a sweep: does not block, does not close
        assert con.closed == 0 and len(pool.pool._databases) == 2
    finally:
        let_go.set()
        thread.join()
    pool.take(1).release()
    assert con.closed == 1 and len(pool.pool._databases) == 1
    a.release()


def test_a_hold_is_given_back_once(pool):
    a, again = pool.take(1), pool.take(1)
    a.release()
    a.release()
    a.release()
    assert again.database.holders == {1: 1}   # the other read of the thread is still counted
    again.release()
    assert again.database.holders == {}


def test_a_hold_given_back_by_another_thread_is_the_openers(pool):
    a = pool.take(1)
    pool.who["thread"] = 2                    # thread 2 closes thread 1's stream
    a.release()
    assert a.database.holders == {}


def test_a_hold_is_given_back_without_waiting_for_the_pools_lock(pool):
    """A stream can be closed where the collector runs (an iterator over its
    batches that is dropped), which can be inside one of the pool's own
    methods, on the same thread, with its lock held."""
    a = pool.take(1)
    assert pool.pool._lock.acquire(timeout=5)
    try:
        a.release()                           # returns; it does not wait for the lock
        assert a.database.holders == {1: 1}   # and is not counted off under someone else's lock
    finally:
        pool.pool._lock.release()
    b = pool.take(2)                          # whoever takes the lock next counts it off
    assert b.database is a.database and a.database.holders == {2: 1}
    a.release()                               # after the fact: nothing more to give back
    assert pool.pool.snapshot()[0]["reads"] == 1


def test_a_lease_that_is_lost_gives_its_hold_back_when_it_is_collected(pool):
    """A stream dropped without being closed, or an interrupt before there
    was a stream.  The finalizer takes no lock either."""
    a = pool.take(1, keep=False)
    database = a.database
    assert pool.pool._lock.acquire(timeout=5)
    try:
        del a
        gc.collect()
        assert database.holders == {1: 1}
    finally:
        pool.pool._lock.release()
    assert pool.pool.snapshot()[0]["reads"] == 0 and database.holders == {}


def test_what_a_lost_stream_left_on_the_connection_is_queued_for_the_next_read(pool):
    a = pool.take(1, keep=False)
    database = a.database
    left = engine_duckdb._Leftovers(None, [], [], [], None, [], None)
    a.leaves(left)
    del a
    gc.collect()
    assert not database.leftovers             # nothing is done where the collector runs
    b = pool.take(2)
    assert b.database is database and list(database.leftovers) == [left]
    # a stream that closed has undone its own: nothing is queued for it
    b.leaves(engine_duckdb._Leftovers(None, [], [], [], None, [], None))
    b.leaves(None)
    b.release()
    assert pool.pool.snapshot()[0]["reads"] == 0 and list(database.leftovers) == [left]


def test_reset_closes_what_nothing_reads_on_and_lets_the_rest_go(pool):
    a, b = pool.take(1), pool.take(2)
    a.database.state["con"] = first = _Closes()
    b.database.state["con"] = second = _Closes()
    a.release()                               # nothing reads on the first; a read is open on the second
    pool.pool.reset()
    # closing a connection closes the cursors made from it: the one a read is
    # open on is let go, and DuckDB closes it when that read's stream has
    assert (first.closed, second.closed) == (1, 0) and pool.pool._databases == []
    assert a.database.state["con"] is None and b.database.state["con"] is None
    b.release()                               # a late give-back is harmless
    assert pool.pool._databases == []
    assert pool.order(pool.take(1)) == 0      # and the pool starts again


def test_an_idle_database_is_closed_outside_the_pools_lock(pool):
    """Closing a database takes as long as freeing what it holds; nobody
    asking for a database waits for that."""
    a, b, c = pool.take(1), pool.take(2), pool.take(3)
    cons = []
    for lease in (b, c):
        lease.database.state["con"] = _Closes(pool.pool)
        cons.append(lease.database.state["con"])
    b.release()
    c.release()
    pool.clock.now += 301
    pool.take(1).release()                    # closed by a read that starts (on thread 1's own) ...
    assert [con.under_the_pools_lock for con in cons] == [[False], [False]]
    d = pool.take(5)
    d.database.state["con"] = last = _Closes(pool.pool)
    d.release()
    pool.clock.now += 301
    a.release()                               # ... and by one that ends
    assert last.under_the_pools_lock == [False] and len(pool.pool._databases) == 1


def test_a_new_thread_does_not_pass_for_one_that_has_ended(monkeypatch):
    """A thread's identifier is handed to a new thread once its owner has
    ended, and a stream can outlive the thread that opened it: the pool
    knows a thread by a token of its own."""
    _pool_settings(monkeypatch)
    made = engine_duckdb._DatabasePool()
    kept, reused = [], 0
    for _ in range(40):
        seen = {}

        def take():
            seen["ident"] = threading.get_ident()
            seen["lease"] = made.checkout()   # its stream is handed on; the thread ends

        thread = threading.Thread(target=take)
        thread.start()
        thread.join()
        if kept and kept[-1][0] == seen["ident"]:
            reused += 1
        kept.append((seen["ident"], seen["lease"]))
        if reused >= 3:
            break
    if not reused:
        pytest.skip("no thread identifier was reused on this platform")
    # every read is still open: none of the threads was put on another's database
    assert len({id(lease.database) for _, lease in kept}) == len(kept)
    assert all(sum(lease.database.holders.values()) == 1 for _, lease in kept)


def test_peek_holds_nothing_and_is_what_the_next_read_is_handed(pool):
    pool.who["thread"] = 1
    seen = pool.pool.peek()
    assert seen.holders == {} and len(pool.pool._databases) == 1
    assert pool.pool.peek() is seen           # asking twice makes no second database
    assert seen.state["tombstone_cache"] is not None and seen.state["kept_views"] is not None
    a = pool.take(1)
    assert a.database is seen
    pool.who["thread"] = 2
    other = pool.pool.peek()                  # thread 2 would be handed another
    assert other is not seen and pool.take(2).database is other
    pool.who["thread"] = 1
    assert pool.pool.peek() is seen           # thread 1 stays on its own


def test_the_snapshot_describes_each_database(pool):
    a, b = pool.take(1), pool.take(1)
    c = pool.take(2)
    c.database.state["con"] = _Closes()
    c.release()
    pool.clock.now += 7
    assert pool.pool.snapshot() == [
        {"connected": False, "reads": 2, "threads": 1, "idle_seconds": 0.0,
         "file_access": None, "vector_tables": 0, "kept_views": 0},
        {"connected": True, "reads": 0, "threads": 0, "idle_seconds": 7.0,
         "file_access": None, "vector_tables": 0, "kept_views": 0},
    ]
    a.release()
    b.release()


@pytest.mark.parametrize("value, expected", [(3, 3), ("4", 4), (None, 9), ("many", 9), (0, 0)])
def test_a_setting_that_is_no_number_falls_back(monkeypatch, value, expected):
    monkeypatch.setattr(engine_duckdb, "settings", SimpleNamespace(SUPERTABLE_DUCKDB_POOL_MAX=value))
    assert engine_duckdb._setting_int("SUPERTABLE_DUCKDB_POOL_MAX", 9) == expected
    assert engine_duckdb._setting_int("SUPERTABLE_NOT_A_SETTING", 9) == 9


def test_the_defaults_are_a_bounded_pool_and_five_minutes_idle():
    assert real_settings.SUPERTABLE_DUCKDB_POOL_ENABLED is True
    assert real_settings.SUPERTABLE_DUCKDB_POOL_MAX == 4
    assert real_settings.SUPERTABLE_DUCKDB_POOL_TTL_SEC == 300


def test_the_settings_are_read_from_the_environment(monkeypatch):
    from supertable.config import settings as settings_module

    monkeypatch.setenv("SUPERTABLE_DUCKDB_POOL_ENABLED", "false")
    monkeypatch.setenv("SUPERTABLE_DUCKDB_POOL_MAX", "4")
    monkeypatch.setenv("SUPERTABLE_DUCKDB_POOL_TTL_SEC", "60")
    built = settings_module._build_settings()
    assert (built.SUPERTABLE_DUCKDB_POOL_ENABLED, built.SUPERTABLE_DUCKDB_POOL_MAX,
            built.SUPERTABLE_DUCKDB_POOL_TTL_SEC) == (False, 4, 60)


# --------------------------------------------------------------------------
# The engine's real stream, from several threads
# --------------------------------------------------------------------------

@pytest.fixture
def table(tmp_path, duckdb_con):
    """Three files of one table and a deletion vector in two parts that takes
    three rows away."""
    def write(name, sql):
        path = str(tmp_path / name)
        duckdb_con.execute(f"COPY ({sql}) TO '{path}' (FORMAT parquet)")
        return path

    files = [
        write("a.parquet", "SELECT i AS id, CASE WHEN i % 2 = 0 THEN 'eu' ELSE 'us' END AS region, "
                           "i * 10 AS amount, i AS __rowid__, 1000 + i AS __timestamp__ "
                           "FROM range(1, 5) t(i)"),
        write("b.parquet", "SELECT i AS id, 'eu' AS region, i * 10 AS amount, "
                           "i AS __rowid__, 2000 + i AS __timestamp__ FROM range(5, 9) t(i)"),
        write("c.parquet", "SELECT i AS id, 'apac' AS region, i * 10 AS amount, "
                           "i AS __rowid__, 3000 + i AS __timestamp__ FROM range(9, 11) t(i)"),
    ]
    parts = [
        write("dv-1.parquet", "SELECT 'a.parquet' AS __file__, 2 AS __rowid__"),
        write("dv-2.parquet", "SELECT 'b.parquet' AS __file__, r AS __rowid__ FROM (VALUES (7), (8)) v(r)"),
    ]
    return SimpleNamespace(files=files, parts=parts)


def _settings(monkeypatch, **changes):
    values = dict(
        STORAGE_TYPE="LOCAL", STORAGE_BUCKET="", STORAGE_ENDPOINT_URL="",
        STORAGE_ACCESS_KEY="", STORAGE_SECRET_KEY="", STORAGE_SESSION_TOKEN="",
        SUPERTABLE_DUCKDB_FILE_ACCESS_LOCK=True,
        SUPERTABLE_DUCKDB_FILE_ACCESS_DIRECTORIES="",
        SUPERTABLE_DUCKDB_ALLOW_EXTENSION_DOWNLOAD=False,
        SUPERTABLE_DUCKDB_EXTERNAL_CACHE_SIZE="",
        SUPERTABLE_DUCKDB_MATERIALIZE="view",
        SUPERTABLE_DUCKDB_VIEW_CACHE_MAX=16,
        SUPERTABLE_DUCKDB_VIEW_CACHE_TTL_SEC=300,
        SUPERTABLE_DUCKDB_VIEW_CACHE_MAX_CHARS=4 * 1024 * 1024,
        SUPERTABLE_DUCKDB_POOL_ENABLED=True,
        SUPERTABLE_DUCKDB_POOL_MAX=0,
        SUPERTABLE_DUCKDB_POOL_TTL_SEC=300,
    )
    values.update(changes)
    changed = dataclasses.replace(real_settings, **values)
    monkeypatch.setattr(ec, "settings", changed)
    monkeypatch.setattr(engine_duckdb, "settings", changed)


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


@pytest.fixture
def lake(tmp_path, monkeypatch, table):
    """``table``'s files as a table of a lake, read by the engine."""
    monkeypatch.setattr(ec, "get_app_home", lambda: str(tmp_path))
    monkeypatch.chdir(tmp_path)
    _settings(monkeypatch)
    counted = _Counted()
    monkeypatch.setattr(engine_duckdb, "duckdb", counted)
    engine_duckdb.reset_shared_duckdb_state()
    ec.reset_httpfs_configuration()
    yield SimpleNamespace(tmp=tmp_path, files=table.files, parts=table.parts,
                          monkeypatch=monkeypatch, duckdb=counted)
    engine_duckdb.reset_shared_duckdb_state()
    ec.reset_httpfs_configuration()


def _stream(lake, query, vector=None, cache_key=None, role=None, engine=None):
    engine = engine or engine_duckdb.DuckDBEngine()
    supers = [SuperSnapshot(
        super_name="lake", simple_name="emp", simple_version=1,
        files=list(lake.files), columns={"id", "region", "amount"},
        column_types={"id": "Int64", "region": "String", "amount": "Int64"},
    )]
    reflection = Reflection(storage_type="LOCAL", reflection_bytes=0,
                            total_reflections=1, supers=supers)
    parser = SQLParser("lake", query, "duckdb")
    for definition in parser.get_table_tuples():
        if vector:
            reflection.tombstone_views[definition.alias] = TombstoneDef(
                tombstone_path=list(vector), cache_key=cache_key)
        if role:
            reflection.rbac_views[definition.alias] = role
    return engine.stream(
        reflection, parser, SimpleNamespace(temp_dir=str(lake.tmp / "spill")),
        lambda *_: None, engine_config=RUNTIME, batch_rows=4,
    )


def _rows(handle):
    return pa.Table.from_batches(list(handle.batches()), schema=handle.schema).to_pylist()


def _read(lake, query, **kwargs):
    return _rows(_stream(lake, query, **kwargs))


def _in_thread(function, *args, **kwargs):
    """Run *function* on a thread of its own; its result, or its exception."""
    out = {}

    def run():
        try:
            out["value"] = function(*args, **kwargs)
        except BaseException as error:        # noqa: BLE001 - handed to the caller
            out["error"] = error

    thread = threading.Thread(target=run)
    thread.start()
    thread.join(60)
    assert not thread.is_alive(), "the thread did not finish"
    if "error" in out:
        raise out["error"]
    return out["value"]


def _databases():
    return engine_duckdb._POOL._databases


def _views(con):
    return sorted(name for (name,) in con.execute(
        "SELECT view_name FROM duckdb_views() WHERE NOT internal").fetchall())


def _tables(con):
    return sorted(name for (name,) in con.execute(
        "SELECT table_name FROM duckdb_tables()").fetchall())


IDS = "SELECT id FROM emp ORDER BY id"
ALL = [{"id": n} for n in range(1, 11)]
LEFT = [{"id": n} for n in (1, 3, 4, 5, 6, 9, 10)]          # what the vector leaves


def test_threads_that_read_one_after_another_share_one_database(lake):
    assert _read(lake, IDS) == ALL
    for _ in range(6):
        assert _in_thread(_read, lake, IDS) == ALL
    assert lake.duckdb.opened == 1 and len(_databases()) == 1
    assert engine_duckdb.pool_snapshot()[0]["reads"] == 0
    # every stream closed and undid what it had made: nothing is left for a later read to undo
    assert not _databases()[0].leftovers


def test_a_threads_first_read_finds_the_view_and_the_vector_table_another_left(lake):
    """What a database keeps between reads is there for whichever thread
    reads on it next: no second pass over the files, no second vector."""
    assert _read(lake, IDS, vector=lake.parts, cache_key="lake/emp/tombstone/v1") == LEFT
    con = _databases()[0].state["con"]
    views, tables = _views(con), _tables(con)
    assert len(views) == 1 and len(tables) == 1

    def on_a_new_thread():
        rows = _read(lake, IDS, vector=lake.parts, cache_key="lake/emp/tombstone/v1")
        return rows, _views(con), _tables(con)

    assert _in_thread(on_a_new_thread) == (LEFT, views, tables)
    snapshot = engine_duckdb.pool_snapshot()
    assert len(snapshot) == 1 and snapshot[0]["vector_tables"] == 1 and snapshot[0]["kept_views"] == 1


def test_reads_open_at_once_on_two_threads_have_a_database_each(lake):
    opened, close_it = threading.Event(), threading.Event()

    def hold_a_stream_open():
        handle = _stream(lake, IDS)
        opened.set()
        close_it.wait(30)
        return _rows(handle)

    result = {}
    thread = threading.Thread(target=lambda: result.update(rows=hold_a_stream_open()))
    thread.start()
    assert opened.wait(30)
    try:
        mine = _stream(lake, IDS)
        assert [entry["reads"] for entry in engine_duckdb.pool_snapshot()] == [1, 1]
        first, second = _databases()
        assert first.state["con"] is not second.state["con"]
        assert first.state["kept_views"] is not second.state["kept_views"]
        assert first.state["tombstone_cache"] is not second.state["tombstone_cache"]
        assert _rows(mine) == ALL
    finally:
        close_it.set()
        thread.join(30)
    assert result["rows"] == ALL and lake.duckdb.opened == 2
    assert [entry["reads"] for entry in engine_duckdb.pool_snapshot()] == [0, 0]
    # with nothing open, the next read is on the first database again
    handle = _stream(lake, IDS)
    assert [entry["reads"] for entry in engine_duckdb.pool_snapshot()] == [1, 0]
    assert _rows(handle) == ALL and lake.duckdb.opened == 2


def test_a_threads_overlapping_reads_are_on_one_database(lake):
    first = _stream(lake, IDS)
    second = _stream(lake, "SELECT region, amount FROM emp ORDER BY amount")
    third = _stream(lake, IDS)
    assert engine_duckdb.pool_snapshot() == [
        {"connected": True, "reads": 3, "threads": 1, "idle_seconds": 0.0,
         "file_access": ec.FILE_ACCESS_LOCAL, "vector_tables": 0, "kept_views": 2}]
    assert _rows(third) == ALL and _rows(first) == ALL and len(_rows(second)) == 10
    assert engine_duckdb.pool_snapshot()[0]["reads"] == 0 and lake.duckdb.opened == 1


def test_a_stream_closed_by_another_thread_gives_its_database_back(lake):
    handle = _stream(lake, IDS, role=RbacViewDef(allowed_columns=["id"], where_clause="id > 2"))
    con = _databases()[0].state["con"]
    kept = {entry["name"] for entry in _databases()[0].state["kept_views"].snapshot()}
    assert engine_duckdb.pool_snapshot()[0]["reads"] == 1
    _in_thread(handle.close)
    assert engine_duckdb.pool_snapshot()[0]["reads"] == 0
    assert set(_views(con)) == kept           # its own views are gone, the kept ones stay
    assert all(entry["ref_count"] == 0
               for entry in _databases()[0].state["kept_views"].snapshot())
    # and the thread that closed it is handed the same database for a read of its own
    assert _in_thread(_read, lake, IDS) == ALL and lake.duckdb.opened == 1


def test_a_stream_dropped_unclosed_gives_its_database_back_when_collected(lake):
    handle = _stream(lake, IDS)
    assert handle.reader.read_next_batch().num_rows == 4
    assert engine_duckdb.pool_snapshot()[0]["reads"] == 1
    del handle
    gc.collect()
    assert engine_duckdb.pool_snapshot()[0]["reads"] == 0
    # another thread's read is handed the database nothing reads on any more
    assert _in_thread(_read, lake, IDS) == ALL and lake.duckdb.opened == 1


def test_a_stream_closed_and_then_collected_gives_back_once(lake):
    first, second = _stream(lake, IDS), _stream(lake, IDS)
    first.close()
    del first
    gc.collect()
    assert engine_duckdb.pool_snapshot()[0]["reads"] == 1   # the second is still counted
    second.close()
    assert engine_duckdb.pool_snapshot()[0]["reads"] == 0


@pytest.mark.parametrize("failure", ["query", "table", "connection", "views", "interrupt"])
def test_a_read_that_fails_gives_its_database_back(lake, failure):
    assert _read(lake, IDS) == ALL
    engine = engine_duckdb.DuckDBEngine()
    expected = Exception
    query = IDS
    if failure == "query":
        query = "SELECT no_such_column FROM emp"
    elif failure == "table":
        lake.monkeypatch.setattr(engine, "_query_tables", _raise(PermissionError("no")))
        expected = PermissionError
    elif failure == "connection":
        lake.monkeypatch.setattr(engine, "_get_connection", _raise(RuntimeError("no database")))
        expected = RuntimeError
    elif failure == "views":
        lake.monkeypatch.setattr(engine, "_build_view_chain", _raise(RuntimeError("no view")))
        expected = RuntimeError
    else:
        lake.monkeypatch.setattr(engine, "_build_view_chain", _raise(KeyboardInterrupt()))
        expected = KeyboardInterrupt
    with pytest.raises(expected):
        _stream(lake, query, engine=engine)
    assert [entry["reads"] for entry in engine_duckdb.pool_snapshot()] == [0]
    assert getattr(engine_duckdb._ACTIVE, "database", None) is None
    assert _in_thread(_read, lake, IDS) == ALL and len(_databases()) == 1


def _raise(error):
    def function(*args, **kwargs):
        raise error
    return function


def test_whatever_fails_in_a_read_its_database_is_given_back(lake):
    """Also where the failure is none the read's own teardown sees."""
    assert _read(lake, IDS) == ALL
    engine = engine_duckdb.DuckDBEngine()
    for error in (RuntimeError("anywhere"), KeyboardInterrupt()):
        lake.monkeypatch.setattr(engine, "_stream", _raise(error))
        with pytest.raises(type(error)) as caught:
            _stream(lake, IDS, engine=engine)
        # given back by the read itself, at once: the failure, and with it
        # everything the failed call still refers to, is still at hand here
        assert [entry["reads"] for entry in engine_duckdb.pool_snapshot()] == [0]
        assert caught.value is error
        assert getattr(engine_duckdb._ACTIVE, "database", None) is None


def test_a_read_leaves_no_database_marked_as_being_set_up(lake):
    handle = _stream(lake, IDS)
    assert getattr(engine_duckdb._ACTIVE, "database", None) is None
    assert _rows(handle) == ALL


def test_the_database_is_free_when_the_streams_close_is_reported(lake):
    """What a caller hangs on the end of a stream (the reader's monitoring)
    runs after the database was given back, not while it is held."""
    handle = _stream(lake, IDS)
    seen = []
    handle.on_close = lambda rows, columns: seen.append(
        (rows, columns, engine_duckdb.pool_snapshot()[0]["reads"]))
    assert _rows(handle) == ALL
    assert seen == [(10, 1, 0)]


def test_a_read_failing_under_way_gives_its_database_back(lake):
    handle = _stream(lake, IDS)

    class _Failing:
        schema = handle.reader.schema

        def __iter__(self):
            raise OSError("the file is gone")

        def close(self):
            pass

    real = handle.reader
    handle.reader = _Failing()
    assert engine_duckdb.pool_snapshot()[0]["reads"] == 1
    with pytest.raises(OSError):
        list(handle.batches())
    real.close()
    assert engine_duckdb.pool_snapshot()[0]["reads"] == 0
    assert _in_thread(_read, lake, IDS) == ALL and lake.duckdb.opened == 1


def test_at_a_bound_of_one_reads_open_at_once_share_the_database_and_its_view(lake):
    _settings(lake.monkeypatch, SUPERTABLE_DUCKDB_POOL_MAX=1)
    theirs = _in_thread(_stream, lake, IDS)   # opened on another thread, still open
    mine = _stream(lake, IDS)
    (database,) = _databases()
    assert database.holders and sum(database.holders.values()) == 2 and len(database.holders) == 2
    (view,) = database.state["kept_views"].snapshot()
    assert view["ref_count"] == 2             # one view, read through by both
    assert _rows(mine) == ALL
    assert database.state["kept_views"].snapshot()[0]["ref_count"] == 1
    assert _in_thread(_rows, theirs) == ALL   # the other is not disturbed by the first's teardown
    assert database.state["kept_views"].snapshot()[0]["ref_count"] == 0
    assert lake.duckdb.opened == 1 and engine_duckdb.pool_snapshot()[0]["reads"] == 0


def test_at_a_bound_each_query_has_its_own_views_and_drops_only_those(lake):
    _settings(lake.monkeypatch, SUPERTABLE_DUCKDB_POOL_MAX=1, SUPERTABLE_DUCKDB_VIEW_CACHE_MAX=0)
    theirs = _in_thread(_stream, lake, IDS)
    mine = _stream(lake, "SELECT id FROM emp WHERE id > 8 ORDER BY id")
    con = _databases()[0].state["con"]
    assert len(_views(con)) == 2              # nothing kept: a view for each query
    assert _rows(mine) == [{"id": 9}, {"id": 10}]
    assert len(_views(con)) == 1              # the other query's view is still there
    assert _in_thread(_rows, theirs) == ALL
    assert _views(con) == []


@pytest.mark.parametrize("bound", [0, 1, 2, 3])
def test_reads_at_once_from_many_threads_are_right_at_every_bound(lake, bound):
    _settings(lake.monkeypatch, SUPERTABLE_DUCKDB_POOL_MAX=bound)
    role = RbacViewDef(allowed_columns=["id", "amount"], where_clause="region = 'eu'")
    reads = [
        (dict(query=IDS), ALL),
        (dict(query=IDS, vector=lake.parts, cache_key="lake/emp/tombstone/v1"), LEFT),
        (dict(query="SELECT count(*) AS n, sum(amount) AS s FROM emp"), [{"n": 10, "s": 550}]),
        (dict(query="SELECT id FROM emp ORDER BY id", role=role),
         [{"id": n} for n in (2, 4, 5, 6, 7, 8)]),
        (dict(query="SELECT a.id FROM emp a JOIN emp b ON a.id = b.id WHERE a.id < 3 ORDER BY 1"),
         [{"id": 1}, {"id": 2}]),
    ]
    threads, rounds = 8, 12
    start = threading.Barrier(threads)
    wrong, most = [], []
    record = threading.Lock()

    def reader(number):
        start.wait(30)
        for step in range(rounds):
            kwargs, expected = reads[(number + step) % len(reads)]
            try:
                if (number + step) % 4 == 0:
                    # a stream left open while the same thread reads again
                    handle = _stream(lake, **kwargs)
                    again = _read(lake, **kwargs)
                    got = _rows(handle)
                    if again != expected:
                        raise AssertionError(f"second read {again}")
                else:
                    got = _read(lake, **kwargs)
                if got != expected:
                    raise AssertionError(f"{kwargs['query']}: {got}")
            except BaseException as error:    # noqa: BLE001
                with record:
                    wrong.append(repr(error))
            with record:
                most.append(len(_databases()))

    workers = [threading.Thread(target=reader, args=(n,)) for n in range(threads)]
    for worker in workers:
        worker.start()
    for worker in workers:
        worker.join(120)
    assert not any(worker.is_alive() for worker in workers)
    assert wrong == []
    snapshot = engine_duckdb.pool_snapshot()
    assert [entry["reads"] for entry in snapshot] == [0] * len(snapshot)
    assert 1 <= max(most) <= (bound or threads)
    assert lake.duckdb.opened <= (bound or threads)
    for database in _databases():
        if database.state["con"] is None:
            continue
        kept = database.state["kept_views"].snapshot()
        assert all(entry["ref_count"] == 0 for entry in kept)
        # a vector table is held by the kept views that read it, and by no query
        pinned = [entry["dv_key"] for entry in kept if entry["dv_key"]]
        assert all(entry["ref_count"] == pinned.count(entry["cache_key"])
                   for entry in database.state["tombstone_cache"].snapshot())
        # nothing but what the registries keep is left on any connection
        assert set(_views(database.state["con"])) == {entry["name"] for entry in kept}


def test_an_idle_database_is_closed_with_what_it_kept(lake):
    clock = _Clock()
    lake.monkeypatch.setattr(engine_duckdb._POOL, "_time", clock)
    theirs = _in_thread(_stream, lake, IDS)
    assert _read(lake, IDS, vector=lake.parts, cache_key="lake/emp/tombstone/v1") == LEFT
    assert _in_thread(_rows, theirs) == ALL
    first, second = _databases()
    extra = second.state["con"]
    assert len(_views(extra)) == 1 and len(_tables(extra)) == 1
    clock.now += 301
    assert _read(lake, IDS) == ALL            # on the first; the second has been idle too long
    assert _databases() == [first] and second.state["con"] is None
    with pytest.raises(Exception):
        extra.execute("SELECT 1")             # closed, and its table and view with it
    # two reads at once again: a database is made anew
    theirs = _in_thread(_stream, lake, IDS)
    assert _read(lake, IDS) == ALL and _in_thread(_rows, theirs) == ALL
    assert len(_databases()) == 2 and lake.duckdb.opened == 3


def test_every_database_is_given_the_engine_settings_of_its_read(lake):
    theirs = _in_thread(_stream, lake, IDS)
    mine = _stream(lake, IDS)
    limits = [database.state["con"].execute(
        "SELECT current_setting('memory_limit'), current_setting('threads')").fetchone()
        for database in _databases()]
    assert limits == [("244.1 MiB", 2), ("244.1 MiB", 2)]     # 256MB, each to itself
    assert [database.state["file_access"] for database in _databases()] \
        == [ec.FILE_ACCESS_LOCAL, ec.FILE_ACCESS_LOCAL]
    mine.close()
    _in_thread(theirs.close)


def test_everything_sent_on_a_databases_connection_is_sent_under_its_lock(lake):
    """Setting a read up and tearing it down both use the database's own
    connection, from whichever thread; the query does not, and does not wait
    for the lock."""
    # nothing kept: every query creates its views and drops them
    _settings(lake.monkeypatch, SUPERTABLE_DUCKDB_POOL_MAX=1, SUPERTABLE_DUCKDB_VIEW_CACHE_MAX=0)
    engine_duckdb.reset_shared_duckdb_state()
    assert _read(lake, IDS) == ALL
    (database,) = _databases()
    seen = {"locked": [], "query locked": [], "held": []}

    class _Cursor:
        def __init__(self, cursor):
            self._cursor = cursor

        def execute(self, sql, *args, **kwargs):
            seen["query locked"].append(database.lock.held_here())
            return self._cursor.execute(sql, *args, **kwargs)

        def __getattr__(self, name):
            return getattr(self._cursor, name)

    class _Connection:
        def __init__(self, con):
            self._con = con

        def execute(self, sql, *args, **kwargs):
            seen["locked"].append((database.lock.held_here(), str(sql).split()[0]))
            seen["held"].append(bool(database.holders))
            return self._con.execute(sql, *args, **kwargs)

        def cursor(self):
            seen["locked"].append((database.lock.held_here(), "cursor"))
            return _Cursor(self._con.cursor())

        def __getattr__(self, name):
            return getattr(self._con, name)

    database.state["con"] = _Connection(database.state["con"])
    role = RbacViewDef(allowed_columns=["id"], where_clause="id > 2")
    handle = _stream(lake, IDS, vector=lake.parts, cache_key="lake/emp/tombstone/v1", role=role)
    assert _in_thread(_rows, handle) == [{"id": n} for n in (3, 4, 5, 6, 9, 10)]
    _in_thread(_read, lake, "SELECT region FROM emp ORDER BY 1")
    kinds = {kind for _, kind in seen["locked"]}
    assert {"CREATE", "DROP", "cursor"} <= kinds
    assert [kind for locked, kind in seen["locked"] if not locked] == []
    # and while a read's hold on the database is counted: nothing closes the
    # database under a statement
    assert seen["held"] and all(seen["held"])
    assert _views(database.state["con"]._con) == []
    # the role's table, the view over it, and both reads
    assert seen["query locked"] == [False] * 4


def test_n10_row_filter_setup_does_not_hold_up_an_unfiltered_read(lake):
    _settings(lake.monkeypatch, SUPERTABLE_DUCKDB_POOL_MAX=1)
    assert _read(lake, IDS) == ALL
    (database,) = _databases()
    start, release = threading.Event(), threading.Event()

    class ObservedConnection:
        def __init__(self, connection):
            self.connection = connection

        def execute(self, sql, *args, **kwargs):
            if sql.startswith("CREATE TABLE rbac_"):
                start.set()
                assert release.wait(15)
            return self.connection.execute(sql, *args, **kwargs)

        def cursor(self):
            return ObservedConnection(self.connection.cursor())

        def __getattr__(self, name):
            return getattr(self.connection, name)

    database.state["con"] = ObservedConnection(database.state["con"])
    role = RbacViewDef(allowed_columns=["id"], where_clause="id > 8")
    with ThreadPoolExecutor(max_workers=2) as workers:
        filtered = workers.submit(_read, lake, IDS, role=role)
        try:
            assert start.wait(8)
            assert workers.submit(_read, lake, IDS).result(timeout=5) == ALL
        finally:
            release.set()
        assert filtered.result(timeout=8) == [{"id": 9}, {"id": 10}]


def test_a_read_does_not_wait_for_another_databases_lock(lake):
    """One thread's connection being busy holds up nobody who reads on
    another database."""
    theirs = _in_thread(_stream, lake, IDS)
    first, = _databases()
    held, let_go = threading.Event(), threading.Event()

    def keep_the_first_busy():
        with first.lock:
            held.set()
            let_go.wait(30)

    thread = threading.Thread(target=keep_the_first_busy)
    thread.start()
    assert held.wait(30)
    try:
        assert _read(lake, IDS) == ALL        # on a second database, without waiting
        assert len(_databases()) == 2
    finally:
        let_go.set()
        thread.join(30)
    assert _in_thread(_rows, theirs) == ALL


def test_resetting_with_a_stream_open_lets_it_finish(lake):
    handle = _stream(lake, IDS)
    assert handle.reader.read_next_batch().num_rows == 4
    engine_duckdb.reset_shared_duckdb_state()
    assert _databases() == []
    rest = sum(batch.num_rows for batch in handle.reader)
    assert rest == 6
    handle.close()                            # its database is gone: nothing to drop, nothing raised
    assert engine_duckdb.pool_snapshot() == []
    assert _read(lake, IDS) == ALL and lake.duckdb.opened == 2


def test_an_engines_registries_are_those_of_its_database(lake):
    engine = engine_duckdb.DuckDBEngine()
    state = engine_duckdb._shared_state()
    assert engine._tombstone_cache is state["tombstone_cache"]
    assert engine._kept_views is state["kept_views"]
    assert engine_duckdb.DuckDBEngine()._kept_views is engine._kept_views
    handle = _stream(lake, IDS, engine=engine)
    assert engine._kept_views is _databases()[0].state["kept_views"]
    handle.close()
    own = ec.TombstoneCache(0)
    engine._tombstone_cache = own             # an engine can be given one of its own
    assert engine._tombstone_cache is own
    assert engine_duckdb.DuckDBEngine()._tombstone_cache is state["tombstone_cache"]
    assert _read(lake, IDS, vector=lake.parts, cache_key="k/tombstone/v", engine=engine) == LEFT
    assert state["tombstone_cache"].snapshot() == [] and own.snapshot() == []


def test_with_the_pool_off_each_thread_has_a_database_of_its_own(lake):
    _settings(lake.monkeypatch, SUPERTABLE_DUCKDB_POOL_ENABLED=False)
    engine_duckdb.reset_shared_duckdb_state()
    assert _read(lake, IDS) == ALL
    mine = engine_duckdb._shared_state()
    assert mine["con"] is not None and len(_views(mine["con"])) == 1

    def on_another_thread():
        try:
            state = engine_duckdb._shared_state()
            before = state["con"]
            rows = _read(lake, IDS)
            return (before, rows, state is mine, state["con"] is mine["con"],
                    state["kept_views"] is mine["kept_views"], len(_views(state["con"])))
        finally:
            engine_duckdb.reset_shared_duckdb_state()

    assert _in_thread(on_another_thread) == (None, ALL, False, False, False, 1)
    assert lake.duckdb.opened == 2 and engine_duckdb.pool_snapshot() == []
    assert mine["con"] is not None            # the other thread's reset was of its own database
    assert _read(lake, IDS) == ALL and lake.duckdb.opened == 2
    engine_duckdb.reset_shared_duckdb_state()
    assert mine["con"] is None


def test_with_the_pool_off_a_thread_keeps_its_database_whatever_is_open(lake):
    _settings(lake.monkeypatch, SUPERTABLE_DUCKDB_POOL_ENABLED=False)
    engine_duckdb.reset_shared_duckdb_state()
    first, second = _stream(lake, IDS), _stream(lake, IDS)
    assert _rows(second) == ALL and _rows(first) == ALL
    assert lake.duckdb.opened == 1 and engine_duckdb.pool_snapshot() == []


# --------------------------------------------------------------------------
# A database is shared by threads that do not know of each other
# --------------------------------------------------------------------------

def test_resetting_does_not_close_a_connection_under_a_read_that_is_being_set_up(lake):
    """Closing a connection closes the cursors made from it.  A read that has
    its cursor and has not run its query yet would fail; one whose database
    is reset then is let finish."""
    assert _read(lake, IDS) == ALL
    (database,) = _databases()
    real = database.state["con"]

    class _ResetsBehindTheCursor:
        def cursor(self):
            cursor = real.cursor()
            # the read databases are forgotten at this very moment (a reset
            # from another thread waits for the set-up's lock and lands here,
            # before the query runs)
            engine_duckdb.reset_shared_duckdb_state()
            return cursor

        def __getattr__(self, name):
            return getattr(real, name)

    database.state["con"] = _ResetsBehindTheCursor()
    handle = _stream(lake, IDS)
    assert _databases() == [] and database.state["con"] is None
    assert _rows(handle) == ALL               # ran, read and tore down on the connection it was set up on
    assert real.execute("SELECT 1").fetchone() == (1,)         # which nothing closed under it
    assert engine_duckdb.pool_snapshot() == []
    assert _read(lake, IDS) == ALL and lake.duckdb.opened == 2


def test_resetting_closes_a_database_nothing_reads_on_at_once(lake):
    assert _read(lake, IDS) == ALL
    con = _databases()[0].state["con"]
    engine_duckdb.reset_shared_duckdb_state()
    with pytest.raises(Exception):
        con.execute("SELECT 1")


def test_a_replaced_connection_is_let_go_and_what_is_open_on_it_finishes(lake):
    """``_reset_connection`` used to close the connection, and with it the
    cursor of every other read set up on it, and to empty the registries in
    place, so that an old stream's close took a count off a table of the new
    connection."""
    key = "lake/emp/tombstone/v1"
    engine = engine_duckdb.DuckDBEngine()
    older = _stream(lake, IDS, vector=lake.parts, cache_key=key, engine=engine)
    (database,) = _databases()
    old_con = database.state["con"]
    old_vectors, old_views = database.state["tombstone_cache"], database.state["kept_views"]
    assert [entry["ref_count"] for entry in old_vectors.snapshot()] == [2]   # the stream and the kept view

    engine._reset_connection()
    assert database.state["con"] is None
    assert old_con.execute("SELECT 1").fetchone() == (1,)      # let go, not closed

    newer = _stream(lake, IDS, vector=lake.parts, cache_key=key, engine=engine)
    new_con = database.state["con"]
    new_vectors, new_views = database.state["tombstone_cache"], database.state["kept_views"]
    assert new_con is not old_con and new_vectors is not old_vectors and new_views is not old_views
    assert [entry["ref_count"] for entry in new_vectors.snapshot()] == [2]

    # the older stream reads to its end and hands back to the registries it took from
    assert _rows(older) == LEFT
    assert [entry["ref_count"] for entry in old_vectors.snapshot()] == [1]   # its kept view's
    assert [entry["ref_count"] for entry in new_vectors.snapshot()] == [2]   # untouched
    assert all(entry["ref_count"] == 0 for entry in old_views.snapshot())
    assert _rows(newer) == LEFT
    assert [entry["ref_count"] for entry in new_vectors.snapshot()] == [1]
    assert _read(lake, IDS, vector=lake.parts, cache_key=key) == LEFT
    assert lake.duckdb.opened == 2 and engine_duckdb.pool_snapshot()[0]["reads"] == 0


def test_an_engines_own_registry_is_emptied_when_its_connection_is_replaced(lake):
    engine = engine_duckdb.DuckDBEngine()
    own = ec.TombstoneCache(8, 300)
    engine._tombstone_cache = own
    assert _read(lake, IDS, vector=lake.parts, cache_key="k/tombstone/v", engine=engine) == LEFT
    assert len(own.snapshot()) == 1
    engine._reset_connection()
    assert own.snapshot() == [] and engine._tombstone_cache is own


@pytest.mark.parametrize("kept", [0, 16])
def test_what_a_stream_that_was_collected_unclosed_left_is_undone_by_the_next_read(lake, kept):
    """The database used to go with its thread, and what an abandoned stream
    left on it with it.  A pooled database stays, so the next read on it
    drops the stream's views and hands back what it held."""
    _settings(lake.monkeypatch, SUPERTABLE_DUCKDB_VIEW_CACHE_MAX=kept)
    engine_duckdb.reset_shared_duckdb_state()
    key = "lake/emp/tombstone/v1"
    role = RbacViewDef(allowed_columns=["id"], where_clause="id > 2")
    handle = _stream(lake, IDS, vector=lake.parts, cache_key=key, role=role)
    (database,) = _databases()
    con, vectors, views = (database.state["con"], database.state["tombstone_cache"],
                           database.state["kept_views"])
    (role_table,) = handle._tables
    # the table's view, and the one over the role's rows
    assert len(_views(con)) == 2 and role_table in _tables(con)
    assert [entry["ref_count"] for entry in vectors.snapshot()] == ([2] if kept else [1])
    del handle
    gc.collect()
    # nothing is done where the collector runs: the views are still there
    assert len(_views(con)) == 2 and role_table in _tables(con)
    assert engine_duckdb.pool_snapshot()[0]["reads"] == 0

    assert _in_thread(_read, lake, "SELECT count(*) AS n FROM emp") == [{"n": 10}]
    held = views.snapshot()
    assert all(entry["ref_count"] == 0 for entry in held)
    assert set(_views(con)) == {entry["name"] for entry in held}
    assert len(_views(con)) == (2 if kept else 0)
    assert role_table not in _tables(con)
    # the vector table is held by the kept view that reads it, and by no stream
    assert [entry["ref_count"] for entry in vectors.snapshot()] == ([1] if kept else [0])
    assert not database.leftovers


def test_what_a_stream_made_is_undone_once(lake):
    _settings(lake.monkeypatch, SUPERTABLE_DUCKDB_VIEW_CACHE_MAX=16)
    engine_duckdb.reset_shared_duckdb_state()
    first, second = _stream(lake, IDS), _stream(lake, IDS)
    (view,) = _databases()[0].state["kept_views"].snapshot()
    assert view["ref_count"] == 2
    first.close()
    first._tear_down()                        # again: nothing is handed back twice
    first._leftovers.clear()
    assert _databases()[0].state["kept_views"].snapshot()[0]["ref_count"] == 1
    assert _rows(second) == ALL


def test_a_dropped_iterator_over_a_streams_batches_does_not_wait_for_the_pool(lake):
    """Dropping the iterator closes the stream where the collector runs,
    which can be inside one of the pool's own methods on this thread, with
    the pool's lock held.  Waiting for that lock there would never end, and
    with it every later read of the process."""
    handle = _stream(lake, IDS)
    batches = handle.batches()
    assert next(batches).num_rows == 4
    assert engine_duckdb._POOL._lock.acquire(timeout=5)
    try:
        del batches                           # the stream is closed here, under the pool's lock
        gc.collect()
        assert handle._closed
    finally:
        engine_duckdb._POOL._lock.release()
    assert engine_duckdb.pool_snapshot()[0]["reads"] == 0
    assert _in_thread(_read, lake, IDS) == ALL and lake.duckdb.opened == 1


def test_an_interrupt_while_a_database_is_asked_for_leaves_nothing_behind(lake):
    assert _read(lake, IDS) == ALL
    lake.monkeypatch.setattr(engine_duckdb, "_checkout", _raise(KeyboardInterrupt()))
    with pytest.raises(KeyboardInterrupt):
        _stream(lake, IDS)
    lake.monkeypatch.undo()
    assert getattr(engine_duckdb._ACTIVE, "database", None) is None


def test_a_databases_registries_are_made_once(lake, monkeypatch):
    """Two threads that ask a new database for its registries at the same
    moment are given the same two."""
    import time as _time

    real = ec.TombstoneCache

    def slow(*args, **kwargs):
        _time.sleep(0.05)
        return real(*args, **kwargs)

    monkeypatch.setattr(engine_duckdb, "TombstoneCache", slow)
    database = engine_duckdb._Database()
    start, seen = threading.Barrier(6), []

    def ask():
        start.wait(10)
        seen.append(database.registries())

    threads = [threading.Thread(target=ask) for _ in range(6)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(10)
    assert len(seen) == 6
    assert len({id(vectors) for vectors, _ in seen}) == 1
    assert len({id(views) for _, views in seen}) == 1


class FatalException(Exception):
    """Stands for ``duckdb.FatalException``, which the engine knows by name."""


def test_a_database_duckdb_has_given_up_on_is_let_go(lake):
    """A pooled database serves every thread.  One that DuckDB has
    invalidated would fail every read of the process until it restarts; the
    next read makes a new connection instead."""
    error = FatalException("FATAL Error: Failed: database has been invalidated "
                           "because of a previous fatal error")
    assert _read(lake, IDS) == ALL
    (database,) = _databases()
    broken = database.state["con"]
    engine = engine_duckdb.DuckDBEngine()
    lake.monkeypatch.setattr(engine, "_build_view_chain", _raise(error))
    with pytest.raises(type(error)):
        _stream(lake, IDS, engine=engine)
    assert database.state["con"] is None and database.state["kept_views"] is None
    assert engine_duckdb.pool_snapshot()[0]["reads"] == 0
    assert _in_thread(_read, lake, IDS) == ALL
    assert database.state["con"] is not broken and lake.duckdb.opened == 2


def test_a_read_that_fails_otherwise_keeps_the_databases_connection(lake):
    """Also when its error has DuckDB's words for an invalidated database in
    it: they can be in any query's text, and DuckDB quotes the query."""
    assert _read(lake, IDS) == ALL
    con = _databases()[0].state["con"]
    for query in ("SELECT no_such_column FROM emp",
                  "SELECT CAST('database has been invalidated' AS INTEGER) AS n FROM emp"):
        with pytest.raises(Exception) as caught:
            _stream(lake, query)
        assert type(caught.value).__name__ != "FatalException"
    assert "database has been invalidated" in str(caught.value)
    assert _databases()[0].state["con"] is con and lake.duckdb.opened == 1


def test_a_stream_that_fails_under_way_on_an_invalidated_database_lets_it_go(lake):
    handle = _stream(lake, IDS)
    (database,) = _databases()

    class _Failing:
        schema = handle.reader.schema

        def __iter__(self):
            raise FatalException("the database is gone")

        def close(self):
            pass

    real = handle.reader
    handle.reader = _Failing()
    with pytest.raises(FatalException):
        list(handle.batches())
    real.close()
    assert database.state["con"] is None
    assert _read(lake, IDS) == ALL and lake.duckdb.opened == 2


def test_a_forked_process_starts_with_a_pool_of_its_own(lake):
    """The parent's databases are not the child's to use: their engine
    threads did not come along, and a lock another thread held at the moment
    of the fork stays held for ever."""
    import os

    assert _read(lake, IDS) == ALL
    parent_pool = engine_duckdb._POOL
    parent_con = _databases()[0].state["con"]
    held, let_go = threading.Event(), threading.Event()

    def hold_the_pools_lock():
        with parent_pool._lock:
            held.set()
            let_go.wait(30)

    thread = threading.Thread(target=hold_the_pools_lock)
    thread.start()
    assert held.wait(10)
    try:
        pid = os.fork()
        if pid == 0:
            # the child: only looks, and leaves without running any teardown
            code = 1
            try:
                pool = engine_duckdb._POOL
                ok = (pool is not parent_pool and pool._databases == []
                      and pool._lock.acquire(blocking=False)
                      and parent_pool.inert and not pool.inert
                      and parent_pool in engine_duckdb._INHERITED
                      and parent_pool._databases[0].state["con"] is parent_con)
                code = 0 if ok else 2
            finally:
                os._exit(code)
        _, status = os.waitpid(pid, 0)
    finally:
        let_go.set()
        thread.join(30)
    assert os.WIFEXITED(status) and os.WEXITSTATUS(status) == 0
    # the parent is as it was
    assert engine_duckdb._POOL is parent_pool and _read(lake, IDS) == ALL and lake.duckdb.opened == 1


def test_a_stream_hands_back_to_the_registries_it_was_set_up_with(lake):
    """The connection is replaced after a read's views were built and before
    its stream exists (another thread's read brought the first URL): the
    stream's views are in the registries of the connection it was set up
    on, and that is where its close has to hand them back."""
    assert _read(lake, IDS) == ALL
    (database,) = _databases()
    real = database.state["con"]
    old_views = database.state["kept_views"]
    engine = engine_duckdb.DuckDBEngine()

    class _ReplacedBehindTheCursor:
        def cursor(self):
            cursor = real.cursor()
            engine._reset_connection()
            return cursor

        def __getattr__(self, name):
            return getattr(real, name)

    database.state["con"] = _ReplacedBehindTheCursor()
    handle = _stream(lake, IDS, engine=engine)
    assert database.state["con"] is None and database.state["kept_views"] is None
    assert [entry["ref_count"] for entry in old_views.snapshot()] == [1]
    assert _rows(handle) == ALL
    assert [entry["ref_count"] for entry in old_views.snapshot()] == [0]
    assert _read(lake, IDS) == ALL and lake.duckdb.opened == 2


def test_a_closed_stream_that_is_kept_does_not_keep_a_connection_that_was_let_go(lake):
    """A connection that is let go is closed by DuckDB when nothing refers to
    it any more.  A stream handle that a caller keeps after closing it would
    be such a reference, and would hold a whole database with it."""
    import weakref as _weakref

    handle = _stream(lake, IDS)
    (database,) = _databases()
    gone = _weakref.ref(database.state["con"])
    engine_duckdb.DuckDBEngine()._reset_connection()          # let go: the stream is open on it
    assert gone() is not None
    assert _rows(handle) == ALL                                # closes the stream
    gc.collect()
    assert handle._closed and gone() is None                   # the handle is still here; the connection is not


# --------------------------------------------------------------------------
# A stream's close never waits for the connection
# --------------------------------------------------------------------------

def test_a_stream_closed_while_its_connection_is_in_use_does_not_wait(lake):
    """A close can run where the collector runs, on a thread that holds any
    lock at all.  Waiting there for a connection that another thread is
    setting a read up on is how two threads end up waiting for each other."""
    _settings(lake.monkeypatch, SUPERTABLE_DUCKDB_POOL_MAX=1, SUPERTABLE_DUCKDB_VIEW_CACHE_MAX=0)
    engine_duckdb.reset_shared_duckdb_state()
    handle = _stream(lake, IDS)
    (database,) = _databases()
    con = database.state["con"]
    assert len(_views(con)) == 1
    using, done = threading.Event(), threading.Event()

    def use_the_connection():
        with database.lock:                   # as a read being set up on it does
            using.set()
            done.wait(30)

    thread = threading.Thread(target=use_the_connection)
    thread.start()
    assert using.wait(30)
    try:
        handle.close()                        # returns: it did not wait for the connection
        assert handle._closed and engine_duckdb.pool_snapshot()[0]["reads"] == 0
        assert len(database.leftovers) == 1   # what it made is left for the next read
    finally:
        done.set()
        thread.join(30)
    assert len(_views(con)) == 1              # still there
    assert _read(lake, "SELECT count(*) AS n FROM emp") == [{"n": 10}]
    assert _views(con) == [] and not database.leftovers


def test_a_close_inside_this_threads_own_set_up_goes_in_on_top_of_nothing(lake):
    """The collector can close a dropped stream in the middle of this
    thread's own set-up on the same database, inside a registry call.  Going
    on with the teardown there would ask the registry for a lock this thread
    holds.  It is left for the set-up itself to undo."""
    first = _stream(lake, IDS)
    (database,) = _databases()
    keeper = database.state["kept_views"]
    assert keeper.snapshot()[0]["ref_count"] == 1
    with database.lock:                       # this thread is setting a read up ...
        assert keeper._lock.acquire(timeout=5)        # ... and is inside the registry
        try:
            first.close()                     # returns at once
        finally:
            keeper._lock.release()
        assert keeper.snapshot()[0]["ref_count"] == 1 and len(database.leftovers) == 1
    # the next read undoes it, at the start of its own set-up
    second = _stream(lake, IDS)
    assert keeper.snapshot()[0]["ref_count"] == 1 and not database.leftovers
    assert _rows(second) == ALL and keeper.snapshot()[0]["ref_count"] == 0


def test_a_failed_reads_views_are_given_up_also_when_its_close_could_not_wait(lake):
    _settings(lake.monkeypatch, SUPERTABLE_DUCKDB_POOL_MAX=1)
    handle = _stream(lake, IDS)
    (database,) = _databases()
    keeper = database.state["kept_views"]
    handle._kept_broken = True                # as a read that failed under way
    with database.lock:
        handle.close()
    assert len(keeper.snapshot()) == 1        # not undone yet
    assert _read(lake, IDS) == ALL
    # the broken view went, and this read made and kept one of its own
    (view,) = keeper.snapshot()
    assert view["ref_count"] == 0 and not view["broken"]
    assert len(_views(database.state["con"])) == 1


def test_streams_closing_during_a_set_up_are_undone_by_that_set_up(lake):
    """What a close leaves behind because a set-up had the connection is
    undone at the end of that set-up, not at some later read."""
    _settings(lake.monkeypatch, SUPERTABLE_DUCKDB_POOL_MAX=1, SUPERTABLE_DUCKDB_VIEW_CACHE_MAX=0)
    engine_duckdb.reset_shared_duckdb_state()
    older = _stream(lake, IDS)
    (database,) = _databases()
    real = database.state["con"]

    class _ClosesTheOlderBehindTheCursor:
        def cursor(self):
            _in_thread(older.close)           # another thread closes its stream during this set-up
            return real.cursor()

        def __getattr__(self, name):
            return getattr(real, name)

    database.state["con"] = _ClosesTheOlderBehindTheCursor()
    newer = _stream(lake, "SELECT count(*) AS n FROM emp")
    database.state["con"] = real
    assert not database.leftovers and len(_views(real)) == 1   # only the newer read's view
    assert _rows(newer) == [{"n": 10}] and _views(real) == []


def test_the_connections_lock_is_not_taken_twice_by_asking_if_it_is_free():
    lock = engine_duckdb._ConnectionLock()
    assert not lock.held_here()
    assert lock.acquire_if_free() and lock.held_here()
    assert not lock.acquire_if_free()         # not even by the thread that has it
    lock.release()
    with lock:
        with lock:                            # the set-up's helpers take it again
            assert lock.held_here() and not lock.acquire_if_free()
        assert lock.held_here() and not lock.acquire_if_free()
    assert not lock.held_here()
    seen = {}
    with lock:
        thread = threading.Thread(target=lambda: seen.update(
            free=lock.acquire_if_free(), mine=lock.held_here()))
        thread.start()
        thread.join(10)
    assert seen == {"free": False, "mine": False}
    assert lock.acquire_if_free()
    lock.release()


def test_nothing_in_the_queue_of_leftovers_stops_a_read():
    database = engine_duckdb._Database()
    left = engine_duckdb._Leftovers(None, [], [], [], None, [], None)
    database.leftovers.extend([None, left, None])
    database.clear_leftovers()
    assert left.done and not database.leftovers


def test_a_pool_inherited_through_a_fork_counts_nothing_off(monkeypatch):
    _pool_settings(monkeypatch)
    inherited = engine_duckdb._DatabasePool()
    lease = inherited.checkout()
    inherited.inert = True                    # what the fork hook does to the parent's pool in the child
    lease.release()
    assert not inherited.returned and sum(lease.database.holders.values()) == 1


def test_a_later_close_undoes_what_an_earlier_one_had_to_leave(lake):
    """No read need follow: the next stream that closes with the connection
    free undoes what was left on it as well."""
    _settings(lake.monkeypatch, SUPERTABLE_DUCKDB_VIEW_CACHE_MAX=0)
    engine_duckdb.reset_shared_duckdb_state()
    first, second = _stream(lake, IDS), _stream(lake, "SELECT count(*) AS n FROM emp")
    (database,) = _databases()
    con = database.state["con"]
    with database.lock:
        first.close()                         # the connection is in use: left for later
    assert len(_views(con)) == 2 and len(database.leftovers) == 1
    assert _rows(second) == [{"n": 10}]       # closes with the connection free
    assert _views(con) == [] and not database.leftovers

@pytest.mark.parametrize("route", ["schema", "batches"])
def test_a_fatal_error_during_schema_discovery_discards_the_pool_connection(lake, route):
    handle = _stream(lake, "SELECT CAST(id AS DECIMAL(20,0)) AS wide FROM emp")
    (database,) = _databases()

    class Broken:
        schema = handle.reader.schema

        def __iter__(self):
            raise duckdb.FatalException("the database is gone")

        def close(self):
            pass

    real = handle.reader
    handle.reader = Broken()
    try:
        with handle, pytest.raises(duckdb.FatalException):
            if route == "schema":
                _ = handle.schema
            else:
                list(handle.batches())
    finally:
        real.close()
    assert database.state["con"] is None
    assert _read(lake, IDS) == ALL and lake.duckdb.opened == 2

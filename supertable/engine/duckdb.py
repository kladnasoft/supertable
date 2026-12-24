# supertable/engine/duckdb.py

from __future__ import annotations

import collections
import contextlib
import json
import os
import re
import threading
import time
import uuid as _uuid
import weakref
from dataclasses import replace
from typing import Any, Dict, Optional, List, Tuple

import duckdb

from supertable.config.defaults import logger
from supertable.config.settings import settings
from supertable.query_plan_manager import QueryPlanManager
from supertable.utils.sql_parser import SQLParser
from supertable.utils.engine_reading import (
    SORTED_ALIKE, condition_may_hold_a_zone, name_as_compared, temporal_types_of_condition, unsafe_optimizers,
)
from supertable.utils.engine_reading import condition_holds_distinct_beside_or
from supertable.data_classes import Reflection
from supertable.utils.diagnostic_redaction import hide_url_queries, redact_text
from supertable.processing import ROWID_COL as ROWID_SYSTEM_COL, TIMESTAMP_COL as TIMESTAMP_SYSTEM_COL
from supertable.processing import session_timezone_is_utc
from supertable.legacy_columns import SYSTEM_COLUMNS, is_suffixed_system_column
from supertable.rbac.access_control import _check_column_policy

from supertable.engine.engine_common import (
    hashed_table_name,
    configure_httpfs_and_s3,
    create_reflection_view_with_presign_retry,
    reflections_are_materialised,
    rewrite_query_with_hashed_tables,
    planned_readings_of,
    row_cap_of,
    quote_identifier,
    init_connection,
    apply_runtime_pragmas,
    create_rbac_view,
    rbac_view_select,
    create_tombstone_view,
    reflection_view_select,
    tombstone_select,
    rows_with_id_only,
    source_has_no_rowid,
    vector_parts,
    widen_projection_for_row_filter,
    row_filter_names,
    TombstoneCache,
    KeptViews,
    kept_view_table_id,
    lock_file_access,
    has_remote_path,
    FILE_ACCESS_LOCAL,
    FILE_ACCESS_OPEN,
    EVERY_COLUMN,
)
from supertable.engine.engine_common import shown_as_read


# Shared engine state: a pool of DuckDB databases.
#
# `data_reader` builds a fresh Executor — and therefore a fresh DuckDBEngine —
# for every query, which is fine in itself: the engine object is cheap. What is
# NOT fine is holding the expensive, reusable state on that object. Cached on
# `self`, the connection was rebuilt on every single query (five queries, five
# connections, while the log said "persistent connection created" each time)
# at a measured 51.6ms/query — 18% of read wall — and the deletion-vector
# table cache was thrown away with it.
#
# So the state lives here instead.  It used to be keyed per thread
# (``threading.local``): every thread that ever read had a DuckDB database of
# its own for as long as the thread lived, with its own engine threads, its
# own buffer pool, its own copy of every deletion-vector table and its own
# kept views.  A server with 64 worker threads held 64 databases whatever its
# load, and a thread's first read met a database that had never seen its
# table.
#
# The databases are now a pool, and a read is handed one for as long as its
# stream is open (``_DatabasePool``):
#
#   1. the database this thread already has a read open on, when no other
#      thread reads on it: a thread's overlapping reads share one database,
#      as they always did;
#   2. else the first database no read is open on;
#   3. else a new one, while the pool is under SUPERTABLE_DUCKDB_POOL_MAX
#      (4 by default; 0: no bound);
#   4. else, at the bound, the database with the fewest reads open on it.
#
# A process therefore holds as many databases as it has had reads open at
# once, up to the bound, not as many as it has threads.  A database nothing
# has read on for SUPERTABLE_DUCKDB_POOL_TTL_SEC is closed when the next read
# starts or ends (never the first one, and not by a timer: a process that
# stops reading keeps what it has).  With no bound, no read shares a database
# with another thread's read, so each has the memory limit and the engine
# threads to itself, as when the database was the thread's.  A bound trades
# that for a ceiling: the reads on one database share its limit and its
# threads, and their set-up (creating a view opens every file of a table)
# takes turns.
#
# A DuckDB connection is not to be used by two threads at once, and a pooled
# database's connection is used by whichever thread reads on it, or closes a
# stream that was opened on it.  Each database therefore has a lock
# (``_Database.lock``) that is held for everything done on the connection
# itself: creating it, configuring it, building a query's views, dropping
# them.  The query runs on a cursor of the connection, which is a DuckDB
# connection of its own, outside the lock.
#
# A connection that other reads may still be using is never closed under
# them: it is let go (``_Database.discard(close=False)``), and DuckDB closes
# it when the last stream that reads through it has closed.
#
# SUPERTABLE_DUCKDB_POOL_ENABLED=false keeps a database per thread, as before.


def _setting_int(name: str, default: int) -> int:
    try:
        return int(getattr(settings, name, default))
    except (TypeError, ValueError):
        return default


class _Leftovers:
    """What a read made on its database's connection and has to undo: its own
    views and tables to drop, and the kept views and deletion-vector tables it
    holds to hand back.

    The stream undoes it when it closes, if the connection is free at that
    moment.  The next read on the database undoes it otherwise: for a stream
    that closed while the connection was in use (a close never waits for
    it), and for a stream of a pooled database that was collected without
    having been closed (the database used to go with its thread, and what
    was left on it with it; a pooled database stays).  Either way once, and
    under the database's lock.  ``broken`` gives the kept views up instead
    of handing them back: the query failed.
    """

    __slots__ = ("con", "views", "tables", "kept_views", "keeper", "dv_keys",
                 "cache", "broken", "done")

    def __init__(self, con, views, tables, kept_views, keeper, dv_keys, cache):
        self.con = con
        self.views = views
        self.tables = tables
        self.kept_views = kept_views
        self.keeper = keeper
        self.dv_keys = dv_keys
        self.cache = cache
        self.broken = False
        self.done = False

    def clear(self) -> None:
        if self.done:
            return
        self.done = True
        try:
            self._undo()
        finally:
            # Whoever keeps this (a closed stream somebody holds on to) must
            # not keep the connection with it.
            self.con = None

    def _undo(self) -> None:
        broken = self.broken
        # Views last: the reader was reading through them.
        for view in reversed(self.views):
            try:
                self.con.execute(f"DROP VIEW IF EXISTS {view};")
            except Exception:
                pass
        # Then the tables those views stood on.  DROP VIEW does not drop a
        # table; left behind, each one kept its rows in the connection for
        # as long as the process ran.
        for table in reversed(self.tables):
            try:
                self.con.execute(f"DROP TABLE IF EXISTS {table};")
            except Exception:
                pass
        # The kept views are handed back, a role's view before the one it is
        # made over; the connection keeps them or drops them (KeptViews).
        for view in reversed(self.kept_views):
            try:
                self.keeper.release(self.con, view, broken=broken)
            except Exception:
                pass
        for key in self.dv_keys:
            try:
                self.cache.release(self.con, key)
            except Exception:
                pass


class _ConnectionLock:
    """The lock of a database's connection.

    Re-entrant, for the code that sets a read up: it calls helpers that take
    the lock themselves.  And it can be asked for without waiting and without
    re-entering (``acquire_if_free``), which is how a stream's close and the
    pool's idle sweep ask.  Both can run where the collector runs: on a
    thread that holds any lock at all, with another thread holding this one
    and about to need that one; or inside this very thread's own set-up, in
    the middle of a registry call, where going on with a teardown would wait
    for a lock the thread itself holds.  So neither waits, and neither goes
    in on top of what the thread is already doing here.
    """

    __slots__ = ("_lock", "_depth")

    def __init__(self):
        self._lock = threading.RLock()
        # How often the thread that has the lock has taken it.  Read and
        # written by that thread only.
        self._depth = 0

    def __enter__(self):
        self._lock.acquire()
        self._depth += 1
        return self

    def __exit__(self, *_):
        self._depth -= 1
        self._lock.release()
        return False

    def acquire_if_free(self) -> bool:
        """Take the lock if nobody has it, this thread included."""
        if not self._lock.acquire(blocking=False):
            return False
        if self._depth:
            self._lock.release()
            return False
        self._depth = 1
        return True

    def release(self) -> None:
        self._depth -= 1
        self._lock.release()

    def held_here(self) -> bool:
        """True when the calling thread has the lock."""
        if not self._lock.acquire(blocking=False):
            return False
        try:
            return self._depth > 0
        finally:
            self._lock.release()


class _Database:
    """One DuckDB database reads run on, and what lives in it.

    ``state`` is what used to be a thread's: the connection, whether httpfs
    is configured on it, what ``lock_file_access`` did to it, and the two
    registries of what the connection keeps between queries (deletion-vector
    tables, views).  ``lock`` is held for every statement sent on the
    connection itself.  ``leftovers`` is what streams left on the connection
    without undoing it (``_Leftovers``), for the next read to undo.  ``holders``
    counts the open reads by the thread that opened them; it and
    ``last_used`` are the pool's, read and written under the pool's lock.
    """

    __slots__ = ("state", "lock", "holders", "last_used", "leftovers", "guard_dates", "guard_windows")

    def __init__(self, now: float = 0.0, *, guard_dates: bool = False, guard_windows: bool = False):
        # "file_access" is what lock_file_access did to "con": None until the
        # connection's first query has locked it.
        # "kept_views" are the views "con" keeps from one query to the next
        # (KeptViews); like the deletion-vector tables, they live on the
        # connection and are forgotten with it.
        self.state = {"con": None, "httpfs": False, "file_access": None,
                      "tombstone_cache": None, "kept_views": None}
        self.lock = _ConnectionLock()
        self.holders: Dict[object, int] = {}
        self.last_used = now
        self.leftovers: "collections.deque[_Leftovers]" = collections.deque()
        self.guard_dates = guard_dates
        self.guard_windows = guard_windows

    def registries(self):
        """The database's deletion-vector cache and kept views, made on first
        use from the settings of that moment."""
        st = self.state
        with self.lock:
            if st["tombstone_cache"] is None:
                # Per-table eviction (idle TTL + per-table version cap),
                # bounded by config.  Tables live on the persistent connection
                # and are forgotten when it resets.
                st["tombstone_cache"] = TombstoneCache(
                    settings.SUPERTABLE_DUCKDB_TOMBSTONE_CACHE_MAX_PER_TABLE,
                    settings.SUPERTABLE_DUCKDB_TOMBSTONE_CACHE_TTL_SEC,
                    incremental=bool(getattr(
                        settings, "SUPERTABLE_DUCKDB_TOMBSTONE_CACHE_INCREMENTAL", True)),
                )
            if st.get("kept_views") is None:
                # Views kept between queries, on the same connection as those
                # tables.
                st["kept_views"] = KeptViews(
                    settings.SUPERTABLE_DUCKDB_VIEW_CACHE_MAX,
                    settings.SUPERTABLE_DUCKDB_VIEW_CACHE_TTL_SEC,
                    settings.SUPERTABLE_DUCKDB_VIEW_CACHE_MAX_CHARS,
                )
            return st["tombstone_cache"], st["kept_views"]

    def clear_leftovers(self) -> None:
        """Undo what streams left on the connection without undoing it.
        Called with the lock held."""
        while True:
            try:
                left = self.leftovers.popleft()
            except IndexError:
                return
            if left is not None:
                left.clear()

    def discard(self, close: bool = True) -> None:
        """Forget the connection and what lived on it.

        *close* closes the connection, which closes every cursor made from
        it: for a database nothing reads on.  Without it the connection is
        let go: a read still open on it keeps its cursor and tears down on
        the connection it was set up on, new registries are made for the
        connection that comes after (an old stream hands its tables and views
        back to the old ones), and DuckDB closes the old connection, and the
        database with it, when the last such stream has closed.
        """
        st = self.state
        con = st.get("con")
        st["con"] = None
        st["httpfs"] = False
        st["file_access"] = None
        st["tombstone_cache"] = None
        st["kept_views"] = None
        self.leftovers.clear()
        if close and con is not None:
            try:
                con.close()
            except Exception:
                pass


class _Hold:
    """One read's place in a database's count of open reads."""

    __slots__ = ("database", "holder", "given_back", "leftovers")

    def __init__(self, database: _Database, holder: object):
        self.database = database
        self.holder = holder
        self.given_back = False
        #: What the read's stream has made on the connection and not yet
        #: undone (``_Leftovers``); None before there is a stream and after
        #: it has closed.
        self.leftovers: Optional[_Leftovers] = None


class _Lease:
    """A read's hold on a database, given back once.

    The stream gives it back when it closes, and ``DuckDBEngine.stream`` when
    it fails before there is a stream (``release``).  A lease that is simply
    lost gives it back when it is collected: its stream was dropped without
    being closed, or an interrupt arrived before there was a stream.  What
    that stream left on the connection is then undone by the next read on
    the database.
    """

    __slots__ = ("database", "_hold", "_pool", "_lost", "_discard_on_release", "__weakref__")

    def __init__(self, database: _Database, hold: Optional[_Hold] = None, pool=None, *, discard_on_release=False):
        self.database = database
        self._hold = hold
        self._pool = pool
        self._lost = None
        self._discard_on_release = discard_on_release
        if pool is not None:
            # Runs where the collector runs, which can be inside one of the
            # pool's own methods on the same thread with the pool's lock
            # held: it appends to a queue and takes no lock.
            self._lost = weakref.finalize(self, pool.returned.append, hold)
            self._lost.atexit = False

    def leaves(self, leftovers: Optional[_Leftovers]) -> None:
        if self._hold is not None:
            self._hold.leftovers = leftovers

    def release(self) -> None:
        if self._pool is not None:
            self._lost.detach()
            self._pool.give_back(self._hold)
        elif self._discard_on_release:
            self.database.discard()


def _thread_token() -> object:
    """What stands for the calling thread in a database's count of reads.

    Not the thread's identifier: that is handed to a new thread once its
    owner has ended, and a stream can outlive the thread that opened it, so
    a new thread would pass for the one whose read is still open.
    """
    token = getattr(_THREAD, "token", None)
    if token is None:
        token = _THREAD.token = object()
    return token


class _DatabasePool:
    """The databases of a process's reads; the module comment has the rules."""

    def __init__(self, time_fn=time.monotonic, ident_fn=_thread_token, *, guard_dates=False, guard_windows=False):
        self._lock = threading.Lock()
        self._databases: List[_Database] = []
        self._time = time_fn
        self._ident = ident_fn
        self._guard_dates = guard_dates
        self._guard_windows = guard_windows
        #: Holds to give back.  Appended without the lock (``give_back``, and
        #: the finalizer of a lost lease), counted off under it.
        self.returned: "collections.deque[_Hold]" = collections.deque()
        #: True in a forked child for the pool it inherited: nothing is
        #: counted off it or closed in it there.
        self.inert = False

    def _drain_locked(self) -> None:
        while True:
            try:
                hold = self.returned.popleft()
            except IndexError:
                return
            if hold.given_back:
                continue
            hold.given_back = True
            database = hold.database
            left = database.holders.get(hold.holder, 0) - 1
            if left > 0:
                database.holders[hold.holder] = left
            else:
                database.holders.pop(hold.holder, None)
            database.last_used = self._time()
            # Read once: a stream that closes this moment on another thread
            # (its lease was collected just before its iterator was) takes
            # its leftovers back.
            left, hold.leftovers = hold.leftovers, None
            if left is not None:
                # Its stream never closed: the next read on the database
                # undoes what it made there.
                database.leftovers.append(left)

    def _pick_locked(self, me: object) -> _Database:
        mine = free = None
        for db in self._databases:
            if not db.holders:
                if free is None:
                    free = db
            elif mine is None and len(db.holders) == 1 and me in db.holders:
                mine = db
        if mine is not None:
            return mine
        if free is not None:
            return free
        cap = _setting_int("SUPERTABLE_DUCKDB_POOL_MAX", 0)
        if cap <= 0 or len(self._databases) < cap:
            db = _Database(self._time(), guard_dates=self._guard_dates, guard_windows=self._guard_windows)
            self._databases.append(db)
            return db
        # Every database has a read open on it and no more may be made: the
        # one with the fewest (the first of them).
        return min(self._databases, key=lambda d: sum(d.holders.values()))

    def _idle_locked(self) -> List[_Database]:
        """Take out of the pool every database but the first that no read is
        open on and that has been idle for the pool's idle time.  They are
        returned with their locks held, for ``_close``."""
        if len(self._databases) < 2:
            return []
        ttl = _setting_int("SUPERTABLE_DUCKDB_POOL_TTL_SEC", 300)
        now = self._time()
        keep, idle = [self._databases[0]], []
        for db in self._databases[1:]:
            if db.holders or (ttl > 0 and now - db.last_used < ttl):
                keep.append(db)
                continue
            # No read is counted on it, but its connection may be in use all
            # the same: by an engine helper called outside a read (on this
            # thread too, when this runs where the collector runs), or by a
            # stream whose lease was collected a moment before its iterator
            # closed it.  It is not waited for and stays for the next time.
            if not db.lock.acquire_if_free():
                keep.append(db)
                continue
            idle.append(db)
        self._databases = keep
        return idle

    @staticmethod
    def _close(idle: List[_Database]) -> None:
        """Close what ``_idle_locked`` took out.  Outside the pool's lock:
        closing a database takes as long as freeing what it holds, and nobody
        asking for a database should wait for that."""
        for db in idle:
            try:
                db.discard()
                logger.debug("[duckdb.pool] idle database closed")
            finally:
                db.lock.release()

    def peek(self) -> _Database:
        """The database a read on this thread would be handed now, without a
        hold on it (an empty one is added to the pool when none is free): for
        the engine's helpers when no read is under way."""
        with self._lock:
            self._drain_locked()
            db = self._pick_locked(self._ident())
        db.registries()
        return db

    def checkout(self) -> _Lease:
        me = self._ident()
        with self._lock:
            self._drain_locked()
            db = self._pick_locked(me)
            db.holders[me] = db.holders.get(me, 0) + 1
            db.last_used = self._time()
            hold = _Hold(db, me)
            idle = self._idle_locked()
        # The lease exists before anything else is done: from here on a read
        # that is interrupted gives its hold back when the lease is collected.
        lease = _Lease(db, hold, self)
        self._close(idle)
        return lease

    def give_back(self, hold: _Hold) -> None:
        """Count *hold*'s read off its database.

        The pool's lock is not waited for.  A stream can be closed where the
        collector runs (an iterator over its batches that is dropped), which
        can be inside one of the pool's own methods on the same thread, with
        the lock held.  When the lock is taken, the hold is counted off the
        next time the pool is asked for anything.
        """
        if self.inert:
            return
        self.returned.append(hold)
        if not self._lock.acquire(blocking=False):
            return
        try:
            self._drain_locked()
            idle = self._idle_locked()
        finally:
            self._lock.release()
        self._close(idle)

    def reset(self) -> None:
        with self._lock:
            self._drain_locked()
            databases, self._databases = self._databases, []
            in_use = [bool(db.holders) for db in databases]
        for db, read_on in zip(databases, in_use):
            with db.lock:
                # One that reads are open on is not closed under them.
                db.discard(close=not read_on)

    def snapshot(self) -> List[Dict]:
        """Diagnostics: one entry per database, in the pool's order."""
        with self._lock:
            self._drain_locked()
            now = self._time()
            out, registries = [], []
            for db in self._databases:
                registries.append((db.state["tombstone_cache"], db.state["kept_views"]))
                out.append({
                    "connected": db.state["con"] is not None,
                    "reads": sum(db.holders.values()),
                    "threads": len(db.holders),
                    "idle_seconds": 0.0 if db.holders else max(0.0, now - db.last_used),
                    "file_access": db.state["file_access"],
                })
        # The registries are asked outside the pool's lock: each has a lock of
        # its own, held for as long as a deletion vector takes to read, and
        # nobody waiting for a database should wait for that.
        for entry, (tombstones, kept) in zip(out, registries):
            entry["vector_tables"] = len(tombstones.snapshot()) if tombstones is not None else 0
            entry["kept_views"] = len(kept.snapshot()) if kept is not None else 0
        return out


# With SUPERTABLE_DUCKDB_POOL_ENABLED=false: each thread's own database.  And
# always: the thread's token (``_thread_token``).
_THREAD = threading.local()

# The database ``DuckDBEngine.stream`` is setting a read up on, on this thread.
_ACTIVE = threading.local()

_POOL = _DatabasePool()
_DATE_POOL = _DatabasePool(guard_dates=True)
_WINDOW_POOL = _DatabasePool(guard_windows=True)

# The pools of the processes this one was forked from, kept so that nothing
# of them is closed or collected here (``_start_a_pool_of_its_own``).
_INHERITED: List[Any] = []


def _start_a_pool_of_its_own() -> None:
    """After a fork, in the child: start with an empty pool.

    The parent's pooled databases are not the child's to use.  Their engine
    threads did not come along, a lock that another thread held at the moment
    of the fork stays held for ever, and the reads counted on them are the
    parent's.  The parent's pool is kept as it is and made inert, so that
    nothing in it is counted off, closed or collected in the child.  With the
    pool off the same goes for the forking thread's own database: parent and
    child would write over each other's spill files.
    """
    global _POOL, _DATE_POOL, _WINDOW_POOL, _THREAD
    for pool in (_POOL, _DATE_POOL, _WINDOW_POOL):
        pool.inert = True
        _INHERITED.append(pool)
    _POOL = _DatabasePool()
    _DATE_POOL = _DatabasePool(guard_dates=True)
    _WINDOW_POOL = _DatabasePool(guard_windows=True)
    _INHERITED.append(_THREAD)
    _THREAD = threading.local()
    _ACTIVE.database = None


if hasattr(os, "register_at_fork"):  # pragma: no branch - always true on POSIX
    os.register_at_fork(after_in_child=_start_a_pool_of_its_own)


def _pool_enabled() -> bool:
    return bool(getattr(settings, "SUPERTABLE_DUCKDB_POOL_ENABLED", True))


def _thread_database(*, guard_dates=False, guard_windows=False) -> _Database:
    slot = "date_database" if guard_dates else "window_database" if guard_windows else "database"
    db = getattr(_THREAD, slot, None)
    if db is None:
        db = _Database(guard_dates=guard_dates, guard_windows=guard_windows)
        setattr(_THREAD, slot, db)
    db.registries()
    return db


def _checkout(*, guard_dates=False, guard_windows=False) -> _Lease:
    """Hand this thread's next read its database.  A read that needs both
    guards is on one of those for dates, which have both."""
    if not _pool_enabled():
        return _Lease(_thread_database(guard_dates=guard_dates, guard_windows=guard_windows))
    return (_DATE_POOL if guard_dates else _WINDOW_POOL if guard_windows else _POOL).checkout()


def _current_database() -> _Database:
    """The database of the read being set up on this thread; with none under
    way, the one a read would be handed now (asked anew by every call: the
    engine's helpers are called outside a read by tests only)."""
    db = getattr(_ACTIVE, "database", None)
    if db is not None:
        return db
    if not _pool_enabled():
        return _thread_database()
    return _POOL.peek()


def _shows_zoned_columns(snapshot, names, zoned) -> bool:
    if names.intersection(zoned):
        return True
    if not getattr(snapshot, "files_to_check_names", None):
        return False
    # Statistics from before the exact type name a zoned field, element or
    # map value by its leaf alone ("__rowid__.t"), at any depth.
    legacy = {name.rsplit("_", 1)[0] for name in names if is_suffixed_system_column(name)}
    return bool(legacy) and any(column.partition(".")[0] in legacy for column in zoned)


def _local_quantifiers(reflection, parser) -> tuple:
    operands = parser.quantified_operands()
    if not operands or session_timezone_is_utc() or parser.uses_original_relations():
        return ()

    def proved_zoned(operand, source):
        kind, name = operand
        if kind == "zoned":
            return True
        if kind != "column" or source is None:
            return False
        lake, table = source
        snapshots = [sup for sup in reflection.supers if name_as_compared(sup.simple_name) == name_as_compared(table)
                     and (not lake or name_as_compared(sup.super_name) == name_as_compared(lake))]
        if len(snapshots) != 1:
            return False
        snapshot = snapshots[0]
        several = snapshot.columns_of_several_types
        if several is None or name not in snapshot.confirmed_zoned_columns or any(
            column == EVERY_COLUMN or name_as_compared(column) == name for column in several
        ):
            return False
        dtype = next((str(dtype).lower() for column, dtype in (snapshot.column_types or {}).items()
                      if name_as_compared(column) == name), "")
        return dtype in {"timestamptz", "timestamp with time zone"} or (
            dtype.startswith("datetime(") and ("time_zone='" in dtype or 'time_zone="' in dtype)
        )

    return tuple(index for index, (left, right, source, scalar) in enumerate(operands)
                 if scalar and right[0] == "local" and proved_zoned(left, source))


_QUANTIFIED_CAST_ADVICE = "Cast the subquery's output to TIMESTAMPTZ to compare in the session time zone."
_LOCAL_TEMPORAL_TYPES = {"DATE", "TIMESTAMP", "TIMESTAMP_MS", "TIMESTAMP_NS", "TIMESTAMP_SEC", "TIMESTAMP_S"}


def _changes_local_to_zoned(before, after) -> bool:
    """Detect the conversion, including in a list or other nested value."""
    if isinstance(before, dict) and isinstance(after, dict):
        if before.get("id") in _LOCAL_TEMPORAL_TYPES and after.get("id") == "TIMESTAMP WITH TIME ZONE":
            return True
        return any(_changes_local_to_zoned(value, after.get(key)) for key, value in before.items())
    if isinstance(before, list) and isinstance(after, list):
        # Struct fields can be listed in a different order by their casts.
        if all(isinstance(item, dict) and "key" in item for item in before + after):
            fields = {name_as_compared(item["key"]): item.get("value") for item in after}
            return any(_changes_local_to_zoned(item.get("value"), fields.get(name_as_compared(item["key"])))
                       for item in before)
        return any(_changes_local_to_zoned(left, right) for left, right in zip(before, after))
    return False


def _check_quantified_temporal_casts(cursor, query: str) -> None:
    """Inspect the bound comparisons without executing the user's SELECT.

    DuckDB lowers IN/ANY/ALL to marker joins. The implicit cast on the
    subquery side of a marker join can interpret a DATE or naive TIMESTAMP
    in UTC. An explicit cast in the subquery is a projection instead.
    The unoptimized plan retains the distinction, including for correlated
    and multi-column comparisons and when a CTE supplies an operand.
    """
    try:
        raw, = cursor.execute("SELECT json_serialize_plan(?, optimize := false)", [query]).fetchone()
        bound = json.loads(raw)
        if bound.get("error") or not bound.get("plans"):
            raise ValueError(bound.get("error_message", "DuckDB returned no bound plan"))
    except (duckdb.Error, ValueError, TypeError) as error:
        raise ValueError(f"Could not verify the types of a quantified comparison. {_QUANTIFIED_CAST_ADVICE}") from error

    pending = list(bound["plans"])
    while pending:
        node = pending.pop()
        if isinstance(node, dict):
            if node.get("join_type") == "MARK":
                for condition in node.get("conditions", ()):
                    right = condition.get("right") or {}
                    if right.get("expression_class") == "BOUND_CAST" and _changes_local_to_zoned(
                            (right.get("child") or {}).get("return_type"), right.get("return_type")):
                        raise ValueError(
                            "A quantified subquery can compare a zoned timestamp with a local date or timestamp "
                            f"using UTC. {_QUANTIFIED_CAST_ADVICE}"
                        )
            pending.extend(node.values())
        elif isinstance(node, list):
            pending.extend(node)


def _quantified_casts_to_check(reflection, parser, local_quantifiers, alias_to_columns, alias_to_possible) -> bool:
    """Whether ``_check_quantified_temporal_casts`` has anything to find in
    this read.

    It binds the query once more, and a bind opens every file of every table
    again, so it is asked for only where a quantified comparison could have
    DuckDB turn a DATE or a timestamp without a zone into one with a zone:
    the session is not in UTC, the read can hold a value with a zone, and
    some comparison that no cast was written into has neither

      * a left side without a zone: a constant or a cast that has none, or
        a name that is certainly a column of a stored table, where no table
        it could be a column of has a zoned column of that name; nor
      * a subquery whose one column is a constant or a cast that holds no
        DATE and no timestamp without a zone.

    ``id IN (SELECT id FROM other)`` has the first, whatever else the tables
    hold.  Every other comparison is checked as it was.
    """
    operands = parser.quantified_operands()
    if session_timezone_is_utc() or len(local_quantifiers) >= len(operands):
        return False
    if not (parser.may_hold_a_zone() or any(s.columns_with_a_zone != () for s in reflection.supers)):
        return False
    sides = parser.quantified_sides()
    if len(sides) != len(operands):
        return True
    readings = planned_readings_of(parser) or {}
    tables = {table.alias: table for table in parser.get_table_tuples()}
    snapshots = {(s.super_name, s.simple_name): s for s in reflection.supers}
    policies = getattr(reflection, "rbac_views", None) or {}

    def column_of(written, name) -> Optional[Tuple[bool, bool]]:
        """Whether the view of the table the query writes as *written* shows
        a column *name* for certain, and whether a column of that name
        could hold a zone; ``None`` where the table is not known.

        The files a read scans are described by their statistics, so a
        column one of them holds is in the view of them, unless the view is
        narrowed to other columns or the role may not see it."""
        table = tables.get((readings.get(written) or (None,))[0])
        snapshot = snapshots.get((table.super_name, table.simple_name)) if table is not None else None
        if snapshot is None or not snapshot.files or snapshot.columns_with_a_zone is None:
            return None
        # A zoned field of a struct, or an element of a list, is named with
        # the column it is in where the statistics cannot place it.
        zoned = any(held == name or held.startswith(name + ".")
                    for held in (name_as_compared(str(column)) for column in snapshot.columns_with_a_zone))
        listed = alias_to_columns.get(table.alias) or ()
        narrowed_to = {name_as_compared(str(column))
                       for column in (*listed, *(alias_to_possible.get(table.alias) or ()))}
        policy = policies.get(table.alias)
        allowed = [str(column) for column in (getattr(policy, "allowed_columns", None) or ["*"])]
        excluded = {name_as_compared(str(column)) for column in (getattr(policy, "excluded_columns", None) or ())}
        shown = (name in (snapshot.columns_held or ())
                 # The files' names of these are not the view's.
                 and name not in SYSTEM_COLUMNS and not is_suffixed_system_column(name)
                 and (not listed or name in narrowed_to)
                 and name not in excluded
                 and (allowed == ["*"] or name in {name_as_compared(column) for column in allowed}))
        return shown, zoned

    def has_no_zone(left) -> bool:
        if left is True:
            return True
        if not isinstance(left, tuple):
            return False
        columns = [column_of(written, left[1]) for written in left[0]]
        return (None not in columns and any(shown for shown, _ in columns)
                and not any(zoned for _, zoned in columns))

    def has_no_local_time(right) -> bool:
        if not isinstance(right, tuple):
            return right is True
        written, names = right
        table = tables.get((readings.get(written) or (None,))[0])
        if table is None:
            return False
        snapshot = snapshots.get((table.super_name, table.simple_name))
        return snapshot is not None and all(
            name in snapshot.plain_columns and (column_of(written, name) or (False,))[0]
            for name in names)

    rewritten = set(local_quantifiers)
    return any(index not in rewritten and not has_no_zone(left) and not has_no_local_time(right)
               for index, (left, right) in enumerate(sides))


def _explain_prefix(options: str) -> str:
    return "EXPLAIN " + ((options.strip() + " ") if options and options.strip() else "")


def _plan_without_signed_urls(cursor, reader, statement: str):
    """The answer to an EXPLAIN, which *reader* reads, without the signatures
    of the URLs its files were read through (``hide_url_queries``).

    The files are named in the views the statement reads.  They are asked for
    by their SQL: a read refused by the store was given them signed after the
    reflection had named them.
    """
    import pyarrow as pa

    plan = reader.read_all()
    views = cursor.execute("SELECT sql FROM duckdb_views() WHERE NOT internal").fetchall()
    statements = [statement, *(sql for (sql,) in views)]
    for position, field in enumerate(plan.schema):
        if pa.types.is_string(field.type) or pa.types.is_large_string(field.type):
            shown = [text and hide_url_queries(text, statements) for text in plan.column(position).to_pylist()]
            plan = plan.set_column(position, field, pa.array(shown, field.type))
    return plan.to_reader()


def _must_guard_date_expressions(reflection: Reflection, parser: SQLParser) -> bool:
    if session_timezone_is_utc():
        return False
    makes_date = getattr(parser, "makes_date", None)
    date_expression = callable(makes_date) and makes_date() is True
    policies = getattr(reflection, "rbac_views", None) or {}
    temporal = {alias: temporal_types_of_condition(view.where_clause)
                for alias, view in policies.items() if getattr(view, "where_clause", None)}
    if not date_expression and not any(makes_date for _, makes_date in temporal.values()):
        return False
    if parser.may_hold_a_zone() or any(zoned for zoned, _ in temporal.values()):
        return True
    snapshots = {(snapshot.super_name, snapshot.simple_name): snapshot for snapshot in reflection.supers}
    for table in parser.get_table_tuples():
        snapshot = snapshots.get((table.super_name, table.simple_name))
        if snapshot is None or not snapshot.files or snapshot.columns_with_a_zone == ():
            continue
        if snapshot.columns_with_a_zone is None or not table.columns or table.alias in temporal:
            return True
        names = {name_as_compared(name) for name in
                 (*table.columns, *table.optional_columns, *table.possible_columns)}
        if _shows_zoned_columns(snapshot, names, snapshot.columns_with_a_zone):
            return True
    return False


def _must_guard_first_rows(reflection: Reflection, parser: SQLParser) -> bool:
    """Whether the query keeps the first rows of something in a way DuckDB
    can answer wrongly (``engine_reading``: "The first rows, or the first
    rows of each group").  A row filter is no part of it: it is applied in a
    statement of its own, and DuckDB has no window in a WHERE."""
    asks = getattr(parser, "first_rows_sorted_by", None)
    names = asks() if callable(asks) else frozenset()
    if names is None:
        return True
    if not names or not isinstance(names, frozenset):
        return False
    known = set()
    for snapshot in reflection.supers:
        if snapshot.columns_of_several_types is None:
            return True
        several = {name_as_compared(name) for name in snapshot.columns_of_several_types}
        for column, kind in (snapshot.column_types or {}).items():
            name, kind = name_as_compared(column), str(kind)
            if name in names:
                if name in several or not kind.startswith(SORTED_ALIKE):
                    return True
                known.add(name)
            elif "Struct(" in kind and any(f"'{wanted}'" in kind.lower() for wanted in names):
                # A field of a struct can be named, and spread, as a column.
                return True
    return known != names


def _unsafe_optimizers(reflection, parser):
    """Include the independent statements which apply role and share filters."""
    reading = getattr(parser, "_reading", None)
    if reading is None:
        disabled = set(unsafe_optimizers(getattr(parser, "original_query", None)))
    else:
        disabled = set(getattr(reading, "unsafe_optimizers", ()))
    for view in (getattr(reflection, "rbac_views", None) or {}).values():
        disabled.update(unsafe_optimizers(getattr(view, "where_clause", None), condition=True))
    return disabled


@contextlib.contextmanager
def _statement_optimizers(connection, disabled):
    """Settings are database-wide. Only a private database may change them."""
    if not disabled:
        yield
        return
    previous = connection.execute("SELECT current_setting('disabled_optimizers')").fetchone()[0]
    combined = sorted(disabled.union(filter(None, previous.split(","))))
    try:
        connection.execute("SET GLOBAL disabled_optimizers = ?", [",".join(combined)])
        yield
    finally:
        connection.execute("SET GLOBAL disabled_optimizers = ?", [previous])


def _query_decides_distinct_as_read(parser: SQLParser) -> bool:
    """Whether the query holds a comparison DuckDB can decide wrongly from a
    column's bounds: an IS [NOT] DISTINCT FROM and an OR, a NOT or a WITH
    query, as DuckDB reads it (``engine_reading``: "A comparison decided
    wrongly from a column's bounds").

    DuckDB (1.5.5) hands an OR that holds ``c IS DISTINCT FROM 5`` beside
    another test of ``c`` down to the scan, and leaves out the files, the
    row groups and the table segments whose bounds pass neither: with them
    the NULLs, which pass the first."""
    asks = getattr(parser, "distinct_beside_or", None)
    return callable(asks) and asks() is True


def _aliases_decided_as_read(reflection: Reflection, parser: SQLParser, aliases) -> set:
    """The aliases among *aliases* whose every column the reflection shows
    through an expression of its own value, so that DuckDB decides no
    comparison of it from a column's bounds.

    Every alias when the query holds such a comparison
    (``_query_decides_distinct_as_read``).  Otherwise each alias whose row
    filter, of a role or of a share, holds one: the filter is applied in a
    statement of its own that reads the alias's view
    (``_materialize_row_policy``), and the query reads the filtered rows,
    not that view.  Every other read is shown its columns as it always was.
    """
    if _query_decides_distinct_as_read(parser):
        return set(aliases)
    policies = getattr(reflection, "rbac_views", None) or {}
    return {alias for alias in aliases
            if condition_holds_distinct_beside_or(
                getattr(policies.get(alias), "where_clause", None))}


def _shared_state():
    """What lives in the database a read on this thread is handed: the
    connection, its configuration flags and its two registries."""
    return _current_database().state


def pool_snapshot() -> List[Dict]:
    """Diagnostics: the pool's databases and what each holds."""
    return _POOL.snapshot() + _DATE_POOL.snapshot() + _WINDOW_POOL.snapshot()


def reset_shared_duckdb_state() -> None:
    """Forget the read databases and what lived in them (tests / eviction
    hook): every database of the pool, and this thread's own when the pool
    is off.  A pooled database no read is open on is closed at once.  One
    that reads are open on is let go instead: those reads finish on it, and
    DuckDB closes it when the last of their streams has closed.  The
    thread's own database (pool off) is closed whatever is open on it, as it
    always was: only that thread reads on it."""
    for pool in (_POOL, _DATE_POOL, _WINDOW_POOL):
        pool.reset()
    for slot in ("database", "date_database", "window_database"):
        db = getattr(_THREAD, slot, None)
        if db is not None:
            setattr(_THREAD, slot, None)
            with db.lock:
                db.discard()


def _invalidated(error: BaseException) -> bool:
    """True for the error DuckDB raises once a database is of no more use: a
    fatal error invalidates it, and every statement after that fails with
    the same kind of error.  Known by its type alone: the words of DuckDB's
    message can be in any query's text, and so in any query's error."""
    return type(error).__name__ == "FatalException"


def _let_go_if_invalidated(database: Optional[_Database], con, error: BaseException) -> None:
    """Have the next read on *database* make a new connection when *error*
    says DuckDB has given up on the one a read just failed on.  A pooled
    database serves every thread, so one that stays broken fails every read
    of the process that is not open at the same time as another."""
    if database is None or not _invalidated(error):
        return
    with database.lock:
        if con is not None and database.state["con"] is con:
            database.discard(close=False)
            logger.warning(
                f"[duckdb] DuckDB invalidated a read database ({error}); "
                f"the next read on it makes a new connection")


#: What DuckDB raises for the statement, for the memory it was given, for a
#: read that was interrupted, or for a database it can no longer use, and not
#: for the files it reads.  They are told as they are, as before.
_NOT_OF_THE_FILES = (
    duckdb.BinderException, duckdb.CatalogException, duckdb.ParserException,
    duckdb.SyntaxException, duckdb.OutOfMemoryException, duckdb.InterruptException,
    duckdb.FatalException, duckdb.InternalException,
)


#: How the texts begin in which DuckDB's Parquet reader names a file, with its
#: whole path: one that was replaced or damaged under a read, for instance.
_BEGINS_WITH_A_FILE = (
    "Failed to read file ", "Failed to read Parquet file ", "No magic bytes found at end of file ",
    "No files found that match ", "Prefetch registered for bytes outside file", "Footer length error in file ",
    "Invalid footer length provided for file ", "Malformed Parquet schema in file ",
    "Invalid string encoding found in Parquet file ", "The parquet file ", "Parquet file '", "File '",
)


def _told_of_files(error: BaseException, alias: Optional[str], reflection) -> BaseException:
    """Keep paths and hidden values out of errors while preparing the source.

    A cast in the caller's own query is outside this phase. During setup
    a conversion can involve either the source or a row policy.
    """
    if alias is None:
        # A late file failure reaches the Arrow consumer as OSError. Keep
        # conversion errors in the caller's own SQL distinct from that.
        if isinstance(error, (duckdb.Error, OSError)):
            message = str(error)
            if message.startswith("Could not read the data files for table alias "):
                return error
            if (isinstance(error, duckdb.ConversionException) or message.startswith("Conversion Error:")) and any(
                    part in message for part in ("/", "\\", "SUPERTABLE_HOME", "IO Error")):
                return type(error)("Conversion Error: Could not convert a value. Check the requested column type.")
            if (isinstance(error, (duckdb.IOException, duckdb.HTTPException))
                    or getattr(error, "filename", None)
                    or message.startswith(("IO Error:", "HTTP Error:"))
                    or (message.startswith("[Errno ") and re.search(r"(?<!\w)[/\\]", message))
                    or message.removeprefix("Invalid Input Error: ").removeprefix("Invalid Error: ").startswith(
                        _BEGINS_WITH_A_FILE)):
                if isinstance(error, TimeoutError):
                    return TimeoutError("Reading the data files timed out. Check the storage connection.")
                if isinstance(error, ConnectionError):
                    return ConnectionError("Lost the storage connection while reading data files. Retry the request.")
                kind = OSError if isinstance(error, OSError) else type(error)
                return kind("Could not read the data files. Check that the table is still available.")
            if "://" in message and redact_text(message) != message:
                # A stream hands its errors on as they are.
                return type(error)(redact_text(message))
        return error
    if isinstance(error, OSError) and (error.filename or not isinstance(error, (PermissionError, TimeoutError))):
        return OSError(f"Could not read the data files for table alias {alias!r}.")
    if not isinstance(error, duckdb.Error) or isinstance(error, _NOT_OF_THE_FILES):
        return error
    policy = (getattr(reflection, "rbac_views", None) or {}).get(alias)
    filtered = getattr(policy, "where_clause", None)
    if isinstance(error, (duckdb.ConversionException, duckdb.OutOfRangeException)):
        cause = "convert a value" if isinstance(error, duckdb.ConversionException) else "represent a value in range"
        check = "the column types and row filter" if filtered else "the column types"
        return type(error)(f"Could not {cause} for table alias {alias!r}. Check {check}.")
    if not filtered and not isinstance(error, (
            duckdb.IOException, duckdb.HTTPException, duckdb.InvalidInputException,
            duckdb.SerializationException, duckdb.PermissionException)):
        return error
    kind = type(error) if isinstance(error, (duckdb.IOException, duckdb.HTTPException)) else duckdb.IOException
    return kind(f"Could not read the data files for table alias {alias!r}.")


def _materialize_row_policy(cursor, database, connection, table, source, alias, base_view=None) -> None:
    # Bind the caller's SQL only after this independent statement has applied
    # the policy. DuckDB's errors here can contain values that it filtered out.
    try:
        cursor.execute(f"CREATE TABLE {table} AS {source}")
    except (duckdb.IOException, duckdb.HTTPException) as error:
        raise type(error)(f"Could not read the data files for table alias {alias!r}.") from None
    except duckdb.Error as error:
        _let_go_if_invalidated(database, connection, error)
        if base_view is not None and not _invalidated(error) and not isinstance(
            error, (duckdb.BinderException, duckdb.ConversionException, duckdb.FatalException),
        ):
            # A damaged column chunk can raise the same class as a policy
            # exception. Drain the unfiltered source only on this error path.
            # What DuckDB raises once the reader is being drained reaches
            # Python as a builtin OSError, whatever its class in DuckDB (the
            # Arrow stream has one error code), with DuckDB's text: the path
            # of the file, or "INTERRUPT Error: Interrupted!" when another
            # thread's failure stopped the read first.
            try:
                result = cursor.execute(f"SELECT * FROM {quote_identifier(base_view)}")
                with result.to_arrow_reader(65_536) as batches:
                    for _ in batches:
                        pass
            except (duckdb.Error, OSError) as source_error:
                # Which file, and what is wrong with it, is for the operator's log.
                logger.warning(f"[duckdb.files] the data files of table alias {alias!r} could not be read: {source_error}")
                _let_go_if_invalidated(database, connection, source_error)
                raise duckdb.IOException(f"Could not read the data files for table alias {alias!r}.") from None
        raise PermissionError(f"Could not apply the row filter for table alias {alias!r}.") from None


def _show_row_policy(cursor, database, connection, view, table, source, alias, as_read) -> None:
    """A view over the rows ``_materialize_row_policy`` copied to *table*, for
    the query to read them through; with *as_read* it shows every column
    through an expression of its own value.

    A table of DuckDB has no column of the type NULL: one without any value
    becomes an INTEGER in it, and so does a list, struct or map of nothing but
    NULL inside.  A query that takes such a column as text, a list or a date
    is answered over the files, and would be refused over the table.  The view
    gives the column the type back that *source*, the SELECT the rows were
    copied with, shows (``None``: the copy holds no column of the table)."""
    typed = []
    if source is not None:
        held = cursor.table(table)
        columns = [(quote_identifier(name), str(kind)) for name, kind in zip(held.columns, held.types)]
        if _may_hold_a_column_without_a_type(cursor, table, columns):
            typed = [f"CAST({name} AS {kind}) AS {name}"
                     for (name, _held), kind in zip(columns, _types_shown(cursor, database, connection, source, alias))
                     if '"NULL"' in kind]
    shown = f"* REPLACE ({', '.join(typed)})" if typed else "*"
    relation = shown_as_read(table, (EVERY_COLUMN,)) if as_read else table
    cursor.execute(f"CREATE VIEW {view} AS SELECT {shown} FROM {relation}")


def _may_hold_a_column_without_a_type(cursor, table, columns) -> bool:
    """Whether one of *columns*, ``(name, type)`` of *table*, may have been
    copied from a column of the type NULL.  The table is asked, which costs no
    file: the types the snapshot names do not decide it, because the file that
    gave a column its type may have left the table since.  A UINTEGER is none:
    NULL becomes an INTEGER."""
    if any(kind != "INTEGER" and re.search(r"\bINTEGER\b", kind) for _name, kind in columns):
        return True
    whole_numbers = [name for name, kind in columns if kind == "INTEGER"]
    if not whole_numbers:
        return False
    values = cursor.execute(
        f"SELECT {', '.join(f'count({name})' for name in whole_numbers)} FROM {table}").fetchone()
    return 0 in values


def _types_shown(cursor, database, connection, source, alias) -> tuple:
    """The type of each column of *source*, a SELECT over the data files, as
    SQL.  None where the files cannot be asked again: the rows are here
    already, and a column without a value is then the INTEGER of the copy."""
    try:
        # One row of types, whatever the source holds: none of it is read.
        return cursor.execute(
            "SELECT typeof(COLUMNS(shown.*)) FROM (SELECT 1) AS one "
            f"LEFT JOIN (SELECT * FROM ({source}) LIMIT 0) AS shown ON TRUE").fetchone()
    except duckdb.Error as error:
        _let_go_if_invalidated(database, connection, error)
        if _invalidated(error) or isinstance(error, duckdb.InterruptException):
            raise
        logger.warning(f"[duckdb.files] the column types of table alias {alias!r} could not be read: {error}")
        return ()


def _names_a_table_with_its_lake(parser) -> bool:
    """Whether the query writes a table with a name before it (``lake.t``),
    or does not say.  Such a table is bound under a schema of that name, and
    a schema is the whole database's; a table written by its name alone is
    bound as a temporary view, which is the connection's own."""
    readings = planned_readings_of(parser)
    return readings is None or any(schema for schema, _name, _alias in readings)


def _bind_original_relations(cursor, relations, own_database: bool = True) -> None:
    """Expose the authorized tables under the names used in the original SQL.

    A table written by its name alone is a temporary view of *cursor*: no
    other read of the database sees it, and it goes with the cursor.  One
    written with its lake needs a schema, so the read has to be on a
    database of its own (*own_database*)."""
    if not own_database and any(schema for schema, _table in relations):
        raise RuntimeError("Cannot bind a table written with its lake on a shared database.")
    for (schema, table), view in relations.items():
        name = quote_identifier(table)
        body = f"SELECT * FROM memory.main.{quote_identifier(view)}"
        if schema:
            namespace = quote_identifier(schema)
            cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {namespace}")
            cursor.execute(f"CREATE VIEW {namespace}.{name} AS {body}")
        else:
            cursor.execute(f"CREATE TEMP VIEW {name} AS {body}")


class DuckDBEngine:
    """
    Per-query DuckDB executor backed by a pooled, persistent connection.

    A connection is created once (lazily) and reused across queries so
    that DuckDB's HTTP metadata cache, external file cache, and httpfs
    configuration survive between requests.  This eliminates the per-query
    overhead of re-fetching parquet footer metadata from remote storage.
    Each read is handed a database of the pool for as long as its stream is
    open (the module comment has the rules); "the connection" below is that
    database's.

    Query isolation is preserved: VIEWs are created with unique names, and a
    view that is a query's own is dropped when its handle closes.  A view
    over local files is kept on the connection instead and read through by
    the next query that would create it with the same SELECT
    (``engine_common.KeptViews``); it is found by that whole text only, so no
    query reads through a view of other files, columns or role than its own.
    Of TABLE state only the deletion-vector tables are retained between
    queries (``TombstoneCache``).

    Cache layers (innermost to outermost):
      1. DuckDB external file cache  -- disk-level data block cache (DuckDB >= 1.3)
      2. DuckDB HTTP metadata cache  -- connection-level parquet footer cache
      3. ParquetMetadataCache        -- module-level Python dict, version-aware

    Thread safety:
      The database's lock is held for everything sent on its connection:
      creating and configuring it, building a query's views, dropping them.
      The query itself runs on a cursor of the connection, outside the lock,
      so reads on one database run side by side.
    """

    def __init__(self, storage: Optional[object] = None):
        self.storage = storage
        # Kept for whoever reached for it; a connection is guarded by its
        # database's lock (``_Database.lock``), which this never was: the
        # engine object is made for one query.
        self._lock = threading.Lock()

    # The two registries are the database's (``_Database.registries``): the
    # one this thread's read is being set up on, or would be handed.  An
    # engine can be given a registry of its own in their place.

    @property
    def _tombstone_cache(self) -> TombstoneCache:
        """Deletion-vector table cache of the database this engine reads on."""
        own = self.__dict__.get("_own_tombstone_cache")
        return own if own is not None else _current_database().registries()[0]

    @_tombstone_cache.setter
    def _tombstone_cache(self, cache: TombstoneCache) -> None:
        self.__dict__["_own_tombstone_cache"] = cache

    @property
    def _kept_views(self) -> KeptViews:
        """Views kept between queries in the database this engine reads on."""
        own = self.__dict__.get("_own_kept_views")
        return own if own is not None else _current_database().registries()[1]

    @_kept_views.setter
    def _kept_views(self, keeper: KeptViews) -> None:
        self.__dict__["_own_kept_views"] = keeper

    # ------------------------------------------------------------------
    # Connection lifecycle
    # ------------------------------------------------------------------

    def _get_connection(self, temp_dir: str) -> duckdb.DuckDBPyConnection:
        """Return the persistent connection, creating and configuring it once."""
        database = _current_database()
        st = database.state
        with database.lock:
            if st["con"] is not None:
                return st["con"]

            con = duckdb.connect()
            init_connection(con, temp_dir=temp_dir)
            switched_off = ["statistics_propagation"] if database.guard_dates else []
            if database.guard_dates or database.guard_windows:
                # (On those for dates too: a read may need both guards, and
                # one database is then right for it.)
                # A DuckDB from before this step refuses its name.
                switched_off += [name for name, in con.execute(
                    "SELECT name FROM duckdb_optimizers() WHERE name = 'top_n_window_elimination'").fetchall()]
            if switched_off:
                # This setting applies to every cursor of this database.
                con.execute(f"SET GLOBAL disabled_optimizers = '{','.join(switched_off)}'")
            # httpfs (and both cache settings) are configured lazily on the first
            # query via _ready_connection → configure_httpfs_and_s3.  They cannot be
            # applied here because the httpfs extension is not loaded yet.
            st["con"] = con
            st["httpfs"] = False
            st["file_access"] = None
            logger.info("[duckdb] persistent connection created")
            return con

    def _ready_connection(
            self,
            con: duckdb.DuckDBPyConnection,
            temp_dir: str,
            paths: List[str],
    ) -> duckdb.DuckDBPyConnection:
        """Configure httpfs, then lock file access: each once per connection.

        Returns the connection the query is to run on, which is *con* unless
        *con* was locked before it had httpfs and *paths* now hold a URL.  An
        extension cannot be loaded into a locked connection, so that one is
        replaced.  The old one is let go, not closed: streams still open on
        it keep the cursors they read through, and its views and
        deletion-vector tables go when the last one closes.

        The order is the lock's condition: what ``configure_httpfs_and_s3``
        loads has to be loaded before ``lock_file_access``, and the spill
        directory ``_get_connection`` set cannot be changed after it.
        """
        database = _current_database()
        st = database.state
        with database.lock:
            if st["file_access"] == FILE_ACCESS_LOCAL and has_remote_path(paths):
                logger.warning(
                    "[duckdb.lock] this connection was locked for local files "
                    "and the query reads URLs; replacing it"
                )
                self._reset_connection()
                con = self._get_connection(temp_dir=temp_dir)
            if not st["httpfs"]:
                configure_httpfs_and_s3(con, paths)
                st["httpfs"] = True
            if st["file_access"] is None:
                st["file_access"] = lock_file_access(con, paths)
        return con

    def _reset_connection(self) -> None:
        """Discard the connection on unrecoverable error; the next call of
        ``_get_connection`` makes a new one.

        The connection is let go, not closed (``_Database.discard``).  Other
        reads may be open on it: this thread's own earlier streams, and at a
        pool bound other threads', some of them between making their cursor
        and running their query on it.  Closing it would close those cursors
        under them.  The registries go with it and new ones are made for the
        new connection: a stream that is still open on the old one hands its
        tables and views back to the old registries, on the old connection,
        and cannot take a count off a table of the new one.
        """
        database = _current_database()
        with database.lock:
            if database.state["con"] is not None:
                database.discard(close=False)
                # A registry this engine was given in place of the database's
                # is its own to keep: what it held is gone with the connection.
                for own in (self.__dict__.get("_own_kept_views"),
                            self.__dict__.get("_own_tombstone_cache")):
                    if own is not None:
                        own.clear_registry()
                logger.warning("[duckdb] connection reset")

    # ------------------------------------------------------------------
    # Core execution
    # ------------------------------------------------------------------

    def _reads_vector_from_a_store(self, tomb_def) -> bool:
        """True when this query has to read *tomb_def*'s parts from an object
        store itself: the parts are URLs, and the cache holds no table of
        this version of the vector (or is off).

        Such a read keeps a view per layer, the reflection first.  An object
        store that refuses the data files unsigned refuses the vector's parts
        too, and the parts are then signed before they are asked for
        (``read_vector_parts_with_presign_retry``): whether the data files
        were refused has to be known before the vector is read, and it is
        known once the reflection has been bound.  Folded into one view, the
        vector would have to be read before that view exists.
        """
        parts = vector_parts(tomb_def)
        if not parts or not has_remote_path(parts):
            return False
        return not self._tombstone_cache.holds(getattr(tomb_def, "cache_key", None))

    def _build_view_chain(
            self,
            con,
            reflection: Reflection,
            parser: SQLParser,
            alias_to_table_name: dict,
            alias_to_files: dict,
            alias_to_columns: dict,
            alias_to_column_types: dict,
            created_views: List[str],
            acquired_dv_keys: List[str],
            timer_capture,
            log_prefix: str = "",
            explain: bool = False,
            explain_options: str = "",
            expose_rowid: bool = False,
            alias_to_filter_only: Optional[dict] = None,
            created_tables: Optional[List[str]] = None,
            making: Optional[Dict[str, str]] = None,
            kept_views: Optional[List[str]] = None,
            alias_to_version: Optional[dict] = None,
            alias_to_possible: Optional[dict] = None,
            alias_to_several: Optional[dict] = None,
            dated: Optional[dict] = None,
            row_policies: Optional[List[Tuple[str, str, str, str]]] = None,
            original_relations: Optional[dict] = None,
            local_quantifiers: tuple = (),
            policy_views: Optional[List[tuple]] = None,
    ):
        """Build reflection -> tombstone -> RBAC views and rewrite the query.

        Extracted so ``execute`` and ``stream`` share one definition of what a
        query actually reads. A streamed read must see exactly the chain a
        buffered read sees — the same deletion-vector anti-join, the same RBAC
        column and row filtering — otherwise streaming would quietly become a
        way to bypass both.

        The reflection and the tombstone layer of a table are ONE view where
        they can be: the reflection is a subquery of the view that strips the
        system columns and anti-joins the deletion vector.  DuckDB resolves a
        view's files when the view is created and again whenever something is
        bound over it, and opens every file each time, so a reflection that
        was a view of its own cost every read one more pass over all its files
        (0.19 ms a file).  The layers are the same SELECTs either way
        (``reflection_view_select``, ``tombstone_select``); the RBAC view on
        top is made as it always was.  Two cases keep a view per layer:

          * ``SUPERTABLE_DUCKDB_MATERIALIZE=table``, where the reflection is
            a table;
          * a deletion vector whose parts this query has to read from an
            object store (see ``_reads_vector_from_a_store``).

        ``created_views`` and ``acquired_dv_keys`` are appended in place so the
        CALLER owns teardown: a buffered query tears down when it returns, a
        stream only when its reader is closed.

        ``alias_to_filter_only`` names, per alias, the columns that are in the
        reflection ONLY so the RBAC/share row filter can bind. The RBAC view
        drops them again, so a widened projection never reaches the caller.

        ``created_tables`` tracks materialised reflections and isolated row
        policy relations so the caller can drop them when the read closes.

        ``policy_views`` takes what makes the view over each of
        those row policy relations, for a query that reads them through an
        expression (``_query_decides_distinct_as_read``): the caller
        runs them once the relations are there.  Where the relations are
        made here (no ``row_policies``) the views are made here too.

        ``kept_views`` takes the views this query reads through that are kept
        on the connection for the next query (``KeptViews``): the one view of
        a table's files and vector, and a role's view over it, when the files
        and the vector's parts are local.  Such a view is created only when
        the connection holds none made with the same SELECT, and the caller
        RELEASES it at teardown instead of dropping it.  Without the list
        (``None``) nothing is kept and every view is in ``created_views``, as
        it was.  ``alias_to_version`` says which snapshot version each alias
        reads; a kept view of an older version of the same table is dropped
        when one of a newer version is kept.

        ``alias_to_possible`` names, per alias of a narrowed read, what the
        reflection shows where the files hold a column of that name
        (``engine_common._reflection_select_cols``), and the role's view
        passes on.  It is part of what a view is made of: two reads of one
        table that differ in it have two views.

        ``alias_to_several`` names, per alias, the columns its files do not
        all hold as one type (``engine_common.files_read``): the reflection
        shows them so that a comparison is made on the value read.  It is
        part of what a view is made of, too.  Its DATE columns are among
        them for an alias in ``dated`` (``_dates_compared_as_read``); the
        table of a materialised reflection is then read with every column
        shown that way, in the view over it.

        ``making`` holds, under ``"alias"``, the table whose files are being
        made ready, while one's are: an error that ends the set-up there is
        that table's (``_told_of_files``).  Under ``"row_filter"`` it holds
        the last table whose filter is part of the scan of its files.

        Returns ``(executing_query, tried_presign)``.
        """
        # Per-query suffix so concurrent requests on the same table do not
        # collide on a shared view name (CREATE OR REPLACE would silently
        # corrupt a sibling query's view mid-execution).
        query_suffix = _uuid.uuid4().hex[:8]
        query_alias_to_name = dict(alias_to_table_name)

        # A materialised reflection is this query's own copy of the rows: it
        # is named for the query and dropped with it.  Under the reflection's
        # shared name the table outlived the query (teardown dropped views
        # only), so the second read of a table on a connection failed with
        # "Table ... already exists", and a table shared by name could be
        # dropped by one query while another still read through it.
        materialised = reflections_are_materialised()
        tombstone_views = getattr(reflection, "tombstone_views", None) or {}

        # Every name this query has given a view or a table.  A name is
        # given once: two tables of one query can have one hashed name (it
        # is a hash, and until 3.5.9 it was one of names joined with ``_``,
        # so ``sales`` + ``eu_orders`` and ``sales_eu`` + ``orders`` met),
        # and under one name the second took the first one's place, or was
        # read as the first.
        taken: set = set()
        # wanted name -> [(what it was made of, the name it got)] for the
        # reflections that are a view or a table of their own.
        layered_from: dict = {}

        # alias -> the view that already holds its tombstone layer, and what
        # each such view was made of (a table named twice in a query, with
        # the same columns, has one view: the second would be the same
        # statement, and one more pass over every file).
        folded: dict = {}
        folded_from: dict = {}

        keeper = self._kept_views if kept_views is not None else None
        if keeper is not None and not keeper.enabled:
            keeper = None
        versions = alias_to_version or {}
        possible_of = alias_to_possible or {}
        several_of = alias_to_several or {}
        source_snapshots = {
            (snapshot.super_name, snapshot.simple_name): snapshot
            for snapshot in (getattr(reflection, "supers", None) or ())
            if getattr(snapshot, "files_to_check_names", None)
            or getattr(snapshot, "decimal_scan_metadata", None)
        }
        sources = {
            table.alias: source_snapshots.get((table.super_name, table.simple_name))
            for table in parser.get_table_tuples()
        } if source_snapshots else {}
        scan_options = {}
        # The aliases whose row filter the scan of their files applies.
        filtered_in_files: set = set()
        hidden_legacy_aliases = {}

        def shown_where_held(alias) -> dict:
            """The names of *alias* for the functions that write a SELECT:
            handed on only when there are any, so that what stands in for
            one of them is called as it always was.  And the columns of
            several types, the same way."""
            names = possible_of.get(alias)
            more = {"possible": list(names)} if names else {}
            if several_of.get(alias):
                more["several"] = list(several_of[alias])
            more.update(scan_options.get(alias, {}))
            return more

        def free_name(wanted: str, named) -> str:
            """*wanted*, or the same name with another suffix when a view the
            connection keeps is called that.  A view is never created under
            the name of a kept one: ``CREATE OR REPLACE`` would put another
            SELECT where a later query, or one reading now, expects the
            first.  Nor under a name this query has given already
            (``taken``).  (The suffix is random; two views of one table meet
            on it once in four billion, and a table named twice in a query
            whose two readings differ meets its own first view.)"""
            name = wanted
            while name in taken or (keeper is not None and keeper.has_name(name)):
                name = named(_uuid.uuid4().hex[:8])
            taken.add(name)
            return name

        tried_presign = False
        for alias, table_name in alias_to_table_name.items():
            if making is not None:
                making["alias"] = alias
            files = alias_to_files[alias]
            cols = alias_to_columns[alias]
            possible = tuple(possible_of.get(alias) or ())
            several = tuple(several_of.get(alias) or ())
            tomb_def = tombstone_views.get(alias)
            source = sources.get(alias)
            if source is not None and source.files_to_check_names:
                from supertable.engine.legacy_columns import file_projections

                policy = (getattr(reflection, "rbac_views", None) or {}).get(alias)
                required = (*cols, *possible)
                if not cols and getattr(policy, "where_clause", None):
                    # The names the role's view binds over every column, or
                    # None where its filter does not say them all, or where
                    # the policy names a system column in any spelling or
                    # under a suffix: a legacy column so spelled is shown
                    # under a name the files decide, which the policy's
                    # names are not compared with.
                    from supertable.legacy_columns import SYSTEM_COLUMNS
                    from supertable.utils.helper import fold_column_name

                    named = row_filter_names(policy.where_clause)
                    listed = () if named is None else (
                        *named, *(getattr(policy, "excluded_columns", None) or ()),
                        *(name for name in (getattr(policy, "allowed_columns", None) or ()) if name != "*"))
                    required = None if named is None or any(
                        fold_column_name(name) in SYSTEM_COLUMNS or is_suffixed_system_column(name)
                        for name in listed) else (*possible, *listed)
                # Enforce physical exclusions also under the names assigned
                # by the scan, including a coalesced legacy spelling.
                excluded = getattr(policy, "excluded_columns", None) or ()
                hidden = set()
                projections = file_projections(
                    con, self.storage, files, source.files_to_check_names,
                    **({"excluded_names": excluded, "hidden_aliases": hidden} if excluded else {}),
                    schema_names=(*source.columns, *getattr(source, "legacy_physical_names", ())),
                    referenced_names=required,
                    presigned=tried_presign, log_prefix=log_prefix,
                )
                if hidden:
                    hidden_legacy_aliases[alias] = sorted(hidden)
                if projections:
                    scan_options[alias] = {"file_projections": projections}
            policy = (getattr(reflection, "rbac_views", None) or {}).get(alias)
            count_without_filter = parser.counts_rows_only() is True and not getattr(policy, "where_clause", None)
            if source is not None and source.decimal_scan_metadata and not count_without_filter:
                from supertable.engine.decimal_scan import decimal_projections

                projections = decimal_projections(
                    con, self.storage, files, source.decimal_scan_metadata,
                    columns=(*cols, *possible) if cols else None,
                    presigned=tried_presign, log_prefix=log_prefix,
                )
                if projections:
                    scan_options.setdefault(alias, {})["decimal_projections"] = projections
                if getattr(policy, "where_clause", None):
                    from supertable.engine.decimal_scan import layouts_of
                    from supertable.engine.row_filter_scan import row_filters_of_files

                    filters = row_filters_of_files(
                        policy.where_clause,
                        layouts_of(con, self.storage, files, source.decimal_scan_metadata,
                                   presigned=tried_presign, log_prefix=log_prefix),
                        alias, columns={**dict.fromkeys((*cols, *possible)), **(source.column_types or {})},
                        renamed=scan_options.get(alias, {}).get("file_projections", ()),
                    )
                    if filters:
                        scan_options.setdefault(alias, {})["row_filters"] = filters
                        filtered_in_files.add(alias)
                        if making is not None:
                            making["row_filter"] = alias

            if not materialised and not self._reads_vector_from_a_store(tomb_def):
                # One view for the files and the vector, named for this query
                # like the tombstone view it stands in for.
                view = f"{table_name}_{query_suffix}"
                cache_key = getattr(tomb_def, "cache_key", None) if tomb_def else None
                tomb_path = getattr(tomb_def, "tombstone_path", None) if tomb_def else None
                made_of = (files, cols, cache_key, tomb_path, possible, several, scan_options.get(alias))
                if view in folded_from and folded_from[view][0] == made_of:
                    folded[alias] = folded_from[view][1]
                    continue
                # A table the cache already holds, or parts on the local disk:
                # nothing here asks an object store for the vector.
                dv_table = self._tombstone_cache.acquire(
                    con, cache_key, tomb_path,
                    storage=self.storage, presigned=tried_presign,
                    parts_key=getattr(tomb_def, "parts_key", None),
                )
                if dv_table:
                    acquired_dv_keys.append(cache_key)
                parts = [] if dv_table else vector_parts(tomb_def)
                only_ids = rows_with_id_only(tomb_def)

                def over(select, _name=table_name, _dv=dv_table, _parts=parts, _ids=only_ids):
                    return tombstone_select(
                        f"({select}) AS {_name}", _name,
                        dv_table=_dv, parts=_parts, expose_rowid=expose_rowid, **_ids,
                    )

                # A view over local files that the connection already holds,
                # made with this very SELECT, is read through as it is: the
                # SELECT names every file in order, the columns, the vector
                # and what is stripped, so the view found is the one that
                # would be created.  Files or parts that are URLs are never
                # kept: a signed URL differs with every read.
                # Nor is a view that reads a vector table its cache keeps
                # only for the length of a query (an idle time of nothing):
                # the view would hold the table for its own lifetime.
                body = None
                if (keeper is not None and files
                        and not has_remote_path(files)
                        and not has_remote_path(parts)
                        and not (dv_table and getattr(
                            self._tombstone_cache, "ttl_seconds", 0) <= 0)):
                    body = over(reflection_view_select(
                        view, files, cols, alias_to_column_types.get(alias),
                        **shown_where_held(alias)))
                    held = keeper.acquire(con, body)
                    if held:
                        kept_views.append(held)
                        folded[alias] = held
                        folded_from[view] = (made_of, held)
                        continue

                name = free_name(view, lambda suffix: f"{table_name}_{suffix}")
                try:
                    used_presign = create_reflection_view_with_presign_retry(
                        con, self.storage, name, files, cols, log_prefix,
                        column_types=alias_to_column_types.get(alias), over=over,
                        **shown_where_held(alias),
                    )
                except duckdb.BinderException as e:
                    if not (dv_table or parts or only_ids) or not source_has_no_rowid(e, table_name):
                        raise
                    # None of the files this read was given has row ids, so
                    # none of their rows is named by the vector: the view is
                    # made without it (``source_has_no_rowid``).  It is this
                    # query's own and is not kept.

                    if only_ids:
                        only_ids = {**only_ids, "no_rowid": True}

                    def over(select, _name=table_name, _ids=only_ids):
                        return tombstone_select(
                            f"({select}) AS {_name}", _name, expose_rowid=expose_rowid, **_ids)

                    used_presign = create_reflection_view_with_presign_retry(
                        con, self.storage, name, files, cols, log_prefix,
                        column_types=alias_to_column_types.get(alias), over=over,
                        **shown_where_held(alias),
                    )
                    body = None
                if (body is not None and not used_presign and keeper.keep(
                        con, name, body,
                        table_id=kept_view_table_id(files),
                        version=versions.get(alias),
                        tombstones=self._tombstone_cache,
                        dv_key=cache_key if dv_table else None,
                        dv_path=tomb_path)):
                    kept_views.append(name)
                else:
                    created_views.append(name)
                folded[alias] = name
                folded_from[view] = (made_of, name)
                if used_presign:
                    tried_presign = True
                continue

            # A reflection of its own: a view (lazy, default), or a table
            # with SUPERTABLE_DUCKDB_MATERIALIZE=table.  It is this query's
            # and is named for it.  The view used to go by the reflection's
            # bare hashed name, which a second read of the same table,
            # version and columns has too: on one database the later read
            # replaced it (CREATE OR REPLACE) with a view of its own files,
            # and the earlier read answered from those.
            wanted = f"{table_name}_{query_suffix}"
            made_of = (files, cols, possible, several, scan_options.get(alias))
            same = next((name for parts, name in layered_from.get(wanted, [])
                         if parts == made_of), None)
            if same is not None:
                # The same table under a second alias (a self-join) with
                # the same files and columns: one serves both.  Only then:
                # what shares the name alone is another table.
                query_alias_to_name[alias] = same
                continue
            name = free_name(wanted, lambda suffix, _t=table_name: f"{_t}_{suffix}")
            layered_from.setdefault(wanted, []).append((made_of, name))
            query_alias_to_name[alias] = name
            if materialised and created_tables is not None:
                # Recorded before the CREATE, so a statement that fails
                # half-way still has its name on the teardown list.
                created_tables.append(name)
            used_presign = create_reflection_view_with_presign_retry(
                con, self.storage, name, files, cols, log_prefix,
                column_types=alias_to_column_types.get(alias), **shown_where_held(alias))
            if not materialised:
                created_views.append(name)
            if used_presign:
                tried_presign = True

        timer_capture("CREATING_REFLECTION")

        # Tombstone / system-column layer — there for EVERY alias so the
        # system columns (__rowid__, __timestamp__) are always stripped and
        # the deletion-vector (when present) is anti-joined out.  Sits on
        # the reflection directly, before RBAC: inside the alias's one view
        # where the loop above made one, a view of its own otherwise.
        tomb_of: set = set()
        for alias in list(query_alias_to_name.keys()):
            if making is not None:
                making["alias"] = alias
            if alias in folded:
                # Its one view already does both.
                query_alias_to_name[alias] = folded[alias]
                continue
            source = query_alias_to_name[alias]
            tomb_def = tombstone_views.get(alias)
            view = f"tomb_{source}_{query_suffix}"
            if view in tomb_of:
                # Two aliases of one reflection (see ``same`` above): it has
                # one vector, and one view over it.
                query_alias_to_name[alias] = view
                continue
            tomb_of.add(view)
            taken.add(view)
            # Reuse a materialised deletion-vector table when the cache is
            # enabled and the alias has a stable key; otherwise the call
            # falls back to the inline read_parquet path (dv_table=None).
            cache_key = getattr(tomb_def, "cache_key", None) if tomb_def else None
            tomb_path = getattr(tomb_def, "tombstone_path", None) if tomb_def else None
            # The vector's parts are resolved as the data files are, so a
            # store that refused the data files unsigned refuses these too:
            # both reads of them fall back to presigned URLs, and go there
            # at once when the data files of this query already had to.
            dv_table = self._tombstone_cache.acquire(
                con, cache_key, tomb_path,
                storage=self.storage, presigned=tried_presign,
                parts_key=getattr(tomb_def, "parts_key", None),
            )
            if dv_table:
                acquired_dv_keys.append(cache_key)
            # A table has each column's least and greatest value as a file
            # has, and nothing was written into it to keep them from a
            # comparison of a DATE with a zoned value: this view does that.
            # Handed on only where it applies, like the names above.
            as_read = ({"every_column_as_read": True}
                       if materialised and dated and alias in dated else {})
            if create_tombstone_view(con, source, view, tomb_def, dv_table=dv_table,
                                     expose_rowid=expose_rowid,
                                     storage=self.storage, presigned=tried_presign,
                                     log_prefix=log_prefix, **as_read):
                tried_presign = True
            created_views.append(view)
            query_alias_to_name[alias] = view
        if making is not None:
            making.clear()

        # RBAC projections on top of stripped data.
        rbac_views = getattr(reflection, "rbac_views", None) or {}
        filter_only = alias_to_filter_only or {}
        if hidden_legacy_aliases:
            filter_only = dict(filter_only)
            for alias, hidden in hidden_legacy_aliases.items():
                filter_only[alias] = [*filter_only.get(alias, ()), *hidden]

        def seen_where_held(alias) -> dict:
            """``shown_where_held`` for the role's view, which calls the
            same names ``possible_columns``."""
            names = possible_of.get(alias)
            return {"possible_columns": list(names)} if names else {}

        if rbac_views:
            counts_rows_only = parser.counts_rows_only() is True
            policy_limit = parser.row_policy_limit()
            policy_tables: dict[str, str] = {}
            # A role's filtered rows are a table, and a table has each
            # column's least and greatest value as a file has: a query that
            # holds a comparison DuckDB can decide wrongly from them reads
            # the table through a view that shows every column through an
            # expression of its own value, as the reflection is shown to it.
            # So does a query whose DATE columns the reflection shows that way.
            # Every other query reads the table through a plain view: it shows
            # a column without any value as the files do, and not DuckDB's own
            # number of a table's row (_show_row_policy).
            as_read = _query_decides_distinct_as_read(parser)
            shown_policies: dict[tuple, str] = {}
            for alias in list(query_alias_to_name.keys()):
                view_def = rbac_views.get(alias)
                if view_def:
                    source = query_alias_to_name[alias]
                    view = f"rbac_{source}_{query_suffix}"
                    if view_def.where_clause:
                        if created_tables is None:
                            raise RuntimeError("Cannot establish a query-owned row filter table.")
                        body = rbac_view_select(
                            source, replace(view_def, where_clause="") if alias in filtered_in_files else view_def,
                            projected_columns=alias_to_columns.get(alias),
                            filter_only_columns=filter_only.get(alias),
                            **seen_where_held(alias),
                        )
                        if counts_rows_only:
                            body = f"SELECT 1 AS row_present FROM ({body}) AS counted_rows"
                        if type(policy_limit) is int:
                            body = f"{body} LIMIT {policy_limit}"
                        held = policy_tables.get(body)
                        if held is None:
                            # Unlike kept views, another stream's materialised
                            # policy table is not in the view registry.
                            suffix = _uuid.uuid4().hex
                            held = free_name(f"rbac_{source}_{suffix}",
                                             lambda suffix: f"rbac_{source}_{suffix}")
                            created_tables.append(held)
                            if row_policies is None:
                                _materialize_row_policy(con, _current_database(), con, held, body, alias, source)
                            else:
                                row_policies.append((held, body, alias, source))
                            policy_tables[body] = held
                        through = bool(as_read or (dated and dated.get(alias)))
                        shown = shown_policies.get((held, through))
                        if shown is None:
                            # Named as the table is named, so that what an
                            # error quotes of the query names what it named
                            # before.
                            shown = shown_policies[held, through] = free_name(
                                f"rbac_{source}_{_uuid.uuid4().hex}",
                                lambda suffix: f"rbac_{source}_{suffix}")
                            # This read's own: dropped when it closes, before
                            # the table (views go first).
                            created_views.append(shown)
                            policy_view = (shown, held, None if counts_rows_only else body, alias, through)
                            if row_policies is None:
                                _show_row_policy(con, _current_database(), con, *policy_view)
                            elif policy_views is not None:
                                policy_views.append(policy_view)
                            else:
                                raise RuntimeError(
                                    "Cannot establish a view over a query-owned row filter table.")
                        query_alias_to_name[alias] = shown
                        continue

                    # Over a kept view the role's view is kept too, found by
                    # its SELECT like the one underneath: the SELECT names
                    # that view, the role's columns and its row filter.
                    body = None
                    if keeper is not None and keeper.holds(source):
                        body = rbac_view_select(
                            source, view_def,
                            projected_columns=alias_to_columns.get(alias),
                            filter_only_columns=filter_only.get(alias),
                            **seen_where_held(alias),
                        )
                        held = keeper.acquire(con, body)
                        if held:
                            kept_views.append(held)
                            query_alias_to_name[alias] = held
                            continue
                    view = free_name(view, lambda suffix: f"rbac_{source}_{suffix}")
                    create_rbac_view(
                        con, source, view, view_def,
                        projected_columns=alias_to_columns.get(alias),
                        filter_only_columns=filter_only.get(alias),
                        **seen_where_held(alias),
                    )
                    if body is not None and keeper.keep(
                            con, view, body, source=source):
                        kept_views.append(view)
                    else:
                        created_views.append(view)
                    query_alias_to_name[alias] = view

        executing_query = rewrite_query_with_hashed_tables(
            parser.original_query, query_alias_to_name,
            readings=planned_readings_of(parser),
            row_cap=row_cap_of(parser),
            original_relations=original_relations,
            local_quantifiers=local_quantifiers,
        )
        # EXPLAIN [ANALYZE] wrapper: ask DuckDB for the plan of the rewritten
        # query (over the reflection/tombstone/RBAC view chain) instead of
        # the rows. The prefix is applied to the final SQL so the plan
        # reflects exactly what a real read would execute.
        if explain:
            executing_query = _explain_prefix(explain_options) + executing_query
        parser.executing_query = executing_query

        return executing_query, tried_presign



    # ------------------------------------------------------------------
    # Execution
    # ------------------------------------------------------------------
    #
    # There is no buffered execute() here any more. It called fetchdf(),
    # which built the whole result in memory before the caller saw a row —
    # the reason unbounded queries needed a LIMIT — and it was a SECOND
    # implementation of the view chain that could drift from the streamed
    # one. Buffering is now a consumer: Executor.execute drains stream()
    # through arrow_result.materialize.
    #
    # Removing it also removed fetchdf's float64 coercion of DuckDB's
    # decimal128 sums, which silently corrupted integer totals above 2**53.

    # ------------------------------------------------------------------
    # Streaming execution
    # ------------------------------------------------------------------

    def stream(
            self,
            reflection: Reflection,
            parser: SQLParser,
            query_manager: QueryPlanManager,
            timer_capture,
            log_prefix: str = "",
            engine_config=None,
            batch_rows: int = 0,
            explain: bool = False,
            explain_options: str = "",
            expose_rowid: bool = False,
    ) -> "StreamHandle":
        """Execute and return an Arrow reader instead of a materialised frame.

        A buffered read builds the WHOLE result in memory before the caller
        sees a row — the reason unbounded queries needed a LIMIT.  This
        returns a ``pyarrow.RecordBatchReader`` that DuckDB fills
        incrementally: measured on a 5M-row query, the first batch arrived in
        13.7ms out of 541ms total.

        The query runs on a dedicated CURSOR, not on the shared connection.
        A cursor sees views created on its parent, so the view chain is built
        once on the shared connection and read from the cursor; meanwhile the
        shared connection stays free for other queries, and ``interrupt()`` on
        the cursor cancels THIS stream without touching anything else. Both are
        verified in test_streaming_engine.

        The caller must close the returned handle. Views and deletion-vector
        references stay alive until it does — they are what the reader is
        reading through.  So does the read's hold on its database: until the
        handle is closed (or collected), the pool counts a read open on it.
        """
        lease = None
        previous = getattr(_ACTIVE, "database", None)
        try:
            guard_dates = _must_guard_date_expressions(reflection, parser)
            guard_windows = _must_guard_first_rows(reflection, parser)
            preserve_names = parser.uses_original_relations() is True
            # The caller's own names for the tables are temporary views of
            # the read's cursor, so such a read is on a database of the pool
            # like any other. A qualified relation or a change to
            # database-wide optimizers needs a private database.
            disabled = _unsafe_optimizers(reflection, parser)
            own_database = bool(disabled) or (
                preserve_names and _names_a_table_with_its_lake(parser))
            if own_database:
                lease = _Lease(_Database(guard_dates=guard_dates, guard_windows=guard_windows),
                               discard_on_release=True)
            else:
                lease = _checkout(guard_dates=guard_dates, guard_windows=guard_windows)
            _ACTIVE.database = lease.database
            return self._stream(
                lease, reflection, parser, query_manager, timer_capture,
                log_prefix, engine_config, batch_rows, explain,
                explain_options, expose_rowid, preserve_names,
                own_database, disabled,
            )
        except BaseException:
            # Whatever failed, and wherever: the database is handed back.
            # (Where a teardown ran, its handle has done so already.)
            if lease is not None:
                lease.release()
            raise
        finally:
            _ACTIVE.database = previous

    def _stream(
            self,
            lease: _Lease,
            reflection: Reflection,
            parser: SQLParser,
            query_manager: QueryPlanManager,
            timer_capture,
            log_prefix: str,
            engine_config,
            batch_rows: int,
            explain: bool,
            explain_options: str,
            expose_rowid: bool,
            preserve_names: bool = False,
            own_database: bool = True,
            disabled=(),
    ) -> "StreamHandle":
        """``stream`` on the database of *lease*."""
        database = lease.database
        con = None
        cursor = None
        st_file_access = None
        making: Dict[str, str] = {}
        # The registries of the connection this query is set up on.  Taken
        # once, under the lock: the database has others once its connection
        # is replaced, and this query's tables and views are in these.
        tombstones = keeper = None
        created_views: List[str] = []
        created_tables: List[str] = []
        row_policies: List[Tuple[str, str, str, str]] = []
        policy_views: List[tuple] = []
        original_relations = {} if preserve_names else None
        acquired_dv_keys: List[str] = []
        # Views this query reads through that stay on the connection for the
        # next one: released at teardown, not dropped (KeptViews).
        kept_views: List[str] = []
        try:
            # Everything sent on the database's own connection is sent under
            # its lock; the query is not (it runs on the cursor).
            with database.lock:
                try:
                    con = self._get_connection(temp_dir=query_manager.temp_dir)
                except Exception:
                    self._reset_connection()
                    con = self._get_connection(temp_dir=query_manager.temp_dir)

                timer_capture("CONNECTING")
                local_quantifiers = _local_quantifiers(reflection, parser)

                (alias_to_table_name, alias_to_files, alias_to_columns,
                 alias_to_column_types, alias_to_filter_only,
                 alias_to_version, paths, alias_to_possible,
                 alias_to_several, dated) = self._query_tables(
                    reflection, parser, log_prefix)
                con = self._ready_connection(con, query_manager.temp_dir, paths)
                st_file_access = database.state["file_access"]
                tombstones, keeper = self._tombstone_cache, self._kept_views
                # What earlier streams left here without undoing it.
                database.clear_leftovers()

                executing_query, _ = self._build_view_chain(
                    con, reflection, parser, alias_to_table_name, alias_to_files,
                    alias_to_columns, alias_to_column_types, created_views, acquired_dv_keys,
                    timer_capture, log_prefix, explain, explain_options,
                    expose_rowid, alias_to_filter_only,
                    created_tables=created_tables,
                    making=making,
                    kept_views=kept_views, alias_to_version=alias_to_version,
                    alias_to_possible=alias_to_possible,
                    alias_to_several=alias_to_several,
                    dated=dated,
                    row_policies=row_policies,
                    original_relations=original_relations,
                    local_quantifiers=local_quantifiers,
                    policy_views=policy_views,
                )
                apply_runtime_pragmas(con, engine_config)

                cursor = con.cursor()
                # And what streams that closed during this set-up left: they
                # did not wait for the connection.
                database.clear_leftovers()
            with _statement_optimizers(con, disabled):
                for table, source, alias, base_view in row_policies:
                    _materialize_row_policy(cursor, database, con, table, source, alias, base_view)
                for policy_view in policy_views:
                    _show_row_policy(cursor, database, con, *policy_view)
                if original_relations:
                    _bind_original_relations(cursor, original_relations, own_database)
                if _quantified_casts_to_check(
                        reflection, parser, local_quantifiers, alias_to_columns, alias_to_possible):
                    query_to_bind = executing_query.removeprefix(_explain_prefix(explain_options)) if explain else executing_query
                    _check_quantified_temporal_casts(cursor, query_to_bind)
                rows = int(batch_rows or settings.SUPERTABLE_STREAM_BATCH_ROWS)
                logger.debug(f"{log_prefix}[duckdb.stream] {executing_query}")
                cap = row_cap_of(parser) if preserve_names and not explain else None
                result = (cursor.sql(executing_query).limit(cap) if cap is not None
                          else cursor.execute(executing_query))
                description = getattr(result, "description", None) or ()
                _refuse_time_with_zone(description)
                unsigned = _columns_typed_uhugeint(result, description)
                unsigned_inside = _columns_with_uhugeint_inside(result, description)
                reader = (result.to_arrow_reader(rows)
                          if hasattr(result, "to_arrow_reader")
                          else result.fetch_record_batch(rows))
                if explain:
                    reader = _plan_without_signed_urls(cursor, reader, executing_query)
            return StreamHandle(
                reader=reader, cursor=cursor, connection=con,
                views=created_views, dv_keys=acquired_dv_keys,
                cache=tombstones, tables=created_tables,
                kept_views=kept_views, keeper=keeper,
                lease=lease, unsigned=unsigned,
                unsigned_inside=unsigned_inside,
            )
        except Exception as e:
            if (type(e).__name__ == "PermissionException"
                    and st_file_access not in (None, FILE_ACCESS_OPEN)):
                # DuckDB names the file and says "disabled by configuration";
                # which configuration is for the operator's log.
                logger.warning(
                    f"{log_prefix}[duckdb.lock] DuckDB refused a file this "
                    f"connection is locked away from "
                    f"(SUPERTABLE_DUCKDB_FILE_ACCESS_LOCK; a LOCAL lake outside "
                    f"SUPERTABLE_HOME is named in "
                    f"SUPERTABLE_DUCKDB_FILE_ACCESS_DIRECTORIES): {e}"
                )
            # Nothing will close the handle if we never return one.  The
            # kept views this query took are given up with it: whatever
            # failed, the next read makes its views anew.
            StreamHandle(
                reader=None, cursor=cursor, connection=con,
                views=created_views, dv_keys=acquired_dv_keys,
                cache=tombstones, tables=created_tables,
                kept_views=kept_views, keeper=keeper,
                kept_broken=True, lease=lease,
            ).close()
            _let_go_if_invalidated(database, con, e)
            told = _told_of_files(e, making.get("alias"), reflection)
            if making.get("row_filter") and making["row_filter"] == making.get("alias") and isinstance(e, (
                    duckdb.BinderException, duckdb.CatalogException, duckdb.ParserException, duckdb.SyntaxException)):
                # DuckDB quotes the filter and the files: not for the role.
                told = PermissionError(f"Could not apply the row filter for table alias {making['alias']!r}.")
            if told is not e:
                logger.warning(f"{log_prefix}[duckdb.files] failed preparing table alias {making.get('alias')!r}: {e}")
                raise told from None
            raise
        except BaseException:
            # An interrupt (Ctrl-C in a notebook) is no ``Exception``.  What
            # this query took of the connection's kept views has to be handed
            # back all the same: a view left held is never dropped, and
            # neither is the vector table it holds.
            StreamHandle(
                reader=None, cursor=cursor, connection=con,
                views=created_views, dv_keys=acquired_dv_keys,
                cache=tombstones, tables=created_tables,
                kept_views=kept_views, keeper=keeper,
                kept_broken=True, lease=lease,
            ).close()
            raise

    def _query_tables(self, reflection: Reflection, parser: SQLParser,
                      log_prefix: str = ""):
        """What each table of the query is read as: per alias the hashed
        name, the files, the columns, the column types, the columns read for
        a row filter only, the snapshot version, the names shown where the
        files hold them and the columns shown through an expression of their
        own value (those the files do not all hold as one type, the DATE
        columns of a read that needs it, and every column of an alias of
        ``_aliases_decided_as_read``); every path the query hands DuckDB;
        and the aliases whose DATE columns are among those columns (``True``)
        or whose every column is (``False``).  Nothing here touches a connection."""
        snapshots_by_key = {
            (sup.super_name, sup.simple_name): sup for sup in reflection.supers
        }
        rbac_views = getattr(reflection, "rbac_views", None) or {}
        alias_to_table_name, alias_to_files, alias_to_columns = {}, {}, {}
        alias_to_column_types: dict = {}
        alias_to_filter_only: dict = {}
        alias_to_version: dict = {}
        alias_to_possible: dict = {}
        alias_to_several: dict = {}
        alias_to_snapshot: dict = {}
        # With the caller's own names bound, all aliases of a stored table
        # bind one view by its original name, including aliases in a
        # correlated subquery.  That view shows what any of them names: per
        # table, the columns, the conditional references and the names shown
        # where held of all its aliases together, and every column where one
        # of them is read in full.
        together: dict = {}
        if parser.uses_original_relations() is True:
            for td in parser.get_table_tuples():
                named = together.setdefault((td.super_name, td.simple_name), [True, {}, {}, {}])
                named[0] = named[0] and bool(td.columns) and not td.optional_columns
                for held, names in zip(named[1:], (
                        td.columns, td.optional_columns, getattr(td, "possible_columns", None))):
                    for name in names or ():
                        held.setdefault(name_as_compared(str(name)), name)
        refuse_a_hidden_name(parser, reflection)
        for td in parser.get_table_tuples():
            sup = snapshots_by_key.get((td.super_name, td.simple_name))
            if not sup:
                continue
            alias_to_snapshot[td.alias] = sup
            cols = list(td.columns or [])
            optional_columns = list(td.optional_columns or [])
            possible_columns = list(getattr(td, "possible_columns", None) or [])
            grant = rbac_views.get(td.alias)
            if grant is not None and grant.where_clause:
                _check_column_policy(grant.allowed_columns, grant.excluded_columns, cols, td.simple_name)
            if (td.super_name, td.simple_name) in together:
                narrowed, columns, optional, possibly = together[(td.super_name, td.simple_name)]
                cols = list(columns.values()) if narrowed else []
                optional_columns, possible_columns = list(optional.values()), list(possibly.values())
            # Names shown in this table's view where its files hold a column
            # of that name; see below.
            possible: List[str] = []
            if cols:
                # Conditional references — a GROUP BY identifier shadowed by a
                # projected alias — are columns only if this table declares
                # one. DuckDB binds the real column over the alias
                # (`SELECT a AS b ... GROUP BY b` groups by the physical b), so
                # a name that does exist must be read or the bind fails; a name
                # that does not is the alias and must not be demanded. The
                # snapshot schema is the first place that can tell them apart,
                # which is why the parser deferred the decision to here.
                known = {name_as_compared(str(c)) for c in (sup.columns or [])}
                have = {name_as_compared(x) for x in cols}
                _rbac = rbac_views.get(td.alias)
                _allowed = [str(c) for c in (getattr(_rbac, "allowed_columns", None) or ["*"])]
                _allowed_lower = None if _allowed == ["*"] else {name_as_compared(c) for c in _allowed}
                excluded = {name_as_compared(c) for c in (getattr(_rbac, "excluded_columns", None) or [])}
                _system = (ROWID_SYSTEM_COL, TIMESTAMP_SYSTEM_COL)
                for candidate in optional_columns:
                    low = name_as_compared(candidate)
                    if low not in have and low in known:
                        # The name IS a column of this table, so DuckDB would
                        # group by it. If the role may not read it, that is a
                        # permission failure and has to say so — dropping it
                        # instead would surface as a confusing binder error,
                        # which is precisely the STREAD-013 defect.
                        if low in excluded or (_allowed_lower is not None and low not in _allowed_lower):
                            raise PermissionError(
                                f"You don't have permission to columns: "
                                f"{{'{candidate}'}} in table '{td.simple_name}'"
                            )
                        cols.append(candidate)
                        have.add(low)
                    elif low not in have:
                        # Not in the schema.  That may be the frame of the
                        # table's last write (a table no library has written
                        # since the schema lists what the files hold): a
                        # file written before may hold the column all the
                        # same.  The files say (below).
                        possible.append(candidate)

                # Every other name the engine reads in the place of a column
                # is shown in this view where the table holds a column of
                # that name: DuckDB then binds the name where it would bind
                # it with every column there.  Left out, a name written
                # without its table in a subquery was bound to the outer
                # table's column of the same name, and the query answered
                # with that one.
                #
                # Whether the table holds it is not asked of the snapshot's
                # schema.  The schema of a table last written by a library
                # from before ``schema_of_files_at`` is the frame of that
                # write, and a column only an older file holds is not in
                # it: such a name was left out of this view, shown in the
                # outer table's, and bound there.  And a schema may list a
                # column that no file holds any more.  The view asks its
                # own files, when DuckDB binds it
                # (``engine_common._reflection_select_cols``), and a name
                # that is in none of them is no error.
                #
                # A column the role may not read is not shown to the query;
                # nothing is refused for it, as nothing was when the name
                # was not carried at all.  That is the role's view's doing
                # (``engine_common.rbac_view_select``), not this one's: what
                # is read of the files is the same under every role, and so
                # is the one view kept of them.
                possible.extend(possible_columns)
                shown = {name_as_compared(c) for c in cols}
                possible = sorted({
                    name for name in (name_as_compared(c) for c in possible)
                    if name not in shown and name not in _system
                })

                lower = {name_as_compared(x) for x in cols}
                for c in (ROWID_SYSTEM_COL, TIMESTAMP_SYSTEM_COL):
                    if c not in lower:
                        cols.append(c)
                # The RBAC/share row filter is applied ABOVE this projection,
                # on a relation that only has what we read here — so a filter
                # on a column the query never named could not bind and every
                # projected query under a row-filtered role failed. Read it
                # too, then let create_rbac_view drop it again.
                cols, extra = widen_projection_for_row_filter(
                    cols, rbac_views.get(td.alias), sup.columns, td.alias,
                )
                if extra and possible:
                    # A column the filter reads that the query may name too
                    # is read for both, and is not one to take out again for
                    # the filter's sake: the role's view shows it if the
                    # role may see it, like any other column.
                    named = set(possible)
                    extra = [c for c in extra if name_as_compared(c) not in named]
                if possible:
                    # What the filter added is listed by name now.
                    listed = {name_as_compared(c) for c in cols}
                    possible = [name for name in possible if name not in listed]
                if extra:
                    alias_to_filter_only[td.alias] = extra
                    logger.debug(
                        f"{log_prefix}[rbac] projection widened for "
                        f"'{td.alias}' with row-filter column(s) {extra}"
                    )
            if not cols:
                # Read in full: every column is shown already.  (The row
                # filter of a role this module cannot read widens a narrowed
                # read to that, after the names above were collected.)
                possible = []
            alias_to_table_name[td.alias] = hashed_table_name(
                sup.super_name, sup.simple_name, sup.simple_version, cols,
                **({"possible": possible} if possible else {}),
            )
            # A top-N read is handed the files in the order of the column it
            # takes its rows by, when the estimator worked one out; every
            # other read, and every other engine, takes them as listed.
            alias_to_files[td.alias] = list(
                getattr(sup, "files_in_read_order", None) or sup.files)
            alias_to_columns[td.alias] = cols
            if possible:
                alias_to_possible[td.alias] = possible
            # Only consulted when the file list is empty: an existing
            # table with no resources has no footer to take a schema from.
            alias_to_column_types[td.alias] = dict(sup.column_types or {})
            alias_to_version[td.alias] = sup.simple_version
            # The columns the files do not all hold as one type, which the
            # estimator worked out from the statistics; every column where
            # it could not (None).  Nothing for a snapshot that says nothing.
            # Every float column is among them: a file's bounds can leave a
            # NaN out.  So is every column where a file may hold a float that
            # the statistics do not describe.
            several = getattr(sup, "columns_of_several_types", ())
            if several is None or getattr(sup, "unsafe_float_columns", ()) is None:
                alias_to_several[td.alias] = (EVERY_COLUMN,)
            elif several:
                alias_to_several[td.alias] = tuple(several)

        # And each table's DATE columns, in a read that may compare one with
        # a value that has a zone while the session is not in UTC.
        dates = self._dates_compared_as_read(
            parser, alias_to_snapshot, alias_to_columns, alias_to_possible, rbac_views)
        for alias, columns in dates.items():
            already = tuple(alias_to_several.get(alias) or ())
            if EVERY_COLUMN in already:
                continue                      # every column is shown that way as it is
            shown = {name_as_compared(c) for c in already}
            alias_to_several[alias] = already + tuple(
                c for c in columns if name_as_compared(c) not in shown)

        # And every column of a table read by a statement that holds a
        # comparison DuckDB can decide wrongly from a column's bounds.
        as_read = _aliases_decided_as_read(reflection, parser, alias_to_snapshot)
        for alias in as_read:
            alias_to_several[alias] = (EVERY_COLUMN,)

        # Every path this query hands DuckDB: the data files, and the parts of
        # each deletion vector, which are resolved as the data files are.
        paths = [f for files in alias_to_files.values() for f in files]
        for tomb_def in (getattr(reflection, "tombstone_views", None) or {}).values():
            tomb_path = getattr(tomb_def, "tombstone_path", None)
            paths.extend([tomb_path] if isinstance(tomb_path, str)
                         else [x for x in (tomb_path or []) if x])
        return (alias_to_table_name, alias_to_files, alias_to_columns,
                alias_to_column_types, alias_to_filter_only,
                alias_to_version, paths, alias_to_possible, alias_to_several,
                {**dict.fromkeys(as_read, False), **dict.fromkeys(dates, True)})

    @staticmethod
    def _dates_compared_as_read(parser, alias_to_snapshot: dict, alias_to_columns: dict,
                                alias_to_possible: dict, rbac_views: dict) -> dict:
        """Per alias, the DATE columns the reflection is to show through an
        expression of their own value (``engine_common.files_read``), every
        column where they are not known; nothing for a read that needs none.

        DuckDB decides a comparison of a DATE column with a value that has a
        zone from the column's least and greatest value, with a date's
        midnight taken in UTC, and row by row in the session's zone.  So a
        read needs it when all of these hold:

          * the engine has not said that it reads in UTC;
          * a table of the query has a DATE column (the estimator names
            them, and names none while the engine reads in UTC);
          * something of the read is, or may give, a value with a zone: the
            query as DuckDB reads it (a cast, ``now()``, CURRENT_TIMESTAMP:
            ``engine_reading``), the row filter of a role or of a share, or
            a column with a zone that a table shows the read.

        A read that compares its dates with dates, with timestamps without a
        zone or with text keeps them as they are, with what their bounds are
        good for inside a file: on files of nine row groups the expression
        costs a read by a DATE column between nothing and a third.
        """
        if session_timezone_is_utc():
            return {}
        with_dates = {alias: sup for alias, sup in alias_to_snapshot.items()
                      if getattr(sup, "columns_of_dates", ()) != ()}
        if not with_dates:
            return {}

        def a_zone_may_be_compared() -> bool:
            try:
                if parser.may_hold_a_zone():
                    return True
            except Exception:
                return True
            for alias, sup in alias_to_snapshot.items():
                zoned = getattr(sup, "columns_with_a_zone", ())
                if zoned is None:
                    return True
                if zoned:
                    columns = alias_to_columns.get(alias) or []
                    if not columns:
                        return True                       # read in full
                    shown = {name_as_compared(c) for c in columns}
                    shown.update(alias_to_possible.get(alias) or ())
                    if _shows_zoned_columns(sup, shown, zoned):
                        return True
                view_def = rbac_views.get(alias)
                if view_def and condition_may_hold_a_zone(
                        getattr(view_def, "where_clause", "") or ""):
                    return True
            return False

        if not a_zone_may_be_compared():
            return {}
        return {
            alias: ((EVERY_COLUMN,) if sup.columns_of_dates is None
                    else tuple(sup.columns_of_dates))
            for alias, sup in with_dates.items()
        }


def refuse_a_hidden_name(parser: SQLParser, reflection: Reflection) -> None:
    """Refuse a query that names a hidden column, which another table might
    answer (``utils.hidden_names``), on DuckDB as on Spark."""
    rbac_views = getattr(reflection, "rbac_views", None)
    if not rbac_views or not settings.SUPERTABLE_RBAC_REFUSE_HIDDEN_NAMES:
        return
    snapshots_by_key = {(sup.super_name, sup.simple_name): sup for sup in reflection.supers}
    columns = {}
    for td in parser.get_table_tuples():
        sup = snapshots_by_key.get((td.super_name, td.simple_name))
        if not sup:
            continue
        held = {name_as_compared(str(c)) for c in (getattr(sup, "columns", None) or ())} | set(
            getattr(sup, "columns_held", None) or ())
        view = rbac_views.get(td.alias)
        hidden = {name_as_compared(c) for c in (getattr(view, "excluded_columns", None) or ())}
        allowed = [str(c) for c in view.allowed_columns] if view is not None else ["*"]   # []: none
        if allowed != ["*"]:
            hidden |= held - {name_as_compared(c) for c in allowed}
        hidden = hidden & held - {name_as_compared(c) for c in (ROWID_SYSTEM_COL, TIMESTAMP_SYSTEM_COL)}
        columns[td.alias] = frozenset(held - hidden), dict.fromkeys(hidden, td.simple_name)
    if not any(hidden for _, hidden in columns.values()):
        return
    asked = parser.hidden_name_asked(columns)
    if asked is not None:
        raise PermissionError(
            f"You don't have permission to columns: {{'{asked[0]}'}} in table '{asked[1]}'. "
            f"If the column of another table is meant, write that table's name before it, "
            f"one that no other table of the query has."
        )


def _columns_typed_uhugeint(result, description=None) -> tuple:
    """The positions of the columns of *result* (a cursor that ran a query)
    that DuckDB typed UHUGEINT.  Arrow is handed such a column as
    ``decimal128(38, 0)``, as it is a HUGEINT, so only DuckDB can say."""
    try:
        if description is None:
            description = result.description or ()
        return tuple(position for position, column in enumerate(description)
                     if str(column[1]) == "UHUGEINT")
    except Exception:
        return ()


#: DuckDB's types that hold other types, by the ``id`` it gives them.
_TYPES_THAT_HOLD_OTHERS = frozenset({"list", "array", "struct", "map", "union"})


def _refuse_time_with_zone(description) -> None:
    """TIMETZ loses its offset in DuckDB's Arrow export."""
    def contains_time_with_zone(kind) -> bool:
        identity = str(getattr(kind, "id", "")).lower()
        if identity in {"timetz", "time with time zone"}:
            return True
        return identity in _TYPES_THAT_HOLD_OTHERS and any(
            contains_time_with_zone(child)
            for _, child in kind.children if isinstance(child, type(kind))
        )

    for column in description:
        if contains_time_with_zone(column[1]):
            raise ValueError(
                f"column {column[0]!r} of the result contains a TIME WITH TIME ZONE; "
                "cast the value to VARCHAR to preserve its offset"
            )


def _marks_of_uhugeint(kind):
    """Where in *kind*, DuckDB's type of a column, a UHUGEINT lies: ``True``
    for the type itself, a tuple of the same for the types inside a LIST, an
    ARRAY, a STRUCT, a MAP or a UNION, ``None`` where there is none.

    The types inside are in the order Arrow has them: what a list is of, the
    fields of a struct, the key and the value of a map, the members of a
    union.  DuckDB lists more than those for two of them: the length of an
    ARRAY, which is no type, and the tag of a UNION, which has no name and
    is no member of Arrow's union.
    """
    name = str(getattr(kind, "id", "") or "").lower()
    if name == "uhugeint":
        return True
    if name not in _TYPES_THAT_HOLD_OTHERS:
        return None
    marks = tuple(
        _marks_of_uhugeint(below) for called, below in kind.children
        if isinstance(below, type(kind)) and not (name == "union" and called == "")
    )
    return marks if any(mark is not None for mark in marks) else None


def _columns_with_uhugeint_inside(result, description=None) -> tuple:
    """``(position, marks)`` for each column of *result* (a cursor that ran
    a query) that holds a UHUGEINT inside it: in a list, a struct, a map, a
    union.  Arrow is handed every such number as ``decimal128(38, 0)``, as
    it is a HUGEINT, so only DuckDB can say which is which
    (``arrow_result.refuse_wide_numbers_inside`` reads the marks)."""
    try:
        found = []
        if description is None:
            description = result.description or ()
        for position, column in enumerate(description):
            marks = _marks_of_uhugeint(column[1])
            if isinstance(marks, tuple):
                found.append((position, marks))
        return tuple(found)
    except Exception:
        return ()


class StreamHandle:
    """An open Arrow stream plus everything that must outlive it.

    A streamed result is not self-contained: it reads through per-query views
    and a materialised deletion-vector table. Dropping those while the reader is
    still open would fail the query mid-flight, so teardown is deferred to
    ``close`` instead of happening when the producing call returns.

    ``cancel`` is safe from another thread — that is the whole point. It
    interrupts the cursor, which raises inside whichever ``read_next_batch``
    is in flight. So is ``close``: it interrupts such a fetch as well, and
    waits until it has ended before it frees what the fetch reads through.
    """

    def __init__(self, reader, cursor, connection, views, dv_keys, cache,
                 tables=None, kept_views=None, keeper=None, kept_broken=False,
                 lease=None, unsigned=(), unsigned_inside=()):
        self.reader = reader
        #: The positions of the result's columns that DuckDB typed UHUGEINT.
        #: Arrow is handed them as signed decimals, and nothing in its schema
        #: says so (``arrow_result``: a value from 2**127 is refused).
        self.unsigned = tuple(unsigned or ())
        #: The same for a UHUGEINT inside a column (in a list, a struct, a
        #: map): ``(position, marks)``, see ``_columns_with_uhugeint_inside``.
        self.unsigned_inside = tuple(unsigned_inside or ())
        #: The columns that hold whole numbers of 38 digits inside them, of
        #: which each batch is asked whether they fit; settled on the schema
        #: by the first batch that asks.
        self._whole_numbers_inside = None
        self._cursor = cursor
        self._con = connection
        self._views = views
        #: The read's hold on its database (``_Lease``): handed back when the
        #: stream closes.  A stream that is dropped without being closed hands
        #: it back when it is collected, so the pool does not count a read
        #: open for ever on a database nothing reads on; what it left on the
        #: connection is then undone by the next read on that database.  The
        #: database's lock is held for the statements teardown sends on its
        #: connection.
        self._lease = lease
        #: Views read through that the connection keeps for the next query
        #: (``KeptViews``): released on close, where ``_views`` are dropped.
        #: ``_kept_broken`` gives them up instead: the query failed.
        self._kept_views = list(kept_views or []) if keeper is not None else []
        self._keeper = keeper
        self._kept_broken = bool(kept_broken)
        #: Reflections materialised as tables for this query alone
        #: (SUPERTABLE_DUCKDB_MATERIALIZE=table); dropped after the views.
        self._tables = list(tables or [])
        self._dv_keys = dv_keys
        self._cache = cache
        self._closed = False
        #: Memoized ``(schema, cast_needed)``, settled once: what the consumer
        #: was told must not change between batches. See ``_prepare``.
        self._schema_cache = None
        #: The batch ``_prepare`` peeked to settle the schema, held so the
        #: first consumer receives it rather than it being consumed twice.
        self._pending = None
        #: The same batch as the engine gave it, for ``batches_as_read``.
        self._pending_as_read = None
        #: The whole-number decimal columns of a stream that hands them over
        #: as they are: each batch is asked whether its values fit their type.
        self._decimals_as_read = ()
        # Guards cancel/close against each other. Without it a watcher thread
        # can call interrupt() on a cursor the main thread has already closed,
        # which is a use-after-free in DuckDB's C++ layer and aborts the
        # process with "terminate called without an active exception".
        self._teardown_lock = threading.Lock()
        # Held for each fetch, and by close() while it frees the result. The
        # reader and the cursor freed under a fetch left the fetching thread
        # waiting for ever, or ended the process. Not a plain lock: a close
        # that runs on the fetching thread itself does not wait for it.
        self._fetch_lock = threading.RLock()
        #: The connection a fetch failed on while another thread was closing
        #: the stream: ``_con`` is gone by the time the failure is looked at.
        self._failed_on = None
        #: Rows handed to the consumer so far. A streamed query has no row
        #: count until it ends, so monitoring is written on close, not on
        #: execute — see DataReader.stream.
        self.rows_streamed = 0
        #: Called once with (rows, columns) when the stream is closed.
        self.on_close = None
        #: What the read failed with under way, once it has.  The text alone:
        #: the exception would keep the fetching frame, and its connection.
        self.error = None
        #: Whether it was stopped under way on request, by ``cancel`` or by a
        #: ``close`` under a fetch.  That is no failure.
        self.cancelled = False
        #: What ``cancel`` was called for, once it has been ("" for no reason).
        self._cancelled_for = None
        #: What ``close`` has to undo on the connection.  The lease is told,
        #: so that it is undone for a stream that never closes as well.
        self._leftovers = _Leftovers(
            self._con, self._views, self._tables, self._kept_views,
            self._keeper, self._dv_keys, self._cache)
        if lease is not None:
            lease.leaves(self._leftovers)

    @property
    def schema(self):
        """The schema the consumer sees — normalized, like a buffered read.

        DuckDB types an integer ``SUM`` as ``decimal128(38, 0)``. The buffered
        path casts that to int64 (see ``arrow_result``), so the same query
        returned a Python ``int`` through ``execute`` and a ``Decimal`` through
        ``stream`` — one value described by two types, decided only by how the
        caller asked for it. The rule is shared rather than re-implemented, so
        the two paths cannot drift apart again.
        """
        if self.reader is None:
            return None
        try:
            return self._prepare()[0]
        except Exception as e:
            self._note(e)
            raise

    @property
    def schema_as_read(self):
        """The schema the engine gave the result, before any type of it is
        settled: what ``batches_as_read`` yields."""
        if self.reader is None:
            return None
        return self.reader.schema

    def _refuse_too_wide(self, batch, positions, refuse) -> None:
        """Ask *refuse* (of ``arrow_result``) about the columns of *batch*
        at *positions*."""
        for position in positions:
            if 0 <= position < batch.num_columns:
                refuse(batch.column(position), batch.schema.names[position])

    def _refuse_too_wide_inside(self, batch) -> None:
        """Refuse *batch*, as the engine gave it, for a whole number of more
        than 38 digits inside one of its columns
        (``arrow_result.refuse_wide_numbers_inside``).  A result without a
        list, a struct or a map of such numbers is asked nothing."""
        from supertable.engine.arrow_result import (
            columns_with_whole_numbers_inside, refuse_wide_numbers_inside)

        if self._whole_numbers_inside is None:
            self._whole_numbers_inside = columns_with_whole_numbers_inside(self.reader.schema)
        if self._whole_numbers_inside:
            refuse_wide_numbers_inside(batch, self.unsigned_inside, self._whole_numbers_inside)

    def _next_batch(self):
        """The next batch of the result as the engine gives it, or None."""
        with self._fetch_lock:
            if self._closed:
                raise RuntimeError(
                    "The stream was interrupted: it was closed before its last batch was read.")
            try:
                return next(iter(self.reader), None)
            except Exception as e:
                # The kept views it went through are given up, also when it is
                # another thread that closes the stream (see ``_read``).
                self._kept_broken = True
                if self._closed:
                    self._failed_on = self._con
                self._note(e)
                raise

    def _note(self, error: BaseException) -> None:
        """Keep what the read ended with, before ``close`` has it recorded."""
        if self.error is not None or self.cancelled:
            return
        if (self._closed or self._cancelled_for is not None) and (
                isinstance(error, duckdb.InterruptException)
                or str(error).startswith(("INTERRUPT Error:", "The stream was interrupted:"))):
            self.error = self._cancelled_for or None
            self.cancelled = self.error is None
        else:
            self.error = str(_told_of_files(error, None, None)) or type(error).__name__

    def _prepare(self):
        """Settle the declared schema, from the first batch. ``(schema, cast)``.

        The decision is made against real data rather than the type alone,
        because int64 cannot hold every ``decimal128(38, 0)``: an integer sum
        past 2**63 does not fit. The buffered path can discover that late and
        keep the whole column as exact decimal, but a stream has already told
        its consumer what to expect, so it has to know *before* it answers.

        Peeking one batch is what makes that possible. If it casts, int64 is
        advertised and every batch is cast to it; if it does not, the raw
        decimal is advertised and nothing is touched — which is exactly the
        behaviour that existed before, so an oversized sum still reaches
        ``normalize_arrow_types`` and still widens to float there.

        The peeked batch is held and handed to the first consumer, so nothing
        is consumed twice and the read stays as lazy as one batch.
        """
        if self._schema_cache is not None:
            return self._schema_cache

        from supertable.engine.arrow_result import (
            normalize_arrow_schema, refuse_more_digits_than_held, refuse_unsigned_past_the_sign)

        raw = self.reader.schema
        normalized, changed = normalize_arrow_schema(raw, for_pandas=False)
        if not changed:
            self._schema_cache = (raw, False)
            return self._schema_cache

        try:
            self._pending = self._pending_as_read = self._next_batch()
        except (OSError, duckdb.Error) as error:
            con, self._failed_on = self._failed_on or self._con, None
            self.close()
            if self._lease is not None:
                _let_go_if_invalidated(self._lease.database, con, error)
            told = _told_of_files(error, None, None)
            if told is not error:
                raise told from None
            raise
        if self._pending is None:
            # No rows: nothing can contradict the normalized schema, and an
            # empty result still needs its columns to have the right types.
            self._schema_cache = (normalized, True)
            return self._schema_cache

        # Before anything is cast: 2**128 - 1 reaches here as -1, and that
        # fits every type.
        self._refuse_too_wide(self._pending, self.unsigned, refuse_unsigned_past_the_sign)
        self._refuse_too_wide_inside(self._pending)
        conformed = self._conform(self._pending, normalized)
        if conformed is None:
            # A value outside int64. Advertise what DuckDB gave us and leave
            # the data alone, rather than promise a type it does not fit.
            logger.debug(
                "[duckdb.stream] scale-zero decimal exceeds int64; "
                "streaming the raw decimal type"
            )
            import pyarrow as pa

            self._decimals_as_read = tuple(
                position for position, field in enumerate(raw)
                if pa.types.is_decimal(field.type) and field.type.scale == 0)
            self._refuse_too_wide(self._pending, self._decimals_as_read, refuse_more_digits_than_held)
            self._schema_cache = (raw, False)
        else:
            self._pending = conformed
            self._schema_cache = (normalized, True)
        return self._schema_cache

    def batches(self):
        """Yield record batches until exhausted, then release resources.

        Every batch matches :attr:`schema`, because a consumer that builds a
        frame from ``(batches, schema)`` fails outright if a batch disagrees
        with it.
        """
        return self._read(as_read=False)

    def batches_as_read(self):
        """Yield every batch as the engine gave it (:attr:`schema_as_read`),
        then release resources as ``batches`` does.

        For a consumer that settles each column's type on all of its values
        (``arrow_result.materialize``), including an IPC replay when needed;
        ``batches`` has to settle it on the
        first batch.  A result whose first whole number past 2**63 lay in a
        later batch was an error through ``execute`` for that reason, and an
        answer when its rows came in another order.
        """
        return self._read(as_read=True)

    def _read(self, as_read: bool):
        if self.reader is None:
            return
        from supertable.engine.arrow_result import (
            refuse_more_digits_than_held, refuse_types_no_result_holds, refuse_unsigned_past_the_sign)

        failed = None
        try:
            # A column of a type that has no form outside the engine is
            # refused before a batch of it is handed on.
            refuse_types_no_result_holds(self.reader.schema)
            if as_read:
                target, cast_needed = None, False
                first = self._pending_as_read
            else:
                target, cast_needed = self._prepare()
                first = self._pending
            self._pending = self._pending_as_read = None
            if first is not None:
                self.rows_streamed += first.num_rows
                yield first
            while (batch := self._next_batch()) is not None:
                self.rows_streamed += batch.num_rows
                if as_read:
                    yield batch
                    continue
                self._refuse_too_wide(batch, self.unsigned, refuse_unsigned_past_the_sign)
                self._refuse_too_wide_inside(batch)
                if not cast_needed:
                    self._refuse_too_wide(batch, self._decimals_as_read, refuse_more_digits_than_held)
                    yield batch
                    continue
                conformed = self._conform(batch, target)
                if conformed is None:
                    # The first batch fit int64 and a later one does not, so the
                    # consumer already holds a schema this value contradicts.
                    # Nothing can be salvaged silently at that point.
                    raise ValueError(
                        "a streamed value does not fit the column type this "
                        "result already declared (an integer SUM beyond 2**63 "
                        "is the usual cause). Select CAST(SUM(col) AS DOUBLE), "
                        "or SUM over a DECIMAL column, to choose a type that "
                        "holds it."
                    )
                yield conformed
        except Exception as e:
            # The read failed under way (a file gone, an interrupt): the kept
            # views it went through are given up, as for a query that failed
            # before its first batch.
            self._kept_broken = True
            failed = e
            self._note(e)
            told = _told_of_files(e, None, None)
            if told is not e:
                raise told from None
            raise
        finally:
            con, self._failed_on = self._failed_on or self._con, None
            self.close()
            if failed is not None and self._lease is not None:
                _let_go_if_invalidated(self._lease.database, con, failed)

    @staticmethod
    def _conform(batch, target):
        """Cast *batch* to *target*, or ``None`` when a value does not fit."""
        import pyarrow as pa

        from supertable.engine.arrow_result import conform_column

        try:
            # An INTERVAL has no cast in Arrow and is converted (see
            # ``arrow_result``); one that holds months raises, and that is
            # the result's error, not a value that "does not fit".
            return pa.RecordBatch.from_arrays(
                [conform_column(column, field.type, field.name)
                 for column, field in zip(batch.columns, target)],
                schema=target,
            )
        except (pa.ArrowInvalid, pa.ArrowNotImplementedError):
            return None

    def cancel(self, failed: str = "") -> None:
        """Interrupt the in-flight read. Safe to call from another thread.

        A read this ends is recorded as cancelled, which is no failure.
        *failed* is for a caller that gives the read up, as at a deadline: the
        text it is recorded as failed with.

        A no-op once closed: interrupting a cursor that has been torn down
        reaches freed C++ state rather than a live query.
        """
        with self._teardown_lock:
            if self._closed or self._cursor is None:
                return
            self._cancelled_for = self._cancelled_for or failed
            try:
                self._cursor.interrupt()
            except Exception:
                pass

    def close(self) -> None:
        with self._teardown_lock:
            if self._closed:
                return
            # Set INSIDE the lock so a concurrent cancel() either interrupts a
            # live cursor or sees closed — never interrupts one being freed.
            self._closed = True
        database = self._lease.database if self._lease is not None else None
        try:
            # A fetch under way in another thread is interrupted until it has
            # ended: an interrupt sent just before the engine starts on the
            # batch is lost. No fetch starts any more, ``_closed`` is set.
            wait = 0.0
            while not self._fetch_lock.acquire(timeout=wait):
                try:
                    self._cursor.interrupt()
                except Exception:
                    pass
                wait = 0.05
            try:
                for obj in (self.reader, self._cursor):
                    try:
                        if obj is not None and hasattr(obj, "close"):
                            obj.close()
                    except Exception:
                        pass
            finally:
                self._fetch_lock.release()
            self._leftovers.broken = self._kept_broken
            if database is None:
                self._leftovers.clear()
            elif database.lock.acquire_if_free():
                # What follows is sent on the database's own connection: one
                # thread at a time.
                try:
                    self._leftovers.clear()
                    # And what streams that could not have the connection
                    # when they closed left on it.
                    database.clear_leftovers()
                finally:
                    database.lock.release()
            else:
                # The connection is in use: another thread is setting a read
                # up on it or tearing one down, or this thread is, and this
                # close runs where the collector runs.  It is not waited for
                # (see ``_ConnectionLock``): what this stream made is left
                # for whoever has the connection, or for the next read on
                # the database, to undo.
                database.leftovers.append(self._leftovers)
        finally:
            # After the teardown: until here the pool counts this read open
            # on its database, so the database is not closed for being idle
            # while this stream tears down on it.
            if self._lease is not None:
                # Its leftovers are undone, or queued just above.
                self._lease.leaves(None)
                self._lease.release()
            # A closed stream that somebody keeps must not keep its
            # connection: one that was let go while this stream read on it is
            # closed by DuckDB when nothing refers to it any more.
            self._con = None
        if self.on_close is not None:
            try:
                ncols = len(self.reader.schema) if self.reader is not None else 0
                self.on_close(self.rows_streamed, ncols)
            except Exception:
                # Monitoring must never break a query that already succeeded.
                pass

    def _tear_down(self) -> None:
        """Drop what was this query's own and hand back what the connection
        keeps.  Under the database's lock."""
        self._leftovers.broken = self._kept_broken
        self._leftovers.clear()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()
        return False

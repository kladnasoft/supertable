"""
A table lock is released though its release is interrupted, whoever holds it.

A held lock is renewed by a heartbeat thread until ``RedisLocking.release``
forgets it.  An interruption that is no ``Exception`` (Ctrl-C, ``SystemExit``
from a signal handler) can stop the release before it has run to its end: at
the entry of ``release_simple_lock``, for one.  The holder then left with the
lock still listed, and the heartbeat renewed it for as long as the process
lived: every other writer of the table timed out, and a drop could not be
retried.

``write`` and ``compact`` sent the release again after one such interruption,
and kept the lock after a second one.  The manifest refresh, the recovery of a
published write's outputs, the drop of a table (and its resumption) and the
set-up of a lake's roles released in a plain ``finally`` and kept the lock
after the first.

CPython 3.10 raises a signal that is pending at its next check point, and the
first instruction of an ``except`` or ``finally`` clause that an exception
enters is one, unless that instruction opens a ``try``.  So an interruption
that arrives while an ordinary error is on its way out of the holder is raised
as the holder's ``finally`` begins, and a second one that arrives while the
first is on its way out of the release is raised as the clause that answers
the first begins.  Both are made here the way a signal makes them: the signal
is made pending from C, with no check point between that and the error, and
CPython raises it where it would.

Every holder now sends the release up to three times, each further sending
from a ``finally`` whose first instruction opens a ``try``, until one sending
has returned or raised an ``Exception``.  The release compares the token, so
sending it again can free nothing but this holder's own lease.
"""
from __future__ import annotations

import _thread
import functools
import signal
import threading
import uuid

import polars as pl
import pytest
import redis

from supertable import redis_keys as RK
from supertable.data_writer import DataWriter
from supertable.errors import SecondaryOutputError
from supertable.mirroring.mirror_formats import MirrorFormats
from supertable.rbac.role_manager import RoleManager
from supertable.redis_catalog import RedisCatalog
from supertable.simple_table import SimpleTable
from supertable.super_table import SuperTable
from supertable.storage.storage_interface import before_change
from tests.characterization.raw_files_oracle import ORG

ROLE = "superadmin"
T = "facts"


def _an_error_with_an_interruption_pending(*_args, **_kwargs):
    """Raise an ordinary error (``TypeError``) with a SIGINT made pending just before it.

    Both happen in C, so no check point lies between them: the interruption
    is raised where CPython next looks, after the error has begun to unwind.
    """
    list(map(functools.partial.__call__,
             [functools.partial(_thread.interrupt_main), functools.partial(len, 1)]))


def _an_interruption_with_another_pending():
    """Raise ``KeyboardInterrupt`` from C with a second SIGINT already pending."""
    list(map(functools.partial.__call__,
             [functools.partial(_thread.interrupt_main),
              functools.partial(signal.default_int_handler, signal.SIGINT, None)]))


def _check_point():
    """A function's entry: CPython raises a pending signal here."""
    return None


def _outcome(operation):
    """Run *operation*; return every exception it ended with, interruptions included.

    A signal still pending when it ends is raised at a check point here, in
    one of the nested handlers, and never in pytest's own code.
    """
    seen = []
    try:
        try:
            try:
                operation()
            except BaseException as error:  # noqa: BLE001
                seen.append(error)
            _check_point()
        except BaseException as error:  # noqa: BLE001
            seen.append(error)
        _check_point()
    except BaseException as error:  # noqa: BLE001
        seen.append(error)
    return seen


@pytest.fixture()
def sigint_raises():
    """SIGINT raises ``KeyboardInterrupt`` in this, the main, thread for the test."""
    assert threading.current_thread() is threading.main_thread(), "signals reach the main thread only"
    before = signal.signal(signal.SIGINT, signal.default_int_handler)
    try:
        yield
    finally:
        signal.signal(signal.SIGINT, before)


class Lake:
    def __init__(self):
        self.sup = f"held_{uuid.uuid4().hex[:10]}"
        self.super_table = SuperTable(self.sup, ORG)
        MirrorFormats.enable_with_lock(self.super_table, "PARQUET_MANIFEST")
        self.writer = DataWriter(super_name=self.sup, organization=ORG)
        self.write([1, 2, 3])

    def write(self, keys):
        return tuple(self.writer.write(role_name=ROLE, simple_name=T, overwrite_columns=[],
                                       data=pl.DataFrame({"k": pl.Series(list(keys), dtype=pl.Int64)})))

    def a_drop_that_fails(self, monkeypatch, fault=None):
        """Make the removal of the table's own folder fail: the drop raises with its lock still held."""
        table = SimpleTable(self.super_table, T)
        remove = table.storage.delete_tree

        def refused(path):
            if path == table.simple_dir:
                if fault is not None and fault():
                    _an_error_with_an_interruption_pending()
                raise OSError("the folder cannot be removed")
            return remove(path)

        monkeypatch.setattr(table.storage, "delete_tree", refused)
        return table


def _once():
    """True the first time it is asked, then False."""
    asked = []

    def first():
        asked.append(1)
        return len(asked) == 1
    return first


# Each holder: (lake, monkeypatch, fault) -> (operation, lake of the lock, name of the lock).
# *fault* is None, or a callable that says whether to raise an ordinary error with an
# interruption pending at a call the holder makes after its lock is taken.

def _write(lake, monkeypatch, fault):
    if fault is not None:
        reserve = lake.writer.catalog.reserve_rowids

        def reserve_rowids(*args, **options):
            if fault():
                _an_error_with_an_interruption_pending()
            return reserve(*args, **options)
        monkeypatch.setattr(lake.writer.catalog, "reserve_rowids", reserve_rowids)
    return (lambda: lake.write([7])), lake.sup, T


def _compact(lake, monkeypatch, fault):
    if fault is not None:
        snapshot = SimpleTable.get_simple_table_snapshot

        def get_simple_table_snapshot(table, *args, **options):
            if table.simple_name == T and fault():
                _an_error_with_an_interruption_pending()
            return snapshot(table, *args, **options)
        monkeypatch.setattr(SimpleTable, "get_simple_table_snapshot", get_simple_table_snapshot)
    return (lambda: lake.writer.compact(ROLE, T, small_only=False)), lake.sup, T


def _output_recovery(lake, monkeypatch, fault):
    """A write whose commit is in and whose answer is lost brings its mirrors up to date under a lock of its own."""
    commit = lake.writer.catalog.commit_leaf_and_bump_root
    lost = []

    def commit_and_lose_the_answer(*args, **options):
        answer = commit(*args, **options)
        if not lost:
            lost.append(answer)
            raise redis.ConnectionError("the answer of the commit is lost")
        return answer

    monkeypatch.setattr(lake.writer.catalog, "commit_leaf_and_bump_root", commit_and_lose_the_answer)
    if fault is not None:
        sync = lake.writer._sync_snapshot_outputs     # the recovery's own work, under its lock

        def _sync_snapshot_outputs(*args, **options):
            if fault():
                _an_error_with_an_interruption_pending()
            return sync(*args, **options)
        monkeypatch.setattr(lake.writer, "_sync_snapshot_outputs", _sync_snapshot_outputs)
    return (lambda: lake.write([7])), lake.sup, T


def _manifest_refresh(lake, monkeypatch, fault):
    if fault is not None:
        leaf = RedisCatalog.get_own_leaf

        def get_own_leaf(catalog, org, sup, simple):
            if (sup, simple) == (lake.sup, T) and fault():
                _an_error_with_an_interruption_pending()
            return leaf(catalog, org, sup, simple)
        monkeypatch.setattr(RedisCatalog, "get_own_leaf", get_own_leaf)
    return (lambda: MirrorFormats.refresh_parquet_manifest(lake.super_table, T, ROLE)), lake.sup, T


def _drop(lake, monkeypatch, fault):
    table = lake.a_drop_that_fails(monkeypatch, fault)
    return (lambda: table.delete(ROLE)), lake.sup, T


def _resumed_drop(lake, monkeypatch, fault):
    first = _once()
    table = lake.a_drop_that_fails(monkeypatch, (lambda: not first() and fault()) if fault is not None else None)
    with pytest.raises(OSError, match="cannot be removed"):
        table.delete(ROLE)
    return (lambda: SimpleTable.resume_delete(lake.super_table, T, ROLE)), lake.sup, T


def _role_set_up(lake, monkeypatch, fault):
    fresh = f"roles_{uuid.uuid4().hex[:10]}"
    if fault is not None:
        create = RoleManager._create_role

        def _create_role(manager, *args, **options):
            if manager.super_name == fresh and fault():
                _an_error_with_an_interruption_pending()
            return create(manager, *args, **options)
        monkeypatch.setattr(RoleManager, "_create_role", _create_role)
    return (lambda: RoleManager(super_name=fresh, organization=ORG)), fresh, "roles_init"


HOLDERS = {
    "write": _write, "compact": _compact, "output recovery": _output_recovery,
    "manifest refresh": _manifest_refresh, "drop": _drop, "resumed drop": _resumed_drop,
    "role set-up": _role_set_up,
}

# How the release is interrupted:
#   at the release         a KeyboardInterrupt at the first call of release_simple_lock
#   at the release, twice  the same at its first two calls
#   with a second pending  the first call raises KeyboardInterrupt from C with a second SIGINT pending
#   on an error's way out  an ordinary error leaves the holder's work with a SIGINT pending
INTERRUPTIONS = ("at the release", "at the release, twice", "with a second pending", "on an error's way out")
# ``write`` and ``compact`` sent the release again after one interruption at the release, and their
# ``finally`` began with ``try``: those cases passed before and are kept as guards.
CASES = [(name, how) for how in INTERRUPTIONS for name in HOLDERS]


@pytest.mark.parametrize("holder,how", CASES, ids=[f"{name}, {how}" for name, how in CASES])
def test_the_lock_is_free_and_no_longer_renewed(holder, how, monkeypatch, hermetic_fakeredis, sigint_raises):
    lake = Lake()
    fault = _once() if how == "on an error's way out" else None
    operation, lock_lake, lock_name = HOLDERS[holder](lake, monkeypatch, fault)
    release = RedisCatalog.release_simple_lock
    released = []           # (catalog, token) of every release of this lock, in order

    def interrupted(catalog, org, sup, simple, token):
        if (sup, simple) == (lock_lake, lock_name):
            released.append((catalog, token))
            if how == "at the release" and len(released) == 1 or how == "at the release, twice" and len(released) <= 2:
                # before the library's own release has run a line
                raise KeyboardInterrupt(f"release interrupted, {len(released)}")
            if how == "with a second pending" and len(released) == 1:
                _an_interruption_with_another_pending()
        return release(catalog, org, sup, simple, token)

    monkeypatch.setattr(RedisCatalog, "release_simple_lock", interrupted)
    seen = _outcome(operation)

    assert seen and isinstance(seen[-1], KeyboardInterrupt), seen     # the interruption still reaches the caller
    assert released, "the holder never released"
    key = RK.lock_leaf(ORG, lock_lake, lock_name)
    assert hermetic_fakeredis.get(key) is None                  # free at once, not after its lease
    for catalog, token in released:
        assert key not in catalog._locker._held                 # nothing lists it: nothing renews it
        assert catalog._locker._hb_thread is None               # and the heartbeat has stopped
    assert before_change.get() is None, "an interrupted operation leaked its storage guard"


# What an ``Exception`` of the release did before, holder by holder: write and
# compact go on without it (the output recovery runs inside a write), the
# others raise it.
AFTER_AN_ERROR = {
    "write": "returned", "compact": "returned", "output recovery": "SecondaryOutputError",
    "manifest refresh": "RuntimeError", "drop": "RuntimeError", "resumed drop": "RuntimeError",
    "role set-up": "RuntimeError",
}


@pytest.mark.parametrize("holder", list(HOLDERS))
def test_an_ordinary_error_of_the_release_is_not_answered_with_another_try(holder, monkeypatch, hermetic_fakeredis):
    """The further sendings are for interruptions: an ``Exception`` is raised, or passed over, as before."""
    lake = Lake()
    operation, lock_lake, lock_name = HOLDERS[holder](lake, monkeypatch, None)
    release = RedisCatalog.release_simple_lock
    calls = []

    def broken(catalog, org, sup, simple, token):
        if (sup, simple) == (lock_lake, lock_name):
            calls.append((catalog, org, sup, simple, token))
            raise RuntimeError("the release failed")
        return release(catalog, org, sup, simple, token)

    with monkeypatch.context() as fault:
        fault.setattr(RedisCatalog, "release_simple_lock", broken)
        try:
            operation()
            outcome = "returned"
        except SecondaryOutputError as error:
            assert error.supertable_commit.value == "published"
            outcome = "SecondaryOutputError"
        except RuntimeError as error:
            assert str(error) == "the release failed"
            outcome = "RuntimeError"
    assert outcome == AFTER_AN_ERROR[holder]
    tokens = [call[4] for call in calls]
    assert tokens and len(tokens) == len(set(tokens))       # each lock was asked once
    for call in calls:                                       # this test's own tidying
        release(*call)

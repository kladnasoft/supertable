"""A worker that stops in a mirror step, a compaction or a drop leaves the table usable.

Work that changes a table's folders outside Redis runs under a storage claim (``RedisCatalog.storage_claim``).
The claim used to have no end: a process killed, sent SIGTERM or interrupted there, or one Redis command lost
as it was given up, left it behind.  Then every later mirror step of the table was refused while its writes
reported success, so its mirrors stayed where they were for good, and ``SimpleTable.delete``,
``resume_delete`` and ``SuperTable.delete`` were refused for good with advice to retry.  A claim now lasts as
long as its worker: it ends with the worker's table lock, and a drop waits for it as it waits for the lock.

The other half is what the claim was made for.  A worker that was stopped for longer than its claim lasts,
and then goes on, must not touch what another worker has meanwhile put under the name: before each object it
removes and before each mirror commit it asks whether the claim is still its own.

Real Redis and LOCAL storage.  The stopped workers are processes of their own that take their table locks for
four seconds, so a test waits a lease out, and no fixed time.
"""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import polars as pl
import pyarrow.parquet as pq
import pytest
import redis

from supertable import DataWriter, DeletionInProgressError, SimpleTable, SuperTable
from supertable import redis_keys as RK
from supertable.errors import LockLostError
from supertable.locking.redis_lock import RedisLocking
from supertable.mirroring.mirror_formats import MirrorFormats
from supertable.redis_catalog import RedisCatalog

from test_suite.test_manifest_and_receipt_publication import ORG, ROLE, TABLE, Lake

LEASE_S = 4
SOURCE = str(Path(__file__).resolve().parents[1])

#: The worker: an operation that stops itself, once, at its first change under its claim.
WORKER = r'''
import os, sys, traceback
sys.path.insert(0, sys.argv.pop(1))
import polars as pl
from supertable import DataWriter, SimpleTable, SuperTable
from supertable.locking.redis_lock import RedisLocking
from supertable.mirroring import mirror_common
from supertable.redis_catalog import RedisCatalog
from supertable.storage.local_storage import LocalStorage

lake, operation, point, stop, lease = sys.argv[1:]
acquire = RedisLocking.acquire
RedisLocking.acquire = lambda self, key, ttl_s=30, timeout_s=30, *a, **k: acquire(self, key, int(lease), timeout_s, *a, **k)
if hasattr(RedisCatalog, "_STORAGE_CLAIM_MS"):
    RedisCatalog._STORAGE_CLAIM_MS = int(lease) * 1000
org, stopped = "kladna-soft", []


def halt():
    if not stopped:
        stopped.append(1)
        os.kill(os.getpid(), int(stop))


def under(*folder):
    return os.path.join(org, lake, *folder) + os.sep


real_remove, seen = LocalStorage._delete_if_present, []
def remove(self, path):
    target = {"drop": under("tables", "facts"), "lake": under()}.get(operation)
    if target and os.path.normpath(path).startswith(target):
        if len(seen) == int(point):
            halt()
        seen.append(path)
    return real_remove(self, path)
LocalStorage._delete_if_present = remove

real_put = mirror_common.put_whole
def put_whole(storage, path, data):
    if operation in ("mirror", "compact") and "/_delta_log/" in path:
        halt()
    return real_put(storage, path, data)
mirror_common.put_whole = put_whole

# Inside the put of a Delta commit, after put_whole has asked.
real_atomic = LocalStorage.write_bytes_atomic
def write_bytes_atomic(self, path, data):
    if operation == "mirror_put" and "/_delta_log/" in str(path):
        halt()
    return real_atomic(self, path, data)
LocalStorage.write_bytes_atomic = write_bytes_atomic

# In the last step of the removal of the table's folder, once that step's own ask has passed.
import inspect
real_sure = RedisCatalog._storage_claim_is_sure
def sure(self, key):
    ok = real_sure(self, key)
    if ok and operation == "drop_last" and any(
            f.function == "_remove_emptied_folder"
            and str(f.frame.f_locals.get("path", "")).rstrip("/").endswith(os.path.join("tables", "facts"))
            for f in inspect.stack(0)[1:8]):
        halt()
    return ok
RedisCatalog._storage_claim_is_sure = sure

try:
    if operation in ("mirror", "mirror_put"):
        DataWriter(super_name=lake, organization=org).write(
            "superadmin", "facts", pl.DataFrame({"k": [5]}, schema={"k": pl.Int64}), [])
    elif operation == "compact":
        DataWriter(super_name=lake, organization=org).compact("superadmin", "facts", small_only=False)
    elif operation in ("drop", "drop_last"):
        SimpleTable(SuperTable(lake, org), "facts").delete("superadmin")
    else:
        SuperTable(lake, org).delete("superadmin")
    print("ENDED")
except BaseException as error:
    print(type(error).__name__, error)
'''


@pytest.fixture
def lake():
    return Lake()


def _start(lake, operation, stop, point=1) -> subprocess.Popen:
    return subprocess.Popen(
        [sys.executable, "-I", "-B", "-c", WORKER, SOURCE, lake.name, operation, str(point), str(int(stop)),
         str(LEASE_S)],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, env=dict(os.environ))


def _wait_until_stopped(worker: subprocess.Popen) -> None:
    _pid, status = os.waitpid(worker.pid, os.WUNTRACED)
    assert os.WIFSTOPPED(status), worker.stdout.read()


def _lease_ran_out(lake, *, lake_claim=False) -> None:
    """Wait for the stopped worker's table lock to expire, as its process no longer renews it."""
    client = lake.catalog.r
    deadline = time.monotonic() + 60
    while client.exists(RK.lock_leaf(ORG, lake.name, TABLE)):
        assert time.monotonic() < deadline, "the dead worker's lock never expired"
        time.sleep(0.05)
    while lake_claim and client.exists(RK.meta_storage_workers(ORG, lake.name)):
        # A lake drop holds no table lock: its claim is what has to end.
        assert time.monotonic() < deadline, "the dead lake drop's claim never ended"
        time.sleep(0.05)


def _delta_rows(lake) -> list:
    base = os.path.join(lake.storage.root, ORG, lake.name, "delta", TABLE)
    live: dict = {}
    for name in sorted(n for n in os.listdir(os.path.join(base, "_delta_log")) if n.endswith(".json")):
        with open(os.path.join(base, "_delta_log", name)) as log:
            for line in log:
                action = json.loads(line)
                if "add" in action:
                    live[action["add"]["path"]] = True
                if "remove" in action:
                    live.pop(action["remove"]["path"], None)
    return sorted(k for path in live for k in pq.read_table(os.path.join(base, path)).column("k").to_pylist())


def _mirrored(lake) -> None:
    MirrorFormats.enable_with_lock(lake.table, "DELTA")
    for k in (1, 2, 3):
        lake.write([k])
    assert _delta_rows(lake) == [1, 2, 3]


def _the_table_works(lake, rows) -> None:
    lake.writer = lake.new_writer()
    lake.write([7])
    assert lake.read() == rows + [7]
    assert _delta_rows(lake) == rows + [7], "the next write brings the mirror to the table"
    lake.write([1], keys=["k"], delete_only=True)
    assert lake.read() == _delta_rows(lake) == sorted((set(rows) | {7}) - {1})
    SimpleTable(lake.table, TABLE).delete(ROLE)
    assert lake.leaf() is None
    SuperTable(lake.name, ORG).delete(ROLE)


# ---------------------------------------------------------------------------
# A worker that is gone
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("stop", [signal.SIGKILL, signal.SIGTERM])
@pytest.mark.parametrize("operation", ["mirror", "compact", "drop", "lake"])
def test_a_killed_worker_gives_its_claim_up_with_its_lease(lake, operation, stop):
    _mirrored(lake)
    worker = _start(lake, operation, stop)
    out, _ = worker.communicate(timeout=120)
    assert worker.returncode == -stop, out

    _lease_ran_out(lake, lake_claim=operation == "lake")
    if operation == "lake":
        SuperTable(lake.name, ORG).delete(ROLE)
        assert not lake.catalog.r.exists(RK.meta_root(ORG, lake.name))
        return
    if operation == "drop":
        with pytest.raises(DeletionInProgressError, match="resume_delete"):
            lake.write([9])
        SimpleTable.resume_delete(lake.table, TABLE, ROLE)
        assert lake.leaf() is None
        lake.write([3])
        assert lake.read() == _delta_rows(lake) == [3]
        SuperTable(lake.name, ORG).delete(ROLE)
        return
    _the_table_works(lake, [1, 2, 3] + ([5] if operation == "mirror" else []))


@pytest.mark.parametrize("fault", ["ctrl-c", "lost"])
@pytest.mark.parametrize("operation", ["mirror", "compact", "drop", "lake"])
def test_a_claim_given_up_by_a_lost_command_ends_with_the_lease(lake, monkeypatch, operation, fault):
    """Ctrl-C lands as the claim is given up, or the command that gives it up never reaches Redis.  A drop
    gives its claim up with its catalog clean-up, or, when it fails, with its lock: Redis goes away after its
    first removal, or its storage fails and Ctrl-C lands in the release."""
    _mirrored(lake)
    acquire, command = RedisLocking.acquire, redis.Redis.execute_command
    workers = RK.meta_storage_workers(ORG, lake.name)
    state = {"outage": False, "fired": 0}

    def short(self, key, ttl_s=30, timeout_s=30, *args, **kwargs):
        return acquire(self, key, LEASE_S, timeout_s, *args, **kwargs)

    def faulty(self, *args, **kwargs):
        names = [arg.decode() if isinstance(arg, bytes) else str(arg) for arg in args]
        gives_up = workers in names and names[0] in ("EVAL", "EVALSHA") and (
            names[0] == "EVAL" and "HDEL" in names[1] and "HSET" not in names[1]
            or names[1] in _release_shas())
        if state["outage"] or (gives_up and not state["fired"]):
            state["fired"] += 1
            if fault == "ctrl-c" and not state["outage"]:
                raise KeyboardInterrupt
            raise redis.ConnectionError("Connection closed by server.")
        return command(self, *args, **kwargs)

    remove = lake.storage._delete_if_present

    def failing_removal(path):
        if fault == "ctrl-c":
            raise OSError("the storage failed")
        state["outage"] = True
        return remove(path)

    with monkeypatch.context() as patched:
        patched.setattr(RedisLocking, "acquire", short)
        if hasattr(RedisCatalog, "_STORAGE_CLAIM_MS"):
            patched.setattr(RedisCatalog, "_STORAGE_CLAIM_MS", LEASE_S * 1000)
        patched.setattr(redis.Redis, "execute_command", faulty)
        if operation in ("drop", "lake"):
            patched.setattr(lake.storage, "_delete_if_present", failing_removal)
        try:
            if operation == "mirror":
                lake.write([5])
            elif operation == "compact":
                lake.writer.compact(ROLE, TABLE, small_only=False)
            elif operation == "drop":
                SimpleTable(lake.table, TABLE).delete(ROLE)
            else:
                lake.table.delete(ROLE)
        except (redis.ConnectionError, OSError, KeyboardInterrupt, LockLostError):
            # A drop out of Redis's reach cannot tell that the lock is still its own, and stops.
            pass
    assert state["fired"], "the fault never struck"

    _lease_ran_out(lake, lake_claim=operation == "lake")
    if operation == "lake":
        SuperTable(lake.name, ORG).delete(ROLE)
        assert not lake.catalog.r.exists(RK.meta_root(ORG, lake.name))
        return
    if operation == "drop":
        SimpleTable.resume_delete(lake.table, TABLE, ROLE)
        lake.write([3])
        assert lake.read() == _delta_rows(lake) == [3]
        return
    _the_table_works(lake, [1, 2, 3] + ([5] if operation == "mirror" else []))


def _release_shas() -> set:
    import hashlib
    return {hashlib.sha1(getattr(RedisCatalog, name, "").encode()).hexdigest()
            for name in ("_LUA_RELEASE_LOCK_AND_CLAIM", "_LUA_RELEASE_STORAGE_CLAIM")}


# ---------------------------------------------------------------------------
# A worker that is stopped, and goes on once its claim has ended
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("operation", ["drop", "lake", "mirror", "drop_last", "mirror_put"])
def test_a_worker_stopped_for_longer_than_its_claim_changes_nothing_after_it_goes_on(lake, operation):
    """The whole process is stopped (SIGSTOP) in the middle of its step; its claim ends; another worker
    finishes the step and writes the name again; the stopped worker goes on (SIGCONT).  On a5c33c3 the claim
    never ended, and no other worker got that far.

    ``drop_last`` is stopped in the last step of the removal of the table's folder, after that step asked,
    which on a disk used to remove the folder with whatever it held by then; ``mirror_put`` inside the put
    of a Delta commit, after the put asked, which then wrote the commit of the dropped table into the
    re-created table's log."""
    _mirrored(lake)
    worker = _start(lake, operation, signal.SIGSTOP)
    try:
        _wait_until_stopped(worker)
        _lease_ran_out(lake, lake_claim=operation == "lake")
        if operation == "lake":
            SuperTable(lake.name, ORG).delete(ROLE)
            lake.table = SuperTable(lake.name, ORG)
            MirrorFormats.enable_with_lock(lake.table, "DELTA")
        else:
            SimpleTable(lake.table, TABLE).delete(ROLE)
        lake.writer = lake.new_writer()
        assert lake.write([70, 71])[2] == 2
    finally:
        worker.send_signal(signal.SIGCONT)
        out, _ = worker.communicate(timeout=120)

    assert lake.read() == [70, 71], out
    assert _delta_rows(lake) == [70, 71], out
    if operation not in ("mirror", "mirror_put"):
        assert "LockLostError" in out, "the stopped drop says that it did not finish"
    lake.write([72])
    assert lake.read() == _delta_rows(lake) == [70, 71, 72]


# ---------------------------------------------------------------------------
# A worker that is at work
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("scope,holder", [("table", "mirror"), ("table", "compact"), ("table", "drop"),
                                          ("lake", "mirror"), ("lake", "drop")])
def test_a_drop_waits_for_work_that_holds_the_tables_storage(lake, monkeypatch, scope, holder):
    """It was refused at once with "Storage work is active".  The work is let go once the drop has asked for
    the table's lock, or has ended without asking."""
    _mirrored(lake)
    held, finish, asked = threading.Event(), threading.Event(), threading.Event()
    acquire, remove = RedisLocking.acquire, lake.storage._delete_if_present
    from supertable.mirroring import mirror_common
    put = mirror_common.put_whole
    threads: dict = {}

    def hold():
        if threading.current_thread() is threads.get("holder") and not held.is_set():
            held.set()
            assert finish.wait(60)

    def put_whole(storage, path, data):
        if "/_delta_log/" in path:
            hold()
        return put(storage, path, data)

    def _delete_if_present(path):
        if f"/tables/{TABLE}/" in f"/{path}":
            hold()
        return remove(path)

    def noted(self, key, *args, **kwargs):
        if threading.current_thread() is threads.get("drop"):
            asked.set()
        return acquire(self, key, *args, **kwargs)

    monkeypatch.setattr(mirror_common, "put_whole", put_whole)
    monkeypatch.setattr(lake.storage, "_delete_if_present", _delete_if_present)
    monkeypatch.setattr(RedisLocking, "acquire", noted)

    def work():
        threads["holder"] = threading.current_thread()
        if holder == "mirror":
            return lake.write([4])
        if holder == "compact":
            return lake.new_writer().compact(ROLE, TABLE, small_only=False)
        return SimpleTable(lake.table, TABLE).delete(ROLE)

    def drop():
        threads["drop"] = threading.current_thread()
        if scope == "table":
            return SimpleTable(lake.table, TABLE).delete(ROLE)
        return SuperTable(lake.name, ORG).delete(ROLE)

    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(work)
        try:
            assert held.wait(60)
            second = pool.submit(drop)
            while not asked.wait(0.05) and not second.done():
                pass
            refused = second.done() and second.exception()
        finally:
            finish.set()
        first.result(timeout=120)
        second.result(timeout=120)
    assert not refused, refused
    assert lake.leaf() is None
    assert not os.path.exists(os.path.join(lake.storage.root, ORG, lake.name, "delta", TABLE))


@pytest.mark.parametrize("scope", ["table", "lake"])
def test_a_drop_waits_for_claimed_work_that_goes_on_for_seconds(lake, monkeypatch, scope):
    """The work goes on for seconds after the drop asked for the table's lock: the drop waits it out (for up
    to a minute), as it waits for any writer, and then drops."""
    _mirrored(lake)
    held, finish, asked = threading.Event(), threading.Event(), threading.Event()
    acquire = RedisLocking.acquire
    from supertable.mirroring import mirror_common
    put = mirror_common.put_whole
    threads: dict = {}

    def put_whole(storage, path, data):
        if threading.current_thread() is threads.get("holder") and "/_delta_log/" in path and not held.is_set():
            held.set()
            assert finish.wait(120)
        return put(storage, path, data)

    def noted(self, key, *args, **kwargs):
        if threading.current_thread() is threads.get("drop"):
            asked.set()
        return acquire(self, key, *args, **kwargs)

    monkeypatch.setattr(mirror_common, "put_whole", put_whole)
    monkeypatch.setattr(RedisLocking, "acquire", noted)

    def work():
        threads["holder"] = threading.current_thread()
        return lake.write([4])

    def drop():
        threads["drop"] = threading.current_thread()
        if scope == "table":
            return SimpleTable(lake.table, TABLE).delete(ROLE)
        return SuperTable(lake.name, ORG).delete(ROLE)

    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(work)
        try:
            assert held.wait(60)
            second = pool.submit(drop)
            assert asked.wait(60) or second.done()
            started = time.monotonic()
            while time.monotonic() - started < 5 and not second.done():
                time.sleep(0.05)
            waiting = not second.done()
            refused = second.done() and second.exception()
        finally:
            finish.set()
        first.result(timeout=120)
        second.result(timeout=120)
    assert waiting, f"the drop gave up within seconds: {refused!r}"
    assert lake.leaf() is None


@pytest.mark.parametrize("holder", ["mirror", "plain"])
def test_a_table_drop_that_waited_in_vain_says_why(lake, monkeypatch, holder):
    """A drop that meets work longer than it waits (a minute; two seconds here).  Work that claims the table's
    storage refuses it as such work refused it before it waited: ``DeletionInProgressError`` with
    ``storage_active``, which says to retry.  Any other holder of the lock times it out, as it always did."""
    threads: dict = {}
    acquire = RedisLocking.acquire

    def short(self, key, ttl_s=30, timeout_s=30, *args, **kwargs):
        if threading.current_thread() is threads.get("drop"):
            timeout_s = 2
        return acquire(self, key, ttl_s, timeout_s, *args, **kwargs)

    def drop():
        threads["drop"] = threading.current_thread()
        return SimpleTable(lake.table, TABLE).delete(ROLE)

    if holder == "plain":
        lake.write([1, 2, 3])
        token = lake.catalog.acquire_simple_lock(ORG, lake.name, TABLE, ttl_s=60)
        assert token
        monkeypatch.setattr(RedisLocking, "acquire", short)
        try:
            with ThreadPoolExecutor(max_workers=1) as pool:
                with pytest.raises(TimeoutError, match="Could not acquire lock"):
                    pool.submit(drop).result(timeout=120)
        finally:
            lake.catalog.release_simple_lock(ORG, lake.name, TABLE, token)
    else:
        _mirrored(lake)
        held, finish = threading.Event(), threading.Event()
        from supertable.mirroring import mirror_common
        put = mirror_common.put_whole

        def put_whole(storage, path, data):
            if threading.current_thread() is threads.get("holder") and "/_delta_log/" in path and not held.is_set():
                held.set()
                assert finish.wait(120)
            return put(storage, path, data)

        def work():
            threads["holder"] = threading.current_thread()
            return lake.write([4])

        monkeypatch.setattr(mirror_common, "put_whole", put_whole)
        monkeypatch.setattr(RedisLocking, "acquire", short)
        with ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(work)
            try:
                assert held.wait(60)
                with pytest.raises(DeletionInProgressError, match="Storage work is active") as refused:
                    pool.submit(drop).result(timeout=120)
                assert refused.value.storage_active
            finally:
                finish.set()
            first.result(timeout=120)
    assert lake.leaf() is not None, "nothing was dropped"
    monkeypatch.setattr(RedisLocking, "acquire", acquire)
    SimpleTable(lake.table, TABLE).delete(ROLE)
    assert lake.leaf() is None


# ---------------------------------------------------------------------------
# A worker that is alive, in one call longer than its claim lasts
# ---------------------------------------------------------------------------

def _claim(lake):
    raw = lake.catalog.r.hget(RK.meta_storage_workers(ORG, lake.name), TABLE)
    if raw is None:
        return None
    token, ends = (raw.decode() if isinstance(raw, bytes) else raw).rsplit(":", 1)
    return token, int(ends)


def _redis_ms(lake) -> int:
    seconds, micros = lake.catalog.r.time()
    return int(seconds) * 1000 + int(micros) // 1000


def test_a_live_worker_keeps_its_claim_through_a_call_longer_than_the_claim_lasts(lake, monkeypatch):
    """One storage call of a mirror step (a slow put) outlasts the claim's life while its worker is alive,
    its lock renewed by the lock's own heartbeat.  Only the worker's keeper renews the claim; without it the
    claim ended in the middle of the call, and a lake drop then removed the lake under the put, which
    landed after it."""
    _mirrored(lake)
    monkeypatch.setattr(RedisCatalog, "_STORAGE_CLAIM_MS", 6000)
    inside, go_on = threading.Event(), threading.Event()
    threads: dict = {}
    put = lake.storage.write_bytes_atomic

    def slow(path, data):
        if threading.current_thread() is threads.get("writer") and "/_delta_log/" in path and not inside.is_set():
            inside.set()
            assert go_on.wait(120)
        return put(path, data)

    monkeypatch.setattr(lake.storage, "write_bytes_atomic", slow)

    def write():
        threads["writer"] = threading.current_thread()
        return lake.write([4])

    with ThreadPoolExecutor(max_workers=1) as pool:
        writing = pool.submit(write)
        try:
            assert inside.wait(60), "the write never reached its put"
            token, first_end = _claim(lake)
            deadline = time.monotonic() + 60
            while _redis_ms(lake) <= first_end + 1000:          # the claim's first life is over
                assert time.monotonic() < deadline
                time.sleep(0.05)
            now = _claim(lake)
            assert now is not None and now[0] == token, "the claim of a live worker stood past its first life"
            assert now[1] > _redis_ms(lake), "and it had not ended"
        finally:
            go_on.set()
        writing.result(timeout=120)
    assert _claim(lake) is None, "given up with the lock"
    assert lake.read() == _delta_rows(lake) == [1, 2, 3, 4]

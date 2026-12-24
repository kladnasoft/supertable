"""
A stream may be closed by another thread while a batch of it is being fetched.

``StreamHandle.close`` freed the Arrow reader and the cursor under the fetch.
The fetching thread then never came back, so a server lost one worker for each
client that went away, or DuckDB read freed memory and the process died. Close
now interrupts the fetch and waits for it to end before it frees anything.

``SparkStreamHandle.close`` has its own case in ``test_spark_streaming.py``.
"""
from __future__ import annotations

import os
import subprocess
import sys
import threading
import time

import pyarrow as pa
import pytest

from supertable.engine.duckdb import StreamHandle

SCHEMA = pa.schema([("n", pa.int64())])


class _Result:
    """The reader and the cursor of a result whose next batch takes until it is
    interrupted, as one that DuckDB still sorts for does. An interrupt that
    comes in the first moments of the fetch is lost, as DuckDB's is."""

    schema = SCHEMA

    def __init__(self):
        self.fetching = threading.Event()
        self.interrupted = threading.Event()
        self.freed_under_a_fetch = False
        self.closed = False
        self.started = 0.0

    def __iter__(self):
        return self

    def __next__(self):
        self.started = time.monotonic()
        self.fetching.set()
        try:
            if not self.interrupted.wait(10):
                raise AssertionError("the fetch was never interrupted")
            raise OSError("INTERRUPT Error: Interrupted!")
        finally:
            self.fetching.clear()

    def interrupt(self):
        if time.monotonic() - self.started > 0.1:
            self.interrupted.set()

    def close(self):
        self.freed_under_a_fetch |= self.fetching.is_set()
        self.closed = True


def _read_in_a_thread(handle):
    ended = []

    def read():
        try:
            for _ in handle.batches():
                pass
            ended.append(None)
        except Exception as error:
            ended.append(error)

    thread = threading.Thread(target=read, daemon=True)
    thread.start()
    return thread, ended


@pytest.mark.parametrize("cancel_first", [False, True])
def test_a_fetch_is_ended_before_the_result_is_freed(cancel_first):
    result = _Result()
    handle = StreamHandle(reader=result, cursor=result, connection=object(),
                          views=[], dv_keys=[], cache=None)
    reader, ended = _read_in_a_thread(handle)
    assert result.fetching.wait(5)

    if cancel_first:
        handle.cancel()
    handle.close()

    assert result.closed and not result.freed_under_a_fetch
    reader.join(5)
    assert not reader.is_alive()
    assert "INTERRUPT" in str(ended[0]), "a stream closed half way is no whole result"


def _ends_as(stop):
    """What is known of a stream when it is recorded, that *stop* ended."""
    result = _Result()
    handle = StreamHandle(reader=result, cursor=result, connection=object(),
                          views=[], dv_keys=[], cache=None)
    known = []
    handle.on_close = lambda _rows, _cols: known.append((handle.error, handle.cancelled))
    reader, ended = _read_in_a_thread(handle)
    assert result.fetching.wait(5)
    while reader.is_alive():
        stop(handle, result)
        reader.join(0.05)
    assert "INTERRUPT" in str(ended[0])
    [ends] = known
    return ends


def test_a_read_that_is_stopped_on_request_has_not_failed():
    """Both were recorded as errors, "INTERRUPT Error: Interrupted!"."""
    assert _ends_as(lambda handle, _: handle.cancel()) == (None, True)
    assert _ends_as(lambda handle, _: handle.close()) == (None, True)


def test_a_read_that_is_given_up_or_that_nobody_stopped_has_failed():
    assert _ends_as(lambda handle, _: handle.cancel("it took too long")) == ("it took too long", False)
    # DuckDB says so as well when another of its threads failed first.
    assert _ends_as(lambda _, result: result.interrupt()) == ("INTERRUPT Error: Interrupted!", False)


def test_no_fetch_starts_on_a_closed_stream():
    result = _Result()
    handle = StreamHandle(reader=result, cursor=result, connection=object(),
                          views=[], dv_keys=[], cache=None)
    handle.close()

    with pytest.raises(RuntimeError, match="closed before its last batch"):
        list(handle.batches())
    assert not result.fetching.is_set() and result.started == 0.0


def test_a_close_on_the_fetching_thread_does_not_wait_for_itself():
    """What a collector or a signal handler can do."""
    class _ClosedFromInside(_Result):
        def __next__(self):
            handle.close()
            raise OSError("INTERRUPT Error: Interrupted!")

    result = _ClosedFromInside()
    handle = StreamHandle(reader=result, cursor=result, connection=object(),
                          views=[], dv_keys=[], cache=None)
    reader, ended = _read_in_a_thread(handle)
    reader.join(5)
    assert not reader.is_alive() and result.closed


_IN_A_PROCESS = """
import threading, time, random, os, sys, duckdb
from supertable.engine.duckdb import StreamHandle
con = duckdb.connect(); con.execute("SET threads=2"); rnd = random.Random(5); stuck = 0
con.execute("CREATE TABLE t AS SELECT i, 'v' || i AS s FROM range(200000) r(i)")
for turn in range(200):
    cursor = con.cursor()
    sql = rnd.choice(["SELECT i, s, s || 'x' AS y FROM t", "SELECT * FROM t ORDER BY s",
                      "SELECT i % 100 AS k, SUM(i) AS n FROM t GROUP BY ALL"])
    handle = StreamHandle(reader=cursor.execute(sql).to_arrow_reader(2048), cursor=cursor,
                          connection=con, views=[], dv_keys=[], cache=None)
    def read():
        try:
            for _ in handle.batches(): pass
        except (OSError, RuntimeError, duckdb.Error): pass
    reader = threading.Thread(target=read, daemon=True); reader.start()
    time.sleep(rnd.random() * rnd.choice([0.0005, 0.005, 0.02]))
    if turn % 2: handle.cancel()
    handle.close(); reader.join(10); stuck += reader.is_alive()
    if stuck: break
print("stuck", stuck, "after", turn + 1, con.execute("SELECT COUNT(*) FROM t").fetchone()[0], flush=True)
os._exit(0)
"""


def test_two_hundred_streams_of_duckdb_are_closed_while_they_are_read():
    """In a process of its own: DuckDB used to end it."""
    done = subprocess.run([sys.executable, "-c", _IN_A_PROCESS], env=dict(os.environ),
                          capture_output=True, text=True, timeout=110)

    assert done.returncode == 0, f"the process died with {done.returncode}: {done.stderr[-300:]}"
    assert done.stdout.split() == ["stuck", "0", "after", "200", "200000"]

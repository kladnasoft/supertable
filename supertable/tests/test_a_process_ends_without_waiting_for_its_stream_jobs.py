"""
A process with background stream jobs ends when it is told to.

The jobs ran on the threads of a ``ThreadPoolExecutor``. Python waits for those
before it runs the first exit handler: a process whose main thread had ended
stayed until its running jobs and the waiting ones were done, which without a
deadline is for ever, and the handler that would have stopped them came after.
A container was then killed, its jobs stayed ``running``, and no other exit
handler of the process ran either.

Every test starts a real interpreter and lets it end. The catalog is a
fakeredis in that process and the query a stand-in, so nothing of it outlives
the process but what it prints.
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import textwrap
import time
from pathlib import Path

import supertable

SHUTDOWN = "process is shutting down"

_PROGRAM = textwrap.dedent('''
    import atexit
    import json
    import os
    import signal
    import sys
    import threading
    import time
    from types import SimpleNamespace

    jobs, opened, main_ended, handlers_began = [], [], [], []


    def report():
        """What became of the jobs, once the runner's exit handler has run."""
        found = [store.get("org", rec.job_id) for rec in jobs]
        print("REPORT " + json.dumps({
            "who": who, "jobs": [[rec.state, rec.error, rec.rows, rec.chunks] for rec in found],
            "opened": len(opened), "handlers_after": handlers_began[0] - main_ended[0],
            "ended_after": time.time() - main_ended[0]}), flush=True)
        if who == "child":
            os._exit(0)     # before the exit handlers of polars and DuckDB, see below


    # Exit handlers run last in, first out: this one runs after the runner's, but
    # before those of polars and DuckDB. A forked child that has imported them and
    # does nothing else can hang (polars 1.44) or crash (DuckDB 1.5) in those.
    import duckdb
    import polars

    atexit.register(report)

    import fakeredis
    import pyarrow as pa

    import supertable.data_reader
    from supertable.config.settings import settings
    from supertable.storage.local_storage import LocalStorage
    from supertable.streaming import JobStore, runner

    atexit.register(lambda: handlers_began.append(time.time()))     # and this one before it

    # Made before any thread starts: a child forked while Arrow sets itself up in
    # one waits for it for ever.
    SCHEMA = pa.schema([("n", pa.int64())])
    BATCH = pa.record_batch([[7]], schema=SCHEMA)
    who = "parent"
    store = JobStore(catalog=SimpleNamespace(r=fakeredis.FakeStrictRedis(decode_responses=True)))
    storage = LocalStorage(root=os.getcwd())
    runner.get_storage = lambda: storage


    class Query:
        """The result of the SQL: ``sorts`` has its first batch after eight
        seconds, ``one`` has a single batch, ``endless`` has always one more
        and ``rare`` has the next after eight seconds. A cancel stops a fetch
        that waits, and is forgotten when there is none, as DuckDB does."""

        schema = SCHEMA

        def __init__(self, sql):
            opened.append(self)
            self.sql, self.fetching, self.stopped = sql, threading.Event(), threading.Event()

        def batches(self):
            if self.sql == "sorts":
                self.wait()
            yield BATCH
            while self.sql in ("endless", "rare"):
                if self.sql == "rare":
                    self.wait()
                yield BATCH

        def wait(self):
            self.fetching.set()
            stopped = self.stopped.wait(8)
            self.fetching.clear()
            if stopped:
                raise OSError("INTERRUPT Error: Interrupted!")

        def cancel(self, failed=""):
            if self.fetching.is_set():
                self.stopped.set()

        def close(self):
            pass


    supertable.data_reader.DataReader = lambda query, **_kw: SimpleNamespace(stream=lambda **_kw: Query(query))


    def submit(sql):
        jobs.append(runner.submit_and_run("org", "lake", sql, "reader", store=store, deadline_sec=0))
        return jobs[-1]


    def until(condition):
        end = time.time() + 20
        while not condition():
            assert time.time() < end, "the job did not get that far"
            time.sleep(0.01)


    def fetching():
        """The first query that was opened fetches its first batch."""
        until(lambda: opened and opened[0].fetching.is_set())
''')

_LAST_LINE = "\nmain_ended.append(time.time())\n"


def _run(tmp_path, body, code=0, last=_LAST_LINE, **env):
    """Run *body* in a process of its own: its reports, and what it logged."""
    begun = time.time()
    done = subprocess.run(
        [sys.executable, "-c", _PROGRAM + textwrap.dedent(body) + last], cwd=str(tmp_path),
        env={**os.environ, "PYTHONPATH": str(Path(supertable.__file__).resolve().parents[1]),
             "SUPERTABLE_HOME": str(tmp_path), "SUPERTABLE_STREAM_MAX_CONCURRENT_JOBS": "1", **env},
        capture_output=True, text=True, timeout=60, check=False)
    assert done.returncode == code, done.stderr[-2000:]
    assert "Traceback" not in done.stderr and "Exception" not in done.stderr, done.stderr[-2000:]
    found = [json.loads(line.partition(" ")[2]) for line in done.stdout.splitlines() if line.startswith("REPORT ")]
    assert found, done.stderr[-2000:]
    assert time.time() - begun < 40
    return {report["who"]: report for report in found}, done.stderr


def test_running_jobs_are_stopped_and_waiting_ones_are_not_started(tmp_path):
    reports, _log = _run(tmp_path, """
        running, *waiting = [submit("sorts") for _ in range(3)]
        fetching()
        """)
    report = reports["parent"]
    assert report["handlers_after"] < 1.5, "the exit handlers waited for the jobs"
    assert report["ended_after"] < 4
    assert report["jobs"] == [["failed", SHUTDOWN, 0, 0]] * 3
    assert report["opened"] == 1


def test_a_job_that_waits_for_its_consumer_is_stopped(tmp_path):
    reports, log = _run(tmp_path, """
        waits = submit("endless")
        until(lambda: store.get("org", waits.job_id).chunks == 2)
        time.sleep(0.2)
        """, SUPERTABLE_STREAM_CHUNK_BYTES="1", SUPERTABLE_STREAM_MAX_AHEAD_CHUNKS="2")
    report = reports["parent"]
    assert report["ended_after"] < 4
    assert report["jobs"] == [["failed", SHUTDOWN, 2, 2]]
    assert "abandoned" not in log


def test_a_stop_signal_that_ends_the_process_stops_the_jobs(tmp_path):
    reports, _log = _run(tmp_path, """
        def stop(*_):
            main_ended.append(time.time())
            sys.exit(3)

        signal.signal(signal.SIGTERM, stop)
        running, waiting = submit("sorts"), submit("sorts")
        fetching()
        os.kill(os.getpid(), signal.SIGTERM)
        time.sleep(30)
        """, code=3, last="")
    report = reports["parent"]
    assert report["handlers_after"] < 1.5 and report["ended_after"] < 4
    assert report["jobs"] == [["failed", SHUTDOWN, 0, 0]] * 2


def test_a_forked_child_ends_with_its_own_jobs_and_leaves_those_of_its_parent(tmp_path):
    reports, _log = _run(tmp_path, """
        submit("sorts")
        fetching()
        pid = os.fork()
        if pid == 0:
            who, jobs, opened = "child", [], []
            running, waiting = submit("sorts"), submit("sorts")
            fetching()
            main_ended.append(time.time())
            sys.exit(0)
        _, status = os.waitpid(pid, 0)
        assert status == 0
        assert store.get("org", jobs[0].job_id).state == "running" and runner.inflight_job_ids() == [jobs[0].job_id]
        """)
    for who, count in (("child", 2), ("parent", 1)):
        report = reports[who]
        assert report["handlers_after"] < 1.5 and report["ended_after"] < 4
        assert report["jobs"] == [["failed", SHUTDOWN, 0, 0]] * count
        assert report["opened"] == 1


def test_a_job_that_is_done_just_then_is_done(tmp_path):
    """Its last batch is there, and its last chunk is being written."""
    reports, _log = _run(tmp_path, """
        writing, write = threading.Event(), storage.write_bytes

        def slowly(path, data):
            writing.set()
            time.sleep(1)
            write(path, data)

        storage.write_bytes = slowly
        submit("one")
        assert writing.wait(20)
        """)
    report = reports["parent"]
    assert report["handlers_after"] < 0.9
    assert report["jobs"] == [["done", "", 1, 1]]


def test_a_cancel_that_came_between_two_fetches_is_sent_again(tmp_path):
    """It came while a chunk was being written, and the next batch takes long."""
    reports, log = _run(tmp_path, """
        writing, write = threading.Event(), storage.write_bytes

        def slowly(path, data):
            writing.set()
            time.sleep(1.5)
            write(path, data)

        storage.write_bytes = slowly
        submit("rare")
        assert writing.wait(20)
        """, SUPERTABLE_STREAM_CHUNK_BYTES="1")
    report = reports["parent"]
    assert report["ended_after"] < 4
    assert report["jobs"] == [["failed", SHUTDOWN, 1, 1]]
    assert "abandoned" not in log


def test_a_query_that_cannot_be_stopped_is_waited_for_no_longer_than_the_limit(tmp_path):
    """One that has no batch yet cannot: its record says nothing false."""
    reports, log = _run(tmp_path, """
        runner.shutdown.__defaults__ = (1.0,)
        opening = threading.Event()

        def stream(**_kw):
            opening.set()
            time.sleep(8)

        supertable.data_reader.DataReader = lambda **_kw: SimpleNamespace(stream=stream)
        submit("aggregates"), submit("aggregates")
        assert opening.wait(20)
        """)
    report = reports["parent"]
    assert report["handlers_after"] < 0.9 and report["ended_after"] < 4
    assert report["jobs"] == [["running", "", 0, 0], ["failed", SHUTDOWN, 0, 0]]
    assert "did not stop within 1.0s; it will be abandoned" in log


def test_a_redis_that_does_not_answer_holds_up_no_exit(tmp_path):
    """Every waiting job is marked, and each mark waited for an answer."""
    reports, _log = _run(tmp_path, """
        runner.shutdown.__defaults__ = (1.0,)
        for _ in range(6):
            submit("sorts")
        fetching()
        store.set_state = lambda *_args: time.sleep(1.5)
        """)
    assert reports["parent"]["ended_after"] < 4


def test_without_redis_the_process_ends_all_the_same(tmp_path):
    reports, log = _run(tmp_path, """
        running, waiting = submit("sorts"), submit("sorts")
        fetching()

        def away(*_args, **_kw):
            raise ConnectionError("Redis is away")

        store.set_state = store.is_cancelled = away
        """)
    report = reports["parent"]
    assert report["ended_after"] < 4
    assert [state for state, *_ in report["jobs"]] == ["running", "pending"]
    assert "could not be marked failed: Redis is away" in log or "stopped with: Redis is away" in log

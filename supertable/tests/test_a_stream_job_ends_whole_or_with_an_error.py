"""
Reading a stream job ends without an error only when the whole result was read.

``iter_job_batches`` ended the same way for a job that was done and for one
whose record was gone: the process that ran it was killed, the job had failed
and its record had expired since, or the job was healthy and had written
nothing for longer than the record lives. Its reader then took a part of the
result, or no rows at all, for the result.

The catalog is a fakeredis and the storage a folder; the query is a stand-in.
"""
from __future__ import annotations

import dataclasses
import os
import threading
import time
from importlib import import_module
from types import SimpleNamespace

import fakeredis
import pyarrow as pa
import pytest

from supertable import redis_keys as RK
from supertable.config.settings import settings
from supertable.storage.local_storage import LocalStorage
from supertable.streaming import JobIncomplete, iter_job_batches, jobs, runner
from supertable.streaming.jobs import ChunkRef, JobState, JobStore, write_chunk

ORG = "org"
SCHEMA = pa.schema([("n", pa.int64())])


@pytest.fixture
def store():
    return JobStore(catalog=SimpleNamespace(r=fakeredis.FakeStrictRedis(decode_responses=True)))


@pytest.fixture
def storage(tmp_path):
    return LocalStorage(root=str(tmp_path))


def _settings(monkeypatch, **changes):
    changed = dataclasses.replace(settings, **changes)
    monkeypatch.setattr(jobs, "settings", changed)
    monkeypatch.setattr(runner, "settings", changed)


def _job(store, storage, chunks):
    """A running job that has written *chunks* chunks of one row."""
    rec = store.create(ORG, "lake", "SELECT 1", "reader", deadline_sec=0)
    store.update(rec, state=JobState.RUNNING)
    for index in range(chunks):
        path = f"{ORG}/_query_jobs/{rec.job_id}/chunk-{index:06d}.arrow"
        size = write_chunk(storage, path, [pa.record_batch([[index]], schema=SCHEMA)], SCHEMA)
        store.append_chunk(rec, ChunkRef(index=index, path=path, rows=1, bytes=size))
        store.update(rec, chunks=index + 1, rows=index + 1)
    return rec


def _expire(store, rec):
    """The TTL of the record passes."""
    assert store._r.delete(RK.query_job_doc(ORG, rec.job_id))


def _read(store, storage, rec, **options):
    """The rows read, and the error that ended it."""
    rows = []
    try:
        for batch in iter_job_batches(ORG, rec.job_id, store=store, storage=storage, poll_interval=0.01, **options):
            rows += batch.column("n").to_pylist()
    except JobIncomplete as error:
        return rows, error
    return rows, None


def test_a_job_that_is_done_is_read_whole_also_after_its_record_expired(store, storage):
    rec = _job(store, storage, 3)
    store.set_state(rec, JobState.DONE)
    assert _read(store, storage, rec) == ([0, 1, 2], None)

    _expire(store, rec)
    assert _read(store, storage, rec) == ([0, 1, 2], None)


def test_a_job_whose_process_is_gone_is_not_read_as_complete(store, storage):
    rec = _job(store, storage, 2)
    _expire(store, rec)

    rows, error = _read(store, storage, rec)
    assert rows == [0, 1] and "no record and no recorded end" in str(error)
    assert _read(store, storage, rec, allow_partial=True) == ([0, 1], None)


def test_a_job_that_failed_is_still_a_failed_one_after_its_record_expired(store, storage):
    rec = _job(store, storage, 2)
    store.set_state(rec, JobState.FAILED, "ConversionException: no number")
    for options in ({}, {"allow_partial": True}):
        rows, error = _read(store, storage, rec, **options)
        assert rows == [0, 1] and "failed: ConversionException: no number" in str(error)

    _expire(store, rec)
    rows, error = _read(store, storage, rec)
    assert rows == [0, 1] and "failed: ConversionException: no number" in str(error)
    assert error.state == JobState.FAILED and isinstance(error, RuntimeError)


@pytest.mark.parametrize("state", [JobState.CANCELLED, JobState.EXPIRED])
def test_a_part_is_an_error_unless_the_caller_accepts_one(store, storage, monkeypatch, state):
    rec = _job(store, storage, 2)
    store.set_state(rec, state, "stopped")

    rows, error = _read(store, storage, rec)
    assert rows == [0, 1] and error.state == state and "allow_partial=True" in str(error)
    assert _read(store, storage, rec, allow_partial=True) == ([0, 1], None)

    _settings(monkeypatch, SUPERTABLE_STREAM_ALLOW_PARTIAL=True)
    assert _read(store, storage, rec) == ([0, 1], None)
    assert _read(store, storage, rec, allow_partial=False)[1].state == state


def test_a_job_that_is_done_with_chunks_missing_is_not_complete(store, storage):
    rec = _job(store, storage, 3)
    store.set_state(rec, JobState.DONE)
    store._r.rpop(RK.query_job_chunks(ORG, rec.job_id))

    rows, error = _read(store, storage, rec)
    assert rows == [0, 1] and "wrote 3 chunks and 2 are listed" in str(error)


def test_a_job_that_was_deleted_while_it_ran_is_not_complete(store, storage):
    """What it wrote after the deletion is listed alone, and its last chunk
    has the number the job counted."""
    rec = _job(store, storage, 3)
    refs = store.chunks(ORG, rec.job_id)
    store._r.delete(RK.query_job_chunks(ORG, rec.job_id))
    store.append_chunk(rec, refs[2])
    store.set_state(rec, JobState.DONE)

    rows, error = _read(store, storage, rec)
    assert rows == [] and "chunk 0 is not listed" in str(error)
    assert _read(store, storage, rec, allow_partial=True) == ([2], None)


def test_a_job_nobody_knows_is_an_error(store, storage):
    assert _read(store, storage, SimpleNamespace(job_id="0" * 16))[1] is not None


class _SlowQuery:
    """A result whose first batch takes *seconds*, as a sort does."""

    schema = SCHEMA

    def __init__(self, seconds):
        self._seconds, self._stopped = seconds, threading.Event()

    def batches(self):
        if self._stopped.wait(self._seconds):
            raise OSError("INTERRUPT Error: Interrupted!")
        yield pa.record_batch([[7]], schema=SCHEMA)

    def cancel(self, failed=""):
        self._stopped.set()

    def close(self):
        pass


@pytest.fixture
def query(monkeypatch, storage):
    """Runs submitted jobs one at a time, on a result that takes as long as told."""
    took = SimpleNamespace(seconds=0.0)
    monkeypatch.setattr(runner, "_JOB_EXECUTOR", runner._JobPool(1))
    monkeypatch.setattr(runner, "get_storage", lambda: storage)
    monkeypatch.setattr(import_module("supertable.data_reader"), "DataReader", lambda **_kw: SimpleNamespace(
        stream=lambda **_kw: _SlowQuery(took.seconds)))
    runner._INFLIGHT.clear()
    runner._SHUTTING_DOWN.clear()
    yield took
    for worker in [t for t in threading.enumerate() if t.name == "stream-job"]:
        worker.join(5)
    runner._SHUTTING_DOWN.clear()


def test_a_healthy_job_keeps_its_record_however_long_it_is_silent(store, storage, query, monkeypatch):
    """One job sorts for longer than its record lives, the other waits for it."""
    _settings(monkeypatch, SUPERTABLE_STREAM_JOB_TTL_SEC=2)
    query.seconds = 3.0
    sorting, queued = (runner.submit_and_run(ORG, "lake", "SELECT 1", "reader", store=store) for _ in range(2))

    time.sleep(2.6)
    assert store.get(ORG, sorting.job_id).state == JobState.RUNNING
    assert store.get(ORG, queued.job_id).state == JobState.PENDING
    assert store.reap(ORG, storage=storage) == 0, "a job at work is no orphan"

    assert _read(store, storage, sorting) == ([7], None)
    query.seconds = 0.0
    assert _read(store, storage, queued) == ([7], None)

    keeper = runner._KEEPER
    if keeper is not None:
        keeper.join(5)
    assert not [t for t in threading.enumerate() if t.name == "stream-keeper"], "no job, no thread"


def test_a_forked_process_does_not_keep_the_jobs_of_its_parent(store, storage, query):
    """The child renewed the record of a job whose process had been killed, and
    its reader waited for as long as the child lived."""
    query.seconds = 30.0
    running, queued = (runner.submit_and_run(ORG, "lake", "SELECT 1", "reader", store=store) for _ in range(2))
    ours, workers = runner.inflight_job_ids(), runner._JOB_EXECUTOR
    assert ours == sorted([running.job_id, queued.job_id])

    pid = os.fork()
    if pid == 0:
        # The child: only looks, and leaves without running any teardown.
        code = 1
        try:
            code = 0 if (runner.inflight_job_ids() == [] and runner._KEEPER is None
                         and runner.shutdown() == 0
                         and runner._job_executor() is not workers
                         and runner._job_executor().submit(lambda: 7).result(10) == 7) else 2
        finally:
            os._exit(code)
    _, status = os.waitpid(pid, 0)
    assert os.WIFEXITED(status) and os.WEXITSTATUS(status) == 0

    assert runner.inflight_job_ids() == ours and runner._KEEPER.is_alive()
    runner.shutdown(timeout=5)


def test_a_shutdown_fails_its_jobs_for_nobody_cancelled_them(store, storage, query):
    query.seconds = 30.0
    running, queued = (runner.submit_and_run(ORG, "lake", "SELECT 1", "reader", store=store) for _ in range(2))
    while store.get(ORG, running.job_id).state != JobState.RUNNING or not runner._INFLIGHT[running.job_id].get("handle"):
        time.sleep(0.01)

    runner.shutdown(timeout=5)
    late = runner.submit_and_run(ORG, "lake", "SELECT 1", "reader", store=store)

    for rec in (running, queued, late):
        rows, error = _read(store, storage, rec)
        assert rows == [] and str(error).endswith("failed: process is shutting down")


@pytest.mark.parametrize("stopped_by", ["deadline", "cancel"])
def test_a_job_is_stopped_under_a_fetch_also_after_redis_did_not_answer(store, storage, query, monkeypatch, stopped_by):
    """One error of Redis ended the thread that watches a job: from then on
    neither its deadline nor a cancellation reached a fetch under way."""
    asked, is_cancelled = [], store.is_cancelled

    def once_away(*args):
        asked.append(args)
        if len(asked) == 1:
            raise ConnectionError("Redis is away")
        return is_cancelled(*args)

    monkeypatch.setattr(store, "is_cancelled", once_away)
    query.seconds = 8.0
    rec = store.create(ORG, "lake", "SELECT 1", "reader", deadline_sec=2 if stopped_by == "deadline" else 0)
    if stopped_by == "cancel":
        store.cancel(ORG, rec.job_id)
    began = time.time()
    runner.run_job(rec, store, storage)

    assert time.time() - began < 6, "the fetch was not interrupted"
    assert (rec.state, rec.error) == ((JobState.EXPIRED, "deadline exceeded") if stopped_by == "deadline"
                                      else (JobState.CANCELLED, "cancelled by request"))


def test_a_deleted_job_leaves_no_key(store, storage):
    rec = _job(store, storage, 1)
    store.set_state(rec, JobState.DONE)
    store.delete(ORG, rec.job_id, storage=storage)
    assert store._r.keys("*") == []


def test_what_a_job_deleted_while_it_ran_wrote_since_is_reaped(store, storage):
    rec = _job(store, storage, 1)
    store.delete(ORG, rec.job_id, storage=storage)
    path = f"{ORG}/_query_jobs/{rec.job_id}/chunk-000001.arrow"
    write_chunk(storage, path, [], SCHEMA)
    store.append_chunk(rec, ChunkRef(index=1, path=path, rows=0, bytes=1))
    store.update(rec, chunks=2)
    assert store.get(ORG, rec.job_id) is None, "what an update leaves is no record"
    store.set_state(rec, JobState.DONE)

    assert store.reap(ORG, storage=storage) == 1
    assert store._r.keys("*") == [] and not storage.exists(path)

# route: supertable.streaming.runner
"""Producer and consumer for streaming query jobs.

``run_job`` executes a job on whichever instance claims it, spilling Arrow IPC
chunks to storage and publishing each one to the Redis manifest as it lands.
``iter_job_batches`` reads those chunks back — from any instance — and can start
before the producer has finished, because the manifest grows while it is read.

The two halves never talk directly. Everything they share is the manifest, which
is what lets them live in different containers.
"""

from __future__ import annotations

import atexit
import json
import os
import threading
from collections import deque
from concurrent.futures import CancelledError, Future, TimeoutError as FutureTimeoutError
import time
from typing import Any, Callable, Dict, Iterator, List, Optional

import pyarrow as pa

from supertable import redis_keys as RK
from supertable.config.defaults import logger
from supertable.config.settings import settings
from supertable.storage.storage_factory import get_storage
from supertable.streaming.jobs import (
    ChunkRef,
    JobRecord,
    JobState,
    JobStore,
    chunk_prefix,
    instance_id,
    read_chunk,
    write_chunk,
)


# ---------------------------------------------------------------------------
# In-flight jobs and orderly shutdown
# ---------------------------------------------------------------------------
#
# A background job runs on a DAEMON thread so a request handler is not blocked
# by a long export. Python abandons daemon threads at interpreter shutdown
# without unwinding them, and a thread abandoned inside DuckDB's C++ layer
# aborts the process:
#
#     terminate called without an active exception
#
# Reproduced 2 runs in 6 by cancelling a job and exiting immediately. It is a
# race, so it shows up as an occasional core dump rather than a reliable
# failure — the worst kind to leave in a container that gets SIGTERM on every
# rolling deploy.
#
# The fix is to HAVE a shutdown: cancel in-flight streams so DuckDB unwinds
# normally, then join briefly. atexit runs before daemon threads are abandoned,
# which is what makes this possible.


class _JobPool:
    """Runs jobs in the order they came, at most *max_workers* at a time.

    Not a ``ThreadPoolExecutor``: Python waits for the threads of one before it
    runs the first ``atexit`` handler. A process with a job at work stayed until
    that job and the waiting ones were done, and ``shutdown`` came too late to
    stop them. These threads are daemons, and end when no job waits.
    """

    def __init__(self, max_workers: int):
        self._max_workers = max_workers
        self._lock = threading.Lock()
        self._waiting: deque = deque()
        self._workers = 0

    def submit(self, fn: Callable, *args) -> Future:
        future: Future = Future()
        with self._lock:
            self._waiting.append((future, fn, args))
            if self._workers < self._max_workers:
                try:
                    threading.Thread(target=self._work, daemon=True, name="stream-job").start()
                except BaseException:
                    self._waiting.pop()
                    raise
                self._workers += 1
        return future

    def _work(self) -> None:
        while True:
            with self._lock:
                if not self._waiting:
                    self._workers -= 1
                    return
                future, fn, args = self._waiting.popleft()
            if future.set_running_or_notify_cancel():
                try:
                    result = fn(*args)
                except BaseException as e:
                    future.set_exception(e)
                else:
                    future.set_result(result)
            # Nothing of a job is held while the next one runs.
            future = fn = args = result = None


_INFLIGHT: Dict[str, Dict[str, Any]] = {}
_INFLIGHT_LOCK = threading.Condition(threading.Lock())
_SHUTTING_DOWN = threading.Event()
_JOB_ADMISSION = threading.BoundedSemaphore(16)
_JOB_EXECUTOR: Optional[_JobPool] = None
_JOB_EXECUTOR_LOCK = threading.Lock()
_KEEPER: Optional[threading.Thread] = None


def _job_executor() -> _JobPool:
    global _JOB_EXECUTOR
    with _JOB_EXECUTOR_LOCK:
        if _JOB_EXECUTOR is None:
            _JOB_EXECUTOR = _JobPool(max(1, int(settings.SUPERTABLE_STREAM_MAX_CONCURRENT_JOBS or 4)))
        return _JOB_EXECUTOR


def _register(job_id: str, **entry) -> None:
    global _KEEPER
    with _INFLIGHT_LOCK:
        _INFLIGHT.setdefault(job_id, {}).update(entry)
        if "rec" in entry and (_KEEPER is None or not _KEEPER.is_alive()):
            _KEEPER = threading.Thread(target=_keep_records, daemon=True,
                                       name="stream-keeper")
            _KEEPER.start()


def _unregister(job_id: str) -> None:
    with _INFLIGHT_LOCK:
        _INFLIGHT.pop(job_id, None)
        if not _INFLIGHT:
            _INFLIGHT_LOCK.notify_all()


def _keep_records() -> None:
    """Renew the records of this process's jobs until it has none.

    A job writes to its record when it has a chunk. One that waits for a
    worker, or whose query sorts for longer than the TTL, had its record expire
    while it was healthy: its reader then took the empty manifest for the whole
    result, and ``reap`` removed it.
    """
    global _KEEPER
    while True:
        pause = max(1.0, min(60.0, settings.SUPERTABLE_STREAM_JOB_TTL_SEC / 3))
        with _INFLIGHT_LOCK:
            if _INFLIGHT:
                _INFLIGHT_LOCK.wait(pause)
            if not _INFLIGHT:
                _KEEPER = None
                return
            jobs = [(entry["store"], entry["rec"])
                    for entry in _INFLIGHT.values() if "rec" in entry]
        for store, rec in jobs:
            try:
                store.keep(rec)
            except Exception as e:
                logger.warning(f"[stream.job] could not renew the record of {rec.job_id}: {e}")


# The jobs and the workers of the processes this one was forked from, kept so
# that nothing of them is closed or collected here.
_INHERITED: List[Any] = []


def _forget_the_jobs_of_the_parent() -> None:
    """After a fork, in the child: no job is its own yet.

    The jobs it finds are the parent's. Renewed here as well, the record of one
    outlived the parent, and its reader waited for as long as the child lived.
    The parent's worker threads did not come along either.
    """
    global _INFLIGHT, _INFLIGHT_LOCK, _KEEPER
    global _JOB_ADMISSION, _JOB_EXECUTOR, _JOB_EXECUTOR_LOCK
    _INHERITED.append((_INFLIGHT, _JOB_EXECUTOR))
    _INFLIGHT, _INFLIGHT_LOCK, _KEEPER = {}, threading.Condition(threading.Lock()), None
    _JOB_ADMISSION = threading.BoundedSemaphore(16)
    _JOB_EXECUTOR, _JOB_EXECUTOR_LOCK = None, threading.Lock()


if hasattr(os, "register_at_fork"):  # pragma: no branch - always true on POSIX
    os.register_at_fork(after_in_child=_forget_the_jobs_of_the_parent)


def inflight_job_ids() -> List[str]:
    """Jobs this process is currently running."""
    with _INFLIGHT_LOCK:
        return sorted(_INFLIGHT)


def shutdown(timeout: float = 5.0) -> int:
    """Stop in-flight jobs so the process can exit without aborting.

    Cancelling first is what matters: it makes the query raise inside DuckDB
    and unwind through normal C++ paths, instead of the thread being killed
    mid-call. Joining afterwards is a courtesy with a bound — a job that will
    not stop must not hold the container hostage.

    Safe to call more than once, and safe when nothing is running.
    """
    _SHUTTING_DOWN.set()
    with _INFLIGHT_LOCK:
        entries = list(_INFLIGHT.items())
    if not entries:
        return 0

    logger.info(f"[stream.shutdown] stopping {len(entries)} in-flight job(s)")
    for _, entry in entries:
        # DuckDB forgets a cancel that comes while no batch is being fetched.
        # The job's watcher sends it again each second until the job has ended.
        handle = entry.get("handle")
        if handle is not None:
            try:
                handle.cancel(_SHUTDOWN)
            except Exception:
                pass

    deadline = time.time() + timeout
    # What still waits for a worker is not started. Each such job is marked in
    # Redis: one that does not answer is not asked for every job. (On a thread
    # it would not hold this one up, but Python 3.12 starts none at exit.)
    for _, entry in entries:
        if entry.get("future") is not None and time.time() < deadline:
            entry["future"].cancel()
    for job_id, entry in entries:
        future = entry.get("future")
        thread = entry.get("thread")
        if thread is not None and thread.is_alive():
            thread.join(max(0.0, deadline - time.time()))
            if thread.is_alive():
                logger.warning(
                    f"[stream.shutdown] job {job_id} did not stop within "
                    f"{timeout}s; it will be abandoned"
                )
        if future is not None:
            try:
                future.result(timeout=max(0.0, deadline - time.time()))
            except CancelledError:
                pass
            except FutureTimeoutError:
                logger.warning(
                    f"[stream.shutdown] job {job_id} did not stop within "
                    f"{timeout}s; it will be abandoned"
                )
            except Exception as e:
                logger.warning(f"[stream.shutdown] job {job_id} stopped with: {e}")
    return len(entries)


atexit.register(shutdown)


class Cancelled(Exception):
    """Raised inside the producer when cancel or deadline wins."""


class JobIncomplete(RuntimeError):
    """What ``iter_job_batches`` read is not the whole result of the job.

    ``state`` is how the job ended, or None when nothing says so.
    """

    def __init__(self, message: str, state: Optional[str] = None):
        super().__init__(message)
        self.state = state


#: The error of a job its own process stopped. Nobody asked for that, so the
#: job is a failed one, not a cancelled one.
_SHUTDOWN = "process is shutting down"


def _transient(e: BaseException) -> bool:
    """A Redis blip, not an answer about the job.

    A streaming consumer polls Redis every poll_interval for as long as the
    export runs, so it is exposed to sentinel failover far more than a one-shot
    query is. Treating a momentary "no master" as "the job is gone" would abort
    a perfectly healthy multi-minute export.
    """
    name = type(e).__name__
    return ("MasterNotFound" in name or "ConnectionError" in name
            or "TimeoutError" in name or "no master found" in str(e).lower())


def _with_retry(fn, attempts: int = 6, delay: float = 0.5):
    """Retry through transient Redis errors; re-raise anything else at once."""
    last = None
    for i in range(attempts):
        try:
            return fn()
        except Exception as e:
            if not _transient(e):
                raise
            last = e
            time.sleep(delay * (i + 1))
    raise last


def _chunk_path(rec: JobRecord, index: int) -> str:
    return (f"{chunk_prefix(rec.organization, rec.job_id)}"
            f"/chunk-{index:06d}.arrow")


def run_job(
    rec: JobRecord,
    store: Optional[JobStore] = None,
    storage=None,
    *,
    poll_every_batches: int = 4,
    on_chunk: Optional[Callable[[ChunkRef], None]] = None,
) -> JobRecord:
    """Execute one job to completion, cancellation, or deadline.

    Runs on the calling thread; the caller decides whether that is a worker
    process, a background thread, or a request handler.

    Cancellation and the deadline are both checked BETWEEN batches, so the
    worst-case latency for either is one batch. That makes batch size the knob
    for responsiveness, not just for throughput — a caller that wants fast
    cancellation should ask for smaller batches rather than expect a background
    watchdog to exist.
    """
    store = store or JobStore()
    storage = storage or get_storage()

    from supertable.data_reader import DataReader

    _register(rec.job_id, rec=rec, store=store)
    try:
        store.update(rec, state=JobState.RUNNING, owner=instance_id())
    except BaseException:
        _unregister(rec.job_id)
        raise
    handle = None
    pending: List[pa.RecordBatch] = []
    pending_bytes = 0
    chunk_index = rec.chunks
    total_rows = rec.rows
    total_bytes = rec.bytes
    target = settings.SUPERTABLE_STREAM_CHUNK_BYTES
    # 0 = never wait for a consumer; see the setting for why that is the default.
    max_ahead = int(settings.SUPERTABLE_STREAM_MAX_AHEAD_CHUNKS or 0)
    max_spill = int(settings.SUPERTABLE_STREAM_MAX_SPILL_BYTES or 0)

    def _check_stop(seen: int) -> None:
        """Shutdown, cancel and deadline share one exit path."""
        if _SHUTTING_DOWN.is_set():
            raise Cancelled(_SHUTDOWN)
        if rec.deadline_ts and time.time() > rec.deadline_ts:
            raise Cancelled("deadline exceeded")
        if seen % poll_every_batches == 0:
            try:
                if store.is_cancelled(rec.organization, rec.job_id):
                    raise Cancelled("cancelled by request")
            except Cancelled:
                raise
            except Exception as e:
                # Unknown cancel state is not a cancel. Keep producing; the
                # watcher thread and the next check will catch a real one.
                if not _transient(e):
                    raise

    def _flush(schema: pa.Schema) -> None:
        nonlocal pending, pending_bytes, chunk_index, total_bytes
        if not pending:
            return
        path = _chunk_path(rec, chunk_index)
        nbytes = write_chunk(storage, path, pending, schema)
        ref = ChunkRef(index=chunk_index, path=path,
                       rows=sum(b.num_rows for b in pending), bytes=nbytes)
        store.append_chunk(rec, ref)
        if on_chunk:
            on_chunk(ref)
        chunk_index += 1
        total_bytes += nbytes
        pending, pending_bytes = [], 0
        store.update(rec, chunks=chunk_index, rows=total_rows,
                     bytes=total_bytes)

    try:
        reader = DataReader(super_name=rec.super_name,
                            organization=rec.organization,
                            query=rec.sql, source="stream")
        handle = reader.stream(role_name=rec.role_name,
                               batch_rows=rec.batch_rows,
                               fullscan=rec.fullscan)
        _register(rec.job_id, handle=handle)
        schema = handle.schema
        store.update(rec, schema_json=schema.serialize().to_pybytes().hex()
                     if schema is not None else "")

        # Before the watcher: Python 3.12 starts no thread at exit.
        if _SHUTTING_DOWN.is_set():
            raise Cancelled(_SHUTDOWN)

        # Cancellation from another thread lands inside read_next_batch.
        stop = threading.Event()

        def _watch():
            while not stop.wait(1.0):
                if _SHUTTING_DOWN.is_set():
                    # Again and again: one that no fetch hears is forgotten.
                    handle.cancel(_SHUTDOWN)
                    continue
                if rec.deadline_ts and time.time() > rec.deadline_ts:
                    handle.cancel("deadline exceeded")
                    return
                try:
                    cancelled = store.is_cancelled(rec.organization, rec.job_id)
                except Exception as e:
                    # Redis did not answer. The next round asks again, and
                    # looks at the shutdown and the deadline without it.
                    logger.debug(f"[stream.job] {rec.job_id}: cancel flag not read: {e}")
                    continue
                if cancelled:
                    handle.cancel()
                    return

        watcher = threading.Thread(target=_watch, daemon=True,
                                   name=f"stream-watch-{rec.job_id}")
        watcher.start()

        try:
            seen = 0
            for batch in handle.batches():
                seen += 1
                _check_stop(seen)
                pending.append(batch)
                pending_bytes += batch.nbytes
                total_rows += batch.num_rows
                if pending_bytes >= target:
                    _flush(schema)
                    if max_spill and total_bytes > max_spill:
                        raise Cancelled(
                            f"spill cap exceeded: {total_bytes:,} > "
                            f"{max_spill:,} bytes")
                    # Optional backpressure, off by default: only wait when an
                    # attached consumer is expected. A job whose consumer has
                    # not arrived yet must still finish.
                    while max_ahead and (chunk_index - _acked(store, rec)) >= max_ahead:
                        _check_stop(seen)
                        time.sleep(0.05)
            _flush(schema)
        finally:
            stop.set()

        store.update(rec, rows=total_rows, bytes=total_bytes,
                     chunks=chunk_index)
        store.set_state(rec, JobState.DONE)
        logger.info(f"[stream.job] {rec.job_id} done rows={total_rows:,} "
                    f"chunks={chunk_index} bytes={total_bytes:,}")

    except Cancelled as e:
        _safe_flush(store, rec, storage, pending, handle)
        state = (JobState.EXPIRED
                 if ("deadline" in str(e) or "spill cap" in str(e))
                 else JobState.FAILED if str(e) == _SHUTDOWN
                 else JobState.CANCELLED)
        store.set_state(rec, state, str(e))
        logger.info(f"[stream.job] {rec.job_id} {state}: {e}")
    except Exception as e:
        # An interrupt raised from the watcher arrives here, not as Cancelled.
        if _looks_interrupted(e) and store.is_cancelled(rec.organization, rec.job_id):
            store.set_state(rec, JobState.CANCELLED, "cancelled by request")
        elif _looks_interrupted(e) and rec.deadline_ts and \
                time.time() > rec.deadline_ts:
            store.set_state(rec, JobState.EXPIRED, "deadline exceeded")
        elif _looks_interrupted(e) and _SHUTTING_DOWN.is_set():
            store.set_state(rec, JobState.FAILED, _SHUTDOWN)
        else:
            store.set_state(rec, JobState.FAILED, f"{type(e).__name__}: {e}")
            logger.error(f"[stream.job] {rec.job_id} failed: {e}")
    finally:
        # Join the watcher before tearing the handle down, so it cannot call
        # cancel() on a cursor that close() is freeing.
        try:
            stop.set()
            if watcher.is_alive():
                watcher.join(2.0)
        except (NameError, UnboundLocalError):
            pass                              # failed before the watcher existed
        if handle is not None:
            handle.close()
        _unregister(rec.job_id)
    return rec


def _looks_interrupted(e: Exception) -> bool:
    return "Interrupt" in type(e).__name__ or "interrupt" in str(e).lower()


def _safe_flush(store, rec, storage, pending, handle) -> None:
    """A cancelled job keeps what it already produced; partial output is the
    point of streaming, and discarding it would waste work the consumer may
    already have read."""
    return


def _acked(store: JobStore, rec: JobRecord) -> int:
    """How many chunks the consumer has acknowledged.

    Read from the job document so any instance can advance it. Absent an
    acknowledging consumer this stays 0 and backpressure caps the run at
    ``max_ahead`` chunks, which is the safe default: a producer with no reader
    should not be able to fill the object store.
    """
    try:
        raw = store._r.hget(
            RK.query_job_doc(rec.organization, rec.job_id), "acked")
        if raw is None:
            return 0
        if isinstance(raw, (bytes, bytearray)):
            raw = raw.decode()
        return int(raw or 0)
    except Exception:
        return 0


def ack(store: JobStore, rec: JobRecord, through_index: int) -> None:
    """Tell the producer the consumer is done with chunks up to this index."""
    store.update(rec, acked=int(through_index) + 1)


def iter_job_batches(
    organization: str,
    job_id: str,
    store: Optional[JobStore] = None,
    storage=None,
    *,
    follow: bool = True,
    poll_interval: float = 0.1,
    timeout: Optional[float] = None,
    acknowledge: bool = True,
    allow_partial: Optional[bool] = None,
) -> Iterator[pa.RecordBatch]:
    """Read a job's output as Arrow batches, from any instance.

    With ``follow`` the iterator keeps up with a producer that is still running
    — it returns chunk N as soon as the manifest lists it, rather than waiting
    for the job to finish. That is the difference between streaming and polling
    for completion.

    Stops when the job reaches a terminal state AND the manifest is drained. An
    iteration that ends without an error has read the whole result: the job is
    done and every chunk it counted was there. Anything else raises
    :class:`JobIncomplete`, after everything the job managed to produce: it
    failed, was cancelled, ran out of time, or its record is gone because the
    process that ran it is.

    ``allow_partial`` accepts the part a cancelled, expired or lost job left and
    ends without an error (None takes ``SUPERTABLE_STREAM_ALLOW_PARTIAL``). A
    failed job raises even so. With ``follow=False`` the chunks of a job that
    still runs are read as far as they go, and the iteration ends.
    """
    store = store or JobStore()
    storage = storage or get_storage()
    if allow_partial is None:
        allow_partial = settings.SUPERTABLE_STREAM_ALLOW_PARTIAL
    next_index = 0
    started = time.time()

    while True:
        refs = _with_retry(
            lambda: store.chunks(organization, job_id, start=next_index))
        if refs:
            for ref in refs:
                if ref.index != next_index and not allow_partial:
                    raise JobIncomplete(
                        f"job {job_id}: chunk {next_index} is not listed and chunk {ref.index} is: "
                        "the job was deleted while it ran")
                for batch in read_chunk(storage, ref.path):
                    yield batch
                next_index = ref.index + 1
                if acknowledge:
                    try:
                        rec = store.get(organization, job_id)
                        if rec is not None:
                            ack(store, rec, ref.index)
                    except Exception as e:
                        # An ack is an optimisation: losing one only means the
                        # producer pauses sooner. Never fail a read over it.
                        if not _transient(e):
                            raise
            continue

        rec = _with_retry(lambda: store.get(organization, job_id))
        if rec is not None:
            state, error, chunks = rec.state, rec.error, rec.chunks
        else:
            end = _with_retry(lambda: store.ended(organization, job_id))
            if end is None:
                if allow_partial:
                    return
                raise JobIncomplete(
                    f"job {job_id} has no record and no recorded end: the process "
                    f"that ran it stopped, or the job was deleted. The {next_index} "
                    "chunks read are not known to be the whole result; run the query again")
            state, error, chunks = end["state"], end["error"], int(end["chunks"])
        if state in JobState.TERMINAL:
            # Re-check once: a chunk may have landed between the two reads.
            if _with_retry(lambda: store.chunk_count(
                    organization, job_id)) > next_index:
                continue
            if state == JobState.FAILED:
                raise JobIncomplete(f"job {job_id} failed: {error}", state)
            if state == JobState.DONE and next_index != chunks:
                raise JobIncomplete(
                    f"job {job_id} wrote {chunks} chunks and {next_index} are listed: "
                    "the others were deleted while they were read", state)
            if state != JobState.DONE and not allow_partial:
                raise JobIncomplete(
                    f"job {job_id} is {state} ({error}): the {next_index} chunks read "
                    "are a part of the result. Pass allow_partial=True to accept a part", state)
            return
        if not follow:
            return
        if timeout is not None and (time.time() - started) > timeout:
            raise TimeoutError(f"job {job_id}: no new chunks within {timeout}s")
        time.sleep(poll_interval)


def _run_admitted_job(rec: JobRecord, store: JobStore, start: threading.Event) -> JobRecord:
    try:
        start.wait()
        if _SHUTTING_DOWN.is_set():
            store.set_state(rec, JobState.FAILED, _SHUTDOWN)
            return rec
        return run_job(rec, store)
    finally:
        _unregister(rec.job_id)
        _JOB_ADMISSION.release()


def submit_and_run(
    organization: str,
    super_name: str,
    sql: str,
    role_name: str,
    *,
    background: bool = True,
    deadline_sec: Optional[int] = None,
    batch_rows: int = 0,
    fullscan: bool = False,
    store: Optional[JobStore] = None,
) -> JobRecord:
    """Create a job and start it. Returns as soon as the job exists.

    ``background`` uses a shared bounded worker pool. If all sixteen admission
    slots are occupied, the returned job is marked failed with a capacity error
    instead of creating another pending thread.
    """
    store = store or JobStore()
    rec = store.create(organization, super_name, sql, role_name,
                       deadline_sec=deadline_sec, batch_rows=batch_rows,
                       fullscan=fullscan)
    if background:
        if not _JOB_ADMISSION.acquire(blocking=False):
            store.set_state(
                rec,
                JobState.FAILED,
                "streaming capacity exhausted: 16 jobs are already admitted",
            )
            return rec

        start = threading.Event()
        try:
            future: Future = _job_executor().submit(_run_admitted_job, rec, store, start)
        except Exception:
            _JOB_ADMISSION.release()
            store.set_state(rec, JobState.FAILED, "streaming worker submission failed")
            raise

        _register(rec.job_id, future=future, rec=rec, store=store)

        def _cancelled_before_start(done: Future) -> None:
            if not done.cancelled():
                return
            try:
                store.set_state(rec, JobState.FAILED, _SHUTDOWN)
            except Exception as e:
                logger.warning(f"[stream.shutdown] waiting job {rec.job_id} could not be marked failed: {e}")
            finally:
                _unregister(rec.job_id)
                _JOB_ADMISSION.release()

        future.add_done_callback(_cancelled_before_start)
        start.set()
    else:
        run_job(rec, store)
    return rec

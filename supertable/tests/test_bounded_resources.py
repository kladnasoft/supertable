from __future__ import annotations

import importlib
import queue
import threading
import time
import uuid
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

audit_logger_module = importlib.import_module("supertable.audit.logger")
from supertable.audit.logger import AuditConfig, AuditLogger
from supertable.streaming.jobs import JobRecord, JobState


def _wait_until(predicate, timeout=3.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return bool(predicate())


def test_metadata_cache_is_a_bounded_lru(monkeypatch):
    import supertable.meta_reader as module

    monkeypatch.setattr(module, "_SUPER_META_CACHE_MAX", 256)
    monkeypatch.setattr(module, "settings", SimpleNamespace(
        SUPERTABLE_SUPER_META_CACHE_TTL_S=60.0,
        SUPERTABLE_DEBUG_TIMINGS=False,
    ))
    monkeypatch.setattr(module, "check_meta_access", lambda **kwargs: {})
    module._SUPER_META_CACHE.clear()
    try:
        reader = module.MetaReader.__new__(module.MetaReader)
        reader.super_table = SimpleNamespace(super_name="lake", organization="org")
        reader.catalog = MagicMock()
        reader.catalog.get_root.return_value = {"version": 1}
        reader._get_all_tables = lambda: []

        for index in range(256):
            reader.get_super_meta(f"role-{index}")
        assert len(module._SUPER_META_CACHE) == 256

        reader.get_super_meta("role-0")
        reader.get_super_meta("role-256")

        assert len(module._SUPER_META_CACHE) == 256
        assert any(key.endswith(":role-0") for key in module._SUPER_META_CACHE)
        assert not any(key.endswith(":role-1") for key in module._SUPER_META_CACHE)
        assert any(key.endswith(":role-256") for key in module._SUPER_META_CACHE)
    finally:
        module._SUPER_META_CACHE.clear()


def test_audit_config_cache_is_bounded_and_touches_hits(monkeypatch):
    module = audit_logger_module
    monkeypatch.setattr(module, "_ORG_CFG_CACHE_MAX", 256)
    monkeypatch.setattr(module.time, "time", lambda: 1_000.0)
    monkeypatch.setattr(
        module.AuditConfig,
        "from_settings",
        classmethod(lambda cls: cls(enabled=False)),
    )
    import supertable.audit.admin as admin
    monkeypatch.setattr(admin, "get_audit_config", lambda organization: {})
    module._ORG_CFG_CACHE.clear()
    try:
        for index in range(256):
            module._resolve_config_for(f"org-{index}")
        module._resolve_config_for("org-0")
        module._resolve_config_for("org-256")

        assert len(module._ORG_CFG_CACHE) == 256
        assert "org-0" in module._ORG_CFG_CACHE
        assert "org-1" not in module._ORG_CFG_CACHE
        assert "org-256" in module._ORG_CFG_CACHE
    finally:
        module._ORG_CFG_CACHE.clear()


def test_logger_lru_eviction_stops_the_displaced_worker(monkeypatch):
    module = audit_logger_module
    stopped = []

    class FakeLogger:
        def __init__(self, organization, config):
            self.organization = organization

        def stop(self):
            stopped.append(self.organization)

    monkeypatch.setattr(module, "AuditLogger", FakeLogger)
    monkeypatch.setattr(module, "_LOGGER_CACHE_MAX", 2)
    monkeypatch.setattr(module, "_resolve_config_for", lambda organization: AuditConfig(enabled=True))
    module._LOGGERS.clear()
    try:
        first = module.get_audit_logger("org-0")
        second = module.get_audit_logger("org-1")
        assert module.get_audit_logger("org-0") is first
        third = module.get_audit_logger("org-2")

        assert stopped == ["org-1"]
        assert module.get_audit_logger("org-0") is first
        assert module.get_audit_logger("org-2") is third
        assert second.organization == "org-1"
        assert len(module._LOGGERS) == 2
    finally:
        module._LOGGERS.clear()


def test_webhooks_use_bounded_shared_admission(monkeypatch):
    module = audit_logger_module

    class HoldingExecutor:
        def __init__(self):
            self.calls = []

        def submit(self, function):
            self.calls.append(function)
            return MagicMock()

    executor = HoldingExecutor()
    monkeypatch.setattr(module, "_WEBHOOK_EXECUTOR", executor)
    monkeypatch.setattr(module, "_WEBHOOK_SLOTS", threading.BoundedSemaphore(1))
    writer = AuditLogger.__new__(AuditLogger)
    writer._org = "org"
    writer._config = AuditConfig(alert_webhook="https://example.invalid/audit")
    event = MagicMock(event_id="event-1")

    writer._fire_webhook(event)
    writer._fire_webhook(event)

    assert len(executor.calls) == 1
    executor.calls.pop()()


def test_audit_stop_never_blocks_on_a_full_queue(monkeypatch):
    writer = AuditLogger.__new__(AuditLogger)
    writer._stop_event = threading.Event()
    writer._completion = threading.Condition()
    writer._queue = queue.Queue(maxsize=1)
    writer._queue.put(MagicMock())
    writer._thread = None
    writer.flush = lambda timeout_s=2.0: None

    started = time.monotonic()
    writer.stop()

    assert time.monotonic() - started < 0.5
    assert writer._stop_event.is_set()


class _Store:
    def __init__(self):
        self.records = []

    def create(self, organization, super_name, sql, role_name, **kwargs):
        rec = JobRecord(
            job_id=uuid.uuid4().hex[:16],
            organization=organization,
            super_name=super_name,
            sql=sql,
            role_name=role_name,
        )
        self.records.append(rec)
        return rec

    def set_state(self, rec, state, error=""):
        rec.state = state
        rec.error = error


def _install_job_pool(monkeypatch, workers, admissions):
    import supertable.streaming.runner as runner

    monkeypatch.setattr(runner, "_JOB_EXECUTOR", runner._JobPool(workers))
    monkeypatch.setattr(runner, "_JOB_ADMISSION", threading.BoundedSemaphore(admissions))
    runner._INFLIGHT.clear()
    runner._SHUTTING_DOWN.clear()
    return runner


def _no_worker_is_left():
    return _wait_until(lambda: not [t for t in threading.enumerate() if t.name == "stream-job"])


def test_streaming_saturation_is_an_explicit_failed_job(monkeypatch):
    runner = _install_job_pool(monkeypatch, workers=1, admissions=1)
    started = threading.Event()
    release = threading.Event()

    def run(rec, store):
        started.set()
        release.wait(3.0)
        rec.state = JobState.DONE
        return rec

    monkeypatch.setattr(runner, "run_job", run)
    store = _Store()
    try:
        first = runner.submit_and_run("org", "lake", "select 1", "role", store=store)
        assert started.wait(1.0)
        second = runner.submit_and_run("org", "lake", "select 2", "role", store=store)

        assert second.state == JobState.FAILED
        assert "capacity exhausted" in second.error
        assert len(runner.inflight_job_ids()) == 1

        release.set()
        assert _wait_until(lambda: not runner.inflight_job_ids())
        third = runner.submit_and_run("org", "lake", "select 3", "role", store=store)
        assert _wait_until(lambda: third.state == JobState.DONE)
        assert first.state == JobState.DONE
    finally:
        release.set()
        runner.shutdown(timeout=2.0)
        runner._SHUTTING_DOWN.clear()
        assert _no_worker_is_left()


def test_shutdown_cancels_a_queued_future_and_releases_its_slot(monkeypatch):
    runner = _install_job_pool(monkeypatch, workers=1, admissions=2)
    started = threading.Event()
    release = threading.Event()

    def run(rec, store):
        started.set()
        release.wait(3.0)
        rec.state = JobState.DONE
        return rec

    monkeypatch.setattr(runner, "run_job", run)
    store = _Store()
    try:
        first = runner.submit_and_run("org", "lake", "select 1", "role", store=store)
        second = runner.submit_and_run("org", "lake", "select 2", "role", store=store)
        assert started.wait(1.0)

        assert runner.shutdown(timeout=0.02) == 2
        assert _wait_until(lambda: second.job_id not in runner.inflight_job_ids())
        # Failed, not cancelled: nobody asked for it, and a reader of a job
        # that was cancelled may take what there is.
        assert (second.state, second.error) == (JobState.FAILED, "process is shutting down")

        release.set()
        assert _wait_until(lambda: not runner.inflight_job_ids())
        assert first.state == JobState.DONE
    finally:
        release.set()
        runner._SHUTTING_DOWN.clear()
        assert _no_worker_is_left()


def test_stream_worker_count_comes_from_settings(monkeypatch):
    import supertable.streaming.runner as runner

    monkeypatch.setattr(runner, "settings", SimpleNamespace(SUPERTABLE_STREAM_MAX_CONCURRENT_JOBS=2))
    monkeypatch.setattr(runner, "_JOB_EXECUTOR", None)
    pool = runner._job_executor()
    assert pool is runner._job_executor()

    lock, started, at_once, most = threading.Lock(), [], 0, 0

    def run(number):
        nonlocal at_once, most
        with lock:
            started.append(number)
            at_once += 1
            most = max(most, at_once)
        time.sleep(0.05)
        with lock:
            at_once -= 1
        if number == 3:
            raise ValueError("this one alone")
        return number

    jobs = [pool.submit(run, number) for number in range(6)]
    assert [job.result(5) for job in jobs if job is not jobs[3]] == [0, 1, 2, 4, 5]
    assert isinstance(jobs[3].exception(5), ValueError)
    assert most == 2 and sorted(started) == list(range(6))

    # No job, no thread; and the next job is run all the same.
    assert _no_worker_is_left()
    assert pool.submit(run, 7).result(5) == 7
    assert _no_worker_is_left()


def test_waiting_jobs_run_in_the_order_they_came():
    from supertable.streaming import runner

    pool, order = runner._JobPool(1), []
    jobs = [pool.submit(order.append, number) for number in range(50)]
    jobs[-1].result(5)
    assert order == list(range(50)) and _no_worker_is_left()


def test_a_thread_that_cannot_be_started_leaves_no_job_behind(monkeypatch):
    from supertable.streaming import runner

    ran = []
    pool = runner._JobPool(1)
    with monkeypatch.context() as patched:
        patched.setattr(threading.Thread, "start", MagicMock(side_effect=RuntimeError("can't start new thread")))
        with pytest.raises(RuntimeError, match="can't start new thread"):
            pool.submit(ran.append, "refused")
    pool.submit(ran.append, "taken").result(5)
    assert ran == ["taken"] and _no_worker_is_left()


def test_duckdb_pool_default_cap_limits_concurrent_reader_growth():
    from supertable.engine.duckdb import _DatabasePool

    with patch("supertable.engine.duckdb.settings", SimpleNamespace(SUPERTABLE_DUCKDB_POOL_MAX=4)):
        pool = _DatabasePool(ident_fn=lambda: object())
        leases = [pool.checkout() for _ in range(64)]

        assert len(pool.snapshot()) == 4
        assert sum(entry["reads"] for entry in pool.snapshot()) == 64

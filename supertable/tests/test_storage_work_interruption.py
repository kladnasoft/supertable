"""An interrupted public deletion must not leak its storage claim guard."""

import signal
import threading

from supertable.storage.storage_interface import before_change


def test_storage_work_restores_the_guard_when_interrupted_at_exit(monkeypatch):
    """Exercise the public drop at the pending-SIGINT boundary, not a private
    context manager without the outer restoration its real callers own."""
    assert threading.current_thread() is threading.main_thread()
    from tests.characterization.harness import install_fake_redis, reset_engine_singletons
    from tests.characterization.test_a_table_lock_is_released_though_its_release_is_interrupted_end_to_end import (
        Lake, _drop, _once, _outcome,
    )

    fake = install_fake_redis()
    previous = signal.signal(signal.SIGINT, signal.default_int_handler)
    try:
        lake = Lake()
        operation, _lock_lake, _lock_name = _drop(lake, monkeypatch, _once())
        seen = _outcome(operation)
        assert seen and isinstance(seen[-1], KeyboardInterrupt), seen
        assert before_change.get() is None
    finally:
        signal.signal(signal.SIGINT, previous)
        before_change.set(None)
        fake.flushall()
        reset_engine_singletons()

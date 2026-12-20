"""A pending interruption must not leak a storage claim into later work."""

import _thread
import functools
import signal
import threading

import pytest

from supertable.redis_catalog import RedisCatalog
from supertable.storage.storage_interface import before_change


def _pending_interrupt():
    # Two C calls make the signal pending without a Python checkpoint between
    # them; it is delivered as the with-block leaves its context manager.
    list(map(functools.partial.__call__, [
        functools.partial(_thread.interrupt_main), functools.partial(len, 1),
    ]))


def test_storage_work_restores_the_guard_when_interrupted_at_exit():
    assert threading.current_thread() is threading.main_thread()
    previous = signal.signal(signal.SIGINT, signal.default_int_handler)
    catalog = RedisCatalog.__new__(RedisCatalog)
    try:
        with pytest.raises(KeyboardInterrupt):
            with catalog._storage_work(("org", "lake", "table", "token"), lambda: RuntimeError("lost")):
                _pending_interrupt()
        assert before_change.get() is None
    finally:
        signal.signal(signal.SIGINT, previous)
        before_change.set(None)

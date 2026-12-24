"""Refuse the write, before a lock is taken, or the read that Polars could never finish.

Polars runs on a pool of threads that it starts at its first real use, once
per process.  A child made by ``fork`` gets the pool without its threads: only
the thread that forked lives on.  Whatever Polars then hands to the pool waits
for ever, and Polars has no way to start it anew.  A write that waits like
that under its table's lock keeps the lock, for the heartbeat goes on renewing
it, and with it every other writer of the table out.

A child of a process that has only imported Polars is not affected: it starts
a pool of its own.  The two cannot be told apart by asking, so the first write
of a forked process has Polars do a piece of work on the pool and looks whether
it comes back.

A process that no fork made is not tried.  Its pool has its threads, or is not
started yet, and the trial would start it: a write that is then turned down for
its input, say, would leave behind a parent whose children cannot write.
"""

from __future__ import annotations

import os
import re
import threading
from typing import Optional, Tuple

import polars


def _runs_on_after_a_fork() -> bool:
    """Whether this process is a forked child that has not started a program
    of its own since: ``PF_FORKNOEXEC`` among the flags the kernel keeps."""
    try:
        with open("/proc/self/stat") as f:
            return bool(int(f.read().rpartition(")")[2].split()[6]) & 0x40)
    except (OSError, ValueError, IndexError):
        return False  # as ``_pool_has_threads`` takes it where there is no /proc


_IMPORTED_BY = os.getpid()
#: Set where the process that imported this may itself be a child of one that
#: had used Polars: the import can come after the fork.
_IMPORTED_AFTER_A_FORK = _runs_on_after_a_fork()

#: ``(process id, set when its piece of work came back)``.
_trial: Optional[Tuple[int, threading.Event]] = None
#: The process whose pool was found without threads.
_without_pool: Optional[int] = None

# Many short waits, not one long one: a process that was stopped for a while
# (a paused container, a sleeping laptop) loses one of them, not all.
_ROUNDS = 25
_ROUND_SEC = 0.2


def made_by_a_fork() -> bool:
    """Whether Polars' threads may be missing here at all.  Costs next to nothing."""
    return os.getpid() != _IMPORTED_BY or _IMPORTED_AFTER_A_FORK


def refuse_a_pool_without_threads(what: str) -> None:
    """Raise if *what* (a write, a read) would wait for ever on Polars' thread pool.

    To be called before a lock is taken, or where the lock is given up when
    this raises.  In a forked process it costs one tiny piece of work, once.
    """
    global _trial, _without_pool
    if not made_by_a_fork():
        return
    pid = os.getpid()
    if _trial is None or _trial[0] != pid:
        done = threading.Event()
        try:
            threading.Thread(target=_use_the_pool, args=(done,), name="supertable-pool-trial", daemon=True).start()
        except RuntimeError:
            return  # no thread to be had just now; the next call tries again
        _trial = (pid, done)

    done = _trial[1]
    if _without_pool != pid:
        for _ in range(_ROUNDS):
            # A pool that has threads may be busy with other work.
            if done.wait(_ROUND_SEC) or _pool_has_threads(pid):
                return
        _without_pool = pid
    if done.is_set():
        return
    raise RuntimeError(
        f"{what} cannot run in this process: it was forked from a process that had already used Polars, "
        "whose thread pool does not survive a fork, so it would never end. Nothing was written, and no lock "
        "is kept. Start workers with the 'spawn' or 'forkserver' method "
        "(multiprocessing.get_context('spawn')), or fork them before the parent first uses Polars or writes; "
        "importing the library before the fork is fine.")


def _use_the_pool(done: threading.Event) -> None:
    try:
        # Not a literal: Polars computes that without the pool.  And two of
        # them: a pool of one thread, as in a container with one processor, is
        # not asked for a single expression, though a write still needs it.
        polars.DataFrame({"a": [0]}).with_columns(
            polars.int_range(0, 1, dtype=polars.Int64).alias("b"), (polars.col("a") + 1).alias("c"))
    finally:
        done.set()


def _pool_has_threads(pid: int) -> bool:
    """Whether Polars' threads (``polars-0`` and on) run in this process.

    Where the system does not tell (no ``/proc``), only a process that has
    forked since the import is taken to be without them.
    """
    try:
        threads = os.listdir("/proc/self/task")
    except OSError:
        return pid == _IMPORTED_BY
    for thread in threads:
        try:
            with open(f"/proc/self/task/{thread}/comm") as f:
                if re.fullmatch(r"polars-\d+", f.read().strip()):
                    return True
        except OSError:
            continue  # it has ended
    return False

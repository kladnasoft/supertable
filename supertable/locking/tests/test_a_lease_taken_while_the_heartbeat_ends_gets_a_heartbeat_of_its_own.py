# route: supertable.locking.tests.test_a_lease_taken_while_the_heartbeat_ends_gets_a_heartbeat_of_its_own
"""
A lease taken while the heartbeat is ending gets a heartbeat of its own.

The heartbeat thread of a ``RedisLocking`` ends when it finds nothing held:
after the last release, and after it has itself recorded the loss of the last
lease (its key ran out, or was removed).  ``acquire`` started a heartbeat only
when the thread it knew was not alive.  A thread that has left its loop is
alive for a moment yet, so a lease registered in that moment counted on a
heartbeat that never came round again.  The lease then ran out under a writer
that still held it, and that writer's commit was refused (``LockLostError``):
nothing was stored wrong, and a valid write failed.

The heartbeat now marks itself stopped in the same critical section in which
it finds nothing held, the one ``acquire`` registers a lease in, and
``acquire`` does not count on a heartbeat that is stopped.  So either the
lease is registered first and the heartbeat sees it and goes on, or the
heartbeat has stopped first and ``acquire`` starts another.

No test here waits for time to pass.  An interval of the heartbeat is an event
the test raises (``_Turns``), and a heartbeat thread is held where the test
wants it by the lock it shares with ``acquire`` (``_Gate``).
"""

from __future__ import annotations

import threading

import pytest

from supertable.locking import redis_lock
from supertable.locking.redis_lock import RedisLocking
from supertable.locking.tests.test_redis_lock import FakeRedis

LONG = 30.0     # how long a test waits for an event that must come; never a measure of anything


class _Turns:
    """The heartbeat's stop event, with the clock taken out.

    ``wait`` returns ``False`` when the test lets an interval pass (``turn``)
    and ``True`` when the heartbeat is stopped (``set``), as the real event
    does on a timeout and on ``set``.
    """

    def __init__(self):
        self._changed = threading.Condition()
        self._stopped = False
        self._turns = 0
        self._waiting = False

    def is_set(self) -> bool:
        return self._stopped

    def set(self) -> None:
        with self._changed:
            self._stopped = True
            self._changed.notify_all()

    def wait(self, timeout=None) -> bool:
        with self._changed:
            self._waiting = True
            self._changed.notify_all()
            self._changed.wait_for(lambda: self._stopped or self._turns > 0, LONG)
            self._waiting = False
            if self._stopped or self._turns == 0:
                return True
            self._turns -= 1
            return False

    def turn(self) -> None:
        """Let one interval pass."""
        with self._changed:
            self._turns += 1
            self._changed.notify_all()

    def idle(self) -> bool:
        """True once the heartbeat has done what the turns asked and waits again."""
        with self._changed:
            return self._changed.wait_for(lambda: self._waiting and self._turns == 0, LONG)


class _Threading:
    """``threading`` as ``redis_lock`` sees it, handing out ``_Turns`` for events."""

    def __init__(self):
        self.turns = []

    def Event(self):
        turns = _Turns()
        self.turns.append(turns)
        return turns

    def __getattr__(self, name):
        return getattr(threading, name)


class _Gate:
    """The lock ``acquire`` and the heartbeat share, able to hold a heartbeat thread.

    ``hold_before`` holds a thread just before it takes the lock, and
    ``hold_after`` just after it has given it back, each only on a visit that
    finds nothing held: the visit on which a heartbeat decides to end.
    """

    def __init__(self, locker: RedisLocking):
        self._locker = locker
        self._lock = locker._held_lock
        self._here = threading.local()
        self.hold_before = {}       # thread -> (arrived, go on)
        self.hold_after = {}

    @staticmethod
    def events():
        return threading.Event(), threading.Event()

    def __enter__(self):
        held = self.hold_before.get(threading.current_thread())
        if held is not None and not self._locker._held:
            arrived, go_on = held
            arrived.set()
            go_on.wait(LONG)
        self._lock.acquire()
        self._here.found_nothing = not self._locker._held
        return self

    def __exit__(self, *exc) -> bool:
        found_nothing = self._here.found_nothing
        self._lock.release()
        held = self.hold_after.get(threading.current_thread())
        if held is not None and found_nothing:
            arrived, go_on = held
            arrived.set()
            go_on.wait(LONG)
        return False


@pytest.fixture()
def fake_redis():
    return FakeRedis()


@pytest.fixture()
def clock(monkeypatch):
    stand_in = _Threading()
    monkeypatch.setattr(redis_lock, "threading", stand_in)
    return stand_in


@pytest.fixture()
def locker(fake_redis, clock):
    lock = RedisLocking(fake_redis)
    lock.renewed = []
    extend = lock.extend

    def recorded(key, token, ttl_ms):
        answer = extend(key, token, ttl_ms)
        lock.renewed.append((key, token, answer))
        return answer

    lock.extend = recorded
    yield lock
    lock._on_exit()


def _lose_the_last_lease(locker, fake_redis, clock, key="first"):
    """Take *key*, remove it behind the holder's back; the heartbeat, its turns and the token."""
    token = locker.acquire(key, ttl_s=30, timeout_s=1)
    heartbeat, turns = locker._hb_thread, clock.turns[-1]
    assert turns.idle()
    fake_redis.delete(key)
    return heartbeat, turns, token


def test_a_lease_registered_as_the_heartbeat_leaves_is_renewed(locker, fake_redis, clock):
    old, turns, first = _lose_the_last_lease(locker, fake_redis, clock)
    gate = _Gate(locker)
    left, go_on = gate.hold_after[old] = gate.events()
    locker._held_lock = gate

    turns.turn()                    # the heartbeat learns of the loss, and finds nothing held
    assert left.wait(LONG) and old.is_alive()
    assert locker.is_known_lost("first", first)

    try:
        # The old thread has decided to end and is still alive.
        second = locker.acquire("second", ttl_s=30, timeout_s=1)
    finally:
        go_on.set()
    old.join(LONG)
    assert not old.is_alive()

    heartbeat = locker._hb_thread
    assert heartbeat is not None and heartbeat is not old and heartbeat.is_alive()
    renewing = clock.turns[-1]
    assert renewing is not turns and renewing.idle()
    renewing.turn()
    assert renewing.idle()
    assert ("second", second, True) in locker.renewed
    assert fake_redis.get("second") == second


def test_a_lease_registered_before_the_heartbeat_looks_keeps_that_heartbeat(locker, fake_redis, clock):
    """The other order: the lease is there when the heartbeat looks, so it goes on."""
    old, turns, _ = _lose_the_last_lease(locker, fake_redis, clock)
    gate = _Gate(locker)
    arrived, go_on = gate.hold_before[old] = gate.events()
    locker._held_lock = gate

    turns.turn()
    assert arrived.wait(LONG)       # about to look, with nothing held
    try:
        second = locker.acquire("second", ttl_s=30, timeout_s=1)
    finally:
        go_on.set()

    assert turns.idle()
    assert locker._hb_thread is old and old.is_alive()
    assert clock.turns[-1] is turns     # no second heartbeat was started
    turns.turn()
    assert turns.idle()
    assert ("second", second, True) in locker.renewed


def test_a_heartbeat_that_was_replaced_stops_only_itself(locker, fake_redis, clock, monkeypatch):
    """What an ending heartbeat says of itself is not taken for its successor's.

    The first heartbeat is stopped by a release while it is on its way to look
    at what is held; the second has just lost its own last lease.  The first,
    finding nothing held, must not stop the second, or free its place: a lease
    taken then would be without a heartbeat, or start a third beside the second.
    """
    monkeypatch.setattr(locker, "_join_heartbeat", lambda heartbeat: None)   # the test holds the thread itself
    first, first_turns, _ = _lose_the_last_lease(locker, fake_redis, clock, "a")
    gate = _Gate(locker)
    first_arrived, first_go_on = gate.hold_before[first] = gate.events()
    locker._held_lock = gate
    first_turns.turn()
    assert first_arrived.wait(LONG)

    try:
        assert locker.release("b", locker.acquire("b", ttl_s=30, timeout_s=1))    # stops the first heartbeat
        assert locker._hb_thread is None and first_turns.is_set()
        c = locker.acquire("c", ttl_s=30, timeout_s=1)
        second, second_turns = locker._hb_thread, clock.turns[-1]
        assert second is not first and second_turns.idle()
        second_arrived, second_go_on = gate.hold_before[second] = gate.events()
        fake_redis.delete("c")
        second_turns.turn()
        assert second_arrived.wait(LONG) and locker.is_known_lost("c", c)
    finally:
        first_go_on.set()
    first.join(LONG)
    assert not first.is_alive()

    try:
        assert locker._hb_thread is second
        d = locker.acquire("d", ttl_s=30, timeout_s=1)
    finally:
        second_go_on.set()
    assert second_turns.idle()
    assert locker._hb_thread is second and clock.turns[-1] is second_turns     # and no third was started
    second_turns.turn()
    assert second_turns.idle()
    assert ("d", d, True) in locker.renewed


def test_a_lock_taken_again_right_after_its_release_is_renewed(locker, fake_redis, clock):
    first = locker.acquire("k", ttl_s=30, timeout_s=1)
    old = locker._hb_thread
    assert clock.turns[-1].idle()               # asleep until its next turn, when the lock is released
    assert locker.release("k", first)
    assert not old.is_alive()

    again = locker.acquire("k", ttl_s=30, timeout_s=1)
    heartbeat, turns = locker._hb_thread, clock.turns[-1]
    assert heartbeat is not old and heartbeat.is_alive() and turns.idle()
    turns.turn()
    assert turns.idle()
    assert locker.renewed == [("k", again, True)]


def test_one_threads_release_leaves_another_threads_lease_its_heartbeat(locker, fake_redis, clock):
    """Two threads on one lock object: the lease that stays is renewed after the other is released."""
    stays = locker.acquire("stays", ttl_s=30, timeout_s=1)
    heartbeat, turns = locker._hb_thread, clock.turns[-1]
    done = []

    def other_thread():
        token = locker.acquire("goes", ttl_s=30, timeout_s=1)
        done.append(locker.release("goes", token))

    worker = threading.Thread(target=other_thread)
    worker.start()
    worker.join(LONG)
    assert done == [True]

    assert locker._hb_thread is heartbeat and heartbeat.is_alive() and not turns.is_set()
    assert turns.idle()
    turns.turn()
    assert turns.idle()
    assert locker.renewed == [("stays", stays, True)]
    assert locker.is_held("stays", stays)

"""A lock request that Redis refuses is not a lock that somebody holds.

``acquire`` took every error of Redis for "not yet": a write to a Redis that
was out of memory, could not save to its disk, had too few replicas or did not
know the user sent the refused request again for 60 s, holding its thread and
its frame, and ended in ``TimeoutError: Could not acquire lock`` without a
word about Redis.

What Redis says no to is raised at once.  What passes (a lost connection, a
failover, a script that blocks the server) is tried again, and an end without
an answer names the last error.
"""
from __future__ import annotations

import logging
import time

import pytest
import redis
import redis.sentinel
from redis._parsers.base import BaseParser

from supertable.locking import redis_lock
from supertable.locking.redis_lock import RedisLocking
from supertable.locking.tests.test_redis_lock import FakeRedis

#: As the server sends them; the client library makes the exceptions.
REFUSED = {
    "OOM command not allowed when used memory > 'maxmemory'.": redis.exceptions.OutOfMemoryError,
    "MISCONF Redis is configured to save RDB snapshots, but it's currently unable to persist to disk.":
        redis.ResponseError,
    "NOREPLICAS Not enough good replicas to write.": redis.ResponseError,
    "READONLY You can't write against a read only replica.": redis.ReadOnlyError,
    "NOPERM No permissions to access a key": redis.exceptions.NoPermissionError,
    "NOAUTH Authentication required.": redis.AuthenticationError,
    "WRONGPASS invalid username-password pair or user is disabled.": redis.AuthenticationError,
    "WRONGTYPE Operation against a key holding the wrong kind of value": redis.ResponseError,
}
PASSING = [
    redis.ConnectionError("The previous master is now a slave"),    # Sentinel, during a failover
    redis.sentinel.MasterNotFoundError("No master found for 'mymaster'"),
    redis.TimeoutError("Timeout reading from socket"),
    BaseParser.parse_error("LOADING Redis is loading the dataset in memory"),
    BaseParser.parse_error("BUSY Redis is busy running a script. You can only call SCRIPT KILL."),
    BaseParser.parse_error("MASTERDOWN Link with MASTER is down and replica-serve-stale-data is set to 'no'."),
    BaseParser.parse_error("TRYAGAIN Multiple keys request during rehashing of slot"),
]


class _Answers(FakeRedis):
    """Gives the lock requests the answers it is told, then takes them."""

    def __init__(self, *answers):
        super().__init__()
        self.answers, self.asked = list(answers), 0

    def ask(self):
        self.asked += 1
        answer = self.answers.pop(0) if self.answers else None
        if isinstance(answer, Exception):
            raise answer

    def set(self, *args, **kwargs):
        self.ask()
        return super().set(*args, **kwargs)


class _Forever(list):
    """The same answer to every request."""

    def pop(self, _index):
        return self[0]


WAYS = pytest.mark.parametrize("writer", [False, True], ids=["SET", "writer's script"])


def _acquire(server, writer, timeout_s=30):
    locker = RedisLocking(server)

    def by_script(_token, _ttl):
        server.ask()
        return True

    try:
        return locker.acquire("k", ttl_s=5, timeout_s=timeout_s, **({"try_acquire": by_script} if writer else {}))
    finally:
        locker._on_exit()


@WAYS
@pytest.mark.parametrize("said, kind", REFUSED.items(), ids=[text.split()[0] for text in REFUSED])
def test_a_refusal_is_raised_at_once_as_redis_gave_it(said, kind, writer, caplog):
    refusal = BaseParser.parse_error(said)
    server = _Answers()
    server.answers = _Forever([refusal])
    started = time.monotonic()
    with caplog.at_level(logging.ERROR, logger=redis_lock.logger.name), pytest.raises(kind) as raised:
        _acquire(server, writer)
    assert time.monotonic() - started < 1.0
    assert raised.value is refusal
    assert server.asked == 1
    assert server._store == {}
    assert "refused the lock k" in caplog.text and str(refusal) in caplog.text


@WAYS
@pytest.mark.parametrize("error", PASSING, ids=[str(error)[:20] for error in PASSING])
def test_what_passes_is_tried_again_and_logged_once(error, writer, caplog):
    server = _Answers(error, error)
    with caplog.at_level(logging.WARNING, logger=redis_lock.logger.name):
        assert _acquire(server, writer)
    assert server.asked == 3
    assert [str(error) in record.getMessage() for record in caplog.records] == [True]


@WAYS
def test_an_end_without_an_answer_names_the_last_error(writer):
    lost = redis.ConnectionError("Connection refused")
    server = _Answers()
    server.answers = _Forever([lost])
    with pytest.raises(TimeoutError, match="Redis did not answer.*Connection refused") as raised:
        _acquire(server, writer, timeout_s=1)
    assert raised.value.__cause__ is lost
    assert server.asked > 1


def test_a_held_lock_still_ends_in_none_also_after_a_lost_answer():
    server = _Answers(redis.ConnectionError("reset"))
    server._store["k"] = ("somebody else", None)
    held = RedisLocking(server)
    try:
        assert held.acquire("k", ttl_s=5, timeout_s=1) is None
    finally:
        held._on_exit()

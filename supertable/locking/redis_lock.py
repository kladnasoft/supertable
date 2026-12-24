# route: supertable.locking.redis_lock
"""
Generic Redis-backed distributed lock.

A lock is a key that holds its owner's token and has a time to live (the
lease).  ``acquire`` takes it with ``SET key token NX EX ttl``, or with a
callable of the caller's that does as much in a script of its own
(``try_acquire``, the catalog's table lock for writers), and tries again
until its timeout.  ``release`` and ``extend`` are Lua scripts that compare
the token first (compare-and-delete, compare-and-extend), so neither can
touch a lock that has passed to somebody else.

Each instance renews its leases in a daemon thread. It chooses the next
wait from the shortest lease at that moment, with a minimum wait of one
second and a target of half the lease. A new lease acquired during this
wait can expire before its first renewal. The lease bounds the time a key
can remain after renewal stops. It does not bound the operation.

* A retiring heartbeat sets its own stop event while holding the same
  mutex that protects acquisition. A new holder can replace that heartbeat
  before the previous thread finishes exiting.
* A failed extension records the lost token and removes it from renewal.
  The caller can check ``is_known_lost`` or ``is_held``. Publication checks
  ownership in Redis because the caller can lose it after a local check.
* Release compares the token in Redis and stops local renewal in a
  ``finally`` block. An interrupted request can be sent again safely even
  if another worker has since acquired the lock. The table lock holders
  use nested cleanup blocks to retry unfinished releases after interrupts.
* Cleanup is best effort. A live process that never reaches release can
  keep renewing a lease. Closely spaced asynchronous exceptions inside
  mutex cleanup can also strand a thread. Redis expires the key once
  renewals stop.
* One shared exit hook tries to release locks still held at interpreter
  shutdown (see "Exit cleanup" below).  An instance is known
  to it only while it holds a lock, so one that holds none is freed like any
  other object.

This module does NOT create its own Redis connection. It receives a
``redis.Redis`` client from the caller — ensuring it always participates
in whatever connection topology (Sentinel, SSL, etc.) the application uses.

Usage (the token is made first, so that the ``finally`` releases it even
when an interruption arrives before ``acquire`` has returned it)::

    import uuid
    from supertable.redis_connector import create_redis_client
    from supertable.locking.redis_lock import RedisLocking

    locker = RedisLocking(create_redis_client())
    token = uuid.uuid4().hex
    try:
        if locker.acquire("my:lock:key", ttl_s=30, timeout_s=10, token=token):
            ...
    finally:
        locker.release("my:lock:key", token)
"""

from __future__ import annotations

import atexit
import logging
import time
import threading
import uuid
from collections import OrderedDict
from typing import Callable, Dict, Optional, Set, Tuple

import redis
from supertable.config.defaults import logger


# -- Lua scripts (atomic server-side operations) ----------------------------- #

_LUA_RELEASE_IF_TOKEN = """
local key = KEYS[1]
local token = ARGV[1]
local cur = redis.call('GET', key)
if cur and cur == token then
  redis.call('DEL', key)
  return 1
end
return 0
"""

_LUA_EXTEND_IF_TOKEN = """
local key = KEYS[1]
local token = ARGV[1]
local ttl_ms = tonumber(ARGV[2])
local cur = redis.call('GET', key)
if cur and cur == token then
  redis.call('PEXPIRE', key, ttl_ms)
  return 1
end
return 0
"""


# -- Exit cleanup ------------------------------------------------------------ #
#
# A lock still held when the interpreter exits is released on the way out, so
# the next taker does not wait out its TTL.  One exit hook does this for every
# instance, and it knows an instance only while that instance holds a lock:
# ``acquire`` notes it, and the release or the loss of its last lock forgets it.
#
# It used to be one hook per instance, registered by the constructor.  atexit
# keeps what it is given until the process ends, so no instance was ever
# freed, and a catalog (each with a ``RedisLocking`` of its own) is built
# several times by every read and every write: a long-running process kept
# 11 to 15 KB more for each of them, for as long as it ran.

_holders_lock = threading.Lock()
# Instances holding at least one lock.  Strong references on purpose: a lock
# its owner has lost track of is still a lock to release at exit.
_holders: "Set[RedisLocking]" = set()


def _note_holder(locker: "RedisLocking") -> None:
    """*locker* holds a lock: release what it still holds at exit."""
    with _holders_lock:
        _holders.add(locker)


def _forget_holder(locker: "RedisLocking") -> None:
    """*locker* holds no lock any more: nothing of its is left to release."""
    with _holders_lock:
        _holders.discard(locker)


def _release_held_locks() -> None:
    """Exit hook: best-effort release of every lock still held, by anyone."""
    with _holders_lock:
        lockers = list(_holders)
    for locker in lockers:
        try:
            locker._on_exit()
        except Exception as e:
            # One instance failing must not keep the others' locks held.
            logger.debug(f"[redis-lock] exit cleanup error: {e}")


atexit.register(_release_held_locks)


# Refusals that end by themselves, a script that blocks Redis or a server that
# is still coming up: the request is sent again, as after a lost connection.
_PASSING_REFUSALS = ("BUSY ", "LOADING", "MASTERDOWN", "CLUSTERDOWN", "TRYAGAIN")


def _is_refused(error: redis.RedisError) -> bool:
    """Whether Redis itself turned the lock request down, for a reason that
    asking again does not change: no memory left (OOM), a disk it cannot save
    to (MISCONF), too few replicas (NOREPLICAS), a read-only server, missing
    rights, a wrong or missing password.  A lost connection, a timeout and a
    failover that Sentinel handles are no refusals."""
    if isinstance(error, (redis.AuthenticationError, redis.exceptions.AuthorizationError)):
        return True
    return isinstance(error, redis.ResponseError) and not str(error).startswith(_PASSING_REFUSALS)


class _RetriedToken(str):
    """The original caller can still stop renewal if interrupted before return."""
    requested: str


class RedisLocking:
    """
    Generic Redis distributed lock with automatic heartbeat renewal.

    Receives an already-configured ``redis.Redis`` client — never creates
    its own connection.  This guarantees the lock traffic follows the same
    Sentinel / SSL / password / DB path as every other Redis consumer.

    While locks are held, a background thread extends their TTL at half
    the original duration.  On crash, the thread dies and Redis expires
    the key after one TTL cycle — giving fast crash recovery without
    risking silent lock loss during long operations.
    """

    def __init__(self, r: redis.Redis) -> None:
        self.r = r
        self._release_if_token = self.r.register_script(_LUA_RELEASE_IF_TOKEN)
        self._extend_if_token = self.r.register_script(_LUA_EXTEND_IF_TOKEN)

        # key -> (token, ttl_ms) for locks held by this instance
        self._held: Dict[str, Tuple[str, int]] = {}
        self._held_lock = threading.Lock()

        # (key, token) pairs whose ownership this instance has provably lost
        # (a heartbeat extend returned 0 => expired or stolen).  Recorded so
        # the loss is observable by the holder instead of only being logged;
        # cleared when the same key is acquired again.  Bounded so a
        # long-running process cannot grow it without limit.
        self._lost: "OrderedDict[Tuple[str, str], None]" = OrderedDict()
        self._lost_max = 1024

        # Heartbeat state
        self._hb_stop = threading.Event()
        self._hb_thread: Optional[threading.Thread] = None

        # Nothing is registered for exit here: the module's one exit hook
        # learns of this instance when it first holds a lock (see
        # ``_note_holder``).  Registering ``self._on_exit`` kept every
        # instance alive until the process ended.

    # ------------------------------------------------------------------ acquire

    def acquire(
        self,
        key: str,
        ttl_s: int = 30,
        timeout_s: int = 30,
        retry_interval: float = 0.05,
        *, token: Optional[str] = None, try_acquire: Optional[Callable[[str, int], bool]] = None,
    ) -> Optional[str]:
        """
        Attempt to acquire a lock on *key* using SET NX EX.

        Retries with ``retry_interval`` sleep until ``timeout_s`` elapses.
        Returns a unique token (``str``) on success, or ``None`` when somebody
        else held the lock until the timeout.
        The token **must** be passed to :meth:`release` or :meth:`extend`.

        Raises when nobody can be said to hold it: the error of Redis at once
        when Redis refuses the request (see ``_is_refused``), and
        ``TimeoutError``, with the last error as its cause, when the timeout
        ends without an answer.

        A background heartbeat automatically extends the lock at half-TTL
        while it is held.  The ``ttl_s`` controls crash recovery time only.
        """
        token = uuid.uuid4().hex if token is None else token
        requested = token
        ttl = max(1, int(ttl_s))
        ttl_ms = ttl * 1000
        deadline = time.time() + max(1, int(timeout_s))
        unanswered: Optional[redis.RedisError] = None
        try:
            while time.time() < deadline:
                try:
                    ok = (self.r.set(key, token, nx=True, ex=ttl) if try_acquire is None
                          else try_acquire(token, ttl))
                    unanswered = None
                    if ok:
                        with self._held_lock:
                            self._held[key] = (token, ttl_ms)
                            self._lost.pop((key, token), None)
                            _note_holder(self)
                            # A heartbeat that is stopped, or has found nothing
                            # held and is ending, renews nothing more, though its
                            # thread may be alive for a moment yet.
                            if (self._hb_thread is None or self._hb_stop.is_set()
                                    or not self._hb_thread.is_alive()):
                                self._start_heartbeat()
                        return token
                except redis.RedisError as e:
                    if _is_refused(e):
                        logger.error(f"[redis-lock] Redis refused the lock {key}: {e}")
                        raise
                    logger.log(
                        logging.WARNING if unanswered is None else logging.DEBUG,
                        f"[redis-lock] no answer to the request for the lock {key}, trying again: {e}")
                    unanswered = e
                    if try_acquire is not None:
                        # A delayed acquisition must not restore a later
                        # writer lease after it was given up or dropped.
                        token = _RetriedToken(uuid.uuid4().hex)
                        token.requested = requested
                time.sleep(retry_interval)
            if unanswered is not None:
                raise TimeoutError(
                    f"Could not acquire the lock {key}: Redis did not answer ({unanswered})"
                ) from unanswered
        except BaseException:
            # Redis may have accepted the SET before the caller got its token.
            try:
                try:
                    self.release(key, token)
                except BaseException:
                    pass
            finally:
                self._forget_token(key, token)
            raise
        return None

    # ------------------------------------------------------------------ ownership

    def is_held(self, key: str, token: str) -> bool:
        """Return True only if *token* still owns *key*.

        Two independent signals, both required:

          * the heartbeat has not recorded a loss for this (key, token);
          * Redis still stores exactly *token* at *key*.

        A Redis error is reported as NOT held: the caller uses this to decide
        whether it is safe to publish a mutation, and "unknown" must not be
        treated as "safe".
        """
        if self.is_known_lost(key, token):
            return False
        try:
            cur = self.r.get(key)
        except redis.RedisError as e:
            logger.warning(f"[redis-lock] ownership check failed on {key}: {e}")
            return False
        if isinstance(cur, bytes):
            cur = cur.decode("utf-8", "replace")
        return cur == token

    def is_known_lost(self, key: str, token: str) -> bool:
        """Return True when the heartbeat has recorded that *token* lost *key*.

        The first of the two signals of :meth:`is_held`, the one this process
        holds itself: no round trip to Redis.  A caller that has Redis compare
        the token inside the script that publishes (the catalog's one-script
        commit) asks this first.  It is not redundant with that comparison: a
        heartbeat that could not renew the lock stops renewing it, and the
        loss counts from then on, while the key goes on holding the token
        until its time runs out.
        """
        with self._held_lock:
            return (key, token) in self._lost

    # ------------------------------------------------------------------ release

    def release(self, key: str, token: str, strict: bool = False,
                *, try_release: Optional[Callable[[], int]] = None) -> bool:
        """
        Release the lock on *key* only if it is still held by *token*.

        Uses a Lua script for atomic compare-and-delete.
        Returns ``True`` if the lock was released, ``False`` otherwise.

        *try_release* stands in for that script, as *try_acquire* does for
        ``acquire``'s: a caller's own script that deletes the key only if it
        holds *token* and answers 1 when it did, with whatever else of the
        caller's goes with the lock.

        ``False`` is also the answer when Redis could not be asked, unless
        *strict*: then the error is raised, once this instance has stopped
        renewing the lock, so that a caller can tell "the lock was not ours"
        from "nobody knows".
        """
        if try_release is None:
            def try_release():
                return self._release_if_token(keys=[key], args=[token])
        try:
            res = try_release()
            return int(res or 0) == 1
        except redis.RedisError as e:
            logger.debug(f"[redis-lock] release error on {key}: {e}")
            if strict:
                raise
            return False
        except BaseException:
            # Repeating this token-checked delete cannot release a successor.
            try:
                try_release()
            except BaseException:
                pass
            raise
        finally:
            self._forget_token(key, token)

    def _forget_token(self, key: str, token: str) -> None:
        heartbeat = None
        with self._held_lock:
            held_entry = self._held.get(key)
            # An interruption between the retry and assignment leaves
            # the caller with its original token. Stop renewing this
            # attempt too. Only the exact Redis owner can delete a lock.
            if held_entry is not None and (held_entry[0] == token or (
                    isinstance(held_entry[0], _RetriedToken) and held_entry[0].requested is token)):
                del self._held[key]
            if not self._held:
                _forget_holder(self)
                heartbeat = self._detach_heartbeat_locked()
        self._join_heartbeat(heartbeat)

    # ------------------------------------------------------------------ extend

    def extend(self, key: str, token: str, ttl_ms: int) -> bool:
        """
        Extend the TTL of *key* only if it is still held by *token*.

        Uses a Lua script for atomic compare-and-extend.
        Returns ``True`` if the TTL was extended, ``False`` otherwise.
        """
        try:
            res = self._extend_if_token(keys=[key], args=[token, int(ttl_ms)])
            return int(res or 0) == 1
        except redis.RedisError as e:
            logger.debug(f"[redis-lock] extend error on {key}: {e}")
            return False

    # ------------------------------------------------------------------ heartbeat

    def _start_heartbeat(self) -> None:
        self._hb_stop = threading.Event()
        self._hb_thread = threading.Thread(target=self._hb_loop, args=(self._hb_stop,), daemon=True)
        self._hb_thread.start()

    def _detach_heartbeat_locked(self) -> Optional[threading.Thread]:
        self._hb_stop.set()
        heartbeat = self._hb_thread
        self._hb_thread = None
        return heartbeat

    @staticmethod
    def _join_heartbeat(heartbeat: Optional[threading.Thread]) -> None:
        if heartbeat is not None and heartbeat.is_alive():
            heartbeat.join(timeout=2.0)

    def _stop_heartbeat(self) -> None:
        with self._held_lock:
            heartbeat = self._detach_heartbeat_locked()
        self._join_heartbeat(heartbeat)

    def _hb_loop(self, stop: threading.Event) -> None:
        """
        Refresh all held locks at half their TTL.

        The sleep interval adapts to the shortest TTL across all currently
        held locks.  Uses ``Event.wait`` so ``_stop_heartbeat`` can interrupt
        immediately without waiting for the full interval.
        """
        while not stop.is_set():
            # Compute sleep interval from held locks
            with self._held_lock:
                if not self._held:
                    # This thread ends, and says so where ``acquire`` registers
                    # a lease: one registered from now on gets a heartbeat of
                    # its own.  Only its own event: it may have been replaced.
                    stop.set()
                    break
                min_ttl_ms = min(ttl_ms for _, ttl_ms in self._held.values())

            # Sleep for half the shortest TTL
            interval_s = max(1.0, (min_ttl_ms / 1000.0) / 2.0)
            if stop.wait(timeout=interval_s):
                break

            # Snapshot held locks under the lock, then extend outside of it
            with self._held_lock:
                snapshot = dict(self._held)

            for key, (token, ttl_ms) in snapshot.items():
                try:
                    ok = self.extend(key, token, ttl_ms)
                    if not ok:
                        # Lock expired or was stolen.  Record the loss so the
                        # holder can find out (is_held) instead of continuing
                        # to mutate shared state believing it is protected —
                        # a debug line alone is invisible to the caller.
                        logger.warning(
                            f"[redis-lock] heartbeat: LOST lock on {key} "
                            f"(expired or stolen); holder is no longer protected"
                        )
                        with self._held_lock:
                            self._lost[(key, token)] = None
                            while len(self._lost) > self._lost_max:
                                self._lost.popitem(last=False)
                            held_entry = self._held.get(key)
                            if held_entry is not None and held_entry[0] == token:
                                del self._held[key]
                            if not self._held:
                                _forget_holder(self)
                except Exception as e:
                    logger.debug(f"[redis-lock] heartbeat error on {key}: {e}")

    # ------------------------------------------------------------------ cleanup

    def _on_exit(self) -> None:
        """Best-effort release of all held locks on interpreter shutdown."""
        try:
            with self._held_lock:
                snapshot = dict(self._held)
            for key, (token, _ttl_ms) in snapshot.items():
                try:
                    self.release(key, token)
                except Exception:
                    pass
        except Exception:
            pass
        self._stop_heartbeat()

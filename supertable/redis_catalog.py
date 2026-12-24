# route: supertable.redis_catalog
from __future__ import annotations

from contextlib import contextmanager
import json
import random
import re
import time
import hashlib
import secrets
import threading
import weakref
from typing import Any, Callable, Dict, Iterable, Iterator, List, Optional, Set, Tuple

import redis
from supertable.config.defaults import logger

try:
    from .redis_connector import RedisConnector, RedisOptions
except ImportError:  # pragma: no cover
    from redis_connector import RedisConnector, RedisOptions

from supertable.config.settings import settings
from supertable.errors import (
    CommitNotReplicatedError,
    DeletionInProgressError,
    LockLostError,
    OperationReceiptError,
    SnapshotSupersededError,
)
from supertable.locking.redis_lock import RedisLocking
from supertable.rbac.permissions import RoleType as _RoleType
from supertable import redis_keys as RK
from supertable.storage.storage_interface import before_change
from supertable.utils.spark_clusters import spark_cluster_accepts


def _role_error(error):
    """Describe the failure of a Redis role lookup without exposing its endpoint."""
    if isinstance(error, redis.exceptions.NoPermissionError):
        return PermissionError("Redis denied access to the role. Check the catalog permissions.")
    if isinstance(error, redis.ResponseError) and str(error).startswith("WRONGTYPE"):
        return ValueError("The role record in Redis has an invalid type. Check the catalog role definition.")
    kind = (redis.TimeoutError if isinstance(error, redis.TimeoutError) else
            redis.ConnectionError if isinstance(error, redis.ConnectionError) else redis.RedisError)
    return kind("Could not read the role from Redis. Retry the request.")


def scan_pages(client, pattern: str, count: int) -> Iterator[List[Any]]:
    """The pages of one SCAN for *pattern*, from its start to its end.

    Raises when the end is not reached.  A listing that stopped at an error of
    Redis and returned what it had was taken for all there is: a backup with
    half of the tables reported success.

    A connection that drops is made up for once, from the start again and not
    from the last cursor, which means nothing to another server (the one a
    failover has put in the first one's place).  Pages then come twice, as
    SCAN may return a key twice anyway; callers take each key once.
    """
    cursor, again = 0, False
    while True:
        try:
            cursor, keys = client.scan(cursor=cursor, match=pattern, count=max(1, int(count)))
        except (redis.ConnectionError, redis.TimeoutError) as e:
            if again:
                logger.error(f"[redis-catalog] SCAN error: {e}")
                raise
            logger.warning(f"[redis-catalog] SCAN interrupted, starting again: {e}")
            cursor, again = 0, True
            continue
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] SCAN error: {e}")
            raise
        yield keys
        if cursor == 0:
            return


def _now_ms() -> int:
    return int(time.time() * 1000)


class LeafPayloadNotStorable(redis.ResponseError):
    """A snapshot the catalog entry cannot hold: it has a number that is not
    finite, whose text is not JSON.

    Raised before anything is sent to Redis, so nothing was published and the
    entry is as it was.  A ``redis.ResponseError``, as it was before it had a
    name of its own: the script raised that for such a payload when it still
    encoded it.  The writers answer by storing an entry without payload, which
    readers follow to the snapshot file.
    """


class RoleChangedError(ValueError):
    """A role was updated between the read an update was built on and its write."""


class ReplicaBootstrapRefused(PermissionError):
    """The catalog confirmed that a replica's bootstrap leaf was not written."""


class _StorageClaim:
    """What a worker knows of a storage claim Redis gave it.

    *sure_until*: until when, by this process's own clock, the claim is
    surely its own: the moment the claim (or its last renewal) was sent, plus
    the time Redis said it lasts, less a margin (a tenth of it, two seconds
    at most) for a change under way when it ends.  Nobody else can hold the
    claim before then, whatever became of this process meanwhile.  *over*:
    the claim is known to be gone (given up, removed with what it guarded,
    or lost).  *stop* is set while work goes on under the claim, and
    *keeper* is the thread that renews it for that long.
    """

    __slots__ = ("sure_until", "renew_every", "over", "stop", "keeper")

    def __init__(self):
        self.sure_until = 0.0
        self.renew_every = 5.0
        self.over = False
        self.stop: Optional[threading.Event] = None
        self.keeper: Optional[threading.Thread] = None

    def given(self, sent_at: float, life_ms: int) -> None:
        life_s = life_ms / 1000.0
        self.sure_until = sent_at + life_s - min(2.0, life_s / 10.0)
        self.renew_every = max(0.2, min(5.0, life_s / 3.0))
        self.over = False


class _StorageWork:
    """Direct context manager whose own __exit__ restores the mutation guard."""

    def __init__(self, catalog, key, lost):
        self.catalog = catalog
        self.key = key
        self.lost = lost
        self.ask = None
        self.asked = None

    def __enter__(self):
        previous = before_change.get()
        try:
            key = self.key
            held = self.catalog.__dict__.setdefault("_storage_claims", {}).setdefault(key, _StorageClaim())
            self.held = held
            held.stop = threading.Event()
            held.keeper = None
            if held.sure_until and not held.over:
                self.catalog._keep_storage_claim(key, held)

            def ask():
                if not self.catalog._storage_claim_is_sure(key):
                    raise self.lost()

            self.ask = ask
            self.asked = before_change.set(ask)
            return self
        except BaseException:
            # __exit__ is not called when __enter__ raises. Roll back a guard
            # that was already installed, including under a pending Ctrl-C.
            try:
                before_change.set(previous)
            finally:
                before_change.set(previous)
            held = getattr(self, "held", None)
            if held is not None and held.stop is not None:
                held.stop.set()
                held.stop = held.keeper = None
            raise

    def __exit__(self, exc_type, exc_value, traceback):
        # Do not route this through generator/contextlib exception delivery:
        # a pending KeyboardInterrupt must not skip restoration of the guard.
        try:
            if before_change.get() is self.ask:
                before_change.reset(self.asked)
        finally:
            try:
                if before_change.get() is self.ask:
                    before_change.reset(self.asked)
            finally:
                try:
                    if before_change.get() is self.ask:
                        before_change.reset(self.asked)
                finally:
                    self.held.stop.set()
                    self.held.stop = self.held.keeper = None
        return False


#: The clock ``_runs_read_only_scripts`` reads, so that a test can move it.
_monotonic = time.monotonic

#: The lakes whose mirror formats, as this process last read them, named
#: none.  Only a hint for which of two schema scripts a write sends: a lake
#: this process knows nothing of gets the one that claims the table's storage
#: where a mirror is on, so that its first mirrored write needs no round trip
#: of its own for the claim; a lake known to have no mirror gets the script a
#: write sent before.  Each script is right with the hint wrong.
_UNMIRRORED_LAKES: Set[Tuple[str, str]] = set()

#: The clock a worker measures its storage claim by.  It counts the time the
#: host was suspended, which ``time.monotonic`` does not on Linux: a host
#: that slept for longer than a claim lasts must not wake up sure of it.
_CLAIM_CLOCK = getattr(time, "CLOCK_BOOTTIME", None)


def _claim_now() -> float:
    return time.clock_gettime(_CLAIM_CLOCK) if _CLAIM_CLOCK is not None else time.monotonic()


#: Whether the Redis behind a client runs a script sent as a read
#: (``EVAL_RO``; Redis 7 and later do), and when it was asked: the answer of
#: each client's server (``RedisCatalog._runs_read_only_scripts``), kept for as
#: long as the client lives.
_RUNS_READ_ONLY_SCRIPTS: weakref.WeakKeyDictionary[Any, Tuple[bool, float]] = weakref.WeakKeyDictionary()

def _client_reads() -> Dict[str, Any]:
    """The five reads of ``redis.Redis``, as the client library defines them.

    Each is taken from the class that defines it, past ``redis.Redis`` itself,
    so that a command put in its place on ``redis.Redis`` before this module
    was imported is still told from the library's own.
    """
    reads: Dict[str, Any] = {}
    for name in ("get", "exists", "smembers", "hget", "hgetall"):
        defined_by = next((kind for kind in redis.Redis.__mro__[1:] if name in vars(kind)), redis.Redis)
        reads[name] = vars(defined_by).get(name)
    return reads


#: The reads of the Redis client that ``RedisCatalog.rbac_access_read`` stands
#: for, as the client library defines them.  A client on which one of them has
#: been replaced (on its class or on the object) is asked that read, not the
#: one that would go round it: see ``RedisCatalog._reads_are_its_own``.
_CLIENT_READS: Dict[str, Any] = _client_reads()

#: How long a Redis that did not say yes is taken at its word before it is
#: asked again.  A refusal can be of the moment (a server busy with another
#: script, a replica still syncing), and a process must not go without the one
#: read for the rest of its life because of one; a Redis that will never say
#: yes is asked once in this many seconds, which costs it nothing to speak of.
_ASK_AGAIN_AFTER_S = 60.0


#: The largest integer a Lua number (a double) holds exactly, so the largest
#: value a catalog script may count to.
_LUA_MAX_SAFE_INTEGER = (1 << 53) - 1


def _share_json(share_doc: Dict[str, Any]) -> str:
    """The bytes a share document is stored as.

    ``create_share`` writes them and ``delete_share_if_unchanged`` compares
    against them, so the two cannot drift apart.
    """
    return json.dumps(share_doc)


# ---------------------------------------------------------------------------
# Login-token marker
# ---------------------------------------------------------------------------
#
# Every credential minted by :meth:`RedisCatalog.create_auth_token` starts with
# this. Two reasons, neither of them cryptographic:
#
#   * a leaked token is identifiable as a SuperTable credential without having
#     to try it against a server, so it can be revoked by whoever finds it;
#   * secret scanners (GitHub, GitLab, trufflehog) match on fixed prefixes, so
#     a token committed to a repo gets caught at push time.
#
# Validation deliberately does NOT require the prefix. Token verification is
# ``sha256(whatever the caller presents)`` against a stored digest, so tokens
# issued before this marker existed keep working untouched — the alternative
# would be a flag day that logs out every existing session to gain nothing.
# The prefix is a property of NEW tokens, not a format rule for old ones.
#
# Renamed from ``st_login_`` in 3.4.3. The platform's WebUI mints the same
# credential into the same hash and had drifted to its own ``sup_login_``
# marker; one credential type carrying two markers means a secret-scanner rule
# written for one silently misses the other. Both now emit ``st_auth_``.
# Tokens issued under either old marker keep working, per the note above.
AUTH_TOKEN_PREFIX = "st_auth_"

#: Deprecated alias. ``AUTH_TOKEN_PREFIX`` is the name to use; this stays so an
#: external importer of the 3.4.2 name does not break on upgrade.
LOGIN_TOKEN_PREFIX = AUTH_TOKEN_PREFIX


# ---------------------------------------------------------------------------
# Role-name safety check
# ---------------------------------------------------------------------------
#
# Role names get interpolated into Redis keys, hash fields, and log lines, so
# the safe set is intentionally small: ASCII letters / digits + underscore,
# hyphen, dot, space. First character must be a letter or underscore so
# names can't be confused with numeric IDs or hidden-file-style paths.
#
# Lives on the *catalog* layer (not just RoleManager) so direct callers —
# admin scripts, migrations, tests using ``cat.rbac_create_role`` — can't
# bypass it. Two write paths, one rule.
SAFE_ROLE_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_\-. ]{0,126}$")


# ---------------------------------------------------------------------------
# Valid role types
# ---------------------------------------------------------------------------
#
# Derived from the enum rather than duplicated, so a new RoleType is accepted
# the moment it is declared — the set of valid types *is* the enum, unlike the
# permission grants in ROLE_PERMISSIONS, which must be decided per role.
#
# Needed here because ``rbac_update_role`` puts the type into a key name that
# is assembled inside a Lua script, where ``_safe()`` cannot run. Importing
# ``rbac.permissions`` is safe: it is a leaf module with no supertable imports.
_VALID_ROLE_TYPES = frozenset(rt.value for rt in _RoleType)


# ---------------------------------------------------------------------------
# Superadmin invariants
# ---------------------------------------------------------------------------
#
# The canonical home for the reserved role type. ``RoleManager`` re-exports it.
#
# These rules are enforced HERE, at the lowest write path, for the same reason
# ``validate_role_name`` is: ``RedisCatalog`` is a documented public class
# (see docs/15_python_sdk.md), so a caller can reach every RBAC write without
# going through ``RoleManager`` and its actor gate. Checking only in the
# manager made the gate one import wide:
#
#     RedisCatalog().rbac_update_role(org, sup, my_reader_id,
#                                     {"role": "superadmin"})
#
# promoted a narrow reader to unrestricted read of every table *and* the
# ability to administer roles — the exact transition ``RoleManager`` exists to
# forbid. Two write paths, one rule.
#
# Authorization itself cannot live here: the catalog has no actor. What lives
# here are the invariants that hold regardless of who is asking — there is
# exactly one superadmin role per SuperTable, and it cannot be created a
# second time, promoted to, demoted, renamed, disabled, or deleted.
RESERVED_ROLE_TYPE = "superadmin"


def _as_bool(value: Any) -> bool:
    """Interpret a stored flag the way ``_resolve_role`` does.

    Kept deliberately in step with ``access_control._resolve_role``: a value
    this reads as True but enforcement reads as False would let the superadmin
    role be disabled through a spelling the guard below did not recognise.
    Redis returns strings, so ``"false"`` and ``"0"`` matter as much as the
    bool; anything missing is True, matching the back-compat default.
    """
    if value is None:
        return True
    if isinstance(value, bytes):
        value = value.decode("utf-8")
    if isinstance(value, str):
        return value.strip().lower() not in ("false", "0", "")
    return bool(value)


def validate_role_name(role_name: str) -> None:
    """Raise ``ValueError`` if ``role_name`` doesn't match :data:`SAFE_ROLE_NAME_RE`.

    Empty / ``None`` is a no-op — role_name is optional in the data model
    and absent names skip the lookup index. Only non-empty names get
    validated.
    """
    if not role_name:
        return
    if not SAFE_ROLE_NAME_RE.fullmatch(role_name):
        raise ValueError(
            f"Invalid role_name: {role_name!r}. Must be 1-127 characters, "
            "start with a letter or underscore, contain only ASCII letters, "
            "digits, underscores, hyphens, dots, and spaces."
        )


# ---------------------------------------------------------------------------
# Username safety check
# ---------------------------------------------------------------------------
#
# Usernames have the same Redis-key / log-line interpolation risk as role
# names, plus the practical need to accept email-style identifiers when the
# IdP emits them (``alice@acme.com``). So the safe set is the role-name set
# minus space (CLIs and logs handle spaceless usernames much better) plus
# ``@`` for email-style logins.
#
# Same first-character rule: ASCII letter or underscore. Same length cap
# (1-127). Unlike role_name, an empty username is *always* invalid here
# because usernames are required at every call site.
SAFE_USERNAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_\-.@]{0,126}$")


def validate_username(username: str) -> None:
    """Raise ``ValueError`` if ``username`` doesn't match :data:`SAFE_USERNAME_RE`.

    Empty / ``None`` raises — unlike role_name, username is required by
    every UserManager / catalog call site. Callers that genuinely don't
    want to update the username field must skip calling this helper.
    """
    if not username:
        raise ValueError("username is required and must be non-empty")
    if not SAFE_USERNAME_RE.fullmatch(username):
        raise ValueError(
            f"Invalid username: {username!r}. Must be 1-127 characters, "
            "start with a letter or underscore, contain only ASCII letters, "
            "digits, underscores, hyphens, dots, and the '@' character."
        )


# All Redis key strings are constructed via `supertable.redis_keys` (RK).
# This module deliberately contains no `f"supertable:..."` string literals;
# any new key must be added to redis_keys.py first.



def _as_a_tables_first_commit(leaf_script: str, version_read: str = "") -> str:
    """*leaf_script* (one of the two that store a table's entry), storing
    the entry as the first commit to a table has always left it: version 1.

    A table used to be created before its first write, with an entry of
    version 0 that named an empty snapshot, and the first commit stored
    version 1 over it.  A table that comes into being with its first commit
    has the same entry after it: the same lines store it, with the version
    given instead of counted from an entry that is not there.

    *version_read*: the lines of *leaf_script* that read the version of the
    entry that is there, when it has them as a text of their own.  They are
    left out: there is no entry to read.
    """
    counted = "local new_version = old_version + 1"
    if leaf_script.count(counted) != 1:
        raise AssertionError("the leaf script does not count its version where it did")
    if version_read:
        if leaf_script.count(version_read + counted) != 1:
            raise AssertionError("the leaf script does not read its version where it did")
        return leaf_script.replace(version_read + counted, "local new_version = 1")
    return leaf_script.replace(counted, "local new_version = 1")

class RedisCatalog:
    """
    Redis-backed catalog for SuperTable:
      * meta:root -> {"version": int, "ts": epoch_ms}
      * meta:leaf:{simple} -> {"version": int, "ts": epoch_ms, "path": ".../snapshot.json"}
      * meta:mirrors -> {"formats": [...], "ts": epoch_ms}
      * lock:leaf:{simple} -> token (SET NX EX)
      * lock:stat -> token (SET NX EX)  # for monitoring stats updates
    """

    # The leaf and root are published by a single MSET.
    _atomic_leaf_and_root = True

    # ------------- Lua sources -------------
    _LUA_ACQUIRE_TABLE_LOCK = """
local absent = redis.call('EXISTS', KEYS[2], KEYS[3], KEYS[4]) == 0
if not absent and redis.call('EXISTS', KEYS[2], KEYS[3]) ~= 0 then
  if redis.call('EXISTS', KEYS[2]) == 1 then return -1 end
  return -2
end
if not redis.call('SET', KEYS[1], ARGV[1], 'NX', 'EX', ARGV[2]) then return 0 end
-- A first writer has no base path to look for after a lost reply.
-- Only presence of this token-specific record proves non-publication.
if absent then redis.pcall('SET', KEYS[5], '1', 'EX', 300) end
return 1
"""

    _LUA_REQUIRE_OUTPUT_FENCE = """
if redis.call('EXISTS', KEYS[2]) == 1 then return {-1} end
if redis.call('EXISTS', KEYS[3]) == 1 then return {-2} end
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return {0} end
"""
    # A storage claim is a field of the lake's hash of them (KEYS of its own in
    # every script): the table's name, or '*' for the whole lake, holding
    # ``<token>:<the Redis time in ms at which it ends>``.  A claim that has
    # ended, or that says no end (one left by a release that gave it none), is
    # no claim: whoever comes next takes its place.  While its worker holds the
    # table's lock the claim ends when that lock would, so the claim of a
    # worker that died is over no later than its lock; a worker without the
    # lock, or of the whole lake, is given *life* ms at a time.  The hash
    # itself expires when its last claim has: nothing is left behind.
    _LUA_STORAGE_CLAIMS = """
local function now_ms()
  local now = redis.call('TIME')
  return tonumber(now[1]) * 1000 + math.floor(tonumber(now[2]) / 1000)
end
local function claimant(claims, field)
  local held = redis.call('HGET', claims, field)
  if not held then return false end
  local cut = string.find(held, ':', 1, true)
  local ends = cut and tonumber(string.sub(held, cut + 1))
  if not ends or ends <= now_ms() then return false end
  return string.sub(held, 1, cut - 1)
end
local function claim(claims, field, token, lock, life)
  if lock and redis.call('GET', lock) == token then
    local left = redis.call('PTTL', lock)
    if left > 0 and left < life then life = left end
  end
  redis.call('HSET', claims, field, token .. ':' .. string.format('%.0f', now_ms() + life))
  if redis.call('PTTL', claims) < life then redis.call('PEXPIRE', claims, life) end
  return life
end
local function claim_where_mirrored(mirrors, claims, field, token, lock, life)
  local ok, doc = pcall(cjson.decode, mirrors or '')
  if not ok or type(doc) ~= 'table' or type(doc['formats']) ~= 'table' or #doc['formats'] == 0 then
    return 0
  end
  local other = claimant(claims, field)
  if other and other ~= token then return -3 end
  return claim(claims, field, token, lock, life)
end
"""
    _LUA_STORE_OWNED_SCHEMA = _LUA_REQUIRE_OUTPUT_FENCE + """
redis.call('SET', KEYS[4], ARGV[2])
redis.call('SADD', KEYS[5], ARGV[3])
return {1, redis.call('GET', KEYS[6]), redis.call('EXISTS', KEYS[7])}
"""
    # The same for a lake not known to this process to be without a mirror
    # (``_UNMIRRORED_LAKES``): it claims the table's storage for the mirror
    # step too, where a mirror is on.  KEYS: the seven, then the claims.  ARGV: the three, then a claim's
    # life in ms.  Returns {1, mirrors, claimed, recorded}; *claimed*: 0 where no mirror
    # is on, -3 for another worker's claim, else the ms the claim lasts.
    # *recorded*, last in both: 1 while a failure of the table's outputs is on
    # record (KEYS[7]), which the write clears once its own are in.
    _LUA_STORE_OWNED_SCHEMA_AND_CLAIM = _LUA_REQUIRE_OUTPUT_FENCE + _LUA_STORAGE_CLAIMS + """
redis.call('SET', KEYS[4], ARGV[2])
redis.call('SADD', KEYS[5], ARGV[3])
local mirrors = redis.call('GET', KEYS[6])
local claimed = claim_where_mirrored(mirrors, KEYS[8], ARGV[3], ARGV[1], KEYS[1], tonumber(ARGV[4]))
return {1, mirrors, claimed, redis.call('EXISTS', KEYS[7])}
"""
    # The same without the schema.  KEYS: output fence, mirrors, claims.
    # ARGV: lock token, table, life.
    _LUA_READ_OWNED_MIRRORS = _LUA_REQUIRE_OUTPUT_FENCE + _LUA_STORAGE_CLAIMS + """
local mirrors = redis.call('GET', KEYS[4])
return {1, claim_where_mirrored(mirrors, KEYS[5], ARGV[2], ARGV[1], KEYS[1], tonumber(ARGV[3])), mirrors}
"""
    # KEYS: output fence, claims.  ARGV: lock token, table, life.
    _LUA_CLAIM_OUTPUT_STORAGE = _LUA_REQUIRE_OUTPUT_FENCE + _LUA_STORAGE_CLAIMS + """
local other = claimant(KEYS[4], ARGV[2])
if other and other ~= ARGV[1] then return {-3} end
return {1, claim(KEYS[4], ARGV[2], ARGV[1], KEYS[1], tonumber(ARGV[3]))}
"""
    # KEYS: claims, and the table's lock for a table's claim.  ARGV: field, token, life.
    # Returns the ms the claim now lasts, 0 when it is not the token's any more.
    _LUA_RENEW_STORAGE_CLAIM = _LUA_STORAGE_CLAIMS + """
if claimant(KEYS[1], ARGV[1]) ~= ARGV[2] then return 0 end
return claim(KEYS[1], ARGV[1], ARGV[2], KEYS[2], tonumber(ARGV[3]))
"""
    # KEYS: claims.  ARGV: field.  1 while a claim on the field stands.
    _LUA_STORAGE_CLAIM_STANDS = _LUA_STORAGE_CLAIMS + """
if claimant(KEYS[1], ARGV[1]) then return 1 end
return 0
"""
    # KEYS: claims.  ARGV: field, token (or the whole value of the field).
    _LUA_RELEASE_STORAGE_CLAIM = """
local held = redis.call('HGET', KEYS[1], ARGV[1])
if not held or (held ~= ARGV[2] and string.sub(held, 1, #ARGV[2] + 1) ~= ARGV[2] .. ':') then return 0 end
return redis.call('HDEL', KEYS[1], ARGV[1])
"""
    # The table lock's release, giving up the token's claim with it.
    # KEYS: lock, claims.  ARGV: token, table.
    _LUA_RELEASE_LOCK_AND_CLAIM = """
local held = redis.call('HGET', KEYS[2], ARGV[2])
if held and string.sub(held, 1, #ARGV[1] + 1) == ARGV[1] .. ':' then redis.call('HDEL', KEYS[2], ARGV[2]) end
if redis.call('GET', KEYS[1]) == ARGV[1] then
  redis.call('DEL', KEYS[1])
  return 1
end
return 0
"""
    # KEYS: lock, table intent, manifest pointer, operation generation, claims, lake intent.
    # ARGV: token, table, life.  Returns {1, ms the claim lasts, listed}, 0, -1
    # or -2.  *listed*: 1 where the table had a versioned mirror published, or
    # a drop of it was pending already, so that its generations may need
    # naming from its folder (``retire_parquet_generations``); else 0.
    _LUA_BEGIN_TABLE_DELETION = _LUA_STORAGE_CLAIMS + """
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
if redis.call('EXISTS', KEYS[6]) == 1 then return -1 end
local other = claimant(KEYS[5], ARGV[2])
if other and other ~= ARGV[1] then return -2 end
local life = claim(KEYS[5], ARGV[2], ARGV[1], KEYS[1], tonumber(ARGV[3]))
local listed = redis.call('EXISTS', KEYS[2], KEYS[3])
redis.call('SET', KEYS[2], ARGV[1])
redis.call('DEL', KEYS[3], KEYS[4])
return {1, life, listed > 0 and 1 or 0}
"""
    # A drop that has begun is fenced by its intent and its claim, not by its
    # lock: while the claim stands no other drop begins (it is refused), and
    # no writer takes the lock (the intent refuses it), so a drop whose lock
    # ran out while its claim did not finishes what it began.
    # KEYS: lock, table intent, claims, generation index, then the generation keys.
    # ARGV: token, table.
    _LUA_RETIRE_PARQUET_GENERATIONS = _LUA_STORAGE_CLAIMS + """
if redis.call('GET', KEYS[2]) ~= ARGV[1] or claimant(KEYS[3], ARGV[2]) ~= ARGV[1] then
  return 0
end
redis.call('DEL', unpack(KEYS, 5))
redis.call('ZREM', KEYS[4], unpack(KEYS, 5))
return 1
"""
    # Preserve evidence only on drop. A writer recovering a lost reply can
    # rule out publication if the drop removed the very base it read. Never
    # infer failure from a missing marker. Bound the work even for huge leaves.
    _LUA_RETIRED_LEAF = """
local function retiring(leaf)
  local head = redis.pcall('GETRANGE', leaf, 0, 4095)
  if type(head) ~= 'string' or head == '' then return end
  local cut = string.find(head, ',"payload":', 1, true)
  if cut then head = string.sub(head, 1, cut - 1) .. '}' end
  local ok, doc = pcall(cjson.decode, head)
  if ok and type(doc) == 'table' and type(doc.path) == 'string' then
    return doc.path
  end
end
local function remember(key, path)
  if path then redis.pcall('SET', key, path, 'EX', 300) end
end
"""
    _LUA_DELETE_OWNED_TABLE = _LUA_STORAGE_CLAIMS + _LUA_RETIRED_LEAF + """
if redis.call('GET', KEYS[2]) ~= ARGV[1] or claimant(KEYS[7], ARGV[2]) ~= ARGV[1] then
  return 0
end
if #KEYS > 10 then
  redis.call('DEL', unpack(KEYS, 11))
  redis.call('ZREM', KEYS[6], unpack(KEYS, 11))
end
if redis.call('ZCARD', KEYS[6]) > 0 then return 2 end
if redis.call('GET', KEYS[1]) == ARGV[1] then redis.call('DEL', KEYS[1]) end
local retired = retiring(KEYS[3])
redis.call('DEL', unpack(KEYS, 2, 6))
remember(KEYS[8], retired)
redis.call('HDEL', KEYS[7], ARGV[2])
redis.call('DEL', KEYS[9])
redis.call('SREM', KEYS[10], ARGV[2])
return 1
"""
    _LUA_DELETE_UNOWNED_TABLE = _LUA_STORAGE_CLAIMS + _LUA_RETIRED_LEAF + """
if claimant(KEYS[1], ARGV[1]) or redis.call('EXISTS', KEYS[2], KEYS[4]) ~= 0 then
  return 0
end
local retired = retiring(KEYS[5])
redis.call('DEL', unpack(KEYS, 3, 8))
remember(KEYS[9], retired)
redis.call('DEL', KEYS[10])
redis.call('SREM', KEYS[11], ARGV[1])
return 1
"""
    # KEYS: claims, lake intent.  ARGV: token, a new intent, life.
    # Returns {1, ms the claim lasts, the intent}, or {0, field, holder, ...}:
    # the claims that stand in the way.
    _LUA_BEGIN_NAMESPACE_DELETION = _LUA_STORAGE_CLAIMS + """
if claimant(KEYS[1], '*') ~= ARGV[1] then
  local busy = {0}
  for _, field in ipairs(redis.call('HKEYS', KEYS[1])) do
    local holder = claimant(KEYS[1], field)
    if holder then
      busy[#busy + 1] = field
      busy[#busy + 1] = holder
    else
      redis.call('HDEL', KEYS[1], field)
    end
  end
  if #busy > 1 then return busy end
end
local life = claim(KEYS[1], '*', ARGV[1], false, tonumber(ARGV[3]))
redis.call('SET', KEYS[2], ARGV[2], 'NX')
return {1, life, redis.call('GET', KEYS[2])}
"""
    _LUA_DELETE_NAMESPACE_KEYS = _LUA_STORAGE_CLAIMS + _LUA_RETIRED_LEAF + """
if claimant(KEYS[1], '*') ~= ARGV[1] then return -1 end
local last = #KEYS - (#ARGV - 2)
local proofs = {}
for i = 3, #ARGV do proofs[i] = retiring(KEYS[tonumber(ARGV[i])]) end
local removed = redis.call('DEL', unpack(KEYS, 2, last))
for i = 3, #ARGV do remember(KEYS[last + i - 2], proofs[i]) end
if ARGV[2] == '1' then redis.call('HDEL', KEYS[1], '*') end
return removed
"""

    #: How long a storage claim lasts once its worker no longer renews it,
    #: where no table lock says: the whole lake's, and a table's whose worker
    #: lost its lock.  The time a table lock lasts.
    _STORAGE_CLAIM_MS = 30_000
    #: How long a lake drop waits for the table work it met, as a table drop
    #: waits for the table's lock.
    _DROP_WAIT_S = 60

    _LUA_LEAF_PATH_DOCUMENT = """
local key = KEYS[1]
local new_path = ARGV[1]
local now_ms = tonumber(ARGV[2])

local cur = redis.call('GET', key)
local old_version = -1
if cur then
  local ok, obj = pcall(cjson.decode, cur)
  if ok and obj and obj['version'] then
    old_version = tonumber(obj['version'])
  end
end
local new_version = old_version + 1
local new_val = cjson.encode({version=new_version, ts=now_ms, path=new_path})
"""
    _LUA_LEAF_CAS_SET = _LUA_LEAF_PATH_DOCUMENT + """
redis.call('SET', key, new_val)
return new_version
"""

    # The leaf is put together as text around the payload it is given, and the
    # payload is stored as it arrives.  The script used to decode the leaf that
    # was there, decode the new payload and encode the two again, which cost
    # in two ways.  Redis runs one command at a time, and for a table of 1,000
    # files that was 9 ms in which no client of the database was served, on
    # every commit.  And cjson does not give back what it was given: an empty
    # list came out as {}, an integer of 15 digits or more as a rounded float,
    # a float lost its digits past the fourteenth, so the payload in the leaf
    # was not the snapshot it stood for.
    #
    # The version of the leaf that is there is read from its first bytes.  A
    # leaf written here begins {"version":N, and nothing but the top-level
    # version can stand there, so for every leaf a script wrote the match is
    # exact when it matches.  Any other value (a leaf an older release wrote,
    # one without a payload, one that is not JSON, one that does not end as a
    # JSON object does) is decoded whole, by the lines that decoded every leaf
    # before, and gives what it gave before.
    #
    # Not reproduced: a value written by hand that begins with its version,
    # ends with a closing brace and is something else in between.  Its version
    # is taken from its head.  The old script decoded all of it, so it started
    # the versions again from 0 when the rest was not JSON or nested deeper
    # than cjson reads, and went on from the later value when "version" stood
    # there twice.
    #
    # Numbers are written as cjson wrote them (%.14g), the path by cjson.
    #
    # The payload text is stored unchecked: checking it would be decoding it.
    # set_leaf_payload_cas is the script's only caller and sends what
    # json.dumps made, with allow_nan=False, which is always JSON.  (An empty
    # text is stored as {}, as the old script stored what it could not decode.)
    # The version of the leaf that is there, as the leaf script reads it.  By
    # itself so that the fenced commit below compares the version a snapshot
    # was built from with the one these same lines find.
    _LUA_LEAF_OLD_VERSION = """local old_version = -1
local digits = string.match(redis.call('GETRANGE', key, 0, 39), '^{"version":(%d+)[,}]')
if digits and redis.call('GETRANGE', key, -1, -1) == '}' then
  old_version = tonumber(digits)
else
  local cur = redis.call('GET', key)
  if cur then
    local ok, obj = pcall(cjson.decode, cur)
    if ok and obj and obj['version'] then
      old_version = tonumber(obj['version'])
    end
  end
end
"""

    _LUA_LEAF_PAYLOAD_DOCUMENT = """
local key = KEYS[1]
local payload_json = ARGV[1]
local new_path = ARGV[2]
local now_ms = tonumber(ARGV[3])

""" + _LUA_LEAF_OLD_VERSION + """local new_version = old_version + 1

if not payload_json or payload_json == '' then
  payload_json = '{}'
end

local parts = {'{"version":', string.format('%.14g', new_version)}
if now_ms then
  parts[#parts + 1] = ',"ts":'
  parts[#parts + 1] = string.format('%.14g', now_ms)
end
if new_path then
  parts[#parts + 1] = ',"path":'
  parts[#parts + 1] = cjson.encode(new_path)
end
parts[#parts + 1] = ',"payload":'
parts[#parts + 1] = payload_json
parts[#parts + 1] = '}'
local new_val = table.concat(parts)
"""
    _LUA_LEAF_PAYLOAD_CAS_SET = _LUA_LEAF_PAYLOAD_DOCUMENT + """
redis.call('SET', key, new_val)
return new_version
"""

    _LUA_ROOT_DOCUMENT = """
local key = KEYS[1]
local now_ms = tonumber(ARGV[1])

local function skip_ws(raw, at)
  while at <= #raw do
    local b = string.byte(raw, at)
    if b ~= 32 and b ~= 9 and b ~= 10 and b ~= 13 then break end
    at = at + 1
  end
  return at
end

local function string_end(raw, at)
  at = at + 1
  while at <= #raw do
    local b = string.byte(raw, at)
    if b == 92 then
      at = at + 2
    elseif b == 34 then
      return at + 1
    else
      at = at + 1
    end
  end
  error('unterminated JSON string')
end

local function value_end(raw, at)
  local first = string.sub(raw, at, at)
  if first == '"' then return string_end(raw, at) end
  if first == '{' or first == '[' then
    local stack = {}
    if first == '{' then stack[1] = '}' else stack[1] = ']' end
    at = at + 1
    while at <= #raw do
      local ch = string.sub(raw, at, at)
      if ch == '"' then
        at = string_end(raw, at)
      elseif ch == '{' or ch == '[' then
        if ch == '{' then stack[#stack + 1] = '}' else stack[#stack + 1] = ']' end
        at = at + 1
      elseif ch == '}' or ch == ']' then
        if stack[#stack] ~= ch then error('mismatched JSON container') end
        stack[#stack] = nil
        at = at + 1
        if #stack == 0 then return at end
      else
        at = at + 1
      end
    end
    error('unterminated JSON container')
  end
  while at <= #raw do
    local ch = string.sub(raw, at, at)
    local b = string.byte(raw, at)
    if ch == ',' or ch == '}' or b == 32 or b == 9 or b == 10 or b == 13 then break end
    at = at + 1
  end
  return at
end

local function top_level_fields(raw)
  local fields = {}
  local at = skip_ws(raw, 1)
  if string.sub(raw, at, at) ~= '{' then error('root document is not an object') end
  at = at + 1
  while true do
    at = skip_ws(raw, at)
    local ch = string.sub(raw, at, at)
    if ch == '}' then return fields, at end
    if ch ~= '"' then error('root document has a non-string field') end
    local after_name = string_end(raw, at)
    local name = cjson.decode(string.sub(raw, at, after_name - 1))
    at = skip_ws(raw, after_name)
    if string.sub(raw, at, at) ~= ':' then error('root field has no colon') end
    local first = skip_ws(raw, at + 1)
    local after_value = value_end(raw, first)
    if name == 'version' or name == 'ts' then
      if fields[name] then error('duplicate top-level ' .. name) end
      fields[name] = {first, after_value - 1}
    end
    at = skip_ws(raw, after_value)
    ch = string.sub(raw, at, at)
    if ch == ',' then
      at = at + 1
    elseif ch == '}' then
      return fields, at
    else
      error('root field has no closing delimiter')
    end
  end
end

local function replace_fields(raw, fields, closing, old_version)
  local changes = {
    {fields['version'][1], fields['version'][2], string.format('%.0f', old_version + 1)}
  }
  if fields['ts'] then
    changes[#changes + 1] = {fields['ts'][1], fields['ts'][2], string.format('%.0f', now_ms)}
  else
    changes[#changes + 1] = {closing, closing - 1, ',"ts":' .. string.format('%.0f', now_ms)}
  end
  table.sort(changes, function(a, b) return a[1] < b[1] end)
  local parts = {}
  local at = 1
  for _, change in ipairs(changes) do
    parts[#parts + 1] = string.sub(raw, at, change[1] - 1)
    parts[#parts + 1] = change[3]
    at = change[2] + 1
  end
  parts[#parts + 1] = string.sub(raw, at)
  return table.concat(parts)
end

local cur = redis.call('GET', key)
local doc = nil
local old_version = -1
local new_val = nil
if cur and cur ~= '' then
  local ok, obj = pcall(cjson.decode, cur)
  if not ok or type(obj) ~= 'table' then error('root document is not valid JSON') end
  local fields, closing = top_level_fields(cur)
  if skip_ws(cur, closing + 1) <= #cur then error('content follows the root document') end
  if not fields['version'] then error('root document has no top-level version') end
  local version_text = string.sub(cur, fields['version'][1], fields['version'][2])
  if not string.match(version_text, '^%d+$') then error('root version is not an integer') end
  local v = tonumber(version_text)
  if not v or v >= 9007199254740992 then error('root version exceeds exact increment range') end
  old_version = v
  doc = obj
  new_val = replace_fields(cur, fields, closing, old_version)
else
  doc = {}
  new_val = '{"version":0,"ts":' .. string.format('%.0f', now_ms) .. '}'
end
-- Only the top-level version and timestamp are changed. Every other byte is
-- carried from the original document, including arrays, large integers,
-- nested duplicate fields, Unicode, and custom flags.
doc['version'] = old_version + 1
doc['ts'] = now_ms
"""
    _LUA_ROOT_BUMP = _LUA_ROOT_DOCUMENT + """
redis.call('SET', key, new_val)
return doc['version']
"""

    _LUA_RECEIPT_HELPERS = """
local function server_time_ms()
  local now = redis.call('TIME')
  return tonumber(now[1]) * 1000 + math.floor(tonumber(now[2]) / 1000)
end
local function read_receipt(key)
  local raw = redis.call('GET', key)
  if raw then
    local ok, record = pcall(cjson.decode, raw)
    if ok and type(record) == 'table' and type(record.expires_at_ms) == 'number'
       and record.expires_at_ms > server_time_ms() then
      return record
    end
  end
end
local function terminal(record)
  return record.state == 'published' or record.state == 'no_op'
end
local function claimed(record, epoch_key, token, fingerprint)
  return record and record.state == 'pending' and token ~= ''
    and record.token == token and record.fingerprint == fingerprint
    and redis.call('GET', epoch_key) == record.generation
end
local function store_receipt(key, record)
  local remaining_ms = record.expires_at_ms - server_time_ms()
  if remaining_ms <= 0 then
    return false
  end
  return redis.call('SET', key, cjson.encode(record), 'PX', remaining_ms)
end
"""

    _LUA_PREPARE_RECEIPT = _LUA_RECEIPT_HELPERS + """
if redis.call('EXISTS', KEYS[4]) == 1 then
  return -2
end
if redis.call('EXISTS', KEYS[3]) == 1 then
  return -1
end
if redis.call('EXISTS', KEYS[5]) == 0 then
  return 0
end
local generation = redis.call('GET', KEYS[1]) or ARGV[1]
local lifetime_ms = tonumber(ARGV[4])
local record = cjson.encode({
  generation=generation, role=ARGV[2], kind=ARGV[3], state='prepared',
  expires_at_ms=server_time_ms() + lifetime_ms
})
redis.call('SET', KEYS[1], generation, 'NX')
return redis.call('SET', KEYS[2], record, 'NX', 'PX', lifetime_ms) and 1 or 0
"""

    _LUA_CLAIM_RECEIPT = _LUA_RECEIPT_HELPERS + """
local record = read_receipt(KEYS[2])
if not record then
  return {0, 'Receipt is unavailable or expired'}
end
if record.role ~= ARGV[1] then
  return {0, 'Receipt belongs to another role'}
end
if record.kind ~= ARGV[2] or (record.fingerprint and record.fingerprint ~= ARGV[4]) then
  return {0, 'Operation ID is bound to a different request'}
end
if redis.call('EXISTS', KEYS[5]) == 1 then
  return {-2}
end
if redis.call('EXISTS', KEYS[4]) == 1 then
  return {-1}
end
if redis.call('GET', KEYS[1]) ~= record.generation then
  return {0, 'Receipt belongs to a retired table incarnation'}
end
if terminal(record) then
  return {2, record.result_json}
end
if redis.call('GET', KEYS[3]) ~= ARGV[3] then
  return {0, 'The operation attempt lost its table lock'}
end
record.state = 'pending'
record.token = ARGV[3]
record.fingerprint = ARGV[4]
if not store_receipt(KEYS[2], record) then
  return {0, 'Receipt is unavailable or expired'}
end
return {1}
"""

    _LUA_READ_RECEIPT = _LUA_RECEIPT_HELPERS + """
local record = read_receipt(KEYS[2])
if not record then
  return {0}
end
if record.role ~= ARGV[1] then
  return {2}
end
if redis.call('GET', KEYS[1]) ~= record.generation then
  -- Keep the historical result, but never offer it as a new write.
  record.retired = true
  if not terminal(record) then
    record.state = record.state == 'pending' and 'fenced' or 'unknown'
  end
elseif not terminal(record) then
  if redis.call('EXISTS', KEYS[4], KEYS[5]) ~= 0 then
    record.state = 'unknown'
  elseif record.state == 'pending' and redis.call('GET', KEYS[3]) ~= record.token then
    record.state = 'fenced'
  end
end
record.token = nil
return {1, cjson.encode(record)}
"""

    _LUA_NO_OP_RECEIPT = _LUA_RECEIPT_HELPERS + """
local record = read_receipt(KEYS[2])
if record and record.state == 'no_op' and record.fingerprint == ARGV[2]
   and redis.call('GET', KEYS[1]) == record.generation then
  return record.result_json
end
if redis.call('GET', KEYS[3]) ~= ARGV[1]
   or redis.call('EXISTS', KEYS[4], KEYS[5]) ~= 0
   or not claimed(record, KEYS[1], ARGV[1], ARGV[2]) then
  return nil
end
record.state = 'no_op'
record.token = nil
record.result_json = ARGV[3]
if store_receipt(KEYS[2], record) then
  return record.result_json
end
return nil
"""

    # A commit in one round trip: is the table lock still ours, is the leaf the
    # one this snapshot was built from, the leaf, the root.  They were three
    # calls (a GET of the lock key compared here, then the two scripts above),
    # and between the first and the second another writer could take the lock
    # and commit, to be overwritten by this one.  Inside one script nothing
    # comes between: Redis runs a script whole.
    #
    # The standalone and combined scripts share the same document builders.
    #
    #   KEYS  leaf, root, lock, table deletion intent, lake deletion intent,
    #         optional receipt and operation generation, then first-write evidence if applicable
    #   ARGV  payload JSON, snapshot path, now in ms, lock token ('' = no
    #         check), the version of the leaf the snapshot was built from
    #         ('' = no check), '1' to store the leaf without its payload,
    #         '1' for the first snapshot of a table that does not exist,
    #         lake name, optional operation fingerprint and result JSON
    #   ->    {1, leaf version, root version}, or, with nothing written:
    #         {0}: the lock key does not hold the token
    #         {2, leaf version}: the leaf is not at the version given
    #         {3}: the receipt is expired or no longer claimed by this attempt
    #         {4} / {5}: table / lake deletion pending
    #         {6} / {7}: the lake has become a replica / was set read-only
    #
    # The lock says that no other writer is at work now.  The version says
    # that none was at work since this one read the table: a lock that was
    # lost and taken by another writer who committed and let go of it is not
    # held by anyone, and a writer that has lost it does not take it again
    # under the same token, but a leaf written by something that takes no
    # lock, or a commit of this writer's own that went through without its
    # answer arriving and is sent again, shows only here.  The version is read as the leaf script reads it, by
    # the same lines (``_LUA_LEAF_OLD_VERSION``).
    #
    # Build all documents before the single MSET. When a receipt was claimed,
    # the terminal record is visible at the same point as the leaf and root.
    #
    # The first snapshot of a table that does not exist (the seventh
    # argument).  A table used to be created before its first write: an
    # entry of version 0 naming an empty snapshot (``_LUA_LEAF_CREATE``
    # below), which the first commit then replaced.  A write that failed in
    # between left that entry where it could not take it back: an empty table
    # under a name that was unknown before a write that had raised.  Such a
    # write now stores nothing until it commits, and commits here: the entry
    # is stored only where the table has none (the answer is {2, the version
    # found} otherwise, as for any snapshot built from an entry that is no
    # longer the table's), and it is stored as the first commit always left
    # it, version 1 (``_as_a_tables_first_commit``).  An entry that holds an
    # empty text is no entry, as it is none to the creating script.  The
    # version in the fifth argument is not looked at then.
    _LUA_ROOT_IS_REPLICA = """
local function is_replica(root, lake)
  if type(root) ~= 'table' or root['clone_type'] ~= 'replica' then
    return false
  end
  local source = root['cloned_from']
  local missing = source == nil or source == cjson.null or source == false
    or source == '' or source == 0 or (type(source) == 'table' and next(source) == nil)
  return not missing and source ~= lake
end
"""

    _LUA_LEAF_COMMIT_FENCED = (
        _LUA_ROOT_IS_REPLICA
        + "local function commit_leaf(KEYS, ARGV)\n"
        + _LUA_LEAF_PAYLOAD_DOCUMENT
        + "return new_version, new_val\nend\n"
        + "local function commit_leaf_path(KEYS, ARGV)\n"
        + _LUA_LEAF_PATH_DOCUMENT
        + "return new_version, new_val\nend\n"
        + "local function bump_root(KEYS, ARGV)\n"
        + _LUA_ROOT_DOCUMENT
        + "if is_replica(doc, ARGV[2]) then return nil, 6 end\n"
        # As the access check reads the flag: what is false in Python is not set.
        + "local locked = doc['read_only']\n"
        + "if locked and locked ~= cjson.null and locked ~= 0 and locked ~= ''\n"
        + "   and not (type(locked) == 'table' and next(locked) == nil) then return nil, 7 end\n"
        + "return doc['version'], new_val\nend\n"
        + "local function version_of_leaf(key)\n"
        + _LUA_LEAF_OLD_VERSION
        + "return old_version\nend\n"
        + "local function first_leaf(KEYS, ARGV)\n"
        + _as_a_tables_first_commit(_LUA_LEAF_PAYLOAD_DOCUMENT, _LUA_LEAF_OLD_VERSION)
        + "return new_version, new_val\nend\n"
        + "local function first_leaf_path(KEYS, ARGV)\n"
        + _as_a_tables_first_commit(_LUA_LEAF_PATH_DOCUMENT)
        + "return new_version, new_val\nend\n"
        + _LUA_RECEIPT_HELPERS
        + """
local token = ARGV[4]
if KEYS[5] and redis.call('EXISTS', KEYS[5]) == 1 then
  return {5}
end
if KEYS[4] and redis.call('EXISTS', KEYS[4]) == 1 then
  return {4}
end
local receipt
if KEYS[7] then
  receipt = read_receipt(KEYS[6])
  if receipt and receipt.state == 'published'
     and redis.call('GET', KEYS[7]) == receipt.generation
     and receipt.fingerprint == ARGV[9] and receipt.snapshot_path == ARGV[2] then
    if redis.call('GET', KEYS[3]) == token then
      return {1, receipt.leaf_version, receipt.root_version}
    end
    return {0}
  end
  if not claimed(receipt, KEYS[7], token, ARGV[9]) then
    return {3}
  end
end
if token and token ~= '' then
  if redis.call('GET', KEYS[3]) ~= token then
    return {0}
  end
end
local over_nothing = ARGV[7] == '1'
if over_nothing then
  local cur = redis.call('GET', KEYS[1])
  if cur and cur ~= '' then
    return {2, version_of_leaf(KEYS[1])}
  end
else
  local built_from = ARGV[5]
  if built_from and built_from ~= '' then
    local found = version_of_leaf(KEYS[1])
    if found ~= tonumber(built_from) then
      return {2, found}
    end
  end
end
local leaf_version, leaf_document
if over_nothing then
  if ARGV[6] == '1' then
    leaf_version, leaf_document = first_leaf_path({KEYS[1]}, {ARGV[2], ARGV[3]})
  else
    leaf_version, leaf_document = first_leaf({KEYS[1]}, {ARGV[1], ARGV[2], ARGV[3]})
  end
elseif ARGV[6] == '1' then
  leaf_version, leaf_document = commit_leaf_path({KEYS[1]}, {ARGV[2], ARGV[3]})
else
  leaf_version, leaf_document = commit_leaf({KEYS[1]}, {ARGV[1], ARGV[2], ARGV[3]})
end
local root_version, root_document = bump_root({KEYS[2]}, {ARGV[3], ARGV[8]})
if not root_version then
  return {root_document}
end
-- Remove before publication. Redis does not roll back earlier commands
-- on a script error. Missing evidence can only leave an unknown outcome.
if over_nothing and token ~= '' then
  redis.call('DEL', KEYS[receipt and 8 or 6])
end
if receipt then
  receipt.state = 'published'
  receipt.token = nil
  receipt.snapshot_path = ARGV[2]
  receipt.leaf_version = leaf_version
  receipt.root_version = root_version
  receipt.result_json = ARGV[10]
  local receipt_document = cjson.encode(receipt)
  if receipt.expires_at_ms <= server_time_ms() then
    return {3}
  end
  redis.call('MSET', KEYS[1], leaf_document, KEYS[2], root_document, KEYS[6], receipt_document)
  redis.pcall('PEXPIREAT', KEYS[6], string.format('%.0f', receipt.expires_at_ms))
else
  redis.call('MSET', KEYS[1], leaf_document, KEYS[2], root_document)
end
return {1, leaf_version, root_version}
"""
    )

    # The entry of an empty table, stored only when the table has none.
    #
    # A table made ahead of its first write (``SimpleTable`` by itself; the
    # writer used to make one at every first write, and now creates the table
    # with its commit, see above): an empty snapshot and the entry that names
    # it.  The entry was stored by the leaf script above, which replaces
    # whatever is there.  A writer that had found no entry, lost its lock, and
    # stored its empty one after another writer had created the table and
    # committed to it, put an empty table in place of that commit.  Stored
    # only over nothing, an entry that came in between stands.
    #
    #   KEYS  leaf, root, table deletion intent, lake deletion intent
    #   ARGV  payload JSON, snapshot path, now in ms, lake name
    #   ->    0 stored, -1 existing entry, -2 replica root, -3 / -4 table / lake deletion pending
    _LUA_LEAF_CREATE = (
        _LUA_ROOT_IS_REPLICA
        + "local function commit_leaf(KEYS, ARGV)\n"
        + _LUA_LEAF_PAYLOAD_CAS_SET
        + "\nend\n"
        + """
if KEYS[4] and redis.call('EXISTS', KEYS[4]) == 1 then
  return -4
end
if KEYS[3] and redis.call('EXISTS', KEYS[3]) == 1 then
  return -3
end
local raw_root = redis.call('GET', KEYS[2])
if raw_root then
  local ok, root = pcall(cjson.decode, raw_root)
  if ok and is_replica(root, ARGV[4]) then
    return -2
  end
end
local cur = redis.call('GET', KEYS[1])
if cur and cur ~= '' then
  return -1
end
return commit_leaf({KEYS[1]}, {ARGV[1], ARGV[2], ARGV[3]})
"""
    )

    # The entry of a table made ahead of its first write, removed again.  It
    # was what a writer did when its first write had failed, while it created
    # its table before it wrote; no write calls this now, there being nothing
    # of a failed first write to remove.
    # Only by the writer that holds the table's lock, and only while the entry
    # still names the empty snapshot it was created with: compared and removed
    # in one script, so that neither an entry another writer has since
    # committed nor one created by somebody else is ever removed.
    #
    #   KEYS  leaf, lock
    #   ARGV  lock token, the path of the snapshot the entry was created with
    #   ->    1 removed, 0 left as it is
    _LUA_LEAF_REMOVE_CREATED = """
if ARGV[1] == '' or redis.call('GET', KEYS[2]) ~= ARGV[1] then
  return 0
end
local cur = redis.call('GET', KEYS[1])
if not cur then
  return 0
end
local ok, obj = pcall(cjson.decode, cur)
if not ok or type(obj) ~= 'table' or obj['path'] ~= ARGV[2] then
  return 0
end
redis.call('DEL', KEYS[1])
return 1
"""

    # The same entry, removed by a writer that has given its lock up: one
    # whose commit got no answer releases the lock first, so that a commit
    # still on its way finds the lock gone, and only then learns that nothing
    # was published.  The script above then leaves the entry (the token holds
    # no lock), and the empty table stayed.  Here it is removed while NOBODY
    # holds the table's lock and it still names the snapshot it was created
    # with: no writer is building on it (a writer reads a table's snapshot
    # under the lock, and commits only while it still has it), and a writer
    # that comes later finds no table and creates its own.
    #
    #   KEYS  leaf, lock
    #   ARGV  the path of the snapshot the entry was created with
    #   ->    1 removed, 0 left as it is
    _LUA_LEAF_REMOVE_CREATED_UNLOCKED = """
if redis.call('EXISTS', KEYS[2]) == 1 then
  return 0
end
local cur = redis.call('GET', KEYS[1])
if not cur then
  return 0
end
local ok, obj = pcall(cjson.decode, cur)
if not ok or type(obj) ~= 'table' or obj['path'] ~= ARGV[1] then
  return 0
end
redis.call('DEL', KEYS[1])
return 1
"""

    # ------------- RBAC Lua scripts ------------- #

    _LUA_RBAC_BUMP_META = """
local key = KEYS[1]
local now = ARGV[1]
local v = redis.call('HINCRBY', key, 'version', 1)
redis.call('HSET', key, 'last_updated_ms', now)
return v
"""

    _LUA_RBAC_CREATE_ROLE = """
local role_id = ARGV[1]
local now_ms = ARGV[2]
local role_name = ARGV[3]
local role_type = ARGV[4]
local type_prefix = ARGV[5]
if role_name ~= '' then
    local owner = redis.call('HGET', KEYS[3], role_name)
    if owner and owner ~= role_id then return -2 end
end
if role_type == 'superadmin' then
    for _, owner in ipairs(redis.call('SMEMBERS', KEYS[5])) do
        if owner ~= role_id then return -3 end
    end
end
local old_name = redis.call('HGET', KEYS[1], 'role_name') or ''
local old_type = (redis.call('HGET', KEYS[1], 'role') or ''):lower()
for i = 6, #ARGV, 2 do
    redis.call('HSET', KEYS[1], ARGV[i], ARGV[i + 1])
end
redis.call('SADD', KEYS[2], role_id)
if role_type ~= '' then redis.call('SADD', KEYS[6], role_id) end
if old_type ~= '' and old_type ~= role_type then
    redis.call('SREM', type_prefix .. old_type, role_id)
end
if role_name ~= '' then redis.call('HSET', KEYS[3], role_name, role_id) end
if old_name ~= '' and old_name:lower() ~= role_name then
    if redis.call('HGET', KEYS[3], old_name:lower()) == role_id then
        redis.call('HDEL', KEYS[3], old_name:lower())
    end
end
redis.call('HINCRBY', KEYS[4], 'version', 1)
redis.call('HSET', KEYS[4], 'last_updated_ms', now_ms)
return 1
"""

    _LUA_RBAC_UPDATE_ROLE = """
local role_id = ARGV[1]
local now_ms = ARGV[2]
local type_prefix = ARGV[3]
local new_type = ARGV[4]
local rename = ARGV[5]
local new_name = ARGV[6]
if redis.call('EXISTS', KEYS[1]) == 0 then return 0 end
-- ARGV[7] and ARGV[8]: the hash ('=' before it) and the time of the document
-- the caller built its fields from; ARGV[7] is empty when it built on none.
local modified = redis.call('HGET', KEYS[1], 'modified_ms') or ''
if ARGV[7] ~= '' and (ARGV[7] ~= '=' .. (redis.call('HGET', KEYS[1], 'content_hash') or '')
        or ARGV[8] ~= modified) then return -8 end
-- Two updates never leave the same time behind, so the time tells them apart.
if tonumber(modified) and tonumber(modified) >= tonumber(now_ms) then
    now_ms = string.format('%.0f', tonumber(modified) + 1)
end
local old_type = (redis.call('HGET', KEYS[1], 'role') or ''):lower()
local old_name = redis.call('HGET', KEYS[1], 'role_name') or ''
if old_type ~= 'superadmin' and new_type == 'superadmin' then return -6 end
if old_type == 'superadmin' then
    if new_type ~= '' and new_type ~= old_type then return -4 end
    if rename == '1' and new_name ~= 'superadmin' then return -5 end
    for i = 9, #ARGV, 2 do
        if ARGV[i] == 'enabled' then
            local enabled = ARGV[i + 1]:lower()
            if enabled == 'false' or enabled == '0' or enabled == '' then return -7 end
        end
    end
end
if rename == '1' and new_name ~= '' and new_name ~= old_name:lower() then
    local owner = redis.call('HGET', KEYS[3], new_name)
    if owner and owner ~= role_id then return -2 end
end
for i = 9, #ARGV, 2 do
    redis.call('HSET', KEYS[1], ARGV[i], ARGV[i + 1])
end
redis.call('HSET', KEYS[1], 'modified_ms', now_ms)
if new_type ~= '' and new_type ~= old_type then
    if old_type ~= '' then redis.call('SREM', type_prefix .. old_type, role_id) end
    redis.call('SADD', type_prefix .. new_type, role_id)
end
if rename == '1' then
    if new_name ~= '' then redis.call('HSET', KEYS[3], new_name, role_id) end
    if old_name ~= '' and old_name:lower() ~= new_name then
        if redis.call('HGET', KEYS[3], old_name:lower()) == role_id then
            redis.call('HDEL', KEYS[3], old_name:lower())
        end
    end
end
redis.call('HINCRBY', KEYS[2], 'version', 1)
redis.call('HSET', KEYS[2], 'last_updated_ms', now_ms)
return 1
"""

    _LUA_RBAC_DELETE_ROLE = """
local role_id = ARGV[1]
local now_ms = ARGV[2]
local user_doc_key_prefix = ARGV[3]
local type_prefix = ARGV[4]
if redis.call('EXISTS', KEYS[1]) == 0 then return 0 end
local role_type = (redis.call('HGET', KEYS[1], 'role') or ''):lower()
if role_type == 'superadmin' then return -3 end
local role_name = redis.call('HGET', KEYS[1], 'role_name') or ''
local user_ids = redis.call('SMEMBERS', KEYS[4])
for _, uid in ipairs(user_ids) do
    local ukey = user_doc_key_prefix .. uid
    local roles_json = redis.call('HGET', ukey, 'roles')
    if roles_json then
        local ok, roles = pcall(cjson.decode, roles_json)
        if ok and type(roles) == 'table' then
            local new_roles = {}
            local changed = false
            for _, r in ipairs(roles) do
                if r == role_id then changed = true else new_roles[#new_roles + 1] = r end
            end
            if changed then
                redis.call('HSET', ukey, 'roles', #new_roles == 0 and '[]' or cjson.encode(new_roles))
                redis.call('HSET', ukey, 'modified_ms', now_ms)
            end
        end
    end
end
if role_name ~= '' and redis.call('HGET', KEYS[5], role_name:lower()) == role_id then
    redis.call('HDEL', KEYS[5], role_name:lower())
end
redis.call('DEL', KEYS[1])
redis.call('SREM', KEYS[2], role_id)
if role_type ~= '' then redis.call('SREM', type_prefix .. role_type, role_id) end
redis.call('HINCRBY', KEYS[3], 'version', 1)
redis.call('HSET', KEYS[3], 'last_updated_ms', now_ms)
return 1
"""

    _LUA_RBAC_CREATE_USER = """
local user_id = ARGV[1]
local now_ms = ARGV[2]
local username = ARGV[3]
local owner = redis.call('HGET', KEYS[3], username)
if owner == user_id then return 2 end
if owner then return -2 end
if redis.call('EXISTS', KEYS[1]) == 1 then return -3 end
for i = 4, #ARGV, 2 do
    redis.call('HSET', KEYS[1], ARGV[i], ARGV[i + 1])
end
redis.call('SADD', KEYS[2], user_id)
redis.call('HSET', KEYS[3], username, user_id)
redis.call('HINCRBY', KEYS[4], 'version', 1)
redis.call('HSET', KEYS[4], 'last_updated_ms', now_ms)
return 1
"""

    _LUA_RBAC_UPDATE_USER = """
local user_id = ARGV[1]
local now_ms = ARGV[2]
local rename = ARGV[3]
local new_username = ARGV[4]
if redis.call('EXISTS', KEYS[1]) == 0 then return 0 end
local old_username = redis.call('HGET', KEYS[1], 'username') or ''
if rename == '1' and new_username ~= old_username:lower() then
    local owner = redis.call('HGET', KEYS[2], new_username)
    if owner and owner ~= user_id then return -2 end
end
for i = 5, #ARGV, 2 do
    redis.call('HSET', KEYS[1], ARGV[i], ARGV[i + 1])
end
redis.call('HSET', KEYS[1], 'modified_ms', now_ms)
if rename == '1' then
    redis.call('HSET', KEYS[2], new_username, user_id)
    if old_username ~= '' and old_username:lower() ~= new_username then
        if redis.call('HGET', KEYS[2], old_username:lower()) == user_id then
            redis.call('HDEL', KEYS[2], old_username:lower())
        end
    end
end
redis.call('HINCRBY', KEYS[3], 'version', 1)
redis.call('HSET', KEYS[3], 'last_updated_ms', now_ms)
return 1
"""

    _LUA_RBAC_DELETE_USER = """
local user_id = ARGV[1]
local now_ms = ARGV[2]
if redis.call('EXISTS', KEYS[1]) == 0 then return 0 end
local username = redis.call('HGET', KEYS[1], 'username') or ''
if username:lower() == 'superuser' then return -3 end
if username ~= '' and redis.call('HGET', KEYS[3], username:lower()) == user_id then
    redis.call('HDEL', KEYS[3], username:lower())
end
redis.call('DEL', KEYS[1])
redis.call('SREM', KEYS[2], user_id)
redis.call('HINCRBY', KEYS[4], 'version', 1)
redis.call('HSET', KEYS[4], 'last_updated_ms', now_ms)
return 1
"""

    _LUA_RBAC_REMOVE_ROLE_FROM_USER = """
local role_id = ARGV[1]
local now_ms  = ARGV[2]
local roles_json = redis.call('HGET', KEYS[1], 'roles')
if not roles_json then return 0 end

local ok, roles = pcall(cjson.decode, roles_json)
if not ok or type(roles) ~= 'table' then return 0 end

local new_roles = {}
local changed = false
for _, r in ipairs(roles) do
    if r == role_id then
        changed = true
    else
        new_roles[#new_roles + 1] = r
    end
end
if not changed then return 0 end

redis.call('HSET', KEYS[1], 'roles', #new_roles == 0 and '[]' or cjson.encode(new_roles))
redis.call('HSET', KEYS[1], 'modified_ms', now_ms)
redis.call('HINCRBY', KEYS[2], 'version', 1)
redis.call('HSET', KEYS[2], 'last_updated_ms', now_ms)
return 1
"""

    # Role lists stored as the object ``{}``, which is what Redis's cjson makes
    # of an empty list.  The two scripts above stored it for a user whose last
    # role was taken away, up to 3.5.9; a reader that wants a list refuses it.
    _LUA_RBAC_REPAIR_ROLE_LISTS = """
local repaired = 0
for _, uid in ipairs(redis.call('SMEMBERS', KEYS[1])) do
    local ukey = ARGV[1] .. uid
    if redis.call('HGET', ukey, 'roles') == '{}' then
        redis.call('HSET', ukey, 'roles', '[]')
        repaired = repaired + 1
    end
end
if repaired > 0 then
    redis.call('HINCRBY', KEYS[2], 'version', 1)
    redis.call('HSET', KEYS[2], 'last_updated_ms', ARGV[2])
end
return repaired
"""

    _LUA_RBAC_ADD_ROLE_TO_USER = """
local role_id = ARGV[1]
local now_ms  = ARGV[2]
local roles_json = redis.call('HGET', KEYS[1], 'roles')
if not roles_json then return 0 end

local ok, roles = pcall(cjson.decode, roles_json)
if not ok or type(roles) ~= 'table' then return 0 end

for _, r in ipairs(roles) do
    if r == role_id then return 0 end
end

roles[#roles + 1] = role_id
redis.call('HSET', KEYS[1], 'roles', cjson.encode(roles))
redis.call('HSET', KEYS[1], 'modified_ms', now_ms)
redis.call('HINCRBY', KEYS[2], 'version', 1)
redis.call('HSET', KEYS[2], 'last_updated_ms', now_ms)
return 1
"""

    # What an access check reads, in one round trip instead of five: whether
    # the role store is initialised (the two things RoleManager's constructor
    # asks), the role a name stands for (the name index, then the role's
    # document), and, for a check that has the read-only guard to apply, the
    # lake's root.
    #
    # In Lua rather than a pipeline because the last read depends on the one
    # before it: the document's key holds the id the name index returned.
    # The script only reads.  It is the commands as they were sent one by one,
    # and it decides nothing about access: every value goes back as Redis gave
    # it.
    #
    #   KEYS  role meta, the superadmin type index, role name -> id,
    #         and the root when the root is to be read: a query names three
    #         keys and its read touches no other but the role's document
    #   ARGV  the role name in lower case ('' = no name to look up),
    #         the role document key prefix
    #   ->    {root text or nil, 1 or 0, {superadmin ids}, role id or nil,
    #          {field, value, ...} of the role document}
    #
    # Sent with EVAL_RO, the text itself and not its hash.  Redis then takes
    # it for a read in every respect: it is answered where the five reads are
    # answered (while writes are held back for a failover or a shutdown, on a
    # read-only replica, over the memory limit, for a user whose keys are
    # read-only), whether or not Redis has seen the script before, and a
    # command that writes would be refused inside it.  Sent with EVALSHA it
    # was held back with the writes whenever Redis did not hold the script,
    # and EVAL and EVALSHA are refused to a user whose keys are read-only.
    # EVAL_RO is Redis 7's: see ``_runs_read_only_scripts`` for a server that
    # does not know it.
    #
    # Its text names no command that changes a key, here or in a comment:
    # one hand-written test fake picks the script to emulate by the commands
    # a script's text mentions.
    _LUA_RBAC_ACCESS_READ = """
local meta = redis.call('EXISTS', KEYS[1])
local superadmins = redis.call('SMEMBERS', KEYS[2])
local role_id = false
local role = {}
if ARGV[1] ~= '' then
    role_id = redis.call('HGET', KEYS[3], ARGV[1])
    if role_id and role_id ~= '' then
        role = redis.call('HGETALL', ARGV[2] .. role_id)
    end
end
local root = false
if #KEYS >= 4 then
    root = redis.call('GET', KEYS[4])
end
return {root, meta, superadmins, role_id, role}
"""

    # Asked of every client's Redis: does it run a script sent as a read?
    # One that does answers 1.
    _LUA_READ_ONLY_PROBE = "return 1"

    # ------------- Provider-share Lua scripts ------------- #

    # Delete one indexed share only while its stored bytes equal ARGV[1].
    # KEYS[1] share doc, KEYS[2] share index; ARGV[1] expected document JSON,
    # ARGV[2] share_id.
    # Returns 1 deleted, 0 absent, -2 doc and index disagree (or wrong type),
    # -4 the document changed.
    _LUA_SHARE_DELETE_IF_UNCHANGED = """
local document_type = redis.call('TYPE', KEYS[1])
if type(document_type) == 'table' then document_type = document_type['ok'] end
local index_type = redis.call('TYPE', KEYS[2])
if type(index_type) == 'table' then index_type = index_type['ok'] end
if document_type ~= 'none' and document_type ~= 'string' then return -2 end
if index_type ~= 'none' and index_type ~= 'set' then return -2 end
local indexed = redis.call('SISMEMBER', KEYS[2], ARGV[2])
if document_type == 'none' then
  if indexed == 1 then return -2 end
  return 0
end
if indexed ~= 1 then return -2 end
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return -4 end
redis.call('DEL', KEYS[1])
redis.call('SREM', KEYS[2], ARGV[2])
return 1
"""

    # The next manifest generation for one share token: Redis TIME in ms, or
    # one past the last generation when that is not below it, so values
    # strictly increase even within a millisecond or if the clock steps back.
    # KEYS[1] generation key.
    # Returns the generation, -1 overflow, -2 the stored value is not one.
    _LUA_SHARE_MANIFEST_GENERATION = """
local server_time = redis.call('TIME')
local server_ms = tonumber(server_time[1]) * 1000
    + math.floor(tonumber(server_time[2]) / 1000)
if not server_ms or server_ms <= 0 or server_ms > 9007199254740991 then
  return -1
end
local current = tonumber(redis.call('GET', KEYS[1]) or '0')
if not current or current < 0 or current > 9007199254740991
    or current ~= math.floor(current) then
  return -2
end
local generation = server_ms
if generation <= current then generation = current + 1 end
if generation > 9007199254740991 then return -1 end
redis.call('SET', KEYS[1], string.format('%d', generation))
return generation
"""

    def __init__(self, options: Optional[RedisOptions] = None, *, client: Optional[redis.Redis] = None):
        # *client* is for a caller that has one already (``redis_infra``, whose
        # client may still be waiting for the Sentinels to answer).
        self.r = RedisConnector(options).r if client is None else client

        # Register scripts
        self._leaf_cas_set = self.r.register_script(self._LUA_LEAF_CAS_SET)
        self._leaf_payload_cas_set = self.r.register_script(self._LUA_LEAF_PAYLOAD_CAS_SET)
        self._root_bump = self.r.register_script(self._LUA_ROOT_BUMP)
        self._leaf_commit_fenced = self.r.register_script(self._LUA_LEAF_COMMIT_FENCED)
        self._leaf_create = self.r.register_script(self._LUA_LEAF_CREATE)
        self._leaf_remove_created = self.r.register_script(self._LUA_LEAF_REMOVE_CREATED)
        self._leaf_remove_created_unlocked = self.r.register_script(self._LUA_LEAF_REMOVE_CREATED_UNLOCKED)

        # Distributed locking (delegates to supertable.locking.redis_lock)
        self._locker = RedisLocking(self.r)
        self._acquire_table_lock = self.r.register_script(self._LUA_ACQUIRE_TABLE_LOCK)
        self._store_owned_schema = self.r.register_script(self._LUA_STORE_OWNED_SCHEMA)

        # RBAC Lua scripts
        self._rbac_bump_meta = self.r.register_script(self._LUA_RBAC_BUMP_META)
        self._rbac_update_role = self.r.register_script(self._LUA_RBAC_UPDATE_ROLE)
        self._rbac_delete_role = self.r.register_script(self._LUA_RBAC_DELETE_ROLE)
        self._rbac_remove_role_from_user = self.r.register_script(self._LUA_RBAC_REMOVE_ROLE_FROM_USER)
        self._rbac_repair_role_lists = self.r.register_script(self._LUA_RBAC_REPAIR_ROLE_LISTS)
        self._rbac_add_role_to_user = self.r.register_script(self._LUA_RBAC_ADD_ROLE_TO_USER)

        # Provider-share Lua scripts
        self._share_delete_if_unchanged = self.r.register_script(self._LUA_SHARE_DELETE_IF_UNCHANGED)
        self._share_manifest_generation = self.r.register_script(self._LUA_SHARE_MANIFEST_GENERATION)

    # ------------- Health check -------------

    def ping(self) -> bool:
        """Test Redis connectivity. Returns True if the server responds to PING."""
        try:
            return bool(self.r.ping())
        except redis.RedisError as e:
            logger.debug(f"[redis-catalog] ping failed: {e}")
            return False

    # ------------- Locking -------------

    def acquire_simple_lock(self, org: str, sup: str, simple: str, ttl_s: int = 30, timeout_s: int = 30,
                            *, token: Optional[str] = None, for_write: bool = False) -> Optional[str]:
        """Acquire a lease. Writers check the deletion intents atomically with acquisition."""
        key = RK.lock_leaf(org, sup, simple)
        options = {"ttl_s": ttl_s, "timeout_s": timeout_s}
        if token is not None:
            options["token"] = token
        if not for_write:
            return self._locker.acquire(key, **options)

        keys = [key, RK.meta_namespace_deletion_intent(org, sup), RK.meta_table_deletion_intent(org, sup, simple)]

        leaf = RK.meta_leaf(org, sup, simple)

        def acquire_if_not_deleting(owner, ttl):
            pending = RK.unpublished_first_write(org, leaf, owner)
            reply = self._acquire_table_lock(keys=[*keys, leaf, pending], args=[owner, ttl])
            if reply in (-1, -2):
                raise DeletionInProgressError(org, sup, None if reply == -1 else simple)
            return reply == 1

        return self._locker.acquire(key, try_acquire=acquire_if_not_deleting, **options)

    def verify_simple_lock(self, org: str, sup: str, simple: str, token: str) -> bool:
        """Return True only if *token* still owns this simple table's lock.

        Callers use this to fence a mutation that is about to become visible:
        the heartbeat can lose a lock mid-operation (TTL elapsed while the
        process was stalled, or an operator deleted the key), and without a
        check the holder would publish anyway.
        """
        return self._locker.is_held(RK.lock_leaf(org, sup, simple), token)

    def release_simple_lock(self, org: str, sup: str, simple: str, token: str) -> bool:
        """Compare-and-delete via Lua.

        A storage claim this catalog took for *token* (a mirror step's, a
        drop's) is given up by the same script, in the same round trip: the
        claim never stands once its worker's lock is free.
        """
        key = RK.lock_leaf(org, sup, simple)
        claims = self.__dict__.get("_storage_claims")
        held = claims.pop((org, sup, simple, token), None) if claims else None
        if held is None or held.over:
            return self._locker.release(key, token)
        held.over = True
        return self._locker.release(
            key, token,
            try_release=lambda: self._claim_script(self._LUA_RELEASE_LOCK_AND_CLAIM)(
                keys=[key, RK.meta_storage_workers(org, sup)], args=[token, simple]),
        )


    def acquire_stage_lock(
            self,
            org: str,
            sup: str,
            stage_name: str,
            ttl_s: int = 30,
            timeout_s: int = 30,
    ) -> Optional[str]:
        """Acquire lock for staging/pipe operations:
            supertable:{org}:lakes:{sup}:lock:stage:doc:{stage_name}
        """
        return self._locker.acquire(RK.lock_stage(org, sup, stage_name), ttl_s=ttl_s, timeout_s=timeout_s)





    def ensure_root(self, org: str, sup: str) -> None:
        """Initialize meta:root if missing with version=0."""
        key = RK.meta_root(org, sup)
        try:
            init = {"version": 0, "ts": _now_ms()}
            self.r.set(key, json.dumps(init), nx=True)
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] ensure_root failed: {e}")
            raise

    def root_exists(self, org: str, sup: str) -> bool:
        """Does the ``meta:root`` key exist?  Raises if that cannot be decided.

        The supertable-level twin of :meth:`_leaf_exists_raw`, and wrong for
        the same reason: ``SuperTable.__init__`` reads ``False`` as "bootstrap
        it", so a Redis error used to re-run ``init_super_table`` plus the
        ``RoleManager``/``UserManager`` RBAC scaffolding against a live lake.
        A check that failed is not a negative result.
        """
        try:
            return bool(self.r.exists(RK.meta_root(org, sup)))
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] root_exists error: {e}")
            raise

    def leaf_exists(self, org: str, sup: str, simple: str) -> bool:
        """Check existence of meta:leaf key for a simple table (replica-aware)."""
        info = self._resolve_replica_info(org, sup)
        if info:
            source, allowed = info
            if allowed and simple not in allowed:
                return False
            return self._leaf_exists_raw(org, source, simple)
        return self._leaf_exists_raw(org, sup, simple)

    def _leaf_exists_raw(self, org: str, sup: str, simple: str) -> bool:
        """Does the ``meta:leaf`` key exist?  Raises if that cannot be decided.

        This answers a question whose two outcomes are not symmetric: callers
        act on ``False`` by *creating* the table, so returning ``False`` for a
        Redis error converts "I could not check" into "it does not exist" and
        lets a 0.5 s Sentinel socket timeout bootstrap an empty snapshot over
        a live table — 6 rows to 1, version 3 to 1, and ``write()`` reporting
        success (AUDIT_BUGS C3).  The error propagates instead: a caller that
        cannot reach the catalog must fail, not guess.
        """
        try:
            return bool(self.r.exists(RK.meta_leaf(org, sup, simple)))
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] leaf_exists error: {e}")
            raise

    def get_root(self, org: str, sup: str) -> Optional[Dict]:
        """The ``meta:root`` document, or ``None`` when there is none.

        Raises when Redis cannot answer, as :meth:`root_exists` does: ``None``
        for an error read as "no root", so a replica resolved to its own
        empty leaves and a caller checking the root's flags saw none.
        """
        try:
            raw = self.r.get(RK.meta_root(org, sup))
            return json.loads(raw) if raw else None
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] get_root error: {e}")
            raise

    def _update_json_cas(
            self, key: str, default: Callable[[], Dict[str, Any]], update: Callable,
            attempts: int = 16,
    ):
        """Apply one JSON-document mutation without losing concurrent updates."""
        for attempt in range(attempts):
            try:
                with self.r.pipeline(transaction=True) as pipe:
                    pipe.watch(key)
                    raw = pipe.get(key)
                    document = json.loads(raw) if raw else default()
                    if not isinstance(document, dict):
                        raise ValueError(f"Catalog document {key!r} is not a JSON object")
                    updated, result = update(document)
                    if updated is None:
                        pipe.unwatch()
                        return result
                    pipe.multi()
                    pipe.set(key, json.dumps(updated, default=str))
                    pipe.execute()
                    return result
            except redis.exceptions.WatchError:
                if attempt + 1 < attempts:
                    time.sleep(0.001 * (attempt + 1))
        raise RuntimeError(
            f"Concurrent catalog update for {key!r} did not settle after {attempts} attempts"
        )

    def update_root_flags(self, org: str, sup: str, flags: Dict[str, Any]) -> bool:
        """Merge *flags* into the existing meta:root JSON document.

        Used to set read_only, cloned_from, clone_type, clone_ts without
        disturbing version/ts.  Creates the root if it does not exist.
        Returns ``True``; a Redis error raises rather than returning
        ``False``, which a caller ignoring the result took for success.
        """
        key = RK.meta_root(org, sup)
        def update(document):
            document.update(flags)
            return document, True
        try:
            return self._update_json_cas(
                key, lambda: {"version": 0, "ts": _now_ms()}, update,
            )
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] update_root_flags error: {e}")
            raise

    def find_readonly_clones(self, org: str, source_sup: str) -> List[str]:
        """Return names of supertables that are read-only clones of *source_sup*.

        Each clone is named once: SCAN may return a root twice (see
        :meth:`scan_leaf_keys`), and a repeated root is skipped.  Raises
        ``redis.RedisError`` when a root cannot be read: a clone that is left
        out looks like one that is not there.
        """
        clones: List[str] = []
        seen: Set[str] = set()
        for keys in scan_pages(self.r, RK.meta_root_pattern_for_org(org), 500):
            for k in keys:
                ks = k if isinstance(k, str) else k.decode("utf-8")
                if ks in seen:
                    continue
                seen.add(ks)
                parsed = RK.parse_lake_key(ks)
                if parsed is None:
                    continue
                _, sup_name = parsed
                if sup_name == source_sup:
                    continue
                try:
                    raw = self.r.get(ks)
                    if not raw:
                        continue
                    doc = json.loads(raw)
                    if doc.get("read_only") and doc.get("cloned_from") == source_sup:
                        clones.append(sup_name)
                except redis.RedisError as e:
                    logger.error(f"[redis-catalog] find_readonly_clones error: {e}")
                    raise
                except Exception:
                    continue
        return clones

    def bump_root(self, org: str, sup: str, now_ms: Optional[int] = None) -> int:
        try:
            return int(self._root_bump(keys=[RK.meta_root(org, sup)], args=[int(now_ms or _now_ms())]) or 0)
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] root_bump error: {e}")
            raise

    # ------------- Replica resolution ------------------------------------

    def _resolve_replica_info(self, org: str, sup: str) -> Optional[tuple]:
        """If *sup* is a replica clone, return (source_name, allowed_tables).

        Returns None for non-replicas.  Never follows chains (if source
        is itself a replica, we stop — one level only).
        Single get_root() call — avoids redundant Redis reads.

        A Redis error propagates: read as "not a replica", it sent every leaf
        read, existence check and scan to the replica's own, empty namespace.
        An unreadable root document still reads as a non-replica.
        """
        try:
            return self._replica_info_of(self.get_root(org, sup), sup)
        except redis.RedisError:
            raise
        except Exception:
            pass
        return None

    @staticmethod
    def _replica_info_of(root: Any, sup: str) -> Optional[tuple]:
        """What :meth:`_resolve_replica_info` makes of a root document.

        The decision by itself, for a caller that has the document already
        (:meth:`_replica_info_of_text`).  Raises what the document makes it
        raise (a root that is no object has no ``get``); both callers read
        that as "no replica".
        """
        if root and root.get("clone_type") == "replica":
            source = root.get("cloned_from", "")
            if source and source != sup:
                tables = root.get("replica_tables")
                allowed = tables if isinstance(tables, list) and tables else None
                return (source, allowed)
        return None

    # Keep backward-compatible wrappers for gc.py and other callers
    def _resolve_replica_source(self, org: str, sup: str) -> Optional[str]:
        info = self._resolve_replica_info(org, sup)
        return info[0] if info else None

    # ------------- Leaf access (with replica resolution) ------------------

    def get_leaf(self, org: str, sup: str, simple: str) -> Optional[Dict]:
        info = self._resolve_replica_info(org, sup)
        if info:
            source, allowed = info
            if allowed and simple not in allowed:
                return None
            return self._get_leaf_raw(org, source, simple)
        return self._get_leaf_raw(org, sup, simple)

    def _get_leaf_raw(self, org: str, sup: str, simple: str) -> Optional[Dict]:
        """The ``meta:leaf`` document, or ``None`` when there is none.

        Raises when Redis cannot answer. ``None`` for an error read as a
        table without a snapshot: ``DataReader`` then read the table without
        its deletion vector and share filter, and a garbage collector
        protecting the files snapshots reference left this table's exposed.
        """
        try:
            raw = self.r.get(RK.meta_leaf(org, sup, simple))
            return json.loads(raw) if raw else None
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] get_leaf error: {e}")
            raise

    def reserve_rowids(self, org: str, sup: str, simple: str, count: int) -> int:
        """Atomically reserve ``count`` contiguous ``__rowid__`` values.

        Uses INCRBY on the per-table rowid counter so the reserved block is
        unique within the table even across concurrent writers. Returns the
        first id of the block; the reserved range is
        ``[start, start + count - 1]``. Ids start at 1. Returns 0 for a
        non-positive ``count`` (nothing reserved).
        """
        if count <= 0:
            return 0
        new_val = int(self.r.incrby(RK.meta_rowid_seq(org, sup, simple), count))
        return new_val - count + 1

    def delete_leaf(self, org: str, sup: str, simple: str) -> bool:
        """Delete a leaf pointer (used when unlinking shared tables)."""
        try:
            return bool(self.r.delete(RK.meta_leaf(org, sup, simple)))
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] delete_leaf error: {e}")
            return False

    def set_leaf_path_cas(self, org: str, sup: str, simple: str, path: str, now_ms: Optional[int] = None) -> int:
        try:
            return int(
                self._leaf_cas_set(keys=[RK.meta_leaf(org, sup, simple)], args=[path, int(now_ms or _now_ms())]) or 0
            )
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] leaf_cas_set error: {e}")
            raise

    def set_leaf_payload_cas(
            self,
            org: str,
            sup: str,
            simple: str,
            payload: Dict[str, Any],
            path: str,
            now_ms: Optional[int] = None,
    ) -> int:
        """Atomically write a leaf pointer *and* snapshot payload (so readers avoid storage reads).

        The payload is stored as the JSON text made here; the script puts the
        leaf together around it and does not decode it.  So what a reader finds
        under ``payload`` is the snapshot it was given, value for value.

        A payload holding a number that is not finite (NaN, Infinity) is not
        stored: ``redis.ResponseError`` is raised and the leaf is left as it
        was.  The script raised the same for such a payload when it still
        encoded it, and the writers answer by storing a leaf without payload,
        which readers follow to the snapshot file.  It is raised here because
        the text of such a number is not JSON, and the script would now store
        it as it came.
        """
        try:
            payload_json = self._leaf_payload_text(payload)
        except redis.ResponseError as error:
            logger.error(f"[redis-catalog] leaf_payload_cas_set error: {error}")
            raise

        try:
            return int(
                self._leaf_payload_cas_set(
                    keys=[RK.meta_leaf(org, sup, simple)],
                    args=[payload_json, path, int(now_ms or _now_ms())],
                )
                or 0
            )
        except AttributeError:
            # Backward compatible fallback if script isn't registered for some reason.
            return self.set_leaf_path_cas(org, sup, simple, path, now_ms=now_ms)
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] leaf_payload_cas_set error: {e}")
            raise

    @staticmethod
    def _leaf_payload_text(payload: Any) -> str:
        """The JSON text a leaf payload is stored as.

        Raises ``redis.ResponseError`` for a payload holding a number that is
        not finite, whose text would not be JSON.  Something that cannot be
        serialised at all (a circular reference, an object of no JSON type)
        is an empty payload, as it always was.
        """
        try:
            return json.dumps(payload or {}, allow_nan=False, separators=(",", ":"))
        except ValueError:
            # Either a number that is not finite, or something that cannot be
            # serialised at all (a circular reference), which was stored as an
            # empty payload and still is.
            try:
                json.dumps(payload or {})
            except Exception:
                return "{}"
            raise LeafPayloadNotStorable(
                "leaf payload holds a number that is not finite (NaN or Infinity)"
            )
        except Exception:
            return "{}"

    def commit_leaf_and_bump_root(
            self,
            org: str,
            sup: str,
            simple: str,
            payload: Dict[str, Any],
            path: str,
            now_ms: Optional[int] = None,
            lock_token: Optional[str] = None,
            expected_version: Optional[int] = None,
            path_only: bool = False,
            over_nothing: bool = False,
            receipt: Optional[Tuple[str, str, Any]] = None,
    ) -> Tuple[int, int]:
        """Publish a table's new snapshot in one round trip: lock, leaf, root.

        What ``verify_simple_lock``, ``set_leaf_payload_cas`` and ``bump_root``
        do one after another, done by one script, so that no other writer can
        take the lock and commit between the check and this commit.  The leaf
        and the root stored are the ones those two methods store.

        Returns ``(leaf version, root version)``.

        Raises ``LockLostError``, with nothing written, when *lock_token* no
        longer holds the table's lock: the heartbeat has recorded its loss, or
        the lock key holds something else.  Without a *lock_token* nothing is
        checked.

        Raises ``PermissionError``, with nothing written, for a lake whose
        root says ``read_only`` or that has become a live replica: the access
        check of a write is made before it waits for the lock and builds its
        files, and the flag may have been set since.

        *expected_version* is the version of the entry the snapshot was built
        from (``get_leaf(...)["version"]``).  Raises
        ``SnapshotSupersededError``, with nothing written, when the entry is
        not at that version any more: something was published since the
        snapshot was read.  That includes this very commit, sent a second time
        after the first went through without its answer arriving, so a caller
        told this reads the entry before it concludes that another writer was
        there.  Without an *expected_version* nothing is compared.

        *path_only* stores the entry without the payload, as
        ``set_leaf_path_cas`` does: the way a snapshot is published that the
        entry cannot hold.  *payload* is not looked at then.

        *over_nothing*: the snapshot is the first of a table that does not
        exist, built from no entry.  It is published only where the table
        has no entry, and that publication is what creates the table: the
        entry is stored at version 1, as the first commit to a table has
        always left it.  Raises ``SnapshotSupersededError``, with nothing
        written, when an entry is there (another writer created the table,
        or this very commit went through before and is sent again).
        *expected_version* is not looked at then.

        Raises ``LeafPayloadNotStorable`` (a ``redis.ResponseError``), with
        nothing sent, for a payload holding a number that is not finite, as
        ``set_leaf_payload_cas`` does; any other ``redis.RedisError`` is logged
        and raised.  Everything the script reads it reads before it writes, so
        an error from Redis leaves the leaf and the root as they were.  An
        error of the connection says nothing of the kind: the script may have
        run, and its answer been lost.

        A claimed *receipt* supplies the operation ID, fingerprint and result
        to store atomically with the leaf and root.

        With ``SUPERTABLE_REDIS_WAIT_REPLICAS`` above 0, returns once that many
        replicas have the commit.  Raises ``CommitNotReplicatedError`` when
        they do not confirm it in time: the snapshot is published then.
        """
        lock_key = RK.lock_leaf(org, sup, simple)
        if lock_token and self._locker.is_known_lost(lock_key, lock_token):
            raise LockLostError(org, sup, simple)
        payload_json = "" if path_only else self._leaf_payload_text(payload)
        built_from = "" if expected_version is None or over_nothing else int(expected_version)
        keys = [RK.meta_leaf(org, sup, simple), RK.meta_root(org, sup), lock_key,
                RK.meta_table_deletion_intent(org, sup, simple),
                RK.meta_namespace_deletion_intent(org, sup)]
        args = [payload_json, path, int(now_ms or _now_ms()), lock_token or "",
                built_from, "1" if path_only else "", "1" if over_nothing else "", sup]
        if receipt is not None:
            operation_id, fingerprint, result = receipt
            keys.extend((RK.meta_operation_receipt(org, sup, simple, operation_id),
                         RK.meta_operation_generation(org, sup, simple)))
            args.extend((fingerprint, json.dumps(result, allow_nan=False)))
        if over_nothing and lock_token:
            keys.append(RK.unpublished_first_write(org, keys[0], lock_token))
        replicas, held_by = settings.SUPERTABLE_REDIS_WAIT_REPLICAS, None
        try:
            if replicas > 0:
                reply, held_by = self._commit_and_wait(keys, args, replicas)
            else:
                reply = self._leaf_commit_fenced(keys=keys, args=args)
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] commit_leaf_and_bump_root error: {e}")
            raise
        if isinstance(reply, (list, tuple)) and reply:
            if int(reply[0]) == 1 and len(reply) == 3:
                if replicas > 0 and held_by < replicas:
                    raise CommitNotReplicatedError(org, sup, simple, path, receipt and receipt[0], replicas, held_by)
                return int(reply[1] or 0), int(reply[2] or 0)
            if int(reply[0]) == 0:
                raise LockLostError(org, sup, simple)
            if int(reply[0]) == 2 and len(reply) == 2:
                raise SnapshotSupersededError(
                    org, sup, simple,
                    expected_version=None if over_nothing else expected_version,
                    found_version=int(reply[1]), built_from_no_table=bool(over_nothing),
                )
            if receipt is not None and int(reply[0]) == 3 and len(reply) == 1:
                raise OperationReceiptError("The operation claim expired or was fenced before publication")
            if int(reply[0]) in (4, 5):
                raise DeletionInProgressError(org, sup, simple if int(reply[0]) == 4 else None)
            if int(reply[0]) == 6:
                raise PermissionError("This SuperTable is a live replica. Cannot publish this snapshot.")
            if int(reply[0]) == 7:
                raise PermissionError("This SuperTable was set read-only. Cannot publish this snapshot.")
        raise redis.ResponseError(f"unexpected reply from the commit script: {reply!r}")

    def _commit_and_wait(self, keys, args, replicas: int) -> Tuple[Any, int]:
        """The commit script's reply, and how many replicas hold what it wrote.

        ``WAIT`` speaks of the writes of its own connection, and cannot be
        asked inside a script, so the two are sent together on one.  The wait
        ends well before the client gives up on the connection: it would take
        the commit for one without an answer.
        """
        return self._run_and_wait(
            lambda p: self._leaf_commit_fenced(keys=keys, args=args, client=p), replicas)

    def replicas_in_step(self, org: str, sup: str, simple: str, token: str, replicas: int) -> int:
        """How many replicas hold a commit that an earlier call made; waits for
        *replicas* of them as a commit does.

        ``WAIT`` speaks of the last write of its own connection, and replicas
        take the writes in their order: the table's lock, held with *token*,
        is renewed on it first.
        """
        renewed, held_by = self._run_and_wait(lambda p: self._locker._extend_if_token(
            keys=[RK.lock_leaf(org, sup, simple)], args=[token, 30_000], client=p), replicas)
        return held_by if renewed == 1 else 0

    def _run_and_wait(self, run: Callable, replicas: int) -> Tuple[Any, int]:
        wait_ms = min(settings.SUPERTABLE_REDIS_WAIT_REPLICAS_TIMEOUT_MS,
                      int(settings.SUPERTABLE_REDIS_TIMEOUT * 800))
        with self.r.pipeline(transaction=False) as p:
            run(p)
            p.wait(replicas, max(1, wait_ms))       # 0 would wait for ever
            reply, held_by = p.execute(raise_on_error=False)
        if isinstance(reply, Exception):
            raise reply
        if isinstance(held_by, Exception):
            logger.error(f"[redis-catalog] WAIT for {replicas} replica(s) refused: {held_by}")
            held_by = 0
        return reply, int(held_by)

    @staticmethod
    def _operation_keys(org: str, sup: str, simple: str, operation_id: str) -> list[str]:
        if not isinstance(operation_id, str) or re.fullmatch(r"[a-f0-9]{32}", operation_id) is None:
            raise OperationReceiptError("Expected an operation ID returned by prepare_operation")
        return [
            RK.meta_operation_generation(org, sup, simple),
            RK.meta_operation_receipt(org, sup, simple, operation_id),
            RK.lock_leaf(org, sup, simple),
            RK.meta_table_deletion_intent(org, sup, simple),
            RK.meta_namespace_deletion_intent(org, sup),
        ]

    def prepare_operation(self, org: str, sup: str, simple: str, role: str, kind: str,
                          ttl_seconds: int) -> str:
        operation_id = secrets.token_hex(16)
        generation, receipt, _, table_drop, lake_drop = self._operation_keys(org, sup, simple, operation_id)
        stored = self.r.eval(self._LUA_PREPARE_RECEIPT, 5, generation, receipt, table_drop, lake_drop,
                             RK.meta_root(org, sup), secrets.token_hex(16), role, kind, ttl_seconds * 1000)
        if stored in (-1, -2):
            raise DeletionInProgressError(org, sup, simple if stored == -1 else None)
        if stored != 1:
            raise OperationReceiptError("Could not prepare an operation for the current table incarnation")
        return operation_id

    def claim_operation(self, org: str, sup: str, simple: str, role: str, kind: str,
                        token: str, operation_id: str, fingerprint: str):
        keys = self._operation_keys(org, sup, simple, operation_id)
        reply = self.r.eval(self._LUA_CLAIM_RECEIPT, len(keys), *keys, role, kind, token, fingerprint)
        if reply[0] == 1:
            return None
        if reply[0] == 2:
            return json.loads(reply[1])
        if reply[0] in (-1, -2):
            raise DeletionInProgressError(org, sup, simple if reply[0] == -1 else None)
        reason = reply[1].decode() if isinstance(reply[1], bytes) else reply[1]
        raise OperationReceiptError(reason)

    def get_operation_receipt(self, org: str, sup: str, simple: str, role: str, operation_id: str) -> dict:
        keys = self._operation_keys(org, sup, simple, operation_id)
        reply = self.r.eval(self._LUA_READ_RECEIPT, len(keys), *keys, role)
        if reply[0] == 2:
            raise PermissionError("The operation receipt belongs to another role")
        receipt = json.loads(reply[1]) if reply[0] == 1 else {"state": "unknown"}
        if "result_json" in receipt:
            result = json.loads(receipt.pop("result_json"))
            receipt["result"] = tuple(result) if receipt["kind"] == "write" else result
        receipt["operation_id"] = operation_id
        return receipt

    def complete_no_op(self, org: str, sup: str, simple: str, token: str,
                       operation_id: str, fingerprint: str, result: Any):
        keys = self._operation_keys(org, sup, simple, operation_id)
        reply = self.r.eval(self._LUA_NO_OP_RECEIPT, len(keys), *keys, token, fingerprint,
                            json.dumps(result, allow_nan=False))
        if reply is None:
            raise OperationReceiptError("The operation claim expired or was fenced before completion")
        return json.loads(reply)

    def create_leaf_if_absent(
            self,
            org: str,
            sup: str,
            simple: str,
            payload: Dict[str, Any],
            path: str,
            now_ms: Optional[int] = None,
    ) -> bool:
        """Store a table's first entry, unless the table has one.

        The entry is what ``set_leaf_payload_cas`` stores over nothing
        (version 0).  Returns ``True`` when it was stored and ``False`` when
        an entry was there, which is then left as it is: a table another
        writer created in the meantime, perhaps with rows by now, is not
        replaced by an empty one.  Raises ``redis.RedisError`` when Redis
        could not be asked, and ``LeafPayloadNotStorable`` for a payload the
        entry cannot hold. A live replica root raises ``PermissionError``.
        """
        payload_json = self._leaf_payload_text(payload)
        try:
            stored = self._leaf_create(
                keys=[RK.meta_leaf(org, sup, simple), RK.meta_root(org, sup),
                      RK.meta_table_deletion_intent(org, sup, simple),
                      RK.meta_namespace_deletion_intent(org, sup)],
                args=[payload_json, path, int(now_ms or _now_ms()), sup],
            )
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] create_leaf_if_absent error: {e}")
            raise
        outcome = int(stored if stored is not None else -1)
        if outcome == -2:
            raise ReplicaBootstrapRefused("This SuperTable is a live replica. Cannot create this table.")
        if outcome in (-3, -4):
            raise DeletionInProgressError(org, sup, simple if outcome == -3 else None)
        return outcome >= 0

    def remove_created_leaf(self, org: str, sup: str, simple: str, path: str,
                            lock_token: str) -> bool:
        """Remove the entry of a table made ahead of its first write (an
        empty table, as ``create_leaf_if_absent`` stores one).  No write calls
        it: a first write creates its table with its commit.

        Removed only if *lock_token* holds the table's lock and the entry
        still names *path*, the empty snapshot it was created with; both are
        compared by the script that removes it.  Returns whether it was
        removed.  Raises ``redis.RedisError`` when Redis could not be asked.
        """
        try:
            removed = self._leaf_remove_created(
                keys=[RK.meta_leaf(org, sup, simple), RK.lock_leaf(org, sup, simple)],
                args=[lock_token or "", path],
            )
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] remove_created_leaf error: {e}")
            raise
        return int(removed or 0) == 1

    def remove_created_leaf_once_unlocked(self, org: str, sup: str, simple: str, path: str) -> bool:
        """Remove the entry of a table made ahead of its first write, for a
        caller that holds no lock: only while nobody holds the table's lock and the
        entry still names *path*, the empty snapshot it was created with.
        Returns whether it was removed.  Raises ``redis.RedisError`` when
        Redis could not be asked.
        """
        try:
            removed = self._leaf_remove_created_unlocked(
                keys=[RK.meta_leaf(org, sup, simple), RK.lock_leaf(org, sup, simple)],
                args=[path],
            )
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] remove_created_leaf_once_unlocked error: {e}")
            raise
        return int(removed or 0) == 1

    def get_own_leaf(self, org: str, sup: str, simple: str) -> Optional[Dict]:
        """The entry of *simple* in this lake's own namespace, or ``None``.

        ``get_leaf`` follows a replica to its source.  A commit writes the
        lake's own entry, so a writer asking what its commit left there asks
        this.  Raises when Redis cannot answer.
        """
        return self._get_leaf_raw(org, sup, simple)

    def first_write_pending(self, org: str, sup: str, simple: str, token: str) -> bool:
        """A committed first write clears its own record in the commit script."""
        leaf = RK.meta_leaf(org, sup, simple)
        pending, owner, entry, lake_drop, table_drop = self.r.mget(
            RK.unpublished_first_write(org, leaf, token), RK.lock_leaf(org, sup, simple), leaf,
            RK.meta_namespace_deletion_intent(org, sup), RK.meta_table_deletion_intent(org, sup, simple))
        # During namespace deletion the leaf can disappear before its lock.
        # If the record expired, require a lease that still excludes drops.
        return pending in ("1", b"1") or (
            owner in (token, token.encode()) and entry is None and lake_drop is None and table_drop is None)

    def dropped_at(self, org: str, sup: str, simple: str, path: str) -> bool:
        """Did a recent drop remove this exact entry?"""
        removed = self.r.get(RK.retired_leaf(org, RK.meta_leaf(org, sup, simple)))
        return removed in (path, path.encode())

    def give_up_simple_lock(self, org: str, sup: str, simple: str, token: str) -> bool:
        """Release the table lock, and say so only when Redis has done it.

        ``release_simple_lock`` answers ``False`` both for a lock that was not
        this token's and for a Redis that could not be reached.  A writer that
        gives up a commit whose answer never came needs to tell the two apart:
        once Redis has run the release, a commit of that writer's still on its
        way finds the lock gone and writes nothing, so the entry read after
        that is the outcome.  Returns whether the lock was this token's;
        raises ``redis.RedisError`` when Redis could not be asked.
        """
        return self._locker.release(RK.lock_leaf(org, sup, simple), token, strict=True)

    # ------------- Mirror formats (Redis-backed) -------------

    def get_parquet_manifest(self, org: str, sup: str, simple: str) -> Optional[Dict]:
        pointer, table_drop, lake_drop = self.r.mget(
            RK.meta_parquet_manifest(org, sup, simple),
            RK.meta_table_deletion_intent(org, sup, simple),
            RK.meta_namespace_deletion_intent(org, sup),
        )
        return json.loads(pointer) if pointer and not (table_drop or lake_drop) else None

    def publish_parquet_manifest(self, org: str, sup: str, simple: str, token: str,
                                 snapshot_path: str, generation: str, pointer: dict) -> bool:
        """Publish the complete generation under the current native snapshot fence."""
        script = """
local published = redis.call('GET', KEYS[5])
if published then
  return published == ARGV[3] and 1 or 0
end
if redis.call('GET', KEYS[1]) ~= ARGV[1] or redis.call('EXISTS', KEYS[6], KEYS[7]) ~= 0 then
  return 0
end
local leaf = redis.call('GET', KEYS[2])
local ok, snapshot = pcall(cjson.decode, leaf or '')
if not ok or type(snapshot) ~= 'table' or snapshot['path'] ~= ARGV[2]
   or snapshot['version'] ~= tonumber(ARGV[4]) then
  return 0
end
local ok, config = pcall(cjson.decode, redis.call('GET', KEYS[3]) or '')
if not ok or type(config) ~= 'table' or type(config['formats']) ~= 'table' then
  return 0
end
for _, format in ipairs(config['formats']) do
  if format == 'PARQUET_MANIFEST' then
    local now = tonumber(redis.call('TIME')[1])
    local ttl = tonumber(ARGV[5])
    redis.call('ZREMRANGEBYSCORE', KEYS[8], '-inf', now)
    redis.call('ZADD', KEYS[8], now + ttl + 1, KEYS[5])
    redis.call('EXPIRE', KEYS[8], ttl + 1)
    redis.call('MSET', KEYS[4], ARGV[3], KEYS[5], ARGV[3])
    redis.call('EXPIRE', KEYS[5], ttl)
    return 1
  end
end
return 0
"""
        generation_key = RK.meta_parquet_generation(org, sup, simple, generation)
        encoded = json.dumps(pointer, sort_keys=True)
        try:
            reply = self.r.eval(
                script, 8, RK.lock_leaf(org, sup, simple), RK.meta_leaf(org, sup, simple),
                RK.meta_mirrors(org, sup), RK.meta_parquet_manifest(org, sup, simple), generation_key,
                RK.meta_table_deletion_intent(org, sup, simple), RK.meta_namespace_deletion_intent(org, sup),
                RK.meta_parquet_generation_index(org, sup, simple),
                token, snapshot_path, encoded, pointer["leaf_version"], 24 * 60 * 60,
            )
        except (redis.ConnectionError, redis.TimeoutError):
            published = self.r.get(generation_key)
            if published in (encoded, encoded.encode()):
                return True
            raise
        return int(reply) == 1

    def get_mirrors(self, org: str, sup: str) -> List[str]:
        """Read enabled formats. A Redis failure is distinct from an empty list."""
        raw = self.r.get(RK.meta_mirrors(org, sup))
        try:
            return self._mirrors_from_raw(raw)
        except (ValueError, TypeError, AttributeError):
            return []

    @staticmethod
    def _mirrors_from_raw(raw: Any) -> List[str]:
        """The enabled formats in the value of the ``meta:mirrors`` key.

        What ``get_mirrors`` makes of the value it reads; raises what parsing
        it raises, which both callers answer with "no formats".
        """
        if not raw:
            return []
        obj = json.loads(raw)
        formats = obj.get("formats", [])
        seen = set()
        out: List[str] = []
        for f in (formats or []):
            fu = str(f).upper()
            if fu in ("DELTA", "ICEBERG", "PARQUET", "PARQUET_MANIFEST") and fu not in seen:
                seen.add(fu)
                out.append(fu)
        return out

    def store_schema_and_read_mirrors(
            self, org: str, sup: str, simple: str, schema_json: str, *, lock_token: Optional[str] = None,
    ) -> List[str]:
        """What a write does in Redis once its commit is in, in one round trip.

        Writers pass their lease to keep delayed bookkeeping out of a lake
        or table that has been dropped and recreated. Direct catalog callers
        can still use the unfenced pipeline.  Where a mirror is on, the
        writer's script also claims the table's storage for the mirror step
        that follows (see :meth:`mirror_storage_write`).
        """
        if lock_token is not None:
            keys = [*self._output_fence_keys(org, sup, simple), RK.schema(org, sup, simple),
                    RK.meta_table_names(org, sup), RK.meta_mirrors(org, sup),
                    RK.meta_output_repair_current(org, sup, simple)]
            if (org, sup) not in _UNMIRRORED_LAKES:
                sent = _claim_now()
                _, raw, claimed, recorded = self._checked_output_reply(
                    org, sup, simple, self._claim_script(self._LUA_STORE_OWNED_SCHEMA_AND_CLAIM)(
                        keys=[*keys, RK.meta_storage_workers(org, sup)],
                        args=[lock_token, schema_json, simple, self._STORAGE_CLAIM_MS]),
                )
                if int(claimed or 0) > 0:
                    self._storage_claim_given(org, sup, simple, lock_token, int(claimed), sent)
            else:
                _, raw, recorded = self._checked_output_reply(
                    org, sup, simple, self._store_owned_schema(keys=keys, args=[lock_token, schema_json, simple]),
                )
            self.__dict__.setdefault("_outputs_on_record", {})[(org, sup, simple)] = bool(recorded)
        else:
            with self.r.pipeline(transaction=False) as pipe:
                pipe.set(RK.schema(org, sup, simple), schema_json)
                pipe.sadd(RK.meta_table_names(org, sup), simple)
                pipe.get(RK.meta_mirrors(org, sup))
                stored, added, raw = pipe.execute(raise_on_error=False)
            for outcome in (stored, added, raw):
                if isinstance(outcome, Exception):
                    raise outcome
        try:
            # Anything else that is no readable value ends here too.
            formats = self._mirrors_from_raw(raw)
        except (ValueError, TypeError, AttributeError):
            formats = []
        (_UNMIRRORED_LAKES.discard if formats else _UNMIRRORED_LAKES.add)((org, sup))
        return formats

    def output_failure_on_record(self, org: str, sup: str, simple: str) -> bool:
        """Whether the table had a failure of its outputs on record when its
        writer last stored its schema (:meth:`store_schema_and_read_mirrors`,
        which asks in its own round trip).  True where that was not asked:
        the caller then clears what may be there.  An answer is given once."""
        return self.__dict__.get("_outputs_on_record", {}).pop((org, sup, simple), True)

    def set_mirrors(self, org: str, sup: str, formats: List[str], now_ms: Optional[int] = None) -> List[str]:
        """Atomically set enabled mirror formats."""
        seen = set()
        ordered: List[str] = []
        for f in formats or []:
            fu = str(getattr(f, "value", f)).upper()
            if fu in ("DELTA", "ICEBERG", "PARQUET", "PARQUET_MANIFEST") and fu not in seen:
                seen.add(fu)
                ordered.append(fu)
        try:
            payload = {"formats": ordered, "ts": int(now_ms or _now_ms())}
            self.r.set(RK.meta_mirrors(org, sup), json.dumps(payload))
            return ordered
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] set_mirrors error: {e}")
            raise

    def enable_mirror(self, org: str, sup: str, fmt: str) -> List[str]:
        fu = str(getattr(fmt, "value", fmt)).upper()
        if fu not in ("DELTA", "ICEBERG", "PARQUET", "PARQUET_MANIFEST"):
            return self.get_mirrors(org, sup)

        def update(document):
            current = self._mirrors_from_raw(json.dumps(document))
            if fu in current:
                return None, current
            current.append(fu)
            return {"formats": current, "ts": _now_ms()}, current

        return self._update_json_cas(
            RK.meta_mirrors(org, sup), dict, update,
        )

    def disable_mirror(self, org: str, sup: str, fmt: str) -> List[str]:
        fu = str(getattr(fmt, "value", fmt)).upper()

        def update(document):
            current = self._mirrors_from_raw(json.dumps(document))
            remaining = [item for item in current if item != fu]
            if remaining == current:
                return None, current
            return {"formats": remaining, "ts": _now_ms()}, remaining

        return self._update_json_cas(
            RK.meta_mirrors(org, sup), dict, update,
        )

    # ------------- User and Role Management (RBAC, UUID-based) ------------- #

    @staticmethod
    def _decode_member(m) -> str:
        return m if isinstance(m, str) else m.decode("utf-8")

    @staticmethod
    def _role_list(raw: Any) -> List[Any]:
        """A user's stored role list; empty for what is none (see :meth:`rbac_repair_role_lists`)."""
        try:
            roles = json.loads(raw)
        except (json.JSONDecodeError, TypeError):
            return []
        return roles if isinstance(roles, list) else []

    def get_users(self, org: str, sup: str) -> List[Dict[str, Any]]:
        """Get all users for organization (pipeline batch, not N+1 reads)."""
        users: List[Dict[str, Any]] = []
        try:
            members = self.r.smembers(RK.rbac_user_index(org, sup))
            if not members:
                return users
            uids = [self._decode_member(m) for m in members]
            # Pipeline: batch HGETALL for all user docs
            with self.r.pipeline() as pipe:
                for uid in uids:
                    pipe.hgetall(RK.rbac_user_doc(org, sup, uid))
                results = pipe.execute()
            for uid, raw in zip(uids, results):
                if raw:
                    data: Dict[str, Any] = dict(raw)
                    data.setdefault("user_id", uid)
                    if "roles" in data:
                        data["roles"] = self._role_list(data["roles"])
                    users.append(data)
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] get_users error: {e}")
        return users

    def get_roles(self, org: str, sup: str) -> List[Dict[str, Any]]:
        """Get all roles for organization (pipeline batch, not N+1 reads)."""
        roles: List[Dict[str, Any]] = []
        try:
            members = self.r.smembers(RK.rbac_role_index(org, sup))
            if not members:
                return roles
            rids = [self._decode_member(m) for m in members]
            # Pipeline: batch HGETALL for all role docs
            with self.r.pipeline() as pipe:
                for rid in rids:
                    pipe.hgetall(RK.rbac_role_doc(org, sup, rid))
                results = pipe.execute()
            for rid, raw in zip(rids, results):
                if raw:
                    data: Dict[str, Any] = dict(raw)
                    data.setdefault("role_id", rid)
                    for field in ("tables", "columns", "filters"):
                        if field in data:
                            try:
                                data[field] = json.loads(data[field])
                            except (json.JSONDecodeError, TypeError):
                                pass
                    roles.append(data)
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] get_roles error: {e}")
        return roles

    def get_role_details(self, org: str, sup: str, role_id: str) -> Optional[Dict[str, Any]]:
        """Get detailed role information by role_id."""
        try:
            raw = self.r.hgetall(RK.rbac_role_doc(org, sup, role_id))
            return self._role_from_hash(raw, role_id)
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] get_role_details error: {e}")
            raise _role_error(e) from None

    @staticmethod
    def _role_from_hash(raw: Any, role_id: str) -> Optional[Dict[str, Any]]:
        """The role document in the hash read for *role_id*; ``None`` for no hash.

        What ``get_role_details`` makes of the hash it reads, for the other
        reader of a role's hash (``rbac_access_read``).
        """
        if not raw:
            return None
        data: Dict[str, Any] = dict(raw)
        data.setdefault("role_id", role_id)
        for field in ("tables", "columns", "filters"):
            if field in data:
                try:
                    data[field] = json.loads(data[field])
                except (json.JSONDecodeError, TypeError):
                    pass
        return data

    def get_user_details(self, org: str, sup: str, user_id: str) -> Optional[Dict[str, Any]]:
        """Get detailed user information by user_id."""
        try:
            raw = self.r.hgetall(RK.rbac_user_doc(org, sup, user_id))
            if not raw:
                return None
            data: Dict[str, Any] = dict(raw)
            data.setdefault("user_id", user_id)
            if "roles" in data:
                data["roles"] = self._role_list(data["roles"])
            return data
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] get_user_details error: {e}")
        return None

    # ------------- RBAC write operations ------------- #

    @staticmethod
    def _rbac_serialize(value: Any) -> str:
        """Convert a Python value to a Redis-safe string for RBAC storage."""
        if isinstance(value, (list, dict)):
            return json.dumps(value)
        if isinstance(value, bool):
            return str(value).lower()
        return str(value)

    def _rbac_bump(self, meta_key: str) -> int:
        """Atomically increment version and update timestamp on an RBAC meta key."""
        return int(self._rbac_bump_meta(keys=[meta_key], args=[str(_now_ms())]) or 0)

    # -- Role meta init --

    def rbac_init_role_meta(self, org: str, sup: str) -> None:
        """Ensure the RBAC role meta HASH exists. Idempotent."""
        key = RK.rbac_role_meta(org, sup)
        if not self.r.exists(key):
            self.r.hset(key, mapping={
                "version": "0",
                "last_updated_ms": str(_now_ms()),
                "initialized": "true",
            })

    # -- Role CRUD --

    def _role_type_of(self, org: str, sup: str, role_id: str) -> str:
        """The stored type of a role, or ``""`` if it has none/does not exist."""
        raw = self.r.hget(RK.rbac_role_doc(org, sup, role_id), "role")
        if isinstance(raw, bytes):
            raw = raw.decode("utf-8")
        return str(raw or "").strip().lower()

    def rbac_create_role(self, org: str, sup: str, role_id: str, role_data: Dict[str, Any]) -> None:
        """Persist a new role document and update indexes.

        Validates ``role_name`` against :data:`SAFE_ROLE_NAME_RE` before
        writing — direct callers (tests, admin scripts, migrations) can't
        bypass the rule by skipping ``RoleManager.create_role``.

        Refuses a second role of type ``superadmin``. Bootstrap works because
        none exists yet; everything after it is refused. Without this,
        ``create_role(..., allow_reserved=True)`` — a *public* parameter whose
        docstring merely asked callers not to use it — planted a permanent
        backdoor: a second superadmin role that the immutability rules then
        made undeletable and undemotable by anyone, including the real
        superadmin. It also broke the ``ids[0]`` assumption in
        :meth:`rbac_get_superadmin_role_id`, since a Redis SET is unordered.
        """
        validate_role_name(role_data.get("role_name", ""))

        if str(role_data.get("role") or "").strip().lower() == RESERVED_ROLE_TYPE:
            existing = self.rbac_get_superadmin_role_id(org, sup)
            if existing and existing != role_id:
                raise ValueError(
                    f"A {RESERVED_ROLE_TYPE!r} role already exists ({existing}). "
                    f"There is exactly one per SuperTable and it is created at "
                    f"initialisation."
                )
        role_type = str(role_data.get("role") or "").strip().lower()
        role_name = str(role_data.get("role_name") or "")
        role_data = dict(role_data)
        if "role" in role_data:
            role_data["role"] = role_type
        args: List[str] = [
            role_id,
            str(_now_ms()),
            role_name.lower(),
            role_type,
            RK.rbac_role_type_index_prefix(org, sup),
        ]
        for field, value in role_data.items():
            args.extend((str(field), self._rbac_serialize(value)))
        result = self._claim_script(self._LUA_RBAC_CREATE_ROLE)(
            keys=[
                RK.rbac_role_doc(org, sup, role_id),
                RK.rbac_role_index(org, sup),
                RK.rbac_rolename_to_id(org, sup),
                RK.rbac_role_meta(org, sup),
                RK.rbac_role_type_index(org, sup, RESERVED_ROLE_TYPE),
                RK.rbac_role_type_index(org, sup, role_type or "unknown"),
            ],
            args=args,
        )
        if result == -2:
            raise ValueError(f"Role name {role_name!r} is already taken")
        if result == -3:
            raise ValueError(f"A {RESERVED_ROLE_TYPE!r} role already exists")
        if result != 1:
            raise redis.ResponseError(f"Unexpected role-create reply: {result!r}")

    def rbac_update_role(self, org: str, sup: str, role_id: str, fields: Dict[str, Any],
                         built_from: Optional[Dict[str, Any]] = None) -> None:
        """Update specific fields of an existing role in-place.

        *built_from*: the role as the caller read it, when *fields* depend on
        it.  Nothing is written and :class:`RoleChangedError` is raised when
        the stored role has been updated since.

        Validates ``role_name`` (when the update touches it) so direct
        callers can't introduce unsafe names via a partial update either.

        When the update changes ``role``, the role is moved between the
        per-type index sets in the same atomic step. It previously was not:
        this method only rewrote the document, while ``rbac_create_role``
        adds to the index and ``rbac_delete_role`` removes from it. So a
        ``reader`` promoted to ``writer`` stayed listed under ``reader``, and
        ``rbac_get_role_ids_by_type`` answered from an index that no longer
        described the documents — it would both omit the role from its real
        type and report it under its old one.
        """
        if "role_name" in fields:
            validate_role_name(fields.get("role_name", ""))

        # Superadmin invariants, enforced at the write path rather than only
        # in RoleManager — see RESERVED_ROLE_TYPE for why.
        current_type = self._role_type_of(org, sup, role_id)
        requested_type = (
            str(fields.get("role") or "").strip().lower()
            if "role" in fields else None
        )

        if requested_type == RESERVED_ROLE_TYPE and current_type != RESERVED_ROLE_TYPE:
            raise ValueError(
                f"Role type {RESERVED_ROLE_TYPE!r} is reserved and cannot be "
                f"promoted to; it is created once at initialisation."
            )

        if current_type == RESERVED_ROLE_TYPE:
            if requested_type is not None and requested_type != RESERVED_ROLE_TYPE:
                raise ValueError(
                    "The superadmin role's type cannot be changed. Changing it "
                    "first is what made 'cannot be deleted' bypassable."
                )
            if "role_name" in fields:
                # Renaming it orphans every caller that addresses it by name —
                # the docs, the demo scripts and the package docstring all
                # pass role_name="superadmin" — and no replacement can be
                # created, because the name is reserved and the type is
                # already taken.
                new_name = str(fields.get("role_name") or "").strip().lower()
                if new_name != RESERVED_ROLE_TYPE:
                    raise ValueError(
                        "The superadmin role cannot be renamed: it is "
                        "addressed by name throughout, and no replacement "
                        "could be created to take its place."
                    )
            if "enabled" in fields and not _as_bool(fields["enabled"]):
                # _resolve_role denies a disabled role everywhere, including
                # inside the RBAC gate that would be needed to re-enable it.
                # Disabling the superadmin role bricked the lake with no
                # recovery path through any gated API — and so was a strictly
                # better version of the delete this class already refuses.
                raise ValueError(
                    "The superadmin role cannot be disabled: it is the only "
                    "role able to restore access, and a disabled role is "
                    "refused by the very check needed to re-enable it."
                )

        new_type = ""
        if "role" in fields:
            new_type = str(fields.get("role") or "").strip()
            # The type becomes part of a key name assembled inside Lua, which
            # cannot run _safe(). Restricting it to the known RoleType values
            # is stricter than _safe would be and rejects anything that could
            # reshape the key.
            #
            # The empty string is rejected too, not treated as "no change".
            # An update that says ``{"role": ""}`` is asking to blank the
            # type: the document would be written with no role — which
            # ``access_control`` reads as a denial — while the index kept
            # pointing at the old type, breaking the very agreement this
            # method exists to maintain. A caller that does not mean to
            # change the type omits the key.
            if new_type not in _VALID_ROLE_TYPES:
                raise ValueError(
                    f"Unknown role type {new_type!r}; expected one of "
                    f"{sorted(_VALID_ROLE_TYPES)}"
                )

        args: List[str] = [
            role_id,
            str(_now_ms()),
            RK.rbac_role_type_index_prefix(org, sup),
            new_type,
            "1" if "role_name" in fields else "0",
            str(fields.get("role_name") or "").lower(),
            "" if built_from is None else f"={built_from.get('content_hash') or ''}",
            "" if built_from is None else str(built_from.get("modified_ms") or ""),
        ]
        for field, value in fields.items():
            args.append(str(field))
            args.append(self._rbac_serialize(value))

        result = self._claim_script(self._LUA_RBAC_UPDATE_ROLE)(
            keys=[
                RK.rbac_role_doc(org, sup, role_id),
                RK.rbac_role_meta(org, sup),
                RK.rbac_rolename_to_id(org, sup),
            ],
            args=args,
        )
        if result == -2:
            raise ValueError(f"Role name {fields.get('role_name')!r} is already taken")
        if result == -4:
            raise ValueError("The superadmin role's type cannot be changed")
        if result == -5:
            raise ValueError("The superadmin role cannot be renamed")
        if result == -6:
            raise ValueError(f"Role type {RESERVED_ROLE_TYPE!r} is reserved")
        if result == -7:
            raise ValueError("The superadmin role cannot be disabled")
        if result == -8:
            raise RoleChangedError(
                f"Role {role_id} was changed by somebody else at the same moment. "
                f"Nothing was written; read the role and update it again."
            )
        if result == 0:
            raise ValueError(f"Role {role_id} does not exist")
        if result != 1:
            raise redis.ResponseError(f"Unexpected role-update reply: {result!r}")

    def rbac_delete_role(self, org: str, sup: str, role_id: str) -> bool:
        """Atomically delete a role, strip from users, and clean name→id mapping.

        Refuses to delete the ``superadmin`` role. ``RoleManager.delete_role``
        already did, but this is the write path a direct caller reaches, and
        the manager's check was skippable by importing the catalog.
        """
        result = self._claim_script(self._LUA_RBAC_DELETE_ROLE)(
            keys=[
                RK.rbac_role_doc(org, sup, role_id),
                RK.rbac_role_index(org, sup),
                RK.rbac_role_meta(org, sup),
                RK.rbac_user_index(org, sup),
                RK.rbac_rolename_to_id(org, sup),
            ],
            args=[
                role_id,
                str(_now_ms()),
                RK.rbac_user_doc_prefix(org, sup),
                RK.rbac_role_type_index_prefix(org, sup),
            ],
        )
        if result == -3:
            raise ValueError("The superadmin role cannot be deleted.")
        if result in (0, 1):
            return result == 1
        raise redis.ResponseError(f"Unexpected role-delete reply: {result!r}")

    def rbac_role_exists(self, org: str, sup: str, role_id: str) -> bool:
        return bool(self.r.exists(RK.rbac_role_doc(org, sup, role_id)))


    def rbac_get_role_ids_by_type(self, org: str, sup: str, role_type: str) -> List[str]:
        """Return role_ids belonging to a specific role type."""
        members = self.r.smembers(RK.rbac_role_type_index(org, sup, role_type))
        return [self._decode_member(m) for m in (members or [])]

    def rbac_get_superadmin_role_id(self, org: str, sup: str) -> Optional[str]:
        """Return the first superadmin role_id, or None."""
        ids = self.rbac_get_role_ids_by_type(org, sup, "superadmin")
        return ids[0] if ids else None

    def rbac_get_role_id_by_name(self, org: str, sup: str, role_name: str) -> Optional[str]:
        """Look up a role_id from a role_name (case-insensitive).

        A missing / non-string role_name resolves to "no such role" rather than
        raising AttributeError out of the access check, so callers guarding on
        PermissionError see the denial they expect.
        """
        if not isinstance(role_name, str) or not role_name:
            return None
        val = self.r.hget(RK.rbac_rolename_to_id(org, sup), role_name.lower())
        if val is None:
            return None
        return self._decode_member(val)

    def rbac_access_read(
            self, org: str, sup: str, role_name: Any, with_root: bool = True,
    ) -> Tuple[Optional[str], bool, List[str], Dict[str, Any]]:
        """What an access check reads from Redis, in one round trip.

        Five reads that were five round trips: the lake's root (the read-only
        guard), the role store's meta key and its superadmin index (the two
        things ``RoleManager`` asks when it is constructed), and the role
        *role_name* stands for (the name index, then the role's document).
        One script reads the five, so they are also read at one moment.

        Without *with_root* the root is neither read nor named, and comes back
        as ``None``: the four reads of the role, for a check that has no
        read-only guard to apply (a query).

        Returns ``(root, role_meta_exists, superadmin_role_ids, role)``:

        * ``root`` is the text stored at ``meta:root``, ``None`` for no root.
          It is not parsed here: what an unreadable root means is the
          caller's to decide (``get_root`` parses, and raises).
        * ``role_meta_exists`` is what ``r.exists(rbac_role_meta)`` answers,
          and ``superadmin_role_ids`` every id the superadmin index lists,
          as ``rbac_get_role_ids_by_type`` returns them, in the order Redis
          gave them.  ``rbac_get_superadmin_role_id`` answers with the first
          of them, in an order a set does not define.
        * ``role`` is what ``get_role_details`` returns for the id
          ``rbac_get_role_id_by_name`` resolves *role_name* to, and ``{}``
          when the name resolves to no id or the id has no document: what
          ``RoleManager.get_role_by_name`` returns.

        Raises ``redis.RedisError`` when Redis cannot answer (logged) or
        answers with anything but those five values, and ``ValueError`` for a
        stored role id that is no key segment, as ``get_role_details`` does.
        Nothing is written, whatever happens.

        Raises ``NotImplementedError``, with nothing sent and nothing logged,
        where this read does not stand for the reads it replaces:

        * on a subclass, or when one of those reads has been replaced on the
          class or on this object (``_reads_are_its_own``): it stands for
          five reads of this class as this class defines them, and whoever
          changed one of them is asked the changed one;
        * on a Redis that does not run a script sent as a read (Redis before
          7, some stand-ins for Redis, a user that may not run scripts): see
          ``_runs_read_only_scripts``.
        """
        if not self._reads_are_its_own():
            raise NotImplementedError(
                "rbac_access_read stands for five reads of RedisCatalog as it defines them; "
                "a subclass, or a catalog with one of them replaced, makes those reads itself"
            )
        name = role_name.lower() if isinstance(role_name, str) and role_name else ""
        keys = [
            RK.rbac_role_meta(org, sup),
            RK.rbac_role_type_index(org, sup, "superadmin"),
            RK.rbac_rolename_to_id(org, sup),
        ]
        if with_root:
            keys.append(RK.meta_root(org, sup))
        doc_prefix = RK.rbac_role_doc_prefix(org, sup)
        try:
            if not self._runs_read_only_scripts():
                raise NotImplementedError(
                    "rbac_access_read is a script sent as a read (EVAL_RO), which this Redis "
                    "does not run; it is asked the five reads instead"
                )
            reply = self.r.eval_ro(self._LUA_RBAC_ACCESS_READ, len(keys), *keys, name, doc_prefix)
        except redis.ResponseError as e:
            # Redis answered, and would not run this read.  A key that holds
            # another kind of value is that lake's matter (WRONGTYPE: Redis 7
            # begins the refusal with the word, a stand-in may wrap it).
            # Anything else is this Redis's (a user that may not touch a key
            # the script names or builds, a server that runs "return 1" and
            # not this): it is not sent the read again for a minute, and is
            # then asked afresh.
            if "WRONGTYPE" not in str(e):
                self._does_not_run_read_only_scripts_for_now()
            logger.error(f"[redis-catalog] rbac_access_read error: {e}")
            raise
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] rbac_access_read error: {e}")
            raise

        # Five values of these kinds, or it is not this script that answered
        # (a test double, a Redis stand-in that does not run it).
        well_formed = isinstance(reply, (list, tuple)) and len(reply) == 5
        if well_formed:
            root, meta, superadmins, role_id, fields = reply
            # What is not there comes back as nothing, or as false to a
            # client that speaks the newer protocol.
            root = None if root is False else root
            role_id = None if role_id is False else role_id
            well_formed = (
                (root is None or isinstance(root, str))
                and isinstance(meta, int) and not isinstance(meta, bool)
                and isinstance(superadmins, (list, tuple))
                and all(isinstance(member, str) for member in superadmins)
                and (role_id is None or isinstance(role_id, str))
                and isinstance(fields, (list, tuple))
                and len(fields) % 2 == 0
                and all(isinstance(text, str) for text in fields)
            )
        if not well_formed:
            raise redis.ResponseError(
                f"unexpected reply from the access-read script: a {type(reply).__name__}"
            )

        superadmin_role_ids = [self._decode_member(member) for member in superadmins]

        role: Dict[str, Any] = {}
        if role_id:
            # The id was appended to a prefix inside the script.  It goes
            # through the key constructor here, which raises for an id that
            # is no key segment, before what was read under it is used; and
            # the key the constructor makes has to be the key that was read.
            if RK.rbac_role_doc(org, sup, role_id) != f"{doc_prefix}{role_id}":
                raise NotImplementedError(
                    "rbac_access_read read a role under another key than rbac_role_doc names"
                )
            role = self._role_from_hash(dict(zip(fields[0::2], fields[1::2])), role_id) or {}
        return root, bool(meta), superadmin_role_ids, role

    def _reads_are_its_own(self) -> bool:
        """Whether the reads ``rbac_access_read`` stands for are this class's.

        False for a subclass, and for a catalog on which one of those reads
        (or the decoding of an id they share) has been replaced, on the class
        or on the object.  Such a catalog may read the root or a role its own
        way, and it is its own way that has to be asked.  False as well when one of the five commands those reads
        send has been replaced on the Redis client, on its class or on the
        object: the script would go round whatever was put there.
        """
        if type(self) is not RedisCatalog:
            return False
        mine = vars(self)
        if not all(
            name not in mine and getattr(RedisCatalog, name, None) is original
            for name, original in _ACCESS_READ_STANDS_FOR.items()
        ):
            return False
        client = self.r
        try:
            on_the_client = vars(client)
        except TypeError:
            return False
        return all(
            name not in on_the_client and getattr(type(client), name, None) is original
            for name, original in _CLIENT_READS.items()
        )

    def _runs_read_only_scripts(self) -> bool:
        """Whether this Redis runs a script sent as a read (``EVAL_RO``).

        ``rbac_access_read`` is sent that way, so that Redis takes it for the
        reads it is made of.  Redis 7 and later know the command.  A Redis
        before 7 does not, and neither do some stand-ins for Redis: there the
        access check makes its reads one by one, as it always did.

        Asked of each client's Redis with a script that only returns 1, and
        remembered for as long as the client lives.  A yes is kept.  A refusal
        is an answer too, and so is anything else that is not 1 (a user that
        may not run scripts is refused), but it is kept for a minute only
        (``_ASK_AGAIN_AFTER_S``): a refusal can be of the moment.  A
        connection that fails is no answer: it is raised, and the question is
        asked again at the next check.
        """
        try:
            known = _RUNS_READ_ONLY_SCRIPTS.get(self.r)
        except TypeError:
            return False            # a client that cannot be remembered is not asked every time
        now = _monotonic()
        if known is not None and (known[0] or now - known[1] < _ASK_AGAIN_AFTER_S):
            return known[0]
        try:
            answer = self.r.eval_ro(self._LUA_READ_ONLY_PROBE, 0)
            runs = type(answer) is int and answer == 1
        except redis.ResponseError:
            runs = False
        try:
            if not runs:
                # Another thread may have asked at the same moment and been
                # told yes: a yes is not taken back by a refusal of the moment.
                heard = _RUNS_READ_ONLY_SCRIPTS.get(self.r)
                if heard is not None and heard[0]:
                    return True
            _RUNS_READ_ONLY_SCRIPTS[self.r] = (runs, now)
        except TypeError:
            return False
        return runs

    def _does_not_run_read_only_scripts_for_now(self) -> None:
        """Take this Redis for one that does not run the read, for a minute.

        For a Redis that said yes to the question and then refused the read
        itself: it is not sent the read at every check, to be refused and
        logged each time.  After ``_ASK_AGAIN_AFTER_S`` it is asked again.
        """
        try:
            _RUNS_READ_ONLY_SCRIPTS[self.r] = (False, _monotonic())
        except TypeError:
            pass

    # -- User meta init --

    def rbac_init_user_meta(self, org: str, sup: str) -> None:
        """Ensure the RBAC user meta HASH exists. Idempotent."""
        key = RK.rbac_user_meta(org, sup)
        if not self.r.exists(key):
            self.r.hset(key, mapping={
                "version": "0",
                "last_updated_ms": str(_now_ms()),
                "initialized": "true",
            })

    # -- User CRUD --

    def rbac_create_user(self, org: str, sup: str, user_id: str, user_data: Dict[str, Any]) -> None:
        """Persist a new user document and update indexes.

        Validates ``username`` against :data:`SAFE_USERNAME_RE` before
        writing — direct callers (tests, admin scripts, migrations) can't
        bypass the rule by skipping ``UserManager.create_user``.
        """
        username = user_data["username"]
        validate_username(username)
        args: List[str] = [user_id, str(_now_ms()), username.lower()]
        for field, value in user_data.items():
            args.extend((str(field), self._rbac_serialize(value)))
        result = self._claim_script(self._LUA_RBAC_CREATE_USER)(
            keys=[
                RK.rbac_user_doc(org, sup, user_id),
                RK.rbac_user_index(org, sup),
                RK.rbac_username_to_id(org, sup),
                RK.rbac_user_meta(org, sup),
            ],
            args=args,
        )
        if result == -2:
            raise ValueError(f"Username {username!r} is already taken")
        if result == -3:
            raise ValueError(f"User ID {user_id!r} is already taken")
        if result not in (1, 2):
            raise redis.ResponseError(f"Unexpected user-create reply: {result!r}")

    def rbac_update_user(self, org: str, sup: str, user_id: str, fields: Dict[str, Any]) -> None:
        """Update specific fields of an existing user in-place.

        Values are serialized the same way as ``rbac_create_user`` — callers
        should pass raw Python objects, not pre-encoded JSON. Validates
        ``username`` (when present in the update) so partial updates can't
        slip an unsafe name past the rule.
        """
        if "username" in fields:
            validate_username(fields.get("username", ""))
        args: List[str] = [
            user_id,
            str(_now_ms()),
            "1" if "username" in fields else "0",
            str(fields.get("username") or "").lower(),
        ]
        for field, value in fields.items():
            args.extend((str(field), self._rbac_serialize(value)))
        result = self._claim_script(self._LUA_RBAC_UPDATE_USER)(
            keys=[
                RK.rbac_user_doc(org, sup, user_id),
                RK.rbac_username_to_id(org, sup),
                RK.rbac_user_meta(org, sup),
            ],
            args=args,
        )
        if result == -2:
            raise ValueError(f"Username {fields.get('username')!r} is already taken")
        if result == 0:
            raise ValueError(f"User {user_id} does not exist")
        if result != 1:
            raise redis.ResponseError(f"Unexpected user-update reply: {result!r}")

    def rbac_rename_user(self, org: str, sup: str, user_id: str, old_username: str, new_username: str) -> None:
        """Atomically rename the document and its case-insensitive index."""
        self.rbac_update_user(org, sup, user_id, {"username": new_username})

    def rbac_delete_user(self, org: str, sup: str, user_id: str) -> None:
        """Delete a user document and remove from all indexes."""
        result = self._claim_script(self._LUA_RBAC_DELETE_USER)(
            keys=[
                RK.rbac_user_doc(org, sup, user_id),
                RK.rbac_user_index(org, sup),
                RK.rbac_username_to_id(org, sup),
                RK.rbac_user_meta(org, sup),
            ],
            args=[user_id, str(_now_ms())],
        )
        if result == -3:
            raise ValueError("Superuser cannot be deleted")
        if result == 0:
            raise ValueError(f"User {user_id} does not exist")
        if result != 1:
            raise redis.ResponseError(f"Unexpected user-delete reply: {result!r}")


    def rbac_get_user_id_by_username(self, org: str, sup: str, username: str) -> Optional[str]:
        """Look up a user_id from a username (case-insensitive)."""
        val = self.r.hget(RK.rbac_username_to_id(org, sup), username.lower())
        if val is None:
            return None
        return self._decode_member(val)

    def rbac_list_user_ids(self, org: str, sup: str) -> List[str]:
        """Return all user_ids from the index SET."""
        members = self.r.smembers(RK.rbac_user_index(org, sup))
        return [self._decode_member(m) for m in (members or [])]

    # -- Atomic role ↔ user mutations --

    def rbac_add_role_to_user(self, org: str, sup: str, user_id: str, role_id: str) -> bool:
        """Atomically add a role to a user's role list (no-op if already present)."""
        return int(self._rbac_add_role_to_user(
            keys=[
                RK.rbac_user_doc(org, sup, user_id),
                RK.rbac_user_meta(org, sup),
            ],
            args=[role_id, str(_now_ms())],
        ) or 0) == 1

    def rbac_remove_role_from_user(self, org: str, sup: str, user_id: str, role_id: str) -> bool:
        """Atomically remove a role from a user's role list."""
        return int(self._rbac_remove_role_from_user(
            keys=[
                RK.rbac_user_doc(org, sup, user_id),
                RK.rbac_user_meta(org, sup),
            ],
            args=[role_id, str(_now_ms())],
        ) or 0) == 1

    def rbac_repair_role_lists(self, org: str, sup: str) -> int:
        """Store ``[]`` for the users of a lake whose empty role list is stored as ``{}``.

        Releases up to 3.5.9 left that behind when a user's last role was
        taken away or deleted.  Returns the number of users repaired.  One
        round trip; ``UserManager`` makes it when it is constructed.
        """
        return int(self._rbac_repair_role_lists(
            keys=[RK.rbac_user_index(org, sup), RK.rbac_user_meta(org, sup)],
            args=[RK.rbac_user_doc_prefix(org, sup), str(_now_ms())],
        ) or 0)

    # ------------- Organization auth tokens (login tokens) -------------

    def list_auth_tokens(self, org: str) -> List[Dict[str, Any]]:
        """List auth tokens for an organization (tokens are stored hashed; only token_id is returned)."""
        key = RK.auth_tokens(org)
        out: List[Dict[str, Any]] = []
        try:
            raw_map = self.r.hgetall(key) or {}
            for token_id, raw in raw_map.items():
                token_id_str = token_id if isinstance(token_id, str) else token_id.decode('utf-8')
                try:
                    meta = json.loads(raw) if raw else {}
                except Exception:
                    if isinstance(raw, bytes):
                        meta = {"value": raw.decode('utf-8', errors='replace')}
                    else:
                        meta = {"value": raw}
                if isinstance(meta, dict):
                    meta = dict(meta)
                else:
                    meta = {"value": meta}
                meta.setdefault("token_id", token_id_str)
                out.append(meta)
            out.sort(key=lambda x: int(x.get("created_ms") or 0), reverse=True)
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] list_auth_tokens error: {e}")
        return out

    def create_auth_token(
            self,
            org: str,
            created_by: str,
            label: Optional[str] = None,
            enabled: bool = True,
            username: str = "",
            user_id: str = "",
            expires_ms: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Create a new auth token.

        The plaintext token is returned ONLY once. Redis stores only token_id (sha256(token)).
        When ``username`` is provided, the token is linked to that user and
        login validation can enforce the username-token binding.

        ``expires_ms`` is an optional absolute epoch-ms expiry.  After that
        time, ``validate_auth_token_full`` returns None.  ``None`` (default)
        means the token never expires by time alone — it can still be
        disabled via ``enabled=False``.

        The plaintext carries the :data:`AUTH_TOKEN_PREFIX` marker so that a
        leaked token is recognisable as a SuperTable credential on sight and by
        secret scanners.  The prefix is not a secret and adds no entropy; the
        192 bits after it are the whole of the strength.
        """
        token = AUTH_TOKEN_PREFIX + secrets.token_urlsafe(24)
        token_id = hashlib.sha256(token.encode("utf-8")).hexdigest()
        meta = {
            "token_id": token_id,
            "created_ms": _now_ms(),
            "created_by": str(created_by or ""),
            "label": (str(label).strip() if label is not None else ""),
            "enabled": bool(enabled),
            "username": str(username or ""),
            "user_id": str(user_id or ""),
            "expires_ms": int(expires_ms) if expires_ms else 0,
        }
        try:
            self.r.hset(RK.auth_tokens(org), token_id, json.dumps(meta))
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] create_auth_token error: {e}")
            raise
        return {"token": token, **meta}

    def delete_auth_token(self, org: str, token_id: str) -> bool:
        """Delete an auth token by token_id (sha256)."""
        if not token_id:
            return False
        try:
            return bool(self.r.hdel(RK.auth_tokens(org), token_id))
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] delete_auth_token error: {e}")
            return False

    def validate_auth_token(self, org: str, token: str) -> bool:
        """Validate a plaintext token, including its enabled and expiry state."""
        return self.validate_auth_token_full(org, token) is not None

    def validate_auth_token_full(self, org: str, token: str) -> Optional[Dict[str, Any]]:
        """Validate a plaintext auth token and return its metadata.

        Returns the token metadata dict (including ``username``, ``user_id``)
        if the token exists, is ``enabled=True``, and has not expired.
        Returns ``None`` for any failure: missing, disabled, expired, or
        malformed metadata.
        """
        if not token:
            return None
        token_id = hashlib.sha256(token.encode("utf-8")).hexdigest()
        try:
            raw = self.r.hget(RK.auth_tokens(org), token_id)
            if not raw:
                return None
            raw_str = raw if isinstance(raw, str) else raw.decode("utf-8")
            meta = json.loads(raw_str)
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] validate_auth_token_full error: {e}")
            return None
        except (json.JSONDecodeError, TypeError):
            return None
        if not isinstance(meta, dict):
            return None
        enabled = meta.get("enabled", True)
        if isinstance(enabled, str):
            normalized = enabled.strip().lower()
            if normalized in ("true", "1"):
                enabled = True
            elif normalized in ("false", "0", ""):
                enabled = False
            else:
                return None
        elif not isinstance(enabled, bool):
            return None
        if not enabled:
            return None
        # Expiry is absent/zero only when explicitly represented that way.
        raw_expiry = meta.get("expires_ms", 0)
        try:
            if isinstance(raw_expiry, bool):
                return None
            if raw_expiry is None or (isinstance(raw_expiry, str) and not raw_expiry.strip()):
                exp = 0
            else:
                exp = int(raw_expiry)
        except (TypeError, ValueError, OverflowError):
            return None
        if exp and exp <= _now_ms():
            return None
        return meta

    # ------------- Listings via SCAN -------------

    def scan_leaf_keys(self, org: str, sup: str, count: int = 1000) -> Iterator[str]:
        """Yields full Redis keys: supertable:{org}:lakes:{sup}:meta:leaf:doc:* (replica-aware).

        Each key is yielded once.  SCAN promises that a full iteration returns
        every key that was there throughout, not that it returns each of them
        once: a key can come back a second time when the keyspace is resized
        between two calls of one iteration.  Passed on, that was a table
        listed twice, and a reader that took every listed leaf for a snapshot
        (``DataEstimator`` did, on every read) scanned the table's files
        twice and returned each row doubled, with nothing to show for it.

        Raises ``redis.RedisError`` when the listing cannot be completed, after
        the keys it had by then: a listing that ends is a complete one.
        """
        info = self._resolve_replica_info(org, sup)
        effective_sup = info[0] if info else sup
        allowed = info[1] if info else None

        pattern = RK.meta_leaf_pattern(org, effective_sup)
        seen: Set[str] = set()
        for keys in scan_pages(self.r, pattern, count):
            for k in keys:
                ks = k if isinstance(k, str) else k.decode('utf-8')
                if ks in seen:
                    continue
                seen.add(ks)
                if allowed:
                    simple = ks.rsplit("meta:leaf:doc:", 1)[-1]
                    if simple not in allowed:
                        continue
                yield ks

    def scan_leaf_items(self, org: str, sup: str, count: int = 1000) -> Iterator[Dict]:
        """Iterates SCAN pages and fetches values in batches (pipeline).

        Raises ``redis.RedisError`` when a page or a batch cannot be read, as
        :meth:`scan_leaf_keys` does.
        """
        batch: List[str] = []
        for key in self.scan_leaf_keys(org, sup, count=count):
            batch.append(key)
            if len(batch) >= count:
                yield from self._fetch_batch(batch)
                batch = []
        if batch:
            yield from self._fetch_batch(batch)

    def _fetch_batch(self, keys: List[str]) -> Iterator[Dict]:
        for again in (False, True):
            try:
                with self.r.pipeline() as p:
                    for k in keys:
                        p.get(k)
                    vals = p.execute()
                break
            except redis.RedisError as e:
                if again or not isinstance(e, (redis.ConnectionError, redis.TimeoutError)):
                    logger.error(f"[redis-catalog] pipeline GET error: {e}")
                    raise

        yield from self._leaf_items(keys, vals)

    @staticmethod
    def _leaf_items(keys: List[str], vals: List[Any]) -> Iterator[Dict]:
        """The fetched leaf documents as the items the leaf readers hand out.

        One decoder for :meth:`scan_leaf_items` and :meth:`get_leaf_items`, so
        a leaf looks the same whichever of them found it.  A key with no value
        and a document that is not a leaf are left out.
        """
        for k, raw in zip(keys, vals):
            if not raw:
                continue
            try:
                obj = json.loads(raw)
                simple = k.rsplit("meta:leaf:doc:", 1)[-1]
                item = {
                    "simple": simple,
                    "version": int(obj.get("version", -1)),
                    "ts": int(obj.get("ts", 0)),
                    "path": obj.get("path", ""),
                    "payload": obj.get("payload"),
                }
                # A share's row filter or column list written on the entry
                # itself, where no read takes them from, is handed on so that
                # the read can be refused (``DataEstimator``): left out here,
                # nothing said the entry had carried one.
                for name in ("_row_filter", "_allowed_columns"):
                    if name in obj and obj.get(name) is not None:
                        item[name] = obj[name]
                yield item
            except Exception:
                continue

    # ------------- Named leaves, without SCAN -------------

    def get_leaf_items(self, org: str, sup: str, simples: Iterable[str]) -> List[Dict]:
        """The leaves of the tables named in *simples*, as :meth:`scan_leaf_items` yields them.

        For a caller that knows which tables it wants.  ``scan_leaf_items``
        finds a lake's leaves with SCAN, and SCAN walks every key of the Redis
        database whatever its pattern; every leaf of the lake is then fetched
        and decoded.  A read of one table paid for all the tables of all the
        lakes sharing the database.  This asks for the named keys and nothing
        else: the root (replica resolution) and one round trip for the leaves.

        The answer is the scan's answer for those names:

          * replica-aware in the same way — a replica's leaves are its
            source's, less the tables it was not given;
          * one item per leaf, in the order of *simples*, decoded by the code
            that decodes the scan's (:meth:`_leaf_items`);
          * a name with no leaf is left out, and so is a name no leaf can have
            (one :mod:`redis_keys` refuses as a key segment: every leaf key is
            built there, so none exists under such a name);
          * the names are read in one MULTI/EXEC, as a batch of the scan is,
            so the tables of one query are seen as of one moment.

        Names are matched exactly.  ``DataEstimator``, which compares the
        scan's items to a query's names case-insensitively, lowercases the
        name itself and goes to the scan for a name that has no leaf here.

        Raises when Redis cannot answer, as the scan does: a leaf that could
        not be read is not an absent one (see :meth:`_get_leaf_raw`).
        An organization or lake name no key can be built from raises
        ``ValueError``, as it does where the scan builds its pattern.
        """
        info = self._resolve_replica_info(org, sup)
        effective_sup = info[0] if info else sup
        allowed = info[1] if info else None

        # Validates org and lake exactly as the scan does, before the loop
        # below reads a ValueError as "this table name cannot have a leaf".
        RK.meta_leaf_pattern(org, effective_sup)

        keys: List[str] = []
        seen: Set[str] = set()
        for simple in simples:
            if allowed and simple not in allowed:
                continue
            try:
                key = RK.meta_leaf(org, effective_sup, simple)
            except ValueError:
                continue
            if key not in seen:
                seen.add(key)
                keys.append(key)
        if not keys:
            return []

        try:
            with self.r.pipeline() as p:
                for k in keys:
                    p.get(k)
                vals = p.execute()
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] get_leaf_items error: {e}")
            raise

        return list(self._leaf_items(keys, vals))

    # ------------- A lake's root and named leaves, asked together -------------
    #
    # A query asked the catalog about its tables one thing at a time, a round
    # trip each.  Before the role was checked: is the lake there
    # (``root_exists``: EXISTS root), and for each table, is it there
    # (``leaf_exists``: GET root, for the replica the lake may be, then EXISTS
    # leaf).  After it: what the leaves hold (``get_leaf_items``: GET root
    # again, then the leaves in one transaction), and once more whether the
    # lake is there for each table's lake object (``SuperTable``: EXISTS
    # root).  The two methods below send the same commands, each batch in one
    # transaction, where it was sent before.

    def root_and_leaves_exist(
            self, org: str, sup: str, simples: Iterable[str],
    ) -> Tuple[bool, Dict[str, bool]]:
        """Whether a lake is there and which of the named tables are, in one round trip.

        What ``root_exists(org, sup)`` answers, and for each name in *simples*
        what ``leaf_exists(org, sup, name)`` answers: ``(root_exists,
        {name: leaf_exists})``.  One transaction of the commands those calls
        send: EXISTS and GET of the root, EXISTS of each leaf.  They are
        answered at one moment, where they were answered one after another.

        A replica's leaves are its source's.  When the root says the lake is
        one, the leaves are asked for again under the source, in a second
        transaction; what the first found under the replica's own name is not
        used, and a table the replica was not given is not asked for.

        Raises ``ValueError`` for a name no key can be built from, where
        ``leaf_exists`` raises it: at the first such name among those the lake
        is asked for.  ``leaf_exists`` is called for one table at a time, so
        whatever a caller made of the tables before that name it has already
        made; a caller that needs that asks the separate calls.  Raises
        ``redis.RedisError`` when Redis cannot answer (logged) or answers with
        anything but those replies.  Nothing is written, whatever happens.

        Raises ``NotImplementedError``, with nothing sent and nothing logged,
        on a subclass and on a catalog where one of the calls this stands for
        has been replaced, on the class, on the object or on its Redis client
        (:meth:`_table_reads_are_its_own`): whoever changed one of them is
        asked the changed one.
        """
        if not self._table_reads_are_its_own():
            raise NotImplementedError(
                "root_and_leaves_exist stands for root_exists and leaf_exists of RedisCatalog as "
                "it defines them; a subclass, or a catalog with a call of theirs replaced, makes "
                "those calls itself"
            )
        what = "root_and_leaves_exist"
        names = list(dict.fromkeys(simples))
        root_key = RK.meta_root(org, sup)
        # A name no key can be built from has no leaf.  Whether asking for it
        # is an error is known only once the root is read: a replica is not
        # asked for a table it was not given, whatever the table is called,
        # and answers that it is not there.
        own_keys: Dict[str, str] = {}
        refused: Dict[str, ValueError] = {}
        for name in names:
            try:
                own_keys[name] = RK.meta_leaf(org, sup, name)
            except ValueError as error:
                refused[name] = error
        replies = self._asked_together(
            [("EXISTS", root_key), ("GET", root_key)] + [("EXISTS", key) for key in own_keys.values()],
            what,
        )
        root_there, info = replies[0], self._replica_info_of_text(replies[1], sup)

        if info is None:
            for name in names:
                if name in refused:
                    raise refused[name]
            found = dict(zip(own_keys, replies[2:]))
        else:
            source, allowed = info
            asked = [name for name in names if not (allowed and name not in allowed)]
            keys = [RK.meta_leaf(org, source, name) for name in asked]
            answers = self._asked_together([("EXISTS", key) for key in keys], what) if keys else []
            found = dict(zip(asked, answers))
        return bool(root_there), {name: bool(found.get(name, 0)) for name in names}

    def get_root_and_leaf_items(
            self, org: str, sup: str, simples: Iterable[str],
    ) -> Tuple[bool, List[Dict]]:
        """Whether a lake is there, and the leaves of the named tables, in one round trip.

        ``(root_exists, items)``: what ``root_exists(org, sup)`` answers, and
        what ``get_leaf_items(org, sup, simples)`` returns.  One transaction
        of the commands those calls send: EXISTS and GET of the root, GET of
        each leaf, so the lake and its tables are seen as of one moment.  For
        a replica the leaves are fetched again under its source, in a second
        transaction.

        As ``get_leaf_items``: a name with no leaf is left out, and so is a
        name no key can be built from; an organization or lake name no key can
        be built from raises ``ValueError``; a Redis that cannot answer raises
        (logged), and so does an answer that is not those replies.  Nothing is
        written.

        Raises ``NotImplementedError``, with nothing sent and nothing logged,
        where :meth:`_table_reads_are_its_own` is false.
        """
        if not self._table_reads_are_its_own():
            raise NotImplementedError(
                "get_root_and_leaf_items stands for root_exists and get_leaf_items of RedisCatalog "
                "as it defines them; a subclass, or a catalog with a call of theirs replaced, makes "
                "those calls itself"
            )
        what = "get_root_and_leaf_items"
        simples = list(simples)
        root_key = RK.meta_root(org, sup)

        def leaf_keys(lake: str, allowed) -> List[str]:
            # the loop of get_leaf_items, for the lake the leaves are read from
            keys: List[str] = []
            seen: Set[str] = set()
            for simple in simples:
                if allowed and simple not in allowed:
                    continue
                try:
                    key = RK.meta_leaf(org, lake, simple)
                except ValueError:
                    continue
                if key not in seen:
                    seen.add(key)
                    keys.append(key)
            return keys

        own = leaf_keys(sup, None)
        replies = self._asked_together(
            [("EXISTS", root_key), ("GET", root_key)] + [("GET", key) for key in own], what)
        root_there, info = replies[0], self._replica_info_of_text(replies[1], sup)
        if info is None:
            return bool(root_there), list(self._leaf_items(own, replies[2:]))

        source, allowed = info
        # Validates the source's name exactly as get_leaf_items does, before
        # the loop reads a ValueError as "this table name cannot have a leaf".
        RK.meta_leaf_pattern(org, source)
        keys = leaf_keys(source, allowed)
        if not keys:
            return bool(root_there), []
        vals = self._asked_together([("GET", key) for key in keys], what)
        return bool(root_there), list(self._leaf_items(keys, vals))

    def _replica_info_of_text(self, root_text: Optional[str], sup: str) -> Optional[tuple]:
        """What :meth:`_resolve_replica_info` makes of the text at a root key.

        ``get_root`` parses the text and ``_resolve_replica_info`` reads a
        root it cannot parse, or that is no object, as no replica.
        """
        try:
            return self._replica_info_of(json.loads(root_text) if root_text else None, sup)
        except Exception:
            return None

    def _asked_together(self, asked: List[Tuple[str, str]], what: str) -> List[Any]:
        """EXISTS and GET commands in one transaction, and their replies.

        *asked* is ``[("EXISTS" | "GET", key), ...]``.  The replies are
        checked for what those commands answer (a count for EXISTS, text or
        nothing for GET): anything else is not this transaction's answer, and
        raises ``redis.ResponseError`` without repeating what was answered.
        """
        try:
            with self.r.pipeline() as p:
                for command, key in asked:
                    if command == "EXISTS":
                        p.exists(key)
                    else:
                        p.get(key)
                replies = p.execute()
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] {what} error: {e}")
            raise
        well_formed = isinstance(replies, (list, tuple)) and len(replies) == len(asked)
        if well_formed:
            well_formed = all(
                (isinstance(reply, int) and not isinstance(reply, bool)) if command == "EXISTS"
                else (reply is None or isinstance(reply, str))
                for (command, _key), reply in zip(asked, replies)
            )
        if not well_formed:
            raise redis.ResponseError(
                f"unexpected reply to the transaction of {what}: a {type(replies).__name__}"
            )
        return list(replies)

    def _table_reads_are_its_own(self) -> bool:
        """Whether the calls :meth:`root_and_leaves_exist` and
        :meth:`get_root_and_leaf_items` stand for are this class's.

        False for a subclass, and for a catalog on which one of them has been
        replaced, on the class or on the object: such a catalog may decide
        that a table is there, or read its leaf, its own way, and it is its
        own way that has to be asked.  False as well when EXISTS or GET, which
        those calls send one at a time, has been replaced on the Redis client,
        on its class or on the object, or the client is no ``redis.Redis``:
        the transaction would go round whatever was put there.  The client's
        ``pipeline`` is not looked at: both methods open one, as
        ``get_leaf_items`` does.
        """
        if type(self) is not RedisCatalog:
            return False
        mine = vars(self)
        if not all(
            name not in mine and getattr(RedisCatalog, name, None) is original
            for name, original in _TABLE_READS_STAND_FOR.items()
        ):
            return False
        client = self.r
        try:
            on_the_client = vars(client)
        except TypeError:
            return False
        return all(
            name not in on_the_client and getattr(type(client), name, None) is _CLIENT_READS[name]
            for name in ("exists", "get")
        )

    # ------------- Deletions (dangerous) -------------

    def table_deletion_pending(self, org: str, sup: str, simple: str) -> bool:
        return bool(self.r.exists(RK.meta_table_deletion_intent(org, sup, simple)))

    @staticmethod
    def _output_fence_keys(org: str, sup: str, simple: str) -> List[str]:
        return [RK.lock_leaf(org, sup, simple), RK.meta_namespace_deletion_intent(org, sup),
                RK.meta_table_deletion_intent(org, sup, simple)]

    @staticmethod
    def _checked_output_reply(org: str, sup: str, simple: str, reply):
        if reply[0] == -3:
            raise DeletionInProgressError(org, sup, simple, storage_active=True)
        if reply[0] in (-1, -2):
            raise DeletionInProgressError(org, sup, None if reply[0] == -1 else simple)
        if reply[0] != 1:
            raise LockLostError(org, sup, simple)
        return reply

    # ------------- Storage claims -------------
    #
    # Work that changes what a table's or a lake's folders hold, and that no
    # script of Redis can fence (a mirror step, a drop), runs under a claim:
    # see ``_LUA_STORAGE_CLAIMS`` for what Redis keeps of one.  A claim lasts
    # while its worker lives and no longer.  The worker renews it, knows by
    # its own clock until when it is surely its own, and changes nothing in
    # the storage once it is not.

    def _claim_script(self, text: str):
        """*text* as a registered script (sent by its SHA), made when first asked for."""
        scripts = self.__dict__.setdefault("_claim_scripts", {})
        script = scripts.get(text)
        if script is None:
            script = scripts[text] = self.r.register_script(text)
        return script

    def _storage_claim_given(self, org: str, sup: str, simple: Optional[str], token: str,
                             life_ms: int, sent_at: float) -> _StorageClaim:
        """Redis gave *token* the claim, for *life_ms*, in answer to what was sent at *sent_at*."""
        key = (org, sup, simple, token)
        held = self.__dict__.setdefault("_storage_claims", {}).setdefault(key, _StorageClaim())
        held.given(sent_at, life_ms)
        if held.stop is not None and held.keeper is None:
            self._keep_storage_claim(key, held)
        return held

    def _keep_storage_claim(self, key, held: _StorageClaim) -> None:
        """Renew the claim, from a thread of its own, until the work under it has ended."""
        stop = held.stop

        def keep():
            while not stop.wait(held.renew_every):
                if held.over:
                    return
                try:
                    self._renew_storage_claim(key, held)
                except Exception as e:   # noqa: BLE001 - tried again; the worker asks for itself
                    logger.debug(f"[redis-catalog] storage claim of {key[:3]} not renewed: {e}")

        held.keeper = threading.Thread(target=keep, daemon=True, name="supertable-storage-claim")
        held.keeper.start()

    def _renew_storage_claim(self, key, held: _StorageClaim) -> bool:
        org, sup, simple, token = key
        keys = [RK.meta_storage_workers(org, sup)]
        if simple is not None:
            keys.append(RK.lock_leaf(org, sup, simple))
        sent = _claim_now()
        life = int(self._claim_script(self._LUA_RENEW_STORAGE_CLAIM)(
            keys=keys, args=[simple if simple is not None else "*", token, self._STORAGE_CLAIM_MS]) or 0)
        if life <= 0:
            held.over = True
            return False
        if not held.over:
            held.given(sent, life)
        return True

    def _storage_claim_is_sure(self, key) -> bool:
        """Whether the claim is surely still its worker's: by the clock, or by Redis when the clock does not say so."""
        held = self.__dict__.get("_storage_claims", {}).get(key)
        if held is None or held.over:
            return False
        if _claim_now() < held.sure_until:
            return True
        try:
            return self._renew_storage_claim(key, held) and _claim_now() < held.sure_until
        except redis.RedisError as e:
            logger.warning(f"[redis-catalog] storage claim of {key[:3]} could not be checked: {e}")
            return False

    def _storage_work(self, key, lost: Callable[[], Exception]):
        """Return direct storage-work context; cleanup lives in its __exit__."""
        return _StorageWork(self, key, lost)

    def storage_claim(self, org: str, sup: str, simple: Optional[str], token: str):
        """The block in which a drop removes what it claimed: *simple*'s
        folders, or with ``None`` the lake's.

        The claim itself is taken by :meth:`begin_table_deletion` or
        :meth:`begin_namespace_deletion`.  It is renewed while the block
        runs.  A worker that was stopped for longer than its claim lasts (the
        process frozen, Redis out of reach) finds that out before the next
        object it would remove, and removes nothing more.  It raises
        ``DeletionInProgressError`` when the drop is still pending, for a
        retry to finish, and ``LockLostError`` when another worker finished
        it meanwhile: what is under the name now is then not this drop's.
        """
        def lost():
            intents = [RK.meta_namespace_deletion_intent(org, sup)]
            if simple is not None:
                intents.append(RK.meta_table_deletion_intent(org, sup, simple))
            try:
                pending = bool(self.r.exists(*intents))
            except redis.RedisError:
                pending = True
            return DeletionInProgressError(org, sup, simple) if pending else LockLostError(org, sup, simple or "*")

        return self._storage_work((org, sup, simple, token), lost)

    @contextmanager
    def mirror_storage_write(self, org: str, sup: str, simple: str, token: str):
        """Keep a synchronous mirror update and a drop from sharing a prefix.

        *token* is the writer's table lock.  The claim is the one its schema
        script, or its read of the mirrors, took with the lock's own round
        trip; it is asked for here when neither did.  It is renewed while the
        block runs and given up with the lock (:meth:`release_simple_lock`).
        A writer stopped for longer than its claim lasts writes no mirror
        commit and starts no format once it goes on: ``LockLostError``.
        """
        key = (org, sup, simple, token)
        held = self.__dict__.get("_storage_claims", {}).get(key)
        if held is None or held.over:
            keys = [*self._output_fence_keys(org, sup, simple), RK.meta_storage_workers(org, sup)]
            sent = _claim_now()
            reply = self._checked_output_reply(org, sup, simple, self._claim_script(self._LUA_CLAIM_OUTPUT_STORAGE)(
                keys=keys, args=[token, simple, self._STORAGE_CLAIM_MS]))
            self._storage_claim_given(org, sup, simple, token, int(reply[1]), sent)
        with self._storage_work(key, lambda: LockLostError(org, sup, simple)):
            yield

    def mirrors_for_output(self, org: str, sup: str, simple: str, token: str) -> List[str]:
        """The lake's mirror formats, read under the writer's lock *token*.

        Where one is on, the same script claims the table's storage for the
        mirror step that follows, as :meth:`store_schema_and_read_mirrors`
        does for a write.  Raises what a claim raises: a pending drop, a lost
        lock.
        """
        keys = [*self._output_fence_keys(org, sup, simple), RK.meta_mirrors(org, sup),
                RK.meta_storage_workers(org, sup)]
        sent = _claim_now()
        _, claimed, raw = self._checked_output_reply(
            org, sup, simple, self._claim_script(self._LUA_READ_OWNED_MIRRORS)(
                keys=keys, args=[token, simple, self._STORAGE_CLAIM_MS]))
        if int(claimed or 0) > 0:
            self._storage_claim_given(org, sup, simple, token, int(claimed), sent)
        try:
            formats = self._mirrors_from_raw(raw)
        except (ValueError, TypeError, AttributeError):
            formats = []
        (_UNMIRRORED_LAKES.discard if formats else _UNMIRRORED_LAKES.add)((org, sup))
        return formats

    def check_deletion_pending(self, org: str, sup: str, simple: str) -> None:
        """Identify a pending drop when a write encounters missing files."""
        lake, table = self.r.mget(
            RK.meta_namespace_deletion_intent(org, sup),
            RK.meta_table_deletion_intent(org, sup, simple),
        )
        if lake or table:
            raise DeletionInProgressError(org, sup, None if lake else simple)

    def begin_table_deletion(self, org: str, sup: str, simple: str, token: str) -> bool:
        """Claim the table's storage for its drop and fence publication,
        before the drop touches storage.

        *token* holds the table's lock.  The claim outlives the lock should
        the lock be lost while a removal is under way, so that no retry can
        clear the intent and recreate the name while this worker can still
        delete under it.  Another worker's claim that still stands (its
        worker lost the lock and is at work yet) refuses this one:
        ``DeletionInProgressError`` with ``storage_active``.

        Returns whether the table had a versioned mirror published, or its
        drop was pending already: the drop then names the generations its
        manifests folder holds (``retire_parquet_generations``).
        """
        sent = _claim_now()
        reply = self._claim_script(self._LUA_BEGIN_TABLE_DELETION)(
            keys=[RK.lock_leaf(org, sup, simple), RK.meta_table_deletion_intent(org, sup, simple),
                  RK.meta_parquet_manifest(org, sup, simple), RK.meta_operation_generation(org, sup, simple),
                  RK.meta_storage_workers(org, sup), RK.meta_namespace_deletion_intent(org, sup)],
            args=[token, simple, self._STORAGE_CLAIM_MS])
        if reply == -2:
            raise DeletionInProgressError(org, sup, simple, storage_active=True)
        if reply == -1:
            raise DeletionInProgressError(org, sup)
        if not isinstance(reply, (list, tuple)) or reply[0] != 1:
            raise LockLostError(org, sup, simple)
        self._storage_claim_given(org, sup, simple, token, int(reply[1]), sent)
        # Whether the table's generations may need naming from its folder:
        # it had a versioned mirror published, or its drop was pending.
        return len(reply) < 3 or int(reply[2]) != 0

    def retire_parquet_generations(self, org: str, sup: str, simple: str, token: str,
                                   generations: Iterable[str]) -> None:
        """Remove the publication acknowledgements of *generations*, for the
        drop that holds the table (*token*: its lock, intent and claim).

        The drop names them from the table's manifests folder before it
        removes that: an acknowledgement an earlier release stored has no
        expiry and is in no index, and nothing else finds it.  Nothing is
        sent for no generation.
        """
        keys = [RK.meta_parquet_generation(org, sup, simple, generation) for generation in generations]
        for start in range(0, len(keys), 1000):
            reply = self._claim_script(self._LUA_RETIRE_PARQUET_GENERATIONS)(
                keys=[RK.lock_leaf(org, sup, simple), RK.meta_table_deletion_intent(org, sup, simple),
                      RK.meta_storage_workers(org, sup), RK.meta_parquet_generation_index(org, sup, simple),
                      *keys[start:start + 1000]],
                args=[token, simple])
            if reply != 1:
                raise LockLostError(org, sup, simple)

    def release_storage_worker(self, org: str, sup: str, simple: Optional[str], token: str) -> bool:
        """Give up a storage claim: the table's, or with ``None`` the lake's.

        For the worker that took it: a claim ends by itself once its worker
        has stopped (see :meth:`storage_claim`).  Nothing is sent for a claim
        this catalog knows to be gone already.  *token* is the worker's own,
        or the whole value of the claim's field.
        """
        claims = self.__dict__.get("_storage_claims")
        held = claims.pop((org, sup, simple, token), None) if claims else None
        if held is not None:
            if held.over:
                return False
            held.over = True
        return self._claim_script(self._LUA_RELEASE_STORAGE_CLAIM)(
            keys=[RK.meta_storage_workers(org, sup)], args=[simple if simple is not None else "*", token]) == 1

    def storage_claim_stands(self, org: str, sup: str, simple: Optional[str]) -> bool:
        """Whether a claim on *simple*'s storage (with ``None``, the lake's) stands now.

        Asked by a table drop that waited for the table's lock in vain, to
        tell work that claims the storage from any other holder of the lock.
        """
        return int(self._claim_script(self._LUA_STORAGE_CLAIM_STANDS)(
            keys=[RK.meta_storage_workers(org, sup)], args=[simple if simple is not None else "*"]) or 0) == 1

    def _storage_claim_is_gone(self, org: str, sup: str, simple: Optional[str], token: str) -> None:
        """The claim went with what it guarded: nothing is left to give up."""
        held = self.__dict__.get("_storage_claims", {}).get((org, sup, simple, token))
        if held is not None:
            held.over = True

    def delete_simple_table(self, org: str, sup: str, simple: str, *, lock_token: Optional[str] = None) -> bool:
        """Remove the table's catalog metadata after its storage is removed."""
        if not (org and sup and simple):
            return False
        lock = RK.lock_leaf(org, sup, simple)
        intent = RK.meta_table_deletion_intent(org, sup, simple)
        keys = [
            lock,
            intent,
            RK.meta_leaf(org, sup, simple),
            RK.meta_parquet_manifest(org, sup, simple),
            RK.meta_operation_generation(org, sup, simple),
            RK.meta_parquet_generation_index(org, sup, simple),
        ]
        workers = RK.meta_storage_workers(org, sup)
        if lock_token is not None:
            # The index of generation keys is read only when the script finds
            # one in it: a table that never had a versioned mirror, or whose
            # drop has retired them already, is removed in one round trip.
            generations: List[Any] = []
            while True:
                reply = self._claim_script(self._LUA_DELETE_OWNED_TABLE)(
                    keys=[*keys, workers, RK.retired_leaf(org, keys[2]),
                          RK.schema(org, sup, simple), RK.meta_table_names(org, sup), *generations],
                    args=[lock_token, simple])
                if reply == 1:
                    self._storage_claim_is_gone(org, sup, simple, lock_token)
                    return True
                if reply != 2:
                    raise LockLostError(org, sup, simple)
                # Pass generation keys explicitly so the fenced script only
                # accesses the keys the client has declared to Redis.
                generations = self.r.zrange(keys[5], 0, 255)
                prefix = RK.meta_parquet_manifest(org, sup, simple) + ":generation:"
                if any(not (key.decode() if isinstance(key, bytes) else key).startswith(prefix)
                       for key in generations):
                    raise redis.ResponseError("Parquet generation index contains another table's key")
        try:
            reply = self._claim_script(self._LUA_DELETE_UNOWNED_TABLE)(
                keys=[workers, RK.meta_namespace_deletion_intent(org, sup), *keys,
                      RK.retired_leaf(org, keys[2]), RK.schema(org, sup, simple),
                      RK.meta_table_names(org, sup)],
                args=[simple])
            if reply != 1:
                raise DeletionInProgressError(org, sup, simple)
            return True
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] delete_simple_table error: {e}")
            return False

    def set_namespace_deletion_intent(self, org: str, sup: str) -> str:
        """Mark *sup* as being deleted, and return the mark's id.

        Writes ``RK.meta_namespace_deletion_intent``: a JSON string
        ``{"intent_id": ..., "started_at_ms": ...}`` without a TTL, which
        dataisland-core reads to refuse a lake mid-teardown. Native commits,
        mirror publication and receipt claims also check it. :meth:`delete_super_table`
        removes it, with the root, as its last step. Redis errors propagate.
        """
        intent_id = secrets.token_hex(16)
        intent = {"intent_id": intent_id, "started_at_ms": _now_ms()}
        try:
            raw = self.r.eval("""
local intent = redis.call('GET', KEYS[1])
if intent then return intent end
redis.call('SET', KEYS[1], ARGV[1])
return ARGV[1]
""", 1, RK.meta_namespace_deletion_intent(org, sup), json.dumps(intent))
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] set_namespace_deletion_intent error: {e}")
            raise
        return json.loads(raw)["intent_id"]

    def begin_namespace_deletion(self, org: str, sup: str, token: str) -> str:
        """Claim lake cleanup and establish or resume its publication fence.

        Table work that holds a claim in the lake (a mirror step, a
        compaction's tidying, a table drop) is waited for, as a table drop
        waits for the table's lock: the lock of each such table is taken and
        given back, for up to ``_DROP_WAIT_S`` in all.  A claim that still
        stands once its table's lock was free is a worker's that lost the
        lock and is at work yet, and so is another lake drop's claim: those
        refuse this drop at once (``DeletionInProgressError`` with
        ``storage_active``).
        """
        intent = {"intent_id": token, "started_at_ms": _now_ms()}
        keys = [RK.meta_storage_workers(org, sup), RK.meta_namespace_deletion_intent(org, sup)]
        deadline = time.monotonic() + self._DROP_WAIT_S
        unlocked: Set[Tuple[str, str]] = set()
        while True:
            sent = _claim_now()
            reply = self.r.eval(self._LUA_BEGIN_NAMESPACE_DELETION, len(keys), *keys,
                                token, json.dumps(intent), self._STORAGE_CLAIM_MS)
            if int(reply[0]) == 1:
                self._storage_claim_given(org, sup, None, token, int(reply[1]), sent)
                return json.loads(reply[2])["intent_id"]
            busy = [value.decode() if isinstance(value, bytes) else str(value) for value in reply[1:]]
            at_work = set(zip(busy[0::2], busy[1::2]))
            if any(table == "*" or (table, holder) in unlocked for table, holder in at_work):
                raise DeletionInProgressError(org, sup, storage_active=True)
            for table, holder in sorted(at_work):
                left = deadline - time.monotonic()
                lease = self.acquire_simple_lock(org, sup, table, timeout_s=int(left)) if left >= 1 else None
                if not lease:
                    raise DeletionInProgressError(org, sup, storage_active=True)
                self.release_simple_lock(org, sup, table, lease)
                unlocked.add((table, holder))

    def delete_super_table(self, org: str, sup: str, count: int = 1000, *, deletion_token: Optional[str] = None) -> int:
        """Delete the lake's Redis namespace under its exclusive cleanup claim.

        Direct catalog callers claim cleanup for the catalog alone. A full
        drop passes the claim already held across storage cleanup.
        """
        if not (org and sup):
            return 0
        if deletion_token is None:
            token = secrets.token_hex(16)
            previous_guard = before_change.get()
            try:
                self.begin_namespace_deletion(org, sup, token)
                with self.storage_claim(org, sup, None, token):
                    return self.delete_super_table(org, sup, count, deletion_token=token)
            finally:
                try:
                    self.release_storage_worker(org, sup, None, token)
                finally:
                    try:
                        before_change.set(previous_guard)
                    finally:
                        before_change.set(previous_guard)

        root = RK.meta_root(org, sup)
        intent = RK.meta_namespace_deletion_intent(org, sup)
        workers = RK.meta_storage_workers(org, sup)
        kept = {root, intent, workers}

        leaf_prefix = RK.meta_leaf_pattern(org, sup)[:-1]

        def delete_batch(keys, *, final=False):
            leaves = {i: RK.retired_leaf(org, key) for i, key in enumerate(keys, 2)
                      if key.startswith(leaf_prefix)}
            reply = self.r.eval(self._LUA_DELETE_NAMESPACE_KEYS, len(keys) + 1 + len(leaves),
                                workers, *keys, *leaves.values(), deletion_token, "1" if final else "0", *leaves)
            if reply < 0:
                raise DeletionInProgressError(org, sup)
            if final:
                self._storage_claim_is_gone(org, sup, None, deletion_token)
            return reply

        deleted = 0
        cursor = 0
        try:
            while True:
                cursor, keys = self.r.scan(
                    cursor=cursor, match=RK.super_table_pattern(org, sup), count=max(1, int(count)),
                )
                # redis-py may return list[str] or list[bytes]
                batch = [k if isinstance(k, str) else k.decode("utf-8") for k in (keys or [])]
                batch = [k for k in batch if k not in kept]
                for start in range(0, len(batch), 1000):
                    deleted += delete_batch(batch[start:start + 1000])
                if int(cursor) == 0:
                    break
            deleted += delete_batch([root, intent], final=True)
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] delete_super_table error: {e}")
            raise
        return deleted

    def _delete_by_scan(self, pattern: str, count: int = 1000) -> int:
        deleted = 0
        cursor = 0
        try:
            while True:
                cursor, keys = self.r.scan(cursor=cursor, match=pattern, count=max(1, int(count)))
                # redis-py may return list[str] or list[bytes]
                str_keys = [k if isinstance(k, str) else k.decode("utf-8") for k in (keys or [])]
                if str_keys:
                    try:
                        with self.r.pipeline() as p:
                            for k in str_keys:
                                p.delete(k)
                            res = p.execute()
                        # Each delete returns 0/1, sum them
                        deleted += sum(int(x or 0) for x in res)
                    except redis.RedisError as e:
                        logger.error(f"[redis-catalog] pipeline DEL error: {e}")
                if cursor == 0:
                    break
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] SCAN delete error: {e}")
        return deleted

    # --------------------------------------------------------------------------- #
    # Data Sharing — provider-side share definitions
    # --------------------------------------------------------------------------- #

    def create_share(self, org: str, share_id: str, share_doc: Dict[str, Any]) -> None:
        """Store a share definition and add to the org-level index."""
        try:
            with self.r.pipeline() as p:
                p.set(RK.share_doc(org, share_id), _share_json(share_doc))
                p.sadd(RK.share_index(org), share_id)
                p.execute()
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] create_share error: {e}")
            raise

    def get_share(self, org: str, share_id: str) -> Optional[Dict[str, Any]]:
        """The share document, or ``None`` when there is none.

        Raises when Redis cannot answer, so an error is not a missing share.
        """
        try:
            raw = self.r.get(RK.share_doc(org, share_id))
            return json.loads(raw) if raw else None
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] get_share error: {e}")
            raise

    def delete_share(self, org: str, share_id: str) -> bool:
        try:
            with self.r.pipeline() as p:
                p.delete(RK.share_doc(org, share_id))
                p.srem(RK.share_index(org), share_id)
                p.execute()
            return True
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] delete_share error: {e}")
            return False

    def delete_share_if_unchanged(
            self, org: str, share_id: str, expected_document: Dict[str, Any],
    ) -> bool:
        """Delete one indexed share, only if it still is *expected_document*.

        A revocation decides on the document it read; deleting whatever is
        stored by the time it acts would remove a share replaced in between
        under that stale decision. So the stored bytes are compared with
        *expected_document* encoded the way ``create_share`` writes it, and the
        document and its index entry go in one script. Pass the dict
        ``get_share`` returned: decoding keeps its key order, so it encodes
        back to the stored bytes.

        Returns ``True`` when deleted, ``False`` when the share is absent.
        Raises ``RuntimeError`` when the document changed, or when it and the
        index disagree; Redis errors propagate.
        """
        if not isinstance(expected_document, dict):
            raise TypeError("Expected share document must be a JSON object")
        try:
            result = int(self._share_delete_if_unchanged(
                keys=[RK.share_doc(org, share_id), RK.share_index(org)],
                args=[_share_json(expected_document), share_id],
            ) or 0)
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] delete_share_if_unchanged error: {e}")
            raise
        if result == -2:
            raise RuntimeError(f"Corrupt share metadata/index for {org}")
        if result == -4:
            raise RuntimeError("Share changed during deletion")
        if result not in (0, 1):
            raise RuntimeError(f"Invalid conditional share deletion result: {result}")
        return result == 1

    def allocate_share_manifest_generation(
            self, org: str, share_id: str, incarnation: str,
    ) -> int:
        """The next manifest generation for one share token, in Redis ms.

        Every call returns a larger value than the last for the same
        *incarnation*, the share token's 64-hex hash: Redis ``TIME`` in
        milliseconds, or one past the previous value when that is not below
        it. So two manifests issued in one millisecond, from any number of
        processes, still have distinct, ordered generations, and a share
        revoked and created again under the same id starts its own sequence.
        The value is kept at ``RK.share_manifest_generation`` without a TTL.

        Raises ``ValueError`` for a malformed *incarnation*, ``OverflowError``
        past 2**53 - 1, and ``RuntimeError`` when the stored value is not a
        generation; Redis errors propagate.
        """
        if not isinstance(incarnation, str) or re.fullmatch(
            r"[0-9a-f]{64}", incarnation,
        ) is None:
            raise ValueError("share incarnation must be 64 lowercase hex digits")
        try:
            result = int(self._share_manifest_generation(
                keys=[RK.share_manifest_generation(org, share_id, incarnation)],
                args=[],
            ) or 0)
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] allocate_share_manifest_generation error: {e}")
            raise
        if result == -1:
            raise OverflowError("share manifest generation overflow")
        if result == -2:
            raise RuntimeError("Corrupt share manifest generation state")
        if result <= 0 or result > _LUA_MAX_SAFE_INTEGER:
            raise RuntimeError(f"Invalid share manifest generation: {result}")
        return result

    def list_shares(self, org: str) -> List[Dict[str, Any]]:
        """The documents of every indexed share.

        Raises when Redis cannot answer, for the index or for any one
        document, rather than returning the shares read so far. An indexed
        share whose document is missing or not JSON is left out.
        """
        shares: List[Dict[str, Any]] = []
        try:
            members = self.r.smembers(RK.share_index(org))
            for sid_raw in (members or []):
                sid = sid_raw if isinstance(sid_raw, str) else sid_raw.decode("utf-8")
                raw = self.r.get(RK.share_doc(org, sid))
                if raw:
                    try:
                        shares.append(json.loads(raw))
                    except Exception:
                        continue
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] list_shares error: {e}")
            raise
        return shares

    # --------------------------------------------------------------------------- #
    # Data Sharing — consumer-side linked shares
    # --------------------------------------------------------------------------- #

    def create_linked_share(self, org: str, sup: str, link_id: str, link_doc: Dict[str, Any]) -> None:
        try:
            with self.r.pipeline() as p:
                p.set(RK.linked_share_doc(org, sup, link_id), json.dumps(link_doc))
                p.sadd(RK.linked_share_index(org, sup), link_id)
                p.execute()
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] create_linked_share error: {e}")
            raise

    def get_linked_share(self, org: str, sup: str, link_id: str) -> Optional[Dict[str, Any]]:
        """The linked-share document, or ``None`` when there is none.

        Raises when Redis cannot answer, so an error is not a missing link.
        """
        try:
            raw = self.r.get(RK.linked_share_doc(org, sup, link_id))
            return json.loads(raw) if raw else None
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] get_linked_share error: {e}")
            raise

    def update_linked_share(self, org: str, sup: str, link_id: str, doc: Dict[str, Any]) -> bool:
        try:
            self.r.set(RK.linked_share_doc(org, sup, link_id), json.dumps(doc))
            return True
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] update_linked_share error: {e}")
            return False

    def delete_linked_share(self, org: str, sup: str, link_id: str) -> bool:
        try:
            with self.r.pipeline() as p:
                p.delete(RK.linked_share_doc(org, sup, link_id))
                p.srem(RK.linked_share_index(org, sup), link_id)
                p.execute()
            return True
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] delete_linked_share error: {e}")
            return False

    def list_linked_shares(self, org: str, sup: str) -> List[Dict[str, Any]]:
        """The documents of every indexed linked share in the lake.

        Raises when Redis cannot answer, as :meth:`list_shares` does. An
        indexed link whose document is missing or not JSON is left out.
        """
        links: List[Dict[str, Any]] = []
        try:
            members = self.r.smembers(RK.linked_share_index(org, sup))
            for lid_raw in (members or []):
                lid = lid_raw if isinstance(lid_raw, str) else lid_raw.decode("utf-8")
                raw = self.r.get(RK.linked_share_doc(org, sup, lid))
                if raw:
                    try:
                        links.append(json.loads(raw))
                    except Exception:
                        continue
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] list_linked_shares error: {e}")
            raise
        return links

    # --------------------------------------------------------------------------- #
    # Staging / Pipe meta (for website UI)
    # --------------------------------------------------------------------------- #

    def upsert_staging_meta(self, org: str, sup: str, staging_name: str, meta: Dict[str, Any]) -> bool:
        """Upsert staging metadata and ensure it is indexed for listing."""
        if not (org and sup and staging_name):
            return False
        payload = dict(meta or {})
        payload.setdefault("organization", org)
        payload.setdefault("super_name", sup)
        payload.setdefault("staging_name", staging_name)
        payload["updated_at_ms"] = _now_ms()

        try:
            with self.r.pipeline() as p:
                p.set(RK.staging_doc(org, sup, staging_name), json.dumps(payload))
                p.sadd(RK.staging_index(org, sup), staging_name)
                p.execute()
            return True
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] upsert_staging_meta error: {e}")
            raise


    def get_staging_meta(self, org: str, sup: str, staging_name: str) -> Optional[Dict[str, Any]]:
        if not (org and sup and staging_name):
            return None
        try:
            raw = self.r.get(RK.staging_doc(org, sup, staging_name))
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] get_staging_meta error: {e}")
            return None
        if not raw:
            return None
        try:
            obj = json.loads(raw)
            return obj if isinstance(obj, dict) else None
        except Exception:
            return None

    def list_stagings(self, org: str, sup: str, *, count: int = 1000) -> List[str]:
        """List staging names from the staging index set."""
        if not (org and sup):
            return []
        try:
            names = self.r.smembers(RK.staging_index(org, sup)) or set()
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] list_stagings smembers error: {e}")
            return []
        return sorted({(n if isinstance(n, str) else n.decode('utf-8')) for n in names if n})

    def delete_staging_meta(self, org: str, sup: str, staging_name: str, *, count: int = 1000) -> int:
        """Delete staging meta and *all* related keys under the staging prefix.

        This removes the staging from the staging index set, deletes the staging meta key,
        and deletes any keys matching:
            supertable:{org}:lakes:{sup}:meta:staging:doc:{staging_name}:*
        Returns number of keys deleted (best-effort; does not include SREM).
        """
        if not (org and sup and staging_name):
            return 0

        deleted = 0
        try:
            # Remove from list index
            self.r.srem(RK.staging_index(org, sup), staging_name)
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] delete_staging_meta srem error: {e}")

        try:
            # Delete the base meta key
            deleted += int(self.r.delete(RK.staging_doc(org, sup, staging_name)) or 0)
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] delete_staging_meta del error: {e}")

        # Delete everything under the staging namespace (pipes, pipe meta set, etc.)
        pattern = RK.staging_subkey_pattern(org, sup, staging_name)
        deleted += self._delete_by_scan(pattern=pattern, count=count)
        return deleted

    def upsert_pipe_meta(
            self,
            org: str,
            sup: str,
            staging_name: str,
            pipe_name: str,
            meta: Dict[str, Any],
    ) -> bool:
        """Upsert pipe metadata and ensure it is indexed for listing under a staging."""
        if not (org and sup and staging_name and pipe_name):
            return False
        payload = dict(meta or {})
        payload.setdefault("organization", org)
        payload.setdefault("super_name", sup)
        payload.setdefault("staging_name", staging_name)
        payload.setdefault("pipe_name", pipe_name)
        payload["updated_at_ms"] = _now_ms()

        try:
            with self.r.pipeline() as p:
                p.set(RK.pipe_doc(org, sup, staging_name, pipe_name), json.dumps(payload))
                p.sadd(RK.pipe_index(org, sup, staging_name), pipe_name)
                p.execute()
            return True
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] upsert_pipe_meta error: {e}")
            raise

    def get_pipe_meta(self, org: str, sup: str, staging_name: str, pipe_name: str) -> Optional[Dict[str, Any]]:
        if not (org and sup and staging_name and pipe_name):
            return None
        try:
            raw = self.r.get(RK.pipe_doc(org, sup, staging_name, pipe_name))
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] get_pipe_meta error: {e}")
            return None
        if not raw:
            return None
        try:
            obj = json.loads(raw)
            return obj if isinstance(obj, dict) else None
        except Exception:
            return None


    def list_pipe_metas(self, org: str, sup: str, staging_name: str, *, count: int = 1000) -> List[Dict[str, Any]]:
        """List pipe metadata objects for a staging (back-compat).

        This is primarily used by SuperPipe to check for existing pipes.
        If a pipe has no stored dict meta (e.g. only defs list exists), a minimal
        payload with at least "pipe_name" is returned.
        """
        if not (org and sup and staging_name):
            return []
        out_metas: List[Dict[str, Any]] = []
        for name in self.list_pipes(org, sup, staging_name, count=count):
            meta = self.get_pipe_meta(org, sup, staging_name, name)
            if isinstance(meta, dict) and meta:
                out_metas.append(meta)
            else:
                out_metas.append(
                    {
                        "organization": org,
                        "super_name": sup,
                        "staging_name": staging_name,
                        "pipe_name": name,
                    }
                )
        return out_metas

    def list_pipes(self, org: str, sup: str, staging_name: str, *, count: int = 1000) -> List[str]:
        """List pipe names for a staging. Prefers the pipe index set; falls back to SCAN.

        Raises ``redis.RedisError`` when neither could be read to its end.
        """
        if not (org and sup and staging_name):
            return []
        try:
            names = list(self.r.smembers(RK.pipe_index(org, sup, staging_name)) or [])
            if names:
                return sorted({(n if isinstance(n, str) else n.decode('utf-8')) for n in names if n})
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] list_pipes smembers error: {e}")

        # Fallback: scan pipe definition keys.
        pattern = RK.pipe_pattern(org, sup, staging_name)
        seen = set()
        for keys in scan_pages(self.r, pattern, count):
            for k in keys or []:
                kk = k if isinstance(k, str) else k.decode("utf-8")
                if kk.endswith(":meta"):
                    continue
                name = kk.rsplit(":pipes:doc:", 1)[-1]
                if name:
                    seen.add(name)
        return sorted(seen)

    def delete_pipe_meta(self, org: str, sup: str, staging_name: str, pipe_name: str) -> int:
        """Delete a pipe meta key and remove it from the pipe index set."""
        if not (org and sup and staging_name and pipe_name):
            return 0
        try:
            self.r.srem(RK.pipe_index(org, sup, staging_name), pipe_name)
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] delete_pipe_meta srem error: {e}")
        try:
            return int(self.r.delete(RK.pipe_doc(org, sup, staging_name, pipe_name)) or 0)
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] delete_pipe_meta del error: {e}")
            return 0

    # ========================================================================= #
    # Spark Thrift cluster management (org-scoped: supertable:{org}:system:engine:thrifts)
    # ========================================================================= #

    def register_spark_cluster(self, org: str, cluster_id: str, config: Dict[str, Any]) -> None:
        """
        Register or update a Spark Thrift cluster for an organization.

        config should include:
            thrift_host: str       — hostname of the Thrift Server
            thrift_port: int       — port (default 10000)
            name: str              — human-readable name
            min_bytes: int         — minimum job size for this cluster (default 0)
            max_bytes: int         — maximum job size (default unlimited)
            status: str            — "active" | "draining" | "offline"
            s3_enabled: bool       — can read from S3/MinIO directly
        """
        if not org:
            raise ValueError("organization is required")
        try:
            doc = dict(config)
            doc["cluster_id"] = cluster_id
            doc["organization"] = org
            doc.setdefault("status", "active")
            doc.setdefault("thrift_port", 10000)
            doc.setdefault("min_bytes", 0)
            doc.setdefault("max_bytes", 0)
            doc.setdefault("s3_enabled", True)
            doc["modified_ms"] = _now_ms()
            self.r.hset(
                RK.engine_thrifts(org),
                cluster_id,
                json.dumps(doc, default=str),
            )
            logger.info(f"[redis-catalog] spark thrift registered: {org}/{cluster_id}")
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] register_spark_cluster error: {e}")
            raise



    def list_spark_clusters(self, org: str) -> List[Dict[str, Any]]:
        """Return all registered Spark Thrift clusters for an organization."""
        if not org:
            return []
        try:
            raw = self.r.hgetall(RK.engine_thrifts(org))
            clusters = []
            for _cid, data in raw.items():
                try:
                    clusters.append(json.loads(data))
                except json.JSONDecodeError:
                    pass
            return clusters
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] list_spark_clusters error: {e}")
            return []


    def delete_spark_cluster(self, org: str, cluster_id: str) -> bool:
        """Remove a registered Spark Thrift cluster. Returns True if it existed."""
        if not (org and cluster_id):
            return False
        try:
            removed = self.r.hdel(RK.engine_thrifts(org), cluster_id)
            if removed:
                logger.info(f"[redis-catalog] spark thrift deleted: {org}/{cluster_id}")
            return bool(removed)
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] delete_spark_cluster error: {e}")
            return False


    def select_spark_cluster(self, org: str, job_bytes: int, force: bool = False) -> Optional[Dict[str, Any]]:
        """
        Select an active Spark Thrift cluster for a job of the given size.

        Selection logic:
        1. Filter clusters where status == "active".
        2. If force=False: keep clusters whose size window contains the job,
           i.e. ``min_bytes <= job_bytes`` AND (``max_bytes == 0`` (unbounded)
           OR ``job_bytes <= max_bytes``).
        3. If force=True: skip size filtering (user explicitly requested Spark).
        4. Among the clusters that can take the job, pick one at **random** so
           load spreads evenly across the eligible fleet.
        """
        clusters = self.list_spark_clusters(org)
        candidates = []

        for c in clusters:
            if force:
                if not isinstance(c, dict) or c.get("status") != "active":
                    continue
                candidates.append(c)
            elif spark_cluster_accepts(c, job_bytes):
                candidates.append(c)

        if not candidates:
            return None

        # Any candidate fits the job window; spread load by picking at random.
        return random.choice(candidates)

    # ========================================================================= #
    # Spark Plug management (org-scoped: supertable:{org}:system:engine:plugs)
    # ========================================================================= #

    def register_spark_plug(self, org: str, plug_id: str, config: Dict[str, Any]) -> None:
        """
        Register or update a Spark Plug (PySpark notebook runtime).

        config should include:
            name: str              — human-readable name
            spark_master: str      — Spark master URL (e.g. spark://spark-master:7077)
            ws_url: str            — WebSocket URL (e.g. ws://host:8010/ws/spark)
            webui_url: str         — Spark Master Web UI URL (optional)
            status: str            — "active" | "draining" | "offline"
        """
        if not org:
            raise ValueError("organization is required")
        try:
            doc = dict(config)
            doc["plug_id"] = plug_id
            doc["organization"] = org
            doc.setdefault("status", "active")
            doc.setdefault("spark_master", "spark://localhost:7077")
            doc.setdefault("ws_url", "ws://localhost:8010/ws/spark")
            doc.setdefault("webui_url", "")
            doc["modified_ms"] = _now_ms()
            self.r.hset(
                RK.engine_plugs(org),
                plug_id,
                json.dumps(doc, default=str),
            )
            logger.info(f"[redis-catalog] spark plug registered: {org}/{plug_id}")
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] register_spark_plug error: {e}")
            raise





    def set_table_config(
            self,
            org: str,
            sup: str,
            simple: str,
            config: Dict[str, Any],
    ) -> bool:
        """Store per-table configuration (primary keys, dedup mode, etc.).

        The config dict is stored as a JSON string under a dedicated key.
        Existing config is fully replaced (last-write-wins).
        """
        if not (org and sup and simple):
            return False
        try:
            doc = dict(config)
            doc["modified_ms"] = _now_ms()
            self.r.set(
                RK.meta_table_config(org, sup, simple),
                json.dumps(doc, default=str),
            )
            return True
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] set_table_config error: {e}")
            return False

    def get_table_config(
            self,
            org: str,
            sup: str,
            simple: str,
    ) -> Optional[Dict[str, Any]]:
        """Retrieve per-table configuration.

        Returns None if no config has been set for this table.
        """
        if not (org and sup and simple):
            return None
        try:
            raw = self.r.get(RK.meta_table_config(org, sup, simple))
            if raw:
                return json.loads(raw)
        except (redis.RedisError, json.JSONDecodeError) as e:
            logger.error(f"[redis-catalog] get_table_config error: {e}")
        return None

    # ========================================================================= #
    # Engine runtime configuration (DuckDB memory, threads, caches, thresholds)
    # ========================================================================= #

    # Canonical field names and their env-var counterparts.  Used by the
    # resolver in engine_common to fall back to os.getenv when a field
    # is absent from Redis.
    # DuckDB runtime pragmas.  The "lite"/"pro" split is historical: there is
    # one DuckDB engine now, and "lite" remains its section name so existing
    # stored configuration keeps resolving.
    DUCKDB_CONFIG_FIELDS = (
        "duckdb_memory_limit",
        "duckdb_io_multiplier",
        "duckdb_threads",
        "duckdb_http_timeout",
        "duckdb_external_cache_size",
    )
    DUCKDB_ENGINES = ("lite",)

    def set_engine_config(
            self,
            org: str,
            engine: str,
            config: Dict[str, Any],
    ) -> bool:
        """Store DuckDB runtime configuration ("lite" is the one section).

        Org-level system scope: one engine document per organization, applied
        globally across all supertables (not per-supertable).

        Only the requested engine's section is replaced; the other engine's
        section and the shared auto-pick thresholds are preserved.  Within the
        section it is a full replace (last-write-wins) — omitting a field clears
        its Redis override so it falls back to env / default at read time.

        Only recognised DuckDB fields (see DUCKDB_CONFIG_FIELDS) are persisted —
        unknown keys are silently dropped to prevent injection of arbitrary
        settings.
        """
        if not org:
            return False
        engine = (engine or "").strip().lower()
        if engine not in self.DUCKDB_ENGINES:
            return False
        try:
            from supertable.engine.engine_config import normalize_memory_size

            # Whitelist recognised DuckDB fields only for this engine section.
            section = {
                k: config[k]
                for k in self.DUCKDB_CONFIG_FIELDS
                if k in config and config[k] is not None and str(config[k]).strip() != ""
            }
            # Memory-size fields arrive from the UI as bare numbers (GB).  Persist
            # them already unit-suffixed so the stored document is DuckDB-valid and
            # never yields a `PRAGMA memory_limit='2'` ParserException downstream.
            if "duckdb_memory_limit" in section:
                section["duckdb_memory_limit"] = normalize_memory_size(
                    section["duckdb_memory_limit"], default="1GB"
                )
            if "duckdb_external_cache_size" in section:
                normalized_cache = normalize_memory_size(
                    section["duckdb_external_cache_size"], default=""
                )
                if normalized_cache:
                    section["duckdb_external_cache_size"] = normalized_cache
                else:
                    section.pop("duckdb_external_cache_size")
            def update(document):
                document[engine] = section
                document["modified_ms"] = _now_ms()
                return document, True

            return self._update_json_cas(RK.engine_duckdb(org), dict, update)
        except redis.RedisError as e:
            logger.error(f"[redis-catalog] set_engine_config error: {e}")
            return False

    def get_engine_config(
            self,
            org: str,
    ) -> Optional[Dict[str, Any]]:
        """Retrieve engine runtime configuration (org-level system scope).

        Returns None if no config has been stored for this organization.
        """
        if not org:
            return None
        try:
            raw = self.r.get(RK.engine_duckdb(org))
            if raw:
                return json.loads(raw)
        except (redis.RedisError, json.JSONDecodeError) as e:
            logger.error(f"[redis-catalog] get_engine_config error: {e}")
        return None


#: The reads ``RedisCatalog.rbac_access_read`` stands for, as the class defines
#: them (``RedisCatalog._reads_are_its_own``).
_ACCESS_READ_STANDS_FOR: Dict[str, Any] = {
    name: getattr(RedisCatalog, name)
    for name in (
        "get_root",
        "rbac_get_role_ids_by_type",
        "rbac_get_superadmin_role_id",
        "rbac_get_role_id_by_name",
        "get_role_details",
        "_role_from_hash",
        "_decode_member",
    )
}

#: The calls ``RedisCatalog.root_and_leaves_exist`` and
#: ``RedisCatalog.get_root_and_leaf_items`` stand for, as the class defines
#: them (``RedisCatalog._table_reads_are_its_own``).
_TABLE_READS_STAND_FOR: Dict[str, Any] = {
    name: getattr(RedisCatalog, name)
    for name in (
        "root_exists",
        "leaf_exists",
        "_leaf_exists_raw",
        "get_root",
        "_resolve_replica_info",
        "_replica_info_of",
        "get_leaf_items",
        "_leaf_items",
    )
}

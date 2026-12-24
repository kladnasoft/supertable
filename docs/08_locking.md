# Locking

Normal table writes coordinate through Redis even when the data backend is local. The catalog owns a `RedisLocking` instance and exposes locks for simple tables and staging areas. `FileLocking` is also exported as a standalone implementation, but the table writer does not select it based on storage type.

Sources: [Redis locks](../supertable/locking/redis_lock.py), [file locks](../supertable/locking/file_lock.py), [catalog wrappers](../supertable/redis_catalog.py), [writer](../supertable/data_writer.py).

## Acquire, verify, and release a table lock

```python
from supertable.redis_catalog import RedisCatalog

catalog = RedisCatalog()
token = catalog.acquire_simple_lock(
    "acme", "sales", "orders", ttl_s=30, timeout_s=60, for_write=True
)
if token is None:
    raise TimeoutError("The table lock could not be acquired")

try:
    if not catalog.verify_simple_lock("acme", "sales", "orders", token):
        raise RuntimeError("The table lock was lost")
    # Perform the operation protected by this lock.
finally:
    catalog.release_simple_lock("acme", "sales", "orders", token)
```

Each acquisition creates a fresh UUID-hex token, or uses the one passed as `token=`. Redis `SET key token NX EX ttl` succeeds only while the key is absent. A held lock is identified by both its key and token; a second acquire call is not reentrant.

`for_write=True` is what `write()` and `compact()` pass: the lock is then taken by a script that also looks for a pending drop of the table or of the lake, and raises `DeletionInProgressError` when it finds one. Releasing a table lock also gives up the storage claim that was taken under its token.

| Method | Result and defaults |
| --- | --- |
| `acquire(key, ttl_s=30, timeout_s=30, retry_interval=0.05, *, token=None)` | Token on success; `None` when another owner held the lock until the deadline; raises when Redis refuses the request or does not answer |
| `is_held(key, token)` | True only if Redis holds that token and it has not been recorded as lost |
| `is_known_lost(key, token)` | True when the heartbeat has recorded that token's loss of the key; no Redis call |
| `release(key, token, strict=False)` | True only when a Lua comparison deletes the matching token. With `strict=True` an error of Redis is raised instead of returning false; the local renewal has stopped either way |
| `extend(key, token, ttl_ms)` | True only when a Lua comparison renews the matching token with `PEXPIRE` |

TTL and acquire timeout are converted to whole seconds and clamped to at least one second, so `timeout_s=0` still waits for up to a second. The retry loop uses wall-clock time. `is_held()` returns false on a Redis error, and so do `release()` without `strict` and `extend()`.

Only a held lock is waited for. A request that Redis refuses raises at once, with the error Redis gave and an ERROR line in the log: no memory left (`OOM`), a disk Redis cannot save to (`MISCONF`), too few replicas in step (`NOREPLICAS`), a read-only server (`READONLY`), missing rights (`NOPERM`), a missing or wrong password (`NOAUTH`, `WRONGPASS`). Nothing was written, and the call can be repeated once the cause is gone. A lost connection, a timeout, a failover that Sentinel handles and the refusals that end by themselves (`BUSY`, `LOADING`, `MASTERDOWN`, `CLUSTERDOWN`, `TRYAGAIN`) are tried again until the deadline; the first is logged as a warning. If the deadline comes without an answer, `acquire()` raises `TimeoutError` with the last error as its cause.

Releasing an expired token cannot delete a new owner's token: comparison and deletion run inside one Lua invocation. Extension applies the same token comparison before changing expiry.

## Automatic renewal and lost ownership

After the first successful acquisition, the lock manager starts a daemon heartbeat thread. It tracks each held key with its token and TTL in milliseconds. It renews all held entries every half of the smallest TTL, with a minimum interval of one second.

When a renewal fails, because the key no longer holds the token or because Redis did not answer the request, the manager removes that token from its held set and records it as lost. Up to 1,024 lost `(key, token)` pairs are retained. Subsequent `is_held()` checks for those pairs immediately return false. The heartbeat does not reacquire a lost lock or interrupt application code already running.

The heartbeat stops when the held set is empty: after the last release, and after it has itself recorded the loss of the last held token. A lock acquired while it stops starts a new heartbeat. One `atexit` handler attempts to release the tokens still held at process exit. It tracks each manager while that manager holds a lock. A process exit that bypasses cleanup leaves expiry as the recovery mechanism.

Every holder of a table lock creates the token before acquisition so its cleanup can release it even when an interrupt reaches the caller before `acquire_simple_lock()` returns: `write()`, `compact()`, `MirrorFormats.refresh_parquet_manifest()`, the recovery of a published write's outputs, `SimpleTable.delete()` and `resume_delete()`, and the set-up of a lake's roles. Each sends the token-checked release up to three times, until one sending has returned or raised an ordinary exception, and propagates the interrupt. Each further sending is made from a `finally` clause that begins with `try`, because CPython 3.10 raises a pending interrupt at the first instruction of a clause that an exception enters unless that instruction opens a `try`. An interrupt stops one sending at most, so a lock stays renewed until the process exits only when three interrupts each stop one. Two interrupts that arrive within a few instructions of each other inside one of the lock manager's own `with` blocks can leave that block's lock locked, because CPython 3.10 raises the second at the first instruction of the block's exit: every later call that needs it then waits, the heartbeat's included, so the lease runs out in Redis, and a holder that sends the release again waits in that sending. The lock manager stops renewing a token even when its release request fails. The Redis TTL then governs recovery.

An explicit `extend()` renews Redis for that call; it does not update the TTL stored for future heartbeat renewals. Very short TTLs should be evaluated against the one-second minimum heartbeat interval.

A process that can never finish its write must not take the lock, for the heartbeat would renew it until the process is killed. A writer in a child forked from a process that had used Polars is one, and is refused first; see [writers in forked processes](06_data_writer.md#writers-in-forked-processes).

## Writer publication boundary

`DataWriter.write()` and `DataWriter.compact()` acquire a simple-table lock using a 30-second TTL and a 60-second acquisition timeout. They release it in `finally`. The lock covers reading the current snapshot, generating data and metadata, publishing the leaf, and bumping the root version.

The writer publishes through `RedisCatalog.commit_leaf_and_bump_root()`: one Lua script compares the lock token with the lock key, replaces the leaf and bumps the root version. A token that no longer holds the lock, or whose loss the heartbeat recorded (`is_known_lost()`, asked before the script is sent), raises `LockLostError`, and nothing is published. The comparison and the publication being one script, no other writer can take the lock between them.

The same script compares the version of the leaf the snapshot was built from, so a table that was published to since this writer read it is not overwritten even when the lock key holds this writer's token (`SnapshotSupersededError`). Only a commit whose answer was lost is retried, using the same script and comparisons; a definite refusal is not. Before concluding an unanswered attempt, the writer gives up the lock (`give_up_simple_lock()`) and then reads the leaf/snapshot ancestry or operation receipt, so a commit still on its way finds the lock gone. See [what a failed commit means](06_data_writer.md#what-a-failed-commit-means).

The script also refuses to publish for a table or a lake with a pending drop (`DeletionInProgressError`), and for a lake that has become a live replica or was set read-only since the write began (`PermissionError`).

Atomic publication is mandatory. A missing lock token, or a catalog without `commit_leaf_and_bump_root`, refuses the write before either the leaf or root changes. After an error or a reply that is not understood, the writer reads the table to see whether the commit is in. The commit script performs ownership and expected-version checks together with publication; there is no compatibility path that performs those as separate Redis operations. See [catalog consistency](05_redis_catalog.md) for the exact atomic operations.

## Lock key scope

| Resource | Key |
| --- | --- |
| Simple table | `supertable:<org>:lakes:<sup>:lock:leaf:doc:<simple>` |
| Stage and its pipes | `supertable:<org>:lakes:<sup>:lock:stage:doc:<stage>` |

Different simple tables use different keys. `RoleManager` also uses a leaf lock named `roles_init` while initializing the superadmin role. Builders and name constraints are described in [Redis layout](16_redis_layout.md).

## Staging and pipe locks

[Staging](../supertable/staging_area.py) and [SuperPipe](../supertable/super_pipe.py) take the same stage key in their own `_with_lock()`, through the catalog's `RedisLocking` with its heartbeat. Staging mutations and pipe-definition mutations therefore wait for one another.

| Caller | Lease | When the stage is busy |
| --- | --- | --- |
| `Staging._with_lock()` | 30 seconds, renewed | Tries again for up to one second, then raises `RuntimeError` |
| `SuperPipe._with_lock()` | 10 seconds, renewed | Tries again for up to one second, then raises `RuntimeError` |

Both ask Redis whether the lock is still theirs before a change and once more after the operation, and raise `LockLostError` when it is not. On local storage each file change of a stage asks as well, and on every storage each removal when a stage is deleted. An operation that has already changed something when the lock is lost is not undone; an upload takes its own file out of the index again ([ingestion](07_ingestion.md)). The token-checked release is in `finally`.

## FileLocking

```python
from supertable.locking import FileLocking

locks = FileLocking("/tmp/supertable-locks")
token = locks.acquire("import-orders", ttl_s=30, timeout_s=10)
if token is None:
    raise TimeoutError("Import is already locked")
try:
    owner = locks.who("import-orders")
finally:
    locks.release("import-orders", token)
```

`FileLocking(working_dir, lock_file_name=".lock.json", retry_interval=0.1)` creates the working directory and maintains a JSON array in its lock file:

```json
[{"res": "import-orders", "exp": 1770000030, "tok": "example-token"}]
```

`res` is the resource name, `exp` is an integer epoch-second expiry, and `tok` is the owner token. Mutations acquire an exclusive `fcntl.flock`, read and rewrite the array, flush, and call `fsync`. Reads take a shared file lock. Invalid JSON is treated as an empty array.

Acquisition purges expired records, then inserts a record only if that resource has no live owner. It retries until timeout and returns a token or `None`. The constructor clamps its retry interval to at least 10 ms. `who(key)` returns a current nonexpired token or `None`; this implementation has no `is_held()` method. Release and extension require matching resource and token.

A heartbeat renews held records at half its configured TTL, with a minimum one-second interval. Unlike the Redis implementation, one TTL is shared across the instance: the latest successful acquisition sets the heartbeat TTL for every held resource. Extension converts milliseconds to integer seconds with a minimum of one second. It can renew an expired matching record that has not yet been purged.

File locking depends on Unix `fcntl` and on every participant sharing the same lock file with working filesystem lock semantics. It does not coordinate with Redis locks. It also has no lost-token cache or automatic exception in the protected operation when renewal fails.

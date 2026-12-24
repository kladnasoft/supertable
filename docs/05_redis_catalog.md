# Redis catalog

`RedisCatalog` stores current table pointers, root versions, table settings, RBAC records, staging and pipe definitions, sharing records, and engine configuration. Its data lives in ordinary Redis strings, hashes, and sets. Parquet data and historical snapshot JSON live in the selected storage backend.

Sources: [RedisCatalog](../supertable/redis_catalog.py), [RedisConnector](../supertable/redis_connector.py), [key builders](../supertable/redis_keys.py). Read [Redis layout](16_redis_layout.md) for exact keys and [locking](08_locking.md) for concurrency behavior.

## Connection setup

```python
from supertable.redis_catalog import RedisCatalog

catalog = RedisCatalog()
if not catalog.ping():
    raise ConnectionError("Redis is unavailable")
root = catalog.get_root("acme", "sales")
leaf = catalog.get_leaf("acme", "sales", "orders")
```

The main connector reads host, port, database, username, password, SSL, URL, and Sentinel settings from the imported settings object. It shares clients through a process-local configuration-keyed cache. `close_all_redis_clients()` clears the cache, disconnects pools, and closes clients. Responses are always decoded to text.

`RedisOptions` derives connection attributes in `__post_init__`; its host and similar fields are not constructor override arguments. A nonempty `SUPERTABLE_REDIS_URL` accepts `redis://` or `rediss://`; its host, port, database, username, and password override the split settings where present, and the scheme selects whether TLS is enabled. URL credentials are percent-decoded, and a username without a password is dropped. The connector does not use `SUPERTABLE_REFLECTION_REDIS_URL`. It forces `decode_responses=True` and `sentinel_strict=True`, independently of the declared strict setting. See [configuration](02_configuration.md) for the complete connection rules.

With Sentinel enabled and at least one parsed `host:port`, the connector discovers the configured master and retries `PING` for roughly three seconds. Discovery failure raises under the forced strict mode, and so does enabling Sentinel without any parsed hosts. The TLS setting holds for the Sentinels and for the master. `redis_infra` makes its client the same way (`sentinel_master_client()` in the connector module); see [configuration](02_configuration.md) for what each does when the Sentinels do not answer.

`RedisCatalog(client=...)` takes a client that exists already in place of one from the connector.

## Root and leaf records

A root is a JSON string at `meta:root` within a lake namespace:

```json
{"version": 0, "ts": 1770000000000}
```

`ensure_root()` creates that record with one `SET ... NX=True`, which initializes it only when the key is absent. Additional root flags can include `read_only`, `clone_type`, `cloned_from`, and `replica_tables`. `update_root_flags()` merges supplied fields with a bounded `WATCH`/`MULTI` transaction and retries conflicts against the latest document. `bump_root()` uses Lua to increment `version` and replace `ts` while retaining existing fields.

`bump_root()` and every commit change those two values in the stored text and nothing else in it, so a flag keeps its exact form. They refuse a root whose text they cannot change that way: one that is not a JSON object, that has no whole-number `version` at its top level, or that names `version` or `ts` twice there. The error is a `redis.ResponseError` that names the reason; nothing is stored, and no table of the lake can be written until the root is repaired. The library does not write such a root by itself. When the text is still a JSON object, `update_root_flags(org, sup, {"version": n})` stores it again in the right form, where `n` is a whole number above the last version the root had; otherwise put back the root from a copy.

A leaf at `meta:leaf:doc:<simple>` identifies the current simple-table snapshot:

```json
{
  "version": 4,
  "ts": 1770000000000,
  "path": "acme/sales/tables/orders/snapshots/tables_example.json",
  "payload": {
    "simple_name": "orders",
    "snapshot_version": 4,
    "previous_snapshot": "acme/sales/tables/orders/snapshots/tables_previous.json",
    "resources": []
  }
}
```

The example is a reduced record. The payload produced by the table writer also includes schema, tombstone and statistics references, timestamps, location, and optional lineage. `version` is the Redis leaf update counter; `snapshot_version` is maintained in the JSON snapshot. They are separate fields, not one shared counter.

The record is stored on one line, in the order `version`, `ts`, `path`, `payload`; the example is laid out for reading. The payload is the snapshot document value for value: it is stored as the JSON text the writer serialised, and the script that stores it does not decode it. A leaf written by a release up to 3.5.7 went through Redis's `cjson` on the way in, which changed it: an empty list was stored as `{}`, an integer of 15 digits or more as a rounded float, a float without its digits past the fourteenth, and keys in another order. Readers parse both forms.

`get_leaf()` returns the decoded record, or `None` when there is no leaf; a Redis error raises. `SimpleTable.get_simple_table_snapshot()` first uses an inline payload with a list-valued `resources` field, including an accepted nested `payload.snapshot` shape. Otherwise it reads `path` from storage. The pointer must still contain a path even when the payload is inline.

## Publication and atomic operations

The methods named `set_leaf_path_cas()` and `set_leaf_payload_cas()` atomically increment and replace a leaf using Lua. They do not accept an expected version, compare against a caller's previous value, or verify a lock token. For a missing leaf, their initial result is version `0`; for an existing valid leaf, it is the old version plus one.

`commit_leaf_and_bump_root()` verifies the table lock and checks for deletion intents. It builds the leaf and root with the same serialization rules as the standalone methods, then publishes them with one `MSET`. The script can include a claimed operation's terminal receipt in that command. A lost lock raises `LockLostError`. A changed base leaf raises `SnapshotSupersededError` when `expected_version` is supplied. A pending drop raises `DeletionInProgressError` and a live replica raises `PermissionError` before publication. The writer uses the entry and its ancestry to reconcile ordinary commits and the receipt for ID-enabled commits.

`path_only=True` publishes a leaf that points to the snapshot JSON. `over_nothing=True` creates the first leaf at version 1 and requires an empty catalog entry. `give_up_simple_lock()` propagates a Redis connection error so the writer can tell an unavailable release from an expired lock. `create_leaf_if_absent()` supports an explicitly created empty table; it raises `DeletionInProgressError` while a drop of the table or the lake is pending. `remove_created_leaf()` compares the original snapshot path and current lock before removing such an entry. `remove_created_leaf_once_unlocked()` compares the path and requires an unheld lock. The ordinary first write creates its leaf at publication.

`set_leaf_payload_cas()` reads the old version from the first bytes of the leaf it replaces when that leaf begins `{"version":N` and ends as a JSON object does, which every leaf it writes does; it then neither fetches nor decodes the old leaf, so Redis is busy for a short time only, also for a table of many files. Any other value in the key (a leaf written by a release up to 3.5.7 or by `set_leaf_path_cas()`, one written by hand) is fetched and decoded; one that is not JSON counts as no leaf, and the version starts at `0`.

The script calls `GETRANGE` as well as `GET` and `SET`. A Redis user restricted to named commands needs it allowed (it belongs to the `@read` and `@string` categories); without it the script fails, and the writer falls back to a path-only leaf on every commit.

| Operation | Atomic portion | Separate work |
| --- | --- | --- |
| `set_leaf_path_cas()` | Read version and replace `{version, ts, path}` in one Lua script | Does not retain an existing inline payload |
| `set_leaf_payload_cas()` | Read version and replace `{version, ts, path, payload}` in one Lua script | Payload JSON is encoded before the script and stored as that text; serialization failure supplies `{}`; a payload holding a number that is not finite (NaN, Infinity) raises `redis.ResponseError` and stores nothing |
| `bump_root()` | Read, increment, preserve flags, and replace root in one Lua script | Independent of leaf publication. A root whose text it cannot change raises `redis.ResponseError` and stays as it is |
| `commit_leaf_and_bump_root()` | Check the lock token, deletion intents, expected leaf and optional receipt claim. Publish the leaf, incremented root and optional terminal receipt with one `MSET`. | A non-finite value in the inline payload raises `LeafPayloadNotStorable` before Redis is called. The fenced script also supports path-only publication. |
| `store_schema_and_read_mirrors()` | With a lock token, one fenced Lua script stores the schema and table name, reads mirror formats, and claims storage when mirroring is enabled. Without a token, a non-transactional pipeline sends `SET`, `SADD`, and `GET` in one round trip | Returns the enabled formats as `get_mirrors()` does. In the unfenced form, a refused command raises after all three were sent |
| `reserve_rowids(count)` | Redis `INCRBY` reserves a contiguous range | No rollback when subsequent file creation fails |
| `ensure_root()` | One `SET` with `NX=True` | An existing root is left unchanged |
| `update_root_flags()` | `WATCH`, JSON merge, and `MULTI`/`SET` | Bounded conflict retries; exhaustion raises |

For positive `count`, `reserve_rowids()` returns the first ID in the reserved range. An unused sequence starts at `1`; nonpositive counts return `0` without incrementing it.

The writer's publication sequence is:

1. Acquire the simple-table lock and load the current snapshot.
2. Write new data, tombstones/statistics as needed, and a new snapshot JSON object.
3. Call `commit_leaf_and_bump_root()` to check the lock, deletion intents, and base version (or absence for a first write), then publish the leaf and incremented root with one `MSET`. Inline payload is attempted first; a payload Redis cannot store is retried as path-only publication by the same fenced script. An ID-enabled commit includes its terminal receipt in that write.
4. Retry a commit whose answer was lost, then fence further publication by giving up the lock and determine the outcome from the leaf/snapshot ancestry or operation receipt. An outcome that cannot be established raises `CommitOutcomeUnknownError`.
5. Update schema and table-name acceleration keys, then synchronize mirrors. The same round trip says which mirrors are on and whether an earlier output failure is on record, which the write then clears. If settlement published the snapshot but lost the lock, recover the current snapshot's outputs rather than writing the stale attempt's outputs.
6. Release the lock if still held and enqueue monitoring outside the lock.

Leaf and root publication are atomic in Redis, but storage writes, post-publication acceleration keys, and mirrors are separate actions. Files written before a publication that was sent and failed can remain unreferenced; those of a write that failed before it are removed. Schema/table-name or mirror failures do not roll the leaf back: the write returns, and `DataWriter.last_output_status` has the failure and the snapshot path that supports recovery. Table readers should derive the current snapshot from the leaf, rather than infer a transaction from matching counters.

## Snapshot history

Every `SimpleTable.update()` sets `previous_snapshot` to the prior snapshot path, increments `snapshot_version`, and writes a new JSON snapshot. Redis retains the current leaf rather than a history list.

A caller can follow the chain through storage:

```python
from supertable.simple_table import SimpleTable
from supertable.super_table import SuperTable

st = SuperTable("sales", "acme", create_if_missing=False)
table = SimpleTable(st, "orders", create_if_missing=False)
snapshot, path = table.get_simple_table_snapshot()
seen = set()

while path and path not in seen:
    seen.add(path)
    print(snapshot["snapshot_version"], path)
    path = snapshot.get("previous_snapshot")
    if path:
        snapshot = st.read_simple_table_snapshot(path)
```

The snapshot chain is metadata history. Following it can raise if a previous JSON object was removed, and referenced Parquet resources must still exist to read historical data. This catalog does not provide a historical-version selector or a transaction that pins a snapshot chain and its objects.

## Replica reads

When a root has `clone_type="replica"` and a different nonempty `cloned_from`, `get_leaf()`, `leaf_exists()`, and leaf scanning read the source super-table's leaves. A nonempty list in `replica_tables` filters permitted simple names; a missing or empty list means no table-name restriction here. A Redis error reading the root raises from these calls rather than sending them to the replica's own, empty namespace.

Table mutations refuse a replica root that redirects reads, regardless of its `read_only` flag. Keep `read_only: true` on replica roots when older clients still use the lake.

`create_leaf_if_absent()` checks the root in the same Redis script as the bootstrap write. A live replica cannot publish a bootstrap leaf in its own namespace.

Root retrieval remains at the requested namespace. Replica lookup is a single source redirection, not recursive source resolution. `find_readonly_clones()` scans roots in one organization and returns those whose `read_only` flag is truthy and whose `cloned_from` matches the source. These catalog primitives read and write metadata; they do not perform storage copying themselves.

## Enumeration and failure behavior

`scan_leaf_keys()` uses Redis `SCAN` with the lake's leaf pattern. `scan_leaf_items()` batches `GET` calls and yields dictionaries containing `simple`, `version`, `ts`, `path`, and `payload`. Missing or malformed entries in those batches are skipped. `SCAN` is incremental and is not a consistent snapshot of a changing namespace: a table created or dropped while a listing runs may or may not appear in it. Redis may also return a key more than once while the database is being resized; `scan_leaf_keys()` skips a key it has already yielded, so one call lists each leaf once, and `scan_leaf_items()` fetches and yields it once. `find_readonly_clones()` and the package-level lake and table listings, `list_supers()` and `list_tables()`, do the same. None of them passes a part of a listing for the whole: a connection that drops is made up for once by scanning from the start again, and a listing that cannot be finished raises `redis.RedisError`. `SCAN` also walks every key of the Redis database whatever its pattern, so listing one lake costs time in proportion to everything stored beside it.

`get_leaf_items(org, sup, simples)` returns the same dictionaries for the tables named in `simples`, without `SCAN`: it reads the root for replica resolution, then fetches the named leaf keys together in one `MULTI`/`EXEC`. Names are matched exactly and come back in the order given, each once. A name with no leaf is left out, and so is a name `redis_keys` does not accept as a key segment, since no leaf key is built under one. Replica lakes resolve as they do for the scan, including the `replica_tables` filter. Use it when the table names are known; `DataEstimator` does, and falls back to a lake listing when the named lookup has no snapshot. A table named like its SuperTable still resolves to its exact leaf.

`root_and_leaves_exist(org, sup, simples)` and `get_root_and_leaf_items(org, sup, simples)` are what a query asks about its tables, each in one round trip. The first returns `(root_exists, {name: leaf_exists})`: what `root_exists()` answers and, for each name, what `leaf_exists()` answers, from one `MULTI`/`EXEC` of `EXISTS` and `GET` of the root and `EXISTS` of each leaf. The second returns `(root_exists, items)`: what `root_exists()` answers and what `get_leaf_items()` returns, from one `MULTI`/`EXEC` of `EXISTS` and `GET` of the root and `GET` of each leaf. They send the commands the separate calls send, answered at one moment instead of one after another. For a replica the leaves are asked for again under the source lake, in a second transaction, and what the first found under the replica's own name is not used. `root_and_leaves_exist()` raises `ValueError` for a name no key can be built from, where `leaf_exists()` raises it (a replica is not asked for a table it was not given, whatever the table is called); `get_root_and_leaf_items()` leaves such a name out, as `get_leaf_items()` does. Both raise `NotImplementedError`, with nothing sent, on a subclass, on a catalog where one of the calls they stand for (`root_exists`, `leaf_exists`, `get_root`, `get_leaf_items`, replica resolution and the helpers under them) has been replaced on the class or on the object, and where `exists` or `get` has been replaced on the Redis client or the client is no `redis.Redis` (`_table_reads_are_its_own()`): whoever changed one of them is asked the changed one. The client's `pipeline` is not looked at, since both methods open one as `get_leaf_items()` does. `DataReader` and `DataEstimator` use the two methods and make the separate calls whenever one of them is not to be had.

Failure handling varies by method:

| Methods | Redis failure behavior |
| --- | --- |
| `root_exists()`, raw leaf existence, `ensure_root()`, leaf publication, `bump_root()`, `update_root_flags()` | Log and raise |
| `get_root()`, `get_leaf()` and raw leaf retrieval, `get_share()`, `get_linked_share()` | Log and raise; `None` means the key is absent. Malformed JSON raises the decoder's error |
| Replica resolution in `get_leaf()`, `leaf_exists()`, `get_leaf_items()`, and leaf scans | Raise; a malformed root reads as no replica |
| `get_leaf_items()` | Log and raise; a named leaf that is absent or malformed is left out of the result |
| `root_and_leaves_exist()`, `get_root_and_leaf_items()` | Log and raise; one command Redis refuses (a key holding another kind of value) fails the whole transaction. An answer that is not the transaction's replies raises `redis.ResponseError` without a log line. A malformed root reads as no replica. Nothing is written |
| `list_shares()`, `list_linked_shares()` | Log and raise, for the index or any one document; an indexed document that is missing or malformed is skipped |
| `commit_leaf_and_bump_root()` | Log and raise, with the leaf and the root as they were: the script reads everything it reads before its first write. `LockLostError` when the token does not hold the lock, `SnapshotSupersededError` when the leaf is not at the expected version. `redis.ResponseError` when the text of the root cannot be changed ([root records](#root-and-leaf-records)). An error of the connection says nothing of the kind: the script may have run |
| Commit during a drop | `DeletionInProgressError` leaves the catalog unchanged. Resume the table or lake drop. |
| Commit to a live replica | `PermissionError` leaves the catalog unchanged. Submit the mutation to the writable source. |
| Commit to a lake that was set read-only since the write was let in | `PermissionError` leaves the catalog unchanged. |
| Commit with `SUPERTABLE_REDIS_WAIT_REPLICAS` set that too few replicas confirm | `CommitNotReplicatedError`; the snapshot is published. See [what Redis has to keep](#what-redis-has-to-keep). |
| `get_mirrors()`, and the read inside `store_schema_and_read_mirrors()` | Propagate Redis command failures. A value that cannot be decoded still yields an empty format list. |
| `rbac_access_read()` | Log and raise; a key holding another kind of value fails the whole read. An answer that is not the script's five values raises `redis.ResponseError` without a log line; a subclass, a catalog with one of the reads it stands for replaced (on the catalog or on its Redis client), and a Redis that does not run a script sent as a read raise `NotImplementedError` with nothing sent and nothing logged. A refusal by Redis that is not about a key of another kind is remembered for a minute, during which the read is not sent. Nothing is written |
| `get_role_details()` | Log and raise: `PermissionError` when Redis denies access to the key, `ValueError` for a key holding another kind of value, otherwise a Redis error without the server's address. `None` means a role without a document |
| `register_spark_cluster()`, `register_spark_plug()` | Log and raise. Releases before 4.0.0 logged and returned as if the registration was stored |
| `ping()` | Return false |
| Listings with `SCAN` (leaf scans and batches, read-only clones, pipes, `list_supers()`, `list_tables()`) | Started again once after a dropped connection or a timeout; otherwise raise. A listing that ends is complete |
| Many metadata getters | Return `None`, an empty list, or defaults |
| Several metadata mutation helpers | Return false or a partial deletion count |

A missing result from a getter is therefore not universally proof that the resource is absent. Existence checks deliberately propagate connection errors. Callers should use the method's actual contract when deciding whether creation is appropriate.

## What Redis has to keep

Redis is where a table is, not a cache of it. The storage holds the data files and snapshots; which snapshot is a table's current one, the roles, users, tokens and shares are in Redis alone. A write is done when the Redis master has the commit. What Redis loses after that, SuperTable loses: a table goes back to an older snapshot, and the next write goes on from there without an error, or the lake is not found at all. The files stay in the storage, and there is no command that rebuilds the catalog from them.

The defaults of the official `redis` image do not suit this: without a configuration it saves a snapshot now and then and keeps no log, so a crash loses everything since the last save. Production needs:

| Setting | Why |
| --- | --- |
| `appendonly yes`, `appendfsync everysec` | Keeps every write in a log on disk. A crash of the server loses at most about the last second; `appendfsync always` loses nothing and makes every write wait for the disk. The data directory has to be a volume that outlives the container. |
| `maxmemory-policy noeviction` | Any other policy lets Redis delete catalog keys to make room. |
| a second and third server with Sentinel, or a managed Redis with replicas | Replaces a master that is lost. |
| `min-replicas-to-write 1`, `min-replicas-max-lag 10`, with two or more replicas | Replication is asynchronous. A master that is cut off from its replicas goes on accepting writes that the failover then discards; with this it stops within about ten seconds and refuses them (`NOREPLICAS`, raised at once by the write). With a single replica, losing the replica stops all writes. |
| regular copies of the append-only files or an RDB file, kept elsewhere | Against deletion by mistake. |

On a server that runs without the log, copy `dump.rdb` to a safe place, turn the log on with `CONFIG SET appendonly yes` and wait until `INFO persistence` says `aof_enabled:1`, `aof_rewrite_scheduled:0`, `aof_rewrite_in_progress:0` and `aof_last_bgrewrite_status:ok`, all four at once; then put it into the configuration file. While a snapshot is being saved the log is only scheduled, and none is in progress then. A restart with `appendonly yes` only in the file starts from an empty log and with an empty database.

`SUPERTABLE_REDIS_WAIT_REPLICAS` closes the rest of the gap, the moment between the master's answer and the replica's copy. Set to `n`, each commit of a write or a compaction is followed by `WAIT n` on the same connection. Replicas usually answer within a network round trip. When fewer than `n` have confirmed after `SUPERTABLE_REDIS_WAIT_REPLICAS_TIMEOUT_MS` (1,000; at most 80% of `SUPERTABLE_REDIS_TIMEOUT`), the write finishes its other outputs and its monitoring and audit entries, releases the lock and raises `CommitNotReplicatedError`. The snapshot is published then and its rows are in the table (`commit_outcome(error)` is `PUBLISHED`): do not append them again, but look at the table once Redis is healthy. The same error is raised when the answer to the commit was lost and the commit is found to be in. A call repeated with its operation ID asks the replicas again: it returns the stored result once enough of them have caught up, and raises the same error until then. The table lock is held while waiting. The default 0 waits for nothing and sends nothing. Only commits of snapshots are waited for, not the creation of a lake or changes to roles, users and settings.

## Table, mirror, and engine configuration

`set_table_config()` stores the supplied dictionary with `modified_ms`; `get_table_config()` reads it. The catalog does not validate writer tuning fields here. `DataWriter.configure_table()` validates positive values for its supported thresholds before calling it.

Mirror settings are a JSON object containing `formats` and `ts`. Only `DELTA`, `ICEBERG`, `PARQUET`, and `PARQUET_MANIFEST` are retained, uppercased and deduplicated in input order. Unknown values are ignored. `enable_mirror()` and `disable_mirror()` use the same bounded `WATCH`/`MULTI` compare-and-swap helper as root flags, preserving concurrent changes. See [mirroring](13_mirroring.md).

Engine configuration is organization-scoped. `set_engine_config()` accepts only engine `lite` and these fields: `duckdb_memory_limit`, `duckdb_io_multiplier`, `duckdb_threads`, `duckdb_http_timeout`, and `duckdb_external_cache_size`. It replaces the stored section with the supplied nonempty supported values through the same bounded compare-and-swap helper, preserving concurrent changes elsewhere in the document. Memory strings are normalized. The runtime resolver can read additional shared routing fields and a `pro` section from stored data; the setter does not expose all fields understood by that resolver.

Spark cluster and plug registries are hashes keyed by cluster/plug ID, with JSON configuration values. Selection and routing are described in [query engines](09_query_engine.md).

## RBAC and authentication records

Users and roles use hash documents, set indexes, case-insensitive name-to-ID hashes, and version metadata hashes. The catalog serializes list/dictionary fields as JSON. Creating a role or a user is one Lua script that writes the document, its index entries and its name, and bumps the version metadata. It changes nothing and raises `ValueError` when the name or the user ID is taken, or when the new role is of the type `superadmin` and the lake has one already.

`rbac_access_read(org, sup, role_name, with_root=True)` is the one read a write's access check makes, and, without the root, the one read of a query's. A Lua script, sent with `EVAL_RO`, reads the root's text, whether the role meta key exists, the superadmin type index, the id the lower-cased role name stands for, and that role's document, and the method returns `(root text, role meta exists, superadmin role ids, role document)`: what `r.get()` of the root, `r.exists()` of the meta key, `rbac_get_role_ids_by_type()` for the superadmin type and `get_role_details()` of the id `rbac_get_role_id_by_name()` resolves answer one after another, read at one moment. The root is returned unparsed; with `with_root=False` the root key is neither read nor among the keys the script is given, and `None` comes back in its place, so a query's read is the four reads of its role and depends on nothing else. The role's document key is assembled inside the script from `rbac_role_doc_prefix()`, and the id is put through `rbac_role_doc()` before what was read under it is used, so an id that is no key segment raises `ValueError` as it does from `get_role_details()`; the key that constructor makes also has to be the key the script read (the prefix with the id appended), or the read raises `NotImplementedError` and the separate reads are made. The script only reads, and is sent as a read: `EVAL_RO` with the script's text, not `EVALSHA` with its hash. Redis then answers it wherever it answers plain reads (while writes are paused, whether or not it holds the script; on a read-only replica; over the memory limit; for a user whose keys are read-only) and refuses any write inside it. Sent with `EVALSHA`, a script Redis does not hold yet waits out a write pause, and `EVAL` and `EVALSHA` are refused to a user whose keys are read-only. Redis 7 and later know `EVAL_RO`. `_runs_read_only_scripts()` asks a client's Redis with a script that returns 1 and keeps the answer for as long as the client lives: a yes for good, anything else for a minute (`_ASK_AGAIN_AFTER_S`), since a refusal can be of the moment; a connection that fails is no answer, and is raised. A Redis that said yes and then refuses the read itself (a user that may run scripts and may not read a role's document, a server that runs the question and not this script) is taken for a no for the same minute (`_does_not_run_read_only_scripts_for_now()`), so that it is not sent the read, refused and logged at every check; a refusal that names a key of another kind (`WRONGTYPE`) is that lake's matter and is not remembered, so one lake with such a key does not cost the other lakes on the same Redis their one read. On a Redis that has not said yes `rbac_access_read()` raises `NotImplementedError` with nothing sent. It raises the same on a subclass and on a catalog one of whose reads (`get_root`, `rbac_get_role_ids_by_type`, `rbac_get_superadmin_role_id`, `rbac_get_role_id_by_name`, `get_role_details`), or one of the two helpers they share (`_role_from_hash`, `_decode_member`), has been replaced on the class or on the object (`_reads_are_its_own()`): it stands for those reads as `RedisCatalog` defines them. The same holds for the Redis client: when one of the five commands those reads send (`get`, `exists`, `smembers`, `hget`, `hgetall`) is not the client library's own, on the client's class or on the client object, or the client is not a `redis.Redis` at all, the script would go round whatever was put there, and the read is not sent. The library's own commands are taken from the classes `redis.Redis` is made of, so a command put on `redis.Redis` before the catalog module was imported is told apart as well. Two things below the client's methods are not looked at: response callbacks set on the client for those commands (the script's reply does not pass through them), and whatever intercepts commands by name under the client's methods, such as a wrapper of `execute_command`, which sees one `EVAL_RO` where it saw the five commands.

Role update uses Lua to update fields, maintain the role-type set and the name index, and bump role metadata together. A name that is taken raises `ValueError`. With `built_from`, the role as the caller read it, the update raises `RoleChangedError` (a `ValueError`) and writes nothing when the role was changed in between: read the role and update it again. The superadmin role cannot be deleted, renamed, disabled or given another type, and no other role can be made one. Role deletion uses Lua to remove the role from indexed users, delete the role and its name/type/index entries, and bump role metadata. User updates, renames and deletions are Lua scripts as well: a taken username and an unknown user raise `ValueError`, and the user `superuser` cannot be deleted. Adding or removing a user's role also uses Lua to avoid replacing concurrent role-list changes. Higher-level authority checks are described in [RBAC](11_rbac.md).

Organization login tokens are generated with the `st_auth_` prefix; a token with the older prefix `st_login_` stays valid. Redis stores SHA-256 token IDs as hash fields and JSON metadata as values; the plaintext token is returned at creation. `validate_auth_token_full()` returns the metadata of a token that exists, is enabled and has not expired, and `None` for any other, for one whose enabled or expiry value cannot be read, and when Redis cannot be asked. `validate_auth_token()` gives the same answer as true or false. Expiry is checked from `expires_ms`, not an individual Redis field TTL.

## Staging, pipes, and sharing

Staging and pipe upserts store JSON documents and add names to set indexes in a pipeline. They add scope fields if absent and replace `updated_at_ms` on every upsert. Lists primarily use those indexes. `list_pipes()` reads the pipe definitions themselves with `SCAN` when the index is empty or cannot be read, and raises `redis.RedisError` when that cannot be done to the end either. Maintain the indexes through the provided upsert/delete operations.

Share and linked-share creation similarly write JSON plus index membership through pipelines. These records store supplied metadata; storage exports and refresh behavior are responsibilities of their callers.

Two Lua scripts back a provider's revocation and manifests. `delete_share_if_unchanged(org, share_id, expected_document)` removes a share's document and index entry together, and only while the stored bytes equal `expected_document` encoded the way `create_share` writes it, so a share replaced after the caller read it survives; pass the dictionary `get_share` returned. It returns false for an absent share and raises `RuntimeError` when the document changed or the document and index disagree. `allocate_share_manifest_generation(org, share_id, incarnation)` returns the next manifest generation for one share token, whose 64-hex hash is `incarnation`: Redis `TIME` in milliseconds, or one past the previous value when that is not below it, so generations strictly increase across processes and within a millisecond. The last value stays in its own key without a TTL; neither the share index nor either delete touches it.

## Deletion scope

`delete_leaf()` removes only the leaf key. Managed table drop takes the table lock and calls `begin_table_deletion()` before removing versioned mirror and native storage. This records a deletion intent and retires the manifest pointer and operation incarnation. After storage removal, `delete_simple_table()` checks the same lock, intent, and storage claim before removing the leaf and teardown keys. That catalog cleanup also removes the schema key and table-name set membership and records a short-lived retired-leaf marker for commit settlement. The row-ID sequence, table settings, and quality records have independent lifecycles.

`SuperTable.delete()` claims the lake and sets its deletion intent before removing storage. `delete_super_table()` checks the claim in every catalog batch and removes the root and intent together in the last batch. Catalog cleanup returns the number of removed keys within `supertable:<org>:lakes:<sup>:*`. The intent fences new write leases, native publication, receipt claims, manifest resolution, and manifest publication. Post-commit schema updates also check their table lock.

Table drops and mirror steps claim their table's storage paths, and a lake drop claims the whole lake, under which no other claim stands. A claim is a field of the lake's storage workers hash that holds the worker's token and the Redis time at which the claim ends. The worker renews it while it works, so a claim stands for as long as its worker is alive, and for no longer:

- A table drop or a mirror step runs under the table's lock, and its claim ends when that lock would. A worker that is killed, stopped or cut off from Redis loses both together, within the lock's 30 seconds. A worker that lost its lock and is still at work keeps its claim: 30 seconds from each renewal. So does a lake drop, which takes no lock.
- The mirror step's claim is taken by the script that stores the schema and reads the lake's mirror formats (a compaction: by its read of the formats), and a drop's by `begin_table_deletion()`; the script that releases the table lock gives them up. They add no round trip. A drop's claim goes with the table's catalog entry. Once a drop has begun, its intent and its claim fence it, not its lock: no writer takes the lock while the intent is there, and no other drop begins while the claim stands. A drop whose lock runs out while its claim stands therefore finishes, and leaves no table half removed.
- A drop that meets a claim waits for the table's lock, as any writer does, for up to 60 seconds (a lake drop: for the lock of each table at work, up to 60 seconds in all). It is refused with `DeletionInProgressError` (`storage_active`) when the claimed work outlasts that wait, when another worker still claims the storage once the lock is free (that worker lost its lock and is at work yet), or when another drop of the lake is under way. Retry it: a claim ends with its worker's work, or within 30 seconds of its last renewal. A table drop that waits in vain for a lock no claim goes with times out with `TimeoutError`.

A worker asks whether its claim is still surely its own before every object it removes and before every commit, copy and record it writes to a mirror: by its own clock, and by asking Redis when its clock does not say so. A worker that was stopped for longer than its claim lasts (the process frozen, or Redis out of reach) therefore changes nothing once it goes on. A drop then raises `DeletionInProgressError` when the drop is still pending, or `LockLostError` when another worker has finished it meanwhile; a mirror step is logged as failed. On a local disk the last step of removing a folder removes only empty folders, and a file that is put in place (a mirror's commit, its state) asks again after it is written and synced, just before it takes its name. What no worker can ask about is the moment between its last ask and the one storage call that follows it: a process stopped exactly there for longer than its claim lasts makes that call when it goes on. For a table's data files that is harmless, because their names are never used again. Some mirror files (a Delta commit, an Iceberg version, the mirror's state) have names that a table written to the name again uses as well: if another worker finished the drop and wrote the name again while the process was stopped there, that one call can still put or remove such a file of the new table. Closing that moment needs the storage itself to refuse the call (a conditional write), which this release does not use.

A failed drop keeps the deletion intent. Finish a pending table drop with `SimpleTable.resume_delete()`, which waits for the lock of a worker that died, and a pending lake drop by calling `SuperTable.delete()` again. `RedisCatalog.release_storage_worker(org, sup, simple, token)` gives up a claim by hand; it is not needed for a worker that has stopped. All clients performing drops or writing mirrors to shared paths must use the same claim protocol. The keys are listed in [Redis layout](16_redis_layout.md).

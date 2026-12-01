# Data writer

`DataWriter` accepts Arrow-compatible input, writes Parquet resources, and publishes a new table snapshot through Redis. Mutations are serialized per SimpleTable using a Redis lock.

Sources: [DataWriter](../supertable/data_writer.py), [processing helpers](../supertable/processing.py), [SimpleTable](../supertable/simple_table.py).

## Public API

```python
from supertable import DataWriter

writer = DataWriter(super_name="warehouse", organization="acme")
```

Construction creates the SuperTable if it is missing. The first write can also create a missing SimpleTable after access checks and lock acquisition.

```python
writer.write(
    role_name,
    simple_name,
    data,
    overwrite_columns,
    compression_level=1,
    newer_than=None,
    delete_only=False,
    lineage=None,
)
```

`data` is passed to `polars.from_arrow`; a `pyarrow.Table` is the straightforward input. The writer returns:

```text
(total_columns, total_rows, inserted, deleted)
```

`total_columns` is the incoming column count before system columns are added. `total_rows` equals rows inserted by this call, not the table's resulting row count. A delete-only call reports zero inserted and total rows. An all-stale `newer_than` call returns `(incoming_columns, 0, 0, 0)` without publishing a new snapshot.

## Append, replace matching keys, and delete

### Append

An empty overwrite-column list appends all incoming rows:

```python
import pyarrow as pa

result = writer.write(
    role_name="superadmin",
    simple_name="orders",
    data=pa.table({"order_id": [1, 2], "amount": [12.5, 18.0]}),
    overwrite_columns=[],
)
```

### Replace matching keys

A nonempty key list retires existing rows matching any incoming key and inserts the incoming rows:

```python
result = writer.write(
    role_name="superadmin",
    simple_name="orders",
    data=pa.table({"order_id": [2], "amount": [21.0]}),
    overwrite_columns=["order_id"],
)
```

Multiple columns form a composite match. Null keys are matched as equal by the matching joins. This is not a uniqueness constraint: the writer preserves multiple incoming rows with the same key, and each call may choose its own key list. Existing matching rows are hidden with tombstones rather than updated in place.

### Accept only newer values

```python
result = writer.write(
    role_name="superadmin",
    simple_name="events",
    data=pa.table({"event_id": [7], "revision": [3], "value": ["updated"]}),
    overwrite_columns=["event_id"],
    newer_than="revision",
)
```

For each matching key, the implementation computes the maximum existing value of `newer_than`. An incoming row survives when that maximum is null or the incoming value is strictly greater. Equal values are stale. With a non-null existing maximum, a null incoming value does not pass. The comparison uses the referenced physical candidate files before already-deleted matches are excluded from the new deletion pairs, so a still-present tombstoned row can affect the maximum.

`newer_than` must name an input column and requires overwrite columns. Incoming rows are compared with existing data, not with each other.

### Delete matching rows

```python
result = writer.write(
    role_name="superadmin",
    simple_name="orders",
    data=pa.table({"order_id": [2]}),
    overwrite_columns=["order_id"],
    delete_only=True,
)
```

The input supplies keys; it is not inserted. Rows already in the deletion vector are excluded from the reported new deletion count.

With `delete_only=True` and `overwrite_columns=[]`, every data file leaves the table and the deletion vector with them. No file is opened. Input rows do not narrow this operation. The reported deletion count is the row count of the table's files less the rows the vector already named. For example, a typed empty Arrow table can be supplied to clear visible rows while retaining table metadata:

```python
result = writer.write(
    role_name="superadmin",
    simple_name="orders",
    data=pa.table({"order_id": pa.array([], type=pa.int64())}),
    overwrite_columns=[],
    delete_only=True,
)
```

Deleting every row used to tombstone the rows one by one, which read every file for its row IDs and left in the table every row that has none: after a delete of everything that reported success, the rows of files written before row IDs existed were still read. Dropping the files needs nothing of them, so a file that is damaged or gone from the storage leaves the table like any other.

A delete or an upsert by key names the rows it removes by their row ID. A matching row that has none (a file written by a release before 2.3.0, or such rows after a merge) cannot be named, and the write is refused with `RowsWithoutRowIdError` before anything is written: it used to report success and leave the row, and an upsert left the old row beside the new one. Such a table is brought up to date by reading it, deleting every row, and writing it back.

## Validation and permissions

Writes require the role's `WRITE` permission for the target table and pass through the read-only guard. `role_name` is a role name, not a user ID or access token. The guard and the role are decided on one read of Redis (`check_write_access`, through `RedisCatalog.rbac_access_read`): the lake's root, the state of the role store, and the role the name stands for. See [RBAC](11_rbac.md#6-enforcement-during-reads-and-writes) for when the five separate reads are made instead.

Validation rejects an empty or overlong table name, a name equal to the SuperTable name, characters outside the table-name pattern, an overwrite-column argument that is a string, missing overwrite columns, and invalid `newer_than` arguments. Redis key construction further restricts names: ordinary SimpleTable names must be lowercase, start with a letter, contain only letters/digits/underscores, and be at most 64 characters. Internal double-underscore names use the separate form documented in [Redis layout](16_redis_layout.md). The method does not enforce a complete input type/schema contract, uniqueness, or primary-key declaration.

The writer overwrites incoming `__rowid__` and `__timestamp__` columns for inserted rows. Reserve those names for system use. See [data model](03_data_model.md) and [RBAC](11_rbac.md).

## Write sequence

1. Check access in one round trip to Redis (the lake's read-only flag and the role, read together), convert Arrow input to Polars, and validate arguments.
2. Reserve table row IDs for non-delete input and assign the write timestamp. Read the cached table configuration.
3. Acquire the SimpleTable lock with a 30-second lease and up to 60 seconds of waiting. Open or create the table and read its current snapshot. The table's catalog entry is read once for both (`SimpleTable(..., keep_leaf=True)`): that read says whether the table exists, and the snapshot is taken from what it returned. If the reserved row IDs are not all above the snapshot's `rowid_high_watermark`, give them up and reserve again above it (see [row identity](03_data_model.md#row-identity-and-deletion)).
4. Identify candidate resources. With overwrite keys, use stored bounds to remove impossible candidates, then resolve existing matches and optional version comparisons.
5. When the write has deletion pairs, load the previous deletion vector and exclude already-retired IDs from them. A write that deletes nothing (an append, an upsert that replaces no row) does not open the vector and carries its pointer forward.
6. Write new data and tombstone artifacts. When data is inserted, those two branches run concurrently in a two-worker executor.
7. Reclaim fully dead files when new deletion pairs produced a combined vector. Apply tombstone and small-file compaction when their thresholds are reached.
8. Rebuild statistics for the resulting live resources and write the next snapshot JSON, predecessor pointer, lineage, and row-ID watermark.
9. Publish in one script: compare the lock token, compare the version of the catalog entry the snapshot was built from, set the Redis leaf payload and increment the root version (`RedisCatalog.commit_leaf_and_bump_root`). A snapshot the leaf cannot hold (a number that is not finite) is published by the same script as a path-only leaf. See [what a failed commit means](#what-a-failed-commit-means).
10. Refresh the schema/table-name cache and read the lake's mirror formats in one round trip (`RedisCatalog.store_schema_and_read_mirrors`), then invoke the mirrors that read named. Release the lock in `finally`.
11. Enqueue monitoring, notify quality scheduling, and emit the audit event through separate best-effort calls.

A write to a table that exists makes 9 round trips to Redis, 8 with monitoring off: the access check (the role and the lake's root for the read-only guard, in one script); the row-ID reservation; the lock; the root and the table's entry; the commit (lock token, entry version, leaf and root in one script); the schema, table name and mirror formats together; the lock release; and the monitoring record. A delete-only write reserves no row IDs and makes one fewer; auditing and a data-quality schedule, when switched on, add their own. A write that has to reserve its row IDs again above the table's high-water mark makes one more (two when the counter is behind the mark): this is a writer that reserved before another writer and committed after it, or a counter that was lost. The access check's script is sent as a read (`EVAL_RO`), a command of Redis 7 and later: on an older Redis the check makes its five reads one by one and a write makes 13 round trips (12). `tests/characterization/test_the_round_trips_of_a_write_to_redis.py` pins the sequence.

The leaf update and the root increment are one script, together with the two comparisons. Storage writes, mirrors, and observability calls are outside it: publication as a whole is not one transaction. Errors before publication can leave unreferenced files. Mirror and observability failures are logged or suppressed after the native data update.

A first write creates its table (an empty snapshot and the entry naming it) before it writes data. The entry is stored only over nothing (`RedisCatalog.create_leaf_if_absent`): a table another writer created in the meantime, perhaps with rows by now, is not replaced by an empty one. When the first write fails, the entry is removed again, by one script and only while this writer's token holds the table lock and the entry still names that empty snapshot (`remove_created_leaf`), so a name that was no table before a failed write is no table after it. A writer that no longer has the lock leaves the empty table in place: another writer may be building on it.

### What a failed commit means

The lock manager renews acquired leases with a background heartbeat. Ownership is verified by the script that publishes, and so is the table's state: the commit names the version of the catalog entry its snapshot was built from.

| Raised | What happened |
| --- | --- |
| `LockLostError` | The lock key does not hold this writer's token, or the heartbeat recorded its loss. Nothing was published. |
| `SnapshotSupersededError` (a `LockLostError`) | The entry is not at the version the snapshot was built from: something was published since this writer read the table. Nothing was published. |
| an error of Redis or of the connection | Nothing was published, and Redis was asked. |
| `CommitOutcomeUnknownError` | The commit got no answer and Redis could not be asked afterwards. The snapshot may be the table's. `snapshot_path` names it: read the table before writing the same rows again. |

A commit that got no answer (a connection or timeout error) is sent again, up to four times within a second and a half, by the same script and under the same comparisons. That is safe because of the version: had an earlier sending run, the entry is one version on and the next is refused, and the writer then reads the entry, which names the snapshot it holds. A write whose snapshot is named there returns normally.

Once a sending has gone without an answer, a commit can still be on its way in a connection the writer has closed. From then on the writer concludes nothing while it holds the lock: whatever ends the attempts (the last one unanswered too, the lock reported lost, an error of Redis), it releases the lock first and reads the table after, so a commit that arrives late finds the lock gone and writes nothing. "Published" is read from the table's entry and the snapshots it leads back to: the entry names this write's snapshot, or a snapshot that was built on it (each snapshot names its predecessor), which is the case when the lock went to another writer after the commit was in. Without that, such a write raised `LockLostError` with its rows in the table.

A write that turns out to be published after its lock was released returns normally, and leaves the schema record and the mirrors to the next write: those are written under the lock, and a mirror removes the files its snapshot does not name.

The commit used to be followed, when it failed, by three separate calls (read the lock, set the leaf, increment the root). Between the first two another writer could take the lock and commit, and was overwritten; and a root increment that failed after the leaf was set raised from a write whose rows were already visible. The three calls remain only for a catalog object that has no commit script (a test double, or a catalog built without it) and for a call without a lock token. See [locking](08_locking.md) and [catalog](05_redis_catalog.md).

## Overwrite matching and Parquet output

All existing resources begin as candidates when overwrite keys are supplied. A statistics artifact can eliminate files whose stored ranges cannot match the input. Missing or unsupported bounds retain the candidate. A write without overwrite keys matches no key and builds no candidate set: the step records its counters (`resources_total`, `overlap_files_false`, `overlap_files_total_bytes`) in one pass over the snapshot (`find_overlapping_files(..., want_candidates=False)`).

The process also keeps the key values of small files. A file of at most 4,096 rows is remembered by the distinct non-null values of its key columns, taken from the frame it was written from when the write had overwrite keys, or from the frame matching read it into the first time it had to. A remembered file none of whose values of some key column is among the incoming ones is dropped from the candidates before anything opens it; the counter `key_values_pruned_files` says how many. Only integer and string key columns are compared, strings byte for byte, and never one with the other; an incoming NULL in a column, more than 16,384 distinct incoming values of it, or a file this process has not met keep the candidate. Nothing of this is stored in the table: another process reads such a file once and then knows it. `SUPERTABLE_KEY_VALUES_CACHE_MAX_BYTES` bounds what is kept, counted as the memory it takes; `0` switches the test off.

The candidates that are left are read with their key and row ID columns and used in the order given. The files after the one in use can be read ahead of their turn, by up to eight threads the process keeps for all its writers (`SUPERTABLE_WRITE_READ_AHEAD_THREADS`: how many at a time for one write; `0` chooses 2 on `LOCAL` and one file after another on an object store, `1` reads one file after another). At most 8 MiB of files, by their stored size, are read ahead of the file in use; a larger file, or one whose size is not stored, is read on its own. A write reads ahead only while no other write of the process is reading its own candidate files; beside another it reads one file after another, so writers that run at once are not slowed by each other's reading threads and a process never asks the store for more than its writers and one write's files at once. A file's frame is used for that file only, in its turn, and a file that can be read is read once. A read that did not return its file while other reads of the write were on their way, because it failed or found no file, is not taken for a missing file: the writer lets those reads end, reads that file again itself, alone, and reads the remaining files of that pass one after another; a file that cannot be read is therefore asked for twice. What the writer's own read finds is final. A candidate file that cannot be read, or is not in the storage (`SnapshotFileMissing`), fails the write and nothing is committed: the candidates are files the table's snapshot names, read under the table's lock, and nothing in the library removes such a file. (Such a file used to be taken for a file with no matching row. An upsert then left the row it replaced in the table beside the new one, a delete deleted nothing, a `newer_than` write let a stale row in, and each returned success.) A thread that has not started on a file when its turn comes leaves it to the writer. When the write returns or raises, no read of it is still running; a writer that is being stopped (`KeyboardInterrupt`, `SystemExit`) does not wait for the reads on their way, and the process waits for them at exit as for any pool thread. The counters of a read (`files_read`, `bytes_read`, `rows_read`) are added when its file is used; the spans `io.exists`, `io.read_parquet` and `io.arrow_to_polars` add up the time the reads took on their threads, which is more than the time the write waited for them. The writer's own deciding read is alone among the reads of its write, not among those of other writers in the process, and it follows the write's own burst of requests: this is the room a store with request limits loses when files are read several at a time.

If `SUPERTABLE_DUCKDB_WRITE_PROBE` is enabled, matching first tries a DuckDB scan projecting the keys, row ID, optional comparison column, and filename. It joins against distinct incoming keys and resolves storage paths, with a presigned-URL retry for selected failures. Unavailable or failed probing falls back to projected Polars reads. The scan is given the candidates that are left after the key values of small files have ruled some out. A scan binds its columns by name over the files it is given, so a scan that fails over the files left is run once more over every candidate before the files are read (`probe_retry_all_files`): a key column that only the dropped files have is NULL in the others when they are scanned together and no column at all when they are scanned alone.

New Parquet data uses Zstandard, the requested compression level, statistics, and row groups of 122,880 rows. Ordinary writes pass no overwrite sort columns to the file writer; sorting is by `__timestamp__` when present. Rows that are already in `__timestamp__` order are encoded as they are: the rows of one write share a timestamp, and a merge of files written one after another concatenates them in order, so only a frame whose rows are out of order is sorted. A write does not split its incoming frame into bounded-memory chunks using `max_memory_chunk_size`: that setting chiefly controls compaction decisions and grouping.

## Tombstones and automatic compaction

Tombstones contain `(__file__, __rowid__)` pairs. New deletions normally add a Parquet part; when adding a part would exceed `SUPERTABLE_TOMBSTONE_MAX_PARTS`, the parts are checkpointed into one combined artifact. The default limit is 100 parts.

Every part the snapshot names is needed. A write that deletes, a write that compacts on its way, an explicit compaction and an export read the whole vector, and a part that cannot be read, is not in the storage, or has no `__rowid__` column fails the operation with nothing committed. A write that neither deletes nor compacts reads no part of it (it used to read all of them, in any process that had not written the table last, to use none). A vector put together without one of its parts would be written down as the table's at the next checkpoint, and the rows that part recorded would be back in every read.

A resource whose deleted count reaches its physical row count is removed from the next snapshot, along with unnecessary tombstone entries. This is logical reclamation: the old data object is retained.

A file is small while both of these hold: its stored size is under `max(1, int(max_memory_chunk_size * 0.75))`, and its estimated decoded size, rows × columns × 8 bytes, is under three quarters of 32 times `max_memory_chunk_size` (384 MiB at the default). A resource that records no row or column count is judged on its stored size alone. Automatic small-file compaction triggers when the count of small files reaches `max_overlapping_files`, or their combined stored bytes exceed `max_memory_chunk_size`. Tombstone compaction triggers when the current combined deletion vector reaches `max_tombstone_rows`; the small-file trigger can also cause tombstones to be drained first.

Which small files a write then merges depends on what opened the gate:

- All of them, when their stored bytes exceed `max_memory_chunk_size` or their estimated decoded size reaches the threshold above. What is written is then big enough not to be merged again.
- Otherwise the file count opened the gate, and merging everything would write one more small file. A file is left out while it holds more than a tenth of the rows being merged, largest first. It stays in the snapshot untouched and is merged by a later write, once about ten files of its size have gathered. A file that an earlier merge wrote is therefore not read back and rewritten by every merge after it.
- All of them again, if leaving files out would leave more than half of `max_overlapping_files` small files behind. Leaving one file out takes ten others to merge, so a table whose `max_overlapping_files` is ten or less merges all.

Explicit `compact()` merges every small file.

Compaction reads and rewrites selected live rows, preserves row IDs, unions frame schemas, and removes replaced resources from the next snapshot. A merged file is closed when the stored bytes of its source files reach `max_memory_chunk_size` or their estimated decoded size reaches 32 times that (512 MiB at the default), whichever comes first. The second bound only comes into play for data stored in about a quarter of a byte a value or less; anything that compresses less reaches the stored bytes first. The estimate assumes 8 bytes a value and long strings decode to more, so it is not a hard limit on decoded memory consumption. After a merge the memory its files were decoded into is returned to the operating system (`release_unused` on Arrow's default pool). A small-file merge leaves a file it cannot read, or does not find, where it is: the file stays in the snapshot with its rows and a later merge takes it. The drain of the deletion vector does not pass a file over: a file it has to rewrite that cannot be read or is not found fails the write or the compaction. Source data is not otherwise validated as part of compaction.

A drain takes the rows the vector names out of the files it names, and the table's pointer to the vector is then cleared. Pairs it did not take out stay the table's vector (`compact_tombstones`' `left_out`, `undrained_vector`), and the rows they name stay hidden from every read:

- a pair that names a file the snapshot does not list is kept as it is. Its row can be in another file (files merged by something that did not drain first), where reads hide it by its ID; clearing the pointer over such a pair brought the row back;
- a pair whose row is not in the live file it names is kept under the file name `""` (`TOMBSTONE_NO_FILE`), so that it is not counted against that file when fully deleted files are reclaimed.

Such pairs are never removed by a later drain, and their rows are not removed from the disk (a mirror, which does not apply the vector, goes on showing them). Whether a pair's row is in the file it names is looked up row ID by row ID, not counted. A drain that took nothing out leaves the vector and the pointer it had and writes no file, and one that took out only what the same write had added goes back to the file the table had before. A warning is logged when a vector is left. The writer itself produces no such pair: it drains before it merges, and it makes a pair from the row as it reads it from its file. For a table whose pairs name the file their row is in, nothing is left and nothing changes.

Neither an explicit `compact()` nor a write that compacts on its way reads back the files it writes. The footer of each new file is parsed from the bytes as they are uploaded (`footer_md_out` on `compact_tombstones` and `compact_resources`; a write puts them beside the footer of its incoming file), and the stats artifact and the new snapshot's schema are derived from those footers. A file whose footer was not kept is read from storage for them, as before.

## Per-table settings

```python
writer.configure_table(
    role_name="superadmin",
    simple_name="orders",
    max_memory_chunk_size=32 * 1024 * 1024,
    max_overlapping_files=64,
    max_tombstone_rows=500_000,
)
```

All supplied values must be positive. Defaults come from process settings: 16 MiB, 100 files, and 1,000,000 tombstone rows respectively. Configuration is stored in Redis and cached on each `DataWriter`. Changes made elsewhere are not automatically reloaded by an existing writer instance.

Calling `configure_table` without values still stores the instance's cached configuration, or `{}` when uncached; it is not a read-only operation. See [configuration](02_configuration.md).

## Explicit compaction

```python
summary = writer.compact(
    role_name="superadmin",
    simple_name="orders",
    force_tombstones=True,
    small_only=True,
    compression_level=1,
    lineage={"source_type": "maintenance"},
)
```

The target root and table must already exist. `small_only=False` considers all resources for rewriting. Any nonempty deletion vector is processed first; **`force_tombstones=False` does not disable that phase in the current implementation**. The argument is recorded in the result and lineage but does not control the branch.

The returned dictionary contains query/actor/table identity, requested options, `files_before`, `files_after`, `files_compacted`, `tombstone_rows_removed`, `tombstone_files_rewritten`, `new_resources`, `sunset_files`, `total_rows_written`, `duration`, `lineage`, and `timings`. `total_rows_written` comes from the resource-compaction phase, not a final logical table count. If nothing is rewritten or retired and the deletion vector is the one it was, no new snapshot is published. A compaction that writes no file keeps the snapshot's schema as it is, and one that rewrites some of the table's files keeps the columns the schema had beside the columns of the files it wrote (see [schema behavior](03_data_model.md#schema-behavior)).

## Error handling and operational boundaries

`write` and `compact` propagate their main exceptions, including validation, authorization, catalog/storage, timeout, and explicit lock-loss failures. They always attempt to release an acquired lock. Post-operation monitoring, quality notification, and audit emission do not determine success of the data commit.

These methods do not garbage-collect historic artifacts or provide multi-table transactions. Retry logic must account for uncertain outcomes after partial publication; the call has no caller-supplied idempotency key. For a complete example and handling the result tuple, see [Python SDK](15_python_sdk.md).

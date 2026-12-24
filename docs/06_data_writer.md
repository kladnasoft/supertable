# Data writer

`DataWriter` accepts Arrow-compatible input, writes Parquet resources, and publishes a new table snapshot through Redis. Mutations are serialized per SimpleTable using a Redis lock.

Sources: [DataWriter](../supertable/data_writer.py), [processing helpers](../supertable/processing.py), [SimpleTable](../supertable/simple_table.py).

## Public API

```python
from supertable import DataWriter

writer = DataWriter(super_name="warehouse", organization="acme")
```

Construction creates the SuperTable if it is missing. The first write to a name that is no table creates the SimpleTable too: with its commit, and not before it.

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

`data` is passed to `polars.from_arrow`; a `pyarrow.Table` is the straightforward input. An Arrow MAP column of a table or a record batch is first turned into what polars reads a map as, a list of structs of a `key` and a `value`, by pyarrow (`_maps_as_lists`): polars has no map type and, reading one by itself, takes a NULL map for an empty one. A table handed over with `[[('a', 1)], [], None]` used to be stored and read back as `[[{a: 1}], [], []]`, with `m IS NULL` false for the row that had no map, and so was a NULL map inside a struct, a list or another map. The type a map is stored as is the one it always was. The writer returns:

```text
(total_columns, total_rows, inserted, deleted)
```

`total_columns` is the incoming column count before system columns are added. `total_rows` equals rows inserted by this call, not the table's resulting row count. A delete-only call reports zero inserted and total rows. An all-stale `newer_than` call returns `(incoming_columns, 0, 0, 0)` without publishing a new snapshot.

A frame without columns writes nothing. `pl.DataFrame()`, `pl.DataFrame([])` (an empty batch of records) and an Arrow table of no fields have no rows either; the call returns `(0, 0, 0, 0)` and leaves the table as it is: no row ID is reserved, no lock is taken, no snapshot is published, and the first write of a name makes no table. Such an append used to store one row: `__timestamp__` is added to a frame as a literal, which in a frame of no columns is one row high, so a file of one row holding only `__timestamp__` joined the table (`(0, 1, 1, 0)`), read as a row of NULLs that no keyed delete could remove (it has no row ID), and as a first write it made a table no query could read. A keyed write of such a frame is refused as before (its key columns are missing), a delete of everything (`delete_only=True`, `overwrite_columns=[]`) takes no notice of the frame as before, and a frame with columns and no rows is written as before.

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

For each matching key, the implementation computes the greatest live value of `newer_than`. An incoming row survives when that maximum is null or the incoming value is strictly greater. Equal values are stale. With a non-null existing maximum, a null incoming value does not pass. The deletion vector excludes retired rows before their versions are considered.

`newer_than` requires overwrite columns and names a column from the input. Each incoming row is compared with the table's existing versions. The temporary column that carries the greatest version has a name distinct from all input columns.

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

Validation rejects an empty or overlong table name, a name equal to the SuperTable name, characters outside the table-name pattern, an overwrite-column argument that is a string, missing overwrite columns, and invalid `newer_than` arguments. Redis key construction further restricts names: ordinary SimpleTable names must be lowercase, start with a letter, contain only letters/digits/underscores, and be at most 64 characters. Internal double-underscore names use the separate form documented in [Redis layout](16_redis_layout.md). The method does not enforce uniqueness or a primary-key declaration. New columns are taken; the types of columns the table already has are compared with its files, see [Column types](#column-types).

Validation also rejects a frame two of whose columns differ only in the case of the letters A to Z (`ID` and `id`), with a `ValueError` that names them, before a row ID is reserved or anything is written. A table's files are read by column name and the engine compares names without that case, so the two are one column to a read: such a frame used to be written as it is, read back as `ID` and `id_1`, and a query naming `id` was given the values of `ID`, while a keyed write and a merge took each column by its own name. A column that is `__rowid__` or `__timestamp__` in another case (`__ROWID__`) is rejected the same way: beside the column the writer adds under that name, a read took the caller's column for the system one, so that after a delete the rows named by their row IDs were looked for in the caller's values (a deleted row was returned and another was not, until a compaction), and the system column was shown to queries as `__rowid___1`. Letters outside A to Z are compared as they are. Disjoint legacy spellings can be coalesced during a merge. Ambiguous physical values remain separate and named mutations refuse them. See [upgrading mixed-version lakes](17_releases_of_two_ages.md#older-parquet-layouts).

A frame that spells a column in another case than the table's files have it is not rejected. It is that column, to a read and to the write: an upsert keyed on `id` replaces the row of a file that spells the column `ID`, a delete deletes it, and a `newer_than` column decides whichever way it is spelled (`processing._columns_bound_by_name`), in every way a keyed write finds its rows. The `overwrite_columns` and `newer_than` arguments themselves must name columns of the frame as the frame spells them.

The writer overwrites incoming `__rowid__` and `__timestamp__` columns for inserted rows. Reserve those names for system use. See [data model](03_data_model.md) and [RBAC](11_rbac.md).

An append with no user columns, including an input with only system columns, returns `(0, 0, 0, 0)` without creating or changing the table. Column spellings include leading and trailing whitespace. Struct fields must have distinct names under DuckDB's ASCII case comparison. Overwrite keys and version columns accept literal names such as `*` and `^pattern$`. Double-quote those names in SQL.

A write that stores rows may not be keyed on `__rowid__` or `__timestamp__`, nor name one as `newer_than`: the writer gives every row its own, so such a write matched no row (an "upsert" keyed on `__rowid__` inserted its rows beside the ones it named) and is refused with a `ValueError`. A delete stores nothing and is keyed on `__rowid__` as on any column: it removes the row of that id.

Some frames are not stored as they are given, and some are refused, before a row ID is reserved or anything is written:

- A 128-bit whole number (polars `Int128` or `UInt128`, alone or inside a list, an array or a struct) is stored as `DECIMAL(38, 0)`. polars writes such a column as sixteen bytes with nothing that says they are a number, and the engine read them as bytes: `SELECT x` returned `b'\x05\x00...'` for 5, and `WHERE x = 5` was an error. A value of more than 38 digits is refused. A table whose files already hold the column as those raw bytes is not given a file of the other kind (the engine cannot read the two as one column): a write that brings the column to such a table is refused, and says so.
- A time of day finer than a microsecond (a polars `Time` counts nanoseconds) is refused for a write that stores rows. The engine reads a time of day to the microsecond, so `00:00:00.000000001` was stored, read back as midnight, and counted with midnight by a read, while a keyed write took the two for different keys. A delete may name such a time.
- A column without a name is refused. It was stored under a name of the library's making (`column_0`, or `C0` as the engine names it), and a keyed write on `""` was then refused for a column that "is not present".
- An Arrow `decimal256` column is refused by name; it used to end the write in a panic of the frame library, which is no `Exception`. Any other panic of that library over what it is handed is raised as a `ValueError`.
- Arrow tables, record batches, batch iterables, and streams go through the same map conversion. NULL and empty maps remain distinct. In an iterable, every table or batch must share the same schema, including empty inputs. Convert Polars Object columns to supported values such as text or bytes before writing.
- An Arrow time must fall between midnight and the end of the day. Arrow timestamp and duration values counted in seconds must fit their converted millisecond representation. Stored timestamps also need to fit DuckDB's microsecond range where the conversion uses it. The writer refuses date or timestamp encodings DuckDB reads as infinity.
- Supported Arrow and Polars extensions are stored as their underlying values. Extension metadata is lost. Validation follows the storage type through lists, structs, maps and dictionaries, including time bounds and null maps. A list view, large list view, union or run-end encoded array containing an extension can be refused before conversion.
- A zoned nanosecond timestamp must be aligned to a microsecond to be stored. Round or truncate it explicitly, or supply a timezone-free nanosecond value to preserve nanosecond precision.

A delete (`delete_only=True`) to a name that is no table deletes nothing and creates nothing; it returns zero counts. It used to create the table first, empty and without a schema, which a read then refused.

### Column types

A file is never changed in place, and a read gives a column one type that all of the table's files can be read as. So one write of another type changes what the older rows are read as: a float column rounded every 64-bit id of the table, one batch with `n/a` turned a number column into text, a timestamp without a zone beside one with a zone was another moment on another host, and a list beside a number made the column unreadable. A write therefore compares its columns with the types the table's files hold (`supertable/column_types.py`), under the table's lock and before anything is written:

1. A type that is always read exactly beside the table's is taken as it is: whole numbers of another width, a DATE beside a TIMESTAMP, a number or a date in a column of text (it is read as text).
2. Otherwise the column is stored in the table's type when every value fits that type exactly. The `float64` pandas makes of whole numbers with a missing one goes into a whole-number column as whole numbers, and whole numbers go into a float column as floats. A column without a value takes the table's type, whatever type it came with. A duration takes the table's unit: files hold only its count.
3. Otherwise it is taken when the values are read exactly beside each other all the same: fractions beside whole numbers up to 2^53. A Float32 is stored as Float64 then.
4. What is left is refused with a `ValueError` that names the column and both types, and nothing is written: text in a number column, a timestamp with a zone beside one without, a fraction beside whole numbers past 2^53, text beside binary, a scalar beside a list or a struct, decimals no `DECIMAL(38)` holds together.

A keyed write that takes out every row of the files it conflicts with is not refused: this is how a column's type is changed. A delete is never refused by the check; its key columns are compared in the table's type. A table that already holds both types goes on taking both, with a warning in the log. Where a table holds a key column as whole numbers in one file and as floats in another, a write by that key still fails with a `SchemaError` when it has to look into a file of the other type, and changes nothing.

The check reads the snapshot's schema and the statistics, which a write loads anyway, and no data file, with two exceptions. How large stored DECIMAL values are is in no statistics, so where it decides whether a write is taken, the footers of up to 16 files are read (the end of the file alone, and once in a process); in a table with more files the write is judged by the footers read so far. And the statistics of releases before 3.5.9 do not say of every column what its type is: where the table's schema does not say it either, the footer of one file is read. The schema of such a table is the last frame's, so before a write to it is refused, and for a nested column of a shape the schema does not have, the footers of up to 16 of its newest files are read: a table that holds both types is known by them and goes on taking both. Where the statistics do not say how large the stored whole numbers are, they are taken to be past 2^53.

`SUPERTABLE_WRITE_TYPE_CHECK_ENABLED=false` takes every frame as it is, as releases before the check did.

## Write sequence

1. Check access in one round trip to Redis (the lake's read-only flag and the role, read together), convert Arrow input to Polars, and validate arguments.
2. Acquire the SimpleTable lock with a 30-second lease and up to 60 seconds of waiting. Under that lock, reserve row IDs for non-delete input, assign the write timestamp, and read the cached table configuration.
3. Open or create the table and read its current snapshot. With `SimpleTable(..., keep_leaf=True)`, a single catalog read establishes whether the table exists and supplies its snapshot entry. If the reserved row IDs fall at or below the snapshot's `rowid_high_watermark`, discard that reservation and reserve again above it. [Row identity](03_data_model.md#row-identity-and-deletion)
4. Identify candidate resources. With overwrite keys, use stored bounds to remove impossible candidates, then resolve existing matches and optional version comparisons.
5. When the write has deletion pairs, load the previous deletion vector and exclude already-retired IDs from them. A write that deletes nothing (an append, an upsert that replaces no row) does not open the vector and carries its pointer forward.
6. Write new data and tombstone artifacts. When data is inserted, those two branches run concurrently in a two-worker executor.
7. Reclaim fully dead files when new deletion pairs produced a combined vector. Apply tombstone and small-file compaction when their thresholds are reached.
8. Rebuild statistics for the resulting live resources and write the next snapshot JSON, predecessor pointer, lineage, and row-ID watermark.
9. Publish in one script: compare the lock token, compare the version of the catalog entry the snapshot was built from, set the Redis leaf payload and increment the root version (`RedisCatalog.commit_leaf_and_bump_root`). A snapshot the leaf cannot hold (a number that is not finite) is published by the same script as a path-only leaf. See [what a failed commit means](#what-a-failed-commit-means).
10. Refresh the schema/table-name cache and read the lake's mirror formats in one round trip (`RedisCatalog.store_schema_and_read_mirrors`), then invoke the mirrors that read named. Release the lock in `finally`.
11. Enqueue monitoring, notify quality scheduling, and emit the audit event through separate best-effort calls.

On Redis 7, a warm append or upsert to an existing table with monitoring enabled used eight commands and one pipeline on the writing thread. Disabling monitoring removed the pipeline. Delete-only skips row-ID allocation. A missing script, an old row-ID counter, a retry, a change to the mirror settings or a lease renewal can add work. Earlier Redis servers can need five calls for the access check.

| Warm operation with monitoring | No mirror | Delta | Parquet manifest |
|---|---:|---:|---:|
| Append or upsert | 9 | 9 | 12 |
| Explicit compact, including no files to merge | 13 | 13 | 16 |
| Table drop | 5 | 5 | 6 |

Each entry counts one round trip per command or pipeline execution on the calling thread in a LOCAL run. A mirrored write normally acquires its storage claim during schema bookkeeping and releases it with the table lock. Compaction skips a mirror claim when no mirror is enabled. Manifest generation and retirement have their own catalog work.

The leaf update and the root increment are one script, together with the two comparisons. Storage writes, mirrors, and observability calls are outside it: publication as a whole is not one transaction. A write or compaction that fails before its commit is sent removes the files it stored; if the storage refuses that as well, or the process is killed, they stay, and no snapshot names them. After the commit was sent nothing is removed. Schema or mirror failures after native publication do not fail the write: they are in `last_output_status` ([below](#what-became-of-the-outputs)). Monitoring, quality notification, and audit failures are logged or suppressed.

A first write stores nothing for its table until it commits. It builds its snapshot from that of a table without files, which is in no file and was read from no entry, and publishes it over nothing (`RedisCatalog.commit_leaf_and_bump_root(over_nothing=True)`): the commit is what creates the table. The entry is stored only where the table has none, so a table another writer created in the meantime is not replaced; the commit is then refused (`SnapshotSupersededError`, or `LockLostError` when the lock went with it) and the write made again is built from the table that is there. The first snapshot has no previous one (`previous_snapshot` is null), is `snapshot_version` 1, and its entry is version 1: the numbers a table's first commit has always had. The table used to be created before the write wrote anything, as an entry of version 0 naming an empty snapshot, and taken back when the write failed.

### What a failed commit means

The lock manager renews acquired leases with a background heartbeat. Ownership is verified by the script that publishes, and so is the table's state: the commit names the version of the catalog entry its snapshot was built from.

| Raised | What happened |
| --- | --- |
| `LockLostError` | The lock key does not hold this writer's token, or the heartbeat recorded its loss. Nothing was published. |
| `SnapshotSupersededError` (a `LockLostError`) | The entry is not at the version the snapshot was built from: something was published since this writer read the table. Nothing was published. |
| an error of Redis or of the connection | Nothing was published, and Redis was asked. |
| `CommitOutcomeUnknownError` | Publication could not be established. Check `snapshot_path` against the table's current snapshot and its ancestry before retrying. |
| `SecondaryOutputError` | Only with `SUPERTABLE_RAISE_ON_OUTPUT_FAILURE=true`. The primary snapshot is published, but schema or mirror synchronization failed. Use its `snapshot_path` to repair those outputs; do not append the same input again. `commit_outcome(error)` returns `CommitOutcome.PUBLISHED`. |
| `CommitNotReplicatedError` (a `SecondaryOutputError`) | Only with `SUPERTABLE_REDIS_WAIT_REPLICAS` set. The snapshot is published, but not known to be on enough Redis replicas. Do not append the same input again; see [what Redis has to keep](05_redis_catalog.md#what-redis-has-to-keep). |
| `DeletionInProgressError` | Check `storage_active`. If true, another worker has a live storage claim. Wait and retry the blocked operation. Otherwise a pending deletion blocks publication. Resolve the drop before submitting a new write. |
| `PermissionError` for a linked share | The table is another lake's, narrowed by a row filter or column list. Nothing was read or written. Write to a table of this lake ([RBAC](11_rbac.md)). |
| `PermissionError` for a live replica | The replica root fenced publication. Submit the mutation to the writable source. |
| `PermissionError` for a lake that was set read-only | The flag was set after the write had been let in. Nothing was published. |

For a pending table drop, call `SimpleTable.resume_delete(super_table, simple_name, role_name)`. For a pending lake drop, retry `SuperTable.delete(role_name)`. A worker renews its storage claim while active. If it stops renewing, the claim expires within 30 seconds of the last renewal. A table drop waits up to 60 seconds for the lock. A storage claim still active after that wait produces `DeletionInProgressError` with `storage_active=True`. Unrelated lock contention can produce `TimeoutError`. Claim expiry does not cancel the deletion intent. A retry can complete that intent.

A commit that got no answer (a connection or timeout error) is sent again, up to four times within a second and a half, by the same script and under the same comparisons. That is safe because of the version: had an earlier sending run, the entry is one version on and the next is refused, and the writer then reads the entry, which names the snapshot it holds. A write whose snapshot is named there returns normally.

Once a sending has gone without an answer, a commit can still be on its way in a connection the writer has closed. From then on the writer concludes nothing while it holds the lock: whatever ends the attempts (the last one unanswered too, the lock reported lost, an error of Redis), it releases the lock first and reads the table after, so a commit that arrives late finds the lock gone and writes nothing. "Published" is read from the table's entry and the snapshots it leads back to: the entry names this write's snapshot, or a snapshot that was built on it (each snapshot names its predecessor), which is the case when the lock went to another writer after the commit was in. Without that, such a write raised `LockLostError` with its rows in the table.

A write or compaction that turns out to be published after losing its lock takes a new lock, with a ten-second acquisition window, and refreshes the schema record and mirrors from the current snapshot. A failure of that is reported as any other failure of the outputs. The primary snapshot remains published.

### What became of the outputs

The rows are committed before the schema record and the mirrors are written. What fails after the commit does not make `write()` or `compact()` raise: a caller that catches an error and appends again would store the rows twice. The metric, the quality trigger and the audit event are sent as after every write, and `DataWriter.last_output_status` has the outcome of the object's last write or compaction. The metric carries the same dictionary as `output_status`, and so does the result of a `compact()` without an operation ID.

| Key | Meaning |
| --- | --- |
| `native` | `published` once the rows are in; `pending` after a call that had nothing to publish or did not get that far |
| `secondary` | `ok`; `partial` when every output was written and a mirror lacks a column that has values; `failed` when the schema record or a mirror was not brought up to date |
| `left_out` | `{format: {column: reason}}`: the columns that are not in the schema of the Delta or the Iceberg mirror. A column that holds only NULL is listed and does not make the status `partial` |
| `errors` | For `failed`: the snapshot path, the error's type and its redacted text |
| `repair_path`, `repair_recorded` | The record of the failure in the table's storage folder, and whether it is there |

A failure is kept on record in the storage (`_output_repair.json`) and in Redis. The next write that brings the outputs up to date clears both, and so does every compaction. A record that cannot be cleared is logged and stays for the write after. Where Redis could not be told of a failure and the process ended, `_output_repair.json` stays until the next compaction.

`SUPERTABLE_RAISE_ON_OUTPUT_FAILURE=true` makes `write()` and `compact()` raise `SecondaryOutputError` for `failed`, after everything else has been done.

`write()` and `compact()` propagate interruptions such as `KeyboardInterrupt` and `SystemExit`. Call `supertable.commit_outcome(error)` to determine whether publication was confirmed, refused, or still uncertain. A second interruption during reconciliation is propagated with an unknown outcome. Reconcile an unknown outcome before retrying a mutation.

The commit used to be followed, when it failed, by three separate calls (read the lock, set the leaf, increment the root). Between the first two another writer could take the lock and commit, and was overwritten; and a root increment that failed after the leaf was set raised from a write whose rows were already visible. There is no implicit three-call fallback now: a missing lock token, unavailable commit script, or malformed commit reply refuses publication rather than issuing separate leaf and root writes. See [locking](08_locking.md) and [catalog](05_redis_catalog.md).

## Writers in forked processes

Polars computes on a pool of threads that it starts at its first real use, and the threads do not come along with a `fork`. In a child of a process that had already used Polars, through this library or by itself, a write would wait for ever. `write()` and `compact()` therefore raise `RuntimeError` there before they ask for the table's lock; the first such call takes about five seconds to find out. `MirrorFormats.refresh_parquet_manifest()` does so for a table with deleted rows, and gives the lock back. Start workers with the `spawn` or `forkserver` method, or fork them before the parent writes, reads or uses Polars. A parent that has only imported the library, as with `gunicorn --preload`, is fine for this: its children start a pool of their own, and read and write as any process does. How such a child ends is up to DuckDB, Polars and PyArrow. A child forked after they were imported that leaves the normal way (`sys.exit`, the end of the script) can crash in their native shutdown code (exit status 134 or 139), or wait there until it is killed; both were seen, with DuckDB 1.5 and Polars 1.40 and 1.44, in a child that had done nothing at all. That is after Python has run its exit handlers, so the rows are committed and the monitoring and audit queues are written. The children of `multiprocessing` do not end that way. A server that recycles its workers is better off without preloading.

A read in a child of a process that had used Polars is refused in the same way, but only where it needs those threads: to look up the statistics of a table's files (nearly every query that names columns, unless the parent had just asked for the same), and to make a frame of text columns. `SELECT COUNT(*)`, for one, is answered. `DataReader.execute()` returns the error status with this message, `stream()` raises it.

## Recoverable operations

Prepare and save an operation ID before submitting a write that must be safe to retry after a process exit.

```python
operation_id = writer.prepare_operation("superadmin", "orders", ttl_seconds=86_400)
# Persist operation_id alongside the job's input and write options.
result = writer.write("superadmin", "orders", frame, ["order_id"], operation_id=operation_id)
receipt = writer.get_operation_receipt("superadmin", "orders", operation_id)
```

For `compact`, prepare with `operation="compact"` and pass the ID to `compact(..., operation_id=operation_id)`. Preparation, mutation, and lookup require WRITE access. Each ID is scoped to the preparing role and table incarnation. The first attempt binds it to the typed input and options. A repeated request with the same intent returns the original result. A different request using the same ID raises `OperationReceiptError`.

The receipt reports `prepared`, `pending`, `fenced`, `published`, `no_op`, or `unknown`. A fenced attempt can resume with its original ID under a fresh lock. A published receipt includes the snapshot path and catalog versions. The write tuple or compaction summary is available in `result` for terminal receipts. Compaction timing for an ID-enabled request is recorded at primary publication. Schema and mirror refreshes follow separately.

The default retention window is 24 hours, measured from preparation by Redis. Save the ID through that window and reuse it for retries. With `unknown`, reconcile the operation before submitting a new ID. Table drop retires unfinished IDs and keeps terminal receipts until they expire. Lake drop removes the namespace's receipts. Exact retry requires an authoritative catalog with the receipt history intact. Errors from an ID-enabled call also carry `supertable_operation_id`.

## Overwrite matching and Parquet output

All existing resources begin as candidates when overwrite keys are supplied. A statistics artifact can eliminate files whose stored ranges cannot match the input. Missing or unsupported bounds retain the candidate. The bounds are those of the key column itself: the statistics name a field inside a nested column by its path, which is also the name of a column (`s.x` is the field `x` of a struct `s`, and a column `"s.x"`), so a row that records a nested field (`exact_type`) is not a key's, and where two rows of one row group share a name and nothing says which is the column, that row group is ruled out of nothing. A file holding the key 2 used to be ruled out by a struct's 1000 to 3000. A date and a timestamp of every unit, with a zone or without, are one kind of bounds. The join that follows compares most of them with each other exactly (below) and refuses a timestamp with a zone beside one without; a file whose key it would refuse is not ruled out by the bounds, so that the write meets the refusal whichever files they would have left, where the same write used to go through or fail by where its keys lay. The range of a timestamp key with a zone is taken from the instants the column stores. It used to go through a Python time in the zone, which mixes the zone rules inside polars with those of the installed tz database: for a zone the two disagree about (America/Vancouver and Africa/Casablanca for current dates, others for older ones) the file that held the key was ruled out, so an upsert left the old row beside the new one and a delete deleted nothing. Tables that were written with such keys can hold a key twice. A key column holding a value Python cannot hold (a timestamp in the year 10000, the last day of 9999 west of UTC) rules nothing out; computing its range raised, and the write with it. A write without overwrite keys matches no key and builds no candidate set: the step records its counters (`resources_total`, `overlap_files_false`, `overlap_files_total_bytes`) in one pass over the snapshot (`find_overlapping_files(..., want_candidates=False)`).

The process also keeps the key values of small files. A file of at most 4,096 rows is remembered by the distinct non-null values of its key columns, taken from the frame it was written from when the write had overwrite keys, or from the frame matching read it into the first time it had to. A remembered file none of whose values of some key column is among the incoming ones is dropped from the candidates before anything opens it; the counter `key_values_pruned_files` says how many. Only integer and string key columns are compared, strings byte for byte, and never one with the other; an incoming NULL in a column, more than 16,384 distinct incoming values of it, or a file this process has not met keep the candidate. Nothing of this is stored in the table: another process reads such a file once and then knows it. `SUPERTABLE_KEY_VALUES_CACHE_MAX_BYTES` bounds what is kept, counted as the memory it takes; `0` switches the test off.

The candidates that are left are read with their key and row ID columns and used in the order given. The files after the one in use can be read ahead of their turn, by up to eight threads the process keeps for all its writers (`SUPERTABLE_WRITE_READ_AHEAD_THREADS`: how many at a time for one write; `0` chooses 2 on `LOCAL` and one file after another on an object store, `1` reads one file after another). At most 8 MiB of files, by their stored size, are read ahead of the file in use; a larger file, or one whose size is not stored, is read on its own. A write reads ahead only while no other write of the process is reading its own candidate files; beside another it reads one file after another, so writers that run at once are not slowed by each other's reading threads and a process never asks the store for more than its writers and one write's files at once. A file's frame is used for that file only, in its turn, and a file that can be read is read once. A read that did not return its file while other reads of the write were on their way, because it failed or found no file, is not taken for a missing file: the writer lets those reads end, reads that file again itself, alone, and reads the remaining files of that pass one after another; a file that cannot be read is therefore asked for twice. What the writer's own read finds is final. A candidate file that cannot be read, or is not in the storage (`SnapshotFileMissing`), fails the write and nothing is committed: the candidates are files the table's snapshot names, read under the table's lock, and nothing in the library removes such a file. (Such a file used to be taken for a file with no matching row. An upsert then left the row it replaced in the table beside the new one, a delete deleted nothing, a `newer_than` write let a stale row in, and each returned success.) A thread that has not started on a file when its turn comes leaves it to the writer. When the write returns or raises, no read of it is still running; a writer that is being stopped (`KeyboardInterrupt`, `SystemExit`) does not wait for the reads on their way, and the process waits for them at exit as for any pool thread. The counters of a read (`files_read`, `bytes_read`, `rows_read`) are added when its file is used; the spans `io.exists`, `io.read_parquet` and `io.arrow_to_polars` add up the time the reads took on their threads, which is more than the time the write waited for them. The writer's own deciding read is alone among the reads of its write, not among those of other writers in the process, and it follows the write's own burst of requests: this is the room a store with request limits loses when files are read several at a time.

A key or version column of a file is the one a read takes it for: the letters A to Z are compared without case, as the engine compares column names, so `ID` in an older file is the `id` of the incoming rows (`É` and `é` stay two columns). A keyed write used to take a column by its exact name: an upsert of `id = 2` left the row `ID = 2` beside the one it wrote, and a version column spelled another way was no version, so a stale row replaced a newer one.

A key column that no file of the table has (a misspelt name, a column renamed at the source) names no row. One NULL in it used to name every row of the table: a delete emptied it and a one-row upsert replaced it, both reporting success. The following writes raise `ValueError` before anything is published. A table without data files is not asked, and a table written by an older release, whose schema lists only the columns of the last write, is asked through its statistics and, for files they do not describe, their footers.

- A delete whose key or `newer_than` column the table does not have, as a `SELECT` of the column is refused.
- An upsert with a row that is NULL in every new key column, when the table has none of its key columns.
- An upsert that adds a key column to others the table has, when a row that is NULL in the new column would replace several live rows. Where each such row replaces one, it is the first write under a longer key and goes on.

`SUPERTABLE_REFUSE_UNKNOWN_KEY_COLUMNS=false` lets these writes through as in 3.5.8, with a warning in the log: a key column the table does not have matches no row, and a delete that only lacks its `newer_than` column deletes every row its keys name.

A key column that a file does not have is NULL in every row of it, to a keyed write as to a read: a key that is NULL there names those rows. They used to be passed over by the join, so an upsert of `(k=1, g=NULL)` left the row `(1, NULL)` of a file written before `g` beside the one it wrote, a delete of that key deleted nothing and returned 0, and a write with `newer_than` let a stale row in; the same write was right once a compaction had copied the row into a file that has the column. A key column of no type on one side (every value NULL: `pl.DataFrame({"g": [None]})`) is given the type it has on the other before the two are compared, where the write used to fail with a `SchemaError`; and a key stored as categories is compared with a text key as the text it is. Timestamps are compared as the instants they are: two zones of one unit are the same instants; of two units the finer one is brought down to the coarser where it is a whole number of it, and matches nothing where it is not (a key in nanoseconds, which is what a pandas timestamp is, against files in microseconds: T matches T and T + 1 ns matches no row); a date is that day's midnight beside a timestamp without a zone. These used to be refused when a file was opened and let through when none was. A duration is the whole number its file stores for it, beside whole numbers and beside durations counted in another unit: a file says of such a column that it holds whole numbers and nothing more, every read of the table shows those numbers, and the scan matches them. Two DECIMALs of one scale and two precisions are compared in the wider precision, which holds every value of either; they used to be refused as two types, so a table written from a frame of Python decimals (which polars types `Decimal(38, s)`) could not be written by key from a source that declares `decimal(10, 2)`, whether or not a key matched. A timestamp with a zone beside one without is still refused by the join (which instant a time without a zone is depends on the zone it is read in), as are keys of types that do not hold the same kind of value (a whole number with text or with a fraction, a truth value with a whole number, decimals of two scales). Whether a write meets that refusal does not depend on what was ruled out before the join: a file is ruled out, by its bounds or by the key values this process keeps of small files, only where the join would take every key column of it. The join itself is asked, once for a pair of types (`_the_join_takes`); for the bounds this goes as far as the statistics record the files' exact types. A write with a truth value for a key used to go through where the whole numbers of a file began above 1 and fail where they did not, and a write with a mistyped key column went through in a process that knew the file's other key column and failed in one that did not.

With `newer_than`, the files are taken by the types of their key and version columns, and each group is asked only about the incoming rows whose key it holds. They used to be put end to end in one type wide enough for all (`vertical_relaxed`): microseconds beside a file of milliseconds were compared as milliseconds, nanoseconds beside microseconds as microseconds, and an incoming row that was newer by less than the coarser unit was dropped as stale with the write reporting success, by a file that held none of its keys. Two timestamps in different units are compared as the whole numbers they are stored as. Versions of two numeric types are compared exactly too, not in a type wide enough for both: whole numbers with and without a sign by the sign and then as unsigned, a whole number beside a fraction against the fraction rounded down or up (as fractions 2^53 + 1 is 2^53, and a version newer by 100 ns in 1.7e18 was dropped as stale), a DECIMAL beside one of another scale or beside a whole number as DECIMALs of the larger scale where every value of both fits one, a date beside a timestamp without a zone as its midnight, text beside text stored as categories as text. Every other pair of types is refused with `VersionNotComparable` and the write changes nothing: a DECIMAL beside a fraction, a timestamp with a zone beside one without or beside a date, a number beside text, a date or a truth value. The engine answers most of those, in a type of its choosing or by the numbers underneath, and the answer was a newer row dropped or an older one let in.

A version that is NaN is the greatest there is, as it is to the engine: an existing NaN makes every incoming number stale, and an incoming NaN is newer than every number and not newer than NaN. The greatest version a key has in the table is taken in that order (`_greatest_version`). It used to be taken with the aggregate's own `max`, which leaves NaN out within one chunk of rows and returns NaN over two chunks put end to end: for a key whose live versions are NaN and 1.0, an incoming 2.0 was stale when the two rows lay in two files, got in when they lay in one, and always got in with the write probe on.

If `SUPERTABLE_DUCKDB_WRITE_PROBE` is enabled, matching first tries a DuckDB scan projecting the keys, row ID, optional comparison column, and filename. The scan stands in for the join only where the two compare alike: the statistics must describe every candidate file and show each key and version column in the one kind the incoming frame has it in, and that kind must be one DuckDB holds exactly (not a timestamp of nanoseconds with a zone, which it cuts to microseconds; not a time of day, a duration, binary, categories or a column of no type). For a file described before `exact_type` the two type names are compared, which is enough for every kind but two: of a timestamp they say neither unit nor zone, and of a DECIMAL neither precision nor scale. Such a candidate is asked what the column is, once, by the engine that is about to scan it (`parquet_schema`, which reads the footers of many files at a time and no more than the footers); a description that is not understood to the letter is no description, and the file is then left to the join. The answer is kept by the process and written into the statistics by the write that asked (`probe_files_described`), so a file is asked once and not once a process. Without this every keyed write to a table written before `exact_type` lost the scan until its files were rewritten. A candidate that spells a key or the version column in another case of A to Z than the frame leaves the write to the join as well (`_spelled_another_way`): the statistics are asked about a column by the name the frame gives it, so nothing would be known of what that file holds under the other spelling, and the join binds the name file by file. The scan gives every column back under the name it is asked by. DuckDB names what it returns as the first file it is handed spells it, so asked for `"v"` of a file that spells it `V` the scan returned a column `V`; what follows found no version column, compared nothing, and an older row replaced a newer one, with the write returning `(3, 1, 1, 1)` where the row was stale. The files reach the scan in the order of a set, so with both spellings among them the outcome changed from run to run; and with a key held as `k` (whole numbers) in one file and `K` (text) in another, a delete of `k = 3` took the row `K = '3'` out or was refused. A version column that is asked for and is not in what the scan returned leaves the write to the join. In every other case the join decides (`probe_left_to_the_join`), as with the probe off. Before this the scan matched keys a nanosecond apart as one, gave a key column the type of whichever files the statistics had left (16777217 beside a FLOAT file was compared as a FLOAT), and coerced an incoming key the join refuses. It joins against distinct incoming keys and resolves storage paths, with a presigned-URL retry for selected failures. Unavailable or failed probing falls back to projected Polars reads. The scan is given the candidates that are left after the key values of small files have ruled some out. A scan binds its columns by name over the files it is given, so a scan that fails over the files left is run once more over every candidate before the files are read (`probe_retry_all_files`): a key column that only the dropped files have is NULL in the others when they are scanned together and no column at all when they are scanned alone.

A keyed write comes out the same whichever of the two finds its rows, and whatever was ruled out before:

- A file whose statistics were written before the exact type was recorded is asked what its rows do say (the physical type and the name of the logical type). It is ruled out by its bounds only where the join takes the key whatever the column is exactly; where that is open (the unit and the zone of a timestamp, the width of a whole number) the file is left for the join, and the frame it is read into then says what the column is, which is kept and put into the statistics so that the file is read for this once. Such a file used to be ruled out first, and an upsert of a key with a zone to a table of keys without one was refused or carried out by where the key lay.
- A file this process remembers is ruled out by its key values only while it is known what every key column of the write is in it. A file written by a write keyed on `k` says nothing of `g`.
- A textual version column has one comparison order, used alike by an upsert and by a delete with `newer_than`. The snapshot keeps it in `version_orders`, separately from the schema. Without a record, the schema supplies the initial order. Strings and Categoricals use lexical order. An Enum uses the declared sequence. Once recorded, the order survives a change of representation. An Enum input to a column recorded as lexical still compares as text. It is the order of the versions the table holds: when no data file has the column any more (the table was emptied, or the rows that had it were deleted), an Enum input sets a new order. Plain text declares no order and is compared in the recorded one.
- An Enum declaration can add categories while preserving the previous order. A publishing write, including a delete, records the extension. An all-stale call publishes nothing. If the stale decision needs a new category position that would go unrecorded, the call raises `VersionNotComparable`. An incompatible declaration or an unplaceable version encountered in a comparison also causes a refusal. A delete of a missing key has no live version to compare. List, array and struct versions are unsupported.
- A key or a version column named `__file__` leaves the write to the join. The scan returns each row's file under that name, and the caller's values went into the deletion vector as file names.
- System timestamp keys and row-ID keys whose type differs from Int64 go through the join. The optional scan continues to handle Int64 row-ID keys when the other eligibility checks pass.
- Key ranges exclude a file only when they rule out every recorded row group and the statistics agree on group sizes that add up to the file's snapshot row count. A floating key containing NaN has no usable range.
- For legacy files holding a finer time of day or zoned timestamp, an aligned key component matches the microsecond visible on reads. A fine delete component matches the exact stored value. A compound key applies the precision rule independently to each component.

Parquet files without the current floating-point statistics marker can carry finite footer bounds that omit NaN or finite values in the same row group. Reads and keyed writes guard against those bounds. A keyed write that reads an entire, unambiguous NaN-free key column can record that proof on the existing file in its next published snapshot. Later keyed writes can use that column's bounds. Writes and compaction retain statistics for safe Parquet columns and nested leaves where the encoder can identify them. Run `compact(small_only=False)` to re-encode eligible files. Check which resources compaction replaced. If it leaves an affected layout intact, export the live rows with `SimpleTable.export_to(..., small_only=False)` and load them into a fresh table.

A write that publishes nothing, such as a `newer_than` write whose rows are all stale, has no snapshot to record such a proof in. The writing process keeps what it proved, by file path and size, for as long as it lives (for at most 65,536 files, least recently used first out). Its later writes keyed on the column trust the bounds of those files instead of reading them, and the next of them that publishes records the proof. A process that starts afterwards reads each older file once more, until a published write has recorded the proof.

A file is stored only when it is one whole Parquet file with the rows of the write (`NotAParquetFile` is raised otherwise, and nothing is published). A frame with a NaN is encoded by Arrow, and by Polars where Arrow refuses it, as it does a fixed-size list in which a row has none; the second encoder never shares a buffer with the first. New Parquet data uses Zstandard, the requested compression level, statistics, and row groups of 122,880 rows. Ordinary writes pass no overwrite sort columns to the file writer; sorting is by `__timestamp__` when present. Rows that are already in `__timestamp__` order are encoded as they are: the rows of one write share a timestamp, and a merge of files written one after another concatenates them in order, so only a frame whose rows are out of order is sorted. A write does not split its incoming frame into bounded-memory chunks using `max_memory_chunk_size`: that setting chiefly controls compaction decisions and grouping.

## Tombstones and automatic compaction

A data file all of whose rows are in the deletion vector leaves the table without being rewritten. That is told by the vector alone (as many pairs under the file's name as the file has rows) only for a vector the writer vouches for: the snapshot marks the vector's parts (`tombstone_vouched`) when the vector was empty, or vouched for, before the write that made them, which is every vector this library built. A vector with a part from elsewhere (an earlier library, another tool) can name a file for a row the file does not hold; for such a vector a file that may be dead is asked for its row ids first, and the pairs that leave are those of the rows that left. A delete of everything reports the rows of the table's files less the rows of them the vector already hid, not less the vector's height (`rows_the_vector_hides`).

Tombstones contain `(__file__, __rowid__)` pairs. New deletions normally add a Parquet part; when adding a part would exceed `SUPERTABLE_TOMBSTONE_MAX_PARTS`, the parts are checkpointed into one combined artifact. The default limit is 100 parts.

Every part the snapshot names is needed to reconstruct the deletion vector. Mutations that need the vector refuse missing or unreadable parts before publishing; a write that would only have drained it goes on without the maintenance. Only a complete vector is cached for reuse. An append to a snapshot with an established row-ID watermark needs no vector read. Establishing a missing watermark requires every current data file and every vector part. If repeated reservations remain below the watermark, the writer raises `RowIdCounterUnstableError` before publishing. See [upgrading mixed-version lakes](17_releases_of_two_ages.md).

A resource whose deleted count reaches its physical row count is removed from the next snapshot, along with unnecessary tombstone entries. This is logical reclamation: the old data object is retained.

A file is small while both of these hold: its stored size is under `max(1, int(max_memory_chunk_size * 0.75))`, and its decoded size is under three quarters of 32 times `max_memory_chunk_size` (384 MiB at the default). The decoded size counts 8 bytes a value, and beyond that the bytes of text, binary and nested values four times each, so 96 MiB of text are enough. A text stored as categories (a dictionary column) counts once for all rows that have it. Every file records what it decodes to (`decoded_size` in its resource). A resource that records no row or column count is judged on its stored size alone. Automatic small-file compaction triggers when the count of small files reaches `max_overlapping_files`, or their combined stored bytes exceed `max_memory_chunk_size`. Tombstone compaction triggers when the current combined deletion vector reaches `max_tombstone_rows`; the small-file trigger takes the deleted rows out of the small files it is about to merge, and out of no other file. The pairs of the other files stay in the deletion vector until it reaches `max_tombstone_rows` or `compact()` runs. (The whole vector used to be drained for a small-file merge: after a hundred small upserts the next one copied every large file that had one deleted row.)

This maintenance never ends the write it runs in. A step that fails, for a full disk, a refused request or a file that cannot be read, is given up whole: the files it made are removed, the steps after it are skipped, and the write is published with the table as it was before the step. On local storage the disk is asked first, and a step it has no room for is not begun. The log says `maintenance given up`, and the write's metrics count `maintenance_failed`. The snapshot then records `maintenance_wait`, the number of small files and of vector rows at that time, and later writes try again only when that number has grown by a tenth, and by ten at least. A file the drain cannot read stays in the table with its pairs in the vector. `compact()` does the same work at once, raises the error where a write goes on, and ends the wait.

Which small files a write then merges depends on what opened the gate:

- All of them, when their stored bytes exceed `max_memory_chunk_size` or their estimated decoded size reaches the threshold above. What is written is then big enough not to be merged again.
- Otherwise the file count opened the gate, and merging everything would write one more small file. A file is left out while it holds more than a tenth of the rows being merged, largest first. It stays in the snapshot untouched and is merged by a later write, once about ten files of its size have gathered. A file that an earlier merge wrote is therefore not read back and rewritten by every merge after it.
- All of them again, if leaving files out would leave more than half of `max_overlapping_files` small files behind. Leaving one file out takes ten others to merge, so a table whose `max_overlapping_files` is ten or less merges all.

Explicit `compact()` considers all small files for merging. `small_only=False` also considers large files. A file can remain separate when no other candidate has compatible types or when removing it would change a legacy column name.

Compaction reads and rewrites selected live rows, preserves row IDs, and removes replaced resources from the next snapshot. It stacks rows and casts none.

Files with historical case variants of system column names keep their physical spellings. When a file can establish which variants the table exposes as separate user columns, compaction can retain that file and the deletion vector that hides its deleted rows. The visible column values and row counts stay consistent through compaction.

A table's files need not agree about a column's type (one write brings whole numbers, the next a DECIMAL), and a merge takes files only together with files that agree with them about every column they share. Files that do not agree are merged each with their like, into a file of their own; a file that has no like among the candidates stays in the snapshot as it is. A column that only some of the merged files have is NULL for the rows of the others, and a column without a value in one file (every value NULL, whatever type it was written with) takes the type it has in another: neither changes a value. That column does not make files agree where a read makes one type of the two types all the same (`BIGINT` of `INTEGER` and `BIGINT`, a DECIMAL of two, a `STRUCT` with the fields of two): under the type of the other file it would be read as another type after the merge than before it, and a field only it has would be gone. A merge used to give such a column one type by rules of its own and turn the values into it: a DECIMAL 1.99 became 2 beside whole numbers, a whole number became a day in 1970 beside dates, timestamps of two units and decimals of two precisions became text, the largest unsigned number became NULL beside a signed one, and a binary column beside a text one made the merge raise, in the write that opened the gate and in every write after it. The table then also read differently after a merge than before it, since a reader gives such a column a type by the engine's rules, which are others. `export_to` copies by the same rule. A column is the one a read takes it for here as well: `v` in one file and `V` in another are stacked as one column, under the spelling met first (they used to become two columns of the merged file, which a read shows as `v` and `V_1`, so a query for `v` was given NULL where it had been given the value); a file that itself has two columns of one such name is merged with no other.

Whether two files agree is known for certain once both are read, and where nothing else is known a merge finds out that way: it reads the small files, stacks the ones that agree, and leaves the rest. The statistics record what each column of a file is (`exact_type`), so where they say it of every small file the question is answered before anything is read. The small files are put into groups that may be merged (`small_file_groups`), and each group is a table of its own to the gate and to the selection: it is merged when it has gathered `max_overlapping_files` files or `max_memory_chunk_size` bytes by itself, a file that is alone in its group opens no gate and is not read, and a merge takes one group after another, each into files of the full size. A table that holds a column in K kinds can therefore keep up to K times as many small files as one that does not. Before this, files of two kinds counted towards one gate: a merge was tried twice as often as either kind had a file's worth, every merge read the files it could not merge and wrote small files again, and a process that makes a single write merged, and drained the deletion vector, on every write (merges read three to five times the bytes of a table of one kind; with groups they read the same).

The statistics take some files for alike that a frame does not: a timestamp with a zone is stored as the instant whichever zone it is shown in, and text is stored the same whether or not it is read as categories. Such files are selected together and read, and not stacked; and a table whose files were described before `exact_type` is not grouped at all. For those the writer process remembers the small files its last merge of a table selected and did not take, and leaves them out when it asks whether the gate is open; another process finds out by one merge of its own.

A file written from files of the table stands, in the table's list of files, where the first of them stood (`SimpleTable.update(placed=...)`): what a merge wrote, and the survivors of a file the deletion vector was drained from. The order of the list is the order a read takes the files in, which decides the order of the columns of `SELECT *` and the type of a column that is of three or more kinds ([query engine](09_query_engine.md)); with new files put at the end, a read after a merge or a drain could show the columns in another order or a DECIMAL in another precision than the read before it. What a write and a compaction record as the table's schema is in [schema behavior](03_data_model.md#schema-behavior): the columns of the write's frame, and beside them every column a file of the table still holds, whether or not the write merged.

A table that holds a column in several types keeps more files than one that does not, and read pruning rules no file out by such a column ([query engine](09_query_engine.md)). Writing a column in one type is what keeps both whole.

A merged file is closed when the stored bytes of its source files reach `max_memory_chunk_size` or their decoded size, counted as above, reaches 32 times that (at the default 512 MiB of numbers or 128 MiB of text), whichever comes first. The second bound comes into play for data stored in about a quarter of a byte a value or less, and for text that repeats itself. A merge can hold one more small file than the bound says, and needs several times the decoded size of a chunk in all: the append that merges 99 files of repetitive JSON (2.8 MiB stored, 1.9 GiB of text) runs in 1.5 GB. A file written by an older release records no `decoded_size`; unless the statistics show that it holds numbers only, a merge fetches it once more, before it takes deleted rows out of it, measures it a piece at a time and records the result. It stops when the file is known not to be small, and takes the rest to be like what it has seen. Such a file is not read further, now or later, and keeps its pairs in the deletion vector until that is drained as a whole. After a merge the memory its files were decoded into is returned to the operating system (`release_unused` on Arrow's default pool). A small-file merge leaves a file it cannot read, or does not find, where it is: the file stays in the snapshot with its rows and a later merge takes it. The drain a write does leaves such a file, and its pairs in the vector, in the same way. The drain of `compact()` does not pass a file over: one it has to rewrite that cannot be read or is not found fails the compaction. Source data is not otherwise validated as part of compaction.

A drain removes matched rows from the new snapshot where it can do so safely. The table keeps any remaining pairs in its deletion vector. The pointer clears only when the last pair goes.

- A file that preserves the identity of a legacy column can remain in the snapshot with the pairs that hide its deleted rows.
- A pair naming a file missing from the snapshot stays in the vector. The row can still be present under the same ID in another file.
- A row ID absent from its named live file is retained with the file name `""` (`TOMBSTONE_NO_FILE`) to keep it out of that file’s reclaim count.

The drain checks individual row IDs. Counts alone cannot prove that a file contains every row named for it. If no pair can be removed, the existing vector stays in place. A physical file copy can still include rows hidden by a vector. Check [mirror semantics](13_mirroring.md) before relying on such a copy.

A merge, a drain and an export read whole files, through Arrow (`processing._read_parquet_safe`: the storage's `read_parquet`, then `polars.from_arrow`). The files are written by polars, and Arrow does not read everything polars writes: it refuses a file with a fixed-size list column (`pl.Array`) that holds a NULL ("Expected all lists to be of size=2 ..."), at any depth of nesting, and one with a column of 128-bit whole numbers. A file Arrow refuses is read by the engine that wrote it instead (`polars.read_parquet` of the file's bytes), counted as `files_read_by_the_engine`. Before this such a table could be written and queried and then never maintained: `compact()` raised, a write that had to drain the deletion vector raised (so the table took no delete once the vector had reached `max_tombstone_rows`), an export raised, and a small-file merge passed the file over every time. Only Arrow's own refusal of a file's contents is answered this way (an `ArrowException` other than out-of-memory, raised by the storage or behind the error the storage raised in its place); a file the storage could not hand over raises or is passed over as before, and is not fetched a second time. For a file both readers read nothing changes, and the two give the same frame for every column type the test suites cover (`supertable/tests/test_a_file_arrow_refuses_is_read_by_the_engine.py`). A keyed write's read of its candidate files asks for the key and row ID columns only, which Arrow reads from such a file unless one of them is the refused column, or the file is refused whole (128-bit numbers); the same fallback then applies.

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

The returned dictionary contains query/actor/table identity, requested options, `files_before`, `files_after`, `files_compacted`, `tombstone_rows_removed`, `tombstone_files_rewritten`, `new_resources`, `sunset_files`, `total_rows_written`, `duration`, `lineage`, and `timings`. `total_rows_written` comes from the resource-compaction phase, not a final logical table count. If nothing is rewritten or retired and the deletion vector is the one it was, no new snapshot is published. A compaction records the columns of the files it wrote and beside them the columns the schema had that a file of the table still holds; a column whose last file left the table in the compaction (a file drained to nothing) leaves the schema with it, and a compaction that writes no file and takes none out leaves the schema as it is (see [schema behavior](03_data_model.md#schema-behavior)).

## Error handling and operational boundaries

`write` and `compact` propagate their main exceptions, including validation, authorization, catalog/storage, timeout, and explicit lock-loss failures. They always attempt to release an acquired lock. Post-operation monitoring, quality notification, and audit emission do not determine success of the data commit.

The first commit creates its table. If the operation is interrupted during publication, the table can already exist. Inspect the commit outcome or consult the catalog before making the first write again.

Use `prepare_operation` and pass its `operation_id` for a retry that must survive a process restart. For a mutation submitted without an ID, check `commit_outcome(error)` before retrying. A blind retry after an interruption with a `PUBLISHED` or `UNKNOWN` outcome can store the rows twice. See [Python SDK](15_python_sdk.md) for a complete example.

# Upgrading mixed-version lakes

This page is for an operator who takes a lake from 3.5.8 to 4.0.0, or back. 3.5.9 differs from 3.5.8 only in what makes reads and writes faster, so what is said here of 3.5.8 holds for it as well, except that it has the pool of databases already.

4.0.0 reads and writes the lakes of 3.5.8 as they are. There is no migration step. Two of the package's requirements are higher: `polars>=1.40.1` (3.5.8 took 1.6) and `duckdb>=1.5.3` (3.5.8 took 1.2). Raise pins that hold older ones first. The order of an upgrade:

1. [Before](#before-the-upgrade): make a backup, and check the settings, Redis, the roles, the callers and a few tables.
2. [During](#during-the-upgrade): stop the 3.5.8 writers, upgrade the readers, then start the 4.0.0 writers.
3. [After](#after-the-upgrade): a few steps to do once, and results that differ.

To return to the older release, read [going back to 3.5.8](#going-back-to-358) first: some of it has to be done while 4.0.0 is still running. [Older Parquet layouts](#older-parquet-layouts) and [recovering a write](#recovering-a-write) are for reference.

## Before the upgrade

### Make a backup

Copy the Redis data and the storage together, with no writer running. The catalog, snapshots, deletion vectors, data files and mirrors belong to one moment; one of them alone cannot be put back. Try the upgrade on an isolated copy first.

### Check the settings

[What to check when upgrading](02_configuration.md#what-to-check-when-upgrading-to-400) lists every changed default with the setting that brings the earlier behavior back. These can keep a process from starting or from finding its data:

- **Sentinel.** `SUPERTABLE_REDIS_SENTINEL=true` without a valid host in `SUPERTABLE_REDIS_SENTINELS` is an error. 3.5.8 went on with `SUPERTABLE_REDIS_HOST`.
- **Redis over TLS.** `SUPERTABLE_REDIS_SSL=true` and `rediss://` now hold for the Sentinels and the master they name too. Where these listen on plain ports, set `SUPERTABLE_REDIS_SSL=false`. `SUPERTABLE_REDIS_TIMEOUT` (5 seconds) must be positive. See [Redis settings](02_configuration.md#redis-settings-that-the-main-catalog-consumes).
- **Storage over TLS.** Without `STORAGE_USE_SSL`, DuckDB now follows the scheme of the endpoint, where 3.5.8 read in clear. A store with a certificate of a private authority needs `SUPERTABLE_DUCKDB_CA_CERT_FILE`. See [consumer-specific details](02_configuration.md#consumer-specific-details).
- **`SUPERTABLE_PREFIX`.** A prefix with an empty or `.` part inside (`ten//ant`, `./warehouse`) is refused. 3.5.8 stored the objects under that name letter by letter: move them to the form the error gives, and set the prefix to it. See [paths](04_storage.md#paths-and-physical-layout).
- **`SUPERTABLE_HOME` on LOCAL.** A home that cannot be written is an error at the first relative write. 3.5.8 could go on in the temporary folder: move files it left there to the home. See [application home](02_configuration.md#application-home).
- **Spark.** `s3_*` options in a cluster's registration are no longer sent. Give the endpoint and the keys to the Spark server, and replace keys that stood in a registration. `SUPERTABLE_SPARK_SEND_S3_OPTIONS=true` sends them again. `SUPERTABLE_SPARK_BATCH_SIZE` no longer exists. See [access to the files](09_query_engine.md#access-to-the-files).
- **Audit.** With `SUPERTABLE_AUDIT_ENABLED=true`, a process that only reads or writes tables now records its events in Redis too; 3.5.8 did so only with `SUPERTABLE_ORGANIZATION` and `SUPERTABLE_SUPERUSER_TOKEN` set. Set `SUPERTABLE_AUDIT_PROOF_KEY` if daily chain proofs are saved: without it none is.
- **Memory.** Reads take their databases from a pool (3.5.8 kept one for every thread), and the limits for memory and threads are those of one database. See [the pool](09_query_engine.md#the-pool-of-databases).

### Check Redis

- Redis holds the catalog and is not a cache. Check persistence, `maxmemory-policy noeviction` and replicas against [what Redis has to keep](05_redis_catalog.md#what-redis-has-to-keep). On a running server turn the append-only file on with `CONFIG SET` first: a restart with the setting in the file alone starts with an empty database.
- All keys still begin with `supertable:`. A Redis user restricted to a list of commands needs more of them than for 3.5.8. In scripts: `EXPIRE`, `HKEYS`, `MSET`, `PEXPIREAT`, `PTTL`, `XDEL`, `ZADD`, `ZCARD`, `ZCOUNT`, `ZREM`, `ZREMRANGEBYRANK`, `ZREMRANGEBYSCORE`. From the client: `SCRIPT EXISTS`, `WATCH`, `UNWATCH`, `XDEL`, `XRANGE`, `ZRANGE`, and `WAIT` with `SUPERTABLE_REDIS_WAIT_REPLICAS`.

### Check the roles

4.0.0 holds a role to what it says where 3.5.8 did not, so some roles show less after the upgrade, and some are refused until they are saved again:

| The role has | In 4.0.0 |
| --- | --- |
| an entry whose table name is not in lower case (`Orders`) | It counts for the table. 3.5.8 did not find it: the table was refused, or read under `"*"`. |
| `access: deny` or `exclude_columns` in an entry | Queries keep to both now, and writes and metadata calls to `deny`. |
| an entry beside `"*"` under a name no table can have (`hr_*`, `lake.payroll`) | If the entry restricts, the tables it may be meant for are refused, with a message that names the entry. Write one entry for each table. |
| a filter with a part that is not understood (a `description`, for example), or with `BETWEEN` | Reads are refused with "The row filter of role … cannot be applied". Save the role with a valid filter; use a `range` list for `BETWEEN`. `SUPERTABLE_RBAC_STRICT_FILTERS=false` leaves out parts that are not understood. |
| an `OR` group beside another condition | The group is one condition, so fewer rows may show. |
| a filter on text | Text is compared exactly: `A` does not match `a`. The conditions of queries still ignore case (`SUPERTABLE_DUCKDB_TEXT_COLLATION`). |
| the type `admin`, with a denied table or an excluded column | It is held to them. |
| a denied, masked or filtered table | It reads `__data_quality__` only with an entry of its own for it. |
| tables of several SuperTables in its queries | Each SuperTable needs a role of the same name. `superadmin` reads across them. |

A query that names a hidden column without its table is refused, also when another table has a column of that name (`SUPERTABLE_RBAC_REFUSE_HIDDEN_NAMES=false` allows it). See [roles](11_rbac.md).

This script lists the entries and filters to look at. Run it with 4.0.0; it changes nothing:

```python
import re
from supertable.meta_reader import list_supers
from supertable.rbac.filter_builder import FilterBuilder
from supertable.rbac.role_manager import RoleManager

organization = "org"
for super_name in list_supers(organization, role_name="superadmin"):
    for role in RoleManager(super_name=super_name, organization=organization).list_roles():
        tables = role.get("tables") or {}
        for name, entry in (tables.items() if isinstance(tables, dict) else ()):
            where = f"{super_name}: role {role.get('role_name')!r}, entry {name!r}"
            if name != "*" and not re.fullmatch(r"[a-z][a-z0-9_]{0,63}|__[a-z0-9_]+__", name):
                print(where, "is no table name in lower case")
            filters = entry.get("filters", ["*"])
            if filters != ["*"]:
                print(where, "filters", filters)
                try:
                    FilterBuilder(name, ["*"], {"filters": filters})
                except Exception as error:
                    print("  refused:", error)
```

### Check the callers

- **Writes** can be refused that 3.5.8 took: a frame whose types do not fit the table's, a delete by a column the table does not have, a write to a linked share, two columns that differ only in the case of A to Z, a column without a name, times finer than a microsecond, a 256-bit decimal, a key match on rows without a row ID. See [validation](06_data_writer.md#validation-and-permissions) and [column types](06_data_writer.md#column-types).
- **A failed mirror** does not make `write()` or `compact()` raise, in either release. 4.0.0 reports it in `last_output_status`; `SUPERTABLE_RAISE_ON_OUTPUT_FAILURE=true` raises. See [what became of the outputs](06_data_writer.md#what-became-of-the-outputs).
- **Forked workers** of a process that had already used Polars are refused instead of hanging. Use `spawn` or `forkserver`. See [forked processes](06_data_writer.md#writers-in-forked-processes).
- **Monitoring drains.** `drain_partition` no longer deletes what it returns. The job has to call `acknowledge_monitoring_drain` after storing the records, or pass `acknowledge=True`. When Redis does not answer, `drain_partition` and `iter_partition_chunks` raise its error; 3.5.8 returned an empty list or ended the loop. See [monitoring](14_monitoring.md#5-drain-a-completed-partition).
- **Audit readers.** `query_audit_log` returns the newest events first, raises when a tier cannot be read, and says in `truncated` whether events are missing. `emit()` raises when the queue is full or the event cannot be stored. A process that ends with `os._exit` has to call `shutdown_all()`. See [audit](12_audit.md).
- **Spark registrations.** `register_spark_cluster` and `register_spark_plug` raise when Redis does not take the registration. 3.5.8 logged the error and returned as after a success.
- **Names with a line break at the end.** No table or lake is created under one (`"orders\n"`, from a line read of a file, for example). 3.5.8 made a second table beside `orders`. Those that exist can still be used.
- **Filters of linked shares.** A `_row_filter` that is a constant and no condition, such as `1`, `-1` or an empty text, fails the read. The provider has to write `TRUE` or leave it out. See [share predicates](10_data_reader.md#4-read-arrow-batches).
- **Query jobs.** Reading a job that was cancelled, expired or lost raises `JobIncomplete`. A process takes at most 16 background jobs, running and waiting together; one more comes back with the state `failed`. See [stored jobs](07_ingestion.md#4-stream-sql-results-through-stored-jobs).

### Finish with 3.5.8

- Finish drops of lakes that failed part way: call `SuperTable.delete` again.
- Let query jobs end, and read their results.
- **Tables with a textual `newer_than` column that is an Enum.** 4.0.0 records the order of the column at its first write or compaction, and takes it from the table's schema at that moment. In 3.5.8 this is the schema of the last frame: one append of the column as plain text makes the order alphabetical. Look at the type before the first 4.0.0 write:

  ```python
  from supertable.meta_reader import MetaReader

  MetaReader(super_name="lake", organization="org").get_table_schema("events", role_name="superadmin")
  ```

  It has to say `Enum(categories=[...])`. If it says `String`, write one frame with the Enum with 3.5.8 first. A recorded order stays for as long as a file of the table holds the column.
- **Copies of tables.** Do not compact a table with 3.5.8 when its files are a copy of another table's and its deletion vector still names the files of the original: 3.5.8 clears the vector, and deleted rows return. 4.0.0 keeps them hidden. Check copies that 3.5.8 has compacted against the original.

## During the upgrade

1. Stop and drain all 3.5.8 writers, compactions, drops, and retention and maintenance jobs. They take no storage claim, so a 4.0.0 process cannot see that one is still working on a table's files.
2. Upgrade the readers: queries, streams, metadata and feed services.
3. Start the 4.0.0 writers.

Processes of both releases can work on one lake for a time: they use the same table lock and catalog entries, and plain writes, deletes, compactions and reads by both are right. Keep that time short and hold to the following while a 3.5.8 process is running.

**While a 3.5.8 process still reads:**

- Its queries do not apply `access: deny` and `exclude_columns` of a role. Give a denied entry an empty column list as well (`{"access": "deny", "columns": []}`), and list the columns a role may read instead of the ones it may not.
- It does not apply a linked share's `_allowed_columns`. Serve such shares from 4.0.0 alone, in SQL, streams and metadata services.
- It reads an `OR` group beside another condition as wider than it is, compares text in filters without regard to case, does not find an entry whose table name has capitals, and trims spaces around the names of columns in grants and filters, which can apply the policy to another column.
- It turns a column of whole numbers of more than 64 bits (`DECIMAL(38, 0)`) into floating point as soon as one value of the result needs it. Values above 2^53 in that column then lose digits. Upgrade the readers before such values are written.

**While a 3.5.8 process still writes:**

- It makes none of the checks of 4.0.0. It can convert the values of a column when it merges files that differ in its type, and it misses the stored row when an overwrite key is spelled in another case than in the file, so both rows stay. What it has converted can be brought back only from the source or a backup.
- It does not know the drops of single tables that 4.0.0 has begun, and can write to a table that is being removed.
- It copies the recorded order of a `newer_than` column into its snapshots and compares by the schema of the last frame. Keep it away from tables with a textual version column.
- Its mirrored writes put the Delta and Iceberg mirrors of the table in a form that delta-rs and PyIceberg refuse to read, until the next 4.0.0 write or compaction that publishes a snapshot. Read the primary table meanwhile.

4.0.0 logs a warning, once for each table and process, when it writes to a table that such a process has changed since 4.0.0 last wrote to it ("changed through a client without current snapshot provenance"). In a snapshot this shows as a `written_by.snapshot_version` that is not the `snapshot_version`. Compare such tables with their source if one of the points above applies. `written_by.version` is the version the package gives for itself, so two builds can carry the same one.

## After the upgrade

### Do once

- **Users.** Run the loop in [manage users](11_rbac.md#5-manage-users-and-assignments) after the last 3.5.8 process has ended. It mends the role lists of users without roles, which 3.5.8 stored as `{}`.
- **Delta mirrors.** The first mirrored write to a table replaces its Delta log. The new version takes the next number, holds the whole table under a new table ID and has a checkpoint; the old commits are removed after it. Readers of whole versions find the old version or the new one throughout. A streaming reader has to be started again from the new version. Give readers access to `_delta_log/*.checkpoint.parquet`: the log no longer begins at commit 0.
- **Iceberg mirrors.** The first mirrored write makes the mirror anew as the same table and copies every file again, so it takes longer on a large table.
- **Mirrors of tables nobody writes to** stay as 3.5.8 left them until a write or a compaction publishes a snapshot, or until [mirroring](13_mirroring.md#2-publication-order) is run for the table by hand.
- **Mirrors of tables dropped with 3.5.8** are still in the storage. Remove those folders.
- **Audit retention.** 3.5.8 deleted a day and left its chain proof; verification calls that day `invalid` until retention has run once with 4.0.0. Let only 4.0.0 run it. Proofs that 3.5.8 saved have no signature and stay `incomplete`. See [audit](12_audit.md#7-retention-consumers-and-encryption).
- **Query jobs.** 4.0.0 keeps how a job ended beside its chunks. A job that 3.5.8 ran and whose record has expired raises `JobIncomplete`, since nothing says that it was done: run it again.

### Results that differ

- A timestamp without a zone beside one with a zone is read as UTC. 3.5.8 took it for the local time of the reader's host ([older Parquet layouts](#older-parquet-layouts)).
- Whole numbers of more than 64 bits come back as `Decimal`, a sum above 2^63 among them. 3.5.8 gave `Float64`.
- A keyed write whose key is NULL in some column now also names the rows of files that do not have this column: they read as NULL there. 3.5.8 passed over such files, so an upsert left the old row beside the new one. See [overwrite matching](06_data_writer.md#overwrite-matching-and-parquet-output).
- A quality rule of the type `distinct_in` also reports `0`, an empty text and `FALSE` when they are not among the expected values. 3.5.8 passed over them and gave "All values expected".
- Roles show what [their check](#check-the-roles) says.
- Some expressions give DuckDB's own answer where 3.5.8 sent a rewritten query. See [query engine](09_query_engine.md#1-parse-and-resolve-the-query).

## Going back to 3.5.8

3.5.8 opens a lake that 4.0.0 has written, but it can return other rows and columns from the same files. Do this while 4.0.0 is still running:

1. Stop the traffic. Copy the catalog, snapshots, deletion vectors, data and mirrors together, and test the way back on an isolated copy.
2. Finish pending drops of tables (`SimpleTable.resume_delete`) and lakes (`SuperTable.delete`). 3.5.8 does not know the pending drop of a table and cannot resume it.
3. Settle every write with an unknown outcome, and every operation ID that is not finished. 3.5.8 knows neither the IDs nor their receipts: a job repeated there writes again.
4. Run `compact()` on every table with deleted rows, then look at `tombstone_rows` in its snapshot. Do not compact a table with 3.5.8 when the number stays above 0: 4.0.0 keeps those entries because rows still depend on them, and 3.5.8 clears them, so deleted rows return.
5. Change the roles as described for [3.5.8 readers](#during-the-upgrade): an empty column list for a denied table, listed columns instead of excluded ones. Check padded names, `OR` groups, table names with capitals and filters on text. Disable the roles and shares 3.5.8 cannot hold to until an administrator has checked each grant and filter against the data.

These tables are better left on 4.0.0:

- **Tables with a textual `newer_than` column**, for writes. 3.5.8 compares by the schema of the last frame and not by the recorded order. In a test it deleted a live row for an older version. Returning to 4.0.0 does not bring such a row back; restore it from a copy that has been checked.
- **Tables with a user column spelled like a system column** (`__ROWID__`), for reads and writes. 3.5.8 shows deleted rows, hides others, and shows the row ID as `__rowid___1` in the place of the user's column.
- **Tables with whole numbers above 2^63** (`DECIMAL(38, 0)`), for reads. 3.5.8 returns the column as floating point.
- **Tables whose files differ in the type of a column**, for writes. 3.5.8 converts values when it merges the files.
- **Mirrored tables that delta-rs or PyIceberg reads**, for writes. The first write by 3.5.8 makes both mirrors unreadable for them and changes the ID of the Delta table.

Small things stay behind and do no harm: the `job:end` key of a query job that 3.5.8 deletes stays in Redis. Whether 3.5.8 accepts a delete whose key is a column of an extension type depends on the Polars version of the client: check the stored type and the outstanding operation before repeating one.

When 4.0.0 is installed again later, begin with [before the upgrade](#before-the-upgrade) again.

## Older Parquet layouts

These points concern files that a release before 4.0.0 wrote. They hold for as long as the files are in the table.

- **`count(*)`.** A bare `count(*)` without a row filter skips the legacy footer pass. Star projections and reads that use decimal, time or timestamp columns, including row filters on those columns, still plan from the footers when the snapshot statistics lack exact types. A new process may pay this cost again.
- **Timestamps.** A timestamp without a time zone beside one with a zone is read as UTC. Releases before 4.0.0 took it for local time of the reader: on a host that is not in UTC, such a column shows other moments after the upgrade. A read that needs files of one of the types alone still shows that type, because the old statistics do not tell the two apart. Upsert the rows of one type again in the other to end that; a compaction does not put the two together.
- **Times.** A TIME column whose files mark it as one in UTC is read as a `TIME` ([query engine](09_query_engine.md)). 3.5.8 returns the same times from such files, but compares and prints them with an offset: outside UTC `opens = '08:30'` finds no row there, and a cast to text ends in `+00`.
- **Column names that differ in case.** A file can contain one column under several ASCII case variants. Reads and keyed operations coalesce equal-type spellings whose non-null values occur in different rows. If several spellings contain a value in one row or have different types, a named read or keyed operation reports the ambiguity. Use a full-column read to recover the values under separate names before rewriting.
- **User columns spelled like a system column.** A column such as `__ROWID__` is given a numeric suffix. Same-type spellings with disjoint values share that suffix, including after compaction. Reads by name report overlapping values or different types in one file. `SELECT *` still exposes those distinct columns for recovery, also to a role with a row filter whose policy names none of them; a policy that names a system column in any spelling, or under a suffix, is refused there.
  - Only the exact physical `__rowid__` participates in deletion. The stored vector records row IDs. If an earlier DuckDB write probe ran a delete or upsert against such a layout, reconstruct or repeat the intended mutation after checking the data.
  - A file stays in the table after a delete or upsert removes its last row, hidden by the deletion vector, where removing it would show a value of a remaining row under another name. Its vector pairs do not count toward `max_tombstone_rows`, and a delete of every row without keys removes it. An older reader shows that file's deleted rows, as it shows any row a deletion vector hides in such a table, and an older writer removes the file.
- **Times finer than a microsecond.** A microsecond-aligned key component matches the time shown by a read. A finer delete component matches exact stored values. Compound keys choose the precision separately for each component. New writes that store values finer than the supported precision are refused.
- **Float bounds.** The float bounds of these files are not trusted, because they do not tell of NaN. A read does not rule such a file out by them, so it opens more files than for a table written by 4.0.0. For a comparison of such a column AUTO selects DuckDB, and explicit Spark SQL refuses the query. A write keyed on a float column may open each such file once to see whether the key holds NaN. `compact(small_only=False)` writes eligible files again, with bounds that are trusted and none for a column that holds NaN. For files compaction leaves as they are, export the live rows and ingest them into a fresh table.
- **Row IDs.** A snapshot without a row-ID watermark needs every live file and deletion-vector part before a write can allocate IDs. That concerns tables whose last insert was made by a release before 3.2.0. Restore an unavailable object and retry. A missing part requires a verified backup to recover the deletion state. When only live data objects are missing and the vector is intact, deleting the entire table's contents is available as an explicit data-loss operation.

## Recovering a write

If `write()` or `compact()` raises after attempting publication, use `supertable.commit_outcome(error)`. `PUBLISHED` means the mutation reached the table. `NOT_PUBLISHED` means it can be attempted again. With `UNKNOWN`, reconcile the current snapshot and its ancestry before retrying. An interrupted mutation may leave the primary table current while schema records or mirrors lag. A mutation whose schema record or mirror failed returns, and says so in `last_output_status`; `SUPERTABLE_RAISE_ON_OUTPUT_FAILURE=true` makes it raise `SecondaryOutputError`.

A recovered ordinary commit refreshes secondary outputs under a new table lock from the then-current snapshot. For retries that must survive a process restart, save a prepared operation ID and submit it with the write or compaction. Lookup and replay use the retained primary result even after another writer publishes. The catalog must retain the receipt through the retry window. See [recoverable operations](06_data_writer.md#recoverable-operations).

A pending drop can already have removed files. Pause writes until it finishes. If `DeletionInProgressError.storage_active` is true, wait for the other worker to release its claim, or for the claim to expire, 30 seconds after it was last renewed. A pending intent survives the claim. Use `SimpleTable.resume_delete(super_table, simple_name, role_name)` to finish a table drop even if its catalog entry has gone. Retry `SuperTable.delete(role_name)` for a lake drop. A new write cannot resume the drop.

On LOCAL, the versions of the Delta and Iceberg mirrors are published with hard links. Check that the file system supports them, and verify each mirror against the primary table after an interrupted upgrade.

A current role's exact-identifier marker is tied to the stored policy's content hash. When an older client edits the policy and changes that hash, 4.0.0 resolves padded names using the legacy snapshot rules. A new table policy saved with `RoleManager.update_role` uses exact spellings. See [role policies](11_rbac.md).

For pinned Parquet reads, enable `PARQUET_MANIFEST` when only 4.0.0 processes are left, and verify the first generation against the primary table. Move consumers from directory listing to the manifest resolver before retiring the legacy mirror. 3.5.8 does not write this format, and takes it off the list when it changes the mirrors of a lake. The reader can keep using its resolved files across successful refreshes. See [versioned Parquet reads](13_mirroring.md#versioned-parquet-reads).

See [data writer](06_data_writer.md), [deletion vectors](03_data_model.md#row-identity-and-deletion), and [format mirroring](13_mirroring.md).

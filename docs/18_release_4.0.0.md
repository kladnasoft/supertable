# Release 4.0.0

This page compares 4.0.0 with 3.5.8. It is a major version because calls that 3.5.8 accepted are now refused, and some answers differ. For many of the refusals a setting brings the old behaviour back.

Before you upgrade, read [upgrading mixed-version lakes](17_releases_of_two_ages.md): the order of the steps, what processes of both versions do to each other, and how to go back. The changed defaults are listed in [configuration](02_configuration.md#what-to-check-when-upgrading-to-400). This page has the changes a caller or an operator can meet.

## 4.0.2

Three repairs of what a role with limits may read and change. A limit is a list of columns, a hidden column, a row filter, or a list of tables without `"*"`. Everything else on this page holds for 4.0.2 as well. Take 4.0.2 wherever such roles are in use. It reads and writes the same lakes as 4.0.0 and 4.0.1, and processes of the three can run side by side, but only a 4.0.2 process keeps to these limits: replace them all.

**An admin is held to its entries.** Up to 4.0.1 a role of type `admin` read every row and column of every table unless one of its entries denied a table or excluded a column. A column list, a row filter or a list of tables did not hold it. It now reads what its entries say, on every way to the rows: queries, streams, jobs, OData feeds, statistics and staged files. An admin without any entry, or with one `"*"` entry that limits nothing, reads everything as before, and so does a superadmin. Entries that are stored and cannot be read cover no table. See [administrative reads](11_rbac.md#administrative-read-behavior).

**A role that reads a part of a table only appends to it.** An upsert, a delete by key and a delete of every row go through all rows of the table, also those the role may not see. Their counts told whether a key was there, and the hidden rows were changed. Such a write is now refused with a `PermissionError` before anything is read. Appends and compaction stay, and so does dropping a table the role has a grant for. A pipe that upserts is created and turned on only by a role that may upsert. A retry of a write that was published before the role was limited is still answered from its receipt. See [validation and permissions](06_data_writer.md#validation-and-permissions).

**The record of a failed read quotes no value.** The engine's error text can quote a cell (`Could not convert string 'S-1' to INT32`), and others than the reader see the monitoring. For a role that does not read every table of the lakes in the query whole, the record now says only what kind of failure it was. The caller of the read is told what it was told before, and a role that reads everything keeps the full text in its records. Records that are already stored keep their text.

Before you upgrade:

- Look through the roles of type `admin` that have table entries: they show less. Give such a role `{"*": {"columns": ["*"], "filters": ["*"]}}` where it was meant to read everything.
- Look for jobs and pipes that upsert, replace or delete under a role with limits: they stop with a `PermissionError`. Let them run under a role that reads the whole table.

## 4.0.1

Two repairs; everything else on this page holds for 4.0.1 as well. Take 4.0.1 wherever people write their own SQL: with either fault one short query stops a service for everybody. It reads and writes the same lakes as 4.0.0, and processes of the two can run side by side.

**A query that ended the process.** In 4.0.0 a query result with a union inside a struct ended the whole process when the column also held a large whole number (`HUGEINT`):

```sql
SELECT {'a': union_value(n := id::HUGEINT)} AS v FROM orders
```

A `DECIMAL(38,0)` did the same, and so did writing an Arrow table with a time in such a column and a NULL among its structs. In 4.0.1 `stream` gives the rows, as in 3.5.8; `execute` and `query_sql` answer with an error that names the column, because no frame holds a union: cast it in the query. The write is refused with a `ValueError`: no table can store a union.

**A query that is read for minutes.** Some texts double the work of reading them with every level: joins without `ON` or `USING`, or calls such as `date(date(...))` inside each other. In 4.0.0 and all releases before it, 16 such joins, a query of 127 characters, took about ten seconds to read, and every further join doubled that; no deadline ended it, because the query had not started yet. 4.0.1 counts the work and refuses such a text in less than a second: `The query takes too long to read. Give every JOIN an ON or a USING, ...`.

An ordinary query is read as before, however long it is. These are refused now, also where 4.0.0 would have read them in the end:

- 12 or more `NATURAL JOIN`s or `POSITIONAL JOIN`s in a row; write `USING`;
- 16 or more `->` in a row (write one path, `j->'$.a.b.c'`), or as many lambdas inside each other;
- a `CUBE` of 13 or more columns, two `ROLLUP`s of 35 or more each, or a `PIVOT` that makes more than about 10,000 columns;
- `CASE x WHEN` with another such CASE in its `x`, more than about six deep;
- a `WINDOW w AS (...)` of many columns that hundreds of calls use.

See [the read gate](09_query_engine.md#1-parse-and-resolve-the-query).

## Upgrade in short

1. **Redis.** The catalog lives in Redis, so it must survive a restart. On a running server set `CONFIG SET appendonly yes` first, wait until the log is written, and change the configuration file afterwards; a server restarted with the option and without the log starts empty. See [what Redis has to keep](05_redis_catalog.md#what-redis-has-to-keep).
2. **Redis connections.** With `SUPERTABLE_REDIS_SENTINEL=true`, `SUPERTABLE_REDIS_HOST` is never used in place of the Sentinels, and a missing `SUPERTABLE_REDIS_SENTINELS` is an error. Set it to `false` where Redis runs alone. With `SUPERTABLE_REDIS_SSL=true` the Sentinels and the servers need TLS ports. An answer is waited for `SUPERTABLE_REDIS_TIMEOUT` (5) seconds.
3. **Storage.** Remove `STORAGE_USE_SSL=false` where the store speaks https. Unset, DuckDB follows the endpoint: only an `http://` endpoint is read without TLS. In 3.5.8 unset meant `false`. For a store with a certificate authority of your own see `SUPERTABLE_DUCKDB_CA_CERT_FILE`.
4. **Roles.** Go through the row filters: they now tell upper and lower case apart, and a filter that is not fully understood is refused. An `OR` group beside other conditions is applied as one group, so such a role can see fewer rows. `access: deny` and `exclude_columns` that a role already holds take effect.
5. **Shares.** A share's `_allowed_columns` now narrows what is read. A share with an empty `_row_filter`, or with a constant that is no condition (`-1`, `'x'`), is refused: write `TRUE` for a share without a filter.
6. **Jobs.** Look for writes that bring text into a number column, fractions into large whole numbers, or mix times with and without a zone, and for deletes by a column the table may not have.
7. **Memory.** Reads take a database from one of three [pools](09_query_engine.md#the-pool-of-databases). Each holds up to `SUPERTABLE_DUCKDB_POOL_MAX` (4) databases, and each database has a `SUPERTABLE_DUCKDB_MEMORY_LIMIT` (1GB) of its own. Most reads use the first pool. 3.5.8 kept one database for every thread that read. Give the process a memory limit that leaves room, and a restart policy.
8. **Packages.** 4.0.0 needs Polars 1.40.1 or later and DuckDB 1.5.3 or later. 3.5.8 allowed much older ones.
9. **Old processes.** Stop every 3.5.8 process before the first 4.0.0 process writes.
10. **Old files.** A query that filters by a column with fractions opens more of the files that 3.5.8 wrote, because their bounds are not trusted. `compact(..., small_only=False)` writes them again. See [older Parquet layouts](17_releases_of_two_ages.md#older-parquet-layouts).

## What is refused now

Each refusal says in its message what is wrong.

| Refused | Setting that allows it again |
| --- | --- |
| A write whose values do not fit the stored type of a column: text into numbers, fractions beside large whole numbers, times with and without a zone, a list beside single values. Whole numbers that come as `7.0` still fit and are stored as whole numbers. See [column types](06_data_writer.md#column-types) | `SUPERTABLE_WRITE_TYPE_CHECK_ENABLED=false` |
| A delete that names a key or `newer_than` column the table does not have, and an upsert with NULL in such a key column where it would replace rows it does not name | `SUPERTABLE_REFUSE_UNKNOWN_KEY_COLUMNS=false` |
| A read under a role whose stored row filter is not fully understood | `SUPERTABLE_RBAC_STRICT_FILTERS=false` |
| A subquery that names a hidden column without its table, where a table outside the subquery would have answered | `SUPERTABLE_RBAC_REFUSE_HIDDEN_NAMES=false` |
| Writing, compacting, mirroring or exporting a linked share | `SUPERTABLE_LINKED_SHARE_WRITES=true` |
| Rare JSON, window and quantile calls that can end the process inside DuckDB | `SUPERTABLE_DUCKDB_ALLOW_CRASHING_CALLS=true` |
| A query forced to Spark that is not proven to answer as DuckDB does | `SUPERTABLE_SPARK_PROVEN_SQL_ONLY=false` |
| An audit export that would leave events out, for instance more than 50,000 of one query. 3.5.8 cut it without a word. `limit` raises the number | `SUPERTABLE_AUDIT_EXPORT_ALLOW_INCOMPLETE=true` |
| A keyed OData feed of a table with rows without a row ID | `SUPERTABLE_ODATA_ALLOW_ROWS_WITHOUT_ID=true`; the feed then leaves these rows out |
| Reading a cancelled, expired or lost stream job as if it were complete | `SUPERTABLE_STREAM_ALLOW_PARTIAL=true` |
| `EXPLAIN` of a query over a table with deleted rows, a row filter or hidden columns | none |
| A query forced to Spark under a row filter or `exclude_columns`, and one that compares fractions of files of 3.5.8 | none: use DuckDB or `AUTO` |
| `stats()`, `current_query()` and `json_serialize_plan()` in a query | none |
| Staged rows for a role that is restricted on any table; `__data_quality__` through the `*` entry of such a role | none |
| Saving a role with a filter that could not be read: `BETWEEN`, `IN` with a single value, an unknown key in a table entry | none |
| Changing quality settings or schedules through `DQConfig` without an `actor_role_name` that has WRITE | none |
| Creating a table or a SuperTable whose name ends with a line break. One that exists can still be used | none |
| Writing two columns that differ only in case, a column without a name, or `__rowid__` in another case; an upsert keyed on `__rowid__` | none |
| A delete or upsert by key that matches rows without a row ID, from files of very old releases. 3.5.8 left these rows in place and stored an upserted row beside them | none: `RowsWithoutRowIdError` says how to replace them |
| Writing times of day, or timestamps with a zone, that are finer than a microsecond | none: round them first |
| A result column that is a row whose fields have no names, such as `row(1, 2)` or `(a, b)`. 3.5.8 returned such a row with one of its values missing | none: name the fields with `struct_pack(a := 1, b := 2)`, or cast the row to text |
| A write, or a read that needs Polars' threads, in a forked child of a process that had used Polars. In 3.5.8 it waited for ever | none: start workers with `spawn` or `forkserver` |

## What answers differently

- **Text in row filters.** The filters of roles and shares compare exactly. The text in a user's own query compares without regard to case, as before; `SUPERTABLE_DUCKDB_TEXT_COLLATION` decides that.
- **Large whole numbers.** Results past the 64-bit range come back as exact `Decimal`, where 3.5.8 gave rounded fractions. A result of more than 38 digits is refused; write `CAST(... AS VARCHAR)`. The same holds for the time 24:00:00 and for infinite dates.
- **Intervals.** An interval without months comes back as a duration. In 3.5.8 it was an error.
- **`query_sql`.** NaN and infinity come back as `{"$number": "nan"}`, `{"$number": "+inf"}` and `{"$number": "-inf"}`. In 3.5.8 NaN was `None`. NULL is still `None`.
- **Unknown names.** `FROM T`, a name no table can have, gives the error status like any unknown table. 3.5.8 raised `ValueError`.
- **Columns the last write did not bring.** They stay in the table's schema and can be queried by name. In 3.5.8 such a query failed.
- **128-bit whole numbers.** They are stored as `DECIMAL(38, 0)`. 3.5.8 stored their raw bytes.
- **First write.** A first write that fails leaves no table. 3.5.8 left an empty one. A delete from a table that does not exist creates none either.
- **Times.** In a column that holds values with and without a zone, those without one mean UTC on every host. 3.5.8 took them for local time. A TIME column whose files mark it as UTC is read as a plain time.
- **Several types in one column.** Whole numbers beside 32-bit fractions are read as 64-bit fractions. 3.5.8 read 32-bit ones and rounded more.
- **Mirrors.** Delta, Iceberg and Parquet mirrors hold the rows a read returns. In 3.5.8 deleted and replaced rows stayed in them until a compaction. This makes deletes and upserts of mirrored tables slower; `SUPERTABLE_MIRROR_LIVE_ROWS=false` turns it off.
- **Spark.** `AUTO` sends fewer queries to Spark: only those whose answer there is proven equal. When Spark fails for another reason than its time limit, `AUTO` asks DuckDB.
- **Redis faults.** Listings raise when Redis fails, where they returned a short list. `register_spark_cluster` raises when the registration was not stored.
- **OData.** A page cut by its time limit raises `TimeoutError` and no longer looks like the last page. `ORDER BY` must name every column of the continuation boundary. Policy fingerprints are new, so a paging begun before the upgrade has to start again. `verify_stable_identity` needs the result of `count_rows_without_id` for files of 3.5.8.
- **Statistics.** `SHOW STATS` leaves out the bounds of a table with deleted rows.
- **Quality.** A check that found a critical rule broken stays critical until the rule holds again. A `distinct_in` rule now also reports an unexpected `0`, empty text or `FALSE`; 3.5.8 passed over them.
- **Stream jobs.** A process runs 4 jobs at once (`SUPERTABLE_STREAM_MAX_CONCURRENT_JOBS`) and admits 16. A further job is marked failed.
- **Audit.** `verify_chain_integrity` returns a `status`, and only `valid` counts as valid. A day without a signed proof is `incomplete`, also with a proof of 3.5.8, and a day without events is `no_data`; 3.5.8 called both valid. Proofs need `SUPERTABLE_AUDIT_PROOF_KEY` and a job of your own that calls `save_chain_proof` after 06:00 UTC of the next day. The result of `query_audit_log` says with `truncated` and `reasons` when it is not complete. An unknown SOC 2 criterion is an error. With `SUPERTABLE_AUDIT_ENABLED=true` a process that only reads or writes tables records its events too; 3.5.8 did so only with `SUPERTABLE_ORGANIZATION` and `SUPERTABLE_SUPERUSER_TOKEN` set.
- **Monitoring.** A streamed read that broke off is recorded as `error`, and a failed read with the engine that was tried. `drain_partition` returns the same records again until `acknowledge_monitoring_drain` is called; a job written for 3.5.8 has to call it after it stored the records, or pass `acknowledge=True`. It raises on a malformed entry and when Redis does not answer.

## New for callers

- `commit_outcome(error)` says whether a write that raised is in the table: `PUBLISHED`, `NOT_PUBLISHED` or `UNKNOWN`. It is `None` for an error that says nothing of a commit. Do not repeat an append that is `PUBLISHED`, and reconcile first when it is `UNKNOWN`. See [recovering a write](17_releases_of_two_ages.md#recovering-a-write).
- `DataWriter.prepare_operation`, `write(..., operation_id=...)` and `get_operation_receipt` make a write that can be sent again without storing its rows twice, also after a restart. The ID holds for 24 hours unless you say otherwise. See [recoverable operations](06_data_writer.md#recoverable-operations).
- `last_output_status` says whether the schema record and the mirrors followed a write. As in 3.5.8, `write()` and `compact()` return when only these failed; `SUPERTABLE_RAISE_ON_OUTPUT_FAILURE=true` makes them raise. See [what became of the outputs](06_data_writer.md#what-became-of-the-outputs).
- New errors in `supertable`: `CommitOutcomeUnknownError`, `DeletionInProgressError`, `OperationReceiptError`, `SnapshotSupersededError`, `RowIdCounterUnstableError` and `RowsWithoutRowIdError`. `SecondaryOutputError` and `CommitNotReplicatedError` are in `supertable.errors`.
- Roles can deny a table (`access: deny`) and hide the values of single columns (`exclude_columns`). See [RBAC](11_rbac.md#2-define-table-access).
- Delta and Iceberg mirrors are readable by delta-rs and PyIceberg. The first mirrored write of a table replaces its old Delta log; streaming readers of that log have to be started again. A new format, `PARQUET_MANIFEST`, lists the files of one version. See [mirroring](13_mirroring.md).
- With replicas, `SUPERTABLE_REDIS_WAIT_REPLICAS=1` makes a write raise `CommitNotReplicatedError` when no replica has confirmed it. Its rows are in the table then.
- The setting `SUPERTABLE_SPARK_BATCH_SIZE` is gone.

## Speed

Both versions ran the same work in turns, on one machine with 16 cores, a local MinIO and a local Redis: 2,150 writes that leave four tables with 509,237 rows, then 1,200 queries, three times each. DuckDB was 1.5.5 and Polars 1.40.1 for both.

| | 3.5.8, median ms | 4.0.0, median ms | 3.5.8, 95th percentile | 4.0.0, 95th percentile | Total time |
| --- | ---: | ---: | ---: | ---: | ---: |
| Update by key | 797 | 232 | 1,668 | 440 | −69 % |
| Delete by key | 662 | 163 | 1,727 | 374 | −76 % |
| Insert | 54 | 62 | 67 | 75 | +4 % |
| **All writes** | 76 | 80 | 1,535 | 385 | −62 % |
| Queries, 1 reader | 124 | 110 | 228 | 194 | −12 % |
| Queries, 2 at once | 139 | 118 | 542 | 208 | −34 % |
| Queries, 4 at once | 201 | 152 | 705 | 257 | −41 % |
| Queries, 8 at once | 422 | 308 | 1,354 | 480 | −45 % |
| **All queries** | 172 | 141 | 967 | 399 | −39 % |

- The writes took 1,000 seconds with 3.5.8 and 376 with 4.0.0, the processor time fell from 1,981 to 505 seconds, and the memory at its peak from 816 to 751 MB.
- **Small inserts are slower**, by 8 ms here. 4.0.0 checks the types of the new rows against the stored ones and does more in Redis: 94,424 commands for all the writes where 3.5.8 sent 60,056. An insert takes as many round trips as before.
- **A read that has to open a further database of the [pool](09_query_engine.md#the-pool-of-databases) takes longer**, by about half a second here. That happens once for each database; 3.5.8 opened one for every new thread that read.
- Of the 1,200 queries 793 took over 10 % less time than with 3.5.8, and 83 over 10 % more. The five slowest of these were faster than with 3.5.8 when they were repeated.

The stored content of all four tables has the same hash with both versions, and so has an independent calculation of what it must be. Of 3,600 query results 2,847 are the same to the last bit. The other 753 are sums and averages of fractions that differ in the last digits, by less than one part in 10^14, as two runs of one version do.

Your numbers depend on the size of the tables, the number of their files and the distance to the store.

## Known limits

- With Redis' default settings a crash or a failover can still lose writes that were confirmed. Only persistence and replicas prevent that.
- DuckDB runs inside your process, and memory it does not count can still end it. Run SQL of people you do not trust in a process of its own.
- Values that an older release stored rounded cannot be brought back.
- An `ASOF JOIN` in DuckDB 1.5.5 that also compares a key with `=` can give a match to left rows whose other compared value is NULL. For an inner join, `WHERE l.x IS NOT NULL` avoids it.
- The remaining gaps are listed in [implementation gaps](TODO.md).

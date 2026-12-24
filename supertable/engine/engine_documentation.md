# SuperTable query engine

## Overview

The current read path executes one admitted SQL statement against the Parquet
resources in current catalog snapshots. It parses and authorizes the query,
estimates and optionally prunes resources, builds deletion- and policy-filtered
relations, then runs DuckDB locally or Spark SQL through a registered Thrift
cluster.

`DataReader.execute()` returns a Polars DataFrame plus `Status` and an optional
message. `DataReader.stream()` returns a closeable Arrow batch handle.
`query_sql()` consumes a guarded Arrow stream into column names, row lists, and
column metadata. It no longer returns pandas output.

The authoritative detailed references are [the query-engine chapter](../../docs/09_query_engine.md),
[the reader chapter](../../docs/10_data_reader.md), and [RBAC](../../docs/11_rbac.md).
This page is the implementation map.

## Execution flow

```text
DataReader.execute() / DataReader.stream()
  │
  ├─ classify_query / system_query
  │    Admit one read statement; recognize EXPLAIN and SHOW STATS
  ├─ SQLParser
  │    Use the DuckDB reading for table resolution on either engine
  ├─ target preflight
  │    Require existing roots and leaves; reads never bootstrap a missing lake
  ├─ restrict_read_access
  │    Resolve the named role in every referenced SuperTable and build policies
  ├─ DataEstimator
  │    Read current leaves/snapshots, select resources, apply safe pruning,
  │    estimate bytes, and preserve the snapshot used for each table
  ├─ DataReader policy wiring
  │    Attach role/share controls and deletion vectors from those same snapshots
  ├─ Executor._choose_engine
  │    Apply policy/type restrictions, AUTO routing, and fallbacks
  └─ DuckDBEngine or SparkThriftExecutor
       Build authorized relations, execute the rewritten SQL, stream Arrow batches
```

The caller's DuckDB statement is not simply transpiled through SQLGlot. DuckDB
serializes its own parse tree, table references are replaced with the query's
relations, and DuckDB deserializes that tree for execution. Spark receives a
SQLGlot rendering in Spark's dialect because there is no Spark parser in this
package. Both paths must account for the same physical tables.

A query must reference at least one table. The read gate rejects writes, DDL,
multiple statements, direct file-reading table functions, engine-state/file/URL
introspection, Java reflection, and the other unsafe shapes listed in the query
chapter.

## Engines

### DuckDB (`duckdb.py`)

There is one DuckDB implementation. The old `duckdb_lite.py` / `duckdb_pro.py`
split no longer exists, and `lite`/`pro` configuration labels do not select
separate execution implementations.

DuckDB runs in process. With pooling enabled, a stream leases a pooled database
until it closes. Databases have independent memory, thread, spill, file-access,
view-cache, and deletion-vector-cache state. The pool can be unbounded or capped;
when capped, concurrent streams can share a database. A separate guarded DATE
pool and query-private databases handle cases that must not share state.

The read connection loads required extensions and object-store credentials before
`lock_file_access` freezes its allowed directories and URL schemes. If that lock
cannot be established as designed, the read fails rather than running unlocked.
The SQL admission gate and RBAC remain separate controls.

### Spark Thrift (`spark_thrift.py`)

Spark uses PyHive against an active registered Thrift cluster. Each query owns
its session, cursor, temporary views, and result handle. It writes `s3a://`
paths, configures supplied S3 options, disables Spark variable substitution,
and applies per-operation timeouts by shutting down the socket on expiry or
cancellation.

Spark streams rows with `fetchmany` and converts batches to Arrow. Supported
wire types retain explicit Arrow types. Nested and other unsupported wire types
raise `UnsupportedSparkResultType`; the normal `Executor` retries those results
on DuckDB and reports the engine actually used. Calling the Spark executor
directly exposes the exception instead.

## Engine selection

`Engine` has `AUTO`, `DUCKDB`, and `SPARK_SQL` members.

For AUTO, the estimator's byte total is compared with the smallest `min_bytes`
among active registered clusters. No active cluster means DuckDB. At or above
the threshold, AUTO initially selects Spark; cluster selection then enforces
positive per-cluster `max_bytes` and chooses randomly among eligible clusters.
Initial AUTO selection does not check those maxima and does not itself guarantee
a fallback after cluster-selection failure.

Correctness restrictions surround that byte decision:

- Row filters or excluded columns make AUTO use DuckDB. Explicit Spark raises
  `PermissionError` for these policies.
- Typed empty snapshots and recognized nested/interval declarations or result
  expressions select DuckDB through `spark_fallback_required()`, even when Spark
  was explicitly requested.
- Legacy unsafe float statistics make AUTO use DuckDB; explicit Spark raises
  `ValueError` for a guarded read.
- Unsupported Spark result metadata discovered after execution starts triggers a
  DuckDB retry through `Executor`.

`engine_lite_max_bytes`, `engine_spark_min_bytes` and `engine_freshness_sec`
remain declared configuration fields but do not participate in
`Executor._auto_pick()`. The executor resolves
DuckDB settings from the `lite` section; no separate Pro router is active.

## Reflection and policy chain

The principal relation stack is:

```text
selected Parquet resources
  → schema/type reconciliation
  → row-ID deletion-vector anti join
  → allowed/excluded columns and row predicate
  → rewritten user SQL
```

There is no general read-time latest-per-primary-key dedup in the current writer
and reader contract. Appended rows sharing a key remain visible unless a writer
mutation tombstoned their row IDs. Upserts and deletes create row-ID deletion
vectors at write time; compaction can later remove dead rows physically.

DuckDB carries filter-only policy columns internally and removes them from the
caller projection. Effective row policies are materialized before caller SQL so
comparisons are made on the values visible to that read. A table whose legacy
files have no row IDs uses a compatible no-anti-join path only where no such IDs
can be named by its writer-created vector.

`SHOW STATS` bypasses both executors. `DataReader` loads the current statistics
artifact, applies role/share column policy, and nulls stored minimum/maximum
values when row filters or deletion-vector parts could expose hidden-row bounds.

## Snapshot and pruning boundaries

`DataEstimator` reads the root and named leaves together where the concrete
`RedisCatalog` supports it. It uses a usable inline snapshot payload or reads the
snapshot file. A missing inline payload is not an instruction to skip deletion or
share controls: those controls come from the same pinned snapshot as the files.

Predicate pruning uses Parquet row-group statistics conservatively. Missing,
ambiguous, mixed-type, or unsafe statistics retain files. Pruning also preserves
the schema and, where required, the file order and type unification of a full
read. `fullscan=True` bypasses this SuperTable pruning step; DuckDB still applies
its own scan optimizations.

An existing table with no resources but a declared schema produces a typed empty
relation. A table with neither resources nor a declared schema fails estimation.

## Key data classes

Defined in `supertable/data_classes.py`:

- **`TableDefinition`**: SuperTable/table/alias identity, explicitly requested
  columns, optional grouping names, and possible engine-bound column names.
- **`SuperSnapshot`**: resolved files, schema names and declared types, optional
  DuckDB read order, mixed-type/temporal/float guards, and legacy-name metadata.
- **`RbacViewDef`**: allowed columns, excluded columns, and an optional row
  predicate for one alias.
- **`TombstoneDef`**: resolved deletion-vector parts plus stable cache/part keys.
- **`Reflection`**: storage type, byte/file totals, selected `SuperSnapshot`
  objects, per-alias RBAC and deletion-vector definitions, and freshness metadata.

`freshness_ms` remains on `Reflection` but is not an active routing input.

## Source map

| Source | Responsibility |
| --- | --- |
| `engine/engine_enum.py` | Public `Engine` values |
| `engine/executor.py` | Engine choice, execution, Spark-to-DuckDB result fallback |
| `engine/data_estimator.py` | Snapshot resolution, resource selection, estimates, pruning metadata |
| `engine/duckdb.py` | Pooled DuckDB execution and Arrow streams |
| `engine/engine_common.py` | Relation construction, configuration, caches, file-access lock |
| `engine/arrow_result.py` | Arrow validation, materialization, row/metadata responses |
| `engine/spark_thrift.py` | Spark Thrift sessions, views, timeouts, Arrow conversion |
| `engine/spark_fallback.py` | Static empty/nested/interval DuckDB eligibility checks |
| `engine/float_scan.py` | Legacy floating-point safety and materialization decisions |
| `engine/decimal_scan.py` | Exact decimal scan metadata and coercion support |
| `data_reader.py` | Public read facade, command handling, policy/snapshot wiring |
| `utils/sql_parser.py` | Physical tables, columns, predicates, and query-shape metadata |
| `utils/engine_reading.py` | DuckDB parse-tree reading and validated relation rewriting |
| `rbac/access_control.py` | Role resolution and table/column/filter authorization |

See [configuration](../../docs/02_configuration.md) for environment settings and
[the query-engine chapter](../../docs/09_query_engine.md) for the detailed parser,
cache, temporal, object-store, and concurrency contracts.

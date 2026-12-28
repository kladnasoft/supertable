# Data reader

`DataReader` executes a read against the current catalog snapshots. It accepts SQL and a role name, applies access rules and deletion vectors, and returns either a materialized Polars DataFrame or an Arrow stream handle.

Implementation: [data_reader.py](../supertable/data_reader.py), [system_query.py](../supertable/system_query.py), [Arrow result conversion](../supertable/engine/arrow_result.py), [streaming jobs](../supertable/streaming/jobs.py), and [streaming runner](../supertable/streaming/runner.py). See [Query engine](09_query_engine.md) for planning and execution details and [RBAC](11_rbac.md) for role definitions.

## 1. Execute a query

```python
from supertable.data_reader import DataReader, Status
from supertable.engine.engine_enum import Engine

reader = DataReader(
    super_name="warehouse",
    organization="example_org",
    query="SELECT order_id, total FROM orders WHERE total >= 100 ORDER BY order_id",
)

frame, status, message = reader.execute(
    role_name="sales_reader",
    engine=Engine.DUCKDB,
)
if status is Status.ERROR:
    raise RuntimeError(message)

print(frame)
```

This example assumes the SuperTable, table, columns, and named role already exist. Construction selects the configured storage implementation. It does not create a missing target table.

### Constructor

```text
DataReader(super_name: str, organization: str, query: str, source: str = "sdk")
```

`source` labels the query in monitoring. The reader exposes `timer`, `plan_stats`, and `query_plan_manager` after the corresponding execution stages have run. A query rejected before planning may leave `query_plan_manager` unset.

### Materialized execution

```text
reader.execute(
    role_name: str,
    with_scan: bool = False,
    engine: Engine = Engine.AUTO,
    fullscan: bool = False,
    row_cap: int | None = None,
) -> tuple[polars.DataFrame, Status, str | None]
```

| Argument | Behavior |
| --- | --- |
| `role_name` | Name of the role to resolve in this organization and SuperTable |
| `engine` | An `Engine` enum member. It chooses where the query runs; the query is read as DuckDB SQL whichever is chosen |
| `fullscan` | Bypasses SuperTable's statistics-based file pruning |
| `row_cap` | Holds the result to that many rows: the statement the engine runs is given that `LIMIT` when it has none or a larger one, and keeps its own when it asks for fewer. The query's text is not rewritten for it. A row bound that is not a plain number (`LIMIT (SELECT 2)`, `LIMIT 1 + 1`) cannot be held and is refused on DuckDB. `EXPLAIN` and `SHOW STATS` take no bound |
| `with_scan` | Accepted by the current signature but not used in the execution body |

`Status.OK.value` is `"ok"`; `Status.ERROR.value` is `"error"`. A successful ordinary query normally returns `message=None`. Execution failures caught inside the main execution block return an empty DataFrame with `Status.ERROR` and the exception text.

Authorization and parser construction occur before that broad execution handler. Callers must also handle exceptions such as `PermissionError`, invalid parser inputs, and catalog failures during preflight; an error is not always represented by the status tuple.

Without `row_cap`, `execute()` does not add a row limit. Materialization consumes the complete result into memory. Choose SQL `LIMIT`, `row_cap`, or `stream()` when the expected result is large.

An `INTERVAL` in the result (`ts - ts`, `MAX(ts) - MIN(ts)`, `INTERVAL 1 HOUR`) is returned as `Duration('us')`, a day being 24 hours. An interval that holds months has no length and is refused with an error that names the column: write `CAST(... AS VARCHAR)` for its text, or take its parts with `date_part()` or `date_diff()`. A column of a type polars cannot hold at all is an error status, not an exception.

A result holds no number it cannot show. A `Duration('us')` holds 106,751,991 days and a few hours either way: a longer interval is refused. A whole number of more than 38 digits is refused as well, as most `md5_number()` values are: DuckDB hands a `HUGEINT` and a `UHUGEINT` to Arrow as `DECIMAL(38, 0)`, which cannot hold it. Write `CAST(... AS VARCHAR)` for the digits.

`execute()` chooses each column’s type from the whole result. It can return exact `DECIMAL(38, 0)` values when a whole number exceeds the signed 64-bit range. `stream()` fixes its schema on the first batch. A later value can exceed that schema even for `SELECT *` or a cast to `DECIMAL(38, 0)`. If a batch fails, discard the partial result. Use `execute()` when the result fits in memory. For a streaming projection of integers with up to 37 digits, `DECIMAL(38, 1)` can preserve the values without narrowing to Int64.

A NULL `MAP` remains NULL. `execute()` refuses a `TIME` of `24:00:00`. DuckDB reads refuse `TIMETZ` before Arrow export would discard the offset, including inside nested values. Cast an offset-bearing time to `VARCHAR` to return it with its offset. A query makes such a value; a stored `TIME` column is none, also where its files mark it as one in UTC ([query engine](09_query_engine.md)). Results also refuse `BIGNUM`. A column of type `UNION` is refused by `execute()` whatever it holds; `stream()` hands it on. Supported conversions include a `MAP` to a list of key/value structs, `TIMESTAMP_S` to milliseconds, `TIME` to nanoseconds, `UUID` to text, `BIT` to binary and `ENUM` to categorical. An empty `DECIMAL(38, 0)` column returns as `Int64`.

A materialized frame refuses DATE and TIMESTAMP infinities, and temporal seconds that would overflow when converted to milliseconds. An Arrow stream preserves the underlying temporal counts. A finite date outside Python's supported years can still be returned in a frame. `query_sql()` reports a `RuntimeError` when it cannot convert such a value to a Python row. Cast it to text in SQL to return its calendar spelling.

What is refused of a column's own values is refused of the values inside it: the elements of a `LIST` or an `ARRAY`, the fields of a `STRUCT`, the keys and values of a `MAP`, the members of a `UNION`, to any depth. `SELECT [TIME '24:00:00']`, `SELECT list(md5_number(txt))` and a `BIGNUM` in a struct are refused. The error names the column; cast the part that does not fit (`list(md5_number(txt)::VARCHAR)`). A number of up to 38 digits inside a list or a struct is returned as a `DECIMAL(38, 0)`. What lies under a list, a struct or a map that is NULL is no value of the result and is not asked. `stream()` refuses the numbers and the `BIGNUM` in the same way; a `TIME` of `24:00:00` it hands on as Arrow has it, inside a column as at the top of one. An `INTERVAL` inside a list or a struct is refused by `execute()` whatever it holds, as a type a frame does not have. So is a row whose fields have no names, `row(1, 2)` or `(a, b)`: a frame would keep one of its values and lose the others. Name the fields with `struct_pack(a := 1, b := 2)`.

A stream keeps repeated column names where `execute()` adds `_1`. `query_sql()` preserves non-finite floats with explicit transport tags rather than turning them into NULL; its Python row conversion drops nanoseconds.

A table with no file left but with a declared schema is read as a typed empty relation. Nested arrays retain their dimensions, Float16 maps to FLOAT, and a Polars `Duration` declaration maps to its count as BIGINT. A read of an unsupported declared type reports the affected column; a snapshot with neither files nor a declared schema cannot be read.

AUTO can select Spark when a registered cluster meets the estimated size threshold. A Spark result is materialized the same way, from the stream handle described in [Query engine](09_query_engine.md#5-spark-execution).

## 2. Accepted SQL and table preflight

A table or a lake named in a case the catalog cannot have (`FROM T`: names are lower case) is not found, as an error status like any unknown name. The refusals of the parser are raised out of `execute()`: a query that reads no table, and a CTE named like a table the query also reads.

Queries plain DuckDB answers and a read refuses: positional references (`SELECT #1`), an alias of the select list used in `WHERE` or in a later select item, a derived table without an alias whose column is named outside it, a recursive CTE whose columns are named without its name in a query that also reads a table (write `r.n`, not `n`), a lambda written `lambda x: x + 1` (write `x -> x + 1`), `FROM t, unnest(t.l) AS z(e)`, a column written with its lake (`lake.t.k`), two lakes' tables of one name joined with `USING`, `LIMIT 10 %` and `LIMIT 50%`, and `x'41'`. So is a `PIVOT` that does not name its values, or has a `FILTER` on its aggregate; other uses of `PIVOT` and `UNPIVOT` in FROM are answered, see [Query engine](09_query_engine.md), section 1. A lambda such as `x -> x + 1` is answered. Two lakes' tables of one name joined with `SEMI JOIN` or `ANTI JOIN` are answered (`customers ANTI JOIN archive.customers USING (id)`), except where the join's condition uses their common name, or where two equal aliases, or one table twice, are joined so in a query with an unnamed column that holds a subquery: give each table an alias of its own.

An unqualified name such as `orders` uses the constructor's `super_name`. A qualified name such as `archive.orders` selects another SuperTable within the same organization. The reader checks each distinct physical target in Redis before estimating files:

- Missing root: `SuperTableNotFoundError`, returned as `Status.ERROR` with its message.
- Missing leaf: `TableNotFoundError`, returned as `Status.ERROR` with its message.
- Missing source columns, or a snapshot with neither Parquet resources nor a declared schema: execution error during estimation. A resource-free snapshot with a declared schema produces a typed empty result.

The read gate permits one read statement and rejects writes, multiple statements, table functions in FROM or after `LATERAL`, and functions that read the engine's state, files or URLs or call Java; see [Query engine](09_query_engine.md), section 1. A comment in the query is not sent to the engine. SELECT queries may contain CTEs, joins, subqueries, and set operations subject to the parser and selected engine. A query with no named source table fails parser validation.

The SQL role is supplied directly by the caller. `DataReader` does not authenticate a username, select a user's role, or verify a bearer token. An application exposing it must resolve the caller's permitted role before invoking this API.

After the table preflight the role is read from Redis in one round trip (`restrict_read_access`, through `RedisCatalog.rbac_access_read`) on Redis 7 and later, and in four on an older Redis; see [RBAC](11_rbac.md#6-enforcement-during-reads-and-writes). A query makes 6 round trips to Redis, 4 with monitoring off, whatever the number of its tables in one lake: whether the lake and the tables are there, with the root for the replica the lake may be, in one transaction (`RedisCatalog.root_and_leaves_exist`); the role; the root and the tables' entries in one transaction (`RedisCatalog.get_root_and_leaf_items`), after which the lake objects do not ask for the root again; the engine's configuration; and two for the monitoring record, before which the Redis client asks whether its script is loaded. Each further lake adds three (the third is its own role: a table is read under the role of its own SuperTable, see [RBAC](11_rbac.md)), and a replica adds two, its tables being its source's. `SHOW STATS` makes 4, the table's entry being fetched by itself. Nothing of a table but whether it is there is read before the role is checked. Separate calls (three round trips for each table before the role; two, and one for each table, after it) are made whenever one of the two transactions is not to be had: the catalog or the lake object is not the library's own (a subclass, a test double, a call replaced on it, `exists` or `get` replaced on the Redis client), a table name no key can be built from, or a failure of the read; and a lake that has to be listed (a named table whose snapshot was unavailable from the point lookup) is asked for its root after the listing. `tests/characterization/test_the_round_trips_of_a_query_to_redis.py` pins the sequence.

## 3. EXPLAIN and SHOW STATS

Use `execute()` or `stream()` for both explanations and `SHOW STATS`. A streamed `SHOW STATS` result is a `TableStreamHandle` over the policy-filtered statistics. It is used like the handle of a SELECT, also in a `with` statement. The rows are in memory already, so `cancel()` has no read to stop and only closes it.

```python
explain_reader = DataReader(
    super_name="warehouse",
    organization="example_org",
    query="EXPLAIN SELECT order_id FROM orders WHERE total >= 100",
)
plan, status, message = explain_reader.execute(
    role_name="sales_reader",
    engine=Engine.DUCKDB,
)
```

`EXPLAIN SELECT ...` and `EXPLAIN ANALYZE SELECT ...` pass through the same table preflight and RBAC checks as the inner query. `EXPLAIN` forces DuckDB execution even if another engine was requested. `ANALYZE` executes the query while gathering its explanation. An analysed plan lists the files it read; what follows the `?` of a signed URL is left out of their names, because the URL alone reads the file until it expires. `WITH` is also accepted after the EXPLAIN prefix. Both forms require the tables to have no effective row filters, column masks or deletion vectors. A permitted stream returns the plan columns `explain_key` and `explain_value`.

```python
stats_reader = DataReader(
    super_name="warehouse",
    organization="example_org",
    query="SHOW STATS orders",
)
stats, status, message = stats_reader.execute(role_name="sales_reader")
```

`SHOW STATS [super.]simple` checks table existence and READ authorization, then loads the latest snapshot's `stats_file`. It accepts identifier quoting with double quotes or backticks. It does not use the ordinary SQL execution engine.

Statistics contain file paths, row-group IDs, column names, physical/logical types, typed minima/maxima, null counts, row-group row counts, compressed bytes, availability, and exactness flags. If no statistics are present, the command returns `Status.OK` with an empty DataFrame whose statistics columns are UTF-8 strings.

`SHOW STATS` applies the role's column policy and the snapshot's share masks to the stored statistics. It withholds stored value bounds when a role or share filters rows or the snapshot has a deletion vector: the `min_*` and `max_*` columns are NULL, and so are `min_is_exact` and `max_is_exact`, which speak of them. `stats_available` still says whether the file has bounds. File and row-group layout metadata remains available. Older statistics with ambiguous nested column ownership are withheld where the role cannot read every possible owner.


## 4. Read Arrow batches

```python
reader = DataReader(
    super_name="warehouse",
    organization="example_org",
    query="SELECT order_id, total FROM orders ORDER BY order_id",
)
with reader.stream(
    role_name="sales_reader",
    engine=Engine.DUCKDB,
    batch_rows=8192,
) as handle:
    schema = handle.schema
    for batch in handle.batches():
        print(batch.num_rows)
```

```text
reader.stream(
    role_name: str,
    engine=None,
    fullscan: bool = False,
    batch_rows: int = 0,
    expose_rowid: bool = False,
    row_cap: int | None = None,
    with_id_only: bool = False,
)
```

`engine=None` resolves to AUTO. `batch_rows=0` uses `SUPERTABLE_STREAM_BATCH_ROWS`, default `65536`. `row_cap` applies the same optional statement-level `LIMIT` as `execute()`. The handle provides `schema`, `batches()`, `cancel()`, `close()`, and context-manager cleanup. `batches()` closes resources in its `finally` block; explicit context management also cleans up when a consumer stops early.

`cancel()` stops the read in flight and is safe to call from another thread. DuckDB interrupts its cursor. Spark shuts its Thrift socket down, and the fetch in flight, or the next one, raises a `RuntimeError` saying the stream was interrupted (see [Query engine](09_query_engine.md#5-spark-execution)). Monitoring then has the read as cancelled and not as failed; a caller that gives up a read, as at a deadline, passes the reason, `cancel("deadline exceeded")`, and the read is recorded as failed with it. `close()` releases resources; it is safe to call from another thread as well, and ends a fetch that is in flight there with an error before it frees what the fetch reads through. These are separate operations. A failed stream preparation raises `RuntimeError` rather than returning a status tuple. Exceptions may also arise while batches are consumed.

Streaming uses the same table, role, share-filter, and deletion-vector preparation as materialized execution. The ordinary public view hides `__rowid__` and `__timestamp__`. `expose_rowid=True` requests visibility of `__rowid__` in DuckDB's deletion-filtered view for service-level paging; RBAC's allowed-column view can still restrict it. `with_id_only=True` reads each table without its rows that have no row ID (written before row IDs existed), as an OData feed does.

One read is one snapshot. The estimator lists a table's files from a snapshot, the inline copy on the leaf or the snapshot file when the leaf holds only a path, and keeps it (`DataEstimator.resolved_snapshots`). The reader takes the deletion vector and the share predicate from that same snapshot, for every alias of the table, and does not ask the catalog for them again. A commit that lands while a read is being prepared therefore changes nothing in it: a compaction clears the vector as it rewrites the files, and an overwrite grows the vector as it adds a file, so the files of one snapshot read with the vector of the next would bring deleted rows back or lose the rows just replaced. The catalog is still asked for an alias the estimator kept no snapshot for, such as a CTE name.

If an exception escapes that remaining lookup, the reader wraps it in `DeletionVectorUnavailable` and fails the read. An exception while establishing a share predicate uses `ShareFilterUnavailable`; both derive from `ReadAccessUnavailable`. A share predicate is combined with an existing role predicate using `AND`.

Nothing in that step is optional. The catalog object for the remaining lookup is built when the first alias that needs it comes up, inside the handling that fails the read, so a read whose snapshots are all kept builds none and a read that needs one and cannot have it is refused with `DeletionVectorUnavailable`. Anything else that fails while the two controls are being established fails the read with `ReadAccessUnavailable` itself.

A share predicate is admitted before it is used (`system_query.admit_row_predicate`). It has to be one SQL expression over the row being filtered: no second statement, no clause after it, no subquery, and none of the functions and calls the read gate refuses a caller. Both DuckDB's own parser and SQLGlot have to read it that way, and a trailing `--` comment or `;` is not part of an expression. It has to be a condition: `TRUE` and `FALSE` are admitted, and a list, a struct or any constant that is not a `BOOLEAN` is refused, such as `-1`, `NULL` or a date. For an expression that reads a column the type is not checked: DuckDB takes a number other than 0 for true, so `amount - 100` lets every row through whose amount is not 100. The provider has to see to it. An admitted predicate is written into the view exactly as the provider wrote it; it is not rewritten. `None`, or no `_row_filter` at all, means the share has no filter, and so does the text `TRUE`, in any case. An empty text, a value that is not text, and text that is not admitted fail the read with `ShareFilterUnavailable`; the message does not quote the predicate. Releases before 4.0.0 read an empty text as no filter, and a number such as `1` as true: a provider that writes one of them has to write `TRUE` or leave the field out before its readers are upgraded. An admitted predicate is parsed once per process.

`RedisCatalog`'s leaf and root getters raise a Redis error rather than returning `None`, so a lookup that fails after successful planning reaches that handling and fails the read instead of looking like an absent payload.

Closing the handle writes the read's monitoring record, with the number of rows consumed. A read that broke off is recorded as an error with its message (for a role that does not read every table whole, with [what kind of failure it was](14_monitoring.md#3-built-in-metrics-and-recursion-guards)), a cancelled one as OK with the message `cancelled`. A stream that its consumer closes early is recorded as OK, so that record alone does not establish that every result row was consumed.

## 5. Convert results to rows and column metadata

```python
from supertable.data_reader import query_sql

query_info = {}
columns, rows, columns_meta = query_sql(
    organization="example_org",
    super_name="warehouse",
    sql="SELECT order_id, total FROM orders",
    limit=100,
    engine=Engine.DUCKDB,
    role_name="sales_reader",
    out=query_info,
)
```

```text
query_sql(
    organization: str,
    super_name: str,
    sql: str,
    limit: int,
    engine,
    role_name: str,
    source: str = "sdk",
    out: dict | None = None,
) -> tuple[list[str], list[list], list[dict]]
```

The result of a SELECT is held to `limit` rows: the helper opens `stream(row_cap=limit)`, which puts the bound on the statement the engine runs. A query without a row bound gets one, a larger `LIMIT` is brought down to it, a smaller one stands. The query's text reaches the reader as it was given (see [Query engine](09_query_engine.md), section 1).

The helper consumes guarded Arrow batches and returns rows as lists. It recursively represents NaN as `{"$number": "nan"}`, positive infinity as `{"$number": "+inf"}`, and negative infinity as `{"$number": "-inf"}`; null remains `None`. Each column metadata entry contains `name`, the string form of its Polars `type`, and `nullable=True`; nullability is not inferred. The optional `out` dictionary receives `query_id` and `query_hash` if planning occurred, plus `requested_engine` and, when reported by plan statistics, `actual_engine` and `selected_engine`. A stream preparation or conversion failure translated by this helper becomes `RuntimeError("Query execution failed: ...")`.

## 6. Persist a query stream as a job

The streaming package stores job metadata and chunk references in Redis and Arrow IPC stream chunks in the configured storage.

```python
from supertable.streaming.jobs import JobStore
from supertable.streaming.runner import submit_and_run, iter_job_batches

store = JobStore()
job = submit_and_run(
    organization="example_org",
    super_name="warehouse",
    sql="SELECT order_id, total FROM orders",
    role_name="sales_reader",
    deadline_sec=600,
    batch_rows=8192,
    store=store,
)

for batch in iter_job_batches("example_org", job.job_id, store=store):
    print(batch.num_rows)

finished = store.get("example_org", job.job_id)
print(finished.state if finished else "expired metadata")
```

`submit_and_run(..., background=True, deadline_sec=None, batch_rows=0, fullscan=False, store=None)` hands the job to a pool of worker threads by default and returns at once. `SUPERTABLE_STREAM_MAX_CONCURRENT_JOBS` jobs run at a time in a process, and the rest wait in the state `pending`. A process holds at most 16 jobs, queued and running; one more comes back in the state `failed`, with the error "streaming capacity exhausted: 16 jobs are already admitted", and can be submitted again later. `background=False` runs in the caller, beside the pool. The job runner invokes `DataReader.stream()` with AUTO. It registers a cancellable handle after the stream opens. `EXPLAIN ANALYZE` and blocking aggregate statements can finish executing while the handle opens.

Job states are `pending`, `running`, `done`, `failed`, `cancelled`, and `expired`. Chunk paths are `<organization>/_query_jobs/<job_id>/chunk-000000.arrow`, with zero-based chunk indices. The record tracks rows, serialized bytes, chunk count, acknowledgement position, owner, deadline, error, and serialized Arrow schema.

| Setting | Default | Behavior |
| --- | --- | --- |
| `SUPERTABLE_STREAM_CHUNK_BYTES` | `33554432` | Flush target based on accumulated batch size; chunks can exceed it by a batch |
| `SUPERTABLE_STREAM_MAX_AHEAD_CHUNKS` | `0` | Zero disables producer waiting for acknowledgements |
| `SUPERTABLE_STREAM_MAX_SPILL_BYTES` | `0` | Stored bytes after which a job ends as `expired` with the error "spill cap exceeded"; zero disables the cap |
| `SUPERTABLE_STREAM_MAX_CONCURRENT_JOBS` | `4` | Background jobs that run at a time in a process; read when the process starts its first one |
| `SUPERTABLE_STREAM_DEADLINE_SEC` | `3600` | Default job deadline, counted from the submission, so waiting for a worker counts; `deadline_sec=0` sets none |
| `SUPERTABLE_STREAM_JOB_TTL_SEC` | `3600` | Redis job-record TTL, refreshed on updates and while the job is queued or running; chunk references and how the job ended persist until successful cleanup |
| `SUPERTABLE_STREAM_ALLOW_PARTIAL` | `false` | Whether reading a cancelled, expired or lost job ends without an error |

`iter_job_batches(..., follow=True, poll_interval=0.1, timeout=None, acknowledge=True, allow_partial=None)` reads available chunks in order and follows running jobs. It acknowledges each consumed chunk by default. An iteration that ends without an error has read the whole result. A job that failed, was cancelled, ran out of time, or whose record is gone because the process that ran it is, raises `JobIncomplete` (a `RuntimeError`, in `supertable.streaming`) after its available chunks are consumed. `allow_partial=True` accepts the part a cancelled, expired or lost job left; see [ingestion](07_ingestion.md#4-stream-sql-results-through-stored-jobs).

`JobStore.cancel()` sets a cancellation marker. The runner checks cancellation and deadlines while consuming results and uses a watcher to interrupt the handle. Buffered batches not yet written as a chunk are discarded on cancellation; previously written chunks remain available.

`JobStore.delete(..., storage=storage)` deletes referenced chunks before removing Redis records. Missing objects are accepted for idempotent retries; other storage failures preserve the inventory. When `storage` is omitted, the configured backend is resolved automatically. `reap()` removes index entries for jobs whose records have expired and performs the same storage-first cleanup. Chunk references no longer expire before cleanup, so their paths remain available to the reaper. Redis TTL expiration of the job document does not itself delete storage objects. These helpers do not implement role checks for reading or cancelling stored jobs; services must enforce job ownership/access before calling them.

## 7. OData service helpers

[odata/stream.py](../supertable/odata/stream.py) provides `query_odata_sql_stream()` around the reader, and [odata/policy.py](../supertable/odata/policy.py) computes role and effective-policy fingerprints from column restrictions and row predicates.

The OData helper can accept an expected effective-policy fingerprint; a mismatch raises `ODataPolicyChanged` before streaming. Effective fingerprints resolve inline and path-only snapshots with the reader and include share row filters, allowed-column masks, and exclusions. It supports a maximum total row limit, caller cancellation event, timeout, and continuation boundary. It resolves the policy for the `engine` it is given and reads on that engine; without one the read is AUTO. Only DuckDB's read carries `__rowid__`, so a service that keys rows on it names `Engine.DUCKDB`. Boundaries contain ordered columns, directions, values, and a row identity used as a tie breaker. Identifiers use SQL-standard double-quote escaping, so embedded quotes cannot escape a column name. A missing row identity is rejected.

The query's `ORDER BY` has to end with `__rowid__` ascending, and every ordered column of the boundary has to be in it. A feed may be sorted by numbers, text, dates, times, booleans and bytes, and by lists and structs of numbers, text and booleans, in both directions; a floating-point value is compared as the exact `DOUBLE` it is, and a boundary value of any other type (an interval, a map, a list of dates) is rejected. NULLs are placed where the query sorts them. The helper reads that from the `ORDER BY` (DuckDB puts NULLs last in both directions unless the query says otherwise); an order term may also say it itself with `"nulls": "first"` or `"last"`. A boundary column that the `ORDER BY` does not name is rejected unless its term says so. `keyset_predicate()` on its own sees no query: there a term without `"nulls"` is a plain comparison, and a NULL value is rejected.

The helper compares current policy and opens a current-snapshot query. This does not pin a snapshot across pages or guarantee a stable result while underlying data changes. [row_identity.py](../supertable/odata/row_identity.py) separately checks snapshot `rowid_high_watermark` metadata, live-row counts, and that every row has a row ID; the stream helper itself does not perform that identity check. Rows without a row ID (from before row IDs existed) are not there for the query of a feed, a call whose `source` is `"odata"` (the default): they are left out where the table is read, so no page holds one, sorted by whatever column, a `LIMIT` does not count them, and no `count` or `sum` includes them. That costs nothing for a table whose snapshot entries say that every row has an ID, or whose files this process has counted. A call with another `source`, such as the `"mcp"` of dataisland-core's MCP server, whose queries and exports are read here too, has every row. `MetaReader.get_odata_table_schema` applies it, with the role's column policy, to decide which tables a service may key and which of their columns it may list; see the [Python SDK guide](15_python_sdk.md#inspect-metadata-and-snapshots).

The OData helper's selected-engine diagnostic uses the latest engine telemetry and reports `unknown` when no execution telemetry is available. Its timeout counts from the moment the stream is open. A page that is not read by then raises `TimeoutError`, also when the engine is still at work on a batch: a page that ends has every row the query gives it. Only the caller's own `cancel_event` ends a page early without an error, and `ODataStream.stopped_by` then says `"cancelled"`. Use these as service integration helpers, with paging order, authorization, identity checks, and snapshot policy established by the calling service.

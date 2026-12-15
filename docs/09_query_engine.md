# Query engine

SuperTable reads the Parquet resources listed in current table snapshots. The read pipeline parses named SQL tables, checks access, estimates the selected files, creates engine views, and executes the rewritten SQL. The materialized public result is a Polars DataFrame; DuckDB can also return Arrow record batches.

Implementation: [executor](../supertable/engine/executor.py), [estimator](../supertable/engine/data_estimator.py), [SQL parser](../supertable/utils/sql_parser.py), [DuckDB](../supertable/engine/duckdb.py), and [Spark Thrift](../supertable/engine/spark_thrift.py). See [Data reader](10_data_reader.md) for the public API and [RBAC](11_rbac.md) for access rules.

## 1. Parse and resolve the query

`Engine` in `supertable.engine.engine_enum` has three values:

| Member | Value |
| --- | --- |
| `Engine.AUTO` | `auto` |
| `Engine.DUCKDB` | `duckdb` |
| `Engine.SPARK_SQL` | `spark_sql` |

The engine chooses where a query runs, not how it is read. Every query is parsed once, as DuckDB SQL, by the read gate (`supertable.system_query`), and that one parse is what is authorized and estimated on either engine: `DataReader` hands it to `SQLParser`, and the Spark executor is sent SQLGlot's writing of it in Spark's dialect. Nothing parses the caller's text with Spark's grammar. The two grammars end a string in different places (Spark reads `\'` as a quote inside it), so a second parse could name other tables than the statement that was then run.

DuckDB is not sent SQLGlot's writing. That writing is made to carry a query from one dialect to another, not to give the same statement back, and it changed what some queries mean: `d + INTERVAL 1 QUARTER` came out as 90 days, `code ~ 'abc'` as a match of any part of the text, `list_sort(l, 'DESC')` ascending, `(n)!` as `NOT`, `n::INT8` as a TINYINT, `MAP {n: code}` with the text `'n'` for its key. Each of them ran and answered. DuckDB is asked how it reads the query (`json_serialize_sql`: its parser, nothing is run), the tables in that parse tree are replaced with the views of the query, and DuckDB writes the tree back (`json_deserialize_sql`): the statement that runs is the one DuckDB read, with other table names (`supertable.utils.engine_reading`, `rewrite_query_with_hashed_tables`).

- The reading that runs is judged as well, by the gate's rules: one SELECT; every relation a table of the query's plan, a CTE where DuckDB itself finds one, a subquery, `VALUES` or a row generator; every function put to the gate's own test, wherever it stands.
- The two readings have to name the same tables, each as many times. A table only one of them sees refuses the query.
- DuckDB's writing is parsed again and has to be the tree it was written from. Where it is not (the column names of `(VALUES ...) v(a)`), SQLGlot's writing is tried and taken only if DuckDB reads it as that very tree. A query that cannot be written back as itself is refused with an error that says so. It is not answered.
- A query DuckDB cannot read is refused with DuckDB's own message (`DuckDB cannot read this query: ...`), whatever SQLGlot made of it: `'a' 'b'`, `INTERVAL 1.5 DAY`, `LIKE ANY (...)`, `IGNORE NULLS` after the call.
- The engine preserves the implicit column names of exponent literals, scale-zero decimal literals, and `IS TRUE` or `IS FALSE` expressions. When an unnamed output includes a stored-table subquery, it runs the validated original SQL in a private DuckDB database. Each original table name binds to its authorized relation. DuckDB retains the original name and binding rules for the unnamed output.
- SQLGlot uses a compatibility wrapper around a grouping extension followed by its own `LIMIT` or `OFFSET`. DuckDB executes the caller's grouping and bound at their original nesting level.
- What a query's text gives is kept (512 readings, of texts up to 20,000 characters): the next read of the same text parses nothing here. The first read of a text costs two or three parses by DuckDB, about 4 ms on the machine this was measured on; every later one about half of what the rewrite cost before.

Spark is still sent SQLGlot's writing (`write_query_for_transpiling`), because nothing else writes Spark's dialect, and what that writing changes it still changes there.

The read gate accepts one read statement, including SELECT queries with CTEs and set operations, and refuses:

- anything that is not a read, at the root or inside it: writes, DDL, `COPY`, `ATTACH`, `SET`, `PRAGMA`, `SELECT ... INTO`, a CTE whose body is `INSERT`/`UPDATE`/`DELETE`, and more than one statement;
- a FROM or JOIN source that is not a named table, which is every table function, such as a direct `read_parquet(...)` call;
- a `LATERAL` source other than a subquery, `VALUES`, `UNNEST` or a row generator written plainly: `range`, `generate_series`, `json_each`, `json_tree`, and Spark's `explode`, `posexplode`, `inline`, `stack`, `json_tuple` and their `_outer` forms. This is an allow-list: any other function there is refused, as is one behind a schema qualifier (`main.range(3)`) or with a quoted name;
- a scalar function that reads the engine's own state (`current_setting`, `getenv`, `getvariable`, `pg_get_viewdef`, `input_file_name`, `stats`, `current_query`, `json_serialize_plan`), that reads files or URLs (every name starting with `read_`, `parquet_`, `duckdb_`, `pragma_`, `http` and the other prefixes in `_FILE_READING_PREFIXES`, and the names in `_FILE_READING_FUNCTIONS`), or that calls Java (`reflect`, `java_method`, `try_reflect`), wherever it stands and however it is spelt;
- Spark's `TRANSFORM ... USING`.

Comments do not reach an engine. A comment is not part of the parse, so nothing judges its text; the gate clears comments from the statement it hands on, DuckDB's parser keeps none, and the Spark writer and `_ensure_sql_limit` write none. A query the rewrite cannot parse, or that cannot be written for Spark, fails; it is never sent as the caller wrote it.

SQL must ultimately reference a named table: a table-free `SELECT 1` does not pass `SQLParser`.

An unqualified table name resolves inside the reader's `super_name`. `other_super.orders` resolves `orders` in `other_super`, using the same organization. A reference to a CTE is excluded from the physical table list, and it is one only where the engine reads it as one (`supertable.utils.sql_compat.is_cte_reference`): unqualified, inside the query its `WITH` is attached to, and, within that `WITH`'s own definitions, after the CTE is defined unless the `WITH` is `RECURSIVE`. Any other use of the name is a table: it is looked up in the catalog and refused when it is not there, so a CTE named like an object of the engine's own catalog (`information_schema.tables`, `duckdb_views`, a view the reader built) does not hide a read of it. One alias cannot be a CTE in one place and a table in another. The executors send on no table they did not build a view for: `rewrite_query_with_hashed_tables` raises for one that is not a CTE of the query. Repeated physical table references are merged for schema validation and resource estimation.

Each reading of a table goes by a key: its alias, or its name where it has none. One alias used for two tables (`FROM t1 x UNION ALL SELECT ... FROM t2 x`, or `lake_a.orders` and `lake_b.orders` without aliases) is two readings, each with a key and a view of its own (`sql_compat.table_reading_keys`; `TableDefinition.alias` is `x@<supertable>.<table>` for those); both used to read the table named last.

The parser collects source columns from projections and expressions, including predicates and join conditions. A wildcard is represented internally by an empty column list. This requests the full source schema; it does not represent an empty projection. A table's view shows the collected columns only, and a column left out of a view is no error to the engine: the name is bound to the next table that has one. So two things are taken from DuckDB's reading of the query, whatever SQLGlot's reading understood of it:

- every name DuckDB reads in the place of a column is carried for each narrowed table (`TableDefinition.possible_columns`), and the view shows it where the table holds a column of that name and the role may read it. `WHERE o.customer_id IN (SELECT c.id FROM customers c WHERE status = 'active')` compared `orders.status` before: a name without its table, in a query of two tables, was attributed to neither. Whether a table holds a name is asked of its files, by DuckDB as it binds the view: the names are part of the `COLUMNS(c -> ...)` that asks for the system columns (`engine_common._reflection_select_cols`), where a name no file holds is no error. It is not asked of the snapshot's schema. A schema lists what the files hold only where the snapshot says so (`schema_of_files_at`, [data model](03_data_model.md)): in a table last written by a version from before that, the schema is the frame of that write, a column only an older file holds is not in it, and such a name was bound to the next table's column after all. And a schema may list a column that no file holds any more (`schema_may_list_more`), which is an error only to a query that asks that table for it by name. A table without files shows the names its schema declares. A role's view of its columns passes on those of the names the role may see (`rbac_view_select`); what is read of the files is the same under every role. Names are compared as DuckDB compares them (`engine_reading.name_as_compared`, which is the writer's `helper.fold_column_name`): the letters A to Z without regard to case and every other character as it is, so `Straße` is `STRAßE` and is not `STRASSE`, and `É` is not `é`. What a name is written after (`o` in `o.id`) could itself be a column, a struct, of a table DuckDB looks in first, and is carried too; except where `o` is a table of the very SELECT the name is written in and nothing else in the query is called so. DuckDB looks in that table first, so `id` is listed for it by name (`EngineTable.asks`) and a table without that column refuses the read (`Missing required column(s)`), where DuckDB would go on to look for a struct called `o`. The name of a result's column in ORDER BY (`ORDER BY total` where the SELECT list gives a `total`) is not carried either. Most queries therefore ask a view for no name at all, and a view of a table's files is the same for every query that reads the same columns of it, whatever aliases they use;
- a table the query depends on every column of is read in full: a star in any SELECT (`*`, `t.*`, `COLUMNS(...)`, `* EXCLUDE`, in a CTE, a branch of a set operation or a subquery), a `NATURAL` join, a row read as a whole (`SELECT t FROM t`), columns renamed by position (`FROM t AS x(a, b)`).

A WHERE condition can rule a file out only when DuckDB confirms the condition in a SELECT with the same direct table references and binding context. Every occurrence in DuckDB's reading must be covered by the resulting scans. A different reading of a WHERE clause can leave its scan unbounded.

## 2. Read current snapshots and estimate resources

`DataEstimator(organization, storage, tables, predicate_constraints=None, plan_stats=None, fullscan=False)` reads the Redis leaf entry of each table the query names, all the tables of one SuperTable in a single round trip together with the SuperTable's root (`RedisCatalog.get_root_and_leaf_items()`; `get_leaf_items()` after a read of the root, where that one read is not to be had). A root found there is not asked for again when the lake object of each table is built (`SuperTable(..., known_to_exist=True)`). It does not list the SuperTable to find them, so the cost of this step does not grow with the number of tables in the lake or of keys in the Redis database. If the named lookup cannot resolve a requested snapshot, the estimator can fall back to listing the SuperTable with `scan_leaf_items()`. The fallback still selects only the named table. It uses a leaf's embedded snapshot payload when that payload contains a resource list; otherwise it reads the referenced snapshot file from storage. Resource entries supply Parquet paths and file sizes, and snapshot schemas supply known column names and types.

`estimate()` returns a `Reflection` containing:

- Storage implementation name, estimated bytes, total file count, and latest selected leaf update time.
- A `SuperSnapshot` for each selected table, including its version, files, and schema columns.
- Separate dictionaries to which the reader attaches RBAC and deletion-vector definitions.

Missing requested columns, no selected snapshots, or a selected table without Parquet files raise an execution error. An existing but resource-free table is therefore different from a populated table whose SQL predicate returns zero rows.

A query whose table name matches the SuperTable name addresses that table's own snapshot. To query several tables, name them in the SQL statement.

### Predicate pruning

Pruning is enabled by default through `SUPERTABLE_READ_PRUNING_ENABLED=true`. `fullscan=True` bypasses this SuperTable file-pruning step; the SQL engine still evaluates the original query and can perform its own scan optimizations.

The parser extracts direct column-to-literal comparisons (`=`, `<`, `<=`, `>`, `>=`), `BETWEEN`, and literal `IN` lists from conjunctions in SELECT `WHERE` clauses. An `IN` list becomes its minimum/maximum interval. Reversed comparisons are normalized. Numeric, boolean, string, and supported date/timestamp literals have separate comparison handling.

Unsupported expressions are left to SQL execution. For example, OR branches, functions applied to columns, column-to-column comparisons, and JOIN predicates do not supply these file constraints. An unqualified predicate is resolved only when its scope has one unambiguous source.

A column name of three or more parts supplies none either. The conditions are taken from SQLGlot's reading of the query, and SQLGlot reads `e."user".id` as the column `id` of a table `user` in a database `e`; DuckDB, in a query that has a table `e`, reads it as the field `id` of the struct column `user` of that table. In `FROM events e JOIN users AS "user" ON e.uid = "user".id WHERE e."user".id = 500` the bound was put on `users`, every file of `users` without an `id` of 500 was ruled out, and the pruned join returned one row of two (the full scan was right). Which reading holds depends on what the tables have, so such a name gives no bound, also where it does mean lake, table and column.

A numeric literal is compared with a file's bounds the way DuckDB compares the column with it, which depends on how the literal is written. A whole number (`5`) and a DECIMAL (`1.5`) are compared exactly with a column of whole numbers. A DOUBLE (`1e3`, `9007199254740992e0`) turns the column into DOUBLE, where two whole numbers past 2^53 can be equal: the stored bounds are converted the same way before the comparison. For a FLOAT or DOUBLE column a literal that is not a DOUBLE is first turned into the column's type by the engine, so its bound is moved outwards by two units of a FLOAT's last place. A cast gives a bound only when its value is certain: a whole number cast to an integer type of up to 64 bits, a text cast to a text type, a date-shaped text cast to `DATE` (midnight of that day) or to a timestamp type that keeps all its digits and is written without a precision, and a short value that a DOUBLE holds exactly cast to `DOUBLE`. Any other cast (`CAST(1.1 AS INTEGER)`, `CAST('5' AS INTEGER)`, `TIMESTAMP(3)`, a 128-bit type) gives none and the file is read, and so does a minus in front of a cast (`-CAST(5 AS UTINYINT)` is 251) and a whole number of 2^127 or more. The values of one `IN` list or `BETWEEN` are compared as DOUBLE as soon as one of them is a DOUBLE; the ends of a list of texts are taken in the order the engine gives text, without regard to case.

A `WHERE` condition gives bounds only where it is a condition on the table's rows one by one. The tables of a SELECT with an ASOF or a positional join, or with a sample, give none: there the rows a table gives depend on its other rows (pruned, an ASOF join returned rows the full read does not). A table whose alias renames its columns (`FROM t AS u(j, k)`) gives none either.

No file is ruled out by a column that is not of one kind in every file of the table (a column that was whole numbers and became fractions, a DATE that became a TIMESTAMP): the engine compares such a column in the type the files have together, which a file's own bounds do not describe. The same holds for a name that is two columns of one file in the statistics (a struct's field `s.a` and a column named `"s.a"`), and no file is ruled out at all while one of the table's files is absent from the statistics. The greatest value recorded for a timestamp column is read as a microsecond more than recorded: rows written by 3.5.9 and earlier hold a nanosecond column's maximum cut to the microsecond below.

Two columns whose names differ in a letter outside A to Z (`É` and `é`) are two columns here as they are to the engine, in one file or in two: the files added back so that a pruned read sees the columns all files show are told apart by the name as the engine compares it (`fold_column_name`). They used to be taken for one, and a condition that ruled out the only file holding one of them lost that column of `SELECT *` and made a query that named it a binder error.

A pruned read can answer where a read of every file raises: a condition whose cast fails for a value (`u64 = 9223372036854775808::BIGINT`) is never evaluated against a file that was ruled out.

The pruner compares constraints with stored row-group statistics. It removes a file only when every table occurrence excludes all of that file's indexed row groups. A self-join or repeated CTE reference with an unrestricted occurrence prevents pruning for that physical table. Missing or unusable statistics retain the file. ASCII string ranges account for DuckDB's case-insensitive collation; non-ASCII values conservatively retain files. Timestamp comparisons widen bounds to account for session timezone uncertainty. Each end of a range is widened by the offsets the session's zone uses around that end's own date. Both ends used to be widened by those of the lower end, and a zone's offsets change over the years: in America/Santiago (-3 all through 2015, -4 in a later winter) the upper end of `BETWEEN '2015-06-01' AND '2023-07-01'` was handed to pruning an hour short of the instant the engine compares with, and a file whose rows all lie in that hour was ruled out (so America/Los_Angeles with a lower end in 1974, and America/Caracas across December 2007).

The files left by pruning show a reader the columns that all of the table's files show it. A table's files need not have the same columns (a write adds one), and the scan takes the columns of the files it is handed: every name where it first appears, with a type all files holding it can be read as. So for a table whose files differ, files are added back until the names, their order and the kinds of the columns are those of all files; when that cannot be told (a file the statistics do not describe, an order no subset gives) every file is read. `SELECT *` over a pruned read used to return only the columns of the files that held matching rows. The kind of a column is its physical type, the name of its logical type and its exact type (`exact_type`, see [the statistics artifact](03_data_model.md)): the width and sign of a whole number, the unit and zone of a timestamp, the precision and scale of a decimal, and whether `s.a` is a struct's field or a column of that name. A read of the one file holding a row of 8-bit whole numbers used to return `Int8` where the table's column, read as a whole, is `Int16`.

A column of three or more kinds is given its type by the order in which the engine meets the kinds (BIGINT, UBIGINT and DECIMAL(10,2) files are DECIMAL(38,2) in that order and DECIMAL(22,2) with the decimal file second), so for such a column a pruned read is handed the first file of each kind, and a top-N read leaves the files as listed. The order meant is the order of the table's files. A merge and a drain of the deletion vector keep it where it matters: what they write stands in the list where the first of the files it was written from stood, so the kinds of a column that every file has are met in the same order after them as before. The columns of `SELECT *` keep their order too, except where a merged file brings a column forward past a column that first appears in a file between its sources (files that do not have the same columns, merged around a file that was not): the names and values are the same, their order in `SELECT *` can differ.

A file described before `exact_type` was recorded has none. It is taken to agree with the table's other files, as every file was: where the files that record one all record the same for a column, the file counts as of that kind, and where nothing is recorded the files are told apart by the two type names alone. A name with a dot in it is the exception: before `exact_type`, `s.a` named a struct's field and a column called `"s.a"` alike, so such a row is not given the kind the other files record and one file of it is handed over with the rest (given a struct field's kind, a file with the column was left out of a read, which then knew no column `"s.a"`). Two files described before that hold the one and the other are still not told apart, as before. A read handed only such files can still give a column another type than a read of all, and arithmetic that fits the wider type can overflow the narrower one. No row is lost by that. Files written from now on are described exactly.

The timestamp bound uses offsets calculated by DuckDB's timezone data. The process caches the offsets by session zone and endpoint year.

If pruning would remove every file, the implementation retains a subset covering the available schema. The SQL engine evaluates the original predicate against that subset and produces the empty result while still binding schema-dependent expressions. Statistics extraction, range handling, and this schema-covering fallback are implemented in [processing.py](../supertable/processing.py).

### Estimated bytes

With `SUPERTABLE_READ_PROJECTION_SIZING_ENABLED=true`, an explicit column projection reduces the size estimate. The estimator first uses selected columns' recorded `compressed_bytes`; when those are unavailable it approximates a proportion from schema type widths. Without projection sizing it sums complete surviving file sizes.

The estimate is a routing input, not measured peak memory or a billed byte count. It can differ from actual reads, particularly when system columns and columns needed only by row filters are added later.

Plan statistics include `REFLECTIONS`, `REFLECTION_SIZE`, and `REFLECTION_SIZE_RAW`. When pruning is enabled, they also include `FILES_BEFORE_PRUNE`, `FILES_PRUNED`, `FILES_KEPT`, `PRUNE_DURATION_MS`, and available pruning counters.

### File order for top-N reads

A query that takes its first rows by a column, `SELECT ... FROM one_table [WHERE ...] ORDER BY column [DESC] LIMIT n`, prunes no file by its ORDER BY, and DuckDB reads a table's files in the order it is handed them: the order they were written in. Its top-N operator skips a row group once it holds `n` rows that beat the group's bounds, which does not happen while every next file holds newer rows than all before it, so the whole table was read for `n` rows. With `SUPERTABLE_READ_FILE_ORDER_ENABLED=true` (the default) the estimator works out the table's surviving files in the order of that column's stored bounds (highest maximum first for `DESC`, lowest minimum first for ascending; files without bounds last) and the DuckDB engine reads them in that order. `fullscan=True` hands every file over as listed.

The shape is narrow: one table named once (no join, subquery, CTE or set operation), no aggregate, window, `DISTINCT`, `GROUP BY`, `HAVING`, `QUALIFY` or sample, a first ORDER BY key that is a column of the table itself (not a select-list alias for something else), and a `LIMIT`. The order of the files never decides which rows are returned; rows that tie on every ORDER BY key come back in no promised order, as before.

The order of the files is visible in one place: a reader of several files takes each column's name, and for `SELECT *` its position, from the first file that has it. The files are therefore reordered only when the statistics show that the result's columns are the same either way: every file is described by the statistics, and the files have the same columns in the same order, or the columns a reader finds are the same list in both orders. A table with files whose columns come in different orders or spellings is read as listed. A table with nested columns is reordered only for queries that name their columns, never for `SELECT *`. A table with a column of three or more kinds is read as listed too: the order in which the engine meets the kinds decides the column's type. The snapshot's own file list (`SuperSnapshot.files`), and so what Spark reads, is unchanged; the order is carried separately. When files were reordered, plan statistics include `FILES_ORDERED_BY` (for example `orders.event_ts DESC`).

### What is kept of a table's statistics

Pruning needs each file's bounds for the columns a query constrains, and the size estimate each file's stored bytes for the columns it names. Neither depends on the values a query compares with, so both are worked out of the table's statistics once and kept with the cached statistics frame, under the columns: a read of a shape that has been read before looks them up. A write puts new statistics under a new path, which is a new frame with nothing kept for it; what was kept for the old frame goes with it. Per cached frame the eight most recently used answers are kept, about 1 KB of memory per file for a bounds index and 0.25 KB per file for the stored bytes of a column set. Results and plan statistics are the same as without it.

## 3. Select an engine

AUTO examines active Spark cluster registrations for the organization:

1. If none are active, it selects DuckDB.
2. Otherwise it compares the estimate with the minimum `min_bytes` among active clusters.
3. At or above that minimum it selects Spark; below it, DuckDB.

Spark's subsequent cluster selection also enforces each cluster's `max_bytes` when positive and selects randomly among eligible active clusters. AUTO's first decision does not check the maximum ranges, so it can select Spark and then fail because no cluster accepts that job size. It does not automatically retry the query on DuckDB.

Explicit `Engine.DUCKDB` bypasses routing. Explicit `Engine.SPARK_SQL` requests a cluster with `force=True` in both the materialized and the streaming executor, bypassing cluster byte ranges while still requiring an active cluster.

`engine_lite_max_bytes` and `engine_freshness_sec` are present in configuration but do not participate in `Executor._auto_pick()`. The current executor always uses the `lite` DuckDB configuration; it does not select a separate `pro` execution implementation.

## 4. DuckDB execution

The DuckDB engine keeps its databases in a pool (see "The pool of databases" below), and a read is handed one for as long as its stream is open. Each query creates views over its selected Parquet files with `union_by_name=TRUE` and `HIVE_PARTITIONING=FALSE` on that database's connection, then runs on a cursor of that connection. A cursor sees the connection's views and what the connection's database holds, but none of the connection's session settings. The engine therefore configures object storage for the whole database when a query reads remote paths. The store's endpoint, region, URL style, TLS and credentials go into one temporary DuckDB secret, kept in memory, which every S3 read on any cursor signs with. The HTTP timeout is set globally, as the memory limit, thread count and caches already are. No setting holds a credential, so a query could not read one with `current_setting()` even where the read gate admitted that call, which it no longer does. `duckdb_secrets()` is the only SQL that shows a secret, and it redacts the secret and session token; it is a table function, which the read gate refuses in FROM, after `LATERAL` and by name.

The view chain is:

```mermaid
flowchart LR
    P[Selected Parquet resources] --> V[Reflection]
    V --> D[Deletion-vector anti join]
    D --> R[Allowed columns and row predicate]
    R --> Q[Rewritten user query]
    Q --> A[Arrow batches]
```

A column that is not of one type in every file a read is handed is compared as it is read. The files of a table need not agree on a column's type (one write brings whole numbers and the next fractions), and the scan gives such a column one type all of them can be read as: BIGINT and DOUBLE are DOUBLE, DATE and TIMESTAMP are TIMESTAMP, `DECIMAL(10,2)` and `DECIMAL(10,4)` are `DECIMAL(12,4)`. DuckDB hands a comparison of a column with a constant down to the files, and into a file whose own type is another it hands the constant turned into that type. With `n` BIGINT in one file (-16, 0, 7) and DOUBLE in another (-15.5, 0.25), `WHERE n = -15.5` was asked of the first file as `n = -16` and returned the row of -16, and `WHERE n < 0.5` was asked as `n < 0` and lost the row of 0. So did a FLOAT beside a DOUBLE, a DATE beside a TIMESTAMP, two scales of a DECIMAL, and a DECIMAL beside a DOUBLE or a whole number, pruned and with `fullscan` alike; and so did the row filter of a role or of a share, which is such a comparison (`n >= -15.5` showed the row of -16). Plain DuckDB over the same files does the same. The estimator therefore tells the engine which columns these are, from the statistics (`processing.columns_of_several_types`, carried as `SuperSnapshot.columns_of_several_types`), and the reflection shows each of them through an expression of its own value (`engine_common.files_read`):

```sql
SELECT ... FROM (SELECT * REPLACE (CASE WHEN "n" IS NULL THEN NULL ELSE "n" END AS "n")
                   FROM parquet_scan([...], union_by_name=TRUE, HIVE_PARTITIONING=FALSE))
```

A comparison with an expression is evaluated on the value the column is read as. The names, the order and the types of the columns are those of the scan, a column the query does not read is still not read, and every other column is compared inside the files as before. For a table whose files agree, which is nearly every table, the statement is what it was.

When DuckDB would round a column while unifying files with different decimal scales, SuperTable casts the affected values to `DECIMAL(38, largest scale)` before combining the files. A value that exceeds this type's integer range raises a conversion error. Older files whose statistics lack the needed types are inspected and their schemas cached for the process. Empty relations use the snapshot's declared column spelling and type, including Float16 and nested arrays, with DuckDB's ASCII case-insensitive identifier matching.

- A column is one of these when the files record two exact types for it (`exact_type`), or, where a file was described before the exact type was recorded, two physical or logical types. A DECIMAL in such a file is always one: nothing records its scale. A column inside a nested one makes the whole column one.
- Where the statistics cannot say (there are none, a file is not described by them, or a name with a dot in it cannot be told from a struct's field) every column is shown that way. Such a read compares nothing inside a file by its row-group bounds: it is slower, and right.
- The statistics are loaded for every read of two or more files for this (they were loaded for a read with a condition, a column list or a top-N order); a repeated read takes them from memory.
- The value compared is the value a read returns. A whole number past 2^53 in a column that is DOUBLE in another file is read as the DOUBLE nearest to it, and is compared as that: the row a read shows with `9007199254740992.0` is returned for `= 9007199254740992` (stored as 2^53 + 1, it was not, and was returned for `> 9007199254740992`).
- With `SUPERTABLE_DUCKDB_MATERIALIZE=table` the rows are in a table before anything is compared, and nothing is rewritten. The Spark engine is not changed.
- What is relied on is that DuckDB does not take the expression for the column (at 1.5.5 it keeps the `CASE` even for a column that cannot be NULL). `supertable/engine/tests/test_a_column_of_several_types_is_compared_as_it_is_read.py` and its `tests/characterization` twin fail if a release does.

A DATE column is shown the same way, to a read that may compare it with a value that has a zone while the engine's session is not in UTC. DuckDB (1.5.5) decides a comparison of a DATE column with a `TIMESTAMP WITH TIME ZONE` from the column's least and greatest value where it can, and there it takes a date's midnight for midnight in UTC; row by row it takes it for midnight in the session's zone. In Europe/Budapest, over the one file holding 2024-03-31, `WHERE k = TIMESTAMPTZ '2024-03-31 00:00:00'` returned nothing and `WHERE k > TIMESTAMPTZ '2024-03-31 00:00:00'` returned the row. A table in memory answers the same, so does `now()` or `CURRENT_TIMESTAMP` for the constant, a struct's field, and a zoned column in a join. A table with a file a day, narrowed to the files of the day asked for, met it on every such read, and a table of one file under `fullscan` too. The expression does not carry the column's bounds, so the comparison is made row by row.

- It is done when all of these hold (`DuckDBEngine._dates_compared_as_read`): the engine has not said that it reads in UTC (`processing.session_timezone_is_utc`; a zone that is at +00:00 today, such as Africa/Abidjan, is not UTC); a table of the query has a DATE column (`SuperSnapshot.columns_of_dates`, from the statistics; every column where they cannot say); and something of the read is, or may give, a value with a zone.
- A value with a zone can come from a cast, a timestamp-producing function or macro, a JSON transformation, a row filter or a stored column. A legacy timestamp whose statistics omit its timezone is treated as potentially zoned.
- A query that produces a DATE expression and may compare it to a zoned timestamp outside UTC uses a separate pool of DuckDB databases with `statistics_propagation` disabled. This covers DATE values derived through casts, CASE expressions, CTEs and JSON transformations.
- Outside UTC, the reader casts proven scalar local operands to `TIMESTAMPTZ`. For other quantified comparisons, it checks DuckDB's bound subquery-side coercion. If a zoned comparison would implicitly convert a date or naive timestamp using UTC, cast the subquery output explicitly so it uses the session zone. This check covers aliases, expressions, correlated subqueries, and multiple comparison columns.
- A read that compares its dates with dates, with timestamps without a zone or with text is read as before, and so is every read in UTC. Measured over files of nine row groups, the expression costs a read by a DATE column between nothing and a third, which is why it is not done for every read.
- While the engine has not said that it reads in UTC, the statistics are loaded for a table of one file as well.
- With `SUPERTABLE_DUCKDB_MATERIALIZE=table` the table of such a read is read with every column shown through the expression, in the view over it: a table has each column's bounds as a file has.
- Not covered: a DATE inside a list (`l[1] = TIMESTAMPTZ '...'`, a field of a struct in a list). DuckDB carries a list's bounds through the expression, so such a comparison is decided as before; `list_contains`, a lambda and `unnest` over the list are compared row by row and are right. Nor is a DATE in a file that the statistics describe without its exact type and whose footer has no bounds for the column seen as one.

Every column name the library writes into SQL of its own is written in double quotes (`quote_if_needed`): the columns a reflection selects, the columns a role may see, the columns of a table that has no file, and the key and `newer_than` columns of the write probe. A name used to be quoted only when it had a character other than a letter, a digit or an underscore, so a column named with a word of the SQL grammar (`order`, `group`, `from`, `to`, `end`, `desc`, `left`: 102 of DuckDB 1.5.5's 489 keywords) could not be read by name however the query quoted it, a column named `null` read as NULL and one named `2024` as that number, and with the write probe on a `newer_than` on such a column compared against the literal. No list of words is kept: DuckDB's own grows with its releases, and a list does not cover a name that is a number. For any other name nothing changes: DuckDB matches a quoted identifier without regard to case as it does a bare one. A query still has to quote such a name itself where it writes it; that part of the statement is the caller's. Spark statements quote with backticks, as before.

The reflection projection includes `__rowid__` and `__timestamp__` when needed for internal processing. A deletion vector removes row IDs through an anti join, and the public view normally hides both system columns. A read all of whose files were written before row IDs existed has no `__rowid__` to join on; its view is made without the anti join, which loses nothing, because the writer makes a deletion-vector pair only from a row it reads with its row ID (`source_has_no_rowid`; such a read failed with a binder error as long as the table had a deletion vector). One file with the column gives it to the whole reflection, and the anti join is applied. RBAC then restricts rows and columns. DuckDB materializes the permitted rows in a query-owned table before running caller SQL when a role or share has a row filter. Columns needed only by that filter stay out of the caller projection.

The policy table is built on the query cursor after setup releases the shared connection lock. A plain filtered `COUNT(*)` has one constant value per permitted row in that table, so counting avoids copying the projected data columns.

The reflection and the deletion-vector layer are one view per table of the query: the reflection is a subquery of the view that strips the system columns and anti-joins the vector. DuckDB resolves a view's files when the view is created and again whenever something is bound over it, opening every file each time, so a reflection that was a view of its own cost every read one more pass over all its files; the files as they are, system columns and deleted rows included, also no longer have a name in the connection's catalog. A table named twice in a query with the same columns has one view. Column-only policies use a view on top. Row policies use the query-owned table. A view per layer, the reflection first, is kept in two cases: with `SUPERTABLE_DUCKDB_MATERIALIZE=table`, and for a read that has to fetch a deletion vector's parts from an object store itself (the vector is not yet cached on the connection, or the cache is off), because whether the data files had to be read through presigned URLs decides how the vector's parts are asked for.

View names are derived from the table, snapshot version, and projection, with a query-specific suffix. On handle closure the engine closes the Arrow reader and cursor, drops the views that are the query's own, hands back the ones the connection keeps (below), and releases deletion-vector cache references. The shared connection remains available for later queries.

A view over local files is kept when its query ends. Creating a table's view is one pass over every file of the table in addition to the query's own, and a role's view over it is another. The table's view and eligible column-policy views stay on the connection, and the next query that would create a view with the same SELECT reads through the kept one: it sends no `CREATE VIEW` and no `DROP VIEW`. A view is found by the whole text of its SELECT and by nothing else. That text names every file in order, the columns, the names shown where the files hold them (section 1: what the query reads in the place of a column without saying of which table, so two queries that read the same columns of a table and differ in those names keep a view each), the deletion-vector table or parts, whether `__rowid__` is exposed, and for a column-policy view the view underneath and the role's columns, so a view that is found is the view that would have been created: never one of another snapshot, another column set, another file order or another role. A write makes a new snapshot with other files, and its first read creates a new view.

A kept view is dropped:

- when no query has read through it for `SUPERTABLE_DUCKDB_VIEW_CACHE_TTL_SEC` (300 seconds), counted from when its last reader closed, at the next read on the connection that takes or creates a view;
- when a view of another snapshot of the same table is kept, so a table that is written and read holds the views of one snapshot;
- when the connection holds more than `SUPERTABLE_DUCKDB_VIEW_CACHE_MAX` views (64), or views whose SELECT texts are together longer than `SUPERTABLE_DUCKDB_VIEW_CACHE_MAX_CHARS` (4,194,304 characters), the least recently used first. DuckDB keeps a view parsed, at about six times its text in memory: 0.15 MiB for a view of 100 files, 2.7 MiB for one of 4,000, so the default is about 24 MiB a connection;
- when a query that read through it failed or was interrupted, before its first batch or under way: the next read creates its views anew, whatever the failure was. A query that fails therefore costs the next reader of the same view what every read paid before views were kept, and nothing more.

It is never dropped while a query reads through it, and a role's view is dropped with the view underneath. No view is created under the name of a kept one: a new view whose random suffix meets a kept view's draws another. A view that anti-joins a cached deletion-vector table holds that table for as long as it lives, so one version of a table's vector can be referenced while no query runs. The views are kept in a database of the pool, each database has its own, and whichever thread is handed the database next reads through them.

Not kept, and created for their query and dropped with it as before: a view whose files or deletion-vector parts are URLs (a presigned URL differs with every read, and no object store was measured), a view of an empty table, the views of the two view-per-layer cases above, a view whose text alone is longer than `SUPERTABLE_DUCKDB_VIEW_CACHE_MAX_CHARS`, a view over a cached deletion-vector table when `SUPERTABLE_DUCKDB_TOMBSTONE_CACHE_TTL_SEC` is 0 (that cache then holds a table only for the length of a query, and a kept view would hold it for its own), and every view when `SUPERTABLE_DUCKDB_VIEW_CACHE_MAX` is 0 or the idle time is 0.

A view's name is `st_<hash>` of the table's SuperTable, name, version and columns, each hashed whole (joined with `_` they were one text for `sales` + `eu_orders` and `sales_eu` + `orders`), and of the names the view shows where its files hold them when it has any, with the query's suffix; and no view or table of a query is made under a name that query has given already, whatever the hash. The reflection of the view-per-layer cases is named for its query too: under its bare hashed name, a second read of the same table, version and columns on the same database replaced it with a view of its own files.

A kept view of a table holds its rows before any role's column list and row filter, as that view did for the length of its query. It has a name with a random suffix in the connection's catalog. A query reaches a relation only as a table of its own snapshot: the rewrite replaces those names and refuses every other one before the engine is given the statement, and the read gate refuses the catalog functions that would list views. What the kept view reads are local files under the application home, which a statement on the connection can read directly whether or not a view names them (see "What the lock does not do").

With `SUPERTABLE_DUCKDB_MATERIALIZE=table` the reflection is a table instead of a view: the rows are read into the connection when the query starts. That table is the query's own. Its name carries the query's suffix, two aliases of one table with the same columns share it, and handle closure drops it after the views that stand on it, so repeated and concurrent reads of a table neither meet an existing table nor lose one to another query's teardown.

Deletion-vector tables are cached on each database's connection with a configured capacity and TTL: by default the 8 most recently used versions of each table's vector, and 300 seconds without a read. A delete adds a part to the vector and so makes a new version of it; the versions of one table are recognised by the folder its parts are written under (`<table>/tombstone/`, whichever hour folder below it), so a table that is deleted from and read keeps at most that many. Referenced cache entries are released when the stream closes, and an entry that is referenced is never dropped.

A new version is built from the one before it. The parts of a vector are immutable and a delete adds one to the end of the list, so when the connection holds the table of a version whose parts are, part for part and in order, the first parts of the new one, the new table is that table's rows and the rows of the parts added since, and only those parts are read (`TombstoneCache._extend_locked`; the reader names the parts in `TombstoneDef.parts_key`). Otherwise the table is built from all its parts, as every version used to be: the first version a connection meets, a list that starts with another file (the vector was checkpointed, a fully deleted file was reclaimed, the vector was drained), an older version read after a newer one. The row IDs in the table are the same either way; one that a later part names again is in it twice, which the anti join does not notice. Built from its parts, a vector of 1,000,000 rows took about 160 ms at each delete on a local disk and one request to the store for each of up to `SUPERTABLE_TOMBSTONE_MAX_PARTS` parts; built from the version before, about 17 ms and a request for the new part. `SUPERTABLE_DUCKDB_TOMBSTONE_CACHE_INCREMENTAL=false` builds every version from its parts.

### The pool of databases

A read runs on a DuckDB database inside its own process. The process keeps those databases in a pool, and a read is handed one when it starts and gives it back when its stream closes:

1. the database its thread already has a read open on, when no other thread reads on it, so a thread's overlapping reads share one database;
2. otherwise the first database no read is open on;
3. otherwise a new database, while the pool holds fewer than `SUPERTABLE_DUCKDB_POOL_MAX` (0, the default: no bound);
4. otherwise, at the bound, the database with the fewest reads open on it.

A process therefore holds as many databases as it has had reads open at once. Releases before the pool kept one for every thread that ever read, for as long as the thread lived, so a server with 64 worker threads held 64 databases whatever its load. A database nothing reads on for `SUPERTABLE_DUCKDB_POOL_TTL_SEC` (300 seconds) is closed, with its deletion-vector tables and its kept views, when the next read starts or ends; the first database of the pool is never closed for being idle. A burst of reads at once is given back that way. There is no timer: a process that stops reading altogether keeps the databases it has.

Each database has to itself what DuckDB keeps per database: the memory limit, the engine threads, the spill directory, the file-access lock, the cached deletion-vector tables, the kept views and the file caches.

- **No bound (the default).** No read shares a database with another thread's read. Each read has the memory limit and the engine threads of the engine configuration to itself, as when the database was the thread's, and the reads of a process together can use the limit times the number of reads open at once.
- **A bound of N per pool.** Each pool holds up to N databases, each with its own memory limit, engine threads, deletion vectors, and cached views. Reads above a pool's limit share a database and its resources. Setup runs one read at a time on each database. Creating a table's view opens its files, and the database caches its deletion vector. At two engine threads, 4 to 16 concurrent DuckDB scans ran 27 to 34% slower on one shared database and recovered their throughput at 16 threads. Four simultaneous aggregations took 12% longer under one memory limit and peaked at 1.3 GB instead of 3.3 GB. Reads from organisations with different engine settings share the settings of that database. Changing the thread count waits for running work.
- **`SUPERTABLE_DUCKDB_POOL_MAX=1`** allows one ordinary database and one database for guarded DATE reads. The cap applies to each pool. Reads that require a private database use a database for the duration of their stream.

What a database keeps between reads is there for whichever thread reads on it next: a thread's first read of a table another thread has read creates no view and reads no deletion vector again.

Every statement on a database's own connection (creating and configuring it, building a query's views, dropping them) is sent while holding that database's lock, by whichever thread, so no DuckDB connection is used by two threads at once. The query runs on a cursor, which is a connection of its own, outside the lock. A stream may be closed by another thread than the one that opened it. Closing a stream never waits for the connection: when another thread is setting a read up on it at that moment (possible at a pool bound, or when a stream is closed by a thread that did not open it), the stream gives its database back at once, and the views it made and the kept views and deletion-vector tables it held are dropped and handed back by that set-up when it ends, or by the next read or close on the database.

A stream that is dropped without being closed gives its database back when it is collected, and the next read on that database undoes what it left in the same way. Closing the stream is still the caller's part: until the stream is collected its database counts as read on.

A connection is never closed under a read. Closing a DuckDB connection closes every cursor made from it, so where reads may still be open on one (a database's connection is replaced because a query brought the first URL to a connection locked for local files; `reset_shared_duckdb_state()` is called while other threads read), the connection is let go instead: those reads finish and tear down on it, the connection that comes after has deletion-vector and view registries of its own, and DuckDB closes the old connection when the last such stream has closed. A database nothing reads on is closed at once. While such streams are open, the database they finish on is one more than the pool's bound counts.

A read that fails with DuckDB's fatal error (`FatalException`), after which DuckDB refuses every statement on that database, lets the database's connection go, and the next read on it makes a new one. A forked child process starts with an empty pool and does not use, count off or close its parent's pooled databases.

`SUPERTABLE_DUCKDB_POOL_ENABLED=false` keeps a database for every reader thread for as long as the thread lives, as before. Nothing of this section then applies: a thread's database goes with the thread, `reset_shared_duckdb_state()` closes the calling thread's database whatever is open on it, a forked child's forking thread goes on with the database it had, and what a stream that was never closed left stays until the thread ends.

### File-access lock

The read gate is what keeps a file function out of a query. Behind it, the connection a query runs on is confined by DuckDB itself. On a connection's first query, after the engine has configured object storage for that query's paths and before it builds any view, `lock_file_access` sets `allowed_directories` and then `enable_external_access=false`. DuckDB lets neither be undone or widened while the database runs, and every cursor of the connection is bound by them. A query that got past the gate would then be refused, with a permission error, on:

- a local file outside the list: `/etc/hostname`, `/proc/self/environ`, a path that leaves a listed directory through `..` or through a symbolic link, a file read through a view created before the lock
- `COPY ... TO`, `EXPORT DATABASE` and `ATTACH` outside the list
- `LOAD` of an extension, and a change of the spill directory
- a URL of a scheme that is not on the list

The list holds local directories and URL schemes:

| Entry | On the list | Why |
| --- | --- | --- |
| The application home (`SUPERTABLE_HOME`) | always | A LOCAL lake's keys are paths relative to it, DuckDB's pinned home with its extensions is under it, and so are the default spill and cache directories |
| The connection's spill directory | always | DuckDB adds it itself; it is named besides for when it is not under the home |
| `SUPERTABLE_DUCKDB_EXTERNAL_CACHE_DIR` | on a DuckDB build with a cache directory | The external file cache |
| `SUPERTABLE_DUCKDB_FILE_ACCESS_DIRECTORIES` | when set | A LOCAL lake that is not under the home |
| `s3://`, `http://`, `https://`, `gcs://` | when `httpfs` is loaded | Every URL form a storage key is resolved to |

Every form the read path hands DuckDB falls under one entry:

| Storage | Form | Entry |
| --- | --- | --- |
| LOCAL | an absolute path resolved under the application home for a relative key | application home |
| S3, MinIO | `s3://bucket/key` | `s3://` |
| S3, MinIO with `SUPERTABLE_DUCKDB_USE_HTTPFS` | `http(s)://host/bucket/key`, or `http(s)://bucket.host/key` in vhost style | `http://`, `https://` |
| S3, MinIO presigned | the same URL with `X-Amz-*` parameters | `http://`, `https://` |
| Azure | a SAS URL, `https://account.blob.core.windows.net/container/key?...`; presigning is on by default for Azure | `https://` |
| Azure with `SUPERTABLE_DUCKDB_USE_HTTPFS` | the blob URL without a signature | `https://` |
| GCS | `gcs://bucket/key` | `gcs://` |
| GCS with `SUPERTABLE_DUCKDB_USE_HTTPFS`, or presigned | `https://storage.googleapis.com/bucket/key`, with `X-Goog-*` parameters when signed | `https://` |
| any | a key that is already a URL is passed on as it is | its scheme, if listed |

The presigned forms come from `SUPERTABLE_DUCKDB_PRESIGNED` or from the retry a 301 or 403 on the first read takes. The parts of a deletion vector are resolved as data files are and fall under the same entries. `azure://container/key`, which the Azure storage returns when presigning is off, is not listed: DuckDB reads it only with its `azure` extension, which the package neither loads nor gives credentials, so that form is not readable with or without the lock.

URLs are allowed by scheme, not by bucket or host. DuckDB compares a URL prefix as text and does not resolve `..` in a URL, so `http://host/lake/../other/x` passes a `http://host/lake/` prefix and the server answers for `/other/`. A narrower entry would look like a boundary without being one, and a presigned URL of a form the list did not foresee would fail every read on the connection. Local paths are different: DuckDB resolves both the entries and each path it checks through `..` and symbolic links.

That resolution is what the lock costs a read of a LOCAL lake. For every local file it lists or opens, DuckDB asks the operating system for each folder of the file's absolute path in turn (one `readlink` per folder); it keeps no result. A query lists each file of its table once and opens it three times, and creating the table's view lists and opens it once more: six resolutions per file for a read that creates its view, four for one that reads through a kept view. Measured on DuckDB 1.5.5, that is about 1.1 ms per 100 files for every folder in the path (9 folders: 8 to 10 ms per 100 files; 17: 16 to 18 ms; 33: 36 ms), the same however the list is written (one directory, several, or every file in `allowed_paths`). A lake kept in a deep folder pays more. URLs are not resolved: an `s3://` or `http(s)://` path costs no system call under the lock.

The lock is frozen when it is set, so everything a connection will need is put in place first:

- `httpfs` cannot be loaded afterwards. The engine loads it before the lock when the first query reads URLs, and also when the configured storage is an object store and the first query happens to read none. It is looked for where `LOAD` finds it, under the application home, then where DuckDB auto-loads it from, under the operating-system home, and is installed only where `SUPERTABLE_DUCKDB_ALLOW_EXTENSION_DOWNLOAD` permits.
- A connection locked without `httpfs` has no URL scheme on its list: a LOCAL deployment's read connection reaches no network. If a later query does bring a URL, the engine replaces the connection with a new one. Streams still open on the old one read to their end.
- DuckDB's secret manager is started before the lock. It starts on first use by listing `~/.duckdb/stored_secrets` under the operating-system home, which is outside the list; a first use under the lock would fail there and leave the manager unusable for the life of the process.
- `lock_configuration` is not used. The memory limit, thread count, HTTP timeout and cache switches follow the engine configuration, which is read for every query: a query sends the statement for one of them when its value is not the one already in force on the connection (it used to send all of them every time). They and the store's secret can still be set on a locked connection.

What the lock does not do:

- It is not the read gate and it is not RBAC. On a locked connection the lake's own files can still be read as they lie, without the role's column list, row filter or deletion vector, and so can any URL of a listed scheme, an internal address included. Keeping a query from saying that remains the gate's work.
- DuckDB's list does not tell reading from writing, and the spill directory has to be written. A file under a listed directory can be written, and `INSTALL` into the home's extension directory is not refused; `LOAD` is.
- It confines the read connection only. The write path's probe connection and the diagnostics connections run no caller SQL and are not locked.

If the lock cannot be set as designed, on a DuckDB older than 1.2 or one that does not keep the schemes as URL prefixes, the read fails with an error that names `SUPERTABLE_DUCKDB_FILE_ACCESS_LOCK`; it is not run unlocked. When DuckDB refuses a file on a locked connection, the engine logs a warning that names both settings.

### Configuration

Organization engine configuration is resolved from Redis first, then environment variables, then defaults. Shared fields live at the configuration root; DuckDB fields live in the `lite` or `pro` section. `resolve_engine_config_provenance()` reports each field's source.

| Environment variable | Default | Use |
| --- | --- | --- |
| `SUPERTABLE_DUCKDB_MEMORY_LIMIT` | `1GB` | DuckDB memory limit |
| `SUPERTABLE_DUCKDB_THREADS` | empty | Explicit thread count; otherwise derived from CPU, memory, and multiplier |
| `SUPERTABLE_DUCKDB_IO_MULTIPLIER` | `3` | Multiplier used by automatic thread sizing |
| `SUPERTABLE_DUCKDB_HTTP_TIMEOUT` | empty | Optional positive HTTP timeout |
| `SUPERTABLE_DUCKDB_EXTERNAL_CACHE_SIZE` | `5GB` | Enables the external file cache and requests a size cap where supported |
| `SUPERTABLE_DUCKDB_EXTERNAL_CACHE_DIR` | empty | Uses the application home's `duckdb_cache` directory where supported |
| `SUPERTABLE_DUCKDB_HTTP_METADATA_CACHE` | `true` | HTTP metadata caching |
| `SUPERTABLE_DUCKDB_PRESIGNED` | `false` | Prefer storage presigned paths during estimation |
| `SUPERTABLE_DUCKDB_USE_HTTPFS` | `false` | Use constructed HTTP URLs instead of S3 URLs when resolving object-store keys |
| `SUPERTABLE_DUCKDB_ALLOW_EXTENSION_DOWNLOAD` | `false` | Permit installing `httpfs` if it is not already available |
| `SUPERTABLE_DUCKDB_FILE_ACCESS_LOCK` | `true` | Lock the read connection's file access after its first query has loaded what it needs |
| `SUPERTABLE_DUCKDB_FILE_ACCESS_DIRECTORIES` | empty | Directories the locked connection may open beside the application home, separated by `:` |
| `SUPERTABLE_DUCKDB_VIEW_CACHE_MAX` | `64` | Views over local files a read connection keeps between queries; `0` keeps none |
| `SUPERTABLE_DUCKDB_VIEW_CACHE_MAX_CHARS` | `4194304` | Length of the kept views' SELECT texts together; a view takes about six times its text in memory |
| `SUPERTABLE_DUCKDB_VIEW_CACHE_TTL_SEC` | `300` | Seconds without a read after which a kept view may be dropped |
| `SUPERTABLE_DUCKDB_POOL_ENABLED` | `true` | Reads take their database from a pool; `false` keeps a database for every reader thread |
| `SUPERTABLE_DUCKDB_POOL_MAX` | `0` | Maximum databases per pool. Reads using a private database are outside the ordinary and DATE pools. `0` removes the limit. |
| `SUPERTABLE_DUCKDB_POOL_TTL_SEC` | `300` | Seconds without a read after which a database (never the first) is closed |
| `SUPERTABLE_STREAM_BATCH_ROWS` | `65536` | Default Arrow batch row count |

Memory values accept positive numbers with units such as `MB`, `GB`, `MiB`, and `GiB`; a bare number is interpreted as GB. Invalid memory limits fall back to `1GB`. Thread derivation uses approximately one thread per 400 MB, capped by CPU count times the I/O multiplier.

Initialization sets the default collation to `nocase`, disables insertion-order preservation where supported, and configures a spill directory under the application home. Add `ORDER BY` when output order matters.

Remote S3, GCS and HTTP reads require DuckDB's `httpfs` extension. Missing local extensions cause a clear runtime error unless online installation is enabled. Storage paths resolve through storage URL helpers where available. Certain HTTP/authentication failures during reflection creation trigger one retry using presigned paths. The parts of a deletion vector take the same retry, whether the vector is read into its cached table or inline, and are signed without a first attempt when the query's data files already needed it; a vector that cannot be read either way fails the query, since a table read without it would bring its deleted rows back. For the retry a path is turned back into the key the storage was given when it made the path: `s3://`, `gcs://`, `gs://`, `azure://` and `az://` paths give the key after the bucket or container, `http(s)://` paths the key after the bucket in the host or the path, where the bucket is the storage's own (`STORAGE_BUCKET` only for a storage that names none). The storage's base prefix (`SUPERTABLE_PREFIX`) is then taken off, for every form: each storage writes it into the path and adds it again in `presign`. Optional DuckDB settings are applied only where supported, so a dedicated external-cache cap depends on the installed DuckDB build.

## 5. Spark execution

The Spark implementation uses PyHive to connect to a registered Thrift endpoint. Cluster configuration supplies `thrift_host`, `thrift_port` (default `10000`), `auth` (default `NONE`), and optional credentials. Missing PyHive or an eligible active cluster raises an error.

Each query opens its own Thrift session. The executor first SETs on it the S3 options the cluster registration carries (`s3_endpoint`, `s3_access_key`, `s3_secret_key`, `s3_region`, `s3_use_ssl`, `s3_path_style`), skipping any the server refuses; without them the server's launch configuration applies. It then sets `spark.sql.variable.substitute=false`. Spark otherwise expands `${...}` in SQL text from the session configuration, the server's environment and its JVM system properties, so `SELECT '${spark.hadoop.fs.s3a.secret.key}'` would return the object-store secret. That SET is not guarded: if the server refuses it, the query fails instead of running with substitution on.

The executor builds temporary Parquet views, combines multiple files with `UNION ALL`, applies deletion and RBAC views, rewrites SQL to Spark syntax, and attempts to capture `EXPLAIN EXTENDED`. S3 paths are converted to `s3a://`; optional presigning is controlled by `SUPERTABLE_SPARK_PRESIGNED`.

Both the materialized and the streaming executor ask Spark for a stream. `SparkThriftExecutor.execute()` then returns a `SparkStreamHandle`, which pulls rows with `fetchmany`, in batches of `SUPERTABLE_STREAM_BATCH_ROWS` or the `batch_rows` a stream asks for, and converts each batch to Arrow. The handle owns the query's cursor, Thrift session and temporary views, and drops and closes them once it is drained or closed. Called directly without a batch size, `execute()` fetches every row into a Polars DataFrame and tears down before it returns.

The handle fixes its Arrow schema from the result's metadata before the first batch, so a stream has a schema before any row arrives and every batch shares it. BOOLEAN, the integer types, FLOAT, DOUBLE, BINARY and TIMESTAMP keep their types, a TIMESTAMP as microseconds without a time zone; STRING, VARCHAR and CHAR are strings. Spark sends a DATE as text, which the handle parses into a date. A DECIMAL keeps the precision and scale the server reports for its column. PyHive leaves those out of the cursor description, so when the result has a DECIMAL the handle reads the result metadata again, and a DECIMAL column without them fails the read. A NULL-typed column, such as `SELECT NULL`, is an Arrow null column. Every other type is a string: Spark sends ARRAY, MAP and STRUCT values as JSON text and intervals as text such as `1 00:00:00.000000000`, where DuckDB returns nested and interval types.

`SUPERTABLE_SPARK_QUERY_TIMEOUT` (default 300 seconds) bounds a query once its session is open: the setup statements, the views, the `EXPLAIN`, the statement and the handle's read of the result metadata. `SUPERTABLE_SPARK_STATEMENT_TIMEOUT` (default 120 seconds) bounds the `EXPLAIN` and the user statement, each on its own, and each batch a stream handle fetches. A stream's rows are fetched after `execute()` returns, at the consumer's pace, so only that per-batch bound applies to them; called without a batch size, `execute()` fetches inside the query timeout. When a timeout fires, the connection's socket is shut down, which fails the call in flight at once; PyHive's socket has no timeout of its own. `SUPERTABLE_SPARK_CONNECT_TIMEOUT` (default 30 seconds) is sent as the session's `hive.server2.session.check.interval`; it does not limit the client's socket.

`cancel()` is safe to call from another thread and makes no Thrift call. PyHive's client has no lock and the server answers one connection's requests in order, so a second call would wait behind the fetch in flight while both threads read the same socket. `cancel()` shuts the socket down instead: the fetch in flight, or the next one, raises a `RuntimeError` saying the stream was interrupted, which lets the stream-job runner record a cancelled or expired job as such. The server drops the session, and its temporary views with it, when the connection closes, so closing a cancelled or timed-out handle only closes its socket.

## 6. Results and monitoring

Materialization consumes Arrow batches into a Polars DataFrame and always closes the handle. Duplicate column names gain numeric suffixes. Decimal values with scale zero are normalized toward integers. A column holding a value past the range of a 64-bit integer (a `SUM` over large whole numbers) stays the exact `DECIMAL(38,0)` DuckDB computed; it used to be turned into floating point, which lost its last digits.

`QueryPlanManager` assigns a UUID query ID and a 16-character hash derived from the query plus its metadata-path input. This hash is not a snapshot version or query-result cache key. Temporary plan paths live under the application home, and old plans for the same hash are capped at 200 during initialization.

The plan extension records timings, estimated resources, status, result shape, source, query identifiers, and available engine profile in monitoring. Queries targeting monitoring sink tables skip recursive plan logging. Failures to log monitoring are non-fatal. Materialized execution records the engine; the streaming path currently does not add that engine statistic and records completion when its handle closes.

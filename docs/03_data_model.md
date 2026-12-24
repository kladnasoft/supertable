# Data model

SuperTable stores table contents in Parquet, snapshot documents in the selected storage backend, and current metadata in Redis. This chapter describes the objects written by the active Python implementation.

## Namespaces and objects

| Object | Identity | Responsibility |
| --- | --- | --- |
| Organization | `organization` | Namespace for SuperTables and organization-level services. |
| SuperTable | `(organization, super_name)` | Redis root, table namespace, roles, users, configuration. |
| SimpleTable | `(organization, super_name, simple_name)` | Versioned resource list and associated schema, statistics, and deletion vector. |
| Resource | Storage path in a snapshot | A Parquet file with physical row, column, and byte counts. |
| Snapshot | Unique JSON storage path | State of one SimpleTable at one update. |

`SuperTable(..., create_if_missing=True)` creates a missing root and initializes the default role/user records. `SimpleTable(..., create_if_missing=True)` writes an initial snapshot and publishes its leaf pointer; with `at_first_commit=True`, as a write passes it, a table that does not exist is not created there: nothing is stored for it until the write publishes its first snapshot, and that publication is what creates the table. Passing `False` makes these constructors raise a typed lookup error for an absent object. `SuperTable(..., known_to_exist=True)` is for a caller that has just asked Redis whether the root is there and found it, as the estimator does in the transaction that reads a query's table entries: the constructor then does not ask again, and does everything else as always. `SimpleTable(..., create_if_missing=False, keep_leaf=True)` is for a caller that asks for the snapshot straight away, as a write does: the catalog entry read to open the table also serves the next `get_simple_table_snapshot()` call, and only that one. Constructing `DataWriter` uses the creating SuperTable constructor; constructing `MetaReader` uses the noncreating constructor.

The writer's local validation checks table names of 1–128 characters against `^[A-Za-z_][A-Za-z0-9_]*$` and rejects a SimpleTable name equal to its SuperTable name. Redis key construction imposes additional constraints: ordinary segments are lowercase and at most 64 characters, with a separate double-underscore form for internal names. For an ordinary SimpleTable name that passes both layers, use `[a-z][a-z0-9_]{0,63}`. Uppercase names, ordinary leading underscores, and names longer than 64 characters can pass writer validation but fail catalog key construction. See [Redis layout](16_redis_layout.md) for the complete segment rules.

Reserved SuperTable names are checked by `is_reserved_super_name`; organization and SuperTable segments also pass through Redis key validation. These checks belong to their named entry points and do not establish a general schema constraint on every low-level operation.

Sources: [SuperTable](../supertable/super_table.py), [SimpleTable](../supertable/simple_table.py), [writer validation](../supertable/data_writer.py), [reserved namespaces](../supertable/redis_keys.py).

## Storage layout

Paths below are logical paths supplied to the storage backend. Cloud backends can add their configured object prefix. Local paths are normally relative to the application home selected at import time.

```text
<organization>/<super_name>/
  super/
  tables/<simple_name>/
    snapshots/<milliseconds>_<random>_tables.json
    data/year=YYYY/month=MM/day=DD/<milliseconds>_<random>_data.parquet
    tombstone/year=YYYY/month=MM/day=DD/hour=HH/<milliseconds>_<random>_deleted.parquet
    stats/year=YYYY/month=MM/day=DD/hour=HH/<milliseconds>_<random>_stats.parquet
```

Data files receive a daily UTC path when the frame contains `__timestamp__`; otherwise the writer uses the supplied data directory directly. The path date is the current write date, including during compaction, rather than a partition extracted from business data. Tombstone and statistics artifacts use the current UTC hour. Snapshot names contain milliseconds and eight random bytes encoded as hexadecimal.

Sources: [Parquet and artifact writers](../supertable/processing.py), [filename and partition helpers](../supertable/utils/helper.py), [storage](04_storage.md).

## Snapshot document

The initial snapshot contains the following fields:

| Field | Initial value / meaning |
| --- | --- |
| `simple_name` | SimpleTable name. |
| `location` | Logical table directory. |
| `snapshot_version` | `0`; incremented by `SimpleTable.update`. |
| `last_updated_ms` | Timestamp in milliseconds. |
| `previous_snapshot` | `None` initially; previous snapshot path after an update. |
| `schema` | Empty list initially; normally a name-to-Polars-type dictionary after a write. |
| `resources` | Empty list initially; current Parquet resources after writes. |
| `tombstone` | `None`, a legacy single path, or a list of deletion-vector part paths. |
| `tombstone_rows` | Number of row IDs represented by the current deletion vector. |
| `stats_file` | Statistics Parquet path, or `None`. |
| `stats_rows` | Number of rows in the statistics artifact, not data rows. |

Updates may also add:

- `lineage`: caller-provided dictionary or a writer-generated operation description.
- `rowid_high_watermark`: highest reserved incoming row ID recorded by the writer.
- `schemaString`: JSON serialization with `type="struct"` and `fields` set to the collected schema. Since the usual collector returns a dictionary, this field is not guaranteed to be a Spark-compatible field list.
- `schema_of_files_at`: the snapshot's own `snapshot_version`, when its `schema` is known to list every column the table's files hold. Any other value, or none, says nothing: a version of the library from before the field copies it into the next snapshot under a new version. See [schema behavior](#schema-behavior).
- `schema_may_list_more`: `true`, beside `schema_of_files_at` and read only with it, when the schema may also list a column that no file holds any more.

A typical resource entry is:

```json
{
  "file": "acme/warehouse/tables/orders/data/year=2026/month=09/day=13/example_data.parquet",
  "file_size": 16384,
  "rows": 250,
  "columns": 5
}
```

`columns` is a count in new resources written by `processing.py`. Some readers also accept older list-based representations. Resource rows are physical counts, including rows that remain in the file but have been tombstoned.

`without_row_id` is how many of the file's rows have no row ID: 0 for a file of new rows, and more for one that a compaction or an upsert made of rows from before row IDs existed (releases before 2.3.0). A resource an older release wrote does not have it, and says nothing. `MetaReader.get_odata_table_schema` needs to know, and reads the footers of those files, once in a process.

A resource can also carry `float_statistics: "nan_safe_v2"` when the current writer has certified the file's floating-point bounds, and `verified_float_key_columns` for float key columns of an older file that a writer has actually read and proved free of NaN. Missing certification makes pruning and Spark routing conservative, and DuckDB decides nothing from the bounds of such a column; it is not treated as proof that the file is empty or safe.

`SimpleTable.update` merges retained and new resources, sets the predecessor path, writes a new JSON document, and returns `(snapshot_dict, snapshot_path)`. It does **not** publish the Redis pointer. `DataWriter` performs that later.

Snapshots carry `written_by` with the writer version and the snapshot version it produced. `column_names_checked_at` covers physical-name checks for its own snapshot version. Any files listed in `files_with_unchecked_column_names` still need legacy name resolution. See [upgrading mixed-version lakes](17_releases_of_two_ages.md).

Source: [snapshot construction and update](../supertable/simple_table.py).

## Row identity and deletion

For non-delete writes, the writer acquires the table lock before Redis reserves an integer range. It assigns these values to `__rowid__` as `Int64` and sets `__timestamp__` to the write's current UTC time. Supplying columns with those names does not preserve their incoming values, and a column that is one of those names in another case (`__ROWID__`) is refused ([data writer](06_data_writer.md#validation-and-permissions)). Failed or filtered writes can leave gaps in allocated IDs.

Overwrite keys identify existing rows to retire. An overwrite produces new data files plus deletion-vector rows with columns `__file__` and `__rowid__`. Reads apply the deletion vector to hide retired rows. A table's logical row-count estimate is:

```text
max(0, sum(resource.rows) - tombstone_rows)
```

This is the formula used by the metadata summary and the row-identity helper. It is based on metadata, not a fresh count of visible rows.

`rowid_high_watermark` is carried forward and raised to cover newly reserved ranges. It is also the floor for new row IDs: a write whose reserved range does not start above the mark of the snapshot it finds under the table lock gives the range up and reserves another; when that one does not start above the mark either the counter is behind it, and a range that reaches past the mark is reserved and its tail used, which leaves the counter above the mark (`DataWriter._reserve_rowids_above`, made of `reserve_rowids` alone). The deletion vector and every read know a row by its ID alone, so two rows with one ID are one row to a delete; a counter key that was lost, evicted, or restored from an older copy would otherwise hand out IDs the table's rows already have. A range can also be below the mark when another writer reserved later and committed first; it is given up the same way. A table whose snapshot has no watermark (written before the watermark existed) uses the recovery pass described in the next paragraph before assigning new IDs, and records the recovered mark with that insert. OData identity checks reject a missing or negative watermark and a live-row count larger than the watermark. This is a metadata consistency check; it does not scan all row IDs to prove uniqueness.

A snapshot that records no mark (it was written before the mark existed, or a delete has since recorded 0 for it) says nothing of the ids its rows have. A write that brings rows to such a table asks the table's files and its deletion vector for the greatest row id they hold, once (`DataWriter._greatest_rowid_held`), and numbers its rows above that; the mark it records covers them. The counter used to be believed as it was, and with the counter lost as well an append numbered its rows from 1 again.

Watermark recovery requires all referenced data and deletion-vector objects. Only the exact physical spelling `__rowid__` counts as identity. Legacy user columns that collide with system names are exposed with a numeric suffix. If the counter is reset during allocation, the writer checks the next returned range again before assigning IDs.

The snapshot's optional `tombstone_vouched` marker records whether the vector's file-name pairs are trusted. An absent or superseded marker makes reclamation verify the actual row IDs instead of dropping a file from a count alone.

Sources: [row allocation and mutations](../supertable/data_writer.py), [deletion-vector format](../supertable/processing.py), [identity checks](../supertable/odata/row_identity.py).

## Schema behavior

A snapshot's `schema` lists the columns a query may name. A query's columns are checked against it, and a column it does not list is refused ("Missing required column(s)"), whatever the files hold. The schema lists a column for as long as a file of the table holds it, whichever write came last, and takes it out when the last such file has left the table. Before this the schema was the frame of the last write: a write whose frame lacked a column that older files have made that column unreadable by name, while `SELECT *` still returned it, until a compaction or a write that happened to merge.

A write that brings rows records the columns of its frame first, system columns included, as the frame types them, and after them the columns the table's other files hold, as they were recorded. The type recorded for a column is therefore the one the last write that carried it gave it. The table's files need not agree about a column's type: the schema names the last write's, and a read gives the column a type that all the files can be read as ([query engine](09_query_engine.md)). A column the frame spells in another case of the letters A to Z than older files do is the same column, as it is to a read, and is listed once, as the frame spells it. The columns of a frame that brings no row are listed as well (they are what a read of a table without files shows) and leave with the next write that does not carry them, since no file holds them.

A delete-only write leaves the schema as it is. That is also so when it takes the last file of a column out of the table (a file whose every row is deleted leaves the table): the column then leaves the schema with the next write that brings rows, and a query that names it meanwhile is refused by the engine, which finds it in no file. A table emptied by a delete keeps its schema and is read as a relation of those columns without rows. (A delete that merges small files on its way records, as it did before, the columns of the files it wrote beside every column the schema listed; it takes none out.)

An explicit compaction records the columns of the files it wrote, typed as those files are, and after them the columns the schema had that a file of the table still holds, with the types they were recorded with: the files a compaction leaves alone are still the table's. A compaction that writes no file changes the schema only by what left the table (a file drained to nothing). The model made of the written files (`DataWriter._build_compact_model_df`) keeps the first type it meets for a column several of them have. When no footer of what was written can be read (Arrow reads none of a file with 128-bit whole numbers), that model is the schema before, put together again from the names of its types; it then says nothing of the files and is left out, so the columns keep the types they were recorded with (a name does not carry a timestamp's zone or a decimal's precision) and a column is still taken out when the statistics show it in no file.

The writer does not read the other files to know what they hold. A snapshot says of itself that its schema lists every column its files hold (`schema_of_files_at`, which is then the snapshot's own version) and whether it may also list a column that no file holds any more (`schema_may_list_more`: after a delete that took a file out, or a frame without rows). From that:

- A write that takes no file out of the table keeps every listed column. Nothing is asked; this is every append, and it costs the joining of two lists of names.
- A write or a compaction that takes files out (a merge, a drain, a file left without a live row), and a write after a delete that did, keeps a listed column when a file it wrote holds it. The footers of the written files say that, and they are in memory; for a table whose writes all bring its columns, nothing more is needed. A listed column that no written file holds is asked of the table's [statistics](#statistics-artifacts), which have a row for every column of every file they describe: it stays if a file that stays has it, and leaves otherwise (`schema_statistics_asked`, `schema_columns_left` in the write's counters).
- A snapshot that does not say that its schema lists what its files hold was written by a version from before the field, and its schema may be the last frame's. The statistics are then asked what the files hold. A column they show and no schema lists is read, name and type, from the footer of the smallest file that has it (`schema_columns_found`, `schema_footers_read`): the first such file always, further ones up to 16 files and 64 MiB in one write, since a footer is read with its file; what is left is learned by a later write. The snapshot that follows lists the column, so a table is put right once. A compaction does the same, and so does a write whose frame brings no row (which reads the statistics for it; no other write reads them for the schema).

A column is taken out of the schema only when the statistics describe every file of the table and show it in none. While a file has no statistics, or the artifact cannot be read, the schema keeps what it lists. A statistics row written before `exact_type` names a field inside a nested column by a dotted path and does not say which column it belongs to; such a row keeps every listed column it could belong to, and is taken to belong to a listed column it lies inside (so a column named like the dotted path of another column's field, in a file described the old way, is found only once its file is rewritten or read for another column). Rows that record an exact type tell the two apart. The two system columns are not in the statistics: they are kept while any file stays, and where a schema left by an older version lacks one (the frame of a write without rows has no `__rowid__`), the footer of the table's smallest file is read to see whether its files have it.

When compaction combines compatible files, it fills missing columns with nulls. It keeps incompatible physical layouts in separate files where a common type would change values. Native Parquet queries resolve the resulting files by column name. Older writers could coerce unlike columns during a merge, including converting integers to floats or nulls.

There is no primary-key constraint or incoming-batch uniqueness check in `DataWriter.write`. Multiple incoming rows with the same overwrite key can survive together. `newer_than` compares incoming values against existing matching data; it does not choose a single winner within the incoming batch.

Sources: [schema collection](../supertable/utils/helper.py), [schema union and overwrite matching](../supertable/processing.py), [write path](06_data_writer.md).

## Statistics artifacts

Statistics are extracted from Parquet row-group metadata. Each row identifies a data file, row group, and user column. The schema contains:

- Identity/type fields: `file_path`, `row_group_id`, `column_name`, `physical_type`, `logical_type`, and `exact_type` (the last column of the artifact).
- Bound pairs: `min_bigint`/`max_bigint`, `min_double`/`max_double`, `min_timestamp`/`max_timestamp`, `min_string`/`max_string`.
- Other metadata: `null_count`, `row_group_rows`, `compressed_bytes`, `stats_available`, `min_is_exact`, `max_is_exact`.

`__rowid__` and `__timestamp__` are excluded from this artifact. Unsupported or unavailable bounds cannot establish that a file is irrelevant. Write-overlap pruning and read-predicate pruning use the stored bounds conservatively. Updating statistics removes entries for sunset resources and adds entries for newly written files.

A stored bound is at or below every value of its row group (the minimum) or at or above (the maximum). `min_is_exact` and `max_is_exact` say whether it is also a value the column holds. It is not for a nanosecond timestamp that does not fall on a microsecond, which the artifact's microsecond columns hold rounded down (minimum) and up (maximum), and not for a text bound of 64 bytes or more, which the Parquet writer may have cut short. The flags are empty where there are no bounds. Bounds the artifact cannot hold give no range: a whole number outside the signed 64-bit range (an unsigned column can hold one), and a bound that is not a number. `null_count` is empty when the footer has no statistics for the column; it is not 0 then.

The upper bound of a text is said to be a value only where it is the lower bound as well: the Parquet writer moves the upper bound of a long text up to a text that can be short (the greatest of `'x' * 10 + '\U0010ffff' * 20` is recorded as `'xxxxxxxxxy'`), and the footer does not say that it did. The bounds of an Enum or a Categorical column are those of its categories, used by a row or not, and neither is said to be a value.

When the statistics file a snapshot names is gone or cannot be read, a write describes as many of the table's files again as one write may (256 files, 512 MiB) and records how many it left (`stats_files_not_described`); each write that finds that number goes on, also one that brings no file itself, until none is left. A table whose snapshot names no statistics at all lost nothing and is not read through by a write: a compaction that rewrites a file describes what the statistics lack.

`exact_type` says what the file's own schema says the column is, where the two type names do not: `INT32 INT(8,signed)` and `INT32 INT(16,unsigned)` are both `INT32` / `INT`, `INT64 TIMESTAMP(microseconds,utc)` and `INT64 TIMESTAMP(nanoseconds,local)` are both `INT64` / `TIMESTAMP`, `INT64 DECIMAL(10,2)` carries its precision and scale, and a fixed-length type its length. A field inside a nested column also says where it sits: `INT64 in ["s","a"]` is the field `a` of the struct `s`, while a column named `"s.a"` is `INT64`; a list's elements are step `0`, a map's keys `1` and its values `2`. The text is made from the numbers and names in the Parquet schema, so the same schema gives the same text whichever library wrote the file, and it is empty where a schema is not understood.

The column was added after 3.5.9. A row written before it holds nothing there, and a file described by such a row is read as before: it is taken to agree with the table's other files in what the two type names do not say. Nothing is migrated; a file gets its exact type when it is described again, which is when it is written. One thing is filled in for a file that stays: with `SUPERTABLE_DUCKDB_WRITE_PROBE` on, a keyed write asks the scan what the timestamp and DECIMAL key and version columns of its candidate files are where the statistics do not say, and puts the answer into the rows of those columns ([data writer](06_data_writer.md)). A library from before the column reads an artifact that has it (it asks for its own columns by name) and writes it on without the column, so the files it carries forward are again described as before.

When the artifact a snapshot names cannot be read, the next write reads the statistics of the files that stay in the table again from their footers, up to 256 files and 512 MiB in one write (a footer is read with its file). A compaction also looks for files the artifact has no row for and describes them, within the same bound. Files left over are described by later writes or compactions.

Source: [`STATS_SCHEMA`, extraction, and pruning](../supertable/processing.py).

## Versions and historical files

The Redis leaf document has its own version counter, separate from `snapshot_version`. The root has another counter. The current writer's commit script updates the leaf and root atomically after checking the table lock and the base leaf version. These counters describe different objects and should not be substituted for one another.

Snapshot predecessor links preserve a chain of table states. Removing a resource from the current snapshot does not delete its physical object. The normal write and compact paths retain those old files; they do not implement a general vacuum or a transactional rollback API. Deleting a SimpleTable removes its configured mirrors, native `tables/<simple_name>/` tree, and catalog entries under the table's deletion lock and storage claim. Deleting the containing SuperTable removes the entire `<organization>/<super_name>/` tree, including mirrors.

See [catalog publication](05_redis_catalog.md), [writer commit sequence](06_data_writer.md), and [known implementation gaps](TODO.md).

## Query planning objects

[`data_classes.py`](../supertable/data_classes.py) defines internal values used between parsing, estimation, and execution:

| Type | Fields / use |
| --- | --- |
| `TableDefinition` | SuperTable, SimpleTable, SQL alias, referenced columns. |
| `SuperSnapshot` | Table identity, leaf version, resolved file paths, referenced columns. |
| `Reflection` | Storage type, estimated bytes, file count, snapshots, freshness, RBAC and tombstone view mappings. |
| `RbacViewDef` | Allowed columns, excluded columns, and SQL row predicate. |
| `TombstoneDef` | Resolved deletion-vector paths, stable cache key, and stable part keys. |
| `PredInterval` | Typed lower/upper predicate bounds and inclusivity. |

These objects carry a query's resolved inputs; they are not the stored table snapshot format.

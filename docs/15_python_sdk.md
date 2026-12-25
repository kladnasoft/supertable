# Python SDK

This guide uses the public Python classes in the current source tree. It assumes Redis is reachable and the configured storage backend is available. The examples use a dedicated `acme/warehouse` namespace and the `superadmin` role created during SuperTable initialization.

Sources: [package exports](../supertable/__init__.py), [project metadata](../pyproject.toml).

## Install and configure

Python 3.10 or newer is declared by the package. From the repository directory:

```bash
python -m pip install -e .
```

Cloud extras are `s3`, `minio`, `azure`, `gcp`, `all-cloud`, and `all`; for example, `python -m pip install -e '.[s3]'`. The extra `demo` adds what the webshop demo needs. The base dependencies include PyArrow, Polars, DuckDB, Redis, and SQLGlot. See [configuration](02_configuration.md) and [storage](04_storage.md) for backend options.

Set environment variables before importing the package:

```bash
export SUPERTABLE_HOME=/tmp/supertable-sdk-example
export STORAGE_TYPE=LOCAL
export SUPERTABLE_REDIS_HOST=localhost
export SUPERTABLE_REDIS_PORT=6379
export SUPERTABLE_REDIS_DB=0
```

Settings are loaded into a process-wide object. Importing the home-directory module, including through normal package imports, creates/resolves the application home and changes the process working directory to it. Use absolute paths when your application must retain a reference to its original directory. Local storage still requires Redis for metadata and locks.

`pyproject.toml`, `setup.py` and `supertable.__version__` identify this source as `4.0.1`. Use the checked-out APIs as the reference for this guide.

## Create and write a table

```python
import pyarrow as pa
from supertable import SuperTable, DataWriter, DataReader, engine
from supertable.data_reader import Status

organization = "acme"
super_name = "warehouse"
role_name = "superadmin"

super_table = SuperTable(super_name=super_name, organization=organization)
writer = DataWriter(super_name=super_name, organization=organization)

columns, rows, inserted, deleted = writer.write(
    role_name=role_name,
    simple_name="orders",
    data=pa.table({"order_id": [1, 2], "amount": [12.5, 18.0]}),
    overwrite_columns=["order_id"],
)
print({"columns": columns, "inserted": inserted, "deleted": deleted})

reader = DataReader(
    super_name=super_name,
    organization=organization,
    query="SELECT order_id, amount FROM orders ORDER BY order_id",
)
frame, status, message = reader.execute(role_name=role_name, engine=engine.DUCKDB)
if status is not Status.OK:
    raise RuntimeError(message)
print(frame)
```

`write` takes Arrow input and returns `(incoming_column_count, inserted_rows, inserted_rows, deleted_rows)`. This is not the final table row count. Reads return a Polars DataFrame, a `Status` enum, and an optional message. Some authorization, parsing, or catalog errors can raise before the reader's execution exception handler, so callers must also handle exceptions.

`overwrite_columns=[]` appends. A nonempty list replaces existing matches through tombstones. It does not enforce uniqueness within the incoming batch. For conditional replacement, delete-only calls, configuration, and compaction, see [data writer](06_data_writer.md).

A write that must be safe to repeat after a crash or a lost connection takes an operation ID. Prepare it, keep it with the job's input, and give the same ID to every attempt: a repeated write returns the first one's result and publishes nothing more.

```python
operation_id = writer.prepare_operation(role_name, "orders", ttl_seconds=86_400)
for attempt in range(2):
    result = writer.write(
        role_name=role_name,
        simple_name="orders",
        data=pa.table({"order_id": [2], "amount": [19.0]}),
        overwrite_columns=["order_id"],
        operation_id=operation_id,
    )
print(result, writer.get_operation_receipt(role_name, "orders", operation_id)["state"])
```

When a write or a compaction raises, `supertable.commit_outcome(error)` says whether it was published: `CommitOutcome.PUBLISHED`, `NOT_PUBLISHED` or `UNKNOWN`. See [recoverable operations](06_data_writer.md#recoverable-operations) and [what a failed commit means](06_data_writer.md#what-a-failed-commit-means).

## Stream Arrow batches

```python
reader = DataReader(
    super_name=super_name,
    organization=organization,
    query="SELECT order_id, amount FROM orders ORDER BY order_id",
)
handle = reader.stream(
    role_name=role_name,
    engine=engine.DUCKDB,
    batch_rows=10_000,
)
try:
    for batch in handle.batches():
        print(batch.num_rows)
finally:
    handle.close()
```

Close a handle even if iteration ends early. The handle releases its query resources and triggers its completion callback on close. Normal reads hide `__rowid__` and `__timestamp__`; DuckDB streaming with `expose_rowid=True` can expose the row ID, subject to the role's allowed-column view, and with `with_id_only=True` leaves out the rows that have none.

Use `engine.DUCKDB` for these examples. `engine.AUTO` can select a registered Spark cluster for sufficiently large estimates; see [query engines](09_query_engine.md). `DataReader` instances hold mutable execution/stream state; create a separate reader for independent queries.

## Return JSON-friendly rows

```python
from supertable.data_reader import query_sql

query_info = {}
column_names, result_rows, column_metadata = query_sql(
    organization=organization,
    super_name=super_name,
    sql="SELECT order_id, amount FROM orders",
    limit=100,
    engine=engine.DUCKDB,
    role_name=role_name,
    out=query_info,
)
```

`query_sql` returns names, lists of row values, and dictionaries containing `name`, `type`, and `nullable`. It represents NaN and infinities recursively as `{"$number": "nan"}`, `{"$number": "+inf"}`, and `{"$number": "-inf"}` while leaving null as `None`. It can populate `query_id`, `query_hash`, `requested_engine`, `actual_engine`, and `selected_engine` in `out`. This is not a guarantee that every other value is directly serializable by the standard JSON encoder; datetime and other typed values can remain.

For SELECT queries the helper passes `limit` as the reader's `row_cap` on its Arrow stream. A query without a limit receives one, a larger existing `LIMIT` is reduced, and a smaller one is preserved. It does not append SQL text or rely on a trailing-limit pattern. `EXPLAIN` and `SHOW STATS` receive no cap. See [reader helper behavior](10_data_reader.md).

## Inspect metadata and snapshots

```python
from supertable import MetaReader, SimpleTable, list_tables

meta = MetaReader(super_name=super_name, organization=organization)
visible_tables = meta.get_tables(role_name=role_name)
schema = meta.get_table_schema(table_name="orders", role_name=role_name)
table_stats = meta.get_table_stats(table_name="orders", role_name=role_name)
summary = meta.get_super_meta(role_name=role_name)

same_tables = list_tables(
    organization=organization,
    super_name=super_name,
    role_name=role_name,
)
table = SimpleTable(super_table, "orders", create_if_missing=False)
snapshot, snapshot_path = table.get_simple_table_snapshot()
```

`MetaReader` requires an existing SuperTable. Metadata methods require `META` access. Table listing filters out tables without a matching grant; aggregate schema/statistics and `get_super_meta` require a `"*"` table grant. Metadata methods do not apply READ row/column filters: a role that may read two columns of a table sees the names, the types and the counts of all of them. The aggregates and the summary leave out the tables the role is denied, and a denied table asked for by name raises `PermissionError`. For a table that does not exist `get_table_schema` returns `[{}]` and `get_table_stats` returns `[]`. `get_table_schema` returns a one-element list containing a name-to-type mapping. Passing the SuperTable name in place of `table_name` requests the aggregate schema or statistics. `get_table_stats` returns snapshot information with `previous_snapshot`, `schema`, and `location` removed, and adds each table's `cols_count`.

`get_odata_table_schema(table_name, role_name)` is the keyed schema dataisland-core's OData service reads for `$metadata` and every page, keying each entity on `__rowid__`. It returns the same one-element list only for one table whose snapshot proves its rowids usable as keys (`verify_stable_identity`: a `rowid_high_watermark`, no more live rows than ids reserved, and an id in every row) and whose schema carries `__rowid__`, and only when the role's policy covers the table and grants `__rowid__`. The mapping holds the columns that policy lets the role read, include minus exclude, without `__*__` system columns; the policy is read as the SQL read path reads it, `columns` None being every column and `exclude_columns` None excluding none. The aggregate, a denied, missing or linked-share table, an unproven snapshot, a role without the `__rowid__` grant, a policy holding a column list of another shape, and a schema whose columns differ only in case give `None`; an unknown or disabled role, or one without META, raises `PermissionError`. It reads the leaf once and resolves the role once per `MetaReader`. For data files that a release without the `without_row_id` entry wrote it also reads their footers, once in a process; a file that cannot be read gives `None` and a warning in the log. A table with rows that have no row ID is keyed after every row of it is deleted (a delete without key columns) and written again; a compaction gives rows no IDs. `SUPERTABLE_ODATA_ALLOW_ROWS_WITHOUT_ID=true` keys such a table meanwhile, with those rows missing from its feed: from every page, count and sum that `query_odata_sql_stream` reads.

`get_super_meta` returns a `{"super": ...}` wrapper with totals and per-table summaries. A table's `cols_count`, the same number `get_table_stats` reports, is the count of distinct column names its resources list, or, when they record only a column count, the largest one. A table without files counts the columns its `schema` declares, as a `{name: type}` object or a list of `{"name": ...}` items, the shapes the reader takes. An empty write to a table without files publishes such a version, and so does dataisland-core's rollback to version 0, which keeps the columns of the version it replaces. A table with neither has 0. Its row totals subtract tombstones, and its byte totals sum the current resource list's physical file sizes, including bytes occupied by tombstoned rows until compaction. Neither measures actual query I/O. The summary is cached for each role; the cache checks the root version, the role's policy and its configured TTL.

`get_simple_table_snapshot` is a low-level storage/catalog method without a role argument. It returns the embedded leaf payload when usable and otherwise reads the snapshot JSON. A historical chain can be traversed by reading each `previous_snapshot` path through `super_table.read_simple_table_snapshot(path)`. The high-level reader has no snapshot-version/as-of parameter.

Sources: [metadata API](../supertable/meta_reader.py), [snapshot API](../supertable/simple_table.py).

## Manage roles and users

```python
from supertable import RoleManager, UserManager

roles = RoleManager(
    super_name=super_name,
    organization=organization,
    actor_role_name="superadmin",
)
role_id = roles.create_role({
    "role_name": "order_reader",
    "role": "reader",
    "tables": {
        "orders": {"columns": ["order_id", "amount"], "filters": ["*"]}
    },
})
users = UserManager(
    super_name=super_name,
    organization=organization,
    actor_role_name="superadmin",
)
user_id = users.create_user({"username": "analyst", "roles": [role_id]})
```

Manager mutations require `actor_role_name` with the `RBAC` permission. User role assignments contain role IDs, while read/write calls accept a role name. The SDK does not authenticate a caller merely because it was given a user ID or `role_name`; an application must select the authorized role. See [RBAC](11_rbac.md) for permissions, filters, tokens, and the boundaries of low-level access.

## Stage input

```python
from supertable import Staging

stage = Staging(
    organization=organization,
    super_name=super_name,
    staging_name="incoming",
)
filename = stage.save_as_parquet(
    role_name=role_name,
    arrow_table=pa.table({"order_id": [3], "amount": [9.0]}),
    base_file_name="orders.parquet",
)
```

This writes a staged file and updates its index. It does not publish table data. `SuperPipe` manages Redis pipe definitions; this package contains no worker that consumes those definitions and ingests the files. See [ingestion and result jobs](07_ingestion.md).

## Quality rules

```python
from supertable import RedisCatalog
from supertable.quality.config import DQConfig

quality = DQConfig(
    RedisCatalog().r,
    organization,
    super_name,
    actor_role_name="superadmin",
)
rule = quality.create_rule({
    "table_name": "orders",
    "rule_type": "column_min",
    "column_name": "amount",
    "threshold": 0,
})
```

Creating, updating, or deleting rules requires `WRITE` authority on the target table and records the acting role for later execution: the rule runs as the role that registered it. Replacing a rule by its `rule_id` takes `WRITE` on that rule's table as well. Rule creation stores metadata; it does not immediately run the query. The scheduler must be explicitly started and configured as described in [monitoring and quality](14_monitoring.md).

The checker builds SQL for `column_min`, `column_max`, `null_rate_max`, `row_count_min`, `distinct_in`, and `custom_sql`. The first four need a numeric `threshold`: `column_min` and `column_max` count the rows beyond it, and `null_rate_max` and `row_count_min` compare an aggregate with it. `distinct_in` needs a list of allowed values in `expected_values`. `custom_sql` evaluates the first value of the first returned row against an optional maximum threshold. An unknown rule type, a threshold rule without a number and a `distinct_in` rule without values produce no SQL and are not run. A successful metadata write does not validate that a rule's SQL will execute successfully.

Sources: [quality configuration](../supertable/quality/config.py), [rule SQL and evaluation](../supertable/quality/checker.py).

## Export, compact, and delete

| Call | Behavior |
| --- | --- |
| `writer.configure_table(role_name, "orders", ...)` | Set positive per-table compaction limits. |
| `writer.compact(role_name, "orders", small_only=True)` | Remove the rows the deletion vector names from the files that hold them, and rewrite selected resources, under the table lock. Takes an `operation_id` prepared with `operation="compact"`. |
| `table.export_to(target_dir, compression_level=3, small_only=False)` | Write compacted Parquet to a target directory and return `files`, `files_written`, `total_rows`, `total_bytes`. |
| `table.delete(role_name)` | Require `WRITE`, wait for the table lock (`TimeoutError` after 60 seconds), remove the table's mirrors, its storage tree, then its catalog metadata. |
| `super_table.delete(role_name)` | Require `CONTROL` for `*`, remove the SuperTable storage tree, then its catalog metadata. |
| `SimpleTable.resume_delete(super_table, "orders", role_name)` | Finish a table deletion that was interrupted; does nothing when none is pending. |

Export does not publish a table snapshot, and its method has no authorization parameter: check the caller before you call it. The copy holds the live rows. A deletion-vector part or a data file that cannot be read makes the export raise, and what it wrote until then is no complete copy. A linked share is refused with `PermissionError`; see [RBAC](11_rbac.md#7-boundaries-to-account-for-in-applications).

Deletion removes storage before catalog metadata, so a failure can leave it half done. Until it is finished, a write to the table (to any table, when a lake is being deleted) is refused with `DeletionInProgressError`; a read is still answered while the files it needs are there. Finish a table with `resume_delete` and a lake by calling `super_table.delete` again. `DeletionInProgressError` from `delete` itself means that other storage work on the table, such as a mirror step, is still going on: try again later.

## Import reference

The package root exports `SuperTable`, `SimpleTable`, `DataWriter`, `DataReader`, `engine`, `MetaReader`, `list_supers`, `list_tables`, `Staging`, `SuperPipe`, `RedisCatalog`, `RoleManager` and `UserManager`. `Status` and `query_sql` must be imported from `supertable.data_reader`.

It exports these errors too:

| Error | Raised when |
| --- | --- |
| `SuperTableNotFoundError`, `TableNotFoundError` | The lake or the table does not exist. Both are a `SupertableLookupError`. |
| `LockLostError`, `SnapshotSupersededError` | The writer lost the table lock, or another writer published first. Nothing was published; the write can be repeated. |
| `CommitOutcomeUnknownError` | The commit was sent and its outcome could not be established. Look at the table before you write the rows again. |
| `OperationReceiptError` | An operation ID is unknown, expired, or was used for another write. |
| `DeletionInProgressError` | A deletion of the table or the lake is under way or was interrupted. |
| `RowsWithoutRowIdError` | A delete or an upsert matched rows that have no row ID. Nothing was written. |
| `RowIdCounterUnstableError` | No row IDs above those in the table could be reserved. |

`CommitOutcome` and `commit_outcome` belong to them. See [data writer](06_data_writer.md#what-a-failed-commit-means) for what to do after each.

The root lazily resolves `query_odata_sql_stream` and `query_sql_policy_fingerprint` through `supertable.odata`. These helpers prepare query streams and policy metadata; they do not create an HTTP server. Their requirements and engine limitations are described in [data reader](10_data_reader.md).

# Ingestion, staging, and result streaming

The ingestion building blocks are direct table writes, Parquet staging, and Redis pipe definitions. The current package does not include a worker that executes pipe definitions or automatically transfers staged files into tables. The `streaming` package runs SQL queries and stores their results in Arrow chunks.

Implementation: [staging_area.py](../supertable/staging_area.py), [super_pipe.py](../supertable/super_pipe.py), [streaming/jobs.py](../supertable/streaming/jobs.py), and [streaming/runner.py](../supertable/streaming/runner.py).

## 1. Write directly to a table

Use `DataWriter.write(role_name, simple_name, data, overwrite_columns, compression_level=1, newer_than=None, delete_only=False, lineage=None)` to publish data immediately. Staging is optional. Writes return `(column_count, row_count, inserted, deleted)`; overwrite keys and deletion behavior are described in [writing data](06_data_writer.md).

```python
import pyarrow as pa
from supertable import DataWriter, SuperTable

lake = SuperTable(super_name="warehouse", organization="acme")
writer = DataWriter(super_name="warehouse", organization="acme")
writer.write(
    role_name="superadmin",
    simple_name="orders",
    data=pa.table({"order_id": [1, 2], "amount": [12.5, 30.0]}),
    overwrite_columns=["order_id"],
)
```

Use an existing role with write access to the target table. The examples use the built-in `superadmin` role for a locally administered lake.

## 2. Create or open staging

```python
from supertable import Staging

stages = Staging(organization="acme", super_name="warehouse")
stage = stages.open("incoming_orders")
filename = stage.save_as_parquet(
    role_name="superadmin",
    arrow_table=pa.table({"order_id": [3], "amount": [8.0]}),
    base_file_name="orders.parquet",
)
print(stage.list_files(role_name="superadmin"))
print(stages.get_directory_structure(role_name="superadmin"))
```

The constructor is keyword-only:

```text
Staging(*, organization, super_name=None, super_table=None, staging_name=None)
```

Provide a name or a `SuperTable` object. The root must already exist in Redis. Omitting `staging_name` creates a manager; call `open(name)` before saving, listing, or deleting files. Opening a named stage initializes its directory, Redis metadata, and index if absent.

The storage layout is relative to the configured storage backend:

```text
acme/warehouse/staging/
  incoming_orders/
    orders_<time_ns>.parquet
    _uploads/<time_ns>.json
  incoming_orders_files.json
```

`save_as_parquet` returns a filename, not a full path. It accepts `source="upload"`, `duration_ms=0`, `pipe_name=""`, and `pipe_id=""`. The JSON index records filename, nanosecond write time, row count, source, rounded duration, pipe metadata, and `status="ok"`. It is the source for `list_files`, together with the records under `_uploads`.

Every upload writes the index again, and one that is held up for longer than its lease writes it without the uploads made meanwhile: object storage has no way here to refuse that. So each upload also writes a record of its own, which holds its line of the index, before `save_as_parquet` returns. `list_files` and `get_directory_structure` list the folder of the records and add the uploads the index lacks and whose file is there, in the order of their write times; the next upload puts them back into the index, and removes up to 100 records of files that are gone. A program that reads `<stage>_files.json` itself sees such an upload again after that. A data file that has no record and no line in the index was never acknowledged, and is not listed. Uploads made by a release without these records are protected only by the lease.

Saving and deleting require write access on `table_name="*"`; listing files and directory structure require metadata access on `"*"`. A host that shows the rows of a staged file asks `check_read_access(..., table_name="*", require_unfiltered=True)` first: a staged file does not say which table its rows belong to, so only a role that sees every table whole passes. A host that knows the table names it instead. Stage initialization itself has no role parameter. Initialization, saving, and deletion use the shared Redis heartbeat locker with a 30-second renewable lease and token-checked release. Ownership is checked before upload, before index replacement, and after publication; local atomic writes also check through the storage mutation hook. A busy stage raises `RuntimeError`, and a writer that loses the lease raises `LockLostError`. An upload that ends in an error after it began to write the index writes the index once more, under a new lease, with the uploads of the others and without its own file; if it cannot, it logs a warning.

`stage.delete(role_name=...)` deletes the stage directory, its index, and staging metadata, including pipe subkeys. It does not delete destination tables.

## 3. Store a pipe definition

```python
from supertable import SuperPipe

pipes = SuperPipe(
    organization="acme",
    super_name="warehouse",
    staging_name="incoming_orders",
)
reference = pipes.create(
    role_name="superadmin",
    pipe_name="load_orders",
    simple_name="orders",
    user_hash="loader_identity",
    overwrite_columns=["order_id"],
    enabled=True,
)
print(reference)
print(pipes.read("load_orders", role_name="superadmin"))
pipes.set_enabled("load_orders", False, role_name="superadmin")
```

Construction requires the stage's Redis metadata to exist. `create` stores `staging_name`, `pipe_name`, `user_hash`, `simple_name`, `overwrite_columns`, `transformation=[]`, `updated_at_ns`, and `enabled`. It returns `redis://<organization>/<super_name>/<staging_name>/<pipe_name>` as an identifier.

Creation checks write access for both the new destination and any destination already associated with that pipe name. Changing `enabled` and deleting check write access for the stored destination; reading checks metadata access. Missing destination metadata falls back to `"*"`. Pipe mutations share the stage lock key with staging, using the same heartbeat locker with a 10-second renewable lease and ownership checks before mutation and publication.

`create` rejects another pipe with the same destination and an equal overwrite-column configuration. The comparison uses the supplied value before storing `None` as `[]`, so omitted and empty overwrite lists are not handled consistently by this duplicate check. Creating the same pipe name updates its definition. `delete(pipe_name, role_name)` returns a boolean; `read` and `set_enabled` raise `FileNotFoundError` for a missing pipe.

These methods manage definitions only. `enabled=True` does not start execution; no transformation execution, file acknowledgement, retry queue, or staged-file ingestion worker is implemented in this package.

## 4. Stream SQL results through stored jobs

The job runner executes `DataReader.stream` using the recorded role and writes Arrow IPC streams to storage. It is useful when consuming query results in batches across a process boundary.

```python
from supertable.streaming.jobs import JobStore
from supertable.streaming.runner import iter_job_batches, submit_and_run

store = JobStore()
job = submit_and_run(
    organization="acme",
    super_name="warehouse",
    sql="SELECT order_id, amount FROM warehouse.orders",
    role_name="superadmin",
    deadline_sec=300,
    store=store,
)
for batch in iter_job_batches("acme", job.job_id, store=store, timeout=300):
    print(batch.to_pydict())

finished = store.get("acme", job.job_id)
print(finished.state if finished else "metadata expired")
```

`submit_and_run(..., background=True, deadline_sec=None, batch_rows=0, fullscan=False, store=None)` creates Redis metadata and starts a daemon thread. With `background=False`, execution completes before returning. `JobStore.create` creates metadata without starting execution; `run_job(rec, store=None, storage=None, poll_every_batches=4, on_chunk=None)` runs a record explicitly. There is no distributed work queue or automatic ownership takeover.

Job states are `pending`, `running`, `done`, `failed`, `cancelled`, and `expired`. Metadata includes the SQL, role, owner, deadline, accumulated row/chunk/byte counts, acknowledgement count, and serialized Arrow schema encoded as hex in `schema_json`. Chunk references contain `index`, `path`, `rows`, and `bytes`. Chunk paths are:

```text
<organization>/_query_jobs/<job_id>/chunk-000000.arrow
```

| Setting | Default | Effect |
| --- | --- | --- |
| `SUPERTABLE_STREAM_BATCH_ROWS` | `65536` | Default engine batch size when `batch_rows=0`. |
| `SUPERTABLE_STREAM_CHUNK_BYTES` | `33554432` | Flush when accumulated Arrow batch memory reaches this target; one batch may overshoot. |
| `SUPERTABLE_STREAM_MAX_AHEAD_CHUNKS` | `0` | Producer waits for acknowledgements when nonzero; zero disables this limit. |
| `SUPERTABLE_STREAM_MAX_SPILL_BYTES` | `0` | Stops production after the configured spill threshold is exceeded; zero disables the check. |
| `SUPERTABLE_STREAM_DEADLINE_SEC` | `3600` | Default execution deadline; explicit `deadline_sec=0` removes it. |
| `SUPERTABLE_STREAM_JOB_TTL_SEC` | `3600` | Redis job-record expiration, refreshed by updates and by the process that runs the job while it is queued or running; the chunk index and how the job ended persist until successful cleanup. |
| `SUPERTABLE_STREAM_ALLOW_PARTIAL` | `false` | `true` lets `iter_job_batches` end without an error on a cancelled, expired or lost job, as releases before this one did. |

`iter_job_batches(organization, job_id, ..., follow=True, poll_interval=0.1, timeout=None, acknowledge=True, allow_partial=None)` reads from chunk zero, polls for new chunks, and acknowledges each fully consumed chunk. `follow=False` reads available chunks and returns when caught up. The timeout is measured from iterator start, not reset after each chunk, and is checked while waiting without available chunks. Transient Redis errors have a bounded retry helper.

`store.cancel(organization, job_id)` sets a Redis cancellation flag. The runner checks deadlines while processing batches and also starts a one-second watcher that cancels the engine handle. Deadline and spill-limit cancellation set `expired`; explicit cancellation sets `cancelled`. Unflushed pending batches are discarded on cancellation. A process that shuts down marks its queued and running jobs `failed` with the error `process is shutting down`.

An iteration that ends without an error has read the whole result. Otherwise the iterator raises `supertable.streaming.JobIncomplete`, a `RuntimeError`, after delivering the published chunks: the job failed, was cancelled or expired, or its record is gone because the process that ran it stopped or the job was deleted. After a crash that takes up to `SUPERTABLE_STREAM_JOB_TTL_SEC`, the time the record lives without being renewed; pass `timeout` to wait for less. `allow_partial=True` accepts the part a cancelled, expired or lost job left; a failed job raises even so. `follow=False` on a job that still runs returns what there is so far.

The spill cap is checked after threshold-triggered flushes, not after the final remainder flush, and is not a strict storage quota. Acknowledgements advance a count; they do not delete chunks. Redis expiration of the job document does not delete object-storage data. Chunk references persist as the cleanup inventory. `store.delete(organization, job_id, storage=...)` and `reap` delete objects before metadata, preserve that inventory after failures, and accept already-missing objects on retry.

The low-level job store and chunk iterator do not perform role checks themselves. Query execution delegates access control to `DataReader`; applications exposing job lookup, cancellation, deletion, or chunk access must restrict those operations to the appropriate users. The module's `shutdown(timeout=5.0)` cancels tracked local jobs and is registered with `atexit`.

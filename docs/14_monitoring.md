# Monitoring and quality scheduling

Monitoring publishes operational metrics to daily Redis lists. The package includes readers and drain helpers for these lists, but no scheduled process that archives them into tables. Data-quality scheduling is a separate, explicitly started background thread.

Implementation: [monitoring_writer.py](../supertable/monitoring_writer.py), [monitoring/partitions.py](../supertable/monitoring/partitions.py), [plan_extender.py](../supertable/plan_extender.py), and [quality/scheduler.py](../supertable/quality/scheduler.py).

## 1. Emit a metric

```python
from supertable.monitoring_writer import MonitoringWriter

with MonitoringWriter(organization="acme", monitor_type="writes") as monitor:
    monitor.log_metric({
        "super_name": "warehouse",
        "table_name": "orders",
        "incoming_rows": 100,
        "duration": 0.25,
    })
    monitor.request_flush(timeout_s=2.0)
```

The constructor is keyword-only: `MonitoringWriter(*, organization, monitor_type="plans", redis_connector=None)`. `write(payload)` and `enqueue(payload)` alias `log_metric(payload)`. `get_monitoring_logger` exposes the underlying cached logger with the same arguments.

Supported metric types are `plans`, `writes`, `mcp`, `odata`, `errors`, `locks`, and `compact`. These names are validated by Redis key construction; an unsupported type can fail during asynchronous shipping. Use a supported value when creating the writer.

When missing, the logger adds `recorded_at=time.time()` and `instance_id="<hostname>:<pid>"`. Existing values are preserved. Built-in emitters provide ISO UTC timestamp strings, so `recorded_at` does not have one enforced type for all producers. Payloads must be JSON-serializable.

## 2. Queue and lifetime behavior

`SUPERTABLE_MONITORING_ENABLED=true` by default. When false, the factory returns `NullMonitoringLogger`, whose `log_metric` only increments `total_received` and does not ship the payload. `SUPERTABLE_MONITOR_CACHE_MAX=256` limits cached loggers, keyed by organization and metric type. Reusing a cache key reuses the first logger and its Redis connector and marks it most recently used. Cache eviction removes the least-recently-used entry, requests a two-second flush, and then signals its worker to stop.

An active logger has a daemon worker and a queue of 10,000 payloads. `log_metric` enqueues without blocking; a full queue drops the new metric. The worker sends batches of up to 200 and gathers additional items for up to 50 ms. It attempts a Redis pipeline first, then attempts individual sends if the pipeline raises. Every enqueue receives a private `_monitor_id`. The script that appends a record also notes this ID, so ambiguous or partial retries do not append duplicates. The private ID is removed from the JSON payload. Failed individual sends are dropped, and so is what is left of a batch 30 minutes after its first attempt.

If no Redis connector is available, shipping falls back to a debug log and counts the metric as processed. `total_processed` therefore does not always mean Redis persistence. Queue statistics are available through `queue_stats`, guarded by `queue_stats_lock`: `total_received`, `total_processed`, `total_dropped`, and `current_size`. `current_batch` exposes the batch being shipped.

`request_flush(timeout_s=2.0)` drains at most one batch under the shipping lock. Waiting for the lock is bounded by the timeout; Redis I/O is separately bounded by `SUPERTABLE_REDIS_TIMEOUT`. Context-manager exit also attempts one batch; it does not stop the cached worker or guarantee an empty queue. Metric delivery does not determine whether a table operation succeeds.

## 3. Built-in metrics and recursion guards

`DataWriter.write` emits a `writes` metric after releasing its table lock. Payloads include table and role identity, overwrite options, incoming rows/columns, inserted/deleted counts, resource changes, lineage, total duration, and detailed timings and counters. `DataWriter.compact` similarly emits `compact` metrics including file counts and removed tombstone rows. Monitoring failures are caught and logged.

Execution-plan extension emits `plans` metrics with query ID/hash, its SQL (at most 64,000 characters, or what `SUPERTABLE_MONITOR_SQL_MAX_CHARS` says; without its literals, unless `SUPERTABLE_MONITOR_SQL_RAW` names the organization; see [configuration](02_configuration.md#environment-variables-outside-the-registry)), role, source type, engine, status/message, result shape, timings, profile summary, and query profile. The engine is the last one tried, also of a read that failed. A stream is recorded when it is closed: as failed when it broke off under way, and otherwise as `ok` with the message `streamed`, or `cancelled` when `cancel()`, or `close()` from another thread, ended a fetch of it. A read that a deadline ends under a fetch has failed. The message of a failed read is the engine's text, without credentials, only for a role that reads every table whole, of the reader's own lake and of each other lake the query names. The role is taken as it was when the read was let in. The text can quote a value of the table (`Could not convert string '…' to INT32`), so for any other role the message is a sentence that says what kind of failure it was: the statement, memory, the data files, or `Query execution failed`. A text the caller gave `cancel()` is kept. The caller of the read is told the engine's text either way. The timings, the profile summary and the query profile are JSON strings within the metric, each of at most 16,000 characters and always valid JSON. What is longer is made shorter before it is written: long lines of a text, long lists and large objects are cut, then the fields of a plan's operators other than name, timing, cardinality and children are left out, then the lowest operators. A text or list that was cut ends with `…<truncated>`, an object has `"truncated": true`, and so has the whole. The values are redacted before that. The code also removes the temporary local plan JSON after extending the plan. SQL in these monitoring records is not passed through the audit encryption helper.

The sink mapping is:

| Metric type | Intended sink table |
| --- | --- |
| `plans` | `__reads__` |
| `writes` | `__writes__` |
| `mcp` | `__mcp__` |
| `compact` | `__compact__` |

This mapping does not create or populate those tables. `MONITORING_SINK_TABLES` additionally contains the legacy `__plans__` name. Writes and compaction targeting any name in that set skip their operational metric. Query-plan extension skips metrics if any comma-separated name in `original_table` matches a sink. The check uses those exact names, not a blanket exclusion of every internal table. These guards prevent metrics from generating additional metrics when a caller persists or queries monitoring data.

## 4. Daily Redis partitions

With prefix `supertable`, the list key is:

```text
supertable:<organization>:monitor:<type>:doc:YYYY-MM-DD
```

The date is UTC shipping time, not the event's `recorded_at` field. Each batch appends JSON records through an idempotency script and sets absolute expiration to midnight UTC on the partition date plus seven days. The IDs of the last pushes are one sorted set per type and day, `monitor:<type>:dedup:<date>`, outside partition-listing patterns. It is scored with the time of the Redis server and keeps the IDs of one hour, about 120 bytes each, and expires an hour after the last push, so the number of keys does not grow with the number of records. Repeated writes do not extend a partition's lifetime beyond that date-based expiration. The seven-day lifetime is a module constant.

```python
from supertable import RedisCatalog
from supertable.monitoring import list_drainable_partitions, read_recent

catalog = RedisCatalog()
recent = read_recent(
    catalog,
    organization="acme",
    monitor_type="writes",
    limit=100,
    max_days_back=7,
)
closed_days = list_drainable_partitions(catalog, organization="acme")
```

`read_recent` is nondestructive and returns newest appended records first, visiting today and then older days. Ordering is based on list position and partition date, not payload timestamps. `limit` is capped at 1,000,000; `max_days_back` is clamped to 1–90. Nonpositive limits return an empty list. Malformed JSON and non-object entries raise `ValueError` rather than silently omitting data. A day Redis does not answer for is passed over with a warning in the log, so the result can lack a day.

`list_drainable_partitions(catalog, *, organization, monitor_type=None)` returns sorted `MonitorPartition(organization, monitor_type, date)` records for existing date partitions strictly older than today. It does not return the current UTC day, future dates, or `:_drain` keys. An empty organization, invalid type, missing Redis client, or scan failure returns an empty list.

## 5. Drain a completed partition

`drain_partition(catalog, *, organization, monitor_type, date)` attempts `RENAMENX` from the daily list to the same key with `:_drain` appended and reads that drain list in full. By default it retains the handle after returning records. Persist them, then call `acknowledge_monitoring_drain(...)` to delete the handle. The IDs of that date's last pushes stay until they expire, so a push repeated after the drain is still recognized. `acknowledge=True` deletes the handle at once, for callers that accept to lose the records when they stop before storing them. Releases before 4.0.0 always did that: a drain job written for them has to call `acknowledge_monitoring_drain` now, or pass `acknowledge=True`. Without either, each call returns the same records again, and the handle keeps them until the partition's date-based expiration.

A malformed entry raises `ValueError` and leaves the handle; older releases passed over it. When Redis does not answer, the Redis error is raised and the records stay where they are: do not acknowledge then, and call again. Releases before 4.0.0 logged a warning and returned an empty list. An empty list now says that the day holds no record; there is nothing to acknowledge.

When a handle is there from an earlier run, it is what the call reads. The daily list stays where it is and is taken by the call after the acknowledgment.

For a bounded in-memory read, use:

```python
from supertable.monitoring import iter_partition_chunks

for rows in iter_partition_chunks(
    catalog,
    organization="acme",
    monitor_type="writes",
    date=completed_utc_date,
    chunk_size=10_000,
):
    persist_rows(rows)
```

`completed_utc_date` is a selected past `YYYY-MM-DD` date; `persist_rows` is the caller's durable sink. `chunk_size` defaults to 10,000 and is clamped to 1–1,000,000. The iterator reads slices of a renamed list and deletes the handle only after full iteration. Closing it early or encountering a read failure leaves the handle for a retry, which starts at the beginning and can redeliver earlier chunks. A read failure raises the Redis error, and a handle that expires or is acknowledged by another run in the middle raises `RuntimeError`; before 4.0.0 the loop ended there as if every record had been read.

Neither drain function validates that its supplied date is complete. The whole-list helper's default acknowledgment protocol prevents deletion before durable persistence. The chunk helper deletes after full iteration and can redeliver after partial persistence. Concurrent drainers can read the same handle. Callers must coordinate one drainer, make destination writes idempotent, and include leftover drain handles in recovery: the ordinary partition-listing function does not discover them. No automatic archival scheduler is installed.

## 6. Start quality scheduling explicitly

Quality configuration and results live in Redis under the lake. The [Python SDK](15_python_sdk.md) describes configuration and rule APIs. To enable the schedule and start the process-local worker:

```python
from supertable import RedisCatalog
from supertable.quality import start_scheduler
from supertable.quality.config import DQConfig

catalog = RedisCatalog()
quality = DQConfig(catalog.r, "acme", "warehouse", actor_role_name="superadmin")
schedule = quality.get_schedule()
schedule["enabled"] = True
quality.set_schedule(schedule)
start_scheduler()
```

`start_scheduler()` starts one daemon thread per process, returning `True` when started and `False` when already running. It waits ten seconds, then scans on a 60-second tick. It is exported by `supertable.quality` but is not automatically started by table writes or module import.

`stop_scheduler(timeout_s=10.0)`, also exported by `supertable.quality`, asks the thread to exit and waits up to `timeout_s` seconds. The thread exits at once while it waits, and otherwise between lakes or tables: a check already running is not interrupted. The call returns `True` when no scheduler thread is left running, including when none was started, and `False` when a check was still running at the deadline; the thread then exits when that check ends, and `start_scheduler()` returns `False` until it has. A timeout that is not a non-negative, finite number raises `ValueError`. After a stop, `start_scheduler()` starts a new thread.

Default lake schedule:

| Field | Default |
| --- | --- |
| `enabled` | `false` |
| `quick_cron` | `0 */4 * * *` |
| `deep_cron` | `0 2 * * *` |
| `custom_cron` | `0 */6 * * *` |
| `post_ingest` | `true` |
| `post_ingest_quick` | `true` |
| `post_ingest_custom` | `true` |
| `post_ingest_deep` | `false` |
| `cooldown_seconds` | Scheduler fallback: `300` |

Despite their names, the `*_cron` fields are reduced to elapsed-second intervals by a small parser. `*/N` in the hour field becomes N hours; `*/N` in minutes becomes N minutes; a fixed hour with unrestricted day/month/weekday becomes 24 hours. Other expressions fall back to four hours. The scheduler does not calculate calendar firing times: `0 2 * * *` means an interval of 24 hours, not specifically 02:00. Local last-run dictionaries start empty after process restart, making checks immediately eligible on the first tick.

Discovery scans native lake roots and their table leaves. Tables beginning with `__` are excluded. A table schedule can disable a table or override quick/deep/custom intervals and deep/custom enable flags. Deep scheduling requires at least one enabled check whose ID begins with `D`; custom scheduling requires enabled rules matching the table.

## 7. Post-ingest and concurrency behavior

After a write, `notify_ingest(redis, org, sup, table_name)` sets a ten-minute pending flag when the lake schedule is enabled and `post_ingest` allows it. Internal names wrapped in double underscores are ignored. Disabled lake schedules are memoized for 60 seconds, up to 1,024 entries; `set_schedule` clears this memo in the current process.

A scheduler tick checks interval work first, then pending ingestion work. Quick, deep, and custom modes share one table running lock and one cooldown key. The running lock uses a random ownership token, `SET NX EX 300`, and token-checked release, without renewal. A check exceeding five minutes can overlap another runner after its lease expires. Successful dispatch sets a cooldown, normally five minutes.

The tick runs each check through `run_check(redis, org, sup, table_name, mode, dqc, cooldown_sec)`, which `supertable.quality` exports for a host that runs a check on request, such as an operator's "run now". It returns a `CheckRunOutcome` whose `state` is `success` (the check ran to its end and recorded its result), `failed` (the check raised, or `cooldown_sec` is not a non-negative integer, in which case nothing runs), or `skipped` (a cooldown is active, or another check holds the table's lock); its `message` is a fixed description, never an error's text. Its `successful` property, like its truth value, holds only for `success`. `cooldown_sec=0` runs without setting a cooldown, though a cooldown another run set still skips it.

A check raises when its schema read, one of its statements or the write of its result fails, and a statement the reader answers with an error status has failed. A quick check stops at once. A deep check profiles and records its other columns first, then fails without a history row. A custom check stops at the first rule that cannot run or be evaluated, before it records anything, so such a rule is never counted as passed. Its counts cover the rules that ran: a rule skipped for having no recorded role, or for building no SQL, is not counted. A deep run with no deep check enabled, and a custom run with no rule, end at once as a success.

The three checks share one stored result of a table, and each replaces only its own part of it. A quick check keeps the results of the custom rules that are still in force on the table, and the `deep` part of each column, so the status covers the rules as well: a violated critical rule keeps the table `critical` until the rules have run again and it holds (`custom_checked_at` says when they last ran), or until the rule is deleted, disabled or moved to another table and the next quick check has run. A check that cannot read the stored result fails and writes nothing.

The first mode that runs can prevent subsequent modes from running during the same tick. The tick records an interval run that ran, whether it succeeded or failed, so a check that fails waits for its next interval as a successful one does; only a skipped run is tried again on the next tick. Pending flags are removed after any requested post-ingest mode reports success, so they do not guarantee that every enabled mode ran; a failed post-ingest run leaves the flag, and is tried again on each tick until the flag's ten-minute TTL lapses. Local interval dictionaries are per process; Redis locks and cooldowns provide the shared coordination.

Quick and deep checks execute as the built-in `superadmin` profiler role. They read schema and query the table, then update latest results, per-column results, anomalies, and attempted history records. Custom rules execute using their persisted `created_by_role`; rules lacking that field are skipped. Creating a rule under the `rule_id` of one that exists replaces it, and takes WRITE on the table of the existing rule as well as on the new one's, as updating and deleting do. Generated queries mark their plan source as `system`. Quality checks do not reject or roll back the ingest that triggered them.

[quality/history.py](../supertable/quality/history.py) attempts to append history rows to the lake's `__data_quality__` table as `superadmin`. Rows include check type, score/status, counts, execution time, and JSON fields for anomalies, column statistics, and rule results. They show values of tables a role may not read, so a role's `"*"` entry covers this table only when the role sees every table whole ([RBAC](11_rbac.md)). If that write fails, the scheduler calls `write_history_via_sql`; despite its name, that fallback prepends JSON to a Redis list and retains at most 1,000 entries. `replay_history_fallback(organization, super_name)` moves them through a fixed recovery handle and writes native history with a stable `dq_id` upsert. It deletes the handle only after every row succeeds; failed and malformed rows remain for retry. Its `remaining` result counts all records retained on the source and recovery keys, including new arrivals left for the next pass. The quality scheduler invokes replay when fallback keys exist, and hosts can also call it explicitly during maintenance.

The row of a quick check includes the standing results of the rules. The row of a deep check has the counts, rates and lengths of each column's deep profile; its percentiles, most frequent values and histogram are values of the column and are only in the column's stored result.

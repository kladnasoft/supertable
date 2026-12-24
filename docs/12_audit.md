# Audit events

The audit package accepts structured events and writes each batch independently to Redis Streams and Parquet storage. It is disabled by default. Delivery is asynchronous and bounded. Queue overflow raises `AuditDeliveryError`; sink failures are retried with idempotent batch identities and reported by `flush()` and `stop()`.

Implementation: [audit package](../supertable/audit/__init__.py), [events](../supertable/audit/events.py), [logger](../supertable/audit/logger.py), [Redis writer](../supertable/audit/writer_redis.py), and [Parquet writer](../supertable/audit/writer_parquet.py).

## 1. Enable and emit events

Enable auditing before starting the process:

```sh
export SUPERTABLE_AUDIT_ENABLED=true
```

Nothing else is needed. The audit package uses the same Redis connection as the catalog; `SUPERTABLE_ORGANIZATION` and `SUPERTABLE_SUPERUSER_TOKEN` need not be set in a process that only reads and writes tables. Releases before 4.0.0 needed both, and without them recorded nothing in Redis: a process that has the setting on already begins to record there with 4.0.0.

Applications can emit additional events explicitly:

```python
from supertable.audit import Actions, EventCategory, emit, get_audit_logger

emit(
    category=EventCategory.SYSTEM,
    action=Actions.SERVICE_START,
    organization="acme",
    actor_id="loader",
    resource_type="service",
    resource_id="daily_import",
    detail={"source": "orders.csv"},
)
get_audit_logger("acme").flush(timeout_s=2.0)
```

`emit` requires keyword arguments `category`, `action`, and `organization`. An empty organization is ignored. Optional fields include actor identity, username, IP and user agent, resource type and ID, `super_name`, correlation and session IDs, server, outcome, reason, severity, and detail. A dictionary detail is JSON-encoded; a string is retained. User agents are truncated to 256 characters. Defaults are system actor, successful outcome, and info severity.

`AuditEvent` is an immutable dataclass with an event ID, millisecond timestamp, and process instance ID (`hostname-pid`). The ID is built from a timestamp, counter, and random suffix. Treat it as an opaque string.

## 2. Event coverage in this package

The active call sites emit:

- `data_write` after table writes and compaction; the latter includes `operation="compact"` in detail.
- Role creation, update, and deletion events.
- User creation, update, deletion, and role assignment/removal events.
- Audit configuration changes, legal-hold changes, and retention execution events.

The many names in `Actions` are available vocabulary; defining an action does not install an event producer. `DataReader` does not emit read/query audit events, and staging and mirroring do not emit their corresponding action names automatically in this package. Write and RBAC helpers mostly leave the actor at its default and put role information in detail when provided.

`AuditMiddleware(app, server="api")` can be installed by a Starlette-compatible application. It emits authentication failure for HTTP 401, access denial for 403, and critical system events for exceptions and HTTP 5xx responses. Tenant attribution comes from authenticated request state or the configured single-tenant default, never `org`/`organization` query parameters. Error responses stream unchanged; the middleware captures at most 500 diagnostic bytes and emits when iteration finishes, fails, or closes early. It skips health, favicon, and static paths. What the client chooses is cut: a path of more than 1,024 characters is redacted, cut, and ends in `…<truncated>`; the client address keeps 64 characters and the user agent 256. `RequestLoggingMiddleware` limits path and address in the same way, and the correlation ID to 128 characters, also in the response header. It does not audit every successful request. An event it cannot emit does not change the answer to the client; an `ERROR` log line (`[audit] event not recorded`) names the event and the HTTP status. `audit_context(request)` extracts session and request fields for application-level emitters. The current checkout does not include an application that installs this middleware.

## 3. Configuration and live changes

Defaults below are from [settings.py](../supertable/config/settings.py). Constructing `AuditConfig()` directly has different defaults for `hash_chain`, `log_queries`, `log_reads`, and `siem_enabled` (all false); `get_audit_logger` uses settings-based configuration.

| Environment variable | Default | Current use |
| --- | --- | --- |
| `SUPERTABLE_AUDIT_ENABLED` | `false` | Enables logger creation. |
| `SUPERTABLE_AUDIT_BATCH_SIZE` | `1000` | Maximum normal worker batch. |
| `SUPERTABLE_AUDIT_FLUSH_INTERVAL_SEC` | `60` | Worker queue-wait setting, capped at five seconds. |
| `SUPERTABLE_AUDIT_REDIS_STREAM_MAXLEN` | `100000` | Approximate stream length limit on `XADD`. |
| `SUPERTABLE_AUDIT_REDIS_STREAM_TTL_HOURS` | `24` | How long Redis recognizes a repeated delivery of the same event; the logger does not schedule trimming from it. |
| `SUPERTABLE_AUDIT_HASH_CHAIN` | `true` | Adds a per-instance batch hash chain. |
| `SUPERTABLE_AUDIT_LOG_QUERIES` | `true` | Configurable flag; no core read/query audit producer consumes it. |
| `SUPERTABLE_AUDIT_LOG_READS` | `true` | Configurable flag; no core read/query audit producer consumes it. |
| `SUPERTABLE_AUDIT_ALERT_WEBHOOK` | empty | POST critical events to this URL. The URL counts as a secret: a failed alert is logged with its scheme and host only. The `httpx` package itself logs every request with the whole URL at level `INFO`: `supertable.logging.configure_logging()` raises the level of the `httpx` logger to `WARNING`, a process with a log setup of its own has to do the same. |
| `SUPERTABLE_AUDIT_FERNET_KEY` | empty | Key for explicit field-encryption helpers. |
| `SUPERTABLE_AUDIT_PROOF_KEY` | empty | HMAC key for daily audit-proof signatures; required when saving proofs. |
| `SUPERTABLE_AUDIT_RETENTION_DAYS` | `2555` | Cutoff used by manual retention enforcement. |
| `SUPERTABLE_AUDIT_LEGAL_HOLD` | `false` | Legal-hold state as long as `set_legal_hold` has stored none in Redis. It is not used when Redis cannot be reached: the hold then counts as active. |
| `SUPERTABLE_AUDIT_SIEM_ENABLED` | `true` | Configurable flag; consumer helpers do not enforce it. |
| `SUPERTABLE_AUDIT_SIEM_MAX_CONSUMERS` | `10` | Loaded setting; consumer helpers do not enforce this limit. |
| `SUPERTABLE_AUDIT_EXPORT_ALLOW_INCOMPLETE` | `false` | `true`: an export that exceeds its limit is cut and logged as an error instead of refused. |
| `SUPERTABLE_AUDIT_PROOF_ALLOW_OPEN_DAY` | `false` | `true`: `save_chain_proof` also signs a day that is not closed yet; such a proof never makes the day `valid`. Releases before 4.0.0 saved a proof of any day, without a signature. |

[admin.py](../supertable/audit/admin.py) provides `get_audit_config(org)` and `set_audit_config(org, *, enabled=None, log_queries=None, log_reads=None, hash_chain=None, siem_enabled=None, updated_by="")`. Redis overrides are per organization and merged with settings defaults.

The logger caches resolved configuration for 30 seconds. `invalidate_audit_config_cache(org)` clears that resolution cache. `set_audit_config` calls it, so a change counts at once in the process that made it and within 30 seconds in every other. An already-running logger retains its original configuration for fields other than the enable/disable decision. Use a controlled `shutdown_all()` and subsequent logger creation to load a complete changed configuration. Disabling an organization stops its existing logger when `get_audit_logger` next observes the change.

`set_audit_config` records the change itself, as a `config.update` event with the changed fields and `updated_by`. The event is recorded when audit was on before the change or is on after it, so both switching it off and switching it on are in the log. When the event cannot be recorded, the change stays, and an `ERROR` log line says so.

These administration, read, export, and consumer functions have no role parameter or internal RBAC gate. They are APIs for trusted application code.

## 4. Delivery and storage

Each organization has a cached logger with a daemon worker and a queue of at most 10,000 events. A full queue raises `AuditDeliveryError` and records a final drop. So does an event whose time is no number: it cannot be stored and is refused alone, before it is in a batch with others. Text that is no UTF-8, such as the half of a surrogate pair that JSON can hold as `"\ud800"`, is stored as that escape in both sinks. An object in a field, such as an exception, is stored as its text, and an event without an ID gets one. The worker takes an event as soon as it is available, drains already queued events for up to 50 ms, and writes a batch. The flush interval is not a periodic archival schedule. `flush(timeout_s=2.0)` waits until the worker has delivered every accepted event. It raises when that takes longer, with the number of events left, and when there was a failure since the last report: a batch missed one of the two sinks, or an event was not accepted. A `flush()` reports each failure once; when several threads wait at the same time, all of them hear of it. `stop()` and `shutdown_all()` report every failure of the logger, also those a `flush()` has reported. An error names the last 16 failures; the counters in `stats` (below) count all. At most 32 loggers and 256 resolved organization configurations are retained in LRU caches.

`stop(timeout_s=7.0)` accepts no further event, waits for the queued ones, and raises when events are left or the logger had a failure. `shutdown_all(timeout_s=10.0)` stops all loggers at the same time within one time limit. It logs each organization whose logger had a failure, or has events left, and returns them with the reason; an empty dictionary means that both sinks took every event. It also runs when the interpreter exits, with a limit of five seconds, so a short script does not lose the events of its writes. It does not run when a process is killed or ends with `os._exit` (as `multiprocessing` children do): call `shutdown_all()` at the end of such a process. Alert webhooks still waiting at that moment may not be sent.

A forked child starts loggers of its own, under its own instance ID. Events that were queued at the time of the fork are delivered by the parent.

An audit problem does not fail a table write or a role change. The event that could not be accepted is named in an `ERROR` log line (`[audit] event not recorded`), and so is each batch that a sink did not take.

Redis uses the organization's system audit stream, produced by `redis_keys.audit_stream(org)`, and creates the internal consumer group `__archival__` starting at `0`. Each event field is stored as a string. Writes use an idempotency script with approximate `MAXLEN`. It notes a hash of each event ID in one sorted set beside the stream, which keeps the deliveries of the last `SUPERTABLE_AUDIT_REDIS_STREAM_TTL_HOURS` (about 12 MB for 100,000 events) and expires that long after the last one; no expiry is applied to the stream itself. Retrying an ambiguous response cannot append a duplicate event. The group name does not imply an archival worker: the logger writes Parquet directly, and no consumer loop for this group is implemented here.

Parquet batches use the configured storage backend and a fixed event schema, with Snappy compression:

```text
<organization>/__audit__/year=YYYY/month=MM/day=DD/
  audit_<timestamp>_<instance>_<random-or-stable-batch-id>.parquet
```

Partitions follow the UTC time of batch writing, not each event's timestamp. Redis failure does not prevent a Parquet attempt, and Parquet failure does not reverse the Redis write. Events that Redis did not take are not added to the stream later; they are in Parquet only. Each sink receives at most three attempts. Parquet retries reuse the original batch path and partition, so an ambiguous success overwrites the same object instead of creating another. Failed batches are not requeued after retry exhaustion. `get_audit_logger(org).stats` holds the counters: `total_written` counts events delivered to at least one sink; `total_fully_written`, `total_partial`, `total_dropped`, `total_delivery_errors`, and `total_retries` distinguish the remaining outcomes. Parquet write/list/read failures propagate instead of becoming acknowledgements or empty results.

Critical events additionally submit an HTTP POST to a shared four-worker webhook executor with 16 admission slots. This requires `httpx`, uses a ten-second timeout with a five-second connection timeout, and has no retry queue. Excess alert work is logged and refused at admission.

## 5. Read and export

```python
import time
from supertable.audit.reader import query_audit_log
from supertable.audit.export import export_events

now_ms = int(time.time() * 1000)
events = query_audit_log(
    "acme",
    start_ms=now_ms - 3600_000,
    end_ms=now_ms,
    category="data_mutation",
    limit=500,
)
if events.truncated:
    print("not everything:", events.reasons)
json_lines = export_events(events, output_format="json")
```

`query_audit_log` accepts `start_ms`, `end_ms`, `category`, `action`, `actor_id`, `resource_type`, `resource_id`, `outcome`, `severity`, `correlation_id`, `limit=500`, and `source="auto"`. It returns the newest `limit` matches, newest first. The result is a list with two more attributes: `truncated` is true when the range may hold more events than the list, and `reasons` says why. Redis and Parquet read failures propagate; they are not converted to an empty audit history.

| `source` | What is read |
| --- | --- |
| `auto` | Redis for the last 24 hours, and Parquet for what is older or no longer in the stream. Without `start_ms` only Redis is read and the result is marked as truncated, unless `end_ms` is more than 24 hours ago. |
| `all` | Both, over the whole range. |
| `redis` | Redis only. The result is marked as truncated when the stream begins after `start_ms`. |
| `parquet` | Parquet only. |

The stream holds a limited number of events (`SUPERTABLE_AUDIT_REDIS_STREAM_MAXLEN`), on a busy system less than a day. `auto` asks for its oldest entry and opens the Parquet files written before that. It cannot see that Redis was unreachable for a while: use `all` or `parquet` when that matters.

Both tiers are read newest first until no unread event can be newer than the ones found. In the archive an event may be up to five minutes newer than the name of its file says (the clock of its host was set back in between), so a query that reaches its `limit` there has read the files of five more minutes. A range may have any length. A Parquet batch lies in the folder of the day it was written; files of the first six hours after the range are read as well, for events that were delivered late, and those of the last five minutes before it. Every Parquet batch is one object, so a query for a rare event over a long range opens many of them.

Most events are in both tiers. Where both are read for the same time, the copy in the archive counts: it is the one that is returned, and the one the filters judge. Whoever can write to Redis can change the copy there, and no chain proof covers it. An event that was given another time in Redis is looked up in the archive at the time its ID holds. An event that only one tier has is kept; one from Redis has a `_stream_id`, and nothing proves it. `auto` answers for the last 24 hours from Redis, without comparing, also where it reads the archive for the time before: use `all` or `parquet` for evidence.

`auto` and `all` return every event with the fields and types of the archive (`timestamp_ms` is an integer, everything else is text). `redis` alone returns what the stream holds, all of it text. Events of the same millisecond are ordered by their ID, the last one first, in every source.

`export_events(events, output_format="json")` returns UTF-8 JSON Lines; `"csv"` returns CSV with a column for every field that any of the events has: the fields of the audit log first, in their order, then the others. CSV text cells with formula-leading characters are prefixed with an apostrophe for spreadsheet safety. Other format strings also use JSON Lines. `export_dora_incident_report` exports all events of a time range; its `incident_id` is not used to filter the results. `export_soc2_evidence` rejects unknown criteria and applies required category/action filters inside each query.

Both exports read with `source="all"` and take `limit=50000`, the most events one query may return (for SOC 2: per category, or per action where the criterion names actions). A range with more events raises `AuditExportIncomplete`: export a shorter period or pass a higher limit. `SUPERTABLE_AUDIT_EXPORT_ALLOW_INCOMPLETE=true` returns the newest events up to the limit instead and logs an error.

## 6. Integrity verification limits

[chain.py](../supertable/audit/chain.py) defines SHA-256 event, batch, and chain helpers. Event hashes exclude `chain_hash` and `instance_id`. The logger combines sorted event hashes into a content hash, combines that with sorted event IDs into a batch hash, and advances the process chain. Chain heads and batch counts are stored in Redis per organization and sanitized instance ID. A logger that cannot read its chain head when it starts, or that starts while the stopped logger of the same organization still delivers its last events, begins a new chain under the instance ID `hostname-pid-<random>`, and stamps that ID on its events. The earlier chain keeps its head, and both chains can be verified. Every event in a batch receives the same chain hash.

`verify_chain_integrity(organization, date)` reads every Parquet batch for `YYYY-MM-DD` or `YYYYMMDD`, reconstructs event content hashes, and verifies every batch from an explicit anchor. Each proof instance record binds `start_head`, `start_batch_count`, ending `head`, and ending `batches` to the retained range. A first-day proof of an older release, without start fields, is accepted only when its ending batch count equals the retained batch count, making the genesis anchor unambiguous.

The first line of this table that fits gives the `status`; only `valid` sets `valid=True`. What was found is in `problems`, `signature`, `merkle_proof` and the `gaps` of each entry of `instances`.

| What is found | `status` |
| --- | --- |
| The files of the day or its proof cannot be read. On `LOCAL` storage, too, this includes a folder that may not be opened. | `error` |
| No files and no proof | `no_data` |
| Files, and no proof | `incomplete` |
| The proof is damaged (its file does not hold a proof), or its signature, its root or its date does not match | `invalid` |
| Something the proof covers is missing or changed, there is another batch that cannot be a later one, or a file has the name of another day | `invalid` |
| The verifying process has no `SUPERTABLE_AUDIT_PROOF_KEY`, or the proof has no signature | `incomplete` |
| The proof was made before the day was closed, whether or not later batches are there | `incomplete` |
| The proof has no starting anchor for an instance, or the name of a file hides its events from queries | `incomplete` |
| Files, and they are what the proof says | `valid` |
| No files, and the proof says that nothing was recorded | `no_data` |

A day is closed six hours after its end (06:00 UTC of the next day): until then a batch of it can still be on its way to the archive. A proof made earlier covers the batches that were there at that moment, and never makes the day `valid`. If all of these are intact, the day is `incomplete`: `problems` says when the proof was made, and `uncovered_batches` and `uncovered_events` count the later ones that are there. A batch counts as later when it continues the chain of its instance from the proven head, or when the proof does not name its instance and it was written after the newest proven event (with 15 minutes for the way to the archive). Everything else is `invalid`: a batch the proof covers that is missing, changed, in another place or there twice, a batch put between them, a later batch that does not continue the chain, and any additional batch beside a proof made after the day was closed. Whether a later batch is genuine, or whether the last of them, or all, are missing, a proof cannot say; make a new one when the day is closed. All of this needs the anchor. An early proof without start fields takes the batch that begins the chain for it; where the day has none (the chain began on another day, or its first batch was changed), its batches cannot be judged, and the day is `incomplete` with the reason `missing retained-range starting anchor`.

A proof covers what the files of a day hold, not what they are called, but queries pick files by the time in their name. A file whose name says another day than its folder was renamed, and the day is `invalid`. A file whose name does not fit the time of its events, so that a query for that time leaves them out, makes the day `incomplete`, and `problems` lists it. Either it was renamed, or its batch was written more than six hours after an event of the day before, or the clock of its host was set back by more than five minutes between an event and its batch. The last two are no tampering, and the day stays `incomplete` all the same. A query whose range holds the time in the name of the file finds the events.

`MerkleProof.add_instance` accepts the retained range's `start_head` and `start_batch_count` in addition to the chain's ending state. `save_chain_proof` signs every proof with HMAC-SHA-256 using `SUPERTABLE_AUDIT_PROOF_KEY`, a key managed separately from audit storage. High-level verification requires that signature and also compares instance membership, heads, absolute batch counts, and total event counts with the retained events. A proof that 3.5.9 or an older release saved has no signature, so its day stays `incomplete`. An instance whose record has the same head and count at the start and at the end recorded nothing that day, and is not missed. A proof that names only such instances, or none, says that nothing was recorded. `save_chain_proof` refuses a day that is not closed yet, and a proof object that was made before that (it returns `False`, and the error in the log says from when on the day can be signed), unless `SUPERTABLE_AUDIT_PROOF_ALLOW_OPEN_DAY=true`. Run a daily proof job after 06:00 UTC, for the day before. No such job is present in this package.

## 7. Retention, consumers, and encryption

`enforce_retention(organization)` is an explicit call. It skips deletion when a legal hold is active or cannot be looked up (`skipped_legal_hold` is true, and `skipped_reason` is `legal hold` or `legal hold unknown`), treats nonpositive retention days as disabled, and otherwise enumerates dated Parquet partitions older than the cutoff. It calls `storage.delete(partition_path)`, not `delete_tree`. With the built-in backends that removes the day with everything in it; a backend of your own has to do the same. The chain proof of a day is deleted just before the day itself, so a run that is cut off leaves at most a day without a proof (`incomplete`), which the next run deletes. When the proof cannot be deleted, the day stays too, and the path is in `errors`. Proofs older than the cutoff whose day is already gone, as 3.5.9 and older releases left them, are deleted as well; `deleted_proofs` counts all of them. A day that was deleted is `no_data` for verification. It does not trim the Redis stream, and no retention scheduler is included.

`set_legal_hold(enabled, organization="")` stores the override in Redis and returns a result dictionary. Organization defaults to configured `SUPERTABLE_ORGANIZATION` when omitted. The value in Redis takes precedence, and any value other than `0`, `false`, `no` or `off` is a hold. The settings value counts only when Redis answers that no value is stored. When Redis does not answer, the hold counts as active, an `ERROR` line is logged, and nothing is deleted.

`RedisAuditWriter.trim_acknowledged(ttl_hours=24)` explicitly trims stream IDs older than the cutoff in pages of 1,000 and takes each deleted event out of that sorted set in the same Redis script. It refuses the trim when any group has pending entries, positive lag, or unknown lag. Redis errors retain the historical `0` return. Approximate `MAXLEN` trimming on writes applies independently, so deployments requiring a strict durable-delivery guarantee must size that bound and monitor their consumers accordingly. No code schedules this method automatically.

`create_consumer(org, group_name, start_from="$")`, `list_consumers(org)`, and `delete_consumer(org, group_name)` wrap Redis consumer-group administration. `$` starts at new events; `"0"` includes retained history. The internal `__archival__` group cannot be deleted by these helpers. External consumers must implement their own stream reading, acknowledgement, and recovery; the helpers provide no delivery loop.

[crypto.py](../supertable/audit/crypto.py) exposes `encrypt_field`, `decrypt_field`, and `is_encryption_available`. Encryption is opt-in per caller; the logger does not encrypt arbitrary event fields. A missing/invalid key, missing `cryptography` dependency, or encryption failure returns plaintext. Decryption failure returns the input unchanged. The key is loaded once per process. No core query emitter invokes these helpers automatically.

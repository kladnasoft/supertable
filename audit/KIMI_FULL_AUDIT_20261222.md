# Kimi Full Project Audit — 2026-12-22

## Audit identity

- **Project:** `supertable`
- **Source revision:** `a8fb0d4` (`Preserve SQL predicate results and resolve ambiguous catalog commits safely`)
- **Package version reviewed:** `3.5.9`
- **Report date:** `2026-12-22`
- **Scope:** security and tenant isolation; SQL admission; RBAC; catalog and lock behavior; snapshot publication; data consistency and loss; local/cloud storage; DuckDB and Spark execution; OData; mirroring; audit trails; streaming; monitoring; configuration; performance and memory behavior.
- **Reproduction artifact:** [detail/KIMI_FULL_AUDIT_20261222_probe.py](detail/KIMI_FULL_AUDIT_20261222_probe.py)

This report records defects and risks at the revision above. It is a subsystem-wide source review supplemented by focused execution, synthetic fault injection, and a live Spark check. File references point to the exact reviewed source; later changes require re-evaluation.

## 1. Executive assessment

**Overall risk: high.** The most serious confirmed defect is silent column reassignment by Spark positional unions when Parquet files have different physical column orders. That can return plausible but incorrect data without an error. The Spark backend also has schema-driven identifier injection, fail-open timestamp handling, lossy nested-type conversion, and invalid empty-table SQL.

The write path has a legacy publication fallback that proceeds when lock verification raises an exception, plus staging-index read/modify/write cycles whose leases can expire before replacement. These create consistency and data-loss scenarios. Other high-impact findings concern OData predicate construction and policy fingerprints, credential disclosure, committed environment configuration, incompatible audit-chain verification, caller-selected audit tenants, non-atomic RBAC names, and MinIO prefix omission.

Performance and availability risks include unbounded logger/thread/cache growth, whole-response buffering in audit middleware, whole-object cloud reads, per-file Spark setup, fork-inherited storage clients, and incomplete Redis timeout configuration. A supported DuckDB runtime also fails the repository's existing 64 MB spill regression with an out-of-memory error.

| Severity | Findings | Meaning in this report |
|---|---:|---|
| Critical | 1 | Silent incorrect results on a supported execution path |
| High | 15 | Security, integrity, publication, audit, mirror, or availability impact under the stated conditions |
| Medium | 14 | Material correctness, operability, performance, memory, or defense-in-depth weaknesses |
| **Total** | **30** | Several findings are explicitly conditional on backend, configuration, or caller control |

### Evidence labels

- **LIVE-SPARK:** observed against a real containerized Spark engine.
- **REPRODUCED:** observed by the supplied synthetic probe. Fakes isolate the branch under test; they do not substitute for provider integration testing.
- **REGRESSION:** observed in an existing project test.
- **STATIC:** established from reachable source behavior; the trigger and any unexercised deployment dependency are stated.

## 2. Finding summary

| ID | Severity | Finding | Principal impact | Evidence |
|---|---|---|---|---|
| K-01 | Critical | Spark positional unions silently reassign columns | Wrong query results after schema evolution | LIVE-SPARK, REPRODUCED |
| K-02 | High | Spark schema-driven identifiers are not escaped | SQL injection where a less-trusted party controls a field name | REPRODUCED, STATIC |
| K-03 | High | Spark timestamp recovery fails open | Wrong types/values or execution with incomplete setup | STATIC |
| K-04 | High | Spark nested and interval results become text | Loss of typed results and downstream semantic changes | REPRODUCED, STATIC |
| K-05 | High | `query_sql` converts NaN to NULL | Indistinguishable missing and not-a-number values | REPRODUCED |
| K-06 | High | Legacy publication is fail-open and non-atomic | Unauthorized stale writes or partially visible publication | REPRODUCED, REGRESSION, STATIC |
| K-07 | High | Staging leases can expire before index replacement | Lost file-index entries and incomplete ingestion | STATIC |
| K-08 | High | OData continuation identifiers are not escaped | Predicate injection in affected service integrations | REPRODUCED, STATIC |
| K-09 | High | OData effective-policy fingerprints omit share controls | Policy changes can be invisible to revalidation | REPRODUCED, STATIC |
| K-10 | High | Secrets reach Spark logs and diagnostic sinks | Credential or signed-URL disclosure | REPRODUCED, STATIC |
| K-11 | High | `.env` is committed | Credential exposure if live values are present now or in history | STATIC |
| K-12 | High | Audit verification is incompatible with production hashing | Integrity results do not establish retained-event integrity | REPRODUCED, STATIC |
| K-13 | High | Middleware trusts a caller-selected organization | Cross-tenant audit-event spoofing | REPRODUCED, STATIC |
| K-14 | High | Role/user names and indexes are non-atomic | Ambiguous or inconsistent authorization administration | REPRODUCED, STATIC |
| K-15 | High | MinIO mirror fast copy omits `base_prefix` | Broken, stale, or wrongly targeted mirrors | REPRODUCED, STATIC |
| K-16 | High | Threads, per-organization loggers, and metadata cache lack hard bounds | Memory/thread exhaustion and shutdown stalls | STATIC |
| K-17 | Medium | Audit middleware buffers complete 5xx responses | Memory exhaustion and delayed streaming | STATIC |
| K-18 | Medium | Secondary-output failures hide behind native success | Silent divergence between native and mirrored data | STATIC |
| K-19 | Medium | Audit delivery/query paths lose events while appearing successful or empty | Undetected audit gaps | REPRODUCED, STATIC |
| K-20 | Medium | Root, mirror, and engine updates can overwrite concurrent changes | Lost configuration and catalog updates | STATIC |
| K-21 | Medium | `LocalStorage` does not contain paths beneath its root | Reads/writes outside the configured storage boundary | REPRODUCED, STATIC |
| K-22 | Medium | Statistics rebuild counts failed footer reads as handled | Permanently incomplete statistics with an empty reported backlog | REPRODUCED, STATIC |
| K-23 | Medium | AUTO fleet selection disagrees with actual cluster eligibility | Spark chosen when no cluster can accept the job | REPRODUCED, STATIC |
| K-24 | Medium | Spark emits incomplete SQL for resource-free tables | Empty-table queries fail instead of returning no rows | REPRODUCED, STATIC |
| K-25 | Medium | Cloud reads and Spark setup amplify memory/network/request costs | High peak memory, latency, and request amplification | STATIC |
| K-26 | Medium | Processing's storage cache defeats fork reset | Inherited cloud clients and connection/lock failures in children | STATIC |
| K-27 | Medium | Stream cleanup suppresses storage failures before deleting locating metadata | Orphaned objects, retention risk, and unmanageable storage cost | STATIC |
| K-28 | Medium | Monitoring retry/eviction can duplicate or drop telemetry | Incorrect metrics and silent observability gaps | STATIC |
| K-29 | Medium | Redis availability/configuration guards are incomplete | Hanging operations or unintended standalone connections | STATIC |
| K-30 | Medium | Supported DuckDB runtime fails the existing 64 MB spill regression | Reproducible OOM instead of query completion | REGRESSION |

## 3. Detailed findings

### K-01 — Critical: Spark positional unions silently reassign columns

- **Evidence:** LIVE-SPARK, REPRODUCED
- **Locations:** `supertable/engine/spark_thrift.py:212-281`

The Spark backend constructs one Parquet relation per resource and combines them with positional `UNION ALL`. It does not project each file's fields into one canonical, name-aligned schema before the union.

A live check used two temporary Parquet files:

- File 1 physical order: `(id, value)`
- File 2 physical order: `(value, id)`
- Expected second-row logical values: `(2, 'b')`
- Observed second-row values: `('b', '2')`

This is silent data reinterpretation, not merely a schema-evolution query failure. A table can therefore return values under the wrong column names while appearing to succeed. The probe independently confirmed that generated unions contain no name-alignment clause.

**Remediation:** Route schema-evolved tables to the name-aware DuckDB path until Spark is corrected. For Spark, discover each file's schema and emit an explicit projection in canonical table-column order, with checked type compatibility and explicit nulls for missing fields. Apply the same rule to every file/tombstone relation. Add a live test with permuted file orders, added/dropped columns, and compatible type evolution; assert both values and result schema.

### K-02 — High: Spark schema-driven identifiers are not escaped

- **Evidence:** REPRODUCED, STATIC
- **Locations:** `supertable/engine/spark_thrift.py:284-306`, `supertable/engine/spark_thrift.py:345-350`, `supertable/engine/spark_thrift.py:484-543`, `supertable/data_writer.py:4293-4336`

Identifiers derived from schemas are interpolated into backtick-quoted Spark SQL without escaping embedded backticks. The writer's accepted-name rules permit such a field name. The probe supplied a synthetic DESCRIBE result named ``k`, 1 AS injected, `k`` and observed `1 AS injected` in the generated projection.

Exploitation requires influence over a schema/field name and execution through an affected Spark view. In a deployment where a less-trusted writer or external schema source can choose names, this crosses the intended SQL-construction boundary and can change query semantics. Table/view identifiers and every generated projection need the same treatment.

**Remediation:** Introduce one Spark identifier-quoting helper that doubles every embedded backtick, and use it for every dynamic table, view, column, partition, and sort identifier. Do not interpolate raw names into SQL fragments. Validate DESCRIBE output against the resolved schema, and add malicious-name tests containing backticks, whitespace, comments, commas, and SQL keywords.

### K-03 — High: Spark timestamp recovery fails open

- **Evidence:** STATIC
- **Locations:** `supertable/engine/spark_thrift.py:410-481`, `supertable/engine/spark_thrift.py:523-543`, `supertable/engine/spark_thrift.py:927-936`, `supertable/engine/spark_thrift.py:1004-1039`

Timestamp support depends on inspecting Parquet footers and constructing conversion expressions. When footer inspection fails, the fallback does not reliably establish the timestamp conversion contract: user timestamp fields can remain Spark `BIGINT` values. Wrapper error handling can then continue toward user SQL with incomplete setup.

The failure mode can expose raw physical values, produce incorrect temporal comparisons/results, or fail later with a less actionable error. It is especially risky when only one of several files cannot be inspected.

**Remediation:** Make schema/timestamp preparation a required, all-or-nothing phase before executing user SQL. Either obtain a trustworthy schema and conversion plan for every input or stop and route to DuckDB. Propagate footer/setup failures with file and snapshot context, and fault-inject footer read failures for timestamp, date, decimal, and nested columns.

### K-04 — High: Spark nested and interval results become text

- **Evidence:** REPRODUCED, STATIC
- **Locations:** `supertable/engine/spark_thrift.py:1243-1268`, `supertable/engine/spark_thrift.py:1312-1335`, `supertable/engine/spark_thrift.py:1391-1405`

The Spark-to-Arrow schema conversion maps `ARRAY`, `MAP`, and `STRUCT` results to Arrow strings; the probe observed `string` for all three. Related interval handling also relies on textual conversion. Clients consequently receive a different logical type from the native/DuckDB path, and a textual representation can lose fidelity or require fragile reparsing.

This can break downstream typed processing and create engine-dependent query semantics. It is data corruption at the result-contract boundary even when the stored Parquet remains intact.

**Remediation:** Convert values recursively into genuine Arrow list, map, struct, and interval types with explicit null handling. If a type cannot be represented losslessly, reject it with a clear capability error rather than silently changing it. Add cross-engine golden tests with nested nulls, empty collections, maps with complex values, and interval edge cases.

### K-05 — High: `query_sql` converts NaN to NULL

- **Evidence:** REPRODUCED
- **Locations:** `supertable/data_reader.py:1144-1182`

The result conversion path calls `fill_nan(None)`. The probe returned a Polars frame containing `NaN` and `None`; `query_sql` produced `[[None], [None]]`. A caller cannot distinguish a floating-point not-a-number value from SQL NULL.

This changes analytical results and can corrupt exports or decisions involving sensor readings, statistical calculations, and invalid numeric operations.

**Remediation:** Preserve NaN through the Arrow/native result path. For transports that cannot represent it natively, define an explicit tagged representation and document the contract. Add tests that independently assert NaN, NULL, positive/negative infinity, and ordinary zero through SDK, SQL, Arrow, and serialization layers.

### K-06 — High: Legacy three-step publication is fail-open and non-atomic

- **Evidence:** REPRODUCED, REGRESSION, STATIC
- **Locations:** `supertable/data_writer.py:945-979`, `supertable/data_writer.py:1096-1114`, `supertable/tests/test_a_snapshot_is_published_in_one_step_or_in_three.py:662-666`

The legacy lock-verification helper catches an ownership-check exception and returns normally. The probe's catalog raised a synthetic ownership-check outage; no write rejection occurred. The legacy publication branch also performs leaf/root work as separate steps, so it lacks the single-script lock, base-version, and update guarantees of the current atomic primitive. An existing characterization test explicitly preserves this fallback behavior.

A writer whose lease has expired can therefore proceed during a verification outage, while concurrent publication can expose intermediate or conflicting catalog state. The consequence depends on concurrency and which legacy branch a caller uses.

**Remediation:** Require the existing atomic snapshot-publication primitive for correctness-critical writes. Remove the fail-open legacy branch or restrict it to explicitly non-authoritative operations. Any ownership-check error must abort publication. Update the characterization test to assert fail-closed behavior, and run crash/concurrency tests at every publication boundary.

### K-07 — High: Staging leases can expire before index read-modify-write

- **Evidence:** STATIC
- **Locations:** `supertable/staging_area.py:190-211`, `supertable/staging_area.py:250-269`, `supertable/super_pipe.py:30-48`

Staging uses a fixed 30-second lock around work that includes uploads and a full file-index read/modify/write; there is no heartbeat or fenced atomic replacement. `super_pipe` has a similar fixed 10-second section.

A valid interleaving is: writer A acquires the lease and stalls in upload; the lease expires; writer B acquires it and reads the old index; A writes an index containing A; B later replaces it with an index containing B but not A. A's object can remain in storage while its only index entry disappears. The reverse ordering can lose B's entry.

**Remediation:** Use renewable leases plus an ownership token and monotonically increasing fence. Commit each index replacement with a Redis compare-and-swap against both ownership/fence and the index version read. Prefer an append-per-record log or idempotent per-record transaction over whole-index replacement. Test uploads that outlive the lease and concurrent completions in both orders.

### K-08 — High: OData continuation identifiers are not escaped

- **Evidence:** REPRODUCED, STATIC
- **Locations:** `supertable/odata/stream.py:66-83`, `supertable/odata/stream.py:104-135`

`keyset_predicate` places continuation column names inside double quotes without escaping embedded quotes or validating them against service metadata. The probe supplied the synthetic name `k" > 0 OR TRUE OR "k`; the generated predicate contained `OR TRUE`, and the current SQL admission classifier accepted the enclosing SELECT as a read query.

The demonstrated boundary is predicate generation plus SQL admission. Security impact is service-dependent: an attacker must be able to influence the continuation state consumed by this code, and any upstream authenticity checks determine reachability. Read-only SQL classification does not make an injected WHERE expression safe.

**Remediation:** Resolve continuation columns only against the service-approved ordered-column list and reject unknown names. Escape embedded double quotes by doubling them as defense in depth. Sign and validate continuation payloads, parse them into typed values, and generate predicates from trusted metadata. Add adversarial continuation tests that assert rejection before SQL execution.

### K-09 — High: OData effective-policy fingerprints omit share controls

- **Evidence:** REPRODUCED, STATIC
- **Locations:** `supertable/odata/policy.py:47-76`, `supertable/odata/policy.py:129-194`

The policy fingerprint considers inline `_row_filter` data but omits allowed-column state and share filters that must be loaded from a snapshot path. The probe returned a leaf containing only `path: snapshot.json`; `_share_row_filters` returned `{}`.

Two materially different effective policies can therefore have the same revalidation identity. The primary data reader currently enforces its own share controls; the demonstrated defect is in the OData revalidation helper. Impact arises when a streaming/cache consumer relies on that helper to decide whether previously admitted results remain authorized.

**Remediation:** Build a canonical effective-policy document containing table/snapshot identity, resolved row filters, sorted allowed columns, and all relevant role/share versions, then hash that document. Resolve path-based filters before fingerprinting and fail closed if they cannot be loaded. Test changes to each component independently, including path-only shares and column grants.

### K-10 — High: Secrets reach Spark logs and diagnostic sinks

- **Evidence:** REPRODUCED, STATIC
- **Locations:** `supertable/engine/spark_thrift.py:660-666`, `supertable/engine/spark_thrift.py:1089`, `supertable/data_reader.py:900-918`, `supertable/plan_extender.py:208-226`, `supertable/config/settings.py:116-163`

Spark configuration logging can include `SET ...secret.key=<value>`, and full SQL is logged. Reader diagnostics retain raw error messages, while plan extension persists message/profile data without secret-value redaction. The probe confirmed that a synthetic secret appears in Spark logs and that a signed URL survives unchanged into monitoring.

The dataclass-generated `Settings` representation is another exposure route if configuration objects are logged, because secret fields have no safe representation override. All probe values were synthetic.

**Remediation:** Centralize redaction for credentials, tokens, signed query parameters, connection strings, and secret-bearing configuration keys. Apply it at logging and monitoring sinks, remove secret values from Spark SET logs, and avoid logging full SQL literals. Give settings a safe representation. Add sink-level tests using synthetic secrets and signed URLs for normal, error, and debug paths.

### K-11 — High if credentials are present: `.env` is committed

- **Evidence:** STATIC
- **Locations:** `.env`, `.gitignore:39`

`git ls-files -- .env` confirms that `.env` is tracked. The ignore rule at line 39 is `.env/`, which describes a directory pattern rather than ignoring the file. The file's contents and history were deliberately not inspected, so the presence of usable credentials is unconfirmed.

If current or historical values are real, source clones and repository history become credential-disclosure channels. Severity is therefore conditional on content and exposure.

**Remediation:** Inventory and rotate any live credentials without printing their values, remove `.env` from tracking, ignore the file itself, and retain only a non-secret example template. Assess repository history and all distribution mirrors for prior exposure; history removal does not replace rotation.

### K-12 — High: Audit integrity verification is incompatible with production hashing

- **Evidence:** REPRODUCED, STATIC
- **Locations:** `supertable/audit/logger.py:290-306`, `supertable/audit/reader.py:343-347`, `supertable/audit/reader.py:372-436`

Production chain advancement incorporates the batch content hash. The high-level reader/verifier recomputes chain hashes with an empty content hash. The supplied probe generated an honest two-event sequence and confirmed that the verifier's second chain hash differs from the logger's recorded hash.

The verifier also accepts the first available batch as an anchor, can treat no retained data as valid, and does not bind a trusted proof to the complete retained event set. Consequently, its result does not establish end-to-end integrity of the events an auditor actually reads; honest logs can also fail verification.

**Remediation:** Use one canonical implementation for event, content, batch, and chain hashing. Recompute content hashes from the actual events, anchor the genesis/first verified state to an externally trusted or independently stored proof, and distinguish `valid`, `invalid`, `incomplete`, and `no_data`. Add logger-to-storage-to-reader tests that modify, delete, reorder, and truncate events and proofs.

### K-13 — High when middleware is installed: Caller-controlled organization spoofs audit events

- **Evidence:** REPRODUCED, STATIC
- **Locations:** `supertable/audit/middleware.py:52-74`, `supertable/audit/middleware.py:138-166`, `supertable/audit/middleware.py:202-234`

When authenticated request state is absent, audit middleware can select the organization from `org`/`organization` query parameters. The probe emitted a `token_auth_failure` for an unauthenticated request carrying `org=other_tenant`; the captured event was addressed to `other_tenant`.

A remote caller can therefore attribute authentication/audit activity to another tenant wherever this middleware is deployed as shown. This corrupts tenant audit trails and can support log flooding or misleading incident reconstruction; it is not evidence of table-data authorization bypass.

**Remediation:** Derive tenant identity only from authenticated, server-side principal state. For unauthenticated requests, use a dedicated unauthenticated scope or an organization recovered from a verified token, never a raw query value. Add cross-tenant spoofing tests for authentication failures, malformed tokens, and requests with conflicting parameters.

### K-14 — High under concurrent administration: Role/user names and indexes are non-atomic

- **Evidence:** REPRODUCED, STATIC
- **Locations:** `supertable/rbac/role_manager.py:370-394`, `supertable/rbac/role_manager.py:480-491`, `supertable/redis_catalog.py:2370-2407`, `supertable/redis_catalog.py:2796-2844`, `supertable/rbac/user_manager.py:176-196`

Role/user creation uses check-then-create sequences rather than an atomic unique-name reservation. The probe created two role documents with the same name; both survived and the name index resolved to the second. Role rename also updates name-index state before document state, allowing failures between those operations.

Concurrent administrators or retries can leave ambiguous name resolution, stale reverse indexes, or a policy applied to a different identifier than an operator expects.

**Remediation:** Perform name reservation, document creation/update, and index changes in one Redis Lua transaction with explicit conflict results. Order rename rollback carefully and migrate/detect existing duplicates before enforcing uniqueness. Add concurrent create, rename, delete, and failure-injection tests for both forward and reverse indexes.

### K-15 — High with `SUPERTABLE_PREFIX`: MinIO mirror fast copy bypasses `base_prefix`

- **Evidence:** REPRODUCED, STATIC
- **Locations:** `supertable/mirroring/mirror_delta.py:177-223`, `supertable/mirroring/mirror_parquet.py:25-74`, `supertable/storage/minio_storage.py:376-383`

Delta/Parquet fast-copy helpers call the raw MinIO client using logical object paths. The normal storage copy method applies `base_prefix`; the raw calls do not. The probe configured `tenant-base` and observed destination `org/lake/delta/t/files/a.parquet` instead of `tenant-base/org/lake/delta/t/files/a.parquet`.

With prefixes enabled, copies can fail, read an unintended source, or write a mirror outside the tenant's physical namespace. Native table data remains authoritative, but downstream mirror consumers can see missing or incorrect content.

**Remediation:** Route copies through the storage abstraction or prefix both source and destination exactly once with the same canonical key function. Test prefixed and unprefixed configurations, same-bucket copies, missing sources, and two prefixes sharing a bucket; assert both raw client keys and resulting objects.

### K-16 — High under hostile/heavy workloads: Unbounded thread and memory growth

- **Evidence:** STATIC
- **Locations:** `supertable/audit/logger.py:190-222`, `supertable/audit/logger.py:362-413`, `supertable/audit/logger.py:420-505`, `supertable/streaming/runner.py:246-260`, `supertable/streaming/runner.py:426-455`, `supertable/meta_reader.py:578-605`, `supertable/meta_reader.py:702-705`

Audit maintains per-organization logger state and can create a daemon thread per critical event. Streaming creates job and watcher threads without a package-level concurrency limit. The metadata cache has no hard entry/byte bound. In addition, audit shutdown can perform a blocking `queue.put(None)` when the queue is full.

Tenant count, critical-event rate, or stream-job count can therefore translate into unbounded threads and retained objects, leading to memory exhaustion, scheduler pressure, or shutdown deadlock.

**Remediation:** Use shared bounded executors and explicit admission limits for critical events and stream jobs. Add bounded LRU/TTL or byte-weighted caches for organizations and metadata. Make shutdown cancellation/drain finite and non-blocking under saturation. Expose active-thread, queue-depth, eviction, and rejected-work metrics; stress-test sustained overload and slow sinks.

### K-17 — Medium: Audit middleware buffers complete 5xx responses

- **Evidence:** STATIC
- **Locations:** `supertable/audit/middleware.py:113-134`

The middleware collects and joins every response chunk for error responses before truncating the logged excerpt to 500 characters. A large or endless 5xx stream therefore consumes memory proportional to the complete body and delays downstream delivery, even though only a tiny excerpt is needed for audit.

**Remediation:** Preserve streaming and tee at most the configured excerpt size plus terminators. Stop capturing after the cap while forwarding chunks immediately, and avoid buffering based on an untrusted content length. Test very large, chunked, and non-terminating error responses under a memory limit.

### K-18 — Medium: Secondary-output failures are hidden behind native success

- **Evidence:** STATIC
- **Locations:** `supertable/data_writer.py:1398-1433`, `supertable/data_writer.py:3429-3437`, `supertable/data_writer.py:4142-4150`, `supertable/mirroring/mirror_iceberg.py:906-922`

Several Delta/Parquet/Iceberg output errors are logged/suppressed after the native write succeeds. Iceberg also has fallback behavior that can leave the requested output incomplete without a durable, caller-visible repair state.

The native snapshot can be valid while a configured mirror is stale or missing, yet the overall operation appears successful. Downstream systems then diverge silently from the authoritative table.

**Remediation:** Return a structured outcome such as `native_published` plus per-output `published`/`failed` states and snapshot IDs. Persist an idempotent repair/outbox record before acknowledging secondary completion, expose lag/failure health, and retry without republishing native data. Test failures after native commit and during each mirror phase.

### K-19 — Medium: Audit delivery/query paths lose events while appearing successful or empty

- **Evidence:** REPRODUCED, STATIC
- **Locations:** `supertable/audit/logger.py:190-207`, `supertable/audit/logger.py:312-347`, `supertable/audit/writer_parquet.py:200-215`, `supertable/audit/reader.py:88-102`, `supertable/audit/reader.py:147-166`, `supertable/audit/reader.py:221-266`

Queue overflow and sink failures can discard batches. The Parquet writer catches a storage exception yet still returns a path and event count; the probe observed exactly this false-success result. Reader paths apply limits before some filters and convert storage/read failures into empty results, making an unavailable or incomplete audit store look like one with no matching events.

**Remediation:** Make persistence outcomes explicit and raise/return failure without a usable path when no object was committed. Add retry/backpressure or a durable dead-letter path with dropped-event alarms. Apply filters before the requested limit or continue scanning pages until the limit is genuinely satisfied. Distinguish empty results from incomplete/failed reads and test full queues, partial writes, corrupt objects, and storage outages.

### K-20 — Medium: Root, mirror, and engine configuration updates can overwrite concurrent changes

- **Evidence:** STATIC
- **Locations:** `supertable/redis_catalog.py:1552-1569`, `supertable/redis_catalog.py:2193-2225`, `supertable/redis_catalog.py:4480-4538`

These catalog operations read a document, modify it in application code, and write the resulting state outside the atomic snapshot-publication script. Two writers can read the same original and overwrite each other's changes, including disjoint-field updates.

This finding concerns root, mirror, and engine configuration; RBAC-specific name/index races are covered separately above.

**Remediation:** Move each compound update into a Lua compare-and-swap guarded by a revision/version, or use transactionally updated field-level operations where semantics permit. Return a conflict for retry rather than silently overwriting. Add deterministic two-client tests for every document type.

### K-21 — Medium, low-level boundary: `LocalStorage` has no root containment

- **Evidence:** REPRODUCED, STATIC
- **Locations:** `supertable/storage/local_storage.py:68-85`

`LocalStorage` joins caller paths to its root without rejecting `..`, absolute paths, or resolved paths outside the root. The probe called `write_bytes("../outside.bin", ...)` and read the bytes back from a sibling of the configured root. Methods built on the same resolution inherit the boundary weakness.

No public remote route to arbitrary storage paths was established in this audit, so this is rated as a low-level/trusted-boundary defect rather than a demonstrated unauthenticated file-write vulnerability.

**Remediation:** Resolve `realpath` for root and target, require `commonpath` to equal the root, reject absolute/traversing logical keys, and account for symlink races when opening files. Apply the policy consistently to read, write, copy, move, delete, and listing operations. Add traversal, absolute-path, and symlink tests on Windows and POSIX.

### K-22 — Medium: Statistics rebuild counts failed footer reads as handled

- **Evidence:** REPRODUCED, STATIC
- **Locations:** `supertable/processing.py:6274-6302`

The not-described-files routine reduces the reported remaining count based on attempted work rather than successful footer extraction. With one file whose extraction was forced to return no rows, the probe observed `rows=None` and `files_left=0`; one failed file actually remained undescribed.

This hides incomplete statistics from progress/retry accounting and can leave pruning metadata absent while the rebuild appears caught up.

**Remediation:** Track attempted, succeeded, and failed files independently. Decrement backlog only after a committed successful extraction, retain failed paths for retry, and surface a metric/error summary. Test empty-but-valid files separately from unreadable/corrupt footers.

### K-23 — Medium: AUTO's fleet minimum disagrees with actual cluster eligibility

- **Evidence:** REPRODUCED, STATIC
- **Locations:** `supertable/engine/executor.py:70-144`, `supertable/redis_catalog.py:4339-4374`

AUTO chooses Spark using a fleet-wide minimum threshold, while the catalog selects a concrete cluster using each cluster's min/max byte window. The probe supplied active windows of 0–100 and 1000–2000 bytes and a 500-byte job: AUTO selected Spark, while `select_spark_cluster` returned `None`.

This creates avoidable execution failures or inconsistent fallback behavior for gaps between cluster windows.

**Remediation:** Use one eligibility selector for both engine choice and concrete assignment. AUTO should select Spark only when an active cluster accepts the estimated bytes, and should define a deterministic fallback otherwise. Test disjoint windows, boundary values, unknown estimates, and clusters changing status between selection and execution.

### K-24 — Medium: Spark emits incomplete SQL for resource-free tables

- **Evidence:** REPRODUCED, STATIC
- **Locations:** `supertable/engine/spark_thrift.py:239-277`

When a table has no Parquet resources, the Spark view builder leaves the SELECT portion empty. The probe observed exactly `CREATE OR REPLACE TEMPORARY VIEW empty_t AS `. Newly empty tables or planning states with all resources absent therefore produce invalid SQL instead of an empty typed relation.

**Remediation:** Build an empty relation using the resolved table schema (`WHERE FALSE` over a typed projection or an equivalent Spark construct), or route this case to DuckDB. Preserve timestamp and nested schemas. Test new tables, fully deleted tables, and empty inputs combined through joins and unions.

### K-25 — Medium: Large cloud reads and Spark setup amplify memory/network/request costs

- **Evidence:** STATIC
- **Locations:** `supertable/storage/s3_storage.py:422-432`, `supertable/storage/s3_storage.py:653-671`, `supertable/storage/minio_storage.py:167-177`, `supertable/storage/minio_storage.py:330-346`, `supertable/storage/azure_storage.py:431-446`, `supertable/storage/gcp_storage.py:314-330`, `supertable/engine/spark_thrift.py:410-458`, `supertable/engine/spark_thrift.py:239-276`, `supertable/engine/arrow_result.py:750-780`

Cloud convenience paths buffer complete objects in memory, often with additional byte/stream copies. Spark footer fallback can download whole files when metadata extraction fails, and per-file view construction increases SQL size and Spark planning/request work. Buffered Arrow result materialization retains all batches before final construction, adding another peak-memory multiplier.

These costs are code-derived; no current large-object benchmark was run. Impact is highest for wide/large Parquet files, many-file queries, constrained DuckDB/Spark workers, and footer-failure storms.

**Remediation:** Use bounded streaming and ranged footer/column reads, spillable scratch files, and explicit memory budgets. Avoid duplicate byte copies and retain Arrow/record-batch streaming through callers. Batch or partition Spark relations instead of creating unbounded per-file views. Add memory, latency, network-byte, and request-count benchmarks for large objects and high file counts, including footer faults.

### K-26 — Medium: Processing's global storage cache defeats fork reset

- **Evidence:** STATIC
- **Locations:** `supertable/processing.py:57-65`, `supertable/storage/storage_factory.py:63-103`

Processing retains its own global storage backend. The storage factory's after-fork reset clears the factory cache, but that does not replace the separate reference held by processing. A child can therefore continue using cloud/client objects inherited across `fork`, including their connection pools and synchronization state.

This can cause hangs, cross-request connection reuse failures, or undefined client behavior under process-based workers.

**Remediation:** Give storage instances one cache owner and recreate all backends after fork, or register every live backend for explicit close/reset. Prefer initializing clients lazily inside each worker. Add a real-client fork test that holds/uses a connection before forking and verifies independent child state.

### K-27 — Medium: Stream-job cleanup suppresses storage failures before deleting locating metadata

- **Evidence:** STATIC
- **Locations:** `supertable/streaming/jobs.py:283-319`

Cleanup catches chunk-deletion errors and proceeds to remove Redis keys/index entries that locate those chunks. Once metadata is gone, leaked objects no longer have a manageable deletion inventory. Expiring manifests have a similar lifecycle risk when storage paths disappear from metadata without a storage reaper.

The result is orphaned data, unbounded storage cost, and possible retention-policy violations rather than a reliable cleanup failure visible to operators.

**Remediation:** Use a durable two-phase deletion record: mark pending, retry storage deletion with backoff, and remove locating metadata only after confirmation or transfer to an inventory-based reaper. Preserve orphan-scan capability. Test partial chunk deletion, expired manifests, worker crashes, and repeated cleanup.

### K-28 — Medium: Monitoring retry/eviction can duplicate or drop telemetry

- **Evidence:** STATIC
- **Locations:** `supertable/monitoring_writer.py:446-488`, `supertable/monitoring_writer.py:500-523`, `supertable/monitoring_writer.py:554-563`

After an ambiguous Redis pipeline failure, retrying every item can duplicate operations that succeeded before the failure. Cache eviction can discard state without draining pending telemetry. The eviction order is insertion order even though the implementation describes LRU behavior, so recently used entries are not necessarily retained.

Metrics can therefore be duplicated, lost, or biased under exactly the failure/load conditions where monitoring is most important.

**Remediation:** Use idempotency keys or per-command acknowledgements, retry only unresolved operations where safe, and expose ambiguous outcomes. Drain or explicitly account for evicted state with dropped-metric counters. Implement real LRU touch ordering or rename/document the policy. Fault-inject partial pipeline execution and saturation.

### K-29 — Medium: Redis availability/configuration guards are incomplete

- **Evidence:** STATIC
- **Locations:** `supertable/redis_connector.py:120-121`, `supertable/redis_connector.py:260-278`

Standalone clients are created without explicit socket/connect timeouts, allowing network faults to hold application threads indefinitely. The configuration text describes strict Sentinel behavior, but Sentinel enabled without hosts can fall back to standalone creation. A misconfigured deployment can therefore hang or connect to an unintended Redis endpoint instead of failing fast.

**Remediation:** Set finite connect, socket, and health-check timeouts with bounded retry/circuit-breaker behavior. Fail configuration validation when Sentinel is enabled without a usable host set; require a separate explicit override for standalone fallback. Test blackholed connections, refused connections, Sentinel discovery failure, and missing-host configuration.

### K-30 — Medium: Supported DuckDB runtime fails the existing 64 MB spill regression

- **Evidence:** REGRESSION
- **Locations:** `supertable/engine/tests/test_duckdb_file_access_lock.py:263-276`

On DuckDB `1.5.6`, `test_the_connection_still_spills_and_builds_its_tables` failed with:

```text
duckdb.duckdb.OutOfMemoryException:
failed to pin block of size 256.0 KiB (61.7 MiB/61.0 MiB used)
```

The focused suite failure was reproduced by an isolated rerun in `1.43s`. The configured regression target is approximately 64 MB, and the observed symptom is OOM rather than successful spill/query completion. The root cause—engine behavior, memory-setting interaction, temporary storage, or test setup—remains unconfirmed. This result does not characterize every spill-enabled workload.

**Remediation:** Reproduce under supported DuckDB versions with detailed memory/temp-directory diagnostics, then correct the engine configuration or test assumptions as evidence dictates. Keep the regression in CI with result assertions, memory-limit verification, and temporary-file/spill telemetry. Do not relax the test merely to hide the OOM.

## 4. Confirmed safeguards and closed historical leads

The review also verified important controls in the current revision. These reduce exposure and should remain covered by regression tests:

- SQL admission rejects non-read statements, multi-statement input, direct table functions, and file-reader bypasses in `supertable/system_query.py`.
- The primary read path pins data files, deletion vectors, and share controls to a snapshot and fails closed when required state cannot be established.
- Empty RBAC table grants no longer become wildcard access; mixed wildcard columns are narrowed or rejected; reserved superadministrator controls are present.
- Current Redis atomic publication checks lock ownership and base leaf version and updates leaf/root state in one script.
- Required deletion-vector reads fail rather than truncating results; tombstone drain precedes merging.
- Prefix-listed table drops, S3 redirect-stream rewind, S3 partial-delete error handling, and atomic local byte/JSON writes are present.

The independent 821-test read/write result is strong evidence for the exercised Redis/DuckDB paths. Spark-specific behavior, live cloud-provider failures, and the findings above require their own acceptance coverage.

## 5. Execution evidence

### Runtime

Tests ran in the available `supertable-spark-thrift:latest` Linux container with the repository mounted read/write for test execution. Relevant installed versions were DuckDB `1.5.6`, Polars `1.44.2`, PyArrow `23.0.1`, SQLGlot `26.33.0`, and pytest `9.2.0`. `pip check` found no broken installed requirements; this was a dependency-consistency check, not a vulnerability scan.

### Results

| Check | Result | Interpretation |
|---|---|---|
| Supplied synthetic probe | **14/14 intended defects observed** | Final output: `{"reproductions": 14, "status": "all observed"}` |
| Live Spark permuted-schema union | **Wrong values observed** | Second row `('b', '2')` instead of `(2, 'b')` |
| Independent read/write correctness suite with disposable Redis | **821 passed in 151.33s** | Covered write correctness, real catalog Lua, access checks, receipts/manifests, drops/lease expiry, and independent SQL comparisons |
| Focused security/publication/audit run | **794 passed, 7 skipped, 14 subtests passed, 1 failed in 282.59s** | Failure was the DuckDB 64 MB spill regression described in K-30 |
| Isolated DuckDB spill regression | **Failed again in 1.43s** | Same block-pinning OOM |
| Broad `pytest supertable` run | **Timed out after 600s around 62%** | No final pass/fail summary |
| Broad rerun with `-x` | **543 passed, 1 failed in 30.60s** | `test_a_missing_part_of_the_vector_stops_the_read` expected `dv-gone`; received `Could not read the data files for table alias 'emp'.` |

The missing-vector test still failed closed: it did not expose rows with deleted vectors. Its failure is an error-message/test expectation mismatch and should be reconciled without weakening the fail-closed assertion. Test selections overlap, so their counts must not be added together.

### Probe command

From the repository root in the Windows/Git Bash environment:

```bash
MSYS_NO_PATHCONV=1 docker run --rm --entrypoint python3 \
  -e PYTHONDONTWRITEBYTECODE=1 \
  -e SUPERTABLE_HOME=/tmp/kimi-st-audit-home \
  -e SUPERTABLE_ORGANIZATION=audit_org \
  -e SUPERTABLE_SUPERUSER_TOKEN=synthetic \
  -e STORAGE_TYPE=LOCAL \
  -e SUPERTABLE_MONITORING_ENABLED=false \
  -e SUPERTABLE_AUDIT_ENABLED=false \
  -v C:/DEV/supertable:/work -w /work \
  supertable-spark-thrift:latest \
  audit/detail/KIMI_FULL_AUDIT_20261222_probe.py
```

A successful defect reproduction prints one JSON observation per check and the final `all observed` status. Assertions fail if the current defective behavior is no longer observed; after remediation, these checks should be converted into ordinary tests that assert the safe behavior.

## 6. Verification limits

- Live S3, MinIO, Azure, and GCS fault injection was not run. Provider findings are based on source review and local/fake-client probes; cross-provider behavior still needs integration coverage.
- One focused live Spark union scenario was run. A complete Spark characterization matrix remains outstanding, especially timestamps, nested values, malicious identifiers, and empty resources.
- No current full benchmark suite or dependency-CVE scan was completed. Performance findings identify code-derived amplification paths rather than invented timings.
- The broad package run timed out and the fail-fast run stopped at its first failure; the project does not have a passing full-suite result from this audit.
- `.env` contents and credential validity were not inspected. Its tracked status is confirmed; actual secret exposure remains unknown.
- The DuckDB OOM is reproducible, but its root cause is unresolved.

## 7. Prioritized remediation plan

1. **Contain Spark correctness exposure.** Disable or constrain Spark for schema-evolved, nested, timestamp-bearing, and empty-resource tables until explicit name-aligned projections, universal identifier quoting, complete timestamp preparation, typed results, and empty relations pass live tests. K-01 is the first release blocker.
2. **Close write and query-integrity gaps.** Remove fail-open legacy publication, fence staging-index replacement, and fix OData continuation validation plus effective-policy fingerprints. Prove safety with concurrency, lease-expiry, and adversarial-input tests.
3. **Protect credentials and audit evidence.** Redact logs/monitoring, assess and rotate any committed credentials, derive audit tenant identity from authenticated state, and rebuild audit verification around the production hash and a trustworthy anchor.
4. **Make administrative and mirror state atomic/correct.** Enforce unique RBAC names transactionally, repair rename ordering, and route MinIO copies through prefix-aware storage methods. Add duplicate detection/migration and prefixed-provider integration tests.
5. **Bound resource consumption and make failures visible.** Cap executors/caches/response capture, make secondary and audit outcomes explicit, add catalog CAS updates, stream/range cloud I/O, reset forked clients correctly, and add durable cleanup/retry state. Validate with provider fault injection, overload tests, and large-object benchmarks.
6. **Restore a clean supported-runtime baseline.** Diagnose the DuckDB 64 MB OOM, reconcile the deletion-vector error-message regression without permitting deleted rows, then run the complete relevant package and integration suites to completion with a recorded final summary.

## 8. Recommended release gates

Before considering the highest-risk items closed, require all of the following:

- Live Spark schema-permutation and malicious-identifier tests prove correct values/types and safe SQL generation.
- Publication and staging fault-injection tests prove that expired/unowned writers cannot publish or replace an index.
- Effective OData policy changes invalidate/reauthorize dependent streams, and crafted continuation identifiers are rejected.
- Secret scanning of synthetic log/monitoring sinks finds no planted credential or signature values; any real exposed credentials are rotated.
- Audit verification validates honest end-to-end batches and rejects modifications with explicit incomplete/no-data states.
- Concurrent RBAC and catalog updates preserve uniqueness and disjoint updates; prefixed MinIO integration copies only the intended keys.
- Resource-limit tests demonstrate bounded threads, memory, response buffering, and finite shutdown under overload.
- The DuckDB spill regression and all other relevant existing tests pass, with the full-suite command and summary retained as release evidence.

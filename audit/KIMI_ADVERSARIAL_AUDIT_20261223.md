# KIMI adversarial audit — 2026-12-23

## Scope and method

- Reviewed revision: **`d31789f`** (`Harden audit, RBAC, monitoring, and storage lifecycle`).
- Fresh review of authentication, RBAC, audit integrity/export, quality scheduling, monitoring lifecycle, SQL admission, storage, streaming, and resource bounds.
- Focused adversarial probes ran against the current source in the project Docker image, using synthetic data, fakeredis, real DuckDB, and in-memory storage. No production data or `.env` contents were used.
- Findings below are additional to the earlier `K-*` findings; the previous fixes were not reissued as new findings.
- Severity reflects impact **and** required preconditions. No Critical issue was reproduced in this pass.

**Standing audit rule:** every future audit must record the exact current commit, rerun current-state probes, carry forward every unresolved or accepted finding, retain fixed findings in the regression ledger, and list current validation failures separately from confirmed defects. The ADV table is the newly reproduced set; the register at the end supplies the broader current-state context. No audit proves that unlisted defects are absent.

## Newly reproduced findings, criticality descending

| ID | Criticality | Finding | Main impact | Evidence |
|---|---|---|---|---|
| ADV-01 | **High** | Auth-token validators accept disabled, expired, or malformed-state tokens | Authentication/revocation bypass | Reproduced |
| ADV-02 | **High when an attacker can write audit storage** | Audit proofs are self-authenticated; events and proofs can be forged together | Forged audit history verifies as valid | Reproduced |
| ADV-03 | **High where less-trusted callers can invoke quality configuration** | Schedule/config setters have no actor gate, but enabled profiling runs as `superadmin` | Unauthorized configuration and privileged resource consumption | Reproduced |
| ADV-04 | **Medium** | Case-variant direct role creation bypasses the superadmin deletion guard | Loss of the lake's only superadmin and administrative lockout | Reproduced |
| ADV-05 | **Medium** | Monitoring whole-list drain deletes entries without durable disposition | Malformed entries and crash-before-persist lose telemetry | Reproduced |
| ADV-06 | **Medium** | Per-event dedup keys have uncapped cardinality within their TTLs and survive source cleanup | Redis memory growth and eviction/OOM risk | Reproduced |
| ADV-07 | **Medium** | DuckDB pools grow with concurrent readers by default | Memory/thread exhaustion during bursts | Reproduced structurally |
| ADV-08 | **Medium** | An unknown SOC 2 criterion exports every category | Over-broad disclosure and incorrect evidence reports | Reproduced |
| ADV-09 | **Medium** | SOC 2 action filtering happens after the 50,000-row category cap | Matching events silently disappear from compliance exports | Reproduced |
| ADV-11 | **Medium** | Audit retention can trim entries while a consumer group has unread or pending work | Loss of audit events before every consumer has processed them | Found during remediation review; real-Redis state sequence confirmed |
| ADV-10 | **Low** | CSV export preserves spreadsheet-formula prefixes | Formula execution/data exfiltration when an administrator opens a crafted export | Reproduced |

## Detailed findings

### ADV-01 — High: token validity and revocation checks are inconsistent

**Locations**

- `supertable/redis_catalog.py:3145` — `validate_auth_token` checks only `HEXISTS`.
- `supertable/redis_catalog.py:3156` — the full validator applies additional state checks.
- `supertable/redis_catalog.py:3181` — `bool("false")` evaluates true.
- `supertable/redis_catalog.py:3184` — an invalid expiry is converted to `0`, meaning no expiry.

**Reproduced behavior**

- A token created with `enabled=False`: boolean validator `True`, full validator `None`.
- A token whose expiry is in the past: boolean validator `True`, full validator `None`.
- Stored metadata with `enabled="false"`: accepted by the full validator.
- Stored metadata with `expires_ms="garbage"`: accepted by the full validator.

A host that uses the boolean API as its authentication guard accepts revoked and expired credentials. Corrupt or migrated metadata can also bypass the full validator's state checks.

**Required correction**

Use one validation implementation for both APIs, normalize enabled values explicitly (`true/false/1/0` and booleans), fail closed on malformed enabled/expiry fields, and add disabled/expired/string/malformed regression cases.

### ADV-02 — High under the storage-attacker model: audit history can be forged end to end

**Locations**

- `supertable/audit/chain.py:151` — the proof root is an unkeyed SHA-256 over instance heads.
- `supertable/audit/writer_parquet.py:228` — the proof is written beside the audit data it purports to authenticate.

**Reproduced behavior**

The probe changed an event's detail, recomputed batch hashes, chain heads, and the Merkle root, and passed the modified batches and proof to `verify_chain_integrity`. Result:

```text
forged detail: FORGED: privileged action removed
verification: valid valid= True
```

The current verifier detects incomplete or inconsistently modified data, but all material needed to produce a consistent forgery is available to the same storage writer. There is no external anchor, signature, or keyed authenticator.

**Required correction**

Sign each daily proof with a separately managed key or publish its root to an independent append-only trust anchor. Verification must retrieve the trusted root from that separate domain. Document that the current helpers provide corruption detection, not storage-attacker resistance, until then.

### ADV-03 — High where exposed: quality configuration lacks authorization before privileged scheduling

**Locations**

- `supertable/quality/config.py:165`, `:186`, `:365`, and `:393` — global/table configuration and schedule setters do not use `_require_table_authority`.
- `supertable/quality/scheduler.py:57` — profiler identity is `superadmin`.
- `supertable/quality/scheduler.py:605` and `:735` — profiling executes with that identity.

**Reproduced behavior**

A `DQConfig` constructed with `actor_role_name=None` successfully enabled scheduling and enabled a global check in Redis. Both setters returned `True` and the stored values were observable.

The repository does not itself install an HTTP application around these methods, so exposure depends on the host. Where a host exposes them to a less-trusted caller, that caller can enable recurring privileged scans and cause resource consumption and metadata/history production.

**Required correction**

Require an actor and appropriate WRITE/CONTROL authority for every configuration and schedule mutation, including global/wildcard scope. Keep the explicit scheduler-start requirement and test deny-by-default with no actor and insufficient roles.

### ADV-04 — Medium: case-variant role type bypasses the final superadmin delete guard

**Locations**

- `supertable/redis_catalog.py:1125` — create normalizes a local `role_type` variable but serializes the original `role_data` value.
- `supertable/redis_catalog.py:1214` — deletion compares the stored value to lowercase `superadmin` without normalizing it.

**Reproduced behavior**

Directly creating the first role with `role="SuperAdmin"` and `role_name="superadmin"` produced a role discoverable through the superadmin type index. `rbac_delete_role` then returned `True`, and the role was gone.

The manager path normalizes through `RoleType`, so this finding concerns the direct catalog path, whose own contract says the invariants hold for direct callers.

**Required correction**

Validate and normalize role types before serialization in every catalog write. Also normalize inside the Lua guard (`role_type:lower()`) as defense in depth. Add mixed-case create/delete regression coverage.

### ADV-05 — Medium: whole-list monitoring drain deletes entries without durable disposition

**Locations**

- `supertable/monitoring/partitions.py:151` — malformed/non-object entries are skipped.
- `supertable/monitoring/partitions.py:347` and `:352` — the drain handle is deleted after parsing.

**Reproduced behavior**

A partition containing two valid JSON objects and `not-json` returned only the two valid objects. Both source and drain keys were then absent:

```text
returned: [{'valid': 1}, {'valid': 2}]
source exists: 0
drain exists: 0
```

The malformed entry is permanently lost and the caller receives no error/count indicating the loss. The same ordering leaves a second loss window: after the function returns its rows, the drain key is already deleted; a caller crash or exception before durable persistence loses the whole returned batch. No caller acknowledgment participates in deletion.

**Required correction**

Preserve or quarantine malformed raw entries and report counts explicitly. Delete the source only after all entries have a durable disposition. Apply the same rule to chunked draining.

### ADV-06 — Medium: idempotency markers outlive their source data and have no count cap

**Locations**

- `supertable/audit/writer_redis.py:39` and `:162` — one dedup key per audit event.
- `supertable/audit/writer_redis.py:237` — stream trimming does not remove those keys.
- `supertable/monitoring_writer.py:131` and `:468` — one dedup key per monitoring metric.
- `supertable/monitoring/partitions.py:257` — partition drain does not remove dedup markers.

**Reproduced behavior**

- Writing 100 audit events created 100 dedup keys. Trimming all 100 stream entries left all 100 dedup keys with their 24-hour TTL.
- Draining a monitoring partition removed its list while its dedup marker survived with approximately seven days remaining.

TTLs bound lifetime, not cardinality. At sustained high event rates, marker memory can exceed the retained stream/list itself. Redis eviction under memory pressure would also weaken idempotency before nominal TTL expiry.

**Required correction**

Use bounded/bucketed idempotency state or deterministic identifiers supported by the sink. Define marker cleanup with partition/stream cleanup, and add cardinality and memory-budget tests under representative event rates.

### ADV-07 — Medium: DuckDB connection pools have no default concurrency ceiling

**Locations**

- `supertable/config/settings.py:313` — `SUPERTABLE_DUCKDB_POOL_MAX=0` by default.
- `supertable/engine/duckdb.py:463` — a nonpositive cap allows a new database whenever all existing databases are occupied.

**Reproduced behavior**

Sixty-four leases with distinct reader identities produced 64 pool entries:

```text
pool databases after 64 concurrent readers: 64
```

Each real database can subsequently allocate its own memory limit, engine threads, caches, and views. Idle TTL cleanup runs only on later pool activity, so a process that stops reading after a burst retains the first database and has no timer-based global sweeper.

**Required correction**

Set a finite production default based on workload/memory, or enforce admission through a real query concurrency limiter. `SUPERTABLE_MAX_CONCURRENCY` is declared but no enforcement use was found. Add a burst test that measures connections, engine threads, and resident memory.

### ADV-08 — Medium: unknown SOC 2 criteria fail open to an all-category export

**Location**

- `supertable/audit/export.py:147` — an unknown criterion selects `{"category": None, "actions": []}`.

**Reproduced behavior**

Calling `export_soc2_evidence(..., criteria="NOT-A-CRITERION")` queried with `category=None` and returned the synthetic privileged system event. The documented supported criterion set is therefore not enforced.

**Required correction**

Reject unknown criteria with `ValueError` before querying. Add a test proving no query or export occurs for an unsupported value.

### ADV-09 — Medium: action filters are applied after category limits

**Location**

- `supertable/audit/export.py:154` and `:159` — each category is capped at 50,000 rows.
- `supertable/audit/export.py:181` — action filtering occurs only afterward.

**Reproduced behavior**

A synthetic authentication history held one oldest `login_failure` and 50,000 newer `login_success` events. The CC7.2 export returned only `b"\n"`: the matching event was outside the raw category cap and was never considered.

**Required correction**

Apply action predicates inside the audit query before the limit. If the reader needs combined category/action support, implement it there rather than post-filtering capped pages. Add a test with the match beyond the first raw page.

### ADV-11 — Medium: audit retention can outrun consumer processing

**Location**

- `supertable/audit/writer_redis.py` — the original `trim_acknowledged` guard skipped trimming only when a group had both pending entries and positive lag.

**Confirmed behavior**

A group with unread entries has `pending=0, lag>0`; a group whose newest entry is delivered but unacknowledged has `pending>0, lag=0`. Both states passed the original guard. Real Redis 7.2 produced both states in the verification sequence. Trimming in either state could remove stream content before all groups had processed it. Unknown lag also needs fail-closed handling because consumer progress cannot then be established.

**Implemented correction**

Refuse retention when any group has pending entries, positive lag, or unknown lag. Keep the established `0` return on Redis errors, remove expired entries in 1,000-entry pages, and remove each corresponding dedup marker atomically with its stream deletion. Unit tests cover all unsafe group states and error handling; the live sequence verifies unread, pending, acknowledged, and dedup cleanup behavior.

### ADV-10 — Low: CSV exports permit spreadsheet-formula injection

**Location**

- `supertable/audit/export.py:48` — values are passed directly to `csv.DictWriter`.

**Reproduced behavior**

An actor username beginning `=HYPERLINK(...)` and a detail beginning `+1+2` were emitted unchanged apart from CSV quoting. Spreadsheet programs can still interpret quoted cells as formulas.

Exploitation requires attacker-controlled event fields and an administrator opening the CSV in formula-evaluating software, hence Low.

**Required correction**

Offer a spreadsheet-safe CSV mode that neutralizes leading `=`, `+`, `-`, `@`, tab, and carriage-return characters, or emit XLSX with cells explicitly typed as text. Document the mode at the export boundary.

## Closed adversarial leads

- Tested DuckDB file reads, LATERAL file readers, engine-state reads, Java reflection, and multi-statement input were all refused by `system_query`.
- The Casablanca test failure was investigated separately. DuckDB 1.5.6 and Python's zone database disagree on the sampled 2032 offset; the current bound matches DuckDB's runtime reading. This pass did not demonstrate a pruning error from that discrepancy.
- Earlier `K-*` fixes were treated as history, not copied into this new list.

## Remediation order

1. Unify and harden token validation (ADV-01).
2. Establish an independent audit-proof trust anchor (ADV-02), and gate all quality configuration (ADV-03).
3. Normalize role types at the catalog/Lua boundary (ADV-04).
4. Stop malformed-drain deletion and cap/filter compliance exports correctly (ADV-05, ADV-08, ADV-09).
5. Put cardinality and concurrency budgets around dedup markers and DuckDB pools, and close the audit-retention consumer guard (ADV-06, ADV-07, ADV-11).
6. Add spreadsheet-safe export handling (ADV-10).


## Remediation outcome

All eleven ADV findings have been remediated in the working tree based on `d31789f`. The original findings above remain unchanged as the audit record; this section records their current disposition.

| Finding | Implemented correction | Regression evidence |
|---|---|---|
| ADV-01 | Both token APIs use the full validator. Disabled/expired tokens and malformed enabled, expiry, and container values fail closed. | `supertable/tests/test_auth_token.py`; authentication/RBAC focused run |
| ADV-02 | Daily proofs carry HMAC-SHA-256 signatures over all proof fields using the separately managed `SUPERTABLE_AUDIT_PROOF_KEY`. Missing trust material is `incomplete`; mismatches are `invalid`. | `supertable/audit/tests/test_integrity_regressions.py` and delivery regressions |
| ADV-03 | Global/table quality configuration and schedule mutations require an actor with the existing WRITE authority; global operations require `*`. | `supertable/tests/test_quality_rule_authority.py` |
| ADV-04 | Role creation normalizes the stored type, and the Lua superadmin guards normalize stored case before comparison. | `supertable/rbac/tests/test_atomic_names.py`; real-Redis differential run |
| ADV-05 | Malformed monitoring records raise; whole-list drains retain their handle until explicit acknowledgment after persistence. | `supertable/tests/test_monitoring_partitions.py` and reliability regressions |
| ADV-06 | Audit trimming removes corresponding dedup markers in bounded pages; monitoring acknowledgment and completed chunk iteration clean their markers. | Audit delivery and monitoring partition/reliability tests |
| ADV-07 | `SUPERTABLE_DUCKDB_POOL_MAX` defaults to four per pool. Zero remains an explicit unlimited override. | Settings, bounded-resource, and engine pool tests |
| ADV-08 | Unsupported SOC 2 criteria raise before any audit query. | `supertable/audit/tests/test_export_regressions.py` |
| ADV-09 | Category/action predicates are applied by `query_audit_log` before each per-query cap. | Export regression with a matching event beyond the unfiltered cap |
| ADV-11 | Retention refuses pending, unread, or unknown-lag consumer groups; safe Redis-error returns are preserved. | Pending/lag/error unit tests and real-Redis unread → pending → acknowledged sequence |
| ADV-10 | CSV text values with spreadsheet formula-leading characters are apostrophe-prefixed. | Export formula-prefix regression cases |

Additional current-state work added bounded Parquet-footer reads through `StorageRangeReader`, accurate OData engine diagnostics, Delta checkpoints every ten versions, and recoverable quality-history replay with stable-ID native upserts. The replay also handles null nested totals, preserves failed batches, counts the actual source/recovery backlog, and retains rows arriving during recovery for the next pass.

## Current-state register

This section prevents the ADV list from being mistaken for a complete inventory of everything that needs attention. It records prior dispositions, baseline validation failures and their resolution, and documented operational risks. Future audits must update this register against the newest commit rather than starting a disconnected list.

### A. Earlier K-findings and their disposition at `d31789f`

These are retained for regression history. They are not additional open ADV findings.

| Finding | Issue abbreviated | Current disposition |
|---|---|---|
| K-01 | Spark positional unions | Fixed and regression-tested |
| K-02 | Spark identifier escaping | Fixed and regression-tested |
| K-03 | Spark timestamp failure handling | Fixed and regression-tested |
| K-04 | Spark nested/interval result types | Fixed and regression-tested |
| K-05 | NaN-to-NULL conversion | Fixed and regression-tested |
| K-06 | Legacy non-atomic publication | Fixed; atomic publication required |
| K-07 | Staging lease/index replacement | Fixed and lease-expiry tested |
| K-08 | OData continuation escaping | Fixed and regression-tested |
| K-09 | OData share-policy fingerprint | Fixed and regression-tested |
| K-10 | Spark secret/log redaction | Fixed and regression-tested |
| K-11 | Development `.env` contents | **Accepted by the user** for development; not fixed and not inspected in this audit |
| K-12 | Audit hashing/verification mismatch | Fixed; ADV-02 records the separate external-trust limitation |
| K-13 | Caller-selected audit tenant | Fixed and spoofing-tested |
| K-14 | Atomic RBAC names/indexes | Fixed with scripts and real-Redis concurrency tests |
| K-15 | MinIO mirror prefix | Fixed and regression-tested |
| K-16 | Audit/streaming/metadata resource bounds | Fixed for the listed resources; ADV-06/07 identify other resource domains |
| K-17 | Full 5xx response buffering | Fixed with bounded streaming capture |
| K-18 | Hidden secondary-output failure | Fixed with explicit output status |
| K-19 | Audit delivery/query loss | Fixed for queue/sink/query paths tested; ADV-08/09 cover export-specific gaps |
| K-20 | Concurrent root/mirror/engine updates | Fixed and concurrency-tested |
| K-21 | Local storage containment | Fixed with traversal/symlink tests |
| K-22 | Failed statistics footer accounting | Fixed and regression-tested |
| K-23 | Spark fleet eligibility mismatch | Fixed and routing-tested |
| K-24 | Spark empty-table SQL | Fixed and regression-tested |
| K-25 | Cloud/Spark request and memory amplification | Addressed for the listed read/setup paths; object-footer work remains an operational risk below |
| K-26 | Fork storage-cache reset | Fixed and process-tested |
| K-27 | Stream cleanup ordering | Fixed and failure-tested |
| K-28 | Monitoring retry/LRU behavior | Fixed for duplicate retry/eviction; ADV-05/06 cover drain/marker lifecycle |
| K-29 | Redis timeout/Sentinel guards | Fixed and socket/Sentinel tested |
| K-30 | DuckDB 64 MB spill regression | Fixed and validated in the prior remediation run |

### B. Baseline validation failures and resolution

The complete remediation run immediately before commit `d31789f` reported **14,138 passed, 34 skipped, and 21 failed**. The new Redis-key reflection failure was corrected before that commit, and `test_redis_key_prefix.py` subsequently passed **221 tests**. The other **20 failures have now been dispositioned and their focused regressions pass**. They were not promoted to confirmed ADV defects without production-impacting evidence. The original triage is retained below:

| Group | Count | Current interpretation |
|---|---:|---|
| `engine/tests/test_a_tables_files_and_vector_are_one_view.py::test_a_missing_part_of_the_vector_stops_the_read` | 1 | Error-behavior expectation mismatch; review against the intended file-error contract |
| `engine/tests/test_presign_fallback_and_materialised_reads.py::test_without_a_storage_to_sign_with_the_read_fails_and_brings_no_row_back` | 1 | Error-message expectation mismatch |
| `tests/test_a_polars_column_is_handed_to_arrow_with_its_own_rows.py::test_only_the_chunk_that_needs_it_is_laid_out_anew` | 1 | Conversion/rechunk expectation mismatch; performance behavior needs remeasurement |
| `tests/test_a_query_reads_its_role_once.py` | 15 | Legacy RBAC error-type/message compatibility: four constructor cases, six lookup cases, mixed states, and four failure cases |
| `tests/test_an_access_check_is_made_on_one_read_or_on_five.py::test_the_four_reads_of_a_query_are_what_they_were` | 1 | Legacy RBAC error-message compatibility |
| `tests/test_each_end_of_a_range_is_padded_with_its_own_dates_offsets.py::test_a_range_covers_both_its_ends_wherever_they_lie[Africa/Casablanca]` | 1 | DuckDB 1.5.6 and Python zone data disagree for the sampled 2032 date; see the closed-lead analysis above |

A red compatibility assertion alone was not treated as evidence of a security vulnerability. The explicit compatibility allowlists preserve the intended safe RBAC error contract, and the engine, Polars, and timezone groups were rerun successfully.

### C. Documented operational risks: disposition after remediation

These items were retained separately from the reproduced ADV findings. Their current dispositions are:

| Area | Current disposition |
|---|---|
| Artifact reclamation | **Open policy/destructive-operation gap.** Old snapshot/write resources can still accumulate without a general vacuum policy. Retention periods, legal holds, and deletion safety need an explicit policy before implementation; no destructive cleanup was introduced by this remediation. |
| Object-store mirror schema reads | **Implemented, locally verified.** Shared Parquet metadata reads use bounded `StorageRangeReader` requests; custom backends without range support retain the whole-file fallback. Live cloud-provider I/O was not measured. |
| Delta log growth | **Implemented, PyArrow-verified.** Every tenth Delta version writes a Parquet checkpoint containing protocol, metadata, and current add actions; due checkpoints remain retryable. Live Delta-runtime interoperability remains unverified because the available Spark installation lacked the Delta runtime and dependency resolution failed. |
| Iceberg interoperability | **External validation remains.** S3/GCS/Azure URL forms and the distinct `iceberg-lite` fallback still need provider-backed reader tests. This is a validation gap, not a demonstrated corruption defect. |
| Quality history fallback | **Implemented and live-verified.** The scheduler replays the retained Redis fallback through a recovery handle with stable-ID upserts. The source remains capped at 1,000 rows, so hosts must run replay and monitor backlog during prolonged native-write outages. |
| Host-managed maintenance | **Deployment responsibility remains.** Staging consumption, quality scheduling, monitoring drain/acknowledgment, audit retention, and proof production require host integration. Proof signing also requires an independently managed `SUPERTABLE_AUDIT_PROOF_KEY`. |
| OData diagnostics | **Fixed.** The latest execution telemetry wins; absent telemetry reports `unknown`. Timeout checks still occur during batch iteration, after stream setup. |
| Schema/file edge case | **Closed by current code.** The writer removes a column when its last containing file leaves the table, and the estimator rejects an undeclared column before execution; `docs/TODO.md` already records this item as complete. |

`docs/TODO.md` also contains historical statements contradicted by current code (for example, legacy publication and audit hashing). Those statements are not carried forward as open bugs; current source and executable evidence take precedence.

## Verification record

- Final complete `pytest supertable`: **14,218 passed, 34 skipped, 39 subtests passed** in 512.69 seconds, against the completed remediation code.
- Quality authorization/history/scheduler focused group: **86 passed**. Audit retention, monitoring, and replay focused group: **90 passed**. The complete audit package then passed **160 tests** against the final retention code.
- Real Redis plus native Parquet quality recovery: null nested totals retained their top-level row count; a failed batch survived, retry was idempotent, mid-replay arrivals remained pending, and duplicate stable IDs produced one logical native row.
- Real Redis 7.2 audit retention: unread and pending entries survived, acknowledged entries were trimmed, and their dedup markers were removed.
- Earlier affected-suite validation included **821 real-Redis standalone tests** and **680 differential RBAC tests**. The later replay and retention changes received the separate live checks above.
- Final static/package checks: **402 Python files parsed**, `git diff --check` passed, and the `supertable-3.5.9` wheel built successfully from the final source in a temporary directory.
- A separate broad `pytest tests` run was not green and was stopped after triage began. Its first failure, `test_a_table_whose_files_agree_is_read_as_it_was`, expected no reflected expression columns but observed `n`; the exact failure was reproduced on isolated baseline `d31789f`. It is a pre-existing characterization failure, and the remaining root-suite failures were not triaged or represented as passing.

## Audit completeness statement

This report preserves the known current-state context, but no finite adversarial review can establish that every defect has been found. It records **eleven findings and their remediation**, earlier finding dispositions, baseline validation failures and their resolution, live verification, and the remaining external/deployment responsibilities for future audits.

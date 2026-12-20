# P1 completion record — 10de6b9

Baseline: P0 handoff at `e3bd639`; P1 implementation candidate `10de6b97aba22e01bed25db16e55158e7c9de9bc`.

P0 commits and `audit/P0_COMPLETION_d5cb7a6.md` were verified before this stage. Existing user fixture changes were preserved and not staged.

## Per-cluster evidence

| Cluster | Commit(s) | Implementation and verification outcome |
|---|---|---|
| M2 + M6 + KIMI-07 | `109a6df`, test migration `bb791c0` | Default publication now requires a lock token and a valid two-version atomic receipt; missing methods, malformed responses, and uncertain lock checks publish nothing. 84 focused/migrated tests and 444 commit tests passed, including real Redis. Compaction mocks now return explicit atomic receipts and never call the legacy methods. |
| M3 | `6d38395` | Lua updates validate JSON but replace only top-level `version`/`ts` spans. Real Redis preserves empty arrays, >2^53/2^63 metadata integers, decimals, Unicode, nulls, nested duplicates, and strings containing field names. Invalid/missing/duplicate/unsafe versions fail with no mutation. 454 real-Redis/differential tests passed. |
| KIMI-02 | `7d44669`, `535bb33` | Declared or computed nested results route to DuckDB; unsupported Spark wire types raise `UnsupportedSparkResultType`; buffered and streaming reads retry on DuckDB and report it correctly. Complex Thrift array/map/struct metadata is recovered, and direct buffered execution is guarded too. Focused/routing/wire tests plus real-Thrift nested refusal passed. |
| KIMI-03 | `2a6975b` | Required SET, footer, DESCRIBE, and wrapper failures abort Spark. Every file footer is read; conflicting units explicitly require DuckDB. No unknown metadata path guesses at `__timestamp__`. Focused failure injection passed, and real Thrift returned nanosecond timestamps as timestamps. |
| M7 | `e71088b` | Owned and unowned deletion scripts remove schema and the table's own `meta:table_names` membership in the fenced operation. Real-Redis retry and sibling tests passed, plus 24 neighboring drop/generation tests. |
| KIMI-09 | `fc88c8a`, `10de6b9` | `SecondaryOutputError` carries `CommitOutcome.PUBLISHED`, operation ID, snapshot path, and failed outputs. A durable current repair record per table supports locked, idempotent recovery without rerunning the append. O(1) cleanup replaced an initial SCAN design. Focused schema/Delta/Iceberg/Parquet and recovery tests passed; persistent mirror/deletion and lost-reply core scenarios now prove repair and exact rows. |
| S12 | `a9365c3`, building on P0 `f08c563` | Central recursive redaction now also covers production JSON/text formatter messages, structured fields and traces, writer lineage JSON, and plan-cleanup errors. Production probes and all P0 boundary regressions passed. |
| S8 | `1035778` | Empty/whitespace/malformed filters fail closed. Empty markers survive every catalog normalization layer so they can be refused. Non-boolean array/literal predicates are rejected. Intentional unrestricted shares migrate to explicit `TRUE` in the snapshot payload. 309 focused/characterization/admission tests passed. |
| M4 | `5c6f84f`, test isolation `fefbcf4` | S3/MinIO/Azure/GCS and the fake store return logical listing paths through one `_without_base` guard; list→exists/read/delete and chained listing no longer double-prefix. Full storage suite: 420 passed. Live S3-compatible list/read/delete and containment probe passed. |

## Verification totals and infrastructure

- Full core against real disposable Redis: **821 passed** in 153.75 s.
- P1 targeted matrix: **801 passed, 1 skipped**; the skip was the opt-in live object-store module in the default run.
- Real Spark 3.5.10 HiveServer2 Thrift: **4 passed**, covering hostile identifiers, evolved schemas/tombstones, nested-result refusal, and nanosecond timestamps.
- Disposable Moto S3 HTTP service: **1 passed** for containment and logical listing round trips.
- No production bucket, Spark cluster, Redis, or credential was used.

## Shared-state evidence

A neighboring characterization run initially failed `test_a_first_write_that_fails_has_stored_nothing_for_its_table` after unrelated shared-state changes; the same test passed in isolation, and the subsequent complete real-Redis core run passed 821/821. No failing test was deleted or skipped to obtain that result.

## Remaining limitations / external actions

- Vendor-specific MinIO server verification and real AWS/Azure/GCP accounts were not used; only disposable S3-compatible HTTP verification is claimed.
- Credential rotation for any historically committed `.env` value remains an **external operator action** and is not marked complete.
- The repository was remediated in the isolated workspace copy, preserving unrelated source-tree changes.

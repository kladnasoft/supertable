# P2/P3 completion record — aea5ed0

Candidate at the end of this stage: `aea5ed0d59752bc48c40e2a7eb003db3802f35ca`.
Previous P1 record: `audit/P1_COMPLETION_10de6b9.md` at `e5c8fe5`.
All five issue clusters were implemented sequentially with failing-before evidence.

## Issue commits and outcomes

| ID | Implementation commit | Changed files | Before | After |
|---|---|---|---|---|
| KIMI-04 | `f5fce9a` | `engine/spark_fallback.py`, `engine/engine_common.py`, empty-table unit and characterization tests | 10 focused failures: forced Spark/AUTO selected Spark for schema-only snapshots | 93 focused/neighbor passes; projections, aggregates, primitive/nested schemas, multiple empty tables, and joins route deliberately to DuckDB. The neighboring file oracle exposed and fixed `Time` -> `TIME_NS` typing. |
| KIMI-05 | `b1cd361` | `engine/executor.py`, new `engine/spark_eligibility.py`, `redis_catalog.py`, `engine/tests/test_engine_routing.py` | 8 focused failures, including the 500-byte gap and both read modes | 44 routing/fallback/timestamp passes; shared active/min/max predicate, malformed thresholds ineligible, forced Spark retains separate behavior. |
| PERF-P2 | `27d8627` | `data_reader.py`, `engine/arrow_result.py`, query/reader tests, reusable stream double, `benchmarks/query_sql_materialization.py` | 6 new streaming/row-cap tests failed; old path used a Polars result frame and then Python rows | 184 focused conversion/reader passes, 82 isolated characterization passes, 52 SHOW STATS/query semantic passes (the latter file total after its added probe), and 2 legacy query tests. Results are built from normalized Arrow values in 8,192-row chunks, with no full Polars result frame. |
| PERF-P9 | `bf39746` | `processing.py`, direct-read and read-ahead tests, `benchmarks/parquet_head_compaction.py` | 9 focused failures: one existence call per read; required errors could be suppressed by the preprobe | 9 direct-read passes and 760 neighboring Parquet/compaction/tombstone/stats passes. Actual reads distinguish absence, current-snapshot absence, and backend/corruption errors. Optional leniency and stats cache behavior are preserved. |
| KIMI-10 | `571f253` | `processing.py`, new `test_statistics_failed_footers.py`, statistics recovery characterization | 6 unit failures and 1 end-to-end failure: selected failed files were counted as handled | 254 unit/statistics passes and 9 end-to-end recovery/pruning passes. Per-file outcomes count attempted failures plus unattempted files; repeated passes recover and clear the marker only when complete. |
| Test isolation | `aea5ed0` | `test_spark_empty_tables_fall_back_end_to_end.py` | Monkeypatch string depended on import order | Direct class patch; 63 targeted characterization tests pass. |

## Performance evidence

Benchmarks used the same Linux container images, fixed synthetic data, warm-up, 20 measured repetitions, linear p95 interpolation, `tracemalloc` Python peaks, and sampled process RSS. JSON response/output digests matched for every repetition and matched the pre-change baseline digests.

### PERF-P2 — `query_sql`

| Dataset | Lane | Median wall | p95 wall | Median Python peak | Median RSS peak |
|---|---|---:|---:|---:|---:|
| 96,000 × 11 | old | 0.859113 s | 0.936574 s | 63,253,410 B | 435,628,032 B |
| 96,000 × 11 | new | 0.554730 s | 0.572386 s | 50,733,284 B | 423,026,688 B |
| 96,000 × 24 | old | 1.386886 s | 1.416502 s | 111,300,994 B | 571,111,424 B |
| 96,000 × 24 | new | 0.976982 s | 1.013665 s | 89,415,908 B | 535,863,296 B |

Reductions: 35.43%/38.89% median/p95 and 19.79% Python peak for 11 columns; 29.56%/28.44% and 19.66% for 24 columns. Both response digests are identical old/new (`35d1fd…c554`, `937207…10b8`).

### PERF-P9 — 64-file × 32-row compaction

| Backend | Lane | Median wall | p95 wall | Median Python peak | exists calls | HEAD requests |
|---|---|---:|---:|---:|---:|---:|
| Local | old | 0.118057 s | 0.123825 s | 209,058 B | 64 | 0 |
| Local | new | 0.096468 s | 0.100442 s | 145,830 B | 0 | 0 |
| Disposable Moto S3 via Minio SDK | old | 0.549036 s | 0.571508 s | 233,110 B | 64 | 65 |
| Disposable Moto S3 via Minio SDK | new | 0.310479 s | 0.326418 s | 169,638 B | 0 | 1 |

Median/p95 reductions: local 18.29%/18.88%; S3-compatible 43.45%/42.88%. Python peak fell 30.24%/27.23%. Every compaction still performed 64 reads and produced digest `543693…d7`. The remaining S3 HEAD is the independent `size()` request for the newly written output, not a source read probe.

## Stage verification

- Complete real-Redis core: **821 passed**, 151.95 s.
- Expanded targeted unit gate: **467 passed**.
- Targeted characterization gate after order-independent test repair: **63 passed**.
- Real Spark 3.5.10 HiveServer2/Thrift: **4 passed**.
- No test was deleted or skipped to obtain these results.

A mixed unit-plus-characterization invocation repeatedly caused raw-file oracle paths to disappear because of shared/mock state. Affected characterization files were rerun in a separate process and passed. Both the combined failure and isolated pass logs are retained under `audit/remediation_evidence_20261220/`. Four unrelated writer tests in `test_supertable_all.py` were also observed using pre-atomic-publication test doubles in a combined run; they remain visible for final full-tree repair, not counted as P2/P3 passes.

## Infrastructure and limitations

- Real Redis ran in each disposable Linux test container.
- Real local Spark/HiveServer2 ran for the four Thrift probes. Empty Spark requests deliberately route to DuckDB; no incomplete Spark view SQL is emitted.
- Object-store performance used a real HTTP S3-compatible Moto service through the production Minio client/backend. This is not real MinIO and not an AWS account.
- Real MinIO and AWS/Azure/GCP behavior remain UNVERIFIED. Credential rotation remains an external operator action.
- The final full `tests` + `supertable` coverage matrix, all-37-regression map, and fresh code-only audit belong to the next gate and are not claimed here.

Evidence: `audit/remediation_evidence_20261220/{p2_p3_*,kimi04_*,kimi05_*,kimi10_*,perf_p2_*,perf_p9_*}`.

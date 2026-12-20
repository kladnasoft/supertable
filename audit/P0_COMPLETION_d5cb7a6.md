# P0 completion record — d5cb7a6

Baseline: `a8fb0d4a8f1c2ec9a0d88e92b2b1b140e353dba7`.
Candidate at this gate: `d5cb7a62bfe30dd32999c5356dab4e7f87428b0e`.

All execution occurred in the isolated workspace copy. Existing fixture changes and untracked planning/audit files were not staged.

## Issue evidence

| ID | Commit(s) | Changed implementation/tests | Before → after evidence | Live verification / limitation |
|---|---|---|---|---|
| KIMI-08 | `75bb7a6`, live proof in `d5cb7a6` | `engine/spark_thrift.py`; `test_spark_identifier_safety.py`; `test_spark_thrift_live_remediation.py` | 20 failed / 1 passed → 47 focused and neighboring tests passed | 8 real local-Spark probes and 2 real Spark 3.5.10 HiveServer2 Thrift probes passed. Hostile names remained one identifier and retained their values. |
| S4 | `ece0a3b` | `.gitignore`; index removal of `.env`; Spark logging; shared text redaction; `test_spark_secret_logging.py` | Synthetic access/secret markers captured in logs and exception echo → 10 tests passed; markers absent | `.env` is absent from the index and ignored. Its local contents were not read or printed. **Credential rotation remains an external operator action and is not marked complete.** No history rewrite was performed. |
| KIMI-01 | `20bd08c`, `0e152d4`, live proof in `d5cb7a6` | `spark_thrift.py`; schema-union and live tests; updated mock schemas in `test_engine.py` | Positional-union test failed; real Spark then rejected `UNION ALL BY NAME` → explicit name-aligned projections passed | Reordered/added/missing columns, typed NULLs, numeric widening, incompatible values, system columns, and tombstones passed on real Spark. Two direct Thrift scenarios passed. |
| S5 | `f08c563` | Central recursive redactor; `Settings.__repr__`; monitoring/profile/API error boundaries; Spark plan persistence; focused boundary tests | 9 failed / 2 passed → 45 focused and neighboring tests passed | Synthetic URL signatures, passwords, bearer tokens, connection strings, and JSON fields were absent from every tested output. Fail-closed, false-positive, and size-bound tests passed. |
| S3 | `c380a5c`, integration test in `05ceeca` | Local and S3/MinIO/Azure/GCS policy; fake store; explicit-root fixture migration; live object-store probe | 46 failed / 2 passed → full storage suite 415 passed | Local traversal/absolute/symlink tests passed. One network S3-compatible test passed using a disposable Moto HTTP service and bucket. MinIO image pulls were blocked by registry authorization, so vendor-specific MinIO verification remains unverified; no real cloud account was used. |
| KIMI-06 | `03a42c1` | `data_reader.py`; existing expectations plus `test_query_sql_nonfinite.py` | 5 failed / 8 passed → 111 reader/query tests passed | Python buffered/streaming behavior retains raw floats. MCP `query_sql` tags NaN/±Infinity as `{"$number":"nan"}`, `{"$number":"+inf"}`, `{"$number":"-inf"}`; NULL remains `None`; strict JSON with `allow_nan=False`, signed zero, nested values, and >2^53 integers passed. |

## Gate totals

- Baseline core with real disposable Redis: **821 passed**.
- P0 core after remediation with real disposable Redis: **821 passed** in 149.17 s.
- P0 engine/storage/read-admission gate: **2,104 passed, 2 skipped** in 71.13 s. The skips were the opt-in live modules in the default image; their enabled runs passed separately (8 local Spark, 2 Thrift, 1 S3-compatible).
- Sealed schema characterization: **5 passed, 55 deselected**.
- Offline DuckDB HTTP extension was seeded in the disposable Linux image. No production service or credential was used.

## Supporting verification-only commits

- `d73508b` repaired isolated engine test fixtures (authorized constant query, real DuckDB exception type on a mock, fail-closed/path-privacy assertion).
- `b2f56f4` aligned an HTTP failure test with the existing path-privacy contract.

## P0 handoff status

All six code clusters have fixes and targeted evidence. Spark SQL and direct Thrift evidence are present; real Redis evidence is present. Vendor-specific MinIO, real AWS/Azure/GCP accounts, and credential rotation are not claimed. P1 may proceed while preserving these limitations and must not convert them into passes.

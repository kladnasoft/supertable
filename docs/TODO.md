# Implementation gaps

This page records follow-up work supported by executable code in the reviewed tree. It is not a reconstructed historical roadmap. The items below describe current behavior and the concrete missing behavior that would need implementation or validation.

## Query result delivery

- [x] Align OData's engine diagnostic with execution. The helper uses the latest engine telemetry, including fallback, and reports `unknown` when none exists. Source: [OData stream helper](../supertable/odata/stream.py).
- [x] Make the default-limit helper compose with SQL terminators. The helper edits the parsed statement's top-level limit rather than appending text. Source: [reader helper](../supertable/data_reader.py).
- [x] Define restricted-role access to `SHOW STATS`. The reader applies column masks and withholds min/max values under row restrictions or deletion vectors. Source: [statistics command](../supertable/data_reader.py).

See [query engine](09_query_engine.md) and [data reader](10_data_reader.md).

## Publication and artifact lifecycle

- [ ] Complete the atomic publication contract. Lease ownership, the version of the leaf the snapshot was built from, leaf metadata and root version are one script now (`commit_leaf_and_bump_root`), and a commit that fails is sent again by that script and resolved from the leaf; a catalog without the script or lock token refuses publication. What remains: publication is a separate operation from object writes. Sources: [catalog scripts](../supertable/redis_catalog.py), [writer publication](../supertable/data_writer.py).
- [ ] Cover path-only leaf fallback for deletion and share controls. The writer can fall back to publishing only a snapshot path, while `DataReader.execute` attaches tombstones and `_row_filter` from an embedded leaf payload. That loop does not recover those controls from the snapshot file when the payload is absent. Sources: [writer fallback](../supertable/data_writer.py), [reader control lookup](../supertable/data_reader.py).
- [ ] Add an explicit artifact retention/reclamation policy if historical storage cleanup is required. Normal write/compaction paths remove resources from new snapshots but do not delete their old objects or provide a general vacuum. Whole-table deletion removes storage before catalog metadata and can partially complete on failure. Sources: [processing](../supertable/processing.py), [SimpleTable](../supertable/simple_table.py), [SuperTable](../supertable/super_table.py).
- [ ] Make artifact-read failure guarantees consistent. Some paths request required tombstone reads; generic compaction/export helpers can skip unreadable files, and `FileNotFoundError` is treated as an absent resource even by `_read_parquet_safe(required=True)`. Source: [processing reads](../supertable/processing.py).

See [data writer](06_data_writer.md), [catalog](05_redis_catalog.md), and [locking](08_locking.md).

## Mirroring and audit

- [x] Apply native deletions when producing mirrors. Mirror writers are handed files of live rows (`mirror_live.live_snapshot`); see [mirroring](13_mirroring.md).
- [x] Make the Delta mirror readable for every column type, and its log contiguous; give the Iceberg schema its fields; copy only the files that are new. The schema of both mirrors is made from the files' own footers ([mirror_schema.py](../supertable/mirroring/mirror_schema.py)); each mirror keeps a record of what its newest version holds and writes the difference ([mirror_common.py](../supertable/mirroring/mirror_common.py)), so commits and versions are counted by the mirror, a write that was not mirrored and a dropped and recreated table leave no hole, and the folders hold what the newest version names. Read back by delta-rs and pyiceberg in the test suite; see [mirroring](13_mirroring.md).
- [x] Read a Parquet footer from an object store without fetching the file. The shared storage metadata reader uses `StorageRangeReader` over S3/MinIO/Azure/GCS, with a whole-file fallback for custom backends. Source: [storage interface](../supertable/storage/storage_interface.py).
- [x] Write Delta checkpoints, or bound the log another way. Every tenth version writes a Parquet checkpoint while retaining commit history. Live Delta-reader interoperability still requires an environment with the Delta runtime. Source: [Delta mirror](../supertable/mirroring/mirror_delta.py).
- [ ] Run the Iceberg mirror's file names against the object stores. The table's location and files are named `s3://`, `gs://` and `abfss://` from what the storage objects hold; only the local form (`file://`) is read back by a reader in the tests. Source: [Iceberg mirror](../supertable/mirroring/mirror_iceberg.py).
- [x] Decide what a dropped table's mirrors are. `SimpleTable.delete` removes the table's configured mirrors before its native tree and catalog pointer. Source: [SimpleTable](../supertable/simple_table.py).
- [ ] Distinguish interoperable Iceberg output from fallback output operationally. The Iceberg writer can fall back to custom `iceberg-lite` JSON metadata if its standard writer fails. Treating every enabled Iceberg mirror as a standard readable Iceberg table would be incorrect. Source: [Iceberg mirror](../supertable/mirroring/mirror_iceberg.py).
- [x] Reconcile audit chain construction and verification. Verification recomputes content hashes from every retained batch, requires an explicit chain anchor, and authenticates persisted proofs with the separate `SUPERTABLE_AUDIT_PROOF_KEY`. Sources: [audit logger](../supertable/audit/logger.py), [audit reader](../supertable/audit/reader.py), [chain helpers](../supertable/audit/chain.py).
- [ ] Define durable delivery and scheduling where required. Audit Redis and Parquet writes are independent best-effort sinks. Retention/trim and proof-related helpers do not establish a running scheduler or proof producer in this tree. Source: [audit package](../supertable/audit/__init__.py), [retention](../supertable/audit/retention.py), [consumers](../supertable/audit/consumers.py).

See [mirroring](13_mirroring.md) and [audit](12_audit.md).

## API and configuration consistency

- [ ] Decide the behavior of `force_tombstones`. Explicit compaction processes any nonempty deletion vector regardless of the argument, although the value appears in the result and lineage. Source: [DataWriter.compact](../supertable/data_writer.py).
- [ ] Reconcile snapshot schema representations. The normal schema collector returns a dictionary, but `schemaString` serializes that value as `fields` in a struct. (The schema itself now lists every column a file of the table holds, not the last frame's: [schema behavior](03_data_model.md#schema-behavior).) Sources: [schema collector](../supertable/utils/helper.py), [snapshot update](../supertable/simple_table.py).
- [x] Answer a query for a column the schema lists and no file holds. The writer removes a column when its last containing file leaves the table, and the estimator rejects a column absent from the declared schema before execution. Sources: [estimator](../supertable/engine/data_estimator.py), [schema behavior](03_data_model.md#schema-behavior).
- [x] Align declared Redis settings with connector behavior. Both client builders consume URL, credentials, TLS, socket timeouts, and strict Sentinel guards; the main connector refuses cluster mode. Sources: [settings](../supertable/config/settings.py), [connector](../supertable/redis_connector.py).
- [ ] Align engine configuration with routing. AUTO uses active clusters and their byte thresholds; declared lite byte/freshness controls do not participate in that decision. The executor supplies the `lite` configuration for DuckDB execution. Sources: [runtime configuration](../supertable/engine/engine_config.py), [executor](../supertable/engine/executor.py).

See [configuration](02_configuration.md) and [Python SDK](15_python_sdk.md).

## Service boundaries

- [ ] Supply a stage/pipe consumer if automatic ingestion is required. `Staging` writes files/indexes and `SuperPipe` stores definitions; no stage-consuming worker exists in the active package. The `streaming` package runs SQL result jobs instead. Sources: [staging](../supertable/staging_area.py), [pipes](../supertable/super_pipe.py), [result runner](../supertable/streaming/runner.py).
- [ ] Integrate explicit scheduler startup and maintenance calls in an application that needs them. Quality exposes `start_scheduler`; monitoring partition draining and audit retention are helpers, not evidence of a process automatically invoking them. Sources: [quality scheduler](../supertable/quality/scheduler.py), [monitoring partitions](../supertable/monitoring/partitions.py), [audit retention](../supertable/audit/retention.py).

These documentation updates do not implement the changes listed here.

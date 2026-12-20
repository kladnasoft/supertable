# Implementation gaps

This page records follow-up work supported by executable code in the reviewed tree. It is not a reconstructed historical roadmap. The items below describe current behavior and the concrete missing behavior that would need implementation or validation.

## Query result delivery

- [ ] Align OData's engine diagnostic with execution. `query_odata_sql_stream` reads on the engine it is given, but its selected-engine diagnostic can fall back to `duckdb` without actual engine telemetry. Source: [OData stream helper](../supertable/odata/stream.py).
- [x] Apply default result limits without rewriting caller SQL. `query_sql` opens `DataReader.stream(row_cap=limit)`: a smaller existing limit is preserved, a larger one is reduced, and no text is appended after a terminator. Source: [reader helper](../supertable/data_reader.py).
- [x] Apply restricted-role and share policy to `SHOW STATS`. The command filters statistics by readable columns and nulls minimum/maximum value fields when row filters or deletion-vector parts mean stored bounds can describe hidden rows. Source: [statistics command](../supertable/data_reader.py).

See [query engine](09_query_engine.md) and [data reader](10_data_reader.md).

## Publication and artifact lifecycle

- [x] Publish leaf and root atomically and settle lost responses. `commit_leaf_and_bump_root` checks lease ownership, deletion intents, and the base leaf version before one `MSET` of leaf and root. Only unanswered commits are retried; the writer then fences the lock and resolves the outcome from snapshot ancestry or the operation receipt. There is no three-call publication fallback. Object writes remain outside that Redis transaction and are covered by the retention item below. Sources: [catalog scripts](../supertable/redis_catalog.py), [writer publication](../supertable/data_writer.py).
- [x] Cover path-only leaf fallback for deletion and share controls. When the inline payload is not a usable snapshot, `DataReader` reads the snapshot file named by the leaf and takes resources, tombstones, and `_row_filter` from that same pinned snapshot. Sources: [writer fallback](../supertable/data_writer.py), [reader control lookup](../supertable/data_reader.py).
- [ ] Add an explicit artifact retention/reclamation policy if historical storage cleanup is required. Normal write/compaction paths remove resources from new snapshots but do not delete their old objects or provide a general vacuum. Whole-table deletion removes storage before catalog metadata and can partially complete on failure. Sources: [processing](../supertable/processing.py), [SimpleTable](../supertable/simple_table.py), [SuperTable](../supertable/super_table.py).
- [ ] Make optional artifact-read behavior explicit at every call site. `_read_parquet_safe(required=True)` still returns `None` for `FileNotFoundError`; current-snapshot candidates and deletion drains add `must_exist=True` to raise `SnapshotFileMissing`, while optional statistics/export reads and small-file merging can skip an unreadable file. Review any remaining caller where absence is not a valid outcome. Source: [processing reads](../supertable/processing.py).

See [data writer](06_data_writer.md), [catalog](05_redis_catalog.md), and [locking](08_locking.md).

## Mirroring and audit

- [x] Apply native deletions when producing mirrors. Mirror writers are handed files of live rows (`mirror_live.live_snapshot`); see [mirroring](13_mirroring.md).
- [x] Make the Delta mirror readable for every column type, and its log contiguous; give the Iceberg schema its fields; copy only the files that are new. The schema of both mirrors is made from the files' own footers ([mirror_schema.py](../supertable/mirroring/mirror_schema.py)); each mirror keeps a record of what its newest version holds and writes the difference ([mirror_common.py](../supertable/mirroring/mirror_common.py)), so commits and versions are counted by the mirror, a write that was not mirrored and a dropped and recreated table leave no hole, and the folders hold what the newest version names. Read back by delta-rs and pyiceberg in the test suite; see [mirroring](13_mirroring.md).
- [ ] Read a Parquet footer from an object store without fetching the file. A Delta or Iceberg mirror takes the columns of a file that is new to it from the footer the write has at hand; a file without one (the first mirror of a table that was there, a mirror made anew) is read for it, and only `LocalStorage` reads the footer alone (`read_parquet_metadata`). The object backends have no ranged read, so each such file is fetched whole, once. Source: [mirror_common.py](../supertable/mirroring/mirror_common.py), [storage interface](../supertable/storage/storage_interface.py).
- [ ] Write Delta checkpoints, or bound the log another way. The mirror writes one small commit for each change and no checkpoint, so a reader reads every commit and the log is never shortened. Source: [Delta mirror](../supertable/mirroring/mirror_delta.py).
- [ ] Run the Iceberg mirror's file names against the object stores. The table's location and files are named `s3://`, `gs://` and `abfss://` from what the storage objects hold; only the local form (`file://`) is read back by a reader in the tests. Source: [Iceberg mirror](../supertable/mirroring/mirror_iceberg.py).
- [x] Remove every mirror when dropping its table. `SimpleTable.delete` establishes deletion intent and a storage claim, removes Delta, Iceberg, Parquet, and versioned-manifest trees before native storage, and leaves the intent in place for retry if removal fails. Source: [SimpleTable](../supertable/simple_table.py), [mirror cleanup](../supertable/mirroring/mirror_formats.py).
- [ ] Distinguish interoperable Iceberg output from fallback output operationally. The Iceberg writer can fall back to custom `iceberg-lite` JSON metadata if its standard writer fails. Treating every enabled Iceberg mirror as a standard readable Iceberg table would be incorrect. Source: [Iceberg mirror](../supertable/mirroring/mirror_iceberg.py).
- [ ] Reconcile audit chain construction and verification. The logger includes event content in its batch hash, while `verify_chain_integrity` recomputes using event IDs. Verification accepts a first batch without recomputing its hash and accepts empty results. It does not establish reliable end-to-end event integrity in its current form. Sources: [audit logger](../supertable/audit/logger.py), [audit reader](../supertable/audit/reader.py), [chain helpers](../supertable/audit/chain.py).
- [ ] Define durable delivery and scheduling where required. Audit Redis and Parquet writes are independent best-effort sinks. Retention/trim and proof-related helpers do not establish a running scheduler or proof producer in this tree. Source: [audit package](../supertable/audit/__init__.py), [retention](../supertable/audit/retention.py), [consumers](../supertable/audit/consumers.py).

See [mirroring](13_mirroring.md) and [audit](12_audit.md).

## API and configuration consistency

- [ ] Decide the behavior of `force_tombstones`. Explicit compaction processes any nonempty deletion vector regardless of the argument, although the value appears in the result and lineage. Source: [DataWriter.compact](../supertable/data_writer.py).
- [ ] Reconcile snapshot schema representations. The normal schema collector returns a dictionary, but `schemaString` serializes that value as `fields` in a struct. (The schema itself now lists every column a file of the table holds, not the last frame's: [schema behavior](03_data_model.md#schema-behavior).) Sources: [schema collector](../supertable/utils/helper.py), [snapshot update](../supertable/simple_table.py).
- [ ] Answer a query for a column the schema lists and no file holds. A delete-only write leaves the schema as it is, also when it takes the last file of a column out of the table; until the next write that brings rows, a query naming that column passes the schema check and is refused by the engine ("Referenced column ... not found"), where a NULL column, or the estimator's own refusal, would be clearer. Sources: [estimator](../supertable/engine/data_estimator.py), [snapshot update](../supertable/simple_table.py).
- [ ] Align Sentinel connection settings with connector behavior. URL and URL-userinfo parsing are implemented, but `SUPERTABLE_REDIS_SENTINEL_STRICT` is declared and ignored in favor of forced strict mode, and the direct-client SSL option is not passed to the Sentinel branch. Sources: [settings](../supertable/config/settings.py), [connector](../supertable/redis_connector.py).
- [ ] Align engine configuration with routing. AUTO uses active clusters and their byte thresholds; declared lite byte/freshness controls do not participate in that decision. The executor supplies the `lite` configuration for DuckDB execution. Sources: [runtime configuration](../supertable/engine/engine_config.py), [executor](../supertable/engine/executor.py).

See [configuration](02_configuration.md) and [Python SDK](15_python_sdk.md).

## Service boundaries

- [ ] Supply a stage/pipe consumer if automatic ingestion is required. `Staging` writes files/indexes and `SuperPipe` stores definitions; no stage-consuming worker exists in the active package. The `streaming` package runs SQL result jobs instead. Sources: [staging](../supertable/staging_area.py), [pipes](../supertable/super_pipe.py), [result runner](../supertable/streaming/runner.py).
- [ ] Integrate explicit scheduler startup and maintenance calls in an application that needs them. Quality exposes `start_scheduler`; monitoring partition draining and audit retention are helpers, not evidence of a process automatically invoking them. Sources: [quality scheduler](../supertable/quality/scheduler.py), [monitoring partitions](../supertable/monitoring/partitions.py), [audit retention](../supertable/audit/retention.py).

These documentation updates do not implement the changes listed here.

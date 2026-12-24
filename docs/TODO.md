# Implementation gaps

This page lists what is missing in the reviewed tree. Each item names the behavior as it is, what would have to be implemented or validated, and the code that shows it. It is not a roadmap.

## Publication and artifact lifecycle

- [ ] Add an artifact retention and reclamation policy, if old storage has to be freed. Writes and compactions take data files out of the new snapshot and leave the objects in the storage; so are old snapshots, statistics, deletion vectors and earlier generations of the versioned Parquet manifest. There is no vacuum. Only dropping the table or the lake removes them. Sources: [processing](../supertable/processing.py), [DataWriter.compact](../supertable/data_writer.py), [SimpleTable](../supertable/simple_table.py), [SuperTable](../supertable/super_table.py).

See [data writer](06_data_writer.md) and [storage](04_storage.md).

## Mirroring and audit

- [ ] Run the Iceberg mirror's file names against the object stores. The table's location and files are named `s3://`, `gs://` and `abfss://` from what the storage objects hold; only the local form (`file://`) is read back by a reader in the tests. Source: [Iceberg mirror](../supertable/mirroring/mirror_iceberg.py).
- [ ] Define durable audit delivery and scheduling where they are required. Redis and Parquet are written independently with at most three attempts each, and a batch that failed is not queued again. Nothing in the package runs retention, stream trimming or the daily chain proof by itself. Sources: [audit logger](../supertable/audit/logger.py), [retention](../supertable/audit/retention.py), [chain proofs](../supertable/audit/writer_parquet.py), [consumers](../supertable/audit/consumers.py).
- [ ] Emit audit events for queries and reads, and apply the settings that belong to them. `SUPERTABLE_AUDIT_LOG_QUERIES`, `SUPERTABLE_AUDIT_LOG_READS`, `SUPERTABLE_AUDIT_SIEM_ENABLED` and `SUPERTABLE_AUDIT_SIEM_MAX_CONSUMERS` are loaded and stored, and nothing acts on them: `DataReader` emits no audit event, and the consumer helpers check neither the switch nor the limit. Sources: [audit configuration](../supertable/audit/admin.py), [consumers](../supertable/audit/consumers.py), [reader](../supertable/data_reader.py).

See [mirroring](13_mirroring.md) and [audit](12_audit.md).

## API and configuration consistency

- [ ] Decide the behavior of `force_tombstones`. Explicit compaction processes any nonempty deletion vector regardless of the argument, although the value appears in the result and lineage. Source: [DataWriter.compact](../supertable/data_writer.py).
- [ ] Reconcile snapshot schema representations. The schema collector returns a dictionary, and `schemaString` holds that dictionary as the `fields` of a struct, where Spark expects a list. Sources: [schema collector](../supertable/utils/helper.py), [snapshot update](../supertable/simple_table.py).
- [ ] Align engine configuration with routing. AUTO goes by the active clusters and their byte thresholds; the declared `engine_lite_max_bytes`, `engine_spark_min_bytes` and `engine_freshness_sec` do not take part in that decision. Sources: [runtime configuration](../supertable/engine/engine_config.py), [executor](../supertable/engine/executor.py).

See [configuration](02_configuration.md) and [Python SDK](15_python_sdk.md).

## Service boundaries

- [ ] Supply a stage/pipe consumer if automatic ingestion is required. `Staging` writes files and indexes and `SuperPipe` stores definitions; no worker in the package reads them. The `streaming` package runs SQL result jobs instead. Sources: [staging](../supertable/staging_area.py), [pipes](../supertable/super_pipe.py), [result runner](../supertable/streaming/runner.py).
- [ ] Start the schedulers and maintenance calls in the application that needs them. `start_scheduler` for quality checks, the draining of monitoring partitions and audit retention are functions to call; no process here calls them. Sources: [quality scheduler](../supertable/quality/scheduler.py), [monitoring partitions](../supertable/monitoring/partitions.py), [audit retention](../supertable/audit/retention.py).

See [ingestion](07_ingestion.md) and [monitoring](14_monitoring.md).

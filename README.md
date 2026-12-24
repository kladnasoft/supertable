# SuperTable

![Python](https://img.shields.io/badge/python-3.10%2B-blue)
![License](https://img.shields.io/badge/license-KSPUL--1.2-blue)
![Version](https://img.shields.io/badge/version-4.0.0-brightgreen)

**SuperTable — versioned data lake library for SQL analytics.**

SuperTable stores structured data as immutable Parquet snapshots on object
storage (S3, MinIO, Azure Blob, GCP Cloud Storage, or local disk), keeps
metadata, locks, and audit state in Redis, and queries everything through
DuckDB (embedded) or Spark SQL. It is a Python library — there is no
separate server process.

## Installation

```bash
pip install supertable                # core + local storage
pip install "supertable[s3]"          # AWS S3
pip install "supertable[minio]"       # MinIO
pip install "supertable[azure]"       # Azure Blob
pip install "supertable[gcp]"         # Google Cloud Storage
pip install "supertable[all]"         # every storage backend
pip install "supertable[demo]"        # the webshop demo
```

Requirements: Python 3.10+, a reachable Redis 6+, and a configured storage
backend (or local disk for development). See
[docs/02_configuration.md](docs/02_configuration.md) for environment
variables.

---

## Architecture

```
┌──────────────────────────────────────────────────┐
│                Python application                 │
│   (notebooks, ETL jobs, FastAPI handlers, etc.)   │
└──────────┬─────────────────────────┬──────────────┘
           │ DataWriter / DataReader │
           ▼                         ▼
   ┌───────────────┐        ┌────────────────────┐
   │  RedisCatalog │        │  StorageInterface  │
   │  metadata     │        │  Parquet files     │
   │  locks        │        │  S3 / MinIO /      │
   │  audit chain  │        │  Azure / GCP /     │
   └───────────────┘        │  Local             │
                            └────────────────────┘
```

Data is organised as **Organization → SuperTable → SimpleTable**. Each
`SimpleTable` is a versioned collection of Parquet files backed by a
snapshot linked list. Each published mutation writes an immutable snapshot whose
`previous_snapshot` points at the predecessor; no-op writes can return without
publishing a new version.

| Layer | Technology |
|---|---|
| Language | Python 3.10+ |
| Metadata store | Redis 6+ (standalone or Sentinel HA), with persistence on: see [what Redis has to keep](docs/05_redis_catalog.md#what-redis-has-to-keep) |
| Query engine (primary) | DuckDB |
| Query engine (large) | Spark SQL via Thrift |
| Data format | Apache Parquet |
| Object storage | MinIO / S3 / Azure / GCP / local |
| Mirror formats | Delta Lake, Apache Iceberg, Parquet |
| Audit storage | Redis Streams + Parquet |

---

## Quick example

```python
import datetime

import pyarrow as pa
from supertable import SuperTable, DataWriter, DataReader, engine

# Bootstrap catalogue + storage
SuperTable(super_name="example", organization="my-org")

# Write
arrow_table = pa.table({
    "day": [datetime.date(2024, 1, 1), datetime.date(2024, 1, 2)],
    "client": ["a", "b"],
    "value": [10.0, 20.0],
})
dw = DataWriter(super_name="example", organization="my-org")
columns, rows, inserted, deleted = dw.write(
    role_name="superadmin",
    simple_name="facts",
    data=arrow_table,
    overwrite_columns=["day", "client"],
    lineage={"source_type": "manual", "source_id": "my-job"},
)

# Read
dr = DataReader(
    super_name="example",
    organization="my-org",
    query="SELECT day, sum(value) FROM facts GROUP BY day LIMIT 10",
)
df, status, message = dr.execute(role_name="superadmin", engine=engine.AUTO)
```

---

## Demos

The package ships three runnable demos under `supertable.demo`:

```bash
# Numbered tutorial — runs the full lifecycle end-to-end.
supertable-demo-quickstart
# or
python -m supertable.demo.quickstart

# Synthetic webshop dataset.
supertable-demo-webshop-generate    # build ~1.2M rows on disk
supertable-demo-webshop-load        # load them into SuperTable
supertable-demo-webshop-topup       # continuous incremental refresh

# Seeded finance workflow
supertable-demo-medcenter-run
```

The steps of the demos can also be run as modules. Examples:

```bash
python -m supertable.demo.quickstart.s01_01_01_create_super_table
python -m supertable.demo.quickstart.s03_08_read_snapshot_history
python -m supertable.demo.webshop.generate
```

See [supertable/demo/README.md](supertable/demo/README.md) for the full
script index.

---

## What's included

- **Versioned tables** with snapshot isolation, upsert (`overwrite_columns`),
  soft deletes (`delete_only=True`), schema evolution, and staleness filtering
- **DuckDB query engine** — embedded SQL over the current Parquet snapshots,
  with direct or presigned object-store reads where supported
- **Spark SQL via Thrift** — byte-estimate and cluster-eligibility routing to
  registered clusters, with correctness-driven fallback to DuckDB
- **RBAC** — role types (superadmin, admin, writer, reader, meta) with
  row-level and column-level security applied to each table before the
  caller's SQL sees it
- **Audit logging** — optional per-instance SHA-256 batch chaining with Redis
  Streams and independent best-effort Parquet delivery
- **Monitoring** — `MonitoringWriter` pushes read/write/metric payloads to
  Redis lists; structured JSON logging with correlation IDs
- **Ingestion** — staging areas (`Staging`) and Redis pipe definitions
  (`SuperPipe`); this package has no worker that executes those definitions
- **Mirroring** — optional Delta Lake / Iceberg / Parquet outputs synchronized
  after published writes
- **Snapshot history** — published snapshots chain to `previous_snapshot` for
  low-level history traversal while the referenced objects remain available

---

## Documentation

See [docs/00_index.md](docs/00_index.md) for the full table of contents.

| # | Document | Description |
|---|---|---|
| 01 | [Platform Overview](docs/01_platform_overview.md) | Architecture, package layout, deployment, data flow |
| 02 | [Configuration](docs/02_configuration.md) | Environment variables and runtime settings |
| 03 | [Data Model](docs/03_data_model.md) | Organization → SuperTable → SimpleTable hierarchy |
| 04 | [Storage Backends](docs/04_storage.md) | StorageInterface, S3, MinIO, Azure, GCP, local |
| 05 | [Redis Catalog](docs/05_redis_catalog.md) | Metadata store, key naming, operations, CAS |
| 06 | [Data Writer](docs/06_data_writer.md) | Write pipeline, locking, dedup, tombstones |
| 07 | [Ingestion & Pipes](docs/07_ingestion.md) | Staging, pipe definitions, and result streaming |
| 08 | [Distributed Locking](docs/08_locking.md) | Redis locks, file locks, deadlock prevention |
| 09 | [Query Engine](docs/09_query_engine.md) | DuckDB, Spark SQL, eligibility and fallback |
| 10 | [Data Reader](docs/10_data_reader.md) | Read facade, snapshot history, view chain |
| 11 | [RBAC & Access Control](docs/11_rbac.md) | Roles, users, row/column security |
| 12 | [Audit Logging](docs/12_audit.md) | SHA-256 hash chain, DORA/SOC 2, SIEM |
| 13 | [Table Mirroring](docs/13_mirroring.md) | Delta Lake, Iceberg, Parquet export |
| 14 | [Monitoring](docs/14_monitoring.md) | Metrics writer, structured logging |
| 15 | [Python SDK](docs/15_python_sdk.md) | Core classes, demos, example index |
| 16 | [Redis Key Layout](docs/16_redis_layout.md) | Key names, data types and key builders |
| 17 | [Upgrading Mixed-Version Lakes](docs/17_releases_of_two_ages.md) | Upgrade order, older file formats, recovery of a write |
| 18 | [Release 4.0.0](docs/18_release_4.0.0.md) | What changed since 3.5.8, and the measured speed |

---

## License

SuperTable is licensed under the **Kladna Soft Public Use License (KSPUL)
v1.2**, one license for all Data Island products. SuperTable is a Free
Product: it is free for everyone, at any company size, including production use.

The license allows use only: you may install and run unmodified copies inside
your organization (your whole company group), on any number of instances, for
any number of users and any volume of data, and read the source code. You may
not change the source code, make derivative works or give copies to anyone
outside your organization. Selling, sublicensing, hosting or offering it to
others, or embedding it in a product for others, needs a written partner
agreement with Kladna Soft, and you may not build a competing product or service
with it. Your configuration, data, SQL and pipelines are yours.

Versions of SuperTable released before the change to KSPUL v1.2 stay under the
license they were released with. Versions released under the Functional Source
License, Version 1.1, ALv2 Future License (`FSL-1.1-ALv2`) keep its conversion
of each of those versions to the Apache License 2.0 two years after its release.

See [LICENSE](LICENSE) for the full license terms.

Copyright © 2024-2026 Kladna Soft Kft.

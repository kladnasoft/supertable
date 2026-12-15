"""SuperTable — versioned data lake library for SQL analytics.

SuperTable stores structured data as versioned Parquet snapshots on object
storage (S3, MinIO, Azure Blob, GCP Cloud Storage, or local disk), keeps
metadata and locks in Redis, and queries everything through DuckDB or
Spark SQL.

Quick reference
---------------

>>> from supertable import SuperTable, DataWriter, DataReader, engine
>>> st = SuperTable(super_name="example", organization="my-org")
>>> dw = DataWriter(super_name="example", organization="my-org")
>>> _, _, inserted, deleted = dw.write(
...     role_name="superadmin",
...     simple_name="facts",
...     data=arrow_table,
...     overwrite_columns=["day"],
... )
>>> dr = DataReader(super_name="example", organization="my-org",
...                 query="SELECT count(*) FROM facts")
>>> df, status, message = dr.execute(role_name="superadmin", engine=engine.AUTO)

See the ``supertable.demo`` package for runnable end-to-end demos and the
project documentation for the full API surface.
"""

__version__ = "3.5.9"

# Re-export the core public surface so users can do ``from supertable import …``
# instead of remembering submodule paths.
from supertable.super_table import SuperTable
from supertable.simple_table import SimpleTable
from supertable.data_writer import DataWriter
from supertable.data_reader import DataReader, engine
from supertable.meta_reader import MetaReader, list_supers, list_tables
from supertable.staging_area import Staging
from supertable.super_pipe import SuperPipe
from supertable.redis_catalog import RedisCatalog
from supertable.rbac.role_manager import RoleManager
from supertable.rbac.user_manager import UserManager
from supertable.errors import (
    CommitOutcome,
    CommitOutcomeUnknownError,
    DeletionInProgressError,
    LockLostError,
    OperationReceiptError,
    RowIdCounterUnstableError,
    RowsWithoutRowIdError,
    SnapshotSupersededError,
    SupertableLookupError,
    SuperTableNotFoundError,
    TableNotFoundError,
    commit_outcome,
)

__all__ = [
    "__version__",
    "SuperTable",
    "SimpleTable",
    "DataWriter",
    "DataReader",
    "engine",
    "MetaReader",
    "list_supers",
    "list_tables",
    "Staging",
    "SuperPipe",
    "RedisCatalog",
    "RoleManager",
    "UserManager",
    "SupertableLookupError",
    "SuperTableNotFoundError",
    "TableNotFoundError",
    "LockLostError",
    "DeletionInProgressError",
    "OperationReceiptError",
    "SnapshotSupersededError",
    "CommitOutcomeUnknownError",
    "CommitOutcome",
    "commit_outcome",
    "RowIdCounterUnstableError",
    "RowsWithoutRowIdError",
]


# --- OData service support -------------------------------------------------
# Imported lazily by name so a deployment that never serves OData does not pay
# for the module at import time, while `from supertable import
# query_odata_sql_stream` still works — which is exactly how the service asks.

def __getattr__(name):
    if name in ("query_odata_sql_stream", "query_sql_policy_fingerprint"):
        from supertable import odata as _odata
        return getattr(_odata, name)
    raise AttributeError(f"module 'supertable' has no attribute {name!r}")

# route: supertable.config.settings
"""
Centralised environment configuration for the entire Supertable platform.

This module is the **single source of truth** for every environment variable
used across all entrypoints (API, MCP, UI, OData, Python SDK, Notebook WS).

Import order safety
-------------------
This module deliberately has **zero** imports from ``supertable.*``.
It depends only on the standard library and ``python-dotenv``.  This
guarantees it can be imported first — before logging, before Redis,
before any other subsystem — without circular-import risk.

How it works
------------
1.  ``load_dotenv()`` runs exactly once at module level.
2.  A frozen ``Settings`` dataclass is constructed from ``os.getenv()``
    calls *at that moment*.  The dataclass is immutable; values never
    change at runtime (restart to pick up new values).
3.  Every other module imports ``settings`` from here instead of calling
    ``os.getenv()`` directly.  This eliminates scattered defaults and
    the mismatch bugs they cause.

Adding a new env var
--------------------
1.  Add a field to ``Settings`` with its type, default, and inline comment.
2.  Wire it in ``_build_settings()`` using one of the ``_env_*`` helpers.
3.  Replace the ``os.getenv()`` call in the consuming module with
    ``from supertable.config.settings import settings; settings.YOUR_FIELD``.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field, fields
from pathlib import Path
from typing import Optional

from dotenv import load_dotenv, find_dotenv

# ── .env loading (runs exactly once) ─────────────────────────────────
_dotenv_path = find_dotenv(usecwd=True)
if _dotenv_path and os.path.isfile(_dotenv_path):
    load_dotenv(_dotenv_path, override=False)

# ── Parsing helpers ──────────────────────────────────────────────────

_TRUTHY = frozenset({"1", "true", "yes", "y", "on"})
_FALSY = frozenset({"0", "false", "no", "n", "off"})


def _env_str(name: str, default: str = "") -> str:
    return (os.getenv(name, default) or default).strip()


def _env_int(name: str, default: int) -> int:
    raw = (os.getenv(name) or "").strip()
    if not raw:
        return default
    try:
        return int(raw)
    except ValueError:
        return default


def _env_read_ahead_threads() -> int:
    """``SUPERTABLE_WRITE_READ_AHEAD_THREADS``: unset is 0 (choose by the storage).

    A value that is not a whole number is 1, one file after another: someone
    who wrote ``off`` or ``false`` meant the setting that needs no trust, and
    falling back to the default would switch reading ahead on.
    """
    raw = (os.getenv("SUPERTABLE_WRITE_READ_AHEAD_THREADS") or "").strip()
    if not raw:
        return 0
    try:
        return int(raw)
    except ValueError:
        return 1


def _env_float(name: str, default: float) -> float:
    raw = (os.getenv(name) or "").strip()
    if not raw:
        return default
    try:
        return float(raw)
    except ValueError:
        return default


def _env_bool(name: str, default: Optional[bool]) -> Optional[bool]:
    raw = (os.getenv(name) or "").strip().lower()
    if not raw:
        return default
    if raw in _TRUTHY:
        return True
    if raw in _FALSY:
        return False
    return default


def endpoint_uses_tls(endpoint: str) -> bool:
    """What the storage client does with ``STORAGE_ENDPOINT_URL``: TLS, unless it says http://."""
    return not (endpoint or "").strip().lower().startswith("http://")


def _env_float_optional(name: str) -> Optional[float]:
    raw = (os.getenv(name) or "").strip()
    if not raw:
        return None
    try:
        val = float(raw)
        return val if val > 0 else None
    except ValueError:
        return None


# ── Settings dataclass ───────────────────────────────────────────────

@dataclass(frozen=True)
class Settings:
    """Immutable, process-wide configuration.

    Organised by subsystem. Every field maps 1:1 to an env var (listed in
    the inline comment). Defaults are chosen to match the documented
    production recommendations and to resolve all previously-identified
    mismatch bugs.
    """

    # ── Core ─────────────────────────────────────────────────────────
    SUPERTABLE_HOME: str = "~/supertable"         # SUPERTABLE_HOME
    SUPERTABLE_ORGANIZATION: str = ""            # SUPERTABLE_ORGANIZATION
    SUPERTABLE_PREFIX: str = ""                  # SUPERTABLE_PREFIX
    DOTENV_PATH: str = ".env"                    # DOTENV_PATH

    # ── Defaults (legacy config/defaults.py) ─────────────────────────
    MAX_MEMORY_CHUNK_SIZE: int = 16 * 1024 * 1024  # MAX_MEMORY_CHUNK_SIZE
    MAX_OVERLAPPING_FILES: int = 100               # MAX_OVERLAPPING_FILES
    MAX_TOMBSTONE_ROWS: int = 1_000_000            # MAX_TOMBSTONE_ROWS
    DEFAULT_TIMEOUT_SEC: int = 60                  # DEFAULT_TIMEOUT_SEC
    DEFAULT_LOCK_DURATION_SEC: int = 30            # DEFAULT_LOCK_DURATION_SEC
    IS_SHOW_TIMING: bool = True                    # IS_SHOW_TIMING

    # ── Storage ──────────────────────────────────────────────────────
    STORAGE_TYPE: str = "LOCAL"                  # STORAGE_TYPE
    STORAGE_BUCKET: str = "supertable"           # STORAGE_BUCKET  (unified default)
    STORAGE_REGION: str = "us-east-1"            # STORAGE_REGION  (unified default)
    STORAGE_ENDPOINT_URL: str = ""               # STORAGE_ENDPOINT_URL
    STORAGE_ACCESS_KEY: str = ""                 # STORAGE_ACCESS_KEY
    STORAGE_SECRET_KEY: str = ""                 # STORAGE_SECRET_KEY
    STORAGE_SESSION_TOKEN: str = ""              # STORAGE_SESSION_TOKEN
    STORAGE_FORCE_PATH_STYLE: bool = True        # STORAGE_FORCE_PATH_STYLE  (unified: True)
    # Whether DuckDB reads the store over TLS.  Unset, it goes by the scheme of
    # STORAGE_ENDPOINT_URL, as the library's own client does: http:// is read
    # in clear, https:// and no endpoint at all (AWS) over TLS.  A value set
    # here wins over the endpoint, and false on an https store sends the
    # session token and the data in clear.
    STORAGE_USE_SSL: Optional[bool] = None       # STORAGE_USE_SSL

    # ── Storage — Azure ──────────────────────────────────────────────
    AZURE_STORAGE_ACCOUNT: str = ""              # AZURE_STORAGE_ACCOUNT
    AZURE_CONTAINER: str = ""                    # AZURE_CONTAINER
    AZURE_BLOB_ENDPOINT: str = ""                # AZURE_BLOB_ENDPOINT
    AZURE_STORAGE_CONNECTION_STRING: str = ""    # AZURE_STORAGE_CONNECTION_STRING
    AZURE_STORAGE_KEY: str = ""                  # AZURE_STORAGE_KEY
    AZURE_SAS_TOKEN: str = ""                    # AZURE_SAS_TOKEN

    # ── Storage — GCP ────────────────────────────────────────────────
    GCS_BUCKET: str = ""                         # GCS_BUCKET
    GOOGLE_APPLICATION_CREDENTIALS: str = ""     # GOOGLE_APPLICATION_CREDENTIALS
    GCP_SA_JSON: str = ""                        # GCP_SA_JSON
    GCP_PROJECT: str = ""                        # GCP_PROJECT

    # ── DuckDB Engine ────────────────────────────────────────────────
    SUPERTABLE_DUCKDB_MEMORY_LIMIT: str = "1GB"    # SUPERTABLE_DUCKDB_MEMORY_LIMIT
    SUPERTABLE_DUCKDB_THREADS: str = ""            # SUPERTABLE_DUCKDB_THREADS
    SUPERTABLE_DUCKDB_IO_MULTIPLIER: int = 3       # SUPERTABLE_DUCKDB_IO_MULTIPLIER
    SUPERTABLE_DUCKDB_HTTP_TIMEOUT: str = ""        # SUPERTABLE_DUCKDB_HTTP_TIMEOUT
    SUPERTABLE_DUCKDB_HTTP_METADATA_CACHE: bool = True  # SUPERTABLE_DUCKDB_HTTP_METADATA_CACHE
    SUPERTABLE_DUCKDB_EXTERNAL_CACHE_SIZE: str = "5GB"  # SUPERTABLE_DUCKDB_EXTERNAL_CACHE_SIZE
    SUPERTABLE_DUCKDB_EXTERNAL_CACHE_DIR: str = ""      # SUPERTABLE_DUCKDB_EXTERNAL_CACHE_DIR
    SUPERTABLE_DUCKDB_MATERIALIZE: str = "view"    # SUPERTABLE_DUCKDB_MATERIALIZE
    SUPERTABLE_DUCKDB_PRESIGNED: bool = False      # SUPERTABLE_DUCKDB_PRESIGNED
    SUPERTABLE_DUCKDB_USE_HTTPFS: bool = False     # SUPERTABLE_DUCKDB_USE_HTTPFS
    # Allow DuckDB to DOWNLOAD a missing extension (httpfs) from
    # extensions.duckdb.org at query time.  Default OFF: httpfs is baked into
    # the image and seeded into the extension dir, and an implicit network
    # install on an offline/firewalled node can hang for minutes instead of
    # failing.  When OFF, a genuinely missing extension raises immediately with
    # an actionable message; set ON only on a networked box that must
    # self-install.
    SUPERTABLE_DUCKDB_ALLOW_EXTENSION_DOWNLOAD: bool = False  # SUPERTABLE_DUCKDB_ALLOW_EXTENSION_DOWNLOAD
    # Lock the read connection's file access after it has loaded what it needs:
    # DuckDB then opens files only under the application home and the
    # connection's spill directory, and URLs only of the schemes the read path
    # resolves storage keys to (see engine_common.lock_file_access).  It stands
    # behind the SQL read gate: a query the gate should have refused still
    # cannot read /etc or /proc, write or attach a file outside those
    # directories, or load an extension.  Needs DuckDB 1.2 or later; a read
    # fails rather than run unlocked when the lock cannot be set.
    SUPERTABLE_DUCKDB_FILE_ACCESS_LOCK: bool = True  # SUPERTABLE_DUCKDB_FILE_ACCESS_LOCK
    # Directories the locked connection may open beside the application home,
    # separated by os.pathsep (":").  For a LOCAL lake whose files are not
    # under SUPERTABLE_HOME: a process that changed its working directory
    # after importing the package, or snapshots that name files by absolute
    # path.  Everything under a directory named here can be read AND written
    # by a query that got past the read gate.
    SUPERTABLE_DUCKDB_FILE_ACCESS_DIRECTORIES: str = ""  # SUPERTABLE_DUCKDB_FILE_ACCESS_DIRECTORIES
    # Write-path overwrite/delete resolution via the DuckDB pushdown probe.
    #
    # DISABLED by default, on measurement.  3.0.6 briefly enabled it on the
    # strength of a LOCAL run where c.rows_read fell from 120,000,000 to
    # 10,000,000 -- but those counters are incremented ONLY by the polars path
    # (_read_parquet_safe).  DuckDB's own reads are not instrumented, so the
    # counters did not show less I/O, they showed I/O moving somewhere
    # unmeasured.  The real comparison, on MinIO, 3 runs each:
    #
    #     resolve_overwrite   polars 3767ms   probe 4882ms   +30%
    #     wall                polars 5080ms   probe 6054ms   +19%
    #
    # The probe reads through httpfs (HTTP range requests per file); the
    # fallback issues one bulk GET per file through the storage SDK and
    # projects to the key columns.  Against MinIO the SDK wins.  On LOCAL the
    # probe was ~10% faster, which is not a reason to default it on for
    # object-store deployments.
    #
    # Enable per-deployment if measurement says so on YOUR backend.  It is
    # safe where httpfs is missing -- the probe catches its own failures and
    # falls back -- but note that fallback is silent apart from the
    # overwrite_resolve_fallback counter: a DuckDB version bump alone will
    # disable it, because extensions are pinned to the exact duckdb version.
    SUPERTABLE_DUCKDB_WRITE_PROBE: bool = False    # SUPERTABLE_DUCKDB_WRITE_PROBE
    # Mirrors (Parquet, Delta, Iceberg) are read by engines that know nothing
    # of a table's deletion vector.  On (the default), a mirror is handed
    # files that hold the live rows only: every data file a delete or an
    # upsert took rows out of is written once more, without them, under
    # tables/<table>/mirror_live, by the write that took them out and under
    # the table's lock.  That is what a mirror costs a table whose rows are
    # replaced: a write that deletes one row from each of N files rewrites N
    # files for its mirrors.  Off, the mirrors are copies of the table's
    # files as they are, as they were before: fast, and they show every
    # deleted and replaced row until a compaction drains the vector.
    SUPERTABLE_MIRROR_LIVE_ROWS: bool = True       # SUPERTABLE_MIRROR_LIVE_ROWS
    # A Delta or an Iceberg table gives a column one type for all its files.
    # Where the table's files differ in a way those formats cannot read (whole
    # numbers in one file and doubles in another), the mirror's copies of the
    # files that hold the narrower type are written with the wider one, when
    # every value is held exactly.  That reads and writes those files, under
    # the table's lock: this is how many bytes of them one mirror step may
    # write again (a file counts as at least 1 MiB).  Above it, and with 0,
    # the column is left out of that mirror, and the write's output status
    # names it.
    SUPERTABLE_MIRROR_CAST_MAX_BYTES: int = 268435456  # SUPERTABLE_MIRROR_CAST_MAX_BYTES
    # What a write or a compaction does when its rows are committed and a
    # mirror or the schema record could not be brought up to date.  Off (the
    # default), it returns as usual and reports the failure in
    # DataWriter.last_output_status, the log and the metric: a caller that
    # catches an error and writes again would store the rows twice.  On, it
    # raises SecondaryOutputError at its very end.
    SUPERTABLE_RAISE_ON_OUTPUT_FAILURE: bool = False   # SUPERTABLE_RAISE_ON_OUTPUT_FAILURE
    # Deletion-vector (tombstone) table cache.  Each entry is a small
    # `DISTINCT __rowid__` table keyed by the stable tombstone path; the
    # tombstone view ANTI JOINs it instead of re-reading the parquet every
    # query.  Eviction is purely per-table — a churny table can never evict a
    # slow table's cached deletion-vector:
    #   * Idle TTL (below): every entry, including a table's latest, is dropped
    #     once it goes unqueried for the TTL window.
    #   * Per-table cap (this knob): at most N most-recently-used versions are
    #     kept per table, so a burst of rewrites (e.g. 1000 updates in 5 min)
    #     retains only the last N rather than all of them.
    # <= 0 disables the cache entirely (inline read_parquet fallback).
    SUPERTABLE_DUCKDB_TOMBSTONE_CACHE_MAX_PER_TABLE: int = 8  # SUPERTABLE_DUCKDB_TOMBSTONE_CACHE_MAX_PER_TABLE
    # Idle TTL (seconds): a cached deletion-vector is dropped once it has gone
    # unqueried for this long; every query that uses it refreshes the timer.
    # Applies to every entry (a table's latest included), so an abandoned table
    # reclaims its cache instead of lingering until the connection resets.
    # <= 0 keeps an entry only while a query references it (no persistence).
    # Default 300 s / 5 min.
    SUPERTABLE_DUCKDB_TOMBSTONE_CACHE_TTL_SEC: int = 300  # SUPERTABLE_DUCKDB_TOMBSTONE_CACHE_TTL_SEC
    # A delete adds a part to a table's deletion vector, and the next read
    # needs the vector as a table again.  True: when the connection still
    # holds the table of a version whose parts are the first parts of the new
    # one, the new table is that table plus the rows of the parts added
    # since, and only those parts are read.  False: every part of the vector
    # is read again for every version, as it was.  The rows a read returns
    # are the same either way.
    SUPERTABLE_DUCKDB_TOMBSTONE_CACHE_INCREMENTAL: bool = True  # SUPERTABLE_DUCKDB_TOMBSTONE_CACHE_INCREMENTAL
    # Views kept on the read connection between queries (engine_common.KeptViews).
    # A read makes a view over its table's files, and creating it is a whole
    # pass over those files; a view over LOCAL files that the next read would
    # create again with the same SELECT (the same snapshot, columns, file
    # order, deletion vector and role) is kept and read through instead.
    # At most this many views per connection, the least recently used dropped
    # first; a view of an older snapshot of a table goes when a newer one is
    # read.  Views over object-store URLs are never kept.
    # <= 0 keeps none: every view is created for its query and dropped with it.
    SUPERTABLE_DUCKDB_VIEW_CACHE_MAX: int = 64  # SUPERTABLE_DUCKDB_VIEW_CACHE_MAX
    # What the kept views of a connection may hold together, in characters of
    # their SELECT text (a file takes the length of its path).  DuckDB keeps
    # a view parsed, about six times its text in memory: the default is about
    # 24 MiB a connection, 8 views of a 4,000-file table.  A view whose text
    # is longer than this is dropped when its query ends.  <= 0: no bound.
    SUPERTABLE_DUCKDB_VIEW_CACHE_MAX_CHARS: int = 4 * 1024 * 1024  # SUPERTABLE_DUCKDB_VIEW_CACHE_MAX_CHARS
    # Idle TTL (seconds): a kept view is dropped once no query has read through
    # it for this long.  <= 0 keeps a view only while a query reads through it.
    SUPERTABLE_DUCKDB_VIEW_CACHE_TTL_SEC: int = 300  # SUPERTABLE_DUCKDB_VIEW_CACHE_TTL_SEC
    # The DuckDB databases reads run on are a pool (engine/duckdb.py): a read is
    # handed the database its thread already reads on (its overlapping reads
    # share one), else the first database no read is open on, and a new one is
    # made only when every database has a read open on it.  A process then
    # holds as many databases as it has had reads open at once, not one for
    # every thread that ever read.  Each database has the memory limit, the
    # engine threads, the deletion-vector tables and the kept views to itself.
    # False: a database per reader thread, for as long as the thread lives, as
    # in releases before the pool.
    SUPERTABLE_DUCKDB_POOL_ENABLED: bool = True     # SUPERTABLE_DUCKDB_POOL_ENABLED
    # The most databases the pool makes.  At the bound, a read that finds every
    # database in use shares the one with the fewest reads open on it: the
    # reads on one database share its memory limit and its engine threads, so
    # the process's reads together stay under this many times the limit (a
    # connection that had to be replaced while reads were open on it is one
    # more until they close).  1 is one database for the whole process.
    # <= 0: no bound, and no read ever shares a database with another
    # thread's.
    SUPERTABLE_DUCKDB_POOL_MAX: int = 4             # SUPERTABLE_DUCKDB_POOL_MAX (0 = explicitly unlimited)
    # Idle time (seconds) after which a database no read is open on is closed,
    # with its deletion-vector tables and kept views, when the next read
    # starts or ends.  The first database of the pool is never closed for
    # being idle.  <= 0: closed as soon as its last read closes.
    SUPERTABLE_DUCKDB_POOL_TTL_SEC: int = 300       # SUPERTABLE_DUCKDB_POOL_TTL_SEC
    # Calls DuckDB can crash on, and this process with it, are refused before
    # they run (utils/engine_hazards.py lists them).  True: they are admitted,
    # as before this setting.
    SUPERTABLE_DUCKDB_ALLOW_CRASHING_CALLS: bool = False  # SUPERTABLE_DUCKDB_ALLOW_CRASHING_CALLS
    SUPERTABLE_DEBUG_TIMINGS: bool = False          # SUPERTABLE_DEBUG_TIMINGS
    # File of the certificate authorities (PEM) DuckDB trusts when it reads an
    # https store, in place of the system's.  DuckDB looks at none of the
    # variables the storage clients take theirs from.  Empty: the file those
    # variables name, for the backend in use (AWS_CA_BUNDLE, else
    # REQUESTS_CA_BUNDLE, for S3; SSL_CERT_FILE for MINIO), so that a store the
    # library can write to can be read as well; none set, the system's.
    SUPERTABLE_DUCKDB_CA_CERT_FILE: str = ""        # SUPERTABLE_DUCKDB_CA_CERT_FILE
    # How DuckDB compares, joins, groups and sorts text in a query.  "nocase":
    # without regard to case, so 'acme' = 'ACME'.  "binary": exactly, as keys
    # are compared by writes and text is by Spark.  The row filters of roles
    # and shares are applied exactly under either.
    SUPERTABLE_DUCKDB_TEXT_COLLATION: str = "nocase"  # SUPERTABLE_DUCKDB_TEXT_COLLATION (nocase | binary)

    # ── Engine Routing / Executor ────────────────────────────────────
    # The first three are kept for compatibility: they are read, stored and
    # reported, and decide nothing.  AUTO goes by the byte window (min_bytes,
    # max_bytes) in the registration of each Spark cluster.
    SUPERTABLE_ENGINE_LITE_MAX_BYTES: int = 100 * 1024 * 1024    # SUPERTABLE_ENGINE_LITE_MAX_BYTES (100 MB)
    SUPERTABLE_ENGINE_SPARK_MIN_BYTES: int = 0     # SUPERTABLE_ENGINE_SPARK_MIN_BYTES
    SUPERTABLE_ENGINE_FRESHNESS_SEC: int = 300     # SUPERTABLE_ENGINE_FRESHNESS_SEC
    SUPERTABLE_DEFAULT_ENGINE: str = "AUTO"        # SUPERTABLE_DEFAULT_ENGINE
    # A role's row filter with a part that is not understood is refused, when
    # the role is saved and when it is read.  False: that part is left out, as
    # in releases before this setting, and the role may see more rows than its
    # filter says; each read says so in the log.
    SUPERTABLE_RBAC_STRICT_FILTERS: bool = True    # SUPERTABLE_RBAC_STRICT_FILTERS
    # A query that names a column its role may not see, without the table's
    # name, is refused where another table of the query would answer the name.
    # False: that table answers it, as in releases before this setting.
    SUPERTABLE_RBAC_REFUSE_HIDDEN_NAMES: bool = True  # SUPERTABLE_RBAC_REFUSE_HIDDEN_NAMES

    # ── Spark Engine ─────────────────────────────────────────────────
    SUPERTABLE_SPARK_QUERY_TIMEOUT: int = 300      # SUPERTABLE_SPARK_QUERY_TIMEOUT
    SUPERTABLE_SPARK_STATEMENT_TIMEOUT: int = 120  # SUPERTABLE_SPARK_STATEMENT_TIMEOUT
    SUPERTABLE_SPARK_CONNECT_TIMEOUT: int = 30     # SUPERTABLE_SPARK_CONNECT_TIMEOUT
    # Spark file access.  Default False → Spark scans direct s3a://bucket/key
    # paths using its own fs.s3a.* credentials, independent of the DuckDB
    # presign setting that shapes the shared reflection file list.  True →
    # Spark scans presigned http(s):// URLs minted per request (use when the
    # cluster cannot reach the object store with its own credentials).
    SUPERTABLE_SPARK_PRESIGNED: bool = False       # SUPERTABLE_SPARK_PRESIGNED
    # AUTO asks a cluster for one answer before it sends a read there. How long
    # it waits for it, and how long a cluster that gave none is not asked again.
    SUPERTABLE_SPARK_PROBE_TIMEOUT: int = 5        # SUPERTABLE_SPARK_PROBE_TIMEOUT
    SUPERTABLE_SPARK_PROBE_RETRY_SEC: int = 30     # SUPERTABLE_SPARK_PROBE_RETRY_SEC
    # A session kept for the next read of the same snapshot is dropped after
    # this many seconds without use; 0 keeps none.
    SUPERTABLE_SPARK_SESSION_IDLE_SEC: int = 180   # SUPERTABLE_SPARK_SESSION_IDLE_SEC
    # Spark is sent only the SQL that was proven to answer there as it does on
    # DuckDB (engine/spark_proven_sql.py). False sends it everything, and
    # accepts other answers.
    SUPERTABLE_SPARK_PROVEN_SQL_ONLY: bool = True  # SUPERTABLE_SPARK_PROVEN_SQL_ONLY
    # Open each session with the s3_* options of the cluster's registration.
    # False: the server reads with its own configuration, as it always did.
    SUPERTABLE_SPARK_SEND_S3_OPTIONS: bool = False  # SUPERTABLE_SPARK_SEND_S3_OPTIONS
    # Idle sessions kept for the versions of the same tables, and in all.
    SUPERTABLE_SPARK_SESSION_VERSIONS_MAX: int = 5  # SUPERTABLE_SPARK_SESSION_VERSIONS_MAX
    SUPERTABLE_SPARK_SESSION_CACHE_MAX: int = 64    # SUPERTABLE_SPARK_SESSION_CACHE_MAX
    # Spark keeps the rows of a table's snapshot in its memory (CACHE TABLE)
    # for as long as the session is kept.
    SUPERTABLE_SPARK_CACHE_SNAPSHOTS: bool = False  # SUPERTABLE_SPARK_CACHE_SNAPSHOTS

    # ── Redis ────────────────────────────────────────────────────────
    SUPERTABLE_REDIS_URL: str = ""               # SUPERTABLE_REDIS_URL
    SUPERTABLE_REDIS_HOST: str = "localhost"      # SUPERTABLE_REDIS_HOST
    SUPERTABLE_REDIS_PORT: int = 6379             # SUPERTABLE_REDIS_PORT
    SUPERTABLE_REDIS_DB: int = 0                  # SUPERTABLE_REDIS_DB
    SUPERTABLE_REDIS_TIMEOUT: float = 5.0         # SUPERTABLE_REDIS_TIMEOUT (connect/read seconds)
    SUPERTABLE_REDIS_PASSWORD: str = ""           # SUPERTABLE_REDIS_PASSWORD
    SUPERTABLE_REDIS_USERNAME: str = ""           # SUPERTABLE_REDIS_USERNAME
    SUPERTABLE_REDIS_SSL: bool = False            # SUPERTABLE_REDIS_SSL
    SUPERTABLE_REDIS_SENTINEL: bool = False       # SUPERTABLE_REDIS_SENTINEL
    SUPERTABLE_REDIS_SENTINELS: str = ""          # SUPERTABLE_REDIS_SENTINELS
    SUPERTABLE_REDIS_SENTINEL_MASTER: str = "mymaster"  # SUPERTABLE_REDIS_SENTINEL_MASTER
    SUPERTABLE_REDIS_SENTINEL_PASSWORD: str = ""  # SUPERTABLE_REDIS_SENTINEL_PASSWORD
    SUPERTABLE_REDIS_SENTINEL_STRICT: str = ""    # SUPERTABLE_REDIS_SENTINEL_STRICT
    SUPERTABLE_REFLECTION_REDIS_URL: str = ""     # SUPERTABLE_REFLECTION_REDIS_URL
    # How many replicas have to hold a commit before the write returns, and how
    # long to wait for them.  0 → no wait: a write is done when the master has
    # it, and is lost if the master is before a replica got it.
    SUPERTABLE_REDIS_WAIT_REPLICAS: int = 0       # SUPERTABLE_REDIS_WAIT_REPLICAS
    SUPERTABLE_REDIS_WAIT_REPLICAS_TIMEOUT_MS: int = 1000  # SUPERTABLE_REDIS_WAIT_REPLICAS_TIMEOUT_MS

    # ── API Server ───────────────────────────────────────────────────
    SUPERTABLE_API_HOST: str = ""                # SUPERTABLE_API_HOST  (falls back to SUPERTABLE_HOST)
    SUPERTABLE_API_PORT: int = 8051              # SUPERTABLE_API_PORT
    UVICORN_RELOAD: bool = False                 # UVICORN_RELOAD
    SUPERTABLE_PROXY_TIMEOUT: float = 60.0       # SUPERTABLE_PROXY_TIMEOUT

    # ── Auth ─────────────────────────────────────────────────────────
    SUPERTABLE_AUTH_MODE: str = "api_key"         # SUPERTABLE_AUTH_MODE
    SUPERTABLE_AUTH_HEADER_NAME: str = "X-API-Key"  # SUPERTABLE_AUTH_HEADER_NAME
    SUPERTABLE_API_KEY: str = ""                  # SUPERTABLE_API_KEY
    SUPERTABLE_BEARER_TOKEN: str = ""             # SUPERTABLE_BEARER_TOKEN
    SUPERTABLE_SUPERUSER_TOKEN: str = ""          # SUPERTABLE_SUPERUSER_TOKEN → SUPERTABLE_SUPERTOKEN (unified)
    SUPERTABLE_SESSION_SECRET: str = ""           # SUPERTABLE_SESSION_SECRET
    SUPERTABLE_ROLE: str = ""                     # SUPERTABLE_ROLE
    SUPERTABLE_LOGIN_MASK: int = 1                # SUPERTABLE_LOGIN_MASK
    SECURE_COOKIES: bool = False                  # SECURE_COOKIES

    # ── MCP Server ───────────────────────────────────────────────────
    SUPERTABLE_MCP_TOKEN: str = ""               # SUPERTABLE_MCP_TOKEN → SUPERTABLE_MCP_AUTH_TOKEN (unified)
    SUPERTABLE_MCP_PORT: int = 8000              # SUPERTABLE_MCP_PORT
    SUPERTABLE_DEFAULT_LIMIT: int = 200          # SUPERTABLE_DEFAULT_LIMIT
    SUPERTABLE_MAX_LIMIT: int = 5000             # SUPERTABLE_MAX_LIMIT
    SUPERTABLE_DEFAULT_QUERY_TIMEOUT_SEC: float = 60.0  # SUPERTABLE_DEFAULT_QUERY_TIMEOUT_SEC
    SUPERTABLE_MAX_CONCURRENCY: int = 6          # SUPERTABLE_MAX_CONCURRENCY
    MCP_SERVER_PATH: str = "mcp_server.py"       # MCP_SERVER_PATH
    MCP_WIRE: str = "ndjson"                     # MCP_WIRE
    SUPERTABLE_ALLOWED_HOSTS: str = "*"          # SUPERTABLE_ALLOWED_HOSTS

    # ── MCP Web Server ───────────────────────────────────────────────
    SUPERTABLE_MCP_WEB_HOST: str = "0.0.0.0"     # SUPERTABLE_MCP_WEB_HOST
    SUPERTABLE_MCP_WEB_PORT: int = 8099          # SUPERTABLE_MCP_WEB_PORT
    SUPERTABLE_MCP_WEB_DISABLE_SUBPROCESS: bool = False  # SUPERTABLE_MCP_WEB_DISABLE_SUBPROCESS
    SUPERTABLE_MCP_HTTP_TOKEN: str = ""          # SUPERTABLE_MCP_HTTP_TOKEN
    FORWARDED_ALLOW_IPS: str = "*"               # FORWARDED_ALLOW_IPS

    # ── MCP Client (test/CLI) ────────────────────────────────────────
    SUPERTABLE_TEST_ORG: str = ""                # SUPERTABLE_TEST_ORG
    SUPERTABLE_TEST_SUPER: str = ""              # SUPERTABLE_TEST_SUPER
    SUPERTABLE_TEST_ENGINE: str = ""             # SUPERTABLE_TEST_ENGINE
    SUPERTABLE_TEST_TIMEOUT_SEC: float = 0.0     # SUPERTABLE_TEST_TIMEOUT_SEC
    XDG_CONFIG_HOME: str = ""                    # XDG_CONFIG_HOME

    # ── Reflection UI ────────────────────────────────────────────────
    SUPERTABLE_UI_HOST: str = "0.0.0.0"          # SUPERTABLE_UI_HOST
    SUPERTABLE_UI_PORT: int = 8050               # SUPERTABLE_UI_PORT
    SUPERTABLE_STATIC_DIR: str = ""              # SUPERTABLE_STATIC_DIR
    SUPERTABLE_ODATA_BASE_URL: str = "/api/v1/reflection"  # SUPERTABLE_ODATA_BASE_URL
    SUPERTABLE_ODATA_HOST: str = "0.0.0.0"               # SUPERTABLE_ODATA_HOST
    SUPERTABLE_ODATA_PORT: int = 8052                     # SUPERTABLE_ODATA_PORT
    # Whether a table with rows that have no row id (from before row ids
    # existed) is keyed for OData all the same. Its feed leaves those rows out.
    SUPERTABLE_ODATA_ALLOW_ROWS_WITHOUT_ID: bool = False
    SUPERTABLE_REFLECTION_STATE_DIR: str = "/tmp/supertable_reflection"  # SUPERTABLE_REFLECTION_STATE_DIR
    TEMPLATES_DIR: str = ""                      # TEMPLATES_DIR

    # ── Logging ──────────────────────────────────────────────────────
    SUPERTABLE_LOG_LEVEL: str = "INFO"           # SUPERTABLE_LOG_LEVEL
    SUPERTABLE_LOG_FORMAT: str = "json"          # SUPERTABLE_LOG_FORMAT
    SUPERTABLE_LOG_FILE: str = ""                # SUPERTABLE_LOG_FILE
    SUPERTABLE_LOG_COLOR: str = ""               # SUPERTABLE_LOG_COLOR
    SUPERTABLE_CORRELATION_HEADER: str = "X-Correlation-ID"  # SUPERTABLE_CORRELATION_HEADER
    NO_COLOR: bool = False                       # NO_COLOR (standard)

    # ── Monitoring ───────────────────────────────────────────────────
    SUPERTABLE_MONITORING_ENABLED: bool = True    # SUPERTABLE_MONITORING_ENABLED
    SUPERTABLE_MONITOR_CACHE_MAX: int = 256      # SUPERTABLE_MONITOR_CACHE_MAX

    # ── Rate Limiting ────────────────────────────────────────────────
    SUPERTABLE_API_RATE_LIMIT_ENABLED: bool = False  # SUPERTABLE_API_RATE_LIMIT_ENABLED
    SUPERTABLE_API_RATE_LIMIT_RPM: int = 300         # SUPERTABLE_API_RATE_LIMIT_RPM (requests per minute)

    # ── Notebook / Python Worker ─────────────────────────────────────
    SUPERTABLE_NOTEBOOK_PORT: int = 8010         # SUPERTABLE_NOTEBOOK_PORT  (unified: 8010)

    # ── Meta Reader / Caching ────────────────────────────────────────
    SUPERTABLE_SUPER_META_CACHE_TTL_S: Optional[float] = None  # SUPERTABLE_SUPER_META_CACHE_TTL_S

    # Max number of tables whose *latest* stats artifact is held in the
    # in-process stats cache (one DataFrame per table; older versions are
    # always read fresh and never cached).  0 disables caching.
    SUPERTABLE_STATS_CACHE_MAX_TABLES: int = 64   # SUPERTABLE_STATS_CACHE_MAX_TABLES

    # Bytes of key values the write path keeps in the process for small data
    # files (their distinct values in the columns they were matched on), so
    # that an upsert or delete need not read a small file that holds none of
    # its keys.  Least recently used files go first.  0 keeps nothing and
    # turns the test off: every file the key range cannot rule out is read.
    SUPERTABLE_KEY_VALUES_CACHE_MAX_BYTES: int = 32 * 1024 * 1024   # SUPERTABLE_KEY_VALUES_CACHE_MAX_BYTES

    # How many of the files an upsert or delete could not rule out are read at
    # a time.  The files are used in the order given; the ones after the file
    # in use are read ahead by threads the process keeps.  0 chooses by the
    # storage: 2 on LOCAL, and one file after another on an object store,
    # where several at a time is faster and is the operator's to set (a store
    # that limits requests refuses sooner, and a file that is refused again
    # when it is read alone ends the write).  1 reads one file after another,
    # as before; at most 8.  A value that is not a whole number reads one file
    # after another.
    SUPERTABLE_WRITE_READ_AHEAD_THREADS: int = 0   # SUPERTABLE_WRITE_READ_AHEAD_THREADS

    # A delete keyed on a column no file of the table has (a misspelt name),
    # and an upsert whose NULL key in such a column would replace rows it
    # does not name, are refused, and so is a delete whose newer_than column
    # no file has.  Off, they go through as in 3.5.8, with a warning in the
    # log: such a key matches no row, and without the version column the rows
    # the keys name are deleted.
    SUPERTABLE_REFUSE_UNKNOWN_KEY_COLUMNS: bool = True   # SUPERTABLE_REFUSE_UNKNOWN_KEY_COLUMNS

    # Max number of tables whose *latest* tombstone (deletion-vector) artifact is
    # held in the in-process tombstone cache (one DataFrame per table; older
    # versions are always read fresh and never cached).  Mirrors the stats cache
    # so a process writing in a loop skips the carry-forward read.  0 disables.
    # Deletion-vector parts before a checkpoint collapses them into one base.
    # The vector is append-only: each write adds a part holding only the rowids
    # IT removed, instead of restating every earlier deletion (which was
    # quadratic — 200,000 deletions caused 10,100,000 rows to be written).
    # This bounds both the part count and the per-query read fan-out.
    # Measured DISTINCT-scan cost of a 1M-row vector at 100 parts: +11% on
    # local disk, and 0.73x (i.e. FASTER) on MinIO, where DuckDB fetches the
    # parts in parallel.  500 parts is where local cost turns sharply (+167%).
    SUPERTABLE_TOMBSTONE_MAX_PARTS: int = 100  # SUPERTABLE_TOMBSTONE_MAX_PARTS

    # --- Streaming queries ---
    # Rows per Arrow batch handed to the consumer. Bigger batches amortise
    # per-batch overhead; smaller ones lower time-to-first-byte and make
    # cancellation land sooner, since cancel is only checked between batches.
    SUPERTABLE_STREAM_BATCH_ROWS: int = 65_536
    # Target size of one spilled chunk. Chunks are the unit another instance
    # fetches, so this trades object count against per-object overhead.
    SUPERTABLE_STREAM_CHUNK_BYTES: int = 32 * 1024 * 1024
    # How far the producer may run ahead of the consumer, in chunks.
    # 0 (the default) means "do not wait for a consumer at all".
    #
    # A job exists precisely because the consumer may arrive later, from another
    # container — so coupling the producer to it by default made a
    # fire-and-forget export stall after a few chunks and never finish. Storage
    # is bounded instead by SUPERTABLE_STREAM_MAX_SPILL_BYTES and by the job
    # deadline, neither of which depends on anyone reading.
    #
    # Set this above 0 only for a live, attached consumer where you would rather
    # slow the producer than spill ahead of the reader.
    SUPERTABLE_STREAM_MAX_AHEAD_CHUNKS: int = 0
    # Hard cap on what one job may spill, bytes. 0 = unlimited. This is the
    # real protection against an unbounded export: it does not care whether a
    # consumer exists, so it cannot deadlock the way consumer coupling did.
    SUPERTABLE_STREAM_MAX_SPILL_BYTES: int = 0
    # Default wall-clock budget for a streaming job, seconds. 0 = no deadline.
    SUPERTABLE_STREAM_DEADLINE_SEC: int = 3600
    # How long a finished job's spilled chunks and Redis keys survive.
    SUPERTABLE_STREAM_JOB_TTL_SEC: int = 3600
    # Worker threads and at most sixteen admitted running/queued background jobs.
    SUPERTABLE_STREAM_MAX_CONCURRENT_JOBS: int = 4
    # Whether iter_job_batches ends without an error on a job that was
    # cancelled, ran out of time or lost its record, after the part it wrote.
    # A caller can also ask for that itself, with allow_partial=True.
    SUPERTABLE_STREAM_ALLOW_PARTIAL: bool = False
    SUPERTABLE_TOMBSTONE_CACHE_MAX_TABLES: int = 64   # SUPERTABLE_TOMBSTONE_CACHE_MAX_TABLES

    # Read-path file pruning: when True the estimator uses the stats artifact to
    # drop parquet files that provably can't satisfy a query's WHERE predicates.
    # Conservative (never drops a file that could match); set False to disable.
    SUPERTABLE_READ_PRUNING_ENABLED: bool = True  # SUPERTABLE_READ_PRUNING_ENABLED

    # Projection-aware read sizing: when True the estimator charges a query only
    # the on-disk (compressed) bytes of the columns it selects — via per-column
    # ``compressed_bytes`` in the stats artifact, falling back to a type-width
    # ratio of the whole file. Drives AUTO engine routing (lite/pro/spark). Set
    # False to fall back to whole-file sizing (every query charged all columns).
    SUPERTABLE_READ_PROJECTION_SIZING_ENABLED: bool = True

    # File order for top-N reads: when True, a query of the shape
    # ``SELECT ... FROM one_table ORDER BY column [DESC] LIMIT n`` has the
    # table's files handed to DuckDB in the order of that column's stored
    # bounds (newest first for DESC) instead of the order they were written
    # in, so its top-N can skip most of them. Never changes which rows come
    # back; applied only where the statistics show the columns a read returns
    # are the same either way. Set False to hand files over as listed.
    SUPERTABLE_READ_FILE_ORDER_ENABLED: bool = True

    # A write compares its columns' types with the types the table's files
    # hold: a column is stored in the table's type where every value fits it
    # exactly, and the write is refused where the column could not be read
    # exactly beside the stored ones (supertable/column_types.py). Set False
    # to take every frame as it comes, as releases before this did: values
    # can then be read rounded, as text, or not at all.
    SUPERTABLE_WRITE_TYPE_CHECK_ENABLED: bool = True

    # ── Audit ────────────────────────────────────────────────────────
    # Audit is OFF by default.  Enable per-organization in the WebUI
    # /ui/audit → Compliance tab (persisted at supertable:{org}:system:audit:config),
    # or globally via the SUPERTABLE_AUDIT_ENABLED env var.
    SUPERTABLE_AUDIT_ENABLED: bool = False                   # SUPERTABLE_AUDIT_ENABLED
    SUPERTABLE_AUDIT_RETENTION_DAYS: int = 2555              # SUPERTABLE_AUDIT_RETENTION_DAYS (~7 years)
    SUPERTABLE_AUDIT_BATCH_SIZE: int = 1000                  # SUPERTABLE_AUDIT_BATCH_SIZE
    SUPERTABLE_AUDIT_FLUSH_INTERVAL_SEC: int = 60            # SUPERTABLE_AUDIT_FLUSH_INTERVAL_SEC
    SUPERTABLE_AUDIT_REDIS_STREAM_TTL_HOURS: int = 24        # SUPERTABLE_AUDIT_REDIS_STREAM_TTL_HOURS
    SUPERTABLE_AUDIT_REDIS_STREAM_MAXLEN: int = 100000       # SUPERTABLE_AUDIT_REDIS_STREAM_MAXLEN
    SUPERTABLE_AUDIT_HASH_CHAIN: bool = True                 # SUPERTABLE_AUDIT_HASH_CHAIN
    SUPERTABLE_AUDIT_LOG_QUERIES: bool = True                # SUPERTABLE_AUDIT_LOG_QUERIES
    SUPERTABLE_AUDIT_LOG_READS: bool = True                  # SUPERTABLE_AUDIT_LOG_READS
    SUPERTABLE_AUDIT_ALERT_WEBHOOK: str = ""                 # SUPERTABLE_AUDIT_ALERT_WEBHOOK
    SUPERTABLE_AUDIT_LEGAL_HOLD: bool = False                # SUPERTABLE_AUDIT_LEGAL_HOLD
    SUPERTABLE_AUDIT_FERNET_KEY: str = ""                    # SUPERTABLE_AUDIT_FERNET_KEY
    SUPERTABLE_AUDIT_PROOF_KEY: str = ""                     # SUPERTABLE_AUDIT_PROOF_KEY (separate HMAC key)
    SUPERTABLE_AUDIT_SIEM_ENABLED: bool = True               # SUPERTABLE_AUDIT_SIEM_ENABLED
    SUPERTABLE_AUDIT_SIEM_MAX_CONSUMERS: int = 10            # SUPERTABLE_AUDIT_SIEM_MAX_CONSUMERS
    SUPERTABLE_AUDIT_EXPORT_ALLOW_INCOMPLETE: bool = False   # SUPERTABLE_AUDIT_EXPORT_ALLOW_INCOMPLETE
    SUPERTABLE_AUDIT_PROOF_ALLOW_OPEN_DAY: bool = False      # SUPERTABLE_AUDIT_PROOF_ALLOW_OPEN_DAY

    # ── Data Sharing ────────────────────────────────────────────────
    SUPERTABLE_SHARE_PRESIGN_TTL: int = 14400                # SUPERTABLE_SHARE_PRESIGN_TTL (seconds, default 4h)
    SUPERTABLE_SHARE_REFRESH_BUFFER: int = 600               # SUPERTABLE_SHARE_REFRESH_BUFFER (seconds, refresh 10min before expiry)
    SUPERTABLE_LINKED_SHARE_WRITES: bool = False             # SUPERTABLE_LINKED_SHARE_WRITES (write, compact, mirror and export a linked share)


    # ── Convenience properties ───────────────────────────────────────

    def __repr__(self) -> str:
        # Imported lazily so this module remains safe to import before the
        # package and its logging/catalog machinery.
        from supertable.utils.diagnostic_redaction import (
            is_sensitive_name, redact_data, redact_text,
        )

        values = []
        for item in fields(self):
            value = getattr(self, item.name)
            # The path of a webhook URL is what lets a caller in.
            secret = is_sensitive_name(item.name) or item.name.endswith("_WEBHOOK")
            safe = "<redacted>" if secret else redact_data(value)
            values.append(f"{item.name}={safe!r}")
        return redact_text(f"Settings({', '.join(values)})")

    @property
    def effective_api_host(self) -> str:
        """API bind address: SUPERTABLE_API_HOST."""
        return self.SUPERTABLE_API_HOST

    @property
    def effective_redis_url(self) -> Optional[str]:
        """Redis URL: SUPERTABLE_REFLECTION_REDIS_URL → SUPERTABLE_REDIS_URL → REDIS_URL."""
        return (
            self.SUPERTABLE_REFLECTION_REDIS_URL
            or self.SUPERTABLE_REDIS_URL
            or None
        )

    @property
    def effective_redis_sentinel_password(self) -> str:
        """Sentinel password: SUPERTABLE_REDIS_SENTINEL_PASSWORD → SUPERTABLE_REDIS_PASSWORD."""
        return self.SUPERTABLE_REDIS_SENTINEL_PASSWORD or self.SUPERTABLE_REDIS_PASSWORD

    @property
    def effective_storage_bucket(self) -> str:
        """For Azure: STORAGE_BUCKET → AZURE_CONTAINER → 'supertable'."""
        return self.STORAGE_BUCKET or self.AZURE_CONTAINER or "supertable"

    @property
    def effective_storage_endpoint(self) -> str:
        """For Azure: STORAGE_ENDPOINT_URL → AZURE_BLOB_ENDPOINT."""
        return self.STORAGE_ENDPOINT_URL or self.AZURE_BLOB_ENDPOINT

    @property
    def effective_storage_access_key(self) -> str:
        """For Azure: STORAGE_ACCESS_KEY → AZURE_STORAGE_KEY."""
        return self.STORAGE_ACCESS_KEY or self.AZURE_STORAGE_KEY

    @property
    def effective_gcs_bucket(self) -> str:
        """For GCP: GCS_BUCKET → STORAGE_BUCKET → 'supertable'."""
        return self.GCS_BUCKET or self.STORAGE_BUCKET or "supertable"


# ── Builder ──────────────────────────────────────────────────────────

def _build_settings() -> Settings:
    """Construct Settings from the environment (called once at import time)."""

    # Superuser token: unified fallback chain
    superuser_token = (
        _env_str("SUPERTABLE_SUPERUSER_TOKEN")
        or _env_str("SUPERTABLE_SUPERTOKEN")
        or ""
    )

    # MCP auth token: unified fallback chain
    mcp_token = (
        _env_str("SUPERTABLE_MCP_TOKEN")
        or _env_str("SUPERTABLE_MCP_AUTH_TOKEN")
        or ""
    )

    # API host fallback
    api_host = _env_str("SUPERTABLE_API_HOST") or "0.0.0.0"

    # Meta cache TTL
    meta_ttl = _env_float_optional("SUPERTABLE_SUPER_META_CACHE_TTL_S")

    # XDG fallback
    xdg = _env_str("XDG_CONFIG_HOME") or os.path.join(
        os.path.expanduser("~"), ".config"
    )


    return Settings(
        # ── Core ─────────────────────────────────────────────────────
        SUPERTABLE_HOME=_env_str("SUPERTABLE_HOME", "~/supertable"),
        SUPERTABLE_ORGANIZATION=_env_str("SUPERTABLE_ORGANIZATION"),
        SUPERTABLE_PREFIX=_env_str("SUPERTABLE_PREFIX"),
        DOTENV_PATH=_env_str("DOTENV_PATH", ".env"),

        # ── Defaults ─────────────────────────────────────────────────
        MAX_MEMORY_CHUNK_SIZE=_env_int("MAX_MEMORY_CHUNK_SIZE", 16 * 1024 * 1024),
        MAX_OVERLAPPING_FILES=_env_int("MAX_OVERLAPPING_FILES", 100),
        MAX_TOMBSTONE_ROWS=_env_int("MAX_TOMBSTONE_ROWS", 1_000_000),
        DEFAULT_TIMEOUT_SEC=_env_int("DEFAULT_TIMEOUT_SEC", 60),
        DEFAULT_LOCK_DURATION_SEC=_env_int("DEFAULT_LOCK_DURATION_SEC", 30),
        IS_SHOW_TIMING=_env_bool("IS_SHOW_TIMING", True),

        # ── Storage ──────────────────────────────────────────────────
        STORAGE_TYPE=_env_str("STORAGE_TYPE", "LOCAL").upper(),
        STORAGE_BUCKET=_env_str("STORAGE_BUCKET", "supertable"),
        STORAGE_REGION=_env_str("STORAGE_REGION", "us-east-1"),
        STORAGE_ENDPOINT_URL=_env_str("STORAGE_ENDPOINT_URL"),
        STORAGE_ACCESS_KEY=_env_str("STORAGE_ACCESS_KEY"),
        STORAGE_SECRET_KEY=_env_str("STORAGE_SECRET_KEY"),
        STORAGE_SESSION_TOKEN=_env_str("STORAGE_SESSION_TOKEN"),
        STORAGE_FORCE_PATH_STYLE=_env_bool("STORAGE_FORCE_PATH_STYLE", True),
        STORAGE_USE_SSL=_env_bool("STORAGE_USE_SSL", None),

        # ── Storage — Azure ──────────────────────────────────────────
        AZURE_STORAGE_ACCOUNT=_env_str("AZURE_STORAGE_ACCOUNT"),
        AZURE_CONTAINER=_env_str("AZURE_CONTAINER"),
        AZURE_BLOB_ENDPOINT=_env_str("AZURE_BLOB_ENDPOINT"),
        AZURE_STORAGE_CONNECTION_STRING=_env_str("AZURE_STORAGE_CONNECTION_STRING"),
        AZURE_STORAGE_KEY=_env_str("AZURE_STORAGE_KEY"),
        AZURE_SAS_TOKEN=_env_str("AZURE_SAS_TOKEN"),

        # ── Storage — GCP ────────────────────────────────────────────
        GCS_BUCKET=_env_str("GCS_BUCKET"),
        GOOGLE_APPLICATION_CREDENTIALS=_env_str("GOOGLE_APPLICATION_CREDENTIALS"),
        GCP_SA_JSON=_env_str("GCP_SA_JSON"),
        GCP_PROJECT=_env_str("GCP_PROJECT"),

        # ── DuckDB Engine ────────────────────────────────────────────
        SUPERTABLE_DUCKDB_MEMORY_LIMIT=_env_str("SUPERTABLE_DUCKDB_MEMORY_LIMIT", "1GB"),
        SUPERTABLE_DUCKDB_THREADS=_env_str("SUPERTABLE_DUCKDB_THREADS"),
        SUPERTABLE_DUCKDB_IO_MULTIPLIER=_env_int("SUPERTABLE_DUCKDB_IO_MULTIPLIER", 3),
        SUPERTABLE_DUCKDB_HTTP_TIMEOUT=_env_str("SUPERTABLE_DUCKDB_HTTP_TIMEOUT"),
        SUPERTABLE_DUCKDB_HTTP_METADATA_CACHE=_env_bool("SUPERTABLE_DUCKDB_HTTP_METADATA_CACHE", True),
        SUPERTABLE_DUCKDB_EXTERNAL_CACHE_SIZE=_env_str("SUPERTABLE_DUCKDB_EXTERNAL_CACHE_SIZE", "5GB"),
        SUPERTABLE_DUCKDB_EXTERNAL_CACHE_DIR=_env_str("SUPERTABLE_DUCKDB_EXTERNAL_CACHE_DIR"),
        SUPERTABLE_DUCKDB_MATERIALIZE=_env_str("SUPERTABLE_DUCKDB_MATERIALIZE", "view"),
        # On by default for Azure: DuckDB is given no credentials for a private
        # container, so it can read a blob only through a SAS URL.
        SUPERTABLE_DUCKDB_PRESIGNED=_env_bool(
            "SUPERTABLE_DUCKDB_PRESIGNED", _env_str("STORAGE_TYPE", "LOCAL").upper() == "AZURE"),
        SUPERTABLE_DUCKDB_USE_HTTPFS=_env_bool("SUPERTABLE_DUCKDB_USE_HTTPFS", False),
        SUPERTABLE_DUCKDB_ALLOW_EXTENSION_DOWNLOAD=_env_bool("SUPERTABLE_DUCKDB_ALLOW_EXTENSION_DOWNLOAD", False),
        SUPERTABLE_DUCKDB_FILE_ACCESS_LOCK=_env_bool("SUPERTABLE_DUCKDB_FILE_ACCESS_LOCK", True),
        SUPERTABLE_DUCKDB_FILE_ACCESS_DIRECTORIES=_env_str("SUPERTABLE_DUCKDB_FILE_ACCESS_DIRECTORIES"),
        SUPERTABLE_DUCKDB_WRITE_PROBE=_env_bool("SUPERTABLE_DUCKDB_WRITE_PROBE", False),
        SUPERTABLE_MIRROR_LIVE_ROWS=_env_bool("SUPERTABLE_MIRROR_LIVE_ROWS", True),
        SUPERTABLE_MIRROR_CAST_MAX_BYTES=_env_int("SUPERTABLE_MIRROR_CAST_MAX_BYTES", 256 * 1024 * 1024),
        SUPERTABLE_RAISE_ON_OUTPUT_FAILURE=_env_bool("SUPERTABLE_RAISE_ON_OUTPUT_FAILURE", False),
        SUPERTABLE_DUCKDB_TOMBSTONE_CACHE_MAX_PER_TABLE=_env_int("SUPERTABLE_DUCKDB_TOMBSTONE_CACHE_MAX_PER_TABLE", 8),
        SUPERTABLE_DUCKDB_TOMBSTONE_CACHE_TTL_SEC=_env_int("SUPERTABLE_DUCKDB_TOMBSTONE_CACHE_TTL_SEC", 300),
        SUPERTABLE_DUCKDB_TOMBSTONE_CACHE_INCREMENTAL=_env_bool(
            "SUPERTABLE_DUCKDB_TOMBSTONE_CACHE_INCREMENTAL", True),
        SUPERTABLE_DUCKDB_VIEW_CACHE_MAX=_env_int("SUPERTABLE_DUCKDB_VIEW_CACHE_MAX", 64),
        SUPERTABLE_DUCKDB_VIEW_CACHE_MAX_CHARS=_env_int(
            "SUPERTABLE_DUCKDB_VIEW_CACHE_MAX_CHARS", 4 * 1024 * 1024),
        SUPERTABLE_DUCKDB_VIEW_CACHE_TTL_SEC=_env_int("SUPERTABLE_DUCKDB_VIEW_CACHE_TTL_SEC", 300),
        SUPERTABLE_DUCKDB_POOL_ENABLED=_env_bool("SUPERTABLE_DUCKDB_POOL_ENABLED", True),
        SUPERTABLE_DUCKDB_POOL_MAX=_env_int("SUPERTABLE_DUCKDB_POOL_MAX", 4),
        SUPERTABLE_DUCKDB_POOL_TTL_SEC=_env_int("SUPERTABLE_DUCKDB_POOL_TTL_SEC", 300),
        SUPERTABLE_DUCKDB_ALLOW_CRASHING_CALLS=_env_bool("SUPERTABLE_DUCKDB_ALLOW_CRASHING_CALLS", False),
        SUPERTABLE_DEBUG_TIMINGS=_env_bool("SUPERTABLE_DEBUG_TIMINGS", False),
        SUPERTABLE_DUCKDB_CA_CERT_FILE=_env_str("SUPERTABLE_DUCKDB_CA_CERT_FILE"),
        SUPERTABLE_DUCKDB_TEXT_COLLATION=_env_str("SUPERTABLE_DUCKDB_TEXT_COLLATION", "nocase").lower(),

        # ── Engine Routing ───────────────────────────────────────────
        SUPERTABLE_ENGINE_LITE_MAX_BYTES=_env_int("SUPERTABLE_ENGINE_LITE_MAX_BYTES", 100 * 1024 * 1024),
        SUPERTABLE_ENGINE_SPARK_MIN_BYTES=_env_int("SUPERTABLE_ENGINE_SPARK_MIN_BYTES", 0),
        SUPERTABLE_ENGINE_FRESHNESS_SEC=_env_int("SUPERTABLE_ENGINE_FRESHNESS_SEC", 300),
        SUPERTABLE_DEFAULT_ENGINE=_env_str("SUPERTABLE_DEFAULT_ENGINE", "AUTO"),
        SUPERTABLE_RBAC_STRICT_FILTERS=_env_bool("SUPERTABLE_RBAC_STRICT_FILTERS", True),
        SUPERTABLE_RBAC_REFUSE_HIDDEN_NAMES=_env_bool("SUPERTABLE_RBAC_REFUSE_HIDDEN_NAMES", True),

        # ── Spark Engine ─────────────────────────────────────────────
        SUPERTABLE_SPARK_QUERY_TIMEOUT=_env_int("SUPERTABLE_SPARK_QUERY_TIMEOUT", 300),
        SUPERTABLE_SPARK_STATEMENT_TIMEOUT=_env_int("SUPERTABLE_SPARK_STATEMENT_TIMEOUT", 120),
        SUPERTABLE_SPARK_CONNECT_TIMEOUT=_env_int("SUPERTABLE_SPARK_CONNECT_TIMEOUT", 30),
        SUPERTABLE_SPARK_PRESIGNED=_env_bool("SUPERTABLE_SPARK_PRESIGNED", False),
        SUPERTABLE_SPARK_PROBE_TIMEOUT=_env_int("SUPERTABLE_SPARK_PROBE_TIMEOUT", 5),
        SUPERTABLE_SPARK_PROBE_RETRY_SEC=_env_int("SUPERTABLE_SPARK_PROBE_RETRY_SEC", 30),
        SUPERTABLE_SPARK_SESSION_IDLE_SEC=_env_int("SUPERTABLE_SPARK_SESSION_IDLE_SEC", 180),
        SUPERTABLE_SPARK_PROVEN_SQL_ONLY=_env_bool("SUPERTABLE_SPARK_PROVEN_SQL_ONLY", True),
        SUPERTABLE_SPARK_SEND_S3_OPTIONS=_env_bool("SUPERTABLE_SPARK_SEND_S3_OPTIONS", False),
        SUPERTABLE_SPARK_SESSION_VERSIONS_MAX=_env_int("SUPERTABLE_SPARK_SESSION_VERSIONS_MAX", 5),
        SUPERTABLE_SPARK_SESSION_CACHE_MAX=_env_int("SUPERTABLE_SPARK_SESSION_CACHE_MAX", 64),
        SUPERTABLE_SPARK_CACHE_SNAPSHOTS=_env_bool("SUPERTABLE_SPARK_CACHE_SNAPSHOTS", False),

        # ── Redis ────────────────────────────────────────────────────
        SUPERTABLE_REDIS_URL=_env_str("SUPERTABLE_REDIS_URL"),
        SUPERTABLE_REDIS_HOST=_env_str("SUPERTABLE_REDIS_HOST", "localhost"),
        SUPERTABLE_REDIS_PORT=_env_int("SUPERTABLE_REDIS_PORT", 6379),
        SUPERTABLE_REDIS_DB=_env_int("SUPERTABLE_REDIS_DB", 0),
        SUPERTABLE_REDIS_TIMEOUT=_env_float("SUPERTABLE_REDIS_TIMEOUT", 5.0),
        SUPERTABLE_REDIS_PASSWORD=_env_str("SUPERTABLE_REDIS_PASSWORD"),
        SUPERTABLE_REDIS_USERNAME=_env_str("SUPERTABLE_REDIS_USERNAME"),
        SUPERTABLE_REDIS_SSL=_env_bool("SUPERTABLE_REDIS_SSL", False),
        SUPERTABLE_REDIS_SENTINEL=_env_bool("SUPERTABLE_REDIS_SENTINEL", False),
        SUPERTABLE_REDIS_SENTINELS=_env_str("SUPERTABLE_REDIS_SENTINELS"),
        SUPERTABLE_REDIS_SENTINEL_MASTER=_env_str("SUPERTABLE_REDIS_SENTINEL_MASTER", "mymaster"),
        SUPERTABLE_REDIS_SENTINEL_PASSWORD=_env_str("SUPERTABLE_REDIS_SENTINEL_PASSWORD"),
        SUPERTABLE_REDIS_SENTINEL_STRICT=_env_str("SUPERTABLE_REDIS_SENTINEL_STRICT"),

        SUPERTABLE_REFLECTION_REDIS_URL=_env_str("SUPERTABLE_REFLECTION_REDIS_URL"),
        SUPERTABLE_REDIS_WAIT_REPLICAS=_env_int("SUPERTABLE_REDIS_WAIT_REPLICAS", 0),
        SUPERTABLE_REDIS_WAIT_REPLICAS_TIMEOUT_MS=_env_int("SUPERTABLE_REDIS_WAIT_REPLICAS_TIMEOUT_MS", 1000),

        # ── API Server ───────────────────────────────────────────────
        SUPERTABLE_API_HOST=api_host,
        SUPERTABLE_API_PORT=_env_int("SUPERTABLE_API_PORT", 8051),
        UVICORN_RELOAD=_env_bool("UVICORN_RELOAD", False),
        SUPERTABLE_PROXY_TIMEOUT=_env_float("SUPERTABLE_PROXY_TIMEOUT", 60.0),

        # ── Auth ─────────────────────────────────────────────────────
        SUPERTABLE_AUTH_MODE=_env_str("SUPERTABLE_AUTH_MODE", "api_key").lower(),
        SUPERTABLE_AUTH_HEADER_NAME=_env_str("SUPERTABLE_AUTH_HEADER_NAME", "X-API-Key"),
        SUPERTABLE_API_KEY=_env_str("SUPERTABLE_API_KEY"),
        SUPERTABLE_BEARER_TOKEN=_env_str("SUPERTABLE_BEARER_TOKEN"),
        SUPERTABLE_SUPERUSER_TOKEN=superuser_token,
        SUPERTABLE_SESSION_SECRET=_env_str("SUPERTABLE_SESSION_SECRET"),
        SUPERTABLE_ROLE=_env_str("SUPERTABLE_ROLE"),
        SUPERTABLE_LOGIN_MASK=_env_int("SUPERTABLE_LOGIN_MASK", 1),
        SECURE_COOKIES=_env_bool("SECURE_COOKIES", False),

        # ── MCP Server ───────────────────────────────────────────────
        SUPERTABLE_MCP_TOKEN=mcp_token,
        SUPERTABLE_MCP_PORT=_env_int("SUPERTABLE_MCP_PORT", 8000),
        SUPERTABLE_DEFAULT_LIMIT=_env_int("SUPERTABLE_DEFAULT_LIMIT", 200),
        SUPERTABLE_MAX_LIMIT=_env_int("SUPERTABLE_MAX_LIMIT", 5000),
        SUPERTABLE_DEFAULT_QUERY_TIMEOUT_SEC=_env_float("SUPERTABLE_DEFAULT_QUERY_TIMEOUT_SEC", 60.0),
        SUPERTABLE_MAX_CONCURRENCY=_env_int("SUPERTABLE_MAX_CONCURRENCY", 6),
        MCP_SERVER_PATH=_env_str("MCP_SERVER_PATH", "mcp_server.py"),
        MCP_WIRE=_env_str("MCP_WIRE", "ndjson"),
        SUPERTABLE_ALLOWED_HOSTS=_env_str("SUPERTABLE_ALLOWED_HOSTS", "*"),

        # ── MCP Web Server ───────────────────────────────────────────
        SUPERTABLE_MCP_WEB_HOST=_env_str("SUPERTABLE_MCP_WEB_HOST", "0.0.0.0"),
        SUPERTABLE_MCP_WEB_PORT=_env_int("SUPERTABLE_MCP_WEB_PORT", 8099),
        SUPERTABLE_MCP_WEB_DISABLE_SUBPROCESS=_env_bool("SUPERTABLE_MCP_WEB_DISABLE_SUBPROCESS", False),
        SUPERTABLE_MCP_HTTP_TOKEN=_env_str("SUPERTABLE_MCP_HTTP_TOKEN"),
        FORWARDED_ALLOW_IPS=_env_str("FORWARDED_ALLOW_IPS", "*"),

        # ── MCP Client (test/CLI) ────────────────────────────────────
        SUPERTABLE_TEST_ORG=_env_str("SUPERTABLE_TEST_ORG"),
        SUPERTABLE_TEST_SUPER=_env_str("SUPERTABLE_TEST_SUPER"),
        SUPERTABLE_TEST_ENGINE=_env_str("SUPERTABLE_TEST_ENGINE"),
        SUPERTABLE_TEST_TIMEOUT_SEC=_env_float("SUPERTABLE_TEST_TIMEOUT_SEC", 0.0),
        XDG_CONFIG_HOME=xdg,

        # ── Reflection UI ────────────────────────────────────────────
        SUPERTABLE_UI_HOST=_env_str("SUPERTABLE_UI_HOST", "0.0.0.0"),
        SUPERTABLE_UI_PORT=_env_int("SUPERTABLE_UI_PORT", 8050),
        SUPERTABLE_STATIC_DIR=_env_str("SUPERTABLE_STATIC_DIR"),
        SUPERTABLE_ODATA_BASE_URL=_env_str("SUPERTABLE_ODATA_BASE_URL", "/api/v1/reflection"),
        SUPERTABLE_ODATA_HOST=_env_str("SUPERTABLE_ODATA_HOST") or "0.0.0.0",
        SUPERTABLE_ODATA_PORT=_env_int("SUPERTABLE_ODATA_PORT", 8052),
        SUPERTABLE_ODATA_ALLOW_ROWS_WITHOUT_ID=_env_bool("SUPERTABLE_ODATA_ALLOW_ROWS_WITHOUT_ID", False),
        SUPERTABLE_REFLECTION_STATE_DIR=_env_str("SUPERTABLE_REFLECTION_STATE_DIR", "/tmp/supertable_reflection"),
        TEMPLATES_DIR=_env_str("TEMPLATES_DIR"),

        # ── Logging ──────────────────────────────────────────────────
        SUPERTABLE_LOG_LEVEL=_env_str("SUPERTABLE_LOG_LEVEL", "INFO").upper(),
        SUPERTABLE_LOG_FORMAT=_env_str("SUPERTABLE_LOG_FORMAT", "json").lower(),
        SUPERTABLE_LOG_FILE=_env_str("SUPERTABLE_LOG_FILE"),
        SUPERTABLE_LOG_COLOR=_env_str("SUPERTABLE_LOG_COLOR"),
        SUPERTABLE_CORRELATION_HEADER=_env_str("SUPERTABLE_CORRELATION_HEADER", "X-Correlation-ID"),
        NO_COLOR=os.getenv("NO_COLOR") is not None,

        # ── Monitoring ───────────────────────────────────────────────
        SUPERTABLE_MONITORING_ENABLED=_env_bool("SUPERTABLE_MONITORING_ENABLED", True),
        SUPERTABLE_MONITOR_CACHE_MAX=_env_int("SUPERTABLE_MONITOR_CACHE_MAX", 256),

        # ── Rate Limiting ────────────────────────────────────────────
        SUPERTABLE_API_RATE_LIMIT_ENABLED=_env_bool("SUPERTABLE_API_RATE_LIMIT_ENABLED", False),
        SUPERTABLE_API_RATE_LIMIT_RPM=_env_int("SUPERTABLE_API_RATE_LIMIT_RPM", 300),

        # ── Notebook / Python Worker ─────────────────────────────────
        SUPERTABLE_NOTEBOOK_PORT=_env_int("SUPERTABLE_NOTEBOOK_PORT", 8010),

        # ── Meta Reader / Caching ────────────────────────────────────
        SUPERTABLE_SUPER_META_CACHE_TTL_S=meta_ttl,
        SUPERTABLE_STATS_CACHE_MAX_TABLES=_env_int("SUPERTABLE_STATS_CACHE_MAX_TABLES", 64),
        SUPERTABLE_KEY_VALUES_CACHE_MAX_BYTES=_env_int("SUPERTABLE_KEY_VALUES_CACHE_MAX_BYTES", 32 * 1024 * 1024),
        SUPERTABLE_WRITE_READ_AHEAD_THREADS=_env_read_ahead_threads(),
        SUPERTABLE_REFUSE_UNKNOWN_KEY_COLUMNS=_env_bool("SUPERTABLE_REFUSE_UNKNOWN_KEY_COLUMNS", True),
        SUPERTABLE_TOMBSTONE_MAX_PARTS=_env_int("SUPERTABLE_TOMBSTONE_MAX_PARTS", 100),
        SUPERTABLE_STREAM_BATCH_ROWS=_env_int("SUPERTABLE_STREAM_BATCH_ROWS", 65_536),
        SUPERTABLE_STREAM_CHUNK_BYTES=_env_int("SUPERTABLE_STREAM_CHUNK_BYTES", 32 * 1024 * 1024),
        SUPERTABLE_STREAM_MAX_AHEAD_CHUNKS=_env_int("SUPERTABLE_STREAM_MAX_AHEAD_CHUNKS", 0),
        SUPERTABLE_STREAM_MAX_SPILL_BYTES=_env_int("SUPERTABLE_STREAM_MAX_SPILL_BYTES", 0),
        SUPERTABLE_STREAM_DEADLINE_SEC=_env_int("SUPERTABLE_STREAM_DEADLINE_SEC", 3600),
        SUPERTABLE_STREAM_JOB_TTL_SEC=_env_int("SUPERTABLE_STREAM_JOB_TTL_SEC", 3600),
        SUPERTABLE_STREAM_MAX_CONCURRENT_JOBS=_env_int("SUPERTABLE_STREAM_MAX_CONCURRENT_JOBS", 4),
        SUPERTABLE_STREAM_ALLOW_PARTIAL=_env_bool("SUPERTABLE_STREAM_ALLOW_PARTIAL", False),
        SUPERTABLE_TOMBSTONE_CACHE_MAX_TABLES=_env_int("SUPERTABLE_TOMBSTONE_CACHE_MAX_TABLES", 64),
        SUPERTABLE_READ_PRUNING_ENABLED=_env_bool("SUPERTABLE_READ_PRUNING_ENABLED", True),
        SUPERTABLE_READ_PROJECTION_SIZING_ENABLED=_env_bool("SUPERTABLE_READ_PROJECTION_SIZING_ENABLED", True),
        SUPERTABLE_READ_FILE_ORDER_ENABLED=_env_bool("SUPERTABLE_READ_FILE_ORDER_ENABLED", True),
        SUPERTABLE_WRITE_TYPE_CHECK_ENABLED=_env_bool("SUPERTABLE_WRITE_TYPE_CHECK_ENABLED", True),

        # ── Audit ────────────────────────────────────────────────────
        SUPERTABLE_AUDIT_ENABLED=_env_bool("SUPERTABLE_AUDIT_ENABLED", False),
        SUPERTABLE_AUDIT_RETENTION_DAYS=_env_int("SUPERTABLE_AUDIT_RETENTION_DAYS", 2555),
        SUPERTABLE_AUDIT_BATCH_SIZE=_env_int("SUPERTABLE_AUDIT_BATCH_SIZE", 1000),
        SUPERTABLE_AUDIT_FLUSH_INTERVAL_SEC=_env_int("SUPERTABLE_AUDIT_FLUSH_INTERVAL_SEC", 60),
        SUPERTABLE_AUDIT_REDIS_STREAM_TTL_HOURS=_env_int("SUPERTABLE_AUDIT_REDIS_STREAM_TTL_HOURS", 24),
        SUPERTABLE_AUDIT_REDIS_STREAM_MAXLEN=_env_int("SUPERTABLE_AUDIT_REDIS_STREAM_MAXLEN", 100000),
        SUPERTABLE_AUDIT_HASH_CHAIN=_env_bool("SUPERTABLE_AUDIT_HASH_CHAIN", True),
        SUPERTABLE_AUDIT_LOG_QUERIES=_env_bool("SUPERTABLE_AUDIT_LOG_QUERIES", True),
        SUPERTABLE_AUDIT_LOG_READS=_env_bool("SUPERTABLE_AUDIT_LOG_READS", True),
        SUPERTABLE_AUDIT_ALERT_WEBHOOK=_env_str("SUPERTABLE_AUDIT_ALERT_WEBHOOK"),
        SUPERTABLE_AUDIT_LEGAL_HOLD=_env_bool("SUPERTABLE_AUDIT_LEGAL_HOLD", False),
        SUPERTABLE_AUDIT_FERNET_KEY=_env_str("SUPERTABLE_AUDIT_FERNET_KEY"),
        SUPERTABLE_AUDIT_PROOF_KEY=_env_str("SUPERTABLE_AUDIT_PROOF_KEY"),
        SUPERTABLE_AUDIT_SIEM_ENABLED=_env_bool("SUPERTABLE_AUDIT_SIEM_ENABLED", True),
        SUPERTABLE_AUDIT_SIEM_MAX_CONSUMERS=_env_int("SUPERTABLE_AUDIT_SIEM_MAX_CONSUMERS", 10),
        SUPERTABLE_AUDIT_EXPORT_ALLOW_INCOMPLETE=_env_bool("SUPERTABLE_AUDIT_EXPORT_ALLOW_INCOMPLETE", False),
        SUPERTABLE_AUDIT_PROOF_ALLOW_OPEN_DAY=_env_bool("SUPERTABLE_AUDIT_PROOF_ALLOW_OPEN_DAY", False),
        # Data Sharing
        SUPERTABLE_SHARE_PRESIGN_TTL=_env_int("SUPERTABLE_SHARE_PRESIGN_TTL", 14400),
        SUPERTABLE_SHARE_REFRESH_BUFFER=_env_int("SUPERTABLE_SHARE_REFRESH_BUFFER", 600),
        SUPERTABLE_LINKED_SHARE_WRITES=_env_bool("SUPERTABLE_LINKED_SHARE_WRITES", False),
    )


# ── Module-level singleton ───────────────────────────────────────────
settings: Settings = _build_settings()

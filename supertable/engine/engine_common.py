# route: supertable.engine.engine_common

from __future__ import annotations

import fcntl
import glob
import hashlib
import json
import os
import re
import shutil
import threading
import time
import uuid
import weakref
from dataclasses import dataclass
from functools import lru_cache
from itertools import groupby
from typing import Any, Callable, Dict, List, Optional, Tuple
from urllib.parse import urlparse

import duckdb
import sqlglot
from sqlglot import exp

from supertable.config.defaults import logger
from supertable.config.settings import endpoint_uses_tls, settings
from supertable.config.homedir import get_app_home
from supertable.engine.engine_config import normalize_memory_size
from supertable.utils.engine_reading import (
    PIVOT_BY_FILTERS,
    EngineReadingError,
    engine_reading,
    name_as_compared,
)
from supertable.utils.exact_text import compared_exactly
from supertable.utils.sql_compat import (
    is_cte_reference,
    normalize_and_parse,
    table_reading_keys,
    written_table,
)
from supertable.utils.sql_read import limited


# =========================================================
# SQL helpers
# =========================================================

def quote_identifier(name: str) -> str:
    """Write a SQL identifier with its spelling preserved."""
    return '"' + name.replace('"', '""') + '"'


def quote_if_needed(col: str) -> str:
    """A column name as the library writes it into SQL: in double quotes.

    Always, whatever the name looks like (``*`` and an empty name are left as
    they are).  A name used to be quoted only when it had a character other
    than a letter, a digit or an underscore, and so a column named with a
    word of the SQL grammar, or with a literal, went into the statement bare:

      * ``order``, ``group``, ``from``, ``to``, ``end``, ``desc``, ``left``,
        ``at`` and about a hundred more could not be read by name at all,
        however the query itself quoted them (DuckDB: a parser error);
      * ``null`` read as NULL in every row and ``2024`` as the number 2024,
        without an error; ``true``, ``false`` and ``1st`` failed to bind;
      * with the write probe on, ``newer_than`` on such a column compared
        against that literal: a stale row replaced a newer one, or a newer
        row was dropped.

    No list of words is kept, on purpose: DuckDB's grows with its releases
    (102 of its 489 keywords are refused as a bare column at 1.5.5), and a
    list does not cover a name that is a number.  Quoting changes nothing for
    any other name: DuckDB matches a quoted identifier without regard to case
    as it does a bare one, and names the column in the result as the file
    does.
    """
    if col == "*" or not col:
        return col
    return quote_identifier(col)


def sanitize_sql_string(value_sql: str) -> str:
    """Sanitize a SQL string value by escaping single quotes.

    Only operates on already-quoted string literals (values that start with a
    single quote).  Bare SQL keywords (TRUE, FALSE) and numeric literals are
    returned unchanged so callers can embed them directly in SET statements.
    """
    if value_sql.startswith("'"):
        inner = value_sql[1:-1].replace("'", "''")
        return f"'{inner}'"
    return value_sql


def escape_parquet_path(path: str) -> str:
    """Escape a file path for use in SQL string literals."""
    return path.replace(chr(39), chr(39) + chr(39))


# =========================================================
# Table naming
# =========================================================

def hashed_table_name(
        super_name: str,
        simple_name: str,
        simple_version: int,
        columns: Optional[List[str]] = None,
        possible: Optional[List[str]] = None,
) -> str:
    """Generate a deterministic table name from (super, simple, version, columns).

    The four are hashed as a list, each one whole.  They were joined with
    ``_``, which SuperTable and table names hold themselves: ``sales`` +
    ``eu_orders`` and ``sales_eu`` + ``orders`` were one text and one name,
    and so were a table ``t_1`` at version 2 and a table ``t`` at version
    ``1_2``-shaped columns.  Two tables of one query under one name is two
    aliases reading one view (``DuckDBEngine._build_view_chain`` no longer
    relies on the names differing, either).

    *possible* are the names a narrowed reflection shows where the files hold
    them (``_reflection_select_cols``): two reflections that differ in them
    are two SELECTs, and have two names.  Without any the name is what it was.
    """
    cols_part: Any = sorted(str(c) for c in columns) if columns else "*"
    parts: List[Any] = [str(super_name), str(simple_name), simple_version, cols_part]
    shown_where_held = _names_as_compared(possible) if columns else []
    if shown_where_held:
        parts.append(shown_where_held)
    key = json.dumps(
        parts,
        ensure_ascii=False, separators=(",", ":"), default=str,
    )
    digest = hashlib.sha1(key.encode("utf-8")).hexdigest()[:16]
    return f"st_{digest}"




# =========================================================
# S3 / httpfs detection
# =========================================================

def normalize_endpoint_for_s3(ep: str) -> str:
    """Strip scheme from endpoint, return host:port."""
    if not ep:
        return ep
    u = urlparse(ep if "://" in ep else f"//{ep}")
    host = u.hostname or ep
    port = f":{u.port}" if u.port else ""
    return f"{host}{port}"


def detect_endpoint() -> Optional[str]:
    if settings.STORAGE_ENDPOINT_URL:
        return normalize_endpoint_for_s3(settings.STORAGE_ENDPOINT_URL)
    return None


def detect_region() -> str:
    return settings.STORAGE_REGION


def detect_url_style() -> str:
    return "path" if settings.STORAGE_FORCE_PATH_STYLE else "vhost"


def detect_ssl() -> bool:
    if settings.STORAGE_USE_SSL is not None:
        return settings.STORAGE_USE_SSL
    return endpoint_uses_tls(settings.STORAGE_ENDPOINT_URL)


def _ca_cert_source() -> str:
    """The path of the certificate authorities DuckDB is to trust, "" for its own."""
    if settings.SUPERTABLE_DUCKDB_CA_CERT_FILE:
        return settings.SUPERTABLE_DUCKDB_CA_CERT_FILE
    # Where the clients of these two look, in their order.
    variables = {"S3": ("AWS_CA_BUNDLE", "REQUESTS_CA_BUNDLE"), "MINIO": ("SSL_CERT_FILE",)}
    paths = [os.environ.get(name, "") for name in variables.get(settings.STORAGE_TYPE, ())]
    return next(filter(None, paths), "")


def detect_ca_cert_file() -> str:
    """That file, "" where it is not there and nobody named it for DuckDB."""
    path = os.path.expanduser(_ca_cert_source())
    if not path or os.path.isfile(path):
        return path
    if settings.SUPERTABLE_DUCKDB_CA_CERT_FILE:
        raise RuntimeError(
            f"SUPERTABLE_DUCKDB_CA_CERT_FILE names {path!r}, which is not a file: DuckDB cannot "
            "check the certificate of the object store. Correct the path, or unset it.")
    return ""


def detect_creds():
    ak = settings.STORAGE_ACCESS_KEY or None
    sk = settings.STORAGE_SECRET_KEY or None
    st = settings.STORAGE_SESSION_TOKEN or None
    return ak, sk, st


def detect_bucket() -> Optional[str]:
    return settings.STORAGE_BUCKET or None


# =========================================================
# Memory / thread helpers
# =========================================================

def _parse_memory_limit_mb(value: str) -> Optional[int]:
    """Parse a DuckDB memory limit string (e.g. '8GB', '512MB') into megabytes.

    Returns None if the value cannot be parsed so callers can fall back safely.
    Supported suffixes (case-insensitive): GB, GiB, MB, MiB.
    """
    import re as _re
    m = _re.fullmatch(r"\s*([0-9]+(?:\.[0-9]*)?)\s*(GB|GiB|MB|MiB)\s*", value.strip(), _re.IGNORECASE)
    if not m:
        return None
    amount = float(m.group(1))
    suffix = m.group(2).upper()
    if suffix in ("GB", "GIB"):
        return int(amount * 1024)
    return int(amount)


def _derive_thread_count(
        memory_limit_str: str,
        fallback: int = 2,
        multiplier: Optional[float] = None,
) -> int:
    """Derive a safe DuckDB thread count for remote parquet reads.

    DuckDB uses synchronous IO: each thread can make at most one HTTP/S3
    request at a time.  For remote file workloads the docs recommend
    2–5× CPU cores to saturate network bandwidth.  We use 3× as a
    practical middle ground (override with SUPERTABLE_DUCKDB_IO_MULTIPLIER).

    Formula:
      io_threads   = cpu_count * SUPERTABLE_DUCKDB_IO_MULTIPLIER  (default 3)
      memory_floor = max(1, memory_mb // 400)   ← ~400 MB per thread minimum
      result       = min(io_threads, memory_floor)

    The memory floor prevents OOM when a small memory limit is set on a
    large-CPU host.  400 MB is DuckDB's practical minimum working set per
    thread for a parquet scan with aggregation.

    Override everything with SUPERTABLE_DUCKDB_THREADS (checked by caller).
    Falls back to `fallback` (default 2) if memory string cannot be parsed.
    """
    import os as _os
    mb = _parse_memory_limit_mb(memory_limit_str)
    if mb is None:
        logger.warning(
            f"[duckdb.threads] could not parse memory limit '{memory_limit_str}'; "
            f"defaulting to {fallback} thread(s)"
        )
        return fallback

    cpu_count = _os.cpu_count() or fallback
    if multiplier is None:
        multiplier = settings.SUPERTABLE_DUCKDB_IO_MULTIPLIER

    io_threads = int(cpu_count * multiplier)
    # Safety ceiling: never allocate fewer than ~400 MB per thread.
    memory_floor = max(1, mb // 400)
    result = min(io_threads, memory_floor)

    logger.debug(
        f"[duckdb.threads] memory={memory_limit_str} ({mb}MB), "
        f"cpu={cpu_count}×{multiplier}={io_threads} io_threads, "
        f"memory_floor={memory_floor}, using={result}"
    )
    return result


# =========================================================
# httpfs / S3 configuration
# =========================================================

# Which settings this DuckDB build accepts.  The answer is a property of the
# binary plus the httpfs extension, both fixed for the life of the process, but
# asking costs a 160-row scan measured at 5.1 ms — a third of the whole
# configuration call.  Keyed by DuckDB version so a rebuilt venv cannot reuse a
# stale answer; only a successful scan is cached, so the hardcoded fallback
# below never poisons it.
_SUPPORTED_SETTINGS_LOCK = threading.Lock()
_SUPPORTED_SETTINGS: Dict[str, frozenset] = {}

# Per-connection record of the configuration already applied, so a query that
# names three tables configures once instead of once per alias.  A
# WeakKeyDictionary rather than a dict keyed by id(): a closed connection drops
# out on its own, and no entry can outlive the connection it describes and be
# handed to an unrelated one that reuses its address.
_HTTPFS_APPLIED_LOCK = threading.Lock()
_HTTPFS_APPLIED: "weakref.WeakKeyDictionary" = weakref.WeakKeyDictionary()

# The DuckDB secret ``configure_httpfs_and_s3`` keeps the object store's
# endpoint, region, URL style, TLS and credentials in.
_S3_SECRET_NAME = "supertable_s3"


def _httpfs_fingerprint() -> tuple:
    """The exact values ``configure_httpfs_and_s3`` would apply, as a key.

    ``for_paths`` is deliberately absent: it only decides *whether* to
    configure, never *what* is configured, so two aliases of the same query
    produce byte-identical settings.  Everything below is re-read on each call,
    which is what makes "re-apply when the environment changes" still true
    after memoization.
    """
    endpoint = detect_endpoint()
    access_key, secret_key, session_token = detect_creds()
    return (
        endpoint, access_key, secret_key, session_token,
        detect_region(), detect_url_style(), detect_ssl(),
        settings.SUPERTABLE_DUCKDB_HTTP_TIMEOUT,
        settings.SUPERTABLE_DUCKDB_HTTP_METADATA_CACHE,
        settings.SUPERTABLE_DUCKDB_EXTERNAL_CACHE_SIZE,
        settings.SUPERTABLE_DUCKDB_EXTERNAL_CACHE_DIR,
        settings.SUPERTABLE_DUCKDB_ALLOW_EXTENSION_DOWNLOAD,
        get_app_home(),
        # Not whether it is there: a file being replaced is no new configuration.
        _ca_cert_source(),
    )


def reset_httpfs_configuration() -> None:
    """Forget which connections are configured, and the capability scan.

    For tests that change storage settings and then assert on the SQL a fresh
    configuration emits.
    """
    with _HTTPFS_APPLIED_LOCK:
        _HTTPFS_APPLIED.clear()
    with _SUPPORTED_SETTINGS_LOCK:
        _SUPPORTED_SETTINGS.clear()


def configure_httpfs_and_s3(
        con: duckdb.DuckDBPyConnection, for_paths: List[str]
) -> None:
    """Load httpfs and configure S3 credentials + caches for the connection's database.

    Everything is configured database-wide, so every cursor of the connection
    reads with it: ``DuckDBEngine.stream`` runs each query on a cursor, which
    sees the database's secrets and global settings but none of the
    connection's session settings.  The store's endpoint, region, URL style,
    TLS and credentials are one TEMPORARY secret, and ``http_timeout`` is SET
    GLOBAL.

    Both cache settings (HTTP metadata cache and external file cache) are
    registered by the httpfs extension, not DuckDB core.  They must be SET
    after LOAD httpfs — configuring them before causes a silent no-op.
    This is the single correct place to apply both.

    Load guard: tries LOAD first; only falls back to INSTALL+LOAD when the
    extension is not yet present.  Avoids a network round-trip to the
    extension repository on every call.

    Idempotent, and now cheap about it: a connection that already carries this
    exact configuration returns immediately.  ``DuckDBEngine`` has a gate
    of its own for the same purpose, one per database, but the per-alias call sites in the
    view chain sit outside it and re-ran the whole setup — ~16 ms each — for
    every table a query names.  Holding the record here covers those, the
    presign retry, and the write-side pooled probe alike.  The fingerprint is
    still recomputed from the environment on every call, so a credential change
    is applied on the next call exactly as before.
    """
    if not for_paths:
        return

    # Decide whether httpfs is needed BEFORE trying to load it.
    #
    # httpfs is only required to reach object storage.  Local filesystem paths
    # need nothing — DuckDB reads them natively.  Loading first and checking
    # after (the previous order) meant a LOCAL deployment, whose paths are all
    # plain filesystem paths, still had to have httpfs present, and its absence
    # raised the hard error below and killed the query.  That is a pure
    # packaging tax on users who never touch S3.
    any_s3 = any(str(p).lower().startswith("s3://") for p in for_paths)
    any_http = any(str(p).lower().startswith(("http://", "https://")) for p in for_paths)
    if not (any_s3 or any_http):
        return

    # Already configured, with exactly these values, on exactly this
    # connection?  Then every statement below would be a no-op SET of the value
    # already in place, and the scan that decides which of them are legal is
    # itself the most expensive part.  Recorded only after the configuration
    # succeeds, so a failed LOAD is retried rather than remembered.
    fingerprint = _httpfs_fingerprint()
    with _HTTPFS_APPLIED_LOCK:
        if _HTTPFS_APPLIED.get(con) == fingerprint:
            return

    # From here on this sets http_timeout and the file cache switch from the
    # process's settings, which a query's engine config may have set
    # differently (``apply_runtime_pragmas``).  That function is called after
    # this one for every query and has the last word; so that it still has it,
    # it is made to forget what it put in force here.  Before the first
    # statement: one that fails half-way has still changed the connection.
    forget_runtime_pragmas(con)

    # Load httpfs.  It is baked into the image and seeded into the DuckDB
    # extension dir (see the container entrypoint), so LOAD normally succeeds
    # with no network access.
    #
    # Why this is NOT a blind ``INSTALL`` fallback: ``INSTALL httpfs`` performs
    # an HTTP GET to extensions.duckdb.org.  On an offline / firewalled node
    # that socket can stall for minutes — or hang indefinitely on a blackholed
    # route — turning a should-be-instant failure into an unbounded query hang.
    # So we fail fast instead:
    #   * SET autoinstall_known_extensions=false makes LOAD raise immediately
    #     when the extension is absent, rather than silently downloading it;
    #   * a network INSTALL is attempted ONLY when explicitly opted in via
    #     SUPERTABLE_DUCKDB_ALLOW_EXTENSION_DOWNLOAD;
    #   * otherwise we raise a clear, actionable error the caller returns.
    try:
        con.execute("SET autoinstall_known_extensions=false;")
    except Exception:
        pass

    try:
        con.execute("LOAD httpfs;")
    except Exception as load_err:
        if settings.SUPERTABLE_DUCKDB_ALLOW_EXTENSION_DOWNLOAD:
            # Operator explicitly allowed reaching the network for a one-off
            # install (e.g. an online dev box without a baked extension).
            con.execute("INSTALL httpfs;")
            con.execute("LOAD httpfs;")
        else:
            raise RuntimeError(
                "DuckDB 'httpfs' extension is not available locally and network "
                "auto-download is disabled, so this query cannot run. Bake/seed "
                "httpfs into "
                f"'{get_app_home()}/.duckdb/extensions/v<duckdb_version>/<platform>/' "
                "(the container entrypoint restores it from /opt/duckdb-extensions), "
                "or set SUPERTABLE_DUCKDB_ALLOW_EXTENSION_DOWNLOAD=true to permit a "
                f"one-time online install. Underlying DuckDB error: {load_err}"
            ) from load_err

    # Scanned once per process (post-LOAD, so the httpfs-registered s3_* names
    # are present) and reused; see _SUPPORTED_SETTINGS.
    build_key = duckdb.__version__
    supported = _SUPPORTED_SETTINGS.get(build_key)
    if supported is None:
        try:
            supported = frozenset(
                name for (name,) in con.execute(
                    "SELECT name FROM duckdb_settings()"
                ).fetchall()
            )
            if supported:
                # An empty answer is not a real DuckDB build's answer; caching
                # it would silently disable every SET for the rest of the
                # process, so leave the cache cold and ask again next time.
                with _SUPPORTED_SETTINGS_LOCK:
                    _SUPPORTED_SETTINGS[build_key] = supported
        except Exception:
            supported = frozenset({
                "http_timeout", "enable_http_metadata_cache",
                "enable_external_file_cache", "external_file_cache_max_size",
                "external_file_cache_directory",
            })

    def set_if_supported(param: str, value_sql: str):
        if param in supported:
            con.execute(f"SET {param}={sanitize_sql_string(value_sql)};")

    endpoint = detect_endpoint()
    access_key, secret_key, session_token = detect_creds()
    region = detect_region()
    url_style = detect_url_style()
    use_ssl = detect_ssl()
    if use_ssl != endpoint_uses_tls(settings.STORAGE_ENDPOINT_URL):
        logger.warning(
            f"[duckdb.httpfs] STORAGE_USE_SSL={str(use_ssl).lower()} contradicts the storage endpoint "
            f"({endpoint or 'AWS'}): writes go over {'http' if use_ssl else 'https'}, "
            + ("and DuckDB reads over https. " if use_ssl else
               "and DuckDB reads in clear, the session token and the data with it. ")
            + "Unset STORAGE_USE_SSL to have reads follow the endpoint."
        )

    # The store goes into a TEMPORARY secret, not into s3_* settings.  A
    # setting is readable by any SQL run where it holds: current_setting() is
    # a scalar call, which the read gate's named-table rule admits.  And a
    # plain SET of an s3_* setting holds for this connection's session only,
    # so the cursor a stream runs its query on would read on DuckDB's
    # defaults: AWS, no credentials, vhost URLs, TLS.  A secret belongs to the
    # database, so every cursor signs its reads with it, and the only SQL that
    # shows what it holds is duckdb_secrets(), a table function the read gate
    # refuses, which redacts the secret and the session token besides.
    # TEMPORARY keeps it in memory, never on disk under the home directory;
    # OR REPLACE lets a changed configuration replace it.
    def literal(value: str) -> str:
        return sanitize_sql_string(f"'{value}'")

    params = ["TYPE s3"]
    if endpoint:
        params.append(f"ENDPOINT {literal(endpoint)}")
    if access_key:
        params.append(f"KEY_ID {literal(access_key)}")
    if secret_key:
        params.append(f"SECRET {literal(secret_key)}")
    if session_token:
        params.append(f"SESSION_TOKEN {literal(session_token)}")
    if region:
        params.append(f"REGION {literal(region)}")
    params.append(f"URL_STYLE {literal(url_style)}")
    params.append(f"USE_SSL {'TRUE' if use_ssl else 'FALSE'}")
    con.execute(
        f"CREATE OR REPLACE TEMPORARY SECRET {_S3_SECRET_NAME} "
        f"({', '.join(params)});"
    )

    # A setting of the database, like the secret; '' is DuckDB's own choice.
    set_if_supported("ca_cert_file", f"'{detect_ca_cert_file()}'")

    http_timeout_env = settings.SUPERTABLE_DUCKDB_HTTP_TIMEOUT
    if http_timeout_env:
        try:
            # DuckDB's http_timeout is in SECONDS (UBIGINT, default 30).
            # SUPERTABLE_DUCKDB_HTTP_TIMEOUT=60 → SET http_timeout=60 → 60 s. No conversion needed.
            # Ref: duckdb_settings() description: "HTTP timeout read/write/connection/retry (in seconds)"
            # GLOBAL, because a plain SET of it holds for this connection's
            # session only, and a stream's cursor would read at 30 s.
            con.execute(f"SET GLOBAL http_timeout={int(http_timeout_env)};")
        except Exception:
            pass

    # HTTP metadata cache — caches parquet footer (schema + row-group stats)
    # across queries on the same persistent connection.
    meta_cache_on = settings.SUPERTABLE_DUCKDB_HTTP_METADATA_CACHE
    set_if_supported(
        "enable_http_metadata_cache",
        "true" if meta_cache_on else "false",
    )

    # External file cache — an in-memory cache of external (e.g. remote
    # Parquet) data blocks so repeated queries do not re-download the same row
    # groups.  Enabled whenever a cache size is configured.  The cache is
    # bounded by the global memory_limit (DuckDB enforces that bound), which is
    # the effective cap; a dedicated per-cache cap is applied only on builds
    # that expose external_file_cache_max_size (no released DuckDB through
    # 1.5.x does), so in practice memory_limit is the bound.
    cache_size = settings.SUPERTABLE_DUCKDB_EXTERNAL_CACHE_SIZE
    can_cap = "external_file_cache_max_size" in supported
    if cache_size:
        set_if_supported("enable_external_file_cache", "true")
        if can_cap:
            set_if_supported("external_file_cache_max_size", f"'{cache_size}'")
            cache_dir_raw = settings.SUPERTABLE_DUCKDB_EXTERNAL_CACHE_DIR
            if not cache_dir_raw:
                # Derive from SUPERTABLE_HOME — single env var controls all paths.
                cache_dir_raw = os.path.join(get_app_home(), "duckdb_cache")
            # Expand ~ so DuckDB receives an absolute path.
            cache_dir = os.path.expanduser(cache_dir_raw)
            os.makedirs(cache_dir, exist_ok=True)
            set_if_supported("external_file_cache_directory", f"'{cache_dir}'")
        logger.debug(
            "[duckdb.cache] external file cache enabled"
            + (f", capped at {cache_size}" if can_cap
               else f", bounded by memory_limit (size={cache_size}; "
                    "this DuckDB build has no dedicated cap)")
        )
    else:
        set_if_supported("enable_external_file_cache", "false")

    # Configuration applied in full — only now is it safe to skip the next
    # call.  Anything above that raised leaves no record, so the next call
    # retries rather than assuming a half-configured connection is ready.
    with _HTTPFS_APPLIED_LOCK:
        _HTTPFS_APPLIED[con] = fingerprint


# =========================================================
# Presign helpers
# =========================================================

#: Schemes written ``scheme://<bucket or container>/<key>``: the first part
#: names the bucket, everything after it is the object's key in that bucket.
#: ``gcs://`` and ``azure://`` are what ``GCSStorage.to_duckdb_path`` and
#: ``AzureBlobStorage.to_duckdb_path`` return; ``gs://`` and ``az://`` are the
#: other spellings DuckDB reads the same stores by.
_BUCKET_SCHEMES = ("s3", "gcs", "gs", "azure", "az")


def url_to_key(url: str, bucket: Optional[str]) -> Optional[str]:
    """Extract the object key from an object-store or HTTP URL."""
    try:
        parsed = urlparse(url)
    except Exception:
        return None

    if parsed.scheme in _BUCKET_SCHEMES:
        return parsed.path.lstrip("/")

    if parsed.scheme in ("http", "https"):
        host = (parsed.netloc or "").lower()
        path = parsed.path.lstrip("/")

        if not bucket:
            return path

        bucket_lower = bucket.lower()
        if host.startswith(f"{bucket_lower}."):
            return path
        if path.startswith(f"{bucket_lower}/"):
            return path[len(bucket_lower) + 1:]

        return path
    return None


def _storage_bucket(storage) -> Optional[str]:
    """The bucket or container *storage* reads, as the storage itself names it.

    The setting ``STORAGE_BUCKET`` is only one of the places a storage takes
    its bucket from: GCS reads ``GCS_BUCKET`` first and Azure falls back to
    ``AZURE_CONTAINER``. An ``http(s)://`` path carries the bucket the storage
    wrote into it, so that is the name to take off again.
    """
    for attr in ("bucket_name", "container_name"):
        value = getattr(storage, attr, None)
        if isinstance(value, str) and value:
            return value
    return detect_bucket()


def _key_as_storage_takes_it(storage, key: str) -> str:
    """*key* without the storage's base prefix.

    Every storage with a base prefix (``SUPERTABLE_PREFIX``) writes
    ``<prefix>/<key>`` into the path it hands DuckDB (``to_duckdb_path``) and
    prepends the same prefix in ``presign``. A path mapped back to a key
    therefore still carries the prefix, and signing it as it is signs
    ``<prefix>/<prefix>/<key>``: an object that does not exist, so the read
    the fallback was meant to save failed with the store's 404.
    """
    base = getattr(storage, "base_prefix", "")
    base = base.strip("/") if isinstance(base, str) else ""
    if base and key.startswith(base + "/"):
        return key[len(base) + 1:]
    return key


def make_presigned_list(storage, paths: List[str]) -> List[str]:
    """Attempt to presign each path; fall back to original on failure.

    A path is turned back into the key the storage was given when it made the
    path: after the bucket, and without the storage's base prefix.
    """
    presign_fn = getattr(storage, "presign", None) if storage is not None else None
    if not callable(presign_fn):
        return paths

    bucket = _storage_bucket(storage)
    out: List[str] = []

    for p in paths:
        key = url_to_key(p, bucket)
        if key:
            try:
                out.append(presign_fn(_key_as_storage_takes_it(storage, key)))
            except Exception as e:
                out.append(p)
                logger.warning(f"[presign] failed for '{p}': {e}")
        else:
            out.append(p)

    return out


#: What an object store's refusal of an unsigned read looks like in DuckDB's
#: error text. One list for every read that falls back to presigned URLs: the
#: data files of a reflection and the parts of a deletion vector.
PRESIGN_RETRY_TOKENS = (
    "HTTP Error", "HTTP GET error", "301", "Moved Permanently",
    "AccessDenied", "SignatureDoesNotMatch", "403", "400",
)


def wants_presign_retry(error: BaseException) -> bool:
    """True when *error* is the kind a presigned URL may get past."""
    msg = str(error)
    return any(tok in msg for tok in PRESIGN_RETRY_TOKENS)


# =========================================================
# Reflection table creation
# =========================================================

#: The name of a column as DuckDB compares names, for the ``c`` of a
#: ``COLUMNS(c -> ...)``: what ``engine_reading.name_as_compared`` is in
#: Python.  ``lower(c)`` is not it: that makes ``É`` and ``é`` one name, which
#: they are not to DuckDB.
_NAME_AS_COMPARED_SQL = (
    "translate(c, 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz')"
)


def _names_as_compared(names: Optional[Any], but_not: Optional[Any] = None) -> List[str]:
    """*names* as DuckDB compares them, each once and in order, without the
    ones DuckDB takes for one of *but_not*."""
    taken = {name_as_compared(n) for n in (but_not or []) if n}
    return sorted({
        name_as_compared(n) for n in (names or [])
        if n and name_as_compared(n) not in taken
    })


def _is_one_of(names: List[str], *, negate: bool = False) -> str:
    """What a ``COLUMNS(c -> ...)`` asks of a column's name for it to be one
    of *names* (as ``_names_as_compared`` gives them).

    The two are compared as the bytes they are (``encode``).  Compared as
    text they were compared under the connection's collation, and the
    library's connections compare text without regard to case
    (``default_collation='nocase'``): of every letter, where a column's name
    is one with another only by the case of A to Z.  A role allowed ``é`` of
    a table that also has a column ``É`` was shown both, and a query that
    named ``"É"`` without its table read the column the role may not see.
    """
    listed = ", ".join("encode('" + n.replace("'", "''") + "')" for n in names)
    operator = "NOT IN" if negate else "IN"
    return f"encode({_NAME_AS_COMPARED_SQL}) {operator} ({listed})"


def _reflection_select_cols(
        columns: Optional[List[str]],
        possible: Optional[List[str]] = None,
) -> str:
    """Build the SELECT projection for a reflection table/view.

    With no explicit ``columns`` this is a bare ``*``. With an explicit
    projection the public columns are listed by name while the system
    columns (``__rowid__`` / ``__timestamp__``) are pulled via a tolerant
    ``COLUMNS`` filter rather than by name, so pre-migration
    parquet that predates ``__rowid__`` does not raise "Referenced column
    not found"; the absent system column is simply omitted from the scan.

    *possible* are names the query reads in the place of a column without
    saying of which table (``TableDefinition.possible_columns``).  Each is
    shown where the files hold a column of that name, and is not an error
    where they do not: the same tail asks for them.  DuckDB decides, when it
    binds the SELECT, from the files themselves.  The snapshot's schema is
    not asked.  It lists what the files hold only where the snapshot says so
    (``simple_table.schema_covers_the_files``): the schema of a table last
    written by a library from before that is the frame of that write, and a
    column only an older file holds is not in it.  Such a name left out of
    the view was bound to the column of that name in the next table of the
    query:

        SELECT o.k FROM outer_t o
         WHERE o.k IN (SELECT i.k FROM inner_t i WHERE extra = 'x')

    answered with ``outer_t.extra`` where ``inner_t.extra`` was in a file
    written before the table's last write left the column out.  And a
    schema that does list what the files hold may list a column that no
    file holds any more, which is an error only to a query that asks that
    table for it by name.

    A ``COLUMNS(...)`` that finds no column is an error to DuckDB, so the
    names are asked for with the system columns, of which a file has one.
    """
    if not columns:
        return "*"
    system = {ROWID_COL, TIMESTAMP_COL}
    public = [c for c in columns if c and c not in system]
    wants_system = any(c in system for c in columns)
    parts = [quote_identifier(c) for c in public]
    asked = []
    if wants_system:
        asked.append(_is_one_of([ROWID_COL, TIMESTAMP_COL]))
    where_held = _names_as_compared(possible, but_not=columns)
    if where_held:
        asked.append(_is_one_of(where_held))
    if asked:
        parts.append(f"COLUMNS(c -> {' OR '.join(asked)})")
    return ", ".join(parts) if parts else "*"


#: Stands for every column where the columns of several types are named
#: (``files_read``): what the files of a table hold is not known.
EVERY_COLUMN = "*"


def _as_read_together(column: str) -> str:
    """*column* (a quoted name, or a ``COLUMNS(...)``) as an expression with
    the same value in every row, of the same type.

    It is there to be something other than the column itself: see
    ``files_read``.  DuckDB does not take it for the column (it keeps the
    ``CASE`` even where the column cannot be NULL), and it does not carry
    the column's least and greatest value through it (the NULL of the first
    branch has none).  The reads of
    ``test_a_column_of_several_types_is_compared_as_it_is_read`` and of
    ``test_a_date_is_compared_with_a_zoned_value_as_it_is_read`` would show
    if a release did otherwise."""
    return f"CASE WHEN {column} IS NULL THEN NULL ELSE {column} END"


def shown_as_read(relation: str, columns: Optional[Any] = None) -> str:
    """*relation* (a scan, or the name of a table) with each of *columns*
    shown through an expression of its own value, every column for
    ``EVERY_COLUMN`` among them; *relation* itself without any.

    A name in *columns* must be a column of *relation* (DuckDB refuses a
    ``REPLACE`` of one that is not) and is given once."""
    names = [str(c) for c in (columns or ()) if c]
    if not names:
        return relation
    if EVERY_COLUMN in names:
        return f"(SELECT {_as_read_together('COLUMNS(*)')} FROM {relation})"
    once_each: Dict[str, str] = {}
    for name in names:
        once_each.setdefault(name_as_compared(name), name)
    replaced = ", ".join(
        f"{_as_read_together(quote_identifier(name))} AS {quote_identifier(name)}"
        for name in once_each.values())
    return f"(SELECT * REPLACE ({replaced}) FROM {relation})"


#: Files that are always scanned in the snapshot's order.  Of more, the files
#: of one type are scanned together where files are of several types.
_FILES_IN_ORDER = 64


def files_scanned(
        files: List[str],
        *,
        file_projections: Optional[Dict[int, str]] = None,
        decimal_projections: Optional[Dict[int, Tuple[str, tuple]]] = None,
        row_filters: Optional[Dict[int, tuple]] = None,
) -> str:
    """Scan in snapshot order, coercing individual layouts before union, and
    applying *row_filters* (``row_filter_scan``) to the values as stored."""
    def scan(paths, *, union_by_name: bool = True) -> str:
        listed = ", ".join(f"'{escape_parquet_path(path)}'" for path in paths)
        union = "union_by_name=TRUE, " if union_by_name else ""
        return f"parquet_scan([{listed}], {union}HIVE_PARTITIONING=FALSE)"

    if not file_projections and not decimal_projections and not row_filters:
        return scan(files)
    names = file_projections or {}
    decimals = decimal_projections or {}
    filters = row_filters or {}

    def layout(position: int):
        # A legacy projection uses positional references to one physical file.
        return position if position in names else None, decimals.get(position), filters.get(position)

    positions = range(len(files))
    if len(files) > _FILES_IN_ORDER and (decimals or filters) and not names:
        # Each part is a scan DuckDB plans on its own.
        first: dict = {}
        positions = sorted(positions, key=lambda position: first.setdefault(layout(position), position))
    parts = []
    for (legacy, decimal, filtered), indexes in groupby(positions, key=layout):
        paths = [files[position] for position in indexes]
        source = scan(paths, union_by_name=legacy is None)
        if legacy is not None:
            source = f"(SELECT {names[legacy]} FROM {source})"
        select = decimal[0] if decimal else "*"
        if not filtered:
            parts.append(f"SELECT {select} FROM {source}")
            continue
        if decimal:
            source = f"(SELECT {select} FROM {source})"
        for shown, of_rows, where, returned in filtered[0]:
            rows = f" WHERE {of_rows}" if of_rows else ""
            parts.append(f"SELECT {returned} FROM (SELECT {shown} FROM {source}{rows}) "
                         f"WHERE {compared_exactly(where)}")
    return "(" + " UNION ALL BY NAME ".join(parts) + ")"


def files_read(
        files: List[str], several: Optional[Any] = None, **scan_options,
) -> str:
    """What a reflection reads its rows FROM: the scan of *files*, and for
    the columns *several* the scan with each of them read through an
    expression of its own value.

    *several* are the columns the files do not all hold as one type
    (``processing.columns_of_several_types``), spelled as the scan names
    them, or ``EVERY_COLUMN`` among them where that is not known.  And the
    columns that hold a DATE, in a read that can compare one with a value
    that has a zone while the session is not in UTC: see below.

    A column that is BIGINT in one file and DOUBLE in another is read as
    DOUBLE.  DuckDB hands a comparison of a column with a constant down to
    the files, and into a file whose type is not the one the column is read
    as it hands the constant turned into that file's type: ``n = -15.5``
    became ``n = -16`` in the BIGINT file and returned the row of -16;
    ``n < 0.5`` became ``n < 0`` there and lost the row of 0.  So did a DATE
    beside a TIMESTAMP, two scales of a DECIMAL, a DECIMAL beside a DOUBLE,
    and a FLOAT beside a DOUBLE; and so did the row filter of a role or of a
    share, which is such a comparison.  (The same rows held as a table,
    ``SUPERTABLE_DUCKDB_MATERIALIZE=table``, were compared as read.)

    A comparison with an expression is not handed down as one with the
    column is: it is evaluated on the value the column is read as.  So these
    columns are shown through one, and every other column as it is, with its
    comparisons handed down to the files as before:

        (SELECT * REPLACE (CASE WHEN "n" IS NULL THEN NULL ELSE "n" END AS "n")
           FROM parquet_scan([...], union_by_name=TRUE, HIVE_PARTITIONING=FALSE))

    The names, the order and the types of the columns are those of the scan,
    and a column a query does not read is still not read from the files.  A
    name in *several* must be a column of the scan (DuckDB refuses a
    ``REPLACE`` of one that is not) and is given once.

    Where the columns are not known every column is shown that way: nothing
    is then compared inside a file by its bounds, which is slower and right.

    A DATE column is shown the same way for another reason.  DuckDB decides
    a comparison of a DATE with a TIMESTAMP WITH TIME ZONE from the column's
    least and greatest value where it can, and takes a date's midnight for
    midnight in UTC there; row by row it takes it for midnight in the
    session's zone.  In Europe/Budapest, over one file holding 2024-03-31,
    ``k = TIMESTAMPTZ '2024-03-31 00:00:00'`` returned nothing and
    ``k > ...`` returned the row; a table in memory answers the same, so
    does ``now()`` for the constant.  The expression does not carry the
    column's bounds, and the comparison is made row by row.  Which reads
    need it is ``DuckDBEngine._dates_compared_as_read``'s to say.
    """
    return shown_as_read(files_scanned(files, **scan_options), several)


def create_reflection_table(
        con: duckdb.DuckDBPyConnection,
        table_name: str,
        files: List[str],
        columns: Optional[List[str]] = None,
        column_types: Optional[Dict[str, str]] = None,
        possible: Optional[List[str]] = None,
        **scan_options,
) -> None:
    """CREATE TABLE ... AS SELECT ... FROM parquet_scan(...).

    With no *files* but a declared *column_types*, materialises a typed empty
    table — the eager counterpart of create_reflection_view's empty relation, so
    SUPERTABLE_DUCKDB_MATERIALIZE=table reads an empty table the same way.

    *possible* is ``_reflection_select_cols``'s: names shown where the table
    holds a column of that name.
    """
    if not files:
        empty_select = _empty_relation_select(columns, column_types, possible)
        if empty_select is None:
            raise ValueError(f"No files provided for reflection table '{table_name}'")
        con.execute(f"CREATE TABLE {table_name} AS SELECT {empty_select} WHERE 1=0;")
        return

    select_cols = _reflection_select_cols(columns, possible)
    relation = files_scanned(files, **scan_options)
    con.execute(f"CREATE TABLE {table_name} AS SELECT {select_cols} FROM {relation};")


def create_reflection_table_with_presign_retry(
        con: duckdb.DuckDBPyConnection,
        storage,
        table_name: str,
        files: List[str],
        columns: Optional[List[str]] = None,
        log_prefix: str = "",
        column_types: Optional[Dict[str, str]] = None,
        possible: Optional[List[str]] = None,
        **scan_options,
) -> bool:
    """
    Create a reflection table with automatic presign fallback on HTTP errors.
    Returns True if presign retry was used.
    """
    configure_httpfs_and_s3(con, files)
    tried_presign = False
    # Handed on only when there is something to hand on, as ``over`` is in
    # the view's twin below: what stands in for the function it calls is
    # called as it always was.
    more = dict(scan_options)
    if possible:
        more["possible"] = possible

    try:
        create_reflection_table(con, table_name, files, columns, column_types, **more)
    except Exception as e:
        msg = str(e)
        if wants_presign_retry(e):
            logger.warning(f"{log_prefix}[duckdb.retry] presign fallback for {table_name}: {msg}")
            tried_presign = True
            presigned_files = make_presigned_list(storage, files)
            configure_httpfs_and_s3(con, presigned_files)
            create_reflection_table(
                con, table_name, presigned_files, columns, column_types, **more)
        else:
            raise

    return tried_presign


# =========================================================
# Reflection VIEW creation (lazy — no upfront data read)
# =========================================================

#: Polars type name -> DuckDB type, matched on the base name with any
#: parameters stripped. Used only to type an EMPTY relation, where there is no
#: parquet footer to read the schema from.
#:
#: Written out rather than handed to DuckDB's own type parser, which accepts
#: some of these names and gets one of them wrong: ``CAST(NULL AS Int8)``
#: resolves to BIGINT, while ``Float64``, ``Utf8`` and ``Datetime(...)`` are
#: rejected outright. A table of exact base names also avoids the substring
#: traps a looser match would hit — "uint8" contains "int8", and "datetime"
#: contains both "date" and "time".
#:
#: Each is the type DuckDB gives the column when it reads the table's FILES,
#: which is not always the type polars wrote: a ``Duration`` is stored as its
#: count (a BIGINT to DuckDB; it was mapped to INTERVAL here, and an emptied
#: table then had a column of another type than the day before, one the
#: result could not even be returned in), a ``Time`` is read as TIME though it
#: is stored in nanoseconds, and a column of nothing but nulls (``Null``) has
#: no type of its own: it binds in any place, and is returned as an INTEGER.
_DUCKDB_TYPE_BY_POLARS_BASE: Dict[str, str] = {
    "int8": "TINYINT", "int16": "SMALLINT", "int32": "INTEGER", "int64": "BIGINT",
    "uint8": "UTINYINT", "uint16": "USMALLINT", "uint32": "UINTEGER", "uint64": "UBIGINT",
    "int128": "DECIMAL(38,0)", "uint128": "DECIMAL(38,0)",
    "float16": "FLOAT", "float32": "FLOAT", "float64": "DOUBLE",
    "boolean": "BOOLEAN", "bool": "BOOLEAN",
    "date": "DATE", "time": "TIME", "duration": "BIGINT",
    "utf8": "VARCHAR", "string": "VARCHAR", "categorical": "VARCHAR", "enum": "VARCHAR",
    "binary": "BLOB", "null": '"NULL"',
    "byte": "TINYINT", "short": "SMALLINT", "integer": "INTEGER", "long": "BIGINT",
    "bigint": "BIGINT", "float": "FLOAT", "double": "DOUBLE",
    "varchar": "VARCHAR", "timestamp": "TIMESTAMP",
}

#: Fallback for a type this mapping does not know. VARCHAR is the conservative
#: choice: the relation is empty either way, and a wrong *numeric* type would
#: bind silently where a wrong string type fails loudly.
_DUCKDB_TYPE_FALLBACK = "VARCHAR"


def _top_level_parts(text: str) -> List[str]:
    """*text* cut at the commas that are inside no bracket and no quote."""
    parts: List[str] = []
    depth, quote, start = 0, "", 0
    position = 0
    while position < len(text):
        char = text[position]
        if quote:
            if char == "\\":
                position += 1                 # the next character is escaped
            elif char == quote:
                quote = ""
        elif char in "'\"":
            quote = char
        elif char in "([{":
            depth += 1
        elif char in ")]}":
            depth -= 1
        elif char == "," and depth == 0:
            parts.append(text[start:position])
            start = position + 1
        position += 1
    parts.append(text[start:])
    return [part.strip() for part in parts if part.strip()]


def _struct_type_for_polars(inside: str, *, strict: bool) -> Optional[str]:
    """``STRUCT(a BIGINT, ...)`` for the fields polars writes as
    ``{'a': Int64, ...}``; ``None`` when they cannot be read."""
    import ast

    text = inside.strip()
    if not (text.startswith("{") and text.endswith("}")):
        return None
    fields = []
    for entry in _top_level_parts(text[1:-1]):
        # 'name': Type   — the name is a Python string, quotes and all.
        quote = entry[:1]
        if quote not in ("'", '"'):
            return None
        end, position = -1, 1
        while position < len(entry):
            if entry[position] == "\\":
                position += 2
                continue
            if entry[position] == quote:
                end = position
                break
            position += 1
        rest = entry[end + 1:].lstrip() if end > 0 else ""
        if end < 0 or not rest.startswith(":"):
            return None
        try:
            name = ast.literal_eval(entry[:end + 1])
        except Exception:
            return None
        if not isinstance(name, str) or not name:
            return None
        fields.append(f"{quote_identifier(name)} {duckdb_type_for_polars(rest[1:], strict=strict)}")
    if not fields:
        return None                           # DuckDB has no struct of nothing
    return "STRUCT(" + ", ".join(fields) + ")"


def duckdb_type_for_polars(polars_type: Optional[str], *, strict: bool = False) -> str:
    """Translate a declared polars type name into a DuckDB type.

    Only the type *class* has to survive: this types a zero-row relation, so no
    value is ever stored or read back. What matters is that aggregates and
    comparisons bind the way they would over the real table.

    That holds for a nested column too: a list is a list of what it holds, and
    a struct has its fields.  Both used to fall back to VARCHAR, so an emptied
    table answered ``len(lst)`` with the length of a text and refused
    ``st.a``, where the same queries the day before read a list and a field.
    A fixed-size ``Array`` is read from a file as a list, and is one here.
    """
    def unknown() -> str:
        if strict:
            raise ValueError(f"unrecognized declared type {polars_type!r}")
        return _DUCKDB_TYPE_FALLBACK

    text = (polars_type or "").strip()
    if not text:
        return unknown()

    base = text.split("(", 1)[0].strip().lower()
    inside = text.split("(", 1)[1] if "(" in text else ""
    if inside.rstrip().endswith(")"):
        inside = inside.rstrip()[:-1]

    if base in ("list", "array"):
        parts = _top_level_parts(inside)
        if not parts:
            return unknown()
        dimensions = 1
        if base == "array" and len(parts) == 2:
            import ast

            try:
                shape = ast.literal_eval(parts[1].removeprefix("shape="))
            except (SyntaxError, ValueError):
                return unknown()
            if isinstance(shape, tuple) and shape and all(isinstance(n, int) for n in shape):
                dimensions = len(shape)
            elif not isinstance(shape, int):
                return unknown()
        return duckdb_type_for_polars(parts[0], strict=strict) + "[]" * dimensions

    if base == "struct":
        return _struct_type_for_polars(inside, strict=strict) or unknown()

    if base == "decimal":
        # ``Decimal(precision=18, scale=2)`` is how the type is recorded, and
        # ``Decimal(18, 2)`` how it was once written.  Only the second was
        # understood, so an emptied table of DECIMAL(18,2) read as
        # DECIMAL(38,9).  A precision of ``None`` is the widest there is.
        inside = text.split("(", 1)[1] if "(" in text else ""
        match = re.search(
            r"^\s*(?:precision\s*=\s*)?(\d+|None)\s*,\s*(?:scale\s*=\s*)?(\d+)\s*\)", inside)
        if not match:
            return unknown() if strict else "DECIMAL(38,9)"
        precision = "38" if match.group(1) == "None" else match.group(1)
        return f"DECIMAL({precision},{match.group(2)})"

    if base == "datetime":
        # Datetime(time_unit='us', time_zone='UTC') is tz-aware;
        # Datetime(time_unit='us', time_zone=None) is not.
        tail = text.split("time_zone", 1)[1] if "time_zone" in text else ""
        aware = bool(tail) and "None" not in tail[:16]
        if aware:
            return "TIMESTAMPTZ"
        # A file of nanoseconds without a zone is read as TIMESTAMP_NS; every
        # other unit, and every zoned one, as microseconds.
        unit = re.search(r"time_unit\s*=\s*'(\w+)'", text)
        return "TIMESTAMP_NS" if unit and unit.group(1) == "ns" else "TIMESTAMP"

    if base in _DUCKDB_TYPE_BY_POLARS_BASE:
        return _DUCKDB_TYPE_BY_POLARS_BASE[base]
    return unknown()


def _empty_relation_select(
        columns: Optional[List[str]],
        column_types: Optional[Dict[str, str]],
        possible: Optional[List[str]] = None,
) -> Optional[str]:
    """Build the SELECT list for a typed zero-row relation, or ``None``.

    ``None`` means there is no declared schema to build one from, which is a
    genuine failure — an empty *file list* with an empty *schema* says nothing
    about what the table looks like.

    *possible* is ``_reflection_select_cols``'s.  A table without files holds
    the columns its schema declares, so a name among them is shown when it
    is declared.
    """
    declared = {str(k): v for k, v in (column_types or {}).items() if k}
    if not declared:
        return None

    names = {}
    for column in declared:
        names.setdefault(name_as_compared(column), []).append(column)
    wanted = list(dict.fromkeys(name_as_compared(c) for c in (columns or ()) if c))
    if wanted:
        where_held = set(_names_as_compared(possible, but_not=columns))
        wanted += [name for name in names if name in where_held]
    else:
        wanted = list(names)
    # Keep only columns the snapshot actually declares: a projection may name a
    # system column (__rowid__) that an empty table never wrote, and inventing
    # one here would put a column in the relation that the real table lacks.
    parts = []
    for name in dict.fromkeys(wanted):
        matching = names.get(name, [])
        if not matching:
            continue
        if name in matching and name in (ROWID_COL, TIMESTAMP_COL):
            # Another spelling of a system column is a legacy user column:
            # only its files show it, under a suffix.
            matching = [name]
        if len(matching) > 1:
            # Spellings of one type are one column, as in a read of files,
            # shown as the schema spells it first.
            try:
                kinds = {duckdb_type_for_polars(declared[spelled], strict=True) for spelled in matching}
            except ValueError:
                kinds = set()
            if len(kinds) != 1:
                raise ValueError(f"column {name!r} has ambiguous spellings in the empty table schema: {matching}")
        column = matching[0]
        try:
            kind = duckdb_type_for_polars(declared[column], strict=True)
        except ValueError as error:
            raise ValueError(
                f"empty table column {column!r} has unsupported declared type "
                f"{declared[column]!r}; correct the stored schema before reading this column"
            ) from error
        parts.append(f"CAST(NULL AS {kind}) AS {quote_identifier(column)}")
    return ", ".join(parts) if parts else None


def reflection_view_select(
        view_name: str,
        files: List[str],
        columns: Optional[List[str]] = None,
        column_types: Optional[Dict[str, str]] = None,
        possible: Optional[List[str]] = None,
        several: Optional[Any] = None,
        **scan_options,
) -> str:
    """The SELECT a reflection view stands for: *columns* of *files*, and
    each of *possible* that the files hold (``_reflection_select_cols``).

    With no *files* but a declared *column_types*, a typed zero-row relation
    (see ``create_reflection_view``).  *view_name* is only named in the error
    for a table that has neither files nor a schema.

    *several* are the columns the files do not all hold as one type: a
    comparison with one of them is made on the value it is read as
    (``files_read``).  Without any the SELECT is what it was.
    """
    if not files:
        empty_select = _empty_relation_select(columns, column_types, possible)
        if empty_select is None:
            raise ValueError(f"No files provided for reflection view '{view_name}'")
        # WHERE 1=0 keeps the declared column types while guaranteeing no row.
        return f"SELECT {empty_select} WHERE 1=0"

    select_cols = _reflection_select_cols(columns, possible)
    return f"SELECT {select_cols} FROM {files_read(files, several, **scan_options)}"


def create_reflection_view(
        con: duckdb.DuckDBPyConnection,
        view_name: str,
        files: List[str],
        columns: Optional[List[str]] = None,
        column_types: Optional[Dict[str, str]] = None,
        over: Optional[Callable[[str], str]] = None,
        possible: Optional[List[str]] = None,
        several: Optional[Any] = None,
        **scan_options,
) -> None:
    """CREATE OR REPLACE VIEW ... AS SELECT ... FROM parquet_scan(...).

    Unlike ``create_reflection_table``, this does **not** materialise any
    data at creation time.  DuckDB reads only parquet footer metadata
    (schema + row-group statistics) and defers all I/O to query execution,
    where it can apply filter and projection pushdown.

    Use this in the transient executor to prevent OOM on large datasets.
    The pinned executor continues to use TABLEs for its cross-query cache.

    With no *files* but a declared *column_types*, this builds a typed zero-row
    relation instead of failing. ``DataWriter`` accepts an empty input and
    publishes a snapshot with a schema and ``resources: {}``, so a table can
    legitimately exist with nothing to scan; refusing it made an existing empty
    table unreadable — ``SELECT COUNT(*)`` could not return 0. Note this is the
    only way a file list is empty here: the read-path pruner deliberately never
    prunes to zero (see ``prune_files_by_predicates``), precisely so that an
    empty list means "no resources" and nothing else.

    *over* makes the view hold more than the reflection: it is given the
    reflection's SELECT and returns the SELECT the view is created with, the
    reflection inside it as a subquery (``tombstone_select`` over
    ``(<reflection>) AS <name>``).  DuckDB resolves a view's files when the
    view is created and again whenever something is bound over it, opening
    every file each time; a layer that is a view of its own over this one
    costs a read one more pass over all its files than the same layer written
    into this view.

    *possible* is ``_reflection_select_cols``'s: names shown where the files
    hold a column of that name.  *several* is ``files_read``'s: the columns
    the files do not all hold as one type.
    """
    # Handed on only when there are any, like *possible* and *over* by the
    # callers of this function.
    more = dict(scan_options)
    if several:
        more["several"] = several
    select = reflection_view_select(view_name, files, columns, column_types, possible, **more)
    body = select if over is None else over(select)
    con.execute(f"CREATE OR REPLACE VIEW {view_name} AS {body};")


def reflections_are_materialised() -> bool:
    """True when a reflection is a TABLE (``SUPERTABLE_DUCKDB_MATERIALIZE=table``).

    Asked in one place: the engine names and drops a table differently from a
    view, and has to agree with what was created.
    """
    return settings.SUPERTABLE_DUCKDB_MATERIALIZE == "table"


def create_reflection_view_with_presign_retry(
        con: duckdb.DuckDBPyConnection,
        storage,
        view_name: str,
        files: List[str],
        columns: Optional[List[str]] = None,
        log_prefix: str = "",
        column_types: Optional[Dict[str, str]] = None,
        over: Optional[Callable[[str], str]] = None,
        possible: Optional[List[str]] = None,
        several: Optional[Any] = None,
        **scan_options,
) -> bool:
    """
    Create a lazy reflection VIEW with automatic presign fallback on HTTP errors.

    Mirrors ``create_reflection_table_with_presign_retry`` but uses a VIEW so
    no data is read at creation time.  Controlled by the env var
    ``SUPERTABLE_DUCKDB_MATERIALIZE`` (default: ``view``; set to ``table`` to
    revert to the old eager-materialisation behaviour).

    *over* is ``create_reflection_view``'s: the layers the view holds above
    the reflection.  A retry makes the same view over the presigned files.  It
    must not name a file the object store could refuse: what is signed here
    are the reflection's own files.  A materialised reflection is a table and
    holds nothing but its rows.

    *possible* is ``_reflection_select_cols``'s: names shown where the files
    hold a column of that name.

    *several* is ``files_read``'s: the columns the files do not all hold as
    one type.  A view shows them so that a comparison is made on the value
    read.  A materialised reflection has no use for it: its rows are in a
    table before anything is compared, each column in the one type it is
    read as.

    Returns True if the presign fallback was used.
    """
    # Each handed on only when there is something to hand on: what stands in
    # for the function called here is called as it always was.
    more: Dict[str, Any] = dict(scan_options)
    if possible:
        more["possible"] = possible
    if reflections_are_materialised():
        if over is not None:
            raise ValueError(
                "a materialised reflection is a table: no layer is folded into it")
        return create_reflection_table_with_presign_retry(
            con, storage, view_name, files, columns, log_prefix,
            column_types=column_types, **more,
        )
    if over is not None:
        more["over"] = over
    if several:
        more["several"] = several

    def create(paths: List[str]) -> None:
        create_reflection_view(con, view_name, paths, columns, column_types, **more)

    configure_httpfs_and_s3(con, files)
    tried_presign = False

    try:
        create(files)
    except Exception as e:
        msg = str(e)
        if wants_presign_retry(e):
            logger.warning(f"{log_prefix}[duckdb.retry] presign fallback (view) for {view_name}: {msg}")
            tried_presign = True
            presigned_files = make_presigned_list(storage, files)
            configure_httpfs_and_s3(con, presigned_files)
            create(presigned_files)
        else:
            raise

    return tried_presign


# =========================================================
# Query rewriting
# =========================================================

def rewrite_query_with_hashed_tables(
        original_sql: str,
        alias_to_table: Dict[str, str],
        *,
        readings: Optional[Dict[Tuple[str, str, str], Tuple[str, int]]] = None,
        row_cap: Optional[int] = None,
        original_relations: Optional[Dict[Tuple[str, str], str]] = None,
        local_quantifiers: tuple = (),
) -> str:
    """Write *original_sql* out for DuckDB, its tables replaced with their
    hashed physical names.

    DuckDB writes its own reading back with the authorized view names.
    For unnamed outputs containing stored-table subqueries, the original
    text preserves DuckDB's output names and SELECT binding. In that case
    the caller supplies ``original_relations`` and binds those names for
    this read alone before running the statement.

      * The reading that runs is judged where it is taken, by the read
        gate's rules: one SELECT, no table function but a row generator, no
        function that reads the engine's state, a file or a URL.
      * It has to be the query that was planned and authorized.  *readings*
        says which tables that is (``SQLParser.table_readings``); without it
        the text is parsed here, with SQLGlot, as it always was, and a query
        that cannot be parsed RAISES.  Every table DuckDB reads is one of
        those and a key of *alias_to_table*, or a CTE of the query where
        DuckDB itself finds one; anything else RAISES.  A table left as it
        was written would be resolved by the engine in its own catalog, where
        the views of every query on the connection live, the unfiltered ones
        under each role's view included, beside ``information_schema`` and
        ``duckdb_views``.  And each of those tables has to be read as many
        times as the plan names it: a table only one of the two readings sees
        refuses the query.
      * It is written without comments: DuckDB's parser keeps none.
      * With no tables to map it is still written out again.
      * A query that cannot be written back as what it is, is refused
        (``EngineReadingError``), not answered.

    *row_cap* holds the statement to that many rows
    (``engine_reading._bound_rows``).
    """
    planned = readings if readings is not None else _planned_readings(original_sql)
    for written, (key, _count) in planned.items():
        if key not in alias_to_table:
            raise ValueError(
                f"table '{written[1]}' is not one this query was authorized to read"
            )

    reading = engine_reading(original_sql, row_cap, local_quantifiers=local_quantifiers)

    names: List[Optional[str]] = []
    met: Dict[Tuple[str, str, str], int] = {}
    for table in reading.tables:
        if table.is_cte:
            names.append(None)
            continue
        known = planned.get(table.written)
        if known is None:
            raise ValueError(
                f"table '{table.name}' is not one this query was authorized to read"
            )
        met[table.written] = met.get(table.written, 0) + 1
        names.append(alias_to_table[known[0]])
    if met != {written: count for written, (_key, count) in planned.items()}:
        raise EngineReadingError(
            "the engine reads other tables in this query than the ones it "
            "was planned with; it is refused rather than answered wrongly"
        )
    if reading.original_relations and original_relations is not None:
        for table, name in zip(reading.tables, names):
            if not table.is_cte:
                # Aliases of the same stored table have the same authorized
                # relation, showing what any of them asks for.
                original_relations.setdefault((table.schema, table.name), name)
        return reading.template
    return reading.write(names)


def planned_readings_of(parser: Any) -> Optional[Dict[Tuple[str, str, str], Tuple[str, int]]]:
    """``parser.table_readings()`` when *parser* gives one, else ``None`` (the
    query's text is then parsed where it is rewritten, as it always was)."""
    try:
        readings = parser.table_readings()
    except Exception:
        return None
    return readings if type(readings) is dict else None


def row_cap_of(parser: Any) -> Optional[int]:
    """The row bound a caller put on *parser*'s query, if it put one."""
    cap = getattr(parser, "row_cap", None)
    return cap if type(cap) is int and cap >= 0 else None


def _planned_readings(original_sql: str) -> Dict[Tuple[str, str, str], Tuple[str, int]]:
    """The tables SQLGlot reads in *original_sql*, as
    ``SQLParser.table_readings`` gives them: for a caller that has only the
    text."""
    parsed = _parse_to_rewrite(original_sql)
    planned: Dict[Tuple[str, str, str], Tuple[str, int]] = {}
    for table in parsed.find_all(exp.Table):
        if not table.name and not is_cte_reference(table):
            raise ValueError(
                "table '?' is not one this query was authorized to read"
            )
    for table, key in table_reading_keys(parsed):
        if key is None:
            continue
        written = written_table(table)
        planned[written] = (key, planned.get(written, (key, 0))[1] + 1)
    return planned


def _parse_to_rewrite(original_sql: str) -> exp.Expression:
    try:
        # read="duckdb" is not optional. Without it sqlglot parses with its
        # neutral dialect and then *renders* as duckdb, which silently changes
        # what the query means: DATE_DIFF('day', d, DATE '2024-03-15') came back
        # out as DATE_DIFF('2024-03-15', d, CAST('day' AS DATE)) — argument order
        # and types both wrong — and DuckDB then failed on an invalid date
        # conversion. A reparse must name the dialect the text was written in.
        _, statements = normalize_and_parse(original_sql, "duckdb")
        if len(statements) != 1:
            raise ValueError("the query must contain one executable statement")
        return statements[0]
    except Exception as e:
        raise ValueError(
            f"could not parse the query to rewrite it for execution: {e}"
        ) from e


def write_query_for_transpiling(
        original_sql: str,
        alias_to_table: Dict[str, str],
        *,
        readings: Optional[Dict[Tuple[str, str, str], Tuple[str, int]]] = None,
        row_cap: Optional[int] = None,
) -> str:
    """SQLGlot's writing of the DuckDB reading of *original_sql*, its tables
    replaced: what is written out again in another engine's dialect.

    This was ``rewrite_query_with_hashed_tables`` until 3.5.9, and what
    DuckDB was sent.  DuckDB is sent its own reading now; this stays for
    Spark, which has to be handed SQLGlot's writing either way, because that
    is the only thing that writes Spark's dialect.  What it changes of a
    query's meaning (see ``utils.engine_reading``) it still changes there.

      * A query that cannot be parsed here RAISES.
      * It is written without comments. A comment is not part of the parse, so
        nothing judges its text, and SQLGlot writes a line comment back out as
        ``/* text */`` without escaping a ``*/`` inside it:
        ``SELECT a -- */ , (SELECT content FROM read_text('/x')) /*`` was one
        column to admission and two at the engine.
      * With no tables to map it is still written out again, for the same
        reason.
      * Every table in it is one of the views the executor built — a key of
        *alias_to_table* — or a CTE of the query (``is_cte_reference``).
        Anything else RAISES.
      * A table is replaced under the key its reading goes by (*readings*,
        from ``SQLParser.table_readings``; worked out from the text without
        it), so one alias used for two tables is two views.

    *row_cap* holds the statement to that many rows: no top-level row bound,
    or one that is not a plain number at most that, is replaced with it.
    """
    parsed = _parse_to_rewrite(original_sql)

    keys: Dict[int, Optional[str]] = {}
    for table, key in table_reading_keys(parsed):
        if key is not None and readings is not None:
            known = readings.get(written_table(table))
            key = known[0] if known is not None else None
            if key is None:
                raise ValueError(
                    f"table '{table.name}' is not one this query "
                    f"was authorized to read"
                )
        keys[id(table)] = key

    for table in parsed.find_all(exp.Table):
        alias_expr = table.args.get("alias")
        alias_name = None

        if isinstance(alias_expr, exp.TableAlias):
            ident = alias_expr.this
            if isinstance(ident, exp.Identifier):
                alias_name = ident.name

        if not alias_name:
            alias_name = table.name

        key = keys.get(id(table))
        if key is not None and key in alias_to_table:
            new_physical = alias_to_table[key]
            table.set("this", exp.to_identifier(new_physical))
            table.set("db", None)
            # Ensure the alias is always present so qualified column references
            # (e.g. table_1.col) remain valid after the table is renamed.
            # When the user wrote an explicit alias we keep it; when there was
            # no alias the table name itself was used as the alias key, so we
            # set it explicitly here.
            if not isinstance(alias_expr, exp.TableAlias):
                table.set(
                    "alias",
                    exp.TableAlias(this=exp.to_identifier(alias_name)),
                )
        elif not is_cte_reference(table):
            raise ValueError(
                f"table '{table.name or alias_name}' is not one this query "
                f"was authorized to read"
            )

    if row_cap is not None:
        bound = _plain_row_bound(parsed)
        if bound is None or bound > int(row_cap):
            # Replacing the whole ``limit`` argument also discards a FETCH
            # node, so the result carries exactly one row bound however the
            # original was spelled.  ``offset`` is its own argument.
            parsed.set("limit", exp.Limit(expression=exp.Literal.number(int(row_cap))))

    return parsed.sql(dialect=limited("duckdb"), comments=False)


def _plain_row_bound(parsed: exp.Expression) -> Optional[int]:
    """The outermost row bound of *parsed* when it is a plain number
    (``LIMIT n``, ``LIMIT (n)``, ``FETCH FIRST n ROWS ONLY``), else ``None``."""
    node = parsed.args.get("limit")
    if node is None:
        return None
    value = node.args.get("count") if isinstance(node, exp.Fetch) \
        else node.args.get("expression")
    while isinstance(value, exp.Paren):
        value = value.this
    if isinstance(value, exp.Literal) and not value.args.get("is_string"):
        try:
            return int(value.name)
        except (TypeError, ValueError):
            return None
    return None


# =========================================================
# Connection initialization
# =========================================================

# Keyed by duckdb.__version__: the probe answers a question about the binary,
# so one answer per build is all that can ever exist in a process.
_EXTERNAL_FILE_CACHE_CAPPABLE: Dict[str, bool] = {}


def _external_file_cache_cappable(con: duckdb.DuckDBPyConnection) -> bool:
    """True when this DuckDB build exposes a dedicated external-file-cache cap.

    No released DuckDB (through 1.5.x) exposes ``external_file_cache_max_size``;
    the cache is in-memory and bounded by ``memory_limit``, which DuckDB
    enforces.  This predicate gates only the *dedicated* per-cache size cap:
    when it returns False the cache still runs, bounded by ``memory_limit``
    rather than a separate cap.

    Memoized per DuckDB build. The answer is a property of the binary — a
    setting either exists in this build or it does not — so it cannot change
    while the process runs. It was previously re-derived on every query by
    ``apply_runtime_pragmas``, and the probe is a scan of ``duckdb_settings()``:
    8.4ms per query, paid to re-learn the same False. That was invisible while
    each query built its own connection; once the connection became persistent
    it stood out as the second-largest avoidable cost in the read path.
    """
    cached = _EXTERNAL_FILE_CACHE_CAPPABLE.get(duckdb.__version__)
    if cached is not None:
        return cached
    try:
        result = bool(con.execute(
            "SELECT 1 FROM duckdb_settings() "
            "WHERE name = 'external_file_cache_max_size'"
        ).fetchone())
    except Exception:
        # Not cached: a failure here may be connection-specific (a closed or
        # broken connection) rather than a fact about the build.
        return False
    _EXTERNAL_FILE_CACHE_CAPPABLE[duckdb.__version__] = result
    return result


# Process id -> the name of its spill directories and the lock file of that
# name, which the process holds open until it ends.  A number, not a file
# object: that would be closed at exit before the databases are.
_SPILL_OWNERS: Dict[int, Tuple[str, int]] = {}


def _spill_owner() -> str:
    """The name this process gives its spill directories.

    It is also the name of a lock file in the home's ``tmp``, held for as long
    as the process lives, however it ends.  A forked child takes its own.
    """
    owner = _SPILL_OWNERS.get(os.getpid())
    if owner is not None:
        return owner[0]
    root = os.path.join(get_app_home(), "tmp")
    os.makedirs(root, exist_ok=True)
    _remove_spill_of_ended_processes(root)
    while True:
        name = f"spill-{uuid.uuid4().hex}"
        path = os.path.join(root, f"{name}.lock")
        fd = os.open(path, os.O_CREAT | os.O_RDWR, 0o644)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            if os.path.exists(path):
                break
        except OSError:
            os.close(fd)
            os.remove(path)
            raise
        os.close(fd)  # taken for an ended process's before it was locked
    owner = _SPILL_OWNERS.setdefault(os.getpid(), (name, fd))
    if owner[1] != fd:
        os.close(fd)  # another thread was first
    return owner[0]


def _remove_spill_of_ended_processes(root: str) -> None:
    """Remove the spill directories under *root* whose lock nobody holds.

    A process that is killed, and a forked worker at its normal end, leave
    their spill files, and no other database uses that directory again.  Their
    age says nothing: an idle database may need a file it wrote days ago.
    """
    ended: Dict[str, int] = {}
    for path in glob.glob(os.path.join(glob.escape(root), "spill-*.lock")):
        try:
            fd = os.open(path, os.O_RDWR)
        except OSError:
            continue
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)  # refused while it lives
            ended[os.path.basename(path)[:-len(".lock")]] = fd
        except OSError:
            os.close(fd)
    if not ended:
        return
    # Looked for only now: an ended process makes no more of them.
    for directory, names, _ in os.walk(root):
        for name in names:
            if name.rpartition("-")[0] in ended:
                shutil.rmtree(os.path.join(directory, name), ignore_errors=True)
    for name, fd in ended.items():
        try:
            os.remove(os.path.join(root, f"{name}.lock"))
            fcntl.flock(fd, fcntl.LOCK_UN)  # closing is not enough once a child has it too
        except OSError:
            pass
        os.close(fd)


def _own_spill_directory(parent: str) -> str:
    """Name a spill directory under *parent* for one database alone.

    DuckDB gives its spill files the same names in every database, and a
    database that closes removes all of them in its directory.  Two databases
    in one directory therefore write over each other's rows: wrong results,
    or another reader's rows, with no error.

    Only *parent* is made here.  DuckDB makes the directory at the first spill
    and removes it when the database closes, but only if it made it itself.
    """
    os.makedirs(parent, exist_ok=True)
    try:
        owner = _spill_owner()
    except OSError as e:
        # No lock to be had: a name of its own all the same, which nobody
        # will take for an ended process's.
        logger.warning(f"[duckdb.init] spill directories get no lock file: {e}")
        owner = f"spill-{uuid.uuid4().hex}"
    return os.path.join(parent, f"{owner}-{uuid.uuid4().hex}")


def init_connection(
        con: duckdb.DuckDBPyConnection,
        temp_dir: str,
        profile_path: Optional[str] = None,
        memory_limit: str = "1GB",
) -> None:
    """Apply standard PRAGMA settings to a DuckDB connection.

    Memory notes:
    - ``memory_limit`` defaults to 1 GB (overridable via
      ``SUPERTABLE_DUCKDB_MEMORY_LIMIT`` env var).  Keeping this well below
      the container's physical RAM is what enables DuckDB to spill to disk
      instead of raising an OOM error.
    - ``temp_directory`` is resolved to an absolute path; DuckDB silently
      ignores relative paths that it cannot resolve, which prevents spilling.
    - ``preserve_insertion_order=false`` reduces memory pressure during
      large Parquet scans at the cost of non-deterministic row order (ORDER
      BY in queries is unaffected).
    - Thread count defaults to 4 to limit concurrent buffer-pool competition
      inside a constrained container.  Override with ``SUPERTABLE_DUCKDB_THREADS``.
    """
    # Memory limit, threads and the file cache switch are set below from the
    # process's settings: whatever a query's engine config had put in force on
    # this connection no longer holds, and is sent again with the next query.
    forget_runtime_pragmas(con)

    # Pin DuckDB's home directory to the (guaranteed-writable) app home before
    # anything else.  DuckDB otherwise derives it from the OS ``$HOME`` and uses
    # it for extension/secret lookups; under a restricted service user that path
    # may not exist, surfacing as "Can't find the home directory at '/home/app'".
    # The app home is created and made writable at import time, so this keeps all
    # home-dependent operations (LOAD/INSTALL httpfs, secrets) inside it.
    try:
        con.execute(f"SET home_directory='{get_app_home()}';")
    except Exception as e:
        logger.warning(f"[duckdb.init] home_directory pin failed: {e}")

    # Never let DuckDB auto-DOWNLOAD an extension.  Everything we need (httpfs)
    # is baked/seeded into the local extension dir; an implicit network install
    # would reach out to extensions.duckdb.org and can hang for minutes on an
    # offline/firewalled node — turning a should-be-instant error into an
    # unbounded query hang.  configure_httpfs_and_s3() owns the explicit,
    # opt-in install path (SUPERTABLE_DUCKDB_ALLOW_EXTENSION_DOWNLOAD).
    try:
        con.execute("SET autoinstall_known_extensions=false;")
    except Exception as e:
        logger.debug(f"[duckdb.init] disabling extension auto-install failed: {e}")

    # Resolve memory limit.
    # Single env var SUPERTABLE_DUCKDB_MEMORY_LIMIT controls both executors.
    # The `memory_limit` argument is the caller's fallback when the env var is absent.
    # normalize_memory_size guarantees a unit-suffixed value so DuckDB's parser
    # never rejects a bare number (e.g. a UI-supplied "2" -> "2GB").
    effective_memory_limit = normalize_memory_size(
        settings.SUPERTABLE_DUCKDB_MEMORY_LIMIT or memory_limit, default="1GB"
    )
    try:
        con.execute(f"PRAGMA memory_limit='{effective_memory_limit}';")
    except Exception as e:
        logger.warning(
            f"[duckdb.init] memory_limit='{effective_memory_limit}' rejected: {e}; "
            f"keeping DuckDB default"
        )

    # Absolute temp path is required for DuckDB to actually spill to disk.
    # Prefer a path rooted under the app home (~/supertable), which is
    # guaranteed to be created and writable at import time.  Absolute paths
    # from callers are used as-is; relative paths are re-rooted under the
    # app home so DuckDB can always resolve and write the spill directory.
    # Every database gets a directory of its own under that path.
    if os.path.isabs(temp_dir):
        abs_temp_dir = temp_dir
    else:
        abs_temp_dir = os.path.join(get_app_home(), "tmp", temp_dir)
    con.execute(f"PRAGMA temp_directory='{_own_spill_directory(abs_temp_dir)}';")
    _OPENED.add(weakref.ref(con, _OPENED.discard))

    if profile_path:
        con.execute("PRAGMA enable_profiling='json';")
        con.execute(f"PRAGMA profile_output='{profile_path}';")
    if settings.SUPERTABLE_DUCKDB_TEXT_COLLATION not in ("nocase", "binary"):
        raise ValueError(
            f"SUPERTABLE_DUCKDB_TEXT_COLLATION={settings.SUPERTABLE_DUCKDB_TEXT_COLLATION!r} is not known; "
            f"use 'nocase' or 'binary'")
    con.execute(f"PRAGMA default_collation='{settings.SUPERTABLE_DUCKDB_TEXT_COLLATION}';")
    con.execute(f"SET GLOBAL pivot_filter_threshold={PIVOT_BY_FILTERS};")   # for every cursor

    # Reduce memory pressure during large parquet scans.
    # Row order is still deterministic for queries that include ORDER BY.
    try:
        con.execute("SET preserve_insertion_order=false;")
    except Exception:
        pass  # older DuckDB builds may not support this setting

    # External file cache baseline.  DuckDB (>=1.3.0) ships an in-memory cache
    # of external files, bounded by memory_limit (DuckDB enforces that bound).
    # Honour the configured default here: enable when a cache size is set,
    # otherwise off.  configure_httpfs_and_s3 / apply_runtime_pragmas refine
    # this (and apply a dedicated cap on builds that expose one).
    try:
        con.execute(
            "SET enable_external_file_cache="
            + ("true" if settings.SUPERTABLE_DUCKDB_EXTERNAL_CACHE_SIZE else "false")
            + ";"
        )
    except Exception:
        pass

    # Thread count.
    # If SUPERTABLE_DUCKDB_THREADS is set explicitly, honour it exactly.
    # Otherwise derive from the effective memory limit using the IO-thread
    # formula: min(cpu * IO_MULTIPLIER, memory_mb // 400).
    # DuckDB uses synchronous IO — more threads = more parallel HTTP requests.
    explicit_threads = settings.SUPERTABLE_DUCKDB_THREADS
    if explicit_threads:
        try:
            thread_count = int(explicit_threads)
        except ValueError:
            logger.warning(
                f"[duckdb.threads] invalid SUPERTABLE_DUCKDB_THREADS='{explicit_threads}'; "
                f"falling back to auto-derive"
            )
            thread_count = _derive_thread_count(effective_memory_limit)
    else:
        thread_count = _derive_thread_count(effective_memory_limit)

    try:
        con.execute(f"SET threads={thread_count};")
        logger.debug(f"[duckdb.init] threads={thread_count}, memory={effective_memory_limit}")
    except Exception:
        pass

    _publish_session_timezone(con)


def _publish_session_timezone(con) -> None:
    """Tell the pruner which timezone this session resolves naive literals in.

    The file pruner compares predicate bounds against UTC statistics. A naive
    ``TIMESTAMP`` literal only denotes an instant once a zone is chosen, and
    the zone that matters is *this connection's* — not the host process's
    locale, because DuckDB resolves its own default and a caller may SET it.
    Asking the connection is the only way to know.

    Without this the pruner pads every naive bound by -14h/+12h to cover every
    zone on earth, which turns a 24-hour window into a 50-hour scan. With it,
    the padding is the reported zone's own offset range — 2 hours on
    Europe/Budapest, none at all on UTC.

    Never raises and never blocks connection setup: a failure here leaves the
    pruner on its planet-wide bound, which is correct, only slower.
    """
    try:
        row = con.execute("SELECT current_setting('TimeZone')").fetchone()
    except Exception as e:                                    # pragma: no cover
        logger.debug(f"[duckdb.init] could not read session TimeZone: {e}")
        return
    if not row or not row[0]:
        return
    try:
        from supertable.processing import set_session_timezone

        set_session_timezone(str(row[0]))
    except Exception as e:                                    # pragma: no cover
        logger.debug(f"[duckdb.init] could not publish session TimeZone: {e}")


def new_duckdb_connection(
        temp_dir: str,
        for_paths: Optional[List[str]] = None,
        memory_limit: str = "1GB",
) -> duckdb.DuckDBPyConnection:
    """Create a DuckDB connection configured exactly like the read path.

    Single constructor for transient (write-side) connections so they apply the
    same ``init_connection`` pragmas as the persistent read executors — memory
    limit, thread count, ``temp_directory`` and, crucially, the pinned
    ``home_directory``.  This keeps the write-side probe from falling back to the
    OS home directory, which may be absent under a restricted service user.

    httpfs/S3 is configured only when *for_paths* contains a remote URL, matching
    the read path's lazy behaviour and avoiding a needless extension load for
    purely local scans.
    """
    con = duckdb.connect()
    try:
        init_connection(con, temp_dir=temp_dir, memory_limit=memory_limit)
        if for_paths and any("://" in str(p) for p in for_paths):
            configure_httpfs_and_s3(con, for_paths)
    except Exception:
        # Don't leak the half-initialised connection if a pragma / httpfs load
        # raises; re-raise so callers still fall back exactly as before.
        con.close()
        raise
    return con


# Thread-local pool for the write-side probe connection.  DuckDB connections are
# NOT thread-safe, so each thread keeps its own; reusing it amortises the
# ~150 ms init/warmup across writes on the same thread — the same reason the
# read executors hold a persistent connection.
_probe_pool = threading.local()


def get_pooled_duckdb_connection(
        temp_dir: str,
        for_paths: Optional[List[str]] = None,
        memory_limit: str = "1GB",
) -> duckdb.DuckDBPyConnection:
    """Return this thread's pooled probe connection, building it on first use.

    The cold build goes through ``new_duckdb_connection`` so the pinned
    ``home_directory`` / pragma contract is byte-for-byte identical to a
    transient connection.  On a *warm* connection httpfs/S3 is re-applied for
    remote paths so a connection first built for local paths can still serve a
    later remote probe and credentials always reflect the current environment
    (``configure_httpfs_and_s3`` re-reads env each call and is idempotent).
    """
    con = getattr(_probe_pool, "con", None)
    if con is None:
        con = new_duckdb_connection(
            temp_dir=temp_dir, for_paths=for_paths, memory_limit=memory_limit
        )
        _probe_pool.con = con
    elif for_paths and any("://" in str(p) for p in for_paths):
        configure_httpfs_and_s3(con, for_paths)
    return con


# A forked child drops what the other threads kept for themselves.  DuckDB would
# close their databases there and remove the spill directories, which are the
# living parent's: the child keeps every connection there is at the fork, for
# good, and starts with no probe connection of its own.  The connections are
# collected per thread, for two threads may fork at the same time.
_OPENED: set = set()
_AT_FORK = threading.local()
_INHERITED: List[Any] = []


def _keep_what_is_open() -> None:
    _AT_FORK.connections = [ref() for ref in list(_OPENED)]


def _let_it_go() -> None:
    _AT_FORK.connections = None


def _start_without_a_probe_connection() -> None:
    global _probe_pool
    _INHERITED.append(getattr(_AT_FORK, "connections", None))
    _INHERITED.append(_probe_pool)
    _probe_pool = threading.local()


if hasattr(os, "register_at_fork"):  # pragma: no branch - always true on POSIX
    os.register_at_fork(
        before=_keep_what_is_open,
        after_in_parent=_let_it_go,
        after_in_child=_start_without_a_probe_connection,
    )


def reset_pooled_duckdb_connections() -> None:
    """Close and drop the calling thread's pooled probe connection.

    A no-op when the thread has none.  Used for test determinism and as an
    eviction hook; the pool slot is cleared before the close so a failing close
    still leaves the thread ready to rebuild.
    """
    con = getattr(_probe_pool, "con", None)
    if con is not None:
        _probe_pool.con = None
        try:
            con.close()
        except Exception:
            pass


# What ``apply_runtime_pragmas`` last put in force on each connection, so a
# query sends a settings statement only when its value has changed.  Keyed by
# the connection, weakly, like ``_HTTPFS_APPLIED``: a closed connection drops
# out on its own and a new one starts with nothing remembered.
_RUNTIME_APPLIED_LOCK = threading.Lock()
_RUNTIME_APPLIED: "weakref.WeakKeyDictionary" = weakref.WeakKeyDictionary()


def _runtime_applied(con) -> Dict[str, Any]:
    """The record of *con*: what each of its runtime settings was last set to.

    The record of one connection is only ever touched by the code that is
    using that connection, so it needs no lock of its own; the lock is for the
    table of connections.  A connection that cannot be referred to weakly gets
    a record that is thrown away, and is sent every statement as before.
    """
    try:
        with _RUNTIME_APPLIED_LOCK:
            record = _RUNTIME_APPLIED.get(con)
            if record is None:
                record = {}
                _RUNTIME_APPLIED[con] = record
            return record
    except TypeError:
        return {}


def forget_runtime_pragmas(con) -> None:
    """Forget what ``apply_runtime_pragmas`` has put in force on *con*.

    For whatever else sets one of the same settings on the connection
    (``init_connection``, ``configure_httpfs_and_s3``): the next query then
    sends every statement again, as a query used to every time.
    """
    try:
        with _RUNTIME_APPLIED_LOCK:
            _RUNTIME_APPLIED.pop(con, None)
    except TypeError:
        pass


def apply_runtime_pragmas(con: duckdb.DuckDBPyConnection, cfg) -> None:
    """Put the session-settable DuckDB pragmas of a live engine config in force.

    DuckDB Lite/Pro reuse a persistent connection, so settings applied once at
    ``init_connection`` time would otherwise freeze for the connection's life.
    Calling this immediately before each query makes the org's engine config
    (memory limit, thread count, HTTP timeout, external file cache) take effect
    live — the connection adopts the latest values without being torn down.

    A statement is sent only when its value differs from the one this function
    last put in force on *con* (``_RUNTIME_APPLIED``).  It used to send all of
    them before every query, changed or not, which cost a read 4 to 20 ms (a
    point lookup 8 of its 50): ``PRAGMA memory_limit`` makes DuckDB flush its
    allocator even when the limit is the one already set, and the query after
    it starts on memory it has to ask for again.  A value changed in the
    configuration is still in force for the next query, since the
    configuration is resolved for every query and compared here.  A statement
    DuckDB refuses is not remembered: it is sent again, and logged again,
    with the next query.  ``init_connection``
    and a (re)configuration by ``configure_httpfs_and_s3`` set some of the same
    settings from the process's own settings, and make this function forget
    the connection; anything else that sets one of them on a connection this
    function is used on has to call ``forget_runtime_pragmas`` as well.  A
    query cannot: the read gate admits no SET and no PRAGMA.

    The flush had one more effect, which went with it: after a query that used
    much memory, the next query's ``PRAGMA memory_limit`` handed that memory
    back to the operating system at once.  DuckDB now hands it back on its own
    schedule, a few seconds later (measured after a COUNT(DISTINCT) over ten
    million rows, 572 MB resident: 221 MB at the next query with the flush;
    without it 506 MB over the next thirty point lookups, 373 MB after fifty,
    219 MB after fifteen seconds without a query).  The peak and the limit
    are as they were.

    ``cfg`` is an ``EngineRuntimeConfig``.  When None the connection keeps
    whatever ``init_connection`` applied (settings-based), so callers without a
    resolved config are unaffected.  Every pragma is best-effort: httpfs-only
    settings silently no-op on connections that have not loaded httpfs.

    Each one is database-wide, so the cursor ``DuckDBEngine.stream`` runs the
    query on has it too: memory_limit, threads and the external file cache
    are global settings, and http_timeout is SET GLOBAL.
    """
    if cfg is None:
        return

    applied = _runtime_applied(con)

    # normalize_memory_size guarantees a unit (UI sends a bare "2" -> "2GB");
    # a rejected value is logged rather than silently swallowed so a bad
    # config can never quietly leave the connection at the wrong limit.
    memory_limit = normalize_memory_size(cfg.duckdb_memory_limit, default="1GB")
    if applied.get("memory_limit") != memory_limit:
        try:
            con.execute(f"PRAGMA memory_limit='{memory_limit}';")
            applied["memory_limit"] = memory_limit
        except Exception as e:
            applied.pop("memory_limit", None)
            logger.warning(f"[duckdb.pragma] memory_limit='{memory_limit}' rejected: {e}")

    # Explicit thread count wins; otherwise derive from the live memory limit
    # and IO multiplier (same formula as init_connection).
    if cfg.duckdb_threads is not None:
        thread_count = cfg.duckdb_threads
    else:
        thread_count = _derive_thread_count(memory_limit, multiplier=cfg.duckdb_io_multiplier)
    if applied.get("threads") != thread_count:
        try:
            con.execute(f"SET threads={thread_count};")
            applied["threads"] = thread_count
        except Exception:
            applied.pop("threads", None)

    # httpfs settings — only effective once httpfs is loaded (remote reads).
    # GLOBAL, because a plain SET of http_timeout holds for this connection's
    # session only, and a stream's cursor would read at DuckDB's 30 s.
    if cfg.duckdb_http_timeout is not None:
        if applied.get("http_timeout") != cfg.duckdb_http_timeout:
            try:
                con.execute(f"SET GLOBAL http_timeout={int(cfg.duckdb_http_timeout)};")
                applied["http_timeout"] = cfg.duckdb_http_timeout
            except Exception:
                applied.pop("http_timeout", None)

    # External file cache: enable whenever the org configures a cache size.
    # The cache is in-memory and bounded by memory_limit (DuckDB enforces that
    # bound), which is the effective cap.  A dedicated per-cache cap is applied
    # only on builds that expose external_file_cache_max_size (no released
    # DuckDB through 1.5.x does); otherwise memory_limit is the bound.
    cache_size = normalize_memory_size(cfg.duckdb_external_cache_size, default="")
    # Whether the build has a dedicated cap cannot change while the process
    # runs, so the switch and the size are the whole of what is asked for.
    external_cache = ("on", cache_size) if cache_size else ("off",)
    if applied.get("external_cache") != external_cache:
        if cache_size:
            try:
                con.execute("SET enable_external_file_cache=true;")
                if _external_file_cache_cappable(con):
                    con.execute(
                        f"SET external_file_cache_max_size='{sanitize_sql_string(cache_size)}';"
                    )
                applied["external_cache"] = external_cache
            except Exception as e:
                applied.pop("external_cache", None)
                logger.warning(f"[duckdb.pragma] external file cache config failed: {e}")
        else:
            try:
                con.execute("SET enable_external_file_cache=false;")
                applied["external_cache"] = external_cache
            except Exception:
                applied.pop("external_cache", None)


# =========================================================
# File-access lock
# =========================================================

#: Storage types whose keys the read path resolves to URLs rather than to files
#: under the application home.
_OBJECT_STORE_TYPES = frozenset({"S3", "MINIO", "AZURE", "GCS"})

#: The URL schemes the read path hands DuckDB.  httpfs serves all four.
#:
#:   s3://     S3 and MinIO keys (``to_duckdb_path``), and what the estimator
#:             builds itself from endpoint and bucket when a storage has no
#:             helper
#:   http://   the same keys with SUPERTABLE_DUCKDB_USE_HTTPFS, and every
#:   https://  presigned form: S3 and MinIO presigned GETs, Azure SAS URLs and
#:             GCS signed URLs, from SUPERTABLE_DUCKDB_PRESIGNED or from the
#:             retry a 301/403 on the first read takes (``make_presigned_list``)
#:   gcs://    GCS keys
#:
#: Allowed by scheme, not by bucket or host.  DuckDB compares a URL prefix as
#: text and does not resolve ``..`` in a URL, so ``http://host/lake/../other/x``
#: passes a ``http://host/lake/`` prefix and the server answers for ``/other/``:
#: a narrower entry would look like a boundary without being one, while a
#: presigned URL of a form the list did not foresee would fail every read.
#:
#: ``azure://``, which ``AzureBlobStorage.to_duckdb_path`` returns, is not
#: here.  DuckDB reads it only with its azure extension, which nothing in this
#: package loads or gives credentials, so an Azure lake is read through SAS
#: URLs (SUPERTABLE_DUCKDB_PRESIGNED is on by default for it).  It could not be
#: listed anyway: DuckDB keeps a scheme as a prefix only while an extension
#: that serves it is loaded, and takes any other entry for a directory under
#: the working directory.
FILE_ACCESS_URL_SCHEMES = ("s3://", "http://", "https://", "gcs://")

#: What ``lock_file_access`` did to a connection.
FILE_ACCESS_OPEN = "open"      # SUPERTABLE_DUCKDB_FILE_ACCESS_LOCK is off
FILE_ACCESS_LOCAL = "local"    # local directories only; httpfs is not loaded
FILE_ACCESS_REMOTE = "remote"  # local directories and FILE_ACCESS_URL_SCHEMES

_FILE_ACCESS_SETTING = "SUPERTABLE_DUCKDB_FILE_ACCESS_LOCK"


def has_remote_path(paths: Optional[List[str]]) -> bool:
    """True when any of *paths* is a URL rather than a file path."""
    return any("://" in str(p) for p in (paths or ()))


def _httpfs_loaded(con: duckdb.DuckDBPyConnection) -> bool:
    try:
        row = con.execute(
            "SELECT loaded FROM duckdb_extensions() WHERE extension_name = 'httpfs'"
        ).fetchone()
        return bool(row and row[0])
    except Exception:
        pass
    # duckdb_extensions() lists the extension directory, which a locked
    # connection is refused when the directory resolves to somewhere off its
    # list.  The settings an extension registers are held in memory, and
    # reading the list of them loads nothing.
    try:
        return bool(con.execute(
            "SELECT 1 FROM duckdb_settings() WHERE name = 'enable_http_metadata_cache'"
        ).fetchone())
    except Exception:
        return False


def _load_httpfs_before_lock(con: duckdb.DuckDBPyConnection) -> None:
    """Load httpfs while the connection may still load an extension.

    Raises with the reason when it cannot.  Tried in the order a read would
    have come by it: the pinned home's extension directory, which is where
    ``configure_httpfs_and_s3`` loads it from; the operating-system home's,
    which is where DuckDB itself finds it when a ``gcs://`` read auto-loads it
    (``home_directory`` moves the first and not the second); and an install,
    only where SUPERTABLE_DUCKDB_ALLOW_EXTENSION_DOWNLOAD permits one.
    """
    try:
        con.execute("LOAD httpfs;")
        return
    except Exception as load_err:
        failure = load_err

    import glob as _glob

    pattern = os.path.join(
        os.path.expanduser("~"), ".duckdb", "extensions",
        f"v{duckdb.__version__}", "*", "httpfs.duckdb_extension",
    )
    for candidate in sorted(_glob.glob(pattern)):
        try:
            con.execute(f"LOAD '{escape_parquet_path(candidate)}';")
            return
        except Exception as path_err:
            failure = path_err

    if settings.SUPERTABLE_DUCKDB_ALLOW_EXTENSION_DOWNLOAD:
        con.execute("INSTALL httpfs;")
        con.execute("LOAD httpfs;")
        return
    raise failure


def _file_access_directories(con: duckdb.DuckDBPyConnection) -> List[str]:
    """The local directories a locked connection still reads and writes.

    The application home holds the files of a LOCAL lake, DuckDB's pinned
    home with its extensions, and the default spill and cache directories.
    The directory the connection's own spill directory lies in and a configured
    cache directory are named besides, for when they lie elsewhere, and so is whatever
    SUPERTABLE_DUCKDB_FILE_ACCESS_DIRECTORIES names: a LOCAL lake kept
    somewhere other than the home.  A directory inside another on the list is
    left out.  DuckDB resolves every entry, and every local path it later
    checks, through symbolic links and ``..``.

    DuckDB's list does not tell reading from writing, and the spill directory
    has to be written: whatever is listed here can be written too.
    """
    directories = [get_app_home()]
    try:
        spill = con.execute("SELECT current_setting('temp_directory')").fetchone()[0]
    except Exception:
        spill = None
    if spill:
        directories.append(os.path.dirname(str(spill)))
    cache_dir = settings.SUPERTABLE_DUCKDB_EXTERNAL_CACHE_DIR
    if cache_dir and _external_file_cache_cappable(con):
        directories.append(cache_dir)
    directories.extend(
        (settings.SUPERTABLE_DUCKDB_FILE_ACCESS_DIRECTORIES or "").split(os.pathsep))
    absolute = [os.path.abspath(os.path.expanduser(d.strip()))
                for d in directories if d and d.strip()]
    kept: List[str] = []
    for directory in absolute:
        if any(_within(directory, other) for other in kept):
            continue
        kept = [other for other in kept if not _within(other, directory)]
        kept.append(directory)
    return kept


def lock_file_access(
        con: duckdb.DuckDBPyConnection,
        for_paths: Optional[List[str]] = None,
) -> str:
    """Confine the files and URLs *con* can open, for as long as it lives.

    Defence in depth behind the SQL read gate (``system_query``), which is what
    keeps a file function out of a query.  Should a query get past the gate,
    this is what it meets at the engine: ``read_text('/etc/hostname')``,
    ``/proc/self/environ``, a ``COPY ... TO``, an ``ATTACH``, an ``INSTALL`` or
    a ``LOAD`` are refused by DuckDB itself, on this connection and on every
    cursor of it.  It does not stand in for the gate: a locked connection still
    reads any file of the lake, unfiltered, and any URL of the listed schemes.

    Sets ``allowed_directories`` and then ``enable_external_access=false``.
    DuckDB lets neither be undone or widened on a running database, so
    everything the connection will ever need has to be in place first:

      * httpfs is loaded here if it is not yet, when *for_paths* holds a URL
        or the configured storage is an object store.  No extension can be
        loaded afterwards.  A connection locked without it reads local files
        only and returns ``FILE_ACCESS_LOCAL``; ``DuckDBEngine`` replaces such
        a connection if a later query does bring a URL.
      * DuckDB's secret manager is started.  It starts on first use by listing
        ``~/.duckdb/stored_secrets`` under the operating-system home, which is
        outside the list; a first use under the lock fails there and leaves
        the manager unusable until the process restarts.
      * ``lock_configuration`` is not used: memory limit, threads, HTTP
        timeout and the cache switches are set by any query that finds their
        value changed (``apply_runtime_pragmas``), and all of them, the
        store's secret included, can still be set after this.

    Call it once per connection, after ``init_connection`` (the spill
    directory cannot be changed afterwards) and after
    ``configure_httpfs_and_s3`` for the first query's paths.  Returns
    ``FILE_ACCESS_OPEN`` and does nothing when the setting is off.  Raises
    rather than leave a connection half locked or locked on a list DuckDB did
    not take as written.
    """
    if not settings.SUPERTABLE_DUCKDB_FILE_ACCESS_LOCK:
        return FILE_ACCESS_OPEN

    remote = _httpfs_loaded(con)
    try:
        locked = con.execute(
            "SELECT current_setting('enable_external_access')"
        ).fetchone()[0] is False
    except Exception:
        locked = False
    if locked:
        # Already locked, and a lock cannot be set twice: say what it holds.
        return FILE_ACCESS_REMOTE if remote else FILE_ACCESS_LOCAL

    if not remote:
        if has_remote_path(for_paths):
            # The query in hand reads URLs: without httpfs it cannot run at
            # all, so the reason it cannot be loaded is the query's error.
            try:
                _load_httpfs_before_lock(con)
            except Exception as e:
                raise RuntimeError(
                    "DuckDB's 'httpfs' extension could not be loaded, so this "
                    "query cannot read its storage. Seed it into "
                    f"'{get_app_home()}/.duckdb/extensions/v{duckdb.__version__}/<platform>/' "
                    "or set SUPERTABLE_DUCKDB_ALLOW_EXTENSION_DOWNLOAD=true. "
                    f"Underlying DuckDB error: {e}"
                ) from e
            remote = True
        elif (settings.STORAGE_TYPE or "").upper() in _OBJECT_STORE_TYPES:
            try:
                _load_httpfs_before_lock(con)
                remote = True
            except Exception as e:
                logger.warning(
                    "[duckdb.lock] httpfs could not be loaded before the lock; "
                    f"this connection reads local files only: {e}"
                )

    if remote:
        try:
            con.execute("SELECT count(*) FROM duckdb_secrets()").fetchall()
        except Exception as e:
            logger.warning(f"[duckdb.lock] DuckDB's secret manager did not start: {e}")

    directories = _file_access_directories(con)
    schemes = list(FILE_ACCESS_URL_SCHEMES) if remote else []
    entries = ", ".join(
        f"'{escape_parquet_path(entry)}'" for entry in directories + schemes
    )
    try:
        con.execute(f"SET allowed_directories=[{entries}];")
        if schemes:
            taken = set(con.execute(
                "SELECT current_setting('allowed_directories')"
            ).fetchone()[0] or [])
            lost = [scheme for scheme in schemes if scheme not in taken]
            if lost:
                raise RuntimeError(
                    f"DuckDB {duckdb.__version__} did not keep {lost} as URL "
                    f"prefixes (it holds {sorted(taken)})"
                )
        con.execute("SET enable_external_access=false;")
    except Exception as e:
        raise RuntimeError(
            "could not lock the DuckDB connection's file access on DuckDB "
            f"{duckdb.__version__} (the lock needs DuckDB 1.2 or later). Set "
            f"{_FILE_ACCESS_SETTING}=false to read without the lock. "
            f"Underlying error: {e}"
        ) from e

    logger.info(
        f"[duckdb.lock] file access locked to {directories}"
        + (f" and {schemes}" if schemes else " (no URLs: httpfs is not loaded)")
    )
    return FILE_ACCESS_REMOTE if remote else FILE_ACCESS_LOCAL


def _within(path: str, directory: str) -> bool:
    """True when *path* is *directory* or lies under it, links resolved."""
    real = os.path.realpath(path)
    root = os.path.realpath(directory)
    return real == root or real.startswith(root.rstrip(os.sep) + os.sep)


# =========================================================
# Engine self-diagnostics (UI "Diagnose" button)
# =========================================================

def _filesystem_type(path: str) -> str:
    """Best-effort filesystem type for ``path`` via /proc/mounts (Linux).

    Used to warn when the spill directory is RAM-backed (tmpfs/ramfs), where
    "spilling to disk" would actually consume memory instead of relieving it.
    Returns "" when the type cannot be determined.
    """
    try:
        target = os.path.abspath(path)
        best_mp = ""
        best_type = ""
        with open("/proc/mounts", "r") as fh:
            for line in fh:
                parts = line.split()
                if len(parts) < 3:
                    continue
                mount_point, fstype = parts[1], parts[2]
                if (
                    target == mount_point
                    or target.startswith(mount_point.rstrip("/") + "/")
                    or mount_point == "/"
                ):
                    if len(mount_point) >= len(best_mp):
                        best_mp = mount_point
                        best_type = fstype
        return best_type
    except Exception:
        return ""


def run_engine_diagnostics(cfg=None, engine: str = "lite") -> Dict[str, Any]:
    """Deep runtime self-check for a DuckDB engine.

    Unlike a connection "test", this exercises the runtime to confirm the
    things that silently break in production:

      * the memory limit is actually applied,
      * the spill (``temp_directory``) exists, is writable, and is on real
        disk (not a RAM-backed tmpfs),
      * a query that exceeds memory genuinely spills to disk instead of OOMing,
      * the external file cache is in a memory-safe state.

    ``cfg`` is an ``EngineRuntimeConfig`` (or None to use init defaults); the
    connection is configured exactly like a live Lite/Pro query via
    ``init_connection`` + ``apply_runtime_pragmas``.  Returns a JSON-serialisable
    report and never raises.
    """
    import shutil
    import time
    import uuid

    checks: List[Dict[str, Any]] = []

    def add(cid, label, status, detail="", value=""):
        checks.append({
            "id": cid,
            "label": label,
            "status": status,
            "detail": str(detail),
            "value": "" if value is None else str(value),
        })

    # 1. Open + configure a connection the same way the engine does.
    con = None
    try:
        con = duckdb.connect()
        init_connection(con, temp_dir="diagnostics")
        if cfg is not None:
            apply_runtime_pragmas(con, cfg)
        add("connect", "Engine connection", "ok",
            "Opened and configured a DuckDB connection")
    except Exception as e:
        add("connect", "Engine connection", "fail", f"Could not initialise: {e}")
        return {"engine": engine, "duckdb_version": "", "overall": "fail", "checks": checks}

    # 2. DuckDB version + whether the file cache can be capped on this build.
    version = ""
    cappable = False
    try:
        version = con.execute("SELECT version()").fetchone()[0]
        cappable = _external_file_cache_cappable(con)
        add("version", "DuckDB version", "ok" if cappable else "warn",
            ("external_file_cache_max_size supported — the file cache can be capped"
             if cappable else
             "this build has no external_file_cache_max_size — the file cache "
             "runs bounded by memory_limit rather than a dedicated cap"),
            version)
    except Exception as e:
        add("version", "DuckDB version", "warn", f"version() failed: {e}")

    # 3. Memory limit effective?
    try:
        mem = con.execute("SELECT current_setting('memory_limit')").fetchone()[0]
        low = str(mem).strip().lower()
        if not mem or low in ("0 bytes", "0", "-1") or "unlimited" in low:
            add("memory", "Memory limit", "warn",
                "No effective memory limit — a heavy query can consume all RAM", mem)
        else:
            add("memory", "Memory limit", "ok", "PRAGMA memory_limit is active", mem)
    except Exception as e:
        add("memory", "Memory limit", "fail", f"Could not read memory_limit: {e}")

    # 4. Thread count.
    try:
        th = con.execute("SELECT current_setting('threads')").fetchone()[0]
        add("threads", "Worker threads", "ok",
            "More threads add parallelism but also raise simultaneous memory use", th)
    except Exception as e:
        add("threads", "Worker threads", "warn", f"Could not read threads: {e}")

    # 5. Spill (temp) directory: set, exists, writable, on real disk?  Looked
    # at is the one above the database's own, which DuckDB makes when it spills.
    temp_dir = ""
    try:
        temp_dir = os.path.dirname(con.execute(
            "SELECT current_setting('temp_directory')"
        ).fetchone()[0] or "")
    except Exception:
        temp_dir = ""

    if not temp_dir:
        add("temp_dir", "Spill directory", "fail",
            "temp_directory is empty — DuckDB cannot spill, so heavy queries OOM")
    else:
        mtds = ""
        try:
            mtds = con.execute(
                "SELECT current_setting('max_temp_directory_size')"
            ).fetchone()[0]
        except Exception:
            mtds = ""

        writable = False
        werr = ""
        try:
            os.makedirs(temp_dir, exist_ok=True)
            probe = os.path.join(temp_dir, f".st_spill_probe_{uuid.uuid4().hex}")
            with open(probe, "wb") as fh:
                fh.write(b"\0" * (1024 * 1024))  # 1 MiB
                fh.flush()
                os.fsync(fh.fileno())
            os.remove(probe)
            writable = True
        except Exception as e:
            werr = str(e)

        free_gb = None
        try:
            free_gb = shutil.disk_usage(temp_dir).free / (1024 ** 3)
        except Exception:
            free_gb = None
        fstype = _filesystem_type(temp_dir)
        ram_backed = fstype in ("tmpfs", "ramfs")

        parts = [f"path={temp_dir}"]
        if mtds:
            parts.append(f"cap={mtds}")
        if free_gb is not None:
            parts.append(f"free={free_gb:.1f} GB")
        if fstype:
            parts.append(f"fs={fstype}")
        summary = "; ".join(parts)

        if not writable:
            add("temp_dir", "Spill directory writable", "fail",
                f"Cannot write to the spill directory — queries OOM instead of "
                f"spilling. {werr} ({summary})", temp_dir)
        elif ram_backed:
            add("temp_dir", "Spill directory writable", "warn",
                f"Writable but RAM-backed ({fstype}) — spilling here consumes memory "
                f"instead of relieving it; mount a real disk volume. ({summary})",
                temp_dir)
        elif free_gb is not None and free_gb < 1.0:
            add("temp_dir", "Spill directory writable", "warn",
                f"Writable but low free space ({free_gb:.1f} GB) — large spills may "
                f"fail. ({summary})", temp_dir)
        else:
            add("temp_dir", "Spill directory writable", "ok",
                f"Wrote and removed a 1 MiB probe file. {summary}", temp_dir)

    # 6. Force a real disk spill under memory pressure (end-to-end proof).
    spill = None
    try:
        spill = duckdb.connect()
        init_connection(spill, temp_dir="diagnostics")
        spill.execute("PRAGMA memory_limit='256MB';")
        spill.execute("SET threads=4;")
        spill.execute("SET preserve_insertion_order=false;")
        t0 = time.perf_counter()
        # ~3M rows carrying a wide ~150-byte payload (~465 MB) sorted by a
        # scrambled key under a 256 MB cap: the working set cannot fit in
        # memory, so completion proves DuckDB spilled the payload to disk.
        # The cheap integer sort key keeps it fast (<1 s) while the 256 MB cap
        # sits far above the pinned-overhead floor, so a healthy disk never
        # false-fails.
        n = spill.execute(
            "SELECT count(*) FROM ("
            "SELECT hash(i) AS h, repeat('x', 140) || i::VARCHAR AS pad "
            "FROM range(3000000) t(i) ORDER BY h"
            ") q"
        ).fetchone()[0]
        ms = (time.perf_counter() - t0) * 1000.0
        add("spill", "Disk spill under pressure", "ok",
            f"Sorted {n:,} rows (~465 MB) under a 256 MB limit in {ms:.0f} ms — "
            "DuckDB spilled to disk instead of failing", f"{n:,} rows")
    except Exception as e:
        msg = str(e)
        if "out of memory" in msg.lower() or "failed to pin" in msg.lower():
            add("spill", "Disk spill under pressure", "fail",
                "A query that must spill ran out of memory instead — the spill "
                f"directory is not usable for spilling. {msg}")
        else:
            add("spill", "Disk spill under pressure", "warn",
                f"Spill probe did not complete: {msg}")
    finally:
        if spill is not None:
            try:
                spill.close()
            except Exception:
                pass

    # 7. External file cache memory safety.
    try:
        efc = con.execute(
            "SELECT current_setting('enable_external_file_cache')"
        ).fetchone()[0]
        efc_on = str(efc).strip().lower() in ("true", "1")
        cache_cfg = ""
        if cfg is not None:
            cache_cfg = normalize_memory_size(
                getattr(cfg, "duckdb_external_cache_size", ""), default=""
            )
        if efc_on and not cappable:
            add("cache", "External file cache", "ok",
                "Cache is ON, bounded by memory_limit — this build has no "
                "dedicated cap (external_file_cache_max_size), so memory_limit "
                "is the bound", "on · memory_limit")
        elif efc_on and cappable:
            add("cache", "External file cache", "ok",
                f"Cache is ON and capped at {cache_cfg or 'the configured size'}",
                "on · capped")
        else:
            add("cache", "External file cache", "ok",
                "Cache is OFF — remote files are re-fetched per query (set "
                "SUPERTABLE_DUCKDB_EXTERNAL_CACHE_SIZE to enable, bounded by "
                "memory_limit)", "off")
    except Exception as e:
        add("cache", "External file cache", "warn", f"Could not read cache state: {e}")

    try:
        con.close()
    except Exception:
        pass

    rank = {"ok": 0, "warn": 1, "fail": 2}
    overall = "ok"
    for c in checks:
        if rank.get(c["status"], 0) > rank.get(overall, 0):
            overall = c["status"]

    return {
        "engine": engine,
        "duckdb_version": version,
        "overall": overall,
        "checks": checks,
    }


# =========================================================
# RBAC view creation
# =========================================================

def row_filter_columns(where_clause: str) -> Optional[List[str]]:
    """Columns a row-filter predicate references, or ``None`` if unparsable.

    The predicate arrives as SQL text — built by ``FilterBuilder`` for a role,
    or handed over verbatim as a linked share's ``_row_filter`` — so the
    columns it needs can only be recovered by parsing it.  sqlglot already
    parses every query on this path; a regex would mis-read quoted
    identifiers, string literals containing a column name, and function calls.

    A column nested inside a subquery is deliberately skipped: it binds to
    that subquery's own FROM, not to the relation the filter sits on, so
    projecting it here would name a column of a different table.

    ``None`` means "the clause did not parse" and the caller must widen to
    the full projection rather than guess — a narrower projection would
    fail to bind, which is the bug this exists to prevent.
    """
    clause = (where_clause or "").strip()
    if not clause:
        return []
    cached = _row_filter_columns_cached(clause)
    return None if cached is None else list(cached)


@lru_cache(maxsize=512)
def _row_filter_columns_cached(clause: str) -> Optional[tuple]:
    """Memoised body of :func:`row_filter_columns`.

    A pure function of the clause text, and the clause is the same string on
    every query by the same role against the same table — while sqlglot costs
    ~1.8 ms to parse even this little. Bounded so an unusual share filter
    cannot grow it without limit.
    """
    try:
        tree = sqlglot.parse_one(clause, read=limited("duckdb"))
    except Exception as e:
        logger.warning(f"[rbac] row filter did not parse ({e}); "
                       f"reflection widened to all columns")
        return None
    if tree is None:
        return None

    out: List[str] = []
    seen: set = set()
    for col in tree.find_all(exp.Column):
        name = col.name
        if not name or name == "*":
            continue
        node, nested = col.parent, False
        while node is not None:
            if isinstance(node, exp.Select):
                nested = True
                break
            node = node.parent
        if nested:
            continue
        folded = name_as_compared(name)
        if folded in seen:
            continue
        seen.add(folded)
        out.append(name)
    return tuple(out)


@lru_cache(maxsize=512)
def row_filter_names(where_clause: str) -> Optional[frozenset]:
    """Every identifier a row-filter predicate holds, or ``None``.

    ``None`` is for a predicate that can bind a column it does not name
    (``*``, ``COLUMNS(...)``, a subquery) and for one that does not parse.
    A struct's own name and a qualifier are in the answer, which
    ``row_filter_columns`` leaves out, so no name the predicate binds is
    missing from it.
    """
    try:
        tree = sqlglot.parse_one(where_clause, read=limited("duckdb"))
    except Exception:
        return None
    if tree is None or tree.find(exp.Star, exp.Columns, exp.Select, exp.Subquery) is not None:
        return None
    return frozenset(identifier.name for identifier in tree.find_all(exp.Identifier) if identifier.name)


def widen_projection_for_row_filter(
        columns: Optional[List[str]],
        rbac_view_def,
        table_columns: Optional[Any] = None,
        alias: str = "",
) -> "tuple[Optional[List[str]], List[str]]":
    """Add a row filter's own columns to a reflection projection.

    Returns ``(projection, filter_only)``.  ``filter_only`` are the columns
    added purely so ``WHERE`` can bind; they are threaded through the
    reflection and stripped again by :func:`create_rbac_view`, exactly the way
    ``create_tombstone_view`` threads ``__rowid__`` through and then strips it.

    Without this the reflection projects only the columns the QUERY named
    while the RBAC view filters on a column of the ROLE's choosing, so
    ``SELECT sum(amount) FROM orders`` under a ``region = 'EU'`` role raised
    ``Binder Error: Referenced column "region" not found in FROM clause``.

    An empty ``columns`` already means "every column" (``SELECT *``), so it is
    returned untouched — there is nothing to widen and nothing to strip.
    A filter naming a column the table does not have raises: the role or share
    is misconfigured and a read must say so, not silently scan wider.
    """
    if not columns:
        return columns, []
    where_clause = getattr(rbac_view_def, "where_clause", "") if rbac_view_def else ""
    if not where_clause:
        return columns, []

    refs = row_filter_columns(where_clause)
    if refs is None:
        # Unparsable predicate: fall back to the full projection so the filter
        # still binds.  RBAC's own column list keeps masking it.
        return [], []

    known = {name_as_compared(str(c)) for c in (table_columns or [])}
    system = {ROWID_COL, TIMESTAMP_COL}
    have = {name_as_compared(c) for c in columns}
    widened = list(columns)
    filter_only: List[str] = []

    for ref in refs:
        low = name_as_compared(ref)
        if low in have or low in system:
            continue
        if known and low not in known:
            raise ValueError(
                f"Row filter for '{alias or 'table'}' references column "
                f"'{ref}', which does not exist in the table."
            )
        have.add(low)
        widened.append(ref)
        filter_only.append(ref)

    return widened, filter_only


def rbac_view_select(
        base_table_name: str,
        rbac_view_def,
        projected_columns: Optional[List[str]] = None,
        filter_only_columns: Optional[List[str]] = None,
        possible_columns: Optional[List[str]] = None,
) -> str:
    """The SELECT a role's view stands for: the columns the role may see of
    *base_table_name*, and the rows its filter lets through.

    ``create_rbac_view`` says what each argument means; this is the one place
    that writes the statement, so that a view can be told from its SELECT
    whether one like it already exists (``KeptViews``).
    """
    hidden = _names_as_compared(
        list(filter_only_columns or []) + list(getattr(rbac_view_def, "excluded_columns", None) or [])
    )
    hidden_names = set(hidden)
    reflected = [c for c in (projected_columns or []) if name_as_compared(c) not in hidden_names]
    # System columns are always appended to a narrowed projection, so they are
    # not what makes one narrowed — but they stay *available* to the allowed
    # list, which is how an OData role that grants __rowid__ keeps it.
    public = [c for c in reflected if c not in (ROWID_COL, TIMESTAMP_COL)]

    # Column filter
    if rbac_view_def.allowed_columns == ["*"]:
        if hidden:
            # Same trick as create_tombstone_view: thread the extra column
            # through for the WHERE, then drop it by name.  COLUMNS() keeps
            # the source order, so the output is what it would have been had
            # the filter column never been added. Compare identifiers the
            # way DuckDB does, independently of the connection's collation.
            select_cols = f"COLUMNS(c -> {_is_one_of(hidden, negate=True)})"
        else:
            select_cols = "*"
    else:
        allowed = [
            c for c in rbac_view_def.allowed_columns
            if name_as_compared(c) not in hidden_names
        ]
        if not allowed:
            raise PermissionError("No column is visible under the table's column policy.")
        may_see = {name_as_compared(c) for c in allowed}
        keep: List[str] = []
        if public:
            available = {name_as_compared(c) for c in reflected}
            keep = [c for c in allowed if name_as_compared(c) in available]
            # An empty intersection means the query asked for nothing this
            # role may see.  Keep the old shape so it fails closed at bind
            # time rather than emitting an empty projection.
            allowed = keep or allowed
        # The names the reflection shows only where the files hold them
        # (``_reflection_select_cols``), of those the role may see.  Which of
        # them are there is not known here either, and a name that is not
        # there cannot be listed: they are asked for as the reflection asks,
        # together with the columns listed until now, which are there (the
        # reflection names each, or it would not have been made), so that
        # the ``COLUMNS(...)`` finds a column.
        where_held = [
            n for n in _names_as_compared(possible_columns, but_not=keep + hidden)
            if n in may_see]
        if keep and where_held:
            shown = _names_as_compared(keep) + where_held
            select_cols = f"COLUMNS(c -> {_is_one_of(shown)})"
        else:
            select_cols = ", ".join(quote_identifier(c) for c in allowed)

    # Row filter: text in it is compared exactly, whatever the collation.
    where_sql = ""
    if rbac_view_def.where_clause:
        where_sql = f" WHERE {compared_exactly(rbac_view_def.where_clause)}"

    return f"SELECT {select_cols} FROM {base_table_name}{where_sql}"


def create_rbac_view(
        con: duckdb.DuckDBPyConnection,
        base_table_name: str,
        view_name: str,
        rbac_view_def,
        projected_columns: Optional[List[str]] = None,
        filter_only_columns: Optional[List[str]] = None,
        possible_columns: Optional[List[str]] = None,
) -> None:
    """
    Create a filtered view on top of a reflection table for RBAC enforcement.

    The view applies:
    - Column-level filtering: only allowed columns are visible
    - Row-level filtering: WHERE clause from role filters

    Args:
        con: DuckDB connection
        base_table_name: the underlying reflection table name
        view_name: the view name to create (query will reference this)
        rbac_view_def: RbacViewDef with allowed_columns and where_clause
        projected_columns: the columns the reflection underneath actually
            projects.  Empty/None means the reflection is ``SELECT *`` and
            every column of the table is reachable — then the role's allowed
            list is emitted verbatim, as it always was.  When the reflection
            is narrowed to the query's columns, the allowed list is
            intersected with it: emitting an allowed column the reflection
            never read is a bind error, which is why a column-masked role
            could not run ``SELECT <one of its allowed columns>``.
        filter_only_columns: columns present in the reflection ONLY so the
            ``WHERE`` clause can bind.  They are removed from this view's
            output, so a widened projection never reaches the caller.
        possible_columns: the names the reflection shows where the files
            hold a column of that name (``_reflection_select_cols``).  Those
            the role may see are passed on in the same way; a role that sees
            every column passes on whatever the reflection shows.
    """
    select = rbac_view_select(
        base_table_name, rbac_view_def,
        projected_columns=projected_columns,
        filter_only_columns=filter_only_columns,
        possible_columns=possible_columns,
    )
    con.execute(f"CREATE OR REPLACE VIEW {view_name} AS {select};")


def rbac_view_name(base_table_name: str) -> str:
    """Generate the RBAC view name for a given reflection table."""
    return f"rbac_{base_table_name}"


# =========================================================
# Tombstone (deletion-vector) view creation
# =========================================================

ROWID_COL = "__rowid__"
TIMESTAMP_COL = "__timestamp__"


def tombstone_select(
        source: str,
        source_name: str,
        dv_table: Optional[str] = None,
        parts: Optional[List[str]] = None,
        expose_rowid: bool = False,
        with_id_only: bool = False,
        no_rowid: bool = False,
) -> str:
    """The SELECT a tombstone view stands for: *source* without its system
    columns and without the rows its deletion vector names.

    *source* is what is read: the name of a table or view, or a subquery
    written ``(<select>) AS <source_name>``.  *source_name* is the name its
    ``__rowid__`` is qualified with in the anti-join, which for a table or a
    view is *source* itself.

    The vector is *dv_table* (a table of row ids, see ``TombstoneCache``) or,
    without one, the *parts* read in place; with neither, only the system
    columns are stripped.  ``create_tombstone_view`` says what each form
    means; this is the one place that writes them.

    *with_id_only* leaves out the rows without a row id too
    (``TombstoneDef.with_id_only``).  With *no_rowid*, *source* is known to
    have no such column (``source_has_no_rowid``): none of its rows is left.
    """
    # Tolerant, static system-column strip: ``COLUMNS(c -> ...)`` silently
    # skips a system column that is absent (pre-``__rowid__`` parquet), where
    # a literal ``EXCLUDE`` list would raise. In an ANTI JOIN only the left
    # table's columns reach the output, so the unqualified ``COLUMNS()`` never
    # picks up the deletion-vector's ``__rowid__``.
    hidden = [TIMESTAMP_COL] if expose_rowid else [ROWID_COL, TIMESTAMP_COL]
    live_cols = f"COLUMNS(c -> {_is_one_of(hidden, negate=True)})"
    rid = quote_if_needed(ROWID_COL)
    having_id = f" WHERE {source_name}.{rid} IS NOT NULL" if with_id_only else ""
    if with_id_only and no_rowid:
        # Where the column is shown, the query may name it all the same.
        shown = f", CAST(NULL AS BIGINT) AS {rid}" if expose_rowid else ""
        return f"SELECT {live_cols}{shown} FROM {source} WHERE FALSE"

    if dv_table:
        # Cached deletion-vector: anti-join the already-materialised table.
        # Semantically identical to the inline subquery below — the table
        # holds the row ids of `SELECT DISTINCT __rowid__ FROM
        # read_parquet(...)` (one of them more than once when a later part
        # names it again and the table was built from an earlier version's,
        # which an anti-join does not notice; see TombstoneCache).
        return (
            f"SELECT {live_cols} FROM {source} "
            f"ANTI JOIN {dv_table} AS __dv__ "
            f"ON {source_name}.{rid} = __dv__.{rid}{having_id}"
        )
    if parts:
        files_sql = ", ".join(f"'{escape_parquet_path(x)}'" for x in parts)
        return (
            f"SELECT {live_cols} FROM {source} "
            f"ANTI JOIN (SELECT DISTINCT {rid} FROM read_parquet([{files_sql}])) AS __dv__ "
            f"ON {source_name}.{rid} = __dv__.{rid}{having_id}"
        )
    return f"SELECT {live_cols} FROM {source}{having_id}"


def rows_with_id_only(tombstone_def) -> dict:
    """``with_id_only`` for ``tombstone_select``: handed on only where it is
    asked for, so that what stands in for it is called as it always was."""
    return {"with_id_only": True} if getattr(tombstone_def, "with_id_only", False) is True else {}


def source_has_no_rowid(error: BaseException, source_name: str) -> bool:
    """True when *error* is DuckDB saying that *source_name* has no ``__rowid__``.

    A view that anti-joins the deletion vector names the source's
    ``__rowid__``, and DuckDB refuses to bind it when the source has no such
    column: every file the read was given was written before row ids existed
    (a file that has the column gives it to the whole reflection, which
    unions its files by name).  Such a read used to fail.  It needs no vector:
    the writer makes a pair of the vector only from a row it reads with its
    row id, so no row of those files is named by it, and the caller makes
    the view without the anti-join.

    Only this one refusal counts, word for word and about this source; any
    other error, and this one about anything else, is raised as it was.
    """
    return (
        isinstance(error, duckdb.BinderException)
        and f'"{source_name}" does not have a column named "{ROWID_COL}"' in str(error)
    )


def vector_parts(tombstone_def) -> List[str]:
    """The parts of a deletion vector, as a list.

    The vector is a LIST of immutable parts (a checkpoint base plus per-write
    deltas); older snapshots hold a single path.  Every part must be read:
    missing one silently resurrects exactly the rows it recorded.
    """
    tomb_path = getattr(tombstone_def, "tombstone_path", None) if tombstone_def else None
    return ([tomb_path] if isinstance(tomb_path, str)
            else [x for x in (tomb_path or []) if x])


def create_tombstone_view(
        con: duckdb.DuckDBPyConnection,
        source_table: str,
        view_name: str,
        tombstone_def,
        dv_table: Optional[str] = None,
        expose_rowid: bool = False,
        storage=None,
        presigned: bool = False,
        log_prefix: str = "",
        every_column_as_read: bool = False,
) -> bool:
    """
    Create a view that hides the system columns and drops tombstoned rows.

    Returns True when the vector's parts were read through presigned URLs.

    ``every_column_as_read`` reads the source with each of its columns shown
    through an expression of its own value (``shown_as_read``).  It is for a
    materialised reflection whose DATE columns a query may compare with a
    value that has a zone: a table has the least and greatest value of each
    column as a file has, and the engine decides such a comparison from
    them in UTC (``files_read``).  Every column, because the table holds
    the columns of this one query and not all that the files have.

    ``expose_rowid`` keeps ``__rowid__`` in the projection. It exists for
    OData, which needs the row identity as an entity key and as a pagination
    cursor — a server cannot page on a column the view removed. It is opt-in
    and off by default: the identity is an implementation detail of the lake,
    and leaking it into ordinary query results would make it part of every
    caller's schema. ``__timestamp__`` is stripped either way.

    Two responsibilities, applied to every reflected table:

      1. **Strip system columns** — ``__rowid__`` and ``__timestamp__`` are
         removed by a DuckDB ``COLUMNS`` predicate using the engine's ASCII
         identifier comparison. The predicate is fixed (no
         per-query schema introspection) yet tolerant: a column that is
         absent — e.g. pre-migration parquet that predates ``__rowid__`` —
         is simply not matched, instead of raising as a literal
         ``EXCLUDE`` list would.
      2. **Apply the deletion-vector** — rows whose ``__rowid__`` appears in
         the deletion-vector are removed with an ANTI JOIN *before* the
         columns are stripped.  The deletion-vector comes from one of two
         sources, in priority order:

         * *dv_table* — a pre-materialised ``DISTINCT __rowid__`` table
           (see :class:`TombstoneCache`).  Built once and reused across
           queries, avoiding a parquet re-read per query.
         * *tombstone_def.tombstone_path* — inline ``read_parquet`` of the
           deletion-vector parquet.  Used when the cache is disabled or has
           no stable key.  This is the legacy path and is semantically
           identical to the cached one (same ``DISTINCT __rowid__`` set,
           same anti-join, same ``__dv__`` alias).

    This view sits directly on top of the reflection table (before RBAC),
    so the anti-join still has ``__rowid__`` available and RBAC never sees
    the system columns.

    Args:
        con: DuckDB connection
        source_table: the underlying reflection table or view
        view_name: the view name to create
        tombstone_def: TombstoneDef with ``tombstone_path`` (or None)
        dv_table: name of a pre-materialised deletion-vector table, or None
            to fall back to the inline ``read_parquet`` path
        storage: the storage the parts live in. With it, an inline read the
            object store refuses unsigned (301/403) is made again through
            presigned URLs, as the data files' read is
            (``create_reflection_view_with_presign_retry``). Without that the
            fallback covered the data files alone, and a table with a deletion
            vector could not be read wherever the direct read is refused.
        presigned: the data files of this query already needed presigned
            URLs, so the parts are signed before the first attempt.
    """
    tomb_parts = vector_parts(tombstone_def)
    only_ids = rows_with_id_only(tombstone_def)
    source = source_table
    if every_column_as_read:
        source = f"{shown_as_read(source_table, (EVERY_COLUMN,))} AS {source_table}"

    def _without_the_vector() -> None:
        # The source has no __rowid__: none of its rows is named by the
        # vector (``source_has_no_rowid``).
        select = tombstone_select(source, source_table, expose_rowid=expose_rowid,
                                  **only_ids, **({"no_rowid": True} if only_ids else {}))
        con.execute(f"CREATE OR REPLACE VIEW {view_name} AS {select};")

    if not dv_table and tomb_parts:
        def _inline(parts: List[str]) -> None:
            select = tombstone_select(
                source, source_table, parts=parts, expose_rowid=expose_rowid, **only_ids)
            con.execute(f"CREATE OR REPLACE VIEW {view_name} AS {select};")

        try:
            return read_vector_parts_with_presign_retry(
                con, storage, tomb_parts, _inline, presigned=presigned,
                what=f"deletion vector of {view_name}", log_prefix=log_prefix,
            )
        except duckdb.BinderException as e:
            if not source_has_no_rowid(e, source_table):
                raise
            _without_the_vector()
            return False

    select = tombstone_select(
        source, source_table, dv_table=dv_table, expose_rowid=expose_rowid, **only_ids)
    try:
        con.execute(f"CREATE OR REPLACE VIEW {view_name} AS {select};")
    except duckdb.BinderException as e:
        if not (dv_table or only_ids) or not source_has_no_rowid(e, source_table):
            raise
        _without_the_vector()
    return False


def read_vector_parts_with_presign_retry(
        con: duckdb.DuckDBPyConnection,
        storage,
        parts: List[str],
        read: Callable[[List[str]], None],
        *,
        presigned: bool = False,
        what: str = "deletion vector",
        log_prefix: str = "",
) -> bool:
    """Run *read* over a deletion vector's *parts*, signed when they must be.

    The parts are resolved as the data files are, so an object store that
    refuses the data files unsigned refuses these too. *read* is first given
    the parts as they are; on a refusal it is given them presigned, once.
    With ``presigned`` the first attempt is skipped: the query's data files
    were refused a moment ago, and the same refusal would only be repeated.

    A missing part must never be passed over: a vector read without one
    brings back exactly the rows that part deleted. So nothing here swallows
    an error; what cannot be read raises.

    Returns True when the presigned form was the one that was read.
    """
    if presigned and storage is not None:
        signed = make_presigned_list(storage, parts)
        if signed != parts:
            configure_httpfs_and_s3(con, signed)
            read(signed)
            return True
    try:
        read(parts)
        return False
    except Exception as e:
        if storage is None or not wants_presign_retry(e):
            raise
        signed = make_presigned_list(storage, parts)
        if signed == parts:
            # Nothing to sign with: the second attempt would be the first.
            raise
        logger.warning(
            f"{log_prefix}[duckdb.retry] presign fallback for the {what}: {e}"
        )
        configure_httpfs_and_s3(con, signed)
        read(signed)
        return True


# =========================================================
# Deletion-vector (tombstone) table cache
# =========================================================

@dataclass
class _DVCacheEntry:
    """One materialised deletion-vector table tracked by TombstoneCache."""
    table_name: str          # DuckDB table name (e.g. dv_a3f8c1...)
    cache_key: str           # stable tombstone path this DV was built from
    table_id: str            # logical table this version belongs to
    ref_count: int = 0       # in-flight queries currently anti-joining it
    last_used: int = 0       # monotonic tick — per-table LRU ordering
    expires_at: float = 0.0  # idle deadline; refreshed on every acquire
    # The bare storage keys of the parts this table holds the rows of, in the
    # vector's order; None when the caller did not say (the table is then
    # never built upon).
    parts: Optional[Tuple[str, ...]] = None


def dv_table_name(cache_key: str) -> str:
    """Deterministic DuckDB table name for a deletion-vector cache key."""
    h = hashlib.sha1(cache_key.encode("utf-8")).hexdigest()[:16]
    return f"dv_{h}"


# The hour partition a deletion-vector part is filed under
# (``helper.hourly_partition_subpath``): ``year=YYYY/month=MM/day=DD/hour=HH``.
_DV_PARTITION_TAIL = re.compile(r"(?:[/\\]+(?:year|month|day|hour)=\d+)+$")


def dv_table_id(cache_key: str) -> str:
    """Group key identifying the logical table a deletion-vector belongs to.

    Every part of a table's deletion-vector is written under the same
    directory (``<simple_dir>/tombstone/``): directly in it in the flat
    layout, and in ``year=/month=/day=/hour=`` folders below it since the
    parts are filed by the hour.  Only those folders and the filename change
    from one write to the next.  That directory is therefore a stable
    per-table identity derivable from the cache key alone — no extra plumbing
    from the engines.

    The key is what the reader made it (``DataReader.execute``): the snapshot's
    ``tombstone`` pointer as text.  For a snapshot that holds one path that is
    the path.  For a vector of parts it is the text of the whole LIST of
    paths, and every delete adds a path to it.  The table is read from the
    LAST path of the key, never from the text before the key's last
    separator: for a list that text holds every earlier part, so it differed
    with every version, every version was a "table" of its own, and the
    per-table cap never applied to a vector of more than one part — a table
    that was deleted from and read kept every version until its idle time ran
    out (1,750 of them for one table, 541 MB, in a five-minute test).

    The hour folders are left out, so the versions of one table group
    together across an hour boundary and with parts of the flat layout that
    preceded the folders.

    Falls back to the whole key when there is no separator (each version then
    groups alone, which merely relaxes the per-table cap for that key — never
    a correctness issue, since the materialised DV table is keyed by the path
    hash regardless).
    """
    idx = max(cache_key.rfind("/"), cache_key.rfind("\\"))
    if idx <= 0:
        return cache_key
    # Where the key's last path starts: after the quote that opens it in the
    # text of a list, at the start of the key when the key is one path.
    start = max(cache_key.rfind("'", 0, idx), cache_key.rfind('"', 0, idx)) + 1
    # ``rstrip``: in the text of a list a backslash separator is written twice,
    # and the first of the pair before the file name is still on the end.
    directory = cache_key[start:idx].rstrip("/\\")
    if not directory:
        return cache_key[:idx]
    return _DV_PARTITION_TAIL.sub("", directory) or directory


class TombstoneCache:
    """Materialises deletion-vectors as cached DuckDB tables, keyed by the
    *stable* tombstone path, with **per-table** eviction.

    Why a table and not the inline subquery?  The tombstone parquet is
    re-read on every query in the inline form.  Because the tombstone path is
    stable across pure appends (the writer carries forward the previous
    deletion-vector when a write adds no new deletes), the same
    ``DISTINCT __rowid__`` set is recomputed needlessly.  Materialising it
    once — ``CREATE TABLE dv_<hash> AS SELECT DISTINCT __rowid__ FROM
    read_parquet(path)`` — lets every subsequent tombstone view ANTI JOIN the
    table directly.  The anti-join result is bit-identical to the inline form.

    Eviction is entirely per logical table — a frequently-changing table can
    never evict a slowly-changing table's cached deletion-vector — and rests on
    two independent, table-local rules:

      * **Idle TTL.**  Every entry carries ``expires_at = now + ttl``, refreshed
        on every acquire.  The lazy sweep drops any unreferenced entry past its
        deadline, including a table's most-recent version: a table that stops
        being queried for ``ttl`` seconds reclaims its whole cache instead of
        lingering until the connection resets.  ``ttl <= 0`` keeps an entry only
        while a query references it (no persistence).
      * **Per-table cap.**  At most ``capacity`` most-recently-used versions are
        retained per table; the sweep evicts the least-recently-used
        unreferenced ones beyond that.  A burst of rewrites (e.g. 1000 updates
        in 5 minutes) keeps only the last ``capacity`` versions of *that* table
        and touches no other table.  ``capacity <= 0`` disables the cache
        entirely (callers fall back to the inline ``read_parquet`` path).

    There is no global ceiling: total residency is bounded by the number of
    tables queried within the TTL window times ``capacity`` versions each,
    reclaimed by the idle TTL or by a connection reset.

    **A version is built from the one before it.**  A delete adds a part to
    the end of a vector's list of parts, and the key of the new version is
    new: built from nothing, its table is every part read again and every row
    id hashed again, at each delete (160 ms for a vector of a million rows,
    and a request to the store for each of up to a hundred parts).  The parts
    are immutable, so a table held for a version whose parts are the FIRST
    parts of the new one is the new vector short of the parts added since:
    the new table is that table's rows and the rows of those parts, and only
    those parts are read (``_extend_locked``).  This is done only when the
    caller names the parts (*parts_key*) and one list is, part for part, the
    start of the other; a checkpoint, a reclaim or a drain makes a list that
    starts otherwise, and its table is built from its parts.  The set of row
    ids in the table is the same either way.  A row id that a later part
    names again is in the table more than once, which an anti-join does not
    notice (the writer's parts do not name a row id twice).
    ``incremental=False`` builds every version from its parts.

    Thread-safe: every registry mutation and the DDL it triggers is guarded
    by an internal lock.  The lock is only ever acquired *after* an engine's
    own connection lock, never before, so the two compose without deadlock.
    """

    def __init__(
            self,
            capacity: int,
            ttl_seconds: int = 0,
            *,
            time_fn: Callable[[], float] = time.monotonic,
            incremental: bool = True,
    ):
        self.capacity = capacity
        self.ttl_seconds = ttl_seconds
        self.incremental = incremental
        self._time = time_fn
        self._lock = threading.Lock()
        self._registry: Dict[str, _DVCacheEntry] = {}   # cache_key -> entry
        self._tick = 0

    @property
    def enabled(self) -> bool:
        return self.capacity > 0

    def holds(self, cache_key: Optional[str]) -> bool:
        """True when ``acquire`` would find *cache_key*'s table and read no part."""
        if not self.enabled or not cache_key:
            return False
        with self._lock:
            return cache_key in self._registry

    def acquire(
            self,
            con: duckdb.DuckDBPyConnection,
            cache_key: Optional[str],
            duckdb_path: Optional[str],
            storage=None,
            presigned: bool = False,
            parts_key=None,
    ) -> Optional[str]:
        """Return the DV table name for *cache_key*, materialising it on miss,
        refreshing its idle TTL, and incrementing its ref count.  Returns
        ``None`` when caching is disabled or the inputs are incomplete — the
        caller then falls back to the inline ``read_parquet`` path, preserving
        exact legacy behaviour.

        With *storage*, parts the object store refuses unsigned are read
        through presigned URLs (``read_vector_parts_with_presign_retry``);
        *presigned* says the query's data files already needed them.  The
        table stays keyed by the stable path: a presigned URL changes with
        every signature and names the same parts.

        *parts_key* names the parts of *duckdb_path* by their bare storage
        keys, one for each and in the same order.  With it, a table held for
        an earlier version of the same vector is built upon and only the
        parts added since are read (see the class).  Without it, or when it
        does not match *duckdb_path* part for part, every part is read.
        """
        if not self.enabled or not cache_key or not duckdb_path:
            return None
        with self._lock:
            entry = self._registry.get(cache_key)
            if entry is None:
                table_name = dv_table_name(cache_key)
                rid = quote_if_needed(ROWID_COL)
                # duckdb_path is a LIST of vector parts (a legacy single
                # string is one part).  Every part must be materialised —
                # missing one resurrects exactly the rows it recorded.
                _parts = ([duckdb_path] if isinstance(duckdb_path, str)
                          else [x for x in (duckdb_path or []) if x])
                def _materialise(parts: List[str]) -> None:
                    files_sql = ", ".join(
                        f"'{escape_parquet_path(x)}'" for x in parts)
                    con.execute(
                        f"CREATE TABLE IF NOT EXISTS {table_name} AS "
                        f"SELECT DISTINCT {rid} FROM read_parquet([{files_sql}]);"
                    )

                named = self._named_parts(parts_key, duckdb_path, _parts)
                earlier = self._held_start_of_locked(named, dv_table_id(cache_key))
                if earlier is None or not self._extend_locked(
                        con, table_name, earlier, _parts[len(earlier.parts):],
                        storage, presigned):
                    read_vector_parts_with_presign_retry(
                        con, storage, _parts, _materialise, presigned=presigned,
                        what=f"deletion vector {table_name}",
                    )
                entry = _DVCacheEntry(
                    table_name=table_name,
                    cache_key=cache_key,
                    table_id=dv_table_id(cache_key),
                    parts=named,
                )
                self._registry[cache_key] = entry

            entry.ref_count += 1
            self._tick += 1
            entry.last_used = self._tick
            entry.expires_at = self._deadline()   # refresh idle TTL on access
            self._sweep_locked(con)
            return entry.table_name

    def _named_parts(self, parts_key, duckdb_path, parts: List[str]) -> Optional[Tuple[str, ...]]:
        """*parts_key* as a tuple when it names *parts* one for one, else None.

        None means the table is built from its parts and is not built upon:
        nothing is inferred from a key that does not line up with the paths
        that are read.
        """
        if not self.incremental or parts_key is None or isinstance(parts_key, (str, bytes)):
            return None
        try:
            named = tuple(parts_key)
        except TypeError:
            return None
        given = 1 if isinstance(duckdb_path, str) else len(duckdb_path or [])
        if not named or len(named) != given or len(named) != len(parts):
            return None
        if not all(isinstance(x, str) and x for x in named):
            return None
        return named

    def _held_start_of_locked(
            self, named: Optional[Tuple[str, ...]], table_id: str,
    ) -> Optional[_DVCacheEntry]:
        """The held table whose parts are the first parts of *named*, the longest such.

        Part for part and in order, and shorter than *named*: nothing else is
        a version this one extends.  (A list that is longer, or differs
        anywhere, is another vector: a checkpoint, a reclaim and a drain each
        write a list that starts with a new file.)  Only the versions of the
        same table are looked at (*table_id*): the parts of another table's
        vector are other files.
        """
        if not named:
            return None
        best = None
        for held in self._registry.values():
            if held.table_id != table_id:
                continue
            n = len(held.parts) if held.parts else 0
            if 0 < n < len(named) and named[:n] == held.parts and (
                    best is None or n > len(best.parts)):
                best = held
        return best

    def _extend_locked(
            self,
            con: duckdb.DuckDBPyConnection,
            table_name: str,
            earlier: _DVCacheEntry,
            added: List[str],
            storage,
            presigned: bool,
    ) -> bool:
        """Create *table_name* as *earlier*'s rows and the rows of the parts *added*.

        Only *added* is read.  A part that cannot be read raises, as it does
        when a table is built from its parts: nothing is registered, and no
        read goes on without the part.  False when *earlier*'s table is not
        there after all: nothing was created, the entry that named it is
        forgotten, and the caller builds the table from its parts.
        """
        rid = quote_if_needed(ROWID_COL)

        class _EarlierTableGone(Exception):
            """Raised in place of DuckDB's own error, whose text quotes the
            statement: table names and paths in which the presign retry can
            read a store's refusal (it looks for 403 and the like)."""

        def _extend(parts: List[str]) -> None:
            files_sql = ", ".join(f"'{escape_parquet_path(x)}'" for x in parts)
            try:
                con.execute(
                    f"CREATE TABLE IF NOT EXISTS {table_name} AS "
                    f"SELECT {rid} FROM {earlier.table_name} "
                    f"UNION ALL SELECT DISTINCT {rid} FROM read_parquet([{files_sql}]);"
                )
            except duckdb.CatalogException:
                raise _EarlierTableGone() from None

        try:
            read_vector_parts_with_presign_retry(
                con, storage, added, _extend, presigned=presigned,
                what=f"deletion vector {table_name}",
            )
        except _EarlierTableGone:
            logger.warning(
                f"[duckdb.dv] the table {earlier.table_name} of an earlier version of a "
                f"deletion vector is gone from its connection; {table_name} is built from "
                f"its parts")
            self._registry.pop(earlier.cache_key, None)
            return False
        return True

    def release(
            self,
            con: duckdb.DuckDBPyConnection,
            cache_key: Optional[str],
    ) -> None:
        """Decrement the ref count for *cache_key* and run the lazy sweep."""
        if not self.enabled or not cache_key:
            return
        with self._lock:
            entry = self._registry.get(cache_key)
            if entry is not None:
                entry.ref_count = max(0, entry.ref_count - 1)
            self._sweep_locked(con)

    def _deadline(self) -> float:
        """Idle deadline for a just-accessed entry.

        ``ttl <= 0`` returns "now" so the entry is dropped as soon as it is
        unreferenced (no persistence beyond in-flight queries); otherwise it
        gets ``now + ttl``.
        """
        now = self._time()
        return now if self.ttl_seconds <= 0 else now + self.ttl_seconds

    def _drop_entry_locked(
            self, con: duckdb.DuckDBPyConnection, entry: _DVCacheEntry,
    ) -> None:
        try:
            con.execute(f"DROP TABLE IF EXISTS {entry.table_name};")
        except Exception:
            pass
        self._registry.pop(entry.cache_key, None)

    def _sweep_locked(self, con: duckdb.DuckDBPyConnection) -> None:
        """Apply the two table-local eviction rules; never drop an in-flight
        (``ref_count > 0``) entry.

          1. Idle TTL — drop every unreferenced entry past its deadline.
          2. Per-table cap — within each table keep at most ``capacity``
             most-recently-used versions, evicting the LRU unreferenced ones.
             Pinned entries are exempt, so a table may briefly exceed the cap
             while many of its versions are in flight; it shrinks back as they
             release.
        """
        now = self._time()
        for e in list(self._registry.values()):
            if e.ref_count == 0 and now >= e.expires_at:
                self._drop_entry_locked(con, e)

        by_table: Dict[str, List[_DVCacheEntry]] = {}
        for e in self._registry.values():
            by_table.setdefault(e.table_id, []).append(e)
        for entries in by_table.values():
            if len(entries) <= self.capacity:
                continue
            entries.sort(key=lambda e: e.last_used)   # oldest first
            excess = len(entries) - self.capacity
            for e in entries:
                if excess <= 0:
                    break
                if e.ref_count == 0:
                    self._drop_entry_locked(con, e)
                    excess -= 1

    def clear_registry(self) -> None:
        """Forget every entry *without* issuing DROPs.

        Called when the underlying connection has already been closed/reset —
        the tables vanished with it, so there is nothing to drop, only state
        to forget.
        """
        with self._lock:
            self._registry.clear()

    def snapshot(self) -> List[Dict]:
        """Diagnostics: a copy of the current registry state."""
        with self._lock:
            return [
                {
                    "table_name": e.table_name,
                    "cache_key": e.cache_key,
                    "table_id": e.table_id,
                    "ref_count": e.ref_count,
                    "last_used": e.last_used,
                    "expires_at": e.expires_at,
                }
                for e in self._registry.values()
            ]


# =========================================================
# Views kept between queries
# =========================================================

@dataclass
class _KeptView:
    """One view ``KeptViews`` holds on a connection."""
    name: str                       # the view's name in DuckDB
    body: str                       # the SELECT it was created with
    table_id: str                   # the table it is a view of
    version: Any                    # the snapshot version of that table it reads
    source: Optional[str] = None    # the kept view it is made over (a role's view)
    pin: Optional[tuple] = None     # (TombstoneCache, cache key) of the vector table it reads
    ref_count: int = 0              # queries reading through it now
    last_used: int = 0              # tick of the last query that took it
    expires_at: float = 0.0         # idle deadline, refreshed whenever it is taken
    broken: bool = False            # a query that read through it failed


def kept_view_table_id(files: List[str]) -> str:
    """Which table a view over *files* is of: the folder its data files are in.

    Every data file of a table is written under one folder, in
    ``year=/month=/day=`` folders below it; those are left out, as
    ``dv_table_id`` leaves them out for a deletion vector's parts.  Used only
    to tell that a newer snapshot of a table has been read (``KeptViews``
    then drops the views of the older one), never to tell two views apart.
    """
    first = str(files[0]) if files else ""
    idx = max(first.rfind("/"), first.rfind("\\"))
    if idx <= 0:
        return first
    directory = first[:idx].rstrip("/\\")
    return _DV_PARTITION_TAIL.sub("", directory) or directory


class KeptViews:
    """The views a connection keeps from one query to the next.

    A read builds a view over its table's files (and a second one for a role
    with a column list or a row filter) and reads through it.  DuckDB resolves
    a view's files when the view is created and again when the query is bound,
    and opens every file each time: creating the view is a whole pass over the
    table's files, one more than the query needs, and on a connection whose
    file access is locked every open has its path resolved folder by folder
    (``lock_file_access``).  A view that the next query would create again
    with the same SELECT is therefore kept, and that query reads through it
    instead of creating and dropping its own.

    What makes this safe is that a view is found by the SELECT it was created
    with, the whole text of it, and by nothing else.  That text names every
    file, in order, every column, the deletion-vector table and the role's
    filter; the files and the vector's parts are immutable.  A view found is
    the view that would have been created.  Nothing here can be stale: a
    write makes a new snapshot, whose view has another text.

    Only views over local files are kept (the caller decides: ``DuckDBEngine``
    keeps none whose files or vector parts are URLs).  A URL may be presigned,
    and then differs with every read.

    A kept view is dropped

      * when no query has read through it for ``ttl_seconds``, counted from
        when its last reader finished;
      * when a view of another snapshot of its table is kept: the older
        snapshot is not read again by a reader of the current one, and its
        view would hold the older version of the deletion-vector table;
      * when more than ``capacity`` views are held, or their SELECTs are
        together longer than ``max_chars``, the least recently used first.
        The text is what a view costs: DuckDB keeps it parsed, about six
        times its length in memory (2.7 MiB for a view of 4,000 files,
        0.15 MiB for one of 100), so the second bound is the one that holds
        for tables of many files;
      * when a query that read through it failed (``release(broken=True)``):
        the next read creates its view anew, whatever the failure was;

    and never while a query reads through it.  A role's view is dropped with
    the view it is made over.  A view that anti-joins a deletion-vector table
    holds that table in its ``TombstoneCache`` for as long as it lives.

    ``capacity <= 0`` keeps nothing: every view is then created for its query
    and dropped with it.  ``ttl_seconds <= 0`` keeps a view only while a query
    reads through it.  A view whose SELECT alone is longer than ``max_chars``
    is not taken in; ``max_chars <= 0`` is no bound on the text.

    Thread-safe as ``TombstoneCache`` is: the registry and the statements it
    sends are guarded by one lock, taken after the engine's own and before
    the ``TombstoneCache``'s, never the other way round.
    """

    def __init__(
            self,
            capacity: int,
            ttl_seconds: int = 0,
            max_chars: int = 0,
            *,
            time_fn: Callable[[], float] = time.monotonic,
    ):
        self.capacity = capacity
        self.ttl_seconds = ttl_seconds
        self.max_chars = max_chars
        self._time = time_fn
        self._lock = threading.Lock()
        self._by_name: Dict[str, _KeptView] = {}
        self._by_body: Dict[str, _KeptView] = {}
        self._tick = 0

    @property
    def enabled(self) -> bool:
        return self.capacity > 0

    def holds(self, name: Optional[str]) -> bool:
        """True when *name* is a view kept here (and not one that failed)."""
        if not self.enabled or not name:
            return False
        with self._lock:
            entry = self._by_name.get(name)
            return entry is not None and not entry.broken

    def has_name(self, name: Optional[str]) -> bool:
        """True when a view called *name* is on the connection because of this
        registry: kept, or failed and still read through.

        Nothing may be created under such a name.  ``CREATE OR REPLACE VIEW``
        would put another SELECT under a name that a later query is handed
        for the first one, and under a query that is reading through it now.
        """
        if not name:
            return False
        with self._lock:
            return name in self._by_name

    def acquire(self, con: duckdb.DuckDBPyConnection, body: str) -> Optional[str]:
        """The name of the kept view created with exactly *body*, for one more
        query to read through, or ``None`` when there is none.

        Every ``acquire`` that returns a name is answered by one ``release``.
        """
        if not self.enabled or not body:
            return None
        with self._lock:
            entry = self._by_body.get(body)
            if entry is None:
                self._sweep_locked(con)
                return None
            self._touch_locked(entry)
            entry.ref_count += 1
            self._sweep_locked(con)
            return entry.name

    def keep(
            self,
            con: duckdb.DuckDBPyConnection,
            name: str,
            body: str,
            *,
            table_id: Optional[str] = None,
            version: Any = None,
            source: Optional[str] = None,
            tombstones: Optional["TombstoneCache"] = None,
            dv_key: Optional[str] = None,
            dv_path: Any = None,
    ) -> bool:
        """Take the view *name*, just created with *body*, into keeping, read
        through by the query that created it.

        Returns False when it is not kept; the caller then drops it with its
        query as it always did.  True is answered by one ``release``.

        *source* is the kept view *name* is made over; its table and version
        are then that view's.  *dv_key* (with *tombstones* and *dv_path*) is
        the deletion-vector table the view anti-joins: it is held in
        *tombstones* until the view is dropped.
        """
        if not self.enabled or not name or not body:
            return False
        if 0 < self.max_chars < len(body):
            # Too long to be held by itself.  Taken in, it would push every
            # other idle view out before its own turn came.
            return False
        with self._lock:
            if name in self._by_name or body in self._by_body:
                return False
            if source is not None:
                under = self._by_name.get(source)
                if under is None or under.broken:
                    return False
                table_id, version = under.table_id, under.version
            if not table_id:
                return False
            pin = None
            if dv_key:
                if tombstones is None:
                    return False
                try:
                    held = tombstones.acquire(con, dv_key, dv_path)
                except Exception:
                    return False
                if not held:
                    return False
                pin = (tombstones, dv_key)
            entry = _KeptView(
                name=name, body=body, table_id=table_id, version=version,
                source=source, pin=pin, ref_count=1,
            )
            # The views of another snapshot of this table, before this one is
            # entered: what they hold is not held twice.
            for other in list(self._by_name.values()):
                if (other.table_id == table_id and other.version != version
                        and other.name in self._by_name):
                    self._drop_locked(con, other)
            self._by_name[name] = entry
            self._by_body[body] = entry
            self._touch_locked(entry)
            self._sweep_locked(con)
            return True

    def release(
            self,
            con: duckdb.DuckDBPyConnection,
            name: Optional[str],
            broken: bool = False,
    ) -> bool:
        """One query has finished reading through *name*.

        With *broken* the query failed: the view is found by no later query
        and is dropped once nothing reads through it.  Returns False when
        *name* is not a view kept here.
        """
        if not name:
            return False
        with self._lock:
            entry = self._by_name.get(name)
            if entry is None:
                return False
            entry.ref_count = max(0, entry.ref_count - 1)
            if broken:
                self._forget_body_locked(entry)
                entry.broken = True
            else:
                # Idle from now: a read that took longer than the idle time
                # leaves a view that was in use until this moment.
                self._touch_locked(entry)
            self._sweep_locked(con)
            return True

    def _touch_locked(self, entry: _KeptView) -> None:
        self._tick += 1
        entry.last_used = self._tick
        now = self._time()
        entry.expires_at = now if self.ttl_seconds <= 0 else now + self.ttl_seconds

    def _forget_body_locked(self, entry: _KeptView) -> None:
        if self._by_body.get(entry.body) is entry:
            del self._by_body[entry.body]

    def _in_use_locked(self, entry: _KeptView) -> bool:
        """True when a query reads through *entry* or through a view over it."""
        if entry.ref_count > 0:
            return True
        return any(e.source == entry.name and self._in_use_locked(e)
                   for e in self._by_name.values())

    def _drop_locked(self, con: duckdb.DuckDBPyConnection, entry: _KeptView) -> bool:
        """Drop *entry* and the views made over it; False while one is read."""
        if self._in_use_locked(entry):
            return False
        for over in [e for e in self._by_name.values() if e.source == entry.name]:
            self._drop_locked(con, over)
        try:
            con.execute(f"DROP VIEW IF EXISTS {entry.name};")
        except Exception:
            pass
        self._by_name.pop(entry.name, None)
        self._forget_body_locked(entry)
        if entry.pin is not None:
            tombstones, dv_key = entry.pin
            try:
                tombstones.release(con, dv_key)
            except Exception:
                pass
        return True

    def _sweep_locked(self, con: duckdb.DuckDBPyConnection) -> None:
        """Drop what is no longer to be kept; never a view a query reads
        through.

          1. A view whose query failed.
          2. A view that has not been taken for ``ttl_seconds``.
          3. Beyond ``capacity`` views, or ``max_chars`` of SELECT text, the
             least recently used.
        """
        now = self._time()
        for e in list(self._by_name.values()):
            if e.name in self._by_name and (e.broken or now >= e.expires_at):
                self._drop_locked(con, e)

        def over() -> bool:
            if len(self._by_name) > self.capacity:
                return True
            return self.max_chars > 0 and sum(
                len(e.body) for e in self._by_name.values()) > self.max_chars

        if not over():
            return
        for e in sorted(self._by_name.values(), key=lambda e: e.last_used):
            if not over():
                break
            if e.name in self._by_name:
                self._drop_locked(con, e)

    def clear_registry(self) -> None:
        """Forget every view *without* dropping any.

        Called when the connection has been closed or replaced: its views
        went with it.  A deletion-vector table held for a view went with it
        too, and its ``TombstoneCache`` is told to forget in the same breath
        (``DuckDBEngine._reset_connection``).
        """
        with self._lock:
            self._by_name.clear()
            self._by_body.clear()

    def snapshot(self) -> List[Dict]:
        """Diagnostics: a copy of what is held."""
        with self._lock:
            return [
                {
                    "name": e.name,
                    "table_id": e.table_id,
                    "version": e.version,
                    "source": e.source,
                    "dv_key": e.pin[1] if e.pin else None,
                    "ref_count": e.ref_count,
                    "last_used": e.last_used,
                    "expires_at": e.expires_at,
                    "broken": e.broken,
                    "body_chars": len(e.body),
                }
                for e in self._by_name.values()
            ]


# (ParquetMetadataCache removed: was write-only dead weight.
#  DuckDB's built-in enable_http_metadata_cache on the persistent connection
#  already handles parquet footer caching at the connection level.
#  The external file cache (enable_external_file_cache) is now configured
#  inside configure_httpfs_and_s3, after LOAD httpfs, where the setting
#  actually exists.)

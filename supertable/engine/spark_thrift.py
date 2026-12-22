# supertable/engine/spark_thrift.py

from __future__ import annotations

import hashlib
import json
import logging
import os
import socket
import threading
import time
import uuid
from typing import Dict, List, Optional

import polars as pl
import pyarrow as pa
import sqlglot
from sqlglot import exp

from supertable.config.defaults import logger
from supertable.config.settings import settings
from supertable.query_plan_manager import QueryPlanManager
from supertable.utils.sql_parser import SQLParser
from supertable.data_classes import Reflection, RbacViewDef, has_row_filter_or_exclusions
from supertable.redis_catalog import RedisCatalog
from supertable.utils.diagnostic_redaction import redact_data, redact_text

from supertable.engine.engine_common import (
    quote_if_needed,
    # Kept under this name for whoever imports it from here; Spark's own
    # statement is written by write_query_for_transpiling.
    rewrite_query_with_hashed_tables,  # noqa: F401
    write_query_for_transpiling,
    planned_readings_of,
    row_cap_of,
    escape_parquet_path,
)

from urllib.parse import urlparse, unquote

# Suppress verbose INFO logging from PyHive and Thrift libraries.
# PyHive logs every SQL statement (CREATE VIEW, DROP VIEW, SET, etc.)
# at INFO level, which floods the application log.
for _lib in ("pyhive", "pyhive.hive", "TCLIService", "thrift", "thrift_sasl"):
    logging.getLogger(_lib).setLevel(logging.WARNING)


# =========================================================
# Timeout defaults (seconds) — overridable via env vars
# =========================================================

def _spark_timeout_seconds() -> int:
    """Overall timeout for a Spark Thrift query once its session is open:
    setup, views, EXPLAIN and the statement itself, until the statement has
    run and its result's metadata has been read.

    A result returned as a SparkStreamHandle is fetched outside it, at the
    consumer's pace, and each batch the handle fetches is bounded by the
    statement timeout instead. ``execute()`` called without a batch size
    fetches inside it.

    Default: 300 s (5 min).  Override with SUPERTABLE_SPARK_QUERY_TIMEOUT.
    """
    try:
        return settings.SUPERTABLE_SPARK_QUERY_TIMEOUT
    except (ValueError, TypeError):
        return 300


def _spark_statement_timeout_seconds() -> int:
    """Per-call timeout for the heavyweight Thrift calls.

    Default: 120 s (2 min).  Override with SUPERTABLE_SPARK_STATEMENT_TIMEOUT.
    Applies to the EXPLAIN and the user statement, each on its own, and to
    each batch a SparkStreamHandle fetches. Views and SETs rely on the overall
    query timeout.
    """
    try:
        return settings.SUPERTABLE_SPARK_STATEMENT_TIMEOUT
    except (ValueError, TypeError):
        return 120


def _to_s3a_path(file_path: str) -> str:
    """Convert a file path to an s3a:// path suitable for Spark.

    Handles three cases:
      1. s3://bucket/key          → s3a://bucket/key
      2. http(s)://endpoint/bucket/key?presign_params → s3a://bucket/key
      3. s3a://… or local path    → returned as-is
    """
    if file_path.startswith("s3://"):
        return "s3a://" + file_path[5:]

    if file_path.startswith("s3a://"):
        return file_path

    if file_path.startswith("http://") or file_path.startswith("https://"):
        parsed = urlparse(file_path)
        # path is /bucket/key — strip the leading slash, split into bucket + key.
        # urlparse leaves percent-escapes intact, and boto3 presigning encodes
        # the key (Hive partition dirs like ``year=2006`` become ``year%3D2006``).
        # Spark's S3A client expects the *raw* object key and re-encodes itself,
        # so we must decode here — otherwise Ceph RGW, which matches keys
        # literally, 404s on the ``%3D`` form. The presign query string is
        # dropped on purpose: Spark authenticates with its own fs.s3a.* creds.
        path = unquote(parsed.path).lstrip("/")
        if "/" in path:
            return f"s3a://{path}"
        # Degenerate case: only bucket, no key — return as-is
        return file_path

    return file_path


def _resolve_spark_file(storage, file_path: str) -> str:
    """Resolve one snapshot file path to the form Spark should scan.

    ``sup.files`` are resolved once by the estimator using the *DuckDB* presign
    setting (``SUPERTABLE_DUCKDB_PRESIGNED``) and shared by every engine, so
    Spark re-resolves here to make its access method depend solely on
    ``SUPERTABLE_SPARK_PRESIGNED``:

      * default (False) → a direct ``s3a://bucket/key`` path that Spark reads
        with its own ``fs.s3a.*`` credentials (``_to_s3a_path`` already
        normalises ``s3://``, presigned ``http(s)://`` and ``s3a://`` inputs);
      * opt-in (True)   → a freshly minted presigned ``http(s)://`` URL, so
        Spark works even when the cluster has no object-store credentials — and
        regardless of whether ``sup.files`` were presigned for DuckDB.

    Presigning is best-effort: a missing ``presign``, a local path, or an
    unparseable key falls back to the s3a form.
    """
    s3a = _to_s3a_path(file_path)
    if not settings.SUPERTABLE_SPARK_PRESIGNED or not s3a.startswith("s3a://"):
        return s3a

    presign_fn = getattr(storage, "presign", None)
    if not callable(presign_fn):
        return s3a

    # s3a://bucket/full_key → object key.  storage.presign() re-applies
    # base_prefix (like read_bytes), so strip it here — mirroring
    # _read_parquet_schema — to avoid doubling it.
    full_key = s3a[len("s3a://"):].partition("/")[2]
    if not full_key:
        return s3a
    base = (getattr(storage, "base_prefix", "") or "").strip("/")
    rel_key = (
        full_key[len(base) + 1:]
        if base and full_key.startswith(base + "/")
        else full_key
    )
    try:
        url = presign_fn(rel_key)
        if isinstance(url, str) and url:
            return url
    except Exception as e:  # pragma: no cover - defensive
        logger.debug(f"[spark.thrift] presign failed for {rel_key!r}; using s3a: {redact_text(e)}")
    return s3a


# =========================================================
# Spark SQL helpers
# =========================================================

def _spark_identifier(name: str) -> str:
    """Quote one complete Spark identifier, including every embedded backtick."""
    return "`" + str(name).replace("`", "``") + "`"


def _spark_table_name(super_name: str, simple_name: str, version: int) -> str:
    """Generate a deterministic Spark temp table name.

    The two names are hashed as a list, each one whole: joined with ``_``,
    ``sales`` + ``eu_orders`` and ``sales_eu`` + ``orders`` were one text, and
    a query of both read one of the two tables under both names.
    """
    key = json.dumps([str(super_name), str(simple_name)],
                     ensure_ascii=False, separators=(",", ":"))
    digest = hashlib.sha1(key.encode("utf-8")).hexdigest()[:12]
    return f"spark_{digest}_v{version}"



def _to_spark_predicate(clause: str) -> str:
    """Re-render a DuckDB-dialect predicate for Spark.

    RBAC and share filters are built once, dialect-neutrally in intent but
    DuckDB-quoted in fact: FilterBuilder emits `"region" = 'EU'`. DuckDB reads
    the double quotes as an IDENTIFIER. Spark reads them as a STRING LITERAL,
    so that predicate becomes the comparison `'region' = 'EU'` — constant
    false. The filter therefore matched nothing, and its negation matched
    EVERYTHING: a row filter that removed the restriction instead of applying
    it. Confirmed against sqlglot's two dialects, which parse the same text as
    Column and Literal respectively.

    Transpiled rather than string-substituted, so every other dialect
    difference is handled too and a predicate that is not valid SQL is caught
    here instead of becoming a silently wrong view. A clause that cannot be
    parsed RAISES: dropping it would serve the full table, which is the exact
    failure this exists to prevent.
    """
    text = (clause or "").strip()
    if not text:
        return ""
    try:
        return sqlglot.parse_one(text, read="duckdb").sql(
            dialect="spark", comments=False)
    except sqlglot.errors.ParseError as e:
        # Narrow on purpose: a NameError or a typo here would otherwise be
        # reported as "bad filter", which sends the reader hunting the wrong
        # thing. Only a genuine parse failure is a filter problem.
        raise ValueError(
            f"cannot render row filter for Spark, refusing to serve unfiltered "
            f"rows: {text!r}: {e}"
        ) from e


def _spark_glob_pattern(files: List[str]) -> Optional[str]:
    """One exact-file Hadoop glob for paths that contain no glob metacharacters.

    The scheme and shared directory stay outside the brace expression; putting
    complete URLs inside braces makes Hadoop reject the URI before globbing.
    """
    if any(any(char in path for char in "*?{}[],\\") for path in files):
        return None
    common = os.path.commonprefix(files)
    prefix = common[:common.rfind("/") + 1]
    if not prefix:
        return None
    relative = [path[len(prefix):] for path in files]
    if any(not part for part in relative):
        return None
    return prefix + "{" + ",".join(relative) + "}"


def _spark_create_parquet_view(cursor, table_name: str, files: List[str]) -> List[str]:
    """Register parquet files as a Spark temp view via Thrift.

    For a single file, uses ``USING parquet OPTIONS (path ...)`` directly.
    For multiple files, batches them: each batch creates individual temp
    views via ``USING parquet OPTIONS``, unions them into a batch view.
    Finally all batch views are unioned into the target view.

    **Important**: intermediate views (part views and batch views) are NOT
    dropped here.  In Spark SQL, ``CREATE VIEW X AS SELECT * FROM Y`` stores
    a lazy reference to Y — dropping Y invalidates X.  Intermediate views
    must stay alive until the final query completes.

    Returns a list of all intermediate view names created, so the caller
    can drop them during cleanup.
    """
    intermediate_views: List[str] = []

    if len(files) == 1:
        sql = (
            f"CREATE OR REPLACE TEMPORARY VIEW {table_name} "
            f"USING parquet "
            f"OPTIONS (path '{escape_parquet_path(files[0])}')"
        )
        cursor.execute(sql)
        return intermediate_views

    if os.environ.get("SUPERTABLE_SPARK_GLOB_VIEW", "").lower() in ("1", "true", "yes"):
        pattern = _spark_glob_pattern(files)
        if pattern is not None:
            # One exact-file relation replaces the per-file views and unions.
            # Opt-in because the legacy path explicitly unions files with
            # different/missing columns; a glob is only for a compatible layout.
            cursor.execute(
                f"CREATE OR REPLACE TEMPORARY VIEW {table_name} "
                f"USING parquet OPTIONS (path '{escape_parquet_path(pattern)}')"
            )
            return intermediate_views

    batch_size = settings.SUPERTABLE_SPARK_BATCH_SIZE
    batches = [files[i:i + batch_size] for i in range(0, len(files), batch_size)]

    # Discover every physical schema before writing any union. Each file is
    # then projected onto the same logical names and order; only that explicit
    # projection is unioned by position. This works on Spark versions that do
    # not support UNION ALL BY NAME and fills missing columns with typed NULLs.
    batch_parts: List[List[str]] = []
    batch_schemas: List[List[Dict[str, str]]] = []
    logical_types: Dict[str, str] = {}
    for batch_idx, batch in enumerate(batches):
        part_views: List[str] = []
        schemas: List[Dict[str, str]] = []
        for file_idx, f in enumerate(batch):
            part_name = f"__{table_name}_b{batch_idx}p{file_idx}__"
            cursor.execute(
                f"CREATE OR REPLACE TEMPORARY VIEW {part_name} "
                f"USING parquet "
                f"OPTIONS (path '{escape_parquet_path(f)}')"
            )
            part_views.append(part_name)
            intermediate_views.append(part_name)

            cursor.execute(f"DESCRIBE {part_name}")
            schema: Dict[str, str] = {}
            for row in cursor.fetchall():
                if not row:
                    continue
                name = str(row[0])
                if not name or name.startswith("#"):
                    continue
                kind = str(row[1]).strip() if len(row) > 1 and row[1] is not None else ""
                if not kind:
                    raise RuntimeError(f"Spark described {name!r} without a type")
                schema[name] = kind
                logical_types.setdefault(name, kind)
            schemas.append(schema)
        batch_parts.append(part_views)
        batch_schemas.append(schemas)

    if not logical_types:
        raise RuntimeError(f"Spark described no columns for {table_name}")

    all_batch_views: List[str] = []
    for batch_idx, (part_views, schemas) in enumerate(zip(batch_parts, batch_schemas)):
        projections = []
        for part_name, schema in zip(part_views, schemas):
            select_parts = []
            for name, kind in logical_types.items():
                quoted = _spark_identifier(name)
                expression = (
                    f"{part_name}.{quoted}" if name in schema
                    else f"CAST(NULL AS {kind})"
                )
                select_parts.append(f"{expression} AS {quoted}")
            projections.append(f"SELECT {', '.join(select_parts)} FROM {part_name}")

        batch_view = f"__{table_name}_batch{batch_idx}__"
        union_sql = " UNION ALL ".join(projections)
        cursor.execute(
            f"CREATE OR REPLACE TEMPORARY VIEW {batch_view} AS {union_sql}"
        )
        all_batch_views.append(batch_view)
        intermediate_views.append(batch_view)

    # Every batch now has exactly the same logical columns in the same order.
    if len(all_batch_views) == 1:
        union_sql = f"SELECT * FROM {all_batch_views[0]}"
    else:
        union_sql = " UNION ALL ".join(f"SELECT * FROM {v}" for v in all_batch_views)

    cursor.execute(
        f"CREATE OR REPLACE TEMPORARY VIEW {table_name} AS {union_sql}"
    )

    # Do NOT drop batch views — the target view references them lazily.
    # Return them so the caller drops them after the query completes.
    return intermediate_views


def _spark_create_rbac_view(
        cursor,
        base_table_name: str,
        view_name: str,
        rbac_view_def: RbacViewDef,
) -> None:
    """Create an RBAC-filtered view on top of a Spark table."""
    if rbac_view_def.allowed_columns == ["*"]:
        select_cols = "*"
    else:
        select_cols = ", ".join(
            _spark_identifier(c) for c in rbac_view_def.allowed_columns
        )

    where_sql = ""
    if rbac_view_def.where_clause:
        where_sql = f" WHERE {_to_spark_predicate(rbac_view_def.where_clause)}"

    sql = (
        f"CREATE OR REPLACE TEMPORARY VIEW {view_name} AS "
        f"SELECT {select_cols} FROM {base_table_name}{where_sql}"
    )
    cursor.execute(sql)


_SPARK_SYSTEM_COLS = ("__rowid__", "__timestamp__")


def _spark_create_tombstone_view(
        cursor,
        source_table: str,
        view_name: str,
        tombstone_def,
        storage=None,
) -> None:
    """Create a view that hides system columns and drops tombstoned rows.

    Spark has no ``EXCLUDE`` syntax, so the source schema is introspected via
    ``DESCRIBE`` and an explicit column list is built that omits the system
    columns (``__rowid__`` / ``__timestamp__``).  When the table has a
    deletion-vector (``tombstone_def.tombstone_path``), rows whose
    ``__rowid__`` appears in the vector parquet are removed with a
    LEFT ANTI JOIN before the columns are projected away.

    Created on top of the reflection table (before RBAC), so the anti-join
    still has ``__rowid__`` and RBAC never sees the system columns.
    """
    try:
        cursor.execute(f"DESCRIBE {source_table}")
        src_cols = [row[0] for row in cursor.fetchall()]
    except Exception as e:
        # FAIL, do not guess. Swallowing this set src_cols = [], which then
        # made has_rowid False and skipped the deletion-vector anti-join
        # below entirely — deleted rows came back — while also falling back to
        # src.* and leaking the system columns. Two controls lost to one
        # swallowed error.
        raise RuntimeError(
            f"cannot describe {source_table}, so the deletion vector cannot be "
            f"applied: {e}"
        ) from e

    user_cols = [c for c in src_cols if c not in _SPARK_SYSTEM_COLS]
    if user_cols:
        select_cols = ", ".join(f"src.{_spark_identifier(c)}" for c in user_cols)
    else:
        # Can't introspect — fall back to SELECT * (system columns may leak).
        select_cols = "src.*"

    tomb_path = getattr(tombstone_def, "tombstone_path", None) if tombstone_def else None
    has_rowid = "__rowid__" in src_cols

    # A reflection without __rowid__ is read without the vector, and that is
    # the whole answer: it holds no row the vector names.  The reflection is
    # the query's files unioned by position and named by the first
    # (``_spark_create_parquet_view``), so it lacks the column when its files
    # were written before row ids existed, and the writer makes a pair of the
    # vector only from a row it reads with its row id (a file without the
    # column is passed over by ``identify_deleted_rowids`` and
    # ``identify_all_rowids``).  DuckDB reads such files the same way
    # (``source_has_no_rowid``).
    if tomb_path and has_rowid:
        # Resolve the deletion-vector pointer the same way as the data files
        # (see the data-file loop in the executor) so Spark reads it through the
        # same access method — direct s3a:// by default, presigned when
        # SUPERTABLE_SPARK_PRESIGNED is on — instead of a bare key or a
        # DuckDB-shaped presigned URL.
        # The vector is a LIST of parts (a legacy pointer is one string).
        # Spark's ``parquet.`path`` `` syntax takes a SINGLE path, so the parts
        # are UNION ALL-ed before the DISTINCT.  Every part must appear —
        # dropping one resurrects exactly the rows it recorded.
        _parts = ([tomb_path] if isinstance(tomb_path, str)
                  else [x for x in (tomb_path or []) if x])
        _union = " UNION ALL ".join(
            "SELECT `__rowid__` FROM parquet.`"
            + _resolve_spark_file(storage, x).replace("`", "``") + "`"
            for x in _parts
        )
        sql = (
            f"CREATE OR REPLACE TEMPORARY VIEW {view_name} AS "
            f"SELECT {select_cols} FROM {source_table} AS src "
            f"LEFT ANTI JOIN (SELECT DISTINCT `__rowid__` FROM ({_union})) AS __dv__ "
            f"ON src.`__rowid__` = __dv__.`__rowid__`"
        )
    else:
        sql = (
            f"CREATE OR REPLACE TEMPORARY VIEW {view_name} AS "
            f"SELECT {select_cols} FROM {source_table} AS src"
        )
    cursor.execute(sql)


# ---------------------------------------------------------------------------
# Timestamp-cast wrapper: detect timestamp columns by PARQUET logical type
# ---------------------------------------------------------------------------
#
# When ``spark.sql.legacy.parquet.nanosAsLong=true`` Spark reads a
# TIMESTAMP(NANOS) parquet column as BIGINT (epoch nanoseconds) instead of
# failing, so we wrap the view to convert those back to TIMESTAMP.  The columns
# to convert are found by their ACTUAL parquet logical type (read from the file
# footer), NEVER by name: an epoch-integer column merely *named* like a
# timestamp (``created_at`` holding epoch-ms, ``source_ts_ms``) is a plain INT64
# with no timestamp logical type, so it must stay BIGINT.  Casting it — as the
# old name heuristic did — both corrupts its value and breaks expressions like
# ``FROM_UNIXTIME(created_at / 1000.0)`` that need a number, not a TIMESTAMP.


def _read_parquet_schema(storage, original_path: str):
    """Read one parquet file's schema (footer only); return a ``pyarrow.Schema``.

    Returns ``None`` if the schema can't be read.  *original_path* is a snapshot
    file path (``sup.files`` — a local path, an ``s3://``/``s3a://`` URL, or a
    presigned ``http(s)://`` URL), NOT the s3a form handed to Spark.

      * Local file   → footer-only read straight from disk.
      * Object store → the bucket/key is recovered from the path (reusing
        :func:`_to_s3a_path`, which drops any presign query string and decodes
        percent-escapes) and the object is pulled through *storage*, which holds
        the endpoint/credentials.  The whole object is fetched (the storage
        abstraction exposes no range read), but only once per table.
    """
    if not original_path:
        raise RuntimeError("A Parquet footer is required to establish timestamp types")
    try:
        import pyarrow as pa
        import pyarrow.parquet as pq
    except Exception as error:
        raise RuntimeError("Parquet footer support is unavailable") from error

    s3a = _to_s3a_path(original_path)
    if not s3a.startswith("s3a://"):
        # Local filesystem path: pyarrow reads only the footer from the path.
        try:
            return pq.read_schema(original_path)
        except Exception as error:
            raise RuntimeError("Could not read the local Parquet footer") from error

    if storage is None:
        raise RuntimeError("Object-store footer reads require storage")
    # s3a://bucket/full_key  →  bucket + object key (key already includes any
    # base_prefix).  ``storage.read_bytes`` re-applies base_prefix and uses its
    # own bucket, so strip base_prefix from the key here to avoid doubling it.
    rest = s3a[len("s3a://"):]
    _bucket, _, full_key = rest.partition("/")
    if not full_key:
        raise RuntimeError("The object-store footer path has no key")
    base = (getattr(storage, "base_prefix", "") or "").strip("/")
    rel_key = full_key
    if base and full_key.startswith(base + "/"):
        rel_key = full_key[len(base) + 1:]
    try:
        data = storage.read_bytes(rel_key)
        return pq.read_schema(pa.BufferReader(data))
    except Exception as error:
        raise RuntimeError("Could not read the object-store Parquet footer") from error


def _parquet_timestamp_units(storage, original_path: str) -> Optional[Dict[str, str]]:
    """Map ``column -> parquet timestamp unit`` ('s'/'ms'/'us'/'ns') for every
    column whose PARQUET logical type is a timestamp.

    Returns ``None`` when the footer can't be read — the caller then casts only
    ``__timestamp__`` (never the name heuristic).
    """
    schema = _read_parquet_schema(storage, original_path)
    if schema is None:
        raise RuntimeError("Parquet footer metadata is unavailable")
    try:
        import pyarrow.types as patypes
        units: Dict[str, str] = {}
        for i in range(len(schema)):
            field = schema.field(i)
            if patypes.is_timestamp(field.type):
                units[field.name] = getattr(field.type, "unit", "us") or "us"
        return units
    except Exception as error:
        raise RuntimeError("Could not interpret Parquet timestamp footer metadata") from error


def _ts_to_timestamp_expr(col_name: str, unit: str) -> str:
    """Spark expression reinterpreting a BIGINT epoch column as TIMESTAMP.

    Uses the explicit ``timestamp_seconds/millis/micros`` builtins rather than
    ``CAST(x AS TIMESTAMP)``: the cast's numeric→timestamp behaviour is both
    seconds-based AND gated behind ``spark.sql.legacy.allowCastNumericToTimestamp``
    in Spark 3.x, whereas the builtins are always enabled and unambiguous about
    the source unit.  Nanoseconds have no Spark timestamp type, so they are
    reduced to microseconds with integer division (``DIV 1000``) first.
    """
    q = _spark_identifier(col_name)
    if unit == "s":
        expr = f"timestamp_seconds({q})"
    elif unit == "ms":
        expr = f"timestamp_millis({q})"
    elif unit == "us":
        expr = f"timestamp_micros({q})"
    else:  # 'ns' or unknown: nanoseconds is the only unit Spark surfaces as BIGINT
        expr = f"timestamp_micros({q} DIV 1000)"
    return f"{expr} AS {q}"


def _build_tscast_select(desc_rows, ts_units: Optional[Dict[str, str]]):
    """Build the projection for the timestamp-cast wrapper view.

    *desc_rows* is Spark ``DESCRIBE`` output (rows whose first two items are the
    column name and Spark type).  *ts_units* maps each genuine parquet-timestamp
    column to its unit, or is ``None`` when the footer couldn't be read.

    A column is converted back to TIMESTAMP iff Spark surfaces it as BIGINT AND
    it is a genuine parquet timestamp (under ``nanosAsLong`` only NANOS columns
    appear as BIGINT); every other column passes through untouched.  When
    *ts_units* is ``None`` the only column treated as a timestamp is the system
    column ``__timestamp__`` (assumed nanoseconds — a non-nanos timestamp would
    already read as TIMESTAMP, not BIGINT), never the name heuristic, so
    epoch-integer columns are always left as BIGINT.

    Returns ``(select_parts, cast_cols)``.
    """
    if ts_units is None:
        raise RuntimeError("Spark timestamp metadata is unavailable; refusing to guess")
    select_parts: List[str] = []
    cast_cols: List[str] = []
    for row in desc_rows or []:
        if not row:
            continue
        col_name = str(row[0])
        if not col_name or col_name.startswith("#"):
            # Skip blank / partition-metadata rows Spark DESCRIBE may append.
            continue
        col_type = (
            str(row[1]).strip().upper()
            if len(row) > 1 and row[1] is not None else ""
        )
        if col_type == "BIGINT" and col_name in ts_units:
            select_parts.append(_ts_to_timestamp_expr(col_name, ts_units[col_name]))
            cast_cols.append(col_name)
        else:
            select_parts.append(_spark_identifier(col_name))
    return select_parts, cast_cols


def _spark_rewrite_query(
        original_sql: str,
        alias_to_table: Dict[str, str],
        readings=None,
        row_cap: Optional[int] = None,
) -> str:
    """Rewrite table references and write the query out in Spark's dialect.

    Two-step process:
    1. Delegate to ``write_query_for_transpiling`` to replace table
       references with physical hashed names, in SQLGlot's writing of the
       DuckDB reading.  (DuckDB itself is sent its own reading of a query,
       see ``rewrite_query_with_hashed_tables``; nothing but SQLGlot writes
       Spark's dialect, so Spark is still sent SQLGlot's.)
    2. Write the result — DuckDB-dialect SQL — out as Spark SQL via sqlglot.
       This converts identifier quoting from double-quotes (``"col"``) to
       backticks (`` `col` ``), escapes a backslash in a string the way Spark
       reads one, and adapts other syntax differences (e.g. INTERVAL
       literals, type names).

    Spark only ever receives what step 2 writes. There used to be a fallback
    for when it failed: swap the quote characters in the text and send that.
    DuckDB-dialect text is not Spark text — Spark reads ``\\'`` as a quote
    inside a string where DuckDB reads the string's end — so the fallback
    handed Spark a query that neither grammar's reading of it had judged. A
    query that cannot be written for Spark now RAISES.

    No comments are written: see ``write_query_for_transpiling``.

    *readings* is ``SQLParser.table_readings()``: the key each table of the
    query is replaced under.  *row_cap* holds the statement to that many rows.
    """
    rewritten = write_query_for_transpiling(
        original_sql, alias_to_table, readings=readings, row_cap=row_cap)

    try:
        # Parse as DuckDB (which uses double-quote identifiers),
        # generate as Spark (which uses backtick identifiers).
        transpiled = sqlglot.transpile(
            rewritten,
            read="duckdb",
            write="spark",
            pretty=False,
            comments=False,
        )
    except Exception as e:
        raise ValueError(f"could not write the query for Spark: {e}") from e

    if len(transpiled) != 1 or not transpiled[0]:
        raise ValueError(
            "could not write the query for Spark: expected one statement, "
            f"got {len(transpiled)}"
        )
    return transpiled[0]


# =========================================================
# S3/MinIO configuration for Spark
# =========================================================

def _configure_spark_s3(cursor, cluster: Optional[Dict] = None) -> None:
    """Set S3/MinIO configuration on the Spark Thrift session.

    If the cluster registration includes s3_endpoint, s3_access_key, or
    s3_secret_key, those values are SET on the session.

    **Important**: when the cluster dict does NOT include these keys, the
    function no longer falls back to host-side environment variables
    (e.g. ``STORAGE_ENDPOINT_URL``).  The Spark Thrift Server is typically
    launched with ``--conf spark.hadoop.fs.s3a.*`` set to Docker-internal
    addresses (e.g. ``http://minio:9000``).  Overriding them with the
    host-side ``localhost:9000`` breaks S3 access from within the container.

    To explicitly override S3 settings, include them in the cluster
    registration dict (``s3_endpoint``, ``s3_access_key``, ``s3_secret_key``,
    ``s3_region``).
    """
    _cluster = cluster or {}

    # Only SET values that are explicitly provided in the cluster config.
    # Falling back to host env vars (STORAGE_ENDPOINT_URL etc.) is wrong
    # because those point to localhost which is unreachable from Docker.
    settings = []

    endpoint = _cluster.get("s3_endpoint")
    if endpoint:
        settings.append(("spark.hadoop.fs.s3a.endpoint", endpoint))

    access_key = _cluster.get("s3_access_key")
    if access_key:
        settings.append(("spark.hadoop.fs.s3a.access.key", access_key))

    secret_key = _cluster.get("s3_secret_key")
    if secret_key:
        settings.append(("spark.hadoop.fs.s3a.secret.key", secret_key))

    session_token = _cluster.get("s3_session_token")
    if session_token:
        settings.append(("spark.hadoop.fs.s3a.session.token", session_token))

    region = _cluster.get("s3_region")
    if region:
        settings.append(("spark.hadoop.fs.s3a.endpoint.region", region))

    use_ssl = _cluster.get("s3_use_ssl")
    if use_ssl is not None:
        settings.append(("spark.hadoop.fs.s3a.connection.ssl.enabled", str(use_ssl).lower()))

    path_style = _cluster.get("s3_path_style")
    if path_style is not None:
        settings.append(("spark.hadoop.fs.s3a.path.style.access", str(path_style).lower()))

    # Always ensure the S3A filesystem impl is set (harmless if already set).
    settings.append(("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem"))

    if not settings:
        logger.debug("[spark.thrift] no S3 overrides in cluster config; using spark-submit defaults")

    for key, value in settings:
        try:
            sql = f"SET {key}={value}"
            logger.debug("[spark.thrift] %s", redact_text(sql))
            cursor.execute(sql)
        except Exception as e:
            logger.debug("[spark.thrift] SET %s failed: %s", key, redact_text(e))


def _write_spark_plan(query_manager, spark_plan) -> None:
    """Persist only the redacted form of a Spark plan for diagnostics."""
    path = query_manager.query_plan_path
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(redact_data(spark_plan), fh, ensure_ascii=False)


def _thrift_socket(conn):
    """The thrift ``TSocket`` a PyHive connection talks through, or None.

    PyHive wraps it in thrift_sasl's TSaslClientTransport (auth NONE, LDAP,
    CUSTOM; attribute ``_trans``) or in thrift's TBufferedTransport (NOSASL;
    the name-mangled ``__trans``), and exposes neither.
    """
    transport = getattr(conn, "_transport", None)
    for attr in ("_trans", "_TBufferedTransport__trans"):
        inner = getattr(transport, attr, None)
        if inner is not None:
            return inner
    return None


def _shutdown_socket(tsocket) -> None:
    """Fail the Thrift call in flight on *tsocket*, and every later one, at once.

    This is how a call is stopped from another thread. PyHive's client has no
    lock and HiveServer2 answers one connection's requests in order, so an RPC
    sent from a second thread — a CancelOperation, or the CloseSession inside
    ``Connection.close()`` — waits behind the call in flight while both threads
    read the one socket: they hang, or each takes the other's reply. Closing
    the descriptor does not wake a blocked ``recv``; ``shutdown`` does. The
    server closes the session, with its operation and temp views, when it sees
    the connection go.
    """
    sock = getattr(tsocket, "handle", None)
    if sock is None:
        return
    try:
        sock.shutdown(socket.SHUT_RDWR)
    except OSError:
        pass


def _close_socket(tsocket) -> None:
    """Close *tsocket*. PyHive's ``close()`` skips it when its CloseSession
    fails, as it does on a socket that was shut down."""
    if tsocket is None:
        return
    try:
        tsocket.close()
    except Exception:
        pass


def _execute_with_stmt_timeout(
        cursor,
        sql: str,
        conn,
        stmt_timeout_s: int,
        timed_out_event: threading.Event,
        log_prefix: str = "",
) -> None:
    """Execute a single SQL statement with per-statement timeout enforcement.

    If the statement does not complete within *stmt_timeout_s* seconds the
    connection's socket is shut down, which fails the pending Thrift RPC at
    once (see ``_shutdown_socket``), and the overall *timed_out_event* is set
    so upstream code can detect the timeout.

    Use this for heavyweight operations (user query, EXPLAIN) that may
    hang.  Lightweight DDL (CREATE VIEW, SET) can rely on the overall
    query-level watchdog instead.
    """
    if timed_out_event.is_set():
        raise RuntimeError("Query already timed out")

    def _on_timeout():
        logger.error(
            f"{log_prefix}[spark.thrift] statement timeout after {stmt_timeout_s}s — "
            f"closing connection: {redact_text(sql[:120])}"
        )
        timed_out_event.set()
        _shutdown_socket(_thrift_socket(conn))

    timer = threading.Timer(stmt_timeout_s, _on_timeout)
    timer.daemon = True
    timer.start()
    try:
        cursor.execute(sql)
    finally:
        timer.cancel()


# =========================================================
# Snapshot-scoped session reuse
# =========================================================
#
# A temporary view belongs to its Thrift session.  Keeping that session is what
# makes the immutable file views reusable; a process-wide/global Spark view would
# leak another role's or organization's read into a different session.  The key
# below covers the complete cluster configuration, every table's version and
# ordered files, the stable deletion-vector identity, and every RBAC view rule.
# A changed snapshot or deletion vector therefore selects a different session.


class _SparkSession:
    __slots__ = ("connection", "cursor", "table_map", "query_map", "original_files", "views", "tables", "last_used")

    def __init__(self, connection, cursor):
        self.connection = connection
        self.cursor = cursor
        self.table_map = {}
        self.query_map = {}
        self.original_files = {}
        self.views = []
        self.tables = []
        self.last_used = time.monotonic_ns()


_SPARK_SESSIONS: Dict[tuple, List[_SparkSession]] = {}
_SPARK_SESSIONS_LOCK = threading.Lock()


def _spark_session_key(cluster, organization, reflection, parser):
    snapshots = []
    for sup in reflection.supers:
        snapshots.append((
            sup.super_name, sup.simple_name, sup.simple_version,
            # Presigned URLs rotate their signature for the same immutable
            # object.  Key by the object, never by its temporary signature.
            [_to_s3a_path(file) for file in (sup.files or [])],
        ))
    aliases = []
    for td in parser.get_table_tuples():
        aliases.append((td.alias, td.super_name, td.simple_name))
    vectors = []
    for alias, definition in (getattr(reflection, "tombstone_views", None) or {}).items():
        vectors.append((
            alias,
            getattr(definition, "cache_key", None),
            tuple(getattr(definition, "parts_key", None) or ()),
            # A legacy vector without a stable key must not be reused across
            # changing paths.  A keyed vector's parts are immutable.
            None if getattr(definition, "cache_key", None) else repr(getattr(definition, "tombstone_path", None)),
        ))
    policies = []
    for alias, definition in (getattr(reflection, "rbac_views", None) or {}).items():
        policies.append((
            alias,
            list(getattr(definition, "allowed_columns", None) or []),
            getattr(definition, "where_clause", ""),
            list(getattr(definition, "excluded_columns", None) or []),
        ))
    payload = {
        "cluster": cluster,
        "organization": organization,
        "snapshots": snapshots,
        "aliases": aliases,
        "vectors": vectors,
        "policies": policies,
    }
    # The group deliberately omits snapshot/vector versions: it identifies the
    # table(s), cluster, and access policy whose cached versions share one cap.
    group = {
        "cluster": cluster,
        "organization": organization,
        "tables": sorted({(name, simple) for name, simple, _version, _files in snapshots}),
        "aliases": aliases,
        "policies": policies,
    }
    state_digest = hashlib.sha256(json.dumps(payload, sort_keys=True, default=str).encode()).digest()
    group_digest = hashlib.sha256(json.dumps(group, sort_keys=True, default=str).encode()).digest()
    return state_digest, group_digest


def _take_spark_session(key):
    with _SPARK_SESSIONS_LOCK:
        idle = _SPARK_SESSIONS.get(key)
        if not idle:
            return None
        session = idle.pop()
        if not idle:
            # A failed/cancelled checked-out session is never offered back. Do
            # not retain its empty key forever, especially for unique snapshots.
            _SPARK_SESSIONS.pop(key, None)
        session.last_used = time.monotonic_ns()
        return session


def _close_spark_session(session):
    if session is None:
        return
    for obj in (session.cursor, session.connection):
        try:
            obj.close()
        except Exception:
            pass
    _close_socket(_thrift_socket(session.connection))


def _offer_spark_session(key, session):
    def evict_oldest(candidates):
        oldest = min(candidates, key=lambda candidate: candidate.last_used)
        _close_spark_session(oldest)
        for cached_key, sessions in list(_SPARK_SESSIONS.items()):
            if oldest in sessions:
                sessions.remove(oldest)
                if not sessions:
                    _SPARK_SESSIONS.pop(cached_key, None)
                return

    with _SPARK_SESSIONS_LOCK:
        session.last_used = time.monotonic_ns()
        _SPARK_SESSIONS.setdefault(key, []).append(session)
        # At most five idle versions of the same table/group.  A newer snapshot
        # does not delete the old one immediately, but the least-recently-used
        # idle version is closed once the cap is exceeded.
        same_group = [
            cached for cached_key, sessions in _SPARK_SESSIONS.items()
            if cached_key[1] == key[1] for cached in sessions
        ]
        while len(same_group) > int(os.environ.get("SUPERTABLE_SPARK_SESSION_VERSIONS_MAX", "5")):
            evict_oldest(same_group)
            same_group = [
                cached for cached_key, sessions in _SPARK_SESSIONS.items()
                if cached_key[1] == key[1] for cached in sessions
            ]
        # Also bound total idle memory across all tables and organizations.
        idle = [cached for sessions in _SPARK_SESSIONS.values() for cached in sessions]
        while len(idle) > int(os.environ.get("SUPERTABLE_SPARK_SESSION_CACHE_MAX", "64")):
            evict_oldest(idle)
            idle = [cached for sessions in _SPARK_SESSIONS.values() for cached in sessions]


# =========================================================
# SparkThrift executor
# =========================================================

class SparkThriftExecutor:
    """
    Executes SQL queries against a remote Spark Thrift Server.

    Connects via PyHive to a Spark SQL Thrift Server (HiveServer2 protocol).
    Tables are registered as temporary views from S3/MinIO parquet files.
    RBAC views are created per-query and dropped after execution.

    Cluster selection is automatic from Redis, or a specific cluster_id
    can be provided.
    """

    def __init__(self, storage: Optional[object] = None, organization: str = ""):
        self.storage = storage
        self.organization = organization
        self.catalog = RedisCatalog()

    def _get_connection(self, cluster: Dict) -> object:
        """Create a PyHive connection to the Thrift Server."""
        try:
            from pyhive import hive
        except ImportError as e:
            raise RuntimeError(
                "PyHive is required for SPARK engine. "
                "Install it with: pip install pyhive[hive]"
            ) from e

        host = cluster["thrift_host"]
        port = int(cluster.get("thrift_port", 10000))

        # Optional authentication
        auth = cluster.get("auth", "NONE")
        username = cluster.get("username")
        password = cluster.get("password")

        connect_kwargs = {
            "host": host,
            "port": port,
            "auth": auth,
        }
        if username:
            connect_kwargs["username"] = username
        if password:
            connect_kwargs["password"] = password

        # Socket timeout prevents the connection from hanging indefinitely
        # when the Thrift server is unreachable or overloaded.
        try:
            socket_timeout = settings.SUPERTABLE_SPARK_CONNECT_TIMEOUT
        except (ValueError, TypeError):
            socket_timeout = 30
        connect_kwargs["configuration"] = {
            "hive.server2.session.check.interval": str(socket_timeout * 1000),
        }

        logger.debug(f"[spark.thrift] connecting to {host}:{port} (auth={auth})")
        return hive.connect(**connect_kwargs)

    def thrift_available(self, job_bytes: int = 0) -> bool:
        """Validate a real Thrift round trip before AUTO selects Spark.

        This deliberately probes the server instead of trusting a Redis record.
        Any selection, connection, statement, or response failure is unavailable;
        the caller can then use DuckDB.  Forced Spark never depends on this probe.
        """
        conn = None
        cursor = None
        try:
            cluster = self._select_cluster(job_bytes)
            conn = self._get_connection(cluster)
            cursor = conn.cursor()
            _execute_with_stmt_timeout(
                cursor, "SELECT 1", conn, _spark_statement_timeout_seconds(),
                threading.Event(), "[spark.thrift.availability] ",
            )
            cursor.fetchall()
            return True
        except Exception as error:
            logger.warning(
                "[spark.thrift] Thrift is unavailable; AUTO will use DuckDB: "
                f"{redact_text(error)}"
            )
            return False
        finally:
            if cursor is not None:
                try:
                    cursor.close()
                except Exception:
                    pass
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass
                _close_socket(_thrift_socket(conn))

    def _select_cluster(self, job_bytes: int, force: bool = False) -> Dict:
        """Select the best cluster from Redis, or raise if none available."""
        cluster = self.catalog.select_spark_cluster(self.organization, job_bytes, force=force)
        if not cluster:
            raise RuntimeError(
                f"No active Spark cluster available for job size {job_bytes} bytes. "
                "Register a cluster via RedisCatalog.register_spark_cluster()."
            )
        logger.debug(
            f"[spark.thrift] selected cluster: {cluster.get('name', cluster['cluster_id'])} "
            f"(host={cluster['thrift_host']}:{cluster.get('thrift_port', 10000)})"
        )
        return cluster

    def execute(
            self,
            reflection: Reflection,
            parser: SQLParser,
            query_manager: QueryPlanManager,
            timer_capture,
            log_prefix: str = "",
            force: bool = False,
            stream_batch_rows: int = 0,
    ):
        """Execute against Spark. Returns a DataFrame, or a SparkStreamHandle
        when ``stream_batch_rows`` is set."""
        """
        Execute a query against a Spark Thrift Server.

        Flow:
        1. Select cluster from Redis based on job size
        2. Connect to Thrift Server
        3. Configure S3 credentials on the Spark session
        4. Register parquet files as temp views
        5. Create RBAC-filtered views if needed
        6. Rewrite and execute the user query
        7. Return a stream handle, or fetch results as a polars DataFrame
        8. Clean up temp views

        Once the session is open, everything up to the statement's completion
        is guarded by SUPERTABLE_SPARK_QUERY_TIMEOUT (default 300 s). If the
        timeout fires the connection's socket is shut down, which fails any
        pending Thrift RPC at once and raises a RuntimeError to the caller. A
        returned stream handle bounds each batch it fetches with
        SUPERTABLE_SPARK_STATEMENT_TIMEOUT.
        """
        if has_row_filter_or_exclusions(reflection):
            raise PermissionError("Use DuckDB for queries with row filters or column exclusions.")
        query_timeout = _spark_timeout_seconds()
        stmt_timeout = _spark_statement_timeout_seconds()

        # 1. Select cluster
        cluster = self._select_cluster(reflection.reflection_bytes, force=force)
        timer_capture("CONNECTING")

        conn = None
        cursor = None
        handed_to_stream = False
        created_views: List[str] = []
        created_tables: List[str] = []
        # Only a real table read is pooled.  Table-less statements keep the
        # original one-shot lifecycle (and are used by the low-level tests).
        session_key = (_spark_session_key(cluster, self.organization, reflection, parser)
                       if parser.get_table_tuples() else None)
        session = _take_spark_session(session_key) if session_key is not None else None
        base_table_map = {}
        base_query_map = {}
        base_original_files = {}
        base_views: List[str] = []
        base_tables: List[str] = []
        session_healthy = False
        session_released = False

        def _release_session(reuse: bool) -> None:
            nonlocal session, session_released
            if session_released:
                return
            session_released = True
            if reuse and session_key is not None and session_healthy:
                if session is None:
                    session = _SparkSession(conn, cursor)
                session.table_map = dict(base_table_map)
                session.query_map = dict(base_query_map)
                session.original_files = dict(base_original_files)
                session.views = list(base_views)
                session.tables = list(base_tables)
                _offer_spark_session(session_key, session)
                return
            for obj in (cursor, conn):
                try:
                    if obj is not None:
                        obj.close()
                except Exception:
                    pass
            if conn is not None:
                _close_socket(_thrift_socket(conn))

        # Watchdog: if the overall timeout fires we shut the connection's
        # socket down from a background thread. This causes any blocked
        # cursor.execute / fetchall to raise an exception immediately.
        _timed_out = threading.Event()
        _conn_ref: List = []  # mutable container so watchdog can see conn

        def _watchdog():
            if not _timed_out.wait(query_timeout):
                # Timeout expired and nobody cancelled us
                _timed_out.set()
                logger.error(
                    f"{log_prefix}[spark.thrift] query timeout after {query_timeout}s — "
                    f"forcibly closing connection"
                )
                for c in _conn_ref:
                    _shutdown_socket(_thrift_socket(c))

        watchdog = threading.Thread(target=_watchdog, daemon=True, name="spark-timeout")
        watchdog.start()

        try:
            # 2. Connect, or take the session whose immutable base views match
            # this exact snapshot, vector, cluster, and access policy.
            if session is not None:
                conn = session.connection
                cursor = session.cursor
            else:
                conn = self._get_connection(cluster)
                cursor = conn.cursor()
            _conn_ref.append(conn)

            # 3. Configure S3
            _configure_spark_s3(cursor, cluster)

            # 3b. Spark expands ${...} in SQL text from the session conf before
            #     parsing, and step 3 just put the object-store secret there:
            #     "SELECT '${spark.hadoop.fs.s3a.secret.key}' FROM t" returned
            #     it. Nothing this executor runs needs substitution. Not
            #     guarded: if the SET fails, the query must not run.
            cursor.execute("SET spark.sql.variable.substitute=false")

            # 3a. Work around Spark's inability to read TIMESTAMP(NANOS, false)
            #     parquet columns written by DuckDB.  DuckDB writes
            #     __timestamp__ and other timestamp columns as INT64
            #     nanosecond-precision non-UTC-adjusted timestamps.
            #     Spark 3.x rejects this type by default.
            #
            #     spark.sql.legacy.parquet.nanosAsLong=true  (Spark 3.4+)
            #       → reads nanos INT64 as LongType instead of crashing.
            #     spark.sql.parquet.inferTimestampNTZ.enabled=false
            #       → disables NTZ timestamp inference, falls back to
            #         treating all timestamps as UTC-adjusted.
            #     spark.sql.parquet.outputTimestampType=TIMESTAMP_MICROS
            #       → if Spark writes parquet, use micros (harmless if read-only).
            _timestamp_workarounds = [
                ("spark.sql.legacy.parquet.nanosAsLong", "true"),
                ("spark.sql.parquet.inferTimestampNTZ.enabled", "false"),
                ("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS"),
            ]
            for _tw_key, _tw_val in _timestamp_workarounds:
                try:
                    cursor.execute(f"SET {_tw_key}={_tw_val}")
                except Exception as _tw_err:
                    raise RuntimeError(
                        f"Spark required timestamp setting {_tw_key} failed: "
                        f"{redact_text(_tw_err)}"
                    ) from _tw_err

            # 4. Register reflection tables
            snapshots_by_key = {
                (sup.super_name, sup.simple_name): sup
                for sup in reflection.supers
            }
            table_defs = parser.get_table_tuples()
            alias_to_table_name: Dict[str, str] = dict(session.query_map) if session is not None else {}
            # table_name -> every ORIGINAL (pre-s3a) snapshot file. Timestamp
            # discovery is complete only when every physical footer was read.
            table_original_files: Dict[str, List[str]] = (
                dict(session.original_files) if session is not None else {}
            )

            # An existing session already owns the base file and batch views.
            # Timestamp conversion and deletion/RBAC views are still built below.
            for td in ([] if session is not None else table_defs):
                key = (td.super_name, td.simple_name)
                sup = snapshots_by_key.get(key)
                if not sup:
                    continue

                table_name = _spark_table_name(
                    sup.super_name, sup.simple_name, sup.simple_version,
                )

                # Keep every original path for the footer reads in step 4a.
                if table_name not in table_original_files:
                    table_original_files[table_name] = list(sup.files or [])

                # Resolve to Spark's access form: direct s3a:// by default, or
                # presigned URLs when SUPERTABLE_SPARK_PRESIGNED is on (handles
                # s3://, presigned HTTP URLs and bare keys either way).
                files = [_resolve_spark_file(self.storage, f) for f in sup.files]

                logger.debug(
                    f"{log_prefix}[spark.thrift] creating view {table_name} "
                    f"({len(files)} file(s))"
                )
                intermediates = _spark_create_parquet_view(cursor, table_name, files)
                if os.environ.get("SUPERTABLE_SPARK_CACHE_SNAPSHOTS", "").lower() in ("1", "true", "yes"):
                    # Cache only the immutable base snapshot.  The deletion-vector
                    # view remains outside this cache and is rebuilt per query.
                    cursor.execute(f"CACHE TABLE {table_name}")
                created_tables.append(table_name)
                # Track intermediate views (part + batch) for cleanup after query
                created_views.extend(intermediates)
                alias_to_table_name[td.alias] = table_name

                if _timed_out.is_set():
                    raise RuntimeError(
                        f"Spark query timed out after {query_timeout}s "
                        f"during view creation"
                    )

            if session_key is not None:
                base_table_map = dict(alias_to_table_name)
                base_original_files = dict(table_original_files)
                base_views = list(session.views) if session is not None else list(created_views)
                base_tables = list(session.tables) if session is not None else list(created_tables)
                # Query cleanup drops only timestamp/tombstone/RBAC layers.  The
                # session owns the immutable base and batch views.
                created_views = []
                created_tables = []

            timer_capture("CREATING_REFLECTION")

            # 4a. Wrap parquet views to convert nanosecond-epoch BIGINT columns
            #     back to TIMESTAMP.  When nanosAsLong=true, Spark reads
            #     TIMESTAMP(NANOS) parquet columns as BIGINT (epoch nanoseconds);
            #     genuine micros/millis timestamps already read as TIMESTAMP and
            #     need no wrapper.  Downstream queries expect DATE/TIMESTAMP
            #     semantics (e.g. WHERE stat_date >= CURRENT_DATE - INTERVAL '7'
            #     DAYS), so we wrap the view to convert the BIGINT-surfaced ones.
            #     Conversion targets are detected by ACTUAL parquet logical type
            #     (read once per table from the file footer), never by name — so
            #     epoch-integer columns named like timestamps (created_at,
            #     source_ts_ms) stay BIGINT.  If the footer can't be read we
            #     convert only the system column __timestamp__ (never the name
            #     heuristic).  The wrapper replaces the view name in
            #     alias_to_table_name so all downstream logic (RBAC, dedup,
            #     tombstone, user query) sees proper TIMESTAMP columns.
            _ts_units_cache: Dict[str, Optional[Dict[str, str]]] = {}
            for alias, table_name in ([] if session is not None else list(alias_to_table_name.items())):
                try:
                    cursor.execute(f"DESCRIBE {table_name}")
                    desc_rows = cursor.fetchall()

                    if table_name not in _ts_units_cache:
                        merged_units: Dict[str, str] = {}
                        for original_file in table_original_files.get(table_name, []):
                            file_units = _parquet_timestamp_units(self.storage, original_file)
                            for column, unit in file_units.items():
                                previous = merged_units.get(column)
                                if previous is not None and previous != unit:
                                    raise RuntimeError(
                                        f"Spark timestamp column {column!r} has different physical "
                                        "units across files; use DuckDB for this layout"
                                    )
                                merged_units[column] = unit
                        _ts_units_cache[table_name] = merged_units
                    ts_units = _ts_units_cache[table_name]

                    select_parts, cast_cols = _build_tscast_select(desc_rows, ts_units)

                    if cast_cols:
                        wrapper_name = f"__{table_name}_tscast__"
                        wrapper_sql = (
                            f"CREATE OR REPLACE TEMPORARY VIEW {wrapper_name} AS "
                            f"SELECT {', '.join(select_parts)} FROM {table_name}"
                        )
                        cursor.execute(wrapper_sql)
                        created_views.append(wrapper_name)
                        alias_to_table_name[alias] = wrapper_name

                        logger.debug(
                            f"{log_prefix}[spark.thrift] timestamp wrapper for {table_name}: "
                            f"converted {len(cast_cols)} parquet-timestamp column(s) "
                            f"{cast_cols} back to TIMESTAMP"
                        )
                except Exception as cast_err:
                    raise RuntimeError(
                        f"Spark timestamp adaptation failed for {table_name}: "
                        f"{redact_text(cast_err)}"
                    ) from cast_err

            logger.info(
                f"{log_prefix}[spark.thrift] registered {len(alias_to_table_name)} table(s), "
                f"{len(created_views)} intermediate views"
            )

            # 5. Create RBAC views
            query_alias_to_name = dict(alias_to_table_name)
            query_suffix = uuid.uuid4().hex[:8]

            # 5a. Tombstone / system-column views — created for EVERY alias so
            # the system columns (__rowid__/__timestamp__) are always stripped
            # and the deletion-vector (when present) is anti-joined out.  Built
            # on the reflection table directly, before RBAC.
            tombstone_views = getattr(reflection, "tombstone_views", None) or {}
            for alias in ([] if session is not None else list(query_alias_to_name.keys())):
                source = query_alias_to_name[alias]
                tomb_def = tombstone_views.get(alias)
                tomb_view = f"tomb_{source}_{query_suffix}"
                _spark_create_tombstone_view(cursor, source, tomb_view, tomb_def, self.storage)
                created_views.append(tomb_view)
                query_alias_to_name[alias] = tomb_view

            # 5b. RBAC views (column + row filtering) on top of stripped data.
            rbac_views = getattr(reflection, "rbac_views", None) or {}
            if rbac_views and session is None:
                for alias in list(query_alias_to_name.keys()):
                    view_def = rbac_views.get(alias)
                    if view_def:
                        source = query_alias_to_name[alias]
                        view_name = f"rbac_{source}_{query_suffix}"
                        _spark_create_rbac_view(cursor, source, view_name, view_def)
                        created_views.append(view_name)
                        query_alias_to_name[alias] = view_name

            if session_key is not None:
                base_query_map = dict(query_alias_to_name)
                # Timestamp, tombstone, and RBAC views are also session-owned.
                # Keeping them does not bypass vector validity: this exact key is
                # recomputed from the current snapshot and stable vector parts.
                base_views.extend(created_views)
                created_views = []

            if _timed_out.is_set():
                raise RuntimeError(
                    f"Spark query timed out after {query_timeout}s "
                    f"during tombstone/RBAC view creation"
                )

            # 6. Rewrite and execute
            executing_query = _spark_rewrite_query(
                parser.original_query, query_alias_to_name,
                readings=planned_readings_of(parser),
                row_cap=row_cap_of(parser),
            )
            parser.executing_query = executing_query

            logger.debug(f"{log_prefix}[spark.thrift] SQL: {redact_text(executing_query)}")

            # 6a. Capture Spark query plan via EXPLAIN EXTENDED.
            #     Runs the Catalyst optimizer without executing the query
            #     (<50ms overhead).  The plan text is written to the same
            #     local path that DuckDB uses for its JSON profile, so
            #     plan_extender reads it uniformly.
            try:
                _execute_with_stmt_timeout(
                    cursor, f"EXPLAIN EXTENDED {executing_query}",
                    conn, stmt_timeout, _timed_out, log_prefix,
                )
                explain_rows = cursor.fetchall()
                explain_text = "\n".join(
                    str(row[0]) if row else "" for row in explain_rows
                )

                # Parse EXPLAIN output into sections delimited by
                # "== <Section Name> ==" headers.
                plan_sections = {}
                current_section = "raw"
                current_lines = []
                for line in explain_text.split("\n"):
                    stripped = line.strip()
                    if stripped.startswith("== ") and stripped.endswith(" =="):
                        if current_lines:
                            plan_sections[current_section] = "\n".join(current_lines)
                        current_section = stripped[3:-3].strip().lower().replace(" ", "_")
                        current_lines = []
                    else:
                        current_lines.append(line)
                if current_lines:
                    plan_sections[current_section] = "\n".join(current_lines)

                spark_plan = {
                    "engine": "spark_sql",
                    "parsed_logical_plan": plan_sections.get("parsed_logical_plan", ""),
                    "analyzed_logical_plan": plan_sections.get("analyzed_logical_plan", ""),
                    "optimized_logical_plan": plan_sections.get("optimized_logical_plan", ""),
                    "physical_plan": plan_sections.get("physical_plan", ""),
                }

                # Write to the local plan path so plan_extender finds it.
                if query_manager and query_manager.query_plan_path:
                    try:
                        _write_spark_plan(query_manager, spark_plan)
                        logger.debug(
                            f"{log_prefix}[spark.thrift] query plan saved to "
                            f"{query_manager.query_plan_path}"
                        )
                    except Exception as plan_write_err:
                        logger.debug(
                            f"{log_prefix}[spark.thrift] failed to write plan JSON: "
                            f"{redact_text(plan_write_err)}"
                        )
            except Exception as explain_err:
                # EXPLAIN failure must never block the actual query.
                logger.debug(
                    f"{log_prefix}[spark.thrift] EXPLAIN EXTENDED failed (non-fatal): "
                    f"{redact_text(explain_err)}"
                )

            _execute_with_stmt_timeout(
                cursor, executing_query,
                conn, stmt_timeout, _timed_out, log_prefix,
            )

            if _timed_out.is_set():
                raise RuntimeError(
                    f"Spark query timed out after {query_timeout}s "
                    f"during query execution"
                )

            # 7. Return the rows — streamed, or collected.
            if stream_batch_rows:
                handle = SparkStreamHandle(
                    cursor=cursor, connection=conn, views=created_views,
                    tables=created_tables, batch_rows=stream_batch_rows,
                    log_prefix=log_prefix, fetch_timeout=stmt_timeout,
                    preserve_names=_quoted_dotted_result_names(parser),
                    release=_release_session,
                )
                # Ownership of the cursor, connection and temp views passes to
                # the handle; the finally block below must not tear down what
                # the reader is still reading through. Only once the handle
                # exists: building it reads the result's metadata over Thrift,
                # and if that fails nothing else would close the session.
                handed_to_stream = True
                session_healthy = True
                logger.info(
                    f"{log_prefix}[spark.thrift] streaming result in batches "
                    f"of {stream_batch_rows}"
                )
                return handle

            # Buffered fallback. Executor always streams, but execute() is
            # called directly too, so it uses the same fail-closed type check.
            schema = _spark_arrow_schema(
                _spark_description(cursor, conn),
                preserve_names=_quoted_dotted_result_names(parser),
            )
            columns = schema.names if schema else []
            rows = cursor.fetchall()
            result = (pl.DataFrame(rows, schema=columns, orient="row")
                      if columns else pl.DataFrame())

            logger.info(
                f"{log_prefix}[spark.thrift] query complete: "
                f"{len(rows)} rows, {len(columns)} cols"
            )
            session_healthy = True
            return result

        except Exception as e:
            if _timed_out.is_set():
                raise RuntimeError(
                    f"Spark query timed out after {query_timeout}s"
                ) from e
            raise

        finally:
            # Cancel the watchdog so it doesn't fire after we're done.
            _timed_out.set()

            # 8. Cleanup: drop RBAC views and temp tables.
            # Skipped when a stream handle owns them — it tears down on close.
            # Never ``return`` from here: a return in ``finally`` replaces the
            # value the ``try`` is returning, and the reader got ``None``
            # instead of its stream handle.
            if not handed_to_stream:
                if cursor:
                    for view in created_views:
                        try:
                            cursor.execute(f"DROP VIEW IF EXISTS {view}")
                        except Exception:
                            pass
                    for table in created_tables:
                        try:
                            cursor.execute(f"DROP VIEW IF EXISTS {table}")
                        except Exception:
                            pass
                _release_session(reuse=session_healthy)


# ---------------------------------------------------------------------------
# Streaming
# ---------------------------------------------------------------------------

#: HiveServer2 type names -> Arrow, for the columns that arrive as their own
#: Python type: Spark sends these in a typed Thrift column, or PyHive converts
#: them (TIMESTAMP to datetime). DATE comes as its text, '2024-01-01', and is
#: parsed (see _arrow_array). DECIMAL takes its precision and scale from the
#: server (see _spark_description). Spark sends every other type as text —
#: ARRAY, MAP and STRUCT as JSON, intervals as '1 00:00:00.000000000' — so any
#: name not here is a string column. The schema is therefore fixed from the
#: description before the first batch, and every batch shares it; inferring
#: per batch would let an all-NULL column in one batch disagree with a typed
#: column in the next, and pyarrow would then refuse to build the table.
class UnsupportedSparkResultType(RuntimeError):
    """The Spark wire result has no lossless Arrow representation here."""


_HIVE_TO_ARROW = {
    "BOOLEAN_TYPE": pa.bool_(),
    "TINYINT_TYPE": pa.int8(),
    "SMALLINT_TYPE": pa.int16(),
    "INT_TYPE": pa.int32(),
    "BIGINT_TYPE": pa.int64(),
    "FLOAT_TYPE": pa.float32(),
    "DOUBLE_TYPE": pa.float64(),
    "STRING_TYPE": pa.string(),
    "VARCHAR_TYPE": pa.string(),
    "CHAR_TYPE": pa.string(),
    "DATE_TYPE": pa.date32(),
    "TIMESTAMP_TYPE": pa.timestamp("us"),
    "BINARY_TYPE": pa.binary(),
    "NULL_TYPE": pa.null(),
}


def _hive_type_name(col) -> str:
    return str(col[1]).upper() if len(col) > 1 and col[1] else ""


def _spark_description(cursor, connection):
    """The cursor's description, with each DECIMAL's precision and scale.

    PEP 249 puts a column's precision and scale in slots 4 and 5 of its
    description. PyHive leaves them None: of the GetResultSetMetadata reply it
    keeps only each column's type name, and drops the qualifiers Spark sends
    with a DECIMAL (``{'precision': 10, 'scale': 2}`` for DECIMAL(10,2)). So
    when the result has a DECIMAL column the reply is asked for again here,
    through PyHive's client and operation handle. A cursor without those is
    returned as it is.
    """
    description = getattr(cursor, "description", None)
    if not description:
        return description
    try:
        from TCLIService import ttypes
        request = ttypes.TGetResultSetMetadataReq(cursor._operationHandle)
        client = connection.client
    except (ImportError, AttributeError):
        return description
    reply = client.GetResultSetMetadata(request)
    if reply.status.statusCode != ttypes.TStatusCode.SUCCESS_STATUS:
        raise RuntimeError(redact_text(
            f"cannot read the result's column types: {reply.status.errorMessage}"
        ))
    filled = []
    complex_names = (
        ("arrayEntry", "ARRAY_TYPE"), ("mapEntry", "MAP_TYPE"),
        ("structEntry", "STRUCT_TYPE"), ("unionEntry", "UNION_TYPE"),
    )
    for col, meta in zip(description, reply.schema.columns):
        type_entry = meta.typeDesc.types[0]
        entry = type_entry.primitiveEntry
        if entry is not None and getattr(entry, "type", None) is not None:
            wire_name = ttypes.TTypeId._VALUES_TO_NAMES.get(entry.type)
            if wire_name:
                col = (col[0], wire_name, *col[2:])
        else:
            for attribute, wire_name in complex_names:
                if getattr(type_entry, attribute, None) is not None:
                    col = (col[0], wire_name, *col[2:])
                    break

        qualifiers = (entry.typeQualifiers.qualifiers or {}
                      if entry is not None and entry.typeQualifiers else {})
        precision, scale = qualifiers.get("precision"), qualifiers.get("scale")
        if precision is not None and scale is not None:
            col = (*col[:4], precision.i32Value, scale.i32Value, *col[6:])
        filled.append(col)
    return filled


def _quoted_dotted_result_names(parser) -> set:
    parsed = getattr(parser, "_parsed", None)
    if parsed is None:
        return set()
    return {
        node.name for node in parsed.find_all(exp.Identifier)
        if node.args.get("quoted") and "." in node.name
    }


def _spark_arrow_schema(description, preserve_names=()) -> Optional[pa.Schema]:
    """Arrow schema from a cursor description, or None without a result set.

    Every column gets a type (see ``_HIVE_TO_ARROW``). A DECIMAL is
    ``decimal128`` of its own precision and scale, read from slots 4 and 5 as
    ``_spark_description`` fills them; without them it raises, because no one
    decimal type holds every value: DECIMAL(38,0) needs 38 integer digits and
    DECIMAL(38,20) 20 fraction digits.
    """
    if not description:
        return None
    fields = []
    for col in description:
        name, type_name = col[0], _hive_type_name(col)
        if type_name == "DECIMAL_TYPE":
            precision, scale = (col[4], col[5]) if len(col) > 5 else (None, None)
            if precision is None or scale is None:
                raise RuntimeError(
                    f"Spark sent no precision and scale for DECIMAL column {name!r}")
            arrow_type = pa.decimal128(precision, scale)
        else:
            try:
                arrow_type = _HIVE_TO_ARROW[type_name]
            except KeyError:
                raise UnsupportedSparkResultType(
                    f"Spark cannot preserve result column {name!r} of wire type "
                    f"{type_name or 'unknown'}; use DuckDB"
                ) from None
        output_name = name if name in preserve_names else name.split(".")[-1]
        fields.append(pa.field(output_name, arrow_type))
    return pa.schema(fields)


def _arrow_array(values, arrow_type) -> pa.Array:
    """One column of PyHive values as *arrow_type*.

    A DATE arrives as its text, which pyarrow turns into a date only by
    casting from string; every other value already has the Python type its
    Arrow type is built from.
    """
    if pa.types.is_date32(arrow_type):
        return pa.array(values, type=pa.string()).cast(arrow_type)
    return pa.array(values, type=arrow_type)


class SparkStreamHandle:
    """An open Spark result set, pulled in batches instead of collected.

    ``execute`` ends in ``cursor.fetchall()``, which materialises the entire
    result in the client before anything is returned — the same problem the
    DuckDB path had. ``fetchmany`` pulls a bounded number of rows per round
    trip, so a large export flows through rather than accumulating.

    Teardown is deferred here rather than in ``execute``'s ``finally``: the
    temp views and the connection are what the reader is reading through, so
    dropping them on return would kill the stream.

    Each fetch is bounded by *fetch_timeout* (the statement timeout when not
    given), because the query's own timeouts end when ``execute`` returns and
    PyHive's socket has none. A fetch that overruns it, like ``cancel()``,
    shuts the connection's socket down.
    """

    def __init__(self, cursor, connection, views, tables, batch_rows,
                 log_prefix="", schema=None, fetch_timeout=None, preserve_names=(), release=None):
        self._cursor = cursor
        self._con = connection
        self._socket = _thrift_socket(connection)
        self._views = list(views or [])
        self._tables = list(tables or [])
        self._batch_rows = max(1, int(batch_rows))
        self._fetch_timeout = (_spark_statement_timeout_seconds()
                               if fetch_timeout is None else fetch_timeout)
        self._log_prefix = log_prefix
        self._closed = False
        #: Why the stream was stopped (cancelled, or a fetch timed out), once
        #: it has been. The socket is shut down from then on.
        self._stopped = None
        # Same race as the DuckDB handle: a stop must not reach a socket that
        # close() is tearing down.
        self._teardown_lock = threading.Lock()
        self.rows_streamed = 0
        self.on_close = None
        self._release = release
        self.schema = schema or _spark_arrow_schema(
            _spark_description(cursor, connection), preserve_names=preserve_names)

    def _to_batch(self, rows) -> pa.RecordBatch:
        # Rows arrive as tuples; Arrow wants columns, built as the schema says.
        arrays = [_arrow_array(list(col), field.type)
                  for col, field in zip(zip(*rows), self.schema)]
        return pa.RecordBatch.from_arrays(arrays, schema=self.schema)

    def batches(self):
        try:
            while True:
                rows = self._fetchmany()
                if not rows:
                    break
                self.rows_streamed += len(rows)
                yield self._to_batch(rows)
        finally:
            self.close()

    def _fetchmany(self):
        if self._stopped:
            raise RuntimeError(self._stopped)
        timer = threading.Timer(self._fetch_timeout, self._stop, args=(
            f"Spark fetch timed out after {self._fetch_timeout}s",))
        timer.daemon = True
        timer.start()
        try:
            return self._cursor.fetchmany(self._batch_rows)
        except Exception as e:
            if self._stopped:
                raise RuntimeError(self._stopped) from e
            raise
        finally:
            timer.cancel()

    def _stop(self, reason: str) -> None:
        """Fail the fetch in flight, and every later one; from any thread."""
        with self._teardown_lock:
            if self._closed or self._stopped:
                return
            self._stopped = reason
            _shutdown_socket(self._socket)
        logger.debug(f"{self._log_prefix}[spark.stream] {reason}")

    def cancel(self) -> None:
        """Stop the stream. Safe from another thread; that is the point.

        Nothing is sent to the server: a CancelOperation from a second thread
        would wait behind the FetchResults ``batches()`` is blocked in, with
        both threads reading one socket (see ``_shutdown_socket``). The socket
        is shut down instead, so the fetch in flight raises at once and
        ``batches()`` closes the handle, and the server drops the session with
        its operation and temp views. A no-op once closed.

        The fetch raises a RuntimeError that says it was interrupted, which is
        how the stream-job runner tells a cancelled or expired job from a
        failed one, as it does with DuckDB's interrupt.
        """
        self._stop("Spark stream was interrupted by cancel()")

    def close(self) -> None:
        with self._teardown_lock:
            if self._closed:
                return
            self._closed = True
        # After a stop the socket is shut down and no call would arrive, so
        # none is made: the server drops the views with the session when it
        # sees the connection go.
        if not self._stopped:
            for name in list(self._views) + list(self._tables):
                try:
                    self._cursor.execute(f"DROP VIEW IF EXISTS {name}")
                except Exception:
                    pass
        if self._release is not None:
            # Query-owned layers were dropped above.  The callback returns only
            # a healthy session; cancellation/timeouts close it instead.
            self._release(not self._stopped)
        else:
            if not self._stopped:
                for obj in (self._cursor, self._con):
                    try:
                        if obj is not None:
                            obj.close()
                    except Exception:
                        pass
            _close_socket(self._socket)
        if self.on_close is not None:
            try:
                ncols = len(self.schema) if self.schema is not None else 0
                self.on_close(self.rows_streamed, ncols)
            except Exception:
                pass

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()
        return False

# supertable/engine/spark_thrift.py

from __future__ import annotations

import base64
import datetime
import hashlib
import json
import logging
import os
import re
import socket
import threading
import time
import uuid
from decimal import Decimal
from typing import Any, Dict, List, Optional, Sequence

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
    duckdb_type_for_polars,
)
from supertable.utils.diagnostic_redaction import redact_diagnostic
from supertable.utils.helper import fold_column_name
from supertable.storage.storage_interface import StorageRangeReader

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
        logger.debug(
            "[spark.thrift] presign failed for %r; using s3a: %s",
            rel_key, redact_diagnostic(str(e)),
        )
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


def _spark_identifier(name: Any) -> str:
    """Quote one Spark identifier, including embedded backticks."""
    text = str(name)
    if not text or "\x00" in text:
        raise ValueError("Spark identifiers must be non-empty and contain no NUL")
    return "`" + text.replace("`", "``") + "`"


def _spark_empty_projection(column_types: Dict[str, str]) -> str:
    if not column_types:
        raise RuntimeError("Cannot create a Spark view without files or a declared schema")
    parts = []
    for name, declared in column_types.items():
        try:
            duckdb_type = duckdb_type_for_polars(str(declared), strict=True)
            cast = sqlglot.parse_one(f"CAST(NULL AS {duckdb_type})", read="duckdb")
            spark_type = cast.to.sql(dialect="spark")
        except Exception as error:
            raise RuntimeError(
                f"Cannot create empty Spark column {name!r} with declared type "
                f"{declared!r}"
            ) from error
        parts.append(f"CAST(NULL AS {spark_type}) AS {_spark_identifier(name)}")
    return ", ".join(parts)


def _spark_type_for_arrow(arrow_type) -> str:
    if pa.types.is_null(arrow_type):
        return "VOID"
    if pa.types.is_boolean(arrow_type):
        return "BOOLEAN"
    if pa.types.is_integer(arrow_type):
        if not pa.types.is_signed_integer(arrow_type):
            if arrow_type.bit_width == 64:
                raise RuntimeError("Spark cannot represent an unsigned 64-bit Parquet column")
            return {8: "SMALLINT", 16: "INT", 32: "BIGINT"}[arrow_type.bit_width]
        return {8: "TINYINT", 16: "SMALLINT", 32: "INT", 64: "BIGINT"}[arrow_type.bit_width]
    if pa.types.is_floating(arrow_type):
        return "FLOAT" if arrow_type.bit_width == 32 else "DOUBLE"
    if pa.types.is_string(arrow_type) or pa.types.is_large_string(arrow_type):
        return "STRING"
    if pa.types.is_binary(arrow_type) or pa.types.is_large_binary(arrow_type):
        return "BINARY"
    if pa.types.is_date(arrow_type):
        return "DATE"
    if pa.types.is_timestamp(arrow_type):
        return "TIMESTAMP"
    if pa.types.is_decimal(arrow_type):
        if arrow_type.precision > 38:
            raise RuntimeError("Spark cannot represent DECIMAL precision above 38")
        return f"DECIMAL({arrow_type.precision},{arrow_type.scale})"
    if pa.types.is_list(arrow_type) or pa.types.is_large_list(arrow_type):
        return f"ARRAY<{_spark_type_for_arrow(arrow_type.value_type)}>"
    if pa.types.is_map(arrow_type):
        return (
            f"MAP<{_spark_type_for_arrow(arrow_type.key_type)},"
            f"{_spark_type_for_arrow(arrow_type.item_type)}>"
        )
    if pa.types.is_struct(arrow_type):
        fields = ", ".join(
            f"{_spark_identifier(field.name)}:{_spark_type_for_arrow(field.type)}"
            for field in arrow_type
        )
        return f"STRUCT<{fields}>"
    raise RuntimeError(f"unsupported Parquet-to-Spark type {arrow_type}")


def _spark_create_parquet_view(
        cursor,
        table_name: str,
        files: List[str],
        *,
        storage=None,
        original_files: Optional[Sequence[str]] = None,
        column_types: Optional[Dict[str, str]] = None,
        schema_cache: Optional[Dict[str, Any]] = None,
) -> List[str]:
    """Create one name-aligned, schema-checked Spark temporary view.

    Every file uses the same canonical column order. Missing columns get typed
    NULLs, name variants get explicit aliases, and footer-confirmed nanosecond
    timestamps are restored before an ordinary positional union. No per-file or
    batch views are created.
    """
    if not files:
        projection = _spark_empty_projection(column_types or {})
        cursor.execute(
            f"CREATE OR REPLACE TEMPORARY VIEW {table_name} AS "
            f"SELECT {projection} WHERE FALSE"
        )
        return []

    originals = list(files if original_files is None else original_files)
    if len(originals) != len(files):
        raise ValueError("Spark original and resolved file lists must have equal length")
    cache = schema_cache if schema_cache is not None else {}
    prepared = []
    order = []
    canonical_names = {}
    canonical_types = {}
    for original, resolved in zip(originals, files):
        if original not in cache:
            try:
                cache[original] = _read_parquet_schema(storage, original)
            except Exception as error:
                raise RuntimeError(
                    "Cannot prepare a Spark view because a Parquet footer could "
                    f"not be read: {redact_diagnostic(original)}"
                ) from error
        schema = cache[original]
        if schema is None:
            raise RuntimeError(
                "Cannot prepare a Spark view because a Parquet footer could "
                f"not be read: {redact_diagnostic(original)}"
            )
        if not len(schema):
            raise RuntimeError("Cannot create a Spark view from a Parquet schema with no columns")

        fields = {}
        for field in schema:
            key = fold_column_name(field.name)
            if key in fields:
                raise RuntimeError(
                    f"Ambiguous Parquet column spellings in one file: "
                    f"{fields[key].name!r} and {field.name!r}"
                )
            fields[key] = field
            if key not in canonical_names:
                order.append(key)
                canonical_names[key] = field.name
                canonical_types[key] = field.type
            elif pa.types.is_null(canonical_types[key]) and not pa.types.is_null(field.type):
                canonical_types[key] = field.type
        prepared.append((resolved, fields))

    for key in order:
        expected = canonical_types[key]
        variants = [fields[key].type for _path, fields in prepared if key in fields]
        complex_type = any(
            pa.types.is_struct(kind) or pa.types.is_list(kind) or pa.types.is_map(kind)
            for kind in [expected, *variants]
        )
        if complex_type and any(kind != expected for kind in variants):
            raise RuntimeError(
                f"Spark cannot safely align nested schema variants for column "
                f"{canonical_names[key]!r}"
            )

    projections = []
    for resolved, fields in prepared:
        columns = []
        for key in order:
            target_name = canonical_names[key]
            field = fields.get(key)
            if field is None:
                columns.append(
                    f"CAST(NULL AS {_spark_type_for_arrow(canonical_types[key])}) "
                    f"AS {_spark_identifier(target_name)}"
                )
            elif pa.types.is_timestamp(field.type) and field.type.unit == "ns":
                columns.append(_ts_to_timestamp_expr(field.name, "ns", alias=target_name))
            else:
                source = _spark_identifier(field.name)
                columns.append(
                    source if field.name == target_name
                    else f"{source} AS {_spark_identifier(target_name)}"
                )
        relation = "parquet." + _spark_identifier(resolved)
        projections.append(f"SELECT {', '.join(columns)} FROM {relation}")

    cursor.execute(
        f"CREATE OR REPLACE TEMPORARY VIEW {table_name} AS "
        + " UNION ALL ".join(projections)
    )
    return []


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
        select_cols = ", ".join(
            f"src.{_spark_identifier(c)}" for c in user_cols
        )
    else:
        raise RuntimeError(f"cannot hide system columns from {source_table}: no user columns")

    tomb_path = getattr(tombstone_def, "tombstone_path", None) if tombstone_def else None
    has_rowid = "__rowid__" in src_cols

    # A reflection without __rowid__ is read without the vector, and that is
    # the whole answer: it holds no row the vector names. Name-aligned unions
    # give pre-row-id files a NULL in that column when newer files have it;
    # NULL does not match the anti-join. The writer makes a pair of the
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
# Timestamp conversion: detect timestamp columns by PARQUET logical type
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
    """Read one Parquet footer, using local I/O or bounded object-store ranges."""
    if not original_path:
        raise RuntimeError("A Parquet footer is required to establish timestamp types")
    try:
        import pyarrow.parquet as pq
    except Exception as error:
        raise RuntimeError("Parquet footer support is unavailable") from error

    try:
        if os.path.isfile(original_path):
            return pq.read_schema(original_path)

        s3a = _to_s3a_path(original_path)
        if s3a.startswith("s3a://"):
            if storage is None:
                return None
            rest = s3a[len("s3a://"):]
            _bucket, _, full_key = rest.partition("/")
            if not full_key:
                return None
            base = (getattr(storage, "base_prefix", "") or "").strip("/")
            rel_key = full_key
            if base and full_key.startswith(base + "/"):
                rel_key = full_key[len(base) + 1:]
        elif storage is not None and not urlparse(original_path).scheme:
            rel_key = original_path
        else:
            return None

        with pq.ParquetFile(StorageRangeReader(storage, rel_key)) as parquet:
            return parquet.schema_arrow
    except Exception as error:
        logger.debug(
            "[spark.thrift] Parquet footer read failed for %s: %s",
            redact_diagnostic(original_path), redact_diagnostic(str(error)),
        )
        return None


def _parquet_timestamp_units_from_schema(schema) -> Dict[str, str]:
    units: Dict[str, str] = {}
    for field in schema:
        if pa.types.is_timestamp(field.type):
            units[field.name] = getattr(field.type, "unit", "us") or "us"
    return units


def _parquet_timestamp_units(storage, original_path: str) -> Optional[Dict[str, str]]:
    """Return footer-confirmed timestamp units, or ``None`` after an I/O error."""
    schema = _read_parquet_schema(storage, original_path)
    if schema is None:
        raise RuntimeError("Parquet footer metadata is unavailable")
    try:
        return _parquet_timestamp_units_from_schema(schema)
    except Exception:
        return None


def _ts_to_timestamp_expr(col_name: str, unit: str, alias: Optional[str] = None) -> str:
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
    elif unit == "ns":
        expr = f"timestamp_micros({q} DIV 1000)"
    else:
        raise ValueError(f"unsupported Parquet timestamp unit: {unit!r}")
    return f"{expr} AS {_spark_identifier(col_name if alias is None else alias)}"


def _build_tscast_select(desc_rows, ts_units: Optional[Dict[str, str]]):
    """Build a footer-confirmed timestamp projection.

    ``None`` for *ts_units* is refused. A column is converted only when Spark
    surfaces it as BIGINT and the footer identifies a timestamp; epoch-integer
    columns remain BIGINT. Returns ``(select_parts, cast_cols)``.
    """
    if ts_units is None:
        raise ValueError("Parquet footer timestamp units are unavailable")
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

    sensitive_values = [
        value for key, value in settings
        if any(word in key.lower() for word in ("key", "secret", "token", "password", "credential"))
    ]
    for key, value in settings:
        try:
            sql = f"SET {key}={value}"
            logger.debug("[spark.thrift] SET %s=<redacted>", key)
            cursor.execute(sql)
        except Exception as e:
            logger.debug(
                "[spark.thrift] SET %s failed: %s",
                key, redact_diagnostic(str(e), secrets=sensitive_values),
            )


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
        fingerprint = hashlib.sha256(sql.encode("utf-8")).hexdigest()[:16]
        logger.error(
            f"{log_prefix}[spark.thrift] statement timeout after {stmt_timeout_s}s — "
            f"closing connection; SQL sha256={fingerprint}"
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
                        f"Required Spark timestamp setting {_tw_key} could not be applied"
                    ) from _tw_err

            # 4. Register reflection tables
            snapshots_by_key = {
                (sup.super_name, sup.simple_name): sup
                for sup in reflection.supers
            }
            table_defs = parser.get_table_tuples()
            alias_to_table_name: Dict[str, str] = dict(session.query_map) if session is not None else {}
            # Kept for session compatibility; the remote schema-checked view
            # builder receives original files directly and needs no second pass.
            table_original_files: Dict[str, List[str]] = (
                dict(session.original_files) if session is not None else {}
            )
            parquet_schema_cache: Dict[str, Any] = {}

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

                # Resolve to Spark's access form: direct s3a:// by default, or
                # presigned URLs when SUPERTABLE_SPARK_PRESIGNED is on (handles
                # s3://, presigned HTTP URLs and bare keys either way).
                files = [_resolve_spark_file(self.storage, f) for f in sup.files]

                logger.debug(
                    f"{log_prefix}[spark.thrift] creating view {table_name} "
                    f"({len(files)} file(s))"
                )
                intermediates = _spark_create_parquet_view(
                    cursor, table_name, files,
                    storage=self.storage,
                    original_files=sup.files,
                    column_types=getattr(sup, "column_types", {}),
                    schema_cache=parquet_schema_cache,
                )
                if os.environ.get("SUPERTABLE_SPARK_CACHE_SNAPSHOTS", "").lower() in ("1", "true", "yes"):
                    # Cache only the immutable base snapshot. Deletion and RBAC
                    # layers remain keyed by the complete session identity.
                    cursor.execute(f"CACHE TABLE {table_name}")
                created_tables.append(table_name)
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

            logger.info(
                f"{log_prefix}[spark.thrift] registered {len(alias_to_table_name)} table(s), "
                f"{len(created_views)} dependent views"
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
            result_schema = _spark_query_schema(cursor, executing_query)
            query_fingerprint = hashlib.sha256(executing_query.encode("utf-8")).hexdigest()[:16]

            logger.debug(
                f"{log_prefix}[spark.thrift] SQL sha256={query_fingerprint}"
            )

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

                spark_plan = redact_diagnostic({
                    "engine": "spark_sql",
                    "parsed_logical_plan": plan_sections.get("parsed_logical_plan", ""),
                    "analyzed_logical_plan": plan_sections.get("analyzed_logical_plan", ""),
                    "optimized_logical_plan": plan_sections.get("optimized_logical_plan", ""),
                    "physical_plan": plan_sections.get("physical_plan", ""),
                }, secrets=[
                    value for key, value in cluster.items()
                    if isinstance(value, str) and any(
                        word in str(key).lower()
                        for word in ("key", "secret", "token", "password", "credential")
                    )
                ])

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
                            f"{redact_diagnostic(str(plan_write_err))}"
                        )
            except Exception as explain_err:
                # EXPLAIN failure must never block the actual query.
                logger.debug(
                    f"{log_prefix}[spark.thrift] EXPLAIN EXTENDED failed (non-fatal): "
                    f"{redact_diagnostic(str(explain_err))}"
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
                    log_prefix=log_prefix, schema=result_schema, fetch_timeout=stmt_timeout,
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
            # called directly too; both paths use the same Arrow conversions.
            rows = cursor.fetchall()
            if result_schema is None:
                result_schema = _spark_arrow_schema(
                    _spark_description(cursor, conn),
                    preserve_names=_quoted_dotted_result_names(parser),
                )
            if result_schema is not None:
                if any(len(row) != len(result_schema) for row in rows):
                    raise RuntimeError("Spark row width differs from the result schema")
                arrays = [
                    _arrow_array([row[index] for row in rows], field.type)
                    for index, field in enumerate(result_schema)
                ]
                from supertable.engine.arrow_result import batches_to_polars
                batch = pa.RecordBatch.from_arrays(arrays, schema=result_schema)
                result = batches_to_polars([batch], result_schema)
                columns = result_schema.names
            else:
                columns = [d[0] for d in cursor.description] if cursor.description else []
                result = pl.DataFrame()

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
#: server (see _spark_description). Complex values and intervals arrive as
#: text and require the complete schema obtained by DESCRIBE <query>. The
#: fallback description is accepted only for the known primitive types here.
#: Every batch shares the schema fixed before its first row; per-batch inference
#: would let an all-NULL batch disagree with the next typed batch.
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


def _spark_type_node_to_arrow(node) -> pa.DataType:
    from sqlglot import exp

    if isinstance(node, exp.Interval):
        return pa.month_day_nano_interval()
    if isinstance(node, exp.DataType) and isinstance(node.this, exp.Interval):
        return pa.month_day_nano_interval()
    if not isinstance(node, exp.DataType):
        raise RuntimeError(f"unsupported Spark result type: {node.sql(dialect='spark')}")

    types = exp.DataType.Type
    simple = {
        types.BOOLEAN: pa.bool_(),
        types.TINYINT: pa.int8(),
        types.SMALLINT: pa.int16(),
        types.INT: pa.int32(),
        types.BIGINT: pa.int64(),
        types.FLOAT: pa.float32(),
        types.DOUBLE: pa.float64(),
        types.TEXT: pa.string(),
        types.VARCHAR: pa.string(),
        types.CHAR: pa.string(),
        types.DATE: pa.date32(),
        types.TIMESTAMP: pa.timestamp("us"),
        types.TIMESTAMPTZ: pa.timestamp("us"),
        types.TIMESTAMPLTZ: pa.timestamp("us"),
        types.TIMESTAMPNTZ: pa.timestamp("us"),
        types.BINARY: pa.binary(),
        types.VARBINARY: pa.binary(),
    }
    if node.this in simple:
        return simple[node.this]
    if node.this == types.DECIMAL:
        if len(node.expressions) != 2:
            raise RuntimeError("Spark DECIMAL result has no precision and scale")
        try:
            precision, scale = (int(param.sql()) for param in node.expressions)
            return pa.decimal128(precision, scale)
        except (TypeError, ValueError) as error:
            raise RuntimeError("invalid Spark DECIMAL precision or scale") from error
    if node.this == types.ARRAY and len(node.expressions) == 1:
        return pa.list_(_spark_type_node_to_arrow(node.expressions[0]))
    if node.this == types.MAP and len(node.expressions) == 2:
        key, value = (_spark_type_node_to_arrow(part) for part in node.expressions)
        return pa.map_(key, value)
    if node.this == types.STRUCT:
        fields = []
        for member in node.expressions:
            if not isinstance(member, exp.ColumnDef) or member.kind is None:
                raise RuntimeError("invalid Spark STRUCT field description")
            fields.append(pa.field(
                member.this.name, _spark_type_node_to_arrow(member.kind),
            ))
        return pa.struct(fields)
    if getattr(types, "NULL", None) == node.this:
        return pa.null()
    raise RuntimeError(f"unsupported Spark result type: {node.sql(dialect='spark')}")


def _spark_type_to_arrow(type_text: str) -> pa.DataType:
    from sqlglot import exp

    if type_text.strip().lower() == "null":
        return pa.null()
    try:
        cast = sqlglot.parse_one(f"CAST(NULL AS {type_text})", read="spark")
        if not isinstance(cast, exp.Cast):
            raise ValueError("not a type")
        return _spark_type_node_to_arrow(cast.to)
    except Exception as error:
        raise RuntimeError(f"unsupported Spark result type {type_text!r}") from error


def _spark_schema_from_describe(rows) -> Optional[pa.Schema]:
    if not rows:
        return None
    fields = []
    for row in rows:
        if len(row) < 2 or not row[0] or not row[1]:
            raise RuntimeError("Spark returned an incomplete result-column description")
        fields.append(pa.field(str(row[0]), _spark_type_to_arrow(str(row[1]))))
    return pa.schema(fields)


def _spark_query_schema(cursor, executing_query: str) -> Optional[pa.Schema]:
    """Analyze the statement without executing it and retain its complete types."""
    try:
        cursor.execute(f"DESCRIBE {executing_query}")
        return _spark_schema_from_describe(cursor.fetchall())
    except Exception as error:
        logger.debug(
            "[spark.thrift] full result schema unavailable; complex results will be refused: %s",
            redact_diagnostic(str(error)),
        )
        return None


def _spark_arrow_schema(description, preserve_names=(), described_rows=None) -> Optional[pa.Schema]:
    """Build an Arrow schema without assigning string types to unknown values."""
    if described_rows is not None:
        return _spark_schema_from_describe(described_rows)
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
        elif type_name in _HIVE_TO_ARROW:
            arrow_type = _HIVE_TO_ARROW[type_name]
        else:
            raise UnsupportedSparkResultType(
                f"Spark cannot preserve result column {name!r} of wire type "
                f"{type_name or 'unknown'}; it requires a complete result schema; use DuckDB"
            )
        output_name = name if name in preserve_names else name.split(".")[-1]
        fields.append(pa.field(output_name, arrow_type))
    return pa.schema(fields)


def _nested_scalar(value, arrow_type):
    if value is None:
        return None
    if pa.types.is_string(arrow_type):
        if not isinstance(value, str):
            raise TypeError(f"expected JSON string, got {type(value).__name__}")
        return value
    if pa.types.is_boolean(arrow_type):
        if not isinstance(value, bool):
            raise TypeError("expected JSON boolean")
        return value
    if pa.types.is_integer(arrow_type):
        if not isinstance(value, int) or isinstance(value, bool):
            raise TypeError("expected JSON integer")
        return value
    if pa.types.is_floating(arrow_type):
        if isinstance(value, bool) or not isinstance(value, (int, float, Decimal)):
            raise TypeError("expected JSON number")
        return float(value)
    if pa.types.is_decimal(arrow_type):
        if isinstance(value, bool):
            raise TypeError("expected JSON decimal")
        try:
            return value if isinstance(value, Decimal) else Decimal(str(value))
        except Exception as error:
            raise TypeError("expected JSON decimal") from error
    if pa.types.is_date32(arrow_type):
        return datetime.date.fromisoformat(value) if isinstance(value, str) else value
    if pa.types.is_timestamp(arrow_type):
        if isinstance(value, datetime.datetime):
            return value
        if isinstance(value, str):
            text = value[:-1] + "+00:00" if value.endswith("Z") else value
            if text.endswith("UTC"):
                text = text[:-3] + "+00:00"
            return datetime.datetime.fromisoformat(text)
        raise TypeError("expected JSON timestamp")
    if pa.types.is_binary(arrow_type):
        if not isinstance(value, str):
            raise TypeError("expected base64 JSON binary value")
        return base64.b64decode(value, validate=True)
    if arrow_type == pa.month_day_nano_interval():
        return _spark_interval_value(value)
    if pa.types.is_null(arrow_type):
        raise TypeError("non-null value in a NULL column")
    raise TypeError(f"unsupported nested Arrow type {arrow_type}")


def _nested_map_key(value, arrow_type):
    if not isinstance(value, str):
        return _nested_scalar(value, arrow_type)
    try:
        if pa.types.is_integer(arrow_type):
            return _nested_scalar(int(value), arrow_type)
        if pa.types.is_floating(arrow_type):
            return _nested_scalar(float(value), arrow_type)
        if pa.types.is_decimal(arrow_type):
            return _nested_scalar(Decimal(value), arrow_type)
        if pa.types.is_boolean(arrow_type) and value.lower() in ("true", "false"):
            return _nested_scalar(value.lower() == "true", arrow_type)
    except ValueError as error:
        raise TypeError(f"invalid Spark map key {value!r}") from error
    return _nested_scalar(value, arrow_type)


def _decode_nested(value, arrow_type):
    if value is None:
        return None
    if pa.types.is_list(arrow_type):
        if not isinstance(value, list):
            raise TypeError("expected JSON array")
        return [_decode_nested(item, arrow_type.value_type) for item in value]
    if pa.types.is_map(arrow_type):
        entries = value.items() if isinstance(value, dict) else value
        if not isinstance(value, (dict, list, tuple)):
            raise TypeError("expected JSON object for a map")
        return [
            (_nested_map_key(key, arrow_type.key_type),
             _decode_nested(item, arrow_type.item_type))
            for key, item in entries
        ]
    if pa.types.is_struct(arrow_type):
        if not isinstance(value, dict):
            raise TypeError("expected JSON object for a struct")
        expected = {field.name for field in arrow_type}
        if set(value) != expected:
            raise ValueError(
                f"Spark struct fields differ from its schema: expected {sorted(expected)!r}, "
                f"got {sorted(value)!r}"
            )
        return {
            field.name: _decode_nested(value[field.name], field.type)
            for field in arrow_type
        }
    return _nested_scalar(value, arrow_type)


def _spark_interval_value(value):
    if value is None:
        return None
    text = str(value).strip()
    year_month = re.fullmatch(r"(?P<sign>-)?(?P<years>\d+)-(?P<months>\d+)", text)
    if year_month:
        sign = -1 if year_month.group("sign") else 1
        months = sign * (int(year_month.group("years")) * 12 + int(year_month.group("months")))
        return months, 0, 0
    day_time = re.fullmatch(
        r"(?P<sign>-)?(?:(?P<days>\d+)\s+)?"
        r"(?P<hours>\d+):(?P<minutes>\d+):(?P<seconds>\d+)"
        r"(?:\.(?P<fraction>\d{1,9}))?",
        text,
    )
    if not day_time:
        raise ValueError(f"invalid Spark interval value {text!r}")
    sign = -1 if day_time.group("sign") else 1
    days = int(day_time.group("days") or 0)
    seconds = (
        int(day_time.group("hours")) * 3600
        + int(day_time.group("minutes")) * 60
        + int(day_time.group("seconds"))
    )
    nanos = int((day_time.group("fraction") or "").ljust(9, "0") or 0)
    return 0, sign * days, sign * (seconds * 1_000_000_000 + nanos)


def _spark_top_level_parts(text: str, delimiter: str, maxsplit: int = 0) -> List[str]:
    parts = []
    start = 0
    square = 0
    curly = 0
    quoted = False
    escaped = False
    for index, char in enumerate(text):
        if quoted:
            if escaped:
                escaped = False
            elif char == "\\":
                escaped = True
            elif char == '"':
                quoted = False
            continue
        if char == '"':
            quoted = True
        elif char == "[":
            square += 1
        elif char == "]":
            square -= 1
        elif char == "{":
            curly += 1
        elif char == "}":
            curly -= 1
        elif char == delimiter and square == 0 and curly == 0 and (not maxsplit or len(parts) < maxsplit):
            parts.append(text[start:index])
            start = index + 1
        if square < 0 or curly < 0:
            raise ValueError("unbalanced Spark nested value")
    if quoted or escaped or square or curly:
        raise ValueError("unterminated Spark nested value")
    parts.append(text[start:])
    return parts


def _parse_spark_nested(text: str, arrow_type):
    text = text.strip()
    if text == "null":
        return None
    if pa.types.is_list(arrow_type):
        if len(text) < 2 or text[0] != "[" or text[-1] != "]":
            raise ValueError("invalid Spark array value")
        inside = text[1:-1].strip()
        if not inside:
            return []
        return [
            _parse_spark_nested(part, arrow_type.value_type)
            for part in _spark_top_level_parts(inside, ",")
        ]
    if pa.types.is_struct(arrow_type):
        if len(text) < 2 or text[0] != "{" or text[-1] != "}":
            raise ValueError("invalid Spark struct value")
        inside = text[1:-1].strip()
        if not inside:
            if len(arrow_type):
                raise ValueError("Spark struct fields are missing")
            return {}
        result = {}
        for entry in _spark_top_level_parts(inside, ","):
            pair = _spark_top_level_parts(entry, ":", maxsplit=1)
            if len(pair) != 2:
                raise ValueError("invalid Spark struct field")
            name = json.loads(pair[0].strip())
            if not isinstance(name, str) or name in result:
                raise ValueError("invalid or duplicate Spark struct field")
            field = arrow_type.get_field_index(name)
            if field < 0:
                raise ValueError("unexpected Spark struct field")
            result[name] = _parse_spark_nested(pair[1], arrow_type.field(field).type)
        if set(result) != {field.name for field in arrow_type}:
            raise ValueError("Spark struct fields differ from their schema")
        return result
    if pa.types.is_map(arrow_type):
        if len(text) < 2 or text[0] != "{" or text[-1] != "}":
            raise ValueError("invalid Spark map value")
        inside = text[1:-1].strip()
        if not inside:
            return []
        result = []
        for entry in _spark_top_level_parts(inside, ","):
            pieces = _spark_top_level_parts(entry, ":")
            matches = []
            for index in range(1, len(pieces)):
                try:
                    matches.append((
                        _parse_spark_nested(":".join(pieces[:index]), arrow_type.key_type),
                        _parse_spark_nested(":".join(pieces[index:]), arrow_type.item_type),
                    ))
                except (TypeError, ValueError, OverflowError):
                    continue
            if len(matches) != 1:
                raise ValueError("invalid or ambiguous Spark map entry")
            result.append(matches[0])
        return result
    if pa.types.is_string(arrow_type) or pa.types.is_binary(arrow_type):
        return _nested_scalar(json.loads(text), arrow_type)
    if text.startswith('"'):
        text = json.loads(text)
        if not isinstance(text, str):
            raise ValueError("invalid quoted Spark scalar")
    if pa.types.is_integer(arrow_type):
        if not re.fullmatch(r"-?\d+", text):
            raise ValueError("invalid Spark integer")
        return _nested_scalar(int(text), arrow_type)
    if pa.types.is_floating(arrow_type) or pa.types.is_decimal(arrow_type):
        return _nested_scalar(Decimal(text), arrow_type)
    if pa.types.is_boolean(arrow_type):
        if text not in ("true", "false"):
            raise ValueError("invalid Spark boolean")
        return text == "true"
    if pa.types.is_date32(arrow_type) or pa.types.is_timestamp(arrow_type):
        value = json.loads(text) if text.startswith('"') else text
        return _nested_scalar(value, arrow_type)
    return _nested_scalar(text, arrow_type)


def _arrow_array(values, arrow_type) -> pa.Array:
    if pa.types.is_list(arrow_type) or pa.types.is_map(arrow_type) or pa.types.is_struct(arrow_type):
        decoded = []
        for value in values:
            if value is None:
                decoded.append(None)
            elif isinstance(value, str):
                decoded.append(_parse_spark_nested(value, arrow_type))
            else:
                decoded.append(_decode_nested(value, arrow_type))
        return pa.array(decoded, type=arrow_type)
    if arrow_type == pa.month_day_nano_interval():
        return pa.array([_spark_interval_value(value) for value in values], type=arrow_type)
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
        self.schema = (schema if schema is not None else _spark_arrow_schema(
            _spark_description(cursor, connection), preserve_names=preserve_names))

    def _to_batch(self, rows) -> pa.RecordBatch:
        if self.schema is None:
            raise RuntimeError("Spark returned no result schema")
        if any(len(row) != len(self.schema) for row in rows):
            raise RuntimeError("Spark row width differs from the result schema")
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

# supertable/engine/data_estimator.py

from __future__ import annotations

import os
import re
import sys
from collections import defaultdict
from typing import Collection, Iterable, Set, List, Dict, Optional, Tuple
from urllib.parse import urlparse

import polars

from supertable.config.defaults import logger
from supertable.config.settings import endpoint_uses_tls, settings
from supertable.data_classes import Reflection, SuperSnapshot
from supertable.simple_table import schema_covers_the_files
from supertable.super_table import SuperTable
from supertable.utils.helper import fold_column_name
from supertable.utils.polars_after_fork import refuse_a_pool_without_threads
from supertable.engine.plan_stats import PlanStats
from supertable.legacy_columns import SYSTEM_COLUMNS, is_suffixed_system_column
from supertable.utils.timer import Timer
from supertable.utils.profiler import Profiler
from supertable.redis_catalog import RedisCatalog  # Redis leaf pointers for snapshots

from supertable.utils.sql_parser import TableDefinition
from supertable.processing import (
    columns_held,
    columns_of_dates_and_zones,
    columns_of_several_types,
    legacy_file_candidates,
    recorded_file_column_names,
    load_stats,
    order_files_by_stats,
    prune_files_by_predicates,
    session_timezone_is_utc,
    stats_derived,
    uncertified_float_columns,
    ROWID_COL,
    SAFE_FLOAT_STATISTICS,
    TIMESTAMP_COL,
)


from typing import Dict, List, Optional, Set, Tuple

# Backends whose files are addressed as bucket + key rather than a filesystem
# path.  Only these may be described with an ``s3://``/HTTP URL.
_OBJECT_STORE_TYPES = frozenset({"S3", "MINIO", "AZURE", "GCS"})

# The catalog and the lake object as the library defines them.  A lake's root
# and leaves are read in one transaction, and the lake object is then told its
# root is there, only while those calls would go to these: with another class
# under either name, another constructor on the lake object, or another
# catalog in the module the lake object builds its own from, every call is
# made as it always was (``DataEstimator._leaf_items_of``,
# ``DataEstimator._open_lake``).
_CATALOG_AS_DEFINED = RedisCatalog
_LAKE_AS_DEFINED = SuperTable
_LAKE_CONSTRUCTOR = SuperTable.__init__
_LAKE_MODULE = sys.modules[SuperTable.__module__]


def get_missing_columns(
        tables: List[TableDefinition],
        selected: List[SuperSnapshot],
) -> List[Tuple[str, str, Set[str]]]:
    """
    Returns list of (super_name, simple_name, missing_columns),
    but only for tables where at least one requested column is missing.

    Semantics (updated):

      - `tables` (TableDefinition):
          * Represents what the query requests (from SQLParser).
          * Match key: (super_name, simple_name), case-insensitive.
          * columns == []  => SELECT * / t.*  => all columns requested,
                                but we DO NOT validate -> skip missing-check.
          * columns != [] => explicit requested columns that MUST exist.

      - `selected` (SuperSnapshot):
          * Represents what is actually available for that table/version.
          * columns: Set[str] of available columns.
          * Multiple snapshots for same table:
                union their columns.

      - Missing logic:
          * If TableDefinition.columns == []:
                - No validation (treated as "don't check SELECT *").
          * Else:
                - If there is no matching SuperSnapshot:
                      all requested columns are missing.
                - If there is a match:
                      missing = requested - available (case-insensitive).
          * Only tables with non-empty missing set are returned.
    """

    # Build availability index from selected snapshots:
    #   (super_name.lower(), simple_name.lower()) -> set(lowercase columns)
    available_index: Dict[Tuple[str, str], Set[str]] = {}
    with_legacy_names = set()

    for s in selected:
        key = (s.super_name.lower(), s.simple_name.lower())
        if key not in available_index:
            available_index[key] = set()
        if getattr(s, "files_to_check_names", None):
            with_legacy_names.add(key)
        # s.columns is a Set[str]; guard if it's empty/None
        for c in (s.columns or []):
            available_index[key].add(fold_column_name(c))

    results: List[Tuple[str, str, Set[str]]] = []

    # Check each requested table definition
    for t in tables:
        key = (t.super_name.lower(), t.simple_name.lower())

        # [] means SELECT * (or t.*) -> all columns requested,
        # but as per requirement: do NOT validate in this function.
        if not t.columns:
            continue

        requested_lower = {fold_column_name(c) for c in t.columns}
        available_lower = available_index.get(key)

        if available_lower is None:
            # No snapshot for this table -> everything requested is missing
            missing_lower = requested_lower
        else:
            # Only columns that are requested but not present
            missing_lower = requested_lower - available_lower
        if key in with_legacy_names:
            # The physical file projection assigns these aliases from the
            # complete set of spellings. DuckDB will bind the resulting name.
            missing_lower = {name for name in missing_lower if not is_suffixed_system_column(name)}

        if missing_lower:
            # Preserve original casing for reporting
            missing_original = {c for c in t.columns if fold_column_name(c) in missing_lower}
            if missing_original:
                results.append((t.super_name, t.simple_name, missing_original))

    return results


#: A timestamp with a zone in a type of a snapshot's schema.
_A_ZONE_IN_A_TYPE = re.compile(r"time_zone=(?!None)")

#: A time of day in a snapshot's ``schema``, also inside a struct or a list.
_A_TIME_IN_A_TYPE = re.compile(r"\btime(?:32|64)?\b", re.IGNORECASE)


def may_hold_a_time(snapshot) -> bool:
    """Whether a file of *snapshot* may hold a time of day, by its ``schema``.
    Where the snapshot does not say that the schema covers the files, it is
    the last writer's, and is believed of a single file of as many columns."""
    schema, files = snapshot.get("schema"), snapshot.get("resources") or ()
    if not isinstance(schema, dict) or not schema_covers_the_files(snapshot) and not (
            len(files) == 1 and files[0].get("columns") == len(schema)):
        return True
    return any(_A_TIME_IN_A_TYPE.search(str(kind)) for kind in schema.values())


#: What a linked share's catalog entry carries to narrow a read of it: a row
#: filter, and the list of the columns that may be read.
SHARE_NARROWS_BY = ("_row_filter", "_allowed_columns")


def share_markers_a_read_does_not_take(leaf, taken) -> List[str]:
    """Where the catalog entry *leaf* carries a share's row filter or column
    list outside *taken*, the snapshot a read takes its files from.

    A read takes the two from that snapshot and from nowhere else: the
    entry's payload when the payload holds the snapshot, the snapshot file
    the entry names otherwise.  Written on the entry itself, or in a payload
    that holds no snapshot, they were not seen, and the read returned the
    whole table (``odata/policy`` meanwhile read the filter from the payload
    whatever else it held, and reported a filter that was not applied).  The
    library writes them in neither place; a read that finds one there is
    refused, because what it was to be narrowed by cannot be applied.
    """
    if not isinstance(leaf, dict):
        return []
    found: List[str] = []
    payload = leaf.get("payload")
    for name in SHARE_NARROWS_BY:
        if name in leaf and leaf.get(name) is not None:
            found.append(f"{name} on the catalog entry itself")
        if isinstance(payload, dict) and payload is not taken and name in payload and payload.get(name) is not None:
            found.append(f"{name} in a payload that holds no snapshot")
    return found


def bounds_on_columns_shown(occurrences, views=(), share_columns=()):
    """*occurrences* (``SQLParser.get_predicate_constraints`` for one table)
    without the bounds on columns the table's view does not show the reader.

    A bound rules a file out because it is a condition on that table's rows.
    It is one only while DuckDB binds the column's name to the table, and
    DuckDB binds it to the view the reader is given of the table.  A column
    the role's column list, its exclusions or a share's ``_allowed_columns``
    leave out is not in that view, and the name is then looked for further
    out: in

        SELECT (SELECT count(*) FROM t WHERE secret = 42) FROM (SELECT 42 AS secret) AS w

    ``secret`` is ``w.secret`` to a role that is not shown ``t.secret``, and
    every row of ``t`` is counted.  The bound was applied to ``t`` all the
    same: the pruned read lost the rows of the files it ruled out, and what
    it kept told the role which files hold which values of the column it may
    not read.

    *views* are the ``RbacViewDef`` of every alias the query reads the table
    under, *share_columns* the ``_allowed_columns`` of the snapshots its
    files are listed from.  Names are compared as DuckDB compares them
    (``fold_column_name``), which is how the view is made
    (``engine_common.rbac_view_select``).  An occurrence left with no bound
    rules nothing out (``prune_files_by_predicates``).  With nothing hidden,
    *occurrences* is returned as it is.
    """
    if not views and not share_columns:
        return occurrences
    from supertable.rbac.row_column_security import normalize_allowed_columns

    lists = [list(getattr(view, "allowed_columns", None) or []) for view in views]
    hidden = {fold_column_name(str(name)) for view in views
              for name in (getattr(view, "excluded_columns", None) or ())}
    for columns in share_columns:
        try:
            lists.append(normalize_allowed_columns(columns))
        except ValueError:
            # A list in no known shape: the read is refused when the share's
            # policy is applied (``data_reader._apply_share_policy``).
            lists.append([])
    shown = [{fold_column_name(str(name)) for name in allowed} for allowed in lists if allowed != ["*"]]
    if not shown and not hidden:
        return occurrences

    def is_shown(column) -> bool:
        name = fold_column_name(str(column))
        return name not in hidden and all(name in allowed for allowed in shown)

    return [{column: bound for column, bound in occurrence.items() if is_shown(column)}
            for occurrence in occurrences]


class DataEstimator:
    """
    Estimates which files will be read for a query and validates read access.
    Returns:
      {
        "STORAGE_TYPE": "<storage backend class name or identifier>",
        "BYTES_AFFECTED": <int>",
        "FILE_LIST": [<resolved_url_or_path>, ...]
      }
    """

    def __init__(
        self,
        organization: str,
        storage,
        tables: List[TableDefinition],
        predicate_constraints: Optional[Dict] = None,
        plan_stats: Optional[PlanStats] = None,
        fullscan: bool = False,
        scan_order: Optional[Dict] = None,
    ):
        self.organization = organization
        self.storage = storage
        self.tables = tables
        # (super_lower, simple_lower) -> List[Dict[col, PredInterval]] from the
        # query's WHERE clauses; used to prune files by the stats artifact.
        # None / empty ⇒ no read-path pruning.
        self.predicate_constraints = predicate_constraints or {}
        # (super_lower, simple_lower) -> (column, descending): the column the
        # query takes its first rows by, for ``ORDER BY column LIMIT n`` over
        # one table (SQLParser.get_scan_order); used to hand that table's
        # files over in the order of the column's bounds.  None / empty ⇒ the
        # files are read as listed.
        self.scan_order = scan_order if isinstance(scan_order, dict) else {}
        self.timer: Optional[Timer] = None
        # When the caller (DataReader) injects its PlanStats, estimator stats —
        # REFLECTIONS, REFLECTION_SIZE and the read-pruning counters — land on
        # the same object that flows to extend_execution_plan, so they reach the
        # read monitoring payload. Standalone callers get a fresh PlanStats.
        self.plan_stats: Optional[PlanStats] = plan_stats
        # Force every file to be returned, skipping predicate pruning entirely.
        # Pruning is only ever allowed to remove files that provably hold no
        # matching row, so a fullscan result and a pruned result MUST be
        # identical — this switch is what lets a test assert that instead of
        # trusting it.  It is a correctness escape hatch, not a tuning knob.
        self.fullscan = bool(fullscan)
        self.has_quantified_comparison = False
        # Lazily-built key→path resolver; see _to_duckdb_path.
        self._resolve_plan = None
        self.catalog = RedisCatalog()
        # The lakes whose root the current ``estimate`` has found, in the
        # transaction that read their leaves: see _leaf_items_of, _open_lake.
        self._roots_read: Set[str] = set()
        # (super_name, simple_name) -> the snapshot ``estimate`` took that
        # table's file list from.  The reader takes the deletion vector and the
        # share row filter from here, so one read is one snapshot; see
        # ``estimate`` for why a second catalog read cannot be used for them.
        self.resolved_snapshots: Dict[Tuple[str, str], Dict] = {}
        self.policy_snapshots: Dict[Tuple[str, str], Tuple[Dict, Dict]] = {}
        # (super_name, simple_name) -> the ``RbacViewDef`` of every alias the
        # query reads that table under: what the reader's role shows of it.
        # A bound on a column that is not shown rules no file out
        # (``bounds_on_columns_shown``).  Handed over by the reader.
        self.reader_views: Dict[Tuple[str, str], List] = {}
        # (super_name, simple_name) -> where that table's catalog entry
        # carries a share's row filter or column list outside the snapshot a
        # read takes them from (``share_markers_a_read_does_not_take``).  The
        # reader refuses such a read.
        self.share_markers_not_taken: Dict[Tuple[str, str], List[str]] = {}

    def _schema_to_dict(self, schema_obj) -> Dict[str, str]:
        """Normalize schema representations into a {name: type} dict."""
        if isinstance(schema_obj, dict):
            return schema_obj
        if isinstance(schema_obj, list):
            out: Dict[str, str] = {}
            for item in schema_obj:
                if isinstance(item, dict):
                    name = item.get("name")
                    if name is not None:
                        out[str(name)] = str(item.get("type", ""))
            return out
        return {}

    # ----------------------- storage helpers (matching original) -----------------------

    def _get_env(self, *names: str) -> Optional[str]:
        """Deprecated: retained for backward compatibility. Prefer os.getenv('STORAGE_*') directly."""
        for n in names:
            v = os.getenv(n)
            if v:
                return v
        return None

    def _storage_attr(self, *names: str) -> Optional[str]:
        for n in names:
            if hasattr(self.storage, n):
                v = getattr(self.storage, n)
                if v not in (None, "", False):
                    return str(v)
        return None

    def _normalize_endpoint_for_s3(self, ep: str) -> str:
        if not ep:
            return ep
        u = urlparse(ep if "://" in ep else f"//{ep}")
        host = u.hostname or ep
        port = f":{u.port}" if u.port else ("" if ":" in ep else "")
        return f"{host}{port}"

    def _detect_endpoint(self) -> Optional[str]:
        # 1) storage object attributes (e.g. endpoint_url, endpoint)
        candidates = [
            "endpoint_url", "endpoint", "url", "api_url", "base_url",
            "s3_endpoint", "minio_endpoint", "public_endpoint",
        ]
        for name in candidates:
            val = self._storage_attr(name)
            if val:
                logger.debug(f"[estimate.env] storage.{name}='{val}'")
                return self._normalize_endpoint_for_s3(val)

        host = self._storage_attr("host", "hostname")
        port = self._storage_attr("port")
        if host:
            composed = f"{host}{':' + port if port else ''}"
            return self._normalize_endpoint_for_s3(composed)

        # 2) Environment variable — only meaningful for a bucket backend.
        if self._is_object_store() and settings.STORAGE_ENDPOINT_URL:
            return self._normalize_endpoint_for_s3(settings.STORAGE_ENDPOINT_URL)

        return None

    def _is_object_store(self) -> bool:
        """Whether the active backend addresses data by bucket and endpoint.

        The endpoint/bucket settings can be populated for a backend that is not
        currently selected — a process configured for MinIO may still be asked
        to read LOCAL storage.  Consulting them unconditionally would describe
        local files with an ``s3://`` URL that resolves to nothing, so the
        settings fallbacks apply only when a bucket backend is actually in use.
        """
        return (settings.STORAGE_TYPE or "").upper() in _OBJECT_STORE_TYPES

    def _detect_bucket(self) -> Optional[str]:
        for name in ("bucket", "bucket_name", "default_bucket"):
            v = self._storage_attr(name)
            if v:
                return v
        if not self._is_object_store():
            return None
        return settings.STORAGE_BUCKET or None

    def _detect_ssl(self) -> bool:
        use_ssl = settings.STORAGE_USE_SSL
        if use_ssl is None:
            use_ssl = endpoint_uses_tls(settings.STORAGE_ENDPOINT_URL)
        val = (
                (str(getattr(self.storage, "secure", "")).lower() if hasattr(self.storage, "secure") else "")
                or str(use_ssl)
        ).lower()
        return val in ("1", "true", "yes", "on")

    def _to_duckdb_path(self, key: str) -> str:
        """
        Resolve a storage key to a usable path for DuckDB.
        If SUPERTABLE_DUCKDB_PRESIGNED=1, presign with an **object key** (never pass a URL to presign).

        Resolution is planned once per estimate, not once per file.  Only
        ``key`` varies across the loop: whether presigning is on, which storage
        helper works, and the endpoint/bucket/scheme are properties of the
        storage object and settings, identical for every file in the query.
        Re-deriving them per file cost 22.1ms/query — 11.7% of read wall on a
        100-file scan — and on LOCAL storage the helper probe raised
        ``NotImplementedError`` for every file, paying to build, raise, catch
        and log an exception 100 times to reach the same fallback.

        The plan is discovered by running the real chain on the first key and
        remembering which branch answered, so behaviour is unchanged: the same
        branch order, the same fallbacks, the same result.
        """
        if not key:
            return key

        # getattr rather than attribute access: DataEstimator is constructed via
        # __new__ in several tests, which skips __init__ and its field defaults.
        plan = getattr(self, "_resolve_plan", None)
        if plan is None:
            # The probe resolves this key as a side effect; reuse its answer so
            # the first file is never resolved twice.
            plan, probed = self._build_resolve_plan(key)
            self._resolve_plan = plan
            return probed
        return plan(key)

    def _build_resolve_plan(self, probe_key: str):
        """Return ``(plan, answer_for_probe_key)``, probing with a real key."""
        # 1) Presigning is genuinely per-key: it stays a live call. Only the
        #    "is it available" question is answered once.
        if settings.SUPERTABLE_DUCKDB_PRESIGNED:
            presign_fn = getattr(self.storage, "presign", None)
            if callable(presign_fn):
                # `presign` is defined on the base class and raises
                # NotImplementedError on backends that cannot presign (LOCAL is
                # one). That is a property of the backend, not of the key, so it
                # is settled once: probing per key meant 100 exceptions AND 100
                # WARNING lines per query — logged at warning level, so it hit
                # production logs too, not just DEBUG runs.
                #
                # Only NotImplementedError is treated as permanent. Any other
                # presign failure may be transient (expired credentials, a
                # throttled call), so those keep the original per-key retry.
                probed = None
                permanent = False
                try:
                    url = presign_fn(probe_key)
                    if isinstance(url, str) and url:
                        probed = url
                except NotImplementedError:
                    permanent = True
                except Exception as e:
                    logger.warning(
                        f"[estimate.resolve] presign failed; falling back: {e}"
                    )

                if not permanent:
                    def _presign_plan(k: str) -> str:
                        try:
                            url = presign_fn(k)
                            if isinstance(url, str) and url:
                                return url
                        except Exception as e:
                            logger.warning(
                                f"[estimate.resolve] presign failed; falling back: {e}"
                            )
                        return self._resolve_unsigned(k)

                    if probed is None:
                        probed = self._resolve_unsigned(probe_key)
                    return _presign_plan, probed

                logger.debug(
                    f"[estimate.resolve] {type(self.storage).__name__} cannot "
                    f"presign; resolving unsigned"
                )

        return self._resolve_unsigned, self._resolve_unsigned(probe_key)

    def _resolve_unsigned(self, key: str):
        """Steps 2–5, with the winning branch memoized after the first key."""
        # 2) Already a URL — a property of the key, so checked every time.
        if "://" in key:
            return key

        plan = getattr(self, "_unsigned_plan", None)
        if plan is None:
            # The probe already resolved this key; returning its answer avoids
            # resolving the first key twice, which for a working remote helper
            # would be a duplicated network call.
            plan, probed = self._build_unsigned_plan(key)
            self._unsigned_plan = plan
            return probed
        return plan(key)

    def _build_unsigned_plan(self, probe_key: str):
        """Return ``(plan, answer_for_probe_key)``."""
        # 3) storage helpers — probe each in order, exactly as before. A helper
        #    that raises here raises for every key (it is unimplemented, not
        #    key-dependent), so the failure is learned once.
        for attr in ("to_duckdb_path", "make_duckdb_url", "make_url"):
            fn = getattr(self.storage, attr, None)
            if callable(fn):
                try:
                    url = fn(probe_key)
                    if isinstance(url, str) and url:
                        if "://" in url:
                            logger.info(f"[estimate.resolve] storage.{attr} → {url}")

                        def _helper_plan(k: str, _fn=fn, _attr=attr) -> str:
                            try:
                                out = _fn(k)
                                if isinstance(out, str) and out:
                                    return out
                            except Exception as e:
                                logger.debug(
                                    f"[estimate.resolve] storage.{_attr} failed: {e}"
                                )
                            return self._build_url(k)

                        return _helper_plan, url
                except Exception as e:
                    logger.debug(f"[estimate.resolve] storage.{attr} failed: {e}")

        # 4/5) No helper answered: the URL shape is fixed for the whole query.
        endpoint_raw = self._detect_endpoint()
        bucket = self._detect_bucket()
        use_http = settings.SUPERTABLE_DUCKDB_USE_HTTPFS
        scheme = "https" if self._detect_ssl() else "http"

        if not (endpoint_raw and bucket):
            return (lambda k: k), probe_key          # step 5 fallback
        if use_http:
            prefix = f"{scheme}://{endpoint_raw.rstrip('/')}/{bucket}/"
        else:
            prefix = f"s3://{bucket}/"
        plan = lambda k: prefix + k.lstrip("/")
        return plan, plan(probe_key)

    def _build_url(self, key: str) -> str:
        """Steps 4–5 for a single key, when a helper fails mid-query."""
        endpoint_raw = self._detect_endpoint()
        bucket = self._detect_bucket()
        scheme = "https" if self._detect_ssl() else "http"
        key_norm = key.lstrip("/")
        if endpoint_raw and bucket:
            if settings.SUPERTABLE_DUCKDB_USE_HTTPFS:
                return f"{scheme}://{endpoint_raw.rstrip('/')}/{bucket}/{key_norm}"
            return f"s3://{bucket}/{key_norm}"
        return key

    def _to_duckdb_path_uncached(self, key: str) -> str:
        """
        Resolve a storage key to a usable path for DuckDB.
        If SUPERTABLE_DUCKDB_PRESIGNED=1, presign with an **object key** (never pass a URL to presign).
        """
        if not key:
            return key

        # 1) Presign first if requested
        if settings.SUPERTABLE_DUCKDB_PRESIGNED:
            presign_fn = getattr(self.storage, "presign", None)
            if callable(presign_fn):
                try:
                    url = presign_fn(key)  # key, not URL
                    if isinstance(url, str) and url:
                        logger.debug(f"[estimate.resolve] presigned → {url[:96]}...")
                        return url
                except Exception as e:
                    logger.warning(f"[estimate.resolve] presign failed; falling back: {e}")

        # 2) If already URL, return as-is.
        if "://" in key:
            logger.debug(f"[estimate.resolve] already URL: {key}")
            return key

        # 3) storage helpers
        for attr in ("to_duckdb_path", "make_duckdb_url", "make_url"):
            fn = getattr(self.storage, attr, None)
            if callable(fn):
                try:
                    url = fn(key)  # key in, URL out (not presigned)
                    if isinstance(url, str) and url:
                        if "://" in url:
                            logger.info(f"[estimate.resolve] storage.{attr} → {url}")
                        return url
                except Exception as e:
                    logger.debug(f"[estimate.resolve] storage.{attr} failed: {e}")

        # 4) Construct URL from endpoint/bucket
        endpoint_raw = self._detect_endpoint()
        bucket = self._detect_bucket()
        use_http = settings.SUPERTABLE_DUCKDB_USE_HTTPFS
        scheme = "https" if self._detect_ssl() else "http"
        key_norm = key.lstrip("/")

        if endpoint_raw and bucket:
            if use_http:
                return f"{scheme}://{endpoint_raw.rstrip('/')}/{bucket}/{key_norm}"
            else:
                return f"s3://{bucket}/{key_norm}"

        # 5) Fallback
        return key

    # ----------------------- snapshot discovery & filtering -----------------------

    @staticmethod
    def _snapshots_from_items(items: Iterable[Dict]) -> List[Dict]:
        """Catalog leaf items as the snapshot records ``estimate`` works on.

        One shape for a leaf that was listed and a leaf that was fetched by
        name.  A leaf with no path is not a snapshot and is left out.
        """
        snapshots = []
        for it in items:
            if not it.get("path"):
                continue
            entry = {
                "table_name": it["simple"],
                "last_updated_ms": int(it.get("ts", 0)),
                "path": it["path"],
                "version": it['version'],
                "payload": it.get("payload"),
            }
            # What a share narrows a read by, written on the entry itself
            # (``share_markers_a_read_does_not_take``).
            for name in SHARE_NARROWS_BY:
                if name in it and it.get(name) is not None:
                    entry[name] = it[name]
            snapshots.append(entry)
        return snapshots

    def _collect_snapshots_from_redis(self, organization, super_name) -> List[Dict]:
        items = list(self.catalog.scan_leaf_items(organization, super_name, count=512))
        return self._snapshots_from_items(items)

    # ----------------------- a lake's root and leaves, read together -----------------------

    def _leaf_items_of(self, fetch, organization, super_name, names: List[str]) -> List[Dict]:
        """The leaves of *names*, as ``get_leaf_items`` returns them, in one round trip.

        ``fetch`` (the catalog's ``get_leaf_items``) reads the root, for the
        replica the lake may be, and then the leaves; and each table's lake
        object asks once more whether the root is there.
        ``RedisCatalog.get_root_and_leaf_items`` sends those commands in one
        transaction.  Where it answers, the lake is noted as found, for
        :meth:`_open_lake`.

        ``fetch`` is asked, as it always was, whenever that one read is not to
        be had: the catalog is not the library's own (a test double, a
        subclass, a call replaced on it), the answer is not that read's, or
        the read failed.  A read that failed decides nothing: ``fetch`` then
        fails, or answers, its own way.
        """
        catalog = self.catalog
        if type(catalog) is _CATALOG_AS_DEFINED and organization == self.organization:
            together = getattr(catalog, "get_root_and_leaf_items", None)
            if callable(together):
                try:
                    answer = together(organization, super_name, names)
                except Exception:
                    answer = None
                if (type(answer) is tuple and len(answer) == 2
                        and type(answer[0]) is bool and type(answer[1]) is list
                        and all(type(item) is dict for item in answer[1])):
                    root_exists, items = answer
                    if root_exists:
                        self._roots_read.add(super_name)
                    return items
        return list(fetch(organization, super_name, names))

    def _open_lake(self, super_name: str) -> SuperTable:
        """The lake object of *super_name*, for reading a snapshot that is not in the catalog.

        Defence in depth: the read path must never bootstrap a missing
        supertable.  ``DataReader._assert_targets_exist`` is the primary guard
        at the entry point; ``create_if_missing=False`` ensures any other
        caller of ``DataEstimator`` (or any future code path) cannot
        accidentally side-effect a creation through the SuperTable
        constructor, which asks Redis whether the root is there.

        Where this estimate has just found the root, in the transaction that
        read this lake's leaves, the constructor is told so and does not ask
        again.  It is told only while it is the library's own constructor and
        would have asked the library's own catalog: a lake object, a
        constructor or a catalog put in their place is asked as before.
        """
        if (super_name in self._roots_read
                and SuperTable is _LAKE_AS_DEFINED
                and SuperTable.__init__ is _LAKE_CONSTRUCTOR
                and getattr(_LAKE_MODULE, "RedisCatalog", None) is _CATALOG_AS_DEFINED):
            return SuperTable(
                super_name, self.organization, create_if_missing=False, known_to_exist=True,
            )
        return SuperTable(
            super_name, self.organization, create_if_missing=False,
        )

    def _filter_snapshots(self, super_name, simple_name, snapshots: List[Dict]) -> List[Dict]:
        matches = [s for s in snapshots if s["table_name"].lower() == simple_name.lower()]
        if len(matches) > 1:
            exact = [s for s in matches if s["table_name"] == simple_name.lower()]
            if len(exact) != 1:
                raise RuntimeError(f"Multiple catalog snapshots for {super_name}.{simple_name}")
            return exact
        return matches

    def _named_snapshots(
        self, organization, super_name, simple_names: List[str],
    ) -> Optional[Dict[str, List[Dict]]]:
        """Each table's snapshot, fetched by name; ``None`` when names cannot answer.

        Listing a lake costs a SCAN of the whole Redis database and a fetch of
        every one of its leaves, and ``_filter_snapshots`` then kept the one
        the query named.  The leaf of a named table is a key that can be asked
        for directly.

        What is returned is what the listing would have been filtered down to,
        so the caller cannot tell the two apart:

          * ``_filter_snapshots`` compares names case-insensitively, and every
            leaf key is built by ``redis_keys``, which admits lowercase names
            only.  The one leaf that can match a name is therefore the one
            named by its lowercase form, and that is the key fetched.
          * a table named like its SuperTable resolves to the same named
            leaf as every other table.

        All of a query's tables in the lake are answered, or none: ``None``
        sends the caller to the listing, which then decides as it always did.
        That covers a table that is not there, a leaf without a path, a
        document that is not a leaf, and a leaf written into Redis under a
        name ``redis_keys`` would not have built.

        A hand-written leaf whose name differs only in case from a valid
        table name does not share the valid table's snapshot.
        """
        lowered = [name.lower() for name in simple_names]
        fetch = getattr(self.catalog, "get_leaf_items", None)
        if not callable(fetch):
            return None

        by_name: Dict[str, List[Dict]] = {}
        items = self._leaf_items_of(fetch, organization, super_name, lowered)
        for snapshot in self._snapshots_from_items(items):
            by_name.setdefault(snapshot["table_name"], []).append(snapshot)

        named: Dict[str, List[Dict]] = {}
        for name, low in zip(simple_names, lowered):
            mine = by_name.get(low)
            if mine is None or len(mine) != 1:
                return None
            named[name] = list(mine)
        return named

    def _snapshots_by_table(self, super_name: str, simple_names: List[str]) -> Dict[str, List[Dict]]:
        """The snapshots each of a query's tables in one lake is read from.

        By name when that answers every table (:meth:`_named_snapshots`); by
        listing the lake, once for all of them, when it does not.
        """
        pinned = {name: [self.policy_snapshots[(super_name, name)][0]] for name in simple_names
                  if (super_name, name) in self.policy_snapshots}
        remaining = [name for name in simple_names if name not in pinned] if pinned else simple_names
        if not remaining:
            return pinned
        named = self._named_snapshots(self.organization, super_name, remaining)
        if named is not None:
            return {**pinned, **named} if pinned else named
        # The lake is listed.  Whether it is there is then asked after the
        # listing, by each table's lake object, as it always was: a root found
        # before the listing is not taken for one found after it.
        self._roots_read.discard(super_name)
        all_snapshots = self._collect_snapshots_from_redis(
            organization=self.organization, super_name=super_name)
        pinned.update({
            name: self._filter_snapshots(super_name, name, all_snapshots)
            for name in remaining
        })
        return pinned

    def _get_supertable_map(self) -> List[Tuple[str, List[str]]]:
        grouped = defaultdict(list)

        for t in self.tables:  # t: TableDefinition
            grouped[t.super_name].append(t.simple_name)

        # optional: sort simple_names per supertable
        return [
            (super_name, sorted(simple_names))
            for super_name, simple_names in grouped.items()
        ]

    def _prune_files(
        self,
        super_name: str,
        simple_name: str,
        raw_keys: List[str],
        stats_df: Optional["polars.DataFrame"],
        profiler: Optional[Profiler] = None,
        *,
        rows_of: Optional[Dict[str, int]] = None,
        never_ruled_out: Collection[str] = (),
        unsafe_float_files: Collection[str] = (),
        share_columns: Collection = (),
    ) -> List[str]:
        """Narrow *raw_keys* to those that could satisfy the query predicates.

        Takes the already-loaded *stats_df* (loaded once per table by
        :meth:`estimate` and shared with projection sizing) rather than a path,
        so the artifact is read at most once.  Returns *raw_keys* unchanged
        whenever pruning is disabled, there's no stats artifact, or the query
        carries no usable constraint for this table — and never raises (a
        pruning failure must not break a read).

        *profiler*, when supplied, accumulates the same IO/pruning counters the
        write path emits (``read_pruned_files``) so the read monitoring payload
        can surface them.

        A predicate on a column the reader is not shown of this table (by its
        role, ``reader_views``, or by *share_columns*, the ``_allowed_columns``
        of the snapshots the files are listed from) rules no file out: see
        ``bounds_on_columns_shown``.
        """
        if self.fullscan:
            logger.debug(
                f"[estimate.prune] fullscan: retaining all {len(raw_keys)} "
                f"file(s) for {super_name}.{simple_name}"
            )
            return raw_keys
        if not settings.SUPERTABLE_READ_PRUNING_ENABLED:
            return raw_keys
        if stats_df is None or not raw_keys:
            return raw_keys
        occurrences = self.predicate_constraints.get(
            (super_name.lower(), simple_name.lower())
        )
        if not occurrences:
            return raw_keys
        try:
            occurrences = bounds_on_columns_shown(
                occurrences, self.reader_views.get((super_name, simple_name), ()), share_columns)
            return prune_files_by_predicates(
                raw_keys, stats_df, occurrences, profiler=profiler,
                rows_of=rows_of, never_ruled_out=never_ruled_out,
                unsafe_float_files=unsafe_float_files,
            )
        except Exception as e:
            logger.warning(f"[estimate.prune] pruning skipped for {super_name}.{simple_name}: {e}")
            return raw_keys

    def _order_files(
        self,
        super_name: str,
        simple_name: str,
        files: List[str],
        stats_df: Optional["polars.DataFrame"],
        order_by: Optional[Tuple[str, bool]],
        every_column: bool,
    ) -> Optional[List[str]]:
        """*files* in the order of the column the query takes its first rows
        by, or ``None`` when they are to be read as listed.

        ``None`` whenever there is nothing to order by, no statistics, or the
        statistics cannot show that the read returns the same columns either
        way (``processing.order_files_by_stats``).  Never raises: the order is
        a hint to the engine, and a failure to work it out must not break a
        read.
        """
        if order_by is None or stats_df is None or len(files) < 2:
            return None
        try:
            column, descending = order_by
            ordered = order_files_by_stats(files, stats_df, column, bool(descending), every_column)
        except Exception as e:
            logger.warning(f"[estimate.order] files left as listed for {super_name}.{simple_name}: {e}")
            return None
        return None if ordered is files or ordered == files else ordered

    @staticmethod
    def _dates_and_zones(
        files: List[str],
        stats_df: Optional["polars.DataFrame"],
        schema_types: Dict[str, str],
        legacy_physical_names=(),
        confirmed_zoned: Optional[Set[str]] = None,
    ) -> Tuple[Optional[Tuple[str, ...]], Optional[Tuple[str, ...]]]:
        """``(columns_of_dates, columns_with_a_zone)`` of a table's *files*
        for ``SuperSnapshot``; ``(None, None)`` where the statistics do not
        say.

        A timestamp whose zone is missing from older statistics may have a
        zone. The declaration describes the last write and can differ from
        the actual file type.
        """
        told = columns_of_dates_and_zones(files, stats_df)
        if told is None:
            return None, None
        dates, with_zone, not_recorded = told
        zoned = set(with_zone) | not_recorded
        types = {fold_column_name(str(name)): str(kind) for name, kind in (schema_types or {}).items()}

        def has_a_zone(kind: str) -> bool:
            # as the schema writes a type: Datetime(time_unit='us', time_zone='UTC'),
            # also inside a struct or a list
            return _A_ZONE_IN_A_TYPE.search(kind) is not None

        for name, kind in types.items():
            if has_a_zone(kind):
                zoned.add(name)
        # Older files may hold a user column under a case variant of a
        # system column. That user column is visible under a numbered suffix.
        legacy_user_names = {fold_column_name(name) for name in legacy_physical_names
                             if name not in SYSTEM_COLUMNS}
        hidden = SYSTEM_COLUMNS - legacy_user_names
        zoned -= hidden
        if confirmed_zoned is not None:
            confirmed_zoned.update(with_zone - hidden)
        return dates, tuple(sorted(zoned))

    # ----------------------- projection-aware sizing -----------------------

    # Rough per-value byte widths for the type-width *fallback* (used only when
    # per-column ``compressed_bytes`` are unavailable — e.g. a stats file that
    # predates the column, or no stats artifact at all).  Substring-matched
    # against the stored (DuckDB/polars) type name, most-specific first.
    _STRING_AVG_WIDTH = 16

    def _type_width(self, type_name: Optional[str]) -> int:
        """Estimated on-disk bytes-per-value for a column type (fallback only)."""
        t = (type_name or "").strip().lower()
        if not t:
            return 8
        if "bool" in t:
            return 1
        if "timestamp" in t or "datetime" in t:
            return 8
        if "date" in t:
            return 4
        if any(s in t for s in ("varchar", "char", "utf8", "string", "text",
                                "json", "blob", "binary", "bytea")):
            return self._STRING_AVG_WIDTH
        if "double" in t or "float64" in t:
            return 8
        if "float" in t or "real" in t:
            return 4
        if "decimal" in t or "numeric" in t:
            return 8
        if "bigint" in t or "int64" in t or "long" in t:
            return 8
        if "smallint" in t or "int16" in t:
            return 2
        if "tinyint" in t or "int8" in t:
            return 1
        if "int" in t:
            return 4
        return 8

    def _selected_columns(self, super_name: str, simple_name: str) -> Optional[Set[str]]:
        """Lowercased set of user columns this query projects from the table.

        Returns ``None`` to mean "every column" — i.e. ``SELECT *`` / ``t.*``
        (an empty ``TableDefinition.columns``), an unrecognised table, or a
        projection that resolves to only system columns.  In every ``None`` case
        the caller uses the whole-file size (no projection savings), which is
        the safe over-estimate.  System columns (``__rowid__`` / ``__timestamp__``)
        are stripped: the read view hides them, so they're never scanned.
        """
        key = (super_name.lower(), simple_name.lower())
        selected: Set[str] = set()
        matched = False
        for t in self.tables:
            if (t.super_name.lower(), t.simple_name.lower()) != key:
                continue
            matched = True
            if not t.columns:          # [] => SELECT * / t.* => whole table
                return None
            for c in t.columns:
                cl = fold_column_name(c)
                if cl not in (ROWID_COL, TIMESTAMP_COL):
                    selected.add(cl)
        if not matched or not selected:
            return None
        return selected

    def _projected_bytes_index(
        self,
        stats_df: Optional["polars.DataFrame"],
        selected_cols: Set[str],
    ) -> Tuple[Set[str], Dict[str, int]]:
        """Sum per-column ``compressed_bytes`` for the selected columns per file.

        Returns ``(tier3_files, proj)`` where *proj* maps a file path to the
        summed on-disk bytes of its selected columns, and *tier3_files* is the
        subset of files for which that sum is *trustworthy* — every matched row
        carried a non-NULL ``compressed_bytes``.  A file with any NULL (an older
        carried-forward row) is omitted so the caller falls back to a whole-file
        ratio rather than under-counting it as zero.

        The sums depend on the frame and on the columns, so they are made once
        for a frame and kept with it (``processing.stats_derived``): what is
        returned is shared between reads and is not to be changed.
        """
        if (
            stats_df is None
            or stats_df.height == 0
            or "compressed_bytes" not in stats_df.columns
        ):
            return set(), {}
        return stats_derived(
            stats_df, ("projected bytes", frozenset(selected_cols)),
            lambda: self._sum_projected_bytes(stats_df, selected_cols),
        )

    @staticmethod
    def _sum_projected_bytes(
        stats_df: "polars.DataFrame",
        selected_cols: Set[str],
    ) -> Tuple[Set[str], Dict[str, int]]:
        """``_projected_bytes_index``, worked out of the frame."""
        refuse_a_pool_without_threads("A read that looks up the statistics of its files")
        sel = (
            stats_df.select(["file_path", "column_name", "compressed_bytes"])
            .with_columns(polars.col("column_name").str.to_lowercase().alias("__cn"))
            .filter(polars.col("__cn").is_in(list(selected_cols)))
        )
        if sel.height == 0:
            return set(), {}
        agg = sel.group_by("file_path").agg(
            [
                polars.col("compressed_bytes").sum().alias("__b"),
                polars.col("compressed_bytes").is_null().sum().alias("__nulls"),
            ]
        )
        tier3_files: Set[str] = set()
        proj: Dict[str, int] = {}
        for r in agg.iter_rows(named=True):
            if int(r["__nulls"] or 0) == 0:
                fp = r["file_path"]
                tier3_files.add(fp)
                proj[fp] = int(r["__b"] or 0)
        return tier3_files, proj

    def _ratio_bytes(
        self,
        file_key: str,
        key_size: Dict[str, int],
        selected_cols: Set[str],
        schema_types: Dict[str, str],
    ) -> int:
        """Fallback size: scale the whole-file bytes by the selected columns'
        type-width share of the table schema.  Used only when precise
        per-column ``compressed_bytes`` are unavailable for *file_key*."""
        full = int(key_size.get(file_key, 0))
        if full <= 0 or not schema_types:
            return full
        all_cols = {
            c: ty for c, ty in schema_types.items()
            if c not in (ROWID_COL, TIMESTAMP_COL)
        }
        total_w = sum(self._type_width(ty) for ty in all_cols.values())
        if total_w <= 0:
            return full
        sel_w = sum(self._type_width(all_cols[c]) for c in selected_cols if c in all_cols)
        if sel_w <= 0:
            return full
        return int(full * sel_w / total_w)

    # ----------------------- main API -----------------------
    def estimate(self) -> Reflection:
        """
        Returns a dict with keys: STORAGE_TYPE, BYTES_AFFECTED, FILE_LIST.
        Performs RBAC check and column validation.
        """
        self.timer = Timer()
        if self.plan_stats is None:
            self.plan_stats = PlanStats()

        # One profiler for the whole estimate; threaded into _prune_files so the
        # stats-cache and pruned-file counters mirror the write-path convention.
        prune_profiler = Profiler()

        supers: List[SuperSnapshot] = []
        # Filled below, per table; emptied first so a second estimate() on this
        # object cannot hand out the snapshots of the first.
        self.resolved_snapshots = {}
        self.share_markers_not_taken = {}
        # The lakes found by this call, and by no call before it.
        self._roots_read = set()
        reflection_file_size = 0        # projected (selected-column) bytes — routing
        reflection_file_size_raw = 0    # whole-file bytes — physical footprint
        max_freshness_ms = 0
        files_before_prune = 0
        files_pruned = 0
        files_kept = 0
        files_ordered_by: List[str] = []

        super_map = self._get_supertable_map()

        # While the engine has not said that it reads in UTC, each table's
        # DATE columns and zoned timestamps are worked out for it (see
        # SuperSnapshot.columns_of_dates).  In UTC nothing is.
        dates_matter = not session_timezone_is_utc()

        # Discover snapshots
        for super_name, tables in super_map:
            # The catalog is read ONCE per super_name, for all its tables in
            # this query: their leaves by name, or the whole lake's listing
            # where a name cannot answer (see _snapshots_by_table).
            snapshots_by_table = self._snapshots_by_table(super_name, tables)

            for simple_name in tables:
                snapshots = snapshots_by_table[simple_name]
                # Never created here, and asked for its root unless this
                # estimate has just found it: see _open_lake.
                super_table = self._open_lake(super_name)

                declared_types: Dict[str, str] = {}
                schema_types: Dict[str, str] = {}
                raw_keys: List[str] = []
                key_size: Dict[str, int] = {}
                uncertified = {}
                has_predicate = bool(
                    self.predicate_constraints.get((super_name.lower(), simple_name.lower()))
                )
                uses_pruning = has_predicate and not self.fullscan and settings.SUPERTABLE_READ_PRUNING_ENABLED
                rows_of = {} if uses_pruning else None
                stats_file: Optional[str] = None

                current_version = 0
                current_snapshot_data = None
                share_columns: List = []
                for snapshot in snapshots:
                    ts = int(snapshot.get("last_updated_ms", 0))
                    if ts > max_freshness_ms:
                        max_freshness_ms = ts
                    current_snapshot_path = snapshot["path"]
                    policy_snapshot = self.policy_snapshots.get((super_name, simple_name))
                    current_snapshot_data = policy_snapshot[1] if policy_snapshot else snapshot.get("payload")
                    if not (isinstance(current_snapshot_data, dict) and isinstance(
                            current_snapshot_data.get("resources"), list)):
                        current_snapshot_data = super_table.read_simple_table_snapshot(current_snapshot_path)
                    not_taken = share_markers_a_read_does_not_take(snapshot, current_snapshot_data)
                    if not_taken:
                        self.share_markers_not_taken.setdefault(
                            (super_name, simple_name), []).extend(not_taken)
                    if current_snapshot_data.get("_allowed_columns") is not None:
                        share_columns.append(current_snapshot_data["_allowed_columns"])

                    current_version = current_snapshot_data.get("snapshot_version", 0)
                    current_schema = self._schema_to_dict(current_snapshot_data.get("schema", {}))
                    # Retain name->type for the projection ratio fallback. First
                    # writer wins for a given column (schemas are stable per table).
                    for column, kind in current_schema.items():
                        declared_types.setdefault(column, kind)
                        schema_types.setdefault(fold_column_name(column), kind)
                    sf = current_snapshot_data.get("stats_file")
                    if sf:
                        stats_file = sf

                    resources = current_snapshot_data.get("resources", []) or []
                    for resource in resources:
                        file_key = resource.get("file")
                        if not file_key:
                            continue
                        raw_keys.append(file_key)
                        key_size[file_key] = int(resource.get("file_size", 0))
                        if resource.get("float_statistics") != SAFE_FLOAT_STATISTICS:
                            uncertified[file_key] = resource.get("columns")
                        if rows_of is not None:
                            rows_of[file_key] = resource.get("rows")

                # Which columns does the query actually read? None => SELECT *
                # (whole table, no projection savings).
                selected_cols = self._selected_columns(super_name, simple_name)
                need_projection = (
                    selected_cols is not None
                    and settings.SUPERTABLE_READ_PROJECTION_SIZING_ENABLED
                )

                # The column the query takes its first rows by, when it has
                # that shape (ORDER BY column LIMIT n over this one table).
                # Not under fullscan: that read hands over every file as
                # listed, and is what a pruned and ordered read is compared with.
                order_by = None
                if settings.SUPERTABLE_READ_FILE_ORDER_ENABLED and not self.fullscan:
                    order_by = self.scan_order.get((super_name.lower(), simple_name.lower()))

                # Load the stats artifact ONCE per table and reuse it for
                # predicate pruning, projection sizing, the file order and
                # the columns that are not of one type in every file
                # (cache-backed: a repeated read of the same table is a memory
                # hit). Only load when at least one consumer needs it.  The
                # last of them is every read of two files or more: a column
                # of two types is compared wrongly wherever the query, or
                # the row filter of a role or share, compares it.  A single
                # file is asked for a time of day (``may_hold_a_time``).
                stats_df: Optional["polars.DataFrame"] = None
                if stats_file and (need_projection or has_predicate or order_by
                                   or len(raw_keys) > 1
                                   or (dates_matter and raw_keys)
                                   or (raw_keys and may_hold_a_time(current_snapshot_data))):
                    stats_df = load_stats(stats_file, allow_cache=True, profiler=prune_profiler)
                legacy_names = legacy_file_candidates(current_snapshot_data, stats_df)

                # Read-path pruning: drop raw keys whose stats prove they cannot
                # satisfy the query's WHERE before resolving them to scan URLs.
                # The span accumulates the wall-clock of the whole pruning step
                # (predicate eval) across every table in the query.
                with prune_profiler.span("read.prune"):
                    survivors = self._prune_files(
                        super_name, simple_name, raw_keys, stats_df,
                        profiler=prune_profiler, rows_of=rows_of,
                        never_ruled_out=legacy_names,
                        unsafe_float_files=uncertified,
                        share_columns=share_columns,
                    )
                files_before_prune += len(raw_keys)
                files_pruned += len(raw_keys) - len(survivors)
                files_kept += len(survivors)

                # Projection-aware size: a query selecting specific columns scans
                # only those columns' on-disk (compressed) chunks, not the whole
                # multi-column file. Precise path sums per-column compressed_bytes
                # from the stats artifact; files predating that column (or with no
                # stats) fall back to a type-width ratio of the whole-file size.
                # SELECT * keeps every column (full file).
                tier3_files: Set[str] = set()
                proj: Dict[str, int] = {}
                if need_projection:
                    tier3_files, proj = self._projected_bytes_index(stats_df, selected_cols)

                # The same files in the order a top-N read is best handed
                # them, or None: as listed.  ``files`` itself stays as listed.
                in_read_order = self._order_files(
                    super_name, simple_name, survivors, stats_df, order_by,
                    every_column=selected_cols is None,
                )
                if in_read_order is not None:
                    files_ordered_by.append(
                        f"{simple_name}.{order_by[0]} {'DESC' if order_by[1] else 'ASC'}")

                parquet_files: List[str] = []
                for file_key in survivors:
                    parquet_files.append(self._to_duckdb_path(file_key))
                    full = int(key_size.get(file_key, 0))
                    reflection_file_size_raw += full
                    if not need_projection:
                        reflection_file_size += full
                    elif file_key in tier3_files:
                        reflection_file_size += proj.get(file_key, 0)
                    else:
                        reflection_file_size += self._ratio_bytes(
                            file_key, key_size, selected_cols, schema_types
                        )

                # SuperSnapshot is created ONCE per (super_name, simple_name) after
                # all snapshot iterations have accumulated their files and schema.
                # Creating it inside the loop caused duplicate SuperSnapshot entries
                # with cumulatively growing file lists (each iteration re-sharing the
                # same mutable parquet_files list), inflating total_reflections and
                # confusing the executor's snapshots_by_key lookup.
                if snapshots:
                    super_snapshot = SuperSnapshot(super_name=super_name, simple_name=simple_name,
                                                   simple_version=current_version, files=parquet_files,
                                                   columns=set(declared_types),
                                                   # Carried only so a resource-free table can still be
                                                   # given a typed empty relation; see all_have_files below.
                                                   column_types=declared_types)
                    if legacy_names:
                        super_snapshot.files_to_check_names = {
                            path: key for key, path in zip(survivors, parquet_files) if key in legacy_names
                        }
                        super_snapshot.legacy_physical_names = recorded_file_column_names(stats_df)
                    if uncertified:
                        super_snapshot.unsafe_float_columns = uncertified_float_columns(
                            stats_df, {key: uncertified[key] for key in survivors if key in uncertified})
                    if in_read_order is not None:
                        # Resolved as the listed files are (a key resolves to
                        # one path: the listed list's own entry).
                        resolved = dict(zip(survivors, parquet_files))
                        super_snapshot.files_in_read_order = [resolved[k] for k in in_read_order]
                    # The columns these files do not all hold as one type,
                    # named as a reader of the files in the order it is
                    # handed them names them; None where the statistics do
                    # not say (processing.columns_of_several_types).
                    read_in_turn = in_read_order if in_read_order is not None else survivors
                    decimal_metadata = {}
                    super_snapshot.columns_of_several_types = columns_of_several_types(
                        read_in_turn, stats_df, decimal_metadata=decimal_metadata, include_floats=True)
                    if (super_snapshot.columns_of_several_types is None and len(read_in_turn) == 1
                            and may_hold_a_time(current_snapshot_data)):
                        # Not described by the statistics: its footer says.
                        decimal_metadata = dict.fromkeys(read_in_turn)
                    if decimal_metadata:
                        super_snapshot.decimal_scan_metadata = {
                            path: (key, decimal_metadata[key])
                            for key, path in zip(survivors, parquet_files)
                        }
                    if dates_matter:
                        confirmed_zoned = set()
                        (super_snapshot.columns_of_dates,
                         super_snapshot.columns_with_a_zone) = self._dates_and_zones(
                            read_in_turn, stats_df, declared_types, super_snapshot.legacy_physical_names,
                            confirmed_zoned=confirmed_zoned)
                        super_snapshot.confirmed_zoned_columns = frozenset(confirmed_zoned)
                        if self.has_quantified_comparison:
                            (super_snapshot.columns_held, super_snapshot.plain_columns) = columns_held(
                                read_in_turn, stats_df)
                    if (super_snapshot.columns_held is None
                            and (share_columns or self.reader_views.get((super_name, simple_name)))
                            and not schema_covers_the_files(current_snapshot_data)):
                        # A column the reader may not see is one the files
                        # hold; this schema may not list it (utils.hidden_names).
                        super_snapshot.columns_held = columns_held(read_in_turn, stats_df)[0]
                    supers.append(super_snapshot)

                    # Keep the snapshot these files were listed from, for the
                    # reader.  The deletion vector and a share row filter live
                    # in the same snapshot as the file list and only mean
                    # anything together with it: a compaction clears the vector
                    # as it rewrites the files, and an upsert grows the vector
                    # as it adds one.  The reader used to fetch the leaf a
                    # second time for them, so a commit between the two reads
                    # paired these files with the next snapshot's vector, and
                    # every row deleted so far came back (or a row just
                    # upserted went missing) for that one read.
                    #
                    # Attach controls only to the same named snapshot that
                    # supplied the file list.
                    if (len(snapshots) == 1
                            and isinstance(current_snapshot_data, dict)
                            and str(snapshots[0].get("table_name", "")).lower()
                            == simple_name.lower()):
                        self.resolved_snapshots[(super_name, simple_name)] = current_snapshot_data

        # Validate requested columns
        missing_info = get_missing_columns(self.tables, supers)

        # Total parquet files across all selected snapshots
        total_reflections = sum(len(s.files) for s in supers)

        # Ensure every selected snapshot is readable: it either has files to
        # scan, or it declares a schema from which a typed empty relation can be
        # built.
        #
        # A table with no files is not an error by itself. DataWriter accepts an
        # empty input and publishes a snapshot carrying a schema and
        # ``resources: {}``, so an existing table can legitimately have nothing
        # to scan — and refusing it meant an existing empty table could not be
        # read at all, not even ``SELECT COUNT(*)``, which should return 0.
        #
        # This does not weaken the check into "always pass". A snapshot with
        # neither files nor a declared schema still fails, and an empty file
        # list cannot arise any other way: the read-path pruner deliberately
        # never prunes to zero (prune_files_by_predicates, processing.py) so
        # that "no files" means "no resources" and not "everything was pruned".
        all_readable = all(bool(s.files) or bool(s.column_types) for s in supers)

        if not supers or missing_info or not all_readable:
            if not supers:
                msg = "No snapshots selected."
            elif missing_info:
                # missing_info: List[(super_name, table_name, Set[missing_cols])]
                details = []
                for super_name, table_name, cols in missing_info:
                    cols_str = ", ".join(sorted(cols))
                    details.append(f"{super_name}.{table_name}: {cols_str}")
                msg = "Missing required column(s): " + " | ".join(details)
            else:  # not all_readable
                msg = (
                    "No parquet files and no declared schema for one or more "
                    "selected tables."
                )

            logger.warning(msg)
            raise RuntimeError(msg)

        self.timer.capture_and_reset_timing(event="ESTIMATE")

        self.plan_stats.add_stat({"REFLECTIONS": total_reflections})
        # REFLECTION_SIZE is the projected (selected-column) size that drives
        # engine routing; REFLECTION_SIZE_RAW is the whole-file footprint, kept
        # for observability so the two are comparable in the plans payload.
        self.plan_stats.add_stat({"REFLECTION_SIZE": reflection_file_size})
        self.plan_stats.add_stat({"REFLECTION_SIZE_RAW": reflection_file_size_raw})

        # Read-path pruning observability — only when pruning is engaged, so a
        # disabled-pruning read doesn't litter the payload with noise. Mirrors
        # the write path: surface the count effect plus the profiler's IO/cache
        # counters (stats_cache_hit/miss, read_pruned_files).
        if settings.SUPERTABLE_READ_PRUNING_ENABLED:
            self.plan_stats.add_stat({"FILES_BEFORE_PRUNE": files_before_prune})
            self.plan_stats.add_stat({"FILES_PRUNED": files_pruned})
            self.plan_stats.add_stat({"FILES_KEPT": files_kept})
            self.plan_stats.add_stat({
                "PRUNE_DURATION_MS": round(
                    prune_profiler.timings.get("read.prune", 0.0) * 1000, 3
                )
            })
            prune_counts = prune_profiler.emit_counts()
            if prune_counts:
                self.plan_stats.add_stat({"PRUNE_COUNTS": prune_counts})

        # Only when a table's files were handed over in another order than
        # listed: which table, by which column, in which direction.
        if files_ordered_by:
            self.plan_stats.add_stat({"FILES_ORDERED_BY": ", ".join(files_ordered_by)})

        return Reflection(
            storage_type=type(self.storage).__name__,
            reflection_bytes=int(reflection_file_size),
            total_reflections=total_reflections,
            supers=supers,
            freshness_ms=max_freshness_ms,
        )

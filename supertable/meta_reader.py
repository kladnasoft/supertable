import os

from supertable.config.settings import settings
import logging
import json
import time
import threading
from collections import OrderedDict
from datetime import datetime
from typing import List, Optional, Dict, Any, Set, Tuple

from supertable.errors import SuperTableNotFoundError, TableNotFoundError
from supertable.odata.row_identity import (
    ROWID_COLUMN,
    count_rows_without_id,
    identity_column_present,
    verify_stable_identity,
)
from supertable.rbac.access_control import (
    check_meta_access,
    granted_table_names,
    resolve_role_access_context,
    resolve_table_policy,
    visible_columns_for_policy,
)
from supertable.rbac.permissions import Permission
from supertable.redis_catalog import RedisCatalog, scan_pages
from supertable import redis_keys as RK

from supertable.super_table import SuperTable
from supertable.simple_table import SimpleTable

logger = logging.getLogger(__name__)


# Bounded LRU cache to de-duplicate bursty reflection calls.
_SUPER_META_CACHE_MAX = 256
_SUPER_META_CACHE: OrderedDict[str, Tuple[int, float, dict, Dict[str, Any]]] = OrderedDict()
_SUPER_META_CACHE_LOCK = threading.Lock()

def _super_meta_cache_ttl_s() -> float:
    val = settings.SUPERTABLE_SUPER_META_CACHE_TTL_S
    if not val:
        return 1.0
    try:
        ttl = float(val)
    except Exception:
        return 1.0
    return max(0.0, ttl)


def _prune_dict(d: Dict[str, Any], keys_to_remove: Set[str]) -> Dict[str, Any]:
    """Return a shallow copy of d with selected keys removed (non-mutating)."""
    return {k: v for k, v in d.items() if k not in keys_to_remove}

def _get_redis_items(pattern) -> List[str]:
    """
    Get all tables for this super table by scanning Redis keys.

    Each key is returned once.  SCAN may return a key a second time when the
    keyspace is resized between two calls of one iteration, and
    ``list_supers`` / ``list_tables`` name one lake or table per key: a
    repeated key was a lake or a table listed twice.

    Raises when Redis cannot be read to the end of the listing: an empty list
    said that there are no lakes and no tables.
    """
    items = []
    seen = set()
    for keys in scan_pages(RedisCatalog().r, pattern, 1000):
        for key in keys:
            # Handle both bytes and string keys
            if isinstance(key, bytes):
                key_str = key.decode('utf-8')
            else:
                key_str = str(key)

            if key_str in seen:
                continue
            seen.add(key_str)
            items.append(key_str)
    return items




def _try_parse_leaf_meta(raw: Any) -> Optional[Dict[str, Any]]:
    """Best-effort JSON decode for Redis leaf values (bytes/str)."""
    if raw is None:
        return None
    try:
        if isinstance(raw, (bytes, bytearray)):
            raw_s = raw.decode("utf-8")
        else:
            raw_s = str(raw)
        raw_s = raw_s.strip()
        if not raw_s:
            return None
        # Most leaf values are JSON payloads.
        return json.loads(raw_s)
    except Exception:
        return None


def _leaf_to_snapshot_like(meta: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """
    Return a dict that looks like SimpleTable snapshot data if the Redis leaf already stores it.
    This is an optimization to avoid hitting object storage for reflection endpoints.
    """
    if not isinstance(meta, dict):
        return None
    if isinstance(meta.get("resources"), list):
        return meta

    payload = meta.get("payload")
    if isinstance(payload, dict):
        if isinstance(payload.get("resources"), list):
            return payload
        snapshot = payload.get("snapshot")
        if isinstance(snapshot, dict) and isinstance(snapshot.get("resources"), list):
            return snapshot
    data = meta.get("data")
    if isinstance(data, dict) and isinstance(data.get("resources"), list):
        return data
    snapshot = meta.get("snapshot")
    if isinstance(snapshot, dict) and isinstance(snapshot.get("resources"), list):
        return snapshot
    return None


def _cols_count(snapshot: Any) -> int:
    """A table's column count, from its snapshot.

    For a table with files, the distinct column names across the resources
    whose ``columns`` is a list (of names, or of ``{"name": ...}`` items).
    Without a single name, the largest integer ``columns`` a resource records,
    which is what the writer stores.

    A table without files (``resources`` empty, or not a list, which
    ``get_super_meta`` counts as no files) counts the columns its ``schema``
    declares, in the shapes the reader takes (``DataEstimator._schema_to_dict``):
    a ``{name: type}`` object, or a list of ``{"name": ...}`` items. Such a
    version declares its table's columns there: an empty write to a table
    without files publishes one, and so does dataisland-core's rollback to
    version 0, which keeps the columns of the version it replaces. The reader
    serves them as a typed empty relation, so counting only resources reported
    those tables as having no columns. 0 for a table with neither.

    ``get_super_meta`` reports this per table and ``get_table_stats`` per item,
    so the two cannot disagree.
    """
    if not isinstance(snapshot, dict):
        return 0
    resources = snapshot.get("resources")
    if not isinstance(resources, list) or not resources:
        schema = snapshot.get("schema")
        if isinstance(schema, dict):
            return len(schema)
        if isinstance(schema, list):
            return len({str(item["name"]) for item in schema
                        if isinstance(item, dict) and item.get("name") is not None})
        return 0
    names = set()
    widest = 0
    for res in resources:
        if isinstance(res, dict):
            cols = res.get("columns")
            if isinstance(cols, list):
                for cn in cols:
                    if isinstance(cn, str):
                        names.add(cn)
                    elif isinstance(cn, dict) and cn.get("name"):
                        names.add(cn["name"])
            elif isinstance(cols, (int, float)) and int(cols) > widest:
                widest = int(cols)
    return len(names) if names else widest


#: Keys a linked share's leaf or snapshot carries. Its rows, and their rowids,
#: are the provider lake's, served under the provider's filter and mask.
_LINKED_SHARE_MARKERS = frozenset({
    "_linked_share", "_provider_org", "_row_filter", "_allowed_columns",
})


def _carries_linked_share(*documents: Any) -> bool:
    """Whether any of *documents* carries a linked-share marker."""
    return any(
        isinstance(doc, dict) and not _LINKED_SHARE_MARKERS.isdisjoint(doc)
        for doc in documents
    )


def _is_system_column(name: str) -> bool:
    """``__rowid__``, ``__timestamp__`` and any other ``__*__`` column."""
    return len(name) > 4 and name.startswith("__") and name.endswith("__")


def _schema_to_dict(schema_obj: Any) -> Dict[str, Any]:
    """Normalize schema representations into a {name: type} dict."""
    if isinstance(schema_obj, dict):
        return schema_obj
    if isinstance(schema_obj, list):
        out: Dict[str, Any] = {}
        for item in schema_obj:
            if isinstance(item, dict):
                # Common form: [{name,type}, ...]
                name = item.get("name")
                if name is not None:
                    out[str(name)] = item.get("type")
                    continue
                # Fallback: single-key dict
                if len(item) == 1:
                    k = next(iter(item.keys()))
                    out[str(k)] = item.get(k)
        return out
    return {}



class MetaReader:
    """
    Read-only metadata helper for SuperTable & SimpleTable.
    Optimized for Redis-based metadata with minimal locking.
    """

    def __init__(self, super_name: str, organization: str):
        # ``MetaReader`` is read-only by contract — opening one against a
        # missing supertable must surface ``SuperTableNotFoundError``
        # rather than silently bootstrap an empty supertable as a side
        # effect of constructing this object.
        self.super_table = SuperTable(
            super_name=super_name,
            organization=organization,
            create_if_missing=False,
        )
        self.catalog = RedisCatalog()
        # role_name -> RoleAccessContext, for get_odata_table_schema.
        self._odata_role_contexts: Dict[str, Any] = {}


    def _get_all_tables(self) -> List[str]:
        """Get all tables for this super table via catalog (replica-aware).

        Raises when they cannot all be listed: an empty or a shorter list said
        that the lake holds no more.
        """
        tables = []
        seen = set()
        for key in self.catalog.scan_leaf_keys(
            self.super_table.organization,
            self.super_table.super_name,
            count=1000,
        ):
            key_str = key if isinstance(key, str) else key.decode('utf-8')
            table_name = key_str.rsplit("meta:leaf:doc:", 1)[-1]
            if table_name and table_name not in seen:
                seen.add(table_name)
                tables.append(table_name)
        return tables

    def _meta_scope(self, table_name: str) -> str:
        """The access scope for a metadata read of *table_name*.

        ``table_name == super_name`` is this module's sentinel for "the whole
        lake": the aggregate branches fan out over :meth:`_get_all_tables` and
        merge metadata from every table in it. Checking that against the
        role's *table* map under the *lake's* name was a namespace confusion
        — it handed the cross-table aggregate to any role holding a table
        coincidentally named after the lake.

        Scoping the aggregate to ``"*"`` is equivalent-or-tighter for every
        other role, because ``_resolve_table_entry`` is
        ``get(table_name) or get("*")``: a role without a table named after
        the lake already fell through to the wildcard entry. The only
        behaviour that changes is the coincidence.
        """
        return "*" if table_name == self.super_table.super_name else table_name

    def get_tables(self, role_name: str) -> List[str]:
        """Tables in this SuperTable that *role_name* may see.

        A per-item denial filters that table out rather than failing the call:
        "which tables can I see" has a correct answer even when it is a subset,
        and the caller asked for a list, not for one named table.

        Only ``PermissionError`` filters. This previously caught every
        exception, so a Redis failure mid-check dropped the table from the
        result as if the role were not allowed to see it — an infrastructure
        outage was indistinguishable from a narrow grant, and the caller got
        a short list with no indication anything had gone wrong.
        """
        tables = self._get_all_tables()
        result = []
        for table in tables:
            try:
                check_meta_access(super_name=self.super_table.super_name, organization=self.super_table.organization,
                              role_name=role_name, table_name=table)
                result.append(table)
            except PermissionError:
                logger.warning(f"No permission for the user: {role_name} to table: {table}")

        return result

    def _visible_tables(self, role_tables: dict) -> List[str]:
        tables = self._get_all_tables()
        return granted_table_names(role_tables, tables) if isinstance(role_tables, dict) else tables

    def get_table_schema(self, table_name: str, role_name: str) -> Optional[List[Dict[str, Any]]]:
            """Schema of one named table.

            Raises ``PermissionError`` when the role lacks META on it. This
            used to log and return ``None``, which a caller could not tell
            apart from "the table has no schema" — so an API layer mapping
            exceptions to 403 returned 200 with an empty body instead, and
            the client read a denial as an absence.
            """
            role_tables = check_meta_access(
                super_name=self.super_table.super_name,
                organization=self.super_table.organization,
                role_name=role_name,
                table_name=self._meta_scope(table_name),
                return_policy=True,
            )

            schema_items: Set[Tuple[str, Any]] = set()

            if table_name == self.super_table.super_name:
                # Aggregate schema across all simple tables (prefer Redis leaf payload; fallback to storage).
                tables = self._visible_tables(role_tables)
                leaf_keys: List[str] = [
                    RK.meta_leaf(self.super_table.organization, self.super_table.super_name, t)
                    for t in tables
                ]
                try:
                    raws = self.catalog.r.mget(leaf_keys) if leaf_keys else []
                except Exception:
                    # Each table is then asked for by itself below.  With no
                    # answers here the lake's schema came out empty.
                    raws = [None for _ in tables]

                for t, raw in zip(tables, raws):
                    try:
                        leaf_meta = _try_parse_leaf_meta(raw)
                        st_data = _leaf_to_snapshot_like(leaf_meta or {}) if isinstance(leaf_meta, dict) else None
                        if st_data is None:
                            simple_table = SimpleTable(
                                self.super_table, t, create_if_missing=False,
                            )
                            st_data, _ = simple_table.get_simple_table_snapshot()

                        schema = _schema_to_dict((st_data or {}).get("schema", {}))
                        for key, value in schema.items():
                            schema_items.add((key, value))
                    except (FileNotFoundError, KeyError, TableNotFoundError) as e:
                        logger.debug("Failed to read schema for table %s: %s", t, e)
                        continue
            else:
                # Single table (prefer Redis leaf payload; fallback to storage).
                try:
                    raw = self.catalog.r.get(
                        RK.meta_leaf(self.super_table.organization, self.super_table.super_name, table_name)
                    )
                    leaf_meta = _try_parse_leaf_meta(raw)
                    st_data = _leaf_to_snapshot_like(leaf_meta or {}) if isinstance(leaf_meta, dict) else None

                    if st_data is None:
                        simple_table = SimpleTable(
                            self.super_table, table_name, create_if_missing=False,
                        )
                        st_data, _ = simple_table.get_simple_table_snapshot()

                    schema = _schema_to_dict((st_data or {}).get("schema", {}))
                    for key, value in schema.items():
                        schema_items.add((key, value))
                except (FileNotFoundError, KeyError, TableNotFoundError) as e:
                    logger.debug("Failed to read schema for table %s: %s", table_name, e)
                    return [{}]

            distinct_schema = dict(sorted(schema_items))
            return [distinct_schema]

    def get_odata_table_schema(
            self, table_name: str, role_name: str,
    ) -> Optional[List[Dict[str, Any]]]:
        """Schema of one table that can back keyed OData, or ``None``.

        dataisland-core's OData service calls this for every entity set it
        lists in ``$metadata`` and for every page it serves, and keys each
        entity on the row's ``__rowid__``. So a table qualifies only when its
        rowids can be trusted as keys and the role can read them:

        * it is one table, not the lake's aggregate (``table_name`` equal to
          the SuperTable's name), whose tables each count their own rowids;
        * the role's policy covers it and allows access;
        * it exists and is not a linked share, whose rows and rowids are the
          provider lake's;
        * its snapshot proves the rowid contract (``verify_stable_identity``:
          a watermark, no more live rows than ids reserved, and an id in
          every row) and its schema carries ``__rowid__``. The footers of data
          files an older release wrote are read for that, once in a process;
        * the role's column policy grants ``__rowid__``, which the service
          selects with every page;
        * the role sees at least one other column.

        Returns ``[{column: type}]`` like :meth:`get_table_schema`, sorted,
        with the columns the role's policy lets it read (include minus
        exclude) and no ``__*__`` system column. The policy is read as the
        SQL read path reads it, ``columns`` None being every column and
        ``exclude_columns`` None excluding none. A table that fails a
        condition, whose policy holds a column list of another shape, or
        whose schema has columns differing only in case, is ``None`` rather
        than an error, so one table cannot fail a feed of many. A role that
        may not read metadata at all (unknown, disabled, no META) raises
        ``PermissionError``, as :meth:`get_super_meta` does.

        The leaf is read once, so the proof and the schema come from one
        snapshot. The role is resolved once per ``MetaReader``: the service
        asks about every table of a lake within one request, and a new
        ``MetaReader`` sees a changed role.
        """
        org = self.super_table.organization
        sup = self.super_table.super_name
        if table_name == sup:
            return None
        context = self._odata_role_contexts.get(role_name)
        if context is None:
            context = resolve_role_access_context(
                sup, org, role_name, Permission.META, "META data",
            )
            self._odata_role_contexts[role_name] = context
        try:
            entry = resolve_table_policy(context, table_name, "META data")
        except PermissionError:
            return None

        leaf = self.catalog.get_leaf(org, sup, table_name)
        if not isinstance(leaf, dict):
            return None
        snapshot = _leaf_to_snapshot_like(leaf)
        if snapshot is None:
            if not leaf.get("path"):
                return None
            try:
                snapshot = self.super_table.storage.read_json(leaf["path"])
            except FileNotFoundError:
                return None
        if (
            not isinstance(snapshot, dict)
            or _carries_linked_share(leaf, leaf.get("payload"), snapshot)
        ):
            return None
        schema = _schema_to_dict(snapshot.get("schema", {}))
        if not identity_column_present(schema):
            return None
        try:
            if not visible_columns_for_policy(entry, [ROWID_COLUMN], snapshot=snapshot, role_info=context.role_info):
                return None
            visible = visible_columns_for_policy(
                entry, [name for name in schema if not _is_system_column(str(name))],
                snapshot=snapshot, role_info=context.role_info,
            )
        except (PermissionError, ValueError):
            return None
        if not visible:
            return None
        if not verify_stable_identity(
                snapshot, count_rows_without_id(snapshot, self.super_table.storage)):
            return None
        return [dict(sorted((name, schema[name]) for name in visible))]

    def collect_simple_table_schema(self, schemas: set, table_name: str, role_name: str) -> None:
        """Add one table's schema tuple to *schemas*.

        Raises ``PermissionError`` when the role lacks META on the table. It
        used to return silently, leaving the caller's set short with no way
        to know a table had been skipped for access rather than for absence.
        """
        check_meta_access(
            super_name=self.super_table.super_name,
            organization=self.super_table.organization,
            role_name=role_name,
            table_name=table_name,
        )

        try:
            simple_table = SimpleTable(
                self.super_table, table_name, create_if_missing=False,
            )
            simple_table_data, _ = simple_table.get_simple_table_snapshot()
        except (FileNotFoundError, TableNotFoundError):
            logger.debug("Simple table snapshot missing for %s", table_name)
            return

        schema = simple_table_data.get("schema", {}) or {}
        schema_tuple = tuple(sorted(schema.items()))
        schemas.add(schema_tuple)

    def get_table_stats(self, table_name: str, role_name: str) -> List[Dict[str, Any]]:
        """Snapshot statistics for one named table.

        An item is the table's snapshot without ``previous_snapshot``,
        ``schema`` and ``location``, plus its ``cols_count``: the column count
        ``get_super_meta`` reports for the same table. It is counted from the
        whole snapshot, so a table without files counts the columns its
        ``schema`` declares though the item leaves the schema out.

        Raises ``PermissionError`` when the role lacks META on it. Returning
        ``[]`` made a denial look identical to an empty table, which for a
        stats endpoint is the difference between "you may not ask" and "the
        answer is nothing".
        """
        role_tables = check_meta_access(
            super_name=self.super_table.super_name,
            organization=self.super_table.organization,
            role_name=role_name,
            table_name=self._meta_scope(table_name),
            return_policy=True,
        )

        keys_to_remove = {"previous_snapshot", "schema", "location"}
        stats: List[Dict[str, Any]] = []

        if table_name == self.super_table.super_name:
            # Get all tables and their stats
            tables = self._visible_tables(role_tables)
            for table in tables:
                try:
                    st = SimpleTable(
                        self.super_table, table, create_if_missing=False,
                    )
                    st_data, _ = st.get_simple_table_snapshot()
                    stats.append({**_prune_dict(st_data, keys_to_remove),
                                  "cols_count": _cols_count(st_data)})
                except (FileNotFoundError, KeyError, TableNotFoundError):
                    logger.debug("Simple table snapshot missing for %s", table)
                    continue
        else:
            # Single table
            try:
                st = SimpleTable(
                    self.super_table, table_name, create_if_missing=False,
                )
                st_data, _ = st.get_simple_table_snapshot()
                stats.append({**_prune_dict(st_data, keys_to_remove),
                              "cols_count": _cols_count(st_data)})
            except (FileNotFoundError, KeyError, TableNotFoundError):
                logger.debug("Simple table snapshot missing for %s", table_name)
                return []

        return stats

    def get_super_meta(self, role_name: str) -> Optional[Dict[str, Any]]:

        debug_timings = settings.SUPERTABLE_DEBUG_TIMINGS
        t0 = time.perf_counter()

        # Checking meta access for the super table itself.
        #
        # Raises ``PermissionError`` on denial. It used to return ``None``,
        # which callers reasonably read as "no such SuperTable" — so a role
        # without META on a lake was told the lake did not exist, and any
        # caller that treated None as 404 reported the wrong thing.
        role_tables = check_meta_access(
            super_name=self.super_table.super_name,
            organization=self.super_table.organization,
            role_name=role_name,
            # Always the lake-level aggregate: the body below merges metadata
            # from every table via _get_all_tables(), so a lake-wide grant is
            # the honest requirement. See _meta_scope.
            table_name="*",
            return_policy=True,
        )

        t_access = time.perf_counter()

        root = self.catalog.get_root(org=self.super_table.organization, sup=self.super_table.super_name)
        t_root = time.perf_counter()

        ttl_s = _super_meta_cache_ttl_s()
        root_version = (root or {}).get("version", 0) if isinstance(root, dict) else 0
        cache_key = f"{self.super_table.organization}:{self.super_table.super_name}:{role_name}"
        if ttl_s > 0:
            now = time.monotonic()
            with _SUPER_META_CACHE_LOCK:
                cached = _SUPER_META_CACHE.get(cache_key)
                if cached is not None:
                    _SUPER_META_CACHE.move_to_end(cache_key)
            if cached is not None:
                cached_version, expires_at, cached_policy, cached_result = cached
                if cached_version == root_version and now < expires_at and cached_policy == role_tables:
                    t_end = time.perf_counter()
                    if debug_timings:
                        logger.info(
                            "[timing][get_super_meta] total_ms=%.2f access_ms=%.2f root_ms=%.2f scan_ms=%.2f mget_ms=%.2f tables=%d snapshots=%d snapshots_ms=%.2f max_snapshot_ms=%.2f max_snapshot_table=%s org=%s super=%s role_name=%s cache_hit=1",
                            (t_end - t0) * 1000.0,
                            (t_access - t0) * 1000.0,
                            (t_root - t_access) * 1000.0,
                            0.0,
                            0.0,
                            0,
                            0,
                            0.0,
                            0.0,
                            "",
                            self.super_table.organization,
                            self.super_table.super_name,
                            role_name[:12],
                        )
                    return cached_result

        # Get all tables from Redis
        tables = self._visible_tables(role_tables)
        t_scan = time.perf_counter()

        # Best-effort bulk fetch leaf metadata in one Redis roundtrip.
        leaf_payloads: List[Optional[Dict[str, Any]]] = []
        leaf_keys: List[str] = [
            RK.meta_leaf(self.super_table.organization, self.super_table.super_name, t)
            for t in tables
        ]
        t_mget0 = time.perf_counter()
        try:
            raws = self.catalog.r.mget(leaf_keys) if leaf_keys else []
            leaf_payloads = [_try_parse_leaf_meta(r) for r in raws]
        except Exception:
            leaf_payloads = [None for _ in tables]
        t_mget1 = time.perf_counter()

        simple_table_info = []
        total_files = 0
        total_rows = 0
        total_size = 0

        snapshot_calls = 0
        snapshot_ms_total = 0.0
        max_snapshot_ms = 0.0
        max_snapshot_table = ""

        for idx, table in enumerate(tables):
            try:
                leaf_meta = leaf_payloads[idx] if idx < len(leaf_payloads) else None
                st_data = _leaf_to_snapshot_like(leaf_meta or {}) if isinstance(leaf_meta, dict) else None

                if st_data is None:
                    # Fallback: read the current snapshot from storage via SimpleTable.
                    t_st0 = time.perf_counter()
                    st = SimpleTable(
                        self.super_table, table, create_if_missing=False,
                    )
                    st_data, _ = st.get_simple_table_snapshot()
                    t_st1 = time.perf_counter()

                    snapshot_calls += 1
                    dt_ms = (t_st1 - t_st0) * 1000.0
                    snapshot_ms_total += dt_ms
                    if dt_ms > max_snapshot_ms:
                        max_snapshot_ms = dt_ms
                        max_snapshot_table = table

                # Calculate table stats
                resources = st_data.get("resources", []) if isinstance(st_data, dict) else []
                table_files = len(resources) if isinstance(resources, list) else 0
                table_rows = sum(res.get("rows", 0) for res in resources if isinstance(res, dict))
                # Deduct logically-deleted (tombstoned) rows: the deletion-vector
                # model keeps dead rows physically present in the parquet files
                # until threshold compaction, so the resource row sums over-count
                # live rows by the persisted deletion-vector size.
                tombstone_rows = st_data.get("tombstone_rows", 0) if isinstance(st_data, dict) else 0
                table_rows = max(0, table_rows - int(tombstone_rows or 0))
                table_size = sum(res.get("file_size", 0) for res in resources if isinstance(res, dict))
                table_cols = _cols_count(st_data)

                simple_table_info.append({
                    "name": table,
                    "files": table_files,
                    "rows": table_rows,
                    "size": table_size,
                    "cols_count": table_cols,
                    "snapshot_version": (st_data or {}).get("snapshot_version", 0) if isinstance(st_data, dict) else 0,
                    "updated_utc": (st_data or {}).get("last_updated_ms", 0) if isinstance(st_data, dict) else 0,
                })

                total_files += table_files
                total_rows += table_rows
                total_size += table_size

            except (FileNotFoundError, KeyError, TableNotFoundError) as e:
                logger.debug("Failed to get stats for table %s: %s", table, e)
                continue

        result = {
            "super": {
                "name": self.super_table.super_name,
                "files": total_files,
                "rows": total_rows,
                "size": total_size,
                "version": (root or {}).get("version", 0) if isinstance(root, dict) else 0,
                "updated_utc": (root or {}).get("ts", int(datetime.now().timestamp() * 1000)) if isinstance(root, dict) else int(datetime.now().timestamp() * 1000),
                "tables": simple_table_info,
                "meta_path": f"redis://{self.super_table.organization}/{self.super_table.super_name}",
            }
        }

        # Scope cached aggregate metadata to the role policy as well as the
        # root version. A policy update need not change the root version.
        if ttl_s > 0:
            expires_at = time.monotonic() + ttl_s
            with _SUPER_META_CACHE_LOCK:
                _SUPER_META_CACHE[cache_key] = (root_version, expires_at, role_tables, result)
                _SUPER_META_CACHE.move_to_end(cache_key)
                while len(_SUPER_META_CACHE) > _SUPER_META_CACHE_MAX:
                    _SUPER_META_CACHE.popitem(last=False)

        t_end = time.perf_counter()
        if debug_timings:
            logger.info(
                "[timing][get_super_meta] total_ms=%.2f access_ms=%.2f root_ms=%.2f scan_ms=%.2f mget_ms=%.2f tables=%d snapshots=%d snapshots_ms=%.2f max_snapshot_ms=%.2f max_snapshot_table=%s org=%s super=%s role_name=%s cache_hit=0",
                (t_end - t0) * 1000.0,
                (t_access - t0) * 1000.0,
                (t_root - t_access) * 1000.0,
                (t_scan - t_root) * 1000.0,
                (t_mget1 - t_mget0) * 1000.0,
                len(tables),
                snapshot_calls,
                snapshot_ms_total,
                max_snapshot_ms,
                max_snapshot_table,
                self.super_table.organization,
                self.super_table.super_name,
                role_name[:12],
            )

        return result




def list_supers(organization: str, role_name: str) -> List[str]:
    """
    Searches the organization's directory for subdirectories that contain a
    "super" folder and a "_super.json" file. Uses the storage interface's
    get_directory_structure() for portability.

    Filters results to only include supers where *role_name* has META access.
    """
    result = []
    pattern = RK.meta_root_pattern_for_org(organization)

    items = _get_redis_items(pattern)
    for item in items:
        parsed = RK.parse_lake_key(item)
        if parsed is None:
            continue
        _, super_name = parsed
        try:
            check_meta_access(
                super_name=super_name,
                organization=organization,
                role_name=role_name,
                # "*" not super_name: this asks "may this role see this lake
                # at all", and looking the lake's name up in the role's table
                # map only ever matched by coincidence. A role without such a
                # table already fell through to the wildcard entry, so this is
                # equivalent-or-tighter.
                table_name="*",
            )
            result.append(super_name)
        except PermissionError:
            continue

    return sorted(result)


def list_tables(organization: str, super_name: str, role_name: str) -> List[str]:
    """
    Searches the organization's directory for subdirectories that contain a
    "super" folder and a "_super.json" file. Uses the storage interface's
    get_directory_structure() for portability.

    Filters results to only include tables where *role_name* has META access.
    """
    result = []
    pattern = RK.meta_leaf_pattern(organization, super_name)

    items = _get_redis_items(pattern)
    for item in items:
        table_name = item.split(':')[-1]
        try:
            check_meta_access(
                super_name=super_name,
                organization=organization,
                role_name=role_name,
                # A real table name, checked per item — this is a listing, so
                # no lake-level sentinel applies. (Not `self._meta_scope`:
                # this is a module-level function, not a method.)
                table_name=table_name,
            )
            result.append(table_name)
        except PermissionError:
            continue

    return sorted(result)

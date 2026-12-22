# route: supertable.odata.policy
"""Policy fingerprints — proof that what a page returns is still allowed.

An OData page is not served in one shot. The server resolves policy, starts a
query, streams rows, and only then writes the response. A role can be revoked,
a share withdrawn, or a column mask tightened in the middle of that, and the
rows already in flight would be served under a policy that no longer exists.

The server guards against it by fingerprinting the policy before the read and
re-checking afterwards. This module produces the fingerprints.

WHAT IS COVERED

All of it, because a fingerprint that omits one input is worse than none — it
reports "unchanged" for a change it cannot see:

    role policy     which columns the role may read, and its row filter
    share filters   row predicates injected by a share grant
    column masks    the allowed-column list, which is the mask

Two fingerprints, because they answer different questions. ``role`` changes
when the role's own grant changes. ``effective`` changes when anything the
reader will actually apply changes — including a share filter the role knows
nothing about. The server compares the one that matches what it is protecting.

WHY CANONICAL, NOT REPR

The inputs are dicts and lists whose order is not meaningful. Hashing their
repr would make a fingerprint change when nothing did — a false conflict that
fails a page for no reason — so everything is sorted before hashing.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import replace
from typing import Any, Dict, Optional

from supertable.utils.helper import fold_column_name

#: Bumped if the canonical form changes, so an old fingerprint never compares
#: equal to a new one computed over different material.
_FINGERPRINT_VERSION = 3


def _canonical_view(view: Any) -> Dict[str, Any]:
    """One table's effective policy, in a form that hashes stably."""
    allowed = list(getattr(view, "allowed_columns", None) or [])
    excluded = getattr(view, "excluded_columns", None) or []
    where = str(getattr(view, "where_clause", "") or "")
    return {
        # Sorted: the reader does not care about column order, so neither may
        # the fingerprint — otherwise a reordered grant reads as a change.
        "columns": sorted(str(c) for c in allowed),
        "exclude_columns": sorted(fold_column_name(c) for c in excluded),
        "where": where.strip(),
    }


def fingerprint_views(rbac_views: Optional[Dict[str, Any]]) -> str:
    """Fingerprint a mapping of ``alias -> RbacViewDef``.

    An empty mapping is NOT the same as no restriction, and both are
    representable: ``{}`` means "no view applies", which still hashes to a
    stable value distinct from a mapping that grants everything explicitly.
    """
    material = {
        "v": _FINGERPRINT_VERSION,
        "tables": {
            str(alias): _canonical_view(view)
            for alias, view in sorted((rbac_views or {}).items())
        },
    }
    blob = json.dumps(material, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()


def query_sql_policy_fingerprint(
    organization: str,
    super_name: str,
    sql: str,
    role_name: str,
    *,
    engine: Any = None,
) -> Dict[str, str]:
    """Resolve policy for this query and fingerprint it, without reading data.

    Returns ``{"role_policy_fingerprint": ..., "effective_policy_fingerprint":
    ...}``. Cheap by design — it resolves policy and stops, so the server can
    re-check after streaming without paying for a second query.

    The two differ whenever a share contributes a row filter or column mask:
    ``role`` is the grant as RBAC resolved it, ``effective`` is what the reader
    actually applies after resolving the pinned inline or path-only snapshot.
    """
    from supertable.rbac.access_control import policy_snapshot_columns, restrict_read_access
    from supertable.utils.sql_parser import SQLParser

    parser = SQLParser(super_name=super_name, query=sql, dialect="duckdb")
    tables = parser.get_table_tuples()
    physical = parser.get_physical_tables()

    def columns_for_policy(lake, table):
        from supertable.data_reader import DataReader
        from supertable.redis_catalog import RedisCatalog

        reader = DataReader(super_name=lake, organization=organization, query=sql)
        return policy_snapshot_columns(reader._resolve_snapshot(RedisCatalog(), lake, table))

    role_views = restrict_read_access(
        super_name=super_name,
        organization=organization,
        role_name=role_name,
        tables=tables,
        physical_tables=physical,
        policy_columns=columns_for_policy,
    ) or {}

    role_fp = fingerprint_views(role_views)
    effective = apply_share_filters(organization, super_name, role_name,
                                    physical, dict(role_views))
    return {
        "role_policy_fingerprint": role_fp,
        "effective_policy_fingerprint": fingerprint_views(effective),
    }


def _share_policy_snapshots(organization: str, physical_tables: Any):
    """Resolve the same pinned snapshots and marker checks as the data reader."""
    from supertable.data_reader import DataReader
    from supertable.engine.data_estimator import share_markers_a_read_does_not_take
    from supertable.redis_catalog import RedisCatalog

    catalog = RedisCatalog()
    reader = DataReader.__new__(DataReader)
    reader.organization = organization
    for table in physical_tables or []:
        leaf = catalog.get_leaf(organization, table.super_name, table.simple_name)
        snapshot = reader._snapshot_from_leaf(leaf, table.super_name)
        misplaced = share_markers_a_read_does_not_take(leaf, snapshot)
        yield table, snapshot, misplaced


def apply_share_filters(
    organization: str,
    super_name: str,
    role_name: str,
    physical_tables: Any,
    views: Dict[str, Any],
) -> Dict[str, Any]:
    """Apply the snapshot's share row and column policy to a copy of the views.

    Snapshot resolution, marker validation, predicate admission, and column
    narrowing are the reader's own functions. Any lookup or policy error raises;
    no failure degrades into an unshared fingerprint.
    """
    from supertable.data_reader import _apply_share_policy

    merged = {
        alias: replace(
            view,
            allowed_columns=list(getattr(view, "allowed_columns", None) or []),
            excluded_columns=list(getattr(view, "excluded_columns", None) or []),
        )
        for alias, view in (views or {}).items()
    }
    for table, snapshot, misplaced in _share_policy_snapshots(
            organization, physical_tables):
        _apply_share_policy(merged, table, snapshot, misplaced)
    return merged


def _share_row_filters(organization: str, super_name: str, role_name: str,
                       physical_tables: Any) -> Dict[str, str]:
    """Return admitted row predicates from fully resolved pinned snapshots."""
    from supertable.data_reader import _apply_share_policy

    out: Dict[str, str] = {}
    for table, snapshot, misplaced in _share_policy_snapshots(
            organization, physical_tables):
        views: Dict[str, Any] = {}
        _apply_share_policy(views, table, snapshot, misplaced)
        view = views.get(table.alias)
        predicate = str(getattr(view, "where_clause", "") or "") if view else ""
        if predicate:
            out[table.alias] = predicate
    return out

from __future__ import annotations

import copy

import pytest

from supertable.data_classes import RbacViewDef, TableDefinition
from supertable.data_reader import ShareFilterUnavailable
from supertable.odata import stream
from supertable.odata.policy import (
    _share_row_filters,
    apply_share_filters,
    fingerprint_views,
)


def test_continuation_identifier_cannot_escape_and_inject_or_true():
    import duckdb

    name = 'k" > 0 OR TRUE OR "k'
    predicate = stream.keyset_predicate({
        "order": [{"column": name, "direction": "asc", "value": "x"}],
        "row_identity": 0,
    })
    quoted = '"' + name.replace('"', '""') + '"'
    assert quoted in predicate

    con = duckdb.connect()
    try:
        con.execute(f'CREATE TABLE t ({quoted} VARCHAR, "__rowid__" BIGINT)')
        con.execute(f'INSERT INTO t VALUES (\'a\', 1), (\'z\', 2)')
        rows = con.execute(
            f'SELECT "__rowid__" FROM t WHERE {predicate}'
        ).fetchall()
    finally:
        con.close()
    assert rows == [(2,)]


def _install_path_only_snapshot(monkeypatch, snapshot):
    import supertable.redis_catalog as catalog_module
    import supertable.super_table as table_module

    class Catalog:
        def get_leaf(self, organization, super_name, simple_name):
            assert (organization, super_name, simple_name) == ("org", "lake", "t")
            return {"path": "snapshot.json"}

    class SuperTable:
        def __init__(self, super_name, organization, create_if_missing):
            assert (super_name, organization, create_if_missing) == (
                "lake", "org", False,
            )

        def read_simple_table_snapshot(self, path):
            assert path == "snapshot.json"
            return copy.deepcopy(snapshot)

    monkeypatch.setattr(catalog_module, "RedisCatalog", lambda: Catalog())
    monkeypatch.setattr(table_module, "SuperTable", SuperTable)


def test_path_only_share_contributes_row_filters_and_column_masks(monkeypatch):
    snapshot = {
        "resources": [],
        "_row_filter": "region = 'EU'",
        "_allowed_columns": ["id", "region"],
    }
    _install_path_only_snapshot(monkeypatch, snapshot)
    tables = [TableDefinition("lake", "t", "t")]

    assert _share_row_filters("org", "lake", "reader", tables) == {
        "t": "region = 'EU'",
    }
    effective = apply_share_filters("org", "lake", "reader", tables, {})
    assert effective["t"].allowed_columns == ["id", "region"]
    assert effective["t"].where_clause == "region = 'EU'"
    assert fingerprint_views(effective) != fingerprint_views({})

    snapshot["_allowed_columns"] = ["id"]
    changed = apply_share_filters("org", "lake", "reader", tables, {})
    assert changed["t"].allowed_columns == ["id"]
    assert fingerprint_views(changed) != fingerprint_views(effective)


def test_public_fingerprint_includes_path_only_share_controls(monkeypatch):
    import importlib
    from supertable.odata.policy import query_sql_policy_fingerprint

    _install_path_only_snapshot(monkeypatch, {
        "resources": [],
        "_row_filter": "region = 'EU'",
        "_allowed_columns": ["id", "region"],
    })
    access = importlib.import_module("supertable.rbac.access_control")
    monkeypatch.setattr(access, "restrict_read_access", lambda **_kwargs: {})

    fingerprints = query_sql_policy_fingerprint(
        "org", "lake", "SELECT * FROM t", "reader",
    )
    assert fingerprints["role_policy_fingerprint"] != fingerprints["effective_policy_fingerprint"]


def test_share_application_does_not_mutate_the_role_views(monkeypatch):
    _install_path_only_snapshot(monkeypatch, {
        "resources": [],
        "_row_filter": "region = 'EU'",
        "_allowed_columns": ["region"],
    })
    role = RbacViewDef(
        allowed_columns=["id", "region"], where_clause="tenant = 1",
    )
    views = {"t": role}

    effective = apply_share_filters(
        "org", "lake", "reader", [TableDefinition("lake", "t", "t")], views,
    )

    assert role.allowed_columns == ["id", "region"]
    assert role.where_clause == "tenant = 1"
    assert effective["t"] is not role
    assert effective["t"].allowed_columns == ["region"]
    assert effective["t"].where_clause == "(tenant = 1) AND (region = 'EU')"
    assert fingerprint_views(effective) != fingerprint_views(views)


def test_misplaced_share_markers_fail_fingerprinting(monkeypatch):
    _install_path_only_snapshot(monkeypatch, {"resources": []})

    import supertable.redis_catalog as catalog_module

    class Catalog:
        def get_leaf(self, *_args):
            return {
                "path": "snapshot.json",
                "payload": {"_row_filter": "1 = 1"},
            }

    monkeypatch.setattr(catalog_module, "RedisCatalog", lambda: Catalog())
    with pytest.raises(ShareFilterUnavailable, match="catalog entry|share"):
        apply_share_filters(
            "org", "lake", "reader", [TableDefinition("lake", "t", "t")], {},
        )


def test_selected_engine_uses_actual_execution_after_auto_fallback():
    from types import SimpleNamespace
    from supertable.odata.stream import _engine_from_stats

    stats = SimpleNamespace(stats=[{"ENGINE": "spark_sql"}, {"ENGINE": "duckdb"}])
    assert _engine_from_stats(stats) == "duckdb"
    assert _engine_from_stats(SimpleNamespace(stats=[])) is None

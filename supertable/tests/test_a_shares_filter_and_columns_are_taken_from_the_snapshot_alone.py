"""
A share's row filter and column list narrow a read, or the read is refused.

A linked share is narrowed by two things its catalog entry carries: a row
filter (``_row_filter``) and the list of the columns that may be read
(``_allowed_columns``).  A read takes its files from one snapshot, and takes
the filter from that snapshot: the entry's payload when the payload holds the
snapshot, the snapshot file the entry names otherwise.

* Written anywhere else, the filter was not seen and the whole table was
  returned: on the entry itself, beside its payload; and in a payload that
  holds no snapshot (``{"_linked_share": true, "_row_filter": ...}``), where
  ``odata/policy`` reported a filter no read applied.  A read that finds one
  of the two in such a place is refused now: what it was to be narrowed by
  cannot be applied.
* The column list was read by nothing: ``SELECT *`` over a share with one
  returned every column.  It is a mask like a role's.

Held here on the parts; ``tests/characterization`` reads such tables.
"""
from __future__ import annotations

import json

import pytest

from supertable.data_classes import RbacViewDef
from supertable.data_reader import _narrow_to_the_shares_columns
from supertable.engine.data_estimator import (
    SHARE_NARROWS_BY,
    DataEstimator,
    share_markers_a_read_does_not_take,
)
from supertable.redis_catalog import RedisCatalog

SNAPSHOT = {"resources": [{"file": "f.parquet", "rows": 1}], "schema": {"k": "Int64"}}


# ---------------------------------------------------------------------------
# Where a read does not take them from
# ---------------------------------------------------------------------------

def test_in_the_snapshot_they_are_taken():
    with_them = dict(SNAPSHOT, _row_filter="k >= 3", _allowed_columns=["k"])
    leaf = {"path": "p.json", "payload": with_them}

    assert share_markers_a_read_does_not_take(leaf, with_them) == []
    # a path-only entry: the snapshot is the file the entry names
    assert share_markers_a_read_does_not_take({"path": "p.json", "payload": None}, with_them) == []
    assert share_markers_a_read_does_not_take({"path": "p.json", "payload": SNAPSHOT}, SNAPSHOT) == []


@pytest.mark.parametrize("name", SHARE_NARROWS_BY)
def test_on_the_entry_itself_they_are_not(name):
    leaf = {"path": "p.json", "payload": SNAPSHOT, name: "k >= 3" if name == "_row_filter" else ["k"]}

    assert share_markers_a_read_does_not_take(leaf, SNAPSHOT) == [f"{name} on the catalog entry itself"]


@pytest.mark.parametrize("name", SHARE_NARROWS_BY)
def test_in_a_payload_that_holds_no_snapshot_they_are_not(name):
    payload = {"_linked_share": True, name: "k >= 3" if name == "_row_filter" else ["k"]}
    from_the_file = dict(SNAPSHOT)

    assert share_markers_a_read_does_not_take({"path": "p.json", "payload": payload}, from_the_file) == [
        f"{name} in a payload that holds no snapshot"]


def test_a_marker_that_says_nothing_is_none():
    leaf = {"path": "p.json", "payload": {"_linked_share": True, "_row_filter": "", "_allowed_columns": None},
            "_row_filter": None, "_allowed_columns": ""}

    assert share_markers_a_read_does_not_take(leaf, dict(SNAPSHOT)) == [
        "_row_filter in a payload that holds no snapshot",
        "_allowed_columns on the catalog entry itself",
    ]
    assert share_markers_a_read_does_not_take(None, SNAPSHOT) == []
    assert share_markers_a_read_does_not_take("not an entry", SNAPSHOT) == []


def test_the_catalog_hands_on_what_the_entry_itself_carries():
    """An item of the catalog is the entry's version, time, path and payload;
    what else the entry held was left out, and nothing said it had been
    there."""
    plain = json.dumps({"version": 3, "ts": 7, "path": "p.json", "payload": SNAPSHOT})
    marked = json.dumps({"version": 3, "ts": 7, "path": "p.json", "payload": SNAPSHOT,
                         "_row_filter": "k >= 3", "_allowed_columns": ["k"], "other": 1})
    key = "supertable:org:lakes:lake:meta:leaf:doc:t"

    assert list(RedisCatalog._leaf_items([key], [plain])) == [
        {"simple": "t", "version": 3, "ts": 7, "path": "p.json", "payload": SNAPSHOT}]
    assert list(RedisCatalog._leaf_items([key], [marked])) == [
        {"simple": "t", "version": 3, "ts": 7, "path": "p.json", "payload": SNAPSHOT,
         "_row_filter": "k >= 3", "_allowed_columns": ["k"]}]


def test_the_estimator_keeps_it_with_the_entry():
    items = [{"simple": "t", "version": 3, "ts": 7, "path": "p.json", "payload": SNAPSHOT, "_row_filter": "k >= 3"},
             {"simple": "u", "version": 1, "ts": 2, "path": "q.json", "payload": SNAPSHOT}]

    entries = DataEstimator._snapshots_from_items(items)

    assert entries[0]["_row_filter"] == "k >= 3"
    assert share_markers_a_read_does_not_take(entries[0], SNAPSHOT) == ["_row_filter on the catalog entry itself"]
    assert entries[1] == {"table_name": "u", "last_updated_ms": 2, "path": "q.json", "version": 1, "payload": SNAPSHOT}


# ---------------------------------------------------------------------------
# The column list
# ---------------------------------------------------------------------------

def narrowed(share_columns, role=None) -> dict:
    views = {} if role is None else {"t": role}
    _narrow_to_the_shares_columns(views, "t", share_columns)
    return views


def test_a_list_of_names_is_a_mask():
    views = narrowed(["k", "region"])

    assert views["t"].allowed_columns == ["k", "region"] and views["t"].where_clause == ""


@pytest.mark.parametrize("everything", [["*"], "*"])
def test_a_star_narrows_nothing(everything):
    assert narrowed(everything) == {}
    role = RbacViewDef(allowed_columns=["k"], where_clause="k > 1")
    assert narrowed(everything, role)["t"] is role and role.allowed_columns == ["k"]


def test_a_name_beside_a_star_is_the_name():
    """As for a role: a star never widens a list that names columns."""
    assert narrowed(["k", "*"])["t"].allowed_columns == ["k"]


def test_beside_a_roles_list_the_columns_both_allow_are_left():
    role = RbacViewDef(allowed_columns=["K", "amount", "note"], where_clause="amount > 0")

    views = narrowed(["k", "note", "region"], role)

    assert views["t"] is role
    assert role.allowed_columns == ["K", "note"] and role.where_clause == "amount > 0"


def test_a_role_without_a_list_gets_the_shares_and_keeps_its_filter():
    role = RbacViewDef(allowed_columns=["*"], where_clause="region = 'eu'")

    assert narrowed(["k"], role)["t"].allowed_columns == ["k"]
    assert role.where_clause == "region = 'eu'"


def test_no_column_left_is_a_refusal():
    with pytest.raises(PermissionError, match="no column may be read"):
        narrowed([])
    with pytest.raises(PermissionError, match="no column may be read"):
        narrowed(["v"], RbacViewDef(allowed_columns=["k"], where_clause=""))


@pytest.mark.parametrize("shape", [{"k": True}, 7, 1.5])
def test_a_list_in_a_shape_that_is_not_known_is_a_refusal(shape):
    with pytest.raises(ValueError):
        narrowed(shape)

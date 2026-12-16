"""A delete with ``newer_than`` decides as an upsert with ``newer_than`` does.

Both meet the same live row and the same incoming version, so both call it
newer, both stale, or both refuse it.  A delete compared in its own frame's
type while an upsert compared in the table's order: on a table first written
as ``Enum(["zeta", "alpha"])`` a delete of the text ``"zeta"`` took out the
row ``"alpha"`` that the same table's upsert kept as newer, and a delete
typed with the reversed list was carried out where the upsert was refused.
An Enum that leaves out a category of the table's and adds another is
refused by both: the delete compared it by the categories the two lists
share, and took out a row the upsert of the same version was refused for.
"""

from __future__ import annotations

import ast
import dataclasses
import uuid

import polars as pl
import pytest

from supertable import processing
from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.processing import VersionNotComparable
from supertable.super_table import SuperTable


ORG = "kladna-soft"
ROLE = "superadmin"
SAVED = ["zeta", "alpha"]


@pytest.fixture(params=[False, True], ids=["join", "probe"])
def lake(request, monkeypatch):
    monkeypatch.setattr(processing, "settings", dataclasses.replace(
        processing.settings, SUPERTABLE_DUCKDB_WRITE_PROBE=request.param,
    ))
    name = f"delete_order_{uuid.uuid4().hex[:8]}"
    SuperTable(name, ORG)
    return name, DataWriter(super_name=name, organization=ORG)


def _rows(lake, table):
    frame, status, message = DataReader(
        super_name=lake[0], organization=ORG, query=f"SELECT k, CAST(ver AS VARCHAR) AS ver FROM {table}",
    ).execute(role_name=ROLE, engine=engine.DUCKDB)
    assert str(status).split(".")[-1] == "OK", message
    return sorted(frame.rows())


def _order(lake, table):
    """The table's order of ``ver``: its record, or else the one its type in the schema declares."""
    payload = lake[1].catalog.get_leaf(ORG, lake[0], table)["payload"]
    recorded = (payload.get("version_orders") or {}).get("ver")
    if recorded is not None:
        return recorded
    declared = str(payload["schema"]["ver"])
    return ast.literal_eval(declared[len("Enum(categories="):-1]) if declared.startswith("Enum(") else declared


def _decision(lake, table, first, live, incoming, kind, delete):
    """'newer', 'stale' or 'refused': what one newer_than write did with the live row."""
    writer = lake[1]
    writer.write(ROLE, table, pl.DataFrame({"k": [1], "ver": pl.Series([live], dtype=first)}), ["k"])
    frame = pl.DataFrame({"k": [1], "ver": pl.Series([incoming], dtype=kind)})
    try:
        result = writer.write(ROLE, table, frame, ["k"], newer_than="ver", delete_only=delete)
    except VersionNotComparable:
        assert _rows(lake, table) == [(1, live)]
        return "refused"
    after = _rows(lake, table)
    if delete:
        assert (result[3], after) in ((1, []), (0, [(1, live)])), (result, after)
        return "newer" if result[3] else "stale"
    assert (result[2], after) in ((1, [(1, incoming)]), (0, [(1, live)])), (result, after)
    return "newer" if result[2] else "stale"


@pytest.mark.parametrize("live, incoming, kind, expected", [
    ("alpha", "zeta", pl.String, "stale"),
    ("zeta", "alpha", pl.String, "newer"),
    ("alpha", "zeta", pl.Categorical, "stale"),
    ("zeta", "alpha", pl.Categorical, "newer"),
    ("alpha", "zeta", pl.Enum(["alpha", "zeta"]), "refused"),
    ("alpha", "mid", pl.String, "refused"),
    ("alpha", "zeta", pl.Enum(SAVED), "stale"),
    ("zeta", "alpha", pl.Enum(SAVED), "newer"),
    ("zeta", "alpha", pl.Enum(["zeta", "alpha", "new"]), "newer"),
    ("zeta", "alpha", pl.Enum(["alpha"]), "newer"),
    ("alpha", "zeta", pl.Enum(["zeta", "new"]), "refused"),
    ("zeta", "alpha", pl.Enum(["new", "alpha"]), "refused"),
])
def test_a_delete_and_an_upsert_decide_alike_on_an_enum_table(lake, live, incoming, kind, expected):
    first = pl.Enum(SAVED)
    assert _decision(lake, "upserted", first, live, incoming, kind, delete=False) == expected
    assert _decision(lake, "deleted", first, live, incoming, kind, delete=True) == expected


@pytest.mark.parametrize("live, incoming, expected", [("a", "b", "newer"), ("b", "a", "stale")])
def test_a_delete_and_an_upsert_decide_alike_on_a_text_table(lake, live, incoming, expected):
    kind = pl.Enum(["b", "a"])          # its own list says the opposite of the text order
    assert _decision(lake, "upserted", pl.String, live, incoming, kind, delete=False) == expected
    assert _decision(lake, "deleted", pl.String, live, incoming, kind, delete=True) == expected


@pytest.mark.parametrize("delete", [False, True], ids=["upsert", "delete"])
def test_a_delete_places_a_new_category_as_an_upsert_does(lake, delete):
    writer = lake[1]
    writer.write(ROLE, "facts", pl.DataFrame({"k": [1, 2], "ver": pl.Series(["zeta", "alpha"], dtype=pl.Enum(SAVED))}),
                 ["k"], newer_than="ver")
    wider = pl.Enum(["zeta", "alpha", "new"])
    frame = pl.DataFrame({"k": [2], "ver": pl.Series(["new"], dtype=wider)})
    result = writer.write(ROLE, "facts", frame, ["k"], newer_than="ver", delete_only=delete)
    assert result == ((2, 0, 0, 1) if delete else (2, 1, 1, 1))
    assert _rows(lake, "facts") == ([(1, "zeta")] if delete else [(1, "zeta"), (2, "new")])
    assert _order(lake, "facts") == ["zeta", "alpha", "new"]
    # The category has its place: another declaration is refused, an older version is stale.
    with pytest.raises(VersionNotComparable, match="incompatible Enum category order"):
        writer.write(ROLE, "facts", pl.DataFrame({"k": [1], "ver": pl.Series(["new"], dtype=pl.Enum(["new", "zeta", "alpha"]))}),
                     ["k"], newer_than="ver", delete_only=delete)
    assert writer.write(ROLE, "facts", pl.DataFrame({"k": [1], "ver": pl.Series(["zeta"], dtype=wider)}),
                        ["k"], newer_than="ver", delete_only=delete) == (2, 0, 0, 0)


@pytest.mark.parametrize("version, kind", [
    ("mid", pl.String), ("new", pl.Enum(["zeta", "alpha", "new"])), ("zeta", pl.Enum(["alpha", "zeta"])),
])
def test_a_delete_of_a_key_without_a_live_version_is_not_refused(lake, version, kind):
    writer = lake[1]
    writer.write(ROLE, "facts", pl.DataFrame({"k": [1], "ver": pl.Series(["zeta"], dtype=pl.Enum(SAVED))}), ["k"])
    # Key 7 has no row: nothing is compared, and nothing is deleted.
    frame = pl.DataFrame({"k": [7], "ver": pl.Series([version], dtype=kind)})
    assert writer.write(ROLE, "facts", frame, ["k"], newer_than="ver", delete_only=True) == (2, 0, 0, 0)
    assert _rows(lake, "facts") == [(1, "zeta")]

"""A category an Enum version adds to the table's order stands in one place,
whichever write brings it.

The place is recorded by the commit of the write that declares it.  A write
whose rows are all stale makes no commit, so it must not decide by a place
no record keeps: ``Enum[a, c, b]`` called ``c`` older than a live ``b`` and
recorded nothing, and ``Enum[a, b, c]`` then put ``c`` over the same ``b``.
A row is stale when any file holds a version not older than it: the write
is refused only where every row is stale (nothing is published) and a row
is stale by no comparison but the new category's place.  A delete whose
rows are not all stale makes a commit, which records the place, as an
upsert that stores a row does.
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
TABLE = "facts"


@pytest.fixture(params=[False, True], ids=["join", "probe"])
def lake(request, monkeypatch):
    monkeypatch.setattr(processing, "settings", dataclasses.replace(
        processing.settings, SUPERTABLE_DUCKDB_WRITE_PROBE=request.param,
    ))
    name = f"enum_place_{uuid.uuid4().hex[:8]}"
    SuperTable(name, ORG)
    return name, DataWriter(super_name=name, organization=ORG)


def _frame(rows, kind):
    return pl.DataFrame({"k": [key for key, _ in rows], "v": pl.Series([value for _, value in rows], dtype=kind)})


def _newer_than(lake, rows, kind):
    return lake[1].write(ROLE, TABLE, _frame(rows, kind), ["k"], newer_than="v")


def _rows(lake):
    frame, status, message = DataReader(
        super_name=lake[0], organization=ORG, query=f"SELECT k, CAST(v AS VARCHAR) AS v FROM {TABLE}",
    ).execute(role_name=ROLE, engine=engine.DUCKDB)
    assert str(status).split(".")[-1] == "OK", message
    return sorted(frame.rows())


def _recorded(lake):
    """The table's order of ``v``: its record, or else the one its type in the schema declares."""
    payload = lake[1].catalog.get_leaf(ORG, lake[0], TABLE)["payload"]
    recorded = (payload.get("version_orders") or {}).get("v")
    if recorded is not None:
        return recorded
    declared = str(payload["schema"]["v"])
    return ast.literal_eval(declared[len("Enum(categories="):-1]) if declared.startswith("Enum(") else declared


def _plain(lake, rows, kind):
    return lake[1].write(ROLE, TABLE, _frame(rows, kind), [])


def _delete(lake, rows, kind):
    return lake[1].write(ROLE, TABLE, _frame(rows, kind), ["k"], newer_than="v", delete_only=True)


def test_a_write_that_stores_nothing_does_not_place_a_category(lake):
    _newer_than(lake, [(1, "a")], pl.Enum(["a", "b"]))
    assert _newer_than(lake, [(1, "b")], pl.Enum(["a", "b"])) == (2, 1, 1, 1)
    # "c" below the live "b": stale only by a place no commit would record.
    with pytest.raises(VersionNotComparable, match="record no place"):
        _newer_than(lake, [(1, "c")], pl.Enum(["a", "c", "b"]))
    assert (_rows(lake), _recorded(lake)) == ([(1, "b")], ["a", "b"])
    # The declaration that stores a row fixes the place, and the other one is refused from then on.
    assert _newer_than(lake, [(1, "c")], pl.Enum(["a", "b", "c"])) == (2, 1, 1, 1)
    assert (_rows(lake), _recorded(lake)) == ([(1, "c")], ["a", "b", "c"])
    with pytest.raises(VersionNotComparable, match="incompatible Enum category order"):
        _newer_than(lake, [(1, "c")], pl.Enum(["a", "c", "b"]))


def test_two_keys_see_one_place(lake):
    _newer_than(lake, [(1, "b"), (2, "b")], pl.Enum(["a", "b"]))
    with pytest.raises(VersionNotComparable, match="record no place"):
        _newer_than(lake, [(1, "c")], pl.Enum(["a", "c", "b"]))
    assert _newer_than(lake, [(2, "c")], pl.Enum(["a", "b", "c"])) == (2, 1, 1, 1)
    # The same frame as before is now refused for its order, and the recorded one lets key 1 in.
    with pytest.raises(VersionNotComparable, match="incompatible Enum category order"):
        _newer_than(lake, [(1, "c")], pl.Enum(["a", "c", "b"]))
    assert _newer_than(lake, [(1, "c")], pl.Enum(["a", "b", "c"])) == (2, 1, 1, 1)
    assert _rows(lake) == [(1, "c"), (2, "c")]


def test_the_place_a_write_that_stores_a_row_gives_is_kept(lake):
    _newer_than(lake, [(1, "b"), (2, "b")], pl.Enum(["a", "b"]))
    # Stale for key 1, and key 9 is new: the write stores a row, and records the place with it.
    assert _newer_than(lake, [(1, "c"), (9, "c")], pl.Enum(["a", "c", "b"])) == (2, 1, 1, 0)
    assert _recorded(lake) == ["a", "c", "b"]
    assert _newer_than(lake, [(2, "c")], pl.Enum(["a", "c", "b"])) == (2, 0, 0, 0)
    assert _newer_than(lake, [(2, "c")], pl.String) == (2, 0, 0, 0)
    with pytest.raises(VersionNotComparable, match="incompatible Enum category order"):
        _newer_than(lake, [(2, "c")], pl.Enum(["a", "b", "c"]))
    assert _rows(lake) == [(1, "b"), (2, "b"), (9, "c")]


@pytest.mark.parametrize("rows", [[(1, "a")], [(1, "b")]])
def test_a_stale_row_the_recorded_order_decides_is_not_refused(lake, rows):
    _newer_than(lake, [(1, "b")], pl.Enum(["a", "b"]))
    # "a" is older than "b" in the record, and "b" equals it: neither rests on where "c" stands.
    assert _newer_than(lake, rows, pl.Enum(["a", "c", "b"])) == (2, 0, 0, 0)
    assert _newer_than(lake, rows, pl.Enum(["a", "b", "c"])) == (2, 0, 0, 0)
    assert (_rows(lake), _recorded(lake)) == ([(1, "b")], ["a", "b"])


def test_an_equal_version_of_a_new_category_is_stale_wherever_it_stands(lake):
    _newer_than(lake, [(1, "b")], pl.Enum(["a", "b"]))
    lake[1].write(ROLE, TABLE, _frame([(5, "zz")], pl.String), [])
    # "zz" over the live "zz": equal, so stale in every place the category could have.
    assert _newer_than(lake, [(5, "zz")], pl.Enum(["a", "b", "zz"])) == (2, 0, 0, 0)
    # "b" over the live "zz" would rest on the place of "zz", which nothing records.
    with pytest.raises(VersionNotComparable, match="record no place"):
        _newer_than(lake, [(5, "b")], pl.Enum(["a", "b", "zz"]))
    assert _newer_than(lake, [(5, "b"), (6, "a")], pl.Enum(["a", "b", "zz"])) == (2, 1, 1, 0)
    assert _recorded(lake) == ["a", "b", "zz"]
    assert _newer_than(lake, [(5, "b")], pl.String) == (2, 0, 0, 0)
    assert _rows(lake) == [(1, "b"), (5, "zz"), (6, "a")]


def test_a_delete_that_takes_out_nothing_does_not_place_a_category(lake):
    _newer_than(lake, [(1, "b"), (2, "a")], pl.Enum(["a", "b"]))
    delete = _frame([(1, "c")], pl.Enum(["a", "c", "b"]))
    with pytest.raises(VersionNotComparable, match="record no place"):
        lake[1].write(ROLE, TABLE, delete, ["k"], newer_than="v", delete_only=True)
    assert (_rows(lake), _recorded(lake)) == ([(1, "b"), (2, "a")], ["a", "b"])
    # A delete that takes a row out records the place, as an upsert that stores one does.
    delete = _frame([(2, "c")], pl.Enum(["a", "c", "b"]))
    assert lake[1].write(ROLE, TABLE, delete, ["k"], newer_than="v", delete_only=True) == (2, 0, 0, 1)
    assert (_rows(lake), _recorded(lake)) == ([(1, "b")], ["a", "c", "b"])
    assert _newer_than(lake, [(1, "c")], pl.String) == (2, 0, 0, 0)


def test_a_delete_over_a_key_in_files_of_two_types_does_not_place_a_category(lake):
    # Key 1 holds "a" in a file of Enum[a, b] and "b" in a file of text.
    _plain(lake, [(1, "a")], pl.Enum(["a", "b"]))
    _plain(lake, [(1, "b")], pl.String)
    # "c" is newer than "a" and older than "b" by where Enum[a, c, b] places it: stale, by that place only.
    with pytest.raises(VersionNotComparable, match="record no place"):
        _delete(lake, [(1, "c")], pl.Enum(["a", "c", "b"]))
    assert (_rows(lake), _recorded(lake)) == ([(1, "a"), (1, "b")], ["a", "b"])
    assert _delete(lake, [(1, "c")], pl.Enum(["a", "b", "c"])) == (2, 0, 0, 2)
    assert (_rows(lake), _recorded(lake)) == ([], ["a", "b", "c"])


def test_a_delete_that_commits_keeps_the_place_it_compared_by(lake):
    _newer_than(lake, [(1, "a")], pl.Enum(["a", "b"]))
    assert _newer_than(lake, [(1, "b")], pl.Enum(["a", "b"])) == (2, 1, 1, 1)
    # Key 7 holds no row, so the delete is not stale for it and makes a commit: the place it
    # judged key 1 by ("c" below "b") is recorded with it, as an upsert's that stores a row is.
    assert _delete(lake, [(1, "c"), (7, "c")], pl.Enum(["a", "c", "b"])) == (2, 0, 0, 0)
    assert (_rows(lake), _recorded(lake)) == ([(1, "b")], ["a", "c", "b"])
    with pytest.raises(VersionNotComparable, match="incompatible Enum category order"):
        _delete(lake, [(1, "c")], pl.Enum(["a", "b", "c"]))
    assert _delete(lake, [(1, "c")], pl.String) == (2, 0, 0, 0)
    assert _newer_than(lake, [(1, "c")], pl.String) == (2, 0, 0, 0)
    assert _rows(lake) == [(1, "b")]


@pytest.mark.parametrize("delete", [False, True], ids=["upsert", "delete"])
def test_a_row_the_saved_order_makes_stale_in_another_file_is_not_refused(lake, delete):
    # Key 1 holds "b" in a file of Enum[a, b] and "c", which the order does not hold, in a file of text.
    _plain(lake, [(1, "b")], pl.Enum(["a", "b"]))
    _plain(lake, [(1, "c")], pl.String)
    # "a" against "c" rests on where Enum[a, b, c] places "c"; against "b" it is older by the
    # order itself, wherever "c" stands: the row is stale, and nothing rests on the new place.
    frame = _frame([(1, "a")], pl.Enum(["a", "b", "c"]))
    assert lake[1].write(ROLE, TABLE, frame, ["k"], newer_than="v", delete_only=delete) == (2, 0, 0, 0)
    assert (_rows(lake), _recorded(lake)) == ([(1, "b"), (1, "c")], ["a", "b"])

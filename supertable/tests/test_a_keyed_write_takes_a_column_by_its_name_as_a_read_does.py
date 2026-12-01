"""
A keyed write takes a column of a file by its name the way a read does:
without regard to the case of the letters A to Z.

To every read of a table ``ID`` in one file and ``id`` in another are one
column (DuckDB reads the files by name).  A keyed write took a column by its
exact name, so for it the older file had no column ``id`` at all:

    upsert  id = 2            the row ``ID = 2`` stayed beside the new one
    newer_than = "rev"        a file that spells it ``REV`` held no version,
                              and a stale row replaced a newer one
    delete  id IS NULL        once a key column a file does not have counted
                              as NULL in every row of it, this deleted every
                              row of the file, whatever its ``ID``

The same writes were right when the DuckDB probe carried them out: it binds
names as a read does.

The engine compares the letters A to Z without case and nothing else: ``É``
and ``é`` are two columns to it, and so they are here.
"""
from __future__ import annotations

import os

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from supertable import processing
from supertable.processing import (
    ROWID_COL,
    _columns_bound_by_name,
    delete_pairs_to_list,
    filter_stale_incoming_rows,
    identify_deleted_rowids,
)
from supertable.storage.local_storage import LocalStorage
from supertable.storage.storage_interface import StorageInterface
from supertable.utils.helper import fold_column_name

OLDER = "older.parquet"          # spells the key column ``ID``
NEWER = "newer.parquet"


def _table() -> dict:
    return {
        OLDER: pl.DataFrame({"ID": [1, 2, 3], "v": ["one", "two", "three"], ROWID_COL: [10, 11, 12]}),
        NEWER: pl.DataFrame({"id": [7], "v": ["seven"], ROWID_COL: [20]}),
    }


def _listed(cache: dict) -> list:
    return [(name, True, 1000) for name in cache]


def _pairs(incoming: pl.DataFrame, cache: dict, keys=("id",), **options) -> list:
    return delete_pairs_to_list(identify_deleted_rowids(
        incoming, _listed(cache), list(keys), file_cache=cache, **options))


# ---------------------------------------------------------------------------
# The name
# ---------------------------------------------------------------------------

def test_the_letters_a_to_z_are_compared_without_case_and_no_others():
    assert fold_column_name("ID") == fold_column_name("id") == fold_column_name("Id") == "id"
    assert fold_column_name("Customer_ID9") == "customer_id9"
    assert fold_column_name("É") == "É" and fold_column_name("é") == "é", "two columns to the engine"
    assert fold_column_name("İd") != fold_column_name("id")
    assert fold_column_name("") == ""


def test_the_engine_takes_the_same_names_for_one_column(tmp_path):
    """What the rule is taken from: one column for ``ID`` and ``id``, two for ``É`` and ``é``."""
    duckdb = pytest.importorskip("duckdb")
    for number, (one, other) in enumerate([("ID", "id"), ("É", "é"), ("Straße", "STRASSE"), ("aB_1", "Ab_1")]):
        a, b = (str(tmp_path / f"{number}{side}.parquet") for side in "ab")
        pq.write_table(pa.table({one: [1]}), a)
        pq.write_table(pa.table({other: [2]}), b)
        columns = duckdb.connect().execute(
            f"SELECT * FROM read_parquet(['{a}', '{b}'], union_by_name=true)").pl().columns
        assert (len(columns) == 1) == (fold_column_name(one) == fold_column_name(other)), (one, other, columns)


# ---------------------------------------------------------------------------
# Which rows a key names
# ---------------------------------------------------------------------------

def test_a_key_names_the_row_of_a_file_that_spells_the_column_in_another_case():
    """It named none: the old row stayed beside the one the upsert wrote."""
    assert _pairs(pl.DataFrame({"id": [2]}), _table()) == [(OLDER, 11)]
    assert _pairs(pl.DataFrame({"id": [3, 7, 9]}), _table()) == [(OLDER, 12), (NEWER, 20)]


def test_a_null_key_names_no_row_whose_key_is_there_and_not_null():
    """The file has the column, under another spelling, and none of its values is NULL."""
    incoming = pl.DataFrame({"id": pl.Series([None], dtype=pl.Int64)})

    assert _pairs(incoming, _table()) == []


def test_a_null_key_names_the_null_of_a_column_spelled_in_another_case():
    cache = {OLDER: pl.DataFrame({"ID": [1, None], ROWID_COL: [10, 11]})}

    assert _pairs(pl.DataFrame({"id": pl.Series([None], dtype=pl.Int64)}), cache) == [(OLDER, 11)]


def test_one_of_two_key_columns_spelled_in_another_case():
    cache = {OLDER: pl.DataFrame({"k": [1, 1, 2], "Region": ["eu", "us", "eu"], ROWID_COL: [10, 11, 12]})}
    null_region = pl.DataFrame({"k": [1], "region": pl.Series([None], dtype=pl.Utf8)})

    assert _pairs(null_region, cache, keys=("k", "region")) == [], "no row of it has region NULL"
    assert _pairs(pl.DataFrame({"k": [1], "region": ["us"]}), cache, keys=("k", "region")) == [(OLDER, 11)]


def test_a_file_that_has_the_column_under_neither_spelling_still_lacks_it():
    cache = {OLDER: pl.DataFrame({"other": [1, 2], ROWID_COL: [10, 11]})}

    assert _pairs(pl.DataFrame({"id": pl.Series([None], dtype=pl.Int64)}), cache) == [(OLDER, 10), (OLDER, 11)]
    assert _pairs(pl.DataFrame({"id": [1]}), cache) == []


def test_a_name_of_other_letters_is_another_column():
    """``é`` is not ``É`` to a read, so the file lacks the key column: NULL in every row."""
    cache = {OLDER: pl.DataFrame({"É": [1, 2], ROWID_COL: [10, 11]})}

    assert _pairs(pl.DataFrame({"é": [1]}), cache, keys=("é",)) == []
    assert _pairs(pl.DataFrame({"é": pl.Series([None], dtype=pl.Int64)}), cache, keys=("é",)) == [
        (OLDER, 10), (OLDER, 11)]


@pytest.fixture
def _local_storage(monkeypatch):
    monkeypatch.setattr(processing, "_get_storage", lambda: LocalStorage())


def _stored(tmp_path, name: str, frame: pl.DataFrame) -> tuple:
    path = str(tmp_path / name)
    frame.write_parquet(path)
    return path, True, os.path.getsize(path)


def test_the_version_column_spelled_in_another_case_is_the_version(tmp_path, _local_storage):
    """It was no version: the file was taken for one from before the column, and a stale row got in."""
    older = _stored(tmp_path, OLDER, pl.DataFrame({"k": [1, 2], "REV": [5, 5], ROWID_COL: [10, 11]}))
    incoming = pl.DataFrame({"k": [1, 2], "rev": [3, 9], "v": ["stale", "newer"]})

    kept = filter_stale_incoming_rows(incoming, [older], ["k"], "rev")

    assert kept.rows() == [(2, 9, "newer")]


def test_key_and_version_both_spelled_in_another_case(tmp_path, _local_storage):
    older = _stored(tmp_path, OLDER, pl.DataFrame({"K": [1, 2], "Rev": [5, 5], ROWID_COL: [10, 11]}))
    incoming = pl.DataFrame({"k": [1, 2, 3], "rev": [5, 6, 1], "v": ["same", "newer", "new key"]})
    cache: dict = {}

    kept = filter_stale_incoming_rows(incoming, [older], ["k"], "rev", file_cache=cache)

    assert kept.rows() == [(2, 6, "newer"), (3, 1, "new key")]
    # the frame it read is the one the matching that follows is handed
    found = identify_deleted_rowids(kept, [older], ["k"], file_cache=cache)
    assert delete_pairs_to_list(found) == [(older[0], 11)]


# ---------------------------------------------------------------------------
# The helper
# ---------------------------------------------------------------------------

def test_a_frame_that_has_every_wanted_column_is_handed_back_itself():
    frame = pl.DataFrame({"id": [1], "ID": [2], ROWID_COL: [10]})

    assert _columns_bound_by_name(frame, ["id", ROWID_COL]) is frame
    assert _columns_bound_by_name(frame, []) is frame


def test_a_column_under_its_own_name_is_that_column_whatever_else_is_there():
    """Wanted ``id``, and the file has ``ID`` and ``id``: the one that is named so."""
    frame = pl.DataFrame({"ID": [1], "id": [2]})

    assert _columns_bound_by_name(frame, ["id"]).get_column("id").to_list() == [2]


def test_the_first_of_several_spellings_is_the_column_as_for_a_read():
    frame = pl.DataFrame({"v": [0], "ID": [1], "Id": [2]})

    bound = _columns_bound_by_name(frame, ["id"])

    assert bound.columns == ["v", "id", "Id"]
    assert bound.get_column("id").to_list() == [1]


def test_a_column_wanted_under_its_own_name_is_not_given_to_another():
    """Wanted ``ID`` and ``id``, the file has ``ID`` alone: it is ``ID``, and ``id`` is lacking."""
    frame = pl.DataFrame({"ID": [1]})

    assert _columns_bound_by_name(frame, ["ID", "id"]).columns == ["ID"]
    assert _columns_bound_by_name(frame, ["id", "ID"]).columns == ["ID"]


def test_one_column_is_given_to_one_name():
    frame = pl.DataFrame({"ID": [1]})

    assert _columns_bound_by_name(frame, ["id", "Id"]).columns == ["id"]


def test_nothing_is_renamed_for_a_name_of_other_letters():
    frame = pl.DataFrame({"É": [1]})

    assert _columns_bound_by_name(frame, ["é"]) is frame


# ---------------------------------------------------------------------------
# What is read from a file
# ---------------------------------------------------------------------------

def test_a_column_asked_for_in_another_case_is_read_under_the_files_spelling():
    project = StorageInterface._project_columns

    assert project(["ID", "v", ROWID_COL], ["id", ROWID_COL]) == [ROWID_COL, "ID"]
    assert project(["v", "ID", "Id"], ["id"]) == ["ID"], "the first, as for a read"
    assert project(["ID", "id"], ["id"]) == ["id"], "its own name first"
    assert project(["ID"], ["ID", "id"]) == ["ID"]
    assert project(["ID"], ["id", "Id"]) == ["ID"], "once"
    assert project(["É"], ["é"]) is None, "another column: none of what was asked for is there"


def test_what_was_asked_for_by_its_own_name_is_read_as_it_always_was():
    project = StorageInterface._project_columns

    assert project(["a", "b", "c"], ["c", "a"]) == ["c", "a"]
    assert project(["a", "b"], ["x"]) is None
    assert project(["a", "b"], ["a", "x"]) == ["a"]
    assert project(["a", "b"], None) is None
    assert project(["a", "b"], []) is None


def test_a_file_read_for_its_key_columns_is_matched_under_the_other_spelling(tmp_path, _local_storage):
    """The whole way: the columns asked of the storage, the names, the match."""
    older = _stored(tmp_path, OLDER, pl.DataFrame({
        "ID": [1, 2, 3], "v": ["one", "two", "three"], "REV": [5, 5, 5], ROWID_COL: [10, 11, 12]}))
    newer = _stored(tmp_path, NEWER, pl.DataFrame({"id": [7], "v": ["seven"], "rev": [5], ROWID_COL: [20]}))
    files = [older, newer]
    columns = ["id", "rev", ROWID_COL]

    def pairs(incoming: pl.DataFrame) -> list:
        return delete_pairs_to_list(identify_deleted_rowids(incoming, files, ["id"], read_columns=columns))

    assert pairs(pl.DataFrame({"id": [2, 7]})) == [(older[0], 11), (newer[0], 20)]
    assert pairs(pl.DataFrame({"id": pl.Series([None], dtype=pl.Int64)})) == []

    incoming = pl.DataFrame({"id": [1, 2, 7], "rev": [9, 5, 4], "v": ["newer", "same", "stale"]})
    kept = filter_stale_incoming_rows(incoming, files, ["id"], "rev", read_columns=columns)
    assert kept.rows() == [(1, 9, "newer")]


def test_a_file_read_whole_is_matched_under_the_other_spelling(tmp_path, _local_storage):
    older = _stored(tmp_path, OLDER, pl.DataFrame({"ID": [1, 2], "v": ["one", "two"], ROWID_COL: [10, 11]}))

    found = identify_deleted_rowids(pl.DataFrame({"id": [2]}), [older], ["id"])

    assert delete_pairs_to_list(found) == [(older[0], 11)]


def test_the_key_values_kept_for_a_small_file_are_those_of_the_column_it_spells_otherwise(tmp_path, _local_storage):
    """A file met once is known by the name that was asked for: it is ruled
    out for a key it does not hold, and read for one it holds."""
    older = _stored(tmp_path, OLDER, pl.DataFrame({"ID": [1, 2], "v": ["one", "two"], ROWID_COL: [10, 11]}))
    processing._FILE_KEY_VALUES.clear()
    try:
        identify_deleted_rowids(pl.DataFrame({"id": [2]}), [older], ["id"], read_columns=["id", ROWID_COL])

        def left(keys: list) -> list:
            return list(processing.drop_files_without_incoming_keys(
                [older], pl.DataFrame({"id": keys}), ["id"]))

        assert left([9]) == []
        assert left([1]) == [older]
    finally:
        processing._FILE_KEY_VALUES.clear()

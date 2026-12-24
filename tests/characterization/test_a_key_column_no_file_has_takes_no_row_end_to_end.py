"""
A keyed write takes no row by a column the table does not have, through the
public writer.

A key column a file lacks is NULL in every row of that file, to a keyed write
as to a read.  Of a column that no file has (a misspelt name, a column renamed
at the source) that made one NULL key name every row of the table: a delete
emptied it, a one-row upsert replaced it, and both reported success.
"""
from __future__ import annotations

import dataclasses
import importlib
import uuid

import polars as pl
import pytest

import supertable.processing as processing
from supertable.data_writer import DataWriter
from supertable.simple_table import SCHEMA_OF_FILES_KEY, SimpleTable
from supertable.super_table import SuperTable

data_writer = importlib.import_module("supertable.data_writer")

ORG = "kladna-soft"
ROLE = "superadmin"
T = "facts"


class Lake:
    def __init__(self):
        sup = f"nokey_{uuid.uuid4().hex[:10]}"
        self.super_table = SuperTable(sup, ORG)
        self.writer = DataWriter(super_name=sup, organization=ORG)
        self.write({"id": [1, 2, 3, 4], "region": ["EU", "EU", "US", "US"], "v": [1, 1, 1, 1]})

    def write(self, frame, keys=(), **options):
        return tuple(self.writer.write(role_name=ROLE, simple_name=T, data=pl.DataFrame(frame),
                                       overwrite_columns=list(keys), **options))[2:]

    def snapshot(self) -> dict:
        return SimpleTable(self.super_table, T).get_simple_table_snapshot()[0]

    def ids(self) -> list:
        snapshot = self.snapshot()
        dead = set()
        if snapshot.get("tombstone"):
            dead = set(processing.load_tombstone(
                snapshot["tombstone"], allow_cache=False, required=True)[processing.ROWID_COL].to_list())
        out = []
        for resource in snapshot["resources"]:
            frame = processing._read_parquet_safe(resource["file"], required=True)
            out += [row.get("id") for row in frame.iter_rows(named=True) if row[processing.ROWID_COL] not in dead]
        return sorted(out, key=lambda value: (value is None, value))


@pytest.fixture
def lake(hermetic_fakeredis):
    processing._STATS_CACHE.clear()
    processing._TOMBSTONE_CACHE.clear()
    yield Lake()
    processing._STATS_CACHE.clear()
    processing._TOMBSTONE_CACHE.clear()


def _null() -> pl.Series:
    return pl.Series([None], dtype=pl.Int64)


REFUSED = {
    "delete": ({"idd": _null()}, ["idd"], {"delete_only": True}),
    "delete, not NULL": ({"idd": [1]}, ["idd"], {"delete_only": True}),
    "delete, composite": ({"region": ["EU"], "idd": _null()}, ["region", "idd"], {"delete_only": True}),
    "delete, newer_than": ({"id": [1], "vv": [0]}, ["id"], {"delete_only": True, "newer_than": "vv"}),
    "upsert": ({"idd": _null(), "v": [2]}, ["idd"], {}),
    "upsert, one NULL in a batch": ({"idd": [1, 2, None], "v": [2, 2, 2]}, ["idd"], {}),
    "upsert, composite": ({"region": ["EU"], "idd": _null(), "v": [2]}, ["region", "idd"], {}),
}


@pytest.mark.parametrize("case", list(REFUSED))
def test_a_write_that_would_take_rows_by_it_is_refused_and_changes_nothing(lake, case):
    frame, keys, options = REFUSED[case]
    with pytest.raises(ValueError, match="does not have.*SUPERTABLE_REFUSE_UNKNOWN_KEY_COLUMNS"):
        lake.write(frame, keys, **options)
    assert lake.ids() == [1, 2, 3, 4]


def test_with_the_setting_off_a_delete_goes_on_without_its_version_column(lake, monkeypatch):
    """As it did in every release: a row without a version is older than any."""
    monkeypatch.setattr(data_writer, "settings", dataclasses.replace(
        data_writer.settings, SUPERTABLE_REFUSE_UNKNOWN_KEY_COLUMNS=False))
    frame, keys, options = REFUSED["delete, newer_than"]
    assert lake.write(frame, keys, **options) == (0, 1)
    assert lake.ids() == [2, 3, 4]


@pytest.mark.parametrize("case", [case for case in REFUSED if case != "delete, newer_than"])
def test_with_the_setting_off_it_matches_no_row(lake, monkeypatch, case):
    monkeypatch.setattr(data_writer, "settings", dataclasses.replace(
        data_writer.settings, SUPERTABLE_REFUSE_UNKNOWN_KEY_COLUMNS=False))
    frame, keys, options = REFUSED[case]
    inserted = 0 if options else pl.DataFrame(frame).height
    assert lake.write(frame, keys, **options) == (inserted, 0)
    assert [i for i in lake.ids() if i is not None] == [1, 2, 3, 4]


def test_the_first_write_under_a_longer_key_replaces_the_row_each_key_names(lake):
    """Also where the rows it replaces have been written before: the dead
    ones do not count as several."""
    lake.write({"id": [1], "v": [2]}, ["id"])
    assert lake.write({"id": [1, 2], "g": pl.Series([None, None], dtype=pl.Int64), "v": [3, 3]}, ["id", "g"]) == (2, 2)
    assert lake.ids() == [1, 2, 3, 4]


def test_an_upsert_that_adds_a_key_column_without_a_null_matches_nothing(lake):
    assert lake.write({"code": ["a"], "v": [2]}, ["code"]) == (1, 0)


def test_a_delete_from_a_table_without_files_has_nothing_to_delete(lake):
    lake.write({"id": [1, 2, 3, 4]}, ["id"], delete_only=True)
    assert lake.write({"idd": _null()}, ["idd"], delete_only=True) == (0, 0)


@pytest.mark.parametrize("statistics", ["kept", "lost"])
def test_a_table_whose_schema_lists_only_the_last_writes_columns_is_asked_file_by_file(lake, monkeypatch, statistics):
    """A snapshot of 3.5.8: ``region`` and ``v`` are in the older file only.
    The statistics say so, or, where they are gone, the footers."""
    lake.write({"id": [5]})
    newest = SimpleTable.get_simple_table_snapshot

    def as_written_by_an_older_release(self):
        snapshot, path = newest(self)
        snapshot = dict(snapshot, schema={"id": "Int64", "__rowid__": "Int64"})
        snapshot.pop(SCHEMA_OF_FILES_KEY, None)
        if statistics == "lost":
            snapshot["stats_file"] = None
        return snapshot, path

    monkeypatch.setattr(SimpleTable, "get_simple_table_snapshot", as_written_by_an_older_release)
    assert lake.write({"REGION": ["EU"]}, ["REGION"], delete_only=True) == (0, 2)
    assert lake.write({"id": [5], "region": pl.Series([None], dtype=pl.String)}, ["id", "region"], delete_only=True) == (0, 1)
    with pytest.raises(ValueError, match="'regoin'"):
        lake.write({"regoin": _null()}, ["regoin"], delete_only=True)


@pytest.mark.parametrize("name", ["detail.code", "detail"])
def test_a_field_of_a_nested_column_is_no_column(lake, monkeypatch, name):
    """The statistics of an older release name the field ``code`` of a column
    ``detail`` as they would name a column ``detail.code``."""
    lake.write({"id": [5], "detail": [{"code": 7}]})
    lake.write({"id": [6]})
    newest, load = SimpleTable.get_simple_table_snapshot, data_writer.load_stats

    def as_written_by_an_older_release(self):
        snapshot, path = newest(self)
        snapshot = dict(snapshot, schema={"id": "Int64", "__rowid__": "Int64"})
        snapshot.pop(SCHEMA_OF_FILES_KEY, None)
        return snapshot, path

    monkeypatch.setattr(SimpleTable, "get_simple_table_snapshot", as_written_by_an_older_release)
    monkeypatch.setattr(data_writer, "load_stats", lambda *a, **k: load(*a, **k).drop("exact_type"))
    if name == "detail":
        assert lake.write({"detail": [{"code": 7}]}, ["detail"], delete_only=True) == (0, 1)
    else:
        with pytest.raises(ValueError, match="'detail.code'"):
            lake.write({name: _null()}, [name], delete_only=True)
    assert lake.ids() == [1, 2, 3, 4] + [5] * (name != "detail") + [6]

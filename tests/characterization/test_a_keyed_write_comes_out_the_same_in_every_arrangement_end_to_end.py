"""
A keyed write comes out the same in every arrangement in which its rows can be
found, through the public writer.

A keyed write finds the rows it replaces by a join or by a scan
(``SUPERTABLE_DUCKDB_WRITE_PROBE``), over the files that the statistics and
this process's memory of small files did not rule out.  Four writes that were
refused in one arrangement and carried out, or carried out wrongly, in
another:

* an Enum version beside a text version: refused by the join, compared as
  texts by the scan;
* a version column that is a struct in a file and text in the frame: refused
  by the join, every incoming row declared stale by the scan;
* a key column that is text in the frame and whole numbers in a file, in a
  write whose other key lies in no file: carried out where the file was ruled
  out by what this process remembers of it, refused everywhere else;
* a key or a version column named ``__file__``: with the scan, the caller's
  values went into the deletion vector as file names, and the vector could
  never be drained.

``supertable/tests/test_a_keyed_write_is_refused_or_carried_out_whichever_way_its_rows_are_found.py``
holds the parts.  Each test here runs in the four arrangements and expects one
outcome.
"""
from __future__ import annotations

import dataclasses
import importlib
import uuid

import polars as pl
import pytest

import supertable.processing as processing
from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.simple_table import SimpleTable
from supertable.super_table import SuperTable

# The tables here hold files of several types, which a writer that compares
# types no longer makes.
pytestmark = pytest.mark.usefixtures("every_frame_is_taken_as_it_is")

data_writer = importlib.import_module("supertable.data_writer")

ORG = "kladna-soft"
ROLE = "superadmin"
T = "facts"


class Lake:
    def __init__(self):
        self.sup = f"same_{uuid.uuid4().hex[:10]}"
        self.super_table = SuperTable(self.sup, ORG)
        self.writer = DataWriter(super_name=self.sup, organization=ORG)
        self.writer.configure_table(role_name=ROLE, simple_name=T, max_memory_chunk_size=1024)   # nothing is merged

    def write(self, frame, keys=(), **options):
        """What ``write`` returns: (columns, rows, inserted, deleted)."""
        return tuple(self.writer.write(role_name=ROLE, simple_name=T, data=frame,
                                       overwrite_columns=list(keys), **options))

    def read(self, sql: str) -> list:
        frame, status, message = DataReader(super_name=self.sup, organization=ORG, query=sql).execute(
            role_name=ROLE, engine=engine.DUCKDB)
        assert str(status).endswith("OK"), message
        return frame.rows()

    def snapshot(self) -> dict:
        return SimpleTable(self.super_table, T).get_simple_table_snapshot()[0]

    def compact(self) -> dict:
        return self.writer.compact(role_name=ROLE, simple_name=T, force_tombstones=True)


def forget():
    processing._STATS_CACHE.clear()
    processing._TOMBSTONE_CACHE.clear()
    processing._FILE_KEY_VALUES.clear()


@pytest.fixture(params=["the join", "the join, nothing ruled out", "the scan", "the scan, nothing ruled out"])
def lake(request, monkeypatch):
    if "scan" in request.param:
        monkeypatch.setattr(processing, "settings", dataclasses.replace(
            processing.settings, SUPERTABLE_DUCKDB_WRITE_PROBE=True))
    if "nothing ruled out" in request.param:
        monkeypatch.setattr(data_writer, "prune_overlapping_files_by_stats", lambda files, *a, **k: files)
        monkeypatch.setattr(processing, "drop_files_without_incoming_keys", lambda files, *a, **k: files)
    forget()
    yield Lake()
    forget()


# ---------------------------------------------------------------------------
# An Enum version beside a text version
# ---------------------------------------------------------------------------

AMZ = pl.Enum(["a", "m", "z"])
ZMA = pl.Enum(["z", "m", "a"])


@pytest.mark.parametrize("stored, sent", [(pl.Utf8, AMZ), (AMZ, pl.Utf8), (ZMA, pl.Utf8), (pl.Utf8, ZMA)], ids=str)
def test_an_enum_version_and_a_text_version_use_the_tables_order(lake, stored, sent):
    lake.write(pl.DataFrame({"k": [1, 2, 3], "v": pl.Series(["m", "m", "m"], dtype=stored), "tag": ["old"] * 3}))

    done = lake.write(pl.DataFrame({"k": [1, 2, 3], "v": pl.Series(["a", "m", "z"], dtype=sent), "tag": ["new"] * 3}),
                      keys=["k"], newer_than="v")

    assert done[2:] == (1, 1)
    expected = [
        (1, "a", "new"), (2, "m", "old"), (3, "m", "old")] if stored == ZMA else [
        (1, "m", "old"), (2, "m", "old"), (3, "z", "new")]
    assert lake.read(f"SELECT k, CAST(v AS VARCHAR) AS v, tag FROM {T} ORDER BY k") == expected


# ---------------------------------------------------------------------------
# A version column that is nested in a file
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("kind", ["struct", "list"])
def test_a_version_that_is_nested_in_the_table_and_text_in_the_frame_is_refused(lake, kind):
    nested = (pl.Series("v", [{"a": "m"}] * 3, dtype=pl.Struct({"a": pl.Utf8})) if kind == "struct"
              else pl.Series("v", [["m"]] * 3, dtype=pl.List(pl.Utf8)))
    lake.write(pl.DataFrame({"k": [1, 2, 3], "v": nested}))

    with pytest.raises(processing.VersionNotComparable):
        lake.write(pl.DataFrame({"k": [1, 2, 3], "v": ["a", "m", "z"]}), keys=["k"], newer_than="v")
        # the scan, beside the struct: (.., 0, 0), every row "stale"

    assert lake.read(f"SELECT count(*) AS n FROM {T}") == [(3,)]


# ---------------------------------------------------------------------------
# A key the join refuses, in a write whose other key lies in no file
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("k", [1, 50], ids=["k lies in the file", "k lies in no file"])
@pytest.mark.parametrize("met_before", [True, False], ids=["a process that wrote the file", "a process that did not"])
def test_a_key_the_join_refuses_is_refused_wherever_the_other_key_lies(lake, k, met_before):
    lake.write(pl.DataFrame({"k": [1, 2], "g": [10, 20], "tag": ["e1", "e2"]}), keys=["k"])
    if not met_before:
        forget()

    with pytest.raises(ValueError, match="cannot be matched as a key"):
        lake.write(pl.DataFrame({"k": [k], "g": ["text"], "tag": ["n"]}), keys=["k", "g"])
        # k = 50, the join, in the process that wrote the file: (3, 1, 1, 0)

    assert lake.read(f"SELECT tag FROM {T} ORDER BY tag") == [("e1",), ("e2",)]


def test_a_write_keyed_on_both_columns_in_their_own_types_is_carried_out(lake):
    lake.write(pl.DataFrame({"k": [1, 2], "g": [10, 20], "tag": ["e1", "e2"]}), keys=["k"])

    assert lake.write(pl.DataFrame({"k": [50], "g": [10], "tag": ["n"]}), keys=["k", "g"])[2:] == (1, 0)
    assert lake.write(pl.DataFrame({"k": [1], "g": [10], "tag": ["e1b"]}), keys=["k", "g"])[2:] == (1, 1)
    assert lake.read(f"SELECT tag FROM {T} ORDER BY tag") == [("e1b",), ("e2",), ("n",)]


# ---------------------------------------------------------------------------
# A key or a version column named like the vector's file column
# ---------------------------------------------------------------------------

FILE = "__file__"


def test_a_key_column_named_like_the_vectors_file_column(lake):
    lake.write(pl.DataFrame({FILE: [1, 2, 3, 4], "uid": [0, 1, 2, 3]}))

    assert lake.write(pl.DataFrame({FILE: [2, 3], "uid": [10, 11]}), keys=[FILE])[2:] == (2, 2)
    assert lake.write(pl.DataFrame({FILE: [4]}), keys=[FILE], delete_only=True)[3] == 1

    assert lake.read(f'SELECT "{FILE}", uid FROM {T} ORDER BY 1') == [(1, 0), (2, 10), (3, 11)]
    snapshot = lake.snapshot()
    files = {resource["file"] for resource in snapshot["resources"]}
    vector = processing.load_tombstone(snapshot["tombstone"], allow_cache=False, required=True)
    named = set(vector[processing.TOMBSTONE_FILE_COL].to_list())
    assert named and named <= files                          # the scan: {'2', '3', '4'}
    # and so the vector can be drained
    assert lake.compact()["tombstone_rows_removed"] == vector.height
    assert not lake.snapshot().get("tombstone_rows")
    assert lake.read(f'SELECT "{FILE}", uid FROM {T} ORDER BY 1') == [(1, 0), (2, 10), (3, 11)]


def test_a_version_column_named_like_the_vectors_file_column(lake):
    lake.write(pl.DataFrame({"k": [1, 2], FILE: [10, 21], "uid": [0, 1]}))

    done = lake.write(pl.DataFrame({"k": [2, 3], FILE: [22, 1], "uid": [10, 11]}), keys=["k"], newer_than=FILE)

    assert done == (3, 2, 2, 1)
    assert lake.read(f'SELECT k, "{FILE}", uid FROM {T} ORDER BY k') == [(1, 10, 0), (2, 22, 10), (3, 1, 11)]
    snapshot = lake.snapshot()
    vector = processing.load_tombstone(snapshot["tombstone"], allow_cache=False, required=True)
    assert set(vector[processing.TOMBSTONE_FILE_COL].to_list()) <= {r["file"] for r in snapshot["resources"]}

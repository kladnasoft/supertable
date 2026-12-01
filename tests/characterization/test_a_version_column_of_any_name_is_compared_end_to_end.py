"""
A write with ``newer_than`` compares versions whatever the frame's columns
are called, through the public writer.

``supertable/tests/test_a_version_column_of_any_name_is_compared.py`` says
what was wrong: the greatest version of a key was held beside the incoming
rows under the fixed name ``__existing_max__``, and a frame with a column of
that name had its rows compared with themselves.  With it for the version
column, a newer row was dropped as stale by the join, and a new key's row
with it by the scan; the write returned normally.

Each test runs in the four ways a keyed write can find its rows (the join or
the scan, with files ruled out before or not) and expects one answer.
"""
from __future__ import annotations

import dataclasses
import importlib
import io
import uuid

import polars as pl
import pytest

import supertable.processing as processing
from supertable.data_writer import DataWriter
from supertable.simple_table import SimpleTable
from supertable.super_table import SuperTable

data_writer = importlib.import_module("supertable.data_writer")

ORG = "kladna-soft"
ROLE = "superadmin"
T = "facts"
TAKEN = "__existing_max__"


class Lake:
    def __init__(self):
        self.sup = f"names_{uuid.uuid4().hex[:10]}"
        self.super_table = SuperTable(self.sup, ORG)
        self.storage = self.super_table.storage
        self.writer = DataWriter(super_name=self.sup, organization=ORG)
        self.writer.configure_table(role_name=ROLE, simple_name=T, max_memory_chunk_size=1024)   # nothing is merged

    def write(self, frame, keys=(), **options):
        """What ``write`` returns: (columns, rows, inserted, deleted)."""
        return tuple(self.writer.write(role_name=ROLE, simple_name=T, data=frame,
                                       overwrite_columns=list(keys), **options))

    def rows(self, *columns) -> list:
        """The live rows, from the table's files and its deletion vector."""
        snapshot = SimpleTable(self.super_table, T).get_simple_table_snapshot()[0]
        dead = set()
        if snapshot.get("tombstone"):
            dead = set(processing.load_tombstone(
                snapshot["tombstone"], allow_cache=False, required=True)[processing.ROWID_COL].to_list())
        out = []
        for resource in snapshot["resources"]:
            frame = pl.read_parquet(io.BytesIO(self.storage.read_bytes(resource["file"])))
            for row in frame.iter_rows(named=True):
                if row.get(processing.ROWID_COL) not in dead:
                    out.append(tuple(row.get(column) for column in columns))
        return sorted(out, key=repr)


@pytest.fixture(params=["the join", "the join, nothing ruled out", "the scan", "the scan, nothing ruled out"])
def lake(request, hermetic_fakeredis, monkeypatch):
    if "scan" in request.param:
        monkeypatch.setattr(processing, "settings", dataclasses.replace(
            processing.settings, SUPERTABLE_DUCKDB_WRITE_PROBE=True))
    if "nothing ruled out" in request.param:
        monkeypatch.setattr(data_writer, "prune_overlapping_files_by_stats", lambda files, *a, **k: files)
        monkeypatch.setattr(processing, "drop_files_without_incoming_keys", lambda files, *a, **k: files)
    processing._STATS_CACHE.clear()
    processing._TOMBSTONE_CACHE.clear()
    yield Lake()
    processing._STATS_CACHE.clear()
    processing._TOMBSTONE_CACHE.clear()


@pytest.mark.parametrize("version", [TAKEN, "ver"])
def test_the_reported_write(lake, version):
    lake.write(pl.DataFrame({"k": [1, 2], version: [10, 21], "uid": [0, 1]}))

    done = lake.write(pl.DataFrame({"k": [2, 3], version: [22, 1], "uid": [10, 11]}),
                      keys=["k"], newer_than=version)

    assert done == (3, 2, 2, 1)                              # the join: (3, 1, 1, 0); the scan: (3, 0, 0, 0)
    assert lake.rows("k", version, "uid") == [(1, 10, 0), (2, 22, 10), (3, 1, 11)]


def test_an_older_row_under_that_name_is_still_stale(lake):
    lake.write(pl.DataFrame({"k": [1, 2], TAKEN: [10, 21], "uid": [0, 1]}))

    done = lake.write(pl.DataFrame({"k": [1, 2], TAKEN: [10, 20], "uid": [10, 11]}),
                      keys=["k"], newer_than=TAKEN)

    assert done[2:] == (0, 0)
    assert lake.rows("k", TAKEN, "uid") == [(1, 10, 0), (2, 21, 1)]


def test_a_key_column_of_that_name(lake):
    lake.write(pl.DataFrame({TAKEN: [1, 2], "v": [10, 21], "uid": [0, 1]}))

    done = lake.write(pl.DataFrame({TAKEN: [2, 3], "v": [22, 1], "uid": [10, 11]}),
                      keys=[TAKEN], newer_than="v")

    assert done == (3, 2, 2, 1)
    assert lake.rows(TAKEN, "v", "uid") == [(1, 10, 0), (2, 22, 10), (3, 1, 11)]


def test_a_column_of_that_name_that_is_neither_is_written_as_it_is(lake):
    """With the scan the rows were compared with this column (no version
    here is greater than its 500) and the column was dropped from the frame."""
    lake.write(pl.DataFrame({"k": [1, 2], "v": [10, 21], TAKEN: [0, 0]}))

    done = lake.write(pl.DataFrame({"k": [2, 3], "v": [22, 1], TAKEN: [500, 501]}),
                      keys=["k"], newer_than="v")

    assert done == (3, 2, 2, 1)
    assert lake.rows("k", "v", TAKEN) == [(1, 10, 0), (2, 22, 500), (3, 1, 501)]

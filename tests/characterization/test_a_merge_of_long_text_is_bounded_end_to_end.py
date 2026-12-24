"""
The appends of a table with long text merge a bounded amount of it, through
the public writer (``test_a_merge_counts_text_by_its_bytes.py`` is the unit
side).

The append that opened the small-file gate decoded every small file into one
chunk, 1.9 GiB of repetitive JSON for 2.8 MiB stored, and was killed for its
memory.  So was every write after it: the gate stayed open.
"""
from __future__ import annotations

import uuid

import polars as pl
import pytest

import supertable.processing as processing
from supertable.data_writer import DataWriter
from supertable.simple_table import SimpleTable
from supertable.super_table import SuperTable

ORG = "kladna-soft"
ROLE = "superadmin"
T = "tickets"
# Closes a chunk at 32 x this, of which text counts for four: 800,000 bytes of it.
CHUNK = 100_000
TEXT = 800_000


class Lake:
    def __init__(self):
        sup = f"text_{uuid.uuid4().hex[:10]}"
        self.super_table = SuperTable(sup, ORG)
        self.writer = DataWriter(super_name=sup, organization=ORG)
        self.next = 0

    def append(self, rows=5, length=10_000):
        first, self.next = self.next, self.next + rows
        self.writer.write(role_name=ROLE, simple_name=T, overwrite_columns=[], data=pl.DataFrame(
            {"id": range(first, first + rows), "body": ["x" * length] * rows}))

    def limits(self, files):
        self.writer.configure_table(role_name=ROLE, simple_name=T, max_memory_chunk_size=CHUNK,
                                    max_overlapping_files=files)

    def resources(self) -> list:
        return SimpleTable(self.super_table, T).get_simple_table_snapshot()[0]["resources"]

    def ids(self) -> list:
        return sorted(i for r in self.resources()
                      for i in processing._read_parquet_safe(r["file"], required=True).get_column("id").to_list())


@pytest.fixture
def lake(hermetic_fakeredis):
    yield Lake()


@pytest.fixture
def merged(monkeypatch):
    """The bytes of text of every chunk that is merged."""
    sizes = []
    real = processing._MergeChunk.merged

    def counted(self):
        sizes.append(sum(f.get_column("body").str.len_bytes().sum() for f in self.frames))
        return real(self)

    monkeypatch.setattr(processing._MergeChunk, "merged", counted)
    return sizes


def test_appends_merge_a_bounded_amount_of_text_and_each_row_once(lake, merged):
    lake.append()
    lake.limits(files=40)
    for _ in range(119):
        lake.append()
    assert lake.ids() == list(range(600))
    assert merged and max(merged) <= TEXT + 50_000
    assert sum(merged) <= 1.5 * 600 * 10_000             # a row is rewritten about once
    assert len(lake.resources()) < 45


def test_a_table_an_older_release_merged_goes_on(lake, merged, monkeypatch):
    """Its large file records nothing of its text.  The write that finds the
    gate open looks, leaves it alone, and records it for every process."""
    lake.append(rows=100)
    lake.limits(files=4)
    newest = SimpleTable.get_simple_table_snapshot

    def as_an_older_release_left_it(self):
        snapshot, path = newest(self)
        resources = [{k: v for k, v in r.items() if k != "decoded_size"} for r in snapshot["resources"]]
        return dict(snapshot, resources=resources), path

    with monkeypatch.context() as older:
        older.setattr(SimpleTable, "get_simple_table_snapshot", as_an_older_release_left_it)
        for _ in range(2):
            lake.append(rows=1, length=1000)
    lake.append(rows=1, length=1000)
    large = max(lake.resources(), key=lambda r: r["rows"])
    assert large["rows"] == 100 and processing._resource_decoded_estimate(large) >= 24 * CHUNK
    assert merged == [3000] and len(lake.resources()) == 2
    assert lake.ids() == list(range(103))


def test_the_dead_rows_of_such_a_file_are_not_taken_out_for_a_merge(lake, monkeypatch):
    """Taking them out reads the file whole, a gigabyte of text, for a merge
    that then leaves it alone.  It is measured before that."""
    lake.append(rows=100)
    large = lake.resources()[0]["file"]
    lake.limits(files=4)
    newest = SimpleTable.get_simple_table_snapshot

    def as_an_older_release_left_it(self):
        snapshot, path = newest(self)
        resources = [{k: v for k, v in r.items() if k != "decoded_size"} for r in snapshot["resources"]]
        return dict(snapshot, resources=resources), path

    def replace(id_):
        lake.writer.write(role_name=ROLE, simple_name=T, overwrite_columns=["id"],
                          data=pl.DataFrame({"id": [id_], "body": ["new"]}))

    whole = []
    real = processing._read_parquet_safe

    def read(path, *a, **k):
        if not k.get("columns"):
            whole.append(path)
        return real(path, *a, **k)

    with monkeypatch.context() as patched:
        patched.setattr(SimpleTable, "get_simple_table_snapshot", as_an_older_release_left_it)
        replace(0)
        replace(1)
    with monkeypatch.context() as patched:
        patched.setattr(processing, "_read_parquet_safe", read)
        replace(2)
        replace(3)
    assert whole and large not in whole
    snapshot = SimpleTable(lake.super_table, T).get_simple_table_snapshot()[0]
    assert [r["rows"] for r in snapshot["resources"]] == [100, 4] and snapshot["resources"][0]["file"] == large
    vector = processing.load_tombstone(snapshot["tombstone"], allow_cache=False)
    assert vector[processing.TOMBSTONE_FILE_COL].to_list() == [large] * 4 and snapshot["tombstone_rows"] == 4

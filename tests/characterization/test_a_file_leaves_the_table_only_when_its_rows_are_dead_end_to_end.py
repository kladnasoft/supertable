"""
A file leaves the table as "fully dead" only when its own rows are, and a
delete of everything says how many rows it took, through the public writer.

``supertable/tests/test_the_reclaim_drops_a_file_only_when_its_own_rows_are_dead.py``
says what was wrong: a deletion vector that names a file for a row the file
does not hold (a part written by an earlier library or another tool) made the
reclaim drop that file with a live row in it, and the row the pair did hide
was read again; and a delete of everything subtracted pairs that hide no row
of the table from what it reported.

The foreign pair is put into the table's vector here by publishing the
snapshot again with one more part.  The real writer and reader run over the
hermetic fake Redis.
"""
from __future__ import annotations

import os
import uuid

import polars as pl
import pytest

import supertable.processing as processing
from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.processing import ROWID_COL, TOMBSTONE_FILE_COL, tombstone_parts
from supertable.redis_catalog import RedisCatalog
from supertable.simple_table import SimpleTable
from supertable.super_table import SuperTable
from tests.characterization.raw_files_oracle import ORG

ROLE = "superadmin"
T = "facts"


class Lake:
    def __init__(self):
        self.sup = f"dead_{uuid.uuid4().hex[:10]}"
        self.super_table = SuperTable(self.sup, ORG)
        self.storage = self.super_table.storage
        self.writer = DataWriter(super_name=self.sup, organization=ORG)
        self.writer.configure_table(role_name=ROLE, simple_name=T, max_memory_chunk_size=1024)   # nothing is merged

    def write(self, frame, keys=(), **options):
        """What ``write`` returns: (columns, rows, inserted, deleted)."""
        return tuple(self.writer.write(role_name=ROLE, simple_name=T, data=frame,
                                       overwrite_columns=list(keys), **options))

    def put(self, *keys):
        return self.write(pl.DataFrame({"k": list(keys), "v": [f"v{k}" for k in keys]}))

    def delete(self, *keys):
        return self.write(pl.DataFrame({"k": list(keys)}), keys=["k"], delete_only=True)

    def delete_everything(self):
        return self.write(pl.DataFrame({"k": pl.Series([], dtype=pl.Int64)}), delete_only=True)

    def keys(self) -> list:
        frame, status, message = DataReader(
            super_name=self.sup, organization=ORG, query=f"SELECT k FROM {T}",
        ).execute(role_name=ROLE, engine=engine.DUCKDB)
        assert str(status).endswith("OK"), message
        return sorted(frame["k"].to_list())

    def snapshot(self) -> dict:
        return SimpleTable(self.super_table, T).get_simple_table_snapshot()[0]

    def file_of(self, key) -> str:
        for resource in self.snapshot()["resources"]:
            if key in pl.read_parquet(resource["file"])["k"].to_list():
                return resource["file"]
        raise AssertionError(f"no file holds {key}")

    def rowid_of(self, key) -> int:
        frame = pl.read_parquet(self.file_of(key))
        return frame.filter(pl.col("k") == key)[ROWID_COL].item()

    def add_pairs_by_hand(self, pairs):
        """One more part of the vector, as a library that is not this one
        could have left it: published with the snapshot."""
        leaf = RedisCatalog().get_leaf(ORG, self.sup, T)
        payload = dict(leaf["payload"])
        folder = os.path.join(os.path.dirname(os.path.dirname(payload["resources"][0]["file"])), "by_hand")
        path = os.path.join(folder, f"{uuid.uuid4().hex}_deleted.parquet")
        frame = pl.DataFrame({TOMBSTONE_FILE_COL: [f for f, _ in pairs], ROWID_COL: [r for _, r in pairs]},
                             schema={TOMBSTONE_FILE_COL: pl.Utf8, ROWID_COL: pl.Int64})
        os.makedirs(folder, exist_ok=True)
        frame.write_parquet(path)
        payload["tombstone"] = tombstone_parts(payload.get("tombstone")) + [path]
        payload["tombstone_rows"] = int(payload.get("tombstone_rows") or 0) + len(pairs)
        RedisCatalog().set_leaf_payload_cas(ORG, self.sup, T, payload, leaf["path"])
        processing._TOMBSTONE_CACHE.clear()


@pytest.fixture
def lake():
    processing._TOMBSTONE_CACHE.clear()
    lake = Lake()
    lake.put(1, 2, 3)
    lake.put(4, 5, 6)
    yield lake
    processing._TOMBSTONE_CACHE.clear()


def reads_of_row_ids(monkeypatch) -> list:
    real, seen = processing._read_parquet_safe, []

    def spy(path, *args, **kwargs):
        if kwargs.get("columns") == [ROWID_COL]:
            seen.append(path)
        return real(path, *args, **kwargs)
    monkeypatch.setattr(processing, "_read_parquet_safe", spy)
    return seen


def test_a_file_named_for_another_files_row_keeps_its_live_row(lake):
    second = lake.file_of(4)
    lake.add_pairs_by_hand([(second, lake.rowid_of(1))])     # says of key 1 that it is in the second file
    assert lake.keys() == [2, 3, 4, 5, 6]

    assert lake.delete(5, 6)[3] == 2

    # three pairs under the second file, which has three rows: it was dropped,
    # key 4 with it, and key 1 was read again
    assert lake.keys() == [2, 3, 4]
    assert second in [resource["file"] for resource in lake.snapshot()["resources"]]


def test_a_write_that_replaces_every_row_of_a_file_drops_it_without_asking(lake, monkeypatch):
    second = lake.file_of(4)
    asked = reads_of_row_ids(monkeypatch)

    assert lake.delete(4, 5, 6)[3] == 3

    assert asked == []
    assert second not in [resource["file"] for resource in lake.snapshot()["resources"]]
    assert lake.keys() == [1, 2, 3] and not lake.snapshot().get("tombstone_rows")


def test_a_file_that_dies_over_two_writes_is_not_asked_either(lake, monkeypatch):
    """The vector is the writer's own from its first pair on: it is vouched
    for, and believed by name as it always was."""
    second = lake.file_of(4)
    lake.delete(4)
    assert processing.vector_is_vouched_for(lake.snapshot())
    asked = reads_of_row_ids(monkeypatch)

    assert lake.delete(5, 6)[3] == 2

    assert asked == []
    assert second not in [resource["file"] for resource in lake.snapshot()["resources"]]
    assert lake.keys() == [1, 2, 3]


def test_a_vector_with_a_part_from_elsewhere_is_checked_against_the_file(lake, monkeypatch):
    first, second = lake.file_of(1), lake.file_of(4)
    lake.delete(4)
    lake.add_pairs_by_hand([(first, lake.rowid_of(2))])      # a true pair, in a part the writer did not write
    assert not processing.vector_is_vouched_for(lake.snapshot())
    asked = reads_of_row_ids(monkeypatch)

    assert lake.delete(5, 6)[3] == 2

    assert asked == [second]                                 # asked once, for its row ids
    assert second not in [resource["file"] for resource in lake.snapshot()["resources"]]
    assert lake.keys() == [1, 3]
    # and it stays unvouched for until it is empty
    assert not processing.vector_is_vouched_for(lake.snapshot())


def test_a_delete_of_everything_counts_the_rows_it_took(lake):
    first = lake.file_of(1)
    gone = os.path.join(os.path.dirname(first), "merged-away_data.parquet")
    lake.add_pairs_by_hand([(gone, 900_001), (gone, 900_002)])       # pairs of a file the table no longer lists
    assert lake.keys() == [1, 2, 3, 4, 5, 6]

    assert lake.delete_everything()[3] == 6                  # reported 4

    assert lake.keys() == []


def test_a_delete_of_everything_after_deletes_counts_what_was_left(lake):
    lake.delete(2)
    lake.delete(5)

    assert lake.delete_everything()[3] == 4
    assert lake.keys() == []

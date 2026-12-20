"""
A dropped table's mirrors go with it, and a mirror that could not be listed is
not written, through the public writer.

``supertable/tests/test_a_parquet_mirror_that_cannot_be_brought_up_to_date_says_so.py``
says what was wrong: after ``SimpleTable.delete`` the folder of the table's
Parquet mirror still held every row the table had had, for any engine that
read the mirror; and a mirror whose folder could not be listed during a write
was filled with the new snapshot's files beside the last one's.
"""
from __future__ import annotations

import os
import uuid

import polars as pl
import pytest

import supertable.processing as processing
from supertable.data_reader import DataReader, Status, engine
from supertable.data_writer import DataWriter
from supertable.errors import DeletionInProgressError
from supertable.mirroring.mirror_formats import MirrorFormats
from supertable.simple_table import SimpleTable
from supertable.super_table import SuperTable
from tests.characterization.raw_files_oracle import ORG

ROLE = "superadmin"
T = "facts"


class Lake:
    def __init__(self):
        self.sup = f"gone_{uuid.uuid4().hex[:10]}"
        self.super_table = SuperTable(self.sup, ORG)
        self.storage = self.super_table.storage
        MirrorFormats.enable_with_lock(self.super_table, "PARQUET")
        self.writer = DataWriter(super_name=self.sup, organization=ORG)
        self.mirror_dir = os.path.join(ORG, self.sup, "parquet", T, "files")

    def write(self, keys, **options):
        return tuple(self.writer.write(role_name=ROLE, simple_name=T, overwrite_columns=["k"],
                                       data=pl.DataFrame({"k": pl.Series(list(keys), dtype=pl.Int64)}), **options))

    def mirrored(self) -> list:
        files = self.storage.list_files(self.mirror_dir, "*") if self.storage.exists(self.mirror_dir) else []
        return sorted(k for path in files for k in pl.read_parquet(path)["k"].to_list())

    def drop(self) -> None:
        SimpleTable(self.super_table, T).delete(ROLE)
        processing._STATS_CACHE.clear()
        processing._TOMBSTONE_CACHE.clear()
        self.writer = DataWriter(super_name=self.sup, organization=ORG)


@pytest.fixture
def lake():
    lake = Lake()
    lake.write([1, 2, 3, 4])
    assert lake.mirrored() == [1, 2, 3, 4]
    return lake


def test_the_mirror_of_a_dropped_table_is_gone(lake):
    lake.drop()

    assert lake.mirrored() == []                             # was [1, 2, 3, 4]
    assert not lake.storage.exists(os.path.join(ORG, lake.sup, "parquet", T))


def test_a_table_written_to_the_name_again_is_mirrored_alone(lake):
    lake.drop()

    lake.write([7, 8])

    assert lake.mirrored() == [7, 8]


def test_a_mirror_that_cannot_be_removed_keeps_the_table(lake, monkeypatch):
    """As when the table's own files cannot be removed: the drop raises, and
    the table is still there to be dropped again."""
    real = lake.storage.delete_tree

    def refused(path):
        if os.path.join("parquet", T) in path:
            raise PermissionError("forbidden")
        return real(path)
    with monkeypatch.context() as broken:
        broken.setattr(lake.storage, "delete_tree", refused)
        with pytest.raises(PermissionError, match="forbidden"):
            lake.drop()

    rows, status, message = DataReader(lake.sup, ORG, f"SELECT k FROM {T} ORDER BY k").execute(
        ROLE, engine=engine.DUCKDB,
    )
    assert status is Status.OK, message
    assert rows["k"].to_list() == lake.mirrored() == [1, 2, 3, 4]
    with pytest.raises(DeletionInProgressError, match="resume_delete"):
        lake.write([9])
    lake.drop()
    assert lake.mirrored() == []
    assert lake.write([9])[2] == 1
    assert lake.mirrored() == [9]


def test_a_mirror_whose_folder_cannot_be_listed_is_left_and_the_write_stands(lake, monkeypatch):
    real = lake.storage.list_files

    def refused(path, pattern="*"):
        if path.rstrip("/").endswith(os.path.join("parquet", T, "files")):
            raise OSError("listing refused")
        return real(path, pattern)
    with monkeypatch.context() as broken:
        broken.setattr(lake.storage, "list_files", refused)
        from supertable.errors import CommitOutcome, SecondaryOutputError
        with pytest.raises(SecondaryOutputError) as raised:
            lake.write([2], delete_only=True)
        assert raised.value.supertable_commit is CommitOutcome.PUBLISHED
        assert "PARQUET" in raised.value.failed_outputs

    assert lake.mirrored() == [1, 2, 3, 4]                   # was [1, 1, 2, 3, 3, 4, 4]
    lake.write([9])
    assert lake.mirrored() == [1, 3, 4, 9]

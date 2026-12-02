"""
A Parquet mirror that cannot be brought up to date says so, and a dropped
table's mirrors go with it.

The Parquet mirror of a table is a folder: every file in it is the table.

* **The folder could not be listed.**  The failure was taken for an empty
  folder, so nothing was known to be obsolete: the files of the new snapshot
  were copied in beside every file of the last one.  After a delete of key 2
  from a table of 1, 2, 3, 4 the table held 1, 3, 4 and the mirror 1, 1, 2, 3,
  3, 4, 4, and nothing was logged.  The mirror is not written now: the last
  one stays, and the failure is raised to whoever asked for the mirror.

* **An obsolete file could not be removed.**  That was a warning under a
  mirror reported as written, with the rows of the file still in it.  It is
  the mirror step's failure.

* **The table was dropped.**  Its mirrors stayed where they were, with every
  row the table had had.  ``MirrorFormats.remove_table`` removes them, and
  ``SimpleTable.delete`` asks for it before it removes the table.

Real files on a local disk, snapshots made by hand;
``tests/characterization`` drops a mirrored table through the public API.
"""
from __future__ import annotations

import os
from types import SimpleNamespace

import polars as pl
import pytest

from supertable.mirroring.mirror_formats import MirrorFormats
from supertable.mirroring.mirror_parquet import _list_co_located_paths, write_parquet_table
from supertable.storage.local_storage import LocalStorage

T = "facts"


class Lake:
    def __init__(self, folder):
        self.storage = LocalStorage()
        self.super_table = SimpleNamespace(organization=str(folder / "org"), super_name="lake", storage=self.storage)
        self.root = os.path.join(self.super_table.organization, "lake")
        self.data_dir = os.path.join(self.root, "tables", T, "data")
        os.makedirs(self.data_dir)
        self.mirror_dir = os.path.join(self.root, "parquet", T, "files")
        self.number = 0

    def a_file(self, keys) -> dict:
        self.number += 1
        path = os.path.join(self.data_dir, f"file_{self.number}_data.parquet")
        pl.DataFrame({"k": list(keys)}).write_parquet(path)
        return {"file": path, "file_size": os.path.getsize(path), "rows": len(keys)}

    def mirror(self, *resources) -> None:
        write_parquet_table(self.super_table, T, {"resources": list(resources)})

    def mirrored(self) -> list:
        files = [os.path.join(self.mirror_dir, name) for name in sorted(os.listdir(self.mirror_dir))]
        return sorted(k for path in files for k in pl.read_parquet(path)["k"].to_list())


@pytest.fixture
def lake(tmp_path):
    return Lake(tmp_path)


def listing_fails(monkeypatch, lake):
    def refused(path, pattern="*"):
        raise OSError("listing refused")
    monkeypatch.setattr(lake.storage, "list_files", refused)


# ---------------------------------------------------------------------------
# The folder cannot be listed
# ---------------------------------------------------------------------------

def test_a_mirror_whose_folder_cannot_be_listed_is_left_as_it_was(lake, monkeypatch):
    whole = lake.a_file([1, 2, 3, 4])
    lake.mirror(whole)
    without_2 = lake.a_file([1, 3, 4])                       # the table after a delete of key 2
    with monkeypatch.context() as broken:
        listing_fails(broken, lake)

        with pytest.raises(RuntimeError, match="could not be listed"):
            lake.mirror(without_2)

        assert lake.mirrored() == [1, 2, 3, 4]               # was [1, 1, 2, 3, 3, 4, 4], and no error
    lake.mirror(without_2)                                   # the next write brings it up to date
    assert lake.mirrored() == [1, 3, 4]


def test_the_listing_raises_what_it_could_not_do(lake, monkeypatch):
    os.makedirs(lake.mirror_dir)
    assert _list_co_located_paths(lake.storage, lake.mirror_dir) == set()
    listing_fails(monkeypatch, lake)

    with pytest.raises(RuntimeError, match="listing refused"):
        _list_co_located_paths(lake.storage, lake.mirror_dir)


# ---------------------------------------------------------------------------
# An obsolete file cannot be removed
# ---------------------------------------------------------------------------

def test_an_obsolete_file_that_stays_is_the_mirrors_failure(lake, monkeypatch):
    lake.mirror(lake.a_file([1, 2, 3, 4]))
    after = lake.a_file([1, 3, 4])
    real = lake.storage.delete
    with monkeypatch.context() as broken:
        broken.setattr(lake.storage, "delete", lambda path: (_ for _ in ()).throw(OSError("delete refused")))

        with pytest.raises(RuntimeError, match="1 obsolete file.* could not be removed from the Parquet mirror of 'facts'"):
            lake.mirror(after)                               # was a warning, and no error

    assert lake.storage.delete == real
    lake.mirror(after)
    assert lake.mirrored() == [1, 3, 4]


def test_an_obsolete_file_that_is_gone_already_is_no_failure(lake, monkeypatch):
    lake.mirror(lake.a_file([1, 2]))
    real = lake.storage.delete

    def gone(path):
        real(path)
        raise FileNotFoundError(path)
    monkeypatch.setattr(lake.storage, "delete", gone)

    lake.mirror(lake.a_file([1]))

    assert lake.mirrored() == [1]


def test_a_mirror_that_can_be_written_is_written_as_before(lake):
    first, second = lake.a_file([1, 2]), lake.a_file([3])
    lake.mirror(first)
    lake.mirror(first, second)
    assert lake.mirrored() == [1, 2, 3]
    lake.mirror(second)
    assert lake.mirrored() == [3]
    lake.mirror(second)                                      # nothing to add or remove
    assert lake.mirrored() == [3]


# ---------------------------------------------------------------------------
# The table is dropped
# ---------------------------------------------------------------------------

def test_the_mirrors_of_a_table_are_removed_whichever_formats_they_are(lake):
    lake.mirror(lake.a_file([1, 2]))
    for folder in ("delta", "iceberg"):
        os.makedirs(os.path.join(lake.root, folder, T, "data"))
        open(os.path.join(lake.root, folder, T, "data", "copy.parquet"), "wb").close()
    other = os.path.join(lake.root, "parquet", T + "_archive", "files")
    os.makedirs(other)
    open(os.path.join(other, "keep.parquet"), "wb").close()

    removed = MirrorFormats.remove_table(lake.super_table, T)

    assert removed == 3
    assert [folder for folder in MirrorFormats.FOLDERS if os.path.exists(os.path.join(lake.root, folder, T))] == []
    assert os.listdir(other) == ["keep.parquet"], "another table's mirror, whose name begins the same"
    assert MirrorFormats.remove_table(lake.super_table, T) == 0

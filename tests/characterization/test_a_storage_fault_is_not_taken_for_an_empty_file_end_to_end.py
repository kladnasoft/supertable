"""
A file the table's snapshot names is never taken for an empty one.

An upsert or a delete finds the rows it replaces by reading the data files the
snapshot lists; a write that deletes carries the deletion vector forward by
reading the parts the snapshot lists; an export reads both.  Each of those
reads used to be lenient: a file that could not be read (a store that answers
503, a timeout, a corrupt object) or was not in the storage at all was taken
for a file with nothing in it, and the operation went on and reported success:

* an upsert left the row it replaced in the table beside the new one;
* a delete deleted nothing and said so with ``deleted == 0``;
* an upsert with ``newer_than`` let a stale row win;
* a delete of everything left the rows of the file it could not read;
* a deletion vector with a part missing was carried forward without it, and
  the next checkpoint wrote the shortened vector down: rows deleted long ago
  came back;
* an export put deleted rows into the copy, or left live rows out of it.

Nothing in the library removes a data file or a vector part that a snapshot
names, and these reads are made under the table's lock, so such a file is
there by the snapshot's word.  When it is not, or cannot be read, the
operation now fails and commits nothing; done again once the storage answers,
it does what it was asked.

Here the real writer and reader run over the hermetic fake Redis, and the
fault is put into the storage itself: reads of chosen paths raise, or a file
is removed.
"""

from __future__ import annotations

import dataclasses
import os
import uuid

import polars as pl
import pytest

import supertable.processing as processing
from supertable.config.settings import settings as real_settings
from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.simple_table import SimpleTable
from supertable.super_table import SuperTable

ORG = "kladna-soft"
ROLE = "superadmin"
T = "facts"


class Lake:
    def __init__(self, **config):
        self.sup = f"fault_{uuid.uuid4().hex[:10]}"
        SuperTable(self.sup, ORG)
        self.writer = DataWriter(super_name=self.sup, organization=ORG)
        if config:
            self.writer.configure_table(role_name=ROLE, simple_name=T, **config)

    def write(self, frame, keys=(), **kwargs):
        return self.writer.write(role_name=ROLE, simple_name=T, data=frame,
                                 overwrite_columns=list(keys), **kwargs)

    def vals(self):
        frame, status, message = DataReader(
            super_name=self.sup, organization=ORG, query=f"SELECT * FROM {T}",
        ).execute(role_name=ROLE, engine=engine.DUCKDB)
        assert str(status).endswith("OK"), message
        return sorted(frame["val"].to_list())

    def snapshot(self):
        table = SimpleTable(SuperTable(self.sup, ORG), T)
        snapshot, path = table.get_simple_table_snapshot()
        return table, snapshot, path

    def another_process(self):
        """What a process that has not written this table knows of it: nothing."""
        processing._TOMBSTONE_CACHE.clear()
        processing._STATS_CACHE.clear()
        processing._FILE_KEY_VALUES.clear()
        self.writer = DataWriter(super_name=self.sup, organization=ORG)


def rows(keys, vals, **more):
    data = {"k": list(keys), "val": list(vals)}
    data.update(more)
    return pl.DataFrame(data)


class failing_reads:
    """Reads of the paths *matches* picks fail, as from a store that answers 503."""

    def __init__(self, matches):
        self.matches = matches
        self.failed = 0

    def __enter__(self):
        self.storage = processing._get_storage()
        self.real = self.storage.read_parquet
        self.had = "read_parquet" in self.storage.__dict__

        def failing(path, columns=None):
            if self.matches(path):
                self.failed += 1
                raise RuntimeError(f"injected read failure: {path}")
            return self.real(path, columns=columns) if columns else self.real(path)

        self.storage.read_parquet = failing
        return self

    def __exit__(self, *exc):
        if self.had:
            self.storage.read_parquet = self.real
        else:
            del self.storage.read_parquet
        return False


def is_data(path):
    return "/data/" in path.replace(os.sep, "/")


def is_vector(path):
    return "/tombstone/" in path.replace(os.sep, "/")


def remove(path):
    os.remove(path if os.path.isabs(path) else os.path.join(os.getcwd(), path))


@pytest.fixture
def lake():
    return Lake()


# --------------------------------------------------------------------------
# A candidate data file that cannot be read
# --------------------------------------------------------------------------

def test_an_upsert_fails_when_a_candidate_file_cannot_be_read_and_leaves_the_table_as_it_was(lake):
    lake.write(rows(["a", "b", "c"], ["a1", "b1", "c1"]), keys=["k"])
    _, before, path_before = lake.snapshot()
    lake.another_process()
    with failing_reads(is_data) as fault:
        with pytest.raises(RuntimeError, match="injected read failure"):
            lake.write(rows(["b"], ["b2"]), keys=["k"])
    assert fault.failed
    # nothing was committed: the same snapshot, the same rows, one row for every key
    assert lake.snapshot()[2] == path_before and lake.vals() == ["a1", "b1", "c1"]
    # and the same upsert, once the storage answers, replaces the row
    assert lake.write(rows(["b"], ["b2"]), keys=["k"])[2:] == (1, 1)
    assert lake.vals() == ["a1", "b2", "c1"]


def test_a_delete_fails_when_a_candidate_file_cannot_be_read(lake):
    lake.write(rows(["a", "b", "c"], ["a1", "b1", "c1"]), keys=["k"])
    lake.another_process()
    with failing_reads(is_data) as fault:
        with pytest.raises(RuntimeError, match="injected read failure"):
            lake.write(rows(["b"], ["x"]), keys=["k"], delete_only=True)
    assert fault.failed and lake.vals() == ["a1", "b1", "c1"]
    assert lake.write(rows(["b"], ["x"]), keys=["k"], delete_only=True)[3] == 1
    assert lake.vals() == ["a1", "c1"]


def test_a_stale_row_does_not_win_because_a_file_could_not_be_read(lake):
    lake.write(rows(["a", "b"], ["a1", "b1"], rev=[5, 5]), keys=["k"])
    lake.another_process()
    with failing_reads(is_data) as fault:
        with pytest.raises(RuntimeError, match="injected read failure"):
            lake.write(rows(["b"], ["b-older"], rev=[3]), keys=["k"], newer_than="rev")
    assert fault.failed and lake.vals() == ["a1", "b1"]
    # read, the file says the incoming row is stale
    assert lake.write(rows(["b"], ["b-older"], rev=[3]), keys=["k"], newer_than="rev")[2:] == (0, 0)
    assert lake.vals() == ["a1", "b1"]


def test_a_delete_of_everything_reads_no_file_and_is_not_stopped_by_one_that_cannot_be_read():
    """It was stopped: every row was tombstoned by its id, so every file was
    read, and a file that could not be read would have kept its rows in the
    table that was to be emptied.  The files themselves leave the table now,
    which needs nothing of them and leaves no row behind."""
    lake = Lake(max_memory_chunk_size=1024)                   # a file a write, none merged
    lake.write(rows(["a", "b"], ["a1", "b1"]))
    lake.write(rows(["c", "d"], ["c1", "d1"]))
    lake.another_process()
    one = lake.snapshot()[1]["resources"][0]["file"]
    with failing_reads(lambda path: path == one) as fault:
        assert lake.write(rows(["z"], ["z"]), keys=[], delete_only=True)[3] == 4
    assert not fault.failed, "no file was opened"
    assert lake.vals() == []
    assert lake.snapshot()[1]["resources"] == []


def test_a_file_read_ahead_that_cannot_be_read_fails_the_write_too():
    """Several candidate files are read ahead of their turn on a local disk;
    a read that fails there is made again by the writer, and what that one
    finds is final."""
    lake = Lake(max_memory_chunk_size=1024)
    for part in range(6):
        lake.write(rows([f"k{part}a", f"k{part}b"], [f"v{part}a", f"v{part}b"]))
    lake.another_process()
    files = [r["file"] for r in lake.snapshot()[1]["resources"]]
    with failing_reads(lambda path: path == files[3]) as fault:
        with pytest.raises(RuntimeError, match="injected read failure"):
            lake.write(rows(["k3a", "k5b"], ["new3", "new5"]), keys=["k"])
    assert fault.failed
    assert lake.vals() == sorted(f"v{part}{half}" for part in range(6) for half in "ab")


def test_a_fault_while_the_incoming_keys_are_in_no_file_still_fails_the_write(lake):
    """Whether a file holds a key is what the read is for: it cannot be
    skipped on the grounds that the key is probably new."""
    lake.write(rows(["a", "b"], ["a1", "b1"]), keys=["k"])
    lake.another_process()
    with failing_reads(is_data) as fault:
        # "ab" lies between the file's smallest and largest key, so nothing
        # rules the file out without reading it
        with pytest.raises(RuntimeError, match="injected read failure"):
            lake.write(rows(["ab"], ["new"]), keys=["k"])
    assert fault.failed and lake.vals() == ["a1", "b1"]


# --------------------------------------------------------------------------
# A file that is gone
# --------------------------------------------------------------------------

def test_an_upsert_fails_when_a_data_file_of_the_snapshot_is_gone(lake):
    lake.write(rows(["a", "b"], ["a1", "b1"]), keys=["k"])
    lake.another_process()
    remove(lake.snapshot()[1]["resources"][0]["file"])
    with pytest.raises(processing.SnapshotFileMissing, match="named by the table's snapshot"):
        lake.write(rows(["b"], ["b2"]), keys=["k"])
    with pytest.raises(processing.SnapshotFileMissing):
        lake.write(rows(["b"], ["x"]), keys=["k"], delete_only=True)
    # A delete of everything takes the files out of the table and opens none:
    # the one that is gone leaves with the rest.
    assert lake.write(rows(["z"], ["z"]), keys=[], delete_only=True)[3] == 2
    assert lake.vals() == [] and lake.snapshot()[1]["resources"] == []


def test_an_append_does_not_read_the_tables_files_and_is_not_stopped_by_one_that_is_gone(lake):
    """An append matches no row, so it reads no file: nothing changes for it."""
    lake.write(rows(["a", "b"], ["a1", "b1"]), keys=["k"])
    lake.another_process()
    remove(lake.snapshot()[1]["resources"][0]["file"])
    assert lake.write(rows(["c"], ["c1"]))[2] == 1


# --------------------------------------------------------------------------
# A write that needs no vector reads none
# --------------------------------------------------------------------------

def vector_and_another_process(lake):
    lake.write(rows(["a", "b", "c"], ["a1", "b1", "c1"]), keys=["k"])
    lake.write(rows(["a"], ["x"]), keys=["k"], delete_only=True)
    lake.another_process()
    return processing.tombstone_parts(lake.snapshot()[1]["tombstone"])


def test_an_append_reads_no_part_of_the_vector(lake):
    """It deletes nothing, so it carries the vector forward as it found it.  It used to read
    every part first, under the table's lock, in any process that had not written the table."""
    parts = vector_and_another_process(lake)
    with failing_reads(is_vector) as fault:
        assert lake.write(rows(["x"], ["x1"]))[2:] == (1, 0)
    assert fault.failed == 0
    assert processing.tombstone_parts(lake.snapshot()[1]["tombstone"]) == parts
    assert lake.vals() == ["b1", "c1", "x1"]


def test_an_upsert_that_replaces_no_row_reads_no_part_of_the_vector(lake):
    parts = vector_and_another_process(lake)
    with failing_reads(is_vector) as fault:
        assert lake.write(rows(["zz"], ["new"]), keys=["k"])[2:] == (1, 0)
    assert fault.failed == 0
    assert processing.tombstone_parts(lake.snapshot()[1]["tombstone"]) == parts
    assert lake.vals() == ["b1", "c1", "new"]


def test_an_append_is_not_stopped_by_a_vector_part_that_is_gone(lake):
    (part,) = vector_and_another_process(lake)
    remove(part)
    assert lake.write(rows(["x"], ["x1"]))[2] == 1
    assert processing.tombstone_parts(lake.snapshot()[1]["tombstone"]) == [part]    # as it was found


def test_an_append_that_makes_the_table_compact_merges_nothing_without_the_vector(monkeypatch):
    """The third small file opens the merge, and a merge drains the vector first: this append
    reads it.  Without it nothing is merged.  The append itself needs no vector and is made, as
    the one above; it used to be refused, and with it every append until the part was back."""
    def three_small_files(remove_the_part):
        lake = Lake(max_memory_chunk_size=64 * 1024, max_overlapping_files=3)
        lake.write(rows(["a", "b"], ["a1", "b1"]), keys=["k"])
        lake.write(rows(["a"], ["x"]), keys=["k"], delete_only=True)
        lake.write(rows(["c"], ["c1"]))
        (part,) = processing.tombstone_parts(lake.snapshot()[1]["tombstone"])
        lake.another_process()
        if remove_the_part:
            remove(part)
        return lake

    lake = three_small_files(remove_the_part=False)
    lake.write(rows(["d"], ["d1"]))
    _, snapshot, _ = lake.snapshot()
    assert len(snapshot["resources"]) == 1 and not snapshot.get("tombstone")       # drained, then merged
    assert lake.vals() == ["b1", "c1", "d1"]

    lake = three_small_files(remove_the_part=True)
    _, before, _ = lake.snapshot()
    assert lake.write(rows(["d"], ["d1"]))[2] == 1
    _, snapshot, _ = lake.snapshot()
    assert snapshot["tombstone"] == before["tombstone"]                              # as it was found
    assert [r["file"] for r in snapshot["resources"]][:2] == [r["file"] for r in before["resources"]]
    with pytest.raises(processing.SnapshotFileMissing):
        lake.writer.compact(role_name=ROLE, simple_name=T)


@pytest.mark.parametrize("parts_before_a_checkpoint", [1, 100])
def test_a_vector_part_that_is_gone_stops_the_next_delete(lake, monkeypatch, parts_before_a_checkpoint):
    """With one part allowed the next delete would checkpoint: write the
    vector down again as one part, without the rows of the part it could not
    find.  With a hundred it would add a part beside the missing one.  It
    does neither."""
    monkeypatch.setattr(processing, "settings", dataclasses.replace(
        real_settings, SUPERTABLE_TOMBSTONE_MAX_PARTS=parts_before_a_checkpoint))
    lake.write(rows(["a", "b", "c", "d"], ["a1", "b1", "c1", "d1"]), keys=["k"])
    lake.write(rows(["a"], ["x"]), keys=["k"], delete_only=True)
    assert lake.vals() == ["b1", "c1", "d1"]
    _, snapshot, path_before = lake.snapshot()
    (part,) = processing.tombstone_parts(snapshot["tombstone"])
    remove(part)
    lake.another_process()
    with pytest.raises(processing.SnapshotFileMissing, match="tombstone"):
        lake.write(rows(["b"], ["x"]), keys=["k"], delete_only=True)
    with pytest.raises(processing.SnapshotFileMissing):
        lake.write(rows(["b"], ["b2"]), keys=["k"])            # an upsert deletes too
    with pytest.raises(processing.SnapshotFileMissing):
        lake.writer.compact(role_name=ROLE, simple_name=T)
    assert lake.snapshot()[2] == path_before                   # nothing was committed over it


def test_a_vector_part_that_cannot_be_read_stops_the_next_delete(lake):
    lake.write(rows(["a", "b", "c"], ["a1", "b1", "c1"]), keys=["k"])
    lake.write(rows(["a"], ["x"]), keys=["k"], delete_only=True)
    lake.another_process()
    with failing_reads(is_vector) as fault:
        with pytest.raises(RuntimeError, match="injected read failure"):
            lake.write(rows(["b"], ["x"]), keys=["k"], delete_only=True)
    assert fault.failed and lake.vals() == ["b1", "c1"]
    assert lake.write(rows(["b"], ["x"]), keys=["k"], delete_only=True)[3] == 1
    assert lake.vals() == ["c1"]


def test_a_vector_part_that_is_no_vector_part_is_refused(lake):
    lake.write(rows(["a", "b"], ["a1", "b1"]), keys=["k"])
    lake.write(rows(["a"], ["x"]), keys=["k"], delete_only=True)
    (part,) = processing.tombstone_parts(lake.snapshot()[1]["tombstone"])
    full = part if os.path.isabs(part) else os.path.join(os.getcwd(), part)
    pl.DataFrame({"something": [1]}).write_parquet(full)        # overwritten by something else
    lake.another_process()
    with pytest.raises(ValueError, match="no __rowid__ column"):
        lake.write(rows(["b"], ["x"]), keys=["k"], delete_only=True)


def test_a_compaction_fails_when_a_file_it_has_to_drain_is_gone():
    lake = Lake(max_memory_chunk_size=1024)
    lake.write(rows(["a", "b"], ["a1", "b1"]), keys=["k"])
    lake.write(rows(["c", "d"], ["c1", "d1"]), keys=["k"])
    lake.write(rows(["a"], ["x"]), keys=["k"], delete_only=True)
    _, snapshot, path_before = lake.snapshot()
    parts = processing.tombstone_parts(snapshot["tombstone"])
    with_the_deleted_row = pl.read_parquet(
        parts[0] if os.path.isabs(parts[0]) else os.path.join(os.getcwd(), parts[0]))["__file__"][0]
    remove(with_the_deleted_row)
    lake.another_process()
    with pytest.raises(processing.SnapshotFileMissing):
        lake.writer.compact(role_name=ROLE, simple_name=T)
    assert lake.snapshot()[2] == path_before                   # the vector is still the table's


# --------------------------------------------------------------------------
# An export
# --------------------------------------------------------------------------

def _exported(files):
    storage = processing._get_storage()
    out = []
    for file in files:
        out.extend(pl.from_arrow(storage.read_parquet(file)).get_column("val").to_list())
    return sorted(out)


def test_an_export_holds_the_tables_rows(lake):
    lake.write(rows(["a", "b", "c"], ["a1", "b1", "c1"]), keys=["k"])
    lake.write(rows(["a"], ["x"]), keys=["k"], delete_only=True)
    table = lake.snapshot()[0]
    result = table.export_to(os.path.join(table.simple_dir, "export", "whole"))
    assert _exported(result["files"]) == ["b1", "c1"] and result["total_rows"] == 2


def test_an_export_fails_when_the_vector_cannot_be_read(lake):
    lake.write(rows(["a", "b", "c"], ["a1", "b1", "c1"]), keys=["k"])
    lake.write(rows(["a"], ["x"]), keys=["k"], delete_only=True)
    lake.another_process()
    table = lake.snapshot()[0]
    with failing_reads(is_vector) as fault:
        with pytest.raises(RuntimeError, match="injected read failure"):
            table.export_to(os.path.join(table.simple_dir, "export", "one"))
    assert fault.failed


def test_an_export_fails_when_a_data_file_cannot_be_read():
    lake = Lake(max_memory_chunk_size=1024)
    lake.write(rows(["a", "b"], ["a1", "b1"]))
    lake.write(rows(["c", "d"], ["c1", "d1"]))
    lake.another_process()
    table, snapshot, _ = lake.snapshot()
    one = snapshot["resources"][0]["file"]
    with failing_reads(lambda path: path == one) as fault:
        with pytest.raises(RuntimeError, match="injected read failure"):
            table.export_to(os.path.join(table.simple_dir, "export", "two"))
    assert fault.failed
    remove(one)
    with pytest.raises(processing.SnapshotFileMissing):
        table.export_to(os.path.join(table.simple_dir, "export", "three"))


# --------------------------------------------------------------------------
# What is still passed over, because nothing is lost by it
# --------------------------------------------------------------------------

def test_a_merge_of_small_files_leaves_a_file_it_cannot_read_where_it_is():
    """A file a merge cannot read stays in the snapshot, with its rows: the
    next merge takes it.  Nothing is lost, so nothing is stopped."""
    lake = Lake(max_memory_chunk_size=64 * 1024, max_overlapping_files=3)
    lake.write(rows(["a"], ["a1"]))
    lake.write(rows(["b"], ["b1"]))
    lake.another_process()
    one = lake.snapshot()[1]["resources"][0]["file"]
    with failing_reads(lambda path: path == one) as fault:
        lake.write(rows(["c"], ["c1"]))                        # the third small file opens the merge
    assert fault.failed
    assert one in [r["file"] for r in lake.snapshot()[1]["resources"]]
    assert lake.vals() == ["a1", "b1", "c1"]


def test_a_statistics_file_that_cannot_be_read_only_costs_the_pruning(lake):
    lake.write(rows(["a", "b"], ["a1", "b1"]), keys=["k"])
    lake.another_process()
    with failing_reads(lambda path: "/stats/" in path.replace(os.sep, "/")) as fault:
        assert lake.write(rows(["b"], ["b2"]), keys=["k"])[2:] == (1, 1)
    assert fault.failed and lake.vals() == ["a1", "b2"]

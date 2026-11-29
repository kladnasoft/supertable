"""
A deleted row does not come back when the table is compacted.

A drain removes the rows the deletion vector names from the files it names,
and the pointer to the vector was then cleared.  For a vector that names
files that are no longer the table's, the drain found nothing to rewrite, the
pointer was cleared all the same, and every row the vector had been hiding
was in the table again: a compaction that merged files, or the first write
that crossed a compaction threshold, undid the deletes.

The writer makes no such vector: it drains before it merges, and it makes a
pair from the row as it reads it from its file.  The drain is nevertheless
not allowed to bring a deleted row back whatever it finds, and now keeps the
pairs it did not take out as the table's vector.  Here the real writer and
reader run over the hermetic fake Redis, and the state is made the way it
looks on disk: the table's vector part is written again with its pairs
naming a file that is not the table's.
"""

from __future__ import annotations

import os
import uuid

import polars as pl
import pytest

import supertable.processing as processing
from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.simple_table import SimpleTable
from supertable.super_table import SuperTable

ORG = "kladna-soft"
ROLE = "superadmin"
T = "facts"
ONE_FILE_A_WRITE = 1024          # bytes: every file is at least this, so none is merged


class Lake:
    def __init__(self, **config):
        self.sup = f"drain_{uuid.uuid4().hex[:10]}"
        SuperTable(self.sup, ORG)
        self.writer = DataWriter(super_name=self.sup, organization=ORG)
        self.configure(**config)

    def configure(self, **config):
        if config:
            self.writer.configure_table(role_name=ROLE, simple_name=T, **config)

    def write(self, frame, keys=("k",), **kwargs):
        return self.writer.write(role_name=ROLE, simple_name=T, data=frame,
                                 overwrite_columns=list(keys), **kwargs)

    def delete(self, *keys):
        return self.write(rows(keys, ["x"] * len(keys)), delete_only=True)[3]

    def compact(self):
        return self.writer.compact(role_name=ROLE, simple_name=T)

    def vals(self):
        frame, status, message = DataReader(
            super_name=self.sup, organization=ORG, query=f"SELECT * FROM {T}",
        ).execute(role_name=ROLE, engine=engine.DUCKDB)
        assert str(status).endswith("OK"), message
        return sorted(frame["val"].to_list())

    def snapshot(self):
        return SimpleTable(SuperTable(self.sup, ORG), T).get_simple_table_snapshot()[0]

    def on_disk(self):
        """The values in the table's files, deleted or not."""
        out = []
        for resource in self.snapshot()["resources"]:
            out.extend(pl.read_parquet(full(resource["file"]))["val"].to_list())
        return sorted(out)

    def vector(self):
        parts = processing.tombstone_parts(self.snapshot().get("tombstone"))
        if not parts:
            return []
        frame = pl.concat([pl.read_parquet(full(p)) for p in parts])
        return sorted(zip(frame["__file__"].to_list(), frame["__rowid__"].to_list()))

    def another_process(self):
        """What a process that has not written this table knows of it: nothing."""
        processing._TOMBSTONE_CACHE.clear()
        processing._STATS_CACHE.clear()
        processing._FILE_KEY_VALUES.clear()
        self.writer = DataWriter(super_name=self.sup, organization=ORG)

    def rename_the_vectors_files(self, to):
        """Write the vector's one part again with every pair naming *to(file)*."""
        (part,) = processing.tombstone_parts(self.snapshot()["tombstone"])
        frame = pl.read_parquet(full(part))
        frame.with_columns(
            pl.col("__file__").map_elements(to, return_dtype=pl.Utf8)
        ).write_parquet(full(part))
        self.another_process()


def full(path):
    return path if os.path.isabs(path) else os.path.join(os.getcwd(), path)


def rows(keys, vals):
    return pl.DataFrame({"k": list(keys), "val": list(vals)})


def merged_away(file):
    return os.path.join(os.path.dirname(file), "merged-away.parquet")


@pytest.fixture
def lake():
    """Two files of two rows, and row ``a`` deleted: one pair in the vector."""
    lake = Lake(max_memory_chunk_size=ONE_FILE_A_WRITE)
    lake.write(rows(["a", "b"], ["a1", "b1"]))
    lake.write(rows(["c", "d"], ["c1", "d1"]))
    assert lake.delete("a") == 1
    assert lake.vals() == ["b1", "c1", "d1"] and lake.on_disk() == ["a1", "b1", "c1", "d1"]
    assert len(lake.vector()) == 1 and lake.snapshot()["tombstone_rows"] == 1
    return lake


# --------------------------------------------------------------------------
# The table as the library writes it: nothing is left
# --------------------------------------------------------------------------

def test_a_compaction_takes_the_deleted_rows_out_and_clears_the_vector(lake):
    lake.compact()
    snapshot = lake.snapshot()
    assert lake.vals() == ["b1", "c1", "d1"] and lake.on_disk() == ["b1", "c1", "d1"]
    assert not snapshot.get("tombstone") and snapshot["tombstone_rows"] == 0


def test_a_write_over_the_threshold_takes_them_out_too(lake):
    lake.configure(max_tombstone_rows=2)
    assert lake.delete("c") == 1                             # the second pair: drained with the first
    snapshot = lake.snapshot()
    assert lake.vals() == ["b1", "d1"] and lake.on_disk() == ["b1", "d1"]
    assert not snapshot.get("tombstone") and snapshot["tombstone_rows"] == 0


# --------------------------------------------------------------------------
# A vector that names a file the table no longer has
# --------------------------------------------------------------------------

def test_a_compaction_does_not_bring_the_row_back(lake):
    lake.rename_the_vectors_files(merged_away)
    before = lake.snapshot()
    assert lake.vals() == ["b1", "c1", "d1"]                 # hidden by its row id, as it was
    lake.compact()
    after = lake.snapshot()
    assert lake.vals() == ["b1", "c1", "d1"]                 # and not back
    assert lake.on_disk() == ["a1", "b1", "c1", "d1"]        # the row is where it was
    # the drain took nothing out: the vector is the one it was, and no new file for it
    assert after["tombstone"] == before["tombstone"] and after["tombstone_rows"] == 1
    lake.compact()
    lake.another_process()
    assert lake.vals() == ["b1", "c1", "d1"] and lake.snapshot()["tombstone"] == before["tombstone"]


def test_a_write_over_the_threshold_does_not_bring_it_back_and_drains_the_rest(lake):
    lake.rename_the_vectors_files(merged_away)
    (kept,) = lake.vector()
    lake.configure(max_tombstone_rows=2)
    assert lake.delete("c") == 1
    assert lake.vals() == ["b1", "d1"]
    assert lake.on_disk() == ["a1", "b1", "d1"]              # c is gone from the disk, a is hidden
    snapshot = lake.snapshot()
    assert lake.vector() == [kept] and snapshot["tombstone_rows"] == 1
    lake.another_process()
    assert lake.vals() == ["b1", "d1"]
    # every later delete drains at once (the vector is at its threshold), and a stays hidden
    assert lake.delete("d") == 1
    assert lake.vals() == ["b1"] and lake.on_disk() == ["a1", "b1"] and lake.vector() == [kept]


def test_the_hidden_row_is_deleted_to_every_later_write(lake):
    lake.rename_the_vectors_files(merged_away)
    lake.compact()
    assert lake.delete("a") == 0                             # it is not there to delete
    assert lake.write(rows(["a"], ["a2"]))[2:] == (1, 0)     # nor to replace
    assert lake.vals() == ["a2", "b1", "c1", "d1"]
    lake.compact()
    lake.another_process()
    assert lake.vals() == ["a2", "b1", "c1", "d1"]


def test_an_export_leaves_the_hidden_row_out(lake):
    lake.rename_the_vectors_files(merged_away)
    lake.compact()
    table = SimpleTable(SuperTable(lake.sup, ORG), T)
    result = table.export_to(os.path.join(table.simple_dir, "export", "copy"))
    exported = []
    for file in result["files"]:
        exported.extend(pl.read_parquet(full(file))["val"].to_list())
    assert sorted(exported) == ["b1", "c1", "d1"]


def test_a_merge_of_small_files_after_the_drain_keeps_it_hidden():
    """The compaction drains first and merges after: the hidden row moves into the merged
    file, and the pair that hides it stays."""
    lake = Lake(max_memory_chunk_size=16 * 1024 * 1024, max_overlapping_files=100)
    lake.write(rows(["a", "b"], ["a1", "b1"]))
    lake.write(rows(["c", "d"], ["c1", "d1"]))
    assert lake.delete("a") == 1
    lake.rename_the_vectors_files(merged_away)
    lake.compact()
    assert len(lake.snapshot()["resources"]) == 1            # merged
    assert lake.vals() == ["b1", "c1", "d1"] and lake.on_disk() == ["a1", "b1", "c1", "d1"]
    assert len(lake.vector()) == 1


# --------------------------------------------------------------------------
# A pair whose row is not in the live file it names
# --------------------------------------------------------------------------

def test_a_pair_that_names_the_wrong_file_is_kept_under_no_file_and_counted_against_none(lake):
    files = [r["file"] for r in lake.snapshot()["resources"]]
    ((named, rowid),) = lake.vector()
    (other,) = [f for f in files if f != named]              # the file of c and d
    lake.rename_the_vectors_files(lambda file: other)
    assert lake.vals() == ["b1", "c1", "d1"]
    lake.compact()
    assert lake.vals() == ["b1", "c1", "d1"]
    assert lake.vector() == [(processing.TOMBSTONE_NO_FILE, rowid)]
    # one real delete in the file of c and d: one of its two rows, not two
    assert lake.delete("c") == 1
    assert lake.vals() == ["b1", "d1"]
    lake.compact()
    lake.another_process()
    assert lake.vals() == ["b1", "d1"] and lake.vector() == [(processing.TOMBSTONE_NO_FILE, rowid)]


# --------------------------------------------------------------------------
# A compaction that writes no file
# --------------------------------------------------------------------------

def test_a_compaction_that_only_changes_the_vector_keeps_the_tables_schema():
    """Nothing was rewritten, so there is no file to take a schema from, and the snapshot's
    stays as it is.  Put together again from its type names it had lost a timestamp's zone and
    a decimal's scale."""
    import datetime as dt
    from decimal import Decimal
    lake = Lake(max_memory_chunk_size=ONE_FILE_A_WRITE)

    def typed(keys):
        return pl.DataFrame({
            "k": list(keys), "val": [f"{k}1" for k in keys],
            "at": pl.Series([dt.datetime(2026, 1, 2, tzinfo=dt.timezone.utc)] * len(keys),
                            dtype=pl.Datetime("us", "UTC")),
            "amount": pl.Series([Decimal("1.25")] * len(keys), dtype=pl.Decimal(12, 2)),
            "tags": [["x", "y"]] * len(keys),
        })
    lake.write(typed(["a", "b"]))
    lake.write(typed(["c", "d"]))
    assert lake.delete("a") == 1
    files = [r["file"] for r in lake.snapshot()["resources"]]
    ((named, _),) = lake.vector()
    (other,) = [f for f in files if f != named]
    lake.rename_the_vectors_files(lambda file: other)        # the pair names the wrong live file
    before = lake.snapshot()
    lake.compact()
    after = lake.snapshot()
    assert after["snapshot_version"] == before["snapshot_version"] + 1          # it was committed
    assert [r["file"] for r in after["resources"]] == files                      # and no file changed
    assert after["schema"] == before["schema"]
    assert lake.vals() == ["b1", "c1", "d1"]

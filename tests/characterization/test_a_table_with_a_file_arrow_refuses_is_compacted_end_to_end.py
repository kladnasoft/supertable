"""
A table that holds a file Arrow refuses is compacted, drained and exported,
through the public writer and reader.

A column of fixed-size lists (``pl.Array``) with a NULL in it is written by
the engine as it is, and read by every query.  The library's own reader of a
whole file went through Arrow, which refuses such a file ("Expected all lists
to be of size=2 ...").  Whole files are read by a merge, by a drain of the
deletion vector and by an export, so:

    write 3 rows, one with a NULL list      fine
    delete one of them                      fine (the row is named in the vector)
    compact()                               raised, every time
    a delete once the vector is at its      raised: the write drains first, and
      bound                                 the table took no delete from then on
    the merge of small files a write makes  passed the file over, every time
    export_to()                             raised

``processing._read_parquet_safe`` now reads a file Arrow refuses with the
engine that wrote it (``supertable/tests/
test_a_file_arrow_refuses_is_read_by_the_engine.py`` for the reader itself).
Here: what a table holds before and after each of those, as a read returns it.
"""
from __future__ import annotations

import importlib
import os
import uuid

import polars as pl
import pytest

import supertable.processing as processing
from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.simple_table import SimpleTable
from supertable.super_table import SuperTable

data_writer = importlib.import_module("supertable.data_writer")

ORG = "kladna-soft"
ROLE = "superadmin"
T = "facts"
PAIR = pl.Array(pl.Int32, 2)


class Lake:
    def __init__(self):
        self.sup = f"refused_{uuid.uuid4().hex[:10]}"
        self.super_table = SuperTable(self.sup, ORG)
        self.storage = self.super_table.storage
        self.writer = DataWriter(super_name=self.sup, organization=ORG)

    def configure(self, **config):
        self.writer.configure_table(role_name=ROLE, simple_name=T, **config)

    def write(self, frame, keys=(), **options):
        return tuple(self.writer.write(role_name=ROLE, simple_name=T, data=frame,
                                       overwrite_columns=list(keys), **options))

    def put(self, first: int, pairs: list):
        return self.write(pl.DataFrame({
            "k": list(range(first, first + len(pairs))), "v": pl.Series(pairs, dtype=PAIR)}))

    def delete(self, *keys):
        return self.write(pl.DataFrame({"k": list(keys)}), keys=["k"], delete_only=True)

    def compact(self):
        return self.writer.compact(role_name=ROLE, simple_name=T)

    def table(self):
        return SimpleTable(self.super_table, T)

    def snapshot(self):
        return self.table().get_simple_table_snapshot()[0]

    def files(self):
        return [r["file"] for r in self.snapshot()["resources"]]

    def rows(self) -> list:
        frame, status, message = DataReader(
            super_name=self.sup, organization=ORG, query=f"SELECT k, v FROM {T} ORDER BY k",
        ).execute(role_name=ROLE, engine=engine.DUCKDB, fullscan=True)
        assert str(status).endswith("OK"), message
        return [(k, None if v is None else list(v)) for k, v in frame.rows()]


@pytest.fixture
def lake(hermetic_fakeredis):
    processing.reset_session_timezone()
    processing.set_session_timezone("UTC")
    yield Lake()
    processing.reset_session_timezone()


@pytest.fixture(autouse=True)
def _arrow_refuses_such_a_file(tmp_path):
    """What makes this needed; where an Arrow reads the file there is nothing
    to tell apart."""
    import pyarrow.parquet as pq
    path = str(tmp_path / "probe.parquet")
    pl.DataFrame({"v": pl.Series([[1, 2], None], dtype=PAIR)}).write_parquet(path)
    try:
        pq.read_table(path)
    except Exception:
        return
    pytest.skip("this Arrow reads a fixed-size list that holds a NULL")


def test_compact_drains_and_keeps_every_live_row(lake):
    lake.put(1, [[1, 2], [3, 4], None])
    lake.delete(2)
    lake.put(7, [[7, 7]])
    before = lake.rows()
    assert before == [(1, [1, 2]), (3, None), (7, [7, 7])]

    result = lake.compact()                                    # raised

    assert result["tombstone_rows_removed"] == 1 and result["files_after"] == 1
    after = lake.snapshot()
    assert after["tombstone"] is None and after["tombstone_rows"] == 0
    assert lake.rows() == before
    merged = pl.read_parquet(lake.files()[0])
    assert merged.schema["v"] == PAIR and merged.height == 3
    assert sorted(merged.select("k", "v").rows()) == [(1, [1, 2]), (3, None), (7, [7, 7])]


def test_compact_twice_reads_again_what_the_first_wrote(lake):
    """What a compaction writes of such a table is a file Arrow refuses too."""
    lake.put(1, [[1, 2], None])
    lake.delete(1)
    lake.compact()
    lake.put(5, [None, [5, 5]])
    lake.delete(6)

    lake.compact()

    assert lake.rows() == [(2, None), (5, None)]
    assert lake.snapshot()["tombstone"] is None and len(lake.files()) == 1


def test_a_delete_that_drains_is_a_delete(lake):
    """With the vector at its bound a write drains before it goes on.  The
    drain raised, and the write with it: the table took no delete any more."""
    lake.configure(max_tombstone_rows=1)
    lake.put(1, [[1, 2], [3, 4], None, [7, 8]])

    assert lake.delete(2)[3] == 1                              # raised: "write() failed"
    assert lake.rows() == [(1, [1, 2]), (3, None), (4, [7, 8])]
    assert lake.snapshot()["tombstone"] is None, "the write drained what it deleted"

    assert lake.delete(3)[3] == 1
    assert lake.rows() == [(1, [1, 2]), (4, [7, 8])]


def test_an_upsert_that_drains_replaces_its_row(lake):
    lake.configure(max_tombstone_rows=1)
    lake.put(1, [[1, 2], None])

    out = lake.write(pl.DataFrame({"k": [2], "v": pl.Series([[9, 9]], dtype=PAIR)}), keys=["k"])

    assert out[2:] == (1, 1)
    assert lake.rows() == [(1, [1, 2]), (2, [9, 9])]


def test_the_merge_a_write_makes_takes_such_files(lake):
    """Once four small files have gathered a write merges them.  A file
    Arrow refuses was passed over by every merge: the table kept one more
    file for every such write, for good."""
    lake.configure(max_overlapping_files=4)
    expected = []
    for k in range(1, 13):
        pairs = [None] if k % 2 else [[k, k]]
        lake.put(k, pairs)
        expected.append((k, pairs[0]))

    assert lake.rows() == expected
    assert len(lake.files()) <= 4, "twelve files of one row each were merged as they gathered"
    assert sum(pl.read_parquet(f).height for f in lake.files()) == 12


@pytest.mark.skipif(not hasattr(pl, "Int128"), reason="this polars has no 128-bit whole numbers")
def test_a_table_of_128_bit_whole_numbers_takes_keyed_writes_and_is_compacted(lake, monkeypatch):
    """Arrow refuses such a file whole, footer and all, so every read of it
    raised: the table could be appended to and queried, and no row of it
    could be replaced or deleted.

    The writer stores a 128-bit whole number as DECIMAL(38, 0) now, and no
    file of the kind comes from it any more; the table here is written as
    the writer wrote it before that."""
    monkeypatch.setattr(data_writer, "_wide_whole_numbers_as_decimals", lambda frame: frame)
    lake.configure(max_memory_chunk_size=16 * 1024 * 1024)
    wide = pl.Int128

    def put(first, values):
        return lake.write(pl.DataFrame({
            "k": list(range(first, first + len(values))), "v": pl.Series(values, dtype=wide)}))
    put(1, [2 ** 100, 5, None])

    assert lake.write(pl.DataFrame({"k": [2], "v": pl.Series([7], dtype=wide)}), keys=["k"])[2:] == (1, 1)
    assert lake.delete(3)[3] == 1                              # both raised
    put(9, [9])
    types_before = dict(lake.snapshot()["schema"])

    result = lake.compact()

    assert result["tombstone_rows_removed"] == 2 and result["files_after"] == 1
    merged = pl.read_parquet(lake.files()[0])
    assert merged.schema["v"] == wide
    assert sorted(merged.select("k", "v").rows()) == [(1, 2 ** 100), (2, 7), (9, 9)]
    # No footer of such a file can be read through Arrow: the compaction
    # keeps the types the schema recorded, and does not rebuild them from
    # their names (which lost the zone of the timestamp).
    assert lake.snapshot()["schema"] == types_before
    assert types_before["v"] == "Int128" and "UTC" in types_before["__timestamp__"]


def test_an_export_is_the_table(lake):
    lake.put(1, [[1, 2], [3, 4], None])
    lake.delete(2)
    table = lake.table()

    result = table.export_to(os.path.join(table.simple_dir, "export", "copy"))    # raised

    assert result["total_rows"] == 2
    copied = sorted(
        row for path in result["files"] for row in pl.read_parquet(path).select("k", "v").rows())
    assert copied == [(1, [1, 2]), (3, None)]

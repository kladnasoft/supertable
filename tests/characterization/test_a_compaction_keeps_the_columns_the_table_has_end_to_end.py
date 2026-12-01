"""
A column can still be read by name after the table is compacted.

A query's columns are checked against the snapshot's ``schema``, and a column
it does not list is refused.  A compaction recorded the schema of the files it
had rewritten and nothing else.  When it rewrote only some of a table's files
(a drain rewrites the files the deletion vector names; a merge takes the
small ones), a column that only the other files hold was gone from the
schema: ``SELECT k, extra`` failed with "Missing required column(s)" until a
write carried ``extra`` again, while ``SELECT *`` went on returning it.

A compaction now keeps the columns the schema had.  Here the real writer and
reader run over the hermetic fake Redis.
"""
from __future__ import annotations

import datetime as dt
import uuid
from decimal import Decimal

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
        self.sup = f"cols_{uuid.uuid4().hex[:10]}"
        SuperTable(self.sup, ORG)
        self.writer = DataWriter(super_name=self.sup, organization=ORG)
        self.writer.configure_table(role_name=ROLE, simple_name=T, **config)

    def write(self, frame, keys=("k",), **kwargs):
        return self.writer.write(role_name=ROLE, simple_name=T, data=frame,
                                 overwrite_columns=list(keys), **kwargs)

    def delete(self, *keys):
        return self.write(pl.DataFrame({"k": list(keys)}), delete_only=True)[3]

    def compact(self, **kwargs):
        return self.writer.compact(role_name=ROLE, simple_name=T, **kwargs)

    def snapshot(self):
        return SimpleTable(SuperTable(self.sup, ORG), T).get_simple_table_snapshot()[0]

    def schema(self):
        return dict(self.snapshot()["schema"])

    def files(self):
        return [r["file"] for r in self.snapshot()["resources"]]

    def read(self, sql):
        frame, status, message = DataReader(super_name=self.sup, organization=ORG, query=sql).execute(
            role_name=ROLE, engine=engine.DUCKDB)
        assert str(status).endswith("OK"), message
        return frame

    def another_process(self):
        processing._TOMBSTONE_CACHE.clear()
        processing._STATS_CACHE.clear()
        processing._FILE_KEY_VALUES.clear()
        self.writer = DataWriter(super_name=self.sup, organization=ORG)


def older(keys):
    return pl.DataFrame({"k": list(keys), "val": [f"v{k}" for k in keys]})


def newer(keys):
    """What the table's feed sends since it grew three columns."""
    return pl.DataFrame({
        "k": list(keys), "val": [f"v{k}" for k in keys],
        "extra": [k * 10 for k in keys],
        "seen_at": pl.Series([dt.datetime(2026, 1, 2, tzinfo=dt.timezone.utc)] * len(keys),
                        dtype=pl.Datetime("us", "UTC")),
        "amount": pl.Series([Decimal("1.25")] * len(keys), dtype=pl.Decimal(12, 2)),
    })


@pytest.fixture
def lake():
    """A file from before the table had ``extra``, ``seen_at`` and ``amount``, and a file with them;
    one row of the older file deleted, so a compaction has that file to rewrite and no other."""
    lake = Lake(max_memory_chunk_size=ONE_FILE_A_WRITE)
    lake.write(older([1, 2]))
    lake.write(newer([3, 4]))
    assert lake.delete(1) == 1
    assert list(lake.schema()) == ["k", "val", "extra", "seen_at", "amount", "__rowid__", "__timestamp__"]
    return lake


def test_a_column_of_a_file_the_compaction_left_alone_is_still_read_by_name(lake):
    before, files_before = lake.schema(), lake.files()
    result = lake.compact()
    assert result["tombstone_rows_removed"] == 1
    assert files_before[1] in lake.files() and files_before[0] not in lake.files()     # the older file only
    assert lake.read(f"SELECT k, extra FROM {T} ORDER BY k").to_dicts() == [
        {"k": 2, "extra": None}, {"k": 3, "extra": 30}, {"k": 4, "extra": 40}]
    assert int(lake.read(f"SELECT COUNT(*) AS n FROM {T} WHERE amount IS NOT NULL")["n"][0]) == 2
    assert lake.read(f"SELECT seen_at FROM {T} WHERE k = 3")["seen_at"][0] == dt.datetime(2026, 1, 2, tzinfo=dt.timezone.utc)
    # every column the schema had, typed as it was
    assert lake.schema() == before


def test_and_by_a_process_that_never_wrote_the_table(lake):
    lake.another_process()
    lake.compact()
    lake.another_process()
    assert lake.read(f"SELECT k, extra FROM {T} ORDER BY k")["extra"].to_list() == [None, 30, 40]


def test_select_star_and_the_named_columns_agree(lake):
    lake.compact()
    star = lake.read(f"SELECT * FROM {T} ORDER BY k")
    named = lake.read(f"SELECT k, val, extra, seen_at, amount FROM {T} ORDER BY k")
    assert sorted(star.columns) == sorted(named.columns)
    assert star.select(named.columns).to_dicts() == named.to_dicts()


def test_compacted_again_and_again(lake):
    before = lake.schema()
    lake.compact()
    assert lake.delete(2) == 1                               # the rewritten file's last row: the file is dropped
    lake.compact()
    lake.write(older([7, 8]), keys=())                       # an append without the newer columns ...
    lake.write(newer([9]), keys=())                          # ... and one with them: the schema is whole again
    assert lake.delete(7) == 1
    lake.compact()                                           # rewrites the file of 7 and 8 only
    assert lake.schema() == before
    assert lake.read(f"SELECT k, extra FROM {T} ORDER BY k").to_dicts() == [
        {"k": 3, "extra": 30}, {"k": 4, "extra": 40}, {"k": 8, "extra": None}, {"k": 9, "extra": 90}]


def test_a_merge_of_every_small_file_records_all_their_columns():
    """As it did: the merged file has the columns of all of them, and so has the schema, also
    the ones the last write did not carry.

    (The schema lists those before the compaction as well: a write keeps the columns the
    table's other files hold.  It used to record its own frame and nothing else, and this
    test said so before it compacted; see
    ``test_a_column_stays_in_the_schema_while_a_file_holds_it_end_to_end.py``.)"""
    lake = Lake(max_memory_chunk_size=16 * 1024 * 1024, max_overlapping_files=100)
    lake.write(newer([1, 2]), keys=())
    lake.write(older([3]), keys=())
    assert "extra" in lake.schema()                          # the file written first holds it
    lake.compact()
    assert len(lake.files()) == 1
    assert {"k", "val", "extra", "seen_at", "amount"} <= set(lake.schema())
    assert lake.schema()["seen_at"] == "Datetime(time_unit='us', time_zone='UTC')"
    assert lake.read(f"SELECT k, extra FROM {T} ORDER BY k")["extra"].to_list() == [10, 20, None]


def test_a_merge_of_some_files_keeps_the_columns_of_the_ones_that_were_too_large():
    """A merge takes the small files.  Here the two older files are small and the newer one,
    which alone has the newer columns, is not: it is left alone."""
    lake = Lake(max_memory_chunk_size=16 * 1024 * 1024, max_overlapping_files=100)
    lake.write(older([1]), keys=())
    lake.write(older([2]), keys=())
    lake.write(newer(range(100, 104)), keys=())
    large = lake.files()[2]
    sizes = [r["file_size"] for r in lake.snapshot()["resources"]]
    assert max(sizes[:2]) < sizes[2]
    # a file is small while it is under three quarters of this: the older two are, the newer is not
    lake.writer.configure_table(role_name=ROLE, simple_name=T,
                                max_memory_chunk_size=(max(sizes[:2]) + 1) * 4 // 3 + 1)
    before = lake.schema()
    lake.compact()
    assert large in lake.files() and len(lake.files()) == 2  # the older two merged, the newer left alone
    assert lake.schema() == before
    assert lake.read(f"SELECT k, extra FROM {T} ORDER BY k")["extra"].to_list() == [
        None, None, 1000, 1010, 1020, 1030]


def test_a_compaction_with_nothing_to_do_changes_no_schema():
    lake = Lake(max_memory_chunk_size=ONE_FILE_A_WRITE)
    lake.write(older([1, 2]))
    lake.write(newer([3, 4]))
    before = lake.snapshot()
    lake.compact()
    after = lake.snapshot()
    assert after["snapshot_version"] == before["snapshot_version"] and after["schema"] == before["schema"]

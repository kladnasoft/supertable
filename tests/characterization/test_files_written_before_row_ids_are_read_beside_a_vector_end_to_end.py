"""
A table with files written before row ids existed can be read after a delete.

Such a table keeps its old files, without a ``__rowid__`` column, beside the
files written since.  Once a row of a newer file is deleted the table has a
deletion vector, and every read anti-joins it on ``__rowid__``.  A read whose
files were only old ones (a predicate that prunes to them is enough) had no
such column to join on and failed with DuckDB's binder error, for as long as
the vector stood.

No row of an old file is named by the vector, so such a read is made without
it (``source_has_no_rowid``).  Here the real writer and reader run over the
hermetic fake Redis; the old file is made the way it looks on disk, by
writing the table's first file again without the column.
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
from supertable.engine import duckdb as engine_duckdb
from supertable.engine import engine_common
from supertable.simple_table import SimpleTable
from supertable.super_table import SuperTable

ORG = "kladna-soft"
ROLE = "superadmin"
T = "facts"


def full(path):
    return path if os.path.isabs(path) else os.path.join(os.getcwd(), path)


class Lake:
    """Keys 1 and 2 in a file without row ids, 11 and 12 in a file with; 11 deleted."""

    def __init__(self, monkeypatch, **changed):
        if changed:
            new = dataclasses.replace(real_settings, **changed)
            monkeypatch.setattr(engine_duckdb, "settings", new)
            monkeypatch.setattr(engine_common, "settings", new)
        engine_duckdb.reset_shared_duckdb_state()
        self.sup = f"old_{uuid.uuid4().hex[:10]}"
        SuperTable(self.sup, ORG)
        writer = DataWriter(super_name=self.sup, organization=ORG)
        writer.configure_table(role_name=ROLE, simple_name=T, max_memory_chunk_size=1024)
        self.write(writer, [1, 2])
        self.write(writer, [11, 12])
        first = self.snapshot()["resources"][0]["file"]
        pl.read_parquet(full(first)).drop("__rowid__").write_parquet(full(first))
        processing._FILE_KEY_VALUES.clear()
        processing._STATS_CACHE.clear()
        self.writer = DataWriter(super_name=self.sup, organization=ORG)
        deleted = self.writer.write(role_name=ROLE, simple_name=T, data=pl.DataFrame({"k": [11]}),
                                    overwrite_columns=["k"], delete_only=True)[3]
        assert deleted == 1 and self.snapshot().get("tombstone")

    @staticmethod
    def write(writer, keys):
        writer.write(role_name=ROLE, simple_name=T, overwrite_columns=[],
                     data=pl.DataFrame({"k": keys, "val": [f"v{k}" for k in keys]}))

    def snapshot(self):
        return SimpleTable(SuperTable(self.sup, ORG), T).get_simple_table_snapshot()[0]

    def read(self, sql):
        frame, status, message = DataReader(super_name=self.sup, organization=ORG, query=sql).execute(
            role_name=ROLE, engine=engine.DUCKDB)
        assert str(status).endswith("OK"), message
        return frame


WAYS = {
    "as shipped": {},
    "the vector read from its parts": {"SUPERTABLE_DUCKDB_TOMBSTONE_CACHE_MAX_PER_TABLE": 0},
    "no view kept": {"SUPERTABLE_DUCKDB_VIEW_CACHE_MAX": 0},
    "the reflection a table": {"SUPERTABLE_DUCKDB_MATERIALIZE": "table"},
}


@pytest.fixture(params=sorted(WAYS))
def lake(request, monkeypatch):
    yield Lake(monkeypatch, **WAYS[request.param])
    engine_duckdb.reset_shared_duckdb_state()


def test_a_read_of_only_the_old_file_is_its_rows(lake):
    for _ in range(3):                                       # and again: nothing is left behind by the first
        frame = lake.read(f"SELECT k, val FROM {T} WHERE k < 5 ORDER BY k")
        assert frame.to_dicts() == [{"k": 1, "val": "v1"}, {"k": 2, "val": "v2"}]
    assert int(lake.read(f"SELECT COUNT(*) AS n FROM {T} WHERE k < 5")["n"][0]) == 2


def test_a_read_of_both_files_leaves_the_deleted_row_out(lake):
    for _ in range(2):
        frame = lake.read(f"SELECT k, val FROM {T} ORDER BY k")
        assert frame["k"].to_list() == [1, 2, 12]
    assert lake.read(f"SELECT k FROM {T} WHERE k > 5 ORDER BY k")["k"].to_list() == [12]


def test_the_two_reads_in_turns(lake):
    """A view made without the vector is this read's own: the next read of the whole table does
    not go through it."""
    for _ in range(2):
        assert lake.read(f"SELECT k FROM {T} WHERE k < 5 ORDER BY k")["k"].to_list() == [1, 2]
        assert lake.read(f"SELECT k FROM {T} ORDER BY k")["k"].to_list() == [1, 2, 12]


def test_the_system_columns_stay_out_of_the_old_files_rows(lake):
    assert lake.read(f"SELECT * FROM {T} WHERE k < 5").columns == ["k", "val"]


def test_the_table_named_twice_in_a_query(lake):
    frame = lake.read(f"SELECT a.k AS k, b.val AS val FROM {T} a JOIN {T} b ON a.k = b.k "
                      f"WHERE a.k < 5 AND b.k < 5 ORDER BY 1")
    assert frame["k"].to_list() == [1, 2]

"""
The read after a delete reads the vector's new part, not the vector again.

A delete adds a part to a table's deletion vector.  The next read needs the
vector as a table on its connection, and it used to build that table from
every part of the vector, at each delete.  It is now built from the table of
the version before, which the connection still holds, and the parts added
since (``TombstoneCache``; ``SUPERTABLE_DUCKDB_TOMBSTONE_CACHE_INCREMENTAL``).

Here the real writer and reader run over the hermetic fake Redis: deletes and
reads in turn, through checkpoints of the vector, a drain and a restart of
the reader, with the setting on and off.  The rows read are the model's
after every write either way; what differs is which parts were read.
"""
from __future__ import annotations

import dataclasses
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


class Lake:
    def __init__(self, monkeypatch, incremental=True, max_parts=100, **config):
        changed = dataclasses.replace(
            real_settings,
            SUPERTABLE_DUCKDB_TOMBSTONE_CACHE_INCREMENTAL=incremental,
            SUPERTABLE_TOMBSTONE_MAX_PARTS=max_parts,
        )
        monkeypatch.setattr(processing, "settings", changed)
        monkeypatch.setattr(engine_duckdb, "settings", changed)
        engine_duckdb.reset_shared_duckdb_state()
        self.read_for_a_vector = []                          # the parts each build of a vector table read
        real = engine_common.read_vector_parts_with_presign_retry

        def spy(con, storage, parts, read, **more):
            self.read_for_a_vector.append(list(parts))
            return real(con, storage, parts, read, **more)
        monkeypatch.setattr(engine_common, "read_vector_parts_with_presign_retry", spy)
        self.sup = f"vt_{uuid.uuid4().hex[:10]}"
        SuperTable(self.sup, ORG)
        self.writer = DataWriter(super_name=self.sup, organization=ORG)
        self.writer.configure_table(role_name=ROLE, simple_name=T, max_memory_chunk_size=1024, **config)
        self.model = {}

    def insert(self, keys):
        frame = pl.DataFrame({"k": list(keys), "val": [f"v{k}" for k in keys]})
        self.writer.write(role_name=ROLE, simple_name=T, data=frame, overwrite_columns=["k"])
        self.model.update({k: f"v{k}" for k in keys})

    def delete(self, *keys):
        frame = pl.DataFrame({"k": list(keys)})
        deleted = self.writer.write(role_name=ROLE, simple_name=T, data=frame, overwrite_columns=["k"],
                                    delete_only=True)[3]
        for k in keys:
            self.model.pop(k, None)
        return deleted

    def read(self):
        """The table's rows; they have to be the model's.  Returns the parts read for the vector."""
        self.read_for_a_vector.clear()
        frame, status, message = DataReader(
            super_name=self.sup, organization=ORG, query=f"SELECT k, val FROM {T}",
        ).execute(role_name=ROLE, engine=engine.DUCKDB)
        assert str(status).endswith("OK"), message
        assert dict(zip(frame["k"].to_list(), frame["val"].to_list())) == self.model
        assert frame.height == len(self.model)
        return [list(parts) for parts in self.read_for_a_vector]

    def parts(self):
        snapshot = SimpleTable(SuperTable(self.sup, ORG), T).get_simple_table_snapshot()[0]
        return [self.writer.super_table.storage.absolute_path(part)
                for part in processing.tombstone_parts(snapshot.get("tombstone"))]


def test_the_read_after_a_delete_reads_the_part_the_delete_added(monkeypatch):
    lake = Lake(monkeypatch)
    lake.insert(range(40))
    assert lake.read() == []                                 # no vector yet
    for n in range(1, 9):
        assert lake.delete(n) == 1
        parts = lake.parts()
        assert len(parts) == n
        assert lake.read() == [parts[-1:]]                   # the new part, whatever the vector's length
        assert lake.read() == []                             # and nothing while the vector stands


def test_with_the_setting_off_every_part_is_read_at_every_delete(monkeypatch):
    lake = Lake(monkeypatch, incremental=False)
    lake.insert(range(40))
    for n in range(1, 6):
        lake.delete(n)
        assert lake.read() == [lake.parts()] and len(lake.parts()) == n
        assert lake.read() == []


@pytest.mark.parametrize("incremental", [True, False])
def test_through_checkpoints_a_drain_and_a_reader_that_starts_anew(monkeypatch, incremental):
    """The vector is checkpointed into one file at every third part, drained at twelve rows,
    and the reader forgets everything twice.  The rows are the model's after every write."""
    lake = Lake(monkeypatch, incremental=incremental, max_parts=3, max_tombstone_rows=12)
    lake.insert(range(60))
    lengths, held = [], None
    for n in range(40):
        lake.delete(n, 59 - n) if n % 5 == 0 else lake.delete(n)   # from 30 on, some are gone already
        if n % 7 == 3:
            lake.insert([100 + n])
        if n in (11, 23):
            engine_duckdb.reset_shared_duckdb_state()        # a reader that has seen nothing
            held = None
        parts = lake.parts()
        lengths.append(len(parts))
        read = lake.read()
        if not parts or parts == held:
            assert read == []                                # no vector, or the one the reader holds
        elif not incremental:
            assert read == [parts]
        elif held and parts[:len(held)] == held:
            assert read == [parts[len(held):]]               # the parts added to the version held
        else:
            assert read == [parts]                           # a list that starts anew: every part
        held = parts or held
    assert 0 in lengths and max(lengths) == 3                # it was drained, and checkpointed
    assert lengths.count(1) >= 5


def test_a_reader_pinned_to_the_snapshot_before_reads_that_vector(monkeypatch):
    """An older version asked for after a newer one is built from its own parts."""
    lake = Lake(monkeypatch)
    lake.insert(range(10))
    lake.delete(1)
    lake.delete(2)
    older = lake.parts()
    lake.read()
    lake.delete(3)
    lake.read()
    cache = TombstoneCacheOf()
    con = cache.con
    try:
        newer = cache.cache.acquire(con, str(lake.parts()), lake.parts(), parts_key=tuple(lake.parts()))
        again = cache.cache.acquire(con, str(older), older, parts_key=tuple(older))
        assert len(con.execute(f"SELECT * FROM {newer}").fetchall()) == 3
        assert len(con.execute(f"SELECT * FROM {again}").fetchall()) == 2
    finally:
        con.close()


class TombstoneCacheOf:
    """A cache on a connection of its own, to ask for versions in an order a reader could."""

    def __init__(self):
        import duckdb
        self.con = duckdb.connect()
        self.cache = engine_common.TombstoneCache(8, 300)

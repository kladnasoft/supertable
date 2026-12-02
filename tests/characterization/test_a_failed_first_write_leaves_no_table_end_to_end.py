"""
A first write that fails leaves no table behind, whatever it failed with.

A write to a name that is no table creates the table first: an empty snapshot
and the catalog entry that names it.  When the write then fails, the table is
taken back, so that the name is as unknown as it was
(``DataWriter._take_back_created_table``).  Three failures after which it
stayed, empty, where a read then answered "No parquet files and no declared
schema" for a table nobody had written a row to:

* **The write ended in something that is no ``Exception``**: Ctrl-C, or a
  panic of the frame library, which reaches Python as a ``BaseException``.
  The table was taken back by ``except Exception``.
* **The commit got no answer.**  The writer releases the lock before it asks
  whether the commit is in, so that a commit still on its way finds no lock;
  the script that removes a created table then found no lock of this
  writer's, and left the table.
* **The creating call itself got no answer.**  It can take effect in Redis
  and fail here; the writer then did not know it had created anything.

A process that dies has no chance to take anything back: its table stays
until the next write, which writes into it.

The real writer and reader run over the hermetic fake Redis.
"""
from __future__ import annotations

import json
import uuid

import polars as pl
import pytest
import redis

from supertable import redis_keys as RK
from supertable.data_reader import DataReader, Status
from supertable.data_writer import DataWriter
from supertable.engine.engine_enum import Engine
from supertable.redis_catalog import RedisCatalog
from supertable.simple_table import SimpleTable
from supertable.storage.local_storage import LocalStorage
from supertable.super_table import SuperTable

ORG = "kladna-soft"
ROLE = "superadmin"
T = "facts"
FRAME = pl.DataFrame({"k": [1, 2], "v": ["a", "b"]})


class Lake:
    def __init__(self):
        self.sup = f"first_{uuid.uuid4().hex[:10]}"
        self.super_table = SuperTable(self.sup, ORG)
        self.writer = DataWriter(super_name=self.sup, organization=ORG)
        self.catalog = RedisCatalog()
        self.leaf_key = RK.meta_leaf(ORG, self.sup, T)
        self.lock_key = RK.lock_leaf(ORG, self.sup, T)

    def write(self, frame=FRAME, writer=None):
        return tuple((writer or self.writer).write(role_name=ROLE, simple_name=T, data=frame, overwrite_columns=[]))

    def entry(self):
        raw = self.catalog.r.get(self.leaf_key)
        return None if raw is None else json.loads(raw)

    def read(self):
        frame, status, message = DataReader(
            super_name=self.sup, organization=ORG, query=f"SELECT k FROM {T} ORDER BY k",
        ).execute(role_name=ROLE, engine=Engine.DUCKDB)
        return (frame["k"].to_list() if status is Status.OK else str(message))

    def there_is_no_table(self) -> bool:
        return self.entry() is None and "Table not found" in self.read()


@pytest.fixture
def lake():
    return Lake()


def the_data_file_cannot_be_written(monkeypatch, error):
    real = LocalStorage.write_bytes

    def fail(storage, path, value):
        if "/data/" in path:
            raise error
        return real(storage, path, value)
    monkeypatch.setattr(LocalStorage, "write_bytes", fail)


class Panic(BaseException):
    """What a panic of the frame library is to Python: no ``Exception``."""


# ---------------------------------------------------------------------------
# What the write failed with
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("error", [OSError("no space left"), KeyboardInterrupt(), Panic("a panic")],
                         ids=["an error", "Ctrl-C", "a panic"])
def test_no_table_is_left_whatever_the_write_failed_with(lake, monkeypatch, error):
    with monkeypatch.context() as broken:
        the_data_file_cannot_be_written(broken, error)
        with pytest.raises(type(error)):
            lake.write()

    assert lake.there_is_no_table()                          # Ctrl-C, a panic: an empty table
    assert lake.catalog.r.get(lake.lock_key) is None, "and the lock is released"
    assert lake.write()[2:] == (2, 0) and lake.read() == [1, 2]


# ---------------------------------------------------------------------------
# The commit got no answer
# ---------------------------------------------------------------------------

def no_answer(*args, **options):
    raise redis.exceptions.ConnectionError("the commit got no answer")


def test_no_table_is_left_when_the_commit_got_no_answer(lake, monkeypatch):
    with monkeypatch.context() as broken:
        broken.setattr(lake.writer.catalog, "commit_leaf_and_bump_root", no_answer)
        with pytest.raises(redis.exceptions.ConnectionError):
            lake.write()

    assert lake.there_is_no_table()                          # an empty table
    assert lake.write()[2:] == (2, 0) and lake.read() == [1, 2]


def test_a_table_another_writer_has_the_lock_of_is_left_to_it(lake, monkeypatch):
    """The lock is given up; another writer takes it and reads the empty
    table before this one learns that its commit is not in.  The table is
    that writer's to write to."""
    real = lake.writer.catalog.give_up_simple_lock

    def given_up_and_taken(org, sup, simple, token):
        answer = real(org, sup, simple, token)
        lake.catalog.r.set(lake.lock_key, "another-writer")
        return answer
    with monkeypatch.context() as broken:
        broken.setattr(lake.writer.catalog, "commit_leaf_and_bump_root", no_answer)
        broken.setattr(lake.writer.catalog, "give_up_simple_lock", given_up_and_taken)
        with pytest.raises(redis.exceptions.ConnectionError):
            lake.write()

    entry = lake.entry()
    assert entry is not None and entry["version"] == 0, "the empty table is still there"
    lake.catalog.r.delete(lake.lock_key)
    assert lake.write(writer=DataWriter(super_name=lake.sup, organization=ORG))[2:] == (2, 0)
    assert lake.read() == [1, 2]


# ---------------------------------------------------------------------------
# The creating call got no answer
# ---------------------------------------------------------------------------

def test_no_table_is_left_when_the_creating_call_took_effect_and_got_no_answer(lake, monkeypatch):
    real = RedisCatalog.create_leaf_if_absent
    seen = {}

    def created_and_lost(catalog, *args, **options):
        real(catalog, *args, **options)
        seen["entry"] = lake.entry()
        raise redis.exceptions.ConnectionError("the reply was lost")
    with monkeypatch.context() as broken:
        broken.setattr(RedisCatalog, "create_leaf_if_absent", created_and_lost)
        with pytest.raises(redis.exceptions.ConnectionError):
            lake.write()

    assert seen["entry"] is not None and seen["entry"]["version"] == 0, "the call did create the table"
    assert lake.there_is_no_table()                          # the empty table stayed
    assert lake.write()[2:] == (2, 0) and lake.read() == [1, 2]


def test_a_creating_call_that_did_nothing_leaves_nothing_to_take_back(lake, monkeypatch):
    def refused(catalog, *args, **options):
        raise redis.exceptions.ConnectionError("Connection refused")
    with monkeypatch.context() as broken:
        broken.setattr(RedisCatalog, "create_leaf_if_absent", refused)
        with pytest.raises(redis.exceptions.ConnectionError):
            lake.write()

    assert lake.there_is_no_table()


def test_a_table_that_holds_rows_is_never_taken_back(lake, monkeypatch):
    """The second write of a name creates nothing, and its failure removes
    nothing."""
    lake.write()
    with monkeypatch.context() as broken:
        the_data_file_cannot_be_written(broken, KeyboardInterrupt())
        with pytest.raises(KeyboardInterrupt):
            lake.write(pl.DataFrame({"k": [3], "v": ["c"]}))

    assert lake.read() == [1, 2]


# ---------------------------------------------------------------------------
# The removal by a writer that has given its lock up
# ---------------------------------------------------------------------------

def created(lake) -> str:
    table = SimpleTable(lake.super_table, T, create_if_missing=True)
    assert isinstance(table.created_snapshot_path, str) and lake.entry()["version"] == 0
    return table.created_snapshot_path


def test_the_created_entry_is_removed_while_nobody_holds_the_lock(lake):
    path = created(lake)

    assert lake.catalog.remove_created_leaf_once_unlocked(ORG, lake.sup, T, path) is True
    assert lake.entry() is None
    assert lake.catalog.remove_created_leaf_once_unlocked(ORG, lake.sup, T, path) is False


@pytest.mark.parametrize("holder", ["another-writer", "this-writers-own-token"])
def test_it_is_left_while_anybody_holds_the_lock(lake, holder):
    path = created(lake)
    lake.catalog.r.set(lake.lock_key, holder)

    assert lake.catalog.remove_created_leaf_once_unlocked(ORG, lake.sup, T, path) is False
    assert lake.entry()["path"] == path


def test_an_entry_that_names_another_snapshot_is_left(lake):
    path = created(lake)
    lake.write()                                             # committed to since

    assert lake.catalog.remove_created_leaf_once_unlocked(ORG, lake.sup, T, path) is False
    assert lake.catalog.remove_created_leaf_once_unlocked(ORG, lake.sup, T, "no/such/snapshot.json") is False
    assert lake.read() == [1, 2]

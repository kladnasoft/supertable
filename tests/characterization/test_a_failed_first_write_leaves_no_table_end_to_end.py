"""
A first write that fails leaves no table behind, however it fails.

A write to a name that is no table used to create the table first: an empty
snapshot and the catalog entry that names it, before it had written anything.
When the write then failed the table was taken back, by the writer, after the
failure.  That needs a writer that is still there and a Redis that still
answers.  Where either was missing the empty table stayed, and a read then
answered "No parquet files and no declared schema" for a table nobody had
written a row to, under a name that was unknown before a write that had
raised:

* the process died;
* Redis stopped answering after the call that created the table, and stayed
  away until the write gave up (three of the four fault points of the audit
  finding this is about).

Now a first write stores nothing for its table until it commits, and the
commit is what creates the table (``SimpleTable(at_first_commit=True)``,
``RedisCatalog.commit_leaf_and_bump_root(over_nothing=True)``).  There is
nothing to take back, so nothing depends on the writer surviving its failure.

The real writer and reader run over the hermetic fake Redis.
"""
from __future__ import annotations

import json
import uuid

import os

import polars as pl
import pytest
import redis
from redis.client import Pipeline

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


def test_nothing_is_left_to_a_writer_that_takes_the_lock_meanwhile(lake, monkeypatch):
    """The lock is given up; another writer takes it before this one learns
    that its commit is not in.  It used to find the empty table this write
    had created, and write into it.  Now there is nothing of this write for
    it to find: the table is the one that writer creates."""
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

    assert lake.entry() is None
    lake.catalog.r.delete(lake.lock_key)
    assert lake.write(writer=DataWriter(super_name=lake.sup, organization=ORG))[2:] == (2, 0)
    assert lake.read() == [1, 2] and lake.entry()["version"] == 1


# ---------------------------------------------------------------------------
# Nothing is stored for the table before its commit
# ---------------------------------------------------------------------------

def test_the_table_has_no_entry_at_any_file_the_write_stores(lake, monkeypatch):
    """A process that dies while it writes a file leaves what Redis holds at
    that moment.  At every file of a first write (the data, the statistics,
    the snapshot) that is: no entry for the table."""
    real_bytes, real_json = LocalStorage.write_bytes, LocalStorage.write_json
    seen = []

    def bytes_written(storage, path, value):
        seen.append((os.path.basename(os.path.dirname(path)) or path, lake.entry()))
        return real_bytes(storage, path, value)

    def json_written(storage, path, value):
        seen.append(("snapshots" if "/snapshots/" in path else path, lake.entry()))
        return real_json(storage, path, value)
    monkeypatch.setattr(LocalStorage, "write_bytes", bytes_written)
    monkeypatch.setattr(LocalStorage, "write_json", json_written)

    assert lake.write()[2:] == (2, 0)

    assert any(place == "snapshots" for place, _entry in seen), "the snapshot was among them"
    assert len(seen) >= 3 and all(entry is None for _place, entry in seen), seen
    assert lake.entry()["version"] == 1 and lake.read() == [1, 2]


def test_no_snapshot_of_an_empty_table_is_written(lake):
    """The table's first snapshot is the one of its first write, and has no
    snapshot before it."""
    lake.write()

    snapshots = os.path.join(os.environ["SUPERTABLE_HOME"], ORG, lake.sup, "tables", T, "snapshots")
    held = lake.entry()["payload"]
    assert len(os.listdir(snapshots)) == 1
    assert held["previous_snapshot"] is None and held["snapshot_version"] == 1
    assert len(held["resources"]) == 1


def redis_stops_answering_after(monkeypatch, answered: int) -> dict:
    """Every round trip to Redis after the first *answered* fails, and goes
    on failing: Redis has gone away and stays away."""
    seen = {"trips": 0}
    real_command, real_execute = redis.Redis.execute_command, Pipeline.execute

    def gone():
        seen["trips"] += 1
        if seen["trips"] > answered:
            raise redis.exceptions.ConnectionError("Connection refused")

    def command(client, *args, **options):
        gone()
        return real_command(client, *args, **options)

    def execute(pipeline, *args, **options):
        gone()
        return real_execute(pipeline, *args, **options)
    monkeypatch.setattr(redis.Redis, "execute_command", command)
    monkeypatch.setattr(Pipeline, "execute", execute)
    return seen


def test_no_empty_table_is_left_wherever_redis_stops_answering(monkeypatch):
    """Redis answers the first n round trips of a first write and none after,
    for every n the write has.  Whatever the write then does, the name is
    either still unknown or a table that holds the write's rows: never a
    table without them."""
    monkeypatch.setattr(DataWriter, "_COMMIT_PAUSES_S", (0, 0, 0))
    # A writer waits a minute for the table's lock; with Redis away it waits
    # the minute out.  Here it gives up at once.
    real_acquire = RedisCatalog.acquire_simple_lock

    def acquire_quickly(catalog, org, sup, simple, ttl_s=30, timeout_s=60, **options):
        return real_acquire(catalog, org, sup, simple, ttl_s=ttl_s, timeout_s=0.2, **options)

    monkeypatch.setattr(RedisCatalog, "acquire_simple_lock", acquire_quickly)
    outcomes, answered = {}, 0
    while True:
        lake = Lake()
        with monkeypatch.context() as broken:
            seen = redis_stops_answering_after(broken, answered)
            try:
                result = lake.write()[2:]
            except Exception as error:   # noqa: BLE001 - whatever the write made of it
                result = type(error).__name__
        entry = lake.entry()
        if entry is None:
            outcome = "no table"
            assert lake.there_is_no_table(), (answered, result)
            assert lake.catalog.r.get(lake.lock_key) is None or result != (2, 0)
        else:
            outcome = "the table, with its rows"
            assert entry["version"] == 1 and len(entry["payload"]["resources"]) == 1, (answered, result, entry)
            assert lake.read() == [1, 2], (answered, result)
        outcomes.setdefault(outcome, []).append(answered)
        if seen["trips"] <= answered:
            assert result == (2, 0), "the write that met no failure"
            break
        answered += 1
        assert answered < 200, "a write does not make that many round trips"

    assert len(outcomes["no table"]) >= 10, "Redis went away before the commit, at each of its round trips"
    assert outcomes["the table, with its rows"], outcomes
    assert max(outcomes["no table"]) < min(outcomes["the table, with its rows"]), (
        "before the commit there is no table, from the commit on there is the table")


def test_a_table_that_holds_rows_stays_as_it_was(lake, monkeypatch):
    """The second write of a name creates nothing, and its failure removes
    nothing."""
    lake.write()
    with monkeypatch.context() as broken:
        the_data_file_cannot_be_written(broken, KeyboardInterrupt())
        with pytest.raises(KeyboardInterrupt):
            lake.write(pl.DataFrame({"k": [3], "v": ["c"]}))

    assert lake.read() == [1, 2]


# ---------------------------------------------------------------------------
# The catalog's removal of a created entry, which no write calls any more
# ---------------------------------------------------------------------------
#
# A table created ahead of its first write (``SimpleTable`` by itself, as a
# caller other than the writer may still make one) has an entry of version 0,
# and the catalog can remove it while nobody holds the table's lock.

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

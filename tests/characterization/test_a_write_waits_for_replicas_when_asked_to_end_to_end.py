"""
A write that is asked to wait for replicas says when they do not have it.

A commit is one ``MSET`` in the memory of the Redis master.  Rows acknowledged
by a master that is then lost, or that a failover had already replaced, were
gone afterwards, and the next write went on from the older snapshot without a
word.  ``SUPERTABLE_REDIS_WAIT_REPLICAS`` has the commit followed by ``WAIT`` on
its own connection, in the same round trip.  Off, which is the default, nothing
is sent that was not (``test_the_round_trips_of_a_write_to_redis.py``).

Too few replicas in time: the snapshot is published all the same, and the write
finishes its other outputs, lets go of the lock and raises
``CommitNotReplicatedError``.  So does the same call repeated by its operation
ID, until enough of them have it.  The real writer and reader run here over the
hermetic fake Redis; the fake does not know ``WAIT``, which is answered here.
"""
from __future__ import annotations

import dataclasses
import pickle
import uuid
from types import SimpleNamespace

import polars as pl
import pytest
import redis
from redis.client import Pipeline

from supertable import data_writer, redis_catalog
from supertable import redis_keys as RK
from supertable.data_reader import DataReader, Status
from supertable.engine.engine_enum import Engine
from supertable.errors import (
    CommitNotReplicatedError,
    CommitOutcome,
    SecondaryOutputError,
    SnapshotSupersededError,
    commit_outcome,
)
from supertable.super_table import SuperTable

ORG, TABLE, ADMIN = "kladna-soft", "orders", "superadmin"


@pytest.fixture
def lake(monkeypatch):
    sup = f"replicas_{uuid.uuid4().hex[:12]}"
    SuperTable(sup, ORG)
    writer = data_writer.DataWriter(super_name=sup, organization=ORG)
    # confirm: what WAIT answers.  waits: what it was asked, and after what.
    # lose: how many answers of the pipeline are lost after it has run.
    # drop: how many pipelines never reach the server.
    state = SimpleNamespace(confirm=1, waits=[], lose=0, drop=0, sup=sup, writer=writer)

    def switch(replicas, timeout_ms=500, **more):
        settings = dataclasses.replace(data_writer.settings, SUPERTABLE_REDIS_WAIT_REPLICAS=replicas,
                                       SUPERTABLE_REDIS_WAIT_REPLICAS_TIMEOUT_MS=timeout_ms, **more)
        for module in (data_writer, redis_catalog):
            monkeypatch.setattr(module, "settings", settings)

    real = Pipeline.execute

    def execute(self, raise_on_error=True):
        stack = [command[0] for command in self.command_stack]
        if not stack or stack[-1][0] != "WAIT":
            return real(self, raise_on_error)
        state.waits.append((stack[-1][1:], [command[0] for command in stack[:-1]], self.transaction))
        if state.drop:
            state.drop -= 1
            self.reset()
            raise redis.ConnectionError("Connection closed by server.")
        self.command_stack.pop()
        replies = real(self, raise_on_error)
        if state.lose:
            state.lose -= 1
            raise redis.ConnectionError("Connection closed by server.")
        return replies + [state.confirm]

    monkeypatch.setattr(Pipeline, "execute", execute)
    state.switch = switch
    state.write = lambda number, **more: writer.write(role_name=ADMIN, simple_name=TABLE, data=pl.DataFrame(
        {"id": [number]}), **{"overwrite_columns": [], **more})

    def rows():
        frame, status, message = DataReader(super_name=sup, organization=ORG, query=f"SELECT id FROM {TABLE} ORDER BY id",
                                            ).execute(role_name=ADMIN, engine=Engine.DUCKDB)
        assert status is Status.OK, message
        return frame["id"].to_list()

    state.rows = rows
    state.locked = lambda: writer.catalog.r.exists(RK.lock_leaf(ORG, sup, TABLE))
    return state


def test_nothing_is_waited_for_by_default(lake):
    lake.confirm = 0
    assert lake.write(1)[1] == 1
    assert lake.waits == []


def test_a_commit_the_replicas_have_is_a_write_as_ever(lake):
    lake.switch(2)
    lake.confirm = 2
    assert lake.write(1)[1] == 1
    assert lake.writer.compact(role_name=ADMIN, simple_name=TABLE)
    # On the connection of the commit, which is what WAIT speaks of.
    assert lake.waits[0] == ((2, 500), ["EVALSHA"], False)
    assert lake.rows() == [1]


@pytest.mark.parametrize("confirm, told", [(0, 0), (1, 1), (redis.ResponseError("NOPERM no 'wait'"), 0)],
                         ids=["none", "too few", "WAIT refused"])
def test_too_few_replicas_are_told_after_the_write_is_done(lake, confirm, told):
    lake.write(1)
    lake.switch(2)
    lake.confirm = confirm
    with pytest.raises(CommitNotReplicatedError, match="Do not append again") as raised:
        lake.write(2)
    error = raised.value
    assert (error.wanted, error.acknowledged) == (2, told)
    assert commit_outcome(error) is CommitOutcome.PUBLISHED
    assert isinstance(error, SecondaryOutputError)
    assert error.snapshot_path == lake.writer.catalog.get_leaf(ORG, lake.sup, TABLE)["path"]
    copy = pickle.loads(pickle.dumps(error))
    assert (str(copy), copy.wanted, commit_outcome(copy)) == (str(error), 2, CommitOutcome.PUBLISHED)
    assert lake.rows() == [1, 2]
    assert not lake.locked()
    lake.confirm = 2
    lake.write(3)
    assert lake.rows() == [1, 2, 3]


def test_a_compaction_tells_too(lake):
    lake.write(1), lake.write(2)
    lake.switch(1)
    lake.confirm = 0
    with pytest.raises(CommitNotReplicatedError):
        lake.writer.compact(role_name=ADMIN, simple_name=TABLE)
    assert lake.rows() == [1, 2]
    assert not lake.locked()


def test_a_commit_whose_answer_was_lost_is_not_known_to_be_replicated(lake):
    """It is sent again and found to be in; a WAIT on another connection, to
    another server perhaps, would say nothing about it."""
    lake.write(1)
    lake.switch(1)
    lake.lose = 1
    with pytest.raises(CommitNotReplicatedError, match="answer to the commit was lost") as raised:
        lake.write(2)
    assert raised.value.acknowledged is None
    assert lake.rows() == [1, 2]
    assert not lake.locked()


def test_a_commit_that_did_not_arrive_is_confirmed_by_the_sending_that_did(lake):
    """The second sending wrote it, on the connection the WAIT was asked on:
    the write raised all the same."""
    lake.write(1)
    lake.switch(1)
    lake.drop = 1
    assert lake.write(2)[1] == 1
    assert len(lake.waits) == 2
    assert lake.rows() == [1, 2]


@pytest.mark.parametrize("kind", ["write", "compact"])
def test_a_repeated_operation_asks_the_replicas_again(lake, kind):
    """The docs say to repeat a call with its operation ID.  The second call
    returned the stored result as if all were well, and the failover it had
    been asked to survive took the rows."""
    lake.write(1), lake.write(2)
    operation = lake.writer.prepare_operation(ADMIN, TABLE, operation=kind)
    call = {"write": lambda: lake.write(3, operation_id=operation),
            "compact": lambda: lake.writer.compact(role_name=ADMIN, simple_name=TABLE, operation_id=operation)}[kind]
    lake.switch(1)
    lake.confirm = 0
    for _again in range(2):
        with pytest.raises(CommitNotReplicatedError) as raised:
            call()
        assert (raised.value.wanted, raised.value.acknowledged) == (1, 0)
        assert commit_outcome(raised.value) is CommitOutcome.PUBLISHED
        assert raised.value.snapshot_path == lake.writer.catalog.get_leaf(ORG, lake.sup, TABLE)["path"]
        assert not lake.locked()
    version = lake.writer.catalog.get_leaf(ORG, lake.sup, TABLE)["version"]
    lake.confirm = 1
    assert call()
    assert lake.waits[-1] == ((1, 500), ["EVALSHA"], False)
    assert lake.writer.catalog.get_leaf(ORG, lake.sup, TABLE)["version"] == version
    assert lake.rows() == ([1, 2, 3] if kind == "write" else [1, 2])


def test_a_repeated_operation_that_wrote_nothing_has_nothing_to_wait_for(lake):
    lake.write(1)
    operation = lake.writer.prepare_operation(ADMIN, TABLE, operation="compact")
    lake.switch(1)
    lake.confirm = 0
    for _again in range(2):
        assert lake.writer.compact(role_name=ADMIN, simple_name=TABLE, operation_id=operation)["files_after"] == 1


def test_a_write_the_replicas_do_not_have_is_in_the_audit_log(lake, monkeypatch):
    """Its rows are in the table, whatever the replicas have."""
    told = []
    monkeypatch.setattr(data_writer, "_audit_emit", lambda **entry: told.append(entry["resource_id"]))
    lake.switch(1)
    lake.confirm = 0
    with pytest.raises(CommitNotReplicatedError):
        lake.write(1)
    with pytest.raises(CommitNotReplicatedError):
        lake.write(2)
    with pytest.raises(CommitNotReplicatedError):
        lake.writer.compact(role_name=ADMIN, simple_name=TABLE)
    assert told == [TABLE] * 3


def test_a_refused_commit_is_refused_as_ever(lake):
    lake.write(1)
    lake.switch(1)
    catalog = lake.writer.catalog
    entry = catalog.get_leaf(ORG, lake.sup, TABLE)
    with pytest.raises(SnapshotSupersededError):
        catalog.commit_leaf_and_bump_root(ORG, lake.sup, TABLE, entry["payload"], "other.json", expected_version=99)
    catalog.r.set(RK.meta_root(ORG, lake.sup), "[1]")
    with pytest.raises(redis.ResponseError):
        catalog.commit_leaf_and_bump_root(ORG, lake.sup, TABLE, entry["payload"], "other.json")
    assert catalog.get_leaf(ORG, lake.sup, TABLE)["path"] == entry["path"]


@pytest.mark.parametrize("asked, sent", [(500, 500), (60_000, 4_000), (0, 1), (-5, 1)])
def test_the_wait_ends_before_the_client_gives_up(lake, asked, sent):
    lake.switch(1, timeout_ms=asked, SUPERTABLE_REDIS_TIMEOUT=5.0)
    lake.write(1)
    assert lake.waits[0][0] == (1, sent)

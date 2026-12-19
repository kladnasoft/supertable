"""
A commit is in or it is not, and the write that made it says which.

A write publishes its snapshot with one script: is the table lock still this
writer's, is the catalog entry still the one the snapshot was built from, the
entry, the root.  When that script failed, the writer used to publish in three
calls instead (the lock read, the entry set, the root bumped), and two things
followed that an audit of 3.5.9 reproduced:

* a writer whose commit had failed read the lock, found it its own, and set
  the entry.  Another writer that took the lock in between and committed was
  overwritten: its rows were gone from the table, and both writes had
  returned success;
* a commit whose root bump failed after the entry was set raised, with its
  rows already there to be read.  The caller, told that the write had failed,
  made it again: an append then stood in the table twice.

Now a commit that got no answer is sent again, by the same script, and what
became of it is read from the entry, which names the snapshot it holds.  The
tests here run the real writer and reader over the hermetic fake Redis on
LOCAL storage, and decide what happens to each sending of the commit: it is
lost on the way, or it runs and its answer is lost, or it arrives late.  After
each, the table must hold exactly the rows of the writes that returned, once.
"""

from __future__ import annotations

import json
import uuid
from types import SimpleNamespace

import polars as pl
import pytest
import redis

from supertable import redis_keys as RK
from supertable.data_reader import DataReader, Status
from supertable.data_writer import DataWriter
from supertable.engine import duckdb as engine_duckdb
from supertable.engine.engine_enum import Engine
from supertable.errors import CommitOutcomeUnknownError, LockLostError, SnapshotSupersededError
from supertable.redis_catalog import RedisCatalog
from supertable.super_table import SuperTable

ORG = "kladna-soft"
ADMIN = "superadmin"
TABLE = "orders"

NO_ANSWER = redis.exceptions.TimeoutError("Timeout reading from socket")


def _rows(first: int, count: int = 3) -> pl.DataFrame:
    ids = list(range(first, first + count))
    return pl.DataFrame({"id": ids, "amount": [i * 10 for i in ids]})


def _expected(*firsts) -> list:
    return sorted((i, i * 10) for first in firsts for i in range(first, first + 3))


def _lake(monkeypatch):
    engine_duckdb.reset_shared_duckdb_state()
    monkeypatch.setattr(DataWriter, "_COMMIT_PAUSES_S", (0, 0, 0))
    sup = f"commit_{uuid.uuid4().hex[:12]}"
    SuperTable(sup, ORG)
    writer = DataWriter(super_name=sup, organization=ORG)
    client = RedisCatalog().r
    leaf_key, root_key = RK.meta_leaf(ORG, sup, TABLE), RK.meta_root(ORG, sup)
    lock_key = RK.lock_leaf(ORG, sup, TABLE)
    # on_commit: called for every sending of a commit with its number and a
    # function that sends it; what it returns or raises is what the writer
    # gets.  down: every round trip fails, as with a Redis out of reach.
    state = {"on_commit": None, "sent": 0, "down": False, "quiet": False}
    real_command = redis.Redis.execute_command

    def is_commit(args) -> bool:
        return (str(args[0]).upper() == "EVALSHA" and int(args[2]) in (5, 6, 7, 8)
                and str(args[3]) == leaf_key and str(args[4]) == root_key and str(args[5]) == lock_key)

    def command(self, *args, **options):
        if state["quiet"]:
            return real_command(self, *args, **options)
        if state["on_commit"] is not None and is_commit(args):
            state["sent"] += 1
            return state["on_commit"](state["sent"], lambda: real_command(self, *args, **options))
        if state["down"]:
            raise redis.exceptions.ConnectionError("Connection refused")
        return real_command(self, *args, **options)

    monkeypatch.setattr(redis.Redis, "execute_command", command)

    def quietly(function):
        state["quiet"] = True
        try:
            return function()
        finally:
            state["quiet"] = False

    def write(frame, a_writer=None, **options):
        options.setdefault("overwrite_columns", [])
        return (a_writer or writer).write(role_name=ADMIN, simple_name=TABLE, data=frame, **options)

    def read() -> list:
        def run():
            frame, status, message = DataReader(
                super_name=sup, organization=ORG,
                query=f"SELECT id, amount FROM {TABLE} ORDER BY id, amount",
            ).execute(role_name=ADMIN, engine=Engine.DUCKDB)
            assert status is Status.OK, message
            return [(row["id"], row["amount"]) for row in frame.to_dicts()]
        return quietly(run)

    def entry() -> dict:
        return quietly(lambda: json.loads(client.get(leaf_key) or "null"))

    def versions() -> tuple:
        return quietly(lambda: (json.loads(client.get(leaf_key))["version"],
                                json.loads(client.get(root_key))["version"]))

    def lock():
        return quietly(lambda: client.get(lock_key))

    def another_writer() -> DataWriter:
        return DataWriter(super_name=sup, organization=ORG)

    return SimpleNamespace(sup=sup, writer=writer, client=client, state=state, write=write,
                           read=read, entry=entry, versions=versions, lock=lock, quietly=quietly,
                           another_writer=another_writer, lock_key=lock_key, leaf_key=leaf_key)


@pytest.fixture
def lake(hermetic_fakeredis, monkeypatch):
    yield _lake(monkeypatch)
    engine_duckdb.reset_shared_duckdb_state()


def _lost_on_the_way(_number, _send):
    raise NO_ANSWER


def _runs_and_its_answer_is_lost(_number, send):
    send()
    raise NO_ANSWER


def _in_turn(*fates):
    """Each sending meets the next of *fates*; ``None`` is a sending that
    arrives and is answered."""
    def on_commit(number, send):
        fate = fates[min(number, len(fates)) - 1]
        return send() if fate is None else fate(number, send)
    return on_commit


# ---------------------------------------------------------------------------
# A commit that was in without its answer is a write that succeeded
# ---------------------------------------------------------------------------

def test_a_commit_whose_answer_was_lost_is_in_once(lake):
    """The script ran and its answer did not arrive.  Sent again, it is
    refused: the entry is one version on.  The entry names this write's
    snapshot, so the write returns, and its rows are there once."""
    lake.write(_rows(0))
    entry_version, root_version = lake.versions()
    lake.state["on_commit"] = _in_turn(_runs_and_its_answer_is_lost, None)

    result = lake.write(_rows(3))

    lake.state["on_commit"] = None
    assert result[2:] == (3, 0)
    assert lake.state["sent"] == 2
    assert lake.read() == _expected(0, 3)
    assert lake.versions() == (entry_version + 1, root_version + 1), "published once, not twice"

    lake.write(_rows(6))
    assert lake.read() == _expected(0, 3, 6)


def test_a_commit_lost_on_the_way_is_sent_again_and_is_in_once(lake):
    lake.write(_rows(0))
    entry_version, root_version = lake.versions()
    lake.state["on_commit"] = _in_turn(_lost_on_the_way, _lost_on_the_way, None)

    result = lake.write(_rows(3))

    lake.state["on_commit"] = None
    assert result[2:] == (3, 0) and lake.state["sent"] == 3
    assert lake.read() == _expected(0, 3)
    assert lake.versions() == (entry_version + 1, root_version + 1)


def test_a_commit_that_ran_and_was_then_never_answered_again_is_still_a_write_that_succeeded(lake):
    """Its answer lost, and every sending after it lost on the way.  The
    writer gives up the lock, reads the entry, and finds its snapshot there."""
    lake.write(_rows(0))
    entry_version, root_version = lake.versions()
    lake.state["on_commit"] = _in_turn(_runs_and_its_answer_is_lost, _lost_on_the_way)

    result = lake.write(_rows(3))

    lake.state["on_commit"] = None
    assert result[2:] == (3, 0) and lake.state["sent"] == DataWriter._COMMIT_ATTEMPTS
    assert lake.read() == _expected(0, 3)
    assert lake.versions() == (entry_version + 1, root_version + 1)
    assert lake.lock() is None

    lake.write(_rows(6))
    assert lake.read() == _expected(0, 3, 6)


def test_a_compaction_whose_answer_was_lost_is_in_once(lake):
    for first in (0, 3, 6):
        lake.write(_rows(first))
    entry_version, root_version = lake.versions()
    lake.state["on_commit"] = _in_turn(_runs_and_its_answer_is_lost, None)

    summary = lake.writer.compact(role_name=ADMIN, simple_name=TABLE)

    lake.state["on_commit"] = None
    assert summary["files_after"] == 1 and lake.state["sent"] == 2
    assert lake.read() == _expected(0, 3, 6)
    assert lake.versions() == (entry_version + 1, root_version + 1)


# ---------------------------------------------------------------------------
# A commit that was not in is a write that failed, and nothing of it is read
# ---------------------------------------------------------------------------

def test_a_commit_that_never_gets_through_publishes_nothing_and_can_be_made_again(lake):
    """The audit's case: the write raised, its rows were readable all the
    same, and the caller's second try put them in the table twice."""
    lake.write(_rows(0))
    before = lake.versions()
    lake.state["on_commit"] = _lost_on_the_way

    with pytest.raises(redis.exceptions.TimeoutError):
        lake.write(_rows(3))

    lake.state["on_commit"] = None
    assert lake.state["sent"] == DataWriter._COMMIT_ATTEMPTS
    assert lake.read() == _expected(0), "a write that raised left nothing to be read"
    assert lake.versions() == before, "neither the entry nor the root was touched"
    assert lake.lock() is None

    assert lake.write(_rows(3))[2:] == (3, 0)
    assert lake.read() == _expected(0, 3), "once"


def test_a_commit_still_on_its_way_when_the_write_gave_up_writes_nothing(lake):
    """Every sending is held back on its way and arrives after the write has
    raised.  By then the lock was given up, so each of them finds the lock
    gone: what the write said (nothing was published) stays true."""
    lake.write(_rows(0))
    before = lake.versions()
    held_back = []

    def on_commit(_number, send):
        held_back.append(send)
        raise NO_ANSWER

    lake.state["on_commit"] = on_commit
    with pytest.raises(redis.exceptions.TimeoutError):
        lake.write(_rows(3))
    lake.state["on_commit"] = None

    replies = [lake.quietly(send) for send in held_back]

    assert replies == [[0]] * DataWriter._COMMIT_ATTEMPTS, "refused: the lock is not this writer's"
    assert lake.versions() == before
    assert lake.read() == _expected(0)


def test_a_late_commit_does_not_overwrite_the_writer_that_came_after(lake):
    """The same late arrival, once another writer has written in between."""
    lake.write(_rows(0))
    held_back = []

    def on_commit(_number, send):
        held_back.append(send)
        raise NO_ANSWER

    lake.state["on_commit"] = on_commit
    with pytest.raises(redis.exceptions.TimeoutError):
        lake.write(_rows(3))
    lake.state["on_commit"] = None
    lake.write(_rows(6), lake.another_writer())
    after_the_other = lake.versions()

    replies = [lake.quietly(send) for send in held_back]

    assert replies == [[0]] * DataWriter._COMMIT_ATTEMPTS
    assert lake.versions() == after_the_other
    assert lake.read() == _expected(0, 6)


# ---------------------------------------------------------------------------
# Another writer in between is not overwritten
# ---------------------------------------------------------------------------

def test_a_writer_whose_lock_went_to_another_between_two_sendings_does_not_overwrite_it(lake):
    """The commit got no answer; before it was sent again the lock ran out
    and another writer took it, committed and let go.  The second sending
    finds the lock key without this writer's token and is refused.  (The
    case in which the lock check passes all the same is the next test.)"""
    lake.write(_rows(0))
    other = lake.another_writer()
    seen_by_a_reader = []

    def on_commit(number, send):
        if number == 1:
            def the_other_writes():
                lake.client.delete(lake.lock_key)          # the lock ran out
                lake.write(_rows(100), other)
                seen_by_a_reader.append(lake.read())
            lake.quietly(the_other_writes)
            raise NO_ANSWER
        return send()

    lake.state["on_commit"] = on_commit
    with pytest.raises(LockLostError):
        lake.write(_rows(3))
    lake.state["on_commit"] = None

    assert seen_by_a_reader == [_expected(0, 100)]
    assert lake.read() == _expected(0, 100), "the other writer's rows are still there"

    assert lake.write(_rows(3))[2:] == (3, 0)
    assert lake.read() == _expected(0, 3, 100)


def test_a_table_published_to_since_it_was_read_is_not_overwritten_though_the_lock_is_held(lake):
    """The audit's first finding, as its outcome: a snapshot built before
    another writer's commit is published after it, and that writer's rows are
    gone from a table two writes reported success on.  There the lock was
    read in one call and the entry set in the next, and the other writer came
    between the two.  Here the lock key even holds this writer's token when
    its commit arrives (the entry was written by something that takes no
    lock), so the lock check passes.  The entry is not at the version this
    snapshot was built from, and that is what refuses the commit."""
    lake.write(_rows(0))
    other = lake.another_writer()

    def on_commit(number, send):
        if number == 1:
            def the_other_writes():
                token = lake.client.get(lake.lock_key)
                lake.client.delete(lake.lock_key)
                lake.write(_rows(100), other)
                lake.client.set(lake.lock_key, token)
            lake.quietly(the_other_writes)
        return send()

    lake.state["on_commit"] = on_commit
    with pytest.raises(SnapshotSupersededError) as raised:
        lake.write(_rows(3))
    lake.state["on_commit"] = None

    assert lake.state["sent"] == 1, "refused, not sent again"
    assert raised.value.found_version == raised.value.expected_version + 1
    assert lake.read() == _expected(0, 100)

    assert lake.write(_rows(3))[2:] == (3, 0)
    assert lake.read() == _expected(0, 3, 100)


def test_a_delete_made_in_between_is_not_undone(lake):
    """The same, with a delete as the other writer's commit: overwritten, it
    would have brought the deleted rows back."""
    lake.write(_rows(0))
    lake.write(_rows(3))
    other = lake.another_writer()

    def on_commit(number, send):
        if number == 1:
            def the_other_deletes():
                token = lake.client.get(lake.lock_key)
                lake.client.delete(lake.lock_key)
                lake.write(pl.DataFrame({"id": [0, 1, 2]}), other, overwrite_columns=["id"],
                           delete_only=True)
                lake.client.set(lake.lock_key, token)
            lake.quietly(the_other_deletes)
        return send()

    lake.state["on_commit"] = on_commit
    with pytest.raises(SnapshotSupersededError):
        lake.write(_rows(6))
    lake.state["on_commit"] = None

    assert lake.read() == _expected(3), "the deleted rows stay deleted"
    lake.write(_rows(6))
    assert lake.read() == _expected(3, 6)


# ---------------------------------------------------------------------------
# When Redis cannot be asked, the write says that nobody knows
# ---------------------------------------------------------------------------

def test_a_commit_that_ran_before_redis_went_away_is_reported_as_not_known(lake):
    """The script ran, its answer was lost, and Redis was out of reach from
    then on: for the sendings that followed, for the release of the lock, for
    the read of the entry.  The write cannot say that it failed (it did not),
    nor that it succeeded.  It names the snapshot, and the entry tells."""
    lake.write(_rows(0))

    def on_commit(number, send):
        if number == 1:
            send()
            lake.state["down"] = True
        raise redis.exceptions.ConnectionError("Connection refused")

    lake.state["on_commit"] = on_commit
    with pytest.raises(CommitOutcomeUnknownError) as raised:
        lake.write(_rows(3))
    lake.state["on_commit"], lake.state["down"] = None, False

    assert isinstance(raised.value.__cause__, redis.exceptions.ConnectionError)
    assert lake.entry()["path"] == raised.value.snapshot_path, "it was in"
    assert lake.read() == _expected(0, 3)


def test_a_commit_that_never_ran_before_redis_went_away_is_reported_the_same_way(lake):
    """The other half of "nobody knows": the same error, and the entry names
    another snapshot.  A caller that reads the table before writing again
    writes these rows once in both cases."""
    lake.write(_rows(0))
    before = lake.entry()["path"]

    def on_commit(_number, _send):
        lake.state["down"] = True
        raise redis.exceptions.ConnectionError("Connection refused")

    lake.state["on_commit"] = on_commit
    with pytest.raises(CommitOutcomeUnknownError) as raised:
        lake.write(_rows(3))
    lake.state["on_commit"], lake.state["down"] = None, False

    assert lake.entry()["path"] == before != raised.value.snapshot_path
    assert lake.read() == _expected(0)


# ---------------------------------------------------------------------------
# A snapshot the entry cannot hold is published under the same checks
# ---------------------------------------------------------------------------

NOT_FINITE = {"source_type": "manual", "ratio": float("nan")}


def test_a_snapshot_the_entry_cannot_hold_is_published_by_the_script_without_payload(lake):
    lake.write(_rows(0))
    entry_version, root_version = lake.versions()
    sent = []
    lake.state["on_commit"] = lambda number, send: sent.append(number) or send()

    result = lake.write(_rows(3), lineage=NOT_FINITE)

    lake.state["on_commit"] = None
    assert result[2:] == (3, 0) and sent == [1], "one round trip: the refusal came before sending"
    entry = lake.entry()
    assert "payload" not in entry and entry["version"] == entry_version + 1
    assert lake.versions() == (entry_version + 1, root_version + 1)
    assert lake.read() == _expected(0, 3)

    lake.write(_rows(6))
    assert "payload" in lake.entry() and lake.read() == _expected(0, 3, 6)


def test_such_a_snapshot_is_not_published_once_the_lock_is_another_writers(lake):
    """It was published in three steps, the lock read apart from the entry."""
    lake.write(_rows(0))
    before = lake.versions()

    def on_commit(_number, send):
        lake.quietly(lambda: lake.client.set(lake.lock_key, "another-writer"))
        return send()

    lake.state["on_commit"] = on_commit
    with pytest.raises(LockLostError):
        lake.write(_rows(3), lineage=NOT_FINITE)
    lake.state["on_commit"] = None

    assert lake.versions() == before
    assert lake.read() == _expected(0)
    assert lake.lock() == "another-writer", "and the other writer's lock is left alone"


# ---------------------------------------------------------------------------
# A commit that was in and has been built on since
# ---------------------------------------------------------------------------

def test_a_commit_that_another_writer_built_on_is_a_write_that_succeeded(lake, monkeypatch):
    """The script ran and its answer was lost.  Before the next sending was
    answered the lock ran out, and another writer took it, read the table
    with this write's rows in it, and committed on top.  The next sending is
    told that the lock is not this writer's.  That used to be raised, as
    "nothing was published", with the rows in the table: the caller's second
    try wrote them twice."""
    from supertable.mirroring.mirror_formats import MirrorFormats

    mirrored = []
    monkeypatch.setattr(MirrorFormats, "mirror_if_enabled", staticmethod(
        lambda **options: mirrored.append(options["simple_snapshot"]["snapshot_version"])))
    lake.write(_rows(0))
    other = lake.another_writer()

    def on_commit(number, send):
        if number == 1:
            send()                                        # in, and nobody is told

            def the_other_writes():
                lake.client.delete(lake.lock_key)         # the lock ran out
                lake.write(_rows(100), other)
            lake.quietly(the_other_writes)
            raise NO_ANSWER
        return send()

    lake.state["on_commit"] = on_commit
    result = lake.write(_rows(3))
    lake.state["on_commit"] = None

    assert result[2:] == (3, 0), "a write that succeeded"
    assert lake.read() == _expected(0, 3, 100), "its rows once, and the other writer's"
    assert mirrored == [1, 3, 3], "recovery refreshed the latest snapshot"


def test_a_commit_that_was_not_in_when_another_writer_came_is_a_lost_lock(lake):
    """The same, with the first sending lost on the way: nothing of this
    write is in the table the other writer built on."""
    lake.write(_rows(0))
    other = lake.another_writer()

    def on_commit(number, send):
        if number == 1:
            def the_other_writes():
                lake.client.delete(lake.lock_key)
                lake.write(_rows(100), other)
                lake.write(_rows(200), other)
            lake.quietly(the_other_writes)
            raise NO_ANSWER
        return send()

    lake.state["on_commit"] = on_commit
    with pytest.raises(LockLostError):
        lake.write(_rows(3))
    lake.state["on_commit"] = None

    assert lake.read() == _expected(0, 100, 200)


def test_a_lock_the_heartbeat_reported_lost_is_given_up_before_the_table_is_read(lake):
    """A sending is on its way.  The heartbeat fails to renew the lock and
    records it lost, while the lock key still holds this writer's token until
    its time runs out.  The next sending is refused on this side.  Read then,
    the table shows nothing of this write, and the sending on its way could
    still arrive and publish under the token: so the lock is released first,
    and the late sending finds it gone."""
    lake.write(_rows(0))
    before = lake.versions()
    held_back, late = [], []

    def on_commit(number, send):
        held_back.append(send)
        locker = lake.writer.catalog._locker
        with locker._held_lock:
            locker._lost[(lake.lock_key, lake.client.get(lake.lock_key))] = None
        raise NO_ANSWER

    # The sending on its way arrives at the worst moment there is: right after
    # the writer has read the table to learn what became of its commit.
    real_read = lake.writer.catalog.get_own_leaf

    def read_and_then_the_late_sending_arrives(*args):
        entry = real_read(*args)
        late.extend(lake.quietly(send) for send in held_back)
        return entry

    lake.writer.catalog.get_own_leaf = read_and_then_the_late_sending_arrives
    lake.state["on_commit"] = on_commit
    with pytest.raises(LockLostError):
        lake.write(_rows(3))
    lake.state["on_commit"] = None
    del lake.writer.catalog.get_own_leaf

    assert lake.state["sent"] == 1, "the second was refused before it was sent"
    assert late == [[0]], "the late one found the lock gone, and wrote nothing"
    assert lake.lock() is None
    assert lake.versions() == before and lake.read() == _expected(0), (
        "a write that raised as a lost lock left nothing to be read")


# ---------------------------------------------------------------------------
# What follows a commit under the lock is left alone when the lock is gone
# ---------------------------------------------------------------------------

def test_a_write_published_without_the_lock_recovers_its_outputs(lake, monkeypatch):
    from supertable.mirroring.mirror_formats import MirrorFormats
    mirrored = []
    monkeypatch.setattr(MirrorFormats, "mirror_if_enabled",
                        staticmethod(lambda **options: mirrored.append(
                            len(options["simple_snapshot"]["resources"]))))
    lake.write(_rows(0))
    assert mirrored == [1]
    stored = []
    real_store = lake.writer.catalog.store_schema_and_read_mirrors
    monkeypatch.setattr(lake.writer.catalog, "store_schema_and_read_mirrors",
                        lambda *a, **k: stored.append(a) or real_store(*a, **k))

    lake.state["on_commit"] = _in_turn(_runs_and_its_answer_is_lost, _lost_on_the_way)
    assert lake.write(_rows(3))[2:] == (3, 0)
    lake.state["on_commit"] = None

    assert mirrored == [1, 2] and len(stored) == 1
    assert lake.read() == _expected(0, 3)

    lake.write(_rows(6))
    assert mirrored == [1, 2, 3] and len(stored) == 2


def test_a_compaction_published_without_the_lock_recovers_its_mirrors(lake, monkeypatch):
    from supertable.mirroring.mirror_formats import MirrorFormats
    for first in (0, 3, 6):
        lake.write(_rows(first))
    mirrored = []
    monkeypatch.setattr(MirrorFormats, "mirror_if_enabled",
                        staticmethod(lambda **options: mirrored.append(1)))

    lake.state["on_commit"] = _in_turn(_runs_and_its_answer_is_lost, _lost_on_the_way)
    summary = lake.writer.compact(role_name=ADMIN, simple_name=TABLE)
    lake.state["on_commit"] = None

    assert summary["files_after"] == 1 and mirrored == [1]
    assert lake.read() == _expected(0, 3, 6)


@pytest.mark.parametrize("sent", [False, True])
def test_the_interruption_reports_whether_the_commit_is_in(lake, sent):
    from supertable import commit_outcome

    lake.write(_rows(0))
    stopped = KeyboardInterrupt()

    def interrupt(_number, send):
        if sent:
            send()
        raise stopped

    lake.state["on_commit"] = interrupt
    with pytest.raises(KeyboardInterrupt) as caught:
        lake.write(_rows(3))
    assert caught.value is stopped
    assert commit_outcome(stopped) == ("published" if sent else "not_published")
    assert lake.lock() is None
    assert lake.read() == (_expected(0, 3) if sent else _expected(0))

    def stop_before_sending(*_args, **_kwargs):
        raise stopped

    from unittest.mock import patch
    with patch.object(lake.writer, "_publish_snapshot", stop_before_sending):
        with pytest.raises(KeyboardInterrupt):
            lake.write(_rows(6))
    assert commit_outcome(stopped) is None


def test_an_interruption_during_settlement_keeps_both_outcomes(lake, monkeypatch):
    from supertable import commit_outcome

    lake.write(_rows(0))
    stopped = KeyboardInterrupt()
    later = SystemExit(13)

    def interrupt(_number, send):
        send()
        raise stopped

    def stop_settlement(*_args):
        raise later

    lake.state["on_commit"] = interrupt
    monkeypatch.setattr(lake.writer.catalog, "give_up_simple_lock", stop_settlement)
    with pytest.raises(SystemExit) as caught:
        lake.write(_rows(3))
    assert caught.value is later
    assert commit_outcome(later) == commit_outcome(stopped) == "unknown"
    assert lake.read() == _expected(0, 3)


# ---------------------------------------------------------------------------
# A table comes into being with its first commit
# ---------------------------------------------------------------------------
#
# A first write used to create its table before it wrote anything: an entry
# of version 0 for an empty table, which the commit then replaced, and which
# the writer took back when the write failed.  Now the commit is what creates
# the table: it publishes over nothing, and only over nothing.  What became of
# such a commit is told the same way as of any other.

def _table_files(lake, folder: str) -> list:
    import os
    path = os.path.join(os.environ["SUPERTABLE_HOME"], ORG, lake.sup, "tables", TABLE, folder)
    return sorted(os.listdir(path)) if os.path.isdir(path) else []


@pytest.fixture
def new_lake(lake):
    """A lake no table was written to, whose Redis knows the commit script.

    The client sends a script by its hash and, to a Redis that has not seen
    it, sends it again in full: a sending that ran nothing.  Every other test
    here has written to its table before the write it watches, so the script
    is known by then; the write watched here is the lake's first."""
    lake.quietly(lambda: lake.client.script_load(RedisCatalog._LUA_LEAF_COMMIT_FENCED))
    return lake


def test_a_first_commit_whose_answer_was_lost_is_in_once(new_lake):
    lake = new_lake
    lake.state["on_commit"] = _in_turn(_runs_and_its_answer_is_lost, None)

    result = lake.write(_rows(0))

    lake.state["on_commit"] = None
    assert result[2:] == (3, 0) and lake.state["sent"] == 2
    assert lake.read() == _expected(0), "once"
    assert lake.entry()["version"] == 1, "the second sending found the table there and wrote nothing"
    assert lake.lock() is None


def test_a_first_commit_lost_on_the_way_is_sent_again_and_creates_the_table(new_lake):
    lake = new_lake
    lake.state["on_commit"] = _in_turn(_lost_on_the_way, _lost_on_the_way, None)

    result = lake.write(_rows(0))

    lake.state["on_commit"] = None
    assert result[2:] == (3, 0) and lake.state["sent"] == 3
    assert lake.read() == _expected(0) and lake.entry()["version"] == 1


def test_a_first_commit_that_never_gets_through_leaves_no_table(new_lake):
    """It left the empty table the write had created, where the lock had
    been given up before the writer learned that nothing was published."""
    lake = new_lake
    lake.state["on_commit"] = _lost_on_the_way

    with pytest.raises(redis.exceptions.TimeoutError):
        lake.write(_rows(0))

    lake.state["on_commit"] = None
    assert lake.state["sent"] == DataWriter._COMMIT_ATTEMPTS
    assert lake.entry() is None and lake.lock() is None
    assert lake.write(_rows(0))[2:] == (3, 0)
    assert lake.read() == _expected(0), "once"


def test_a_first_commit_that_ran_and_was_never_answered_is_a_write_that_succeeded(new_lake):
    lake = new_lake
    lake.state["on_commit"] = _runs_and_its_answer_is_lost

    result = lake.write(_rows(0))

    lake.state["on_commit"] = None
    assert result[2:] == (3, 0)
    assert lake.read() == _expected(0) and lake.entry()["version"] == 1


def test_a_first_commit_that_another_writer_built_on_is_a_write_that_succeeded(new_lake):
    """The commit created the table and its answer was lost; the lock ran
    out, and another writer read the new table and committed on top.  The
    table's entry then names that writer's snapshot.  This write's snapshot
    was built from no snapshot, so there is none to stop at on the way back:
    the table's snapshots are followed to the first, which is this one."""
    lake = new_lake
    other = lake.another_writer()

    def on_commit(number, send):
        if number == 1:
            send()                                        # the table is created, and nobody is told

            def the_other_writes():
                lake.client.delete(lake.lock_key)         # the lock ran out
                lake.write(_rows(100), other)
                lake.write(_rows(200), other)
            lake.quietly(the_other_writes)
            raise NO_ANSWER
        return send()

    lake.state["on_commit"] = on_commit
    result = lake.write(_rows(0))
    lake.state["on_commit"] = None

    assert result[2:] == (3, 0), "a write that succeeded"
    assert lake.read() == _expected(0, 100, 200), "its rows once, and the other writer's"


def test_a_first_commit_that_was_not_in_when_another_writer_created_the_table_is_a_lost_lock(new_lake):
    """The same, with the first sending lost on the way: the table the entry
    names was created by the other writer, and nothing of this write is in
    it."""
    lake = new_lake
    other = lake.another_writer()

    def on_commit(number, send):
        if number == 1:
            def the_other_writes():
                lake.client.delete(lake.lock_key)
                lake.write(_rows(100), other)
                lake.write(_rows(200), other)
            lake.quietly(the_other_writes)
            raise NO_ANSWER
        return send()

    lake.state["on_commit"] = on_commit
    with pytest.raises(LockLostError):
        lake.write(_rows(0))
    lake.state["on_commit"] = None

    assert lake.read() == _expected(100, 200)
    assert lake.entry()["version"] == 2


def test_a_first_commit_is_refused_over_a_table_that_appeared_under_its_lock(new_lake):
    """The lock is still this writer's, and an entry is there that was not
    when it began (stored by something that takes no lock: a table made by
    hand, a restore).  The commit publishes over nothing only, so it writes
    nothing; the write made again is built from the table that is there."""
    lake = new_lake
    from supertable.simple_table import SimpleTable

    def on_commit(number, send):
        if number == 1:
            lake.quietly(lambda: SimpleTable(lake.writer.super_table, TABLE))   # an empty table, as it was made
            lake.state["appeared"] = lake.entry()
        return send()

    lake.state["on_commit"] = on_commit
    with pytest.raises(SnapshotSupersededError) as refused:
        lake.write(_rows(0))
    lake.state["on_commit"] = None

    assert "built from no table, found an entry of version 0" in str(refused.value)
    assert lake.state["appeared"]["version"] == 0 and lake.entry() == lake.state["appeared"], "untouched"
    assert lake.write(_rows(0))[2:] == (3, 0)
    assert lake.read() == _expected(0) and lake.entry()["version"] == 1


def _fail_the_data_write(monkeypatch):
    from supertable.storage.local_storage import LocalStorage
    real = LocalStorage.write_bytes

    def fail(storage, path, value):
        if "/data/" in path:
            raise OSError("no space left")
        return real(storage, path, value)

    monkeypatch.setattr(LocalStorage, "write_bytes", fail)


def test_a_first_write_that_fails_has_stored_nothing_for_its_table(lake, monkeypatch):
    """No entry, and no snapshot of an empty table either: there was one,
    written before the write had done anything, and it stayed with the entry
    whenever the entry could not be taken back."""
    _fail_the_data_write(monkeypatch)
    with pytest.raises(OSError):
        lake.write(_rows(0))
    monkeypatch.undo()

    assert lake.entry() is None and lake.lock() is None
    assert _table_files(lake, "snapshots") == []
    assert lake.write(_rows(0))[2:] == (3, 0) and lake.read() == _expected(0)
    assert len(_table_files(lake, "snapshots")) == 1


def test_a_first_writer_that_lost_its_lock_leaves_nothing_under_the_writer_that_took_it(lake, monkeypatch):
    """Its first write fails after the lock went to another writer.  It used
    to have an empty table there by then, which the other writer was reading
    and which this one must not remove under it.  Now it has nothing there,
    before or after."""
    from supertable.storage.local_storage import LocalStorage
    other = lake.another_writer()
    real = LocalStorage.write_bytes
    seen = {}

    def fail(storage, path, value):
        if "/data/" in path:
            if not seen:
                seen["entry"] = lake.entry()
                lake.quietly(lambda: lake.client.set(lake.lock_key, "another-writer"))   # ran out, and taken
            raise OSError("no space left")
        return real(storage, path, value)

    monkeypatch.setattr(LocalStorage, "write_bytes", fail)
    with pytest.raises(OSError):
        lake.write(_rows(0))
    monkeypatch.undo()

    assert seen == {"entry": None} and lake.entry() is None
    assert lake.lock() == b"another-writer" or lake.lock() == "another-writer", "the other writer's lock is not released"
    lake.client.delete(lake.lock_key)
    assert lake.write(_rows(100), other)[2:] == (3, 0)
    assert lake.read() == _expected(100)


def test_a_first_writer_does_not_replace_a_table_another_writer_created(lake, monkeypatch):
    """Found no table, lost the lock, and by the time it commits another
    writer has created the table and written rows.  The commit is refused,
    and the table is the other writer's, rows and all."""
    from supertable.storage.local_storage import LocalStorage
    other = lake.another_writer()
    real_write = LocalStorage.write_bytes
    done = {}

    def the_other_writes_first(storage, path, value):
        if "/data/" in path and not done:
            done["once"] = True

            def the_other_writes():
                lake.client.delete(lake.lock_key)
                lake.write(_rows(100), other)
            lake.quietly(the_other_writes)
        return real_write(storage, path, value)

    monkeypatch.setattr(LocalStorage, "write_bytes", the_other_writes_first)
    with pytest.raises(LockLostError):
        lake.write(_rows(0))
    monkeypatch.undo()

    assert lake.entry()["version"] == 1, "the other writer's commit"
    assert lake.read() == _expected(100)


def test_a_table_is_not_created_over_one_that_is_there(lake):
    """The entry of a table made ahead of its first write (by a caller other
    than the writer) is stored only over nothing."""
    from supertable.simple_table import SimpleTable
    lake.write(_rows(0))
    before = lake.entry()
    table = SimpleTable(lake.writer.super_table, TABLE, create_if_missing=False)

    table.init_simple_table()

    assert lake.entry() == before
    assert table.created_snapshot_path is None
    assert lake.read() == _expected(0)


def test_a_table_made_ahead_of_its_first_write_is_written_to_as_before(lake):
    """An empty table that is there (made by an earlier release's first
    write that failed, or by a caller that makes tables) is opened and
    committed to as any table is."""
    from supertable.simple_table import SimpleTable
    lake.quietly(lambda: SimpleTable(lake.writer.super_table, TABLE))
    assert lake.entry()["version"] == 0 and lake.entry()["payload"]["resources"] == []

    assert lake.write(_rows(0))[2:] == (3, 0)

    held = lake.entry()
    assert held["version"] == 1 and isinstance(held["payload"]["previous_snapshot"], str)
    assert lake.read() == _expected(0)

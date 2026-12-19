"""A lost commit reply and a drop are independent events."""
import uuid

import polars as pl
import pytest
import redis

from supertable import DataReader, DataWriter, OperationReceiptError, SimpleTable, SuperTable
from supertable import redis_keys as RK
from supertable.data_reader import Status, engine
from supertable.errors import CommitOutcome, commit_outcome


ORG, ROLE, TABLE = "kladna-soft", "superadmin", "facts"


@pytest.fixture
def writers():
    lake = "reply_" + uuid.uuid4().hex[:12]
    table = SuperTable(lake, ORG)
    first, second = (DataWriter(super_name=lake, organization=ORG) for _ in range(2))
    return lake, table, first, second


def append(writer, k, operation_id=None):
    return writer.write(ROLE, TABLE, pl.DataFrame({"k": [k]}), [], operation_id=operation_id)


def rows(lake):
    data, status, message = DataReader(lake, ORG, "SELECT k FROM facts ORDER BY k").execute(
        ROLE, engine=engine.DUCKDB)
    assert status is Status.OK, message
    return data["k"].to_list()


@pytest.mark.parametrize("prepared", [False, True])
@pytest.mark.parametrize("executed", [False, True])
@pytest.mark.parametrize("drop", ["table", "recreate", "lake"])
def test_a_drop_cannot_turn_a_lost_reply_into_a_false_result(writers, monkeypatch, drop, executed, prepared):
    name, table, writer, other = writers
    append(writer, 1)
    operation = writer.prepare_operation(ROLE, TABLE) if prepared else None
    own = other.catalog
    original = writer.catalog.commit_leaf_and_bump_root
    before = own.get_own_leaf(ORG, name, TABLE)
    removed = []

    def interrupted(*args, **kwargs):
        if removed:
            return original(*args, **kwargs)
        if executed:
            original(*args, **kwargs)
        removed.append(own.get_own_leaf(ORG, name, TABLE))
        assert own.give_up_simple_lock(ORG, name, TABLE, kwargs["lock_token"])
        if drop == "lake":
            table.delete(ROLE)
        else:
            SimpleTable(table, TABLE).delete(ROLE)
            if drop == "recreate":
                append(other, 3)
        raise redis.ConnectionError("lost reply" if executed else "never sent")

    with monkeypatch.context() as faults:
        faults.setattr(DataWriter, "_COMMIT_PAUSES_S", (0, 0, 0))
        faults.setattr(writer.catalog, "commit_leaf_and_bump_root", interrupted)
        with pytest.raises(Exception) as failed:
            append(writer, 2, operation)
    assert len(removed) == 1
    assert removed[0]["version"] == before["version"] + int(executed)
    assert commit_outcome(failed.value) is (CommitOutcome.UNKNOWN if executed else CommitOutcome.NOT_PUBLISHED)
    if prepared and drop != "lake":
        receipt = writer.get_operation_receipt(ROLE, TABLE, operation)
        assert receipt["state"] == ("published" if executed else "fenced")
        assert receipt["retired"] is True
        if executed:
            assert receipt["snapshot_path"] == removed[0]["path"]
            assert receipt["result"][2:] == (1, 0)
    if drop == "recreate":
        if prepared:
            with pytest.raises(OperationReceiptError, match="retired"):
                append(other, 2, operation)
        assert rows(name) == [3]
    else:
        assert own.get_own_leaf(ORG, name, TABLE) is None


@pytest.mark.parametrize("kind", ["write", "no_op", "compact"])
def test_retired_operations_are_historical_even_after_preparing_a_new_id(writers, kind):
    name, table, writer, other = writers
    append(writer, 1)
    operation = writer.prepare_operation(ROLE, TABLE, "compact" if kind == "compact" else "write")

    def retry():
        if kind == "compact":
            return writer.compact(ROLE, TABLE, small_only=False, operation_id=operation)
        if kind == "no_op":
            return writer.write(ROLE, TABLE, pl.DataFrame(), [], operation_id=operation)
        return append(writer, 2, operation)

    result = retry()
    assert retry() == result
    SimpleTable(table, TABLE).delete(ROLE)
    append(other, 3)
    current = other.prepare_operation(ROLE, TABLE)
    before = other.catalog.get_own_leaf(ORG, name, TABLE)
    with pytest.raises(OperationReceiptError, match="retired"):
        retry()
    receipt = writer.get_operation_receipt(ROLE, TABLE, operation)
    assert receipt["retired"] is True and receipt["result"] == result
    assert receipt["state"] == ("no_op" if kind == "no_op" else "published")
    assert other.catalog.get_own_leaf(ORG, name, TABLE) == before
    assert rows(name) == [3]
    assert append(other, 4, current) == append(other, 4, current)
    assert rows(name) == [3, 4]


@pytest.mark.parametrize("kind", ["write", "no_op"])
def test_a_delayed_catalog_resend_cannot_replay_a_retired_receipt(writers, kind):
    name, table, writer, other = writers
    append(writer, 1)
    operation = writer.prepare_operation(ROLE, TABLE)
    if kind == "no_op":
        result = writer.write(ROLE, TABLE, pl.DataFrame(), [], operation_id=operation)
    else:
        result = append(writer, 2, operation)
    receipt = writer.get_operation_receipt(ROLE, TABLE, operation)
    SimpleTable(table, TABLE).delete(ROLE)
    append(other, 3)
    with pytest.raises(OperationReceiptError, match="fenced"):
        if kind == "no_op":
            writer.catalog.complete_no_op(ORG, name, TABLE, "old", operation, receipt["fingerprint"], result)
        else:
            writer.catalog.commit_leaf_and_bump_root(
                ORG, name, TABLE, {}, receipt["snapshot_path"], lock_token="old",
                receipt=(operation, receipt["fingerprint"], result))
    assert rows(name) == [3]


@pytest.mark.parametrize("case", ["response", "bootstrap", "competing", "lost_then_dropped"])
def test_a_first_commit_has_no_base_path_to_examine_after_a_lost_reply(writers, monkeypatch, case):
    name, table, writer, other = writers
    own = other.catalog
    if case in ("bootstrap", "competing"):
        append(writer, 1)
        SimpleTable(table, TABLE).delete(ROLE)
    original = writer.catalog.commit_leaf_and_bump_root
    attempts = []

    def interrupted(*args, **kwargs):
        if attempts:
            return original(*args, **kwargs)
        attempts.append(kwargs["over_nothing"])
        if case == "response":
            raise redis.ResponseError("first commit refused")
        if case == "bootstrap":
            SimpleTable(table, TABLE)
            return original(*args, **kwargs)
        if case == "lost_then_dropped":
            original(*args, **kwargs)
            assert own.get_own_leaf(ORG, name, TABLE)["path"] == args[4]
        assert own.give_up_simple_lock(ORG, name, TABLE, kwargs["lock_token"])
        if case == "lost_then_dropped":
            own.delete_super_table(ORG, name)
            SuperTable(name, ORG)
            assert table.storage.exists(args[4])
            if hasattr(RK, "retired_leaf"):
                assert own.r.pexpire(RK.retired_leaf(ORG, RK.meta_leaf(ORG, name, TABLE)), 0)
        append(other, 3)
        raise redis.ConnectionError("reply lost" if case == "lost_then_dropped" else "never sent")

    with monkeypatch.context() as faults:
        faults.setattr(DataWriter, "_COMMIT_PAUSES_S", (0, 0, 0))
        faults.setattr(writer.catalog, "commit_leaf_and_bump_root", interrupted)
        with pytest.raises(Exception) as failed:
            append(writer, 2)
    assert attempts == [True]
    expected = CommitOutcome.UNKNOWN if case == "lost_then_dropped" else CommitOutcome.NOT_PUBLISHED
    assert commit_outcome(failed.value) is expected
    if case in ("response", "bootstrap"):
        entry = own.get_own_leaf(ORG, name, TABLE)
        assert entry is None if case == "response" else entry["version"] == 0
        append(other, 3)
    assert rows(name) == [3]


@pytest.mark.parametrize("prepared", [False, True])
def test_first_write_and_drop_evidence_is_temporary(writers, monkeypatch, prepared):
    name, table, writer, other = writers
    own = other.catalog
    leaf = RK.meta_leaf(ORG, name, TABLE)
    pending = []
    original = writer.catalog.commit_leaf_and_bump_root

    def inspect(*args, **kwargs):
        if hasattr(RK, "unpublished_first_write"):
            key = RK.unpublished_first_write(ORG, leaf, kwargs["lock_token"])
            pending.append((key, own.r.pttl(key)))
        return original(*args, **kwargs)

    operation = writer.prepare_operation(ROLE, TABLE) if prepared else None
    with monkeypatch.context() as checks:
        checks.setattr(writer.catalog, "commit_leaf_and_bump_root", inspect)
        append(writer, 1, operation)
    assert len(pending) == 1 and 0 < pending[0][1] <= 300000
    assert not own.r.exists(pending[0][0])
    before = own.get_own_leaf(ORG, name, TABLE)
    append(other, 2)
    removed = own.get_own_leaf(ORG, name, TABLE)
    SimpleTable(table, TABLE).delete(ROLE)
    key = RK.retired_leaf(ORG, leaf)
    assert 0 < own.r.pttl(key) <= 300000
    assert own.dropped_at(ORG, name, TABLE, removed["path"])
    assert not own.dropped_at(ORG, name, TABLE, before["path"])
    own.r.pexpire(key, 0)
    assert not own.dropped_at(ORG, name, TABLE, removed["path"])


@pytest.mark.parametrize("prepared", [False, True])
@pytest.mark.parametrize("executed", [False, True])
def test_a_first_commit_whose_lake_and_receipt_were_removed(writers, monkeypatch, prepared, executed):
    name, table, writer, other = writers
    operation = writer.prepare_operation(ROLE, TABLE) if prepared else None
    own = other.catalog
    original = writer.catalog.commit_leaf_and_bump_root
    removed = []

    def interrupted(*args, **kwargs):
        if removed:
            return original(*args, **kwargs)
        if executed:
            original(*args, **kwargs)
        removed.append(own.get_own_leaf(ORG, name, TABLE))
        assert own.give_up_simple_lock(ORG, name, TABLE, kwargs["lock_token"])
        table.delete(ROLE)
        raise redis.ConnectionError("lost reply" if executed else "never sent")

    with monkeypatch.context() as faults:
        faults.setattr(DataWriter, "_COMMIT_PAUSES_S", (0, 0, 0))
        faults.setattr(writer.catalog, "commit_leaf_and_bump_root", interrupted)
        with pytest.raises(Exception) as failed:
            append(writer, 2, operation)
    assert len(removed) == 1 and (removed[0] is not None) is executed
    assert own.get_own_leaf(ORG, name, TABLE) is None
    assert commit_outcome(failed.value) is (CommitOutcome.UNKNOWN if executed else CommitOutcome.NOT_PUBLISHED)


@pytest.mark.parametrize("redeliver", [False, True])
def test_a_delayed_acquisition_cannot_restore_the_lock_after_a_drop(writers, monkeypatch, redeliver):
    name, table, writer, other = writers
    catalog = writer.catalog
    acquire = catalog._acquire_table_lock
    commit = catalog.commit_leaf_and_bump_root
    delayed, replies, late = [], [], []

    def lost(*args, **kwargs):
        if not delayed:
            delayed.append(lambda: acquire(*args, **kwargs))
            raise redis.TimeoutError("delayed acquisition")
        return acquire(*args, **kwargs)

    def interrupted(*args, **kwargs):
        if not replies:
            replies.append(commit(*args, **kwargs))
            other.catalog.give_up_simple_lock(ORG, name, TABLE, kwargs["lock_token"])
            SimpleTable(table, TABLE).delete(ROLE)
            delayed[0]()
            late.append(other.catalog.verify_simple_lock(ORG, name, TABLE, kwargs["lock_token"]))
        elif redeliver:
            return commit(*args, **kwargs)
        raise redis.ConnectionError("lost reply")

    with monkeypatch.context() as faults:
        faults.setattr(DataWriter, "_COMMIT_PAUSES_S", (0, 0, 0))
        faults.setattr(catalog, "_acquire_table_lock", lost)
        faults.setattr(catalog, "commit_leaf_and_bump_root", interrupted)
        with pytest.raises(Exception) as failed:
            append(writer, 2)
    assert len(replies) == 1 and replies[0][0] == 1
    assert commit_outcome(failed.value) is CommitOutcome.UNKNOWN
    assert late == [False]
    assert other.catalog.get_own_leaf(ORG, name, TABLE) is None
    lock = RK.lock_leaf(ORG, name, TABLE)
    assert 0 < other.catalog.r.pttl(lock) <= 30000


def test_a_definitive_first_commit_refusal_after_a_long_write(writers, monkeypatch):
    name, table, writer, other = writers
    expired = []

    def refused(*args, **kwargs):
        if hasattr(RK, "unpublished_first_write"):
            key = RK.unpublished_first_write(ORG, RK.meta_leaf(ORG, name, TABLE), kwargs["lock_token"])
            expired.append(other.catalog.r.pexpire(key, 0))
        raise redis.ResponseError("first commit refused")

    with monkeypatch.context() as faults:
        faults.setattr(writer.catalog, "commit_leaf_and_bump_root", refused)
        with pytest.raises(redis.ResponseError) as failed:
            append(writer, 1)
    assert commit_outcome(failed.value) is CommitOutcome.NOT_PUBLISHED
    assert not expired or expired == [True]
    assert other.catalog.get_own_leaf(ORG, name, TABLE) is None
    append(other, 3)
    assert rows(name) == [3]


@pytest.mark.parametrize("cause", [redis.ResponseError, redis.InvalidResponse])
def test_a_drop_can_remove_the_entry_before_it_removes_the_writers_lock(writers, monkeypatch, cause):
    lake, table, writer, other = writers
    catalog = other.catalog
    commit = writer.catalog.commit_leaf_and_bump_root
    deletion = uuid.uuid4().hex
    leaf = RK.meta_leaf(ORG, lake, TABLE)
    replies = []
    observed = []

    class Paused(Exception):
        pass

    def scan(**kwargs):
        if not kwargs["cursor"]:
            return 1, [leaf]
        raise Paused()

    def lost(*args, **kwargs):
        replies.append(commit(*args, **kwargs))
        catalog.begin_namespace_deletion(ORG, lake, deletion)
        with monkeypatch.context() as pause:
            pause.setattr(catalog.r, "scan", scan)
            with pytest.raises(Paused):
                catalog.delete_super_table(ORG, lake, deletion_token=deletion)
        observed.append((catalog.verify_simple_lock(ORG, lake, TABLE, kwargs["lock_token"]),
                         catalog.get_own_leaf(ORG, lake, TABLE),
                         bool(catalog.r.exists(RK.meta_namespace_deletion_intent(ORG, lake)))))
        raise cause("reply lost")

    try:
        monkeypatch.setattr(writer.catalog, "commit_leaf_and_bump_root", lost)
        with pytest.raises(Exception, match="Commit outcome unknown") as failure:
            append(writer, 1)
        assert replies == [(1, 1)]
        assert observed == [(True, None, True)]
        assert isinstance(failure.value.__cause__, cause)
        assert commit_outcome(failure.value) is CommitOutcome.UNKNOWN
    finally:
        if replies:
            catalog.delete_super_table(ORG, lake, deletion_token=deletion)


@pytest.mark.parametrize("cause", [RuntimeError, redis.ResponseError, redis.InvalidResponse])
def test_answering_from_the_committed_leaf_does_not_increment_the_root_twice(writers, monkeypatch, cause):
    lake, table, writer, other = writers
    append(writer, 1)
    before = other.catalog.get_root(ORG, lake)["version"]
    commit = writer.catalog.commit_leaf_and_bump_root
    replies = []

    def lost(*args, **kwargs):
        replies.append(commit(*args, **kwargs))
        raise cause("reply lost")

    monkeypatch.setattr(writer.catalog, "commit_leaf_and_bump_root", lost)
    append(writer, 2)
    assert replies == [(2, before + 1)]
    assert rows(lake) == [1, 2]
    assert other.catalog.get_root(ORG, lake)["version"] == before + 1


@pytest.mark.parametrize("existing", [False, True])
def test_an_unreadable_reply_does_not_rule_out_a_commit_before_release(writers, monkeypatch, existing):
    lake, table, writer, other = writers
    if existing:
        append(writer, 1)
    catalog = writer.catalog
    commit = catalog.commit_leaf_and_bump_root
    release = catalog._locker.release
    queued, delivered = [], []

    def interrupted(*args, **kwargs):
        queued.append((args, kwargs))
        raise redis.InvalidResponse("bad reply")

    def finish(*args, **kwargs):
        if queued:
            a, kw = queued.pop()
            delivered.append(commit(*a, **kw))
        return release(*args, **kwargs)

    monkeypatch.setattr(catalog, "commit_leaf_and_bump_root", interrupted)
    monkeypatch.setattr(catalog._locker, "release", finish)
    append(writer, 2)
    assert not queued and len(delivered) == 1
    assert rows(lake) == ([1, 2] if existing else [2])

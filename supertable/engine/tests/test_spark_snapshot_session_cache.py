"""Snapshot-session identity, view reuse, lifecycle, and idle-cache limits."""

import dataclasses
from importlib import import_module
from types import SimpleNamespace

import pyarrow as pa
import pytest

from supertable.config import settings as settings_module

spark = import_module("supertable.engine.spark_thrift")


def _settings(monkeypatch, **changes):
    monkeypatch.setattr(spark, "settings", dataclasses.replace(spark.settings, **changes))


def _limits(monkeypatch, versions, sessions):
    _settings(monkeypatch, SUPERTABLE_SPARK_SESSION_VERSIONS_MAX=versions,
              SUPERTABLE_SPARK_SESSION_CACHE_MAX=sessions)


def _reflection(version, parts, signature):
    file = (
        "http://minio/lake/org/sup/tables/events/data/file.parquet?"
        f"X-Amz-Signature={signature}"
    )
    vector = SimpleNamespace(
        cache_key="lake/org/sup/tables/events/tombstone/current",
        parts_key=tuple(parts), tombstone_path=list(parts),
    )
    return SimpleNamespace(
        reflection_bytes=1,
        supers=[SimpleNamespace(
            super_name="sup", simple_name="events", simple_version=version,
            files=[file],
        )],
        tombstone_views={"events": vector}, rbac_views={},
    )


def _parser():
    return SimpleNamespace(
        get_table_tuples=lambda: [SimpleNamespace(
            alias="events", super_name="sup", simple_name="events",
        )],
        original_query="SELECT id FROM events",
        executing_query=None,
        row_cap=None,
    )


def _cluster():
    return {"cluster_id": "one", "thrift_host": "spark", "thrift_port": 10000}


def _table_query():
    reflection = _reflection(3, ["part-1"], "one")
    reflection.rbac_views["events"] = SimpleNamespace(
        allowed_columns=["id"], where_clause="", excluded_columns=[],
    )
    return reflection, _parser()


@pytest.fixture(autouse=True)
def isolated_session_cache():
    """Keep pooled sessions local to each test, including on assertion failure."""
    with spark._SPARK_SESSIONS_LOCK:
        previous = spark._SPARK_SESSIONS
        spark._SPARK_SESSIONS = {}
    yield
    for sessions in list(spark._SPARK_SESSIONS.values()):
        for session in sessions:
            spark._close_spark_session(session)
    with spark._SPARK_SESSIONS_LOCK:
        spark._SPARK_SESSIONS.clear()
        spark._SPARK_SESSIONS = previous


def test_presignatures_do_not_change_snapshot_session_identity():
    first = spark._spark_session_key(_cluster(), "org", _reflection(3, ["part-1"], "one"), _parser())
    second = spark._spark_session_key(_cluster(), "org", _reflection(3, ["part-1"], "two"), _parser())
    assert first == second


def test_a_new_vector_part_changes_state_but_not_the_table_group():
    first = spark._spark_session_key(_cluster(), "org", _reflection(3, ["part-1"], "same"), _parser())
    second = spark._spark_session_key(_cluster(), "org", _reflection(3, ["part-1", "part-2"], "same"), _parser())
    assert first[0] != second[0]
    assert first[1] == second[1]


@pytest.mark.parametrize("dimension,same_group", [
    ("snapshot_version", True),
    ("snapshot_files", True),
    ("rbac_policy", False),
    ("cluster_config", False),
    ("organization", False),
    ("alias", False),
])
def test_every_security_and_snapshot_dimension_changes_session_identity(dimension, same_group):
    first_reflection = _reflection(3, ["part-1"], "same")
    second_reflection = _reflection(3, ["part-1"], "same")
    first_parser, second_parser = _parser(), _parser()
    first_cluster, second_cluster = _cluster(), _cluster()
    first_organization = second_organization = "org"

    if dimension == "snapshot_version":
        second_reflection.supers[0].simple_version += 1
    elif dimension == "snapshot_files":
        second_reflection.supers[0].files.append("s3://lake/org/sup/tables/events/data/other.parquet")
    elif dimension == "rbac_policy":
        first_reflection.rbac_views["events"] = SimpleNamespace(
            allowed_columns=["id"], where_clause="", excluded_columns=[],
        )
        second_reflection.rbac_views["events"] = SimpleNamespace(
            allowed_columns=["id", "value"], where_clause="", excluded_columns=[],
        )
    elif dimension == "cluster_config":
        second_cluster["thrift_port"] += 1
    elif dimension == "organization":
        second_organization = "other-org"
    elif dimension == "alias":
        second_parser.get_table_tuples = lambda: [SimpleNamespace(
            alias="other_events", super_name="sup", simple_name="events",
        )]

    first = spark._spark_session_key(first_cluster, first_organization, first_reflection, first_parser)
    second = spark._spark_session_key(second_cluster, second_organization, second_reflection, second_parser)
    assert first[0] != second[0]
    assert (first[1] == second[1]) is same_group


class _Closeable:
    def __init__(self):
        self.closed = False
        self._transport = None

    def close(self):
        self.closed = True


class _Connection(_Closeable):
    def __init__(self, cursor=None):
        super().__init__()
        self.cur = cursor or _Closeable()

    def cursor(self):
        return self.cur


def _session():
    return spark._SparkSession(_Connection(), _Closeable())


def test_only_five_idle_versions_of_one_table_are_retained(monkeypatch):
    _limits(monkeypatch, versions=5, sessions=64)
    sessions = [_session() for _ in range(9)]
    group = b"group-for-this-test"

    for version, session in enumerate(sessions):
        spark._offer_spark_session((f"state-{version}".encode(), group), session)

    keys = list(spark._SPARK_SESSIONS)
    assert len(keys) == 5
    assert {key[0] for key in keys} == {f"state-{version}".encode() for version in range(4, 9)}
    assert all(len(cached) == 1 for cached in spark._SPARK_SESSIONS.values())
    assert all(session.connection.closed and session.cursor.closed for session in sessions[:4])
    assert all(not session.connection.closed for session in sessions[4:])


@pytest.mark.parametrize("said, kept, cached", [
    ("", 1, False),         # as a compose file passes a variable on that is not set
    ("many", 1, False),
    ("-1", 0, False),
    ("1", 1, True),
])
def test_an_odd_limit_does_not_fail_the_end_of_a_read(monkeypatch, said, kept, cached):
    for name in ("SESSION_VERSIONS_MAX", "SESSION_CACHE_MAX", "CACHE_SNAPSHOTS"):
        monkeypatch.setenv(f"SUPERTABLE_SPARK_{name}", said)
    built = settings_module._build_settings()
    monkeypatch.setattr(spark, "settings", built)
    session = _session()

    spark._offer_spark_session((b"state", b"group"), session)

    assert len(spark._SPARK_SESSIONS) == kept and session.connection.closed is not bool(kept)
    assert built.SUPERTABLE_SPARK_CACHE_SNAPSHOTS is cached


def test_global_idle_cap_evicts_the_least_recently_used_session(monkeypatch):
    _limits(monkeypatch, versions=5, sessions=2)
    first, second, third = _session(), _session(), _session()
    first_key = (b"state-first", b"group-first")
    second_key = (b"state-second", b"group-second")
    third_key = (b"state-third", b"group-third")

    spark._offer_spark_session(first_key, first)
    first.last_used = 1
    spark._offer_spark_session(second_key, second)
    second.last_used = 2
    assert spark._take_spark_session(first_key) is first
    spark._offer_spark_session(first_key, first)  # Refresh first; second is now oldest.
    first.last_used = 3
    spark._offer_spark_session(third_key, third)

    assert set(spark._SPARK_SESSIONS) == {first_key, third_key}
    assert second.connection.closed and second.cursor.closed
    assert not first.connection.closed and not third.connection.closed


def test_checked_out_sessions_are_not_counted_or_evicted_as_idle(monkeypatch):
    _limits(monkeypatch, versions=5, sessions=1)
    active, first_idle, second_idle = _session(), _session(), _session()
    active_key = (b"active-state", b"active-group")
    first_key = (b"first-state", b"first-group")
    second_key = (b"second-state", b"second-group")

    spark._offer_spark_session(active_key, active)
    assert spark._take_spark_session(active_key) is active
    spark._offer_spark_session(first_key, first_idle)
    spark._offer_spark_session(second_key, second_idle)

    assert not active.connection.closed and not active.cursor.closed
    assert first_idle.connection.closed
    assert list(spark._SPARK_SESSIONS) == [second_key]

    spark._offer_spark_session(active_key, active)
    assert second_idle.connection.closed
    assert list(spark._SPARK_SESSIONS) == [active_key]


class _QueryCursor(_Closeable):
    """Small stateful DB-API cursor for the executor's complete view chain."""

    def __init__(self):
        super().__init__()
        self.executed = []
        self.description = [("id", "BIGINT_TYPE", None, None, None, None, True)]
        self._rows = []

    def execute(self, sql):
        self.executed.append(sql)
        if sql.startswith("DESCRIBE SELECT"):
            self._rows = [("id", "bigint", None)]
        elif sql.startswith("DESCRIBE "):
            self._rows = [
                ("id", "bigint", None),
                ("__rowid__", "bigint", None),
                ("__timestamp__", "bigint", None),
            ]
        elif sql.startswith("EXPLAIN "):
            self._rows = [("plan",)]
        elif sql.startswith("SELECT"):
            self._rows = [(1,)]

    def fetchall(self):
        rows, self._rows = self._rows, []
        return rows

    def fetchmany(self, size):
        rows, self._rows = self._rows[:size], self._rows[size:]
        return rows


class _QueryConnection(_Connection):
    def __init__(self):
        super().__init__(_QueryCursor())


def _pooled_executor(monkeypatch, connections):
    executor = spark.SparkThriftExecutor.__new__(spark.SparkThriftExecutor)
    executor.storage = None
    executor.organization = "org"
    executor.catalog = SimpleNamespace(select_spark_cluster=lambda *_args, **_kwargs: _cluster())
    remaining = iter(connections)
    monkeypatch.setattr(executor, "_get_connection", lambda _cluster: next(remaining))
    monkeypatch.setattr(spark, "_read_parquet_schema", lambda *_args, **_kwargs: pa.schema([
        pa.field("id", pa.int64()), pa.field("__rowid__", pa.int64()),
        pa.field("__timestamp__", pa.int64()),
    ]))
    monkeypatch.setattr(spark, "_spark_description", lambda cursor, _connection: cursor.description)
    _settings(monkeypatch, SUPERTABLE_SPARK_CACHE_SNAPSHOTS=False)
    return executor


def _execute(executor, stream_batch_rows=0):
    reflection, parser = _table_query()
    return executor.execute(
        reflection=reflection, parser=parser, query_manager=None,
        timer_capture=lambda _event: None, force=True,
        stream_batch_rows=stream_batch_rows,
    )


def test_same_snapshot_reuses_the_complete_base_tombstone_and_rbac_view_chain(monkeypatch):
    connection = _QueryConnection()
    executor = _pooled_executor(monkeypatch, [connection])

    first = _execute(executor)
    assert first.rows() == [(1,)]
    cursor = connection.cur
    creates = [sql for sql in cursor.executed if sql.startswith("CREATE OR REPLACE TEMPORARY VIEW")]
    describes = [sql for sql in cursor.executed if sql.startswith("DESCRIBE ")]
    # Base, tombstone, and RBAC views; the first two over the files of the
    # table and of the vector (its one part, projected to one name).
    assert [sql.split(" VIEW ")[1].split("_")[0] for sql in creates] == ["spark", "spark", "tomb", "tomb", "tomb", "rbac"]
    assert sum(" USING parquet " in sql for sql in creates) == 2
    assert any("LEFT ANTI JOIN" in sql for sql in creates)
    assert any(" VIEW rbac_" in sql for sql in creates)
    assert len(describes) == 2  # Tombstone projection and result-schema analysis.
    create_count = len(creates)
    table_describe_count = len([sql for sql in describes if not sql.startswith("DESCRIBE SELECT")])
    query_describe_count = len([sql for sql in describes if sql.startswith("DESCRIBE SELECT")])
    assert table_describe_count == 1 and query_describe_count == 1

    second = _execute(executor)

    assert second.rows() == [(1,)]
    assert len([sql for sql in cursor.executed if sql.startswith("CREATE OR REPLACE TEMPORARY VIEW")]) == create_count
    current = cursor.executed
    assert len([sql for sql in current if sql.startswith("DESCRIBE ") and not sql.startswith("DESCRIBE SELECT")]) == table_describe_count
    assert len([sql for sql in current if sql.startswith("DESCRIBE SELECT")]) == query_describe_count + 1
    assert len(spark._SPARK_SESSIONS) == 1
    cached = next(iter(spark._SPARK_SESSIONS.values()))[0]
    assert cached.connection is connection and cached.cursor is cursor
    assert not connection.closed and not cursor.closed


@pytest.mark.parametrize("on", [False, True])
def test_spark_keeps_the_rows_of_a_snapshot_when_told_to(monkeypatch, on):
    connection = _QueryConnection()
    executor = _pooled_executor(monkeypatch, [connection])
    _settings(monkeypatch, SUPERTABLE_SPARK_CACHE_SNAPSHOTS=on)
    _execute(executor), _execute(executor)
    assert len([sql for sql in connection.cur.executed if sql.startswith("CACHE TABLE ")]) == int(on)


def test_streaming_returns_a_session_only_on_close_and_closes_it_on_cancel(monkeypatch):
    connection = _QueryConnection()
    executor = _pooled_executor(monkeypatch, [connection])

    first = _execute(executor, stream_batch_rows=1)
    assert isinstance(first, spark.SparkStreamHandle)
    assert spark._SPARK_SESSIONS == {}
    assert not connection.closed and not connection.cur.closed

    first.close()
    assert len(spark._SPARK_SESSIONS) == 1
    assert not connection.closed and not connection.cur.closed

    second = _execute(executor, stream_batch_rows=1)
    assert isinstance(second, spark.SparkStreamHandle)
    assert second._con is connection
    assert spark._SPARK_SESSIONS == {}

    second.cancel()
    second.close()
    assert spark._SPARK_SESSIONS == {}
    assert connection.closed and connection.cur.closed


def test_a_failed_query_is_closed_and_never_returned_to_the_pool(monkeypatch):
    broken, replacement = _QueryConnection(), _QueryConnection()
    executor = _pooled_executor(monkeypatch, [broken, replacement])
    original_execute = broken.cur.execute

    def fail_user_query(sql):
        if sql.startswith("SELECT"):
            raise RuntimeError("query failed")
        original_execute(sql)

    broken.cur.execute = fail_user_query
    with pytest.raises(RuntimeError, match="query failed"):
        _execute(executor)

    assert spark._SPARK_SESSIONS == {}
    assert broken.closed and broken.cur.closed

    result = _execute(executor)
    assert result.rows() == [(1,)]
    assert len(spark._SPARK_SESSIONS) == 1
    cached = next(iter(spark._SPARK_SESSIONS.values()))[0]
    assert cached.connection is replacement
    assert not replacement.closed and not replacement.cur.closed


def test_a_stream_whose_fetch_failed_does_not_return_its_session(monkeypatch):
    connection = _QueryConnection()
    handle = _execute(_pooled_executor(monkeypatch, [connection]), stream_batch_rows=1)

    def lost(_size):
        raise EOFError("TSocket read 0 bytes")

    connection.cur.fetchmany = lost
    with pytest.raises(EOFError):
        list(handle.batches())
    assert spark._SPARK_SESSIONS == {}
    assert connection.closed and connection.cur.closed

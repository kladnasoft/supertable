"""No read waits for ever for a Spark server, and none waits for another read's.

R-07: PyHive's socket had no limit, and its handshake waited for ever on a
server that accepts a connection and does not answer; under AUTO that was the
probe in front of every read.  R-08: closing a session is a call to its
server, and it was made under the lock every Spark read of the process takes.
"""

import dataclasses
import socket
import threading
import time
from types import SimpleNamespace

import pytest

from supertable.data_classes import Reflection, SuperSnapshot
from supertable.engine import spark_thrift as spark
from supertable.utils.sql_parser import SQLParser

WAIT = 10       # seconds; far more than any limit set here


def _in_a_thread(call):
    """What *call* returned or raised, or None if it still runs after WAIT."""
    outcome = []

    def run():
        try:
            outcome.append(call())
        except Exception as error:
            outcome.append(error)

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    thread.join(WAIT)
    return outcome[0] if outcome else None


@pytest.fixture
def silent_server():
    """Accepts, and never says a word."""
    listener = socket.create_server(("127.0.0.1", 0))
    accepted = []

    def accept():
        while True:
            try:
                accepted.append(listener.accept()[0])
            except OSError:
                return

    thread = threading.Thread(target=accept, daemon=True)
    thread.start()
    yield SimpleNamespace(port=listener.getsockname()[1], accepted=accepted)
    listener.shutdown(socket.SHUT_RDWR)
    listener.close()
    for connection in accepted:
        connection.close()          # frees a client that still waits
    thread.join(WAIT)


def _executor(port, **options):
    executor = spark.SparkThriftExecutor.__new__(spark.SparkThriftExecutor)
    executor.storage, executor.organization = None, "org"
    executor.catalog = SimpleNamespace(select_spark_cluster=lambda *_args, **_kwargs: {
        "cluster_id": "silent", "thrift_host": "127.0.0.1", "thrift_port": port, **options})
    return executor


@pytest.fixture(autouse=True)
def short_limits(monkeypatch):
    limits = {"SUPERTABLE_SPARK_CONNECT_TIMEOUT": 1, "SUPERTABLE_SPARK_PROBE_TIMEOUT": 1}
    known = {field.name for field in dataclasses.fields(spark.settings)}
    monkeypatch.setattr(spark, "settings", dataclasses.replace(
        spark.settings, **{name: value for name, value in limits.items() if name in known}))
    monkeypatch.setattr(spark, "_SPARK_SESSIONS", {})
    monkeypatch.setattr(spark, "_FAILED_PROBES", {}, raising=False)


# PLAIN is what NONE and LDAP speak; NOSASL sends its first call at once.
@pytest.mark.parametrize("options", [{}, {"auth": "NOSASL"}, {"auth": "LDAP", "username": "u", "password": "p"}])
def test_a_server_that_does_not_answer_is_given_up(silent_server, options):
    pytest.importorskip("pyhive.hive")
    executor = _executor(silent_server.port, **options)
    outcome = _in_a_thread(lambda: executor._get_connection(executor.catalog.select_spark_cluster()))
    assert isinstance(outcome, Exception), "still waiting"
    assert silent_server.accepted


def test_a_session_that_opened_after_the_query_s_time_is_not_used(monkeypatch):
    """The watchdog had nothing to shut down yet, and does not come again."""
    monkeypatch.setattr(spark, "_spark_timeout_seconds", lambda: 0.2)
    released, sent = threading.Event(), []
    cursor = SimpleNamespace(execute=lambda sql: (sent.append(sql), released.wait(2 * WAIT)), close=lambda: None)

    def opens_late(_cluster):
        time.sleep(0.6)
        return SimpleNamespace(cursor=lambda: cursor, close=lambda: None)

    executor = _executor(1)
    monkeypatch.setattr(executor, "_get_connection", opens_late, raising=False)
    reflection = SimpleNamespace(reflection_bytes=1, supers=[], rbac_views={}, tombstone_views={})
    parser = SimpleNamespace(get_table_tuples=lambda: [], original_query="SELECT 1", executing_query=None, row_cap=None)
    try:
        outcome = _in_a_thread(lambda: executor.execute(reflection, parser, None, lambda _event: None))
        assert isinstance(outcome, spark.SparkQueryStopped), "still waiting"
        assert sent == []
    finally:
        released.set()


def test_clearing_up_after_a_failed_read_waits_for_no_dead_server(monkeypatch):
    """The watchdog is off by then: the call that drops the views of the first
    table had no limit when the second table's failed."""
    limits, when_dropped = [], []
    socket_ = SimpleNamespace(handle=None, close=lambda: None, setTimeout=lambda ms: limits.append(ms))
    cursor = SimpleNamespace(close=lambda: None, execute=lambda sql: sql.startswith("DROP") and when_dropped.append(
        limits[-1] if limits else None))
    executor = _executor(1)
    monkeypatch.setattr(executor, "_get_connection", lambda _cluster: SimpleNamespace(
        cursor=lambda: cursor, close=lambda: None, _transport=SimpleNamespace(_trans=socket_)), raising=False)
    monkeypatch.setattr(spark, "_read_footers", lambda *_args: None, raising=False)
    monkeypatch.setattr(spark.proven, "relation_of_files", lambda _schemas: {"id": spark.proven.INT64})

    def create(_cursor, _name, files, **_kwargs):
        if files == ["/u.parquet"]:
            raise RuntimeError("a file is gone")
        return []

    monkeypatch.setattr(spark, "_spark_create_parquet_view", create)
    reflection = Reflection("LOCAL", 1, 2, [
        SuperSnapshot("lake", name, 1, files=[f"/{name}.parquet"], columns={"id"}) for name in ("t", "u")])
    with pytest.raises(RuntimeError, match="a file is gone"):
        executor.execute(reflection, SQLParser("lake", "SELECT t.id FROM t JOIN u ON t.id = u.id", "duckdb"),
                         None, lambda _event: None)
    assert when_dropped == [1000]


def test_auto_finds_it_unavailable_and_does_not_ask_again_at_once(silent_server):
    pytest.importorskip("pyhive.hive")
    executor = _executor(silent_server.port)
    assert _in_a_thread(executor.thrift_available) is False
    assert _in_a_thread(executor.thrift_available) is False
    assert len(silent_server.accepted) == 1


# ------------------------------------------------------- the kept sessions ---

class _Peer:
    """The cursor and the connection of a session."""

    def __init__(self, answers, close_returns):
        self.answers = answers
        self.close_returns = close_returns
        self.closed = threading.Event()
        self.calls = []

    def execute(self, sql):
        self.calls.append(sql)
        if not self.answers:
            raise TimeoutError("timed out")

    def close(self):
        self.closed.set()
        if self.close_returns is not None:
            self.close_returns.wait(2 * WAIT)


def _session(answers=True, close_returns=None):
    peer = _Peer(answers, close_returns)
    return spark._SparkSession(SimpleNamespace(cursor=lambda: peer, close=peer.close), peer)


def test_closing_an_evicted_session_holds_up_no_other_read(monkeypatch):
    monkeypatch.setattr(spark, "settings", dataclasses.replace(spark.settings, SUPERTABLE_SPARK_SESSION_CACHE_MAX=1))
    returns = threading.Event()
    dead, kept, other = _session(close_returns=returns), _session(), _session()
    spark._offer_spark_session((b"dead", b"g1"), dead)
    dead.last_used = 0
    offering = threading.Thread(
        target=spark._offer_spark_session, args=((b"kept", b"g2"), kept), daemon=True)
    offering.start()
    try:
        assert dead.cursor.closed.wait(WAIT)            # its server is being waited for
        assert _in_a_thread(lambda: spark._take_spark_session((b"kept", b"g2"))) is kept
        assert _in_a_thread(lambda: spark._offer_spark_session((b"other", b"g3"), other) or "done") == "done"
    finally:
        returns.set()
        offering.join(WAIT)


def test_a_kept_session_that_no_longer_answers_is_not_used_nor_its_like():
    key = (b"state", b"group")
    sessions = [_session(answers=False) for _ in range(3)]
    for session in sessions:
        spark._offer_spark_session(key, session)
    assert spark._take_live_spark_session(key) is None
    assert spark._SPARK_SESSIONS == {}
    assert all(session.cursor.closed.is_set() for session in sessions)
    assert sum(len(session.cursor.calls) for session in sessions) == 1       # one was asked for all


def test_a_kept_session_that_answers_is_used():
    key, session = (b"state", b"group"), _session()
    spark._offer_spark_session(key, session)
    assert spark._take_live_spark_session(key) is session
    assert len(session.cursor.calls) == 1 and session.cursor.calls[0].startswith("SET ")


def test_a_session_left_unused_is_closed_by_the_next_read():
    """A firewall forgets a silent connection without telling either end."""
    old, new = _session(), _session()
    spark._offer_spark_session((b"old", b"g1"), old)
    old.kept_since = time.monotonic() - spark.settings.SUPERTABLE_SPARK_SESSION_IDLE_SEC - 1
    spark._offer_spark_session((b"new", b"g2"), new)
    assert old.cursor.closed.is_set() and not new.cursor.closed.is_set()
    assert set(spark._SPARK_SESSIONS) == {(b"new", b"g2")}


def test_no_session_is_kept_where_that_is_asked_for(monkeypatch):
    monkeypatch.setattr(spark, "settings", dataclasses.replace(spark.settings, SUPERTABLE_SPARK_SESSION_IDLE_SEC=0))
    session = _session()
    spark._offer_spark_session((b"s", b"g"), session)
    assert session.cursor.closed.is_set() and spark._SPARK_SESSIONS == {}

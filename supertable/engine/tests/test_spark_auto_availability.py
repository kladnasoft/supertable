"""AUTO must probe Spark Thrift and use DuckDB whenever it is unavailable."""

from importlib import import_module
from types import SimpleNamespace

import pytest

executor_module = import_module("supertable.engine.executor")
spark_module = import_module("supertable.engine.spark_thrift")
Engine = executor_module.Engine


class _Spark:
    def __init__(self, answer=True, error=None):
        self.answer = answer
        self.error = error
        self.calls = []

    def thrift_available(self, job_bytes):
        self.calls.append(job_bytes)
        if self.error:
            raise self.error
        return self.answer


def _reflection():
    return SimpleNamespace(
        reflection_bytes=123, supers=[], rbac_views={}, tombstone_views={},
    )


def _parser():
    return SimpleNamespace(get_table_tuples=lambda: [])


def _executor(monkeypatch, spark):
    executor = executor_module.Executor.__new__(executor_module.Executor)
    executor.organization = "org"
    executor.storage = None
    executor.spark_exec = spark
    executor._catalog = None
    monkeypatch.setattr(executor, "_auto_pick", lambda *_args: Engine.SPARK_SQL)
    monkeypatch.setattr(
        "supertable.engine.spark_fallback.spark_fallback_required", lambda *_args: False,
    )
    monkeypatch.setattr(
        "supertable.engine.float_scan.tables_needing_float_materialization", lambda *_args: False,
    )
    return executor


@pytest.mark.parametrize("answer,error,expected", [
    (True, None, Engine.SPARK_SQL),
    (False, None, Engine.DUCKDB),
    (False, RuntimeError("connection refused"), Engine.DUCKDB),
])
def test_auto_uses_spark_only_after_a_successful_thrift_probe(monkeypatch, answer, error, expected):
    spark = _Spark(answer=answer, error=error)
    executor = _executor(monkeypatch, spark)
    chosen = executor._choose_engine(Engine.AUTO, _reflection(), None, _parser())
    assert chosen is expected
    assert spark.calls == [123]


def test_forced_spark_does_not_silently_fall_back_or_probe(monkeypatch):
    spark = _Spark(answer=False)
    executor = _executor(monkeypatch, spark)
    chosen = executor._choose_engine(Engine.SPARK_SQL, _reflection(), None, _parser())
    assert chosen is Engine.SPARK_SQL
    assert spark.calls == []


class _Socket:
    def __init__(self):
        self.closed = False

    def close(self):
        self.closed = True


class _Cursor:
    def __init__(self, fail=None):
        self.fail = fail
        self.closed = False

    def execute(self, sql):
        if self.fail == "execute":
            raise RuntimeError("connection refused")
        assert sql == "SELECT 1"

    def fetchall(self):
        if self.fail == "fetch":
            raise RuntimeError("response failed")
        return [(1,)]

    def close(self):
        self.closed = True
        if self.fail == "close":
            raise RuntimeError("cursor close failed")


class _Connection:
    def __init__(self, fail=None):
        self.fail = fail
        self.cur = _Cursor(fail)
        self.closed = False
        self.socket = _Socket()
        self._transport = SimpleNamespace(_trans=self.socket)

    def cursor(self):
        if self.fail == "cursor":
            raise RuntimeError("cursor creation failed")
        return self.cur

    def close(self):
        self.closed = True
        if self.fail == "connection_close":
            raise RuntimeError("connection close failed")


def _raise(*_args, **_kwargs):
    raise RuntimeError("connection refused")


@pytest.mark.parametrize("fail", [
    None, "select", "connect", "cursor", "execute", "fetch", "close", "connection_close",
])
def test_thrift_probe_handles_every_failure_and_closes_acquired_resources(monkeypatch, fail):
    executor = spark_module.SparkThriftExecutor.__new__(spark_module.SparkThriftExecutor)
    executor.organization = "org"
    executor.catalog = SimpleNamespace(
        select_spark_cluster=lambda *_args, **_kwargs: {
            "cluster_id": "test", "thrift_host": "spark.invalid", "thrift_port": 10000,
        }
    )
    connection = _Connection(fail)
    if fail == "select":
        monkeypatch.setattr(executor, "_select_cluster", _raise)
    if fail == "connect":
        monkeypatch.setattr(executor, "_get_connection", _raise)
    else:
        monkeypatch.setattr(executor, "_get_connection", lambda _cluster: connection)

    # Cleanup errors are swallowed after a successful round trip; operational
    # selection/connection/cursor/execute/fetch failures mean unavailable.
    assert executor.thrift_available() is (fail in (None, "close", "connection_close"))

    if fail not in ("select", "connect"):
        assert connection.closed
        assert connection.socket.closed
    if fail in (None, "execute", "fetch", "close", "connection_close"):
        assert connection.cur.closed

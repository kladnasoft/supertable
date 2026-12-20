"""KIMI-03: Spark timestamp adaptation never silently serves BIGINT instants."""

from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from supertable.data_classes import Reflection, SuperSnapshot
from supertable.engine import spark_thrift as spark
from supertable.utils.sql_parser import SQLParser


def test_missing_footer_and_unknown_units_are_errors(tmp_path, monkeypatch):
    with pytest.raises(RuntimeError):
        spark._read_parquet_schema(None, str(tmp_path / "missing.parquet"))

    monkeypatch.setattr(spark, "_read_parquet_schema", lambda *_args: None)
    with pytest.raises(RuntimeError, match="footer"):
        spark._parquet_timestamp_units(None, "unused")


def test_no_footer_metadata_no_longer_casts_only_the_system_column():
    with pytest.raises(RuntimeError, match="timestamp metadata"):
        spark._build_tscast_select([("__timestamp__", "bigint")], None)


def _executor(cursor):
    connection = MagicMock()
    connection.cursor.return_value = cursor
    executor = spark.SparkThriftExecutor.__new__(spark.SparkThriftExecutor)
    executor.storage = None
    executor.organization = "org"
    executor.catalog = SimpleNamespace(select_spark_cluster=lambda *_args, **_kwargs: {
        "cluster_id": "test", "thrift_host": "127.0.0.1", "thrift_port": 10000,
    })
    executor._get_connection = lambda _cluster: connection
    return executor


def _reflection(files=()):
    return Reflection("LOCAL", 1, 1, [SuperSnapshot(
        "lake", "t", 1, files=list(files), columns={"event_ts"}, unsafe_float_columns=(),
    )])


def test_required_timestamp_set_failure_stops_before_explain_or_user_sql():
    cursor = MagicMock()
    def execute(sql):
        if "nanosAsLong" in sql:
            raise RuntimeError("SET refused")
    cursor.execute.side_effect = execute

    with pytest.raises(RuntimeError, match="nanosAsLong"):
        _executor(cursor).execute(
            _reflection(), SQLParser("lake", "SELECT 1 FROM t", "duckdb"), None, lambda _event: None,
        )
    statements = [call.args[0] for call in cursor.execute.call_args_list]
    assert not any(sql.startswith(("EXPLAIN", "SELECT")) for sql in statements)


def test_every_file_footer_is_required_before_user_sql(monkeypatch):
    cursor = MagicMock()
    cursor.fetchall.return_value = [("event_ts", "bigint"), ("__timestamp__", "bigint")]
    calls = []

    def units(_storage, path):
        calls.append(path)
        if path == "/two.parquet":
            raise RuntimeError("second footer unreadable")
        return {"event_ts": "ns"}
    monkeypatch.setattr(spark, "_parquet_timestamp_units", units)
    parser = SQLParser("lake", "SELECT event_ts FROM t", "duckdb")

    with pytest.raises(RuntimeError, match="second footer unreadable"):
        _executor(cursor).execute(
            _reflection(["/one.parquet", "/two.parquet"]), parser, None, lambda _event: None,
        )
    assert calls == ["/one.parquet", "/two.parquet"]
    statements = [call.args[0] for call in cursor.execute.call_args_list]
    assert not any(sql.startswith(("EXPLAIN", "SELECT event_ts")) for sql in statements)


def test_conflicting_physical_timestamp_units_require_duckdb(monkeypatch):
    cursor = MagicMock()
    cursor.fetchall.return_value = [("event_ts", "bigint"), ("__timestamp__", "bigint")]

    def units(_storage, path):
        return {"event_ts": "ns" if path == "/one.parquet" else "us"}
    monkeypatch.setattr(spark, "_parquet_timestamp_units", units)
    parser = SQLParser("lake", "SELECT event_ts FROM t", "duckdb")

    with pytest.raises(RuntimeError, match="different physical.*use DuckDB"):
        _executor(cursor).execute(
            _reflection(["/one.parquet", "/two.parquet"]), parser, None, lambda _event: None,
        )

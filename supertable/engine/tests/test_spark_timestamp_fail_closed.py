"""Spark timestamp adaptation never silently serves BIGINT instants."""

from types import SimpleNamespace
from unittest.mock import MagicMock

import pyarrow as pa
import pytest

from supertable.data_classes import Reflection, SuperSnapshot
from supertable.engine import spark_thrift as spark
from supertable.utils.sql_parser import SQLParser


def test_missing_footer_returns_none_and_unknown_units_are_refused(tmp_path, monkeypatch):
    assert spark._read_parquet_schema(None, str(tmp_path / "missing.parquet")) is None

    monkeypatch.setattr(spark, "_read_parquet_schema", lambda *_args: None)
    with pytest.raises(RuntimeError, match="footer"):
        spark._parquet_timestamp_units(None, "unused")


def test_no_footer_metadata_no_longer_casts_only_the_system_column():
    with pytest.raises(ValueError, match="footer timestamp units are unavailable"):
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
    calls = []

    def footer(_storage, path):
        calls.append(path)
        if path == "/two.parquet":
            raise RuntimeError("second footer unreadable")
        return pa.schema([pa.field("event_ts", pa.timestamp("ns"))])

    monkeypatch.setattr(spark, "_read_parquet_schema", footer)
    parser = SQLParser("lake", "SELECT event_ts FROM t", "duckdb")

    with pytest.raises(RuntimeError, match="Parquet footer.*two.parquet"):
        _executor(cursor).execute(
            _reflection(["/one.parquet", "/two.parquet"]), parser, None, lambda _event: None,
        )
    assert calls == ["/one.parquet", "/two.parquet"]
    statements = [call.args[0] for call in cursor.execute.call_args_list]
    assert not any(sql.startswith(("EXPLAIN", "SELECT event_ts")) for sql in statements)


def test_mixed_physical_timestamp_units_are_projected_per_file(monkeypatch):
    schemas = {
        "/one.parquet": pa.schema([pa.field("event_ts", pa.timestamp("ns"))]),
        "/two.parquet": pa.schema([pa.field("event_ts", pa.timestamp("us"))]),
    }
    monkeypatch.setattr(spark, "_read_parquet_schema", lambda _storage, path: schemas[path])
    cursor = MagicMock()

    spark._spark_create_parquet_view(cursor, "tbl", ["/one.parquet", "/two.parquet"])

    statements = [call.args[0] for call in cursor.execute.call_args_list]
    assert "tbl_f0 (`event_ts` BIGINT) USING parquet OPTIONS (path '/one.parquet')" in statements[0]
    assert "tbl_f1 (`event_ts` TIMESTAMP) USING parquet OPTIONS (path '/two.parquet')" in statements[1]
    # A value with nanoseconds to lose stops the read, others are exact.
    assert "timestamp_micros(IF(`event_ts` % 1000 <> 0, raise_error(" in statements[2]
    assert "`event_ts` DIV 1000)) AS `event_ts` FROM tbl_f0" in statements[2]
    assert "SELECT `event_ts` FROM tbl_f1" in statements[2]


def test_the_session_is_in_utc_before_anything_is_read(monkeypatch):
    """D-11, D-19: the server's own zone decided what a timestamp showed and
    which day it fell on, while files are ruled out by bounds in UTC."""
    monkeypatch.setattr(spark, "_read_parquet_schema", lambda *_args: pa.schema([("event_ts", pa.timestamp("us"))]))
    cursor = MagicMock()
    with pytest.raises(Exception):          # the mock describes no result
        _executor(cursor).execute(
            _reflection(["/one.parquet"]), SQLParser("lake", "SELECT event_ts FROM t", "duckdb"), None,
            lambda _event: None,
        )
    statements = [call.args[0] for call in cursor.execute.call_args_list]
    first_view = next(i for i, sql in enumerate(statements) if sql.startswith("CREATE"))
    settled = statements[:first_view]
    assert "SET spark.sql.session.timeZone=UTC" in settled
    assert all(sql.startswith("SET ") for sql in settled)
    # Nothing in the text of a query stands for a setting, which may hold a key.
    assert settled[0] == "SET spark.sql.variable.substitute=false"


def test_a_server_that_refuses_utc_is_not_read_from():
    cursor = MagicMock()

    def execute(sql):
        if "session.timeZone" in sql:
            raise RuntimeError("SET refused")
    cursor.execute.side_effect = execute

    with pytest.raises(RuntimeError, match="spark.sql.session.timeZone could not be applied"):
        _executor(cursor).execute(
            _reflection(), SQLParser("lake", "SELECT 1 AS v FROM t", "duckdb"), None, lambda _event: None,
        )
    assert all(call.args[0].startswith("SET ") for call in cursor.execute.call_args_list)

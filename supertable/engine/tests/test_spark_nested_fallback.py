"""KIMI-02: Spark must never impersonate nested values as plain strings."""

from types import SimpleNamespace
from unittest.mock import MagicMock

import polars as pl
import pytest

from supertable.data_classes import Reflection, SuperSnapshot
from supertable.engine import spark_thrift as spark
from supertable.engine.engine_enum import Engine
from supertable.engine.executor import Executor
from supertable.utils.sql_parser import SQLParser


def _reflection(column_types=None):
    snapshots = []
    if column_types is not None:
        snapshots.append(SuperSnapshot(
            "lake", "t", 1, files=["f.parquet"],
            column_types=column_types, unsafe_float_columns=(),
        ))
    return Reflection("LOCAL", 1, 1, snapshots)


@pytest.mark.parametrize("wire_type", ["ARRAY_TYPE", "MAP_TYPE", "STRUCT_TYPE", "INTERVAL_TYPE"])
def test_unsupported_spark_wire_types_fail_instead_of_becoming_strings(wire_type):
    with pytest.raises(RuntimeError, match="cannot preserve"):
        spark._spark_arrow_schema([("value", wire_type, None, None, None, None, None)])


@pytest.mark.parametrize("requested", [Engine.SPARK_SQL, Engine.AUTO])
def test_declared_nested_relations_route_to_duckdb_before_execution(requested):
    executor = Executor.__new__(Executor)
    executor._auto_pick = lambda *_args: Engine.SPARK_SQL
    parser = SQLParser("lake", "SELECT nested FROM t", "duckdb")
    chosen = executor._choose_engine(
        requested, _reflection({"nested": "List(Int64)"}), MagicMock(), parser,
    )
    assert chosen is Engine.DUCKDB


def test_computed_nested_results_route_to_duckdb_even_without_a_table():
    executor = Executor.__new__(Executor)
    parser = SQLParser("lake", "SELECT [1, 2] AS nested FROM t", "duckdb")
    chosen = executor._choose_engine(
        Engine.SPARK_SQL, _reflection(), MagicMock(), parser,
    )
    assert chosen is Engine.DUCKDB


def _late_fallback_executor(monkeypatch):
    executor = Executor.__new__(Executor)
    executor.organization = "org"
    executor._catalog = False
    monkeypatch.setattr(
        "supertable.engine.executor.resolve_engine_configs",
        lambda *_args: {"lite": MagicMock(), "pro": MagicMock()},
    )
    return executor


def test_buffered_read_retries_an_unknown_spark_result_on_duckdb(monkeypatch):
    executor = _late_fallback_executor(monkeypatch)
    unsupported = getattr(spark, "UnsupportedSparkResultType", RuntimeError)

    class Spark:
        def execute(self, **_kwargs):
            raise unsupported("cannot preserve nested result")

    executor._get_spark = lambda: Spark()
    executor.duck_exec = SimpleNamespace(stream=lambda **_kwargs: "duck-stream")
    monkeypatch.setattr("supertable.engine.executor.materialize", lambda handle: pl.DataFrame({"x": [1]}))
    plan_stats = SimpleNamespace(add_stat=lambda _stat: None)

    frame, used = executor.execute(
        Engine.SPARK_SQL, _reflection(), SQLParser("lake", "SELECT 1 FROM t", "duckdb"),
        None, MagicMock(), plan_stats, "",
    )
    assert used == "duckdb"
    assert frame.rows() == [(1,)]


def test_streamed_read_retries_and_reports_duckdb(monkeypatch):
    executor = _late_fallback_executor(monkeypatch)
    unsupported = getattr(spark, "UnsupportedSparkResultType", RuntimeError)

    class Spark:
        def execute(self, **_kwargs):
            raise unsupported("cannot preserve nested result")

    executor._get_spark = lambda: Spark()
    executor.duck_exec = SimpleNamespace(stream=lambda **_kwargs: "duck-stream")
    stats = []
    handle = executor.stream(
        _reflection(), SQLParser("lake", "SELECT 1 FROM t", "duckdb"), None, MagicMock(), "",
        engine=Engine.SPARK_SQL, plan_stats=SimpleNamespace(add_stat=stats.append),
    )
    assert handle == "duck-stream"
    assert stats == [{"ENGINE": "duckdb"}]


def test_thrift_array_entry_metadata_is_not_left_as_string():
    ttypes = pytest.importorskip("TCLIService.ttypes")
    entry = SimpleNamespace(primitiveEntry=None, arrayEntry=object(), mapEntry=None, structEntry=None)
    reply = SimpleNamespace(
        status=SimpleNamespace(statusCode=ttypes.TStatusCode.SUCCESS_STATUS),
        schema=SimpleNamespace(columns=[SimpleNamespace(
            typeDesc=SimpleNamespace(types=[entry]),
        )]),
    )
    connection = SimpleNamespace(client=SimpleNamespace(GetResultSetMetadata=lambda _req: reply))
    cursor = SimpleNamespace(
        description=[("nested", "STRING_TYPE", None, None, None, None, None)],
        _operationHandle=object(),
    )
    description = spark._spark_description(cursor, connection)
    assert description[0][1] == "ARRAY_TYPE"
    with pytest.raises(RuntimeError, match="cannot preserve"):
        spark._spark_arrow_schema(description)


@pytest.mark.parametrize("described, exact", [
    ("array<int>", True), ("struct<a:int,b:decimal(10,2)>", True), ("map<int,double>", True),
    ("array<string>", False), ("map<int,string>", False), ("struct<a:array<string>>", False),
    ("struct<a:int,b:string>", False), ("array<binary>", False),
])
def test_text_inside_a_nested_result_is_left_to_duckdb(described, exact):
    """D-36: Spark's server writes it as ``["a","b"]`` and escapes nothing, so a
    quote or a comma in the text came back as other text or another element."""
    wire = {"a": "ARRAY_TYPE", "m": "MAP_TYPE", "s": "STRUCT_TYPE"}[described[0]]
    schema = spark._spark_arrow_schema(
        [("value", wire, None, None, None, None, None)], described_rows=[("value", described, None)])
    if exact:
        spark._refuse_text_inside(schema)
    else:
        with pytest.raises(spark.UnsupportedSparkResultType, match="'value' exactly: it holds text"):
            spark._refuse_text_inside(schema)

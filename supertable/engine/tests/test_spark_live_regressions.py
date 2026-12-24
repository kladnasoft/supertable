from __future__ import annotations

import dataclasses
import datetime
import os
from decimal import Decimal
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from supertable.data_classes import Reflection, SuperSnapshot
from supertable.engine import spark_thrift as spark
from supertable.utils.sql_parser import SQLParser


LIVE_HOST = os.environ.get("SUPERTABLE_SPARK_LIVE_HOST", "").strip()
pytestmark = pytest.mark.skipif(
    not LIVE_HOST, reason="set SUPERTABLE_SPARK_LIVE_HOST to run live Spark checks",
)


def run_query(sql, files=None, column_types=None, columns=None):
    snapshots = []
    if files is not None or column_types is not None:
        snapshots = [SuperSnapshot(
            "lake", "t", 1, list(files or []), set(columns or column_types or {}),
            column_types=column_types or {},
        )]
        parser = SQLParser("lake", sql, "duckdb")
    else:
        parser = SimpleNamespace(
            get_table_tuples=lambda: [], original_query=sql,
            executing_query=None, row_cap=None,
        )
    reflection = Reflection("LOCAL", 0, 1 if snapshots else 0, snapshots)
    executor = spark.SparkThriftExecutor.__new__(spark.SparkThriftExecutor)
    executor.storage = None
    executor.organization = "spark_test"
    executor.catalog = SimpleNamespace(select_spark_cluster=lambda *_a, **_k: {
        "cluster_id": "live", "thrift_host": LIVE_HOST,
        "thrift_port": int(os.environ.get("SUPERTABLE_SPARK_LIVE_PORT", "10000")),
        "auth": "NONE", "status": "active", "min_bytes": 0, "max_bytes": 0,
    })
    handle = executor.execute(
        reflection, parser, None, lambda _event: None, stream_batch_rows=10,
    )
    try:
        return pa.Table.from_batches(list(handle.batches()), schema=handle.schema)
    finally:
        handle.close()


@pytest.fixture
def any_sql(monkeypatch):
    """What spark_proven_sql leaves to DuckDB still runs on Spark where that is asked for."""
    monkeypatch.setattr(spark, "settings", dataclasses.replace(spark.settings, SUPERTABLE_SPARK_PROVEN_SQL_ONLY=False))


def test_live_permuted_and_missing_columns(tmp_path):
    first = str(tmp_path / "first.parquet")
    second = str(tmp_path / "second.parquet")
    third = str(tmp_path / "third.parquet")
    pq.write_table(pa.table({"id": [1], "value": ["a"]}), first)
    pq.write_table(pa.table({"value": ["b"], "id": [2]}), second)
    pq.write_table(pa.table({"id": [3]}), third)

    table = run_query("SELECT id, value FROM t ORDER BY id", [first, second, third])
    assert table.to_pylist() == [
        {"id": 1, "value": "a"}, {"id": 2, "value": "b"},
        {"id": 3, "value": None},
    ]


def test_live_embedded_backtick_identifier(tmp_path):
    name = "k`, 1 AS injected, `k"
    path = str(tmp_path / "hostile.parquet")
    pq.write_table(pa.table({name: [7]}), path)
    quoted = '"' + name.replace('"', '""') + '"'

    table = run_query(f"SELECT {quoted} AS value FROM t", [path], columns={name})
    assert table.to_pylist() == [{"value": 7}]


def test_live_nanosecond_timestamp(tmp_path):
    path = str(tmp_path / "timestamp.parquet")
    instant = datetime.datetime(2024, 1, 2, 3, 4, 5, 123456)
    pq.write_table(pa.table({
        "id": pa.array([1], type=pa.int64()),
        "ts": pa.array([instant], type=pa.timestamp("ns")),
    }), path)

    table = run_query(
        "SELECT id, ts FROM t WHERE ts >= TIMESTAMP '2024-01-01 00:00:00'",
        [path], columns={"id", "ts"},
    )
    assert table.to_pylist() == [{"id": 1, "ts": instant}]
    assert table.schema.field("ts").type == pa.timestamp("ns")      # as DuckDB returns it


def test_live_typed_empty_table(any_sql):
    table = run_query(
        "SELECT id, label, items FROM t", [],
        column_types={"id": "Int64", "label": "String", "items": "List(Int64)"},
    )
    assert table.num_rows == 0
    assert table.schema == pa.schema([
        ("id", pa.int64()), ("label", pa.string()),
        ("items", pa.list_(pa.int64())),
    ])
    count = run_query(
        "SELECT COUNT(*) AS n FROM t", [],
        column_types={"id": "Int64", "label": "String", "items": "List(Int64)"},
    )
    assert count.to_pylist() == [{"n": 0}]


def test_live_mixed_timestamp_units_across_files(any_sql, tmp_path):
    first = str(tmp_path / "micros.parquet")
    second = str(tmp_path / "nanos.parquet")
    early = datetime.datetime(2024, 1, 1, 1, 2, 3, 123456)
    late = datetime.datetime(2024, 1, 2, 1, 2, 3, 123456)
    pq.write_table(pa.table({
        "id": pa.array([1], type=pa.int64()),
        "ts": pa.array([early], type=pa.timestamp("us")),
    }), first)
    pq.write_table(pa.table({
        "id": pa.array([2], type=pa.int64()),
        "ts": pa.array([late], type=pa.timestamp("ns")),
    }), second)

    table = run_query("SELECT id, ts FROM t ORDER BY id", [first, second])
    assert table.to_pylist() == [{"id": 1, "ts": early}, {"id": 2, "ts": late}]


def test_live_nested_and_interval_values():
    table = run_query(
        "SELECT ARRAY(1, 2, CAST(NULL AS INT)) AS a, "
        "MAP_FROM_ARRAYS(ARRAY(1), ARRAY(2)) AS m, "
        "NAMED_STRUCT('x', CAST(1.25 AS DECIMAL(10,2))) AS s, "
        "INTERVAL '1' DAY AS d, INTERVAL '1' YEAR AS y"
    )
    row = table.to_pylist()[0]
    assert row["a"] == [1, 2, None]
    assert row["m"] == [(1, 2)]
    assert row["s"] == {"x": Decimal("1.25")}
    assert (row["d"].months, row["d"].days, row["d"].nanoseconds) == (0, 1, 0)
    assert (row["y"].months, row["y"].days, row["y"].nanoseconds) == (12, 0, 0)


@pytest.mark.parametrize("value", [
    "ARRAY('a\",\"b')", "MAP_FROM_ARRAYS(ARRAY(1), ARRAY('x'))", "NAMED_STRUCT('x', 'y')", "ARRAY(ARRAY('z'))",
])
def test_live_text_inside_a_nested_value_is_refused(value):
    """D-36: Spark's server escapes nothing in it, and ``a","b`` came back as two elements."""
    with pytest.raises(spark.UnsupportedSparkResultType, match="text inside"):
        run_query(f"SELECT {value} AS v")


def test_live_every_session_is_in_utc(tmp_path):
    """D-11, D-19: whatever the server's zone. An instant in a file is one with a time zone."""
    path = str(tmp_path / "instant.parquet")
    pq.write_table(pa.table({
        "id": pa.array([1], type=pa.int64()),
        "ts": pa.array([datetime.datetime(2024, 1, 1, 23, 30)], type=pa.timestamp("us")),
        "at": pa.array([datetime.datetime(2024, 1, 1, 23, 30)], type=pa.timestamp("us", tz="UTC")),
    }), path)
    table = run_query("SELECT id, date_trunc('day', ts) AS d, hour(ts) AS h FROM t", [path], columns={"id", "ts"})
    assert table.to_pylist() == [{"id": 1, "d": datetime.datetime(2024, 1, 1), "h": 23}]
    zone = run_query("SELECT current_timezone() AS z")
    assert zone.to_pylist() == [{"z": "UTC"}]


def test_live_missing_footer_is_refused(tmp_path):
    with pytest.raises(RuntimeError, match="Parquet footer could not be read"):
        run_query(
            "SELECT * FROM t", [str(tmp_path / "missing.parquet")], columns={"id"},
        )

"""Explicit opt-in proof through a real Spark HiveServer2/Thrift session."""

import dataclasses
import os
from datetime import datetime
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from supertable.data_classes import Reflection, SuperSnapshot, TombstoneDef
from supertable.engine import spark_thrift
from supertable.engine.spark_thrift import SparkThriftExecutor, UnsupportedSparkResultType
from supertable.utils.sql_parser import SQLParser


pytestmark = pytest.mark.skipif(
    os.environ.get("SUPERTABLE_RUN_THRIFT_TESTS") != "1",
    reason="real Spark Thrift tests require SUPERTABLE_RUN_THRIFT_TESTS=1",
)
HOSTILE = "id` , 1 AS injected, `__rowid__"


def _write(path, columns):
    pq.write_table(pa.table(columns), path)


def _execute(files, query, vector=None):
    executor = SparkThriftExecutor.__new__(SparkThriftExecutor)
    executor.storage = None
    executor.organization = "org"
    executor.catalog = SimpleNamespace(select_spark_cluster=lambda *_args, **_kwargs: {
        "cluster_id": "disposable-local-thrift",
        "thrift_host": os.environ["SUPERTABLE_SPARK_THRIFT_HOST"],
        "thrift_port": int(os.environ.get("SUPERTABLE_SPARK_THRIFT_PORT", "10000")),
        "auth": "NONE",
    })
    snapshot = SuperSnapshot(
        super_name="lake", simple_name="t", simple_version=1,
        files=files, columns={"id", "value", "extra", HOSTILE}, unsafe_float_columns=(),
    )
    reflection = Reflection(
        storage_type="LOCAL", reflection_bytes=1, total_reflections=1, supers=[snapshot],
        tombstone_views={"t": TombstoneDef(tombstone_path=vector)} if vector else {},
    )
    parser = SQLParser("lake", query, "duckdb")
    return executor.execute(
        reflection=reflection, parser=parser, query_manager=None,
        timer_capture=lambda _event: None, force=True,
    )


def test_thrift_hostile_identifier_returns_its_original_value(tmp_path):
    path = str(tmp_path / "hostile.parquet")
    _write(path, {HOSTILE: [17], "__rowid__": [1], "__timestamp__": [0]})
    frame = _execute([path], f'SELECT "{HOSTILE}" AS answer FROM t')
    assert frame.rows() == [(17,)]


def test_thrift_dotted_identifier_preserves_its_result_name(tmp_path):
    path = str(tmp_path / "dotted.parquet")
    _write(path, {"a.b": [17], "__rowid__": [1], "__timestamp__": [0]})

    frame = _execute([path], 'SELECT "a.b" FROM t')

    assert frame.columns == ["a.b"]
    assert frame.rows() == [(17,)]


def test_thrift_schema_evolution_and_tombstone_keep_columns_aligned(tmp_path):
    first = str(tmp_path / "first.parquet")
    second = str(tmp_path / "second.parquet")
    third = str(tmp_path / "third.parquet")
    vector = str(tmp_path / "vector.parquet")
    _write(first, {"id": [1], "value": ["one"], "__rowid__": [1], "__timestamp__": [1]})
    _write(second, {
        "value": ["two"], "extra": [20], "id": [2],
        "__timestamp__": [2], "__rowid__": [2],
    })
    _write(third, {"__rowid__": [3], "id": [3], "__timestamp__": [3]})
    _write(vector, {"__rowid__": [2]})

    frame = _execute(
        [first, second, third],
        "SELECT id, value, extra FROM t ORDER BY id",
        vector=vector,
    )
    assert frame.rows() == [(1, "one", None), (3, None, None)]


def test_thrift_nested_result_is_refused_rather_than_returned_as_text(tmp_path, monkeypatch):
    # Such a query is not sent any more; what comes back has to be refused where it is.
    monkeypatch.setattr(spark_thrift, "settings", dataclasses.replace(
        spark_thrift.settings, SUPERTABLE_SPARK_PROVEN_SQL_ONLY=False))
    path = str(tmp_path / "nested.parquet")
    _write(path, {"id": [1], "__rowid__": [1], "__timestamp__": [0]})
    with pytest.raises(UnsupportedSparkResultType, match="text inside"):
        _execute([path], "SELECT ['a'] AS nested FROM t")
    assert _execute([path], "SELECT [id] AS nested FROM t").rows() == [([1],)]


def test_thrift_nanosecond_timestamps_return_as_timestamps(tmp_path):
    path = str(tmp_path / "nanos.parquet")
    _write(path, {
        "event_ts": pa.array([0, 1000], type=pa.timestamp("ns")),
        "__rowid__": [1, 2], "__timestamp__": pa.array([0, 0], type=pa.timestamp("ns")),
    })
    frame = _execute([path], "SELECT event_ts FROM t ORDER BY event_ts")
    assert frame.rows() == [
        (datetime(1970, 1, 1),),
        (datetime(1970, 1, 1, 0, 0, 0, 1),),
    ]

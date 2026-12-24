from __future__ import annotations

import datetime
import json
import logging
from decimal import Decimal
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import sqlglot
from sqlglot import exp

from supertable.config.settings import Settings
from supertable.engine import spark_thrift as spark
from supertable.engine.spark_thrift import SparkThriftExecutor


def test_embedded_backticks_stay_inside_one_identifier(tmp_path):
    name = "k`, 1 AS injected, `k"
    path = str(tmp_path / "hostile.parquet")
    pq.write_table(pa.table({name: [7]}), path)
    cursor = SimpleNamespace(executed=[], execute=lambda sql: cursor.executed.append(sql))

    spark._spark_create_parquet_view(cursor, "tbl", [path])
    spark._spark_create_rbac_view(
        cursor, "tbl", "rbac", SimpleNamespace(allowed_columns=[name], where_clause=""),
    )

    for sql in cursor.executed:
        # SQLGlot does not know how Spark writes the options of a relation.
        statement = sqlglot.parse_one(sql.split(" USING parquet OPTIONS ")[0], read="spark")
        assert statement is not None
        assert "injected" not in [alias.alias for alias in statement.find_all(exp.Alias)]
        assert name in [identifier.name for identifier in statement.find_all(exp.Identifier)]
    assert "``, 1 AS injected, ``k` BIGINT)" in cursor.executed[0]      # the declared column


def test_an_unreadable_footer_stops_before_view_or_user_sql(tmp_path):
    cursor = SimpleNamespace(executed=[], execute=lambda sql: cursor.executed.append(sql))
    with pytest.raises(RuntimeError, match="Parquet footer could not be read"):
        spark._spark_create_parquet_view(
            cursor, "tbl", [str(tmp_path / "missing.parquet")],
        )
    assert cursor.executed == []


def test_a_failed_required_timestamp_setting_prevents_user_sql(monkeypatch):
    class Cursor:
        def __init__(self):
            self.statements = []
            self.closed = False

        def execute(self, sql):
            self.statements.append(sql)
            if sql.startswith("SET spark.sql.legacy.parquet.nanosAsLong"):
                raise RuntimeError("setting rejected")

        def close(self):
            self.closed = True

    class Connection:
        def __init__(self):
            self.cur = Cursor()
            self.closed = False

        def cursor(self):
            return self.cur

        def close(self):
            self.closed = True

    connection = Connection()
    executor = SparkThriftExecutor.__new__(SparkThriftExecutor)
    executor.storage = None
    executor.organization = "org"
    executor.catalog = SimpleNamespace(select_spark_cluster=lambda *_a, **_k: {
        "cluster_id": "c", "thrift_host": "localhost", "thrift_port": 10000,
    })
    monkeypatch.setattr(executor, "_get_connection", lambda _cluster: connection)
    monkeypatch.setattr(spark, "_configure_spark_s3", lambda *_a: None)
    parser = SimpleNamespace(
        get_table_tuples=lambda: [], original_query="SELECT 1 AS v", executing_query=None,
    )
    reflection = SimpleNamespace(
        reflection_bytes=0, supers=[], rbac_views={}, tombstone_views={},
    )

    with pytest.raises(RuntimeError, match="Required Spark setting spark.sql.legacy.parquet.nanosAsLong"):
        executor.execute(reflection, parser, None, lambda _event: None)
    assert not any(sql.startswith("SELECT") for sql in connection.cur.statements)
    assert connection.cur.closed and connection.closed


def test_nested_json_is_decoded_recursively_without_losing_decimal_precision():
    schema = spark._spark_schema_from_describe([
        ("items", "array<struct<amount:decimal(10,2),day:date>>"),
        ("mapping", "map<int,array<string>>"),
    ])
    items = spark._arrow_array(
        ['[{"amount":1.25,"day":"2024-01-02"},null]'], schema.field("items").type,
    )
    mapping = spark._arrow_array(
        ['{"1":["x",null],"2":[]}'], schema.field("mapping").type,
    )

    assert items.to_pylist() == [[{"amount": Decimal("1.25"), "day": datetime.date(2024, 1, 2)}, None]]
    assert mapping.to_pylist() == [[(1, ["x", None]), (2, [])]]
    with pytest.raises(ValueError):
        spark._arrow_array(["not JSON"], schema.field("items").type)


@pytest.mark.parametrize("declared, wire, expected", [
    ("array<map<int,string>>", '[{1:"x",2:"y"},null]', [[(1, "x"), (2, "y")], None]),
    ("map<boolean,int>", "{false:2,true:1}", [(False, 2), (True, 1)]),
    (
        "map<timestamp,string>", '{2024-01-01 10:20:30:"x"}',
        [(datetime.datetime(2024, 1, 1, 10, 20, 30), "x")],
    ),
])
def test_spark_specific_map_syntax_is_parsed_with_its_schema(declared, wire, expected):
    arrow_type = spark._spark_type_to_arrow(declared)
    assert spark._arrow_array([wire], arrow_type).to_pylist() == [expected]


def test_incompatible_nested_file_schemas_are_refused_before_sql(tmp_path):
    first = tmp_path / "first.parquet"
    second = tmp_path / "second.parquet"
    pq.write_table(pa.table({
        "value": pa.array([{"a": 1, "b": "x"}], type=pa.struct([
            pa.field("a", pa.int64()), pa.field("b", pa.string()),
        ])),
    }), first)
    pq.write_table(pa.table({
        "value": pa.array([{"b": "y", "a": 2}], type=pa.struct([
            pa.field("b", pa.string()), pa.field("a", pa.int64()),
        ])),
    }), second)
    cursor = SimpleNamespace(executed=[], execute=lambda sql: cursor.executed.append(sql))

    with pytest.raises(RuntimeError, match="nested schema variants"):
        spark._spark_create_parquet_view(cursor, "tbl", [str(first), str(second)])
    assert cursor.executed == []


def test_empty_views_use_the_declared_schema():
    cursor = SimpleNamespace(executed=[], execute=lambda sql: cursor.executed.append(sql))
    spark._spark_create_parquet_view(
        cursor, "empty_t", [], column_types={
            "id": "Int64", "label": "String", "items": "List(Int64)",
        },
    )
    sql = cursor.executed[0]
    assert "WHERE FALSE" in sql
    assert "CAST(NULL AS BIGINT) AS `id`" in sql
    assert "CAST(NULL AS STRING) AS `label`" in sql
    assert "CAST(NULL AS ARRAY<BIGINT>) AS `items`" in sql
    assert sqlglot.parse_one(sql, read="spark") is not None

    with pytest.raises(RuntimeError, match="without files or a declared schema"):
        spark._spark_create_parquet_view(cursor, "still_empty", [])


def test_spark_and_monitoring_logs_do_not_contain_secrets(caplog, monkeypatch, tmp_path):
    with caplog.at_level(logging.DEBUG, logger=spark.logger.name):
        spark._configure_spark_s3({
            "s3_access_key": "synthetic-access-value",
            "s3_secret_key": "synthetic-secret-value",
        })
    assert "synthetic-access-value" not in caplog.text
    assert "synthetic-secret-value" not in caplog.text

    import supertable.plan_extender as module

    captured = []
    class Writer:
        def __init__(self, **_kwargs):
            pass
        def __enter__(self):
            return self
        def __exit__(self, *_args):
            return False
        def log_metric(self, payload):
            captured.append(payload)

    monkeypatch.setattr(module, "MonitoringWriter", Writer)
    signed = "https://storage.invalid/bucket/key?X-Amz-Signature=synthetic-signature"
    plan_path = tmp_path / "spark-plan.json"
    plan_path.write_text(json.dumps({"physical_plan": signed}), encoding="utf-8")
    manager = SimpleNamespace(
        query_plan_path=str(plan_path), query_id="q", query_hash="h", organization="acme",
        super_name="lake", source_type="sdk", original_table="t", query="",
    )
    module.extend_execution_plan(
        manager, "reader", {}, SimpleNamespace(stats=[]), "error", signed, (0, 0),
    )
    assert "synthetic-signature" not in captured[0]["message"]
    assert "<redacted>" in captured[0]["message"]
    assert "synthetic-signature" not in captured[0]["query_profile"]
    assert "synthetic-signature" not in manager.query_profile["physical_plan"]
    assert not plan_path.exists()


def test_settings_repr_hides_credentials():
    rendered = repr(Settings(
        STORAGE_SECRET_KEY="synthetic-secret-value",
        SUPERTABLE_REDIS_URL="redis://user:synthetic-password@localhost:6379/0",
    ))
    assert "synthetic-secret-value" not in rendered
    assert "synthetic-password" not in rendered


def test_cloud_footer_reads_use_bounded_ranges_not_read_bytes(tmp_path):
    path = tmp_path / "large.parquet"
    pq.write_table(pa.table({
        "id": list(range(50_000)),
        "payload": ["x" * 100] * 50_000,
    }), path)
    raw = path.read_bytes()
    calls = []

    class Storage:
        base_prefix = "base"
        def size(self, key):
            assert key == "large.parquet"
            return len(raw)
        def read_range(self, key, offset, length):
            calls.append((key, offset, length))
            return raw[offset:offset + length]
        def read_bytes(self, _key):
            raise AssertionError("whole-object read")

    schema = spark._read_parquet_schema(Storage(), "s3://bucket/base/large.parquet")
    assert schema.names == ["id", "payload"]
    assert calls
    assert sum(length for _key, _offset, length in calls) < len(raw)

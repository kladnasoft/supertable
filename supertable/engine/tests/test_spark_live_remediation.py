"""Real-Spark execution for Spark remediation paths (explicit opt-in)."""

import os
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from supertable.engine import spark_thrift as engine_mod


pytestmark = pytest.mark.skipif(
    os.environ.get("SUPERTABLE_RUN_SPARK_TESTS") != "1",
    reason="real Spark tests require SUPERTABLE_RUN_SPARK_TESTS=1",
)
pytest.importorskip("pyspark")


HOSTILE = "id` , 1 AS injected, `__rowid__"


class SparkCursor:
    def __init__(self, session):
        self.session = session
        self.last = None

    def execute(self, sql):
        self.last = self.session.sql(sql)
        return self.last

    def fetchall(self):
        return self.last.collect()


@pytest.fixture(scope="module")
def spark_session():
    from pyspark.sql import SparkSession

    session = (SparkSession.builder.master("local[2]")
               .appName("supertable-remediation")
               .config("spark.ui.enabled", "false")
               .config("spark.sql.session.timeZone", "UTC")
               .getOrCreate())
    yield session
    session.stop()


def _write(path, columns):
    pq.write_table(pa.table(columns), path)


@pytest.mark.parametrize("name", [HOSTILE, "a.b", "with space", "árvíz", "select"])
def test_live_spark_preserves_one_hostile_identifier(spark_session, tmp_path, name):
    path = str(tmp_path / "hostile.parquet")
    _write(path, {name: [17], "__rowid__": [1], "__timestamp__": [0]})
    cursor = SparkCursor(spark_session)
    engine_mod._spark_create_parquet_view(cursor, "base", [path])
    engine_mod._spark_create_tombstone_view(cursor, "base", "stripped", None)
    engine_mod._spark_create_rbac_view(
        cursor, "stripped", "allowed",
        SimpleNamespace(allowed_columns=[name], where_clause=None),
    )

    rows = spark_session.sql(f"SELECT {engine_mod._spark_identifier(name)} FROM allowed").collect()
    assert [tuple(row) for row in rows] == [(17,)]


def test_live_spark_unions_evolved_schemas_by_name_and_applies_tombstones(
        spark_session, tmp_path, monkeypatch):
    monkeypatch.setattr(engine_mod, "settings", SimpleNamespace(
        SUPERTABLE_SPARK_BATCH_SIZE=2, SUPERTABLE_SPARK_PRESIGNED=False, SUPERTABLE_SPARK_PROVEN_SQL_ONLY=True,
    ))
    first = str(tmp_path / "first.parquet")
    second = str(tmp_path / "second.parquet")
    third = str(tmp_path / "third.parquet")
    _write(first, {"id": [1], "value": ["one"], "__rowid__": [1], "__timestamp__": [1]})
    _write(second, {
        "value": ["two"], "extra": [20], "id": [2],
        "__timestamp__": [2], "__rowid__": [2],
    })
    _write(third, {"__rowid__": [3], "id": [3], "__timestamp__": [3]})
    vector = str(tmp_path / "vector.parquet")
    _write(vector, {"__rowid__": [2]})

    cursor = SparkCursor(spark_session)
    engine_mod._spark_create_parquet_view(cursor, "evolved", [first, second, third])
    engine_mod._spark_create_tombstone_view(
        cursor, "evolved", "live", SimpleNamespace(tombstone_path=vector),
    )
    rows = spark_session.sql("SELECT id, value, extra FROM live ORDER BY id").collect()
    assert [tuple(row) for row in rows] == [(1, "one", None), (3, None, None)]


def test_live_spark_name_union_widens_and_deliberately_stringifies_incompatible_values(
        spark_session, tmp_path):
    wide1 = str(tmp_path / "wide1.parquet")
    wide2 = str(tmp_path / "wide2.parquet")
    _write(wide1, {"id": pa.array([1], type=pa.int32())})
    _write(wide2, {"id": pa.array([2], type=pa.int64())})
    cursor = SparkCursor(spark_session)
    engine_mod._spark_create_parquet_view(cursor, "wide", [wide1, wide2])
    assert spark_session.sql("SELECT sum(id) FROM wide").collect()[0][0] == 3

    mixed1 = str(tmp_path / "mixed1.parquet")
    mixed2 = str(tmp_path / "mixed2.parquet")
    _write(mixed1, {"x": [10]})
    _write(mixed2, {"x": ["twenty"]})
    engine_mod._spark_create_parquet_view(cursor, "mixed", [mixed1, mixed2])
    rows = spark_session.sql("SELECT x FROM mixed ORDER BY x").collect()
    assert [row[0] for row in rows] == ["10", "twenty"]


def test_live_spark_timestamp_expression_quotes_hostile_names(spark_session, tmp_path):
    path = str(tmp_path / "timestamps.parquet")
    _write(path, {HOSTILE: [0, 1_000]})
    cursor = SparkCursor(spark_session)
    engine_mod._spark_create_parquet_view(cursor, "timestamps", [path])
    expression = engine_mod._ts_to_timestamp_expr(HOSTILE, "ns")
    rows = spark_session.sql(f"SELECT {expression} FROM timestamps ORDER BY 1").collect()
    assert [row[0].year for row in rows] == [1970, 1970]
    assert rows[1][0].microsecond == 1

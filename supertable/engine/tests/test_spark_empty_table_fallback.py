"""KIMI-04: a resource-free table must not reach Spark's view builder."""

from types import SimpleNamespace

import pytest

from supertable.data_classes import Reflection, SuperSnapshot
from supertable.engine.engine_enum import Engine
from supertable.engine.executor import Executor
from supertable.utils.sql_parser import SQLParser


PRIMITIVE = {
    "id": "Int64",
    "amount": "Decimal(18, 2)",
    "event_ts": "Datetime(time_unit='us', time_zone='UTC')",
}
NESTED = {"id": "Int64", "values": "List(Int64)"}


def _reflection(*schemas):
    return Reflection(
        storage_type="LOCAL",
        reflection_bytes=0,
        total_reflections=0,
        supers=[
            SuperSnapshot("lake", f"t{index}", 1, files=[], column_types=schema)
            for index, schema in enumerate(schemas)
        ],
    )


def _choose(requested, reflection, sql):
    executor = Executor.__new__(Executor)
    # Make AUTO's independent fleet decision Spark. Empty-table fallback must
    # win for both an explicit request and this automatic decision.
    executor._auto_pick = lambda *_args: Engine.SPARK_SQL
    return executor._choose_engine(
        requested,
        reflection,
        SimpleNamespace(),
        SQLParser("lake", sql, "duckdb"),
    )


@pytest.mark.parametrize("requested", [Engine.SPARK_SQL, Engine.AUTO])
@pytest.mark.parametrize("sql", [
    "SELECT * FROM t0",
    "SELECT COUNT(*) FROM t0",
    "SELECT id, event_ts FROM t0",
    "SELECT COUNT(id), SUM(id), AVG(amount), MIN(event_ts) FROM t0",
])
def test_empty_declared_tables_use_duckdb(requested, sql):
    assert _choose(requested, _reflection(PRIMITIVE), sql) is Engine.DUCKDB


@pytest.mark.parametrize("requested", [Engine.SPARK_SQL, Engine.AUTO])
def test_multiple_empty_and_nested_tables_use_duckdb(requested):
    reflection = _reflection(PRIMITIVE, NESTED)
    assert _choose(
        requested, reflection,
        "SELECT * FROM t0 JOIN t1 ON t0.id = t1.id",
    ) is Engine.DUCKDB


def test_a_nonempty_primitive_table_still_honours_forced_spark():
    reflection = Reflection(
        "LOCAL", 1, 1,
        [SuperSnapshot("lake", "t0", 1, files=["f.parquet"], column_types=PRIMITIVE)],
    )
    assert _choose(Engine.SPARK_SQL, reflection, "SELECT id FROM t0") is Engine.SPARK_SQL

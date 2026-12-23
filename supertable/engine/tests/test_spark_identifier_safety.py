"""KIMI-08: schema and policy names must remain single Spark identifiers."""

from types import SimpleNamespace

import polars as pl
import pytest
import sqlglot
from sqlglot import exp

from supertable.data_writer import _as_a_frame
from supertable.engine import spark_thrift as spark


HOSTILE = "id` , 1 AS injected, `__rowid__"
NAMES = [
    "id",
    HOSTILE,
    "a.b",
    "with space",
    "árvíz",
    "select",
    "__rowid__",
    "line\nbreak",
]
INVALID_NAMES = ["", "nul\0name"]


@pytest.mark.parametrize("name", NAMES)
def test_spark_identifier_escapes_the_whole_name(name):
    assert spark._spark_identifier(name) == "`" + name.replace("`", "``") + "`"


@pytest.mark.parametrize("name", INVALID_NAMES)
def test_empty_and_nul_identifiers_are_refused(name):
    with pytest.raises(ValueError, match="non-empty and contain no NUL"):
        spark._spark_identifier(name)


@pytest.mark.parametrize("name", NAMES)
def test_spark_identifier_round_trips_as_one_sql_name(name):
    rendered = spark._spark_identifier(name)
    statement = sqlglot.parse_one(f"SELECT {rendered} FROM source", read="spark")
    assert len(statement.expressions) == 1
    assert isinstance(statement.expressions[0], exp.Column)
    assert statement.expressions[0].name == name


def test_writer_accepts_the_hostile_name_without_executing_it():
    frame = _as_a_frame(pl.DataFrame({HOSTILE: [17]}))
    assert frame.columns == [HOSTILE]
    assert frame.item(0, HOSTILE) == 17


def test_rbac_and_tombstone_projections_share_the_identifier_rule():
    rendered = spark._spark_identifier(HOSTILE)

    # Capture the statement without a MagicMock whose own repr can obscure it.
    statements = []
    spark._spark_create_rbac_view(
        SimpleNamespace(execute=statements.append), "base", "rbac_view",
        SimpleNamespace(allowed_columns=[HOSTILE], where_clause=None),
    )
    assert f"SELECT {rendered} FROM base" in statements[-1]

    statements = []
    cursor = SimpleNamespace(
        execute=statements.append,
        fetchall=lambda: [(HOSTILE, "bigint"), ("__rowid__", "bigint")],
    )
    spark._spark_create_tombstone_view(cursor, "base", "tomb_view", None)
    assert f"SELECT src.{rendered} FROM base AS src" in statements[-1]


def test_timestamp_projection_and_conversion_share_the_identifier_rule():
    rendered = spark._spark_identifier(HOSTILE)
    assert spark._ts_to_timestamp_expr(HOSTILE, "ns") == (
        f"timestamp_micros({rendered} DIV 1000) AS {rendered}"
    )
    parts, converted = spark._build_tscast_select(
        [(HOSTILE, "bigint"), ("plain`name", "string")],
        {HOSTILE: "ns"},
    )
    assert converted == [HOSTILE]
    assert parts == [
        f"timestamp_micros({rendered} DIV 1000) AS {rendered}",
        spark._spark_identifier("plain`name"),
    ]

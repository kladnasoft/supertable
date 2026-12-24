"""D-10: only what was proven to answer on Spark as on DuckDB is sent there.

SQLGlot carries the syntax over, not the meaning: ``CAST(3.7 AS INT)`` was 4 on
DuckDB and 3 on Spark, and both answered.  ``test_spark_live_proven_sql.py``
runs what is accepted here on both engines.
"""

from types import SimpleNamespace
from unittest.mock import MagicMock

import pyarrow as pa
import pytest

from supertable.engine import spark_proven_sql as proven
from supertable.engine import spark_thrift as spark
from supertable.engine.engine_enum import Engine
from supertable.engine.executor import Executor
from supertable.utils.sql_parser import SQLParser

from supertable.engine.tests.test_spark_live_proven_sql import SAME_ON_BOTH, STORED, TYPES

RELATION = proven.relation_of_files([table.schema for table in STORED])
OTHER = {"k": proven.INT64, "v": proven.INT32, "s": proven.TEXT, "w": proven.Kind("decimal", 18, 2)}


def judge(sql, **relations):
    parser = SQLParser("lake", sql, "duckdb")
    relations = {"t": RELATION, "u": OTHER, **relations}
    return parser, {table.alias: relations[table.simple_name] for table in parser.get_table_tuples()
                    if table.simple_name in relations}           # not the names of a WITH


# What the audit found to differ (D-10), and what was seen while this list was made.
DIFFERS = [
    ("SELECT CAST(x AS INTEGER) AS v FROM t", "CAST"),
    ("SELECT CAST(x AS VARCHAR) AS v FROM t", "CAST"),
    ("SELECT CAST(s AS INTEGER) AS v FROM t", "CAST"),
    ("SELECT CAST(s AS DATE) AS v FROM t", "CAST"),
    ("SELECT CAST(ts AS VARCHAR) AS v FROM t", "CAST"),
    ("SELECT CAST(i64 AS INTEGER) AS v FROM t", "CAST"),
    ("SELECT TRY_CAST(s AS INTEGER) AS v FROM t", "TRY"),
    ("SELECT dayofweek(d) AS v FROM t", "DAYOFWEEK|DAY_OF_WEEK"),
    ("SELECT extract(dow FROM d) AS v FROM t", "EXTRACT"),
    ("SELECT extract(second FROM ts) AS v FROM t", "EXTRACT"),
    ("SELECT date_diff('month', d, DATE '2024-02-01') AS v FROM t", "DATEDIFF|DATE_DIFF"),
    ("SELECT d + 1 AS v FROM t", "arithmetic"),
    ("SELECT d + INTERVAL 1 MONTH AS v FROM t", "INTERVAL"),
    ("SELECT strftime(ts, '%Y') AS v FROM t", "TIMETOSTR|TIME_TO_STR"),
    ("SELECT date_trunc('decade', ts) AS v FROM t", "date_trunc"),
    ("SELECT round(x) AS v FROM t", "ROUND"),
    ("SELECT id // 2 AS v FROM t", "INTDIV|INT_DIV"),
    ("SELECT id % 2 AS v FROM t", "MOD"),
    ("SELECT id ^ 2 AS v FROM t", "POW"),
    ("SELECT dc / 3 AS v FROM t", "division"),
    ("SELECT dc * 2 AS v FROM t", "arithmetic"),
    ("SELECT i8 + 1 AS v FROM t", "arithmetic"),
    ("SELECT concat(s, 'x') AS v FROM t", "CONCAT"),
    ("SELECT s || id AS v FROM t", "something other than text"),
    ("SELECT upper(s) AS v FROM t", "UPPER"),
    ("SELECT length(s) AS v FROM t", "LENGTH"),
    ("SELECT id FROM t WHERE s = 'a'", "comparison of text"),
    ("SELECT id FROM t WHERE s < '5'", "comparison of text"),
    ("SELECT id FROM t WHERE s = s2", "comparison of text"),
    ("SELECT id FROM t WHERE s IN ('a', '1')", "comparison of text"),
    ("SELECT id FROM t WHERE s = 5", "comparison of"),
    ("SELECT id FROM t WHERE s ILIKE 'a%'", "ILIKE"),
    ("SELECT id FROM t WHERE s LIKE 'a\\_b'", "LIKE"),
    ("SELECT id FROM t WHERE s LIKE s2", "LIKE"),
    ("SELECT id FROM t WHERE regexp_matches(s, 'a')", "REGEXP"),
    ("SELECT id FROM t WHERE f > 1", "comparison of"),
    ("SELECT id FROM t WHERE x = dc", "comparison of"),
    ("SELECT id FROM t WHERE i64 BETWEEN 9007199254740993 AND x", "BETWEEN on int"),
    ("SELECT id FROM t WHERE i64 BETWEEN x AND 9007199254740993.5", "BETWEEN on int"),
    ("SELECT id FROM t WHERE tn = ts", "nanoseconds"),
    ("SELECT id FROM t WHERE ts = '2024-01-01T00:00:00+02:00'", "comparison of"),
    ("SELECT id FROM t WHERE d = '2024-1-1'", "comparison of"),
    ("SELECT s FROM t ORDER BY s", "ORDER BY on text"),
    ("SELECT s, count(*) AS n FROM t GROUP BY s", "GROUP BY on text"),
    ("SELECT DISTINCT s FROM t", "DISTINCT on text"),
    ("SELECT s FROM t UNION SELECT s2 FROM t", "UNION on text"),
    ("SELECT count(DISTINCT s) AS n FROM t", r"COUNT\(DISTINCT\) on text"),
    ("SELECT min(s) AS n FROM t", "MIN on text"),
    ("SELECT sum(x) AS v FROM t", "SUM of double"),
    ("SELECT avg(id) AS v FROM t", "AVG"),
    ("SELECT median(id) AS v FROM t", "MEDIAN"),
    ("SELECT first(id) AS v FROM t", "FIRST"),
    ("SELECT string_agg(s, ',') AS v FROM t", "AGG|GROUPCONCAT|GROUP_CONCAT"),
    ("SELECT approx_count_distinct(id) AS v FROM t", "APPROX"),
    ("SELECT row_number() OVER (ORDER BY id) AS v FROM t", "WINDOW"),
    ("SELECT sum(id) OVER () AS v FROM t", "WINDOW"),
    ("SELECT id FROM t QUALIFY row_number() OVER (ORDER BY id) = 1", "QUALIFY|WINDOW"),
    ("SELECT id FROM t WHERE id IN (SELECT k FROM u)", "IN"),
    ("SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE k = id)", "EXISTS"),
    ("SELECT (SELECT max(k) FROM u) AS v FROM t", "SUBQUERY"),
    ("SELECT id FROM t EXCEPT SELECT k FROM u", "EXCEPT"),
    ("SELECT id FROM t USING SAMPLE 3", "SAMPLE"),
    ("SELECT current_date AS v FROM t", "CURRENTDATE|CURRENT_DATE"),
    ("SELECT random() AS v FROM t", "RAND"),
    ("SELECT t.id FROM t ASOF JOIN u ON t.id >= u.k", "ASOF|JOIN"),
    ("SELECT id FROM t JOIN u ON t.s = u.s", "comparison of text"),
    ("SELECT a.v, t.id FROM u AS a, u AS b RIGHT JOIN t ON b.k = t.id", "RIGHT JOIN after a comma"),
    ("SELECT a.v, t.id FROM u AS a, u AS b FULL JOIN t ON b.k = t.id", "FULL JOIN after a comma"),
    ("SELECT z.id FROM t AS z SEMI JOIN u ON z.id = u.k", "SEMI"),
    ("SELECT [id] AS v FROM t", "ARRAY"),
    ("SELECT struct_pack(a := id) AS v FROM t", "STRUCT"),
    ("SELECT a.v FROM (SELECT id AS v, id AS V FROM t) AS a", "two columns of one name"),
    ("SELECT i8 AS id, id FROM t ORDER BY id", "a column and an alias"),
    ("SELECT id FROM t GROUP BY CUBE (id)", "CUBE|cube"),
]


@pytest.mark.parametrize("sql, reason", DIFFERS, ids=[sql for sql, _ in DIFFERS])
def test_what_was_not_proven_is_refused_with_its_name(sql, reason):
    parser, relations = judge(sql)
    with pytest.raises(proven.SparkQueryNotProven, match=f"(?i){reason}") as refused:
        proven.proven_columns(parser, relations)
    assert "SUPERTABLE_SPARK_PROVEN_SQL_ONLY" in str(refused.value)


@pytest.mark.parametrize("sql", SAME_ON_BOTH)
def test_what_was_proven_is_accepted_and_duckdb_says_what_it_returns(sql):
    parser, relations = judge(sql)
    columns = proven.proven_columns(parser, relations)
    assert len(proven.duckdb_result_schema(parser, relations)) == len(columns)


@pytest.mark.parametrize("name, reason", [
    ("z", "time zone"), ("li", "stored as list"), ("mixed", "not stored with one type"),
])
def test_a_column_the_engines_hold_differently_is_refused_by_its_name(name, reason):
    relation = proven.relation_of_files([
        pa.schema([("id", pa.int64()), ("z", pa.timestamp("us", "UTC")), ("li", pa.list_(pa.string())),
                   ("mixed", pa.int64())]),
        pa.schema([("id", pa.int32()), ("mixed", pa.string())]),
    ])
    parser, relations = judge("SELECT id FROM t", t=relation)
    assert proven.proven_columns(parser, relations) == [("id", proven.INT64)]
    for sql in (f"SELECT {name} FROM t", "SELECT * FROM t", f"SELECT id FROM t WHERE {name} IS NULL"):
        parser, relations = judge(sql, t=relation)
        with pytest.raises(proven.SparkQueryNotProven, match=f"{name}.*{reason}|{reason}|holds timestamps"):
            proven.proven_columns(parser, relations)


def test_a_role_sees_its_columns_in_its_own_order():
    relation = {"a": proven.INT64, "B": proven.TEXT, "c": proven.DATE}
    policy = SimpleNamespace(allowed_columns=["C", "b", "gone"])
    assert list(proven.shown_to_role(relation, policy)) == ["c", "B"]
    assert proven.shown_to_role(relation, SimpleNamespace(allowed_columns=["*"])) is relation
    assert proven.shown_to_role(relation, None) is relation


def test_a_refusal_does_not_tell_a_role_of_columns_it_may_not_see():
    snapshot = SimpleNamespace(super_name="lake", simple_name="t", column_types={
        "id": "Int64", "born_at": "Datetime(time_unit='us', time_zone='UTC')"})
    parser = SQLParser("lake", "SELECT * FROM t", "duckdb")
    everyone = SimpleNamespace(supers=[snapshot], rbac_views={})
    assert "born_at" in str(proven.not_proven(everyone, parser))
    role = SimpleNamespace(supers=[snapshot], rbac_views={"t": SimpleNamespace(allowed_columns=["id"])})
    assert proven.not_proven(role, parser) is None


def test_a_cast_is_sent_with_a_name_the_query_does_not_use():
    """Spark calls it by its column, and ``ORDER BY id`` sorted by the text."""
    def written(sql):
        return spark._spark_rewrite_query(sql, {"t": "v"}, name_casts=True)

    assert written("SELECT CAST(id AS VARCHAR), i8 FROM t ORDER BY id LIMIT 3").startswith(
        "SELECT CAST(id AS STRING) AS `__cast_0__`, i8 FROM v AS t ORDER BY id")
    assert "ORDER BY `__cast_0__`" in written("SELECT DISTINCT CAST(ts AS DATE) FROM t ORDER BY CAST(ts AS DATE)")
    for sql in ("SELECT CAST(id AS VARCHAR) AS a FROM t ORDER BY id", "SELECT DATE '2024-01-01', id FROM t"):
        assert written(sql) == spark._spark_rewrite_query(sql, {"t": "v"})


def test_the_read_sends_its_casts_so(monkeypatch):
    from supertable.engine.tests import test_spark_timestamp_fail_closed as stubs

    monkeypatch.setattr(spark, "_read_parquet_schema", lambda *_args: pa.schema([("id", pa.int64())]))
    parser = SQLParser("lake", "SELECT CAST(id AS VARCHAR) FROM t ORDER BY id", "duckdb")
    cursor = MagicMock()
    cursor.fetchall.return_value = [("id", "bigint")]
    with pytest.raises(proven.SparkQueryNotProven):         # the mock describes another result
        stubs._executor(cursor).execute(stubs._reflection(["/one.parquet"]), parser, None, lambda _event: None)
    assert "AS `__cast_0__`" in parser.executing_query


def test_text_may_be_compared_where_duckdb_compares_its_bytes(monkeypatch):
    monkeypatch.setattr(proven, "_text_is_exact", lambda: True)
    for sql in ("SELECT id FROM t WHERE s = 'a'", "SELECT s, count(*) AS n FROM t GROUP BY s ORDER BY s"):
        parser, relations = judge(sql)
        proven.proven_columns(parser, relations)


def test_a_result_spark_describes_differently_is_refused():
    columns = [("n", proven.INT64)]
    good = pa.schema([("N", pa.int64())])
    ours = pa.schema([("n", pa.decimal128(38, 0))])
    assert proven.result_schema(good, ours, columns) == pa.schema([("n", pa.int64())])
    # SELECT '' has no name on Spark.
    assert spark._spark_schema_from_describe([("", "string", None)]).names == [""]
    for theirs in (None, pa.schema([("m", pa.int64())]), pa.schema([("n", pa.string())]),
                   pa.schema([("n", pa.int64()), ("o", pa.int64())])):
        with pytest.raises(proven.SparkQueryNotProven):
            proven.result_schema(theirs, ours, columns)


# --------------------------------------------------------------- routing ---

def _choose(monkeypatch, sql, engine, only=True):
    import dataclasses
    from supertable.engine import executor as executor_module

    monkeypatch.setattr(executor_module, "settings", dataclasses.replace(
        executor_module.settings, SUPERTABLE_SPARK_PROVEN_SQL_ONLY=only))
    executor = Executor.__new__(Executor)
    executor.organization = "org"
    monkeypatch.setattr(executor, "_auto_pick", lambda *_args: Engine.SPARK_SQL)
    monkeypatch.setattr(executor, "_get_spark", lambda: SimpleNamespace(thrift_available=lambda _bytes: True))
    reflection = SimpleNamespace(
        reflection_bytes=1, tombstone_views={}, rbac_views={},
        supers=[SimpleNamespace(super_name="lake", simple_name="t", files=["f"], columns=set(), column_types=TYPES,
                                unsafe_float_columns=())])
    return executor._choose_engine(engine, reflection, None, SQLParser("lake", sql, "duckdb"))


def test_auto_asks_duckdb_and_a_forced_spark_is_refused(monkeypatch):
    fine, not_fine = "SELECT id FROM t WHERE i8 = 1", "SELECT CAST(x AS INTEGER) AS v FROM t"
    assert _choose(monkeypatch, fine, Engine.AUTO) is Engine.SPARK_SQL
    assert _choose(monkeypatch, fine, Engine.SPARK_SQL) is Engine.SPARK_SQL
    assert _choose(monkeypatch, not_fine, Engine.AUTO) is Engine.DUCKDB
    with pytest.raises(proven.SparkQueryNotProven, match="CAST"):
        _choose(monkeypatch, not_fine, Engine.SPARK_SQL)
    # As it was, for whom that is asked for.
    assert _choose(monkeypatch, not_fine, Engine.AUTO, only=False) is Engine.SPARK_SQL
    assert _choose(monkeypatch, not_fine, Engine.SPARK_SQL, only=False) is Engine.SPARK_SQL

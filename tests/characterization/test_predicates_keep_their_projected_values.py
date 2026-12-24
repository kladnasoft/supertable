"""A comparison in a predicate must see the same value as its projection."""
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

import polars as pl
import pyarrow.parquet as pq
import pytest

from supertable.config.homedir import get_app_home
from supertable.data_reader import DataReader, Status, engine, query_sql
from supertable.data_writer import DataWriter
from supertable.engine import duckdb as backend
from supertable.rbac.role_manager import RoleManager
from supertable.redis_catalog import RedisCatalog
from supertable.super_table import SuperTable

ORG = "kladna-soft"
ADMIN = "superadmin"
EQUAL = "(a=b OR (a IS NULL AND b IS NULL))"


@pytest.fixture
def lake():
    name = "truth_" + uuid4().hex[:10]
    SuperTable(name, ORG)
    DataWriter(name, ORG).write(ADMIN, "t", pl.DataFrame({
        "id": [1, 2, 3, 4, 5], "a": [1, 1, None, None, 2], "b": [1, 2, 1, None, None],
        "ts": [datetime(2024, 3, 31, tzinfo=timezone.utc)] * 5,
    }), [])
    return name


def read(lake, sql, route="execute", role=ADMIN):
    if route == "query_sql":
        _, rows, _ = query_sql(ORG, lake, sql, 100, engine.DUCKDB, role)
        return [tuple(row) for row in rows]
    reader = DataReader(lake, ORG, sql)
    if route == "stream":
        with reader.stream(role, engine=engine.DUCKDB) as handle:
            return [tuple(row.values()) for batch in handle.batches() for row in batch.to_pylist()]
    frame, status, message = reader.execute(role, engine=engine.DUCKDB, fullscan=route == "fullscan")
    assert status is Status.OK, message
    return frame.rows()


@pytest.mark.parametrize("route", ["execute", "fullscan", "stream", "query_sql"])
def test_one_null_gives_unknown_even_under_not(lake, route):
    assert read(lake, f"SELECT id,{EQUAL} FROM t ORDER BY id", route) == [
        (1, True), (2, False), (3, None), (4, True), (5, None)]
    assert read(lake, f"SELECT id FROM t WHERE NOT {EQUAL}", route) == [(2,)]
    assert read(lake, f"SELECT id FROM t WHERE {EQUAL} ORDER BY id", route) == [(1,), (4,)]


@pytest.mark.parametrize("policy", ["share", "role"])
def test_unknown_does_not_admit_a_row(lake, policy):
    role = ADMIN
    if policy == "share":
        catalog = RedisCatalog()
        leaf = catalog.get_leaf(ORG, lake, "t")
        catalog.set_leaf_payload_cas(ORG, lake, "t", {**leaf["payload"], "_row_filter": "NOT " + EQUAL}, leaf["path"])
    else:
        role = "different"
        predicate = {"NOT": {"OR": [
            {"a": {"operation": "=", "type": "reference", "value": "b"}},
            {"AND": [{"a": {"operation": "IS", "type": "null"}},
                     {"b": {"operation": "IS", "type": "null"}}]},
        ]}}
        RoleManager(lake, ORG, actor_role_name=ADMIN).create_role({
            "role": "reader", "role_name": role, "tables": {"t": {"filters": [predicate]}}})
    assert read(lake, "SELECT id FROM t ORDER BY id", role=role) == [(2,)]


@pytest.mark.parametrize("right", ["UNKNOWN", "NULL"])
def test_a_share_unknown_test_still_denies_an_unknown_comparison(lake, right):
    DataWriter(lake, ORG).write(ADMIN, "flags", pl.DataFrame({
        "id": [1, 2, 3], "a": [None, True, None], "b": [True, False, None],
    }), [])
    catalog = RedisCatalog()
    leaf = catalog.get_leaf(ORG, lake, "flags")
    predicate = f"NOT (a=b OR (a IS UNKNOWN AND b IS {right}))"
    catalog.set_leaf_payload_cas(ORG, lake, "flags", {**leaf["payload"], "_row_filter": predicate}, leaf["path"])
    for route in ("execute", "fullscan", "stream", "query_sql"):
        assert read(lake, "SELECT id FROM flags", route) == [(2,)]


@pytest.mark.parametrize("expr,expected", [
    ("alias(a)", "a"),
    ("alias(a IN (SELECT 1))", "SUBQUERY"),
    ("CAST(alias(a IN (SELECT 1)) AS VARCHAR)", "SUBQUERY"),
    ("alias(ts IN (SELECT DATE '2024-03-31'))", "SUBQUERY"),
])
def test_filtering_a_derived_expression_uses_its_projected_value(lake, expr, expected):
    inner = f"SELECT id,{expr} FROM t"
    frame, status, message = DataReader(lake, ORG, inner).execute(ADMIN, engine=engine.DUCKDB)
    assert status is Status.OK, message
    assert frame[:, 1].to_list() == [expected] * 5
    header = frame.columns[1].replace('"', '""')
    sql = f'SELECT id FROM ({inner}) q WHERE q."{header}"'
    assert read(lake, sql + f"='{expected}' ORDER BY id") == [(i,) for i in range(1, 6)]
    assert read(lake, f'SELECT id FROM ({inner}) q WHERE length(q."{header}")>{len(expected)}') == []


@pytest.mark.parametrize("predicate,want", [
    ("WHERE f>=3.0", [(2,)]),
    ("WHERE f<3.0", [(1,)]),
    ("JOIN (SELECT 3.0 AS cutoff) c ON f>=cutoff", [(2,)]),
])
def test_bounds_that_leave_out_nan_cannot_decide_the_answer(
        lake, predicate, want, every_frame_is_taken_as_it_is):
    DataWriter(lake, ORG).write(ADMIN, "floats", pl.DataFrame({"id": [1, 2], "f": [2.5, float("nan")]}), [])
    resource = RedisCatalog().get_leaf(ORG, lake, "floats")["payload"]["resources"][0]
    path = Path(get_app_home()) / resource["file"]
    data = pq.read_table(path, partitioning=None)
    pq.write_table(data, path)
    assert read(lake, "SELECT id FROM floats " + predicate) == want
    writer = DataWriter(lake, ORG)
    writer.write(ADMIN, "floats", pl.DataFrame({"id": [3], "f": [1]}), [])
    writer.write(ADMIN, "floats", pl.DataFrame({"id": [3]}), ["id"], delete_only=True)
    # The file behind the latest declaration of f has gone.
    assert read(lake, "SELECT id FROM floats " + predicate) == want


def test_interrupted_setup_preserves_the_next_pooled_read(lake, monkeypatch):
    connections = []
    original = backend.DuckDBEngine._get_connection

    def track(self, *args, **kwargs):
        con = original(self, *args, **kwargs)
        connections.append(con)
        return con

    monkeypatch.setattr(backend.DuckDBEngine, "_get_connection", track)
    read(lake, "SELECT id FROM t")
    shared = connections[-1]
    sql = "SELECT current_setting('disabled_optimizers')"
    initial = shared.execute(sql).fetchone()
    assert read(lake, "SELECT id FROM t WHERE a IS NOT NULL ORDER BY b NULLS LAST,id") == [
        (1,), (2,), (5,)]
    assert connections[-1] is shared
    for where in ("a IS NOT NULL AND b IS NOT NULL", "a IS NULL OR b IS NULL",
                  "id=1 AND (a IS NULL OR b IS NULL)", "id=1 OR a IS NULL OR b IS NULL",
                  "id=1 OR (a IS NULL AND b IS NULL)", "a=b OR (id IS NULL AND b IS NULL)",
                  "a=1 OR (a IS NULL AND b IS NULL)",
                  "a=1 OR b=1 /* a IS NULL AND b IS NULL */", "'alias(' IS NOT NULL"):
        read(lake, "SELECT id FROM t WHERE " + where)
        assert connections[-1] is shared
    for projection, column in (("t.id AS id", "t.id"), ("*, id AS x", "x")):
        rows = read(lake, f"SELECT {projection} FROM t WHERE {column}=1 OR (a IS NULL AND b IS NULL) ORDER BY id")
        assert [row[0] for row in rows] == [1, 4]
        assert connections[-1] is shared
    for projection in ("id", r"""*, COLUMNS('^a$') AS "z_\0" """):
        read(lake, f"SELECT {projection} FROM t WHERE id IN (1,2) OR (a IS NULL AND b IS NULL)")
        assert connections[-1] is shared
    sql_generated = r"""SELECT *, COLUMNS('^(a|b)$') IS NULL AS "n_\0"
                        FROM t WHERE id=1 OR (n_a AND n_b) ORDER BY id"""
    assert [r[0] for r in read(lake, sql_generated)] == [1, 4]
    assert connections[-1] is shared
    projected = sql_generated.replace("SELECT *,", "SELECT *, a=b AS eq,")
    assert [r[0] for r in read(lake, projected)] == [1, 4]
    assert connections[-1] is shared
    sorted_by_eq = projected.replace("ORDER BY id", "ORDER BY eq, id")
    assert [r[0] for r in read(lake, sorted_by_eq)] == [1, 4]
    assert connections[-1] is shared
    nested = sorted_by_eq.replace("a=b AS eq", "greatest(tmp := (a=b)) AS eq")
    assert [r[0] for r in read(lake, nested)] == [1, 4]
    assert connections[-1] is shared
    using_eq = projected.replace("id=1 OR (n_a AND n_b)", "NOT (eq OR (n_a AND n_b))")
    assert [r[0] for r in read(lake, using_eq)] == [2]
    chained = using_eq.replace("a=b AS eq", "a=b AS comparison, comparison AS eq")
    assert [r[0] for r in read(lake, chained)] == [2]
    sql_cte = ("WITH c AS (SELECT id,a,b,a=b AS eq FROM t) "
               "SELECT id, eq OR (a IS NULL AND b IS NULL) FROM c ORDER BY id")
    assert read(lake, sql_cte) == [(1, True), (2, False), (3, None), (4, True), (5, None)]
    assert connections[-1] is shared
    with monkeypatch.context() as m:
        def interrupt(*args, **kwargs):
            raise KeyboardInterrupt

        m.setattr(backend, "_refuse_time_with_zone", interrupt)
        with pytest.raises(KeyboardInterrupt):
            read(lake, f"SELECT {EQUAL} FROM t")
    assert read(lake, "SELECT id FROM t WHERE id=2") == [(2,)]
    assert connections[-1] is shared
    assert shared.execute(sql).fetchone() == initial


def test_interrupt_restores_the_original_optimizer_list():
    with backend.duckdb.connect() as con:
        con.execute("SET disabled_optimizers='statistics_propagation'")
        sql = "SELECT current_setting('disabled_optimizers')"
        with pytest.raises(KeyboardInterrupt):
            with backend._statement_optimizers(con, {"expression_rewriter"}):
                assert set(con.execute(sql).fetchone()[0].split(",")) == {
                    "statistics_propagation", "expression_rewriter"}
                raise KeyboardInterrupt
        assert con.execute(sql).fetchone() == ("statistics_propagation",)


@pytest.mark.parametrize("predicate", [
    "id=1 OR (a IS NULL AND b IS NULL)",
    "id=1 OR (a ISNULL AND b ISNULL)",
    "id IN (1,1) OR (a IS NULL AND b IS NULL)",
    "id>=1 AND id<=1 OR (a IS NULL AND b IS NULL)",
    """("id" = '1') OR (("a" IS NULL) AND ("b" IS NULL))""",
])
def test_an_unrelated_share_comparison_needs_no_extra_parse(lake, monkeypatch, predicate):
    from supertable.utils import engine_reading

    catalog = RedisCatalog()
    leaf = catalog.get_leaf(ORG, lake, "t")
    catalog.set_leaf_payload_cas(ORG, lake, "t", {**leaf["payload"], "_row_filter": predicate}, leaf["path"])
    sql = "SELECT id FROM t ORDER BY id"
    assert read(lake, sql) == [(1,), (4,)]
    calls = []
    ask = engine_reading._ask

    def track(*args):
        calls.append(args)
        return ask(*args)

    monkeypatch.setattr(engine_reading, "_ask", track)
    assert read(lake, sql) == [(1,), (4,)]
    assert not calls


@pytest.mark.parametrize("definition,expr", [
    ("a AS x", "x=b OR (a IS NULL AND b IS NULL)"),
    ("a AS x", "a=b OR (x IS NULL AND b IS NULL)"),
    ("a=b AS eq", "eq OR (a IS NULL AND b IS NULL)"),
    ("a IS NULL AND b IS NULL AS both_missing", "a=b OR both_missing"),
    ("a IS NULL AS missing", "a=b OR (missing AND b IS NULL)"),
])
def test_aliases_expand_before_a_null_comparison_is_evaluated(lake, definition, expr):
    rows = read(lake, f"SELECT *, {definition}, ({expr}) AS v FROM t ORDER BY id")
    assert [row[-1] for row in rows] == [True, False, None, True, None]
    rows = read(lake, f"SELECT *, {definition} FROM t WHERE NOT ({expr})")
    assert [row[0] for row in rows] == [2]


@pytest.mark.parametrize("projection,ref", [
    ("* RENAME (a AS x)", "x"),
    ("*, a AS y, y AS x", "x"),
    (r"""*, COLUMNS('^a$') AS "z_\0" """, "z_a"),
])
def test_star_expansion_preserves_unknown(lake, projection, ref):
    expr = f"({ref}=b OR (a IS NULL AND b IS NULL))"
    rows = read(lake, f"SELECT {projection}, {expr} AS v FROM t ORDER BY id")
    assert [row[-1] for row in rows] == [True, False, None, True, None]
    rows = read(lake, f"SELECT {projection} FROM t WHERE NOT {expr}")
    assert [row[0] for row in rows] == [2]


@pytest.mark.parametrize("pattern", [r"n_\1", r"n_\0"])
def test_a_single_null_test_can_expand_to_both_operands(lake, pattern):
    projection = f"""*, COLUMNS('^(a|b)$') IS NULL AS "{pattern}" """
    expr = "(a=b OR (n_a AND n_b))"
    rows = read(lake, f"SELECT {projection}, {expr} AS v FROM t ORDER BY id")
    assert [row[-1] for row in rows] == [True, False, None, True, None]
    rows = read(lake, f"SELECT {projection} FROM t WHERE NOT {expr}")
    assert [row[0] for row in rows] == [2]

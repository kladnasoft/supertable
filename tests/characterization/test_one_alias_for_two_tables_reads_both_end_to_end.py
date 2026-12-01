"""
One alias used for two tables reads both tables.

Everything downstream of the parser is keyed by one text for each reading of
a table: the columns it needs, the role's view, the deletion vector, the name
the query is rewritten to.  That text was the alias, or the table's name
where it has none, and a query may use one for two tables:

    SELECT k, v FROM t1 x UNION ALL SELECT k, v FROM t2 x
    SELECT k, v FROM lake_a.orders UNION ALL SELECT k, v FROM lake_b.orders

Both tables went by ``x`` (by ``orders``), the second took the first one's
place, and both branches read the table named last: twice ``t2``'s rows, with
no error.

Each table has a key of its own now where an alias stands for more than one
(``sql_compat.table_reading_keys``), and the statement the engine is sent
names a view for each.  Here the real writer and reader run over the hermetic
fake Redis, and every answer is held against plain DuckDB reading the same
text over the tables' files.
"""
from __future__ import annotations

import uuid

import polars as pl
import pytest

from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.super_table import SuperTable
from supertable.utils.sql_parser import SQLParser
from tests.characterization.raw_files_oracle import (
    ORG, names_of, oracle, pins_its_order, rows_of,
)

ROLE = "superadmin"


def lake_of(tables):
    sup = f"alias_{uuid.uuid4().hex[:10]}"
    SuperTable(sup, ORG)
    writer = DataWriter(super_name=sup, organization=ORG)
    for name, data in tables.items():
        writer.write(role_name=ROLE, simple_name=name, data=pl.DataFrame(data), overwrite_columns=["k"])
    return sup, writer


@pytest.fixture
def lake():
    sup, writer = lake_of({
        "t1": {"k": [1, 2, 3, 9], "v": [10, 20, 30, 90]},
        "t2": {"k": [1, 2, 3, 4], "v": [100, 200, 300, 400]},
        "t3": {"k": [7], "v": [7000]},
    })
    writer.write(role_name=ROLE, simple_name="t1", data=pl.DataFrame({"k": [9]}),
                 overwrite_columns=["k"], delete_only=True)
    return sup


def read(sup, sql, fullscan=False):
    frame, status, message = DataReader(super_name=sup, organization=ORG, query=sql).execute(
        role_name=ROLE, engine=engine.DUCKDB, fullscan=fullscan)
    assert str(status).endswith("OK"), f"{message} :: {sql}"
    return frame


QUERIES = [
    # one alias, a table in each scope
    "SELECT (SELECT SUM(v) FROM t1 x) AS s1, (SELECT SUM(v) FROM t2 x) AS s2 FROM t3",
    "SELECT a.k, a.v AS v1, b.v AS v2 FROM (SELECT k, v FROM t1 x) a JOIN (SELECT k, v FROM t2 x) b ON a.k = b.k ORDER BY a.k",
    "SELECT k, v FROM t1 x UNION ALL SELECT k, v FROM t2 x ORDER BY k, v",
    "SELECT COUNT(*) AS n FROM t1 x WHERE EXISTS (SELECT 1 FROM t2 x WHERE x.k = 4)",
    "SELECT x.k, x.v FROM t1 x WHERE x.v > 10 UNION ALL SELECT x.k, x.v FROM t2 x WHERE x.v > 300 ORDER BY 1, 2",
    # an alias of one table that is the name of another
    "SELECT (SELECT SUM(v) FROM t1 AS t2) AS s1, (SELECT SUM(v) FROM t2) AS s2 FROM t3",
    "SELECT k, v FROM t1 AS t2 UNION ALL SELECT k, v FROM t2 ORDER BY k, v",
    "WITH a AS (SELECT k, v FROM t1 AS q), b AS (SELECT k, v FROM t2 AS q) SELECT a.v AS v1, b.v AS v2 FROM a JOIN b USING (k) ORDER BY 1",
    # one table under one alias twice is still one reading
    "SELECT COUNT(*) AS n FROM t1 x WHERE EXISTS (SELECT 1 FROM t1 x WHERE x.k = 2)",
]


@pytest.mark.parametrize("sql", QUERIES)
def test_each_table_is_read_where_the_query_names_it(lake, sql):
    expected = oracle(lake, ["t1", "t2", "t3"]).execute(sql)
    ordered = pins_its_order(sql)
    for fullscan in (False, True):
        frame = read(lake, sql, fullscan=fullscan)
        assert rows_of(frame, ordered) == rows_of(expected.execute(sql), ordered)
        assert names_of(frame) == names_of(expected)


def test_the_same_table_name_in_two_lakes():
    """Without an alias a table goes by its name, and two lakes may each
    have an ``orders``."""
    a, _ = lake_of({"orders": {"k": [1, 2], "v": [10, 20]}})
    b, _ = lake_of({"orders": {"k": [1, 2, 3], "v": [100, 200, 300]}})
    con = oracle(a, ["orders"], others=[(a, "orders"), (b, "orders")])
    for sql in (
        f"SELECT k, v FROM {a}.orders UNION ALL SELECT k, v FROM {b}.orders",
        f"SELECT (SELECT SUM(v) FROM {a}.orders) AS s_a, (SELECT SUM(v) FROM {b}.orders) AS s_b FROM orders LIMIT 1",
        f"SELECT k, v FROM orders UNION ALL SELECT k, v FROM {b}.orders",
        f"SELECT x.v AS va, y.v AS vb FROM {a}.orders x JOIN {b}.orders y ON x.k = y.k",
    ):
        assert rows_of(read(a, sql)) == rows_of(con.execute(sql)), sql


def test_what_the_parser_carries_for_them(lake):
    """Two keys where one alias stands for two tables, the alias itself
    everywhere else: nothing changes for a query that never did this."""
    def tables(sql):
        return sorted((t.alias, t.simple_name) for t in SQLParser(lake, sql, "duckdb").get_table_tuples())

    assert tables("SELECT k FROM t1 x UNION ALL SELECT k FROM t2 x") == [
        (f"x@{lake}.t1", "t1"), (f"x@{lake}.t2", "t2")]
    assert tables("SELECT k FROM t1 x UNION ALL SELECT k FROM t1 x") == [("x", "t1")]
    assert tables("SELECT x.k FROM t1 x JOIN t2 y ON x.k = y.k") == [("x", "t1"), ("y", "t2")]
    # the lake's own table, named with and without the lake, is one table
    assert tables(f"SELECT k FROM t1 UNION ALL SELECT k FROM {lake}.t1") == [("t1", "t1")]

"""Under a row filter a row bound is taken after whatever the statement does to its rows.

A read under a role's row filter, or a share's, runs over a copy of the rows
the filter lets through.  For ``SELECT col FROM t LIMIT n`` that copy holds
``n`` rows.  ``SELECT grp FROM t GROUP BY ALL FETCH FIRST 3 ROWS ONLY`` was
taken for such a statement (DuckDB's parser lists no grouping column for
``GROUP BY ALL``), its bound went into the copy, and it returned the one
group its first three permitted rows were in.

The table has three groups in blocks, so the first rows of the filtered table
are all of one group: a bound taken before the grouping, the DISTINCT or the
ORDER BY shows in the rows.  Expected values are worked out here from the
rows written.
"""

from uuid import uuid4

import polars as pl
import pytest

from supertable.data_reader import DataReader, Status, engine, query_sql
from supertable.data_writer import DataWriter
from supertable.engine import duckdb as engine_duckdb
from supertable.rbac.role_manager import RoleManager
from supertable.redis_catalog import RedisCatalog
from supertable.super_table import SuperTable

ORG = "kladna-soft"
ADMIN = "superadmin"
ROWS = 300
GROUPS = [("a",), ("b",), ("c",)]


@pytest.fixture(autouse=True)
def _fresh_engine():
    engine_duckdb.reset_shared_duckdb_state()
    yield
    engine_duckdb.reset_shared_duckdb_state()


@pytest.fixture
def lake():
    name = f"bound_{uuid4().hex[:8]}"
    SuperTable(name, ORG)
    keys = list(range(ROWS))
    frame = pl.DataFrame({
        "k": keys,
        "grp": ["abc"[k // (ROWS // 3)] for k in keys],
        "vis": ["y" if k % 2 == 0 else "n" for k in keys],
    })
    writer = DataWriter(name, ORG)
    for table in ("by_role", "by_share"):
        writer.write(ADMIN, table, frame, [])
    # Rows that are the same row twenty times over: grouping them leaves two.
    writer.write(ADMIN, "twins", pl.DataFrame({
        "grp": ["a"] * 20 + ["b"] * 20, "x": [1] * 20 + [2] * 20, "vis": ["y"] * 40,
    }), [])
    visible = [{"vis": {"operation": "=", "type": "value", "value": "y"}}]
    RoleManager(name, ORG, actor_role_name=ADMIN).create_role({
        "role": "reader", "role_name": "sees_y",
        "tables": {"by_role": {"filters": visible}, "twins": {"filters": visible}},
    })
    catalog = RedisCatalog()
    leaf = catalog.get_leaf(ORG, name, "by_share")
    catalog.set_leaf_payload_cas(
        ORG, name, "by_share", {**leaf["payload"], "_row_filter": "vis = 'y'"}, leaf["path"])
    return name


#: principal -> (role, table)
PRINCIPALS = {"a role's filter": ("sees_y", "by_role"), "a share's filter": (ADMIN, "by_share")}
ROUTES = ("execute", "fullscan", "stream", "query_sql")


def rows_of(lake, sql, role, route):
    if route == "query_sql":
        _columns, rows, _meta = query_sql(ORG, lake, sql, 1000, engine.DUCKDB, role)
        return sorted(tuple(row) for row in rows)
    reader = DataReader(lake, ORG, sql)
    if route == "stream":
        with reader.stream(role, engine=engine.DUCKDB) as handle:
            return sorted(tuple(row.values()) for batch in handle.batches() for row in batch.to_pylist())
    frame, status, message = reader.execute(role, engine=engine.DUCKDB, fullscan=(route == "fullscan"))
    assert status is Status.OK, message
    return sorted(frame.rows())


@pytest.mark.parametrize("principal", PRINCIPALS)
@pytest.mark.parametrize("sql,expected", [
    ("SELECT grp FROM {t} GROUP BY ALL FETCH FIRST 3 ROWS ONLY", GROUPS),
    ("SELECT grp FROM {t} GROUP BY ALL FETCH FIRST 10 ROWS ONLY", GROUPS),
    ("SELECT grp, vis FROM {t} GROUP BY ALL FETCH FIRST 5 ROWS ONLY", [("a", "y"), ("b", "y"), ("c", "y")]),
    ("SELECT grp FROM {t} GROUP BY grp FETCH FIRST 3 ROWS ONLY", GROUPS),
    ("SELECT DISTINCT grp FROM {t} LIMIT 3", GROUPS),
    ("SELECT DISTINCT ON (grp) grp FROM {t} LIMIT 3", GROUPS),
    ("SELECT grp FROM {t} ORDER BY grp DESC LIMIT 3", [("c",)] * 3),
    ("SELECT grp FROM {t} ORDER BY ALL DESC LIMIT 3", [("c",)] * 3),
    ("SELECT k FROM {t} ORDER BY k DESC LIMIT 2", [(ROWS - 4,), (ROWS - 2,)]),
    ("SELECT grp, count(*) AS n FROM {t} GROUP BY ALL FETCH FIRST 3 ROWS ONLY",
     [("a", ROWS // 6), ("b", ROWS // 6), ("c", ROWS // 6)]),
    ("SELECT count(*) AS n FROM {t} GROUP BY ALL FETCH FIRST 1 ROWS ONLY", [(ROWS // 2,)]),
    ("SELECT EXISTS (SELECT grp FROM {t} GROUP BY ALL) AS e", [(True,)]),
])
def test_the_bound_counts_the_rows_the_statement_makes(lake, principal, sql, expected):
    role, table = PRINCIPALS[principal]
    for route in ROUTES:
        assert rows_of(lake, sql.format(t=table), role, route) == expected, route


@pytest.mark.parametrize("principal", PRINCIPALS)
def test_a_bound_that_is_an_expression_is_taken_of_the_permitted_rows(lake, principal):
    """(``query_sql`` holds its statement to a number of rows of its own, and
    refuses a bound it cannot read as a number.)"""
    role, table = PRINCIPALS[principal]
    for route in ("execute", "fullscan", "stream"):
        rows = rows_of(lake, f"SELECT k FROM {table} LIMIT 2 + 1", role, route)
        assert len(rows) == 3 and all(k % 2 == 0 for (k,) in rows), route


@pytest.mark.parametrize("sql", [
    "SELECT * FROM twins GROUP BY ALL FETCH FIRST 2 ROWS ONLY",
    "SELECT grp, x FROM twins GROUP BY ALL FETCH FIRST 2 ROWS ONLY",
])
def test_rows_that_are_alike_are_grouped_before_they_are_bounded(lake, sql):
    for route in ROUTES:
        rows = rows_of(lake, sql, "sees_y", route)
        assert sorted(row[:2] for row in rows) == [("a", 1), ("b", 2)], route


def test_only_a_plain_select_has_its_bound_in_the_copy(lake, monkeypatch):
    """What the copy is made of: bounded for a statement that hands rows on,
    whole for one that groups them, by GROUP BY ALL as by anything else."""
    materialize = engine_duckdb._materialize_row_policy
    copies = []

    def observe(cursor, database, connection, table, source, alias, base_view):
        copies.append(source)
        return materialize(cursor, database, connection, table, source, alias, base_view)

    monkeypatch.setattr(engine_duckdb, "_materialize_row_policy", observe)
    assert len(rows_of(lake, "SELECT grp FROM by_role FETCH FIRST 3 ROWS ONLY", "sees_y", "execute")) == 3
    assert copies[-1].endswith("LIMIT 3")
    for grouped in ("SELECT grp FROM by_role GROUP BY ALL FETCH FIRST 3 ROWS ONLY",
                    "SELECT DISTINCT grp FROM by_role LIMIT 3",
                    "SELECT grp FROM by_role ORDER BY grp LIMIT 3",
                    "SELECT k FROM by_role LIMIT 2 + 1"):
        rows_of(lake, grouped, "sees_y", "execute")
        assert "LIMIT" not in copies[-1], grouped
    # A count of rows is still made from one constant for each row, grouped or not.
    assert rows_of(lake, "SELECT count(*) AS n FROM by_role GROUP BY ALL", "sees_y", "execute") == [(ROWS // 2,)]
    assert "1 AS row_present" in copies[-1] and "LIMIT" not in copies[-1]
    # And whether there is a row, from one row.
    assert rows_of(lake, "SELECT EXISTS (SELECT grp FROM by_role GROUP BY ALL) AS e", "sees_y", "execute") == [(True,)]
    assert copies[-1].endswith("LIMIT 1")

"""A statement run under its own table names reads only the permitted rows.

A statement with an unnamed select item that holds a subquery over a stored
table is run as the caller wrote it, in a database of its own where each
table name stands for a view (``engine.duckdb._bind_original_relations``):
that keeps DuckDB's own names for the unnamed items.  The view has to be the
one this read was authorized to see.  Under a row filter that is the copy of
the permitted rows, which the reader puts in the table's place only after it
has made it; a reader that bound the name before that step would show every
row, and no test read this route under a row filter.

Expected values are worked out from the rows written.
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


@pytest.fixture(autouse=True)
def _fresh_engine():
    engine_duckdb.reset_shared_duckdb_state()
    yield
    engine_duckdb.reset_shared_duckdb_state()


@pytest.fixture
def lake():
    name = f"names_{uuid4().hex[:8]}"
    SuperTable(name, ORG)
    writer = DataWriter(name, ORG)
    # The greatest v is in the row the filters hide.
    rows = pl.DataFrame({"id": [1, 2, 3], "region": ["eu", "us", "eu"], "v": [10, 30, 20]})
    for table in ("by_role", "by_share", "nothing_seen"):
        writer.write(ADMIN, table, rows, [])
    manager = RoleManager(name, ORG, actor_role_name=ADMIN)

    def only(region):
        return [{"region": {"operation": "=", "type": "value", "value": region}}]

    manager.create_role({"role": "reader", "role_name": "eu", "tables": {
        "by_role": {"filters": only("eu")}, "nothing_seen": {"filters": only("nowhere")},
    }})
    manager.create_role({"role": "reader", "role_name": "eu_ids", "tables": {
        "by_role": {"columns": ["id", "v"], "filters": only("eu")},
    }})
    catalog = RedisCatalog()
    leaf = catalog.get_leaf(ORG, name, "by_share")
    catalog.set_leaf_payload_cas(
        ORG, name, "by_share", {**leaf["payload"], "_row_filter": "region = 'eu'"}, leaf["path"])
    return name


def rows_of(lake, sql, role, route):
    if route == "query_sql":
        _columns, rows, _meta = query_sql(ORG, lake, sql, 1000, engine.DUCKDB, role)
        return [tuple(row) for row in rows]
    reader = DataReader(lake, ORG, sql)
    if route == "stream":
        with reader.stream(role, engine=engine.DUCKDB) as handle:
            return [tuple(row.values()) for batch in handle.batches() for row in batch.to_pylist()]
    frame, status, message = reader.execute(role, engine=engine.DUCKDB, fullscan=(route == "fullscan"))
    assert status is Status.OK, message
    return frame.rows()


ROUTES = ("execute", "fullscan", "stream", "query_sql")
#: Each has a select item without an alias that reads the stored table in a subquery.
STATEMENTS = [
    ("SELECT id, (SELECT max(v) FROM {t}) FROM {t} ORDER BY id", [(1, 20), (3, 20)]),
    ("SELECT (SELECT count(*) FROM {t})", [(2,)]),
    ("SELECT (SELECT max(v) FROM {t})", [(20,)]),
    ("SELECT a.id, (SELECT max(b.v) FROM {t} b WHERE b.id <> a.id) FROM {t} a ORDER BY a.id", [(1, 20), (3, 10)]),
    ("SELECT (SELECT count(*) FROM {t} x WHERE x.v >= y.v) FROM {t} y ORDER BY 1", [(1,), (2,)]),
    ("SELECT EXISTS (SELECT 1 FROM {t} WHERE v = 30)", [(False,)]),
    ("SELECT EXISTS (SELECT 1 FROM {t})", [(True,)]),
    ("SELECT id IN (SELECT id FROM {t} WHERE v > 15) FROM {t} ORDER BY id", [(False,), (True,)]),
]


@pytest.mark.parametrize("principal", ["a role's filter", "a share's filter", "a role's filter and column list"])
@pytest.mark.parametrize("sql,expected", STATEMENTS)
def test_the_tables_name_stands_for_the_permitted_rows(lake, principal, sql, expected):
    role, table = {"a role's filter": ("eu", "by_role"), "a share's filter": (ADMIN, "by_share"),
                   "a role's filter and column list": ("eu_ids", "by_role")}[principal]
    for route in ROUTES:
        assert rows_of(lake, sql.format(t=table), role, route) == expected, route


def test_a_table_with_no_permitted_row_has_none_under_its_own_name(lake):
    for route in ROUTES:
        assert rows_of(lake, "SELECT EXISTS (SELECT 1 FROM nothing_seen)", "eu", route) == [(False,)], route
        assert rows_of(lake, "SELECT (SELECT count(*) FROM nothing_seen)", "eu", route) == [(0,)], route


def test_the_same_statements_read_every_row_where_nothing_is_filtered(lake):
    """What the tests above stand on: read by superadmin, the hidden row shows in each answer."""
    assert rows_of(lake, "SELECT id, (SELECT max(v) FROM by_role) FROM by_role ORDER BY id", ADMIN, "execute") == [
        (1, 30), (2, 30), (3, 30)]
    assert rows_of(lake, "SELECT EXISTS (SELECT 1 FROM by_role WHERE v = 30)", ADMIN, "execute") == [(True,)]
    assert rows_of(lake, "SELECT EXISTS (SELECT 1 FROM nothing_seen)", ADMIN, "execute") == [(True,)]

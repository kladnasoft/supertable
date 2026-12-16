"""What the caller's own statement raises under a row filter is told as DuckDB says it.

A read held to some rows of a table by a row filter, a role's or a share's,
is told ``Could not read the data files for table alias '<table>'.`` when the
table's files cannot be read while its view is made, before the copy of the
permitted rows (``_told_of_files``).  That holds for the set-up alone.  The
caller's statement runs over the copy, which holds only permitted rows, so
what it raises names no hidden value and is the caller's own mistake: a cast
of a permitted row's text that is no number is told as DuckDB tells it, a
``Conversion Error`` with the value, as it is told to a caller no filter
holds.  Telling it as a file error would send the caller to look for damaged
files that are not there.

Every permitted row's ``g`` is a letter or a number; every hidden row's is a
number, so the cast fails on a permitted row and on no hidden one.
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
#: principal -> (who reads, the table it reads)
PRINCIPALS = {
    "a role's filter": ("eu", "by_role"),
    "a share's filter": (ADMIN, "by_share"),
    "no filter": (ADMIN, "unfiltered"),
}
STATEMENTS = (
    "SELECT CAST(g AS INTEGER) AS c FROM {t}",
    "SELECT k FROM {t} WHERE CAST(g AS INTEGER) > 3",
    "SELECT k FROM {t} ORDER BY CAST(g AS INTEGER)",
)
ROUTES = ("execute", "fullscan", "stream", "query_sql")


@pytest.fixture(autouse=True)
def _fresh_engine():
    engine_duckdb.reset_shared_duckdb_state()
    yield
    engine_duckdb.reset_shared_duckdb_state()


@pytest.fixture
def lake():
    name = f"own_{uuid4().hex[:8]}"
    SuperTable(name, ORG)
    writer = DataWriter(name, ORG)
    frame = pl.DataFrame({
        "k": list(range(12)),
        "region": ["eu", "us"] * 6,
        "g": ["a" if k % 4 == 0 else str(k) for k in range(12)],
    })
    for table in ("by_role", "by_share", "unfiltered"):
        writer.write(ADMIN, table, frame, [])
    RoleManager(name, ORG, actor_role_name=ADMIN).create_role({
        "role": "reader", "role_name": "eu",
        "tables": {"by_role": {"filters": [{"region": {"operation": "=", "type": "value", "value": "eu"}}]}},
    })
    catalog = RedisCatalog()
    leaf = catalog.get_leaf(ORG, name, "by_share")
    catalog.set_leaf_payload_cas(ORG, name, "by_share", {**leaf["payload"], "_row_filter": "region = 'eu'"}, leaf["path"])
    return name


def failure_of(lake, sql, role, route):
    """The text a read that fails is given."""
    if route in ("execute", "fullscan"):
        frame, status, message = DataReader(lake, ORG, sql).execute(
            role, engine=engine.DUCKDB, fullscan=(route == "fullscan"))
        assert status is Status.ERROR and frame.is_empty(), (route, sql)
        return message
    with pytest.raises(Exception) as raised:
        if route == "stream":
            with DataReader(lake, ORG, sql).stream(role, engine=engine.DUCKDB) as handle:
                list(handle.batches())
        else:
            query_sql(ORG, lake, sql, 1000, engine.DUCKDB, role)
    return str(raised.value)


@pytest.mark.parametrize("principal", PRINCIPALS)
def test_a_cast_of_a_permitted_rows_text_is_told_as_duckdb_tells_it(lake, principal):
    role, table = PRINCIPALS[principal]
    for sql in STATEMENTS:
        for route in ROUTES:
            message = failure_of(lake, sql.format(t=table), role, route)
            assert "Conversion Error" in message and "'a'" in message, (route, sql, message)
            assert "Could not read the data files" not in message, (route, sql, message)

"""A caller's expression never runs on a row a row filter hides (B52).

A share's row filter that DuckDB cannot apply in the scan (``id % 3 = 0``)
was the WHERE of a plain view.  DuckDB merged it with the caller's own
predicate into one filter and ran the caller's predicate first: a ``CAST``
that fails on a hidden row's text failed the read, and the error named the
hidden value (``Could not convert string 'SEALED-0001-q' to INT32``).  It
took a join by the filter's column to bring that plan about; a single table
did not, which is why a test over one table and a role's filter passed with
no barrier at all.

The caller's statement now runs over a copy of the permitted rows, so no
expression of it meets another row, wherever in the statement it stands.

Every visible row's ``secret`` is the text of a year; every hidden row's is
not.  Each statement below casts ``secret`` to a whole number, or with it to a
date, and so can be answered exactly when nothing of it runs on a hidden row.
(DuckDB plans the two casts in different places: without the barrier the cast
to a date in a join condition runs first, and the cast to a number does not.)
Expected values are worked out from the rows written.

In every run of these statements without the copy, DuckDB applied a role's
filter before the caller's cast, whatever the filter was (an equality, ILIKE,
NOT LIKE, an OR of two columns, a column against another): no role's read
showed a hidden value.  What the statements answer under a role therefore
cannot tell whether the copy was made; that the read ran over one is asked of
the read itself, under a role and under a share alike.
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
IDS = list(range(1, 13))
SEEN = [i for i in IDS if i % 3 == 0]
YEAR = "CAST(b.secret AS INTEGER)"
DAY = "CAST(b.secret || '-01-01' AS DATE)"
KNOWN = f"({YEAR} > 0 AND {DAY} IS NOT NULL)"
#: A value the whole statement can be ordered, or bounded, by: how many
#: permitted rows there are, counted through the join that brings the plan
#: about.
COUNTED = f"(SELECT count(*) FROM ids x JOIN {{t}} b ON x.id = b.id WHERE {KNOWN})"


@pytest.fixture(autouse=True)
def _fresh_engine():
    engine_duckdb.reset_shared_duckdb_state()
    yield
    engine_duckdb.reset_shared_duckdb_state()


@pytest.fixture
def lake():
    name = f"hidden_{uuid4().hex[:8]}"
    SuperTable(name, ORG)
    writer = DataWriter(name, ORG)
    accounts = pl.DataFrame({
        "id": IDS,
        "kind": ["seen" if i in SEEN else "hidden" for i in IDS],
        "secret": ["1999" if i in SEEN else f"SEALED-{i:04d}-q" for i in IDS],
    })
    writer.write(ADMIN, "acct", accounts, [])          # the share's filter, read by superadmin
    writer.write(ADMIN, "acct_role", accounts, [])     # a role's filter
    writer.write(ADMIN, "ids", pl.DataFrame({"id": IDS}), [])
    catalog = RedisCatalog()
    leaf = catalog.get_leaf(ORG, name, "acct")
    catalog.set_leaf_payload_cas(ORG, name, "acct", {**leaf["payload"], "_row_filter": "id % 3 = 0"}, leaf["path"])
    RoleManager(name, ORG, actor_role_name=ADMIN).create_role({
        "role": "reader", "role_name": "sees_some", "tables": {
            "acct_role": {"filters": [{"kind": {"operation": "=", "type": "value", "value": "seen"}}]},
            "ids": {},
        },
    })
    return name


def read(lake, sql, role, route):
    """The rows, or the failure's text."""
    try:
        if route == "query_sql":
            _columns, rows, _meta = query_sql(ORG, lake, sql, 1000, engine.DUCKDB, role)
            return [tuple(row) for row in rows]
        reader = DataReader(lake, ORG, sql)
        if route == "stream":
            with reader.stream(role, engine=engine.DUCKDB) as handle:
                return [tuple(row.values()) for batch in handle.batches() for row in batch.to_pylist()]
        frame, status, message = reader.execute(role, engine=engine.DUCKDB, fullscan=(route == "fullscan"))
        return frame.rows() if status is Status.OK else f"refused: {message}"
    except Exception as error:  # noqa: BLE001 - the text is what is judged
        return f"refused: {error}"


COUNT = [(len(SEEN),)]
IN_ORDER = [(i,) for i in SEEN]
#: where the cast stands -> (statement, expected rows, the routes it is read on)
EVERYWHERE = ("execute", "fullscan", "stream", "query_sql")
STATEMENTS = {
    "in WHERE, over a join by the filter's column": (
        f"SELECT count(*) AS n FROM ids a JOIN {{t}} b ON a.id = b.id WHERE {KNOWN}", COUNT, EVERYWHERE),
    "in a join condition": (
        f"SELECT count(*) AS n FROM ids a JOIN {{t}} b ON a.id = b.id AND {KNOWN}", COUNT, EVERYWHERE),
    "in a join of the table with itself": (
        f"SELECT count(*) AS n FROM {{t}} a JOIN {{t}} b ON a.id = b.id AND {KNOWN}", COUNT, EVERYWHERE),
    "in a subquery another table is filtered by": (
        f"SELECT count(*) AS n FROM ids a WHERE a.id IN (SELECT b.id FROM {{t}} b WHERE {KNOWN})", COUNT, EVERYWHERE),
    "in WHERE, over the table alone": (
        f"SELECT count(*) AS n FROM {{t}} b WHERE {KNOWN}", COUNT, EVERYWHERE),
    "in ORDER BY": (
        f"SELECT b.id FROM ids a JOIN {{t}} b ON a.id = b.id ORDER BY {DAY}, {YEAR}, b.id", IN_ORDER, EVERYWHERE),
    "in a window": (
        f"SELECT b.id, row_number() OVER (ORDER BY {DAY}, {YEAR}, b.id) AS place "
        f"FROM ids a JOIN {{t}} b ON a.id = b.id ORDER BY place",
        [(i, place) for place, i in enumerate(SEEN, 1)], EVERYWHERE),
    "in an ORDER BY subquery": (
        f"SELECT a.id FROM ids a WHERE a.id < 3 ORDER BY {COUNTED}, a.id DESC", [(2,), (1,)], EVERYWHERE),
    "in a window's subquery": (
        f"SELECT a.id, row_number() OVER (ORDER BY {COUNTED}, a.id DESC) AS place FROM ids a WHERE a.id < 3 ORDER BY a.id",
        [(1, 2), (2, 1)], EVERYWHERE),
    "in the select list": (
        f"SELECT b.id, {YEAR} AS number FROM ids a JOIN {{t}} b ON a.id = b.id ORDER BY b.id",
        [(i, 1999) for i in SEEN], EVERYWHERE),
    # ``query_sql`` holds its statement to a number of rows of its own, and
    # refuses a bound it cannot read as a number, on every table.
    "in a LIMIT expression": (
        f"SELECT a.id FROM ids a ORDER BY a.id LIMIT {COUNTED}",
        [(i,) for i in IDS[:len(SEEN)]], ("execute", "fullscan", "stream")),
    "in an OFFSET expression": (
        f"SELECT a.id FROM ids a ORDER BY a.id LIMIT 2 OFFSET {COUNTED}",
        [(i,) for i in IDS[len(SEEN):len(SEEN) + 2]], ("execute", "fullscan", "stream")),
}


@pytest.mark.parametrize("principal", ["a share's filter", "a role's filter"])
@pytest.mark.parametrize("where", STATEMENTS)
def test_a_cast_that_fails_on_a_hidden_value_meets_only_permitted_rows(lake, principal, where, monkeypatch):
    role, table = {"a share's filter": (ADMIN, "acct"), "a role's filter": ("sees_some", "acct_role")}[principal]
    template, expected, routes = STATEMENTS[where]
    # (A release that made no copy has no ``_materialize_row_policy``: its
    # reads are judged all the same, and none of them is seen to copy.)
    materialize = getattr(engine_duckdb, "_materialize_row_policy", None)
    copied = []

    def observe(cursor, database, connection, copy, source, alias, base_view=None):
        copied.append(alias)
        return materialize(cursor, database, connection, copy, source, alias, base_view)

    if materialize is not None:
        monkeypatch.setattr(engine_duckdb, "_materialize_row_policy", observe)
    for route in routes:
        copied.clear()
        got = read(lake, template.format(t=table), role, route)
        assert "SEALED" not in str(got), (route, "the failure names a hidden row's value")
        assert got == expected, route
        assert copied, (route, "the statement was not run over a copy of the permitted rows")


def test_the_cast_does_fail_where_nothing_is_hidden(lake):
    """What the test above stands on: read without a filter, the hidden rows' text fails the cast."""
    for name, (template, _expected, routes) in STATEMENTS.items():
        got = read(lake, template.format(t="acct_role"), ADMIN, routes[0])
        assert isinstance(got, str) and "SEALED" in got, name

"""
PIVOT and UNPIVOT in FROM are answered, for what the role may see.

They were refused (``PIVOT is not permitted on the read path``).  What has to
hold for them (``utils.engine_reading._Walk._pivot``):

  * the rows are grouped by every column that is not used up, so the table is
    read with all the columns the role may see, and no other;
  * a condition on what the PIVOT makes leaves out no file of the table;
  * a hidden column cannot be turned, aggregated or grouped by, and a row the
    role may not see is in no sum;
  * upper and lower case are one, as in every comparison of the reader, for
    many values too.

The expected rows are made in Python from the rows written.
"""
from __future__ import annotations

import re
import uuid

import polars as pl
import pytest

from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.rbac.role_manager import RoleManager
from supertable.super_table import SuperTable
from tests.characterization.raw_files_oracle import ORG

ADMIN, CLERK = "superadmin", "clerk"
STATES = ("new", "paid", "New", None)
ROWS = [{"id": n, "cust": n % 3, "st": STATES[n % 4], "amt": n * 7 % 11, "q1": n % 5 or None, "q2": n % 2,
         "secret": f"s{n % 2}", "tenant": n % 5 % 2} for n in range(24)]
GONE = {2, 13}
MANY = ", ".join(f"'v{n}'" for n in range(40))


@pytest.fixture
def lake():
    sup = f"pivot_{uuid.uuid4().hex[:10]}"
    SuperTable(sup, ORG)
    writer = DataWriter(super_name=sup, organization=ORG)
    schema = {name: pl.Int64 for name in ROWS[0]} | {"st": pl.String, "secret": pl.String}
    for start in (0, 8, 16):
        writer.write(ADMIN, "orders", pl.DataFrame(ROWS[start:start + 8], schema=schema), [])
    writer.write(ADMIN, "orders", pl.DataFrame({"id": sorted(GONE)}), ["id"], delete_only=True)
    writer.write(ADMIN, "vault", pl.DataFrame({"cust": [1], "st": ["new"], "amt": [999]}), [])
    writer.write(ADMIN, "customers", pl.DataFrame({"cust": [0, 1, 7], "name": ["ann", "bob", "zed"]}), [])
    RoleManager(sup, ORG, actor_role_name=ADMIN).create_role({"role": "reader", "role_name": CLERK, "tables": {
        "orders": {"columns": [name for name in ROWS[0] if name != "secret"],
                   "filters": {"tenant": {"operation": "=", "type": "value", "value": "1"}}},
        "customers": {"columns": ["*"], "filters": ["*"]}}})
    return sup


def read(sup, sql, role):
    try:
        frame, status, message = DataReader(super_name=sup, organization=ORG, query=sql).execute(
            role_name=role, engine=engine.DUCKDB)
    except PermissionError as refused:
        return str(refused)
    return sorted(frame.rows(), key=repr) if str(status).endswith("OK") else str(message)


def seen_by(role):
    return [row for row in ROWS if row["id"] not in GONE and (role == ADMIN or row["tenant"] == 1)]


def turned(rows, by, values, value=lambda row: row["amt"]):
    """One row for each *by*: the sum of *value* for each of *values*."""
    groups = {}
    for row in rows:
        sums = groups.setdefault(tuple(row[name] for name in by), [None] * len(values))
        for at, wanted in enumerate(values):
            if row["st"] is not None and row["st"].lower() == wanted.lower():
                sums[at] = (sums[at] or 0) + value(row)
    return sorted(((*key, *sums) for key, sums in groups.items()), key=repr)


@pytest.mark.parametrize("role", [ADMIN, CLERK])
@pytest.mark.parametrize("sql, by", [
    ("SELECT * FROM orders PIVOT (sum(amt) FOR st IN ('new', 'paid') GROUP BY cust)", ["cust"]),
    ("SELECT * FROM (SELECT cust, st, amt FROM orders) PIVOT (sum(amt) FOR st IN ('new', 'paid'))", ["cust"]),
    ("SELECT cust, a, b FROM (SELECT cust, st, amt FROM orders) PIVOT (sum(amt) FOR st IN ('NEW' AS a, 'paid' AS b))",
     ["cust"]),
    ("WITH o AS (SELECT cust, st, amt FROM orders) SELECT p.cust, p.new, p.paid FROM o "
     "PIVOT (sum(amt) FOR st IN ('new', 'paid')) AS p", ["cust"]),
    ("SELECT q2, cust, \"new\", paid FROM (SELECT * FROM orders) PIVOT (sum(amt) FOR st IN ('new', 'paid') "
     "GROUP BY cust, q2)", ["q2", "cust"]),
    ("SELECT id, \"new\", paid FROM orders PIVOT (sum(amt) FOR st IN ('new', 'paid'))", ["id"]),
    (f"SELECT cust, \"new\", paid FROM orders PIVOT (sum(amt) FOR st IN ({MANY}, 'new', 'paid') GROUP BY cust)",
     ["cust"]),
])
def test_a_pivot(lake, role, sql, by):
    assert read(lake, sql, role) == turned(seen_by(role), by, ["new", "paid"])


@pytest.mark.parametrize("role", [ADMIN, CLERK])
def test_a_condition_on_what_a_pivot_makes_leaves_out_no_row_of_the_table(lake, role):
    """The sum of a customer is over all files, whatever is asked of it."""
    pivot = "PIVOT (sum(amt) FOR st IN ('new' AS amt, 'paid') GROUP BY cust)"
    expected = [row for row in turned(seen_by(role), ["cust"], ["new", "paid"]) if row[1] is not None and row[1] > 10]
    assert expected
    assert read(lake, f"SELECT * FROM orders {pivot} WHERE amt > 10", role) == expected
    assert read(lake, f"SELECT count(*) FROM orders {pivot} WHERE amt > 10", role) == [(len(expected),)]


@pytest.mark.parametrize("role", [ADMIN, CLERK])
def test_a_condition_on_the_rows_that_are_turned(lake, role):
    rows = [row for row in seen_by(role) if row["id"] >= 16]
    assert read(lake, "SELECT * FROM (SELECT cust, st, amt FROM orders WHERE id >= 16) "
                      "PIVOT (sum(amt) FOR st IN ('new'))", role) == turned(rows, ["cust"], ["new"])


@pytest.mark.parametrize("role", [ADMIN, CLERK])
def test_a_pivot_beside_another_table(lake, role):
    made = {row[0]: row[1] for row in turned(seen_by(role), ["cust"], ["new"])}
    assert read(lake, "SELECT name, a FROM customers LEFT JOIN (SELECT cust AS c, st, amt FROM orders) "
                      "PIVOT (sum(amt) FOR st IN ('new' AS a)) p ON p.c = customers.cust", role) == sorted(
        [(name, made.get(cust)) for cust, name in ((0, "ann"), (1, "bob"), (7, "zed"))], key=repr)


@pytest.mark.parametrize("role", [ADMIN, CLERK])
@pytest.mark.parametrize("source", ["orders", "(SELECT id, q1, q2 FROM orders)", "(SELECT * FROM orders) o"])
def test_an_unpivot(lake, role, source):
    expected = [(row["id"], name, row[name]) for row in seen_by(role) for name in ("q1", "q2")]
    sql = f"SELECT id, name, val FROM {source} UNPIVOT {{}} (val FOR name IN (q1, q2))"
    assert read(lake, sql.format("INCLUDE NULLS"), role) == sorted(expected, key=repr)
    assert read(lake, sql.format(""), role) == sorted([row for row in expected if row[2] is not None], key=repr)


def test_every_column_shown_is_one_the_role_may_see(lake):
    sql = "SELECT * FROM orders PIVOT (sum(amt) FOR st IN ('new', 'paid'))"
    for role, names in ((ADMIN, {"secret"}), (CLERK, set())):
        frame, _, _ = DataReader(super_name=lake, organization=ORG, query=sql).execute(
            role_name=role, engine=engine.DUCKDB)
        assert set(frame.columns) == {"id", "cust", "q1", "q2", "tenant", "new", "paid"} | names


@pytest.mark.parametrize("sql", [
    "SELECT * FROM orders PIVOT (max(secret) FOR st IN ('new') GROUP BY cust)",
    "SELECT * FROM orders PIVOT (sum(amt) FOR secret IN ('s0', 's1') GROUP BY cust)",
    "SELECT * FROM orders PIVOT (sum(amt) FOR st IN ('new') GROUP BY secret)",
    "SELECT cust, \"new\" FROM (SELECT cust, st, secret FROM orders) PIVOT (max(secret) FOR st IN ('new'))",
    "SELECT * FROM (PIVOT orders ON st IN ('new') USING max(secret) GROUP BY cust)",
    "SELECT * FROM orders UNPIVOT (val FOR name IN (secret, st))",
    "SELECT val FROM orders UNPIVOT (val FOR name IN (COLUMNS('sec.*')))",
    "SELECT * FROM orders PIVOT (max(__rowid__) FOR st IN ('new') GROUP BY cust)",
    "SELECT * FROM vault PIVOT (sum(amt) FOR st IN ('new'))",
    "SELECT * FROM customers JOIN vault PIVOT (sum(amt) FOR st IN ('new')) p ON true",
    "SELECT * FROM orders PIVOT (sum((SELECT max(amt) FROM vault)) FOR st IN ('new') GROUP BY cust)",
])
def test_what_the_role_may_not_see_is_refused(lake, sql):
    refused = read(lake, sql, CLERK)
    assert isinstance(refused, str), refused
    assert any(said in refused for said in ("permission", "not found", "no matching", "No matching")), refused
    # (An error quotes the name of a view, which has random hexadecimal digits.)
    assert not re.search(r"\b999\b", refused) and "s1" not in refused.replace("'s1'", "")

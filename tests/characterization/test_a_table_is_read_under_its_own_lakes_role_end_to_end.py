"""
A table is read under the role of its own SuperTable.

A query read through one SuperTable may name a table of another
(``other.orders``).  Roles are kept for each SuperTable, and the role a
reader gave was looked up once, in the reader's own: every table of the query
was then held to that role by its simple name, whichever SuperTable it was
in.

  * A role of ``lake_a`` that grants ``*`` read ``lake_b.salaries``: a table
    of a lake in which that role does not exist.
  * A row filter the role has for ``lake_a.orders`` was what filtered
    ``lake_b.orders``; ``lake_b``'s own restriction on the role of that name
    was never asked.

Each SuperTable a query names is asked for the role of that name now, and
answers what it would answer a reader of its own.  The reader's SuperTable is
still asked first, and refuses what it always refused.

Here the real writer, reader and role store run over the hermetic fake Redis.
"""
from __future__ import annotations

import uuid

import polars as pl
import pytest

from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.rbac.role_manager import RoleManager
from supertable.super_table import SuperTable
from tests.characterization.raw_files_oracle import ORG, rows_of

ADMIN = "superadmin"
EU = [{"region": {"operation": "=", "type": "value", "value": "EU"}}]


@pytest.fixture
def lakes():
    a, b = f"lake_a_{uuid.uuid4().hex[:8]}", f"lake_b_{uuid.uuid4().hex[:8]}"
    for sup in (a, b):
        SuperTable(sup, ORG)
    rows = lambda who: {"k": [1, 2], "region": ["EU", "US"], "v": [f"{who}-eu", f"{who}-us"]}
    DataWriter(super_name=a, organization=ORG).write(
        role_name=ADMIN, simple_name="orders", data=pl.DataFrame(rows("a")), overwrite_columns=[])
    writer_b = DataWriter(super_name=b, organization=ORG)
    writer_b.write(role_name=ADMIN, simple_name="orders", data=pl.DataFrame(rows("b")),
                   overwrite_columns=[])
    writer_b.write(role_name=ADMIN, simple_name="salaries", overwrite_columns=[],
                   data=pl.DataFrame({"k": [1], "region": ["US"], "v": ["b-secret"]}))

    roles_a = RoleManager(super_name=a, organization=ORG, actor_role_name=ADMIN)
    roles_b = RoleManager(super_name=b, organization=ORG, actor_role_name=ADMIN)
    everything = {"*": {"columns": ["*"], "filters": ["*"]}}
    # of lake A only
    roles_a.create_role({"role_name": "a_all", "role": "reader", "tables": everything})
    roles_a.create_role({"role_name": "a_eu", "role": "reader", "tables": {
        "orders": {"columns": ["*"], "filters": EU}}})
    # of lake B only
    roles_b.create_role({"role_name": "b_only", "role": "reader", "tables": everything})
    # of both, and not the same in both
    roles_a.create_role({"role_name": "analyst", "role": "reader", "tables": everything})
    roles_b.create_role({"role_name": "analyst", "role": "reader", "tables": {
        "orders": {"columns": ["k", "region"], "filters": EU}}})
    return a, b


def execute(sup, sql, role):
    return DataReader(super_name=sup, organization=ORG, query=sql).execute(
        role_name=role, engine=engine.DUCKDB)


def read(sup, sql, role):
    frame, status, message = execute(sup, sql, role)
    assert str(status).endswith("OK"), f"{message} :: {sql}"
    return rows_of(frame)


@pytest.mark.parametrize("role,table", [
    ("a_all", "salaries"), ("a_all", "orders"), ("a_eu", "orders"), ("a_eu", "salaries"),
])
def test_a_role_of_one_lake_reads_no_table_of_another(lakes, role, table):
    a, b = lakes
    with pytest.raises(PermissionError, match=f"under the role '{role}' of that SuperTable"):
        execute(a, f"SELECT * FROM {b}.{table}", role)
    # joined with a table the role may read, too
    with pytest.raises(PermissionError, match=b):
        execute(a, f"SELECT o.k FROM orders o JOIN {b}.{table} x ON x.k = o.k", role)
    # and that is what the other lake says to a reader of its own
    with pytest.raises(PermissionError, match="Invalid or nonexistent role"):
        execute(b, f"SELECT * FROM {table}", role)


def test_a_table_of_another_lake_is_held_to_that_lakes_role(lakes):
    """``analyst`` reads everything in lake A, and two columns of the EU rows
    of ``orders`` in lake B: through either lake."""
    a, b = lakes
    in_b = read(b, "SELECT * FROM orders", "analyst")
    assert in_b == [(1, "EU")]
    assert read(a, f"SELECT * FROM {b}.orders", "analyst") == in_b
    assert read(a, "SELECT * FROM orders", "analyst") == [(1, "EU", "a-eu"), (2, "US", "a-us")]
    # each table of one query under its own lake's role
    assert read(a, f"SELECT o.k, o.v, x.region FROM orders o JOIN {b}.orders x ON x.k = o.k",
                "analyst") == [(1, "a-eu", "EU")]
    # what lake B does not let the role read stays unread through lake A
    with pytest.raises(PermissionError, match="v"):
        execute(a, f"SELECT x.v FROM {b}.orders x", "analyst")
    with pytest.raises(PermissionError, match="salaries"):
        execute(a, f"SELECT * FROM {b}.salaries", "analyst")


def test_the_readers_own_lake_refuses_what_it_always_refused(lakes):
    a, b = lakes
    # no such role in the reader's lake, whichever lake the table is in
    with pytest.raises(PermissionError, match="Invalid or nonexistent role: b_only"):
        execute(a, f"SELECT * FROM {b}.orders", "b_only")
    with pytest.raises(PermissionError, match="Invalid or nonexistent role: nobody"):
        execute(a, "SELECT * FROM orders", "nobody")
    # and reads what it always read
    assert read(a, "SELECT * FROM orders", "a_eu") == [(1, "EU", "a-eu")]
    assert read(a, "SELECT * FROM orders", "a_all") == [(1, "EU", "a-eu"), (2, "US", "a-us")]


def test_a_role_that_both_lakes_leave_unrestricted_reads_across(lakes):
    """``superadmin`` is made with every lake."""
    a, b = lakes
    assert read(a, f"SELECT o.v, x.v FROM orders o JOIN {b}.orders x ON x.k = o.k", ADMIN) == [
        ("a-eu", "b-eu"), ("a-us", "b-us")]
    assert read(a, f"SELECT v FROM {b}.salaries", ADMIN) == [("b-secret",)]

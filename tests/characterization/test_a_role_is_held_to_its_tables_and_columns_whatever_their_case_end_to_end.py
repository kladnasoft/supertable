"""
A role is held to its tables and its columns whatever case they are written
in, through the public reader.

Two ways in which it was not:

* **A column that differs from an allowed one in a letter outside A to Z.**
  ``inner_t`` has ``é`` (public) and ``É`` (secret): two columns to the
  engine.  A role allowed ``["k", "é"]`` read ``É`` with a query that named
  it without its table beside the allowed one: the role's view was asked for
  its names under a collation that takes the two for one.
  (``supertable/engine/tests/test_a_column_name_is_compared_on_its_bytes.py``)

* **A table entry written in another case.**  A role written
  ``{"Orders": <restricted>, "*": <everything>}`` read every column and row
  of ``orders``: the entry was looked for by its exact spelling, and a
  table's name is always in lower case.
  (``supertable/rbac/tests/test_a_roles_table_entry_is_found_without_regard_to_case.py``)

Here the real writer makes the tables, ``RoleManager`` the roles, and the
real reader reads under them.
"""
from __future__ import annotations

import uuid

import polars as pl
import pytest

from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.rbac.role_manager import RoleManager
from supertable.super_table import SuperTable
from tests.characterization.raw_files_oracle import ORG

ADMIN = "superadmin"


def attempt(sup, sql, role):
    """``("ok", rows, columns)`` or ``("refused", message, [])``: a read the
    reader refuses comes back as an error status or as ``PermissionError``."""
    try:
        frame, status, message = DataReader(super_name=sup, organization=ORG, query=sql).execute(
            role_name=role, engine=engine.DUCKDB)
    except PermissionError as refused:
        return "refused", str(refused), []
    if str(status).endswith("OK"):
        return "ok", sorted(frame.rows()), frame.columns
    return "refused", str(message), []


def roles(sup, **definitions):
    manager = RoleManager(super_name=sup, organization=ORG, actor_role_name=ADMIN)
    for name, tables in definitions.items():
        manager.create_role({"role_name": name, "role": "reader", "tables": tables})


# ---------------------------------------------------------------------------
# A column that differs from an allowed one in a letter outside A to Z
# ---------------------------------------------------------------------------

@pytest.fixture
def secret():
    sup = f"case_{uuid.uuid4().hex[:10]}"
    SuperTable(sup, ORG)
    writer = DataWriter(super_name=sup, organization=ORG)
    writer.write(role_name=ADMIN, simple_name="inner_t", overwrite_columns=["k"], data=pl.DataFrame(
        {"k": [1, 2, 3], "é": ["pub1", "pub2", "pub3"], "É": ["SECRET1", "SECRET2", "SECRET3"]}))
    writer.write(role_name=ADMIN, simple_name="outer_t", overwrite_columns=["k"],
                 data=pl.DataFrame({"k": [1, 2, 3], "w": ["x", "y", "z"]}))
    roles(sup,
          lower={"inner_t": {"columns": ["k", "é"], "filters": ["*"]},
                 "outer_t": {"columns": ["*"], "filters": ["*"]}},
          upper={"inner_t": {"columns": ["k", "É"], "filters": ["*"]},
                 "outer_t": {"columns": ["*"], "filters": ["*"]}})
    return sup


FORBIDDEN = [
    'SELECT i."É" FROM inner_t i',
    'SELECT "É" FROM inner_t',
    'SELECT o.k, (SELECT max("É") FROM inner_t i WHERE i.k = o.k) AS x FROM outer_t o',
    # the reported read: the forbidden name beside the allowed one, both without their table
    'SELECT o.k, (SELECT max("É") FROM inner_t i WHERE i.k = o.k AND "é" IS NOT NULL) AS x FROM outer_t o',
    # and as a condition, which told which row holds a value of the forbidden column
    'SELECT o.k FROM outer_t o WHERE o.k IN (SELECT i.k FROM inner_t i WHERE "É" = \'SECRET2\' AND "é" IS NOT NULL)',
    'SELECT o.k FROM outer_t o JOIN inner_t i ON i.k = o.k WHERE "É" LIKE \'SECRET%\' AND "é" <> \'\'',
]


@pytest.mark.parametrize("sql", FORBIDDEN)
def test_the_column_the_role_may_not_read_is_not_read(secret, sql):
    outcome, got, _columns = attempt(secret, sql, "lower")
    # the fourth was answered with the three secrets, and the fifth with the row that holds SECRET2
    assert outcome == "refused", got


def test_the_columns_the_role_may_read_are_read(secret):
    assert attempt(secret, "SELECT * FROM inner_t", "lower") == (
        "ok", [(1, "pub1"), (2, "pub2"), (3, "pub3")], ["k", "é"])
    assert attempt(secret, 'SELECT o.k, (SELECT max("é") FROM inner_t i WHERE i.k = o.k) AS x '
                           'FROM outer_t o', "lower")[:2] == ("ok", [(1, "pub1"), (2, "pub2"), (3, "pub3")])
    assert attempt(secret, 'SELECT o.k FROM outer_t o WHERE o.k IN '
                           '(SELECT i.k FROM inner_t i WHERE "é" = \'pub2\')', "lower")[:2] == ("ok", [(2,)])


def test_a_role_allowed_the_other_spelling_reads_that_one(secret):
    assert attempt(secret, "SELECT * FROM inner_t", "upper") == (
        "ok", [(1, "SECRET1"), (2, "SECRET2"), (3, "SECRET3")], ["k", "É"])
    assert attempt(secret, 'SELECT i."é" FROM inner_t i', "upper")[0] == "refused"
    outcome, got, _columns = attempt(
        secret, 'SELECT o.k, (SELECT max("é") FROM inner_t i WHERE i.k = o.k AND "É" IS NOT NULL) AS x '
                'FROM outer_t o', "upper")
    assert outcome == "refused" and "pub" not in str(got)


def test_the_admin_reads_both(secret):
    assert attempt(secret, 'SELECT k, "é", "É" FROM inner_t WHERE k = 2', ADMIN)[1] == [(2, "pub2", "SECRET2")]


# ---------------------------------------------------------------------------
# A table entry written in another case
# ---------------------------------------------------------------------------

EU = {"columns": ["k", "region"],
      "filters": [{"region": {"operation": "=", "type": "value", "value": "eu"}}]}
EVERYTHING = {"columns": ["*"], "filters": ["*"]}
ONLY_EU = ("ok", [(1, "eu"), (3, "eu")], ["k", "region"])


@pytest.fixture
def orders():
    sup = f"entry_{uuid.uuid4().hex[:10]}"
    SuperTable(sup, ORG)
    writer = DataWriter(super_name=sup, organization=ORG)
    writer.write(role_name=ADMIN, simple_name="orders", overwrite_columns=["k"], data=pl.DataFrame(
        {"k": [1, 2, 3], "amount": [10, 20, 30], "region": ["eu", "us", "eu"]}))
    writer.write(role_name=ADMIN, simple_name="items", overwrite_columns=["k"],
                 data=pl.DataFrame({"k": [1, 2], "name": ["a", "b"]}))
    roles(sup,
          exact={"orders": EU, "*": EVERYTHING},
          capital={"Orders": EU, "*": EVERYTHING},
          capital_only={"Orders": EU},
          shouting={"ORDERS": EU, "*": EVERYTHING},
          capital_columns={"orders": {"columns": ["K", "Region"], "filters": EU["filters"]}},
          twice={"Orders": EU, "ORDERS": {"columns": ["k"], "filters": ["*"]}, "*": EVERYTHING})
    return sup


@pytest.mark.parametrize("role", ["exact", "capital", "capital_only", "shouting", "capital_columns"])
def test_the_table_is_read_under_its_entry(orders, role):
    """``capital`` and ``shouting`` read all three columns and all three
    rows; ``capital_only`` was refused."""
    assert attempt(orders, "SELECT * FROM orders", role) == ONLY_EU
    assert attempt(orders, "SELECT count(*) AS n FROM orders", role)[1] == [(2,)]
    outcome, got, _columns = attempt(orders, "SELECT k, amount FROM orders", role)
    assert outcome == "refused" and "amount" in got


@pytest.mark.parametrize("role", ["exact", "capital", "shouting"])
def test_another_table_is_read_under_the_wildcard_as_before(orders, role):
    assert attempt(orders, "SELECT * FROM items", role) == ("ok", [(1, "a"), (2, "b")], ["k", "name"])
    assert attempt(orders, "SELECT o.k, i.name FROM orders o JOIN items i ON i.k = o.k", role)[1] == [(1, "a")]


def test_a_table_the_role_has_no_entry_for_is_refused_as_before(orders):
    assert attempt(orders, "SELECT * FROM items", "capital_only")[0] == "refused"


def test_two_entries_for_one_table_cover_it_with_neither(orders):
    outcome, got, _columns = attempt(orders, "SELECT * FROM orders", "twice")
    assert outcome == "refused" and "orders" in got       # read under the wildcard before: every column and row
    assert attempt(orders, "SELECT * FROM items", "twice")[0] == "ok"

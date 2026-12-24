"""
The first rows of something, by ``row_number()``, are those the query asks for.

``supertable/engine/tests/test_the_first_rows_by_row_number_are_those_of_the_query.py``
says what was wrong: a step of DuckDB's optimizer gave the latest order of a
customer who has none as a row of NULLs, and with a condition on a column the
query does not return it gave other rows (a role with a row filter) or an
INTERNAL error (everybody else).

Here the real writer makes the tables and the real reader reads them, for a
user who may see everything, a role with a list of columns and a role with a
row filter; the expected rows are made in Python.
"""
from __future__ import annotations

import datetime as dt
import uuid
from zoneinfo import ZoneInfo

import polars as pl
import pytest

from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.engine import duckdb as engine_duckdb
from supertable.rbac.role_manager import RoleManager
from supertable.super_table import SuperTable
from tests.characterization.engine_zone import engine_in, the_engine_is_given_back  # noqa: F401
from tests.characterization.raw_files_oracle import ORG

ADMIN = "superadmin"
ORDERS = [{"amount": i * 37 % 100, "customer": i * 7 % 5, "id": i, "later": i + 100, "qty": i * 3 % 11,
           "tenant": 1 + i % 2} for i in range(1, 60)]

pytestmark = pytest.mark.usefixtures("the_engine_is_given_back")


@pytest.fixture
def lake():
    sup = f"first_{uuid.uuid4().hex[:10]}"
    SuperTable(sup, ORG)
    writer = DataWriter(super_name=sup, organization=ORG)
    writer.write(ADMIN, "orders", pl.DataFrame(ORDERS), [])
    writer.write(ADMIN, "customers", pl.DataFrame({"customer": [0, 1, 99], "name": ["a", "b", "z"]}), [])
    writer.write(ADMIN, "readings", pl.DataFrame({
        "g": [1, 1, 1, 1], "d": [None, float("nan"), float("nan"), 1.0]}), [])
    roles = RoleManager(sup, ORG, actor_role_name=ADMIN)
    everything = {"columns": ["*"], "filters": ["*"]}
    roles.create_role({"role": "reader", "role_name": "listed", "tables": {
        "orders": {"columns": list(ORDERS[0]), "filters": ["*"]}, "customers": everything, "readings": everything}})
    roles.create_role({"role": "reader", "role_name": "filtered", "tables": {
        "orders": {"columns": ["*"], "filters": {"tenant": {"operation": "=", "type": "value", "value": "1"}}},
        "customers": everything, "readings": everything}})
    return sup


def read(sup, sql, role, **how):
    frame, status, message = DataReader(super_name=sup, organization=ORG, query=sql).execute(
        role_name=role, engine=engine.DUCKDB, **how)
    assert str(status).endswith("OK"), f"{message} :: {sql}"
    return sorted(frame.rows(), key=repr)


def first(rows, count, *columns, key="id", latest=False, of_each=None):
    """The first *count* of *rows* by *key*, of all or of each *of_each*."""
    groups = {}
    for row in sorted(rows, key=lambda row: row[key], reverse=latest):
        groups.setdefault(row.get(of_each), []).append(row)
    return sorted((tuple(row[column] for column in columns)
                   for group in groups.values() for row in group[:count]), key=repr)


@pytest.mark.parametrize("role", [ADMIN, "listed", "filtered"])
def test_the_latest_row_of_nothing_is_no_row(lake, role):
    latest = "row_number() OVER (ORDER BY id DESC)"
    nobody = "FROM orders WHERE customer = 99"
    for sql in (
        f"SELECT id, amount {nobody} QUALIFY {latest} = 1",
        f"SELECT id, amount {nobody} QUALIFY {latest} <= 1",
        f"SELECT id, amount FROM (SELECT *, {latest} AS rn {nobody}) q WHERE rn = 1",
        f"SELECT id FROM (SELECT *, {latest} AS rn {nobody}) WHERE rn < 2",
        f"WITH o AS (SELECT * {nobody}) SELECT id FROM o QUALIFY {latest} = 1",
        f"SELECT o.id, c.name FROM customers c JOIN (SELECT id, customer {nobody} QUALIFY {latest} = 1) o "
        "ON o.id IS NOT DISTINCT FROM NULL",
    ):
        assert read(lake, sql, role) == [], sql
    assert read(lake, f"SELECT count(*) FROM (SELECT id {nobody} QUALIFY {latest} = 1) q", role) == [(0,)]
    assert read(lake, f"SELECT coalesce((SELECT id {nobody} QUALIFY {latest} = 1), -1) AS id", role) == [(-1,)]


@pytest.mark.parametrize("role", [ADMIN, "listed", "filtered"])
@pytest.mark.parametrize("source", [
    "FROM orders", "FROM (SELECT * FROM orders) o", "FROM (SELECT * FROM orders)", "FROM o",
])
def test_the_first_rows_with_a_condition_on_a_column_that_is_not_returned(lake, role, source):
    before = "WITH o AS (SELECT * FROM orders) " if source == "FROM o" else ""
    seen = [row for row in ORDERS if role != "filtered" or row["tenant"] == 1]
    matching = [row for row in seen if row["qty"] > 4]
    for columns in (("amount", "customer", "id"), ("id", "later"), ("customer", "id", "later"), ("id",)):
        names = ", ".join(columns)
        sql = f"{before}SELECT {names} {source} WHERE qty > 4 QUALIFY row_number() OVER "
        assert read(lake, f"{sql}(ORDER BY id DESC) <= 3", role) == first(matching, 3, *columns, latest=True), names
        assert read(lake, f"{sql}(PARTITION BY customer ORDER BY id) = 1", role) == first(
            matching, 1, *columns, of_each="customer"), names


def test_the_first_rows_of_each_group_are_sorted_as_the_window_sorts_them(lake):
    """A NaN is the greatest number and a NULL comes after it."""
    sql = "SELECT CAST(d AS VARCHAR) AS d FROM (SELECT d, row_number() OVER (PARTITION BY g ORDER BY d) AS rn " \
          "FROM readings) q WHERE rn <= 2"
    assert read(lake, sql, ADMIN) == [("1.0",), ("nan",)]


def test_only_a_read_that_needs_it_is_on_a_database_without_the_step(lake):
    latest_of_each = "QUALIFY row_number() OVER (PARTITION BY customer ORDER BY id DESC) = 1"
    for sql in ("SELECT id FROM orders WHERE qty > 4 ORDER BY id LIMIT 3", f"SELECT id FROM orders {latest_of_each}"):
        read(lake, sql, ADMIN)
        assert (len(engine_duckdb._POOL.snapshot()), len(engine_duckdb._WINDOW_POOL.snapshot())) == (1, 0), sql
    for sql in (f"SELECT id FROM orders WHERE qty > 4 {latest_of_each}",
                "SELECT id FROM orders QUALIFY row_number() OVER (ORDER BY id) = 1"):
        read(lake, sql, ADMIN)
        assert (len(engine_duckdb._POOL.snapshot()), len(engine_duckdb._WINDOW_POOL.snapshot())) == (1, 1), sql


def test_a_read_may_need_the_date_guard_too(monkeypatch):
    """Both steps are off for it, on a database that is kept for the next."""
    zone = "Europe/Budapest"
    sup = f"first_{uuid.uuid4().hex[:10]}"
    midnight = dt.datetime(2024, 3, 31, tzinfo=ZoneInfo(zone))
    DataWriter(sup, ORG).write(ADMIN, "z", pl.DataFrame({"id": [1, 2], "customer": [5, 5], "ts": [midnight] * 2}), [])
    engine_in(monkeypatch, zone)
    sql = ("SELECT z.id FROM z JOIN (SELECT DATE '2024-03-31' AS day) d ON z.ts = d.day WHERE customer = {} "
           "QUALIFY row_number() OVER (ORDER BY z.id DESC) = 1")
    assert read(sup, sql.format(5), ADMIN) == [(2,)]
    assert read(sup, sql.format(99), ADMIN) == []
    assert not engine_duckdb._WINDOW_POOL.snapshot() and len(engine_duckdb._DATE_POOL.snapshot()) == 1

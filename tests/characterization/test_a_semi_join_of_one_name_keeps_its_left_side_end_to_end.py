"""
A SEMI or ANTI JOIN of two tables of one name keeps the name of its left side.

    SELECT pid FROM payments p
    WHERE p.cid IN (SELECT cid FROM customers ANTI JOIN risk.customers USING (cid))

asks for the payments of customers who are not on the list of ``risk``, and
gave every payment: both tables were ``customers`` in the statement DuckDB was
given, DuckDB takes the names of the right side away after such a join, by
name, and ``cid`` was then the one of ``payments``.  Without a query around it
the columns were not found, and ``SELECT *`` over a join of three tables came
back without those of ``customers``.

The right side has a name of its own now where the left one has its name too
(``engine_reading._Walk._right_side_apart``).  Here the real writer makes two
lakes and the real reader reads them, for a user who may see everything and
for a role with a row filter; the expected rows are made in Python.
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
CUSTOMERS = {cid: (f"c{cid}", cid % 3) for cid in range(1, 13)}
LISTED = {2: 0, 3: 1, 6: 1, 7: 2, 100: 1}
PAYMENTS = {pid: 1 + pid * 5 % 14 for pid in range(20)}
OTHERS = {3: 30, 4: 40, 7: 70, 20: 200}


@pytest.fixture
def lakes():
    live, risk = f"live_{uuid.uuid4().hex[:8]}", f"risk_{uuid.uuid4().hex[:8]}"
    for lake in (live, risk):
        SuperTable(lake, ORG)
    writer = DataWriter(super_name=live, organization=ORG)
    for part in (range(1, 7), range(7, 13)):
        writer.write(ADMIN, "customers", pl.DataFrame({
            "cid": list(part), "name": [CUSTOMERS[cid][0] for cid in part], "seg": [CUSTOMERS[cid][1] for cid in part],
        }), [])
    writer.write(ADMIN, "payments", pl.DataFrame({"pid": list(PAYMENTS), "cid": list(PAYMENTS.values())}), [])
    writer.write(ADMIN, "others", pl.DataFrame({"cid": list(OTHERS), "w": list(OTHERS.values())}), [])
    for seg in (0, 1, 2):
        some = [cid for cid, value in LISTED.items() if value == seg]
        DataWriter(super_name=risk, organization=ORG).write(
            ADMIN, "customers", pl.DataFrame({"cid": some, "seg": [seg] * len(some)}), [])
    everything = {"columns": ["*"], "filters": ["*"]}
    RoleManager(live, ORG, actor_role_name=ADMIN).create_role({"role": "reader", "role_name": "first", "tables": {
        "customers": {"columns": ["*"], "filters": {"seg": {"operation": "=", "type": "value", "value": "1"}}},
        "payments": everything, "others": everything}})
    RoleManager(risk, ORG, actor_role_name=ADMIN).create_role({
        "role": "reader", "role_name": "first", "tables": {"customers": everything}})
    return live, risk


def execute(lakes, sql, role=ADMIN):
    return DataReader(super_name=lakes[0], organization=ORG, query=sql.replace("risk.", f"{lakes[1]}.")).execute(
        role_name=role, engine=engine.DUCKDB)


def read(lakes, sql, role=ADMIN):
    frame, status, message = execute(lakes, sql, role)
    assert str(status).endswith("OK"), f"{message} :: {sql}"
    return sorted(frame.rows())


@pytest.mark.parametrize("role", [ADMIN, "first"])
@pytest.mark.parametrize("kind", ["SEMI", "ANTI"])
def test_two_lakes_tables_of_one_name(lakes, kind, role):
    seen = {cid: row for cid, row in CUSTOMERS.items() if role == ADMIN or row[1] == 1}
    kept = {cid: row for cid, row in seen.items() if (cid in LISTED) == (kind == "SEMI")}
    joined = f"customers {kind} JOIN risk.customers USING (cid)"
    of_kept = sorted((pid,) for pid, cid in PAYMENTS.items() if cid in kept)
    for sql in (f"SELECT pid FROM payments p WHERE p.cid IN (SELECT cid FROM {joined})",
                f"SELECT pid FROM payments p WHERE EXISTS (SELECT 1 FROM {joined} WHERE cid = p.cid)",
                f"SELECT pid FROM payments p WHERE p.cid IN (SELECT customers.cid FROM {joined})"):
        assert read(lakes, sql, role) == of_kept, sql
    assert read(lakes, f"SELECT pid FROM payments p WHERE p.cid NOT IN (SELECT cid FROM {joined})", role) == \
        sorted((pid,) for pid, cid in PAYMENTS.items() if cid not in kept)
    assert read(lakes, f"SELECT * FROM {joined}", role) == sorted((cid, *row) for cid, row in kept.items())
    assert read(lakes, f"SELECT * FROM customers JOIN payments USING (cid) {kind} JOIN risk.customers USING (cid)",
                role) == sorted((cid, *kept[cid], pid) for pid, cid in PAYMENTS.items() if cid in kept)
    # A condition on the left side is none on the files of the right one.
    assert read(lakes, f"SELECT cid FROM {joined} WHERE customers.seg = 1", role) == \
        sorted((cid,) for cid, (_, seg) in kept.items() if seg == 1)


@pytest.mark.parametrize("right", ["others customers", "(SELECT * FROM others) customers", "customers"])
@pytest.mark.parametrize("condition", ["USING (cid)", "ON (true)"])
def test_two_things_of_one_name_in_one_lake(lakes, right, condition):
    ids = set(CUSTOMERS) if right == "customers" or condition == "ON (true)" else set(CUSTOMERS) & set(OTHERS)
    sql = f"SELECT pid FROM payments p WHERE p.cid IN (SELECT cid FROM customers SEMI JOIN {right} {condition})"
    assert read(lakes, sql) == sorted((pid,) for pid, cid in PAYMENTS.items() if cid in ids)


def test_the_right_side_can_be_a_join_of_its_own(lakes):
    sql = ("SELECT pid FROM payments p WHERE p.cid IN (SELECT cid FROM customers "
           "ANTI JOIN (risk.customers JOIN others USING (cid)) USING (cid))")
    ids = set(CUSTOMERS) - (set(LISTED) & set(OTHERS))
    assert read(lakes, sql) == sorted((pid,) for pid, cid in PAYMENTS.items() if cid in ids)


@pytest.mark.parametrize("sql", [
    # which side the condition means is not said
    "SELECT cid FROM customers SEMI JOIN risk.customers ON customers.cid = customers.cid",
    "SELECT cid FROM customers ANTI JOIN (risk.customers JOIN others ON customers.cid = others.cid) USING (cid)",
    # run as it is written, for the name of its second column; DuckDB takes the two for one
    "SELECT pid, (SELECT count(*) FROM others) FROM payments p "
    "WHERE p.cid IN (SELECT cid FROM customers x SEMI JOIN others x USING (cid))",
    "SELECT pid, (SELECT count(*) FROM others) FROM payments p "
    "WHERE p.cid IN (SELECT cid FROM others SEMI JOIN others USING (cid))",
])
def test_what_cannot_be_told_apart_is_refused(lakes, sql):
    _, status, message = execute(lakes, sql)
    assert str(status).endswith("ERROR") and "give each table an alias of its own" in str(message)


def test_a_query_run_as_it_is_written_tells_two_lakes_apart(lakes):
    sql = ("SELECT pid, (SELECT count(*) FROM others) FROM payments p "
           "WHERE p.cid IN (SELECT cid FROM customers SEMI JOIN risk.customers USING (cid))")
    assert read(lakes, sql) == sorted((pid, 4) for pid, cid in PAYMENTS.items() if cid in CUSTOMERS and cid in LISTED)


@pytest.mark.parametrize("sql, expected", [
    ("SELECT count(*) FROM customers, risk.customers", [(60,)]),
    ("SELECT count(*) FROM customers JOIN risk.customers USING (cid)", [(4,)]),
    ("SELECT c.cid FROM customers c SEMI JOIN risk.customers r ON c.cid = r.cid", [(2,), (3,), (6,), (7,)]),
])
def test_what_was_right_is_read_as_it_was(lakes, sql, expected):
    assert read(lakes, sql) == expected

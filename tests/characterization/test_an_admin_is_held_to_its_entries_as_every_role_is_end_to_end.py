"""
An admin reads what its entries say, on every way to a table's rows.

An admin was held to its entries only when one of them denied a table or
excluded a column.  ``{"customers": <three columns, one region>}`` on a role of
type admin read every column and row of ``customers``, and every other table;
the same entries on a writer showed two rows of three columns.  That an admin
administers roles and users is its type; to write, drop and list a table takes
an entry for it, as it did.
"""
from __future__ import annotations

import json
import uuid

import polars as pl
import pytest

from supertable import redis_keys as RK
from supertable.data_reader import DataReader, Status, query_sql
from supertable.data_writer import DataWriter
from supertable.engine import duckdb as engine_duckdb
from supertable.engine import executor as executor_module
from supertable.engine.engine_enum import Engine
from supertable.meta_reader import MetaReader
from supertable.odata.policy import query_sql_policy_fingerprint
from supertable.odata.stream import query_odata_sql_stream
from supertable.rbac.access_control import (
    check_control_access, check_meta_access, check_rbac_access, check_read_access, check_write_access,
)
from supertable.rbac.role_manager import RoleManager
from supertable.simple_table import SimpleTable
from supertable.streaming import iter_job_batches, submit_and_run
from supertable.super_table import SuperTable

ORG = "kladna-soft"
ALL = {"columns": ["*"], "filters": ["*"]}
EU = [{"region": {"operation": "=", "type": "value", "value": "EU"}}]
SHOWN = ["id", "name", "region"]
NARROW = {"columns": SHOWN, "filters": EU}
#: Entries that hold back something, none of which denies or excludes.
LIMITED = {
    "one table, some of it": {"customers": NARROW},
    "two tables, one whole": {"customers": NARROW, "orders": ALL},
    "every table, one in part": {"*": ALL, "customers": NARROW},
    "every table, one with fewer columns": {"*": ALL, "customers": {"columns": SHOWN}},
    "every table, one with fewer rows": {"*": ALL, "customers": {"filters": EU}},
    "every table in part": {"*": NARROW},
}
UNLIMITED = {"no entry": {}, "one entry for all": {"*": ALL}, "one more that is whole": {"*": ALL, "orders": ALL}}


class Lake:
    def __init__(self):
        self.name = f"admins_{uuid.uuid4().hex[:12]}"
        self.table = SuperTable(self.name, ORG)
        writer = DataWriter(super_name=self.name, organization=ORG)
        for table, columns in {
            "customers": {"id": [1, 2, 3], "name": ["a", "b", "c"], "region": ["EU", "US", "EU"],
                          "ssn": ["S-1", "S-2", "S-3"]},
            "payroll": {"id": [1], "amount": [987]},
            "orders": {"id": [7], "region": ["EU"], "name": ["o"]},
        }.items():
            writer.write(role_name="superadmin", simple_name=table, data=pl.DataFrame(columns), overwrite_columns=[])

    def role(self, tables: dict, kind: str = "admin") -> str:
        name = f"r{uuid.uuid4().hex[:10]}"
        RoleManager(super_name=self.name, organization=ORG, actor_role_name="superadmin").create_role(
            {"role": kind, "role_name": name, "tables": json.loads(json.dumps(tables))})
        return name


@pytest.fixture
def lake(hermetic_fakeredis):
    engine_duckdb.reset_shared_duckdb_state()
    yield Lake()
    engine_duckdb.reset_shared_duckdb_state()


def _executed(lake, sql, role):
    frame, status, message = DataReader(super_name=lake.name, organization=ORG, query=sql).execute(
        role_name=role, engine=Engine.DUCKDB)
    if status is not Status.OK:
        raise RuntimeError(message)
    return frame.to_dicts()


def _streamed(lake, sql, role):
    with DataReader(super_name=lake.name, organization=ORG, query=sql).stream(
            role_name=role, engine=Engine.DUCKDB) as handle:
        return [row for batch in handle.batches() for row in batch.to_pylist()]


def _queried(lake, sql, role):
    names, rows, _meta = query_sql(ORG, lake.name, sql, 100, Engine.DUCKDB, role)
    return [dict(zip(names, row)) for row in rows]


def _as_a_job(lake, sql, role):
    job = submit_and_run(ORG, lake.name, sql, role, background=False)
    if job.error:
        raise RuntimeError(job.error)
    return [row for batch in iter_job_batches(ORG, job.job_id) for row in batch.to_pylist()]


def _as_a_feed(lake, sql, role):
    stream = query_odata_sql_stream(ORG, lake.name, f"{sql} ORDER BY __rowid__", role, engine=Engine.DUCKDB)
    try:
        return [{name: value for name, value in row.items() if name != "__rowid__"}
                for batch in stream for row in batch.to_pylist()]
    finally:
        stream.close()


WAYS = {"execute": _executed, "stream": _streamed, "query_sql": _queried, "a job": _as_a_job, "a feed": _as_a_feed}


def _answer(way, lake, sql, role):
    """The rows in order, or that the read is refused."""
    try:
        return sorted(way(lake, sql, role), key=str)
    except (PermissionError, RuntimeError):
        return "refused"


@pytest.mark.parametrize("way", WAYS)
@pytest.mark.parametrize("tables", LIMITED)
def test_an_admin_with_an_entry_that_limits_reads_what_a_reader_with_it_reads(lake, tables, way):
    entries = json.loads(json.dumps(LIMITED[tables]))
    for entry in entries.values():
        if way == "a feed" and entry.get("columns", ["*"]) != ["*"]:
            entry["columns"].append("__rowid__")           # on which a feed keys its rows
    admin, reader = lake.role(entries), lake.role(entries, "reader")
    for sql in ("SELECT * FROM customers", "SELECT ssn FROM customers", "SELECT id FROM customers WHERE region = 'US'",
                "SELECT * FROM payroll", "SELECT * FROM orders"):
        assert _answer(WAYS[way], lake, sql, admin) == _answer(WAYS[way], lake, sql, reader), sql
    shown = _answer(WAYS[way], lake, "SELECT id, region FROM customers", admin)      # was: every row, with the ssn
    assert {"id": 1, "region": "EU"} in shown and len(shown) == (3 if tables.endswith("fewer columns") else 2)


@pytest.mark.parametrize("way", WAYS)
@pytest.mark.parametrize("tables", UNLIMITED)
def test_an_admin_without_a_limit_reads_everything_as_before(lake, tables, way):
    admin = lake.role(UNLIMITED[tables])
    for table in ("customers", "payroll", "orders"):
        sql = f"SELECT * FROM {table}"
        rows = _answer(WAYS[way], lake, sql, admin)
        assert rows == _answer(WAYS[way], lake, sql, "superadmin") and rows != "refused"


def test_the_superadmin_is_held_by_no_entry(lake):
    roles = RoleManager(super_name=lake.name, organization=ORG, actor_role_name="superadmin")
    roles.update_role(roles.get_superadmin_role_id(), {"tables": {"*": ALL, "customers": NARROW}})
    assert len(_executed(lake, "SELECT ssn FROM customers", "superadmin")) == 3
    check_read_access(lake.name, ORG, "superadmin", "*", require_unfiltered=True)


def _role_document(lake, role):
    role_id = RoleManager(super_name=lake.name, organization=ORG).get_role_by_name(role)["role_id"]
    return RK.rbac_role_doc(ORG, lake.name, role_id)


@pytest.mark.parametrize("stored", ['{"customers": {"columns"', "", "null", "0", "false", '""', '"x"', "1"])
def test_entries_that_cannot_be_read_are_not_no_entry(lake, hermetic_fakeredis, stored):
    admin = lake.role({"customers": {"columns": ["id"]}})
    hermetic_fakeredis.hset(_role_document(lake, admin), "tables", stored)
    for sql in ("SELECT ssn FROM customers", "SELECT * FROM orders"):
        assert _answer(_executed, lake, sql, admin) == "refused"


@pytest.mark.parametrize("stored", ["{}", "[]", None])
def test_an_admin_that_is_stored_without_an_entry_reads_everything_as_before(lake, hermetic_fakeredis, stored):
    admin = lake.role({"customers": {"columns": ["id"]}})
    if stored is None:
        hermetic_fakeredis.hdel(_role_document(lake, admin), "tables")
    else:
        hermetic_fakeredis.hset(_role_document(lake, admin), "tables", stored)
    assert len(_executed(lake, "SELECT ssn FROM customers", admin)) == 3


def test_the_statistics_the_feeds_policy_and_a_staged_file_follow_the_entries_too(lake):
    limited = lake.role({"*": ALL, "customers": {"columns": [*SHOWN, "__rowid__"], "filters": EU}})
    whole = lake.role({"*": ALL})

    def statistics(role):
        rows = _executed(lake, "SHOW STATS customers", role)
        return {(row["column_name"], row["max_string"]) for row in rows if row["column_name"] in ("ssn", "region")}

    assert statistics(whole) == statistics("superadmin") == {("ssn", "S-3"), ("region", "US")}
    assert statistics(limited) == {("region", None)}

    def policy(role):
        return query_sql_policy_fingerprint(ORG, lake.name, "SELECT * FROM customers", role)

    assert policy(whole) == policy("superadmin") != policy(limited)
    [columns] = MetaReader(lake.name, ORG).get_odata_table_schema("customers", limited)
    assert sorted(columns) == sorted(SHOWN)

    check_read_access(lake.name, ORG, whole, "*", require_unfiltered=True)
    for table in ("*", lake.name, "customers"):
        with pytest.raises(PermissionError, match="unfiltered staging object"):
            check_read_access(lake.name, ORG, limited, table, require_unfiltered=True)


def test_spark_is_handed_the_limits_of_an_admin(lake, monkeypatch):
    handed = []

    class Spark:
        def thrift_available(self, _size):
            return True

        def execute(self, **kwargs):
            handed.append(kwargs["reflection"].rbac_views)
            return pl.DataFrame({"id": [1]})

    monkeypatch.setattr(executor_module.Executor, "_get_spark", lambda self: Spark())

    def read(tables):
        return DataReader(super_name=lake.name, organization=ORG, query="SELECT id FROM customers c").execute(
            role_name=lake.role(tables), engine=Engine.SPARK_SQL)[2]

    read({"customers": {"columns": ["id"]}})
    read({"*": ALL})
    [limited], whole = handed[0].values(), handed[1]
    assert (limited.allowed_columns, limited.where_clause, whole) == (["id"], "", {})
    # Rows are not filtered on Spark: such a read is not sent there, an admin's neither.
    assert "Use DuckDB for queries with row filters" in read({"customers": NARROW}) and len(handed) == 2


def test_a_limited_admin_manages_what_it_managed(lake):
    admin = lake.role({"*": ALL, "customers": NARROW})
    check_rbac_access(lake.name, ORG, admin)
    check_control_access(lake.name, ORG, admin, "*")
    RoleManager(super_name=lake.name, organization=ORG, actor_role_name=admin).create_role(
        {"role": "reader", "role_name": "made_by_it", "tables": {"orders": ALL}})
    writer = DataWriter(super_name=lake.name, organization=ORG)
    writer.write(admin, "customers", pl.DataFrame({"id": [9], "name": ["n"], "region": ["US"], "ssn": ["S-9"]}), [])
    writer.compact(admin, "customers")
    assert len(_executed(lake, "SELECT id FROM customers", "superadmin")) == 4
    SimpleTable(lake.table, "customers").delete(admin)
    assert MetaReader(lake.name, ORG).get_tables(admin) == ["orders", "payroll"]


def test_what_an_admin_does_beside_roles_takes_an_entry_for_the_table(lake):
    admin = lake.role({"customers": {"columns": ["id", "region"]}})
    check_rbac_access(lake.name, ORG, admin)
    check_write_access(lake.name, ORG, admin, "customers")
    check_meta_access(lake.name, ORG, admin, "customers")
    for refused in (
        lambda: check_write_access(lake.name, ORG, admin, "customers", keyed=True),
        lambda: check_write_access(lake.name, ORG, admin, "orders"),
        lambda: check_meta_access(lake.name, ORG, admin, "orders"),
        lambda: check_control_access(lake.name, ORG, admin, "*"),
    ):
        with pytest.raises(PermissionError):
            refused()

"""
A column a role may not see is refused by its bare name as by its full one.

A hidden column is not in the role's view, and a name that is not found where
it stands is looked for further out in the query.  ``WHERE t.owner IN (SELECT
sid FROM staff WHERE region = 'EU')`` then compared the region of the ticket:
other rows than were asked for, and no error.

Refused is a name that would leave a SELECT with a table that hides a column
of that name.  A query that means another column, or one the role can see
where the name stands, is answered.
"""
from __future__ import annotations

import dataclasses
import uuid

import polars as pl
import pytest

from supertable.config.settings import settings as real_settings
from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.engine import duckdb as engine_duckdb
from supertable.engine import executor, spark_thrift
from supertable.rbac.role_manager import RoleManager
from supertable.super_table import SuperTable
from tests.characterization.raw_files_oracle import ORG

ADMIN = "superadmin"
JOINED = "FROM tickets t JOIN staff s ON s.sid = t.owner"

HIDDEN = [
    "SELECT tid FROM tickets WHERE owner IN (SELECT sid FROM staff WHERE region = 'EU')",
    "SELECT tid FROM tickets WHERE owner IN (SELECT sid FROM staff WHERE REGION = 'EU')",
    "SELECT count(*) FROM tickets t WHERE EXISTS (SELECT 1 FROM staff s WHERE s.sid = t.owner AND region = 'EU')",
    "SELECT tid, (SELECT max(region) FROM staff s WHERE s.sid = t.owner) FROM tickets t",
    "SELECT tid, x.r FROM tickets t, LATERAL (SELECT max(region) r FROM staff s WHERE s.sid = t.owner) x",
    "SELECT tid FROM tickets WHERE owner IN (SELECT sid FROM (SELECT * FROM staff) q WHERE region = 'EU')",
    "WITH q AS (SELECT * FROM staff) SELECT tid FROM tickets WHERE owner IN (SELECT sid FROM q WHERE region = 'EU')",
    "SELECT tid FROM tickets WHERE EXISTS (SELECT 1 FROM staff WHERE sid = owner AND EXISTS ("
    "SELECT 1 FROM notes WHERE nid = tid AND region = 'EU'))",
    "SELECT tid FROM tickets WHERE owner IN (SELECT s.sid FROM staff s UNION ALL "
    "SELECT s.sid FROM staff s WHERE region = 'EU')",
    "SELECT tid FROM tickets WHERE owner IN (SELECT sid FROM staff ORDER BY region LIMIT 2)",
    "SELECT tid FROM tickets WHERE owner IN (SELECT sid FROM staff WHERE len(list_filter([region], x -> x = 'EU')) = 1)",
    "SELECT tid FROM tickets WHERE owner IN (SELECT sid FROM staff WHERE salary > 4500)",
    # by the table's name, which a table further out has too
    "SELECT s.tid FROM tickets s WHERE s.owner IN (SELECT s.sid FROM staff s WHERE s.region = 'EU')",
    # an alias of that name does not answer a name in the FROM, nor one before it in the list
    "SELECT tid FROM tickets WHERE EXISTS (SELECT sid AS region FROM staff JOIN notes ON region = 'EU')",
    "SELECT (SELECT max(region) AS region FROM staff) FROM tickets LIMIT 1",
    # nor does the row of a table that is called so
    "SELECT tid FROM tickets WHERE EXISTS (SELECT 1 FROM staff, notes region WHERE region IS NOT NULL)",
]
#: The role is answered as an administrator is.
MEANS_ANOTHER = [
    f"SELECT t.tid {JOINED} WHERE t.region = 'EU' ORDER BY 1",
    f"SELECT t.region AS region, count(*) {JOINED} GROUP BY t.region ORDER BY region",
    "SELECT tid FROM tickets WHERE region = 'EU' AND owner IN (SELECT sid FROM staff) ORDER BY 1",
    "SELECT tid FROM tickets WHERE owner IN (SELECT sid FROM staff WHERE tid > 2) ORDER BY 1",
    "SELECT tid FROM tickets t WHERE t.owner IN (SELECT sid FROM staff s WHERE t.region = 'EU') ORDER BY 1",
    "SELECT sid, (SELECT max(region) FROM tickets WHERE owner = sid) FROM staff ORDER BY 1",
    "SELECT tid FROM tickets WHERE owner IN (SELECT sid FROM (SELECT sid FROM staff) q WHERE region = 'EU') ORDER BY 1",
    "WITH s AS (SELECT sid FROM staff) SELECT tid FROM tickets WHERE owner IN "
    "(SELECT sid FROM s WHERE region = 'EU') ORDER BY 1",
    "SELECT tid FROM tickets WHERE owner IN (SELECT sid FROM staff WHERE "
    "len(list_filter(['EU'], region -> region = 'EU')) = 1) ORDER BY 1",
    "SELECT s.tid FROM tickets s WHERE s.region = 'EU' AND s.owner IN (SELECT s.sid FROM staff s) ORDER BY 1",
    "SELECT tid FROM tickets WHERE owner IN (SELECT sid FROM staff) UNION ALL "
    "SELECT tid FROM tickets WHERE region = 'EU' ORDER BY tid",
]
#: To an administrator the name is ambiguous; the role sees one such column.
THE_ONE_IT_SEES = [
    (f"SELECT t.tid {JOINED} WHERE region = 'EU' ORDER BY 1", [(1,), (3,), (5,)]),
    (f"SELECT upper(t.region) AS region, count(*) {JOINED} GROUP BY t.region HAVING region = 'EU'", [("EU", 3)]),
    ("SELECT tid FROM tickets WHERE owner IN (SELECT sid AS region FROM staff WHERE sid > 501 GROUP BY region "
     "HAVING region < 504) ORDER BY 1", [(2,), (3,)]),
    ("SELECT q.tid FROM (SELECT * FROM tickets) q JOIN staff s ON s.sid = q.owner WHERE region = 'EU' ORDER BY 1",
     [(1,), (3,), (5,)]),
]


@pytest.fixture
def lake():
    sup = f"bare_{uuid.uuid4().hex[:10]}"
    SuperTable(sup, ORG)
    writer = DataWriter(super_name=sup, organization=ORG)
    for name, columns in {
        "tickets": {"tid": [1, 2, 3, 4, 5], "owner": [501, 502, 503, 501, 504], "region": ["EU", "US", "EU", "US", "EU"]},
        "staff": {"sid": [501, 502, 503, 504], "region": ["EU", "EU", "US", "US"], "salary": [4000, 5000, 3000, 7000]},
        "notes": {"nid": [1, 3], "body": ["a", "b"]},
    }.items():
        writer.write(role_name=ADMIN, simple_name=name, overwrite_columns=[], data=pl.DataFrame(columns))
    roles = RoleManager(super_name=sup, organization=ORG, actor_role_name=ADMIN)
    everything = {"columns": ["*"], "filters": ["*"]}
    for name, staff in (("excludes", {**everything, "exclude_columns": ["region", "salary"]}),
                        ("lists", {"columns": ["sid"], "filters": ["*"]})):
        roles.create_role({"role": "reader", "role_name": name,
                           "tables": {"tickets": everything, "notes": everything, "staff": staff}})
    return sup


def ask(lake, sql, role):
    frame, status, message = DataReader(lake, ORG, sql).execute(role_name=role, engine=engine.DUCKDB)
    return frame.rows() if str(status).endswith("OK") else str(message)


@pytest.mark.parametrize("role", ["excludes", "lists"])
def test_a_hidden_column_is_refused_by_its_bare_name(lake, role):
    for sql in HIDDEN:
        name = "salary" if "salary" in sql else "region"
        told = ask(lake, sql, role)
        assert f"don't have permission to columns: {{'{name}'}} in table 'staff'" in told, sql
        assert isinstance(ask(lake, sql, ADMIN), list), sql


@pytest.mark.parametrize("role", ["excludes", "lists"])
def test_a_query_that_means_another_column_is_answered(lake, role):
    for sql in MEANS_ANOTHER:
        answer = ask(lake, sql, ADMIN)
        assert isinstance(answer, list) and ask(lake, sql, role) == answer, sql
    for sql, answer in THE_ONE_IT_SEES:
        assert ask(lake, sql, role) == answer, sql


def test_the_setting_leaves_the_name_to_the_other_table(lake, monkeypatch):
    monkeypatch.setattr(engine_duckdb, "settings", dataclasses.replace(
        real_settings, SUPERTABLE_RBAC_REFUSE_HIDDEN_NAMES=False))
    assert sorted(ask(lake, HIDDEN[0], "lists")) == [(1,), (3,), (5,)]


def test_spark_is_not_sent_such_a_name(lake, monkeypatch):
    """A role with no more than a column list may be answered by Spark, here
    also with a query nobody proved to answer there as it does on DuckDB."""
    for module in (executor, spark_thrift):
        monkeypatch.setattr(module, "settings", dataclasses.replace(
            real_settings, SUPERTABLE_SPARK_PROVEN_SQL_ONLY=False))
    frame, status, message = DataReader(lake, ORG, HIDDEN[0]).execute(role_name="lists", engine=engine.SPARK_SQL)
    assert "don't have permission to columns: {'region'} in table 'staff'" in str(message)

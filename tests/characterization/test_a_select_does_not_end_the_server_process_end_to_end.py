"""
One SELECT of a role that may only read does not end the server process.

DuckDB runs inside it.  ``lead(id, -9223372036854775808) OVER ()`` was exit
code -11 for the reader and for everybody it was serving.
"""
from __future__ import annotations

import uuid

import polars as pl
import pytest

from supertable.data_reader import DataReader, Status
from supertable.data_writer import DataWriter
from supertable.engine.engine_enum import Engine
from supertable.rbac.role_manager import RoleManager
from supertable.super_table import SuperTable
from supertable.utils.engine_reading import engine_reading

ORG = "kladna-soft"
DEEP = "repeat('[', 200000) || repeat(']', 200000)"
DEADLY = [
    "SELECT lead(id, -9223372036854775808) OVER () AS x FROM t",
    "SELECT ntile(2 ORDER BY id) OVER (ORDER BY id ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING) AS x FROM t",
    f"SELECT json_structure({DEEP}) AS x FROM t",
    f"SELECT id FROM t WHERE json_contains({DEEP}, '1')",
    f"SELECT lead(1::VARIANT, 1, ({DEEP})::JSON) OVER () AS x FROM t",
    f"SELECT coalesce(from_json('1', '\"VARIANT\"'), [({DEEP})::JSON]) AS x FROM t",
    pytest.param("SELECT payload" + ".a" * 50_000 + " AS x FROM t", id="a name of 50,001 parts"),
]


@pytest.fixture
def query():
    name = f"alive_{uuid.uuid4().hex[:12]}"
    SuperTable(name, ORG)
    DataWriter(super_name=name, organization=ORG).write(
        role_name="superadmin", simple_name="t", overwrite_columns=[],
        data=pl.DataFrame({"id": [1, 2, 3], "payload": ['{"a": [1]}', '{"a": [2]}', None]}))
    RoleManager(super_name=name, organization=ORG, actor_role_name="superadmin").create_role(
        {"role": "reader", "role_name": "ro", "tables": {"t": {"columns": ["*"], "filters": ["*"]}}})
    return lambda sql: DataReader(super_name=name, organization=ORG, query=sql)


@pytest.mark.parametrize("sql", DEADLY)
def test_it_is_an_error_of_that_query_alone(query, sql):
    # Without this refusal the lines below would end the test run itself.
    with pytest.raises(ValueError, match="which ends the server process"):
        engine_reading(sql)

    for text in (sql, f"EXPLAIN ANALYZE {sql}"):
        _frame, status, message = query(text).execute(role_name="ro", engine=Engine.DUCKDB)
        assert status is Status.ERROR
        assert "which ends the server process" in message
    with pytest.raises(Exception, match="which ends the server process"):
        with query(sql).stream(role_name="ro", engine=Engine.DUCKDB) as batches:
            list(batches)

    frame, status, message = query("SELECT count(*) AS n FROM t").execute(role_name="ro", engine=Engine.DUCKDB)
    assert (status, frame.rows()) == (Status.OK, [(3,)]), message


def test_the_same_functions_answer_over_stored_columns(query):
    frame, status, message = query(
        "SELECT id, lead(id, 1) OVER (ORDER BY id) AS l, json_structure(payload) AS s, "
        "json_contains(payload->'$.a', '2') AS c FROM t ORDER BY id"
    ).execute(role_name="ro", engine=Engine.DUCKDB)
    assert status is Status.OK, message
    assert frame.rows() == [(1, 2, '{"a":["UBIGINT"]}', False), (2, 3, '{"a":["UBIGINT"]}', True), (3, None, None, None)]

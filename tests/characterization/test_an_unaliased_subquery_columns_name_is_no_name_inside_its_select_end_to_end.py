"""
A column without an alias is named for what reads the result, and for nothing
inside its own SELECT.

DuckDB calls ``(SELECT max(v) FROM t)`` in a select list by that text.  The
name is there for the query around the SELECT and for the result; in the
SELECT itself it is the name of nothing: WHERE, GROUP BY, HAVING, ORDER BY,
DISTINCT ON, QUALIFY and the columns after it look for a column of that name
in the tables and for an alias the query gives, and DuckDB refuses one that
is neither.

A reader that keeps the name by giving the column an alias of its own (which
the SELECT would then see) answered each of these.  The queries here name two
tables, so nothing but that name can refuse them, and each has to be refused
as DuckDB refuses it, with DuckDB's own error.  The queries around the SELECT
that read the name are answered, as they are by DuckDB.
"""
from __future__ import annotations

import uuid

import duckdb
import polars as pl
import pytest

from supertable.data_reader import DataReader, engine, query_sql
from supertable.data_writer import DataWriter
from supertable.rbac.role_manager import RoleManager
from supertable.super_table import SuperTable
from tests.characterization.raw_files_oracle import ORG, names_of, oracle

ADMIN = "superadmin"
NAME = '"(SELECT max(v) FROM t)"'
ITEM = "(SELECT max(v) FROM t)"


@pytest.fixture
def lake():
    sup = f"no_name_{uuid.uuid4().hex[:10]}"
    SuperTable(sup, ORG)
    writer = DataWriter(sup, ORG)
    writer.write(ADMIN, "t", pl.DataFrame({
        "id": [1, 2, 3], "region": ["eu", "us", "eu"], "v": [10, 20, 90]}), ["id"])
    writer.write(ADMIN, "t", pl.DataFrame({"id": [3]}), ["id"], delete_only=True)
    writer.write(ADMIN, "u", pl.DataFrame({"id": [1, 2, 3], "w": [100, 200, 300]}), ["id"])
    RoleManager(sup, ORG, actor_role_name=ADMIN).create_role({
        "role": "reader", "role_name": "eu", "tables": {
            "t": {"filters": [{"region": {"operation": "=", "type": "value", "value": "eu"}}]}, "u": {}}})
    return sup


def outcomes(sup: str, sql: str, role: str) -> dict:
    """Each route's names and rows, or its error."""
    got = {}
    for fullscan in (False, True):
        frame, status, message = DataReader(sup, ORG, sql).execute(role, engine=engine.DUCKDB, fullscan=fullscan)
        got[f"execute fullscan={fullscan}"] = (
            (list(frame.columns), frame.rows()) if str(status).endswith("OK") else message)
    try:
        with DataReader(sup, ORG, sql).stream(role, engine=engine.DUCKDB) as handle:
            rows = [tuple(row.values()) for batch in handle.batches() for row in batch.to_pylist()]
            got["stream"] = (handle.schema.names, rows)
    except RuntimeError as refused:
        got["stream"] = str(refused)
    try:
        columns, rows, _ = query_sql(ORG, sup, sql, 1000, engine.DUCKDB, role)
        got["query_sql"] = (list(columns), [tuple(row) for row in rows])
    except RuntimeError as refused:
        got["query_sql"] = str(refused)
    return got


@pytest.mark.parametrize("role", [ADMIN, "eu"])
@pytest.mark.parametrize("sql", [
    f"SELECT id, {ITEM} FROM u WHERE {NAME} > 5",
    f"SELECT {ITEM}, count(*) AS n FROM u GROUP BY {NAME}",
    f"SELECT {ITEM}, count(*) AS n FROM u GROUP BY 1 HAVING {NAME} > 5",
    f"SELECT id, {ITEM} FROM u ORDER BY {NAME} DESC, id",
    f"SELECT DISTINCT ON ({NAME}) id, {ITEM} FROM u ORDER BY id",
    f"SELECT {ITEM}, {NAME} + 1 AS m FROM u ORDER BY id",
    f"SELECT id, {ITEM}, row_number() OVER (ORDER BY id) AS rn FROM u QUALIFY {NAME} > 5",
])
def test_the_name_is_unknown_inside_the_select_that_gives_it(lake, sql, role):
    with pytest.raises(duckdb.BinderException) as refused:
        oracle(lake, ["t", "u"]).execute(sql)
    reason = str(refused.value).splitlines()[0]
    assert "(SELECT max(v) FROM t)" in reason
    for route, answer in outcomes(lake, sql, role).items():
        assert isinstance(answer, str) and reason in answer, (route, reason, answer)


@pytest.mark.parametrize("sql, rows", [
    (f"SELECT {NAME} AS m, id FROM (SELECT id, {ITEM} FROM u) q WHERE {NAME} > 5 ORDER BY id",
     [(20, 1), (20, 2), (20, 3)]),
    (f"SELECT id, {ITEM} FROM u ORDER BY 2, id DESC", [(3, 20), (2, 20), (1, 20)]),
    (f"SELECT COLUMNS('max') FROM (SELECT id, {ITEM} FROM u) q", [(20,), (20,), (20,)]),
])
def test_the_query_around_the_select_reads_the_name(lake, sql, rows):
    expected = oracle(lake, ["t", "u"]).execute(sql)
    assert expected.fetchall() == rows
    for route, answer in outcomes(lake, sql, ADMIN).items():
        assert answer == (names_of(expected), rows), (route, answer)

"""
A CTE under a legacy role whose ``"*"`` entry has a padded name is read.

A role saved by 3.5.9 or by ``7191449`` may name a column, or the key of a
filter, with padding: ``{"*": {"columns": ["k", "a "]}}``.  Those releases
trimmed the name wherever they used it.  The reader resolves it against the
table it reads now: the exact spelling where the table has one, else the
trimmed one.

A CTE's name was resolved the same way, as if it were a table: the catalog has
none of that name, and every query with a CTE was refused under such a role,

    WITH c AS (SELECT k FROM t) SELECT k FROM c
    PermissionError: Cannot establish the snapshot for this legacy role policy.

while the same read written without the CTE, or as a derived table, answered.
3.5.9 and ``7191449`` answer both.

Here the real writer and reader run over the hermetic fake Redis, with roles
stored as an older client stored them (no exact mark).  The expected rows are
counted on the data, with the meaning 3.5.9 gave a padded name.  The second
half adds the padded twins of the columns: the exact spelling then wins, and
no CTE reads the column the role was not granted.
"""
from __future__ import annotations

import uuid

import polars as pl
import pytest

from supertable.data_reader import DataReader, Status, engine, query_sql
from supertable.data_writer import DataWriter
from supertable.odata.policy import query_sql_policy_fingerprint
from supertable.redis_catalog import RedisCatalog
from supertable.super_table import SuperTable

ORG = "kladna-soft"
ADMIN = "superadmin"
EU = {"operation": "=", "type": "value", "value": "eu"}

DATA = {
    "k": [1, 2, 3, 4, 5, 6],
    "a": ["x1", "x2", "x3", "x4", "x5", "x6"],
    "region": ["eu", "us", "us", "eu", "eu", "us"],
}
ROLES = {
    # a "*" entry with a padded column, and one with a padded filter key
    "padded_columns": {"*": {"columns": ["k", "a "], "filters": ["*"]}},
    "padded_filter": {"*": {"columns": ["*"], "filters": [{" region": EU}]}},
    # the same policies under the table's own entry, beside a plain "*" entry
    "table_columns": {"*": {"columns": ["*"], "filters": ["*"]}, "t": {"columns": ["k", "a "], "filters": ["*"]}},
    "table_filter": {"*": {"columns": ["*"], "filters": ["*"]}, "t": {"columns": ["*"], "filters": [{" region": EU}]}},
}
ROWS = [dict(zip(DATA, values)) for values in zip(*DATA.values())]

#: name -> (the query, its rows over the rows the role is shown)
SHAPES = {
    "plain": ("SELECT k FROM t ORDER BY k", lambda shown: [(r["k"],) for r in shown]),
    "cte": ("WITH c AS (SELECT k FROM t) SELECT k FROM c ORDER BY k", lambda shown: [(r["k"],) for r in shown]),
    "cte of the padded column": ("WITH c AS (SELECT k, a FROM t) SELECT a FROM c ORDER BY a",
                                 lambda shown: [(r["a"],) for r in shown]),
    "cte counted": ("WITH q AS (SELECT k FROM t) SELECT count(*) AS n FROM q", lambda shown: [(len(shown),)]),
    "two ctes": ("WITH c AS (SELECT k FROM t), d AS (SELECT k FROM c WHERE k > 1) SELECT k FROM d ORDER BY k",
                 lambda shown: [(r["k"],) for r in shown if r["k"] > 1]),
    "cte joined to the table": ("WITH c AS (SELECT k FROM t) SELECT t.k FROM t JOIN c ON c.k = t.k ORDER BY 1",
                                lambda shown: [(r["k"],) for r in shown]),
    "derived": ("SELECT d.k FROM (SELECT k FROM t) AS d ORDER BY d.k", lambda shown: [(r["k"],) for r in shown]),
    # The lake has a table ``other`` that the query does not read: the CTE of
    # that name was resolved against its columns ("Legacy role column 'a ' is missing").
    "cte named like another table": ("WITH other AS (SELECT k FROM t) SELECT k FROM other ORDER BY k",
                                     lambda shown: [(r["k"],) for r in shown]),
}


@pytest.fixture
def lake():
    name = f"ctes_{uuid.uuid4().hex[:8]}"
    SuperTable(name, ORG)
    writer = DataWriter(super_name=name, organization=ORG)
    writer.write(role_name=ADMIN, simple_name="t", data=pl.DataFrame(DATA), overwrite_columns=[])
    writer.write(role_name=ADMIN, simple_name="other", data=pl.DataFrame({"z": [1]}), overwrite_columns=[])
    for role, tables in ROLES.items():
        # As an older client stored it: the names as typed, and no exact mark.
        RedisCatalog().rbac_create_role(ORG, name, uuid.uuid4().hex, {
            "role": "reader", "role_name": role, "tables": tables,
        })
    return name


def shown_to(role):
    return [row for row in ROWS if "filter" not in role or row["region"] == "eu"]


def execute(lake, sql, role):
    frame, status, message = DataReader(super_name=lake, organization=ORG, query=sql).execute(
        role_name=role, engine=engine.DUCKDB)
    assert status is Status.OK, f"{message} :: {sql}"
    return frame


def stream(lake, sql, role):
    with DataReader(super_name=lake, organization=ORG, query=sql).stream(role_name=role, engine=engine.DUCKDB) as handle:
        return [tuple(row.values()) for batch in handle.batches() for row in batch.to_pylist()]


@pytest.mark.parametrize("role", list(ROLES))
def test_a_query_with_a_cte_is_answered_as_the_same_read_without_one(lake, role):
    for shape, (sql, expected) in SHAPES.items():
        want = expected(shown_to(role))
        assert execute(lake, sql, role).rows() == want, shape       # the CTE shapes were refused under a "*" entry
        assert stream(lake, sql, role) == want, shape
        assert [tuple(row) for row in query_sql(ORG, lake, sql, 100, engine.DUCKDB, role)[1]] == want, shape


@pytest.mark.parametrize("role", ["padded_columns", "padded_filter"])
def test_the_policy_of_a_query_with_a_cte_can_be_fingerprinted(lake, role):
    """The OData server resolves the policy of a page before and after it
    reads; the resolution was refused for the CTE's name there as well."""
    sql = SHAPES["cte"][0]
    first = query_sql_policy_fingerprint(ORG, lake, sql, role)       # was PermissionError
    assert first == query_sql_policy_fingerprint(ORG, lake, sql, role)
    assert set(first) == {"role_policy_fingerprint", "effective_policy_fingerprint"}


def test_the_columns_the_role_was_not_granted_stay_refused_inside_a_cte(lake):
    for sql in ("WITH c AS (SELECT k, region FROM t) SELECT region FROM c",
                "WITH c AS (SELECT region FROM t) SELECT count(*) FROM c"):
        with pytest.raises(PermissionError, match="region"):
            DataReader(super_name=lake, organization=ORG, query=sql).execute(
                role_name="padded_columns", engine=engine.DUCKDB)
    # and a star shows what the role is shown, in or out of a CTE
    for sql in ("SELECT * FROM t", "WITH c AS (SELECT * FROM t) SELECT * FROM c"):
        assert sorted(execute(lake, sql, "padded_columns").columns) == ["a", "k"]


def test_with_the_padded_twin_in_the_table_no_cte_reads_the_other_column(lake):
    """The exact spelling wins once the table has it (a release that trimmed
    the name read ``a``, the column the role was not granted)."""
    DataWriter(super_name=lake, organization=ORG).write(
        role_name=ADMIN, simple_name="t", overwrite_columns=[],
        data=pl.DataFrame({"k": [7, 8], "a": ["SECRET7", "SECRET8"], "a ": ["g7", "g8"],
                           "region": ["us", "us"], " region": ["eu", "us"]}))
    granted = [None] * 6 + ["g7", "g8"]

    for sql in ('WITH c AS (SELECT k, "a " FROM t) SELECT * FROM c ORDER BY k',
                "WITH c AS (SELECT * FROM t) SELECT * FROM c ORDER BY k"):
        frame = execute(lake, sql, "padded_columns")
        assert sorted(frame.columns) == ["a ", "k"]
        assert frame["a "].to_list() == granted and frame["k"].to_list() == [1, 2, 3, 4, 5, 6, 7, 8]
    for sql in ("WITH c AS (SELECT k, a FROM t) SELECT a FROM c",
                "WITH c AS (SELECT a FROM t) SELECT count(*) FROM c"):
        with pytest.raises(PermissionError, match="columns"):
            DataReader(super_name=lake, organization=ORG, query=sql).execute(
                role_name="padded_columns", engine=engine.DUCKDB)

    # the filter is on the exact spelling as well: the one row whose " region" is eu
    assert execute(lake, "WITH c AS (SELECT k FROM t) SELECT k FROM c ORDER BY k", "padded_filter").rows() == [(7,)]
    assert execute(lake, "SELECT k FROM t ORDER BY k", "padded_filter").rows() == [(7,)]

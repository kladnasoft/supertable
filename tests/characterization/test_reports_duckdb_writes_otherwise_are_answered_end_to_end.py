"""
A report DuckDB writes back in another form is answered, not refused.

A read is sent DuckDB's own writing of the query, and only when DuckDB reads
that writing as the query (``utils.engine_reading``).  Two ordinary forms come
back written otherwise and were taken for another query:

  * ``GROUP BY ROLLUP (region, product), year``: written as GROUPING SETS
    with ``year`` first;
  * ``a CROSS JOIN b JOIN c ON c.k = a.k``: written with a comma for the cross
    join, after which the condition cannot name ``a``.

Here the real writer and reader run, for a user who may see everything and
for a role with a row filter, against rows made in Python.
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
SALES = [{"id": n, "region": ("eu", "us", None)[n % 3], "product": "ab"[n % 2], "year": 2024 + n % 4 // 2,
          "amt": n * 7 % 23, "tenant": n % 2} for n in range(40)]


@pytest.fixture
def lake():
    sup = f"report_{uuid.uuid4().hex[:10]}"
    SuperTable(sup, ORG)
    writer = DataWriter(super_name=sup, organization=ORG)
    writer.write(ADMIN, "sales", pl.DataFrame(SALES), [])
    everything = {"columns": ["*"], "filters": ["*"]}
    RoleManager(sup, ORG, actor_role_name=ADMIN).create_role({"role": "reader", "role_name": "tenant", "tables": {
        "sales": {"columns": ["*"], "filters": {"tenant": {"operation": "=", "type": "value", "value": "1"}}},
        "regions": everything, "limits": everything}})
    return sup, writer


def read(sup, sql, role):
    frame, status, message = DataReader(super_name=sup, organization=ORG, query=sql).execute(
        role_name=role, engine=engine.DUCKDB)
    assert str(status).endswith("OK"), f"{message} :: {sql}"
    return sorted(frame.rows(), key=repr)


def seen_by(role):
    return [row for row in SALES if role == ADMIN or row["tenant"] == 1]


@pytest.mark.parametrize("role", [ADMIN, "tenant"])
@pytest.mark.parametrize("grouping, sets", [
    ("ROLLUP (region, product), year", ["year", "region year", "region product year"]),
    ("CUBE (region), year, product", ["product year", "region product year"]),
    ("ROLLUP (region), CUBE (product), year", ["year", "region year", "product year", "region product year"]),
    ("year, ROLLUP (region, product)", ["year", "region year", "region product year"]),
])
def test_a_grouping_extension_before_a_plain_column(lake, role, grouping, sets):
    totals = []
    for names in sets:
        groups = {}
        for row in seen_by(role):
            key = tuple(row[name] if name in names.split() else None for name in ("region", "product", "year"))
            groups[key] = groups.get(key, 0) + row["amt"]
        totals += [(*key, total) for key, total in groups.items()]
    sql = f"SELECT region, product, year, sum(amt) FROM sales GROUP BY {grouping}"
    assert read(lake[0], sql, role) == sorted(totals, key=repr)


@pytest.mark.parametrize("role", [ADMIN, "tenant"])
@pytest.mark.parametrize("join", ["CROSS JOIN limits l JOIN", "CROSS JOIN limits l LEFT JOIN", "CROSS JOIN limits l SEMI JOIN"])
def test_a_cross_join_before_a_join_with_a_condition(lake, role, join):
    sup, writer = lake
    writer.write(ADMIN, "regions", pl.DataFrame({"code": ["eu", "us", "xx"], "name": ["Europe", None, "none"]}), [])
    writer.write(ADMIN, "limits", pl.DataFrame({"least": [5, 15]}), [])
    regions = {"eu": "Europe", "us": None}
    expected = []
    for row in seen_by(role):
        for least in (5, 15):
            if row["amt"] >= least and (row["region"] is not None or "LEFT" in join):
                name = () if "SEMI" in join else (regions.get(row["region"]),)
                expected.append((row["id"], least, *name))
    name = "" if "SEMI" in join else ", r.name"
    sql = (f"SELECT s.id, l.least{name} FROM sales s {join} regions r ON r.code = s.region "
           "WHERE s.amt >= l.least AND s.year IS NOT NULL")
    assert read(sup, sql, role) == sorted(expected, key=repr)
    assert read(sup, f"SELECT count(*) FROM ({sql}) q", role) == [(len(expected),)]

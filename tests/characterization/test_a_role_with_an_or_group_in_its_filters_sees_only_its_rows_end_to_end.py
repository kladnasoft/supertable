"""
A role whose filters hold an ``OR`` group beside another condition sees the
rows of both, and no other.

``supertable/rbac/tests/test_an_or_group_beside_another_condition_is_one_group.py``
says what was wrong with the predicate (``(a) OR (b) AND c``) and holds the
text against its meaning.  Here the same roles read a real table through
``DataReader``: the rows a role is shown are the rows its filters mean, worked
out from the rows that were written.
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

ROWS = [
    {"k": 1, "grp": "g0", "status": "active"},
    {"k": 2, "grp": "g0", "status": "closed"},
    {"k": 3, "grp": "g1", "status": "active"},
    {"k": 4, "grp": "g1", "status": "closed"},
    {"k": 5, "grp": "g2", "status": "active"},
    {"k": 6, "grp": "g2", "status": "closed"},
]


def EQ(value):
    return {"operation": "=", "type": "value", "value": value}


G0_OR_G1 = {"OR": [{"grp": EQ("g0")}, {"grp": EQ("g1")}]}
ACTIVE = {"status": EQ("active")}

#: role -> (its filters, the rows they mean)
ROLES = {
    "group_then_condition": ([G0_OR_G1, ACTIVE], [1, 3]),
    "condition_then_group": ([ACTIVE, G0_OR_G1], [1, 3]),
    "one_dictionary": ([{**G0_OR_G1, **ACTIVE}], [1, 3]),
    "nested_as_documented": ({"AND": [ACTIVE, G0_OR_G1]}, [1, 3]),
    "group_alone": (G0_OR_G1, [1, 2, 3, 4]),
}


@pytest.fixture
def lake():
    sup = f"orf_{uuid.uuid4().hex[:10]}"
    SuperTable(sup, ORG)
    writer = DataWriter(super_name=sup, organization=ORG)
    # two files, and one row replaced, so that the role's view stands over a deletion vector
    writer.write(role_name=ADMIN, simple_name="t", overwrite_columns=["k"], data=pl.DataFrame(ROWS[:4]))
    writer.write(role_name=ADMIN, simple_name="t", overwrite_columns=["k"],
                 data=pl.DataFrame(ROWS[4:] + [{"k": 2, "grp": "g0", "status": "closed"}]))
    manager = RoleManager(super_name=sup, organization=ORG, actor_role_name=ADMIN)
    for name, (filters, _meant) in ROLES.items():
        manager.create_role({"role_name": name, "role": "reader",
                             "tables": {"t": {"columns": ["*"], "filters": filters}}})
    return sup


def read(sup, role, sql="SELECT k FROM t ORDER BY k", **kwargs):
    frame, status, message = DataReader(super_name=sup, organization=ORG, query=sql).execute(
        role_name=role, engine=engine.DUCKDB, **kwargs)
    assert str(status).endswith("OK"), message
    return frame


@pytest.mark.parametrize("role", list(ROLES))
def test_the_role_reads_the_rows_its_filters_mean(lake, role):
    _filters, meant = ROLES[role]
    assert read(lake, role).get_column("k").to_list() == meant
    assert read(lake, role, fullscan=True).get_column("k").to_list() == meant


@pytest.mark.parametrize("role", list(ROLES))
def test_so_does_every_other_way_of_asking(lake, role):
    _filters, meant = ROLES[role]
    assert read(lake, role, "SELECT count(*) AS n FROM t").row(0) == (len(meant),)
    closed_g0 = read(lake, role, "SELECT k FROM t WHERE grp = 'g0' AND status = 'closed'").get_column("k").to_list()
    assert closed_g0 == [k for k in meant if k == 2]
    joined = read(lake, role, "SELECT a.k FROM t a JOIN t b ON a.k = b.k ORDER BY 1").get_column("k").to_list()
    assert joined == meant


def test_the_admin_reads_every_row(lake):
    assert read(lake, ADMIN).get_column("k").to_list() == [1, 2, 3, 4, 5, 6]

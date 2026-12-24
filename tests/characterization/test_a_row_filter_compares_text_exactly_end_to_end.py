"""
The row filter of a role or of a share compares text exactly.

The reader's connections compare text without regard to case, so a role held
to ``tenant = 'acme'`` read the rows of ``ACME``.  Keys are compared exactly
by every write: they are other tenants.

What a filter means is taken from a DuckDB that was told no collation.  How
queries compare text is a setting, and is as it was unless it is set.
"""
from __future__ import annotations

import dataclasses
import uuid

import duckdb
import polars as pl
import pytest

from supertable import processing
from supertable.config.settings import settings as real_settings
from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.engine import duckdb as engine_duckdb
from supertable.engine import engine_common
from supertable.rbac.role_manager import RoleManager
from supertable.redis_catalog import RedisCatalog
from supertable.super_table import SuperTable
from supertable.utils import sql_parser
from supertable.utils.exact_text import compared_exactly
from tests.characterization.raw_files_oracle import ORG

ADMIN = "superadmin"
ROWS = {"id": [1, 2, 3, 4, 5, 6], "tenant": ["acme", "ACME", "Acme", "beta", None, "Zed"],
        "home": ["ACME", "ACME", "acme", "beta", "x", None], "n": [1, 2, 3, 4, 5, 6]}

CONDITIONS = [
    "tenant = 'acme'", "tenant <> 'acme'", "'ACME' = tenant", "tenant < 'a'", "tenant >= 'Acme'",
    "tenant IN ('acme', 'Zed')", "tenant NOT IN ('acme', 'Zed')", "tenant BETWEEN 'A' AND 'Z'",
    "tenant NOT BETWEEN 'A' AND 'Z'", "tenant = home", "tenant IS DISTINCT FROM 'acme'",
    "tenant IS NOT DISTINCT FROM home", "tenant = ANY(['acme', 'x'])", "tenant <> ALL(['acme', 'zed'])",
    "tenant IN (VALUES ('acme'), ('ZED'))", "nullif(tenant, 'acme') IS NULL",
    "CASE tenant WHEN 'acme' THEN true ELSE false END", "len(list_filter([tenant], x -> x = 'acme')) = 1",
    "split_part(tenant, 'c', 1) = 'a'", "upper(tenant) = 'acme'", "NOT (tenant = 'acme' OR home = 'BETA')",
    "tenant = 'acme' OR tenant = 'beta' OR tenant = 'ZED' OR n = 5", "tenant = 'acme' AND n < 3",
    "n = 3", "n IN ('1', '2')", "tenant LIKE 'a%'", "tenant ILIKE 'a%'", "(tenant, n) IN (('ACME', 2), ('ACME', 1))",
    # an operand that holds a comparison itself
    "nullif(tenant, '') = 'acme'", "coalesce(nullif(trim(tenant), ''), 'x') = 'ACME'",
    "CASE WHEN home = 'ACME' THEN tenant ELSE 'none' END = 'acme'", "if(n > 1, tenant, home) <> 'ACME'",
    # several columns, and constants that are written in another way than they are read
    "tenant BETWEEN home AND tenant", "tenant IN (home, 'Zed', tenant)", "(tenant = 'acme') IS TRUE",
    "(n > 1) IS TRUE AND tenant = 'ACME'", "n > 1e0 AND tenant = 'ACME'", "n = 2. AND tenant = 'ACME'",
]


@pytest.fixture(scope="module")
def tables():
    """The same rows on a connection as the reader has them, and on a plain one."""
    frame = pl.DataFrame(ROWS).to_arrow()
    plain, reader = duckdb.connect(), duckdb.connect()
    reader.execute("PRAGMA default_collation='nocase'")
    for con in (plain, reader):
        con.register("given", frame)
        con.execute("CREATE TABLE t AS SELECT * FROM given")
    yield plain, reader
    plain.close(), reader.close()


@pytest.mark.parametrize("condition", CONDITIONS)
def test_a_condition_means_what_it_means_without_a_collation(tables, condition):
    plain, reader = tables
    sql = "SELECT id FROM t WHERE {} ORDER BY id"
    assert (reader.execute(sql.format(compared_exactly(condition))).fetchall()
            == plain.execute(sql.format(condition)).fetchall())


def test_a_collation_the_filter_names_is_kept(tables):
    condition = "tenant COLLATE NOCASE = 'acme'"
    assert compared_exactly(condition) == condition


def test_a_list_of_values_is_one_choice():
    """A role can name thousands of tenants; the filter grows with them, and
    not by a CASE for each."""
    condition = " OR ".join(f"(\"tenant\" = 't{at}')" for at in range(500))
    assert compared_exactly(condition).count("CASE") == 1


def test_the_scan_is_handed_the_value(tmp_path):
    """The choice is made when the filter is bound: what is left of it is a
    comparison the scan can rule row groups out by."""
    path, exactly = tmp_path / "t.parquet", compared_exactly("tenant = 'acme'")
    pl.DataFrame(ROWS).write_parquet(path)
    con = duckdb.connect()
    con.execute("PRAGMA default_collation='nocase'")
    plan = con.execute(f"EXPLAIN SELECT id FROM read_parquet('{path}') WHERE {exactly}").fetchall()[0][1]
    con.close()
    assert "tenant='acme'" in plan and "lower" not in plan and "CASE" not in plan


@pytest.fixture
def lake():
    sup = f"exact_{uuid.uuid4().hex[:10]}"
    SuperTable(sup, ORG)
    writer = DataWriter(super_name=sup, organization=ORG)
    frame = pl.DataFrame(ROWS)
    writer.write(role_name=ADMIN, simple_name="t", overwrite_columns=["id"], data=frame[:3])
    writer.write(role_name=ADMIN, simple_name="t", overwrite_columns=["id"], data=frame[3:])
    yield sup
    engine_duckdb.reset_shared_duckdb_state()


def read(lake, sql, role=ADMIN):
    frame, status, message = DataReader(lake, ORG, sql).execute(role_name=role, engine=engine.DUCKDB)
    assert str(status).endswith("OK"), message
    return frame.rows()


def test_a_role_reads_its_own_tenant(lake):
    RoleManager(super_name=lake, organization=ORG, actor_role_name=ADMIN).create_role({
        "role": "reader", "role_name": "acme", "tables": {"t": {"columns": ["*"], "filters": {
            "tenant": {"operation": "=", "type": "value", "value": "acme"}}}}})
    assert read(lake, "SELECT id, tenant FROM t", role="acme") == [(1, "acme")]
    # and what the role asks is a query like any other
    assert read(lake, "SELECT count(*) FROM t WHERE tenant = 'ACME'", role="acme") == [(1,)]


def test_a_share_shows_the_rows_its_filter_names(lake):
    catalog = RedisCatalog()
    leaf = catalog.get_leaf(ORG, lake, "t")
    for row_filter, shown in (("tenant = 'ACME'", [2]), ("tenant IN ('acme', 'beta') AND home <> 'BETA'", [1, 4]),
                              ("nullif(tenant, '') = 'ACME'", [2]), ("(n > 1) IS TRUE AND tenant <= 'Acme'", [2, 3]),
                              ("tenant COLLATE NOCASE = 'acme'", [1, 2, 3])):
        catalog.set_leaf_payload_cas(ORG, lake, "t", {**leaf["payload"], "_row_filter": row_filter}, leaf["path"])
        assert read(lake, "SELECT id FROM t ORDER BY id") == [(at,) for at in shown], row_filter


def test_queries_compare_text_as_the_setting_says(lake, monkeypatch):
    questions = {
        "SELECT id FROM t WHERE tenant = 'acme' ORDER BY id": ([(1,), (2,), (3,)], [(1,)]),
        "SELECT count(*) FROM (SELECT tenant FROM t GROUP BY tenant)": ([(4,)], [(6,)]),
        # the file with 'Zed' and 'beta' is ruled out by code point, not by letter
        "SELECT id FROM t WHERE tenant > 'Y' AND tenant < 'a' ORDER BY id": ([], [(6,)]),
        "SELECT id FROM t WHERE tenant IN ('ACME', 'beta') ORDER BY id": ([(1,), (2,), (3,), (4,)], [(2,), (4,)]),
        "SELECT id FROM t WHERE tenant BETWEEN 'A' AND 'B' ORDER BY id": ([(1,), (2,), (3,)], [(2,), (3,)]),
    }
    for sql, (as_it_is, _) in questions.items():
        assert read(lake, sql) == as_it_is, sql
    exact = dataclasses.replace(real_settings, SUPERTABLE_DUCKDB_TEXT_COLLATION="binary")
    for module in (engine_common, processing, sql_parser):
        monkeypatch.setattr(module, "settings", exact)
    engine_duckdb.reset_shared_duckdb_state()
    for sql, (_, exactly) in questions.items():
        assert read(lake, sql) == exactly, sql


def test_a_collation_that_is_not_known_is_refused(monkeypatch, tmp_path):
    monkeypatch.setattr(engine_common, "settings", dataclasses.replace(
        real_settings, SUPERTABLE_DUCKDB_TEXT_COLLATION="turkish"))
    con = duckdb.connect()
    with pytest.raises(ValueError, match="SUPERTABLE_DUCKDB_TEXT_COLLATION='turkish'"):
        engine_common.init_connection(con, str(tmp_path))
    con.close()

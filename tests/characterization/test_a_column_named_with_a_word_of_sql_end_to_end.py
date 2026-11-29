"""
A table is read and written whatever its columns are called.

A column named with a word of the SQL grammar (``order``, ``group``,
``from``, ``to``, ``end``, ``desc`` and about a hundred more of DuckDB's
keywords) could not be read by name: the statement the library builds for a
read listed the column bare, and DuckDB did not parse it, however the query
itself quoted the name.  A column named ``null`` read as NULL in every row and
one named ``2024`` as the number 2024, without an error.  With the write
probe on (``SUPERTABLE_DUCKDB_WRITE_PROBE``), an upsert with ``newer_than``
on such a column compared against that literal: a stale row replaced a newer
one, or a newer row was dropped.

The library now quotes every column name it writes into SQL.  Here the real
writer and reader run over the hermetic fake Redis: one table with a column
for every keyword the installed DuckDB lists and for some other awkward
names, and then reads, a role, an empty table, upserts, deletes and
``newer_than`` on a handful of them.
"""
from __future__ import annotations

import dataclasses
import uuid

import duckdb
import polars as pl
import pytest

import supertable.processing as processing
from supertable.config.settings import settings as real_settings
from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.rbac.role_manager import RoleManager
from supertable.super_table import SuperTable

ORG = "kladna-soft"
ROLE = "superadmin"
T = "facts"

OTHER_NAMES = ["1st", "2024", "2024_sales", "_x", "current_date", "current_user", "localtime", "rowid",
               "Mixed", "UPPER", "é", "a b", "a-b", "a.b", 'q"uote', "count", "sum"]
# read, filtered, keyed and compared on, one by one
A_FEW = ["order", "from", "desc", "null", "true", "2024", "1st"]


def q(name: str) -> str:
    """The name as a query's author writes it to be sure of it."""
    return '"' + name.replace('"', '""') + '"'


def every_name():
    con = duckdb.connect()
    try:
        words = [row[0] for row in con.execute(
            "SELECT DISTINCT keyword_name FROM duckdb_keywords() ORDER BY 1").fetchall()]
    finally:
        con.close()
    names, seen = [], {"k"}
    for name in words + OTHER_NAMES:
        if name.lower() not in seen:
            seen.add(name.lower())
            names.append(name)
    return names


def new_lake():
    sup = f"names_{uuid.uuid4().hex[:10]}"
    SuperTable(sup, ORG)
    return sup, DataWriter(super_name=sup, organization=ORG)


def read(sup, sql, role=ROLE):
    frame, status, message = DataReader(super_name=sup, organization=ORG, query=sql).execute(
        role_name=role, engine=engine.DUCKDB)
    assert str(status).endswith("OK"), f"{message} :: {sql}"
    return frame


# --------------------------------------------------------------------------
# Every keyword of the installed DuckDB as a column
# --------------------------------------------------------------------------

def test_every_column_is_read_by_its_name():
    names = every_name()
    assert len(names) > 400 and "order" in names and "null" in names
    sup, writer = new_lake()
    data = {"k": [1, 2]}
    for i, name in enumerate(names):
        data[name] = [1000 + i, 2000 + i]
    writer.write(role_name=ROLE, simple_name=T, data=pl.DataFrame(data), overwrite_columns=[])
    wrong = []
    for start in range(0, len(names), 40):                   # forty columns a query
        some = names[start:start + 40]
        frame = read(sup, f"SELECT k, {', '.join(q(n) for n in some)} FROM {T} ORDER BY k")
        assert frame.columns == ["k"] + some
        for offset, name in enumerate(some):
            got, i = frame[name].to_list(), start + offset
            if got != [1000 + i, 2000 + i]:
                wrong.append((name, got))
    assert wrong == []
    # and all of them at once, with the columns the query does not name
    star = read(sup, f"SELECT * FROM {T} ORDER BY k")
    assert star.columns == ["k"] + names and star.row(0) == (1, *[1000 + i for i in range(len(names))])


# --------------------------------------------------------------------------
# A handful of them, in everything a table is used for
# --------------------------------------------------------------------------

@pytest.fixture(params=[False, True], ids=["matched in polars", "matched by the write probe"])
def write_probe(request, monkeypatch):
    monkeypatch.setattr(processing, "settings", dataclasses.replace(
        real_settings, SUPERTABLE_DUCKDB_WRITE_PROBE=request.param))
    return request.param


def another_process(sup):
    processing._FILE_KEY_VALUES.clear()
    processing._STATS_CACHE.clear()
    processing._TOMBSTONE_CACHE.clear()
    return DataWriter(super_name=sup, organization=ORG)


def rows(name, keys, tag):
    return pl.DataFrame({name: list(keys), "val": [f"{tag}{key}" for key in keys]})


@pytest.mark.parametrize("name", A_FEW)
def test_the_column_as_the_key_of_an_upsert_and_of_a_delete(name, write_probe):
    sup, writer = new_lake()
    writer.configure_table(role_name=ROLE, simple_name=T, max_memory_chunk_size=1024)
    writer.write(role_name=ROLE, simple_name=T, data=rows(name, [1, 2, 3], "a"), overwrite_columns=[name])
    writer.write(role_name=ROLE, simple_name=T, data=rows(name, [10, 11], "b"), overwrite_columns=[name])
    writer = another_process(sup)
    result = writer.write(role_name=ROLE, simple_name=T, data=rows(name, [2, 20], "up"), overwrite_columns=[name])
    assert result[2:] == (2, 1)
    result = writer.write(role_name=ROLE, simple_name=T, data=pl.DataFrame({name: [3, 99]}),
                          overwrite_columns=[name], delete_only=True)
    assert result[3] == 1
    frame = read(sup, f"SELECT {q(name)}, val FROM {T} ORDER BY val")
    assert frame.to_dicts() == [{name: 1, "val": "a1"}, {name: 10, "val": "b10"}, {name: 11, "val": "b11"},
                                {name: 2, "val": "up2"}, {name: 20, "val": "up20"}]


@pytest.mark.parametrize("name", A_FEW)
def test_the_column_as_what_an_upsert_has_to_be_newer_than(name, write_probe):
    sup, writer = new_lake()
    writer.configure_table(role_name=ROLE, simple_name=T, max_memory_chunk_size=1024)

    def versions(keys, version, tag):
        return pl.DataFrame({"k": list(keys), name: [version] * len(keys), "val": [f"{tag}{key}" for key in keys]})

    writer.write(role_name=ROLE, simple_name=T, data=versions([1, 2], 5, "v5-"), overwrite_columns=["k"])
    writer = another_process(sup)
    stale = writer.write(role_name=ROLE, simple_name=T, data=versions([1], 3, "v3-"),
                         overwrite_columns=["k"], newer_than=name)
    assert stale[2:] == (0, 0)                               # version 3 does not replace version 5
    fresh = writer.write(role_name=ROLE, simple_name=T, data=versions([2], 9, "v9-"),
                         overwrite_columns=["k"], newer_than=name)
    assert fresh[2:] == (1, 1)                               # version 9 does
    frame = read(sup, f"SELECT k, {q(name)}, val FROM {T} ORDER BY k")
    assert frame.to_dicts() == [{"k": 1, name: 5, "val": "v5-1"}, {"k": 2, name: 9, "val": "v9-2"}]


@pytest.fixture(params=A_FEW)
def lake(request):
    """Keys 1 to 3 in one file and 10, 11 in another, in the column named *name*."""
    name = request.param
    sup, writer = new_lake()
    writer.configure_table(role_name=ROLE, simple_name=T, max_memory_chunk_size=1024)
    writer.write(role_name=ROLE, simple_name=T, data=rows(name, [1, 2, 3], "a"), overwrite_columns=[])
    writer.write(role_name=ROLE, simple_name=T, data=rows(name, [10, 11], "b"), overwrite_columns=[])
    return sup, writer, name


def test_the_column_in_a_query(lake):
    sup, _, name = lake
    c = q(name)
    assert read(sup, f"SELECT {c} FROM {T} ORDER BY 1")[name].to_list() == [1, 2, 3, 10, 11]
    assert read(sup, f"SELECT val FROM {T} WHERE {c} >= 10 ORDER BY 1")["val"].to_list() == ["b10", "b11"]
    assert read(sup, f"SELECT val FROM {T} WHERE {c} = 2")["val"].to_list() == ["a2"]
    assert read(sup, f"SELECT val FROM {T} ORDER BY {c} DESC LIMIT 2")["val"].to_list() == ["b11", "b10"]
    assert read(sup, f"SELECT {c}, COUNT(*) AS n FROM {T} GROUP BY {c} ORDER BY 1")[name].to_list() == [1, 2, 3, 10, 11]
    assert read(sup, f"SELECT t.{c} AS x FROM {T} t WHERE t.{c} > 2 ORDER BY 1")["x"].to_list() == [3, 10, 11]
    assert read(sup, f"SELECT SUM({c}) AS total FROM {T}")["total"].to_list() == [27]
    assert read(sup, f"SELECT a.val FROM {T} a JOIN {T} b ON a.{c} = b.{c} WHERE b.{c} = 11")["val"].to_list() == ["b11"]


def test_the_column_under_a_role_that_may_see_it(lake):
    sup, _, name = lake
    RoleManager(super_name=sup, organization=ORG, actor_role_name=ROLE).create_role(
        {"role_name": "reader", "role": "reader", "tables": {T: {"columns": [name], "filters": ["*"]}}})
    assert read(sup, f"SELECT {q(name)} FROM {T} ORDER BY 1", role="reader")[name].to_list() == [1, 2, 3, 10, 11]
    star = read(sup, f"SELECT * FROM {T} ORDER BY 1", role="reader")
    assert star.columns == [name] and star[name].to_list() == [1, 2, 3, 10, 11]


def test_the_column_of_a_table_that_has_no_row_left(lake):
    sup, writer, name = lake
    writer.write(role_name=ROLE, simple_name=T, data=pl.DataFrame({name: [0]}), overwrite_columns=[],
                 delete_only=True)
    writer.compact(role_name=ROLE, simple_name=T)
    frame = read(sup, f"SELECT {q(name)}, val FROM {T}")
    assert frame.height == 0 and frame.columns == [name, "val"]


def test_a_column_is_found_whatever_case_the_query_writes(lake):
    sup, _, name = lake
    spelled = name.upper()
    assert read(sup, f"SELECT {q(spelled)} FROM {T} ORDER BY 1")[name].to_list() == [1, 2, 3, 10, 11]

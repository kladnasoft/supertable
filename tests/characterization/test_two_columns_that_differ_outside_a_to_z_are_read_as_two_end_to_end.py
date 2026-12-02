"""
A table with ``É`` in one file and ``é`` in another is read the same with its
files ruled out by a condition as with every file read, through the public
writer and reader.

``supertable/tests/test_two_columns_that_differ_outside_a_to_z_are_two_to_pruning.py``
says what was wrong: the two are two columns to the engine, and one to the
code that says which files a pruned read needs, so a condition that ruled the
other file out lost a column of ``SELECT *`` and made a query that named it a
Binder Error.

Each query is read three ways and has to come out the same: by plain DuckDB
over the table's files, by the reader with every file (``fullscan``), and by
the reader as it prunes.
"""
from __future__ import annotations

import uuid

import polars as pl
import pytest

from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.super_table import SuperTable
from tests.characterization.raw_files_oracle import ORG, oracle, rows_of

ROLE = "superadmin"


def lake_of(*frames) -> str:
    sup = f"az_{uuid.uuid4().hex[:10]}"
    SuperTable(sup, ORG)
    writer = DataWriter(super_name=sup, organization=ORG)
    for frame in frames:
        writer.write(role_name=ROLE, simple_name="t", data=frame, overwrite_columns=[])
    return sup


def through_the_reader(sup, sql, **options):
    frame, status, message = DataReader(super_name=sup, organization=ORG, query=sql).execute(
        role_name=ROLE, engine=engine.DUCKDB, **options)
    assert str(status).endswith("OK"), f"{message} :: {sql}"
    return frame.columns, sorted(frame.rows(), key=repr)


def three_ways(sup, sql):
    con = oracle(sup, ["t"])
    try:
        relation = con.sql(sql)
        plain = (list(relation.columns), sorted(rows_of(relation), key=repr))
    finally:
        con.close()
    every_file = through_the_reader(sup, sql, fullscan=True)
    pruned = through_the_reader(sup, sql)
    assert every_file == plain, sql
    assert pruned == plain, sql
    return pruned


@pytest.fixture
def one_spelling_a_file():
    return lake_of(pl.DataFrame({"k": [1], "É": [10]}), pl.DataFrame({"k": [2], "é": [20]}))


def test_a_star_with_a_condition_has_both_columns(one_spelling_a_file):
    assert three_ways(one_spelling_a_file, "SELECT * FROM t WHERE k = 1") == (
        ["k", "É", "é"], [(1, 10, None)])                    # pruned: ['k', 'É'], [(1, 10)]
    assert three_ways(one_spelling_a_file, "SELECT * FROM t WHERE k = 2") == (
        ["k", "É", "é"], [(2, None, 20)])


@pytest.mark.parametrize("sql, expected", [
    ('SELECT k, "é" FROM t WHERE k = 1', [(1, None)]),       # pruned: Binder Error
    ('SELECT k, "É" FROM t WHERE k = 2', [(2, None)]),
    ('SELECT k, "É", "é" FROM t WHERE k = 1', [(1, 10, None)]),
    ('SELECT count("é") AS n FROM t WHERE k = 1', [(0,)]),
    ('SELECT * FROM t WHERE "é" = 20', [(2, None, 20)]),
    ('SELECT * FROM t WHERE "É" = 10', [(1, 10, None)]),
    ('SELECT * FROM t WHERE "é" BETWEEN 5 AND 1', []),
    ("SELECT * FROM t ORDER BY k LIMIT 1", [(1, 10, None)]),
])
def test_a_query_that_names_either_is_read_the_same_three_ways(one_spelling_a_file, sql, expected):
    assert three_ways(one_spelling_a_file, sql)[1] == expected


def test_a_later_write_that_adds_the_other_spelling_beside_the_first():
    sup = lake_of(pl.DataFrame({"k": [1], "é": [10]}), pl.DataFrame({"k": [2], "é": [20], "É": [21]}))

    assert three_ways(sup, "SELECT * FROM t WHERE k = 1") == (["k", "é", "É"], [(1, 10, None)])
    assert three_ways(sup, 'SELECT k, "É" FROM t WHERE k = 1')[1] == [(1, None)]
    assert three_ways(sup, 'SELECT k, coalesce("É", -1) AS up FROM t WHERE k = 1')[1] == [(1, -1)]
    assert three_ways(sup, 'SELECT k FROM t WHERE "É" = 21')[1] == [(2,)]


def test_the_case_of_a_to_z_is_no_difference_as_before():
    sup = lake_of(pl.DataFrame({"k": [1], "Val": [10]}), pl.DataFrame({"k": [2], "val": [20]}))

    assert three_ways(sup, "SELECT * FROM t WHERE k = 2") == (["k", "Val"], [(2, 20)])
    assert three_ways(sup, "SELECT k, VAL FROM t WHERE k = 1")[1] == [(1, 10)]

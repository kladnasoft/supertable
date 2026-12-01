"""
A column name of three parts rules no file out.

A read is narrowed to the files whose statistics could hold a row for the
query's ``WHERE`` (``SQLParser.get_predicate_constraints``).  The conditions
are taken from SQLGlot's reading of the query, and the two engines do not
read a name of three parts alike:

    SELECT e.id, "user".country
      FROM events e JOIN users AS "user" ON e.uid = "user".id
     WHERE e."user".id = 500

``events`` has a struct column ``user``.  DuckDB, with a table ``e`` in the
query, reads ``e."user".id`` as the field ``id`` of the column ``user`` of
``e``.  SQLGlot reads it as the column ``id`` of a table ``user`` in a
database ``e``, and the query has a table it calls ``user``: the bound
``id = 500`` was put on ``users``, every file of ``users`` without an ``id``
of 500 was ruled out, and the join lost rows.  A full scan was right.

Such a name gives no bound now, whatever it stands for.  Held here on the
parser alone; ``tests/characterization`` reads such tables with the reader.
"""
from __future__ import annotations

import os

import pytest

os.environ.setdefault("SUPERTABLE_ORGANIZATION", "test_org")
os.environ.setdefault("SUPERTABLE_SUPERUSER_TOKEN", "test_token")

from supertable.utils.sql_parser import SQLParser  # noqa: E402

LAKE = "lake1"
JOINED = 'FROM events e JOIN users AS "user" ON e.uid = "user".id'


def constraints(sql):
    return SQLParser(super_name=LAKE, query=sql, dialect="duckdb").get_predicate_constraints()


def bounds_of(sql, table):
    """``{column: (lo, hi)}`` for each scan of *table* in *sql*."""
    return [{column: (interval.lo, interval.hi) for column, interval in scan.items()}
            for scan in constraints(sql).get((LAKE, table), [])]


@pytest.mark.parametrize("condition", [
    'e."user".id = 500',
    'e."user".id IN (500, 501)',
    'e."user".id BETWEEN 500 AND 501',
    'e."user".id >= 500',
    '500 = e."user".id',
    'e."user".id = 500 AND e."user".name = \'a\'',
])
def test_a_field_written_with_its_table_is_no_bound_on_the_table_named_like_the_column(condition):
    sql = f'SELECT e.id, "user".country {JOINED} WHERE {condition}'
    assert bounds_of(sql, "users") == [{}]
    assert bounds_of(sql, "events") == [{}]


def test_nor_with_the_table_written_out():
    sql = ('SELECT events.id FROM events JOIN users AS "user" ON events.uid = "user".id '
           'WHERE events."user".id = 500')
    assert bounds_of(sql, "users") == [{}]
    assert bounds_of(sql, "events") == [{}]


def test_nor_with_a_lake_written_before_the_table():
    """Three parts that do mean lake, table and column: nothing says so here
    without the columns of the tables, and no bound is no wrong answer."""
    sql = f"SELECT id FROM {LAKE}.events WHERE {LAKE}.events.id = 500"
    assert bounds_of(sql, "events") == [{}]
    four = f"SELECT id FROM {LAKE}.events WHERE main.{LAKE}.events.id = 500"
    assert bounds_of(four, "events") == [{}]


def test_the_other_conditions_of_such_a_query_keep_their_bounds():
    sql = (f'SELECT e.id {JOINED} '
           'WHERE e."user".id = 500 AND e.id > 10 AND "user".id < 7')
    assert bounds_of(sql, "events") == [{"id": (10, None)}]
    assert bounds_of(sql, "users") == [{"id": (None, 7)}]


@pytest.mark.parametrize("sql, table, expected", [
    ("SELECT id FROM events WHERE id = 500", "events", [{"id": (500, 500)}]),
    ("SELECT e.id FROM events e WHERE e.id = 500", "events", [{"id": (500, 500)}]),
    ("SELECT events.id FROM events WHERE events.id BETWEEN 1 AND 9", "events", [{"id": (1, 9)}]),
    (f'SELECT e.id {JOINED} WHERE "user".id = 5', "users", [{"id": (5, 5)}]),
    (f'SELECT e.id {JOINED} WHERE e.uid IN (2, 5)', "events", [{"uid": (2, 5)}]),
])
def test_a_name_of_one_or_two_parts_gives_the_bound_it_gave(sql, table, expected):
    assert bounds_of(sql, table) == expected

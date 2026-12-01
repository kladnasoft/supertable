"""
A condition on a struct's field, written with its table, takes no rows of
another table out of a join.

``supertable/utils/tests/test_a_name_of_three_parts_rules_no_file_out.py``
says what was wrong: ``e."user".id = 500`` is the field ``id`` of the column
``user`` of ``e`` to DuckDB, and was taken for the column ``id`` of the table
the query calls ``user``, whose files were then ruled out by it.

Here the real writer makes the two tables and the real reader joins them:
pruned, with ``fullscan``, and against the tables' files in plain DuckDB
(``raw_files_oracle``).  The pruned read returned one row of two, and counted
one of three.
"""
from __future__ import annotations

import uuid

import polars as pl
import pytest

from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.super_table import SuperTable
from tests.characterization.raw_files_oracle import ORG, oracle, rows_of

ADMIN = "superadmin"
JOINED = 'FROM events e JOIN users AS "user" ON e.uid = "user".id'


@pytest.fixture
def lake():
    """``users``: three files (ids 1-3, 4-6, 7-9).  ``events``: a struct
    column ``user`` with a field ``id``."""
    sup = f"parts_{uuid.uuid4().hex[:10]}"
    SuperTable(sup, ORG)
    writer = DataWriter(super_name=sup, organization=ORG)
    for first in (1, 4, 7):
        writer.write(role_name=ADMIN, simple_name="users", overwrite_columns=["id"],
                     data=pl.DataFrame({"id": [first, first + 1, first + 2],
                                        "country": [f"c{first}", f"c{first + 1}", f"c{first + 2}"]}))
    writer.write(role_name=ADMIN, simple_name="events", overwrite_columns=["id"], data=pl.DataFrame({
        "id": [10, 11, 12], "uid": [2, 5, 8],
        "user": [{"id": 500, "name": "a"}, {"id": 500, "name": "b"}, {"id": 501, "name": "c"}]}))
    return sup


def read(sup, sql, **how):
    frame, status, message = DataReader(super_name=sup, organization=ORG, query=sql).execute(
        role_name=ADMIN, engine=engine.DUCKDB, **how)
    assert str(status).endswith("OK"), f"{message} :: {sql}"
    return frame


QUERIES = {
    f'SELECT e.id, "user".country {JOINED} WHERE e."user".id = 500': [(10, "c2"), (11, "c5")],     # was one row
    ('SELECT events.id, "user".country FROM events JOIN users AS "user" ON events.uid = "user".id '
     'WHERE events."user".id = 500'): [(10, "c2"), (11, "c5")],
    f'SELECT count(*) AS n {JOINED} WHERE e."user".id IN (500, 501)': [(3,)],                      # was 1
    f'SELECT count(*) AS n {JOINED} WHERE e."user".id BETWEEN 500 AND 501': [(3,)],
    ('SELECT count(*) AS n FROM events e LEFT JOIN users AS "user" ON e.uid = "user".id '
     'WHERE e."user".id >= 500 AND "user".country IS NOT NULL'): [(3,)],
    f'SELECT e.id {JOINED} WHERE e."user".id = 501': [(12,)],
    f'SELECT e.id {JOINED} WHERE e."user".id = 500 AND e.id > 10': [(11,)],
    # the conditions that are on the other table rule its files out as before, and are right
    f'SELECT e.id {JOINED} WHERE "user".id = 5': [(11,)],
    f'SELECT e.id {JOINED} WHERE "user".id >= 5 AND e."user".id = 500': [(11,)],
    f'SELECT e.id {JOINED} WHERE "user".country = \'c8\'': [(12,)],
}


@pytest.mark.parametrize("sql", list(QUERIES))
def test_the_join_returns_its_rows(lake, sql):
    held = oracle(lake, ["events", "users"])
    expected = rows_of(held.execute(sql))
    assert expected == QUERIES[sql]
    assert rows_of(read(lake, sql)) == expected
    assert rows_of(read(lake, sql, fullscan=True)) == expected


def test_the_files_of_the_other_table_are_still_ruled_out_by_its_own_conditions(lake):
    """Pruning is not switched off for such a query: a condition on
    ``users`` itself reads one of its three files."""
    reader = DataReader(super_name=lake, organization=ORG,
                        query=f'SELECT e.id {JOINED} WHERE "user".id = 5 AND e."user".id = 500')
    frame, status, message = reader.execute(role_name=ADMIN, engine=engine.DUCKDB)
    assert str(status).endswith("OK"), message
    assert frame.rows() == [(11,)]
    stats = {key: value for stat in reader.plan_stats.stats for key, value in stat.items()}
    assert (stats["FILES_BEFORE_PRUNE"], stats["FILES_KEPT"]) == (4, 2)

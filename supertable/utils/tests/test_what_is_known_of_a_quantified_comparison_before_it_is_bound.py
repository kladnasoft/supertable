"""
What DuckDB's reading of a query says of its quantified comparisons without
binding it.

The parser records what is known of the
two sides (``quantified_sides``): a column of stored tables, named with the
tables it can be a column of, where DuckDB can take the name for nothing
else.  The reader binds a query a second time only where this says too
little (``engine.duckdb._quantified_casts_to_check``).
"""
from __future__ import annotations

import pytest

from supertable.utils.engine_reading import engine_reading

Z = ("", "z", "")
DATE = "SELECT DATE '2024-03-31'"


def left_of(sql: str):
    (left, _right), = engine_reading(sql).quantified_sides
    return left


@pytest.mark.parametrize("sql, left", [
    # a column of the one table, and of every table the name could be in
    ("SELECT * FROM z WHERE id IN (SELECT id FROM o)", ((Z,), "id")),
    ("SELECT * FROM z AS x WHERE ID IN (SELECT id FROM o)", ((("", "z", "x"),), "id")),
    ("SELECT * FROM z JOIN o ON z.id = o.id WHERE name IN (SELECT code FROM p)", ((Z, ("", "o", "")), "name")),
    ("SELECT 1 FROM z WHERE EXISTS (SELECT 1 FROM p WHERE ts IN (SELECT day FROM o))", ((("", "p", ""),), "ts")),
    # a column written with its table
    ("SELECT * FROM z AS x JOIN o ON x.id = o.id WHERE x.id IN (SELECT id FROM p)", ((("", "z", "x"),), "id")),
    ("SELECT * FROM lake.z WHERE z.id IN (SELECT 1)", ((("lake", "z", ""),), "id")),
    # no zone by its type
    ("SELECT * FROM z WHERE CAST(ts AS DATE) IN (SELECT 1)", True),
    ("SELECT * FROM z WHERE 'n1' IN (SELECT code FROM o)", True),
    # another thing could go by the name, or nothing is known of it
    ("WITH c AS (SELECT ts AS id FROM z) SELECT id FROM c WHERE id IN (SELECT 1)", None),
    ("SELECT id FROM (SELECT ts AS id FROM z) q WHERE id IN (SELECT 1)", None),
    ("SELECT * FROM z AS x JOIN (SELECT 1 AS id) y ON true WHERE id IN (SELECT 1)", None),
    ("SELECT ts AS id FROM z ORDER BY id IN (SELECT 1)", None),
    ("SELECT * FROM z AS id WHERE id IN (SELECT 1)", None),
    ("SELECT * FROM z AS t(a, b) WHERE a IN (SELECT 1)", None),
    ("SELECT * FROM z WHERE current_timestamp IN (SELECT 1)", None),
    ("SELECT * FROM z WHERE s.t IN (SELECT 1)", None),
    ("SELECT * FROM z WHERE lower(name) IN (SELECT code FROM o)", None),
    ("SELECT * FROM z WHERE TIMESTAMPTZ '2024-03-31 00:00:00+00' IN (SELECT 1)", None),
    ("SELECT * FROM z WHERE CAST(x AS STRUCT(t TIMESTAMPTZ)) IN (SELECT 1)", None),
])
def test_what_the_left_side_is_by_the_text_alone(sql, left):
    assert left_of(sql) == left


@pytest.mark.parametrize("right, without_a_local_time", [
    ("SELECT 5", True),
    ("SELECT CAST(x AS BIGINT) FROM o", True),
    ("SELECT CAST(day AS TIMESTAMPTZ) FROM o", True),
    ("SELECT 'a' WHERE false", True),
    (DATE, False),
    ("SELECT TIMESTAMP '2024-03-31 00:00:00'", False),
    ("SELECT CAST(x AS STRUCT(d DATE)) FROM o", False),
    ("SELECT CAST(x AS DATE[]) FROM o", False),
    ("SELECT CAST(x AS a_type_of_the_callers) FROM o", False),
    ("SELECT day FROM o", (("", "o", ""), ("day",))),
    ("SELECT 1 UNION SELECT DATE '2024-03-31'", False),
    ("VALUES (DATE '2024-03-31')", False),
])
def test_what_the_subquerys_side_is_by_the_text_alone(right, without_a_local_time):
    (_left, known), = engine_reading(f"SELECT * FROM z WHERE ts IN ({right})").quantified_sides
    assert known == without_a_local_time


@pytest.mark.parametrize("sql, may_be_written_into", [
    (f"SELECT id FROM z WHERE ts IN ({DATE})", [True]),
    (f"SELECT id, ts IN ({DATE}) AS m FROM z", [True]),
    (f"SELECT id FROM z ORDER BY ts IN ({DATE})", [True]),
    (f"SELECT id FROM z WHERE EXISTS (SELECT ts IN ({DATE}) FROM z)", [True]),
    (f"SELECT 1, true UNION ALL SELECT id, ts IN ({DATE}) FROM z", [True]),
    (f"SELECT id, ts IN ({DATE}) FROM z", [True]),
    (f"SELECT id, ts IN ({DATE}) FROM z UNION ALL SELECT 1, true", [True]),
    (f"SELECT * FROM (SELECT id, ts IN ({DATE}) FROM z) q", [True]),
    (f"WITH c AS (SELECT id, ts IN ({DATE}) FROM z) SELECT c.* FROM c", [True]),
    (f"SELECT #2 FROM (SELECT id, ts IN ({DATE}) FROM z) q", [True]),
    (f"SELECT q FROM (SELECT id, ts IN ({DATE}) FROM z) q", [True]),
    (f"SELECT \"(ts = ANY(SELECT CAST('2024-03-31' AS \"\"DATE\"\")))\" FROM (SELECT ts IN ({DATE}) FROM z) q", [True]),
    (f"SELECT q.id FROM (SELECT id, ts IN ({DATE}) FROM z) q NATURAL JOIN (SELECT 1 AS id) r", [True]),
    (f"SELECT id FROM (SELECT id, ts IN ({DATE}) FROM z) q ORDER BY COLUMNS('i.*')", [True]),
    # a name nobody reads
    (f"WITH c AS (SELECT id, ts IN ({DATE}) FROM z) SELECT 1 FROM c", [True]),
    (f"SELECT count(*) FROM (SELECT id, ts IN ({DATE}) FROM z) q", [True]),
    (f"SELECT q.id FROM (SELECT id, ts IN ({DATE}) FROM z) q JOIN (SELECT 1 AS id) r USING (id)", [True]),
    (f"SELECT id FROM (SELECT id, ts IN ({DATE}) FROM z) q ORDER BY ALL", [True]),
    (f"WITH c AS (SELECT 1 AS k) SELECT ts IN ({DATE}) FROM z", [True]),
    (f"SELECT 1, true UNION ALL BY NAME SELECT id, ts IN ({DATE}) FROM z", [True]),
    (f"SELECT CASE WHEN ts IN ({DATE}) THEN 1 END, id FROM z WHERE ts IN ({DATE})", [True, True]),
    (f"SELECT q.* FROM (SELECT id, ts IN ({DATE}) FROM z) AS q(a, b)", [True]),
])
def test_a_cast_can_preserve_the_original_implicit_name(sql, may_be_written_into):
    reading = engine_reading(sql)
    assert [bool(scalar) for _left, _right, _source, scalar in reading.quantified_operands] == may_be_written_into

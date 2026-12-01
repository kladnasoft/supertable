"""
An ``OR`` group that stands beside another condition is one group.

A role's row filter is a document: a list of filters is their conjunction, a
dictionary holds column conditions and ``AND`` / ``OR`` / ``NOT`` groups.
``FilterBuilder`` writes it as the predicate of the role's view.

It wrote an ``OR`` group as ``(a) OR (b)`` and joined it with what stood
beside it by ``AND``, without parentheses around the group:

    filters = [{"OR": [grp = g0, grp = g1]}, {"status": = active}]
    ->  ("grp" = 'g0') OR ("grp" = 'g1') AND "status" = 'active'

``AND`` binds tighter than ``OR``, so that is ``g0 OR (g1 AND active)``: every
row of ``g0`` was shown to the role, whatever its status.  The same for one
dictionary that holds ``OR`` and a column, and for the items in the other
order.  Only the nested form (``{"AND": [..., {"OR": [...]}]}``) was written
right.

Here the predicate ``FilterBuilder`` writes is run by DuckDB over a table of
every combination of the three columns, and compared with the meaning of the
document worked out in Python (``holds``), which shares nothing with the
builder.  The texts of the reported shapes are pinned as well.
"""
from __future__ import annotations

import itertools

import duckdb
import pytest

from supertable.rbac.filter_builder import FilterBuilder


def EQ(value):
    return {"operation": "=", "type": "value", "value": value}


G0, G1, G2 = {"grp": EQ("g0")}, {"grp": EQ("g1")}, {"grp": EQ("g2")}
ACTIVE, CLOSED = {"status": EQ("active")}, {"status": EQ("closed")}
N_2_TO_3 = {"n": {"range": [{"operation": ">=", "type": "value", "value": "2"},
                            {"operation": "<=", "type": "value", "value": "3"}]}}

ROWS = [
    {"id": i, "grp": grp, "status": status, "n": n}
    for i, (grp, status, n) in enumerate(itertools.product(("g0", "g1", "g2"), ("active", "closed"), (1, 2, 3, 4)))
]


def holds(spec, row) -> bool:
    """What a filter document means for one row, written out."""
    if isinstance(spec, list):
        return all(holds(item, row) for item in spec)
    answer = True
    for key, val in spec.items():
        if key == "AND":
            ok = all(holds(item, row) for item in val)
        elif key == "OR":
            ok = any(holds(item, row) for item in val)
        elif key == "NOT":
            ok = not holds(val, row)
        elif "range" in val:
            ok = all(_compare(row[key], cond) for cond in val["range"])
        else:
            ok = _compare(row[key], val)
        answer = answer and ok
    return answer


def _compare(have, cond) -> bool:
    want = type(have)(cond["value"])
    return {"=": have == want, ">=": have >= want, "<=": have <= want}[cond["operation"]]


def predicate(filters) -> str:
    """The predicate as ``restrict_read_access`` takes it from the builder."""
    generated = FilterBuilder("__PLACEHOLDER__", ["*"], {"filters": filters}).filter_query
    return generated[generated.upper().index("WHERE ") + 6:]


@pytest.fixture(scope="module")
def table():
    con = duckdb.connect()
    con.execute("CREATE TABLE t (id INTEGER, grp VARCHAR, status VARCHAR, n INTEGER)")
    con.executemany("INSERT INTO t VALUES (?, ?, ?, ?)", [(r["id"], r["grp"], r["status"], r["n"]) for r in ROWS])
    yield con
    con.close()


SHAPES = {
    "a list: an OR group, then a condition": [{"OR": [G0, G1]}, ACTIVE],
    "a list: a condition, then an OR group": [ACTIVE, {"OR": [G0, G1]}],
    "one dictionary with OR and a column": [{"OR": [G0, G1], **ACTIVE}],
    "one dictionary, the column first": [{**ACTIVE, "OR": [G0, G1]}],
    "a dictionary that is not in a list": {"OR": [G0, G1], **ACTIVE},
    "two OR groups in a list": [{"OR": [G0, G1]}, {"OR": [ACTIVE, {"n": EQ("4")}]}],
    "an OR group beside a range": [{"OR": [G0, G2]}, N_2_TO_3],
    "an OR group, a range and a condition": [{"OR": [G0, G2]}, N_2_TO_3, CLOSED],
    "an OR group of AND groups beside a condition": [{"OR": [{"AND": [G0, ACTIVE]}, {"AND": [G1, CLOSED]}]}, N_2_TO_3],
    "an OR group beside a NOT": [{"OR": [G0, G1]}, {"NOT": ACTIVE}],
    "an OR group and an AND group in one dictionary": [{"OR": [G0, G1], "AND": [ACTIVE, N_2_TO_3]}],
    "an OR group inside a list inside a list": [[{"OR": [G0, G1]}], ACTIVE],
    # the shapes that were right before, and stay as they were
    "the nested form of the documentation": {"AND": [ACTIVE, {"OR": [G0, G1]}]},
    "an OR group alone": {"OR": [G0, G1]},
    "an OR group alone in a list": [{"OR": [G0, G1]}],
    "an OR group of one member beside a condition": [{"OR": [G0]}, ACTIVE],
    "a NOT over an OR group": {"NOT": {"OR": [G0, ACTIVE]}},
    "an AND group beside a condition": [{"AND": [G0, ACTIVE]}, N_2_TO_3],
    "an OR group inside an OR group": {"OR": [G2, {"OR": [G0, {"AND": [G1, ACTIVE]}]}]},
    "conditions only": [G0, ACTIVE, N_2_TO_3],
}


@pytest.mark.parametrize("name", list(SHAPES))
def test_the_predicate_keeps_the_rows_the_document_means(table, name):
    filters = SHAPES[name]
    text = predicate(filters)
    kept = sorted(row[0] for row in table.execute(f"SELECT id FROM t WHERE {text}").fetchall())
    meant = sorted(row["id"] for row in ROWS if holds(filters, row))
    assert kept == meant, f"{name}: written as {text}"
    assert 0 < len(meant) < len(ROWS), "a shape that keeps every row or none shows nothing"


def test_the_reported_shapes_as_they_are_written_now():
    group = "((\"grp\" = 'g0') OR (\"grp\" = 'g1'))"
    assert predicate([{"OR": [G0, G1]}, ACTIVE]) == group + " AND \"status\" = 'active'"
    assert predicate([ACTIVE, {"OR": [G0, G1]}]) == "\"status\" = 'active' AND " + group
    assert predicate([{"OR": [G0, G1], **ACTIVE}]) == group + " AND \"status\" = 'active'"


def test_a_group_that_stands_alone_is_written_as_it_was():
    assert predicate({"OR": [G0, G1]}) == "(\"grp\" = 'g0') OR (\"grp\" = 'g1')"
    assert predicate([{"OR": [G0, G1]}]) == "(\"grp\" = 'g0') OR (\"grp\" = 'g1')"
    assert predicate({"AND": [ACTIVE, {"OR": [G0, G1]}]}) == (
        "(\"status\" = 'active') AND ((\"grp\" = 'g0') OR (\"grp\" = 'g1'))")
    assert predicate([G0, ACTIVE]) == "\"grp\" = 'g0' AND \"status\" = 'active'"


def test_the_check_would_see_the_group_written_without_its_parentheses(table):
    """The predicate as it was written before, run the same way: it keeps rows
    the document does not mean, so the comparison above can fail."""
    filters = [{"OR": [G0, G1]}, ACTIVE]
    as_it_was = "(\"grp\" = 'g0') OR (\"grp\" = 'g1') AND \"status\" = 'active'"
    kept = sorted(row[0] for row in table.execute(f"SELECT id FROM t WHERE {as_it_was}").fetchall())
    meant = sorted(row["id"] for row in ROWS if holds(filters, row))
    assert set(meant) < set(kept)
    assert any(ROWS[i]["grp"] == "g0" and ROWS[i]["status"] == "closed" for i in set(kept) - set(meant))

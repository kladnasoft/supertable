"""
A bound on a column the reader is not shown rules no file out.

The estimator rules a file out when a condition of the query on one of the
table's columns cannot hold for any row of the file (``_prune_files``).  A
condition is one on that table's rows while DuckDB binds the column's name to
the table, and it binds the name to the view the reader is given: a column a
role's column list, its exclusions or a share's ``_allowed_columns`` hide is
not there, and the name is bound to something further out in the query (the
outer row of a correlated subquery, an item of the select list).  The bound
was held against the table's statistics all the same.  Rows went missing from
the pruned read, and the rows that stayed told the reader which files hold
which values of a column it may not read.

``bounds_on_columns_shown`` takes such bounds out before the files are judged.
Held here on the function, and on ``_prune_files`` over real Parquet footers;
``tests/characterization`` reads under such roles and shares end to end.
"""
from __future__ import annotations

from unittest.mock import MagicMock

import polars as pl
import pyarrow.parquet as pq
import pytest

from supertable.data_classes import PredInterval, RbacViewDef
from supertable.engine.data_estimator import DataEstimator, bounds_on_columns_shown
from supertable.processing import STATS_SCHEMA, _stats_rows_for_metadata


def _equals(value) -> PredInterval:
    return PredInterval("numeric", value, True, value, True)


SECRET_IS_42 = {"secret": _equals(42)}


# ---------------------------------------------------------------------------
# Which bounds are left
# ---------------------------------------------------------------------------

def test_with_nothing_hidden_the_bounds_are_handed_back_as_they_are():
    occurrences = [dict(SECRET_IS_42), {"id": _equals(1)}]
    assert bounds_on_columns_shown(occurrences) is occurrences
    assert bounds_on_columns_shown(occurrences, [RbacViewDef()]) is occurrences
    assert bounds_on_columns_shown(occurrences, [RbacViewDef(where_clause="region = 'eu'")]) is occurrences
    assert bounds_on_columns_shown(occurrences, [], [["*"]]) is occurrences
    assert bounds_on_columns_shown(occurrences, [RbacViewDef()], [["*"], None]) is occurrences


def test_a_column_the_roles_list_leaves_out_gives_no_bound():
    occurrences = [{"secret": _equals(42), "id": _equals(1)}, dict(SECRET_IS_42)]
    left = bounds_on_columns_shown(occurrences, [RbacViewDef(allowed_columns=["id", "a"])])
    assert left == [{"id": _equals(1)}, {}]
    assert occurrences[1] == SECRET_IS_42                       # what was handed in is not changed


def test_an_excluded_column_gives_no_bound():
    view = RbacViewDef(excluded_columns=["secret"])
    assert bounds_on_columns_shown([dict(SECRET_IS_42)], [view]) == [{}]
    assert bounds_on_columns_shown([{"id": _equals(1)}], [view]) == [{"id": _equals(1)}]
    both = RbacViewDef(allowed_columns=["id", "secret"], excluded_columns=["secret"])
    assert bounds_on_columns_shown([{"secret": _equals(42), "id": _equals(1)}], [both]) == [{"id": _equals(1)}]


def test_a_column_the_shares_list_leaves_out_gives_no_bound():
    occurrences = [{"secret": _equals(42), "id": _equals(1)}]
    assert bounds_on_columns_shown(occurrences, [], [["id"]]) == [{"id": _equals(1)}]
    assert bounds_on_columns_shown(occurrences, [], ["id"]) == [{"id": _equals(1)}]        # one name, as a role's
    # beside a role's list a column has to be in both
    assert bounds_on_columns_shown(occurrences, [RbacViewDef(allowed_columns=["secret"])], [["id"]]) == [{}]
    assert bounds_on_columns_shown(
        occurrences, [RbacViewDef(allowed_columns=["secret", "id"])], [["id", "secret"]]) == occurrences


@pytest.mark.parametrize("share_columns", [[], [""], {"id": True}, 7])
def test_a_shares_list_that_shows_nothing_or_cannot_be_read_gives_no_bound(share_columns):
    """The read is refused when the share's policy is applied; until then
    nothing is ruled out by a column nobody is shown."""
    assert bounds_on_columns_shown([{"id": _equals(1)}], [], [share_columns]) == [{}]


def test_every_alias_of_the_table_has_to_show_the_column():
    occurrences = [dict(SECRET_IS_42)]
    shows, hides = RbacViewDef(allowed_columns=["id", "secret"]), RbacViewDef(allowed_columns=["id"])
    assert bounds_on_columns_shown(occurrences, [shows, shows]) == occurrences
    assert bounds_on_columns_shown(occurrences, [shows, hides]) == [{}]
    assert bounds_on_columns_shown(occurrences, [hides, shows]) == [{}]


def test_names_are_compared_as_duckdb_compares_them():
    """Without regard to the case of A to Z, and to nothing else: the view is
    made the same way (``engine_common.rbac_view_select``)."""
    view = RbacViewDef(allowed_columns=["ID", "Straße", "é", "a "])
    kept = lambda column: bounds_on_columns_shown([{column: _equals(1)}], [view]) == [{column: _equals(1)}]
    assert kept("id") and kept("Id") and kept("STRAßE") and kept("é") and kept("a ")
    assert not kept("É")                      # another column to DuckDB
    assert not kept("strasse")
    assert not kept("a")                      # the padded name is a name of its own
    hidden = RbacViewDef(excluded_columns=["Secret"])
    assert bounds_on_columns_shown([{"SECRET": _equals(1)}], [hidden]) == [{}]


# ---------------------------------------------------------------------------
# Which files are left
# ---------------------------------------------------------------------------

@pytest.fixture
def table(tmp_path):
    """Six files of one row: ``id`` 1..6, ``a`` = 10 * id, ``secret`` as below."""
    secrets = [17, 42, 3, 88, 58, 71]
    paths, rows = [], []
    for number, secret in enumerate(secrets, start=1):
        path = str(tmp_path / f"file_{number}.parquet")
        pl.DataFrame({"id": [number], "a": [10 * number], "secret": [secret]}).write_parquet(path, statistics=True)
        paths.append(path)
        rows.extend(_stats_rows_for_metadata(path, pq.read_metadata(path)))
    return paths, pl.DataFrame(rows, schema=STATS_SCHEMA)


def _kept(table, bounds, views=None, share_columns=()):
    paths, stats = table
    estimator = DataEstimator(organization="org", storage=MagicMock(), tables=[],
                              predicate_constraints={("lake", "t"): bounds})
    if views is not None:
        estimator.reader_views = {("lake", "t"): views}
    kept = estimator._prune_files("lake", "t", paths, stats, share_columns=share_columns)
    return [paths.index(path) + 1 for path in kept]


def test_a_reader_who_is_shown_the_column_is_spared_the_files_without_a_match(table):
    assert _kept(table, [dict(SECRET_IS_42)]) == [2]
    assert _kept(table, [dict(SECRET_IS_42)], [RbacViewDef(allowed_columns=["id", "secret"])]) == [2]
    assert _kept(table, [dict(SECRET_IS_42)], [RbacViewDef(where_clause="a > 0")], [["*"]]) == [2]


def test_a_hidden_column_rules_no_file_out(table):
    everything = [1, 2, 3, 4, 5, 6]
    assert _kept(table, [dict(SECRET_IS_42)], [RbacViewDef(allowed_columns=["id", "a"])]) == everything   # was [2]
    assert _kept(table, [dict(SECRET_IS_42)], [RbacViewDef(excluded_columns=["secret"])]) == everything   # was [2]
    assert _kept(table, [dict(SECRET_IS_42)], share_columns=[["id", "a"]]) == everything                  # was [2]
    # the views of another table say nothing of this one
    estimator_views = {("lake", "other"): [RbacViewDef(allowed_columns=["id"])]}
    paths, stats = table
    estimator = DataEstimator(organization="org", storage=MagicMock(), tables=[],
                              predicate_constraints={("lake", "t"): [dict(SECRET_IS_42)]})
    estimator.reader_views = estimator_views
    assert estimator._prune_files("lake", "t", paths, stats) == [paths[1]]


def test_a_shown_column_beside_a_hidden_one_rules_out_what_it_did(table):
    at_least_40 = PredInterval("numeric", 40, True, None, True)
    bounds = [{"secret": _equals(42), "a": at_least_40}]
    assert _kept(table, bounds) == [1]                          # nothing matches both: the least that shows the columns
    assert _kept(table, bounds, [RbacViewDef(allowed_columns=["id", "a"])]) == [4, 5, 6]
    assert _kept(table, bounds, share_columns=[["id", "a"]]) == [4, 5, 6]


def test_what_cannot_be_worked_out_rules_nothing_out(table, monkeypatch):
    """A failure here must not fail the read, and must not let a bound through."""
    from supertable.engine import data_estimator

    def broken(*_):
        raise RuntimeError("no policy")

    monkeypatch.setattr(data_estimator, "bounds_on_columns_shown", broken)
    assert _kept(table, [dict(SECRET_IS_42)]) == [1, 2, 3, 4, 5, 6]

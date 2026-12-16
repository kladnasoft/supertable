"""
The names a row filter can bind, for a read of every column of a legacy table.

A role with a row filter reads ``SELECT *`` through a view that holds the
filter, and a filter binds columns the query does not name.  The reader
refuses a legacy column whose spellings disagree only when something names
it, so it asks the filter for its names (``row_filter_names``).  The answer
must miss none of them: a filter that can bind a column it does not name
(``*``, ``COLUMNS(...)``) or that does not parse says nothing, and the reader
then refuses every such column, as before.
"""
from __future__ import annotations

import pytest

from supertable.engine.engine_common import row_filter_columns, row_filter_names


@pytest.mark.parametrize("predicate, names", [
    ('"k" > \'1\'', {"k"}),
    ('("k" > \'1\') AND (region = \'eu\' OR "Amt" IS NULL)', {"k", "region", "Amt"}),
    ('"__ROWID___1" > 150', {"__ROWID___1"}),
    ("st.f = 2", {"st", "f"}),                                  # the column is st
    ("t.st.f = 2", {"t", "st", "f"}),
    ("st['f'] = 2", {"st"}),
    ("list_filter(tags, x -> x > 1) = [2]", {"tags", "x"}),
    ("(k, region) IN ((1, 'eu'))", {"k", "region"}),
    ("status = 'k > 1 AND *'", {"status"}),                     # a text names nothing
])
def test_every_name_the_predicate_holds_is_there(predicate, names):
    assert row_filter_names(predicate) == names
    assert set(row_filter_columns(predicate) or ()) <= names


@pytest.mark.parametrize("predicate", [
    "COLUMNS(*) > 0", "COLUMNS('a.*') > 0", "columns(c -> c like 'a%') > 0",
    "k = 1 AND * IS NOT NULL", "k IN (SELECT 1)", "k = (SELECT max(k) FROM t)", "k >",
])
def test_a_predicate_that_binds_what_it_does_not_name_says_nothing(predicate):
    assert row_filter_names(predicate) is None

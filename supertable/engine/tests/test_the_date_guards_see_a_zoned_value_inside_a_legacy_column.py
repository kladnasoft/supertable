"""
A legacy column shown under a suffix is a column with a zone to the DATE
guards when a zoned value lies inside it.

``_shows_zoned_columns`` says whether a query names a column that holds a
zoned timestamp, for the two guards that keep DuckDB from comparing it with a
DATE by UTC midnight (the date pool, and the DATE columns read through a
CASE).  A user column spelled ``__ROWID__`` is shown as ``__ROWID___1``, and
statistics from before the exact type name a field, an element or a map value
of it by its leaf alone: ``__rowid__.t``.  The suffixed name was compared with
whole names only, so neither guard saw the zoned value inside the column.

``tests/characterization/test_a_date_is_compared_with_a_zoned_value_inside_a_legacy_column_end_to_end.py``
reads such tables outside UTC.
"""
from __future__ import annotations

from types import SimpleNamespace

import pytest

from supertable.engine.duckdb import _shows_zoned_columns

#: A table with files whose names a read looks at, as one with a legacy column has.
LEGACY = SimpleNamespace(files_to_check_names={"a.parquet": "a.parquet"})
ORDINARY = SimpleNamespace(files_to_check_names={})


@pytest.mark.parametrize("leaf", [
    "__rowid__.t", "__rowid__.a.b.t", "__rowid__.list.element", "__rowid__.key_value.value",
    "__rowid__.list.element.t", "__rowid__",
])
def test_a_suffixed_name_stands_for_every_zoned_leaf_of_its_column(leaf):
    assert _shows_zoned_columns(LEGACY, {"id", "__rowid___1"}, (leaf,))
    assert _shows_zoned_columns(LEGACY, {"__rowid___12"}, (leaf,))


def test_a_name_stands_for_its_own_column_only():
    zoned = ("__timestamp__.list.element", "s", "s.t")
    assert _shows_zoned_columns(LEGACY, {"__timestamp___2"}, zoned)
    assert _shows_zoned_columns(LEGACY, {"s"}, zoned)
    assert not _shows_zoned_columns(LEGACY, {"id", "__rowid___1"}, zoned)
    assert not _shows_zoned_columns(LEGACY, {"id"}, zoned)
    # A table without a file to look at has no suffixed column of its own.
    assert not _shows_zoned_columns(ORDINARY, {"__timestamp___2"}, zoned)

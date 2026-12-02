"""
The statistics call a bound a value of the column only where it is one.

A stored bound is at or below every value of its row group (the minimum) or
at or above (the maximum).  ``min_is_exact`` and ``max_is_exact`` say whether
it is also a value the column holds.  Two bounds they said that of are not:

* **The upper bound of a long text.**  The writer cuts a text bound at 64
  bytes and then moves the upper one up, so that it still bounds: the last
  character is raised by one, and a last character that cannot be raised is
  dropped and the one before it raised.  What is left can be short: the
  greatest of ``'x' * 10 + '\\U0010ffff' * 20`` is recorded as
  ``'xxxxxxxxxy'``.  A bound of fewer than 61 bytes was taken for a value.

* **The bounds of an Enum or a Categorical.**  They are those of the
  column's categories, used by a row or not: an Enum of ``a``, ``m``, ``z``
  whose rows are all ``m`` has the bounds ``a`` and ``z``.

Nothing in the library decides by these flags (``SHOW STATS`` shows them);
the bounds themselves always bounded, and still do.
"""
from __future__ import annotations

import io

import polars as pl
import pyarrow.parquet as pq
import pytest

from supertable.processing import _columns_stored_as_categories, _stats_rows_for_metadata

HIGHEST = "\U0010ffff"


def footer(**columns):
    buffer = io.BytesIO()
    pl.DataFrame(columns).write_parquet(buffer, statistics=True)
    buffer.seek(0)
    return pq.read_metadata(buffer)


def row(series: pl.Series) -> dict:
    rows = _stats_rows_for_metadata("f.parquet", footer(c=series))
    assert len(rows) == 1
    return rows[0]


def exact(found: dict) -> tuple:
    return found["min_is_exact"], found["max_is_exact"]


# ---------------------------------------------------------------------------
# The upper bound of a text
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("text", [
    "x" * 10 + HIGHEST * 20,             # recorded as 'xxxxxxxxxy'
    "ab" + HIGHEST * 40,
    "é" + HIGHEST * 16,
])
def test_an_upper_bound_that_was_moved_up_to_a_short_text_is_not_a_value(text):
    found = row(pl.Series([text, "a"]))

    assert len(found["max_string"].encode()) < 61 and found["max_string"] != text
    assert found["min_string"] <= "a" and text <= found["max_string"], "and it bounds all the same"
    assert exact(found) == (True, False)                     # was (True, True)


def test_the_upper_bound_of_one_value_is_that_value():
    assert exact(row(pl.Series(["pear", "pear", None]))) == (True, True)
    assert exact(row(pl.Series(["apple", "pear"]))) == (True, False), "a value, and nothing in the footer says so"


def test_a_long_bound_is_none_as_before():
    long_text = "z" * 200

    assert exact(row(pl.Series([long_text, long_text]))) == (False, False)


# ---------------------------------------------------------------------------
# Texts stored as categories
# ---------------------------------------------------------------------------

def test_the_bounds_of_an_enum_are_those_of_its_categories():
    found = row(pl.Series(["m", "m"], dtype=pl.Enum(["a", "m", "z"])))

    assert (found["min_string"], found["max_string"]) == ("a", "z")
    assert exact(found) == (False, False)                    # was (True, True)


def test_a_categorical_is_told_apart_from_text_the_same_way():
    assert exact(row(pl.Series(["m", "m"], dtype=pl.Categorical))) == (False, False)
    assert exact(row(pl.Series(["m", "m"]))) == (True, True)


def test_which_columns_are_stored_as_categories():
    md = footer(e=pl.Series(["m"], dtype=pl.Enum(["a", "m"])), c=pl.Series(["m"], dtype=pl.Categorical),
                s=["m"], n=[1])

    assert _columns_stored_as_categories(md) == {"e", "c"}
    assert _columns_stored_as_categories(object()) == set()


# ---------------------------------------------------------------------------
# What is as it was
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("series", [
    pl.Series([1, 5, 3]), pl.Series([1.5, 2.5]), pl.Series([True, False]),
    pl.Series([1, 2], dtype=pl.Int64).cast(pl.Date),
], ids=str)
def test_the_bounds_of_numbers_and_dates_are_values(series):
    assert exact(row(series)) == (True, True)


def test_a_column_without_bounds_says_nothing():
    assert exact(row(pl.Series([None, None], dtype=pl.Utf8))) == (None, None)

"""
An IN list of date texts rules out files by its moments, not by its texts.

``WHERE d IN ('2024-1-9', '2024-1-10')`` was made the range from the least to
the greatest text.  As text ``'2024-1-10'`` is before ``'2024-1-9'``; compared
with a DATE column the range was empty and every file was ruled out, with no
error.  The same went for a ``T`` in one text and a blank in another, and for
texts of different offsets.  The parser does not know the column's type, so
the list goes to the pruner with the range (``PredInterval.texts``).
"""
from __future__ import annotations

from datetime import datetime, timedelta

import polars as pl
import pytest

from supertable import processing
from supertable.processing import STATS_SCHEMA, prune_files_by_predicates
from supertable.utils.sql_parser import SQLParser

DAYS = [datetime(2024, 1, day) for day in range(1, 15)]


@pytest.fixture(autouse=True)
def _in_utc():
    processing.reset_session_timezone()
    processing.set_session_timezone("UTC")
    yield
    processing.reset_session_timezone()


def _kept(condition, *, text=False):
    """The days whose file is read for *condition*: a file a day, the column
    a TIMESTAMP, or the day as text."""
    rows = []
    for day in DAYS:
        row = dict.fromkeys(STATS_SCHEMA)
        row.update(file_path=f"{day.day}", row_group_id=0, column_name="c", physical_type="INT64",
                   logical_type="TIMESTAMP", min_timestamp=day, max_timestamp=day + timedelta(hours=23),
                   null_count=0, row_group_rows=10, stats_available=True, min_is_exact=True, max_is_exact=True)
        if text:
            row.update(physical_type="BYTE_ARRAY", logical_type="STRING", min_timestamp=None, max_timestamp=None,
                       min_string=f"2024-1-{day.day}", max_string=f"2024-1-{day.day}")
        rows.append(row)
    parser = SQLParser("lake", f"SELECT c FROM t WHERE {condition}", "duckdb")
    (occurrences,) = parser.get_predicate_constraints().values()
    files = prune_files_by_predicates([row["file_path"] for row in rows],
                                      pl.DataFrame(rows, schema=STATS_SCHEMA), occurrences)
    return [int(file) for file in files]


@pytest.mark.parametrize("listed, days", [
    ("'2024-1-9', '2024-1-10'", [9, 10]),
    ("'2024-01-9', '2024-01-10', '2024-01-11'", [9, 10, 11]),
    ("'2024-1-5', '2024-01-07'", [5, 6, 7]),
    ("'2024-01-05T00:00:00', '2024-01-05 12:00:00'", [5]),
    ("'2024-01-04 00:00:00', '2024-01-05T00:00:00Z', '2024-1-3'", [3, 4, 5]),
    ("' 2024-1-9', '2024-1-10 '", [9, 10]),
    ("'2024-01-09', '2024-01-10'", [9, 10]),
    ("'2024-1-9'", [9]),
])
def test_the_files_of_every_listed_day_are_read(listed, days):
    assert _kept(f"c IN ({listed})") == days


@pytest.mark.parametrize("listed", [
    "'2024-01-09', '2024/1/10'", "'2024-1-9', 'yesterday'", "'2024-01-02 00:00:00Z', '2024-01-02 23:00:00-13:00'",
])
def test_a_text_that_is_not_read_as_a_moment_rules_nothing_out(listed):
    assert _kept(f"c IN ({listed})") == [day.day for day in DAYS]


@pytest.mark.parametrize("condition, days", [
    ("c IN ('2024-1-9', '2024-1-10') AND c >= '2024-01-01'", [9, 10]),
    ("c <= '2024-1-9' AND c IN ('2024-1-9', '2024-1-10')", [9, 10]),
    ("c IN ('2024-1-9', '2024-1-10') AND c IN ('2024-1-8', '2024-1-9', '2024-1-12')", [9, 10]),
])
def test_another_condition_on_the_column_leaves_the_list_its_moments(condition, days):
    assert set(_kept(condition)) >= {9}
    assert _kept(condition) == days


def test_a_text_column_is_compared_with_the_list_as_text():
    assert _kept("c IN ('2024-1-13', '2024-1-14')", text=True) == [13, 14]
    # '2024-1-10' <= x <= '2024-1-9' as text
    assert _kept("c IN ('2024-1-9', '2024-1-10')", text=True) == [2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14]

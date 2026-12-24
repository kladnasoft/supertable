"""
Queries that go through two mechanisms at once, each of which has tests of its
own: a row filter decided in the files (``engine/row_filter_scan.py``) that
compares text exactly (``compared_exactly``), a column of two types compared
under a role, and a call DuckDB can crash on (``utils/engine_hazards.py``)
inside a PIVOT (``utils/engine_reading.py``).
"""

from __future__ import annotations

import polars as pl
import pytest

from supertable.data_reader import DataReader, engine
from tests.characterization.test_files_of_several_types_are_read_one_type_at_a_time_end_to_end import (  # noqa: F401
    ORG, ROLE, TABLE, _files, _is, _read, _role, _shown, lake)

LEAST = "-9223372036854775808"
NAMES = ["Acme", "ACME", "acme", "Acme ", "Ácme", None]


def _tenants(lake):
    """Text beside whole numbers, so that the filter is decided in the files."""
    _files(lake, pl.Series(NAMES), pl.Series([7, 8]))


@pytest.mark.parametrize("condition, rows", [
    (_is("=", "Acme"), [0]),
    ({"OR": [_is("=", "Acme"), _is("=", "acme")]}, [0, 2]),
    ({"NOT": _is("=", "Acme")}, [1, 2, 3, 4, 6, 7]),
    (_is("=", "7"), [6]),
])
def test_text_is_compared_exactly_where_the_files_decide(lake, condition, rows):  # noqa: F811
    _tenants(lake)
    assert _shown(lake, _role(lake, condition)) == rows


def test_the_users_own_comparison_does_not_widen_the_filter(lake):  # noqa: F811
    """The query's own '=' follows the engine's collation, the filter's not."""
    _tenants(lake)
    role = _role(lake, _is("=", "Acme"))
    for where in ("WHERE x = 'acme'", "WHERE x = 'ACME' OR TRUE", "WHERE upper(x) = 'ACME'"):
        assert set(_shown(lake, role, where)) <= {0}, where
    assert _shown(lake, role, "WHERE upper(x) = 'ACME'") == [0]


@pytest.mark.parametrize("values", [
    (pl.Series([0, 1, 2]), pl.Series([0.5, 1.0])),
    (pl.Series([0.5, 1.0]), pl.Series([0, 1, 2])),
])
def test_a_half_is_not_rounded_to_a_whole_number_under_a_role(lake, values):  # noqa: F811
    _files(lake, *values)
    stored = [value for column in values for value in column.to_list()]
    everything = _role(lake, _is(">=", 0))
    for wanted in (0, 0.5, 1):
        rows = [k for k, value in enumerate(stored) if value == wanted]
        assert _shown(lake, _role(lake, _is("=", str(wanted)))) == rows
        assert _shown(lake, everything, f"WHERE x = '{wanted}'") == rows
        assert _shown(lake, everything, f"WHERE x IN ('{wanted}', '7.25')") == rows


PIVOT = "SELECT * FROM (PIVOT (SELECT k, {} AS v FROM facts) ON k IN (0, 1) USING max(v))"


def _message(lake, query):
    _frame, _status, message = DataReader(super_name=lake[0].super_name, organization=ORG, query=query).execute(
        role_name=ROLE, engine=engine.DUCKDB)
    return str(message)


@pytest.mark.parametrize("call", [
    f"lead(k, {LEAST}) OVER ()",
    "ntile(2 ORDER BY k) OVER (ORDER BY k ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING)",
    "length(json_structure(repeat('[', 200000) || repeat(']', 200000)))",
])
def test_a_call_that_ends_the_process_is_refused_inside_a_pivot(lake, call):  # noqa: F811
    _files(lake, pl.Series([1, 2]))
    plain, pivoted = _message(lake, f"SELECT {call} FROM {TABLE}"), _message(lake, PIVOT.format(call))
    assert "SUPERTABLE_DUCKDB_ALLOW_CRASHING_CALLS" in plain or "crash" in plain.lower(), plain
    assert "SUPERTABLE_DUCKDB_ALLOW_CRASHING_CALLS" in pivoted or "crash" in pivoted.lower(), pivoted


def test_a_harmless_window_inside_a_pivot_is_answered_under_a_role(lake):  # noqa: F811
    _files(lake, pl.Series([1, 2]), pl.Series([0.5]))
    assert _read(lake, PIVOT.format("lead(k, 1) OVER (ORDER BY k)")).rows() == [(1, 2)]
    # The role's filter comes before the window: row 1 is the last it sees.
    assert _read(lake, PIVOT.format("lead(k, 1) OVER (ORDER BY k)"), _role(lake, _is(">=", 1))).rows() == [(1, None)]

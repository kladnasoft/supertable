"""
The scans that apply a row filter to the value as each file stores it.

``row_filter_scan`` does not change the filter's text: it shows the filter's
columns to it in a type that holds the stored value and the filter's constants
both.  These tests run the scans it writes over real files in DuckDB.
"""

from __future__ import annotations

import datetime as dt

import duckdb
import polars as pl
import pytest

from supertable.engine import row_filter_scan
from supertable.engine.decimal_scan import layouts_of
from supertable.engine.engine_common import files_scanned
from supertable.engine.row_filter_scan import row_filters_of_files

ID = 1234567890123456769

#: How ``FilterBuilder`` can write one condition: the form is chosen when the
#: predicate is bound, by the type the column has there.
BY_ITS_TYPE = (
    'CASE WHEN typeof("x") NOT IN (\'FLOAT\', \'DOUBLE\') AND TRY_CAST(CAST(TRY(cast_to_type(\'-15.5\', "x")) AS VARCHAR) '
    'AS DECIMAL(38, 1)) < CAST(\'-15.5\' AS DECIMAL(38, 1)) THEN "x" > \'-15.5\' ELSE "x" >= \'-15.5\' END')


@pytest.fixture
def con():
    with duckdb.connect() as connection:
        yield connection


def _files(tmp_path, *columns):
    files, start = [], 0
    for number, values in enumerate(columns):
        height = values if isinstance(values, int) else len(values)
        frame = pl.DataFrame({"k": range(start, start + height)})
        if not isinstance(values, int):
            frame = frame.with_columns(values.alias("x"))
        files.append(str(tmp_path / f"{number}.parquet"))
        frame.write_parquet(files[-1])
        start += height
    return files


def _shown(con, files, where, **more):
    layouts = layouts_of(con, None, files, {file: (file, None) for file in files})
    filters = row_filters_of_files(where, layouts, "t", **more)
    assert filters is not None
    return con.execute(f"SELECT k, x FROM {files_scanned(files, row_filters=filters)} ORDER BY k").fetchall()


@pytest.mark.parametrize("where, wanted", [
    (f"\"x\" = '{ID}'", [1]),
    (f"x = {ID}", [1]),
    (f"x IN ({ID}, 7)", [1, 7]),
    (f"NOT (\"x\" <> '{ID}')", [1]),
    ("x BETWEEN '-15.9' AND '7.5'", [5, 7]),
    ("\"x\" >= '-15.5' AND \"x\" < '7.5'", [5, 7]),
    (BY_ITS_TYPE, [0, 1, 2, 4, 5, 7]),
    ("x IS NULL", [6, 8, 9]),
    (f"x > '{ID}'", [2]),
])
def test_each_file_is_asked_for_its_own_values(tmp_path, con, where, wanted):
    files = _files(tmp_path, pl.Series([ID - 1, ID, ID + 1, -16]), pl.Series([float(ID), -15.5, None, 7.0]), 2)
    got = _shown(con, files, where, columns={"k": "Int64", "x": "Int64"})
    assert [k for k, _x in got] == wanted
    # The rows are shown as a read of the files without a filter shows them.
    plain = dict(con.execute(f"SELECT k, x FROM {files_scanned(files)}").fetchall())
    assert got == [(k, plain[k]) for k in wanted]


def test_a_column_only_a_pruned_file_holds_is_null_and_an_unknown_name_stays_an_error(tmp_path, con):
    files = _files(tmp_path, pl.Series([ID, 1]), pl.Series([0.5]))
    where = f"x = {ID} AND (region = 'EU' OR region IS NULL)"
    assert [k for k, _x in _shown(con, files, where, columns={"region": "String"})] == [0]
    with pytest.raises(duckdb.BinderException, match="region"):
        _shown(con, files, where)


def test_a_nan_is_found_whatever_the_files_bounds_say(tmp_path, con):
    files = _files(tmp_path, pl.Series([ID]), pl.Series([1.0, float("nan"), 5.0]))
    assert [k for k, _x in _shown(con, files, "x > 5 AND x <> 1234567890123456769")] == [2]


@pytest.mark.parametrize("columns, where", [
    ((pl.Series([5, 6]), pl.Series([0.5])), "x = 5"),                        # nothing a DOUBLE rounds
    ((pl.Series([ID]), pl.Series([7])), f"x = {ID}"),
    ((pl.Series([ID]), pl.Series([0.5])), "k = 0"),                          # not the filter's column
])
def test_a_filter_that_is_right_on_the_columns_as_read_is_left_to_them(tmp_path, con, columns, where):
    from supertable.engine.decimal_scan import _recorded_leaves

    files = _files(tmp_path, *columns)
    layouts = [_recorded_leaves((("k", "INT64", "", "INT64"), (
        "x", "", "", "DOUBLE" if values.dtype == pl.Float64 else "INT64 | WIDE" if values.max() > 2 ** 53 else "INT64")))
        for values in columns]
    assert len(files) == len(layouts)
    assert row_filters_of_files(where, layouts, "t") is None


@pytest.mark.parametrize("where", [
    "right(CAST(x AS VARCHAR), 1) = '9' AND x > '1.5'",
    f"x = '{ID}' AND x > '0.00000000000000000000001'",
])
def test_what_cannot_be_decided_exactly_is_refused(tmp_path, con, where, monkeypatch):
    logged = []
    monkeypatch.setattr(row_filter_scan.logger, "warning", lambda text, *_: logged.append(text))
    files = _files(tmp_path, pl.Series([ID]), pl.Series([0.5]))
    with pytest.raises(PermissionError, match="Could not apply the row filter for table alias 't'") as refused:
        _shown(con, files, where)
    # The role may not know the column it is filtered by: the log names it.
    assert "'x'" not in str(refused.value) and "'x'" in str(logged)


NOON = dt.datetime(2024, 1, 1, 12)


@pytest.mark.parametrize("one, other, condition, wanted", [
    (pl.Series([NOON.date(), dt.date(2024, 1, 2)]), pl.Series([NOON, dt.datetime(2024, 1, 1, 11)]),
     "y >= '2024-01-01 12:00:00'", [1, 2]),
    (pl.Series([5, -16], dtype=pl.Int32), pl.Series([0.5, -15.5]), "y >= '-15.5'", [0, 2, 3]),
    (pl.Series([5, 6], dtype=pl.Int32), pl.Series([0.5, 7.0]), "y >= '5000000000'", []),
    (pl.Series([True, False]), pl.Series([5, 1]), "y = '5'", [2]),
    (pl.Series([NOON.date(), None]), pl.Series(["2024-01-01", "n/a"]), "y = '2024-01-01'", [0, 2]),
])
def test_another_column_of_two_types_is_compared_as_it_is_read(tmp_path, con, one, other, condition, wanted):
    files = _files(tmp_path, pl.Series([ID, ID]), pl.Series([0.5, None]))
    for file, values in zip(files, (one, other)):
        pl.read_parquet(file).with_columns(values.alias("y")).write_parquet(file)
    assert [k for k, _x in _shown(con, files, f"(x = {ID - 1} OR {condition})")] == wanted


def test_the_leaves_of_files_alike_are_hashed_once():
    from supertable.engine.decimal_scan import _recorded_leaves

    leaves = _recorded_leaves((("k", "INT64", "", "INT64"), ("x", "INT64", "", "INT64")))
    counted = []

    class Counted(type(leaves[0])):
        def __hash__(self):
            counted.append(1)
            return 1

    layout = type(leaves)([Counted(("k",), "BIGINT", None, True)])
    assert len({layout for _file in range(100)}) == 1 and len(counted) == 1

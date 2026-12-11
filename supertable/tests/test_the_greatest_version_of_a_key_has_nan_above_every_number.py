"""
The greatest version of a key has NaN above every number, wherever its rows
lie.

A write with ``newer_than`` lets an incoming row in when its version is
greater than the greatest version the table holds for its key.  Versions are
compared with NaN above every number, as the engine compares them
(``_is_newer``): an existing NaN makes every incoming number stale.

The greatest version of a key was taken with the aggregate's own ``max``,
which does not order NaN that way.  Within one chunk of rows it leaves NaN
out; over two chunks put end to end it returns NaN.  For a key whose live
versions are NaN and 1.0, and an incoming 2.0:

    the two rows in one file     greatest 1.0   2.0 got in
    the two rows in two files    greatest NaN   2.0 was stale
    with the write probe on      greatest 1.0   2.0 got in   (its rows come as one chunk)

``_greatest_version`` takes NaN for the greatest of a group that holds one.
Held here on the aggregate and on the two routes of a keyed write;
``tests/characterization`` runs such writes through the writer.
"""
from __future__ import annotations

import dataclasses
import math

import polars as pl
import pyarrow.parquet as pq
import pytest

from supertable import processing as proc
from supertable.processing import (
    ROWID_COL,
    STATS_SCHEMA,
    _greatest_version,
    _stats_rows_for_metadata,
    filter_stale_incoming_rows,
    resolve_overwrite_writes,
)
from supertable.storage.local_storage import LocalStorage

NAN = float("nan")
FLOATS = [pl.Float64, pl.Float32, pl.Float16]


def greatest(frame: pl.DataFrame) -> dict:
    dtype = frame.schema["v"]
    out = frame.group_by("k").agg(_greatest_version("v", dtype, dtype).alias("g"))
    assert out.schema["g"] == dtype
    return dict(out.rows())


def same(a, b) -> bool:
    return (a is None and b is None) or (
        a is not None and b is not None and (a == b or (math.isnan(a) and math.isnan(b))))


def rows(dtype, *pairs) -> pl.DataFrame:
    return pl.DataFrame({"k": [k for k, _v in pairs], "v": pl.Series([v for _k, v in pairs], dtype=dtype)})


# ---------------------------------------------------------------------------
# The aggregate
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("dtype", FLOATS)
@pytest.mark.parametrize("versions, expected", [
    ([NAN, 1.0], NAN), ([1.0, NAN], NAN), ([NAN], NAN), ([NAN, NAN, 5.0], NAN),
    ([1.0, 5.0, 2.0], 5.0), ([None, 1.0], 1.0), ([None, NAN], NAN), ([None], None),
    ([float("inf"), NAN], NAN), ([float("inf"), 1.0], float("inf")), ([-0.0, 0.0], 0.0),
])
def test_in_one_chunk(dtype, versions, expected):
    assert same(greatest(rows(dtype, *[(1, v) for v in versions]))[1], expected)


@pytest.mark.parametrize("dtype", FLOATS)
@pytest.mark.parametrize("first, second", [([NAN], [1.0]), ([1.0], [NAN]), ([NAN, 2.0], [1.0]), ([3.0], [1.0, NAN])])
def test_in_two_chunks_put_end_to_end(dtype, first, second):
    two = pl.concat([rows(dtype, *[(1, v) for v in first]), rows(dtype, *[(1, v) for v in second])],
                    how="vertical")
    assert two.n_chunks() == 2
    assert math.isnan(greatest(two)[1])
    assert math.isnan(greatest(two.rechunk())[1])


def test_each_key_for_itself():
    frame = pl.concat([rows(pl.Float64, (1, NAN), (2, 7.0), (3, None)),
                       rows(pl.Float64, (1, 1.0), (2, 8.0), (3, None), (4, 4.0))])
    found = greatest(frame)
    assert math.isnan(found[1]) and found[2] == 8.0 and found[3] is None and found[4] == 4.0


@pytest.mark.parametrize("dtype, values, expected", [
    (pl.Int64, [3, 9, 1], 9), (pl.Utf8, ["a", "c", "b"], "c"), (pl.Decimal(10, 2), [1, 2], 2),
])
def test_a_version_that_is_no_fraction_is_taken_as_it_was(dtype, values, expected):
    frame = pl.DataFrame({"k": [1] * len(values), "v": pl.Series(values).cast(dtype)})
    assert greatest(frame)[1] == expected


def test_the_check_would_see_the_aggregate_as_it_was():
    """``max`` over the same rows gives two answers by how they are chunked."""
    one = rows(pl.Float64, (1, NAN), (1, 1.0))
    two = pl.concat([rows(pl.Float64, (1, NAN)), rows(pl.Float64, (1, 1.0))], how="vertical")
    as_it_was = [frame.group_by("k").agg(pl.col("v").max())["v"][0] for frame in (one, two)]
    if not (as_it_was[0] == 1.0 and math.isnan(as_it_was[1])):
        pytest.skip(f"polars {pl.__version__} orders NaN in max() the same way however the rows are chunked")


# ---------------------------------------------------------------------------
# The two routes of a keyed write
# ---------------------------------------------------------------------------

def table(folder, frames):
    files, described, first = [], [], 0
    for number, frame in enumerate(frames):
        frame = frame.with_columns(pl.Series(ROWID_COL, range(first, first + frame.height), dtype=pl.Int64))
        first += frame.height
        path = str(folder / f"file_{number}.parquet")
        frame.write_parquet(path, statistics=True)
        files.append((path, True, (folder / f"file_{number}.parquet").stat().st_size))
        described.extend(_stats_rows_for_metadata(path, pq.read_metadata(path)))
    return files, pl.DataFrame(described, schema=STATS_SCHEMA)


@pytest.fixture(params=["the join", "the scan"])
def route(request, monkeypatch):
    from supertable.config.settings import settings
    monkeypatch.setattr(proc, "_get_storage", lambda: LocalStorage())
    monkeypatch.setattr(proc, "settings", dataclasses.replace(
        settings, SUPERTABLE_DUCKDB_WRITE_PROBE=request.param == "the scan"))
    return request.param


LAYOUTS = {
    "one file": lambda dtype: [rows(dtype, (1, NAN), (1, 1.0))],
    "one file, the number first": lambda dtype: [rows(dtype, (1, 1.0), (1, NAN))],
    "two files": lambda dtype: [rows(dtype, (1, NAN)), rows(dtype, (1, 1.0))],
    "two files, the number first": lambda dtype: [rows(dtype, (1, 1.0)), rows(dtype, (1, NAN))],
}


@pytest.mark.parametrize("dtype", FLOATS)
@pytest.mark.parametrize("layout", list(LAYOUTS))
def test_a_number_is_stale_beside_a_nan_wherever_the_rows_lie(tmp_path, route, dtype, layout):
    files, stats = table(tmp_path, LAYOUTS[layout](dtype))
    incoming = rows(dtype, (1, 2.0), (2, 2.0))
    filtered, _pairs = resolve_overwrite_writes(
        incoming_df=incoming, overlapping_files=set(files), overwrite_columns=["k"],
        newer_than_col="v", statistics=stats)
    assert filtered.get_column("k").to_list() == [2]           # 1 got in from one file, and with the scan


@pytest.mark.parametrize("dtype", FLOATS)
def test_the_rest_of_the_order(tmp_path, route, dtype):
    files, stats = table(tmp_path, [rows(dtype, (1, 1.0), (2, NAN), (3, 5.0), (3, 1.0), (4, None))])
    incoming = rows(dtype, (1, NAN), (2, NAN), (3, 2.0), (3, 6.0), (4, 1.0), (5, NAN))
    filtered, _pairs = resolve_overwrite_writes(
        incoming_df=incoming, overlapping_files=set(files), overwrite_columns=["k"],
        newer_than_col="v", statistics=stats)
    kept = [(k, "nan" if v != v else v) for k, v in filtered.rows()]
    # NaN is newer than a number and not newer than NaN; 2.0 is stale beside 5.0; a key
    # whose versions are all NULL, and a key the table does not have, let the row in
    assert kept == [(1, "nan"), (3, 6.0), (4, 1.0), (5, "nan")]


def test_the_join_route_by_itself(tmp_path, monkeypatch):
    monkeypatch.setattr(proc, "_get_storage", lambda: LocalStorage())
    for layout in LAYOUTS:
        folder = tmp_path / layout.replace(" ", "_").replace(",", "")
        folder.mkdir()
        files, _stats = table(folder, LAYOUTS[layout](pl.Float64))
        incoming = rows(pl.Float64, (1, 2.0))
        left = filter_stale_incoming_rows(incoming, set(files), ["k"], "v")
        assert left.height == 0, layout

"""
A write with ``newer_than`` compares versions whatever the incoming columns
are called.

The greatest version a key has in the table is held beside the incoming rows
while the two are compared.  It was held under a fixed name,
``__existing_max__``, which a frame can have for a column of its own:

    table: k = 1, 2 with __existing_max__ = 10, 21
    write(k = 2, 3 with __existing_max__ = 22, 1; newer_than="__existing_max__")

    the join:   the join kept the incoming column under the name, the
                comparison compared the column with itself, and the newer
                row of k = 2 was dropped as stale: (3, 1, 1, 0)
    the scan:   the same, and the row of the new key k = 3 was dropped too:
                (3, 0, 0, 0)

The write returned normally either way; what should have been (3, 2, 2, 1)
was only to be seen in the counts.  A frame with a column of that name that
is not the version met the name as well on the scan's route: its rows were
compared with that column, and the column was dropped from the frame.

The greatest version is held under a name no incoming column has
(``_unused_column_name``).  Held here on the two routes of a keyed write;
``tests/characterization`` runs such writes through the writer.
"""
from __future__ import annotations

import dataclasses

import polars as pl
import pyarrow.parquet as pq
import pytest

from supertable import processing as proc
from supertable.processing import (
    ROWID_COL,
    STATS_SCHEMA,
    _derive_stale_and_deletes,
    _stats_rows_for_metadata,
    delete_pairs_to_list,
    filter_stale_incoming_rows,
    resolve_overwrite_writes,
)
from supertable.storage.local_storage import LocalStorage

TAKEN = "__existing_max__"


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


def resolve(incoming, files, stats, keys, newer_than):
    filtered, pairs = resolve_overwrite_writes(
        incoming_df=incoming, overlapping_files=set(files), overwrite_columns=list(keys),
        newer_than_col=newer_than, statistics=stats)
    return filtered, sorted(rowid for _file, rowid in delete_pairs_to_list(pairs))


@pytest.mark.parametrize("version", [TAKEN, TAKEN + "_", "__st_row_position__", "ver"])
def test_the_reported_write(tmp_path, route, version):
    files, stats = table(tmp_path, [pl.DataFrame({"k": [1, 2], version: [10, 21], "uid": [0, 1]})])
    incoming = pl.DataFrame({"k": [2, 3], version: [22, 1], "uid": [10, 11]})

    filtered, deleted = resolve(incoming, files, stats, ["k"], version)

    assert filtered.columns == incoming.columns
    assert filtered.rows() == [(2, 22, 10), (3, 1, 11)]      # the join: [(3, 1, 11)]; the scan: []
    assert deleted == [1]                                    # the row of k = 2; none before


@pytest.mark.parametrize("version", [TAKEN, "ver"])
def test_a_stale_row_is_still_stale(tmp_path, route, version):
    files, stats = table(tmp_path, [pl.DataFrame({"k": [1, 2], version: [10, 21]})])
    incoming = pl.DataFrame({"k": [1, 2, 3], version: [10, 20, 0]})

    filtered, deleted = resolve(incoming, files, stats, ["k"], version)

    assert filtered.rows() == [(3, 0)]
    assert deleted == []


def test_a_key_column_of_that_name(tmp_path, route):
    files, stats = table(tmp_path, [pl.DataFrame({TAKEN: [1, 2], "v": [10, 21]})])
    incoming = pl.DataFrame({TAKEN: [2, 3], "v": [22, 1]})

    filtered, deleted = resolve(incoming, files, stats, [TAKEN], "v")

    assert filtered.rows() == [(2, 22), (3, 1)]
    assert deleted == [1]


def test_a_column_of_that_name_that_is_neither(tmp_path, route):
    """The scan's route compared ``v`` with this column and dropped it from
    the frame: here ``v`` is not greater than it in either row."""
    files, stats = table(tmp_path, [pl.DataFrame({"k": [1, 2], "v": [10, 21], TAKEN: [0, 0]})])
    incoming = pl.DataFrame({"k": [2, 3], "v": [22, 1], TAKEN: [500, 500]})

    filtered, deleted = resolve(incoming, files, stats, ["k"], "v")

    assert filtered.columns == ["k", "v", TAKEN]             # the scan: ["k", "v"]
    assert filtered.rows() == [(2, 22, 500), (3, 1, 500)]    # the scan: no row
    assert deleted == [1]


def test_every_name_the_two_routes_use_beside_the_incoming_columns(tmp_path, route):
    """A frame that has them all."""
    names = [TAKEN, TAKEN + "_", "__st_row_position__", "__st_row_position___"]
    held = {"k": [1, 2], "v": [10, 21], **{name: [0, 0] for name in names}}
    files, stats = table(tmp_path, [pl.DataFrame(held)])
    incoming = pl.DataFrame({"k": [2, 3], "v": [22, 1], **{name: [7, 8] for name in names}})

    filtered, deleted = resolve(incoming, files, stats, ["k"], "v")

    assert filtered.columns == incoming.columns
    assert filtered.rows() == incoming.rows()
    assert deleted == [1]


def test_the_two_routes_by_themselves(tmp_path, monkeypatch):
    monkeypatch.setattr(proc, "_get_storage", lambda: LocalStorage())
    files, _stats = table(tmp_path, [pl.DataFrame({"k": [1, 2], TAKEN: [10, 21]})])
    incoming = pl.DataFrame({"k": [2, 3], TAKEN: [22, 1]})
    assert filter_stale_incoming_rows(incoming, set(files), ["k"], TAKEN).rows() == [(2, 22), (3, 1)]
    matched = pl.DataFrame({"__file__": ["f", "f"], ROWID_COL: [0, 1], "k": [1, 2], TAKEN: [10, 21]})
    filtered, pairs = _derive_stale_and_deletes(incoming, matched, ["k"], TAKEN)
    assert filtered.rows() == [(2, 22), (3, 1)]
    assert delete_pairs_to_list(pairs) == [("f", 1)]

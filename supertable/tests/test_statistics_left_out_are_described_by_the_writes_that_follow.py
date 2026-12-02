"""
The files a write left without statistics are described by the writes that
follow.

``build_stats_file`` reads the footers of a table's data files again when the
statistics file the snapshot names is gone, as many as one write may.  The
rest was to follow "over several writes", and did not: the next write found a
statistics file it could read, and looked no further.  The gap stayed until a
compaction.

A pass over the statistics now says how many files it left (*left_out*), the
writer records that in the snapshot (``STATS_NOT_DESCRIBED_KEY``), and a write
that finds the number asks for the pass again (*fill*), also when it brings no
file itself.

Held here on ``build_stats_file`` and the two helpers; through the writer in
``tests/characterization``.
"""
from __future__ import annotations

import os

import polars as pl
import pytest

import supertable.processing as processing
from supertable.processing import (
    STATS_NOT_DESCRIBED_KEY,
    build_stats_file,
    extract_stats_rows,
    record_files_not_described,
    statistics_are_to_be_filled,
)
from supertable.storage.local_storage import LocalStorage

FILES = 7


@pytest.fixture
def table(tmp_path, monkeypatch):
    """Seven data files in a storage of their own, the statistics of all of
    them written and then lost, and a bound of three files a write."""
    storage = LocalStorage()
    monkeypatch.setattr(processing, "_get_storage", lambda: storage)
    monkeypatch.setattr(processing, "_STATS_REBUILD_MAX_FILES", 3)
    processing._STATS_CACHE.clear()
    (tmp_path / "data").mkdir()
    files = []
    for number in range(FILES):
        path = str(tmp_path / "data" / f"file_{number}.parquet")
        pl.DataFrame({"k": [number], "v": [f"v{number}"]}).write_parquet(path, statistics=True)
        files.append(path)
    stats_dir = str(tmp_path / "stats")
    lost, _frame = build_stats_file(stats_dir, None, extract_stats_rows(files), None, 1)
    os.remove(lost)
    processing._STATS_CACHE.clear()
    yield {"files": files, "stats_dir": stats_dir, "lost": lost, "folder": tmp_path}
    processing._STATS_CACHE.clear()


def described(frame) -> int:
    return frame["file_path"].n_unique()


def one_more(table, name) -> tuple:
    path = str(table["folder"] / "data" / name)
    pl.DataFrame({"k": [99], "v": ["new"]}).write_parquet(path, statistics=True)
    return path, extract_stats_rows([path])


def build(table, previous, new_rows, files, **options):
    left: list = []
    path, frame = build_stats_file(table["stats_dir"], previous, new_rows, None, 1,
                                   surviving=lambda: [(file, 1000) for file in files], left_out=left, **options)
    return path, frame, left


def test_a_pass_says_how_many_files_it_left(table):
    _new, rows = one_more(table, "new_1.parquet")

    _path, frame, left = build(table, table["lost"], rows, table["files"])

    assert described(frame) == 4 and left == [4]             # three again, and the write's own


def test_a_write_that_is_asked_to_fill_goes_on(table):
    new_1, rows = one_more(table, "new_1.parquet")
    path, _frame, _left = build(table, table["lost"], rows, table["files"])
    new_2, rows = one_more(table, "new_2.parquet")
    files = table["files"] + [new_1]

    again, frame, left = build(table, path, rows, files)
    assert described(frame) == 5 and left == [], "not asked: the statistics could be read, and that was that"

    again, frame, left = build(table, path, rows, files, fill=True)
    assert described(frame) == 8 and left == [1]
    new_3, rows = one_more(table, "new_3.parquet")
    _last, frame, left = build(table, again, rows, files + [new_2], fill=True)
    assert described(frame) == FILES + 3 and left == [0]


def test_a_write_that_brings_no_file_fills_as_well(table):
    _new, rows = one_more(table, "new_1.parquet")
    path, _frame, _left = build(table, table["lost"], rows, table["files"])

    same, nothing, left = build(table, path, None, table["files"])
    assert (same, nothing, left) == (path, None, []), "nothing new, nothing removed, not asked: carried forward"

    again, frame, left = build(table, path, None, table["files"], fill=True)
    assert again != path and described(frame) == 7 and left == [1]


def test_asked_to_fill_with_nothing_left_the_statistics_stay_the_file_they_are(table):
    path, frame, _left = build(table, None, extract_stats_rows(table["files"]), table["files"])
    assert described(frame) == FILES
    before = len(os.listdir(os.path.dirname(path)))

    same, nothing, left = build(table, path, None, table["files"], fill=True)

    assert (same, nothing, left) == (path, None, [0])
    assert len(os.listdir(os.path.dirname(path))) == before, "no file is written for nothing"


def test_the_snapshot_says_whether_files_are_left():
    snapshot = {"resources": [{"file": "a"}], "stats_file": "s"}

    assert statistics_are_to_be_filled(snapshot) is False
    record_files_not_described(snapshot, 4)
    assert snapshot[STATS_NOT_DESCRIBED_KEY] == 4 and statistics_are_to_be_filled(snapshot) is True
    record_files_not_described(snapshot, None)               # no pass was made: what it says stands
    assert snapshot[STATS_NOT_DESCRIBED_KEY] == 4
    record_files_not_described(snapshot, 0)
    assert STATS_NOT_DESCRIBED_KEY not in snapshot and statistics_are_to_be_filled(snapshot) is False


def test_a_table_that_never_had_statistics_is_not_filled_by_a_write():
    """Nothing was lost; a compaction describes it."""
    assert statistics_are_to_be_filled({"resources": [{"file": "a"}], "stats_file": None}) is False
    assert statistics_are_to_be_filled({"resources": []}) is False
    assert statistics_are_to_be_filled(None) is False
    assert statistics_are_to_be_filled({STATS_NOT_DESCRIBED_KEY: "not a number"}) is True

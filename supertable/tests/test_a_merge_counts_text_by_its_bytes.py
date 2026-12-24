"""
A merge is bounded by what its rows decode to, text and nested values included.

The bound on a chunk's decoded size counted eight bytes a value.  Text that
repeats itself takes almost nothing stored and all of its length decoded: 99
appends of 2,000 rows with 10 KB of JSON are 2.8 MiB in storage, 24 MiB by
that count and 1.9 GiB in memory.  The append that opened the gate read all of
it in one chunk; a process of 4 GB was killed, and so was every write after
it.  What a merge wrote counted as small as well, and was read by the next.

Now the bytes of text and of what is inside lists and structs are counted,
each for four; a file records what it decodes to; and a file that does not
record it (an older release wrote it) is measured, a piece at a time, before
it is read whole.
"""
from __future__ import annotations

import os
from typing import Dict, List
from unittest.mock import patch

import polars as pl
import pytest

from supertable import processing as proc
from supertable.processing import (
    _decoded_size,
    _decoded_size_cap,
    _decoded_size_of_a_file,
    _decoded_size_threshold,
    _is_small_file,
    _resource_decoded_estimate,
    compact_resources,
    select_small_files_to_merge,
    should_compact_small_files,
)

ROWID = "__rowid__"
# A decoded bound of 320,000: 80,000 bytes of text.  A file with three quarters of it is not small.
CONFIG = {"max_memory_chunk_size": 10_000}
MAX_MEM = 10_000


@pytest.fixture
def lake(tmp_path):
    from supertable.storage.local_storage import LocalStorage

    data_dir = str(tmp_path / "warehouse" / "tickets" / "data")
    os.makedirs(data_dir)
    proc._storage = None
    reads: List[str] = []
    real_read = proc._read_parquet_safe

    def recording_read(path, *a, **k):
        reads.append(path)
        return real_read(path, *a, **k)

    with patch.object(proc, "get_storage", return_value=LocalStorage()), \
            patch.object(proc, "_read_parquet_safe", recording_read):
        yield type("Lake", (), {"data_dir": data_dir, "reads": reads})
    proc._storage = None


def _file(lake, first: int, rows: int, length: int, *, recorded: bool = True) -> Dict:
    """A file the writer writes: *rows* rows with a text of *length* bytes."""
    out: List[Dict] = []
    proc.write_parquet_and_collect_resources(
        pl.DataFrame({ROWID: range(first, first + rows), "body": ["x" * length] * rows}), [], lake.data_dir, out, 1)
    if not recorded:
        del out[0]["decoded_size"]
    return out[0]


def _merge(lake, files, **options):
    lake.reads.clear()
    return compact_resources(snapshot={"resources": files}, data_dir=lake.data_dir, compression_level=1,
                             table_config=CONFIG, **options)


# ---------------------------------------------------------------------------
# What is counted
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("values, beyond", [
    (pl.Series([1, None]), 0),
    (pl.Series([1.5, None], dtype=pl.Float32), 0),
    (pl.Series(["abc", None, ""]), 3),
    (pl.Series(["árvíz"]), 7),                                        # bytes, not characters
    (pl.Series([b"12345", None]), 5),
    (pl.Series([[1, 2, 3], [], None], dtype=pl.List(pl.Int64)), 24),
    (pl.Series([[1.0, 2.0], None], dtype=pl.Array(pl.Float64, 2)), 32),
    (pl.Series([["ab", "c"]]), 2 * 8 + 3),
    (pl.Series([{"a": "hello", "b": 1}, None]), 2 * 8 + 5),           # the second field, and the text
    (pl.Series(["a", "b"], dtype=pl.Enum(["a", "b"])), 0),
    (pl.Series(["ab", "c", "ab", None], dtype=pl.Categorical), 3),      # held once for all its rows
    (pl.Series([["ab", "c"], ["ab"]], dtype=pl.List(pl.Categorical)), 3 * 8 + 3),
])
def test_text_and_nested_values_are_counted_beyond_eight_bytes_a_value(values, beyond):
    assert _decoded_size(values.to_frame("v")) == 8 * len(values) + beyond


def test_a_part_of_a_frame_counts_for_its_own_rows():
    """The size polars tells of it is that of the buffers it shares with the whole."""
    whole = pl.DataFrame({"v": ["x" * 1000] * 100})
    assert _decoded_size(whole.slice(0, 1)) == 1008
    assert _decoded_size(whole.filter(pl.int_range(pl.len()) == 7)) == 1008


def test_more_than_four_gigabytes_of_text_are_counted_whole():
    text = pl.Series(["x" * 2 ** 20]).new_from_index(0, 4097)            # one text, seen by every row
    for column in (text, text.cast(pl.Binary)):
        assert _decoded_size(column.to_frame("v")) == 4097 * (2 ** 20 + 8)


def test_a_resource_counts_text_for_four_and_numbers_as_before():
    numbers = {"file": "f", "file_size": 1, "rows": 1000, "columns": 7}
    assert _resource_decoded_estimate(numbers) == 56_000
    assert _resource_decoded_estimate({**numbers, "decoded_size": 56_000}) == 56_000
    assert _resource_decoded_estimate({**numbers, "decoded_size": 57_000}) == 60_000
    assert _resource_decoded_estimate({**numbers, "decoded_size": 1}) == 56_000
    assert _resource_decoded_estimate({**numbers, "decoded_size": "57000"}) == 56_000


def test_categories_are_counted_in_a_file_too(lake):
    out: List[Dict] = []
    frame = pl.DataFrame({"v": [f"{n:05}" for n in range(500)]}, schema={"v": pl.Categorical})
    proc.write_parquet_and_collect_resources(frame, [], lake.data_dir, out, 1)
    assert out[0]["decoded_size"] == 500 * 13 == _decoded_size_of_a_file(out[0]["file"], 10 ** 9)


def test_a_file_the_writer_writes_records_what_it_decodes_to(lake):
    file = _file(lake, 0, 10, 1000)
    assert file["decoded_size"] == 10 * 2 * 8 + 10_000
    assert _decoded_size_of_a_file(file["file"], 10 ** 9) == file["decoded_size"]


# ---------------------------------------------------------------------------
# What a merge holds
# ---------------------------------------------------------------------------

def test_a_chunk_is_closed_on_its_text(lake):
    """Twenty files of 10,000 bytes of text each: one chunk by rows and columns."""
    files = [_file(lake, i * 10, 10, 1000) for i in range(20)]
    considered, rows, written, sunset = _merge(lake, files)
    assert (considered, rows) == (20, 200)
    assert [w["rows"] for w in written] == [80, 80, 40]
    assert [_is_small_file(w, MAX_MEM) for w in written] == [False, False, True]


def test_what_a_merge_closed_on_its_text_is_not_merged_again(lake):
    """Rows of the table are rewritten once, however many appends follow."""
    table: List[Dict] = []
    rewritten = 0
    for number in range(120):
        table.append(_file(lake, number * 10, 10, 1000))
        if should_compact_small_files(table, {**CONFIG, "max_overlapping_files": 10}):
            chosen = select_small_files_to_merge(table, {**CONFIG, "max_overlapping_files": 10})
            _, rows, written, sunset = _merge(lake, chosen)
            rewritten += rows
            assert all(_resource_decoded_estimate(w) < 2 * _decoded_size_cap(MAX_MEM) for w in written)
            table = [r for r in table if r["file"] not in sunset] + written
    assert sum(r["rows"] for r in table) == 1200
    assert len(table) < 120 / 5
    assert rewritten <= 1200


def test_numbers_are_laid_out_as_before(lake):
    def frame(first):
        return pl.DataFrame({ROWID: range(first, first + 500), "v": [1.0] * 500})
    files: List[Dict] = []
    for number in range(12):
        proc.write_parquet_and_collect_resources(frame(number * 500), [], lake.data_dir, files, 1)
    for file in files:
        file["file_size"] = 1
    _, _, written, _ = _merge(lake, files)
    assert [w["rows"] for w in written] == [6000]


# ---------------------------------------------------------------------------
# Files of an older release
# ---------------------------------------------------------------------------

def test_a_file_that_does_not_record_it_is_measured_and_then_does(lake):
    files = [_file(lake, i * 10, 10, 1000, recorded=False) for i in range(20)]
    _, rows, written, _ = _merge(lake, files)
    assert [w["rows"] for w in written] == [80, 80, 40]
    assert all(f["decoded_size"] == 10_160 for f in files)


def test_one_that_is_large_decoded_is_not_read_whole_and_not_asked_again(lake):
    """It is what the merges of an older release left: a gigabyte of text in a
    file that weighs little.  Reading it for a merge is what killed the write."""
    large = _file(lake, 0, 5000, 1000, recorded=False)
    small = [_file(lake, 10_000 + i, 1, 1000) for i in range(3)]
    assert _is_small_file(large, MAX_MEM)
    asked: List[int] = []
    count = proc._bytes_beyond_the_estimate
    with patch.object(proc, "_bytes_beyond_the_estimate", lambda values: asked.append(len(values)) or count(values)):
        _decoded_size_of_a_file(large["file"], _decoded_size_threshold(MAX_MEM))
    assert asked == [51]                         # a hundredth at a time, and no further than it takes to know
    _, rows, written, sunset = _merge(lake, [large, *small])
    assert rows == 3 and large["file"] not in sunset and large["file"] not in lake.reads
    assert not _is_small_file(large, MAX_MEM)
    # What was not looked at counts as well: the size also holds for limits
    # that are raised after the file was measured under low ones.
    assert large["decoded_size"] == 5000 * (2 * 8 + 1000)
    assert not _is_small_file(large, 50 * MAX_MEM)
    with patch.object(proc, "_decoded_size_of_a_file", side_effect=AssertionError("asked again")):
        _merge(lake, [large, *written])


def test_a_table_of_numbers_is_not_measured(lake):
    """The statistics say what the columns are: no file is fetched for it."""
    files: List[Dict] = []
    footers: Dict = {}
    for number in range(3):
        proc.write_parquet_and_collect_resources(
            pl.DataFrame({ROWID: [number], "v": [1.5], "d": [None]}, schema_overrides={"d": pl.Decimal(10, 2)}),
            [], lake.data_dir, files, 1, footer_md_out=footers)
        del files[-1]["decoded_size"]
    kinds = proc.kinds_for_merging(None, [f["file"] for f in files], footers=footers)
    assert kinds is not None
    with patch.object(proc, "_decoded_size_of_a_file", side_effect=AssertionError("measured")):
        _, rows, _, _ = _merge(lake, files, kinds=kinds)
    assert rows == 3


def test_a_file_that_cannot_be_measured_is_merged_as_before(lake):
    files = [_file(lake, i, 1, 10, recorded=False) for i in range(3)]
    with patch.object(proc.pq, "ParquetFile", side_effect=OSError("no")):
        assert _decoded_size_of_a_file(files[0]["file"], 1) is None
    with patch.object(proc, "_decoded_size_of_a_file", return_value=None):
        _, rows, written, _ = _merge(lake, files)
    assert rows == 3 and len(written) == 1


def test_a_copy_of_the_table_reads_every_file(lake):
    large = _file(lake, 0, 500, 1000, recorded=False)
    _, rows, written, _ = _merge(lake, [large], small_only=False, must_read=True)
    assert rows == 500 and len(written) == 1

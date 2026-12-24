"""
A merge reads no file it has nothing to merge with, and merges files of one
kind when that kind has gathered enough.

Files are merged only with files that agree with them about the type of
every column they share (``test_a_merge_changes_no_value.py``).  Whether two
files agree is known for certain once both are read, and a merge that finds
out only then pays for it: with a column that is whole numbers in some files
and fractions in others, and files of both kinds arriving in turn,

* every merge read the files it could not merge, and read them again at the
  next: three to five times the bytes a table of one kind reads;
* files of the two kinds counted towards one gate, so a merge was tried
  twice as often as either kind had a file's worth, and what it wrote was
  small again;
* a process that makes one write, and so remembers nothing of the last
  merge, merged and drained the deletion vector on every write.

The statistics record what each column of a file is (``exact_type``).  Where
they say it of every small file, the files are put into groups that may be
merged before anything is read: each group is asked for itself whether it
has gathered enough, a file that is alone in its group is not read, and a
merge takes one group after another.  Where a file is not told exactly,
nothing is known beforehand and everything is as it was.

This decides what is read and when, never what is merged: that is still
decided by the frames (the last tests here).
"""
from __future__ import annotations

import datetime as dt
import decimal
import os

import polars as pl
import pyarrow.parquet as pq
import pytest

from supertable import processing
from supertable.processing import (
    STATS_SCHEMA,
    _kind_for_merging,
    _stats_rows_for_metadata,
    compact_resources,
    groups_that_may_be_merged,
    groups_to_merge,
    kinds_for_merging,
    small_file_groups,
)
from supertable.storage.local_storage import LocalStorage
from supertable.utils.profiler import Profiler

BIG = {"max_memory_chunk_size": 16 * 1024 * 1024}


@pytest.fixture(autouse=True)
def _local_storage(monkeypatch):
    monkeypatch.setattr(processing, "_get_storage", lambda: LocalStorage())


class _Table:
    """Small data files on a local disk, the statistics describing them, and
    which of them a merge read."""

    def __init__(self, folder, frames, before=(), monkeypatch=None):
        self.folder = folder
        (folder / "in").mkdir(exist_ok=True)
        self.resources, rows, self.footers = [], [], {}
        for number, frame in enumerate(frames):
            path = str(folder / "in" / f"file_{number}.parquet")
            frame.write_parquet(path, statistics=True)
            self.resources.append({"file": path, "file_size": os.path.getsize(path),
                                   "rows": frame.height, "columns": frame.width})
            self.footers[path] = pq.read_metadata(path)
            described = _stats_rows_for_metadata(path, self.footers[path])
            if number in before:
                described = [{**row, "exact_type": None} for row in described]
            rows.extend(described)
        self.stats = pl.DataFrame(rows, schema=STATS_SCHEMA)
        self.read = []
        if monkeypatch is not None:
            really = processing._read_parquet_safe

            def recorded(path, *args, **kwargs):
                self.read.append(self.files.index(path))
                return really(path, *args, **kwargs)
            monkeypatch.setattr(processing, "_read_parquet_safe", recorded)

    @property
    def files(self) -> list:
        return [resource["file"] for resource in self.resources]

    def kinds(self, **options):
        return kinds_for_merging(self.stats, self.files, **options)

    def merge(self, config=None, told=True, **options):
        profiler = Profiler()
        out = compact_resources(
            snapshot={"resources": list(self.resources)}, data_dir=str(self.folder / "out"),
            compression_level=1, table_config=dict(config or BIG), profiler=profiler,
            kinds=self.kinds() if told else None, **options)
        return out, profiler.counts

    def written(self, new) -> list:
        return [pl.read_parquet(resource["file"])["k"].to_list() for resource in new]


def _of(k: int, dtype, value=None, **more) -> pl.DataFrame:
    return pl.DataFrame({"k": [k], "v": pl.Series([value], dtype=dtype), **more})


WHOLE, FRACTION, TEXT = (pl.Int64, 1), (pl.Float64, 1.5), (pl.Utf8, "x")


# ---------------------------------------------------------------------------
# What the statistics say a file's columns are
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("exact, kind", [
    ("INT64", "INT64"),
    ("INT32 INT(8,signed)", "INT32 INT(8,signed)"),
    ("INT64 TIMESTAMP(microseconds,utc)", "INT64 TIMESTAMP(microseconds,utc)"),
    # a timestamp named by its older, converted type is the one its logical type names
    ("INT64 TIMESTAMP(microseconds,utc,converted)", "INT64 TIMESTAMP(microseconds,utc)"),
    # a DECIMAL is the same column whatever it is stored in
    ("INT64 DECIMAL(10,2)", "DECIMAL(10,2)"),
    ("FIXED_LEN_BYTE_ARRAY(5) DECIMAL(10,2)", "DECIMAL(10,2)"),
    ("FIXED_LEN_BYTE_ARRAY(16) DECIMAL(38,9)", "DECIMAL(38,9)"),
    ('INT64 in ["s","a"]', 'INT64 in ["s","a"]'),
    ('INT32 DECIMAL(9,1) in ["tags",0]', 'DECIMAL(9,1) in ["tags",0]'),
    ("INT32 UNKNOWN", None),                               # of no type: agrees with any
])
def test_what_decides_how_a_column_is_read(exact, kind):
    assert _kind_for_merging(exact) == kind


def test_a_decimal_is_one_kind_whichever_writer_stored_it(tmp_path):
    frame = pl.DataFrame({"k": [1], "v": pl.Series([decimal.Decimal("1.10")], dtype=pl.Decimal(10, 2))})
    by_polars, by_arrow = str(tmp_path / "polars.parquet"), str(tmp_path / "arrow.parquet")
    frame.write_parquet(by_polars)
    pq.write_table(frame.to_arrow(), by_arrow)
    footers = {path: pq.read_metadata(path) for path in (by_polars, by_arrow)}
    assert len({processing._exact_types(md)[1] for md in footers.values()}) == 2, "two texts"

    kinds = kinds_for_merging(None, [by_polars, by_arrow], footers=footers)

    assert kinds[by_polars] == kinds[by_arrow] == {"k": "INT64", "v": "DECIMAL(10,2)"}
    assert pl.read_parquet(by_polars).schema == pl.read_parquet(by_arrow).schema, "and one type to a read"


def test_the_kinds_of_files_are_taken_from_the_statistics(tmp_path):
    table = _Table(tmp_path, [_of(1, *WHOLE), _of(2, *FRACTION, extra=["e"]), _of(3, pl.Null)])
    a, b, c = table.files

    assert table.kinds() == {
        a: {"k": "INT64", "v": "INT64"},
        b: {"k": "INT64", "v": "DOUBLE", "extra": "BYTE_ARRAY STRING"},
        c: {"k": "INT64"},                                 # a column of no type is left out
    }


def test_and_from_the_footers_of_files_the_statistics_do_not_describe_yet(tmp_path):
    """The files a write has just written: their statistics are added later."""
    table = _Table(tmp_path, [_of(1, *WHOLE), _of(2, *FRACTION)])
    a, b = table.files
    only_a = table.stats.filter(pl.col("file_path") == a)

    assert kinds_for_merging(only_a, [a, b]) is None, "b is not described"
    assert kinds_for_merging(only_a, [a, b], footers={b: table.footers[b]}) == table.kinds()
    processing._MERGE_KINDS_OF_FILE.clear()
    assert kinds_for_merging(None, [a, b], footers=table.footers) == table.kinds()
    processing._MERGE_KINDS_OF_FILE.clear()
    assert kinds_for_merging(None, [a, b]) is None and kinds_for_merging(table.stats.clear(), [a]) is None


def test_what_a_file_was_found_to_be_is_kept_by_the_process(tmp_path, monkeypatch):
    """A data file never changes.  A writer that goes on writing asks the
    statistics about the file it has just written and no other."""
    table = _Table(tmp_path, [_of(1, *WHOLE), _of(2, *WHOLE), _of(3, *FRACTION)])
    a, b, c = table.files
    first = table.kinds()
    assert first[a] is first[b], "one object for files of the same columns"

    assert kinds_for_merging(None, [a, b, c]) == first, "nothing is asked of the statistics"
    assert kinds_for_merging(table.stats.clear(), [c, a]) == {c: first[c], a: first[a]}
    assert list(kinds_for_merging(None, [c, a])) == [c, a], "in the order asked"


def test_a_file_that_was_not_told_is_asked_again(tmp_path):
    """What could not be told is not kept: the statistics may tell it later."""
    table = _Table(tmp_path, [_of(1, *WHOLE), _of(2, *WHOLE)], before={1})
    assert table.kinds() is None

    later = _Table(tmp_path, [_of(1, *WHOLE), _of(2, *WHOLE)])
    assert later.files == table.files and kinds_for_merging(later.stats, later.files) is not None


def test_a_file_described_before_the_exact_type_tells_nothing_and_then_nothing_is_known(tmp_path):
    table = _Table(tmp_path, [_of(1, *WHOLE), _of(2, *WHOLE), _of(3, *WHOLE)], before={1})

    assert table.kinds() is None
    assert kinds_for_merging(table.stats.drop("exact_type"), table.files) is None
    assert kinds_for_merging(table.stats, [table.files[0], table.files[2]]) is not None


def test_a_column_is_named_as_a_read_compares_names(tmp_path):
    table = _Table(tmp_path, [pl.DataFrame({"K": [1], "V": [1]}), pl.DataFrame({"k": [2], "v": [2]})])

    assert list(table.kinds().values()) == [{"k": "INT64", "v": "INT64"}] * 2


def test_a_file_with_two_columns_of_one_name_is_not_told(tmp_path):
    table = _Table(tmp_path, [pl.DataFrame({"ID": [1], "id": [2]}), pl.DataFrame({"id": [3]})])

    assert table.kinds() is None


# ---------------------------------------------------------------------------
# The groups
# ---------------------------------------------------------------------------

def test_files_join_the_first_group_they_agree_with():
    kinds = {
        "a": {"k": "INT64", "v": "INT64"}, "b": {"k": "INT64", "v": "DOUBLE"},
        "c": {"k": "INT64", "v": "INT64", "new": "BYTE_ARRAY STRING"}, "d": {"k": "INT64"},
        "e": {"k": "INT64", "new": "INT64"}, "f": {"other": "DOUBLE"},
    }

    groups = groups_that_may_be_merged(list("abcdef"), kinds)

    # d has no v and joins the first group; e's ``new`` is not the one c brought into it
    assert groups == [["a", "c", "d", "f"], ["b", "e"]]
    assert groups_that_may_be_merged([], kinds) == []
    assert groups_that_may_be_merged(["b", "a"], kinds) == [["b"], ["a"]]


@pytest.mark.parametrize("empty, stacked", [
    (pl.Int64, True), (pl.Int32, False), (pl.Decimal(10, 2), False), (pl.Float64, True), (pl.Utf8, True),
    (pl.Date, True), (pl.Time, True), (pl.Boolean, True),
], ids=str)
def test_a_file_whose_column_has_no_value_is_grouped_as_it_is_merged(tmp_path, empty, stacked):
    """Grouped with files it is not stacked with, it was read by every merge
    of theirs, and counted towards it."""
    table = _Table(tmp_path, [pl.DataFrame({"v": pl.Series([None], dtype=empty)}), pl.DataFrame({"v": [1]}),
                              pl.DataFrame({"v": [2]})])

    assert len(groups_that_may_be_merged(table.files, table.kinds())) == (1 if stacked else 2)
    assert table.kinds() == kinds_for_merging(None, table.files, footers=table.footers)
    chunk = processing._MergeChunk()
    for name in table.files[:2]:
        frame = pl.read_parquet(name)
        assert chunk.takes(frame) == (stacked or not chunk.files)
        chunk.add(name, frame, 0)


def test_the_small_files_of_a_table_as_groups(tmp_path):
    frames = [_of(1, *WHOLE), _of(2, *FRACTION), _of(3, *WHOLE), _of(4, *TEXT), _of(5, *FRACTION)]
    table = _Table(tmp_path, frames)
    a, b, c, d, e = table.resources

    assert small_file_groups(table.resources, BIG, table.stats) == [[a, c], [b, e], [d]]
    # a file that is not small is no part of it
    large = {**b, "file_size": 15 * 1024 * 1024}
    assert small_file_groups([a, large, c, d, e], BIG, table.stats) == [[a, c], [d], [e]]
    assert small_file_groups([a], BIG, table.stats) is None, "nothing to group"
    assert small_file_groups([a, a, c], BIG, table.stats) is None, "a file listed twice: as before"
    processing._MERGE_KINDS_OF_FILE.clear()                       # a process that has not met the files
    assert small_file_groups(table.resources, BIG, table.stats.filter(pl.col("file_path") != d["file"])) is None


def test_each_group_is_asked_for_itself_whether_it_has_enough(tmp_path):
    frames = [_of(k, *(WHOLE if k % 2 else FRACTION)) for k in range(1, 8)]         # four of one, three of the other
    table = _Table(tmp_path, frames)
    groups = small_file_groups(table.resources, {**BIG, "max_overlapping_files": 4}, table.stats)

    assert [len(group) for group in groups] == [4, 3]
    assert groups_to_merge(groups, {**BIG, "max_overlapping_files": 4}) == [groups[0]]
    assert groups_to_merge(groups, {**BIG, "max_overlapping_files": 3}) == groups
    assert groups_to_merge(groups, {**BIG, "max_overlapping_files": 5}) == []
    # by bytes too: a group that holds more than a file's worth
    size = table.resources[0]["file_size"]
    assert groups_to_merge(groups, {"max_memory_chunk_size": size * 3 + 1, "max_overlapping_files": 100}) == [groups[0]]


# ---------------------------------------------------------------------------
# What a merge reads
# ---------------------------------------------------------------------------

def test_a_file_no_other_may_be_merged_with_is_not_read(tmp_path, monkeypatch):
    table = _Table(tmp_path, [_of(1, *WHOLE), _of(2, *TEXT), _of(3, *WHOLE)], monkeypatch=monkeypatch)

    (considered, rows, new, sunset), counts = table.merge()

    assert table.read == [0, 2], "not the text file"
    assert (considered, rows, len(new)) == (2, 2, 1) and table.files[1] not in sunset
    assert counts["compact_files_not_read"] == 1 and counts["compact_files_left_alone"] == 1
    assert counts["compact_groups"] == 2


def test_without_what_the_statistics_say_it_is_read_to_find_out(tmp_path, monkeypatch):
    table = _Table(tmp_path, [_of(1, *WHOLE), _of(2, *TEXT), _of(3, *WHOLE)], monkeypatch=monkeypatch)

    (considered, rows, new, sunset), counts = table.merge(told=False)

    assert table.read == [0, 1, 2]
    assert (considered, rows, len(new)) == (2, 2, 1), "the same merge"
    assert "compact_files_not_read" not in counts and counts["compact_files_left_alone"] == 1


def test_nothing_is_read_where_no_two_files_may_be_merged(tmp_path, monkeypatch):
    table = _Table(tmp_path, [_of(1, *WHOLE), _of(2, *TEXT), _of(3, *FRACTION)], monkeypatch=monkeypatch)

    assert table.merge()[0] == (0, 0, [], set())
    assert table.read == []


def test_a_copy_of_the_table_reads_every_file(tmp_path, monkeypatch):
    """``must_read``: a file left out is rows missing from the copy."""
    table = _Table(tmp_path, [_of(1, *WHOLE), _of(2, *TEXT), _of(3, *WHOLE)], monkeypatch=monkeypatch)

    (considered, rows, new, _sunset), _counts = table.merge(must_read=True, small_only=False)

    assert sorted(table.read) == [0, 1, 2]
    assert (considered, rows, len(new)) == (3, 3, 2)


def test_files_of_one_kind_are_merged_together_wherever_they_are_in_the_list(tmp_path):
    """In turn, as they arrive: taken in that order under a bound on what is
    buffered, files of two kinds were written out in halves."""
    frames = [_of(k, *(WHOLE if k % 2 else FRACTION)) for k in range(1, 9)]
    table = _Table(tmp_path, frames)
    size = max(resource["file_size"] for resource in table.resources)
    config = {"max_memory_chunk_size": size * 6}              # four files fit, with room

    (considered, rows, new, _sunset), _counts = table.merge(config=config)

    assert (considered, rows) == (8, 8)
    assert table.written(new) == [[1, 3, 5, 7], [2, 4, 6, 8]], "each kind whole, in the order of its files"


def test_a_group_is_written_out_before_the_next_is_begun(tmp_path):
    """What is left of one group does not wait in memory for the next, and
    is not counted against its bound.  Two files fit the bound here: the
    third of a kind is left as the file it is, and the next kind begins
    with nothing buffered."""
    signed, unsigned = (pl.Int64, 1), (pl.UInt64, 1)                # files of nearly one size
    frames = [_of(k, *signed) for k in range(1, 4)] + [_of(k, *unsigned) for k in range(4, 7)]
    table = _Table(tmp_path, frames)
    sizes = [resource["file_size"] for resource in table.resources]
    assert max(sizes) < min(sizes) * 1.2

    (considered, rows, new, sunset), counts = table.merge(config={"max_memory_chunk_size": min(sizes) * 2 - 1})

    assert table.written(new) == [[1, 2], [4, 5]]
    assert considered == 4 and sunset == {table.files[n] for n in (0, 1, 3, 4)}
    assert counts["compact_files_left_alone"] == 2 and "compact_files_not_read" not in counts


def test_files_that_all_agree_are_merged_exactly_as_without_the_statistics(tmp_path):
    frames = [pl.DataFrame({"k": [k, k + 100], "v": [k, k]}) for k in range(1, 8)]

    def table(name: str) -> _Table:
        folder = tmp_path / name
        folder.mkdir()
        return _Table(folder, frames)

    size = table("probe").resources[0]["file_size"]
    for number, config in enumerate((BIG, {"max_memory_chunk_size": size * 3}, {"max_memory_chunk_size": size})):
        told, plain = table(f"told{number}"), table(f"plain{number}")

        (c1, r1, new1, s1), counts = told.merge(config=config, small_only=False)
        (c2, r2, new2, s2), _counts = plain.merge(config=config, told=False, small_only=False)

        assert (c1, r1, len(s1)) == (c2, r2, len(s2)) == (7, 14, 7)
        assert told.written(new1) == plain.written(new2)
        assert "compact_groups" not in counts, "one group: nothing is done differently"


# ---------------------------------------------------------------------------
# What is merged is still decided by the frames
# ---------------------------------------------------------------------------

def test_files_the_statistics_take_for_alike_are_not_stacked_when_their_frames_differ(tmp_path, monkeypatch):
    """One instant in two zones: the same to the statistics, two types to a
    frame.  They are read, and each is left as it is."""
    moment = dt.datetime(2024, 1, 1, 10, tzinfo=dt.timezone.utc)
    frames = [_of(1, pl.Datetime("us", "UTC"), moment), _of(2, pl.Datetime("us", "Europe/Budapest"), moment),
              _of(3, pl.Datetime("us", "UTC"), moment)]
    table = _Table(tmp_path, frames, monkeypatch=monkeypatch)
    assert len(groups_that_may_be_merged(table.files, table.kinds())) == 1

    (considered, rows, new, sunset), counts = table.merge()

    assert sorted(table.read) == [0, 1, 2]
    assert (considered, rows) == (2, 2) and table.files[1] not in sunset
    assert table.written(new) == [[1, 3]]
    assert pl.read_parquet(new[0]["file"]).schema["v"] == pl.Datetime("us", "UTC")
    assert counts["compact_files_left_alone"] == 1 and "compact_files_not_read" not in counts


def test_kinds_that_do_not_name_every_candidate_are_not_used(tmp_path, monkeypatch):
    table = _Table(tmp_path, [_of(1, *WHOLE), _of(2, *TEXT), _of(3, *WHOLE)], monkeypatch=monkeypatch)
    kinds = table.kinds()
    del kinds[table.files[1]]

    out = compact_resources(snapshot={"resources": list(table.resources)}, data_dir=str(tmp_path / "out"),
                            compression_level=1, table_config=dict(BIG), kinds=kinds)

    assert table.read == [0, 1, 2] and out[0] == 2


def test_wrong_kinds_change_what_is_read_and_never_a_value(tmp_path):
    """Told that a file of fractions is one of whole numbers: it is read with
    them, and stacked with none of them."""
    table = _Table(tmp_path, [_of(1, *WHOLE), _of(2, *FRACTION), _of(3, *WHOLE)])
    lie = {file: {"k": "INT64", "v": "INT64"} for file in table.files}

    considered, rows, new, sunset = compact_resources(
        snapshot={"resources": list(table.resources)}, data_dir=str(tmp_path / "out"),
        compression_level=1, table_config=dict(BIG), kinds=lie)

    assert (considered, rows) == (2, 2) and table.files[1] not in sunset
    assert pl.read_parquet(new[0]["file"]).rows() == [(1, 1), (3, 1)]
    assert pl.read_parquet(table.files[1]).rows() == [(2, 1.5)]

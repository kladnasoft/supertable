"""
A merge stacks the rows of several files and changes none of them.

A table's files need not agree about a column's type: one write brings whole
numbers, the next a DECIMAL, a third a date.  A reader gives the column one
type that all of them can be read as, by the engine's rules.  A merge
(``compact_resources``: the small files a write merges once enough have
gathered, ``compact()``, and the copy ``export_to`` makes) gave it one type
too, by rules of its own (``_resolve_unified_dtype``), and turned the values
into it:

    DECIMAL(10,2) 1.99 beside BIGINT            ->  2
    a whole number 5 beside DATE                ->  1970-01-06
    timestamps in two units, or one with a zone ->  text
    decimals of two precisions                  ->  text
    a struct beside one with another field      ->  text ('{1}')
    the largest UBIGINT beside a signed number  ->  NULL
    a time of day beside BIGINT                 ->  nanoseconds
    BIGINT 2^53 + 1 beside DOUBLE               ->  2^53
    binary beside text, lists of two widths     ->  the merge raised, and with
                                                    it every write to the table
                                                    once enough files gathered

So the table held other values after a merge than the writes had put into it,
and read differently than before it.

Files are merged only with files that agree with them about every column
they share (``_MergeChunk``).  The oracle is DuckDB reading the table's files
before the merge and after it: the same columns, of the same types, holding
the same rows.
"""
from __future__ import annotations

import datetime as dt
import decimal
import itertools
import os

import duckdb
import polars as pl
import pytest

from supertable import processing
from supertable.processing import _MergeChunk, compact_resources
from supertable.storage.local_storage import LocalStorage
from supertable.utils.profiler import Profiler

MOMENT = dt.datetime(2024, 1, 1, 10)
BIG = {"max_memory_chunk_size": 16 * 1024 * 1024}


class _Table:
    """Data files of one table on a local disk, and what a reader makes of them."""

    def __init__(self, folder, frames):
        self.folder = folder
        (folder / "in").mkdir(exist_ok=True)
        self.resources = []
        for number, frame in enumerate(frames):
            path = str(folder / "in" / f"file_{number}.parquet")
            frame.write_parquet(path, statistics=True)
            self.resources.append({"file": path, "file_size": os.path.getsize(path),
                                   "rows": frame.height, "columns": frame.width})

    @property
    def files(self) -> list:
        return [resource["file"] for resource in self.resources]

    def read(self, files=None):
        """Columns, types and rows as the library's reader finds them."""
        listed = "[" + ", ".join(f"'{path}'" for path in (self.files if files is None else files)) + "]"
        con = duckdb.connect()
        try:
            con.execute("SET TimeZone = 'UTC'")
            relation = con.sql(
                f"SELECT * FROM parquet_scan({listed}, union_by_name=TRUE, HIVE_PARTITIONING=FALSE)")
            return relation.columns, [str(t) for t in relation.types], sorted(relation.fetchall(), key=repr)
        finally:
            con.close()

    def merge(self, config=None, **options):
        """Merge, and take the result into the table as the writer does."""
        out = str(self.folder / "out")
        profiler = options.pop("profiler", None)
        considered, rows, new, sunset = compact_resources(
            snapshot={"resources": list(self.resources)}, data_dir=out, compression_level=1,
            table_config=dict(config or BIG), profiler=profiler, **options)
        assert considered == len(sunset)
        assert sunset <= set(self.files), "only files of the table are taken out of it"
        self.resources = [r for r in self.resources if r["file"] not in sunset] + list(new)
        return considered, rows, new, sunset


@pytest.fixture(autouse=True)
def _local_storage(monkeypatch):
    monkeypatch.setattr(processing, "_get_storage", lambda: LocalStorage())


def _file(k: int, dtype, value) -> pl.DataFrame:
    return pl.DataFrame({"k": [k], "v": pl.Series([value], dtype=dtype)})


def _column_of(path: str) -> pl.DataType:
    return pl.read_parquet(path).schema["v"]


def _as_stored(dtype, value, times: int = 2) -> list:
    """*value* as a column of *dtype* gives it back: a FLOAT 0.1 is the
    nearest FLOAT, a timestamp with a zone carries the zone."""
    return pl.Series([value] * times, dtype=dtype).to_list()


def _holds_one_kind_untouched(new, one, other) -> None:
    """Each file written holds the two rows of one kind, as they were written."""
    (one_type, one_value), (other_type, other_value) = one, other
    assert sorted(str(_column_of(r["file"])) for r in new) == sorted([str(one_type), str(other_type)])
    for resource in new:
        frame = pl.read_parquet(resource["file"])
        dtype, value = (one_type, one_value) if frame.schema["v"] == one_type else (other_type, other_value)
        assert frame["v"].to_list() == _as_stored(dtype, value), (str(one_type), str(other_type))


# ---------------------------------------------------------------------------
# What was changed
# ---------------------------------------------------------------------------

WAS_CHANGED = {
    "a decimal beside whole numbers": (
        (pl.Decimal(10, 2), decimal.Decimal("1.99")), (pl.Int64, 5)),
    "a whole number beside dates": ((pl.Int64, 5), (pl.Date, dt.date(2024, 1, 1))),
    "timestamps in two units": (
        (pl.Datetime("ns"), dt.datetime(2024, 1, 1, 10, 0, 0, 1)), (pl.Datetime("us"), MOMENT)),
    "a timestamp with a zone beside one without": (
        (pl.Datetime("us", "UTC"), MOMENT), (pl.Datetime("us"), MOMENT)),
    "decimals of two precisions": (
        (pl.Decimal(10, 2), decimal.Decimal("1.99")), (pl.Decimal(12, 4), decimal.Decimal("2.5000"))),
    "the largest unsigned number beside a signed one": ((pl.UInt64, 2 ** 64 - 1), (pl.Int8, -1)),
    "a time of day beside whole numbers": ((pl.Time, dt.time(1, 2, 3)), (pl.Int64, 5)),
    "a whole number past 2^53 beside fractions": ((pl.Int64, 2 ** 53 + 1), (pl.Float64, 1.5)),
    "a struct beside one with another field": (
        (pl.Struct({"a": pl.Int64}), {"a": 1}), (pl.Struct({"a": pl.Int64, "b": pl.Utf8}), {"a": 2, "b": "x"})),
    "binary beside text": ((pl.Binary, b"\xff\x00"), (pl.Utf8, "a")),
    "lists of two widths": ((pl.List(pl.Int8), [1]), (pl.List(pl.Int64), [2 ** 40])),
    "text beside a large fraction": ((pl.Utf8, "x"), (pl.Float64, 1e21)),
    "a truth value beside whole numbers": ((pl.Boolean, True), (pl.Int64, 5)),
    "whole numbers of two widths": ((pl.Int8, 1), (pl.Int16, 300)),
    "fractions of two widths": ((pl.Float32, 0.1), (pl.Float64, 0.1)),
}


@pytest.mark.parametrize("case", sorted(WAS_CHANGED))
def test_a_merge_of_files_that_disagree_reads_as_it_read_before(tmp_path, case):
    (one_type, one_value), (other_type, other_value) = WAS_CHANGED[case]
    table = _Table(tmp_path, [
        _file(1, one_type, one_value), _file(2, other_type, other_value),
        _file(3, one_type, one_value), _file(4, other_type, other_value),
    ])
    try:
        before = table.read()
    except duckdb.Error:
        before = None        # a whole number beside a date or a time of day: no reader takes them together

    considered, rows, new, sunset = table.merge()

    assert (considered, rows, len(new)) == (4, 4, 2), "each kind into a file of its own"
    _holds_one_kind_untouched(new, *WAS_CHANGED[case])
    if before is not None:
        assert table.read() == before
    else:
        assert case in ("a whole number beside dates", "a time of day beside whole numbers")


def test_a_decimal_is_not_rounded_to_a_whole_number(tmp_path):
    """1.99 came out of the merge as 2, in a BIGINT column."""
    table = _Table(tmp_path, [
        _file(1, pl.Decimal(10, 2), decimal.Decimal("1.99")), _file(2, pl.Int64, 5), _file(3, pl.Int64, 6)])

    table.merge()

    columns, types, rows = table.read()
    assert (1, decimal.Decimal("1.99")) in rows
    assert sorted(row[0] for row in rows) == [1, 2, 3]


def test_a_file_that_has_no_like_stays_as_it_is(tmp_path):
    """Written again by itself it would be the file it is."""
    table = _Table(tmp_path, [_file(1, pl.Int64, 1), _file(2, pl.Utf8, "two"), _file(3, pl.Int64, 3)])
    alone = table.files[1]
    before = table.read()
    profiler = Profiler()

    considered, rows, new, sunset = table.merge(profiler=profiler)

    assert (considered, rows, len(new)) == (2, 2, 1)
    assert alone not in sunset and alone in table.files and os.path.exists(alone)
    assert profiler.counts["compact_files_left_alone"] == 1
    assert profiler.counts["compact_type_disagreements"] == 1
    assert table.read() == before


def test_nothing_is_done_where_no_two_files_agree(tmp_path):
    table = _Table(tmp_path, [_file(1, pl.Int64, 1), _file(2, pl.Utf8, "two"), _file(3, pl.Date, dt.date(2024, 1, 1))])
    files = list(table.files)

    assert table.merge() == (0, 0, [], set())
    assert table.files == files


def test_files_that_agree_are_merged_as_they_always_were(tmp_path):
    table = _Table(tmp_path, [_file(n, pl.Int64, n) for n in range(5)])
    before = table.read()
    profiler = Profiler()

    considered, rows, new, sunset = table.merge(profiler=profiler)

    assert (considered, rows, len(new)) == (5, 5, 1)
    assert pl.read_parquet(new[0]["file"])["k"].to_list() == [0, 1, 2, 3, 4], "in the order of the files"
    assert table.read() == before
    assert "compact_files_left_alone" not in profiler.counts


@pytest.mark.parametrize("at", [0, 1, 3])
def test_a_file_without_a_row_counts_towards_the_bound_as_it_did(tmp_path, at):
    """Its stored bytes are counted though nothing of it is buffered.  Ahead
    of every other file and at the bound by itself, there is nothing to
    write and the count starts again; anywhere else it closes the chunk that
    is open.  (An empty file recorded as large: what a merge of files that
    agree wrote for it must stay what it was.)"""
    table = _Table(tmp_path, [_file(n, pl.Int64, n) for n in range(3)])
    empty = str(tmp_path / "in" / "empty.parquet")
    pl.DataFrame({"k": pl.Series([], dtype=pl.Int64), "v": pl.Series([], dtype=pl.Int64)}).write_parquet(empty)
    table.resources.insert(at, {"file": empty, "file_size": 50_000, "rows": 0, "columns": 2})

    considered, rows, new, sunset = table.merge(config={"max_memory_chunk_size": 6000}, small_only=False)

    assert considered == 4 and rows == 3 and empty in sunset
    written = [pl.read_parquet(r["file"])["k"].to_list() for r in new]
    assert written == {0: [[0, 1, 2]], 1: [[0], [1, 2]], 3: [[0, 1, 2]]}[at]


def test_one_file_alone_is_left_unchanged_when_nothing_disagreed(tmp_path):
    """A one-file small-file merge cannot reduce the file count."""
    table = _Table(tmp_path, [_file(1, pl.Int64, 1)])

    considered, rows, new, sunset = table.merge()

    assert (considered, rows, len(new)) == (0, 0, 0)


# ---------------------------------------------------------------------------
# What does not change a value, and is still done
# ---------------------------------------------------------------------------

def test_a_column_only_some_files_have_is_null_for_the_others(tmp_path):
    table = _Table(tmp_path, [
        pl.DataFrame({"k": [1], "a": [1]}), pl.DataFrame({"k": [2], "b": ["x"]}),
        pl.DataFrame({"k": [3], "a": [3], "b": ["y"]}),
    ])
    before = table.read()

    considered, rows, new, sunset = table.merge()

    assert (considered, len(new)) == (3, 1)
    assert pl.read_parquet(new[0]["file"]).rows() == [(1, 1, None), (2, None, "x"), (3, 3, "y")]
    assert table.read() == before


@pytest.mark.parametrize("dtype, value", [
    (pl.Int8, 7), (pl.Decimal(10, 2), decimal.Decimal("1.99")), (pl.Datetime("ns"), MOMENT), (pl.Utf8, "x"),
    (pl.Date, dt.date(2024, 1, 1)), (pl.Struct({"a": pl.Int64}), {"a": 1}), (pl.List(pl.Int16), [1, 2]),
])
def test_a_column_of_no_type_takes_the_type_it_has_in_another_file(tmp_path, dtype, value):
    """Every value NULL, written without a type: nothing there to change.  The
    merge turned a DECIMAL beside such a column into text."""
    untyped = pl.DataFrame({"k": [1], "v": pl.Series([None], dtype=pl.Null)})
    for order in ([untyped, _file(2, dtype, value)], [_file(2, dtype, value), untyped]):
        folder = tmp_path / str(len(os.listdir(tmp_path)))
        folder.mkdir()
        table = _Table(folder, order)
        before = table.read()

        considered, rows, new, sunset = table.merge()

        assert (considered, len(new)) == (2, 1)
        merged = pl.read_parquet(new[0]["file"])
        assert merged.schema["v"] == dtype
        assert sorted(merged["v"].to_list(), key=repr) == sorted([None, value], key=repr)
        assert table.read() == before


@pytest.mark.parametrize("empty, dtype, value", [
    (pl.Int64, pl.Int32, 4), (pl.UInt32, pl.Int32, 4), (pl.Decimal(10, 2), pl.Int32, 4),
    (pl.Decimal(18, 4), pl.Decimal(10, 2), decimal.Decimal("1.50")), (pl.Float64, pl.Float32, 0.1),
    (pl.Datetime("us"), pl.Date, dt.date(2024, 1, 1)),
    (pl.Struct({"a": pl.Int64, "b": pl.Utf8}), pl.Struct({"a": pl.Int64}), {"a": 1}),
], ids=str)
def test_a_column_without_a_value_does_not_lose_the_type_a_read_gives_it(tmp_path, empty, dtype, value):
    """A read makes one type of the two, though one file has no value: BIGINT,
    or a STRUCT with the field ``b``.  Merged under the type of the file with a
    value, ``v * 2000000000`` overflowed and ``v.b`` was no column any more."""
    table = _Table(tmp_path, [_file(1, empty, None), _file(2, dtype, value), _file(3, dtype, value)])
    before = table.read()

    considered, rows, new, sunset = table.merge()

    assert (considered, len(new)) == (2, 1) and table.read() == before


def test_a_column_without_a_value_is_merged_where_a_read_does_not_count_it(tmp_path):
    table = _Table(tmp_path, [_file(1, pl.Utf8, None), _file(2, pl.Int64, 4)])

    considered, rows, new, sunset = table.merge()

    assert (considered, len(new)) == (2, 1) and _column_of(new[0]["file"]) == pl.Int64


def test_two_columns_of_no_type_stay_one(tmp_path):
    untyped = pl.DataFrame({"k": [1], "v": pl.Series([None], dtype=pl.Null)})
    table = _Table(tmp_path, [untyped, untyped.with_columns(k=pl.lit(2, dtype=pl.Int64))])
    before = table.read()

    considered, rows, new, sunset = table.merge()

    assert (considered, len(new)) == (2, 1) and table.read() == before


# ---------------------------------------------------------------------------
# Every pair of kinds
# ---------------------------------------------------------------------------

KINDS = [
    (pl.Int8, -1), (pl.Int16, 300), (pl.Int32, 70_000), (pl.Int64, 2 ** 53 + 1),
    (pl.UInt8, 200), (pl.UInt16, 60_000), (pl.UInt32, 4_000_000_000), (pl.UInt64, 2 ** 64 - 1),
    (pl.Float32, 0.1), (pl.Float64, 1e21), (pl.Boolean, True), (pl.Utf8, "text"), (pl.Binary, b"\xff\x00"),
    (pl.Date, dt.date(2024, 1, 1)), (pl.Time, dt.time(1, 2, 3)),
    (pl.Datetime("ms"), MOMENT), (pl.Datetime("us"), MOMENT), (pl.Datetime("ns"), dt.datetime(2024, 1, 1, 10, 0, 0, 1)),
    (pl.Datetime("us", "UTC"), MOMENT), (pl.Datetime("ns", "UTC"), MOMENT),
    (pl.Decimal(10, 2), decimal.Decimal("1.99")), (pl.Decimal(12, 4), decimal.Decimal("2.5000")),
    (pl.Decimal(38, 9), decimal.Decimal("3.000000001")),
    (pl.List(pl.Int8), [1]), (pl.List(pl.Int64), [2 ** 40]), (pl.List(pl.Utf8), ["a"]),
    (pl.Struct({"a": pl.Int64}), {"a": 1}), (pl.Struct({"a": pl.Int8}), {"a": 1}),
    (pl.Struct({"a": pl.Int64, "b": pl.Utf8}), {"a": 2, "b": "x"}),
    (pl.Struct({"b": pl.Utf8, "a": pl.Int64}), {"b": "x", "a": 2}),
]


def test_no_pair_of_kinds_is_changed_by_a_merge(tmp_path):
    """For two kinds of the list: two files of each, merged.  Each file
    written holds the values of one kind, as they were written; and where the
    engine can read the four files together at all (it cannot read text
    beside a date), it reads the table after the merge as before it.

    Every fourth pair, and every pair with ``SUPERTABLE_MERGE_GRID=full``
    (435 of them, a minute)."""
    pairs = list(itertools.combinations(KINDS, 2))
    if os.environ.get("SUPERTABLE_MERGE_GRID") != "full":
        pairs = pairs[::4]
    compared = 0
    for number, ((one_type, one_value), (other_type, other_value)) in enumerate(pairs):
        folder = tmp_path / str(number)
        folder.mkdir()
        table = _Table(folder, [
            _file(1, one_type, one_value), _file(2, other_type, other_value),
            _file(3, one_type, one_value), _file(4, other_type, other_value),
        ])
        try:
            before = table.read()
        except duckdb.Error:
            before = None

        considered, rows, new, sunset = table.merge()

        pair = (str(one_type), str(other_type))
        assert (considered, rows, len(new)) == (4, 4, 2), pair
        _holds_one_kind_untouched(new, (one_type, one_value), (other_type, other_value))
        if before is not None:
            assert table.read() == before, pair
            compared += 1
    assert compared >= len(pairs) // 4, "the engine reads about a third of the pairs together"


# ---------------------------------------------------------------------------
# Several chunks at once
# ---------------------------------------------------------------------------

def test_files_of_two_kinds_in_turn_are_merged_each_with_their_like(tmp_path):
    frames = [_file(n, pl.Int64, n) if n % 2 else _file(n, pl.Utf8, f"t{n}") for n in range(12)]
    table = _Table(tmp_path, frames)
    before = table.read()

    considered, rows, new, sunset = table.merge()

    assert (considered, rows, len(new)) == (12, 12, 2)
    by_type = {str(_column_of(r["file"])): pl.read_parquet(r["file"])["k"].to_list() for r in new}
    assert by_type == {"Int64": [1, 3, 5, 7, 9, 11], "String": [0, 2, 4, 6, 8, 10]}, "each in the order of its files"
    assert table.read() == before


def test_the_bound_on_what_is_buffered_holds_for_all_chunks_together(tmp_path, monkeypatch):
    """With a bound of a few files' worth and two kinds in turn, no more is
    held at once than the bound and one file: the largest chunk is written
    when the chunks together reach it."""
    frames = [_file(n, pl.Int64, n) if n % 2 else _file(n, pl.Utf8, f"t{n}") for n in range(40)]
    table = _Table(tmp_path, frames)
    before = table.read()
    largest = max(resource["file_size"] for resource in table.resources)
    bound = largest * 6
    buffered = {}                     # chunk -> stored bytes of the frames it holds
    most = [0]
    real_add, real_merged = _MergeChunk.add, _MergeChunk.merged

    def add(self, file_path, frame, stored, changed=False):
        real_add(self, file_path, frame, stored, changed)
        buffered[id(self)] = self.stored
        most[0] = max(most[0], sum(buffered.values()))
    monkeypatch.setattr(_MergeChunk, "add", add)

    def merged(self):
        buffered.pop(id(self), None)
        return real_merged(self)
    monkeypatch.setattr(_MergeChunk, "merged", merged)
    profiler = Profiler()

    considered, rows, new, sunset = table.merge(
        config={"max_memory_chunk_size": bound}, small_only=False, profiler=profiler)

    assert most[0] <= bound + largest, "the bound, and the file that reached it"
    assert len(new) > 2, "written in several files, as the bound asks"
    left_alone = profiler.counts.get("compact_files_left_alone", 0)
    assert considered + left_alone == 40 and rows == considered
    for resource in new:                                       # no file holds two kinds
        assert pl.read_parquet(resource["file"])["v"].dtype in (pl.Int64, pl.Utf8)
    assert table.read() == before


def test_files_that_are_each_a_large_share_of_the_bound_still_meet_their_like(tmp_path):
    """Two kinds in turn, and a bound that holds one file and a half.  The
    chunk closed when the bound is reached is the one opened last, so the
    older file waits for the next of its kind; closed oldest first, every
    file was let go just before its like came, and none was ever merged."""
    frames = [_file(n, pl.Int64, n) if n % 2 else _file(n, pl.Utf8, f"t{n}") for n in range(12)]
    table = _Table(tmp_path, frames)
    before = table.read()
    largest = max(resource["file_size"] for resource in table.resources)
    profiler = Profiler()

    considered, rows, new, sunset = table.merge(
        config={"max_memory_chunk_size": int(largest * 1.5)}, small_only=False, profiler=profiler)

    assert considered >= 8, "most files are merged with one of their kind"
    assert considered + profiler.counts.get("compact_files_left_alone", 0) == 12
    assert all(pl.read_parquet(r["file"]).height == 2 for r in new)
    assert table.read() == before
    # what was let go is merged by the next pass, among files of its kind
    table.merge(config={"max_memory_chunk_size": int(largest * 1.5)}, small_only=False)
    assert table.read() == before


def test_a_copy_of_the_table_holds_every_row_also_of_a_file_without_a_like(tmp_path):
    """``export_to``: nothing is left behind, and no value is changed on the
    way."""
    table = _Table(tmp_path, [_file(1, pl.Int64, 1), _file(2, pl.Utf8, "two"), _file(3, pl.Int64, 3)])
    before = table.read()
    out = str(tmp_path / "copy")

    considered, rows, new, sunset = compact_resources(
        snapshot={"resources": list(table.resources)}, data_dir=out, compression_level=1,
        table_config=dict(BIG), small_only=False, must_read=True)

    assert (considered, rows, len(new)) == (3, 3, 2)
    assert table.read([r["file"] for r in new])[2] == before[2]


def test_rows_taken_out_of_a_file_without_a_like_are_not_in_the_copy(tmp_path):
    frames = [
        pl.DataFrame({"k": [1, 2], "v": [1, 2], "__rowid__": [10, 11]}),
        pl.DataFrame({"k": [3, 4], "v": ["a", "b"], "__rowid__": [12, 13]}),
    ]
    table = _Table(tmp_path, frames)

    considered, rows, new, sunset = compact_resources(
        snapshot={"resources": list(table.resources)}, data_dir=str(tmp_path / "copy"), compression_level=1,
        table_config=dict(BIG), small_only=False, must_read=True,
        dead_rowids=pl.DataFrame({"__rowid__": [11, 12]}))

    assert (considered, rows, len(new)) == (2, 2, 2)
    assert sorted(pl.read_parquet(r["file"])["k"].to_list() for r in new) == [[1], [4]]


def test_a_merge_the_engine_refuses_leaves_the_files_and_does_not_raise(tmp_path, monkeypatch, caplog):
    """Not expected of frames that agree; a merge is not worth a write that
    fails, or a value that is changed."""
    table = _Table(tmp_path, [_file(n, pl.Int64, n) for n in range(3)])
    files = list(table.files)

    def refused(self):
        raise pl.exceptions.SchemaError("a type the engine will not stack")
    monkeypatch.setattr(_MergeChunk, "merged", refused)

    with caplog.at_level("WARNING"):
        assert table.merge() == (0, 0, [], set())
    assert table.files == files and "left as they are" in caplog.text
    with pytest.raises(pl.exceptions.SchemaError):                      # a copy must not lack them
        table.merge(must_read=True, small_only=False)


def test_a_chunk_takes_a_frame_that_agrees_and_no_other():
    chunk = _MergeChunk()
    chunk.add("a", pl.DataFrame({"k": [1], "v": [1]}), 10)

    assert chunk.takes(pl.DataFrame({"k": [2], "v": [2], "new": ["x"]}))
    assert chunk.takes(pl.DataFrame({"other": [1.5]})), "no column in common"
    assert chunk.takes(pl.DataFrame({"v": pl.Series([None], dtype=pl.Null)}))
    assert not chunk.takes(pl.DataFrame({"k": [2], "v": [2.5]}))
    assert not chunk.takes(pl.DataFrame({"k": pl.Series([2], dtype=pl.Int32)}))
    chunk.add("b", pl.DataFrame({"v": pl.Series([None], dtype=pl.Null), "late": [dt.date(2024, 1, 1)]}), 5)
    assert list(chunk.schema.items()) == [("k", pl.Int64), ("v", pl.Int64), ("late", pl.Date)]
    assert (chunk.stored, chunk.files, chunk.changed) == (15, ["a", "b"], False)
    assert chunk.merged().rows() == [(1, 1, None), (None, None, dt.date(2024, 1, 1))]


# ---------------------------------------------------------------------------
# A column is the one a read takes it for
# ---------------------------------------------------------------------------
# ``v`` in one file and ``V`` in another are one column to a read.  Stacked
# by their exact names they were two columns of the merged file, which a read
# shows as ``v`` and ``V_1``: a query for ``v`` was given NULL for the rows of
# the second file, where it was given their values before the merge.

def _asked_by_name(files, select: str) -> list:
    listed = "[" + ", ".join(f"'{path}'" for path in files) + "]"
    con = duckdb.connect()
    try:
        return sorted(con.sql(
            f"SELECT {select} FROM parquet_scan({listed}, union_by_name=TRUE, HIVE_PARTITIONING=FALSE)"
        ).fetchall(), key=repr)
    finally:
        con.close()


def test_a_column_spelled_in_two_cases_stays_one_column(tmp_path):
    table = _Table(tmp_path, [
        pl.DataFrame({"k": [1], "v": ["lower"]}), pl.DataFrame({"k": [2], "V": ["UPPER"]}),
        pl.DataFrame({"K": [3], "v": ["third"]}),
    ])
    before = table.read()
    assert before[0] == ["k", "v"] and before[2] == [(1, "lower"), (2, "UPPER"), (3, "third")]

    considered, rows, new, sunset = table.merge()

    assert (considered, rows, len(new)) == (3, 3, 1)
    merged = pl.read_parquet(new[0]["file"])
    assert merged.columns == ["k", "v"], "under the spelling met first"
    assert merged.rows() == [(1, "lower"), (2, "UPPER"), (3, "third")]
    assert table.read() == before
    assert _asked_by_name(table.files, "k, v") == [(1, "lower"), (2, "UPPER"), (3, "third")]


def test_the_spelling_of_the_first_file_is_the_one_a_read_shows_before_and_after(tmp_path):
    table = _Table(tmp_path, [pl.DataFrame({"ID": [1]}), pl.DataFrame({"id": [2]}), pl.DataFrame({"Id": [3]})])
    before = table.read()
    assert before[0] == ["ID"]

    table.merge()

    assert table.read() == before


def test_two_spellings_of_two_types_are_not_put_into_one_column(tmp_path):
    """One column to a read, of two types: files that do not agree."""
    table = _Table(tmp_path, [
        pl.DataFrame({"k": [1], "v": [10]}), pl.DataFrame({"k": [2], "V": ["text"]}),
        pl.DataFrame({"k": [3], "v": [30]}), pl.DataFrame({"k": [4], "V": ["more"]}),
    ])
    before = table.read()

    considered, rows, new, sunset = table.merge()

    assert (considered, rows, len(new)) == (4, 4, 2)
    assert sorted(pl.read_parquet(r["file"]).rows() for r in new) == [[(1, 10), (3, 30)], [(2, "text"), (4, "more")]]
    assert table.read() == before


def test_a_spelling_of_no_type_takes_the_type_of_the_other(tmp_path):
    table = _Table(tmp_path, [
        pl.DataFrame({"k": [1], "V": pl.Series([None], dtype=pl.Null)}), pl.DataFrame({"k": [2], "v": [2.5]})])
    before = table.read()

    considered, rows, new, sunset = table.merge()

    assert (considered, len(new)) == (2, 1)
    merged = pl.read_parquet(new[0]["file"])
    assert merged.columns == ["k", "V"] and merged.schema["V"] == pl.Float64
    assert merged.rows() == [(1, None), (2, 2.5)]
    assert table.read() == before


def test_a_file_with_two_columns_of_one_name_is_merged_with_no_other(tmp_path):
    """``ID`` and ``id`` in one file are ``ID`` and ``id_1`` to a read, and
    the ``id`` of another file is its ``ID``: no stacking by name keeps that."""
    both = pl.DataFrame({"ID": [1], "id": [100], "v": ["both"]})
    table = _Table(tmp_path, [
        pl.DataFrame({"id": [2], "v": ["a"]}), both, pl.DataFrame({"id": [3], "v": ["b"]}),
        pl.DataFrame({"ID": [4], "v": ["c"]}),
    ])
    held = table.files[1]
    asked = _asked_by_name(table.files, "id, id_1, v")
    assert asked == [(1, 100, "both"), (2, None, "a"), (3, None, "b"), (4, None, "c")]

    considered, rows, new, sunset = table.merge()

    assert (considered, rows, len(new)) == (3, 3, 1)
    assert held not in sunset and held in table.files
    assert pl.read_parquet(new[0]["file"]).rows() == [(2, "a"), (3, "b"), (4, "c")]
    assert _asked_by_name(table.files, "id, id_1, v") == asked


def test_two_such_files_are_not_merged_with_each_other(tmp_path):
    both = pl.DataFrame({"ID": [1], "id": [100]})
    table = _Table(tmp_path, [both, both.with_columns(ID=pl.lit(2, dtype=pl.Int64))])
    files = list(table.files)

    assert table.merge() == (0, 0, [], set())
    assert table.files == files


def test_a_copy_of_the_table_holds_such_a_file_as_it_is(tmp_path):
    both = pl.DataFrame({"ID": [1], "id": [100]})
    table = _Table(tmp_path, [pl.DataFrame({"id": [2]}), both])

    considered, rows, new, sunset = compact_resources(
        snapshot={"resources": list(table.resources)}, data_dir=str(tmp_path / "copy"), compression_level=1,
        table_config=dict(BIG), small_only=False, must_read=True)

    assert (considered, rows, len(new)) == (2, 2, 2)
    assert sorted(pl.read_parquet(r["file"]).columns for r in new) == [["ID", "id"], ["id"]]


def test_a_name_of_other_letters_is_another_column_to_a_merge_too(tmp_path):
    table = _Table(tmp_path, [pl.DataFrame({"É": [1]}), pl.DataFrame({"é": [2]})])
    before = table.read()
    assert before[0] == ["É", "é"]

    considered, rows, new, sunset = table.merge()

    assert (considered, len(new)) == (2, 1)
    assert pl.read_parquet(new[0]["file"]).rows() == [(1, None), (None, 2)]
    assert table.read() == before


def test_a_chunk_knows_a_column_by_the_name_a_read_compares():
    chunk = _MergeChunk()
    chunk.add("a", pl.DataFrame({"k": [1], "V": [1]}), 10)

    assert chunk.takes(pl.DataFrame({"K": [2], "v": [2]}))
    assert not chunk.takes(pl.DataFrame({"k": [2], "v": ["text"]})), "one column, two types"
    assert not chunk.takes(pl.DataFrame({"v": [1], "V": [2]})), "two columns of one name"
    chunk.add("b", pl.DataFrame({"K": [2], "v": [2], "New": ["x"]}), 5)
    assert list(chunk.schema) == ["k", "V", "New"]
    assert chunk.merged().rows() == [(1, 1, None), (2, 2, "x")]

    alone = _MergeChunk()
    alone.add("c", pl.DataFrame({"v": [1], "V": [2]}), 10)
    assert alone.alone and not alone.takes(pl.DataFrame({"k": [1]}))
    assert alone.merged().columns == ["v", "V"]

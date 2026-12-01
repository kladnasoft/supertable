"""
A file Arrow refuses is read by the engine that wrote it.

The library reads a whole data file through Arrow (``_read_parquet_safe``:
the storage's ``read_parquet``, then ``polars.from_arrow``).  The files are
written by polars, and Arrow does not read everything polars writes: a
fixed-size list (``pl.Array``) that holds a NULL is written as a list of no
elements, and Arrow, which expects every list of such a column to be of the
size, refuses the whole file ("Expected all lists to be of size=2 but index 3
had size=0").  So does it a column of 128-bit whole numbers.

A merge, a drain of the deletion vector and an export read whole files.  A
table with such a file could be written and read, and then:

    compact()                    raised, every time
    a write that drains          raised, and with it every delete once the
                                 vector had reached its bound
    export_to()                  raised
    a merge of small files       passed the file over, every time

The mirrors already read such a file with the engine's own reader
(``mirror_live._make``).  ``_read_parquet_safe`` now does the same, for a
file Arrow refuses and for no other failure: what a storage could not hand
over is still raised as it was.

For a file both readers read nothing changes, and the two give the same
frame, which is tested here for every column type the suites cover (the
grids of ``test_a_merge_changes_no_value`` and
``test_statistics_record_what_a_column_is_exactly``, and what they lack).
"""
from __future__ import annotations

import datetime as dt
import os
from unittest.mock import MagicMock

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from polars.testing import assert_frame_equal

from supertable import processing
from supertable.processing import (
    ROWID_COL,
    TOMBSTONE_FILE_COL,
    SnapshotFileMissing,
    _read_by_the_engine_that_wrote_it,
    _read_parquet_safe,
    _refused_by_arrow,
    compact_resources,
    compact_tombstones,
)
from supertable.storage.local_storage import LocalStorage
from supertable.tests.test_a_merge_changes_no_value import KINDS as MERGE_KINDS
from supertable.tests.test_statistics_record_what_a_column_is_exactly import KINDS as STATISTICS_KINDS
from supertable.utils.profiler import Profiler

MOMENT = dt.datetime(2024, 1, 1, 10)
BIG = {"max_memory_chunk_size": 16 * 1024 * 1024}


class _Storage(LocalStorage):
    """A local disk that says which files were asked of it whole, as bytes."""

    def __init__(self):
        super().__init__()
        self.as_bytes = []
        self.as_tables = []

    def read_bytes(self, path):
        self.as_bytes.append(path)
        return super().read_bytes(path)

    def read_parquet(self, path, columns=None):
        self.as_tables.append(path)
        return super().read_parquet(path, columns=columns)


@pytest.fixture(autouse=True)
def storage(monkeypatch):
    storage = _Storage()
    monkeypatch.setattr(processing, "_get_storage", lambda: storage)
    return storage


def _written(folder, name: str, frame: pl.DataFrame) -> str:
    """*frame* as the library writes a data file."""
    path = str(folder / f"{name}.parquet")
    frame.write_parquet(
        path, compression="zstd", compression_level=1, statistics=True,
        row_group_size=processing._PARQUET_ROW_GROUP_SIZE)
    return path


def _through_arrow(path: str, columns=None) -> pl.DataFrame:
    """What the library's reader returned before, and returns: the storage's
    Arrow table as a frame."""
    return pl.from_arrow(LocalStorage().read_parquet(path, columns=columns))


def _arrow_refuses(path: str) -> bool:
    try:
        LocalStorage().read_parquet(path)
    except Exception as error:
        return _refused_by_arrow(error)
    return False


def _same(got: pl.DataFrame, expected: pl.DataFrame) -> None:
    """The same columns in the same order, of the same types, holding the
    same values (a NaN is a NaN, a NULL a NULL)."""
    assert got.columns == expected.columns
    assert got.dtypes == expected.dtypes
    assert_frame_equal(got, expected, check_exact=True)


# ---------------------------------------------------------------------------
# What Arrow refuses
# ---------------------------------------------------------------------------

REFUSED = {
    "a fixed-size list holding a NULL": pl.DataFrame({
        "k": [1, 2, 3], "v": pl.Series([[1, 2], [3, 4], None], dtype=pl.Array(pl.Int32, 2))}),
    "a fixed-size list of texts holding a NULL": pl.DataFrame({
        "k": [1, 2], "v": pl.Series([["a", "b"], None], dtype=pl.Array(pl.Utf8, 2))}),
    "a fixed-size list of two dimensions holding a NULL": pl.DataFrame({
        "k": [1, 2], "v": pl.Series([[[1, 2], [3, 4]], None], dtype=pl.Array(pl.Int8, (2, 2)))}),
    "a list of fixed-size lists, one of them NULL": pl.DataFrame({
        "k": [1, 2], "v": pl.Series([[[1, 2]], [None]], dtype=pl.List(pl.Array(pl.Int8, 2)))}),
    "a struct with a fixed-size list that is NULL": pl.DataFrame({
        "k": [1, 2], "v": pl.Series([{"a": [1, 2]}, {"a": None}], dtype=pl.Struct({"a": pl.Array(pl.Int8, 2)}))}),
}
if hasattr(pl, "Int128"):
    REFUSED["whole numbers of 128 bits"] = pl.DataFrame({
        "k": [1, 2], "v": pl.Series([2 ** 100, None], dtype=pl.Int128)})


@pytest.fixture(params=list(REFUSED), ids=list(REFUSED))
def refused(request, tmp_path):
    """``(path, frame)`` of a file this Arrow refuses; skipped where it reads it."""
    frame = REFUSED[request.param].with_columns(
        pl.int_range(100, 100 + pl.len(), dtype=pl.Int64).alias(ROWID_COL))
    path = _written(tmp_path, "refused", frame)
    if not _arrow_refuses(path):
        pytest.skip("this Arrow reads the file: there is nothing to fall back from")
    return path, frame


@pytest.mark.parametrize("how", [{}, {"required": True}, {"must_exist": True}],
                         ids=["lenient", "required", "must exist"])
def test_a_file_arrow_refuses_is_read(refused, how):
    """It raised (required) or was passed over as if it were not there."""
    path, frame = refused

    _same(_read_parquet_safe(path, **how), frame)


def test_it_is_counted_as_a_file_read_and_as_one_the_engine_read(refused, storage):
    path, frame = refused
    counted = Profiler()

    _read_parquet_safe(path, profiler=counted, file_size=1234)

    assert counted.counts["files_read"] == 1
    assert counted.counts["rows_read"] == frame.height
    assert counted.counts["bytes_read"] == 1234
    assert counted.counts["files_read_by_the_engine"] == 1
    assert storage.as_bytes == [path], "fetched once more, for the other reader"


def test_the_columns_asked_for_come_in_the_order_asked(refused):
    """As Arrow hands them over: a caller takes the columns by position as
    well as by name."""
    path, frame = refused

    got = _read_parquet_safe(path, columns=["v", ROWID_COL, "k"], must_exist=True)

    _same(got, frame.select("v", ROWID_COL, "k"))


def test_a_column_the_file_spells_in_another_case_comes_under_the_files_spelling(refused):
    """What a storage does for a read through Arrow (``_project_columns``)."""
    path, frame = refused

    got = _read_parquet_safe(path, columns=["V", "K"], must_exist=True)

    _same(got, frame.select("v", "k"))


def test_columns_the_file_has_none_of_give_the_whole_file(refused):
    """As a storage does: there is nothing to narrow the read to."""
    path, frame = refused

    _same(_read_parquet_safe(path, columns=["not", "there"], must_exist=True), frame)


def test_a_read_arrow_can_make_of_such_a_file_is_arrows(tmp_path, storage):
    """Only the column Arrow refuses makes it refuse: a read that does not
    ask for it is the read it was, and the engine's reader is not used."""
    path = _written(tmp_path, "a", REFUSED["a fixed-size list holding a NULL"])
    counted = Profiler()

    got = _read_parquet_safe(path, columns=["k"], profiler=counted, must_exist=True)

    _same(got, pl.DataFrame({"k": [1, 2, 3]}))
    assert storage.as_bytes == [] and "files_read_by_the_engine" not in counted.counts


# ---------------------------------------------------------------------------
# A file both readers read is returned as it was
# ---------------------------------------------------------------------------

def _every_kind() -> dict:
    """``name -> (dtype, values)``: the kinds of the two grids, and the ones
    neither has.  A NULL in every column."""
    kinds = {}
    for dtype, value in MERGE_KINDS:
        kinds[str(dtype)] = (dtype, [value, None, value])
    for dtype, values, _recorded in STATISTICS_KINDS:
        kinds.setdefault(str(dtype), (dtype, list(values) + [None]))
    more = [
        (pl.Duration("ms"), [dt.timedelta(seconds=5), None]),
        (pl.Duration("us"), [dt.timedelta(seconds=5), None]),
        (pl.Duration("ns"), [dt.timedelta(microseconds=5), None]),
        (pl.Categorical, ["a", "b", None, "a"]),
        (pl.Enum(["x", "y"]), ["x", None, "y"]),
        (pl.Null, [None, None]),
        (pl.Array(pl.Int32, 2), [[1, 2], [3, 4]]),
        (pl.Array(pl.Utf8, 2), [["a", "b"], ["c", None]]),
        (pl.Array(pl.Int8, (2, 2)), [[[1, 2], [3, 4]], [[5, 6], [7, None]]]),
        (pl.List(pl.Struct({"a": pl.Int64, "b": pl.Utf8})), [[{"a": 1, "b": "x"}], None, []]),
        (pl.Struct({"s": pl.Struct({"t": pl.List(pl.Int8)})}), [{"s": {"t": [1]}}, None, {"s": None}]),
        (pl.List(pl.List(pl.Utf8)), [[["a"], None], None, []]),
        (pl.List(pl.Int64), [[], None, [1, None]]),
        (pl.Datetime("us", "Europe/Budapest"), [MOMENT, None]),
        (pl.Float32, [float("nan"), float("inf"), None]),
        (pl.Float64, [float("nan"), -0.0, None]),
        (pl.Utf8, ["", None, "é" * 300]),
        (pl.Binary, [b"", None, b"\x00" * 300]),
        (pl.Boolean, [None, None]),
    ]
    for dtype, values in more:
        kinds[f"{dtype}, with {len(values)} values"] = (dtype, values)
    return kinds


EVERY_KIND = _every_kind()


def _of_kind(name: str) -> pl.DataFrame:
    dtype, values = EVERY_KIND[name]
    return pl.DataFrame({
        "k": list(range(len(values))),
        "v": pl.Series(values, dtype=dtype),
        ROWID_COL: pl.Series(list(range(len(values))), dtype=pl.Int64),
    })


def test_the_grids_of_the_suites_are_all_here():
    """What this file is to cover: no kind of either grid left out."""
    for dtype, _value in MERGE_KINDS:
        assert str(dtype) in EVERY_KIND
    for dtype, _values, _recorded in STATISTICS_KINDS:
        assert str(dtype) in EVERY_KIND
    assert len(EVERY_KIND) >= 50


@pytest.mark.parametrize("kind", list(EVERY_KIND), ids=list(EVERY_KIND))
def test_a_file_arrow_reads_is_returned_as_it_was(tmp_path, storage, kind):
    """The frame Arrow's table makes, and the engine's reader not asked."""
    path = _written(tmp_path, "f", _of_kind(kind))
    expected = _through_arrow(path)
    counted = Profiler()

    got = _read_parquet_safe(path, profiler=counted, file_size=77, must_exist=True)

    _same(got, expected)
    assert storage.as_bytes == [], "the file was not fetched a second time"
    assert storage.as_tables == [path]
    assert "files_read_by_the_engine" not in counted.counts
    assert (counted.counts["files_read"], counted.counts["bytes_read"], counted.counts["rows_read"]) == (
        1, 77, expected.height)


@pytest.mark.parametrize("kind", list(EVERY_KIND), ids=list(EVERY_KIND))
def test_the_two_readers_make_the_same_frame_of_a_file_both_read(tmp_path, kind):
    """So a file one of them reads and a file the other reads are files of
    one kind to a merge, which stacks only frames that agree about every
    type, and a row is the same row whichever read it."""
    path = _written(tmp_path, "f", _of_kind(kind))

    _same(_read_by_the_engine_that_wrote_it(path, None), _through_arrow(path))
    _same(_read_by_the_engine_that_wrote_it(path, ["v", ROWID_COL]), _through_arrow(path, ["v", ROWID_COL]))
    _same(_read_by_the_engine_that_wrote_it(path, ["K", "nothing"]), _through_arrow(path, ["K", "nothing"]))
    _same(_read_by_the_engine_that_wrote_it(path, ["nothing"]), _through_arrow(path, ["nothing"]))


@pytest.mark.parametrize("kind", list(EVERY_KIND), ids=list(EVERY_KIND))
def test_the_same_of_a_file_arrow_wrote(tmp_path, kind):
    """Files from before the library wrote with polars, and files put into a
    table by other means."""
    path = str(tmp_path / "f.parquet")
    try:
        pq.write_table(_of_kind(kind).to_arrow(), path)
    except pa.ArrowException:
        pytest.skip("Arrow does not write this kind")

    expected = _through_arrow(path)
    _same(_read_parquet_safe(path, must_exist=True), expected)
    _same(_read_by_the_engine_that_wrote_it(path, None), expected)


# ---------------------------------------------------------------------------
# What is not Arrow's refusal
# ---------------------------------------------------------------------------

class TestWhatCountsAsArrowsRefusal:

    def test_arrows_own_errors(self):
        assert _refused_by_arrow(pa.ArrowInvalid("Expected all lists to be of size=2"))
        assert _refused_by_arrow(pa.ArrowNotImplementedError("Could not read schema"))
        assert _refused_by_arrow(pa.ArrowTypeError("no"))

    def test_the_error_a_storage_raised_in_its_place(self):
        """``LocalStorage.read_parquet`` raises a ``RuntimeError`` while it
        handles Arrow's."""
        try:
            try:
                raise pa.ArrowInvalid("Expected all lists to be of size=2")
            except Exception as error:
                raise RuntimeError(f"Failed to read Parquet file at 'x': {error}")
        except RuntimeError as raised:
            assert _refused_by_arrow(raised)

    def test_one_raised_from_it(self):
        try:
            raise ValueError("unreadable") from pa.ArrowInvalid("no")
        except ValueError as raised:
            assert _refused_by_arrow(raised)

    @pytest.mark.parametrize("error", [
        RuntimeError("injected read failure"), OSError("connection reset"), FileNotFoundError("gone"),
        TimeoutError("slow down"), ValueError("no"), KeyError("k"), None,
    ])
    def test_what_a_storage_raises_for_a_file_it_could_not_hand_over_is_not(self, error):
        assert not _refused_by_arrow(error)

    def test_out_of_memory_says_nothing_about_the_file(self):
        assert not _refused_by_arrow(pa.ArrowMemoryError("malloc of size 1 failed"))

    def test_an_error_far_behind_others_is_not_looked_for_without_end(self):
        error: BaseException = pa.ArrowInvalid("no")
        for _ in range(20):
            wrapped = RuntimeError("wrapped")
            wrapped.__cause__ = error
            error = wrapped
        assert not _refused_by_arrow(error)

    def test_errors_that_are_each_others_cause_end(self):
        a, b = RuntimeError("a"), RuntimeError("b")
        a.__cause__, b.__cause__ = b, a
        assert not _refused_by_arrow(a)


@pytest.mark.parametrize("error", [
    RuntimeError("injected read failure: f.parquet"), OSError("503 slow down"), ValueError("bad request"),
])
def test_a_file_the_storage_could_not_hand_over_is_not_asked_for_again(tmp_path, monkeypatch, error):
    """A storage fault is a storage fault: raised when the file is required,
    passed over when it is not, and the file is not fetched another way."""
    path = _written(tmp_path, "f", _of_kind("Int64"))
    storage = _Storage()

    def refuse(path, columns=None):
        raise error
    storage.read_parquet = refuse
    monkeypatch.setattr(processing, "_get_storage", lambda: storage)

    with pytest.raises(type(error)) as raised:
        _read_parquet_safe(path, must_exist=True)
    assert raised.value is error
    with pytest.raises(type(error)):
        _read_parquet_safe(path, required=True)
    assert _read_parquet_safe(path) is None
    assert storage.as_bytes == []


def test_a_file_no_reader_reads_is_what_it_was(tmp_path, storage):
    """Raised with what the library's reader said, or passed over."""
    path = str(tmp_path / "broken.parquet")
    with open(path, "wb") as broken:
        broken.write(b"not a parquet file")
    counted = Profiler()

    with pytest.raises(RuntimeError, match="Failed to read Parquet"):
        _read_parquet_safe(path, profiler=counted, must_exist=True)
    assert _read_parquet_safe(path, profiler=counted) is None
    assert "files_read" not in counted.counts and "files_read_by_the_engine" not in counted.counts


def test_a_file_that_is_not_there_is_not_there(tmp_path, storage):
    path = str(tmp_path / "gone.parquet")

    assert _read_parquet_safe(path) is None
    assert _read_parquet_safe(path, required=True) is None
    with pytest.raises(SnapshotFileMissing):
        _read_parquet_safe(path, must_exist=True)
    assert storage.as_bytes == []


def test_a_file_that_goes_between_the_two_reads_is_arrows_refusal(tmp_path, monkeypatch):
    """The engine's reader finds no file: what is raised is what Arrow said
    of the file that was there."""
    path = _written(tmp_path, "f", REFUSED["a fixed-size list holding a NULL"])
    if not _arrow_refuses(path):
        pytest.skip("this Arrow reads the file")
    storage = _Storage()

    def gone(path):
        raise FileNotFoundError(path)
    storage.read_bytes = gone
    monkeypatch.setattr(processing, "_get_storage", lambda: storage)

    with pytest.raises(RuntimeError, match="Expected all lists"):
        _read_parquet_safe(path, must_exist=True)
    assert _read_parquet_safe(path) is None


def test_what_stands_in_for_a_storage_and_hands_over_no_bytes(monkeypatch):
    """A stand-in whose every call returns a stand-in: no file is made up."""
    stand_in = MagicMock()
    stand_in.exists.return_value = True
    stand_in.read_parquet.side_effect = pa.ArrowInvalid("refused")
    monkeypatch.setattr(processing, "_get_storage", lambda: stand_in)

    assert _read_parquet_safe("f.parquet") is None
    with pytest.raises(pa.ArrowInvalid):
        _read_parquet_safe("f.parquet", required=True)


# ---------------------------------------------------------------------------
# A merge, a drain and an export of a table that holds such a file
# ---------------------------------------------------------------------------

PAIR = pl.Array(pl.Int32, 2)


def _rows(first: int, pairs: list) -> pl.DataFrame:
    return pl.DataFrame({
        "k": list(range(first, first + len(pairs))),
        "v": pl.Series(pairs, dtype=PAIR),
        ROWID_COL: pl.Series(list(range(first, first + len(pairs))), dtype=pl.Int64),
    })


class _Table:
    def __init__(self, folder, frames):
        self.folder = folder
        self.resources = []
        for number, frame in enumerate(frames):
            path = _written(folder, f"in_{number}", frame)
            self.resources.append({"file": path, "file_size": os.path.getsize(path),
                                   "rows": frame.height, "columns": frame.width})

    def rows(self, resources=None) -> list:
        return sorted(
            row for resource in (self.resources if resources is None else resources)
            for row in pl.read_parquet(resource["file"]).select("k", "v").rows())


@pytest.fixture
def table(tmp_path):
    """Two small files: one whose fixed-size list holds a NULL, one whose
    does not."""
    table = _Table(tmp_path, [_rows(1, [[1, 2], [3, 4], None]), _rows(4, [[7, 8]])])
    if not _arrow_refuses(table.resources[0]["file"]):
        pytest.skip("this Arrow reads the file")
    return table


def test_a_merge_takes_the_file_with_the_others(table, tmp_path):
    """It was passed over at every merge, and stayed a small file for good."""
    before = table.rows()
    counted = Profiler()

    considered, rows, new, sunset = compact_resources(
        snapshot={"resources": table.resources}, data_dir=str(tmp_path / "out"), compression_level=1,
        table_config=BIG, profiler=counted)

    assert (considered, rows, len(new)) == (2, 4, 1)
    assert sunset == {r["file"] for r in table.resources}
    assert table.rows(new) == before == [(1, [1, 2]), (2, [3, 4]), (3, None), (4, [7, 8])]
    assert pl.read_parquet(new[0]["file"]).schema["v"] == PAIR
    assert counted.counts["files_read_by_the_engine"] == 1


def test_an_export_holds_its_rows(table, tmp_path):
    """``must_read``: the copy is the table or it is not made.  It was not."""
    dead = pl.DataFrame({ROWID_COL: pl.Series([2], dtype=pl.Int64)})

    _considered, rows, new, _sunset = compact_resources(
        snapshot={"resources": table.resources}, data_dir=str(tmp_path / "export"), compression_level=1,
        table_config=BIG, small_only=False, dead_rowids=dead, must_read=True)

    assert rows == 3 and table.rows(new) == [(1, [1, 2]), (3, None), (4, [7, 8])]


def test_a_drain_takes_the_deleted_rows_out_of_it(table, tmp_path):
    """The drain read the file as one that must be there, and raised."""
    refused_file = table.resources[0]["file"]
    vector = pl.DataFrame({TOMBSTONE_FILE_COL: [refused_file], ROWID_COL: [1]},
                          schema={TOMBSTONE_FILE_COL: pl.Utf8, ROWID_COL: pl.Int64})
    left: list = []
    placed: dict = {}

    removed, new, sunset = compact_tombstones(
        snapshot={"resources": table.resources}, tombstone_df=vector, data_dir=str(tmp_path / "out"),
        compression_level=1, table_config=BIG, left_out=left, placed=placed)

    assert (removed, sunset, left) == (1, {refused_file}, [])
    assert table.rows(new) == [(2, [3, 4]), (3, None)], "the row whose list is NULL is a live row"
    assert placed == {new[0]["file"]: [refused_file]}
    # What it wrote is a file Arrow refuses again, and is read again.
    _same(_read_parquet_safe(new[0]["file"], must_exist=True), pl.read_parquet(new[0]["file"]))

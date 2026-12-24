"""
A table holds after a merge what its writes put into it, through the public
writer and reader.

A write brings a column as the caller has it: whole numbers today, a DECIMAL
tomorrow.  Each write is a file, and once enough small files have gathered a
write merges them (and ``compact()`` merges on request).  The merge gave a
column that was not of one type in every file a type of its own choosing, and
the values with it: a table read ``1.99`` before the hundredth append and
``2`` after it; a binary column beside a text one made the merge raise, and
with it every write from then on.

Files are merged only with files that agree with them about every column
they share (``supertable/tests/test_a_merge_changes_no_value.py`` for the
merge itself).  Here: what a reader of the table gets before and after, that
the writes go on, and that a file left unmerged does not make every later
write try again.
"""
from __future__ import annotations

import datetime as dt
import importlib
import uuid
from decimal import Decimal

import polars as pl
import pytest

import supertable.processing as processing
from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.simple_table import SimpleTable
from supertable.super_table import SuperTable

# The tables here hold files of several types, which a writer that compares
# types no longer makes.
pytestmark = pytest.mark.usefixtures("every_frame_is_taken_as_it_is")

data_writer = importlib.import_module("supertable.data_writer")

ORG = "kladna-soft"
ROLE = "superadmin"
T = "facts"


class Lake:
    def __init__(self, monkeypatch):
        self.sup = f"merge_{uuid.uuid4().hex[:10]}"
        self.super_table = SuperTable(self.sup, ORG)
        self.writer = DataWriter(super_name=self.sup, organization=ORG)
        self.merges = []                         # files selected by every merge a write made
        real = data_writer.compact_resources

        def recorded(snapshot, *args, **kwargs):
            result = real(snapshot, *args, **kwargs)
            self.merges.append((len(snapshot.get("resources") or []), len(result[3])))
            return result
        monkeypatch.setattr(data_writer, "compact_resources", recorded)

    def configure(self, **config):
        self.writer.configure_table(role_name=ROLE, simple_name=T, **config)

    def write(self, frame, keys=(), **options):
        return self.writer.write(role_name=ROLE, simple_name=T, data=frame,
                                 overwrite_columns=list(keys), **options)

    def put(self, k: int, dtype, value):
        return self.write(pl.DataFrame({"k": [k], "v": pl.Series([value], dtype=dtype)}))

    def snapshot(self):
        return SimpleTable(self.super_table, T).get_simple_table_snapshot()[0]

    def files(self):
        return [r["file"] for r in self.snapshot()["resources"]]

    def kinds(self) -> list:
        """The type of ``v`` in each file of the table, sorted."""
        return sorted(str(pl.read_parquet_schema(path)["v"]) for path in self.files())

    def read(self, sql=f"SELECT k, v FROM {T} ORDER BY k"):
        frame, status, message = DataReader(super_name=self.sup, organization=ORG, query=sql).execute(
            role_name=ROLE, engine=engine.DUCKDB, fullscan=True)
        assert str(status).endswith("OK"), message
        return frame


@pytest.fixture
def lake(hermetic_fakeredis, monkeypatch):
    processing.reset_session_timezone()
    processing.set_session_timezone("UTC")
    yield Lake(monkeypatch)
    processing.reset_session_timezone()


def _same(before: pl.DataFrame, after: pl.DataFrame) -> None:
    assert after.columns == before.columns
    assert [str(t) for t in after.dtypes] == [str(t) for t in before.dtypes]
    assert after.rows() == before.rows()


# ---------------------------------------------------------------------------
# The merge a write makes
# ---------------------------------------------------------------------------

def test_a_decimal_is_still_itself_after_the_write_that_merges(lake):
    """Whole numbers and a DECIMAL in turn, in a table that merges four
    files.  Merged together, 1.99 was 2 afterwards, in a table that had
    become BIGINT.  Each kind is merged when four files of it have come."""
    lake.configure(max_overlapping_files=4)
    for k in range(1, 7):
        lake.put(k, *((pl.Decimal(10, 2), Decimal(f"{k}.99")) if k % 2 else (pl.Int64, k)))
    before = lake.read()
    assert lake.merges == [] and len(lake.files()) == 6, "three files of each kind: neither has four"

    lake.put(7, pl.Decimal(10, 2), Decimal("7.99"))            # the fourth DECIMAL file

    assert lake.merges == [(4, 4)], "the four DECIMAL files, and no file of whole numbers"
    assert lake.kinds() == ["Decimal(precision=10, scale=2)"] + ["Int64"] * 3
    _same(before, lake.read().filter(pl.col("k") < 7))

    lake.put(8, pl.Int64, 8)                                   # the fourth file of whole numbers

    assert lake.merges == [(4, 4), (4, 4)]
    assert lake.kinds() == ["Decimal(precision=10, scale=2)", "Int64"], "each kind in a file of its own"
    after = lake.read()
    assert after.rows()[:3] == [(1, Decimal("1.99")), (2, Decimal("2.00")), (3, Decimal("3.99"))]
    _same(before, after.filter(pl.col("k") < 7))


@pytest.mark.parametrize("name, one, other", [
    ("a whole number beside fractions", (pl.Int64, 2 ** 53 + 1), (pl.Float64, 1.5)),
    ("timestamps of two units", (pl.Datetime("ns"), dt.datetime(2024, 1, 1, 10, 0, 0, 1)),
     (pl.Datetime("us"), dt.datetime(2024, 1, 1, 10))),
    ("decimals of two precisions", (pl.Decimal(10, 2), Decimal("1.99")), (pl.Decimal(12, 4), Decimal("2.5000"))),
    ("the largest unsigned number", (pl.UInt64, 2 ** 64 - 1), (pl.Int8, -1)),
    ("whole numbers of two widths", (pl.Int8, 1), (pl.Int16, 300)),
    ("text beside a fraction", (pl.Utf8, "x"), (pl.Float64, 1e21)),
])
def test_the_table_reads_after_a_merge_as_before_it(lake, name, one, other):
    lake.configure(max_overlapping_files=3)
    for k in range(1, 5):
        lake.put(k, *(one if k % 2 else other))
    before = lake.read()
    kinds_before = sorted(set(lake.kinds()))
    assert lake.merges == []

    lake.put(5, *one)                                          # three files of the one kind
    assert lake.merges == [(3, 3)]
    _same(before, lake.read().filter(pl.col("k") < 5))
    lake.put(6, *other)                                        # and of the other

    assert lake.merges == [(3, 3), (3, 3)]
    assert len(lake.files()) == 2 and lake.kinds() == kinds_before
    _same(before, lake.read().filter(pl.col("k") < 5))


def test_a_compaction_on_request_changes_no_value_either(lake):
    lake.put(1, pl.Decimal(10, 2), Decimal("1.99"))
    lake.put(2, pl.Int64, 5)
    lake.put(3, pl.Decimal(10, 2), Decimal("2.49"))
    lake.put(4, pl.Int64, 6)
    lake.put(5, pl.Utf8, "five")
    before_files = lake.files()
    before = lake.read()

    result = lake.writer.compact(role_name=ROLE, simple_name=T, force_tombstones=True, small_only=True)

    assert result["files_compacted"] == 4 and result["new_resources"] == 2
    files = lake.files()
    assert len(files) == 3 and before_files[4] in files, "the text file has no like and stays as it is"
    by_kind = {str(pl.read_parquet_schema(path)["v"]): pl.read_parquet(path).sort("k")["v"].to_list() for path in files}
    assert by_kind == {"Decimal(precision=10, scale=2)": [Decimal("1.99"), Decimal("2.49")],
                       "Int64": [5, 6], "String": ["five"]}
    _same(before, lake.read())
    assert before.rows()[0] == (1, "1.99"), "read with a text file, every value is text: 1.99 before and after"


def test_writes_go_on_where_a_merge_used_to_raise(lake):
    """Binary beside text: the merge raised, inside the write that had
    opened the gate, and inside every write after it."""
    lake.configure(max_overlapping_files=4)
    for k in range(1, 9):
        if k % 2:
            lake.put(k, pl.Binary, b"\xff\x00")
        else:
            lake.put(k, pl.Utf8, f"text {k}")

    assert lake.merges and all(merged == selected for selected, merged in lake.merges)
    assert set(lake.kinds()) == {"Binary", "String"}
    for path in lake.files():
        frame = pl.read_parquet(path)
        assert all(value == b"\xff\x00" or str(value).startswith("text ") for value in frame["v"].to_list())
    assert sum(pl.read_parquet(path).height for path in lake.files()) == 8


def test_a_copy_of_the_table_holds_what_the_table_holds(lake, tmp_path, monkeypatch):
    import dataclasses
    import os
    from supertable.config.settings import settings as configured
    from supertable.storage import local_storage

    roots = [configured.SUPERTABLE_DUCKDB_FILE_ACCESS_DIRECTORIES, str(tmp_path)]
    monkeypatch.setattr(local_storage, "settings", dataclasses.replace(
        configured, SUPERTABLE_DUCKDB_FILE_ACCESS_DIRECTORIES=os.pathsep.join(roots)))
    lake.put(1, pl.Decimal(10, 2), Decimal("1.99"))
    lake.put(2, pl.Int64, 5)
    lake.put(3, pl.Decimal(10, 2), Decimal("2.49"))
    lake.write(pl.DataFrame({"k": [2]}), keys=["k"], delete_only=True)

    exported = SimpleTable(lake.super_table, T).export_to(str(tmp_path / "copy"))

    frames = [pl.read_parquet(path) for path in exported["files"]]
    assert exported["total_rows"] == 2
    assert sorted(value for frame in frames for value in frame["v"].to_list()) == [Decimal("1.99"), Decimal("2.49")]
    assert all(frame.schema["v"] == pl.Decimal(10, 2) for frame in frames)


def test_a_column_of_a_file_the_merge_did_not_take_can_still_be_asked_for(lake):
    """A write that merges records the schema of the files it wrote.  The
    file of another kind is not among them, and a column only it holds was
    dropped from the schema: a query that named it was answered before the
    write and refused after it."""
    lake.configure(max_overlapping_files=3)
    lake.write(pl.DataFrame({"k": [1], "a": ["a1"]}))
    lake.write(pl.DataFrame({"k": [2], "a": ["a2"]}))
    lake.write(pl.DataFrame({"k": ["x"], "b": ["b-only"]}))                # k is text here: another kind
    asked = "SELECT b FROM facts WHERE b IS NOT NULL"
    assert lake.read(asked).rows() == [("b-only",)]

    lake.write(pl.DataFrame({"k": [3], "a": ["a3"]}))                      # the third of its kind: merged

    assert lake.merges == [(3, 3)] and len(lake.files()) == 2
    assert lake.read(asked).rows() == [("b-only",)]
    assert list(lake.snapshot()["schema"])[:2] == ["k", "a"] and "b" in lake.snapshot()["schema"]


# ---------------------------------------------------------------------------
# A file no other may be merged with
# ---------------------------------------------------------------------------

def _three_files_without_a_like(lake) -> None:
    """Three small files of three kinds, in a table that merges three files."""
    lake.configure(max_overlapping_files=3)
    lake.put(1, pl.Int64, 1)
    lake.put(2, pl.Utf8, "two")
    lake.put(3, pl.Date, dt.date(2024, 1, 1))


def test_files_of_three_kinds_open_no_gate(lake):
    """The statistics say what each of them is: nothing is read to find out
    that none has a like, by this process or by one that has merged nothing
    yet (a process that makes one write knows nothing else)."""
    _three_files_without_a_like(lake)
    assert lake.merges == []

    for k, (dtype, value) in enumerate([(pl.Time, dt.time(1, 2, 4)), (pl.Binary, b"five"), (pl.Float64, 6.5)], 4):
        processing._LEFT_ALONE_BY_A_MERGE.clear()
        processing._STATS_CACHE.clear()
        lake.put(k, dtype, value)

    assert lake.merges == [] and len(lake.files()) == 6


def test_a_file_is_merged_when_others_of_its_like_have_come(lake):
    _three_files_without_a_like(lake)
    first = lake.files()

    lake.put(4, pl.Int64, 4)                                   # likes of the first file
    assert lake.merges == []
    lake.put(5, pl.Int64, 5)                                   # three files of whole numbers

    assert lake.merges == [(3, 3)], "the three, and neither of the two others"
    whole = [pl.read_parquet(path) for path in lake.files() if pl.read_parquet_schema(path)["v"] == pl.Int64]
    assert len(whole) == 1 and whole[0].sort("k")["v"].to_list() == [1, 4, 5]
    assert len(lake.files()) == 3 and lake.files()[1:] == first[1:], "the text and the date file as they were"
    assert pl.read_parquet_schema(lake.files()[0])["v"] == pl.Int64, "and the merged file where the first one stood"


def test_the_deletion_vector_is_not_drained_for_a_merge_that_is_not_made(lake):
    """A gate that opened for files nothing could be merged with drained the
    vector on the way, at every write."""
    lake.configure(max_overlapping_files=3)
    lake.write(pl.DataFrame({"k": [1, 10], "v": pl.Series([1, 10], dtype=pl.Int64)}))
    lake.put(2, pl.Utf8, "two")
    lake.put(3, pl.Date, dt.date(2024, 1, 1))
    lake.write(pl.DataFrame({"k": [1]}), keys=["k"], delete_only=True)
    assert lake.snapshot()["tombstone_rows"] == 1

    lake.put(7, pl.Time, dt.time(1, 2, 7))
    lake.put(8, pl.Binary, b"eight")

    assert lake.merges == [] and lake.snapshot()["tombstone_rows"] == 1


# ---------------------------------------------------------------------------
# Files the statistics take for alike, and a read does not
# ---------------------------------------------------------------------------
# A timestamp with a zone is stored as the instant, whatever the zone: the
# statistics have one kind for UTC and for Europe/Budapest, and the frames
# read from the files have two types.  Such files are selected together, read,
# and not stacked; what the merge left is remembered by the process, so that
# the next write does not read them again to find the same.

def _zoned(zone: str) -> tuple:
    return pl.Datetime("us", zone), dt.datetime(2024, 1, 1, 10, tzinfo=dt.timezone.utc)


def _nanoseconds() -> tuple:
    """Another kind to the statistics, and a column the table still reads."""
    return pl.Datetime("ns", "UTC"), dt.datetime(2024, 1, 1, 11, tzinfo=dt.timezone.utc)


def _three_zones(lake) -> None:
    lake.configure(max_overlapping_files=3)
    for k, zone in enumerate(["UTC", "Europe/Budapest", "Asia/Tokyo"], 1):
        lake.put(k, *_zoned(zone))


def test_a_file_left_unmerged_does_not_make_every_write_try_again(lake):
    _three_zones(lake)
    assert lake.merges == [(3, 0)], "selected, read, and none has a like"
    alone = lake.files()

    lake.put(4, *_nanoseconds())
    lake.put(5, *_nanoseconds())
    # The gate is asked without the files the last merge left.
    assert lake.merges == [(3, 0)]
    assert processing.files_left_alone_by_a_merge(
        SimpleTable(lake.super_table, T).data_dir) == frozenset(alone)
    assert lake.read().height == 5


def test_without_that_memory_the_next_write_tries_once_more(lake):
    """Another process, or this one before its first merge: one merge of its
    own tells it."""
    _three_zones(lake)
    assert lake.merges == [(3, 0)]

    processing._LEFT_ALONE_BY_A_MERGE.clear()
    lake.put(4, *_nanoseconds())

    assert lake.merges == [(3, 0), (3, 0)], "the three are read again, to merge nothing"
    lake.put(5, *_nanoseconds())
    assert lake.merges == [(3, 0), (3, 0)], "and that merge is remembered in its turn"


def test_a_file_left_unmerged_is_merged_when_others_of_its_like_have_come(lake):
    _three_zones(lake)
    assert lake.merges == [(3, 0)]

    lake.put(4, *_zoned("UTC"))                                # likes of the first file
    lake.put(5, *_zoned("UTC"))
    lake.put(6, *_zoned("UTC"))                                # three new files open the gate

    assert lake.merges[-1] == (6, 4), "the first file is selected again, and merged with the three"
    utc = [pl.read_parquet(path) for path in lake.files()
           if pl.read_parquet_schema(path)["v"] == pl.Datetime("us", "UTC")]
    assert len(utc) == 1 and utc[0].sort("k")["k"].to_list() == [1, 4, 5, 6]
    assert len(lake.files()) == 3


# ---------------------------------------------------------------------------
# Where a file that was written from others stands in the table's list
# ---------------------------------------------------------------------------
# The order of the list is the order a read takes the files in.  The columns
# of ``SELECT *`` are in the order they first appear, and a column of three
# or more kinds is given a type by the order its kinds are first met.  With
# what a merge or a drain wrote put at the end of the list, a read after it
# showed the columns in another order, or the column in another precision.

def _star(lake) -> tuple:
    frame = lake.read(f"SELECT * FROM {T} ORDER BY k")
    return frame.columns, [str(t) for t in frame.dtypes], frame.rows()


def test_the_columns_of_select_star_are_in_the_same_order_after_a_merge(lake):
    lake.write(pl.DataFrame({"k": [1], "v": [10], "x": [1.5]}))
    lake.write(pl.DataFrame({"k": [2], "v": ["text"], "w": ["w2"]}))        # of another kind: not merged
    lake.write(pl.DataFrame({"k": [3], "v": [30], "x": [3.5]}))
    before = _star(lake)
    assert before[0][:4] == ["k", "v", "x", "w"]

    result = lake.writer.compact(role_name=ROLE, simple_name=T, force_tombstones=True, small_only=True)

    assert result["files_compacted"] == 2
    assert _star(lake) == before
    assert pl.read_parquet(lake.files()[0])["k"].to_list() == [1, 3], "the merged file where the first of the two stood"


def test_a_column_of_three_kinds_keeps_its_type_over_a_merge(lake):
    """BIGINT, UBIGINT, DECIMAL(10,2) in that order are DECIMAL(38,2); with
    the whole numbers merged and put last they were DECIMAL(22,2)."""
    lake.put(1, pl.Int64, 5)
    lake.put(2, pl.UInt64, 7)
    lake.put(3, pl.Decimal(10, 2), Decimal("1.10"))
    lake.put(4, pl.Int64, 9)
    before = _star(lake)
    assert before[1][1] == "Decimal(precision=38, scale=2)"

    lake.writer.compact(role_name=ROLE, simple_name=T, force_tombstones=True, small_only=True)

    assert len(lake.files()) == 3 and _star(lake) == before


def test_and_over_a_drain_of_the_deletion_vector(lake):
    """The survivors of a file stand where the file stood."""
    lake.write(pl.DataFrame({"k": [1, 10], "v": pl.Series([5, 50], dtype=pl.Int64), "x": [1.5, 2.5]}))
    lake.write(pl.DataFrame({"k": [2], "v": pl.Series([7], dtype=pl.UInt64), "w": ["w2"]}))
    lake.write(pl.DataFrame({"k": [3], "v": pl.Series([Decimal("1.10")], dtype=pl.Decimal(10, 2))}))
    lake.write(pl.DataFrame({"k": [10]}), keys=["k"], delete_only=True)
    first = lake.files()
    before = _star(lake)

    result = lake.writer.compact(role_name=ROLE, simple_name=T, force_tombstones=True, small_only=True)

    assert result["tombstone_rows_removed"] == 1 and lake.snapshot()["tombstone_rows"] == 0
    assert _star(lake) == before
    assert lake.files()[1:] == first[1:] and lake.files()[0] != first[0]


def test_and_over_the_merge_a_write_makes(lake):
    lake.configure(max_overlapping_files=3)
    lake.write(pl.DataFrame({"k": [1], "v": pl.Series([5], dtype=pl.Int64), "x": [1.5]}))
    lake.write(pl.DataFrame({"k": [2], "v": pl.Series([7], dtype=pl.UInt64), "w": ["w2"]}))
    lake.write(pl.DataFrame({"k": [3], "v": pl.Series([Decimal("1.10")], dtype=pl.Decimal(10, 2))}))
    lake.write(pl.DataFrame({"k": [4], "v": pl.Series([9], dtype=pl.Int64), "x": [4.5]}))
    before = _star(lake)

    lake.write(pl.DataFrame({"k": [5], "v": pl.Series([11], dtype=pl.Int64), "x": [5.5]}))   # the third of its kind

    assert lake.merges == [(3, 3)] and len(lake.files()) == 3
    after = _star(lake)
    assert after[:2] == before[:2] and after[2][:4] == before[2]
    assert pl.read_parquet(lake.files()[0])["k"].to_list() == [1, 4, 5]

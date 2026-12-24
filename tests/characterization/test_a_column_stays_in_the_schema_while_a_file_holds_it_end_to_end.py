"""
A column can be named in a query for as long as a file of the table holds
it, whichever write came last; through the public writer and reader.

A query's columns are checked against the snapshot's ``schema``, and one it
does not list is refused ("Missing required column(s)").  The schema was the
frame of the last write:

    write k, a
    write k, c            SELECT a ...  refused; SELECT * still showed a

Which columns of a table could be asked for depended on which of its writers
had come last, and came back only with a compaction or a write that happened
to merge.

The schema now lists a column for as long as a file of the table holds it and
takes it out with the last such file; its type is the one the last write
that carried it gave it; and a delete leaves the schema as it is.  A table
written by a library from before this is put right by the next write.

The pieces are tested beside the code
(``supertable/tests/test_the_schema_lists_the_columns_the_tables_files_hold.py``).
"""
from __future__ import annotations

import datetime as dt
import importlib
import json
import uuid
from decimal import Decimal

import polars as pl
import pytest

import supertable.processing as processing
from supertable import redis_keys as RK
from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.meta_reader import MetaReader
from supertable.simple_table import SimpleTable, schema_covers_the_files, schema_is_of_the_files
from supertable.super_table import SuperTable

# The tables here hold files of several types, which a writer that compares
# types no longer makes.
pytestmark = pytest.mark.usefixtures("every_frame_is_taken_as_it_is")

data_writer = importlib.import_module("supertable.data_writer")

ORG = "kladna-soft"
ROLE = "superadmin"
T = "facts"
SYSTEM = ("__rowid__", "__timestamp__")


class Lake:
    def __init__(self, monkeypatch):
        self.sup = f"schema_{uuid.uuid4().hex[:10]}"
        self.super_table = SuperTable(self.sup, ORG)
        self.storage = self.super_table.storage
        self.writer = DataWriter(super_name=self.sup, organization=ORG)
        self.configure(max_memory_chunk_size=1024)             # nothing is merged, unless a test says so
        # What a write asks to learn the columns of the files it leaves alone.
        self.asked = {"statistics": 0, "footers": []}
        real_shown, real_footer = data_writer.columns_shown_by_statistics, data_writer.columns_of_a_file

        def shown(stats):
            self.asked["statistics"] += 1
            return real_shown(stats)

        def footer(path, profiler=None):
            self.asked["footers"].append(path)
            return real_footer(path, profiler=profiler)
        monkeypatch.setattr(data_writer, "columns_shown_by_statistics", shown)
        monkeypatch.setattr(data_writer, "columns_of_a_file", footer)
        self.monkeypatch = monkeypatch

    def configure(self, **config):
        self.writer.configure_table(role_name=ROLE, simple_name=T, **config)

    def write(self, frame, keys=(), **options):
        if not isinstance(frame, pl.DataFrame):
            frame = pl.DataFrame(frame)
        return tuple(self.writer.write(role_name=ROLE, simple_name=T, data=frame,
                                       overwrite_columns=list(keys), **options))[2:]

    def write_as_a_library_from_before(self, frame, keys=(), **options):
        """A write that records its own frame as the schema and says nothing
        of the table's files, as every library before this did."""
        with self.monkeypatch.context() as before:
            before.setattr(DataWriter, "_columns_the_files_hold", lambda self, **told: None)
            return self.write(frame, keys=keys, **options)

    def delete(self, **keys):
        return self.write(pl.DataFrame(keys), keys=list(keys), delete_only=True)

    def compact(self):
        return self.writer.compact(role_name=ROLE, simple_name=T)

    def snapshot(self) -> dict:
        return SimpleTable(self.super_table, T).get_simple_table_snapshot()[0]

    def schema(self) -> dict:
        """The columns of the snapshot's schema that are the caller's, with their types."""
        schema = self.snapshot()["schema"]
        assert isinstance(schema, dict), schema
        return {name: kind for name, kind in schema.items() if name not in SYSTEM}

    def columns(self) -> list:
        return list(self.schema())

    def exact(self) -> bool:
        """The snapshot says that its schema lists what its files hold, and no more."""
        return schema_is_of_the_files(self.snapshot())

    def covers(self) -> bool:
        """It says that its schema lists every column its files hold."""
        return schema_covers_the_files(self.snapshot())

    def files(self) -> list:
        return [r["file"] for r in self.snapshot()["resources"]]

    def read(self, sql: str, fullscan: bool = True) -> list:
        frame, status, message = DataReader(super_name=self.sup, organization=ORG, query=sql).execute(
            role_name=ROLE, engine=engine.DUCKDB, fullscan=fullscan)
        assert str(status).endswith("OK"), message
        return frame.rows()

    def refused(self, sql: str) -> str:
        _frame, status, message = DataReader(super_name=self.sup, organization=ORG, query=sql).execute(
            role_name=ROLE, engine=engine.DUCKDB, fullscan=True)
        assert not str(status).endswith("OK"), "the query was answered"
        return str(message)


@pytest.fixture
def lake(hermetic_fakeredis, monkeypatch):
    processing._STATS_CACHE.clear()
    processing._TOMBSTONE_CACHE.clear()
    processing.reset_session_timezone()
    processing.set_session_timezone("UTC")
    yield Lake(monkeypatch)
    processing.reset_session_timezone()
    processing._STATS_CACHE.clear()
    processing._TOMBSTONE_CACHE.clear()


# ---------------------------------------------------------------------------
# A column stays while a file holds it
# ---------------------------------------------------------------------------

def test_a_write_that_lacks_a_column_leaves_it_readable_by_name(lake):
    lake.write({"k": [1], "a": ["a1"]})

    lake.write({"k": [2], "c": ["c2"]})                        # SELECT a was refused from here on

    assert lake.columns() == ["k", "c", "a"]
    assert lake.read(f"SELECT k, a FROM {T} ORDER BY k") == [(1, "a1"), (2, None)]
    assert lake.read(f"SELECT k, a FROM {T} ORDER BY k", fullscan=False) == [(1, "a1"), (2, None)]
    assert lake.read(f"SELECT a FROM {T} WHERE a IS NOT NULL") == [("a1",)]
    assert lake.read(f"SELECT k, a, c FROM {T} ORDER BY k") == [(1, "a1", None), (2, None, "c2")]


def test_whichever_write_came_last(lake):
    """Three writers in turn, each with a column of its own: every column of
    every one of them can be asked for after any of them."""
    frames = [{"k": [1], "a": ["a1"]}, {"k": [2], "b": [2.5]}, {"k": [3], "c": [3]}]
    for frame in frames:
        lake.write(frame)
    for again in range(6):
        lake.write({"k": [10 + again], **{name: values for name, values in frames[again % 3].items() if name != "k"}})

        assert sorted(lake.columns()) == ["a", "b", "c", "k"]
        rows = lake.read(f"SELECT k, a, b, c FROM {T} WHERE k < 4 ORDER BY k")
        assert rows == [(1, "a1", None, None), (2, None, 2.5, None), (3, None, None, 3)]


def test_a_column_of_another_kind_of_file(lake):
    """The table of the review: a key of two types, and a column that only
    the file of one of them holds."""
    lake.write({"k": [1], "a": ["a1"]})
    lake.write({"k": ["x"], "b": ["b-only"]})

    lake.write({"k": [3], "a": ["a3"]})

    assert lake.read(f"SELECT b FROM {T} WHERE b IS NOT NULL") == [("b-only",)]


def test_every_way_of_asking_for_the_schema_says_the_same(lake):
    lake.write({"k": [1], "a": ["a1"]})
    lake.write({"k": [2], "c": ["c2"]})
    snapshot = lake.snapshot()

    assert json.loads(snapshot["schemaString"]) == {"type": "struct", "fields": snapshot["schema"]}
    recorded = json.loads(lake.writer.catalog.r.get(RK.schema(ORG, lake.sup, T)))
    assert recorded == snapshot["schema"]
    listed = MetaReader(super_name=lake.sup, organization=ORG).get_table_schema(T, ROLE)[0]
    assert {"k", "a", "c"} <= set(listed)


# ---------------------------------------------------------------------------
# Its type is the one the last write that carried it gave it
# ---------------------------------------------------------------------------

def test_a_column_the_last_write_did_not_carry_keeps_the_type_it_was_written_with(lake):
    lake.write(pl.DataFrame({
        "k": [1],
        "at": pl.Series([dt.datetime(2026, 1, 2, 3)], dtype=pl.Datetime("ms", "Europe/Budapest")),
        "amount": pl.Series([Decimal("1.25")], dtype=pl.Decimal(12, 2)),
        "tags": pl.Series([["x", "y"]], dtype=pl.List(pl.Utf8)),
        "s": pl.Series([{"f": 1}], dtype=pl.Struct({"f": pl.Int16})),
    }))

    lake.write({"k": [2]})

    assert lake.schema() == {
        "k": "Int64",
        "at": "Datetime(time_unit='ms', time_zone='Europe/Budapest')",
        "amount": "Decimal(precision=12, scale=2)",
        "tags": "List(String)",
        "s": "Struct({'f': Int16})",
    }


def test_where_the_files_do_not_agree_it_is_the_last_writes(lake):
    lake.write(pl.DataFrame({"k": [1], "v": pl.Series([5], dtype=pl.Int64)}))
    lake.write(pl.DataFrame({"k": [2], "v": pl.Series([Decimal("1.50")], dtype=pl.Decimal(10, 2))}))
    assert lake.schema()["v"] == "Decimal(precision=10, scale=2)"

    lake.write({"k": [3], "other": ["x"]})                     # does not carry v
    assert lake.schema()["v"] == "Decimal(precision=10, scale=2)", "as the last write that carried it wrote it"

    lake.write(pl.DataFrame({"k": [4], "v": pl.Series([7], dtype=pl.Int64)}))
    assert lake.schema()["v"] == "Int64"


def test_a_column_spelled_in_another_case_is_listed_once_as_the_last_write_spells_it(lake):
    """One column to a read."""
    lake.write({"k": [1], "Amount": [10]})

    lake.write({"k": [2], "amount": [20.5]})

    assert lake.schema() == {"k": "Int64", "amount": "Float64"}
    lake.write({"k": [3]})
    assert lake.schema() == {"k": "Int64", "amount": "Float64"}
    assert lake.read(f"SELECT k, amount FROM {T} ORDER BY k") == [(1, 10.0), (2, 20.5), (3, None)]


# ---------------------------------------------------------------------------
# It leaves with the last file that holds it
# ---------------------------------------------------------------------------

def test_a_column_leaves_the_schema_with_its_last_file(lake):
    lake.write({"k": [1], "a": ["a1"]})
    lake.write({"k": [2], "b": [2.5]})
    lake.write({"k": [3], "c": [3]})
    lake.delete(k=[2])                                         # every row of the one file that holds b
    assert len(lake.files()) == 2, "a file whose every row is deleted is taken out of the table"

    lake.write({"k": [4], "a": ["a4"]})

    assert lake.columns() == ["k", "a", "c"] and lake.exact()
    assert "Missing required column(s)" in lake.refused(f"SELECT b FROM {T}")
    assert lake.read(f"SELECT k, a, c FROM {T} ORDER BY k") == [(1, "a1", None), (3, None, 3), (4, "a4", None)]


def test_it_stays_while_another_file_holds_it(lake):
    lake.write({"k": [1], "b": [1.5]})
    lake.write({"k": [2], "b": [2.5]})
    lake.write({"k": [3], "c": [3]})
    lake.delete(k=[2])

    lake.write({"k": [4], "c": [4]})

    assert lake.columns() == ["k", "c", "b"]
    assert lake.read(f"SELECT k, b FROM {T} ORDER BY k") == [(1, 1.5), (3, None), (4, None)]


def test_after_a_delete_of_everything_the_schema_is_the_next_frames(lake):
    lake.write({"k": [1], "a": ["a1"], "b": [1.5]})
    lake.write(pl.DataFrame({"k": [0]}), delete_only=True)
    assert lake.files() == []

    lake.write({"k": [2], "c": [3]})

    assert lake.columns() == ["k", "c"] and lake.exact()


def test_the_columns_of_a_frame_that_brought_no_row_are_listed_until_the_next_write(lake):
    """As before for a table without files, where they are what a read of
    it shows; no file holds them, so the next write that does not carry them
    takes them out."""
    lake.write({"k": [1], "a": ["a1"]})

    lake.write(pl.DataFrame({"k": pl.Series([], dtype=pl.Int64), "z": pl.Series([], dtype=pl.Utf8)}))
    assert lake.columns() == ["k", "z", "a"] and lake.covers() and not lake.exact()

    lake.write({"k": [2]})
    assert lake.columns() == ["k", "a"] and lake.exact()


def test_a_compaction_that_drains_a_file_to_nothing_takes_its_column_out(lake, monkeypatch):
    """A file whose every row is deleted is normally taken out by the delete
    itself; left to the compaction here, which then finds nothing to write."""
    lake.write({"k": [1], "a": ["a1"]})
    lake.write({"k": [2], "b": [2.5]})
    with monkeypatch.context() as left_in:
        left_in.setattr(data_writer, "reclaim_fully_dead_files", lambda **told: (set(), None, None))
        lake.delete(k=[2])
    assert len(lake.files()) == 2 and lake.columns() == ["k", "b", "a"]

    result = lake.compact()

    assert result["tombstone_rows_removed"] == 1 and len(lake.files()) == 1
    assert lake.columns() == ["k", "a"] and lake.exact()


def test_a_compaction_that_could_read_no_footer_of_what_it_wrote_still_takes_it_out(lake, monkeypatch):
    """Its model is then the schema before, put together again, and says
    nothing of what the files hold: the column is asked of the statistics
    like any other, and the types the schema recorded are kept."""
    lake.write(pl.DataFrame({"k": [1, 2], "a": ["a1", "a2"],
                             "at": pl.Series([dt.datetime(2026, 1, 2)] * 2, dtype=pl.Datetime("ms", "UTC"))}))
    lake.write({"k": [3], "b": [2.5]})
    with monkeypatch.context() as left_in:
        left_in.setattr(data_writer, "reclaim_fully_dead_files", lambda **told: (set(), None, None))
        lake.delete(k=[3])                                     # the file of b: drained to nothing below
        lake.delete(k=[2])                                     # and a row of the other, which is rewritten
    recorded = lake.schema()
    real = DataWriter._build_compact_model_df

    def no_footer_is_read(self, new_resources, last_snapshot, footer_md_cache=None, told=None):
        return real(self, [], last_snapshot, footer_md_cache=footer_md_cache, told=told)
    monkeypatch.setattr(DataWriter, "_build_compact_model_df", no_footer_is_read)
    monkeypatch.setattr(data_writer, "columns_of_a_footer", lambda md: None)

    lake.compact()

    assert len(lake.files()) == 1 and lake.columns() == ["k", "a", "at"] and lake.exact()
    assert lake.schema() == {name: kind for name, kind in recorded.items() if name != "b"}
    assert lake.schema()["at"] == "Datetime(time_unit='ms', time_zone='UTC')", "not rebuilt from its name"


def test_a_compaction_keeps_the_columns_of_the_files_it_leaves_alone(lake):
    lake.configure(max_memory_chunk_size=16 * 1024 * 1024)
    lake.write(pl.DataFrame({"k": [1], "v": pl.Series([1], dtype=pl.Int64), "a": ["a1"]}))
    lake.write(pl.DataFrame({"k": [2], "v": pl.Series([Decimal("1.5")], dtype=pl.Decimal(10, 2)), "b": [2.5]}))
    lake.write(pl.DataFrame({"k": [3], "v": pl.Series([3], dtype=pl.Int64), "c": [3]}))
    before = lake.read(f"SELECT k, a, b, c FROM {T} ORDER BY k")

    result = lake.compact()

    assert result["files_compacted"] == 2 and len(lake.files()) == 2, "the two files that agree about v"
    assert sorted(lake.columns()) == ["a", "b", "c", "k", "v"] and lake.exact()
    assert lake.read(f"SELECT k, a, b, c FROM {T} ORDER BY k") == before


def test_a_write_that_merges_keeps_them_too(lake):
    lake.configure(max_memory_chunk_size=16 * 1024 * 1024, max_overlapping_files=3)
    lake.write({"k": [1], "a": ["a1"]})
    lake.write({"k": ["x"], "b": ["b-only"]})                 # of another kind: merged with no other
    lake.write({"k": [2], "a": ["a2"]})

    lake.write({"k": [3], "c": [3]})                           # the third file of whole numbers: they are merged

    assert len(lake.files()) == 2
    assert lake.columns() == ["k", "c", "a", "b"] and lake.exact()
    assert lake.read(f"SELECT b FROM {T} WHERE b IS NOT NULL") == [("b-only",)]
    assert lake.read(f"SELECT a FROM {T} WHERE a IS NOT NULL ORDER BY a") == [("a1",), ("a2",)]


# ---------------------------------------------------------------------------
# A delete leaves the schema as it is
# ---------------------------------------------------------------------------

def test_a_delete_leaves_the_schema_as_it_is(lake):
    lake.write({"k": [1, 2], "a": ["a1", "a2"]})
    lake.write({"k": [3], "b": [2.5]})
    before = lake.snapshot()

    assert lake.delete(k=[1]) == (0, 1)

    after = lake.snapshot()
    assert after["schema"] == before["schema"] and list(after["schema"]) == list(before["schema"])
    assert after["schemaString"] == before["schemaString"]
    assert lake.exact(), "no file left: what the schema listed is what the files hold"


def test_also_when_it_takes_the_last_file_of_a_column_out_of_the_table(lake):
    lake.write({"k": [1], "a": ["a1"]})
    lake.write({"k": [2], "b": [2.5]})
    before = lake.snapshot()["schema"]

    lake.delete(k=[2])

    assert len(lake.files()) == 1 and lake.snapshot()["schema"] == before
    assert lake.covers() and not lake.exact(), "the next write that brings rows finds out what is left"


def test_a_table_emptied_by_a_delete_is_still_read_as_its_columns(lake):
    lake.write({"k": [1], "a": ["a1"]})
    lake.write({"k": [2], "c": [3]})

    lake.write(pl.DataFrame({"k": [0]}), delete_only=True)

    assert lake.columns() == ["k", "c", "a"]
    assert lake.read(f"SELECT k, a, c FROM {T}") == []


# ---------------------------------------------------------------------------
# A table written by a library from before
# ---------------------------------------------------------------------------

def test_a_schema_that_was_the_last_frames_is_put_right_by_the_next_write(lake):
    lake.write_as_a_library_from_before(pl.DataFrame({
        "k": [1], "a": ["a1"],
        "at": pl.Series([dt.datetime(2026, 1, 2, 3)], dtype=pl.Datetime("us", "UTC")),
        "s": pl.Series([{"f": 1}], dtype=pl.Struct({"f": pl.Int16})),
    }))
    lake.write_as_a_library_from_before({"k": [2], "c": [3]})
    assert lake.columns() == ["k", "c"] and not lake.covers()
    assert "Missing required column(s)" in lake.refused(f"SELECT a FROM {T}")

    lake.write({"k": [3], "c": [4]})

    assert lake.schema() == {
        "k": "Int64", "c": "Int64", "a": "String",
        "at": "Datetime(time_unit='us', time_zone='UTC')", "s": "Struct({'f': Int16})"}
    assert lake.exact()
    assert lake.asked["footers"] == [lake.files()[0]], "the one file that holds them, read once"
    assert lake.read(f"SELECT k, a FROM {T} ORDER BY k") == [(1, "a1"), (2, None), (3, None)]


def test_it_is_put_right_by_a_write_that_brings_no_row(lake):
    """Nothing is added and nothing taken out, so the statistics are the
    ones the table has: they are read for this, and for nothing else."""
    lake.write_as_a_library_from_before({"k": [1], "a": ["a1"]})
    lake.write_as_a_library_from_before(
        pl.DataFrame({"k": pl.Series([], dtype=pl.Int64), "c": pl.Series([], dtype=pl.Int64)}))
    assert lake.columns() == ["k", "c"] and "__rowid__" not in lake.snapshot()["schema"]

    lake.write(pl.DataFrame({"k": pl.Series([], dtype=pl.Int64)}))

    assert lake.columns() == ["k", "a"], "a is in a file; c came with a frame without rows, and is in none"
    assert lake.exact()
    assert lake.snapshot()["schema"]["__rowid__"] == "Int64", "every file has it: read from the footer of one"
    assert lake.read(f"SELECT k, a FROM {T} ORDER BY k") == [(1, "a1")]


def test_a_column_named_like_a_field_of_a_struct_is_found_again(lake):
    """``s.f`` is how the statistics name the rows of a column of that name
    and of the field ``f`` of a struct ``s``."""
    lake.write_as_a_library_from_before(pl.DataFrame({"k": [1], "s": [{"f": 1, "g": "x"}]}))
    lake.write_as_a_library_from_before({"k": [2], "s.f": [7]})
    lake.write_as_a_library_from_before(pl.DataFrame({"k": [3], "s": [{"f": 3, "g": "y"}]}))
    assert lake.columns() == ["k", "s"]

    lake.write({"k": [4]})

    assert lake.columns() == ["k", "s", "s.f"] and lake.exact()
    assert lake.read(f'SELECT k, "s.f" FROM {T} ORDER BY k') == [(1, None), (2, 7), (3, None), (4, None)]


def test_it_is_put_right_by_a_compaction_as_well(lake):
    """The files it merges are read anyway, and what it wrote says what they held."""
    lake.configure(max_memory_chunk_size=16 * 1024 * 1024)
    lake.write_as_a_library_from_before({"k": [1], "a": ["a1"]})
    lake.write_as_a_library_from_before({"k": [2], "c": [3]})
    assert lake.columns() == ["k", "c"]

    lake.compact()

    assert len(lake.files()) == 1 and sorted(lake.columns()) == ["a", "c", "k"] and lake.exact()
    assert lake.asked["footers"] == []
    assert lake.read(f"SELECT k, a FROM {T} ORDER BY k") == [(1, "a1"), (2, None)]


def test_a_compaction_also_lists_what_only_a_file_it_leaves_alone_holds(lake):
    """A file of another kind is merged with no other; the statistics show
    its column, and its footer says what the column is."""
    lake.configure(max_memory_chunk_size=16 * 1024 * 1024)
    lake.write_as_a_library_from_before({"k": [1], "a": ["a1"]})
    lake.write_as_a_library_from_before(pl.DataFrame({
        "k": ["x"], "b": pl.Series([[1, 2]], dtype=pl.List(pl.Int32))}))
    lake.write_as_a_library_from_before({"k": [3], "c": [3]})
    assert lake.columns() == ["k", "c"]
    left_alone = lake.files()[1]

    lake.compact()

    assert len(lake.files()) == 2 and left_alone in lake.files()
    assert lake.schema()["b"] == "List(Int32)" and sorted(lake.columns()) == ["a", "b", "c", "k"]
    assert lake.exact() and lake.asked["footers"] == [left_alone]


def test_libraries_of_both_kinds_writing_in_turn(lake):
    """Each write of the old kind narrows the schema again; each of the new
    kind lists every column the files hold."""
    lake.write({"k": [1], "a": ["a1"]})
    for turn in range(2, 8, 2):
        lake.write_as_a_library_from_before({"k": [turn], "c": [turn]})
        assert lake.columns() == ["k", "c"] and not lake.covers()
        lake.write({"k": [turn + 1], "b": [1.5]})
        assert sorted(lake.columns()) == ["a", "b", "c", "k"] and lake.exact()
    assert lake.read(f"SELECT a FROM {T} WHERE a IS NOT NULL") == [("a1",)]


# ---------------------------------------------------------------------------
# What it costs
# ---------------------------------------------------------------------------

def test_an_append_asks_nothing_about_the_other_files(lake):
    """Not the statistics, and no footer: what the schema listed is what the
    files hold, and no file left."""
    lake.write({"k": [1], "a": ["a1"]})
    for k in range(2, 12):
        lake.write({"k": [k], "c": [k]} if k % 2 else {"k": [k], "a": [str(k)]})
        assert lake.exact()

    assert lake.asked == {"statistics": 0, "footers": []}
    assert lake.columns() == ["k", "c", "a"], "the last frame's columns, then the ones the other files hold"


def test_keyed_writes_that_take_no_file_out_ask_nothing_either(lake):
    lake.write({"k": [1, 2, 3], "a": ["a1", "a2", "a3"]})
    lake.write({"k": [2], "c": [9]}, keys=["k"])
    lake.delete(k=[3])
    lake.write({"k": [4], "a": ["a4"]}, keys=["k"])

    assert lake.asked == {"statistics": 0, "footers": []} and lake.exact()
    assert lake.columns() == ["k", "a", "c"]


def test_a_merge_of_files_that_all_have_the_tables_columns_asks_nothing(lake):
    """The footers of the files it wrote say that every column is still held."""
    lake.configure(max_memory_chunk_size=16 * 1024 * 1024, max_overlapping_files=4)
    for k in range(1, 10):
        lake.write({"k": [k], "a": [str(k)]})

    assert len(lake.files()) < 9, "files were merged on the way"
    assert lake.asked == {"statistics": 0, "footers": []} and lake.exact()


def test_a_write_after_a_file_left_asks_the_statistics_once_and_reads_no_file(lake):
    lake.write({"k": [1], "a": ["a1"]})
    lake.write({"k": [2], "b": [2.5]})
    lake.delete(k=[2])

    lake.write({"k": [3], "c": [3]})
    lake.write({"k": [4], "c": [4]})

    assert lake.asked == {"statistics": 1, "footers": []}


def test_batches_deleted_and_written_again_ask_nothing(lake):
    """A delete takes a whole file out and leaves the schema as it is; the
    write that follows carries every column the schema lists, so each of
    them is held by the file it writes."""
    lake.write({"batch": [1, 1], "v": ["a", "b"]})
    lake.write({"batch": [2, 2], "v": ["c", "d"]})
    for turn in range(3):
        lake.delete(batch=[1])
        assert len(lake.files()) == 1 and lake.covers() and not lake.exact()
        lake.write({"batch": [1, 1], "v": [f"a{turn}", f"b{turn}"]})
        assert len(lake.files()) == 2 and lake.exact()

    assert lake.asked == {"statistics": 0, "footers": []}
    assert lake.columns() == ["batch", "v"]


# ---------------------------------------------------------------------------
# What the statistics cannot tell
# ---------------------------------------------------------------------------

def test_nothing_leaves_the_schema_while_the_statistics_cannot_be_read(lake):
    """A column is taken out only when every file of the table is described
    and none shows it."""
    lake.write({"k": [1], "a": ["a1"]})
    lake.write({"k": [2], "b": [2.5]})
    lake.delete(k=[2])
    lake.storage.delete(lake.snapshot()["stats_file"])
    processing._STATS_CACHE.clear()
    with lake.monkeypatch.context() as bounded:
        bounded.setattr(processing, "_STATS_REBUILD_MAX_FILES", 0)      # described again later, not now
        bounded.setattr(processing, "_rows_for_files_not_described", lambda *a, **k: (None, 1))

        lake.write({"k": [3], "c": [3]})

    assert lake.columns() == ["k", "c", "b", "a"] and lake.covers() and not lake.exact()
    assert lake.read(f"SELECT k, a FROM {T} ORDER BY k") == [(1, "a1"), (3, None)]


def test_a_column_with_a_dot_in_its_name_beside_a_struct(lake):
    lake.write(pl.DataFrame({"k": [1], "s": [{"a": 1}], "s.a": [7]}))
    lake.write({"k": [2], "other": [1]})
    assert lake.columns() == ["k", "other", "s", "s.a"]

    lake.delete(k=[1])
    lake.write({"k": [3], "other": [2]})

    assert lake.columns() == ["k", "other"] and lake.exact()

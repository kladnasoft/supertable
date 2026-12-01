"""
A snapshot's schema lists the columns the table's files hold.

A query's columns are checked against the snapshot's ``schema``, and one it
does not list is refused ("Missing required column(s)"), whatever the files
hold.  The schema was the frame of the last write:

    write k, a        schema k, a
    write k, c        schema k, c        SELECT a ... refused; SELECT * shows a

so which columns of a table could be asked for depended on which of its
writers had come last.  Only a compaction, or a write that happened to merge,
kept the older columns.

The schema now lists a column for as long as a file of the table holds it,
and no longer; its type is the one the last write that carried it gave it; a
delete leaves the schema as it is.  The pieces, each tested here:

* ``simple_table._schema_of_the_files``: the schema put together;
* ``simple_table.SCHEMA_OF_FILES_KEY``: a snapshot saying that its schema lists
  what its files hold, and ``SCHEMA_LISTS_MORE_KEY``, that it may list more;
* ``processing.columns_shown_by_statistics``: what the statistics show of
  the columns of the files they describe;
* ``DataWriter._columns_the_files_hold``: what a writer has to ask, and when
  it asks nothing.

Through the writer and the reader in
``tests/characterization/test_a_column_stays_in_the_schema_while_a_file_holds_it_end_to_end.py``.
"""
from __future__ import annotations

import datetime as dt
import json
import os
from decimal import Decimal
from unittest.mock import MagicMock

import polars as pl
import pytest

os.environ.setdefault("SUPERTABLE_ORGANIZATION", "test_org")
os.environ.setdefault("SUPERTABLE_SUPERUSER_TOKEN", "test_token")

from supertable import processing  # noqa: E402
from supertable.data_writer import DataWriter  # noqa: E402
from supertable.processing import (  # noqa: E402
    ColumnsShown,
    columns_of_a_file,
    columns_of_a_footer,
    columns_shown_by_statistics,
    extract_stats_rows,
    files_described,
    files_showing,
)
from supertable.simple_table import (  # noqa: E402
    SCHEMA_LISTS_MORE_KEY,
    SCHEMA_OF_FILES_KEY,
    FilesColumns,
    SimpleTable,
    _schema_of_the_files,
    schema_covers_the_files,
    schema_is_of_the_files,
)
from supertable.storage.local_storage import LocalStorage  # noqa: E402
from supertable.utils.helper import collect_schema  # noqa: E402
from supertable.utils.profiler import Profiler  # noqa: E402


def held(still=None, found=None, exact=False, covers=None) -> FilesColumns:
    return FilesColumns(None if still is None else frozenset(still), found, exact, covers)


# ---------------------------------------------------------------------------
# The schema put together
# ---------------------------------------------------------------------------

class TestTheSchemaPutTogether:

    def test_a_column_the_frame_lacks_stays(self):
        got = _schema_of_the_files({"k": "Int64", "a": "String"}, {"k": "Int64", "c": "Float64"}, held())
        assert got == {"k": "Int64", "c": "Float64", "a": "String"}

    def test_the_frames_columns_come_first_then_the_ones_it_had_then_the_ones_found(self):
        got = _schema_of_the_files(
            {"b": "Int64", "x": "String", "a": "Int64", "y": "Float64"},
            {"a": "Int64", "b": "Int64", "new": "Boolean"},
            held(found={"f": "Date"}))
        assert list(got) == ["a", "b", "new", "x", "y", "f"]

    def test_a_columns_type_is_the_one_the_last_write_gave_it(self):
        """The frame's, for a column the frame has: files need not agree."""
        got = _schema_of_the_files({"n": "Int32", "extra": "String"}, {"n": "Decimal(precision=10, scale=2)"}, held())
        assert got == {"n": "Decimal(precision=10, scale=2)", "extra": "String"}

    def test_a_column_only_older_files_hold_keeps_the_type_it_was_recorded_with(self):
        previous = {"k": "Int64",
                    "at": "Datetime(time_unit='us', time_zone='Europe/Budapest')",
                    "amount": "Decimal(precision=12, scale=2)",
                    "tags": "List(String)"}
        got = _schema_of_the_files(previous, {"k": "Int64"}, held())
        assert got == previous and got is not previous

    def test_a_column_spelled_in_another_case_is_that_column(self):
        """One column to a read: listed once, as the last write spells it."""
        got = _schema_of_the_files({"ID": "Int32", "Amount": "Int64", "v": "String"},
                                   {"id": "Int64", "amount": "Float64"}, held())
        assert got == {"id": "Int64", "amount": "Float64", "v": "String"}

    def test_other_letters_in_another_case_are_two_columns(self):
        got = _schema_of_the_files({"Été": "Int64"}, {"été": "Int64"}, held())
        assert list(got) == ["été", "Été"]

    def test_a_column_no_file_holds_any_more_leaves(self):
        got = _schema_of_the_files({"k": "Int64", "a": "String", "b": "Float64", "__rowid__": "Int64"},
                                   {"k": "Int64", "c": "Int64"}, held(still={"k", "a", "__rowid__"}))
        assert got == {"k": "Int64", "c": "Int64", "a": "String", "__rowid__": "Int64"}

    def test_what_is_still_held_is_asked_by_the_name_a_read_compares(self):
        got = _schema_of_the_files({"Amount": "Int64", "Gone": "Int64"}, {"k": "Int64"}, held(still={"amount"}))
        assert got == {"k": "Int64", "Amount": "Int64"}

    def test_a_column_of_the_frame_is_never_taken_out(self):
        """What the frame brings is listed whatever is said to be held."""
        got = _schema_of_the_files({"k": "Int64", "a": "String"}, {"k": "Int64", "a": "String"}, held(still=set()))
        assert got == {"k": "Int64", "a": "String"}

    def test_columns_found_in_the_files_are_added(self):
        got = _schema_of_the_files({"k": "Int64"}, {"k": "Int64"}, held(found={"old": "List(Int64)"}))
        assert got == {"k": "Int64", "old": "List(Int64)"}

    def test_a_column_found_that_is_listed_already_is_not_added_again(self):
        got = _schema_of_the_files({"k": "Int64", "Old": "String"}, {"k": "Int64", "NEW": "Int64"},
                                   held(found={"old": "Int64", "new": "Int8", "x": "Date", "X": "Time"}))
        assert got == {"k": "Int64", "NEW": "Int64", "Old": "String", "x": "Date"}

    def test_a_column_that_left_and_is_found_again_is_listed_as_found(self):
        got = _schema_of_the_files({"k": "Int64", "b": "String"}, {"k": "Int64"},
                                   held(still={"k"}, found={"b": "Int64"}))
        assert got == {"k": "Int64", "b": "Int64"}

    def test_the_frame_a_writer_brings_write_after_write_is_the_schema(self):
        model = {"k": "Int64", "v": "String", "__rowid__": "Int64"}
        assert _schema_of_the_files({"v": "String", "k": "Int32"}, model, held()) is model
        assert _schema_of_the_files({"v": "String", "k": "Int32"}, model, held(still=set())) is model

    @pytest.mark.parametrize("previous", [None, [], {}, "not a schema", 7])
    def test_a_first_snapshot_has_no_columns_to_keep(self, previous):
        assert _schema_of_the_files(previous, {"k": "Int64"}, held()) == {"k": "Int64"}

    def test_a_schema_as_older_snapshots_hold_it(self):
        """A list of fields: the name and the type of each are what is kept."""
        previous = [{"name": "k", "type": "long", "nullable": True, "metadata": {}},
                    {"name": "extra", "type": "string"}, {"name": "extra", "type": "double"},
                    {"type": "string"}, "not a field", {"name": None, "type": "long"},
                    {"name": "gone", "type": "date"}]
        got = _schema_of_the_files(previous, {"k": "Int64", "val": "String"}, held(still={"k", "extra"}))
        assert got == {"k": "Int64", "val": "String", "extra": "string"}

    def test_two_spellings_an_older_schema_lists_are_both_kept(self):
        """A file written before such a frame was refused holds both."""
        got = _schema_of_the_files({"ID": "Int64", "id": "Int64", "v": "String"}, {"v": "String"}, held())
        assert got == {"v": "String", "ID": "Int64", "id": "Int64"}

    def test_without_a_frame_and_with_nothing_to_change_the_schema_is_itself(self):
        """A delete: the very object, so that nothing is written again."""
        for previous in ({"k": "Int64", "a": "String"}, [{"name": "k", "type": "long"}], [], None):
            assert _schema_of_the_files(previous, None, held()) is previous
            assert _schema_of_the_files(previous, None, held(exact=True)) is previous

    def test_without_a_frame_the_columns_that_left_are_taken_out(self):
        """A compaction that wrote no file and took one out of the table."""
        got = _schema_of_the_files({"k": "Int64", "a": "String", "b": "Float64"}, None, held(still={"k", "a"}))
        assert got == {"k": "Int64", "a": "String"}

    def test_without_a_frame_columns_found_are_added(self):
        got = _schema_of_the_files({"k": "Int64"}, None, held(found={"a": "String"}))
        assert got == {"k": "Int64", "a": "String"}

    def test_a_model_that_is_the_schema_before_put_together_again_is_no_model(self):
        """A compaction that could read no footer of what it wrote rebuilds
        the model from the names of the recorded types.  A name does not
        carry a zone or a precision, and the model says of no column that a
        file holds it: the record is kept, and what left is taken out."""
        previous = {"k": "Int64", "At": "Datetime(time_unit='us', time_zone='UTC')",
                    "amount": "Decimal(precision=12, scale=2)", "tags": "List(String)"}
        rebuilt = {"k": "Int64", "At": "Datetime(time_unit='us', time_zone=None)",
                   "amount": "Decimal(precision=None, scale=0)"}

        assert _schema_of_the_files(previous, rebuilt, FilesColumns(model_is_rebuilt=True)) is previous
        got = _schema_of_the_files(previous, rebuilt,
                                   FilesColumns(frozenset({"k", "at", "tags"}), {"found": "Int8"}, model_is_rebuilt=True))
        assert got == {"k": "Int64", "At": "Datetime(time_unit='us', time_zone='UTC')", "tags": "List(String)",
                       "found": "Int8"}
        assert _schema_of_the_files(previous, rebuilt, FilesColumns())["amount"] == "Decimal(precision=None, scale=0)", (
            "a model that is what the files say is the type the files have")

    @pytest.mark.parametrize("model", [[], [{"name": "k", "type": "long"}]])
    def test_a_schema_in_another_shape_is_put_together_with_nothing(self, model):
        assert _schema_of_the_files({"k": "Int64", "a": "String"}, model, held(found={"x": "Int8"})) is model


# ---------------------------------------------------------------------------
# A snapshot that says its schema is exact
# ---------------------------------------------------------------------------

class TestASnapshotSaysItsSchemaIsExact:

    def test_by_naming_its_own_version(self):
        snapshot = {"snapshot_version": 7, SCHEMA_OF_FILES_KEY: 7, "schema": {"k": "Int64"}}
        assert schema_covers_the_files(snapshot) and schema_is_of_the_files(snapshot)

    def test_a_schema_that_lists_every_column_and_may_list_more(self):
        """After a delete that took a file out, or a frame that brought no row."""
        snapshot = {"snapshot_version": 7, SCHEMA_OF_FILES_KEY: 7, SCHEMA_LISTS_MORE_KEY: True,
                    "schema": {"k": "Int64"}}
        assert schema_covers_the_files(snapshot) and not schema_is_of_the_files(snapshot)

    def test_that_it_may_list_more_is_read_only_beside_the_version(self):
        snapshot = {"snapshot_version": 8, SCHEMA_OF_FILES_KEY: 7, SCHEMA_LISTS_MORE_KEY: False,
                    "schema": {"k": "Int64"}}
        assert not schema_covers_the_files(snapshot) and not schema_is_of_the_files(snapshot)

    def test_a_snapshot_written_by_a_library_from_before_carries_an_older_version(self):
        """It copies the field and counts the version on."""
        assert not schema_is_of_the_files({"snapshot_version": 8, SCHEMA_OF_FILES_KEY: 7, "schema": {"k": "Int64"}})

    @pytest.mark.parametrize("snapshot", [
        {"snapshot_version": 7, "schema": {"k": "Int64"}},
        {"snapshot_version": 7, SCHEMA_OF_FILES_KEY: None, "schema": {"k": "Int64"}},
        {"snapshot_version": 7, SCHEMA_OF_FILES_KEY: "7", "schema": {"k": "Int64"}},
        {"snapshot_version": "7", SCHEMA_OF_FILES_KEY: "7", "schema": {"k": "Int64"}},
        {"snapshot_version": True, SCHEMA_OF_FILES_KEY: True, "schema": {"k": "Int64"}},
        {"snapshot_version": 7, SCHEMA_OF_FILES_KEY: 7.0, "schema": {"k": "Int64"}},
        {SCHEMA_OF_FILES_KEY: 0, "schema": {"k": "Int64"}},
        {"snapshot_version": 7, SCHEMA_OF_FILES_KEY: 7, "schema": [{"name": "k", "type": "long"}]},
        {"snapshot_version": 7, SCHEMA_OF_FILES_KEY: 7},
        None, [], "snapshot",
    ])
    def test_anything_else_says_nothing(self, snapshot):
        assert not schema_is_of_the_files(snapshot) and not schema_covers_the_files(snapshot)


def a_table() -> SimpleTable:
    table = SimpleTable.__new__(SimpleTable)
    table.super_table = MagicMock()
    table.identity = "tables"
    table.simple_name = "facts"
    table.storage = MagicMock()
    table.catalog = MagicMock()
    table.simple_dir = "org/sup/tables/facts"
    table.data_dir = "org/sup/tables/facts/data"
    table.snapshot_dir = "org/sup/tables/facts/snapshots"
    return table


WIDE = pl.DataFrame({
    "k": pl.Series([1], dtype=pl.Int64),
    "val": ["a"],
    "at": pl.Series([dt.datetime(2026, 1, 2, tzinfo=dt.timezone.utc)], dtype=pl.Datetime("us", "UTC")),
    "amount": pl.Series([Decimal("1.25")], dtype=pl.Decimal(12, 2)),
})
NARROW = pl.DataFrame({"k": pl.Series([1], dtype=pl.Int64), "other": [1.5]})


def snapshot_of(frame: pl.DataFrame, **more) -> dict:
    return {"simple_name": "facts", "snapshot_version": 4, "resources": [{"file": "older.parquet"}],
            "schema": collect_schema(frame), "schemaString": "as it was", **more}


class TestWhatTheSnapshotUpdateRecords:

    def update(self, model, previous, **more):
        snapshot, _ = a_table().update([{"file": "new.parquet"}], set(), model, last_snapshot=previous,
                                       last_snapshot_path="org/sup/tables/facts/snapshots/old.json", **more)
        return snapshot

    def test_a_write_keeps_the_columns_the_files_hold(self):
        after = self.update(NARROW, snapshot_of(WIDE), files_columns=held(exact=True))
        assert after["schema"] == {
            "k": "Int64", "other": "Float64", "val": "String",
            "at": "Datetime(time_unit='us', time_zone='UTC')", "amount": "Decimal(precision=12, scale=2)"}
        assert json.loads(after["schemaString"]) == {"type": "struct", "fields": after["schema"]}

    def test_it_says_that_its_schema_is_exact_by_its_own_new_version(self):
        after = self.update(NARROW, snapshot_of(WIDE), files_columns=held(exact=True))
        assert after["snapshot_version"] == 5 and after[SCHEMA_OF_FILES_KEY] == 5
        assert schema_is_of_the_files(after)

    def test_it_does_not_say_so_when_that_is_not_known(self):
        before = snapshot_of(WIDE, **{SCHEMA_OF_FILES_KEY: 4, SCHEMA_LISTS_MORE_KEY: True})
        after = self.update(NARROW, before, files_columns=held(exact=False))
        assert SCHEMA_OF_FILES_KEY not in after and SCHEMA_LISTS_MORE_KEY not in after
        assert not schema_covers_the_files(after)

    def test_it_says_that_it_lists_every_column_and_may_list_more(self):
        after = self.update(NARROW, snapshot_of(WIDE), files_columns=held(covers=True))
        assert after[SCHEMA_OF_FILES_KEY] == 5 and after[SCHEMA_LISTS_MORE_KEY] is True
        assert schema_covers_the_files(after) and not schema_is_of_the_files(after)

    def test_once_it_is_exact_again_it_no_longer_says_that_it_may_list_more(self):
        before = snapshot_of(WIDE, **{SCHEMA_OF_FILES_KEY: 4, SCHEMA_LISTS_MORE_KEY: True})
        after = self.update(NARROW, before, files_columns=held(exact=True))
        assert SCHEMA_LISTS_MORE_KEY not in after and schema_is_of_the_files(after)

    def test_exact_is_not_said_of_a_schema_that_does_not_list_every_column(self):
        got = FilesColumns(None, None, exact=True, covers=False)
        assert not got.exact and not got.covers

    def test_a_caller_that_says_nothing_of_the_files_leaves_the_word_stale(self):
        """As a library from before does: the model's schema, and a field
        that names the version before."""
        after = self.update(NARROW, snapshot_of(WIDE, **{SCHEMA_OF_FILES_KEY: 4}))
        assert after["schema"] == collect_schema(NARROW)
        assert after[SCHEMA_OF_FILES_KEY] == 4 and not schema_is_of_the_files(after)

    def test_a_delete_leaves_the_schema_as_it_is_and_still_exact(self):
        before = snapshot_of(WIDE, **{SCHEMA_OF_FILES_KEY: 4})
        was, text = before["schema"], before["schemaString"]
        after = self.update(None, before, files_columns=held(exact=True))
        assert after["schema"] is was and after["schemaString"] == text
        assert schema_is_of_the_files(after)

    def test_a_delete_that_took_a_file_out_leaves_the_schema_which_may_then_list_more(self):
        before = snapshot_of(WIDE, **{SCHEMA_OF_FILES_KEY: 4})
        was = before["schema"]
        after = self.update(None, before, files_columns=held(covers=True))
        assert after["schema"] is was
        assert schema_covers_the_files(after) and not schema_is_of_the_files(after)

    def test_columns_that_left_are_taken_out_and_columns_found_put_in(self):
        after = self.update(NARROW, snapshot_of(WIDE),
                            files_columns=held(still={"k", "val"}, found={"old": "Int8"}, exact=True))
        assert after["schema"] == {"k": "Int64", "other": "Float64", "val": "String", "old": "Int8"}

    def test_with_the_files_columns_said_keep_columns_is_not_asked(self):
        after = self.update(NARROW, snapshot_of(WIDE), keep_columns=True, files_columns=held(still={"k"}))
        assert after["schema"] == collect_schema(NARROW)

    def test_a_schema_that_is_not_a_dict_of_columns_is_never_said_to_be_exact(self):
        before = {"simple_name": "facts", "snapshot_version": 4, "resources": [],
                  "schema": [{"name": "k", "type": "long"}]}
        after = self.update(None, before, files_columns=held(exact=True))
        assert SCHEMA_OF_FILES_KEY not in after


# ---------------------------------------------------------------------------
# What the statistics show of the columns of the files they describe
# ---------------------------------------------------------------------------

@pytest.fixture
def storage(monkeypatch):
    storage = LocalStorage()
    monkeypatch.setattr(processing, "_get_storage", lambda: storage)
    processing.forget_stats_derived()
    yield storage
    processing.forget_stats_derived()


def _file(folder, name: str, frame: pl.DataFrame) -> str:
    path = str(folder / f"{name}.parquet")
    frame.with_columns(
        pl.int_range(pl.len(), dtype=pl.Int64).alias("__rowid__"),
        pl.lit(dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)).alias("__timestamp__"),
    ).write_parquet(path, statistics=True)
    return path


def _before_the_exact_type(stats: pl.DataFrame) -> pl.DataFrame:
    """The rows as a library from before ``exact_type`` wrote them."""
    return stats.with_columns(pl.lit(None, dtype=pl.Utf8).alias("exact_type"))


NESTED = pl.DataFrame({
    "k": [1],
    "s": [{"a": 1, "b": "x"}],
    "tags": [[1, 2]],
    "deep": [{"x": {"y": [1]}}],
    "s.a": [7],
    "Amount": [1.5],
})


class TestWhatTheStatisticsShow:

    def test_a_column_of_every_kind_by_the_name_a_read_compares(self, storage, tmp_path):
        stats = extract_stats_rows([_file(tmp_path, "a", NESTED)])
        shown = columns_shown_by_statistics(stats)

        assert set(shown.columns) == {"k", "s", "tags", "deep", "s.a", "amount"} and shown.dotted == {}
        for name in ("k", "s", "tags", "deep", "s.a", "Amount", "AMOUNT", "K"):
            assert shown.holds(name), name

    def test_the_system_columns_are_not_described(self, storage, tmp_path):
        shown = columns_shown_by_statistics(extract_stats_rows([_file(tmp_path, "a", NESTED)]))
        assert not shown.holds("__rowid__") and not shown.holds("__timestamp__")

    def test_a_field_inside_a_column_is_not_a_column(self, storage, tmp_path):
        shown = columns_shown_by_statistics(extract_stats_rows([_file(tmp_path, "a", NESTED.drop("s.a"))]))
        for name in ("a", "b", "s.a", "s.b", "x", "deep.x", "tags.list", "y"):
            assert not shown.holds(name), name

    def test_a_column_no_described_file_has_is_not_held(self, storage, tmp_path):
        shown = columns_shown_by_statistics(extract_stats_rows([
            _file(tmp_path, "a", pl.DataFrame({"k": [1], "a": ["x"]})),
            _file(tmp_path, "b", pl.DataFrame({"k": [2], "b": [1.5]}))]))
        assert shown.holds("a") and shown.holds("b") and not shown.holds("c")

    def test_rows_from_before_the_exact_type_do_not_say_where_a_dotted_name_sits(self, storage, tmp_path):
        """``s.a`` is the column ``s.a`` or a field of ``s``: taken for
        either, so that neither is said to be gone."""
        stats = _before_the_exact_type(extract_stats_rows([_file(tmp_path, "a", NESTED)]))
        shown = columns_shown_by_statistics(stats)

        assert set(shown.columns) == {"k", "amount"}
        for name in ("s", "tags", "deep", "s.a", "S", "Tags"):
            assert shown.holds(name), name
        assert not shown.holds("a") and not shown.holds("dee") and not shown.holds("ta")
        assert shown.holds("deep.x"), "a column of that name would have these leaves too"

    def test_the_columns_a_schema_lacks(self, storage, tmp_path):
        shown = columns_shown_by_statistics(extract_stats_rows([_file(tmp_path, "a", NESTED)]))

        assert shown.not_among(["k", "s", "tags", "deep", "s.a", "amount"]) == set()
        assert shown.not_among(["K", "S", "TAGS", "DEEP", "S.A", "AMOUNT"]) == set()
        assert shown.not_among(["k", "tags", "deep", "s.a"]) == {
            ("s.a", 'INT64 in ["s","a"]'), ("s.b", 'BYTE_ARRAY STRING in ["s","b"]'), ("Amount", "DOUBLE")}, (
            "the leaves of the struct s, and the column Amount")
        assert shown.not_among(["k", "s", "tags", "deep", "amount"]) == {("s.a", "INT64")}, (
            "the column of that name, and not the field a of s, which is recorded under the same name")

    def test_the_same_from_rows_that_do_not_say_where_a_name_sits(self, storage, tmp_path):
        stats = _before_the_exact_type(extract_stats_rows([_file(tmp_path, "a", NESTED)]))
        shown = columns_shown_by_statistics(stats)

        assert shown.not_among(["k", "s", "tags", "deep", "amount"]) == set(), "s.a lies inside s, or is it"
        assert shown.not_among(["k", "amount", "s.a"]) > {("s.b", None)}
        assert shown.not_among([]) >= {("k", None), ("Amount", None), ("s.a", None), ("s.b", None)}

    def test_it_is_worked_out_once_for_a_frame(self, storage, tmp_path):
        stats = extract_stats_rows([_file(tmp_path, "a", NESTED)])
        assert columns_shown_by_statistics(stats) is columns_shown_by_statistics(stats)

    @pytest.mark.parametrize("stats", [None, pl.DataFrame(), pl.DataFrame({"file_path": ["f"]}), "frame", MagicMock()])
    def test_without_statistics_nothing_is_shown(self, stats):
        assert columns_shown_by_statistics(stats) is None
        assert files_described(stats) == (frozenset(["f"]) if isinstance(stats, pl.DataFrame) and stats.width else frozenset())

    def test_an_empty_frame_of_statistics_shows_nothing(self):
        assert columns_shown_by_statistics(processing._empty_stats_df()) is None
        assert files_described(processing._empty_stats_df()) == frozenset()

    def test_which_files_are_described_and_which_show_a_name(self, storage, tmp_path):
        a = _file(tmp_path, "a", pl.DataFrame({"k": [1], "a": ["x"]}))
        b = _file(tmp_path, "b", pl.DataFrame({"k": [2], "s": [{"f": 1}]}))
        stats = extract_stats_rows([a, b])

        assert files_described(stats) == {a, b}
        field = ("s.f", 'INT64 in ["s","f"]')
        text = ("a", "BYTE_ARRAY STRING")
        assert files_showing(stats, [text, field, ("nothing", None)]) == {text: [a], field: [b]}
        assert {leaf: sorted(files) for leaf, files in files_showing(stats, [("k", "INT64")]).items()} == {
            ("k", "INT64"): sorted([a, b])}
        assert files_showing(stats, []) == {}

    def test_a_file_shows_a_leaf_only_under_its_own_exact_type(self, storage, tmp_path):
        """``s.f`` names the rows of a column of that name and the rows of
        the field ``f`` of a struct ``s``: the files of the one are not the
        files of the other."""
        struct = _file(tmp_path, "struct", pl.DataFrame({"k": [1], "s": [{"f": 1}]}))
        dotted = _file(tmp_path, "dotted", pl.DataFrame({"k": [2], "s.f": [7]}))
        stats = extract_stats_rows([struct, dotted])

        assert files_showing(stats, [("s.f", "INT64")]) == {("s.f", "INT64"): [dotted]}
        assert files_showing(stats, [("s.f", 'INT64 in ["s","f"]')]) == {("s.f", 'INT64 in ["s","f"]'): [struct]}
        assert files_showing(stats, [("s.f", None)]) == {}
        old = _before_the_exact_type(stats)
        assert sorted(files_showing(old, [("s.f", None)])[("s.f", None)]) == sorted([struct, dotted])

    def test_a_shown_object_made_by_hand(self):
        shown = ColumnsShown({"k": {("k", "INT64")}, "s": {("s.a", 'INT64 in ["s","a"]')}},
                             {"m.key": {("m.key", None)}})
        assert shown.holds("M") and shown.holds("m.key") and not shown.holds("m.k")
        assert shown.not_among(["k"]) == {("s.a", 'INT64 in ["s","a"]'), ("m.key", None)}


class TestTheColumnsOfAFile:

    def test_from_a_footer_the_columns_a_read_gives_with_their_types(self, storage, tmp_path):
        import pyarrow.parquet as pq
        frame = NESTED.with_columns(pl.Series("pair", [[1, 2]], dtype=pl.Array(pl.Int32, 2)))
        path = _file(tmp_path, "a", frame)

        columns = columns_of_a_footer(pq.read_metadata(path))

        assert columns == dict(pl.read_parquet(path).schema)
        assert str(columns["s"]) == "Struct({'a': Int64, 'b': String})"
        assert str(columns["pair"]) == "Array(Int32, shape=(2,))"
        assert list(columns)[-2:] == ["__rowid__", "__timestamp__"]

    def test_from_a_file(self, storage, tmp_path):
        path = _file(tmp_path, "a", NESTED)
        counted = Profiler()

        assert columns_of_a_file(path, profiler=counted) == dict(pl.read_parquet(path).schema)
        assert counted.counts["schema_footers_read"] == 1

    @pytest.mark.skipif(not hasattr(pl, "Int128"), reason="this polars has no 128-bit whole numbers")
    def test_from_a_file_whose_schema_arrow_refuses(self, storage, tmp_path):
        """Read by the engine that wrote it, as the file itself is."""
        path = _file(tmp_path, "a", pl.DataFrame({"k": [1], "big": pl.Series([2 ** 100], dtype=pl.Int128)}))

        assert columns_of_a_file(path)["big"] == pl.Int128

    def test_a_file_that_is_not_there_or_is_no_file_gives_nothing_and_raises_nothing(self, storage, tmp_path):
        assert columns_of_a_file(str(tmp_path / "gone.parquet")) is None
        broken = tmp_path / "broken.parquet"
        broken.write_bytes(b"not a parquet file")
        assert columns_of_a_file(str(broken)) is None
        assert columns_of_a_footer(None) is None and columns_of_a_footer(MagicMock()) is None


# ---------------------------------------------------------------------------
# What a writer has to ask, and when it asks nothing
# ---------------------------------------------------------------------------

def _writer() -> DataWriter:
    writer = DataWriter.__new__(DataWriter)
    writer.super_table = MagicMock()
    writer.catalog = MagicMock()
    writer._table_config_cache = {}
    return writer


class _NotToBeAsked:
    """Stands where the statistics would: anything asked of it fails the test."""

    def __getattr__(self, name):
        raise AssertionError(f"the statistics were asked ({name})")


class _Table:
    """Real files of one table, their statistics, and what a writer is told."""

    def __init__(self, folder, monkeypatch):
        self.folder = folder
        self.files = {}
        self.footers_read = []
        real = processing.columns_of_a_file

        def read(path, profiler=None):
            self.footers_read.append(os.path.basename(path)[:-len(".parquet")])
            return real(path, profiler=profiler)
        import supertable.data_writer as data_writer
        monkeypatch.setattr(data_writer, "columns_of_a_file", read)

    def file(self, name: str, frame: pl.DataFrame) -> dict:
        path = _file(self.folder, name, frame)
        self.files[name] = {"file": path, "file_size": os.path.getsize(path), "rows": frame.height,
                            "columns": frame.width + 2}
        return self.files[name]

    def resources(self, *names) -> list:
        return [self.files[name] for name in names]

    def statistics(self, *names) -> pl.DataFrame:
        return extract_stats_rows([self.files[name]["file"] for name in names])

    def footers(self, *names) -> dict:
        import pyarrow.parquet as pq
        return {self.files[name]["file"]: pq.read_metadata(self.files[name]["file"]) for name in names}

    def held(self, *, schema, exact, before, model, wrote=True, new=(), gone=(), described=None, footers=None,
             statistics="described", profiler=None, covers=None) -> FilesColumns:
        stats = statistics
        if isinstance(statistics, str):
            stats = self.statistics(*(described if described is not None
                                      else [n for n in list(before) + list(new) if n not in gone]))
        return _writer()._columns_the_files_hold(
            previous_schema=schema, previous_covers=exact if covers is None else covers, previous_exact=exact,
            previous_resources=self.resources(*before),
            model_columns=model, wrote_model=wrote, new_resources=self.resources(*new),
            sunset_files={self.files[name]["file"] for name in gone}, stats_after=stats,
            footers=self.footers(*(new if footers is None else footers)), profiler=profiler)


@pytest.fixture
def table(storage, tmp_path, monkeypatch):
    return _Table(tmp_path, monkeypatch)


KA = pl.DataFrame({"k": [1], "a": ["x"]})
KB = pl.DataFrame({"k": [2], "b": [1.5]})
KC = pl.DataFrame({"k": [3], "c": [3]})
SYSTEM = {"__rowid__": "Int64", "__timestamp__": "Datetime(time_unit='us', time_zone='UTC')"}


class TestAnAppend:
    """Nothing left the table, and its schema was exact."""

    def test_every_column_it_listed_is_still_held_and_nothing_is_asked(self, table):
        table.file("old", KA), table.file("new", KC)
        counted = Profiler()

        got = table.held(schema={"k": "Int64", "a": "String", **SYSTEM}, exact=True, before=["old"],
                         model=["k", "c", "__rowid__", "__timestamp__"], new=["new"],
                         statistics=_NotToBeAsked(), footers=[], profiler=counted)

        assert (got.still_held, got.found, got.exact) == (None, {}, True)
        assert table.footers_read == [] and counted.counts == {}

    def test_a_frame_that_brought_no_row_and_no_new_column(self, table):
        table.file("old", KA)

        got = table.held(schema={"k": "Int64", "a": "String", **SYSTEM}, exact=True, before=["old"],
                         model=["K", "A", "__timestamp__"], wrote=False, statistics=_NotToBeAsked())

        assert (got.still_held, got.found, got.exact) == (None, {}, True)

    def test_a_frame_that_brought_no_row_and_a_column_no_file_holds(self, table):
        """Its columns are listed, and the schema is then no longer exact:
        the next write finds out that no file holds them."""
        table.file("old", KA)

        got = table.held(schema={"k": "Int64", "a": "String", **SYSTEM}, exact=True, before=["old"],
                         model=["k", "z", "__timestamp__"], wrote=False, statistics=_NotToBeAsked())

        assert (got.still_held, got.found, got.exact, got.covers) == (None, {}, False, True)


class TestASchemaThatMayListMore:
    """It lists every column the files hold, and maybe one no file holds any
    more: a delete took a file out and left the schema as it is."""

    def test_a_write_that_carries_every_listed_column_makes_it_exact_and_asks_nothing(self, table, monkeypatch):
        """The loop of a table whose batches are deleted and written again:
        not the statistics, and not the footer of the file it wrote."""
        table.file("stays", KA), table.file("incoming", KA)
        import supertable.data_writer as data_writer

        def not_looked_at(md):
            raise AssertionError("a footer was looked at")
        monkeypatch.setattr(data_writer, "columns_of_a_footer", not_looked_at)

        got = table.held(schema={"k": "Int64", "A": "String", **SYSTEM}, exact=False, covers=True,
                         before=["stays"], model=["k", "a", "__rowid__", "__timestamp__"], new=["incoming"],
                         statistics=_NotToBeAsked())

        assert (got.still_held, got.found, got.exact, got.covers) == (None, {}, True, True)
        assert table.footers_read == []

    def test_the_same_when_files_left_in_that_write(self, table, monkeypatch):
        """An upsert that empties a file, a merge on the way: every listed
        column is in the frame, and the frame is in a file."""
        table.file("stays", KA), table.file("goes", KA), table.file("incoming", KA)
        import supertable.data_writer as data_writer
        monkeypatch.setattr(data_writer, "columns_of_a_footer", lambda md: 1 / 0)

        for exact in (True, False):
            got = table.held(schema={"k": "Int64", "a": "String", **SYSTEM}, exact=exact, covers=True,
                             before=["stays", "goes"], model=["k", "a", "__rowid__", "__timestamp__"],
                             new=["incoming"], gone=["goes"], statistics=_NotToBeAsked())
            assert (got.still_held, got.found, got.exact, got.covers) == (None, {}, True, True)

    def test_not_when_the_frame_brought_no_row(self, table):
        """Its columns are then in no file for certain: the statistics say."""
        table.file("stays", KA)
        counted = Profiler()

        got = table.held(schema={"k": "Int64", "a": "String", "b": "Float64", **SYSTEM}, exact=False, covers=True,
                         before=["stays"], model=["k", "a", "b", "__timestamp__"], wrote=False, profiler=counted)

        assert counted.counts["schema_statistics_asked"] == 1
        assert "b" not in got.still_held and got.covers and not got.exact, "b is the frame's, and in no file"

    def test_a_column_the_write_does_not_carry_is_asked_of_the_statistics(self, table):
        table.file("stays", KA), table.file("incoming", KC)
        counted = Profiler()

        got = table.held(schema={"k": "Int64", "a": "String", "b": "Float64", **SYSTEM}, exact=False, covers=True,
                         before=["stays"], model=["k", "c", "__rowid__", "__timestamp__"], new=["incoming"],
                         profiler=counted)

        assert "a" in got.still_held and "b" not in got.still_held and got.exact
        assert counted.counts["schema_statistics_asked"] == 1 and table.footers_read == []

    def test_without_statistics_it_goes_on_listing_what_it_listed(self, table):
        table.file("stays", KA), table.file("incoming", KC)

        got = table.held(schema={"k": "Int64", "a": "String", "b": "Float64", **SYSTEM}, exact=False, covers=True,
                         before=["stays"], model=["k", "c", "__rowid__", "__timestamp__"], new=["incoming"],
                         statistics=None)

        assert (got.still_held, got.found, got.exact, got.covers) == (None, {}, False, True)

    def test_while_a_file_is_not_described_it_goes_on_listing_what_it_listed(self, table):
        table.file("stays", KA), table.file("undescribed", KB), table.file("incoming", KC)

        got = table.held(schema={"k": "Int64", "a": "String", "b": "Float64", "z": "Int8", **SYSTEM},
                         exact=False, covers=True, before=["stays", "undescribed"],
                         model=["k", "c", "__rowid__", "__timestamp__"], new=["incoming"],
                         described=["stays", "incoming"])

        assert (got.still_held, got.found, got.exact, got.covers) == (None, {}, False, True)
        assert table.footers_read == [], "what an undescribed file holds is listed already"


class TestFilesLeftTheTable:

    def test_columns_that_are_in_a_file_that_was_written_are_held_without_asking(self, table):
        """A merge of files that have the table's columns: their footers say it."""
        table.file("one", KA), table.file("two", KA), table.file("merged", pl.concat([KA, KA]))

        got = table.held(schema={"k": "Int64", "a": "String", **SYSTEM}, exact=True, before=["one", "two"],
                         model=["k", "a", "__rowid__", "__timestamp__"], new=["merged"], gone=["one", "two"],
                         statistics=_NotToBeAsked())

        assert got.found == {} and got.exact
        assert got.still_held is None or got.still_held >= {"k", "a", "__rowid__", "__timestamp__"}

    def test_a_column_only_a_file_that_stays_holds_is_held(self, table):
        table.file("a1", KA), table.file("a2", KA), table.file("b", KB)
        table.file("merged", pl.concat([KA, KA])), table.file("incoming", KC)
        counted = Profiler()

        got = table.held(schema={"k": "Int64", "a": "String", "b": "Float64", **SYSTEM}, exact=True,
                         before=["a1", "a2", "b"], model=["k", "c", "__rowid__", "__timestamp__"],
                         new=["incoming", "merged"], gone=["a1", "a2"], profiler=counted)

        assert got.still_held >= {"k", "a", "b", "__rowid__", "__timestamp__"}
        assert got.found == {} and got.exact
        assert counted.counts["schema_statistics_asked"] == 1 and table.footers_read == []

    def test_a_column_whose_last_file_left_leaves(self, table):
        """The file of ``b`` had every row deleted and was taken out."""
        table.file("a", KA), table.file("b", KB), table.file("incoming", KC)
        counted = Profiler()

        got = table.held(schema={"k": "Int64", "a": "String", "b": "Float64", **SYSTEM}, exact=True,
                         before=["a", "b"], model=["k", "c", "__rowid__", "__timestamp__"],
                         new=["incoming"], gone=["b"], profiler=counted)

        assert "b" not in got.still_held and got.still_held >= {"k", "a", "__rowid__", "__timestamp__"}
        assert got.exact and counted.counts["schema_columns_left"] == 1

    def test_it_stays_when_another_file_spells_it_in_another_case(self, table):
        table.file("a", KA), table.file("b", KB), table.file("B", pl.DataFrame({"k": [5], "B": [2.5]}))
        table.file("incoming", KC)

        got = table.held(schema={"k": "Int64", "a": "String", "b": "Float64", **SYSTEM}, exact=True,
                         before=["a", "b", "B"], model=["k", "c", "__rowid__", "__timestamp__"],
                         new=["incoming"], gone=["b"])

        assert "b" in got.still_held and got.exact

    def test_nothing_leaves_while_a_file_that_stays_is_not_described(self, table):
        """It may be the one that holds the column."""
        table.file("a", KA), table.file("b", KB), table.file("undescribed", KB), table.file("incoming", KC)

        got = table.held(schema={"k": "Int64", "a": "String", "b": "Float64", **SYSTEM}, exact=True,
                         before=["a", "b", "undescribed"], model=["k", "c", "__rowid__", "__timestamp__"],
                         new=["incoming"], gone=["b"], described=["a", "incoming"])

        assert got.still_held is None and not got.exact and got.covers

    def test_nothing_leaves_without_statistics(self, table):
        table.file("a", KA), table.file("b", KB), table.file("incoming", KC)

        for statistics in (None, pl.DataFrame(), processing._empty_stats_df()):
            got = table.held(schema={"k": "Int64", "a": "String", "b": "Float64", **SYSTEM}, exact=True,
                             before=["a", "b"], model=["k", "c"], new=["incoming"], gone=["b"],
                             statistics=statistics)
            assert got.still_held is None and not got.exact and got.covers

    def test_a_system_column_is_not_asked_of_the_statistics(self, table):
        """They do not describe it, and every file the writer wrote has it."""
        table.file("a", KA), table.file("b", KB)

        got = table.held(schema={"k": "Int64", "a": "String", "b": "Float64", **SYSTEM}, exact=True,
                         before=["a", "b"], model=None, wrote=False, gone=["b"])

        assert got.still_held == {"k", "a", "__rowid__", "__timestamp__"} and got.exact

    def test_a_model_no_file_is_known_to_hold_settles_nothing(self, table):
        """A compaction's model is the columns of the files it wrote when
        their footers could be read, and the schema before, put together
        again, when none could: then it says nothing of what is held, and
        every column is asked of the statistics."""
        table.file("a", KA), table.file("b", KB), table.file("rewritten", KA)

        got = table.held(schema={"k": "Int64", "a": "String", "b": "Float64", **SYSTEM}, exact=True,
                         before=["a", "b"], model=["k", "a", "b", "__rowid__", "__timestamp__"], wrote=False,
                         new=["rewritten"], gone=["a", "b"], footers=[])

        assert "b" not in got.still_held and got.still_held >= {"k", "a", "__rowid__", "__timestamp__"}

    def test_no_file_stays(self, table):
        """Of what the schema listed, only what was written is held."""
        table.file("a", KA), table.file("b", KB), table.file("incoming", KC)

        got = table.held(schema={"k": "Int64", "a": "String", "b": "Float64", **SYSTEM}, exact=False,
                         before=["a", "b"], model=["k", "c", "__rowid__", "__timestamp__"],
                         new=["incoming"], gone=["a", "b"], statistics=_NotToBeAsked())

        assert got.still_held == {"k", "c", "__rowid__", "__timestamp__"} and got.exact

    def test_a_table_without_a_file_before(self, table):
        """The first write, and the one after a delete of everything."""
        table.file("incoming", KC)

        got = table.held(schema={"k": "Int64", "gone": "String"}, exact=False, before=[],
                         model=["k", "c", "__rowid__", "__timestamp__"], new=["incoming"],
                         statistics=_NotToBeAsked())

        assert "gone" not in got.still_held and got.found == {} and got.exact

    def test_what_a_written_file_holds_and_no_schema_lists_is_found_in_its_footer(self, table):
        """The survivors of a drained file, in a table whose schema was the
        last frame's."""
        table.file("old", pl.DataFrame({"k": [1], "s": [{"f": 1}]})), table.file("incoming", KC)
        table.file("survivors", pl.DataFrame({"k": [1], "s": [{"f": 1}]}))

        got = table.held(schema={"k": "Int64"}, exact=False, before=["old"],
                         model=["k", "c", "__rowid__", "__timestamp__"], new=["incoming", "survivors"],
                         gone=["old"], statistics=_NotToBeAsked())

        assert got.found == {"s": "Struct({'f': Int64})"} and table.footers_read == []


class TestASchemaThatIsNotKnownToBeExact:
    """A snapshot written by a library from before: its schema may be the
    last frame's."""

    def test_columns_the_files_hold_and_it_lacks_are_read_from_one_footer(self, table):
        table.file("wide", pl.DataFrame({"k": [1], "a": ["x"], "s": [{"f": 1}], "n": [1]}))
        table.file("narrow", KC), table.file("incoming", KC)
        counted = Profiler()

        got = table.held(schema={"k": "Int64", "c": "Int64", **SYSTEM}, exact=False, before=["wide", "narrow"],
                         model=["k", "c", "__rowid__", "__timestamp__"], new=["incoming"], profiler=counted)

        assert got.found == {"a": "String", "s": "Struct({'f': Int64})", "n": "Int64"}
        assert table.footers_read == ["wide"] and got.exact
        assert counted.counts["schema_columns_found"] == 3 and counted.counts["schema_footers_read"] == 1

    def test_the_smallest_file_that_has_the_column_is_the_one_read(self, table):
        table.file("large", pl.DataFrame({"k": list(range(5000)), "a": [str(i) * 20 for i in range(5000)]}))
        table.file("small", KA), table.file("incoming", KC)

        got = table.held(schema={"k": "Int64", "c": "Int64", **SYSTEM}, exact=False, before=["large", "small"],
                         model=["k", "c", *SYSTEM], new=["incoming"])

        assert got.found == {"a": "String"} and table.footers_read == ["small"]

    def test_one_file_that_has_them_all_is_read_and_no_other(self, table):
        table.file("a", KA), table.file("b", KB), table.file("ab", pl.DataFrame({"k": [9], "a": ["x"], "b": [1.5]}))
        table.file("incoming", KC)

        got = table.held(schema={"k": "Int64", "c": "Int64", **SYSTEM}, exact=False, before=["a", "b", "ab"],
                         model=["k", "c", *SYSTEM], new=["incoming"])

        assert set(got.found) == {"a", "b"} and len(table.footers_read) <= 2

    def test_a_column_only_the_schema_has_leaves_when_every_file_is_described(self, table):
        table.file("a", KA), table.file("incoming", KC)

        got = table.held(schema={"k": "Int64", "b": "Float64", **SYSTEM}, exact=False, before=["a"],
                         model=["k", "c", "__rowid__", "__timestamp__"], new=["incoming"])

        assert "b" not in got.still_held and got.found == {"a": "String"} and got.exact

    def test_a_file_that_cannot_be_read_leaves_its_column_for_a_later_write(self, table, monkeypatch):
        table.file("wide", KA), table.file("incoming", KC)
        import supertable.data_writer as data_writer
        monkeypatch.setattr(data_writer, "columns_of_a_file", lambda path, profiler=None: None)

        got = table.held(schema={"k": "Int64", "c": "Int64", **SYSTEM}, exact=False, before=["wide"],
                         model=["k", "c", *SYSTEM], new=["incoming"])

        assert got.found == {} and not got.exact and not got.covers

    def test_no_more_is_read_in_one_write_than_its_bounds(self, table, monkeypatch):
        """The first file always, others while within the bounds."""
        for number in range(6):
            table.file(f"f{number}", pl.DataFrame({"k": [number], f"c{number}": [number]}))
        table.file("incoming", KC)
        monkeypatch.setattr(DataWriter, "_SCHEMA_FOOTERS_MAX_FILES", 3)

        got = table.held(schema={"k": "Int64", "c": "Int64", **SYSTEM}, exact=False,
                         before=[f"f{n}" for n in range(6)], model=["k", "c", *SYSTEM], new=["incoming"])

        assert len(table.footers_read) == 3 and len(got.found) == 3 and not got.exact and not got.covers

        table.footers_read.clear()
        monkeypatch.setattr(DataWriter, "_SCHEMA_FOOTERS_MAX_BYTES", 0)
        got = table.held(schema={"k": "Int64", "c": "Int64", **SYSTEM}, exact=False,
                         before=[f"f{n}" for n in range(6)], model=["k", "c", *SYSTEM], new=["incoming"])
        assert len(table.footers_read) == 1 and len(got.found) == 1 and not got.exact

    def test_a_column_named_like_a_field_of_a_struct_another_file_holds(self, table):
        """The statistics record both under the name ``s.f``.  The file read
        for the column is one that has the column, not one that has the
        struct (whose footer would not show it)."""
        table.file("struct", pl.DataFrame({"k": [1], "s": [{"f": 1}]}))
        table.file("dotted", pl.DataFrame({"k": list(range(400)), "s.f": list(range(400))}))
        table.file("incoming", KC)
        assert table.files["struct"]["file_size"] < table.files["dotted"]["file_size"]

        got = table.held(schema={"k": "Int64", "c": "Int64", "s": "Struct({'f': Int64})", **SYSTEM}, exact=False,
                         before=["struct", "dotted"], model=["k", "c", *SYSTEM], new=["incoming"])

        assert got.found == {"s.f": "Int64"} and table.footers_read == ["dotted"] and got.exact

    def test_a_system_column_the_schema_lacks_is_taken_from_one_footer(self, table):
        """The statistics do not describe the two system columns.  A schema
        that was the frame of a write without rows (as a library from before
        left it) lacks the row id that every file has."""
        table.file("small", KA), table.file("large", pl.DataFrame({"k": list(range(500)), "a": ["x"] * 500}))

        got = table.held(schema={"k": "Int64", "a": "String", "__timestamp__": SYSTEM["__timestamp__"]},
                         exact=False, before=["small", "large"], model=["k", "a", "__timestamp__"], wrote=False)

        assert got.found == {"__rowid__": "Int64"} and table.footers_read == ["small"]
        assert got.covers and got.exact

    def test_no_footer_is_read_for_a_system_column_where_the_schema_is_known(self, table):
        """A table from before row ids: its schema lists what its files
        hold, and that is not a row id.  It is not looked for in a footer at
        every write that asks the statistics."""
        table.file("a", KA), table.file("b", KB)

        got = table.held(schema={"k": "Int64", "a": "String", "b": "Float64"}, exact=False, covers=True,
                         before=["a", "b"], model=None, wrote=False, gone=["b"])

        assert got.still_held == {"k", "a"} and got.found == {} and table.footers_read == []
        assert got.covers and got.exact

    def test_no_footer_is_read_for_system_columns_the_schema_lists(self, table):
        table.file("a", KA), table.file("incoming", KC)

        got = table.held(schema={"k": "Int64", "a": "String", **SYSTEM}, exact=False, before=["a"],
                         model=["k", "c", *SYSTEM], new=["incoming"])

        assert got.found == {} and table.footers_read == [] and got.exact

    def test_rows_from_before_the_exact_type_name_a_nested_column_by_its_leaves(self, table):
        """Which column ``s.f`` belongs to is in the footer."""
        table.file("old", pl.DataFrame({"k": [1], "s": [{"f": 1}], "x.y": [2]})), table.file("incoming", KC)
        stats = _before_the_exact_type(table.statistics("old", "incoming"))

        got = table.held(schema={"k": "Int64", "c": "Int64", **SYSTEM}, exact=False, before=["old"],
                         model=["k", "c", *SYSTEM], new=["incoming"], statistics=stats)

        assert got.found == {"s": "Struct({'f': Int64})", "x.y": "Int64"} and got.exact
        assert table.footers_read == ["old"]

    def test_such_rows_do_not_say_that_a_column_is_gone(self, table):
        table.file("old", pl.DataFrame({"k": [1], "s": [{"f": 1}], "x.y": [2]})), table.file("incoming", KC)
        stats = _before_the_exact_type(table.statistics("old", "incoming"))

        got = table.held(schema={"k": "Int64", "s": "Struct({'f': Int64})", "x.y": "Int64", "x": "Int8", **SYSTEM},
                         exact=False, before=["old"], model=["k", "c", *SYSTEM], new=["incoming"], statistics=stats)

        assert got.still_held >= {"k", "s", "x.y", "x"}, "x.y may lie inside a column x"
        assert got.found == {} and table.footers_read == []

    def test_when_the_files_are_not_all_described_the_schema_keeps_what_it_has(self, table):
        table.file("described", KA), table.file("undescribed", KB), table.file("incoming", KC)

        got = table.held(schema={"k": "Int64", "c": "Int64", "listed": "Int8", **SYSTEM}, exact=False,
                         before=["described", "undescribed"], model=["k", "c", *SYSTEM], new=["incoming"],
                         described=["described", "incoming"])

        assert got.still_held is None and got.found == {"a": "String"}
        assert not got.exact and not got.covers, "the file that is not described may hold more"


def test_whatever_goes_wrong_the_schema_keeps_its_columns():
    """The write goes on: a column is never lost to a failure here."""
    class Broken:
        def __bool__(self):
            return True

        def __iter__(self):
            raise RuntimeError("the list of files cannot be walked")

    got = _writer()._columns_the_files_hold(
        previous_schema={"k": "Int64", "old": "String"}, previous_covers=False, previous_exact=False,
        previous_resources=Broken(), model_columns=["k"], wrote_model=True, new_resources=[],
        sunset_files=set(), stats_after=None)

    assert (got.still_held, got.found, got.exact, got.covers) == (None, {}, False, False)
    assert _schema_of_the_files({"k": "Int64", "old": "String"}, {"k": "Int64"}, got) == {"k": "Int64", "old": "String"}

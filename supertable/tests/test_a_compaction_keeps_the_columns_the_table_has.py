"""
A compaction does not take a column out of the table's schema.

A snapshot's ``schema`` is what a query's columns are checked against: one the
schema does not list is refused ("Missing required column(s)").  A compaction
recorded the schema of the files it had rewritten, and only that.  The files
it left alone are still the table's, so a column that only they hold was gone
from the schema, and a query naming it failed until a write carried the
column again, while ``SELECT *`` went on returning it.

``SimpleTable.update(..., keep_columns=True)``, which a compaction now asks
for, records the model's columns and, after them, the columns the previous
schema has and the model lacks, as they were written there.  A write does not
ask for it: what a write records is its own frame's schema.
"""
from __future__ import annotations

import datetime as dt
import os
from decimal import Decimal
from unittest.mock import MagicMock

import polars as pl
import pytest

os.environ.setdefault("SUPERTABLE_ORGANIZATION", "test_org")
os.environ.setdefault("SUPERTABLE_SUPERUSER_TOKEN", "test_token")

from supertable.simple_table import SimpleTable, _with_the_columns_it_had  # noqa: E402
from supertable.utils.helper import collect_schema  # noqa: E402


# ---------------------------------------------------------------------------
# The two schemas put together
# ---------------------------------------------------------------------------

class TestTheColumnsItHad:

    def test_a_column_only_the_previous_schema_has_is_kept(self):
        got = _with_the_columns_it_had({"k": "Int64", "val": "String", "extra": "Int64"},
                                       {"k": "Int64", "val": "String"})
        assert got == {"k": "Int64", "val": "String", "extra": "Int64"}

    def test_after_the_new_schemas_own_columns_in_the_order_it_had_them(self):
        got = _with_the_columns_it_had({"b": "Int64", "x": "String", "a": "Int64", "y": "Float64"},
                                       {"a": "Int64", "b": "Int64", "new": "Boolean"})
        assert list(got) == ["a", "b", "new", "x", "y"]

    def test_a_column_both_have_is_as_the_new_schema_has_it(self):
        got = _with_the_columns_it_had({"n": "Int32", "extra": "String"}, {"n": "Int64"})
        assert got == {"n": "Int64", "extra": "String"}

    def test_what_is_kept_is_kept_as_it_was_written(self):
        """Not put together again from the type's name."""
        previous = {"k": "Int64",
                    "at": "Datetime(time_unit='us', time_zone='UTC')",
                    "amount": "Decimal(precision=12, scale=2)",
                    "tags": "List(String)"}
        got = _with_the_columns_it_had(previous, {"k": "Int64"})
        assert got == previous and got is not previous

    def test_a_schema_that_lacks_nothing_comes_back_itself(self):
        new = {"k": "Int64", "val": "String", "more": "Int64"}
        assert _with_the_columns_it_had({"k": "Int64", "val": "String"}, new) is new

    @pytest.mark.parametrize("previous", [None, [], {}, "not a schema", 7])
    def test_a_table_without_a_schema_yet(self, previous):
        new = {"k": "Int64"}
        assert _with_the_columns_it_had(previous, new) is new

    def test_a_previous_schema_as_older_snapshots_hold_it(self):
        """A list of fields: the name and the type of one the new schema lacks are kept."""
        previous = [{"name": "k", "type": "long", "nullable": True, "metadata": {}},
                    {"name": "extra", "type": "string", "nullable": True, "metadata": {}},
                    {"name": "extra", "type": "double"},              # named twice: the first stands
                    {"type": "string"}, "not a field", {"name": None, "type": "long"}]
        got = _with_the_columns_it_had(previous, {"k": "Int64", "val": "String"})
        assert got == {"k": "Int64", "val": "String", "extra": "string"}

    @pytest.mark.parametrize("new", [None, {}, [], [{"name": "k", "type": "long"}]])
    def test_a_new_schema_that_is_not_a_dict_of_columns_is_left_as_it_is(self, new):
        assert _with_the_columns_it_had({"k": "Int64", "extra": "Int64"}, new) is new


# ---------------------------------------------------------------------------
# What the snapshot update records
# ---------------------------------------------------------------------------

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


def snapshot_of(frame: pl.DataFrame) -> dict:
    return {"simple_name": "facts", "snapshot_version": 4, "resources": [{"file": "left-alone.parquet"}],
            "schema": collect_schema(frame), "schemaString": "as it was"}


WIDE = pl.DataFrame({
    "k": pl.Series([1], dtype=pl.Int64),
    "val": ["a"],
    "at": pl.Series([dt.datetime(2026, 1, 2, tzinfo=dt.timezone.utc)], dtype=pl.Datetime("us", "UTC")),
    "amount": pl.Series([Decimal("1.25")], dtype=pl.Decimal(12, 2)),
})
REWRITTEN = pl.DataFrame({"k": pl.Series([1], dtype=pl.Int64), "val": ["a"]})


class TestWhatIsRecorded:

    def update(self, model, previous, **more):
        snapshot, _ = a_table().update([{"file": "new.parquet"}], set(), model, last_snapshot=previous,
                                       last_snapshot_path="org/sup/tables/facts/snapshots/old.json", **more)
        return snapshot

    def test_a_compaction_keeps_the_columns_of_the_files_it_left_alone(self):
        before = snapshot_of(WIDE)
        was = dict(before["schema"])
        after = self.update(REWRITTEN, before, keep_columns=True)
        assert after["schema"] == was                        # every column, typed as it was
        assert after["schema"]["at"] == "Datetime(time_unit='us', time_zone='UTC')"
        assert after["schema"]["amount"] == "Decimal(precision=12, scale=2)"

    def test_the_text_for_the_mirrors_holds_them_too(self):
        import json
        after = self.update(REWRITTEN, snapshot_of(WIDE), keep_columns=True)
        assert json.loads(after["schemaString"]) == {"type": "struct", "fields": after["schema"]}

    def test_a_compaction_adds_the_columns_its_files_have_and_the_schema_lacked(self):
        """As it did: a merge of files, some of which have a column the last write did not carry."""
        after = self.update(WIDE, snapshot_of(REWRITTEN), keep_columns=True)
        assert after["schema"] == collect_schema(WIDE)

    def test_a_columns_type_is_the_rewritten_files(self):
        narrow = pl.DataFrame({"k": pl.Series([1], dtype=pl.Int32), "extra": ["x"]})
        widened = pl.DataFrame({"k": pl.Series([1], dtype=pl.Int64)})
        after = self.update(widened, snapshot_of(narrow), keep_columns=True)
        assert after["schema"] == {"k": "Int64", "extra": "String"}

    def test_a_write_records_its_own_frames_schema(self):
        """Unasked, the update is the one it was: the model's schema and nothing else."""
        after = self.update(REWRITTEN, snapshot_of(WIDE))
        assert after["schema"] == collect_schema(REWRITTEN)
        after = self.update(REWRITTEN, snapshot_of(WIDE), keep_columns=False)
        assert after["schema"] == collect_schema(REWRITTEN)

    def test_without_a_model_the_schema_is_not_touched_either_way(self):
        for keep in (False, True):
            before = snapshot_of(WIDE)
            was, text = dict(before["schema"]), before["schemaString"]
            after = self.update(None, before, keep_columns=keep)
            assert after["schema"] == was and after["schemaString"] == text

    def test_a_first_snapshot_has_no_columns_to_keep(self):
        before = {"simple_name": "facts", "snapshot_version": 0, "resources": [], "schema": []}
        after = self.update(REWRITTEN, before, keep_columns=True)
        assert after["schema"] == collect_schema(REWRITTEN)

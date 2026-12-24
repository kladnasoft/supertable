"""
The recorded order of a textual version column is the order of the versions
the table holds, and ends with them.

It outlived the column: a table that had kept its state as plain text, was
emptied and was loaded again with the state as an Enum compared the declared
states as text.  "done" over "paid" was dropped as stale and an older state
replaced a newer one, without an error.  Another Enum order was refused, for
versions no file had any more.
"""
from __future__ import annotations

import uuid

import polars as pl
import pytest

import supertable.processing as processing
from supertable.data_writer import DataWriter
from supertable.simple_table import SimpleTable
from supertable.super_table import SuperTable

ORG = "kladna-soft"
ROLE = "superadmin"
T = "tickets"
STATES = ["new", "paid", "done"]              # as text: done < new < paid
ENUM = pl.Enum(STATES)


class Lake:
    def __init__(self):
        sup = f"order_{uuid.uuid4().hex[:10]}"
        self.super_table = SuperTable(sup, ORG)
        self.writer = DataWriter(super_name=sup, organization=ORG)

    def write(self, frame, keys=("id",), **options):
        return tuple(self.writer.write(role_name=ROLE, simple_name=T, data=pl.DataFrame(frame),
                                       overwrite_columns=list(keys), **options))[2:]

    def state(self, id_, state, dtype, **options):
        return self.write({"id": [id_], "state": pl.Series([state], dtype=dtype)}, **options)

    def delete(self, *ids):
        return self.write({"id": list(ids)}, delete_only=True)

    def snapshot(self) -> dict:
        return SimpleTable(self.super_table, T).get_simple_table_snapshot()[0]

    def takes(self, dtype=ENUM) -> list:
        """Whether each later state takes the place of the one before it."""
        return [self.state(1, state, dtype, newer_than="state")[0] for state in STATES + ["paid"]]


@pytest.fixture
def lake(hermetic_fakeredis):
    processing._STATS_CACHE.clear()
    yield Lake()
    processing._STATS_CACHE.clear()


def _emptied(lake, dtype):
    lake.state(9, "paid", dtype, newer_than="state")
    lake.delete(9)
    assert lake.snapshot()["resources"] == []


def _gone(lake, dtype):
    """Other rows are left, in files without the column."""
    lake.state(9, "paid", dtype, newer_than="state")
    lake.write({"id": [8]})
    lake.delete(9)
    assert len(lake.snapshot()["resources"]) == 1


def _gone_long_ago(lake, dtype):
    _gone(lake, dtype)
    lake.write({"id": [7]})
    lake.writer.compact(role_name=ROLE, simple_name=T)


@pytest.mark.parametrize("before", [_emptied, _gone, _gone_long_ago])
@pytest.mark.parametrize("recorded", [pl.String, pl.Enum(["done", "paid", "new"])], ids=["text", "another Enum"])
def test_a_new_declaration_is_the_order_when_no_file_has_the_column(lake, before, recorded):
    before(lake, recorded)
    assert lake.takes() == [1, 1, 1, 0]
    assert lake.snapshot()["version_orders"]["state"] == STATES


@pytest.mark.parametrize("before", [_emptied, _gone])
def test_a_plain_append_declares_it_too(lake, before):
    before(lake, pl.String)
    lake.state(5, "new", ENUM, keys=())
    assert lake.takes() == [1, 1, 1, 0]


@pytest.mark.parametrize("before", [_emptied, _gone, _gone_long_ago])
def test_plain_text_declares_none_and_keeps_the_recorded_one(lake, before):
    before(lake, ENUM)
    assert lake.takes(pl.String) == [1, 1, 1, 0]


def test_an_enum_with_a_part_of_the_order_does_not_shorten_it(lake):
    _emptied(lake, ENUM)
    assert lake.state(1, "paid", pl.Enum(["new", "paid"]), newer_than="state") == (1, 0)
    assert lake.state(1, "done", pl.String, newer_than="state") == (1, 1)


def test_the_order_stays_while_a_row_has_it(lake):
    lake.state(9, "paid", pl.String, newer_than="state")
    lake.write({"id": [8]})
    assert lake.takes() == [1, 1, 0, 0]
    assert lake.snapshot()["version_orders"]["state"] == "lexical"


def test_the_order_stays_where_the_statistics_cannot_tell(lake, monkeypatch):
    _gone(lake, pl.String)
    newest = SimpleTable.get_simple_table_snapshot

    def without_statistics(self):
        snapshot, path = newest(self)
        return dict(snapshot, stats_file=None), path

    monkeypatch.setattr(SimpleTable, "get_simple_table_snapshot", without_statistics)
    lake.state(1, "new", ENUM, newer_than="state")
    assert lake.snapshot()["version_orders"]["state"] == "lexical"

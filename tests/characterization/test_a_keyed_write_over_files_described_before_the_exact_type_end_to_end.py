"""
A keyed write the join refuses is refused wherever its keys lie, over a table
whose statistics an earlier release wrote, through the public writer.

``supertable/tests/test_a_file_described_before_the_exact_type_meets_the_join.py``
says what was wrong: a file described before the statistics recorded a
column's exact type was ruled out of a keyed write by its bounds before the
join could refuse the write, so an upsert of a key with a zone, to a table of
keys without one, was refused when the key lay inside a file's bounds and went
through when it lay outside them, and the key column was of two kinds from
then on.  An upsert of a truth value to a table of whole numbers went through
either way.

The table "described before" is written here by the real writer with the
exact type left out of what it records, as the 3.5.9 release recorded it.
"""
from __future__ import annotations

import contextlib
import datetime as dt
import uuid

import polars as pl
import pytest

import supertable.processing as processing
from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.simple_table import SimpleTable
from supertable.super_table import SuperTable
from tests.characterization.raw_files_oracle import ORG

# The tables here hold files of several types, which a writer that compares
# types no longer makes.
pytestmark = pytest.mark.usefixtures("every_frame_is_taken_as_it_is")

ROLE = "superadmin"
T = "facts"
NAIVE = [dt.datetime(2024, 1, 2), dt.datetime(2024, 1, 3), dt.datetime(2024, 1, 4)]
INSIDE, OUTSIDE = dt.datetime(2024, 1, 3), dt.datetime(2030, 1, 1)


def forget():
    for kept in (processing._KINDS_TOLD_BY_THE_SCAN, processing._KINDS_TO_RECORD, processing._KINDS_TO_LEARN,
                 processing._STATS_CACHE):
        kept.clear()


class Lake:
    def __init__(self, monkeypatch):
        self.sup = f"before_{uuid.uuid4().hex[:10]}"
        self.super_table = SuperTable(self.sup, ORG)
        self.writer = DataWriter(super_name=self.sup, organization=ORG)
        self.monkeypatch = monkeypatch
        self.writer.configure_table(role_name=ROLE, simple_name=T, max_memory_chunk_size=1024)   # nothing is merged

    def write(self, frame, keys=()):
        return tuple(self.writer.write(role_name=ROLE, simple_name=T, data=frame, overwrite_columns=list(keys)))

    @contextlib.contextmanager
    def as_described_before(self):
        with self.monkeypatch.context() as patch:
            patch.setattr(processing, "_exact_types", lambda md: [None] * int(md.num_columns))
            yield

    def rows(self) -> list:
        frame, status, message = DataReader(
            super_name=self.sup, organization=ORG,
            query=f"SELECT CAST(k AS VARCHAR) AS k, v FROM {T} ORDER BY v",
        ).execute(role_name=ROLE, engine=engine.DUCKDB, fullscan=True)
        assert str(status).endswith("OK"), message
        return frame.rows()

    def exact_types_of(self, column="k") -> list:
        forget()
        snapshot = SimpleTable(self.super_table, T).get_simple_table_snapshot()[0]
        stats = processing.load_stats(snapshot["stats_file"], allow_cache=False)
        return sorted(str(kind) for kind in stats.filter(pl.col("column_name") == column)["exact_type"].to_list())


@pytest.fixture
def lake(monkeypatch):
    forget()
    yield Lake(monkeypatch)
    forget()


def stamps(*values, zone=None) -> pl.Series:
    return pl.Series("k", list(values), dtype=pl.Datetime("us")).dt.replace_time_zone(zone)


@pytest.fixture
def without_a_zone(lake):
    with lake.as_described_before():
        lake.write(pl.DataFrame({"k": stamps(*NAIVE), "v": ["a", "b", "c"]}))
    assert lake.exact_types_of() == ["None"]
    return lake


WAS = [("2024-01-02 00:00:00", "a"), ("2024-01-03 00:00:00", "b"), ("2024-01-04 00:00:00", "c")]


@pytest.mark.parametrize("where", [INSIDE, OUTSIDE], ids=["inside the bounds", "outside them"])
def test_a_key_with_a_zone_is_refused_wherever_it_lies(without_a_zone, where):
    lake = without_a_zone

    with pytest.raises(ValueError, match="cannot be matched as a key"):
        lake.write(pl.DataFrame({"k": stamps(where, zone="UTC"), "v": ["new"]}), keys=["k"])   # outside: (.., 1, 0)

    assert lake.rows() == WAS, "every key read as one with a zone, and the new row beside them"


@pytest.mark.parametrize("value", [True, False])
def test_a_truth_value_sent_to_whole_numbers_is_refused(lake, value):
    with lake.as_described_before():
        lake.write(pl.DataFrame({"k": [5, 6, 7], "v": ["a", "b", "c"]}))

    with pytest.raises(ValueError, match="cannot be matched as a key"):
        lake.write(pl.DataFrame({"k": [value], "v": ["new"]}), keys=["k"])                      # went through

    assert lake.rows() == [("5", "a"), ("6", "b"), ("7", "c")]


def test_a_key_of_the_tables_own_kind_is_written_and_the_file_is_read_for_it_once(without_a_zone, monkeypatch):
    lake = without_a_zone
    read = []
    real = processing._read_parquet_safe

    def spy(path, *args, **kwargs):
        read.append(path)
        return real(path, *args, **kwargs)
    monkeypatch.setattr(processing, "_read_parquet_safe", spy)

    assert lake.write(pl.DataFrame({"k": stamps(OUTSIDE), "v": ["new"]}), keys=["k"])[2:] == (1, 0)
    first = [path for path in read if path.endswith("_data.parquet")]
    assert len(first) == 1, "a timestamp: with a zone or without is not said, so the file met the join"
    # what the read told is in the statistics now, beside the new file's own
    assert lake.exact_types_of() == ["INT64 TIMESTAMP(microseconds,local)"] * 2

    read.clear()
    assert lake.write(pl.DataFrame({"k": stamps(dt.datetime(2031, 1, 1)), "v": ["newer"]}), keys=["k"])[2:] == (1, 0)
    assert [path for path in read if path.endswith("_data.parquet")] == [], "ruled out by their bounds"
    assert lake.write(pl.DataFrame({"k": stamps(INSIDE), "v": ["b2"]}), keys=["k"])[2:] == (1, 1)
    assert [v for _k, v in lake.rows()] == ["a", "b2", "c", "new", "newer"]


def test_whole_number_keys_are_ruled_out_by_their_bounds_as_before(lake, monkeypatch):
    with lake.as_described_before():
        lake.write(pl.DataFrame({"k": [5, 6, 7], "v": ["a", "b", "c"]}))
    read = []
    real = processing._read_parquet_safe

    def spy(path, *args, **kwargs):
        read.append(path)
        return real(path, *args, **kwargs)
    monkeypatch.setattr(processing, "_read_parquet_safe", spy)

    assert lake.write(pl.DataFrame({"k": [99], "v": ["new"]}), keys=["k"])[2:] == (1, 0)
    assert [path for path in read if path.endswith("_data.parquet")] == []
    assert lake.write(pl.DataFrame({"k": [6], "v": ["b2"]}), keys=["k"])[2:] == (1, 1)
    assert lake.rows() == [("5", "a"), ("6", "b2"), ("7", "c"), ("99", "new")]

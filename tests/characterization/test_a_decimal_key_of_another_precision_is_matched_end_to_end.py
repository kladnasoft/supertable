"""
A DECIMAL key of the table's scale and another precision is matched by its
value, through the public writer, in every way a keyed write finds its rows.

polars types a column of Python Decimals as ``Decimal(38, s)``; a database or
an Arrow schema types it as declared (``decimal(10, 2)``).  A table written
from the one could not be written by key from the other: the join refused the
two precisions as two types, and every upsert, delete by key and write with
``newer_than`` failed with a ``SchemaError``, whether or not one of its keys
was in the table.  A read compares the same values as equal.

``supertable/tests/test_a_decimal_key_of_another_precision_is_matched.py``
holds the parts.  Each test here runs with the join and with the scan
(``SUPERTABLE_DUCKDB_WRITE_PROBE``), with the statistics and the key values
of small files ruling files out and with nothing ruled out, and expects one
outcome.
"""
from __future__ import annotations

import dataclasses
import importlib
import uuid
from decimal import Decimal

import polars as pl
import pytest

import supertable.processing as processing
from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.super_table import SuperTable

# The tables here hold files of several types, which a writer that compares
# types no longer makes.
pytestmark = pytest.mark.usefixtures("every_frame_is_taken_as_it_is")

data_writer = importlib.import_module("supertable.data_writer")

ORG = "kladna-soft"
ROLE = "superadmin"
T = "prices"


def dec(name: str, values, precision: int, scale: int = 2) -> pl.Series:
    return pl.Series(name, [None if v is None else Decimal(v) for v in values], dtype=pl.Decimal(precision, scale))


class Lake:
    def __init__(self):
        self.sup = f"dkp_{uuid.uuid4().hex[:10]}"
        SuperTable(self.sup, ORG)
        self.writer = DataWriter(super_name=self.sup, organization=ORG)
        self.writer.configure_table(role_name=ROLE, simple_name=T, max_memory_chunk_size=1024)   # nothing is merged

    def write(self, frame, keys=(), **options):
        """What ``write`` returns: (columns, rows, inserted, deleted)."""
        return tuple(self.writer.write(role_name=ROLE, simple_name=T, data=frame,
                                       overwrite_columns=list(keys), **options))

    def read(self, sql: str) -> list:
        frame, status, message = DataReader(super_name=self.sup, organization=ORG, query=sql).execute(
            role_name=ROLE, engine=engine.DUCKDB)
        assert str(status).endswith("OK"), message
        return frame.rows()

    def rows(self) -> list:
        return sorted(self.read(f"SELECT k, v FROM {T}"), key=lambda row: (row[0] is None, row))


def forget():
    processing._STATS_CACHE.clear()
    processing._TOMBSTONE_CACHE.clear()
    processing._FILE_KEY_VALUES.clear()


@pytest.fixture(params=["the join", "the join, nothing ruled out", "the scan", "the scan, nothing ruled out"])
def lake(request, monkeypatch):
    if "scan" in request.param:
        monkeypatch.setattr(processing, "settings", dataclasses.replace(
            processing.settings, SUPERTABLE_DUCKDB_WRITE_PROBE=True))
    if "nothing ruled out" in request.param:
        monkeypatch.setattr(data_writer, "prune_overlapping_files_by_stats", lambda files, *a, **k: files)
        monkeypatch.setattr(processing, "drop_files_without_incoming_keys", lambda files, *a, **k: files)
    forget()
    yield Lake()
    forget()


PRECISIONS = [(38, 10), (10, 38), (18, 38), (38, 18)]
STORED = [("1.10", "a"), ("2.20", "b"), ("3.30", "c")]


def _filled(lake, precision: int, rows=STORED):
    lake.write(pl.DataFrame([dec("k", [k for k, _v in rows], precision), pl.Series("v", [v for _k, v in rows])]),
               keys=["k"])


@pytest.mark.parametrize("stored, sent", PRECISIONS, ids=str)
def test_an_upsert_replaces_the_row_of_its_key(lake, stored, sent):
    _filled(lake, stored)

    done = lake.write(pl.DataFrame([dec("k", ["2.20", "9.90"], sent), pl.Series("v", ["B", "new"])]), keys=["k"])

    assert done == (2, 2, 2, 1)
    assert lake.rows() == [(Decimal("1.10"), "a"), (Decimal("2.20"), "B"), (Decimal("3.30"), "c"),
                           (Decimal("9.90"), "new")]


@pytest.mark.parametrize("stored, sent", PRECISIONS, ids=str)
def test_an_upsert_of_keys_the_table_does_not_hold_is_carried_out(lake, stored, sent):
    """It was refused as well: the join met the file whatever the keys were."""
    _filled(lake, stored)

    assert lake.write(pl.DataFrame([dec("k", ["7.70"], sent), pl.Series("v", ["x"])]), keys=["k"]) == (2, 1, 1, 0)
    assert len(lake.rows()) == 4


@pytest.mark.parametrize("stored, sent", PRECISIONS, ids=str)
def test_a_delete_takes_out_the_rows_of_its_keys(lake, stored, sent):
    _filled(lake, stored, STORED + [(None, "n")])

    done = lake.write(pl.DataFrame([dec("k", ["1.10", None, "8.80"], sent)]), keys=["k"], delete_only=True)

    assert done == (1, 0, 0, 2)
    assert lake.rows() == [(Decimal("2.20"), "b"), (Decimal("3.30"), "c")]


@pytest.mark.parametrize("stored, sent", PRECISIONS, ids=str)
def test_newer_than_lets_in_only_what_is_newer(lake, stored, sent):
    lake.write(pl.DataFrame([dec("k", ["1.10", "2.20"], stored), pl.Series("v", ["a", "b"]), pl.Series("rev", [5, 5])]),
               keys=["k"])

    done = lake.write(pl.DataFrame([dec("k", ["1.10", "2.20"], sent), pl.Series("v", ["stale", "newer"]),
                                    pl.Series("rev", [5, 6])]), keys=["k"], newer_than="rev")

    assert done == (3, 1, 1, 1)
    assert lake.rows() == [(Decimal("1.10"), "a"), (Decimal("2.20"), "newer")]


def test_a_value_only_the_wider_precision_holds_is_written_beside_the_narrower_files(lake):
    _filled(lake, 10)

    done = lake.write(pl.DataFrame([dec("k", ["123456789012345678.90", "1.10"], 38), pl.Series("v", ["wide", "A"])]),
                      keys=["k"])

    assert done == (2, 2, 2, 1)
    assert lake.rows() == [(Decimal("1.10"), "A"), (Decimal("2.20"), "b"), (Decimal("3.30"), "c"),
                           (Decimal("123456789012345678.90"), "wide")]


def test_a_composite_key_of_a_whole_number_and_a_decimal(lake):
    lake.write(pl.DataFrame([pl.Series("i", [1, 1, 2]), dec("k", ["1.10", "2.20", "1.10"], 38),
                             pl.Series("v", ["a", "b", "c"])]), keys=["i", "k"])

    done = lake.write(pl.DataFrame([pl.Series("i", [1]), dec("k", ["2.20"], 18), pl.Series("v", ["B"])]),
                      keys=["i", "k"])

    assert done == (3, 1, 1, 1)
    assert sorted(lake.read(f"SELECT i, k, v FROM {T}")) == [
        (1, Decimal("1.10"), "a"), (1, Decimal("2.20"), "B"), (2, Decimal("1.10"), "c")]


def test_two_scales_stay_refused_and_leave_the_table_as_it_was(lake):
    _filled(lake, 38)

    with pytest.raises(ValueError, match="cannot be matched as a key"):
        lake.write(pl.DataFrame([dec("k", ["2.20"], 38, 4), pl.Series("v", ["B"])]), keys=["k"])

    assert lake.rows() == [(Decimal("1.10"), "a"), (Decimal("2.20"), "b"), (Decimal("3.30"), "c")]

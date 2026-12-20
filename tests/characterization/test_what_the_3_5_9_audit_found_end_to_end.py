"""
What an audit of 3.5.9 found, through the public writer and reader.

Each test here is one of the audit's reproductions, as the table that showed it
and the result that was wrong.  The mechanisms have tests of their own beside
the code (named in each docstring); these are the reader's and the writer's
answers, which is what was wrong.
"""
from __future__ import annotations

import datetime as dt
import uuid
from decimal import Decimal

import polars as pl
import pyarrow.parquet as pq
import pytest

import supertable.processing as processing
from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.errors import RowsWithoutRowIdError
from supertable.simple_table import SimpleTable
from supertable.super_table import SuperTable

ORG = "kladna-soft"
ROLE = "superadmin"


class Lake:
    def __init__(self):
        self.sup = f"audit_{uuid.uuid4().hex[:10]}"
        self.super_table = SuperTable(self.sup, ORG)
        self.writer = DataWriter(super_name=self.sup, organization=ORG)

    def write(self, table, frame, keys=(), **options):
        if not isinstance(frame, pl.DataFrame):
            frame = pl.DataFrame(frame)
        return self.writer.write(role_name=ROLE, simple_name=table, data=frame,
                                 overwrite_columns=list(keys), **options)

    def delete(self, table, **keys):
        return self.write(table, {k: [v] for k, v in keys.items()}, list(keys), delete_only=True)[2:]

    def delete_all(self, table):
        return self.write(table, {"k": [0]}, delete_only=True)[2:]

    def snapshot(self, table):
        return SimpleTable(self.super_table, table).get_simple_table_snapshot()[0]

    def files(self, table):
        return [r["file"] for r in self.snapshot(table)["resources"]]

    def read(self, sql, fullscan=False):
        frame, status, message = DataReader(super_name=self.sup, organization=ORG, query=sql).execute(
            role_name=ROLE, engine=engine.DUCKDB, fullscan=fullscan)
        assert str(status).endswith("OK"), message
        return frame

    def both_ways(self, sql):
        pruned, full = self.read(sql), self.read(sql, fullscan=True)
        assert pruned.columns == full.columns, sql
        assert [str(t) for t in pruned.dtypes] == [str(t) for t in full.dtypes], sql
        assert sorted(pruned.rows(), key=repr) == sorted(full.rows(), key=repr), sql
        return pruned


@pytest.fixture
def lake(hermetic_fakeredis):
    processing.reset_session_timezone()
    processing.set_session_timezone("UTC")       # so a bound off by less than hours shows
    yield Lake()
    processing.reset_session_timezone()


# ---------------------------------------------------------------------------
# Reads that came back short (F3, F6, F10)
# ---------------------------------------------------------------------------

def test_a_bigint_compared_with_a_double_literal(lake):
    """``test_read_pruning_compares_as_the_engine_does.py``"""
    big = 2 ** 53
    lake.write("numeric", {"k": [big + 1], "tag": ["rounded"]})
    lake.write("numeric", {"k": [big], "tag": ["exact"]})

    frame = lake.both_ways(f"SELECT tag FROM numeric WHERE k = {big}e0 ORDER BY tag")

    assert frame.rows() == [("exact",), ("rounded",)]


def test_a_bound_under_a_cast(lake):
    lake.write("casted", {"k": [1]})
    lake.write("casted", {"k": [2]})

    frame = lake.both_ways("SELECT k FROM casted WHERE k >= CAST(1.1 AS INTEGER) ORDER BY k")

    assert frame.rows() == [(1,), (2,)]


def test_a_float_column_compared_with_a_tenth(lake):
    lake.write("floats", pl.DataFrame({"f": pl.Series([0.1], dtype=pl.Float32), "tag": ["tenth"]}))
    lake.write("floats", pl.DataFrame({"f": pl.Series([0.7], dtype=pl.Float32), "tag": ["other"]}))

    frame = lake.both_ways("SELECT tag FROM floats WHERE f = 0.1")

    assert frame.rows() == [("tenth",)]


def test_a_star_after_the_table_s_columns_changed(lake):
    """``test_pruned_files_show_the_columns_of_all.py``"""
    lake.write("evolved", {"k": [1], "retired": ["old"]})
    lake.write("evolved", {"k": [2], "added": ["new"]})

    frame = lake.both_ways("SELECT * FROM evolved WHERE k = 2")

    assert frame.columns == ["k", "retired", "added"]
    assert frame.rows() == [(2, None, "new")]
    assert lake.both_ways("SELECT k, added FROM evolved WHERE k = 1").rows() == [(1, None)]


def test_a_nanosecond_past_the_bound(lake):
    """``test_statistics_bound_what_they_describe.py``: the file's last row was
    at five seconds and 999 nanoseconds, its recorded end at five seconds."""
    base = 1_704_067_200_000_000_000
    for key, nanos in ((1, base + 999), (2, base - 1), (3, base + 5_000_000_999)):
        lake.write("nanos", pl.DataFrame({"k": [key], "t": pl.Series([nanos], dtype=pl.Datetime("ns"))}))
    lake.read("SELECT k FROM nanos")             # the engine has said which zone it reads in

    for where in ("t > TIMESTAMP '2024-01-01 00:00:05'", "t > TIMESTAMP '2024-01-01 00:00:00'",
                  "t <= TIMESTAMP '2024-01-01 00:00:00'", "t >= TIMESTAMP '2023-12-31 23:59:59.999999'",
                  "t < TIMESTAMP '2024-01-01 00:00:05.000001'"):
        lake.both_ways(f"SELECT k FROM nanos WHERE {where} ORDER BY k")
    assert lake.read("SELECT k FROM nanos WHERE t > TIMESTAMP '2024-01-01 00:00:05'").rows() == [(3,)]


# ---------------------------------------------------------------------------
# Results that lost digits, and writes that failed (F5, F13, F15)
# ---------------------------------------------------------------------------

def test_a_sum_past_the_largest_bigint_is_exact(lake):
    """9223372036854775811 came back as 9.223372036854776e18."""
    lake.write("huge", {"v": [2 ** 62 + 1, 2 ** 62 + 2]})

    frame = lake.both_ways("SELECT SUM(v) AS total FROM huge")

    assert frame.rows() == [(Decimal(2 ** 63 + 3),)]
    assert str(frame.dtypes[0]).startswith("Decimal")
    small = lake.read("SELECT SUM(v) AS total, COUNT(*) AS n FROM huge WHERE v < 0")
    assert small.rows() == [(None, 0)]


def test_a_sum_that_fits_is_still_a_whole_number(lake):
    lake.write("sums", {"v": [2 ** 53 + 1, 2]})

    frame = lake.read("SELECT SUM(v) AS total FROM sums")

    assert frame.rows() == [(2 ** 53 + 3,)] and frame.dtypes[0] == pl.Int64


def test_the_largest_unsigned_number_can_be_written_and_read(lake):
    """The append raised while the statistics were built."""
    top = 2 ** 64 - 1
    lake.write("unsigned", pl.DataFrame({"k": pl.Series([top], dtype=pl.UInt64), "v": ["max"]}))
    lake.write("unsigned", pl.DataFrame({"k": pl.Series([1], dtype=pl.UInt64), "v": ["one"]}))

    assert lake.both_ways(f"SELECT v FROM unsigned WHERE k = {top}").rows() == [("max",)]
    assert lake.both_ways("SELECT v FROM unsigned WHERE k < 5").rows() == [("one",)]
    assert lake.both_ways("SELECT k FROM unsigned ORDER BY k").rows() == [(1,), (top,)]


def test_an_emptied_table_keeps_the_type_of_its_decimal(lake):
    """``DECIMAL(18,2)`` read as ``DECIMAL(38,9)`` once the table had no rows."""
    frame = pl.DataFrame({"k": pl.Series([Decimal("1.25")], dtype=pl.Decimal(18, 2)),
                          "at": pl.Series([dt.datetime(2024, 1, 1)], dtype=pl.Datetime("ns"))})
    lake.write("money", frame)
    before = lake.read("SELECT * FROM money")

    assert lake.delete_all("money") == (0, 1)
    after = lake.read("SELECT * FROM money")

    assert after.height == 0
    assert [str(t) for t in after.dtypes] == [str(t) for t in before.dtypes]
    assert str(after.dtypes[0]) == "Decimal(precision=18, scale=2)"


# ---------------------------------------------------------------------------
# Rows a delete left in the table (F14)
# ---------------------------------------------------------------------------

def _write_probe(monkeypatch, on: bool) -> None:
    """Which way a keyed write finds the rows it replaces."""
    import dataclasses
    monkeypatch.setattr(processing, "settings",
                        dataclasses.replace(processing.settings, SUPERTABLE_DUCKDB_WRITE_PROBE=on))


def _without_row_ids(path: str) -> None:
    """Make *path* a file from before row ids."""
    table = pq.ParquetFile(path).read()
    pq.write_table(table.drop_columns(["__rowid__"]), path)
    processing._FILE_KEY_VALUES.clear()


@pytest.fixture
def old_and_new(lake):
    """Two rows in a file from before row ids, and two in a file of today."""
    lake.write("mixed", {"k": [1, 2], "v": ["old", "keep"]})
    lake.write("mixed", {"k": [3, 4], "v": ["other", "keep"]})
    _without_row_ids(lake.files("mixed")[0])
    return lake


def test_a_delete_of_everything_empties_a_table_with_files_from_before_row_ids(old_and_new):
    """It reported success and the two old rows were still read."""
    lake = old_and_new
    assert lake.delete("mixed", k=3) == (0, 1)

    assert lake.delete_all("mixed") == (0, 3), "the three rows that were left"

    assert lake.read("SELECT * FROM mixed").height == 0
    assert lake.files("mixed") == [] and lake.snapshot("mixed")["tombstone"] is None
    assert lake.snapshot("mixed")["tombstone_rows"] == 0
    assert lake.delete_all("mixed") == (0, 0)

    lake.write("mixed", {"k": [9], "v": ["again"]})
    assert lake.read("SELECT k, v FROM mixed").rows() == [(9, "again")]


def test_a_delete_of_everything_opens_no_file(lake, monkeypatch):
    """It read the row ids of every file of the table."""
    for first in (0, 10, 20):
        lake.write("plain", {"k": [first, first + 1], "v": ["a", "b"]})
    lake.delete("plain", k=10)
    opened = []
    real = processing._read_parquet_safe
    monkeypatch.setattr(processing, "_read_parquet_safe",
                        lambda path, *a, **k: opened.append(path) or real(path, *a, **k))

    assert lake.delete_all("plain") == (0, 5)

    assert [p for p in opened if "/data/" in p] == []
    assert lake.read("SELECT * FROM plain").height == 0


def test_a_delete_of_everything_removes_a_file_that_is_gone_from_the_storage(lake):
    """Nothing of it is needed to take it out of the table."""
    import os
    lake.write("damaged", {"k": [1, 2], "v": ["a", "b"]})
    lake.write("damaged", {"k": [3], "v": ["c"]})
    os.remove(os.path.join(os.environ["SUPERTABLE_HOME"], lake.files("damaged")[0]))

    assert lake.delete_all("damaged") == (0, 3)

    assert lake.read("SELECT * FROM damaged").height == 0


@pytest.mark.parametrize("probe", [False, True], ids=["read by the library", "the DuckDB probe"])
def test_a_delete_by_key_of_a_row_without_a_row_id_is_refused(old_and_new, monkeypatch, probe):
    """It returned ``(0, 0)`` and the row was still there."""
    _write_probe(monkeypatch, probe)
    lake = old_and_new
    before = lake.read("SELECT k, v FROM mixed ORDER BY k").rows()
    path = lake.snapshot("mixed")

    with pytest.raises(RowsWithoutRowIdError) as raised:
        lake.delete("mixed", k=1)

    assert raised.value.rows == 1 and "nothing was written" in str(raised.value)
    assert lake.snapshot("mixed") == path, "nothing was published"
    assert lake.read("SELECT k, v FROM mixed ORDER BY k").rows() == before


@pytest.mark.parametrize("probe", [False, True], ids=["read by the library", "the DuckDB probe"])
def test_an_upsert_over_a_row_without_a_row_id_is_refused(old_and_new, monkeypatch, probe):
    """It left the old row beside the new one: two rows of one key."""
    _write_probe(monkeypatch, probe)
    lake = old_and_new

    with pytest.raises(RowsWithoutRowIdError):
        lake.write("mixed", {"k": [2], "v": ["replaced"]}, ["k"])

    assert lake.read("SELECT k, v FROM mixed ORDER BY k").rows() == [
        (1, "old"), (2, "keep"), (3, "other"), (4, "keep")]


def test_rows_that_have_ids_are_deleted_and_replaced_beside_the_old_file(old_and_new):
    """Only a match on a row without an id is refused."""
    lake = old_and_new

    assert lake.delete("mixed", k=3) == (0, 1)
    assert lake.write("mixed", {"k": [4], "v": ["replaced"]}, ["k"])[2:] == (1, 1)
    assert lake.write("mixed", {"k": [7], "v": ["new"]}, ["k"])[2:] == (1, 0)

    assert lake.read("SELECT k, v FROM mixed ORDER BY k").rows() == [
        (1, "old"), (2, "keep"), (4, "replaced"), (7, "new")]


# ---------------------------------------------------------------------------
# A table left behind by a write that failed (F11)
# ---------------------------------------------------------------------------

def _catalog_entry(lake, table):
    return lake.writer.catalog.get_leaf(ORG, lake.sup, table)


def test_a_first_write_that_fails_leaves_no_table(lake, monkeypatch):
    """The name was no table before the write, the write raised, and the name
    was an empty table afterwards."""
    from supertable.storage.local_storage import LocalStorage
    real = LocalStorage.write_bytes

    def fail(storage, path, value):
        if "/data/" in path:
            raise OSError("first parquet")
        return real(storage, path, value)

    assert _catalog_entry(lake, "fresh") is None
    monkeypatch.setattr(LocalStorage, "write_bytes", fail)
    with pytest.raises(OSError):
        lake.write("fresh", {"k": [1], "v": ["a"]})
    monkeypatch.undo()

    assert _catalog_entry(lake, "fresh") is None, "as before the write"
    with pytest.raises(Exception):
        lake.read("SELECT * FROM fresh")

    assert lake.write("fresh", {"k": [1], "v": ["a"]})[2:] == (1, 0)
    assert lake.read("SELECT k, v FROM fresh").rows() == [(1, "a")]


def test_a_refused_first_write_leaves_no_table_either(lake):
    """A write the writer refuses before it has the table's lock: a key
    column that is not in the frame."""
    with pytest.raises(ValueError):
        lake.write("refused", {"k": [1]}, ["missing_key"])

    assert _catalog_entry(lake, "refused") is None


def test_a_write_that_fails_on_a_table_that_exists_leaves_the_table(lake, monkeypatch):
    from supertable.storage.local_storage import LocalStorage
    lake.write("kept", {"k": [1], "v": ["a"]})
    before = _catalog_entry(lake, "kept")
    real = LocalStorage.write_bytes
    monkeypatch.setattr(LocalStorage, "write_bytes",
                        lambda storage, path, value: (_ for _ in ()).throw(OSError("no")) if "/data/" in path
                        else real(storage, path, value))
    with pytest.raises(OSError):
        lake.write("kept", {"k": [2], "v": ["b"]})
    monkeypatch.undo()

    assert _catalog_entry(lake, "kept") == before
    assert lake.read("SELECT k, v FROM kept").rows() == [(1, "a")]


def test_a_first_write_whose_commit_is_in_keeps_its_table(lake, monkeypatch):
    """The step after the commit fails: the table and its row are there."""
    from supertable.mirroring.mirror_formats import MirrorFormats
    monkeypatch.setattr(lake.writer.catalog, "store_schema_and_read_mirrors",
                        lambda *a, **k: (_ for _ in ()).throw(RuntimeError("after the commit")))
    monkeypatch.setattr(MirrorFormats, "mirror_if_enabled",
                        staticmethod(lambda **k: (_ for _ in ()).throw(RuntimeError("mirror"))))

    from supertable.errors import CommitOutcome, SecondaryOutputError
    with pytest.raises(SecondaryOutputError) as raised:
        lake.write("committed", {"k": [1], "v": ["a"]})
    assert raised.value.supertable_commit is CommitOutcome.PUBLISHED
    assert raised.value.snapshot_path

    assert _catalog_entry(lake, "committed") is not None
    assert lake.read("SELECT k, v FROM committed").rows() == [(1, "a")]

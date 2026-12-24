"""
The Delta and the Iceberg mirror of a table are read by the readers of those
formats, through the public writer.

They were written and not read: delta-rs could not open a Delta mirror of a
table with a ``Float64``, an ``Int16``, a decimal or a list column (its schema
named polars types), nor one of a table that had a write its mirror skipped
(a hole in the log) or that was dropped and written again; and no reader could
find a column in an Iceberg mirror, whose schema had no fields and whose
manifests no Avro reader of Iceberg accepted.  Both copied every file of the
table at every write.

Here a table with whole-number, fraction, decimal, timestamp (with a zone and
without), date, text, binary, list and struct columns goes through appends,
an upsert, a delete, a compaction and a drop followed by a new first write,
and after each of them delta-rs (``deltalake``) and pyiceberg return the rows
a read of the table returns, in the types the table has.  The tests of a
reader are skipped where it is not installed; what the writers write is
tested without them in
``supertable/tests/test_a_mirror_copies_what_is_new_to_it.py`` and
``supertable/tests/test_a_mirror_says_what_the_tables_columns_are.py``.
"""
from __future__ import annotations

import datetime as dt
import decimal
import json
import os
import random
import uuid

import polars as pl
import pytest

import supertable.processing as processing
from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.mirroring.mirror_formats import MirrorFormats
from supertable.simple_table import SimpleTable
from supertable.storage.local_storage import LocalStorage
from supertable.super_table import SuperTable

ORG = "kladna-soft"
ROLE = "superadmin"
T = "facts"
UTC = dt.timezone.utc


def typed(first: int, count: int, text: str = "row") -> pl.DataFrame:
    """Rows of every kind of column the mirrors are to carry."""
    ids = list(range(first, first + count))
    return pl.DataFrame({
        "k": pl.Series(ids, dtype=pl.Int64),
        "tiny": pl.Series([i % 100 for i in ids], dtype=pl.Int8),
        "small": pl.Series(ids, dtype=pl.Int16),
        "whole": pl.Series(ids, dtype=pl.Int32),
        "single": pl.Series([i + 0.5 for i in ids], dtype=pl.Float32),
        "double": pl.Series([i + 0.25 for i in ids], dtype=pl.Float64),
        "amount": pl.Series([decimal.Decimal(i) / 100 for i in ids], dtype=pl.Decimal(12, 2)),
        "at": pl.Series([dt.datetime(2024, 1, 1) + dt.timedelta(seconds=i) for i in ids], dtype=pl.Datetime("us")),
        "at_utc": pl.Series([dt.datetime(2024, 1, 1, tzinfo=UTC) + dt.timedelta(seconds=i) for i in ids],
                            dtype=pl.Datetime("us", "UTC")),
        "day": pl.Series([dt.date(2024, 1, 1) + dt.timedelta(days=i) for i in ids], dtype=pl.Date),
        "s": pl.Series([f"{text} {i}" for i in ids], dtype=pl.Utf8),
        "raw": pl.Series([bytes([i % 256, 1, 2]) for i in ids], dtype=pl.Binary),
        "flag": pl.Series([i % 2 == 0 for i in ids], dtype=pl.Boolean),
        "tags": pl.Series([[i, i + 1] for i in ids], dtype=pl.List(pl.Int64)),
        "st": pl.Series([{"a": i, "t": f"t{i}"} for i in ids], dtype=pl.Struct({"a": pl.Int64, "t": pl.Utf8})),
    })


COLUMNS = typed(0, 1).columns

#: What a Delta table calls the columns of ``typed``.
DELTA_TYPES = {
    "k": "long", "tiny": "byte", "small": "short", "whole": "integer", "single": "float", "double": "double",
    "amount": "decimal(12,2)", "at": "timestamp_ntz", "at_utc": "timestamp", "day": "date", "s": "string",
    "raw": "binary", "flag": "boolean",
    "tags": {"type": "array", "elementType": "long", "containsNull": True},
    "st": {"type": "struct", "fields": [
        {"name": "a", "type": "long", "nullable": True, "metadata": {}},
        {"name": "t", "type": "string", "nullable": True, "metadata": {}}]},
}

#: And an Iceberg table, as pyiceberg prints them.
ICEBERG_TYPES = {
    "k": "long", "tiny": "int", "small": "int", "whole": "int", "single": "float", "double": "double",
    "amount": "decimal(12, 2)", "at": "timestamp", "at_utc": "timestamptz", "day": "date", "s": "string",
    "raw": "binary", "flag": "boolean", "tags": "list<long>",
}


def _same_to_every_reader(value):
    """An instant is the same instant in whichever zone a reader shows it."""
    if isinstance(value, dt.datetime) and value.tzinfo is not None:
        return value.astimezone(UTC)
    if isinstance(value, list):
        return [_same_to_every_reader(inner) for inner in value]
    if isinstance(value, dict):
        return {name: _same_to_every_reader(inner) for name, inner in value.items()}
    return value


def rows(frame: pl.DataFrame, columns=None) -> list:
    columns = list(columns or COLUMNS)
    return sorted(repr(tuple(_same_to_every_reader(value) for value in row)) for row in frame.select(columns).rows())


class Lake:
    def __init__(self, formats, **config):
        self.sup = f"readers_{uuid.uuid4().hex[:10]}"
        self.super_table = SuperTable(self.sup, ORG)
        self.storage = self.super_table.storage
        self.config = config
        self._new_writer()
        self.formats(formats)

    def _new_writer(self) -> None:
        self.writer = DataWriter(super_name=self.sup, organization=ORG)
        if self.config:
            self.writer.configure_table(role_name=ROLE, simple_name=T, **self.config)

    def formats(self, formats) -> None:
        MirrorFormats.set_with_lock(self.super_table, list(formats))

    def write(self, frame, keys=(), **options):
        if not isinstance(frame, pl.DataFrame):
            frame = pl.DataFrame(frame)
        return self.writer.write(role_name=ROLE, simple_name=T, data=frame, overwrite_columns=list(keys), **options)

    def delete(self, *keys):
        return self.write(pl.DataFrame({"k": pl.Series(list(keys), dtype=pl.Int64)}), keys=["k"], delete_only=True)

    def compact(self):
        return self.writer.compact(role_name=ROLE, simple_name=T, force_tombstones=True, small_only=True)

    def drop(self) -> None:
        """Drop the table; what follows is another process's first write to its name."""
        SimpleTable(self.super_table, T).delete(ROLE)
        processing._STATS_CACHE.clear()
        processing._TOMBSTONE_CACHE.clear()
        processing._FILE_KEY_VALUES.clear()
        processing.forget_stats_derived()
        self._new_writer()

    def snapshot(self) -> dict:
        return SimpleTable(self.super_table, T).get_simple_table_snapshot()[0]

    def table(self, select: str = "*") -> pl.DataFrame:
        frame, status, message = DataReader(
            super_name=self.sup, organization=ORG, query=f"SELECT {select} FROM {T}").execute(
            role_name=ROLE, engine=engine.DUCKDB, fullscan=True)
        assert str(status).endswith("OK"), message
        return frame

    def folder(self, *parts) -> str:
        return os.path.abspath(os.path.join(ORG, self.sup, *parts))

    def names(self, *parts) -> list:
        folder = self.folder(*parts)
        return sorted(os.listdir(folder)) if os.path.isdir(folder) else []

    # --- the Delta mirror, as delta-rs has it --------------------------------

    def delta(self):
        import deltalake
        return deltalake.DeltaTable(self.folder("delta", T))

    def delta_is_the_table(self, columns=None) -> list:
        table = self.delta()
        commits = [int(name[:20]) for name in self.names("delta", T, "_delta_log") if name[20:] == ".json"]
        assert commits == list(range(len(commits))), "a log that begins at 0 and has no hole"
        assert table.version() == commits[-1]
        assert sorted(os.path.basename(uri) for uri in table.file_uris()) == self.names("delta", T, "files"), (
            "the folder holds the files the newest commit names, and no other")
        want = rows(self.table(), columns)
        assert rows(pl.from_arrow(table.to_pyarrow_table()), columns) == want
        return want

    def delta_types(self) -> dict:
        return {field["name"]: field["type"] for field in json.loads(self.delta().schema().to_json())["fields"]}

    # --- the Iceberg mirror, as pyiceberg has it -----------------------------

    def iceberg_version(self) -> int:
        with open(self.folder("iceberg", T, "metadata", "version-hint.text")) as hint:
            return int(hint.read())

    def iceberg(self):
        from pyiceberg.table import StaticTable
        return StaticTable.from_metadata(
            "file://" + self.folder("iceberg", T, "metadata", f"v{self.iceberg_version()}.metadata.json"))

    def iceberg_is_the_table(self, columns=None) -> list:
        table = self.iceberg()
        named = sorted(os.path.basename(task.file.file_path) for task in table.scan().plan_files())
        assert named == self.names("iceberg", T, "data"), (
            "the folder holds the files the newest version names, and no other")
        assert len(self.names("iceberg", T, "metadata")) <= 7, "two versions and the pointer to the newest"
        want = rows(self.table(), columns)
        assert rows(pl.from_arrow(table.scan().to_arrow()), columns) == want
        return want

    def iceberg_fields(self) -> dict:
        return {field.name: field for field in self.iceberg().schema().fields}


@pytest.fixture
def lake(hermetic_fakeredis):
    made = []

    def make(*formats, **config) -> Lake:
        made.append(Lake(formats, **config))
        return made[-1]
    processing._TOMBSTONE_CACHE.clear()
    yield make
    processing._TOMBSTONE_CACHE.clear()


@pytest.fixture
def copies(monkeypatch):
    """Where a file was copied to, for every copy the storage makes."""
    made = []
    real = LocalStorage.copy

    def copy(self, src, dst):
        made.append(dst)
        return real(self, src, dst)
    monkeypatch.setattr(LocalStorage, "copy", copy)
    return made


# ---------------------------------------------------------------------------
# A table's life, read at every step
# ---------------------------------------------------------------------------

def _a_tables_life(lake, is_the_table) -> None:
    lake.write(typed(0, 5))
    assert len(is_the_table()) == 5

    lake.write(typed(5, 5))
    assert len(is_the_table()) == 10

    lake.write(typed(3, 4, text="upserted"), keys=["k"])            # rows of both files go into the vector
    assert len(is_the_table()) == 10
    assert sorted(lake.table("k, s").filter(pl.col("s").str.starts_with("upserted"))["k"].to_list()) == [3, 4, 5, 6]

    lake.delete(0, 9)
    assert len(is_the_table()) == 8

    lake.compact()
    assert lake.snapshot()["tombstone_rows"] == 0
    assert len(is_the_table()) == 8

    lake.drop()
    lake.write(typed(100, 3))                                        # snapshot version 1 again
    assert lake.snapshot()["snapshot_version"] == 1
    assert len(is_the_table()) == 3

    lake.delete(100)
    assert len(is_the_table()) == 2


def test_delta_rs_reads_every_type_through_a_tables_life(lake):
    pytest.importorskip("deltalake")
    lake = lake("DELTA")

    _a_tables_life(lake, lake.delta_is_the_table)

    types = lake.delta_types()
    assert {name: types[name] for name in COLUMNS} == DELTA_TYPES
    protocol = lake.delta().protocol()
    assert (protocol.min_reader_version, protocol.min_writer_version) == (3, 7), "for the timestamp without a zone"
    assert protocol.reader_features == ["timestampNtz"]
    # ... and as values: a decimal, a time with a zone and one without, bytes, a list, a struct
    (row,) = pl.from_arrow(lake.delta().to_pyarrow_table()).filter(pl.col("k") == 101).select(COLUMNS).rows(named=True)
    assert row == {
        "k": 101, "tiny": 1, "small": 101, "whole": 101, "single": 101.5, "double": 101.25,
        "amount": decimal.Decimal("1.01"), "at": dt.datetime(2024, 1, 1, 0, 1, 41),
        "at_utc": dt.datetime(2024, 1, 1, 0, 1, 41, tzinfo=UTC), "day": dt.date(2024, 4, 11), "s": "row 101",
        "raw": b"e\x01\x02", "flag": False, "tags": [101, 102], "st": {"a": 101, "t": "t101"},
    }
    assert row["at"].tzinfo is None and row["at_utc"].tzinfo is not None


def test_pyiceberg_reads_every_type_through_a_tables_life(lake):
    pytest.importorskip("pyiceberg")
    lake = lake("ICEBERG")

    _a_tables_life(lake, lake.iceberg_is_the_table)

    fields = lake.iceberg_fields()
    assert {name: str(fields[name].field_type) for name in ICEBERG_TYPES} == ICEBERG_TYPES
    struct = fields["st"].field_type
    assert [(f.name, str(f.field_type)) for f in struct.fields] == [("a", "long"), ("t", "string")]
    (row,) = pl.from_arrow(lake.iceberg().scan().to_arrow()).filter(pl.col("k") == 101).select(COLUMNS).rows(named=True)
    assert row["amount"] == decimal.Decimal("1.01") and row["day"] == dt.date(2024, 4, 11)
    assert row["at"] == dt.datetime(2024, 1, 1, 0, 1, 41) and row["at"].tzinfo is None
    assert row["at_utc"] == dt.datetime(2024, 1, 1, 0, 1, 41, tzinfo=UTC)
    assert (row["raw"], row["tags"], row["st"]) == (b"e\x01\x02", [101, 102], {"a": 101, "t": "t101"})


def test_the_fields_of_an_iceberg_mirror_keep_their_numbers(lake):
    """Through appends, an upsert, a delete, a compaction and a drop followed
    by a table of the same columns: field 7 is the column it was."""
    pytest.importorskip("pyiceberg")
    lake = lake("ICEBERG")
    lake.write(typed(0, 5))

    def numbers() -> dict:
        fields = lake.iceberg_fields()
        out = {name: field.field_id for name, field in fields.items()}
        out["tags.element"] = fields["tags"].field_type.element_id
        out.update({f"st.{inner.name}": inner.field_id for inner in fields["st"].field_type.fields})
        return out

    first = numbers()
    assert sorted(first.values()) == list(range(1, len(first) + 1)), "each a number of its own, from 1"

    lake.write(typed(5, 5))
    lake.write(typed(3, 4, text="upserted"), keys=["k"])
    lake.delete(0)
    assert numbers() == first
    lake.compact()
    assert numbers() == first
    lake.drop()
    lake.write(typed(100, 3))
    assert numbers() == first

    lake.write(typed(200, 2).with_columns(pl.lit("new").alias("note")))
    after = numbers()
    assert {name: number for name, number in after.items() if name != "note"} == first
    assert after["note"] == max(first.values()) + 1


def test_both_mirrors_and_the_parquet_one_of_one_table(lake):
    pytest.importorskip("deltalake")
    pytest.importorskip("pyiceberg")
    lake = lake("PARQUET", "DELTA", "ICEBERG")

    def every_mirror_is_the_table() -> list:
        lake.delta_is_the_table()
        return lake.iceberg_is_the_table()

    _a_tables_life(lake, every_mirror_is_the_table)


# ---------------------------------------------------------------------------
# A write that was not mirrored
# ---------------------------------------------------------------------------

def test_a_write_that_was_not_mirrored_leaves_no_hole(lake):
    """The Delta commits were named by the table's snapshot version: delta-rs
    refused the log of a table that had one write with its mirror off."""
    pytest.importorskip("deltalake")
    pytest.importorskip("pyiceberg")
    lake = lake("DELTA", "ICEBERG")
    lake.write(typed(0, 2))
    lake.write(typed(2, 2))

    lake.formats([])
    lake.write(typed(4, 2))
    lake.delete(0)
    lake.formats(["DELTA", "ICEBERG"])
    lake.write(typed(6, 2))

    assert len(lake.delta_is_the_table()) == 7 and len(lake.iceberg_is_the_table()) == 7
    assert lake.names("delta", T, "_delta_log") == [f"{version:020d}.json" for version in (0, 1, 2)]
    assert lake.snapshot()["snapshot_version"] == 5 and lake.iceberg_version() == 3


def test_a_mirror_switched_on_for_a_table_that_is_there_takes_all_of_it(lake):
    pytest.importorskip("deltalake")
    lake = lake()
    lake.write(typed(0, 3))
    lake.write(typed(3, 3))
    lake.delete(1)

    lake.formats(["DELTA"])
    lake.write(typed(6, 1))

    assert len(lake.delta_is_the_table()) == 6
    assert lake.delta().version() == 0


# ---------------------------------------------------------------------------
# What a write copies
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("fmt, folder", [("DELTA", "delta"), ("ICEBERG", "iceberg")])
def test_a_write_copies_into_a_mirror_the_files_that_are_new_to_it(lake, copies, fmt, folder):
    """Every file of the table was copied at every write: six copies for the
    sixth of six appended files, 21 over the six writes."""
    lake = lake(fmt, max_memory_chunk_size=1024)                      # no file is merged with another
    into_the_mirror = lambda: [dst for dst in copies if f"/{folder}/{T}/" in dst]   # noqa: E731

    for at in range(6):
        lake.write(typed(10 * at, 3))
        assert len(into_the_mirror()) == at + 1, "one file was written, one is copied"
    assert len(lake.snapshot()["resources"]) == 6

    del copies[:]
    lake.write(typed(1, 1, text="upserted"), keys=["k"])               # one row of the first file is replaced
    assert len(into_the_mirror()) == 2, "the file written, and the first file's live rows"

    del copies[:]
    lake.delete(11)                                                    # one row of the second file
    assert len(into_the_mirror()) == 1, "the second file's live rows"

    del copies[:]
    lake.write(typed(90, 1))
    assert len(into_the_mirror()) == 1
    assert len(set(copies)) == len(copies), "and nothing is copied to the same place twice"


def test_a_mirrored_write_reads_no_file_back_for_its_columns(lake, monkeypatch):
    """The mirrors state the table's columns, which are those of its files.
    The write has the footer of every file it wrote, and so has what makes
    the files of live rows: neither mirror reads a file to learn its columns."""
    lake = lake("DELTA", "ICEBERG", max_memory_chunk_size=1024)
    read = []
    real = LocalStorage.read_parquet_metadata
    monkeypatch.setattr(LocalStorage, "read_parquet_metadata",
                        lambda self, path: read.append(path) or real(self, path))

    lake.write(typed(0, 3))
    lake.write(typed(10, 3))
    lake.write(typed(1, 1, text="upserted"), keys=["k"])               # a file of live rows is made
    lake.delete(11)
    lake.writer.configure_table(role_name=ROLE, simple_name=T, max_memory_chunk_size=16 * 1024 * 1024)
    lake.compact()

    assert read == []
    assert len(lake.names("delta", T, "files")) == len(lake.names("iceberg", T, "data")) == len(
        lake.snapshot()["resources"])


def test_a_mirror_switched_on_later_reads_the_footers_of_the_files_that_are_there(lake, monkeypatch):
    """Once each: a file the mirror holds is not looked at again."""
    lake = lake(max_memory_chunk_size=1024)
    for at in range(3):
        lake.write(typed(10 * at, 2))
    read = []
    real = LocalStorage.read_parquet_metadata
    monkeypatch.setattr(LocalStorage, "read_parquet_metadata",
                        lambda self, path: read.append(path) or real(self, path))

    lake.formats(["DELTA"])
    lake.write(typed(90, 1))
    assert sorted(read) == sorted(r["file"] for r in lake.snapshot()["resources"][:3])

    del read[:]
    lake.write(typed(91, 1))
    assert read == []


def test_a_compaction_copies_what_it_wrote_and_the_mirrors_lose_what_it_replaced(lake, copies):
    pytest.importorskip("deltalake")
    pytest.importorskip("pyiceberg")
    lake = lake("DELTA", "ICEBERG", max_memory_chunk_size=1024)
    for at in range(5):
        lake.write(typed(10 * at, 3))
    lake.delete(1, 11)
    assert len(lake.names("delta", T, "files")) == len(lake.names("iceberg", T, "data")) == 5

    lake.writer.configure_table(role_name=ROLE, simple_name=T, max_memory_chunk_size=16 * 1024 * 1024)
    del copies[:]
    lake.compact()

    files = len(lake.snapshot()["resources"])
    assert files < 5
    assert len(copies) == 2 * files, "what the compaction wrote, once into each mirror"
    assert len(lake.names("delta", T, "files")) == len(lake.names("iceberg", T, "data")) == files
    assert len(lake.delta_is_the_table()) == 13 and len(lake.iceberg_is_the_table()) == 13


# ---------------------------------------------------------------------------
# Columns a format has no type for, and files that do not agree
# ---------------------------------------------------------------------------

def test_a_column_delta_has_no_type_for_is_left_out_and_the_rows_are_the_tables(lake):
    """A timestamp in nanoseconds, a time of day, a duration: left out of
    the schema, so that no reader converts them in its own way."""
    pytest.importorskip("deltalake")
    lake = lake("DELTA")
    frame = pl.DataFrame({
        "k": pl.Series([1, 2], dtype=pl.Int64), "v": ["a", "b"],
        "count": pl.Series([4_000_000_000, 7], dtype=pl.UInt32),
        "nanos": pl.Series([dt.datetime(2024, 1, 1, 0, 0, 1, 5), dt.datetime(2024, 1, 2)], dtype=pl.Datetime("ns")),
        "clock": pl.Series([dt.time(12, 30), dt.time(1, 2)], dtype=pl.Time),
        "took": pl.Series([dt.timedelta(seconds=90), dt.timedelta(seconds=1)], dtype=pl.Duration("us")),
    })

    lake.write(frame)
    lake.write(frame.with_columns(pl.col("k") + 10))

    types = lake.delta_types()
    assert (types["k"], types["v"], types["count"]) == ("long", "string", "long"), "unsigned: the next wider signed"
    assert not {"nanos", "clock", "took"} & set(types)
    assert len(lake.delta_is_the_table(["k", "v", "count"])) == 4
    assert sorted(pl.from_arrow(lake.delta().to_pyarrow_table())["count"].to_list()) == [7, 7, 4_000_000_000, 4_000_000_000]


def test_an_unsigned_column_is_left_out_of_iceberg_and_pyiceberg_reads_the_table(lake):
    """Iceberg has no unsigned type, and its readers take the stored bits as
    signed.  The name mapping still names the column: pyiceberg refuses a
    file with a column its mapping does not name."""
    pytest.importorskip("pyiceberg")
    lake = lake("ICEBERG")
    frame = pl.DataFrame({"k": pl.Series([1, 2], dtype=pl.Int64), "v": ["a", "b"],
                          "count": pl.Series([4_000_000_000, 7], dtype=pl.UInt32),
                          "st": pl.Series([{"n": 1, "t": "x"}, {"n": 2, "t": "y"}],
                                          dtype=pl.Struct({"n": pl.UInt64, "t": pl.Utf8}))})

    lake.write(frame)
    lake.write(frame.with_columns(pl.col("k") + 10))

    fields = lake.iceberg_fields()
    assert "count" not in fields and [f.name for f in fields["st"].field_type.fields] == ["t"]
    assert len(lake.iceberg_is_the_table(["k", "v"])) == 4
    got = pl.from_arrow(lake.iceberg().scan().to_arrow())
    assert sorted(row["t"] for row in got["st"].to_list()) == ["x", "x", "y", "y"]


def test_files_that_differ_are_read_as_one_table(lake):
    """A column a write did not have is NULL in its file; whole numbers of
    two widths are the wider, and beside text they are their digits, as a
    read of the table shows them; a column that is text in one file and a
    double in another is in neither schema, which the write says, and the
    rows are still read."""
    pytest.importorskip("deltalake")
    pytest.importorskip("pyiceberg")
    lake = lake("DELTA", "ICEBERG", max_memory_chunk_size=1024)
    lake.write(pl.DataFrame({"k": pl.Series([1], dtype=pl.Int64), "n": pl.Series([7], dtype=pl.Int32),
                             "mixed": ["text"], "odd": ["text"]}))
    lake.write(pl.DataFrame({"k": pl.Series([2], dtype=pl.Int64), "n": pl.Series([2 ** 40], dtype=pl.Int64),
                             "mixed": pl.Series([5], dtype=pl.Int64), "odd": [5.5], "late": [1.5]}))
    status = lake.writer.last_output_status

    delta = pl.from_arrow(lake.delta().to_pyarrow_table())
    iceberg = pl.from_arrow(lake.iceberg().scan().to_arrow())

    for got in (delta, iceberg):
        assert sorted(got.select("k", "n", "mixed", "late").rows()) == [
            (1, 7, "text", None), (2, 2 ** 40, "5", 1.5)]
        assert "odd" not in got.columns
    assert sorted(lake.table("mixed")["mixed"].to_list()) == ["5", "text"]
    assert status["secondary"] == "partial" and {fmt: list(left) for fmt, left in status["left_out"].items()} == {
        "DELTA": ["odd"], "ICEBERG": ["odd"]}
    assert lake.delta_types()["n"] == "long" and str(lake.iceberg_fields()["n"].field_type) == "long"


# ---------------------------------------------------------------------------
# Many writes
# ---------------------------------------------------------------------------

def test_many_writes_and_both_readers_against_a_model(lake):
    pytest.importorskip("deltalake")
    pytest.importorskip("pyiceberg")
    lake = lake("DELTA", "ICEBERG")
    rng = random.Random(11)
    model = {}
    mirrored = True
    for step in range(40):
        action = rng.random()
        keys = rng.sample(range(14), rng.randint(1, 3))
        published = lake.snapshot()["snapshot_version"] if step else 0
        if action < 0.30 or not model:
            fresh = [k for k in keys if k not in model] or [max(model, default=0) + 1 + step]
            lake.write({"k": fresh, "v": [f"new {step}"] * len(fresh)})
            model.update({k: f"new {step}" for k in fresh})
        elif action < 0.60:
            lake.write({"k": keys, "v": [f"up {step}"] * len(keys)}, keys=["k"])
            model.update({k: f"up {step}" for k in keys})
        elif action < 0.80:
            lake.write({"k": keys}, keys=["k"], delete_only=True)
            for k in keys:
                model.pop(k, None)
        elif action < 0.88:
            lake.compact()
        elif action < 0.94:
            mirrored = not mirrored
            lake.formats(["DELTA", "ICEBERG"] if mirrored else [])
            continue                                     # switching mirrors nothing
        else:
            lake.drop()
            model.clear()
            continue
        if not mirrored or lake.snapshot()["snapshot_version"] == published or not lake.snapshot()["resources"]:
            continue                                     # nothing was mirrored, or there is nothing to read
        assert rows(lake.table(), ["k", "v"]) == sorted(repr(item) for item in sorted(model.items())), step
        lake.delta_is_the_table(["k", "v"])
        lake.iceberg_is_the_table(["k", "v"])

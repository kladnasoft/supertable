"""
A read that is handed some of a table's files gives every column the type a
read of all of them gives it, through the public writer and reader.

A column need not be of one type in every file of a table: a write brings a
whole number of 8 bits, the next one of 16, a timestamp with a zone follows
ones without.  Read together the files give the column one type they can all
be read as.  A read with a condition is handed the files that can hold its
rows, and it was handed them alone when the files differed only in what the
statistics did not record: the width or the sign of a whole number, the unit
or the zone of a timestamp, the precision of a decimal.  The same row then
came back as ``Int8`` from one query and as ``Int16`` from another.

The statistics record it now (``exact_type``; the mechanism is tested in
``supertable/tests/test_statistics_record_what_a_column_is_exactly.py``).
Here: the reader's answers, a table whose files were described before the
column, and what the writer does with the column over a table's life.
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

# ``supertable.engine`` is the enumeration of engines once the package is imported
data_estimator = importlib.import_module("supertable.engine.data_estimator")

ORG = "kladna-soft"
ROLE = "superadmin"
MOMENT = dt.datetime(2024, 1, 1, 10)


class Lake:
    def __init__(self, monkeypatch):
        self.sup = f"exact_{uuid.uuid4().hex[:10]}"
        self.super_table = SuperTable(self.sup, ORG)
        self.writer = DataWriter(super_name=self.sup, organization=ORG)
        self.handed = []                    # (files of the table, files left) of every pruned read
        real = data_estimator.prune_files_by_predicates

        def recorded(file_keys, *args, **kwargs):
            kept = real(file_keys, *args, **kwargs)
            self.handed.append((len(file_keys), len(kept)))
            return kept
        monkeypatch.setattr(data_estimator, "prune_files_by_predicates", recorded)

    def write(self, table, frame, keys=(), **options):
        if not isinstance(frame, pl.DataFrame):
            frame = pl.DataFrame(frame)
        return self.writer.write(role_name=ROLE, simple_name=table, data=frame,
                                 overwrite_columns=list(keys), **options)

    def column(self, table, values):
        """One write a value: ``k`` counts the files, ``v`` is the value."""
        for number, value in enumerate(values, start=1):
            self.write(table, pl.DataFrame({"k": [number], "v": value}))

    def snapshot(self, table):
        return SimpleTable(self.super_table, table).get_simple_table_snapshot()[0]

    def statistics(self, table) -> pl.DataFrame:
        processing._STATS_CACHE.clear()
        return processing.load_stats(self.snapshot(table)["stats_file"], allow_cache=False)

    def exact(self, table, column="v") -> list:
        """The exact type recorded for *column*, a file after another."""
        frame = self.statistics(table).filter(pl.col("column_name") == column)
        order = {r["file"]: n for n, r in enumerate(self.snapshot(table)["resources"])}
        rows = sorted(frame.iter_rows(named=True), key=lambda row: order[row["file_path"]])
        return [row.get("exact_type") for row in rows]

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
def lake(hermetic_fakeredis, monkeypatch):
    processing.reset_session_timezone()
    processing.set_session_timezone("UTC")
    processing._STATS_CACHE.clear()
    processing.forget_stats_derived()
    yield Lake(monkeypatch)
    processing.reset_session_timezone()
    processing._STATS_CACHE.clear()
    processing.forget_stats_derived()


def _of(dtype, value) -> pl.Series:
    return pl.Series([value], dtype=dtype)


def _is(found, expected) -> bool:
    """*found* is the type *expected*.  A timestamp with a zone comes back in
    the zone of the engine's session, which is the machine's: any zone is the
    one expected."""
    if isinstance(found, pl.Datetime) and isinstance(expected, pl.Datetime):
        return (found.time_unit, found.time_zone is None) == (expected.time_unit, expected.time_zone is None)
    return found == expected


TABLES = {
    "widths": ([_of(pl.Int8, 1), _of(pl.Int16, 300), _of(pl.Int8, 3)], pl.Int16,
               ["INT32 INT(8,signed)", "INT32 INT(16,signed)", "INT32 INT(8,signed)"]),
    "signs": ([_of(pl.Int8, -1), _of(pl.UInt8, 200), _of(pl.Int8, 3)], pl.Int16,
              ["INT32 INT(8,signed)", "INT32 INT(8,unsigned)", "INT32 INT(8,signed)"]),
    "units": ([_of(pl.Datetime("us"), MOMENT), _of(pl.Datetime("ns"), MOMENT), _of(pl.Datetime("us"), MOMENT)],
              pl.Datetime("ns"),
              ["INT64 TIMESTAMP(microseconds,local)", "INT64 TIMESTAMP(nanoseconds,local)",
               "INT64 TIMESTAMP(microseconds,local)"]),
    "zones": ([_of(pl.Datetime("us"), MOMENT), _of(pl.Datetime("us", "UTC"), MOMENT), _of(pl.Datetime("us"), MOMENT)],
              pl.Datetime("us", "UTC"),
              ["INT64 TIMESTAMP(microseconds,local)", "INT64 TIMESTAMP(microseconds,utc)",
               "INT64 TIMESTAMP(microseconds,local)"]),
    "decimals": ([_of(pl.Decimal(10, 2), Decimal("1.10")), _of(pl.Decimal(12, 4), Decimal("2.2000")),
                  _of(pl.Decimal(10, 2), Decimal("3.30"))], pl.Decimal(12, 4),
                 ["INT64 DECIMAL(10,2)", "INT64 DECIMAL(12,4)", "INT64 DECIMAL(10,2)"]),
}
WHERES = ["k = 1", "k = 2", "k = 3", "k > 1", "k < 3", "k IN (1, 3)", "k = 99"]


@pytest.mark.parametrize("table", sorted(TABLES))
def test_a_read_of_one_file_types_the_column_as_a_read_of_all(lake, table):
    values, read_as, recorded = TABLES[table]
    lake.column(table, values)
    assert lake.exact(table) == recorded

    for where in WHERES:
        frame = lake.both_ways(f"SELECT k, v FROM {table} WHERE {where}")
        assert _is(frame.schema["v"], read_as), (where, frame.schema["v"])
    assert _is(lake.both_ways(f"SELECT * FROM {table} WHERE k = 1").schema["v"], read_as)
    assert _is(lake.both_ways(f"SELECT v FROM {table} WHERE k = 3 ORDER BY v").schema["v"], read_as)


def test_one_file_of_the_other_kind_is_what_it_costs(lake):
    """Ten files of 8 bits and one of 16: a read of one row is handed the
    file that holds it and the one of the other kind."""
    lake.column("mostly", [_of(pl.Int8, n) for n in range(10)] + [_of(pl.Int16, 300)])

    del lake.handed[:]
    frame = lake.both_ways("SELECT k, v FROM mostly WHERE k = 4")

    assert frame.rows() == [(4, 3)] and frame.schema["v"] == pl.Int16
    assert lake.handed == [(11, 2)]


def test_files_that_agree_are_handed_over_as_before(lake):
    lake.column("agreed", [_of(pl.Int16, n) for n in range(6)])

    del lake.handed[:]
    frame = lake.both_ways("SELECT k, v FROM agreed WHERE k = 4")

    assert frame.rows() == [(4, 3)] and lake.handed == [(6, 1)]


# ---------------------------------------------------------------------------
# Three kinds of one column
# ---------------------------------------------------------------------------

@pytest.fixture
def three_kinds(lake):
    """BIGINT, UBIGINT, DECIMAL(10,2), UBIGINT: read in that order
    DECIMAL(38,2), and DECIMAL(22,2) when the decimal file is met second."""
    lake.column("three", [_of(pl.Int64, 5), _of(pl.UInt64, 7), _of(pl.Decimal(10, 2), Decimal("1.10")),
                          _of(pl.UInt64, 9)])
    return lake


def test_a_pruned_read_meets_three_kinds_in_the_tables_order(three_kinds):
    lake = three_kinds
    assert lake.read("SELECT v FROM three", fullscan=True).schema["v"] == pl.Decimal(38, 2)

    for where in ["k >= 3", "k = 4", "k IN (3, 4)", "k = 1", "k = 99"]:
        frame = lake.both_ways(f"SELECT k, v FROM three WHERE {where}")
        assert frame.schema["v"] == pl.Decimal(38, 2), where
    assert lake.both_ways("SELECT k, v FROM three WHERE k >= 3 ORDER BY k").rows() == [
        (3, Decimal("1.10")), (4, Decimal("9.00"))]


def test_a_top_n_read_of_three_kinds_is_typed_as_any_other_read(three_kinds):
    """Its files were handed over newest first, which is another order to
    meet the kinds in."""
    lake = three_kinds

    for sql in ["SELECT k, v FROM three ORDER BY k DESC LIMIT 2", "SELECT * FROM three ORDER BY k DESC LIMIT 1",
                "SELECT k, v FROM three ORDER BY k LIMIT 3"]:
        frame = lake.both_ways(sql)
        assert frame.schema["v"] == pl.Decimal(38, 2), sql


# ---------------------------------------------------------------------------
# A table whose files were described before the column
# ---------------------------------------------------------------------------

@pytest.fixture
def before(monkeypatch):
    """Writes made inside ``with before():`` describe their files as a
    library from before the column did."""
    import contextlib

    @contextlib.contextmanager
    def written_before():
        with monkeypatch.context() as patch:
            patch.setattr(processing, "_exact_types", lambda md: [None] * int(md.num_columns))
            yield
    return written_before


def test_a_table_from_before_is_read_as_it_was(lake, before):
    """Nothing is recorded for its files, and they are taken to agree: a read
    of one row is handed one file, with the type of that file."""
    with before():
        lake.column("old", [_of(pl.Int8, 1), _of(pl.Int16, 300), _of(pl.Int8, 3)])
    assert lake.exact("old") == [None, None, None]

    del lake.handed[:]
    pruned, full = lake.read("SELECT k, v FROM old WHERE k = 1"), lake.read("SELECT k, v FROM old WHERE k = 1", True)

    assert lake.handed == [(3, 1)]
    assert pruned.rows() == full.rows() == [(1, 1)]
    assert (pruned.schema["v"], full.schema["v"]) == (pl.Int8, pl.Int16), "as before: the file's own type"


def test_writes_after_it_describe_their_files_and_the_rest_stays(lake, before):
    with before():
        lake.column("growing", [_of(pl.Int16, 1), _of(pl.Int16, 2)])
    lake.write("growing", pl.DataFrame({"k": [3], "v": _of(pl.Int16, 3)}))
    lake.write("growing", pl.DataFrame({"k": [4], "v": _of(pl.Int16, 4)}))

    assert lake.exact("growing") == [None, None, "INT32 INT(16,signed)", "INT32 INT(16,signed)"]
    assert list(lake.statistics("growing").columns) == list(processing.STATS_SCHEMA)


def test_a_table_described_in_part_is_pruned_as_before(lake, before):
    """One kind is recorded, and the files from before are taken to be of
    it: every read is handed the files that can hold its rows and no other."""
    with before():
        lake.column("growing", [_of(pl.Int16, 1), _of(pl.Int16, 2), _of(pl.Int16, 3)])
    for number in (4, 5, 6):
        lake.write("growing", pl.DataFrame({"k": [number], "v": _of(pl.Int16, number)}))

    for number in range(1, 7):
        del lake.handed[:]
        frame = lake.both_ways(f"SELECT k, v FROM growing WHERE k = {number}")
        assert frame.rows() == [(number, number)]
        assert lake.handed == [(6, 1)], number
    assert lake.both_ways("SELECT k FROM growing WHERE k > 4 ORDER BY k").rows() == [(5,), (6,)]


def test_a_file_from_before_that_is_rewritten_is_described(lake, before):
    """An upsert that replaces its only row takes the file out of the table;
    the file written in its place is described as every new file is."""
    with before():
        lake.write("rewritten", pl.DataFrame({"k": [1], "v": _of(pl.Int8, 1)}))
        lake.write("rewritten", pl.DataFrame({"k": [2], "v": _of(pl.Int8, 2)}))
    assert lake.exact("rewritten") == [None, None]

    lake.write("rewritten", pl.DataFrame({"k": [1], "v": _of(pl.Int8, 9)}), keys=["k"])
    lake.writer.compact(role_name=ROLE, simple_name="rewritten", force_tombstones=True, small_only=False)

    recorded = lake.exact("rewritten")
    assert recorded and all(text == "INT32 INT(8,signed)" for text in recorded), recorded
    assert lake.both_ways("SELECT k, v FROM rewritten ORDER BY k").rows() == [(1, 9), (2, 2)]


# ---------------------------------------------------------------------------
# The column over a table's life
# ---------------------------------------------------------------------------

def test_the_column_is_carried_through_deletes_upserts_and_a_compaction(lake):
    lake.column("life", [_of(pl.Int16, n) for n in range(1, 6)])
    assert lake.exact("life") == ["INT32 INT(16,signed)"] * 5

    lake.write("life", pl.DataFrame({"k": [2]}), keys=["k"], delete_only=True)
    lake.write("life", pl.DataFrame({"k": [3], "v": _of(pl.Int16, 30)}), keys=["k"])
    described = lake.statistics("life")
    files = {r["file"] for r in lake.snapshot("life")["resources"]}
    assert set(described["file_path"].to_list()) == files
    assert set(described["exact_type"].to_list()) == {"INT64", "INT32 INT(16,signed)"}

    lake.writer.compact(role_name=ROLE, simple_name="life", force_tombstones=True, small_only=False)
    described = lake.statistics("life")
    files = {r["file"] for r in lake.snapshot("life")["resources"]}
    assert set(described["file_path"].to_list()) == files
    assert set(described["exact_type"].to_list()) == {"INT64", "INT32 INT(16,signed)"}
    assert lake.both_ways("SELECT k, v FROM life ORDER BY k").rows() == [(1, 1), (3, 30), (4, 4), (5, 5)]


def test_show_stats_has_the_column(lake):
    lake.column("shown", [_of(pl.Int8, 1)])

    frame = lake.read("SHOW STATS shown")

    assert list(frame.columns) == list(processing.STATS_SCHEMA)
    assert dict(zip(frame["column_name"], frame["exact_type"])) == {"k": "INT64", "v": "INT32 INT(8,signed)"}

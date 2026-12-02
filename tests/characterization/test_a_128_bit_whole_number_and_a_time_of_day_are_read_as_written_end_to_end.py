"""
A 128-bit whole number and a time of day are read as they were written, through
the public writer and reader.

* A polars ``Int128`` column was written as sixteen bytes with nothing that
  says they are a number.  The write succeeded; ``SELECT x`` returned
  ``b'\\x05\\x00...'`` for 5, and ``WHERE x = 5`` and ``sum(x)`` were errors.
  It is stored as ``DECIMAL(38, 0)`` now; a number of more than 38 digits is
  refused.  (``supertable/tests/test_a_128_bit_whole_number_is_stored_as_a_decimal.py``)

* A polars ``Time`` counts nanoseconds; the engine reads a time of day to the
  microsecond.  ``1 ns`` after midnight was stored, read back as midnight, and
  counted with midnight by a read, while a keyed write on the column at
  midnight replaced one row.  A time off the microsecond is refused.
  (``supertable/tests/test_a_time_of_day_finer_than_a_microsecond_is_refused.py``)
"""
from __future__ import annotations

import importlib
import io
import uuid
from decimal import Decimal

import polars as pl
import pytest

from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.simple_table import SimpleTable
from supertable.super_table import SuperTable
from tests.characterization.raw_files_oracle import ORG

data_writer = importlib.import_module("supertable.data_writer")

ROLE = "superadmin"
MOST = 10 ** 38 - 1

needs_128_bits = pytest.mark.skipif(not hasattr(pl, "Int128"), reason="this polars has no 128-bit whole numbers")


class Lake:
    def __init__(self):
        self.sup = f"wide_{uuid.uuid4().hex[:10]}"
        self.super_table = SuperTable(self.sup, ORG)
        self.writer = DataWriter(super_name=self.sup, organization=ORG)

    def write(self, table, frame, keys=(), **options):
        """What ``write`` returns: (columns, rows, inserted, deleted)."""
        return tuple(self.writer.write(role_name=ROLE, simple_name=table, data=frame,
                                       overwrite_columns=list(keys), **options))

    def execute(self, sql):
        return DataReader(super_name=self.sup, organization=ORG, query=sql).execute(
            role_name=ROLE, engine=engine.DUCKDB)

    def read(self, sql) -> pl.DataFrame:
        frame, status, message = self.execute(sql)
        assert str(status).endswith("OK"), f"{message} :: {sql}"
        return frame

    def answered(self, sql) -> bool:
        return str(self.execute(sql)[1]).endswith("OK")

    def stored(self, table) -> list:
        """The table's files, each as polars reads it."""
        snapshot = SimpleTable(self.super_table, table).get_simple_table_snapshot()[0]
        return [pl.read_parquet(io.BytesIO(self.super_table.storage.read_bytes(resource["file"])))
                for resource in snapshot["resources"]]


@pytest.fixture
def lake():
    return Lake()


# ---------------------------------------------------------------------------
# A 128-bit whole number
# ---------------------------------------------------------------------------

def wide(first, values, kind=None) -> pl.DataFrame:
    return pl.DataFrame({"id": list(range(first, first + len(values))),
                         "x": pl.Series(values, dtype=kind or pl.Int128)})


@needs_128_bits
def test_the_numbers_are_read_back_as_numbers(lake):
    assert lake.write("n", wide(1, [5, -1, 2 ** 100, None])) == (2, 4, 4, 0)

    frame = lake.read("SELECT id, x FROM n ORDER BY id")

    # each was sixteen bytes: b'\x05\x00...', b'\xff\xff...'
    assert frame.rows() == [(1, Decimal(5)), (2, Decimal(-1)), (3, Decimal(2 ** 100)), (4, None)]
    assert lake.read("SELECT id FROM n WHERE x = 5").rows() == [(1,)]                    # a conversion error
    assert lake.read("SELECT id FROM n WHERE x > 5 ORDER BY id").rows() == [(3,)]
    assert lake.read("SELECT sum(x) AS s FROM n").rows() == [(Decimal(2 ** 100 + 4),)]   # a binder error
    assert lake.read("SELECT typeof(x) AS t FROM n LIMIT 1").rows() == [("DECIMAL(38,0)",)]
    assert [file.schema["x"] for file in lake.stored("n")] == [pl.Decimal(38, 0)]


@needs_128_bits
def test_a_keyed_write_and_a_read_take_the_column_for_the_same_numbers(lake):
    lake.write("n", wide(1, [5, -1, 2 ** 100]))

    assert lake.write("n", wide(9, [5]), keys=["x"])[2:] == (1, 1)
    assert lake.write("n", wide(0, [2 ** 100]).select("x"), keys=["x"], delete_only=True)[3] == 1

    assert lake.read("SELECT id, x FROM n ORDER BY id").rows() == [(2, -1), (9, 5)]
    assert lake.read("SELECT count(*) AS c FROM n WHERE x = 5").rows() == [(1,)]


@needs_128_bits
@pytest.mark.skipif(not hasattr(pl, "UInt128"), reason="this polars has no unsigned 128-bit whole numbers")
def test_an_unsigned_one_and_one_inside_a_list(lake):
    lake.write("u", wide(1, [5, MOST], kind=pl.UInt128))
    lake.write("l", pl.DataFrame({"id": [1, 2], "l": pl.Series([[1, 2 ** 100], None], dtype=pl.List(pl.Int128))}))

    assert lake.read("SELECT id, x FROM u ORDER BY id").rows() == [(1, Decimal(5)), (2, Decimal(MOST))]
    assert lake.read("SELECT id, l FROM l ORDER BY id").rows() == [(1, [Decimal(1), Decimal(2 ** 100)]), (2, None)]
    assert lake.read("SELECT id FROM l WHERE list_contains(l, 1)").rows() == [(1,)]


@needs_128_bits
@pytest.mark.parametrize("value", [MOST + 1, -(MOST + 1), 2 ** 127 - 1])
def test_a_number_of_more_than_38_digits_is_refused_and_nothing_is_written(lake, value):
    with pytest.raises(ValueError, match="Column 'x' holds a whole number of more than 38 digits"):
        lake.write("n", wide(1, [5, value]))

    assert not lake.answered("SELECT * FROM n")              # no table was made
    assert lake.write("n", wide(1, [5, MOST])) == (2, 2, 2, 0)
    assert lake.read("SELECT x FROM n ORDER BY id").rows() == [(Decimal(5),), (Decimal(MOST),)]


@needs_128_bits
def test_a_table_whose_files_hold_the_raw_bytes_is_left_as_it_is(lake, monkeypatch):
    """Bytes and decimals are not one column to the engine: a file of each
    in one table makes every read of the column an error.  A table written
    before is not given a file of the other kind."""
    with monkeypatch.context() as as_before:
        as_before.setattr(data_writer, "_wide_whole_numbers_as_decimals", lambda frame: frame)
        lake.write("old", wide(1, [5, 7]))
    assert lake.read("SELECT x FROM old ORDER BY id").schema["x"] == pl.Binary

    with pytest.raises(ValueError, match="Column 'x' is held by this table's files as raw 128-bit whole numbers"):
        lake.write("old", wide(3, [9]))
    with pytest.raises(ValueError, match="raw 128-bit whole numbers"):
        lake.write("old", wide(1, [5]), keys=["x"])

    # the table is as it was, and takes what does not bring the column
    assert lake.read("SELECT id FROM old ORDER BY id").rows() == [(1,), (2,)]
    assert len(lake.stored("old")) == 1
    assert lake.write("old", pl.DataFrame({"id": [3], "note": ["n"]}))[2] == 1
    assert lake.write("old", pl.DataFrame({"id": [1]}), keys=["id"], delete_only=True)[3] == 1
    assert lake.read("SELECT id, x IS NULL AS no_x FROM old ORDER BY id").rows() == [(2, False), (3, True)]


def test_a_frame_without_such_a_column_is_written_as_before(lake):
    lake.write("d", pl.DataFrame({"id": [1, 2], "x": pl.Series([Decimal(5), Decimal(2 ** 100)], dtype=pl.Decimal(38, 0)),
                                  "n": [7, 8]}))

    assert lake.read("SELECT id, x, n FROM d ORDER BY id").rows() == [(1, Decimal(5), 7), (2, Decimal(2 ** 100), 8)]
    assert dict(lake.stored("d")[0].schema)["n"] == pl.Int64


# ---------------------------------------------------------------------------
# A time of day
# ---------------------------------------------------------------------------

LAST = 86_399_999_999_999                # the last nanosecond of a day
MIDNIGHT, ONE_MICRO, LAST_MICRO = 0, 1_000, LAST - 999


def times(first, nanoseconds) -> pl.DataFrame:
    return pl.DataFrame({"id": list(range(first, first + len(nanoseconds)))}).with_columns(
        pl.Series("t", nanoseconds, dtype=pl.Int64).cast(pl.Time))


@pytest.mark.parametrize("nanoseconds", [[0, 1, LAST_MICRO], [LAST], [500, None]])
def test_a_time_finer_than_a_microsecond_is_refused_and_nothing_is_written(lake, nanoseconds):
    with pytest.raises(ValueError, match="Column 't' holds a time of day finer than a microsecond"):
        lake.write("tm", times(1, nanoseconds))             # was stored, and read back cut to microseconds

    assert not lake.answered("SELECT * FROM tm")


def test_times_on_the_microsecond_are_read_as_written_and_keyed_as_read(lake):
    given = [MIDNIGHT, ONE_MICRO, LAST_MICRO, None]
    assert lake.write("tm", times(1, given)) == (2, 4, 4, 0)

    frame = lake.read("SELECT id, t FROM tm ORDER BY id")
    assert frame["t"].cast(pl.Int64).to_list() == given
    assert lake.read("SELECT count(*) AS c FROM tm WHERE t = TIME '00:00:00'").rows() == [(1,)]

    # the writer and a read name the same row by the same time
    assert lake.write("tm", times(7, [MIDNIGHT]), keys=["t"])[2:] == (1, 1)
    assert lake.read("SELECT id FROM tm ORDER BY id").rows() == [(2,), (3,), (4,), (7,)]
    assert lake.read("SELECT id FROM tm WHERE t = TIME '00:00:00'").rows() == [(7,)]


def test_a_keyed_write_that_brings_such_a_time_is_refused_and_a_delete_may_name_one(lake):
    lake.write("tm", times(1, [MIDNIGHT, ONE_MICRO]))

    with pytest.raises(ValueError, match="finer than a microsecond"):
        lake.write("tm", times(9, [1]), keys=["t"])
    # a delete stores nothing: it names no row here, and is no error
    assert lake.write("tm", times(0, [1]).select("t"), keys=["t"], delete_only=True)[3] == 0
    assert lake.write("tm", times(0, [ONE_MICRO]).select("t"), keys=["t"], delete_only=True)[3] == 1

    assert lake.read("SELECT id FROM tm ORDER BY id").rows() == [(1,)]

"""
Smaller things of a write and of a read, through the public writer and reader:
what cannot be stored or returned as it is is refused in words the caller can
read, and nothing is left behind.

``supertable/tests/test_a_frame_that_cannot_be_stored_as_given_is_refused.py``
and ``supertable/engine/tests/test_a_result_is_not_changed_on_its_way_to_a_frame.py``
say what each was:

* a column without a name was stored under a name of the library's making;
* an Arrow DECIMAL of more than 38 digits ended the write in a panic;
* an "upsert" keyed on ``__rowid__`` inserted its rows beside the ones it named;
* a version column that is a list or a struct ended the write in the engine's
  own error;
* a delete as the first write of a name created an empty table no read could
  read;
* a NULL MAP in a result came back as an empty list, a TIME of 24:00:00 as
  NULL, a BIGNUM as raw bytes;
* a table named in upper case made ``execute`` raise a key's error, where any
  other unknown name is an error status.
"""
from __future__ import annotations

import decimal
import uuid

import polars as pl
import pyarrow as pa
import pytest

import supertable.processing as processing
from supertable.data_reader import DataReader, Status
from supertable.data_writer import DataWriter
from supertable.engine.engine_enum import Engine
from supertable.redis_catalog import RedisCatalog
from supertable.super_table import SuperTable
from tests.characterization.raw_files_oracle import ORG

ROLE = "superadmin"


class Lake:
    def __init__(self):
        self.sup = f"small_{uuid.uuid4().hex[:10]}"
        SuperTable(self.sup, ORG)
        self.writer = DataWriter(super_name=self.sup, organization=ORG)

    def write(self, table, data, keys=(), **options):
        return tuple(self.writer.write(role_name=ROLE, simple_name=table, data=data,
                                       overwrite_columns=list(keys), **options))

    def execute(self, sql):
        return DataReader(super_name=self.sup, organization=ORG, query=sql).execute(
            role_name=ROLE, engine=Engine.DUCKDB)

    def rows(self, sql) -> list:
        frame, status, message = self.execute(sql)
        assert status is Status.OK, message
        return frame.rows()

    def refusal(self, sql) -> str:
        frame, status, message = self.execute(sql)
        assert status is Status.ERROR and frame.height == 0, frame.rows()
        return str(message)

    def is_no_table(self, table) -> bool:
        return (RedisCatalog().get_leaf(ORG, self.sup, table) is None
                and "Table not found" in self.refusal(f"SELECT * FROM {table}"))


@pytest.fixture
def lake():
    return Lake()


# ---------------------------------------------------------------------------
# The write
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("frame", [
    pa.table({"": [1, 2], "v": ["a", "b"]}), pl.DataFrame({"": [1, 2], "v": ["a", "b"]}),
], ids=["Arrow", "polars"])
def test_a_column_without_a_name_is_refused_and_no_table_is_made(lake, frame):
    with pytest.raises(ValueError, match="A column has no name"):
        lake.write("t", frame)                               # stored as column_0, or C0

    assert lake.is_no_table("t")


def test_a_decimal_of_more_than_38_digits_is_refused_and_no_table_is_made(lake):
    table = pa.table({"id": pa.array([0, 1], pa.int64()),
                      "x": pa.array([decimal.Decimal("1.5"), None], pa.decimal256(20, 2))})

    with pytest.raises(ValueError, match="Column 'x' is a DECIMAL of more than 38 digits"):
        lake.write("t", table)                               # a panic, which is no Exception

    assert lake.is_no_table("t")
    assert lake.write("t", pl.DataFrame({"id": [0]}))[2] == 1


@pytest.mark.parametrize("system", [processing.ROWID_COL, processing.TIMESTAMP_COL])
def test_a_write_keyed_on_a_column_the_writer_gives_is_refused(lake, system):
    lake.write("t", pl.DataFrame({"k": [1, 2]}))

    with pytest.raises(ValueError, match="given to every row by the writer"):
        lake.write("t", pl.DataFrame({system: [1], "k": [9]}), keys=[system])           # (.., 1, 0): k = 9 beside 1 and 2

    assert lake.rows("SELECT k FROM t ORDER BY k") == [(1,), (2,)]


def test_a_delete_keyed_on_the_row_id_deletes_that_row(lake):
    lake.write("t", pl.DataFrame({"k": [1, 2]}))

    assert lake.write("t", pl.DataFrame({processing.ROWID_COL: [1]}), keys=[processing.ROWID_COL],
                      delete_only=True)[3] == 1
    assert lake.rows("SELECT k FROM t ORDER BY k") == [(2,)]


@pytest.mark.parametrize("old, new", [([1], [2]), ({"a": 1}, {"a": 2})], ids=["a list", "a struct"])
def test_a_version_that_is_a_list_or_a_struct_is_not_comparable(lake, old, new):
    lake.write("t", pl.DataFrame({"k": [1], "v": [old]}))

    with pytest.raises(processing.VersionNotComparable, match="is no version"):
        lake.write("t", pl.DataFrame({"k": [1], "v": [new]}), keys=["k"], newer_than="v")

    assert lake.rows("SELECT count(*) AS n FROM t") == [(1,)]


@pytest.mark.parametrize("keys", [["k"], []], ids=["a delete by key", "a delete of everything"])
def test_a_delete_as_the_first_write_of_a_name_makes_no_table(lake, keys):
    done = lake.write("t", pl.DataFrame({"k": [1]}), keys=keys, delete_only=True)

    assert done[1:] == (0, 0, 0)
    assert lake.is_no_table("t")                             # an empty table without a schema
    assert lake.write("t", pl.DataFrame({"k": [1]}))[2] == 1
    assert lake.rows("SELECT k FROM t") == [(1,)]


# ---------------------------------------------------------------------------
# The read
# ---------------------------------------------------------------------------

@pytest.fixture
def table(lake):
    lake.write("n", pl.DataFrame({"k": [1, 2], "v": ["a", "b"]}))
    return lake


def test_a_null_map_in_a_result_is_null(table):
    assert table.rows("SELECT CAST(NULL AS MAP(VARCHAR, INTEGER)) AS m, MAP {'a': 1} AS n2 FROM n WHERE k = 1") == [
        (None, [{"key": "a", "value": 1}])]                  # ([], ...)
    assert table.rows("SELECT histogram(k) FILTER (WHERE k < 0) AS h FROM n") == [(None,)]


def test_a_time_of_24_hours_and_a_bignum_are_refused(table):
    late = table.refusal("SELECT CAST('24:00:00' AS TIME) AS late, k FROM n WHERE k = 1")      # (None, 1)
    big = table.refusal("SELECT 12345678901234567890123456789012345678901234567890::BIGNUM AS big FROM n")

    assert "column 'late' of the result holds the time of day 24:00:00" in late
    assert "column 'big' of the result is of a type that has no form outside the engine" in big
    assert table.rows("SELECT CAST('23:59:59' AS TIME)::VARCHAR AS t FROM n WHERE k = 1") == [("23:59:59",)]


@pytest.mark.parametrize("sql", ["SELECT k FROM N", 'SELECT k FROM "N"', "SELECT k FROM n JOIN Other o ON o.k = n.k"])
def test_a_table_named_in_upper_case_is_not_found(table, sql):
    assert "Table not found" in table.refusal(sql)           # raised: Invalid Redis key segment for 'simple'


def test_a_lake_named_in_upper_case_is_not_found(table):
    assert "SuperTable not found" in table.refusal(f"SELECT k FROM {table.sup.upper()}.n")
    assert table.rows("SELECT k FROM n ORDER BY k") == [(1,), (2,)]

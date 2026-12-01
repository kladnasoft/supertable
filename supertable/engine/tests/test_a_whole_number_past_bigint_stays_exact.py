"""
A whole number too large for a BIGINT comes back exact.

DuckDB types ``SUM`` of an integer column as ``DECIMAL(38, 0)``.  The result
conversion turns such a column into ``int64``, which is what callers expect of
a sum of whole numbers.  A value past 2**63 does not fit, and the whole column
was then turned into ``float64``: ``SUM`` of 2**62 + 1 and 2**62 + 2 is
9223372036854775811 and came back as 9.223372036854776e18 (an audit of 3.5.9).
The column now stays the decimal it is.

And the type of an emptied table's columns: a typed relation without rows is
built from the types the snapshot records, as polars writes them.
"""
from __future__ import annotations

from decimal import Decimal

import polars as pl
import pyarrow as pa
import pytest

from supertable.engine.arrow_result import batches_to_polars, normalize_arrow_types
from supertable.engine.engine_common import duckdb_type_for_polars

WIDE = pa.decimal128(38, 0)
PAST = 2 ** 63 + 3


def _table(**columns) -> pa.Table:
    return pa.table({name: pa.array(values, type=kind) for name, (values, kind) in columns.items()})


def test_a_value_that_fits_is_a_bigint():
    out = normalize_arrow_types(_table(total=([Decimal(2 ** 53 + 1), None], WIDE)))

    assert out.schema.field("total").type == pa.int64()
    assert out.column("total").to_pylist() == [2 ** 53 + 1, None]


def test_a_value_past_it_stays_the_decimal_it_is():
    out = normalize_arrow_types(_table(total=([Decimal(PAST)], WIDE)))

    assert out.schema.field("total").type == WIDE
    assert out.column("total").to_pylist() == [Decimal(PAST)]
    assert float(PAST) != PAST, "which a float64 does not hold"


def test_only_the_column_that_does_not_fit_stays_a_decimal():
    out = normalize_arrow_types(_table(
        big=([Decimal(PAST), Decimal(1)], WIDE),
        small=([Decimal(7), None], WIDE),
        money=([Decimal("1.25"), Decimal("2.50")], pa.decimal128(12, 2)),
        name=(["a", "b"], pa.string()),
    ))

    assert [str(f.type) for f in out.schema] == [
        "decimal128(38, 0)", "int64", "decimal128(12, 2)", "string"]
    assert out.column("big").to_pylist() == [Decimal(PAST), Decimal(1)]
    assert out.column("small").to_pylist() == [7, None]
    assert out.schema.names == ["big", "small", "money", "name"]


def test_the_frame_holds_it_exactly():
    table = _table(total=([Decimal(PAST)], WIDE), n=([Decimal(2)], WIDE))

    frame = batches_to_polars(table.to_batches(), table.schema)

    assert frame.rows() == [(Decimal(PAST), 2)]
    assert frame.schema["n"] == pl.Int64 and str(frame.schema["total"]).startswith("Decimal")


def test_negative_past_the_other_end_too():
    low = -(2 ** 63) - 5
    out = normalize_arrow_types(_table(total=([Decimal(low)], WIDE)))

    assert out.column("total").to_pylist() == [Decimal(low)]


# ---------------------------------------------------------------------------
# The types of a relation without rows
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("recorded, expected", [
    ("Decimal(precision=18, scale=2)", "DECIMAL(18,2)"),
    ("Decimal(precision=38, scale=0)", "DECIMAL(38,0)"),
    ("Decimal(precision=None, scale=4)", "DECIMAL(38,4)"),
    ("Decimal(18, 2)", "DECIMAL(18,2)"),
    ("Decimal( 9 , 3 )", "DECIMAL(9,3)"),
    ("Decimal", "DECIMAL(38,9)"),
    ("Datetime(time_unit='us', time_zone=None)", "TIMESTAMP"),
    ("Datetime(time_unit='ms', time_zone=None)", "TIMESTAMP"),
    ("Datetime(time_unit='ns', time_zone=None)", "TIMESTAMP_NS"),
    ("Datetime(time_unit='us', time_zone='UTC')", "TIMESTAMPTZ"),
    ("Datetime(time_unit='ns', time_zone='Europe/Budapest')", "TIMESTAMPTZ"),
    ("Int64", "BIGINT"), ("UInt64", "UBIGINT"), ("Float32", "FLOAT"), ("String", "VARCHAR"),
    ("Date", "DATE"), ("Boolean", "BOOLEAN"), ("", "VARCHAR"), (None, "VARCHAR"),
])
def test_a_recorded_type_is_the_type_the_files_were_read_as(recorded, expected):
    assert duckdb_type_for_polars(recorded) == expected


@pytest.mark.parametrize("dtype", [
    pl.Decimal(18, 2), pl.Decimal(38, 0), pl.Decimal(None, 3), pl.Datetime("ns"), pl.Datetime("us", "UTC"),
    pl.Datetime("ms"), pl.Int8, pl.UInt64, pl.Float32, pl.String, pl.Date, pl.Time, pl.Boolean,
    pl.List(pl.Int64), pl.Struct({"a": pl.Int64}), pl.Duration("us"), pl.Binary,
])
def test_every_type_polars_names_gets_a_type_duckdb_knows(dtype):
    """As ``SimpleTable.update`` records them: the text of the polars type."""
    import duckdb

    kind = duckdb_type_for_polars(str(dtype))

    duckdb.connect().execute(f"SELECT CAST(NULL AS {kind}) AS c WHERE 1=0").fetchall()


def test_the_decimal_polars_writes_is_the_decimal_that_is_read_back():
    import duckdb

    for precision, scale in ((18, 2), (9, 0), (38, 10), (5, 5)):
        kind = duckdb_type_for_polars(str(pl.Decimal(precision, scale)))
        described = duckdb.connect().execute(f"SELECT typeof(CAST(NULL AS {kind}))").fetchone()[0]
        assert described == f"DECIMAL({precision},{scale})"

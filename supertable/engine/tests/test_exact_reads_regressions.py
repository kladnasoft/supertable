from decimal import Decimal
from unittest.mock import Mock

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from supertable.engine import arrow_result
from supertable.engine.arrow_result import NoPythonValue, as_python, batches_to_polars
from supertable.engine.decimal_scan import decimal_projections
from supertable.engine.duckdb import _refuse_time_with_zone
from supertable.engine.engine_common import create_reflection_table, create_reflection_view


@pytest.mark.parametrize("create", [create_reflection_table, create_reflection_view])
@pytest.mark.parametrize("legacy", [False, True])
def test_decimal_files_with_three_scales_keep_all_their_digits(tmp_path, create, legacy):
    files = []
    metadata = {}
    for row_id, amount in enumerate(["1.10", "1.104", "1.1049"], 1):
        scale = -Decimal(amount).as_tuple().exponent
        path = str(tmp_path / f"part{row_id}.parquet")
        kind = pa.list_(pa.struct([pa.field("rate", pa.decimal128(38, scale))]))
        value = pa.array([[{"rate": Decimal(amount)}]], type=kind)
        pq.write_table(pa.table({"id": [row_id], "value": value}), path)
        files.append(path)
        metadata[path] = (path, None if legacy else (
            ("id", "INT64", "", "INT64"),
            ("value.list.element.rate", "FIXED_LEN_BYTE_ARRAY", "DECIMAL",
             f'FIXED_LEN_BYTE_ARRAY(16) DECIMAL(38,{scale}) in ["value",0,"rate"]'),
        ))

    with duckdb.connect() as con:
        # A current layout can be planned without a connection or a footer.
        options = decimal_projections(con if legacy else None, None, files, metadata)
        create(con, "reflection", files, decimal_projections=options)
        assert con.execute("SELECT id, value[1].rate FROM reflection ORDER BY id").fetchall() == [
            (1, Decimal("1.10")), (2, Decimal("1.104")), (3, Decimal("1.1049")),
        ]


@pytest.mark.parametrize("sql", [
    "SELECT [TIMETZ '12:00:00+02'] AS observed",
    "SELECT struct_pack(key := TIMETZ '12:00:00+02') AS observed",
    "SELECT CAST(NULL AS TIMETZ) AS observed WHERE false",
])
def test_time_with_zone_is_refused_before_arrow_export(sql):
    with duckdb.connect() as con:
        with pytest.raises(ValueError, match="'observed'.*TIME WITH TIME ZONE.*VARCHAR"):
            _refuse_time_with_zone(con.execute(sql).description)
        _refuse_time_with_zone(con.execute("SELECT TIME '12:00:00'").description)


@pytest.mark.parametrize("sql", [
    "SELECT DATE 'infinity' AS observed",
    "SELECT [TIMESTAMP_NS '-infinity'] AS observed",
    "SELECT struct_pack(when_ := TIMESTAMP_S 'infinity') AS observed",
])
def test_temporal_infinity_is_refused_before_frame_conversion(sql):
    with duckdb.connect() as con:
        table = con.execute(sql).to_arrow_table()
    with pytest.raises(ValueError, match="'observed'.*infinity"):
        batches_to_polars(table.to_batches(), table.schema)


def test_only_python_conversion_refuses_a_finite_far_date():
    with duckdb.connect() as con:
        table = con.execute("SELECT DATE '10000-01-01' AS observed").to_arrow_table()
    frame = batches_to_polars(table.to_batches(), table.schema)
    assert frame["observed"].to_arrow().cast(pa.int32()).to_pylist() == [2932897]
    with pytest.raises(NoPythonValue, match="'observed'.*Python cannot represent"):
        as_python(frame)


def test_buffered_read_checks_union_schema_before_nested_value_validation(monkeypatch):
    choice = pa.UnionArray.from_sparse(
        pa.array([0], type=pa.int8()), [pa.array([1])], field_names=["number"],
    )
    observed = pa.StructArray.from_arrays([choice], names=["choice"])
    batch = pa.record_batch({"observed": observed})
    inspect_values = Mock(side_effect=AssertionError("only the schema should be inspected"))
    monkeypatch.setattr(arrow_result, "refuse_wide_numbers_inside", inspect_values)

    with pytest.raises(ValueError, match="'observed'.*cannot be returned as a frame"):
        batches_to_polars([batch])
    inspect_values.assert_not_called()


def test_materialize_refuses_union_schema_before_fetching_batches():
    kind = pa.sparse_union([pa.field("number", pa.int64())])
    schema = pa.schema([pa.field("observed", pa.struct([pa.field("choice", kind)]))])
    handle = Mock(schema_as_read=schema)
    handle.batches_as_read.side_effect = AssertionError("no batches should be fetched")

    with pytest.raises(ValueError, match="'observed'.*cannot be returned as a frame"):
        arrow_result.materialize(handle)
    handle.batches_as_read.assert_not_called()
    handle.close.assert_called_once_with()

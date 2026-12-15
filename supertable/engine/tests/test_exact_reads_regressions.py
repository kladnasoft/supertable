from decimal import Decimal
from unittest.mock import Mock

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from supertable.engine import arrow_result
from supertable.engine.arrow_result import NoPythonValue, as_python, batches_to_polars
from supertable.engine.decimal_scan import _describe, decimal_projections
from supertable.engine.duckdb import _refuse_time_with_zone
from supertable.engine.engine_common import create_reflection_table, create_reflection_view


@pytest.mark.parametrize("create", [create_reflection_table, create_reflection_view])
@pytest.mark.parametrize("records", ["current", "legacy", "unknown"])
@pytest.mark.parametrize("columns", [None, ["id", "VALUE"]])
def test_decimal_files_with_three_scales_keep_all_their_digits(tmp_path, create, records, columns):
    files = []
    metadata = {}
    for row_id, amount in enumerate(["1.10", "1.104", "1.1049"], 1):
        scale = -Decimal(amount).as_tuple().exponent
        path = str(tmp_path / f"part{row_id}.parquet")
        kind = pa.list_(pa.struct([pa.field("rate", pa.decimal128(38, scale))]))
        value = pa.array([[{"rate": Decimal(amount)}]], type=kind)
        pq.write_table(pa.table({"id": [row_id], "value": value}), path)
        files.append(path)
        if records == "current":
            leaves = (
                ("id", "INT64", "", "INT64"),
                ("value.list.element.rate", "FIXED_LEN_BYTE_ARRAY", "DECIMAL",
                 f'FIXED_LEN_BYTE_ARRAY(16) DECIMAL(38,{scale}) in ["value",0,"rate"]'),
            )
        elif records == "legacy":
            leaves = (
                ("id", "INT64", "", ""),
                ("value.list.element.rate", "FIXED_LEN_BYTE_ARRAY", "DECIMAL" if row_id % 2 else "", ""),
            )
        else:
            leaves = None
        metadata[path] = (path, leaves)

    with duckdb.connect() as con:
        # A current layout can be planned without a connection or a footer.
        options = decimal_projections(None if records == "current" else con, None, files, metadata, columns=columns)
        assert options
        create(con, "reflection", files, columns=columns, decimal_projections=options)
        assert con.execute("SELECT id, value[1].rate FROM reflection ORDER BY id").fetchall() == [
            (1, Decimal("1.10")), (2, Decimal("1.104")), (3, Decimal("1.1049")),
        ]
    if records != "unknown":
        assert decimal_projections(None, None, files, metadata, columns=["id"]) == {}


def test_flat_legacy_decimal_footers_use_batched_schema_queries(tmp_path):
    paths = [str(tmp_path / f"part{index}.parquet") for index in range(257)]
    batches = []

    def parquet_schema(statement, parameters):
        assert "parquet_schema" in statement
        batch, = parameters
        batches.append(batch)
        rows = [row for path in batch for row in (
            (path, "schema", 2, None), (path, "id", 0, "BIGINT"), (path, "value", 0, "DECIMAL(38,2)"),
        )]
        return Mock(fetchall=Mock(return_value=rows))

    connection = Mock(execute=Mock(side_effect=parquet_schema),
                      from_parquet=Mock(side_effect=AssertionError("unexpected per-file schema read")))
    layouts = _describe(connection, None, {path: path for path in paths}, presigned=False, log_prefix="")
    assert batches == [paths[:128], paths[128:256], paths[256:]]
    assert list(layouts) == paths and all(layout[1].decimal == (38, 2) for layout in layouts.values())
    connection.from_parquet.assert_not_called()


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


@pytest.mark.parametrize("kind,bits", [
    (pa.date32(), 32),
    (pa.timestamp("us"), 64),
    (pa.timestamp("ns"), 64),
])
def test_n03_signed_minimum_is_finite_beside_duckdb_infinity(kind, bits):
    integer = pa.int32() if bits == 32 else pa.int64()
    minimum = -(2 ** (bits - 1))
    limits = pa.array([minimum, minimum + 1], integer).cast(kind)
    batch = pa.record_batch({"observed": limits.slice(0, 1)})
    frame = batches_to_polars([batch])
    assert frame["observed"].to_arrow().cast(integer).to_pylist() == [minimum]

    nested = pa.StructArray.from_arrays([limits], names=["stamp"])
    with pytest.raises(ValueError, match="'observed'.*-infinity"):
        batches_to_polars([pa.record_batch({"observed": nested})])


@pytest.mark.parametrize("kind", ["Int128", "UInt128"])
def test_n07_an_empty_legacy_table_binds_its_wide_integer_column(kind):
    with duckdb.connect() as con:
        create_reflection_view(con, "old", [], column_types={"value": kind})
        assert con.execute("SELECT COUNT(*) FROM old").fetchone() == (0,)
        result = con.execute("SELECT * FROM old")
        assert str(result.description[0][1]) == "DECIMAL(38,0)"
        assert result.fetchall() == []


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

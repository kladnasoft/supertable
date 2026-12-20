"""PERF-P2: query_sql consumes guarded Arrow batches without a Polars result."""

from datetime import timedelta
from decimal import Decimal
from unittest.mock import MagicMock, patch

import polars as pl
import pyarrow as pa
import pytest

from supertable.data_reader import DataReader, Status, query_sql
from supertable.tests.query_stream_double import QueryStream, set_query_result


def _run(reader):
    with patch("supertable.data_reader.DataReader", return_value=reader):
        return query_sql("org", "lake", "SELECT * FROM t", 37, MagicMock(), "role")


def test_query_sql_uses_stream_and_forwards_the_row_cap():
    reader = MagicMock()
    handle = set_query_result(reader, pl.DataFrame({"id": [1, 2]}))
    reader.execute.side_effect = AssertionError("duplicate buffered path was used")
    columns, rows, metadata = _run(reader)
    assert columns == ["id"] and rows == [[1], [2]]
    assert metadata == [{"name": "id", "type": "Int64", "nullable": True}]
    assert reader.stream.call_args.kwargs["row_cap"] == 37
    reader.execute.assert_not_called()
    assert handle.closed == 1


def test_duplicate_names_and_empty_schema_are_preserved():
    table = pa.Table.from_arrays(
        [pa.array([1]), pa.array([2]), pa.array([3])], names=["id", "id", "id_1"],
    )
    reader = MagicMock()
    reader.stream.return_value = QueryStream(table)
    columns, rows, metadata = _run(reader)
    assert columns == ["id", "id_2", "id_1"]
    assert rows == [[1, 2, 3]]
    assert [item["type"] for item in metadata] == ["Int64"] * 3

    empty = MagicMock()
    empty.stream.return_value = QueryStream(pa.table({"event": pa.array([], type=pa.timestamp("ns"))}))
    columns, rows, metadata = _run(empty)
    assert columns == ["event"] and rows == []
    assert metadata[0]["type"] == "Datetime(time_unit='ns', time_zone=None)"
    assert empty.stream.return_value.closed == 1


def test_scale_zero_decimals_keep_the_old_whole_result_semantics():
    # A value past int64 arrives after the first two-row batch. The old
    # buffered path kept this entire column exact as Decimal, not just its tail.
    table = pa.Table.from_arrays([pa.array(
        [Decimal(1), Decimal(2), Decimal(2 ** 63)], type=pa.decimal128(38, 0),
    )], names=["total"])
    reader = MagicMock()
    reader.stream.return_value = QueryStream(table)
    _, rows, metadata = _run(reader)
    assert rows == [[Decimal(1)], [Decimal(2)], [Decimal(2 ** 63)]]
    assert metadata[0]["type"] == "Decimal(precision=38, scale=0)"


def test_interval_and_nested_nonfinite_values_keep_the_transport_contract():
    table = pa.table({
        "duration": pa.array([timedelta(days=1, microseconds=2)], type=pa.duration("us")),
        "nested": pa.array([[float("nan"), None, float("inf"), float("-inf")]],
                           type=pa.list_(pa.float64())),
    })
    reader = MagicMock()
    reader.stream.return_value = QueryStream(table)
    _, rows, metadata = _run(reader)
    assert rows[0][0] == timedelta(days=1, microseconds=2)
    assert rows[0][1] == [
        {"$number": "nan"}, None, {"$number": "+inf"}, {"$number": "-inf"},
    ]
    assert metadata[0]["type"] == "Duration(time_unit='us')"


def test_conversion_failure_and_stream_failure_always_close():
    for failure in (ValueError("conversion failed"), RuntimeError("stream failed")):
        reader = MagicMock()
        handle = QueryStream(pa.table({"id": [1, 2, 3]}), failure=failure)
        reader.stream.return_value = handle
        with pytest.raises(RuntimeError, match="Query execution failed"):
            _run(reader)
        assert handle.closed == 1


def test_data_reader_stream_forwards_row_cap_to_the_same_query_pipeline():
    reader = DataReader.__new__(DataReader)
    handle = QueryStream(pa.table({"id": [1]}))

    def run(**kwargs):
        assert kwargs["row_cap"] == 19
        kwargs["stream_request"]["handle"] = handle
        return pl.DataFrame(), Status.OK, ""

    reader._run = run
    assert reader.stream(role_name="role", row_cap=19) is handle


def test_direct_read_control_value_error_is_not_rewrapped():
    reader = MagicMock()
    reader.stream.side_effect = ValueError("The role record in Redis has an invalid type")
    with pytest.raises(ValueError, match="role record"):
        _run(reader)

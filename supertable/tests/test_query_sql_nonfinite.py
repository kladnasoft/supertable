"""KIMI-06: preserve non-finite numbers without conflating them with NULL."""

import json
import math
from unittest.mock import MagicMock, patch

import polars as pl

from supertable.data_reader import Status, query_sql
from supertable.tests.query_stream_double import set_query_result


def _query(frame):
    with patch("supertable.data_reader.DataReader") as reader_type:
        reader_type.return_value = MagicMock()
        set_query_result(reader_type.return_value, frame, Status.OK)
        return query_sql("org", "lake", "SELECT values", 100, MagicMock(), "reader")


def test_nan_null_infinities_signed_zero_and_large_integers_are_distinct():
    frame = pl.DataFrame({
        "number": [float("nan"), None, float("inf"), float("-inf"), 0.0, -0.0],
        "large": pl.Series([9007199254740993] * 6, dtype=pl.Int64),
    })
    _, rows, _ = _query(frame)
    values = [row[0] for row in rows]

    assert values[0] == {"$number": "nan"}
    assert values[1] is None
    assert values[2] == {"$number": "+inf"}
    assert values[3] == {"$number": "-inf"}
    assert values[4] == 0.0 and math.copysign(1, values[4]) == 1
    assert values[5] == 0.0 and math.copysign(1, values[5]) == -1
    assert all(row[1] == 9007199254740993 and isinstance(row[1], int) for row in rows)

    # The transport payload is strict JSON, not Python's non-standard NaN tokens.
    encoded = json.dumps(rows, allow_nan=False, separators=(",", ":"))
    assert '"$number":"nan"' in encoded
    assert '"$number":"+inf"' in encoded
    assert '"$number":"-inf"' in encoded
    assert "-0.0" in encoded
    assert "9007199254740993" in encoded


def test_nested_nonfinite_values_use_the_same_transport_contract():
    frame = pl.DataFrame({
        "nested": [[float("nan"), None, float("inf"), float("-inf")]],
    })
    _, rows, _ = _query(frame)
    assert rows == [[[ {"$number": "nan"}, None, {"$number": "+inf"}, {"$number": "-inf"} ]]]
    json.dumps(rows, allow_nan=False)

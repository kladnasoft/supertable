"""
A NULL in an Arrow MAP column is kept NULL.

polars has no map type.  ``polars.from_arrow`` reads ``map<k, v>`` as
``list<struct<key: k, value: v>>``, and in doing so takes a NULL map for an
empty one.  ``DataWriter.write`` hands whatever it is given to
``polars.from_arrow``, so a pyarrow table with a map column

    [[('a', 1)], [], None]

was stored, and read back, as ``[[{a: 1}], [], []]``: the row without a map
had an empty one, and ``m IS NULL`` was false for it.  The same for a NULL
map inside a struct, a list or another map.

The writer now has pyarrow turn the maps of a table or a record batch into
those lists of structs before polars sees them (``_maps_as_lists``): pyarrow
keeps which are NULL, and the type polars then reads is the one it always
read for a map.

Held here on the conversion.  ``tests/characterization`` writes such tables
and reads them back.
"""
from __future__ import annotations

import importlib

import polars as pl
import pyarrow as pa
import pytest

data_writer = importlib.import_module("supertable.data_writer")
_maps_as_lists = data_writer._maps_as_lists
_holds_a_map = data_writer._holds_a_map
_without_maps = data_writer._without_maps

M = pa.map_(pa.string(), pa.int64())
PAIRS = pl.List(pl.Struct({"key": pl.String, "value": pl.Int64}))

#: name -> (the Arrow column, what the writer is to hold of it)
COLUMNS = {
    "a map": (
        pa.array([[("a", 1)], [], None, [("b", None)]], M),
        [[{"key": "a", "value": 1}], [], None, [{"key": "b", "value": None}]]),
    "a map in a struct": (
        pa.array([{"m": [("a", 1)]}, {"m": None}, None, {"m": []}], pa.struct([("m", M)])),
        [{"m": [{"key": "a", "value": 1}]}, {"m": None}, None, {"m": []}]),
    "a map in a list": (
        pa.array([[[("a", 1)], None, []], None, []], pa.list_(M)),
        [[[{"key": "a", "value": 1}], None, []], None, []]),
    "a map in a large list": (
        pa.array([[[("a", 1)], None]], pa.large_list(M)),
        [[[{"key": "a", "value": 1}], None]]),
    "a map in a list of a fixed size": (
        pa.array([[[("a", 1)], None], None], pa.list_(M, 2)),
        [[[{"key": "a", "value": 1}], None], None]),
    "a map whose values are maps": (
        pa.array([[("x", [("a", 1)]), ("y", None)], None], pa.map_(pa.string(), M)),
        [[{"key": "x", "value": [{"key": "a", "value": 1}]}, {"key": "y", "value": None}], None]),
}


@pytest.mark.parametrize("name", list(COLUMNS))
def test_the_nulls_of_a_map_are_kept(name):
    column, meant = COLUMNS[name]
    table = pa.table({"id": pa.array(range(len(column)), pa.int64()), "c": column})
    frame = pl.from_arrow(_maps_as_lists(table))
    assert frame["c"].to_list() == meant
    assert frame["id"].to_list() == list(range(len(column)))


@pytest.mark.parametrize("name", list(COLUMNS))
def test_the_type_is_the_one_polars_always_read_for_a_map(name):
    """So a table's files do not change their type."""
    column, _meant = COLUMNS[name]
    table = pa.table({"c": column})
    assert pl.from_arrow(_maps_as_lists(table)).schema == pl.from_arrow(table).schema


def test_the_check_would_see_polars_reading_a_map_by_itself():
    """``polars.from_arrow`` alone, on the reported column: a polars that
    keeps the NULL is no failure of the library, and the test says so."""
    column, meant = COLUMNS["a map"]
    alone = pl.from_arrow(pa.table({"c": column}))["c"].to_list()
    if alone == meant:
        pytest.skip(f"polars {pl.__version__} keeps the NULLs of an Arrow map")
    assert alone == [[{"key": "a", "value": 1}], [], [], [{"key": "b", "value": None}]]


def test_a_record_batch_a_slice_and_several_chunks():
    column = pa.array([[("a", 1)], [], None, [("b", 2)], None], M)
    meant = [[{"key": "a", "value": 1}], [], None, [{"key": "b", "value": 2}], None]
    batch = pa.record_batch({"id": pa.array(range(5), pa.int64()), "m": column})
    assert pl.from_arrow(_maps_as_lists(batch))["m"].to_list() == meant
    assert pl.from_arrow(_maps_as_lists(batch.slice(1, 3)))["m"].to_list() == meant[1:4]
    chunked = pa.table({"m": pa.chunked_array([column.slice(2, 3), column.slice(0, 2), pa.array([], M)])})
    assert pl.from_arrow(_maps_as_lists(chunked))["m"].to_list() == meant[2:] + meant[:2]
    empty = pa.table({"m": pa.array([], M)})
    assert pl.from_arrow(_maps_as_lists(empty)).schema == {"m": PAIRS}


def test_what_has_no_map_is_handed_back_as_it_is():
    table = pa.table({"id": pa.array([1, 2], pa.int64()),
                      "s": pa.array([{"a": [1]}, None], pa.struct([("a", pa.list_(pa.int64()))])),
                      "t": pa.array(["x", None])})
    assert _maps_as_lists(table) is table
    batch = pa.record_batch({"id": pa.array([1], pa.int64())})
    assert _maps_as_lists(batch) is batch
    frame = pl.DataFrame({"id": [1]})
    assert _maps_as_lists(frame) is frame
    assert _maps_as_lists(None) is None
    for arrow_type in (pa.int64(), pa.list_(pa.string()), pa.struct([("a", pa.float64())]),
                       pa.timestamp("us", "UTC"), pa.decimal128(10, 2), pa.large_list(pa.int8()),
                       pa.list_(pa.struct([("a", pa.list_(pa.int64(), 2))]))):
        assert not _holds_a_map(arrow_type)
        assert _without_maps(arrow_type) == arrow_type
    for column, _meant in COLUMNS.values():
        assert _holds_a_map(column.type)
        assert not _holds_a_map(_without_maps(column.type))


def test_the_other_columns_and_the_names_are_left_alone():
    table = pa.table({
        "Id": pa.array([1, 2], pa.int32()), "m": pa.array([[("a", 1)], None], M),
        "odd name": pa.array([1.5, None], pa.float32()),
        "at": pa.array([0, 1], pa.timestamp("ns", "Europe/Budapest")),
    })
    out = _maps_as_lists(table)
    assert out.column_names == table.column_names
    assert [out.schema.field(n).type for n in ("Id", "odd name", "at")] == [
        table.schema.field(n).type for n in ("Id", "odd name", "at")]
    assert pl.from_arrow(out).schema == pl.from_arrow(table).schema
    assert out.column("m").null_count == 1

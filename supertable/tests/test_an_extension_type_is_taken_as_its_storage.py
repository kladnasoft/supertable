"""
A column of an extension type is taken as its storage type.

An Arrow extension type (``pa.opaque``, ``arrow.uuid``, a registered
``pa.ExtensionType``) is a name over a storage type, and polars loads the
storage.  The checks the writer makes of an Arrow table before polars has it
look at types, and under the name they saw none: a table handed over with

    extension<timestamp[s]>   [2^63-1]        was stored as  -1 s
    extension<duration[s]>    [-2^63]         was stored as   0
    extension<time32[s]>      [24:00:00]      was stored as   NULL
    extension<map>            [NULL]          was stored as   []

where the same column without the name is refused, or keeps its NULL.  The
same inside a list, a struct, a map or a dictionary.

polars has the same wrapper (``polars.Extension``): what ``ext.to`` makes,
and what polars loads an Arrow extension type as when the type is registered
with it or ``POLARS_UNKNOWN_EXTENSION_TYPE_BEHAVIOR=load_as_extension`` is
set.  The writer's checks of a frame look at types as well, and stored a
date the engine reads as infinity, a time of day finer than a microsecond
and a 128-bit whole number unchecked under it.

The writer now takes both as their storage type where a frame comes in
(``_extensions_as_storage``, ``_polars_extensions_as_storage``), so that
everything after sees the column polars was going to load, and the files
hold what they held.

Held here on the conversion.  ``tests/characterization`` writes such tables
and reads them back.
"""
from __future__ import annotations

import importlib

import polars as pl
import pyarrow as pa
import pytest

data_writer = importlib.import_module("supertable.data_writer")
_as_a_frame = data_writer._as_a_frame

BIG = 2 ** 63 - 1
M = pa.map_(pa.string(), pa.int64())
PAIRS = pl.List(pl.Struct({"key": pl.String, "value": pl.Int64}))


class Tagged(pa.ExtensionType):
    """A caller's own extension type, over any storage."""

    def __init__(self, storage):
        super().__init__(storage, "supertable.tests.tagged")

    def __arrow_ext_serialize__(self):
        return b""

    @classmethod
    def __arrow_ext_deserialize__(cls, storage_type, serialized):
        return cls(storage_type)


try:
    pa.register_extension_type(Tagged(pa.int8()))
except pa.ArrowKeyError:                                     # this module, imported twice
    pass


def tagged(column):
    return pa.ExtensionArray.from_storage(Tagged(column.type), column)


def opaque(column):
    return pa.ExtensionArray.from_storage(pa.opaque(column.type, "thing", "vendor"), column)


WRAPPERS = [tagged] + ([opaque] if hasattr(pa, "opaque") else [])

#: name -> what makes, of a wrapper, a column the writer refuses without the wrapper
REFUSED = {
    "seconds past what milliseconds hold": (
        lambda wrap: wrap(pa.array([BIG, 7], pa.timestamp("s"))), "does not fit in milliseconds"),
    "a duration in seconds below them": (
        lambda wrap: wrap(pa.array([-BIG - 1, 7], pa.duration("s"))), "does not fit in milliseconds"),
    "a time of day of 24:00": (
        lambda wrap: wrap(pa.array([86_400, 1], pa.time32("s"))), "time of day outside"),
    "a time of day below zero": (
        lambda wrap: wrap(pa.array([-1, 1], pa.time32("ms"))), "time of day outside"),
    "in a list": (
        lambda wrap: pa.ListArray.from_arrays(
            pa.array([0, 2], pa.int32()), wrap(pa.array([BIG, 3], pa.timestamp("s")))),
        "does not fit in milliseconds"),
    "in a large list": (
        lambda wrap: pa.LargeListArray.from_arrays(
            pa.array([0, 2], pa.int64()), wrap(pa.array([BIG, 3], pa.timestamp("s")))),
        "does not fit in milliseconds"),
    "in a list of a fixed size": (
        lambda wrap: pa.FixedSizeListArray.from_arrays(wrap(pa.array([86_400, 1], pa.time32("s"))), 2),
        "time of day outside"),
    "in a struct": (
        lambda wrap: pa.StructArray.from_arrays([wrap(pa.array([-1, 1], pa.time32("ms")))], names=["t"]),
        "time of day outside"),
    "in the values of a map": (
        lambda wrap: pa.MapArray.from_arrays(
            pa.array([0, 1, 2], pa.int32()), pa.array(["a", "b"]), wrap(pa.array([BIG, 3], pa.timestamp("s")))),
        "does not fit in milliseconds"),
    "in the values of a dictionary": (
        lambda wrap: pa.DictionaryArray.from_arrays(
            pa.array([0, 1], pa.int8()), wrap(pa.array([BIG, 3], pa.timestamp("s")))),
        "does not fit in milliseconds"),
    "over a dictionary": (
        lambda wrap: wrap(pa.DictionaryArray.from_arrays(
            pa.array([0, 1], pa.int8()), pa.array([BIG, 3], pa.timestamp("s")))),
        "does not fit in milliseconds"),
    "in a list under another extension type": (
        lambda wrap: wrap(pa.ListArray.from_arrays(
            pa.array([0, 2], pa.int32()), tagged(pa.array([BIG, 3], pa.timestamp("s"))))),
        "does not fit in milliseconds"),
}

#: name -> (what makes a column of a wrapper, what the writer is to hold of it)
NULL_MAPS = {
    "a map": (
        lambda wrap: wrap(pa.array([[("a", 1)], None, []], M)),
        [[{"key": "a", "value": 1}], None, []]),
    "a map in a struct": (
        lambda wrap: pa.StructArray.from_arrays([wrap(pa.array([[("a", 1)], None], M))], names=["m"]),
        [{"m": [{"key": "a", "value": 1}]}, {"m": None}]),
    "a map in a list": (
        lambda wrap: pa.ListArray.from_arrays(
            pa.array([0, 2, 3], pa.int32()), wrap(pa.array([[("a", 1)], None, []], M))),
        [[[{"key": "a", "value": 1}], None], [[]]]),
    "a struct of a map": (
        lambda wrap: wrap(pa.array([{"m": [("a", 1)]}, {"m": None}, None], pa.struct([("m", M)]))),
        [{"m": [{"key": "a", "value": 1}]}, {"m": None}, None]),
    "a map whose values are of an extension type": (
        lambda wrap: pa.MapArray.from_arrays(
            pa.array([0, 1, 1, None, 1], pa.int32()), pa.array(["a"]), wrap(pa.array([5], pa.int64()))),
        [[{"key": "a", "value": 5}], [], [], None]),
}


class Stream:
    """A table handed over by the Arrow C stream protocol alone."""

    def __init__(self, table):
        self._table = table

    def __arrow_c_stream__(self, requested_schema=None):
        return self._table.__arrow_c_stream__(requested_schema)


#: every way an Arrow table comes in
FORMS = {
    "a table": lambda table: table,
    "a table of two chunks": lambda table: pa.concat_tables([table.slice(0, 1), table.slice(1)]),
    "a record batch": lambda table: table.combine_chunks().to_batches()[0],
    "a list of batches": lambda table: pa.concat_tables([table.slice(0, 1), table.slice(1)]).to_batches(),
    "a reader": lambda table: table.to_reader(),
    "the C stream protocol": Stream,
}


@pytest.mark.parametrize("wrap", WRAPPERS, ids=lambda wrap: wrap.__name__)
@pytest.mark.parametrize("case", sorted(REFUSED))
def test_what_is_refused_of_a_storage_type_is_refused_under_an_extension_type(case, wrap):
    make, reason = REFUSED[case]
    with pytest.raises(ValueError, match=reason):
        _as_a_frame(pa.table({"c": make(wrap)}))
    with pytest.raises(ValueError, match=reason):                     # as of the storage itself
        _as_a_frame(pa.table({"c": make(lambda column: column)}))


@pytest.mark.parametrize("wrap", WRAPPERS, ids=lambda wrap: wrap.__name__)
def test_a_type_no_table_holds_is_refused_in_the_words_of_its_storage(wrap):
    wide = pa.array([1, None], pa.decimal256(40, 2))
    with pytest.raises(ValueError, match="DECIMAL of more than 38 digits") as of_the_storage:
        _as_a_frame(pa.table({"c": wide}))
    with pytest.raises(ValueError) as under_the_name:
        _as_a_frame(pa.table({"c": wrap(wide)}))
    assert str(under_the_name.value) == str(of_the_storage.value)


@pytest.mark.parametrize("form", sorted(FORMS))
@pytest.mark.parametrize("wrap", WRAPPERS, ids=lambda wrap: wrap.__name__)
def test_it_is_refused_whichever_way_the_table_comes_in(wrap, form):
    table = pa.table({"k": pa.array([1, 2], pa.int64()), "c": wrap(pa.array([BIG, 7], pa.timestamp("s")))})
    with pytest.raises(ValueError, match="'c' holds a value in seconds that does not fit in milliseconds"):
        _as_a_frame(FORMS[form](table))


@pytest.mark.parametrize("wrap", WRAPPERS, ids=lambda wrap: wrap.__name__)
@pytest.mark.parametrize("case", sorted(NULL_MAPS))
def test_a_null_map_under_an_extension_type_is_kept_null(case, wrap):
    make, meant = NULL_MAPS[case]
    frame = _as_a_frame(pa.table({"c": make(wrap)}))
    assert frame["c"].to_list() == meant
    assert frame.schema == _as_a_frame(pa.table({"c": make(lambda column: column)})).schema


@pytest.mark.parametrize("form", sorted(FORMS))
def test_a_null_map_is_kept_whichever_way_the_table_comes_in(form):
    table = pa.table({"k": pa.array([1, 2, 3], pa.int64()), "m": tagged(pa.array([[("a", 1)], None, []], M))})
    frame = _as_a_frame(FORMS[form](table))
    assert frame.schema == {"k": pl.Int64, "m": PAIRS}
    assert frame["m"].to_list() == [[{"key": "a", "value": 1}], None, []]


#: columns that were stored as they should be under an extension type, and are still
HARMLESS = {
    "whole numbers": pa.array([1, None, -3], pa.int64()),
    "text": pa.array(["a", None, "c"]),
    "sixteen bytes": pa.array([b"0123456789abcdef", None], pa.binary(16)),
    "seconds in range": pa.array([1, None, -3], pa.timestamp("s")),
    "a zoned timestamp": pa.array([1, None, 3], pa.timestamp("us", "Europe/Budapest")),
    "a time of day": pa.array([1, None, 86_399], pa.time32("s")),
    "a decimal": pa.array([1, None], pa.decimal128(38, 6)),
    "a list": pa.array([[1.5, None], None, []], pa.list_(pa.float32())),
    "a struct": pa.array([{"a": 1, "b": "x"}, None], pa.struct([("a", pa.int64()), ("b", pa.string())])),
    "a map without a NULL": pa.array([[("a", 1)], []], M),
}


@pytest.mark.parametrize("wrap", WRAPPERS, ids=lambda wrap: wrap.__name__)
@pytest.mark.parametrize("case", sorted(HARMLESS))
def test_a_harmless_extension_column_is_the_frame_its_storage_is(case, wrap):
    column = HARMLESS[case]
    as_storage = _as_a_frame(pa.table({"k": pa.array(range(len(column)), pa.int64()), "c": column}))
    under_the_name = _as_a_frame(pa.table({"k": pa.array(range(len(column)), pa.int64()), "c": wrap(column)}))
    assert under_the_name.schema == as_storage.schema
    assert under_the_name.to_dict(as_series=False) == as_storage.to_dict(as_series=False)


@pytest.mark.parametrize("wrap", WRAPPERS, ids=lambda wrap: wrap.__name__)
def test_a_dictionary_of_an_extension_type_is_the_frame_it_was(wrap):
    """polars loads a dictionary of text as a category, and one of an extension type over text as text."""
    indices = pa.array([0, 1, None], pa.int8())
    text = pa.DictionaryArray.from_arrays(indices, wrap(pa.array(["a", "b"])))
    numbers = pa.DictionaryArray.from_arrays(indices, wrap(pa.array([5, 7], pa.int64())))
    frame = _as_a_frame(pa.table({"t": text, "n": numbers}))
    assert frame.schema == {"t": pl.String, "n": pl.Int64}
    assert frame.rows() == [("a", 5), ("b", 7), (None, None)]
    assert _as_a_frame(pa.table({"t": pa.array(["a"]).dictionary_encode()})).schema["t"] == pl.Categorical


def test_the_extension_types_arrow_ships_are_taken_as_their_storage():
    columns = {}
    if hasattr(pa, "uuid"):
        columns["u"] = pa.ExtensionArray.from_storage(pa.uuid(), pa.array([b"0123456789abcdef", None], pa.binary(16)))
    if hasattr(pa, "json_"):
        columns["j"] = pa.ExtensionArray.from_storage(pa.json_(pa.string()), pa.array(['{"a": 1}', None]))
    if hasattr(pa, "bool8"):
        columns["b"] = pa.ExtensionArray.from_storage(pa.bool8(), pa.array([1, None], pa.int8()))
    if hasattr(pa, "fixed_shape_tensor"):
        columns["t"] = pa.ExtensionArray.from_storage(
            pa.fixed_shape_tensor(pa.float32(), [2]), pa.array([[1.0, 2.0], [3.0, 4.0]], pa.list_(pa.float32(), 2)))
    if not columns:
        pytest.skip("this pyarrow ships no extension type")
    frame = _as_a_frame(pa.table(columns))
    storage = _as_a_frame(pa.table({name: column.storage for name, column in columns.items()}))
    assert frame.schema == storage.schema
    assert frame.to_dict(as_series=False) == storage.to_dict(as_series=False)


def test_a_table_without_an_extension_type_is_handed_on_as_it_is():
    table = pa.table({
        "k": pa.array([1, 2], pa.int64()), "m": pa.array([[("a", 1)], None], M),
        "s": pa.array([{"t": 1}, None], pa.struct([("t", pa.time32("s"))])),
    })
    assert data_writer._extensions_as_storage(table) is table
    batch = table.to_batches()[0]
    assert data_writer._extensions_as_storage(batch) is batch


def test_the_names_the_other_columns_and_the_metadata_are_left_alone():
    table = pa.table({
        "Id": pa.array([1, 2], pa.int32()),
        "odd name": tagged(pa.array([1.5, None], pa.float32())),
        "at": pa.array([0, 1], pa.timestamp("ns", "Europe/Budapest")),
    }).replace_schema_metadata({"made by": "a test"})
    out = data_writer._extensions_as_storage(table)
    assert out.column_names == table.column_names
    assert out.schema.metadata == table.schema.metadata
    assert [out.schema.field(at).type for at in range(3)] == [pa.int32(), pa.float32(), pa.timestamp("ns", "Europe/Budapest")]
    assert out.column("odd name").to_pylist() == [1.5, None]


def test_a_sliced_extension_column_keeps_its_rows():
    column = tagged(pa.array([BIG, 1, None, 3], pa.timestamp("s")))
    table = pa.table({"c": column}).slice(1)                       # the value out of range is not in it
    assert _as_a_frame(table)["c"].cast(pl.Int64).to_list() == [1000, None, 3000]


# ---------------------------------------------------------------------------
# polars' own extension type
# ---------------------------------------------------------------------------

needs_polars_extension = pytest.mark.skipif(
    not hasattr(pl, "Extension"), reason="this polars has no extension type")


def as_extension(series):
    return series.ext.to(pl.Extension("supertable.tests.tag", series.dtype, None))


def infinite_dates():
    return pl.Series("c", [1, 2 ** 31 - 1, None], dtype=pl.Int32).cast(pl.Date)


@needs_polars_extension
def test_a_polars_extension_column_is_its_storage_to_every_check():
    frame = pl.DataFrame({"k": [1, 2, 3], "c": as_extension(infinite_dates())})
    taken = _as_a_frame(frame)
    assert taken.schema == {"k": pl.Int64, "c": pl.Date}
    assert taken["c"].cast(pl.Int32).to_list() == [1, 2 ** 31 - 1, None]
    with pytest.raises(ValueError, match="reads as infinity"):
        data_writer._refuse_instants_no_read_returns(taken)

    fine_time = pl.DataFrame({"c": as_extension(pl.Series([1, None], dtype=pl.Int64).cast(pl.Time))})
    with pytest.raises(ValueError, match="finer than a microsecond"):
        data_writer._refuse_times_finer_than_a_microsecond(_as_a_frame(fine_time))

    if hasattr(pl, "Int128"):
        wide = _as_a_frame(pl.DataFrame({"c": as_extension(pl.Series([1, None], dtype=pl.Int128))}))
        assert wide.schema == {"c": pl.Int128}                  # and so it is stored as a decimal
        assert data_writer._wide_whole_numbers_as_decimals(wide).schema == {"c": pl.Decimal(38, 0)}


@needs_polars_extension
@pytest.mark.parametrize("shape", ["whole", "sliced", "in chunks"])
def test_a_polars_extension_type_inside_a_struct_or_a_list_is_its_storage(shape):
    plain = pl.DataFrame({"d": infinite_dates().extend_constant(4, 2).cast(pl.Date)})
    under = pl.DataFrame({"d": as_extension(plain["d"])})
    nested = [
        pl.when(pl.int_range(pl.len()) != 1).then(pl.struct(pl.col("d"), o=pl.lit("x"))).alias("a struct"),
        pl.when(pl.int_range(pl.len()) != 3).then(pl.concat_list("d", "d")).alias("a list"),
        pl.when(pl.int_range(pl.len()) != 0).then(pl.concat_list(pl.struct("d"))).alias("a list of structs"),
        pl.struct(inner=pl.when(pl.int_range(pl.len()) != 2).then(pl.struct("d"))).alias("a struct in a struct"),
    ]
    meant, given = plain.select(nested), under.select(nested)
    if shape == "sliced":
        meant, given = meant.slice(1), given.slice(1)
    elif shape == "in chunks":
        meant = pl.concat([meant.slice(3), meant.slice(0, 3)], rechunk=False)
        given = pl.concat([given.slice(3), given.slice(0, 3)], rechunk=False)
    assert given.schema != meant.schema
    taken = _as_a_frame(given)
    assert taken.schema == meant.schema
    for name in meant.columns:                                  # the dates as whole numbers: one is past a Python date
        days = lambda frame: frame.select(pl.col(name).cast(_days(meant.schema[name]))).to_series().to_list()
        assert days(taken) == days(meant), name
    with pytest.raises(ValueError, match="reads as infinity"):
        data_writer._refuse_instants_no_read_returns(taken)


def _days(dtype):
    if dtype == pl.Date:
        return pl.Int32
    if isinstance(dtype, pl.List):
        return pl.List(_days(dtype.inner))
    if isinstance(dtype, pl.Struct):
        return pl.Struct([pl.Field(field.name, _days(field.dtype)) for field in dtype.fields])
    return dtype


@needs_polars_extension
def test_a_polars_extension_type_inside_a_fixed_size_array_is_its_storage():
    days = pl.Series([1, 2 ** 31 - 1, None], dtype=pl.Int32).cast(pl.Date)
    pairs = lambda column: pl.DataFrame({"d": column}).select(
        a=pl.when(pl.int_range(pl.len()) != 2).then(pl.concat_list("d", "d").list.to_array(2)))
    meant, given = pairs(days), pairs(as_extension(days))
    assert given.schema != meant.schema
    taken = _as_a_frame(given)
    assert taken.schema == meant.schema == {"a": pl.Array(pl.Date, 2)}
    as_days = lambda frame: frame.select(pl.col("a").cast(pl.Array(pl.Int32, 2))).to_series().to_list()
    assert as_days(taken) == as_days(meant) == [[1, 1], [2 ** 31 - 1, 2 ** 31 - 1], None]
    with pytest.raises(ValueError, match="reads as infinity"):
        data_writer._refuse_instants_no_read_returns(taken)


@needs_polars_extension
def test_a_frame_without_an_extension_type_is_handed_on_as_it_is():
    frame = pl.DataFrame({"k": [1], "s": [{"a": [1.5]}], "^odd$": ["x"]})
    assert data_writer._polars_extensions_as_storage(frame, frame.schema) is frame
    assert _as_a_frame(frame) is frame
    under = pl.DataFrame({"k": [1], "^odd$": as_extension(pl.Series(["x"]))})
    assert _as_a_frame(under).schema == {"k": pl.Int64, "^odd$": pl.String}
    assert _as_a_frame(under).columns == ["k", "^odd$"]

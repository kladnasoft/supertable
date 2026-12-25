"""Type and value traversal shared by input, Parquet and result validation."""

from __future__ import annotations

import io
from collections.abc import Iterator

import polars
import pyarrow as pa
import pyarrow.compute as pc

from supertable.utils.arrow_maps import _list_of


def iter_polars_types(dtype) -> Iterator:
    """Yield the type itself, then its descendants in field order."""
    yield dtype
    if isinstance(dtype, (polars.List, polars.Array)):
        yield from iter_polars_types(dtype.inner)
    elif isinstance(dtype, polars.Struct):
        for field in dtype.fields:
            yield from iter_polars_types(field.dtype)


def arrow_child_types(dtype: pa.DataType) -> tuple[pa.DataType, ...]:
    if pa.types.is_dictionary(dtype):
        return (dtype.value_type,)
    if not dtype.num_fields:
        return ()
    if pa.types.is_map(dtype):
        return dtype.key_type, dtype.item_type
    if _list_of(dtype) is not None:
        return (dtype.value_type,)
    if pa.types.is_struct(dtype) or pa.types.is_union(dtype):
        return tuple(field.type for field in dtype)
    return ()


def iter_arrow_types(dtype: pa.DataType) -> Iterator[pa.DataType]:
    """Yield the type itself, then its descendants in field order."""
    yield dtype
    for child in arrow_child_types(dtype):
        yield from iter_arrow_types(child)


def _is_laid_out_as_a_union(dtype: pa.DataType) -> bool:
    while isinstance(dtype, pa.BaseExtensionType):
        dtype = dtype.storage_type
    return pa.types.is_union(dtype)


def struct_fields(array: pa.StructArray) -> tuple[pa.Array, ...]:
    """The fields of a struct, without the values under a struct that is NULL.

    ``flatten`` marks those values as NULL, in every field.  A union has no
    place for such a mark, and Arrow does not raise there, it stops the
    process: with a union among the fields the NULL structs are left out
    first, and each field is as short as what is left.
    """
    if not any(_is_laid_out_as_a_union(field.type) for field in array.type):
        return tuple(array.flatten())
    if array.null_count:
        array = array.filter(array.is_valid())
    return tuple(array.field(at) for at in range(array.type.num_fields))


def arrow_child_arrays(array: pa.Array) -> tuple[pa.Array, ...]:
    """Return children with values under null or inactive parents omitted."""
    dtype = array.type
    if pa.types.is_dictionary(dtype):
        # A dictionary may contain unused values left over from another batch.
        return (pc.take(array.dictionary, array.indices),)
    if not dtype.num_fields:
        return ()
    if pa.types.is_map(dtype):
        entries = pa.list_(pa.struct([
            pa.field("key", dtype.key_type, nullable=False),
            pa.field("value", dtype.item_type),
        ]))
        return struct_fields(array.cast(entries).flatten())
    if _list_of(dtype) is not None:
        return (array.flatten(),)
    if pa.types.is_struct(dtype):
        return struct_fields(array)
    if pa.types.is_union(dtype):
        type_codes = pa.Array.from_buffers(pa.int8(), len(array),
                                           [None, array.buffers()[1]], offset=array.offset)
        if dtype.mode == "dense":
            offsets = pa.Array.from_buffers(pa.int32(), len(array),
                                            [None, array.buffers()[2]], offset=array.offset)
            return tuple(pc.take(array.field(i), offsets.filter(pc.equal(type_codes, code)))
                         for i, code in enumerate(dtype.type_codes))
        return tuple(array.field(i).filter(pc.equal(type_codes, code))
                     for i, code in enumerate(dtype.type_codes))
    return ()


def iter_arrow_arrays(array: pa.Array | pa.ChunkedArray) -> Iterator[pa.Array]:
    """Yield each array and its active descendants, handling chunks separately."""
    if isinstance(array, pa.ChunkedArray):
        for chunk in array.chunks:
            yield from iter_arrow_arrays(chunk)
        return
    yield array
    for child in arrow_child_arrays(array):
        yield from iter_arrow_arrays(child)


def _offset_inside(array: pa.Array) -> bool:
    """Whether a struct or a fixed-size list in *array* carries an offset."""
    dtype = array.type
    if pa.types.is_struct(dtype):
        return bool(array.offset) or any(_offset_inside(array.field(at)) for at in range(dtype.num_fields))
    if pa.types.is_fixed_size_list(dtype):
        return bool(array.offset) or _offset_inside(array.values)
    if pa.types.is_list(dtype) or pa.types.is_large_list(dtype):
        return _offset_inside(array.values)
    return False


def _chunks_for_arrow(series: polars.Series) -> Iterator[tuple[polars.Series, pa.Array, bool]]:
    """Yield each chunk of *series*, the Arrow array of it, and whether the
    chunk had to be laid out anew to get that array."""
    for chunk in series.get_chunks():
        array = chunk.to_arrow()
        anew = _offset_inside(array)
        if anew:
            buffer = io.BytesIO()
            chunk.to_frame().write_ipc_stream(buffer)
            buffer.seek(0)
            chunk = polars.read_ipc_stream(buffer).to_series()
            array = chunk.to_arrow()
            if chunk.dtype != series.dtype or len(array) != len(chunk) or _offset_inside(array):
                raise ValueError(
                    f"Column {series.name!r} cannot be handed to Arrow as it is laid out. "
                    "Build the column anew (for example from an Arrow table) before writing it."
                )
        yield chunk, array, anew


def _holds_struct_or_array(dtype) -> bool:
    """Whether a struct or a fixed-size list is in the polars type *dtype*."""
    return any(isinstance(kind, (polars.Struct, polars.Array)) for kind in iter_polars_types(dtype))


def polars_arrow_chunks(series: polars.Series, *, whole: bool = False) -> Iterator[pa.Array]:
    """Yield Arrow arrays holding the rows of a polars column, in order.

    polars (1.40.1) hands a struct or a fixed-size list that is a slice or a
    filter result and has NULL rows to Arrow with the slice's offset on the
    parent, over children that are sliced already.  pyarrow refuses such a
    struct where it validates one (``DataFrame.to_arrow``), and reads other
    rows than the column's where it does not (``Series.to_arrow``; it cannot
    tell for a fixed-size list at all, and stops the process on some).

    The column is handed over as before, in one call: a column of one chunk
    (or, *whole*, a column polars puts together) as one array, a column of
    several chunks as an array per chunk, and nothing is copied for it.
    Only when one of the arrays carries an offset inside a struct or a
    fixed-size list (or pyarrow refuses it) is the column handed over chunk
    by chunk, and a chunk that comes with such an offset is written out and
    read back by polars, which lays it out anew.
    """
    try:
        if whole or series.n_chunks() == 1:
            arrays = [series.to_arrow()]
        else:
            arrays = series.to_frame().to_arrow().column(0).chunks
    except pa.ArrowInvalid:
        if not _holds_struct_or_array(series.dtype):
            raise
        arrays = None
    if arrays is not None and (not _holds_struct_or_array(series.dtype) or not any(map(_offset_inside, arrays))):
        yield from arrays
        return
    for _chunk, array, _anew in _chunks_for_arrow(series):
        yield array


def _laid_out_for_arrow(series: polars.Series) -> polars.Series | None:
    """*series* with the chunks ``polars_arrow_chunks`` lays out anew, or
    ``None`` when polars hands every chunk to Arrow as it is."""
    if not _holds_struct_or_array(series.dtype):
        return None
    chunks = list(_chunks_for_arrow(series))
    if not any(anew for _chunk, _array, anew in chunks):
        return None
    return polars.concat([chunk for chunk, _array, _anew in chunks], rechunk=False).alias(series.name)


def frame_as_arrow(frame: polars.DataFrame) -> pa.Table:
    """``frame.to_arrow()`` holding the frame's rows (see ``polars_arrow_chunks``).

    The table polars makes is looked at, not made twice: only a frame with a
    column polars hands over wrongly is laid out anew and handed over again.
    A frame without a struct or a fixed-size list is handed over as it was.
    """
    nested = [at for at, dtype in enumerate(frame.dtypes) if _holds_struct_or_array(dtype)]
    if not nested:
        return frame.to_arrow()
    try:
        table = frame.to_arrow()
    except pa.ArrowInvalid:
        table = None
    if table is not None and not any(_offset_inside(chunk) for at in nested for chunk in table.column(at).chunks):
        return table
    anew = [column for column in map(_laid_out_for_arrow, frame.get_columns()) if column is not None]
    table = (frame.with_columns(anew) if anew else frame).to_arrow()
    if any(_offset_inside(chunk) for at in nested for chunk in table.column(at).chunks):
        raise pa.ArrowInvalid("polars hands the frame to Arrow with an offset inside a struct or a fixed-size list")
    return table

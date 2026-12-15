"""Type and value traversal shared by input, Parquet and result validation."""

from __future__ import annotations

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
        return tuple(array.cast(entries).flatten().flatten())
    if _list_of(dtype) is not None:
        return (array.flatten(),)
    if pa.types.is_struct(dtype):
        return tuple(array.flatten())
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

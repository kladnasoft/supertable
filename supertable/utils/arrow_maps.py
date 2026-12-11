# route: supertable.utils.arrow_maps
"""Arrow MAP columns, as polars is to be handed them.

polars has no map type: ``polars.from_arrow`` reads ``map<k, v>`` as
``list<struct<key: k, value: v>>``, and in doing so takes a NULL map for an
empty one.  pyarrow makes the same list of structs of a map and keeps which
are NULL.  Used where Arrow becomes a polars frame: by the writer, for a
table it is handed, and by the reader, for a result.
"""

from __future__ import annotations

import pyarrow as pa


def _list_of(arrow_type):
    """How to make the kind of list *arrow_type* is of another value type, or
    ``None`` when it is no list."""
    types = pa.types
    if types.is_fixed_size_list(arrow_type):
        return lambda inner: pa.list_(inner, arrow_type.list_size)
    if types.is_large_list(arrow_type):
        return pa.large_list
    if types.is_list(arrow_type):
        return pa.list_
    for is_one, make in (("is_large_list_view", "large_list_view"), ("is_list_view", "list_view")):
        if getattr(types, is_one, lambda _t: False)(arrow_type):
            return getattr(pa, make)
    return None


def _holds_a_map(arrow_type) -> bool:
    """Whether *arrow_type* is a MAP or has one inside it."""
    if pa.types.is_map(arrow_type):
        return True
    if pa.types.is_dictionary(arrow_type):
        return _holds_a_map(arrow_type.value_type)
    if pa.types.is_struct(arrow_type):
        return any(_holds_a_map(arrow_type.field(at).type) for at in range(arrow_type.num_fields))
    return _list_of(arrow_type) is not None and _holds_a_map(arrow_type.value_type)


def _without_maps(arrow_type):
    """*arrow_type* with every MAP in it as what polars reads a map as: a
    list of structs of a ``key`` and a ``value``."""
    if pa.types.is_map(arrow_type):
        return pa.list_(pa.struct([
            pa.field("key", _without_maps(arrow_type.key_type), nullable=False),
            pa.field("value", _without_maps(arrow_type.item_type)),
        ]))
    if pa.types.is_dictionary(arrow_type):
        return pa.dictionary(
            arrow_type.index_type, _without_maps(arrow_type.value_type), ordered=arrow_type.ordered,
        )
    if pa.types.is_struct(arrow_type):
        fields = [arrow_type.field(at) for at in range(arrow_type.num_fields)]
        return pa.struct([pa.field(field.name, _without_maps(field.type), field.nullable)
                          for field in fields])
    make = _list_of(arrow_type)
    if make is not None:
        return make(_without_maps(arrow_type.value_type))
    return arrow_type


def _maps_as_lists(data):
    """*data* as ``DataWriter.write`` is handed it, with every Arrow MAP of a
    pyarrow table or record batch turned into the list of key/value structs
    polars reads a map as, by pyarrow.

    polars has no map type: ``polars.from_arrow`` reads ``map<k, v>`` as
    ``list<struct<key: k, value: v>>``, and in doing so it takes a NULL map
    for an empty one.  A table handed over with ``[[('a', 1)], [], None]``
    was stored, and read back, as ``[[{a: 1}], [], []]``: the row that had
    no map had an empty one, and ``m IS NULL`` was false for it.  So did a
    NULL map inside a struct, a list or another map.  pyarrow makes the same
    list of structs of a map and keeps which are NULL (the two are laid out
    alike, and nothing is copied); the type polars then reads is the one it
    always read, so a table's files do not change their type.

    Anything else is handed back as it is: a table without a map (which is
    asked nothing but its types), a polars frame, and whatever else
    ``polars.from_arrow`` takes.
    """
    if not isinstance(data, (pa.Table, pa.RecordBatch)):
        return data
    schema = data.schema
    if not any(_holds_a_map(field.type) for field in schema):
        return data
    table = data if isinstance(data, pa.Table) else pa.Table.from_batches([data])
    return table.cast(pa.schema(
        [pa.field(field.name, _without_maps(field.type), field.nullable, field.metadata)
         for field in schema],
        metadata=schema.metadata))

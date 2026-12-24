# route: supertable.mirroring.mirror_schema
"""
What a mirror says the table's columns are.

A Delta or an Iceberg table states its columns and their types once, for all
of its files.  A table here does not: every file has the columns of the write
that made it, and a read gives a column one type that all of its files can be
read as.  The snapshot's ``schema`` lists the columns in the type names of
polars (``Float64``, ``Int16``, ``Decimal(precision=12, scale=2)``,
``List(Int64)``), which are the type names of neither format, and with the
type the last write gave a column where the files differ: a
table with such a column had a Delta mirror delta-rs could not open, and the
Iceberg mirror's schema had no fields at all.

The schema of a mirror is made here from what its files hold.  The columns of
a file are taken from its own footer (``columns_of``) and kept, as short
texts, with the mirror's record of the file.  The columns of all the files a
mirror names are put together (``described``) by the rules both formats have
for files that differ:

  * a column some files lack is NULL in them;
  * whole numbers of different widths are the widest of them, ``float`` and
    ``double`` are ``double``, decimals of one scale are the widest
    precision;
  * a column that holds nothing but NULL in a file is what the other files
    say it is;
  * a column the files hold as anything else that differs is left out, when
    the copies could not be given one type before (``mirror_cast``).

A column is also left out when the format has no type that holds its values
as the file stores them: a timestamp in nanoseconds (both formats hold
microseconds), a time of day, a duration, a whole number wider than 64 bits,
and for Iceberg a whole number stored without a sign in 32 or 64 bits (the
format has no unsigned type).  Left out, not approximated: the
reader of a mirror is not this library, and each converts a value that does
not fit in its own way; one fails, another cuts the value short.  A column
that is not in the schema is read by none of them, and the rows are still the
table's rows.  Whatever is left out is logged with its reason when a mirror's
schema is made (``left_out``), and the write that made it says so in its
output status.
"""
from __future__ import annotations

import io
import re
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

import pyarrow as pa
import pyarrow.parquet as pq

from supertable.utils.helper import fold_column_name

#: The columns of one file as a mirror's record keeps them: ``[[name, what
#: it is], ...]`` in the file's order.  What a column is, is a text
#: (``"int64"``, ``"decimal(12,2)"``, ``"timestamptz(us)"``) or, for a nested
#: column, a list: ``["list", element]``, ``["struct", [[name, what], ...]]``,
#: ``["map", key, value]``.  A text that begins with ``?`` is a type no
#: mirror format is given (the rest of it is the type's own name).
Columns = List[List[Any]]

#: Why a column without one value is left out: no value of the table is missing for it.
ONLY_NULL = "it holds only NULL in every file, and has no type"

_NULL = ("null",)                 # a column that holds only NULL in a file: any type
_DECIMAL = re.compile(r"^decimal\((\d+),(-?\d+)\)$")
_FIXED = re.compile(r"^fixed\((\d+)\)$")
_TIMESTAMP = re.compile(r"^timestamp(tz)?\((s|ms|us|ns)\)$")


# ---------------------------------------------------------------------------
# What a file holds
# ---------------------------------------------------------------------------

def columns_of(footer) -> Columns:
    """The columns of a Parquet file, from its footer (a
    ``pyarrow.parquet.FileMetaData``) or from an Arrow schema."""
    schema = footer if isinstance(footer, pa.Schema) else footer.schema.to_arrow_schema()
    return [[str(field.name), _what(field.type)] for field in schema]


def read_columns(storage, path: str) -> Columns:
    """The columns of the Parquet file at *path*, read from the storage.

    A backend that can read a file's end alone does (``read_parquet_metadata``);
    the others hand over the whole file.  Raises what the read or the footer
    raises: a file whose columns are not known is not put into a mirror.
    """
    reader = getattr(storage, "read_parquet_metadata", None)
    if callable(reader):
        return columns_of(reader(path))
    return columns_of(pq.read_metadata(io.BytesIO(storage.read_bytes(path))))


def _is(name: str, arrow_type) -> bool:
    """``pyarrow.types.is_<name>``, False where this pyarrow has no such test."""
    test = getattr(pa.types, f"is_{name}", None)
    return bool(test(arrow_type)) if test is not None else False


def _what(arrow_type) -> Any:
    """One column's type as this module names it.

    Named by what the file stores, whichever way it was written down: a
    string is a string whether Arrow calls it large or a view, a dictionary
    of strings is the strings, a list of a fixed size is a list.
    """
    stored = getattr(arrow_type, "storage_type", None)
    if stored is not None:                               # an extension type: what it is stored as
        arrow_type = stored
    if pa.types.is_dictionary(arrow_type):
        return _what(arrow_type.value_type)
    if pa.types.is_boolean(arrow_type):
        return "bool"
    if pa.types.is_integer(arrow_type):
        sign = "u" if pa.types.is_unsigned_integer(arrow_type) else ""
        return f"{sign}int{arrow_type.bit_width}"
    if pa.types.is_float32(arrow_type):
        return "float32"
    if pa.types.is_float64(arrow_type):
        return "float64"
    if pa.types.is_decimal(arrow_type):
        return f"decimal({int(arrow_type.precision)},{int(arrow_type.scale)})"
    if _is("string", arrow_type) or _is("large_string", arrow_type) or _is("string_view", arrow_type):
        return "string"
    if _is("fixed_size_binary", arrow_type):
        return f"fixed({int(arrow_type.byte_width)})"
    if _is("binary", arrow_type) or _is("large_binary", arrow_type) or _is("binary_view", arrow_type):
        return "binary"
    if pa.types.is_date(arrow_type):
        return "date"
    if pa.types.is_timestamp(arrow_type):
        return f"timestamp{'tz' if arrow_type.tz else ''}({arrow_type.unit})"
    if pa.types.is_null(arrow_type):
        return "null"
    if pa.types.is_struct(arrow_type):
        return ["struct", [[str(arrow_type.field(at).name), _what(arrow_type.field(at).type)]
                           for at in range(arrow_type.num_fields)]]
    if pa.types.is_map(arrow_type):
        return ["map", _what(arrow_type.key_type), _what(arrow_type.item_type)]
    if (_is("list", arrow_type) or _is("large_list", arrow_type) or _is("fixed_size_list", arrow_type)
            or _is("list_view", arrow_type) or _is("large_list_view", arrow_type)):
        return ["list", _what(arrow_type.value_type)]
    return "?" + str(arrow_type)


# ---------------------------------------------------------------------------
# What a format calls it
# ---------------------------------------------------------------------------
# A type of a format is, here: a text for a plain one (the format's own name
# for it), ``("decimal", precision, scale)``, ``("fixed", bytes)``,
# ``("list", element)``, ``("struct", ((name, type), ...))``, ``("map", key,
# value)``; ``_NULL``; or ``("?", why)`` for a column the format is not given.

def _not_given(why: str) -> Tuple[str, str]:
    return ("?", why)


def _is_not_given(kind) -> bool:
    return isinstance(kind, tuple) and len(kind) == 2 and kind[0] == "?"


class _Format:
    """The types of one mirror format."""

    name = ""
    #: What a plain column of a file is in this format.
    plain: Dict[str, Any] = {}
    #: Whole numbers, narrowest first: two of them are read as the wider.
    whole: Tuple[str, ...] = ()
    #: A timestamp without a zone, and one with.
    timestamp = ("", "")

    def of(self, what: Any) -> Any:
        """The format's type for what a file holds."""
        if isinstance(what, list):
            if what and what[0] == "list" and len(what) == 2:
                return ("list", self.of(what[1]))
            if what and what[0] == "map" and len(what) == 3:
                return ("map", self.of(what[1]), self.of(what[2]))
            if what and what[0] == "struct" and len(what) == 2:
                return ("struct", _put_together(self, (), [(str(n), self.of(w)) for n, w in what[1]]))
            return _not_given(f"{what!r} is not understood")
        what = str(what)
        if what == "null":
            return _NULL
        if what in self.plain:
            return self.plain[what]
        decimal = _DECIMAL.match(what)
        if decimal:
            precision, scale = int(decimal.group(1)), int(decimal.group(2))
            if not 0 <= scale <= precision <= 38:
                return _not_given(f"a decimal of precision {precision} and scale {scale}: the format holds 38 digits")
            return ("decimal", precision, scale)
        fixed = _FIXED.match(what)
        if fixed:
            return self.fixed(int(fixed.group(1)))
        timestamp = _TIMESTAMP.match(what)
        if timestamp:
            if timestamp.group(2) == "ns":
                return _not_given("a timestamp in nanoseconds: the format holds microseconds")
            return self.timestamp[1 if timestamp.group(1) else 0]
        return self.other(what)

    def fixed(self, size: int) -> Any:
        return "binary"

    def other(self, what: str) -> Any:
        said = what[1:] if what.startswith("?") else what
        return _not_given(f"{said}: the format has no such type")

    def wider(self, one: Any, other: Any) -> Optional[Any]:
        """The type two files that differ are both read as; ``None`` when
        the format has none."""
        if one in self.whole and other in self.whole:
            return self.whole[max(self.whole.index(one), self.whole.index(other))]
        if {one, other} == {"float", "double"}:
            return "double"
        if (isinstance(one, tuple) and isinstance(other, tuple) and one[0] == other[0] == "decimal"
                and one[2] == other[2]):
            return ("decimal", max(one[1], other[1]), one[2])
        return None


class _Delta(_Format):
    name = "Delta"
    # Delta has no unsigned type.  The next wider signed type holds every
    # value of an unsigned one, and a decimal of 20 digits every value of 64
    # unsigned bits; delta-rs reads the files so (tested).  Spark's reader of
    # Parquet is documented to do the same since 3.2, which was not run.
    plain = {
        "bool": "boolean", "int8": "byte", "int16": "short", "int32": "integer", "int64": "long",
        "uint8": "short", "uint16": "integer", "uint32": "long", "uint64": ("decimal", 20, 0),
        "float32": "float", "float64": "double", "string": "string", "binary": "binary", "date": "date",
    }
    whole = ("byte", "short", "integer", "long")
    timestamp = ("timestamp_ntz", "timestamp")


class _Iceberg(_Format):
    name = "Iceberg"
    plain = {
        "bool": "boolean", "int8": "int", "int16": "int", "int32": "int", "int64": "long",
        "uint8": "int", "uint16": "int",
        "float32": "float", "float64": "double", "string": "string", "binary": "binary", "date": "date",
    }
    whole = ("int", "long")
    timestamp = ("timestamp", "timestamptz")

    def fixed(self, size: int) -> Any:
        return ("fixed", size)

    def other(self, what: str) -> Any:
        if what in ("uint32", "uint64"):
            # The file stores them in the bits of a signed number, and says
            # beside them that they have no sign.  Iceberg has no unsigned
            # type: a reader that takes the stored bits for the format's own
            # signed number reads 4,000,000,000 as a negative one.  pyiceberg
            # does not (it reads through Arrow, which heeds the flag); the
            # format's Java readers were not run here, and widen a stored
            # ``int`` to ``long`` as it is.  Left out because it cannot be
            # ruled out, which is the rule of this module.
            return _not_given(f"{what}: stored without a sign, and the format has no unsigned type")
        return super().other(what)


DELTA = _Delta()
ICEBERG = _Iceberg()


def _said(kind: Any) -> str:
    """A type as a message names it."""
    if kind == _NULL:
        return "only NULL"
    if isinstance(kind, tuple):
        if kind[0] == "decimal":
            return f"decimal({kind[1]},{kind[2]})"
        if kind[0] == "fixed":
            return f"fixed({kind[1]})"
        return str(kind[0])
    return str(kind)


def _both(fmt: _Format, one: Any, other: Any) -> Any:
    """What a column is that is *one* in a file and *other* in another."""
    if one == other:
        return one
    if _is_not_given(one):
        return one
    if _is_not_given(other):
        return other
    if one == _NULL:
        return other
    if other == _NULL:
        return one
    if isinstance(one, tuple) and isinstance(other, tuple) and one[0] == other[0]:
        if one[0] == "list":
            return ("list", _both(fmt, one[1], other[1]))
        if one[0] == "map":
            return ("map", _both(fmt, one[1], other[1]), _both(fmt, one[2], other[2]))
        if one[0] == "struct":
            return ("struct", _put_together(fmt, one[1], other[1]))
    wider = fmt.wider(one, other)
    if wider is not None:
        return wider
    return _not_given(f"{_said(one)} in one file and {_said(other)} in another")


def _put_together(fmt: _Format, have: Sequence[Tuple[str, Any]],
                  more: Iterable[Tuple[str, Any]]) -> Tuple[Tuple[str, Any], ...]:
    """The columns *have* and the columns *more*: each where it first stood.

    A read takes ``ID`` in one file and ``id`` in another for one column.  A
    reader of a mirror that tells the two apart would find the column in
    some files and NULL in the others, so a column that is spelled in two
    ways is left out.
    """
    out = list(have)
    place = {fold_column_name(name): at for at, (name, _kind) in enumerate(out)}
    for name, kind in more:
        at = place.get(fold_column_name(name))
        if at is None:
            place[fold_column_name(name)] = len(out)
            out.append((name, kind))
        elif out[at][0] != name:
            if not _is_not_given(out[at][1]):
                out[at] = (out[at][0], _not_given(f"spelled {out[at][0]!r} in one file and {name!r} in another"))
        else:
            out[at] = (name, _both(fmt, out[at][1], kind))
    return tuple(out)


def described(fmt: _Format, shapes: Iterable[Columns], first: Sequence[str] = ()) -> Tuple[Tuple[str, Any], ...]:
    """The columns of a table whose files hold *shapes*, in *fmt*'s types.

    *shapes* are the columns of the files, in the order a read takes the
    files in; a column stands where it first appears.  *first* names the
    columns the mirror already has, in the order it has them: those keep
    their order, so that a file leaving the table does not move the columns
    of the ones that stay.
    """
    columns: Tuple[Tuple[str, Any], ...] = ()
    for shape in shapes:
        columns = _put_together(fmt, columns, [(str(name), fmt.of(what)) for name, what in shape])
    if first:
        by_name = {name: kind for name, kind in columns}
        kept = [name for name in first if name in by_name]
        if kept:
            seen = set(kept)
            columns = tuple([(name, by_name[name]) for name in kept]
                            + [(name, kind) for name, kind in columns if name not in seen])
    return columns


def _why_not(kind: Any) -> Optional[str]:
    """Why a column of this type is not in a schema; ``None`` when it is."""
    if _is_not_given(kind):
        return kind[1]
    if kind == _NULL:
        return ONLY_NULL
    if isinstance(kind, tuple):
        if kind[0] == "list":
            inside = _why_not(kind[1])
            return None if inside is None else f"its elements: {inside}"
        if kind[0] == "map":
            for part, name in ((kind[1], "keys"), (kind[2], "values")):
                inside = _why_not(part)
                if inside is not None:
                    return f"its {name}: {inside}"
            return None
        if kind[0] == "struct":
            if not any(_why_not(inner) is None for _name, inner in kind[1]):
                return "none of its fields has a type in the format"
    return None


def left_out(columns: Sequence[Tuple[str, Any]], _under: str = "") -> Dict[str, str]:
    """The columns, and the fields of nested ones, that are not in the schema
    made of *columns*, each with why."""
    out: Dict[str, str] = {}
    for name, kind in columns:
        path = f"{_under}{name}"
        why = _why_not(kind)
        if why is not None:
            out[path] = why
        elif isinstance(kind, tuple):
            out.update(_left_out_inside(kind, path))
    return out


def _left_out_inside(kind: Any, path: str) -> Dict[str, str]:
    if kind[0] == "struct":
        return left_out(kind[1], _under=f"{path}.")
    if kind[0] == "list" and isinstance(kind[1], tuple):
        return _left_out_inside(kind[1], f"{path}[]")
    if kind[0] == "map" and isinstance(kind[2], tuple):
        return _left_out_inside(kind[2], f"{path}{{}}")
    return {}


# ---------------------------------------------------------------------------
# Delta
# ---------------------------------------------------------------------------

def delta_schema(columns: Sequence[Tuple[str, Any]]) -> Dict[str, Any]:
    """*columns* as the struct a Delta ``metaData.schemaString`` holds."""
    return {"type": "struct", "fields": _delta_fields(columns)}


def _delta_fields(columns: Sequence[Tuple[str, Any]]) -> List[Dict[str, Any]]:
    return [{"name": name, "type": _delta_type(kind), "nullable": True, "metadata": {}}
            for name, kind in columns if _why_not(kind) is None]


def _delta_type(kind: Any) -> Any:
    if isinstance(kind, tuple):
        if kind[0] == "decimal":
            return f"decimal({kind[1]},{kind[2]})"
        if kind[0] == "list":
            return {"type": "array", "elementType": _delta_type(kind[1]), "containsNull": True}
        if kind[0] == "map":
            return {"type": "map", "keyType": _delta_type(kind[1]), "valueType": _delta_type(kind[2]),
                    "valueContainsNull": True}
        if kind[0] == "struct":
            return {"type": "struct", "fields": _delta_fields(kind[1])}
    return kind


def has_timestamp_without_zone(columns: Sequence[Tuple[str, Any]]) -> bool:
    """Whether a Delta schema of *columns* has a ``timestamp_ntz`` anywhere:
    a type a table may hold only when its protocol says so."""
    def inside(kind: Any) -> bool:
        if kind == "timestamp_ntz":
            return True
        if isinstance(kind, tuple):
            if kind[0] in ("list", "map"):
                return any(inside(part) for part in kind[1:])
            if kind[0] == "struct":
                return any(inside(inner) for _name, inner in kind[1] if _why_not(inner) is None)
        return False
    return any(inside(kind) for _name, kind in columns if _why_not(kind) is None)


# ---------------------------------------------------------------------------
# Iceberg
# ---------------------------------------------------------------------------
# Every field of an Iceberg schema has a number, and the number is the field:
# a reader that knew the table before takes field 7 for the column it was.
# A column keeps its number from one version of the mirror to the next for as
# long as it is what it was, or something the format lets a column become
# (``int`` to ``long``, ``float`` to ``double``, a decimal of more digits).
# A column that comes back as something else is another column and is given
# a number never used before.

def iceberg_schema(columns: Sequence[Tuple[str, Any]], before: Optional[Dict[str, Any]],
                   last_id: int) -> Tuple[List[Dict[str, Any]], int]:
    """*columns* as the ``fields`` of an Iceberg schema, and the highest
    field number given so far.

    *before* is the schema of the mirror's last version (``None`` for a new
    mirror) and *last_id* its ``last-column-id``: numbers are taken from the
    first for the columns it has, and counted on from the second.
    """
    counter = [max(int(last_id), _highest_id(before))]
    fields = _iceberg_fields(columns, (before or {}).get("fields"), counter)
    return fields, counter[0]


def _highest_id(kind: Any) -> int:
    """The highest field number anywhere in a schema or a type."""
    return max(_ids_in(kind), default=0)


def _iceberg_plain(kind: Any) -> Any:
    if isinstance(kind, tuple):
        if kind[0] == "decimal":
            return f"decimal({kind[1]},{kind[2]})"
        if kind[0] == "fixed":
            return f"fixed[{kind[1]}]"
    return kind


_ICEBERG_DECIMAL = re.compile(r"^decimal\((\d+),\s*(\d+)\)$")


def _still_the_column(before: Any, kind: Any) -> bool:
    """Whether a column that was *before* (a type of the last schema) and is
    *kind* now is the same column to Iceberg."""
    if before is None:
        return False
    if isinstance(before, dict):
        return isinstance(kind, tuple) and kind[0] == before.get("type")
    if isinstance(kind, tuple) and kind[0] in ("list", "map", "struct"):
        return False
    now = _iceberg_plain(kind)
    if before == now or (before, now) in (("int", "long"), ("float", "double")):
        return True
    was, is_now = _ICEBERG_DECIMAL.match(str(before)), _ICEBERG_DECIMAL.match(str(now))
    return bool(was and is_now and was.group(2) == is_now.group(2) and int(is_now.group(1)) >= int(was.group(1)))


def _next_id(counter: List[int]) -> int:
    counter[0] += 1
    return counter[0]


def _iceberg_fields(columns: Sequence[Tuple[str, Any]], before: Any, counter: List[int]) -> List[Dict[str, Any]]:
    had = {str(field.get("name")): field for field in (before or []) if isinstance(field, dict)}
    fields = []
    for name, kind in columns:
        if _why_not(kind) is not None:
            continue
        was = had.get(name)
        same = was is not None and isinstance(was.get("id"), int) and _still_the_column(was.get("type"), kind)
        number = was["id"] if same else _next_id(counter)
        fields.append({"id": number, "name": name, "required": False,
                       "type": _iceberg_type(kind, was.get("type") if same else None, counter)})
    return fields


def _iceberg_type(kind: Any, before: Any, counter: List[int]) -> Any:
    """*kind* as Iceberg writes it; the numbers inside it from *before*, the
    type the column had, where that still holds."""
    if not isinstance(kind, tuple) or kind[0] in ("decimal", "fixed"):
        return _iceberg_plain(kind)
    before = before if isinstance(before, dict) else {}

    def inner(part: Any, id_key: str, type_key: str) -> Tuple[int, Any]:
        same = isinstance(before.get(id_key), int) and _still_the_column(before.get(type_key), part)
        number = before[id_key] if same else _next_id(counter)
        return number, _iceberg_type(part, before.get(type_key) if same else None, counter)

    if kind[0] == "list":
        number, element = inner(kind[1], "element-id", "element")
        return {"type": "list", "element-id": number, "element": element, "element-required": False}
    if kind[0] == "map":
        key_number, key = inner(kind[1], "key-id", "key")
        value_number, value = inner(kind[2], "value-id", "value")
        return {"type": "map", "key-id": key_number, "key": key,
                "value-id": value_number, "value": value, "value-required": False}
    return {"type": "struct", "fields": _iceberg_fields(kind[1], before.get("fields"), counter)}


def iceberg_name_mapping(fields: Sequence[Dict[str, Any]], shapes: Iterable[Columns], before_mapping: Any,
                         last_id: int) -> Tuple[List[Dict[str, Any]], int]:
    """The names a reader finds the fields of a schema under, in a file, and
    the highest number given so far.

    The table's files are written by this library and carry no field
    numbers.  A reader is told, by the table property
    ``schema.name-mapping.default``, which name in a file is which field.

    The mapping names every column the files have, and every field inside
    one, whether the schema has it or not.  Iceberg lets a mapping pass over
    what the schema does not have, and pyiceberg refuses a file with a column
    its mapping does not name; so a column that is left out of the schema is
    named too, under a number no field of the schema has, and a reader that
    goes by the schema's numbers reads none of it.  Such a name keeps the
    number the mapping of the version before gave it (*before_mapping*, as
    parsed from that version's property); a new one is counted on from
    *last_id*.
    """
    taken = set(_ids_in({"fields": list(fields)}))
    counter = [max([int(last_id)] + list(taken))]

    def entries(tree: Dict[str, Any], in_schema: Dict[str, Tuple[int, Any]],
                before: Dict[str, Any]) -> List[Dict[str, Any]]:
        out = []
        for name, inside in tree.items():
            was = before.get(name)
            known = in_schema.get(name)
            if known is not None:
                number, kind = known
            else:
                kind = None
                number = was.get("field-id") if isinstance(was, dict) else None
                if not isinstance(number, int) or number in taken:
                    number = _next_id(counter)
                taken.add(number)
            entry: Dict[str, Any] = {"field-id": number, "names": [name]}
            if inside:
                entry["fields"] = entries(inside, _parts_of(kind), _named_in(was.get("fields") if isinstance(was, dict) else None))
            out.append(entry)
        return out

    mapping = entries(_tree_of(shapes),
                      {str(field["name"]): (field["id"], field["type"]) for field in fields},
                      _named_in(before_mapping))
    return mapping, counter[0]


def _tree_of(shapes: Iterable[Columns]) -> Dict[str, Any]:
    """Every name the files have, and under each the names inside it: the
    fields of a struct, ``element`` for a list, ``key`` and ``value`` for a
    map, as a Parquet file names them."""
    tree: Dict[str, Any] = {}

    def add(into: Dict[str, Any], name: str, what: Any) -> None:
        node = into.setdefault(str(name), {})
        if isinstance(what, list) and what:
            if what[0] == "struct" and len(what) == 2:
                for inner_name, inner in what[1]:
                    add(node, inner_name, inner)
            elif what[0] == "list" and len(what) == 2:
                add(node, "element", what[1])
            elif what[0] == "map" and len(what) == 3:
                add(node, "key", what[1])
                add(node, "value", what[2])

    for shape in shapes:
        for name, what in shape:
            add(tree, name, what)
    return tree


def _parts_of(kind: Any) -> Dict[str, Tuple[int, Any]]:
    """``name -> (number, type)`` of what is inside a type of a schema."""
    if isinstance(kind, dict):
        if kind.get("type") == "struct":
            return {str(field["name"]): (field["id"], field["type"]) for field in kind.get("fields") or []}
        if kind.get("type") == "list":
            return {"element": (kind["element-id"], kind["element"])}
        if kind.get("type") == "map":
            return {"key": (kind["key-id"], kind["key"]), "value": (kind["value-id"], kind["value"])}
    return {}


def _named_in(mapping: Any) -> Dict[str, Any]:
    """``name -> entry`` of a name mapping, or of the ``fields`` of one of its entries."""
    out: Dict[str, Any] = {}
    for entry in mapping if isinstance(mapping, list) else []:
        if isinstance(entry, dict):
            for name in entry.get("names") or []:
                out.setdefault(str(name), entry)
    return out


def _ids_in(kind: Any) -> List[int]:
    """Every field number in a schema or a type."""
    found: List[int] = []
    if isinstance(kind, dict):
        for key in ("id", "element-id", "key-id", "value-id"):
            if isinstance(kind.get(key), int):
                found.append(kind[key])
        for key in ("type", "element", "key", "value"):
            found.extend(_ids_in(kind.get(key)))
        for field in kind.get("fields") or []:
            found.extend(_ids_in(field))
    return found

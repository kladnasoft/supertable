# route: supertable.engine.arrow_result
"""Turn streamed Arrow batches into the DataFrame callers expect.

Every read goes through the streaming path, so this is the single place where
Arrow becomes a DataFrame — a polars one. pyarrow's defaults need help in one
place; see below.

DECIMALS WITH SCALE ZERO
    DuckDB types ``SUM`` of an integer as ``decimal128(38, 0)`` — exact, scale
    zero, i.e. an integer. pyarrow maps decimals to ``object`` (Python
    ``Decimal``), which is exact but useless for arithmetic, and the old
    ``fetchdf()`` path mapped them to ``float64``, which is ergonomic but wrong:

        9007199254740995   exact
        9007199254740996   via float64

    A scale-zero decimal casts to ``int64`` losslessly, which is both. Only
    above 2**63 does that fail, and then the column is left as the decimal it
    is: exact, as DuckDB computed it. It used to be widened to float64 there,
    on the grounds that exactness was gone at that magnitude anyway. It was
    not: ``SUM`` of 2**62 + 1 and 2**62 + 2 is 9223372036854775811, and came
    back as 9.223372036854776e18.

DECIMALS WITH A SCALE
    Left as float64, matching the old path. Keeping them exact would be
    defensible, but it turns an ordinary numeric column into Python ``Decimal``
    objects for every consumer, and the characterization suite seals float here.
    Only the scale-zero case is changed, because there the exact answer is also
    the ergonomic one — there is no trade to make.

Both of those problems were pandas problems. polars holds a null inside an
Int64 and has a real date type, so the coercions this module was originally
written to work around simply do not arise.

INTERVALS
    DuckDB's INTERVAL (``ts - ts``, ``MAX(ts) - MIN(ts)``, ``INTERVAL 1
    HOUR``) reaches Arrow as months, days and nanoseconds.  polars has no
    such type and does not take it: a result with an INTERVAL column was an
    error, and one with no rows a panic out of ``execute`` that is not even
    an ``Exception``.  An interval of days and time is a length of time, and
    is returned as one: ``Duration('us')``, a day being 24 hours.  An
    interval that holds months has no length (a month is 28 to 31 days), so
    it is REFUSED, with an error that names the column and says what to
    write instead.  It is not turned into 30-day months.

    A ``Duration('us')`` counts microseconds in 64 bits: 106,751,991 days
    and a few hours, either way.  A longer interval is REFUSED as well.  It
    used to come back as another length: the days were multiplied out in 64
    bits and wrapped, so ``106751992 * INTERVAL 1 DAY`` was returned as minus
    106,751,991 days.

WHOLE NUMBERS OF MORE THAN 38 DIGITS
    DuckDB hands a HUGEINT and a UHUGEINT to Arrow as ``decimal128(38, 0)``,
    which holds 38 digits.  A HUGEINT can have 39 (to 2**127), and Arrow
    passes its bits on: the column said 38 digits and held more, and polars
    gave such a value back rounded to 38.  A UHUGEINT from 2**127 is handed
    over with its top bit read as a sign: ``md5_number('b')``, which is
    190532336368564675417118094528692087698, came back as
    -149750030552373788046256512903076123760, and 2**128 - 1 as -1.

    A result cannot hold such a number, so it is REFUSED
    (``WholeNumberTooWide``), with an error that names the column and says
    what to write instead; a number of up to 38 digits is returned as it
    was.  Which columns are UHUGEINT is not in the Arrow schema: the reader
    is told by whoever ran the query (``unsigned``).

WHAT POLARS WOULD CHANGE
    Three things DuckDB returns and polars does not hold as they are.  A MAP
    that is NULL: polars reads a map as a list of key/value structs and
    takes a NULL map for an empty one, so ``CAST(NULL AS MAP(...))`` and
    ``histogram()`` over no rows came back as ``[]``; pyarrow makes the same
    list of the map and keeps which are NULL, before polars reads it.  A
    TIME of ``24:00:00``, which DuckDB has and polars has not: it came back
    as NULL, and is REFUSED.  And a value of a type that has no form outside
    the engine (a BIGNUM reaches Arrow as opaque bytes, and came back as
    them): REFUSED, for a frame and for a stream alike.

INSIDE A LIST, A STRUCT, A MAP
    What is refused of a column's own values is refused of the values inside
    it: the elements of a LIST or an ARRAY, the fields of a STRUCT, the keys
    and values of a MAP, the members of a UNION, to any depth.  It used to be
    asked of the top of a column only, and ``[TIME '24:00:00']`` came back as
    ``[NULL]``, ``[340282366920938463463374607431768211455::UHUGEINT]`` as
    ``[-1]``, a HUGEINT of 39 digits in a list rounded by the frame's own
    conversion to Python, and a BIGNUM in a struct as bytes.  A stream is
    held to the same for the numbers and the BIGNUM; the time of day it
    hands on as Arrow has it, as it does at the top of a column.

    What lies under a parent that is NULL is not a value of the result and
    is not asked.  Which of the numbers inside a column are UHUGEINT is told
    by whoever ran the query, laid out as the column's type is
    (``unsigned_inside``); where that does not lie as Arrow's type does,
    every number below is taken for one, so a negative one is refused rather
    than returned on a guess.

A TYPE FOR A WHOLE COLUMN
    ``materialize`` converts ordinary batches as they arrive and the returned
    frame holds the result's rows. Scale-zero decimals are first replayed from
    anonymous IPC storage, so every value decides the column's one type: Int64
    where every value fits, the exact decimal otherwise. A consumer that reads
    batch by batch (``stream``) still has its types from the first batch; it
    cannot have them from what it has not read.
"""

from __future__ import annotations

from typing import List, Optional

import pyarrow as pa

from supertable.config.defaults import logger
from supertable.utils.arrow_maps import _list_of, _maps_as_lists
from supertable.utils.polars_after_fork import made_by_a_fork, refuse_a_pool_without_threads
from supertable.utils.schema import iter_arrow_arrays, iter_arrow_types, struct_fields


#: What an INTERVAL of days and time is returned as.
_INTERVAL_AS = pa.duration("us")
_MICROS_A_DAY = 86_400_000_000


#: An interval of at most this many microseconds is surely held by 64 bits
#: of them (2**63 is 9,223,372,036,854,775,808); one that may be longer is
#: counted exactly.
_MICROS_SURELY_HELD = 9.2e18


class IntervalHasMonths(ValueError):
    """An INTERVAL result holds months, which have no fixed length."""


class IntervalTooLong(ValueError):
    """An INTERVAL result is longer than ``Duration('us')`` holds."""


class WholeNumberTooWide(ValueError):
    """A whole number of the result has more than 38 digits."""


class NoPythonValue(ValueError):
    """A frame contains a value that does not have a Python representation."""


#: How many of its units a day has, for a time of day.
_UNITS_A_DAY = {"s": 86_400, "ms": 86_400_000, "us": 86_400_000_000, "ns": 86_400_000_000_000}


def _kinds_inside(kind: pa.DataType) -> tuple:
    """The types one level down in *kind*: what a list is of, the fields of
    a struct, the key and the value of a map, the members of a union.
    Nothing for a type that holds no other."""
    if not kind.num_fields:
        # Nearly every column of nearly every result: one question, no more.
        return ()
    if pa.types.is_map(kind):
        return (kind.key_type, kind.item_type)
    if _list_of(kind) is not None:
        return (kind.value_type,)
    if pa.types.is_struct(kind) or pa.types.is_union(kind):
        return tuple(kind.field(at).type for at in range(kind.num_fields))
    return ()


def _arrays_inside(array) -> tuple:
    """The arrays one level down in *array*, one for each of
    ``_kinds_inside`` and in that order.  What lies under a parent that is
    NULL is left out: it is no value of the result, and the engine is free
    to leave anything there."""
    kind = array.type
    if not kind.num_fields:
        return ()
    if pa.types.is_map(kind):
        # A map is laid out as a list of key/value structs, and is read as
        # one (nothing is copied): Arrow flattens a list, and has no way to
        # flatten a map.
        entries = array.cast(pa.list_(pa.struct([
            pa.field("key", kind.key_type, nullable=False),
            pa.field("value", kind.item_type),
        ]))).flatten()
        return struct_fields(entries)
    if _list_of(kind) is not None:
        return (array.flatten(),)
    if pa.types.is_struct(kind):
        return struct_fields(array)
    if pa.types.is_union(kind):
        return tuple(array.field(at) for at in range(kind.num_fields))
    return ()


def _found_inside(kind: pa.DataType, asked):
    """What *asked* says of the first type inside *kind* (at any depth, not
    *kind* itself) it says anything of; ``None`` when it says nothing of
    any."""
    for below in _kinds_inside(kind):
        found = asked(below) or _found_inside(below, asked)
        if found:
            return found
    return None


def _leaves(array, unsigned=None):
    """Yield ``(leaf, is_unsigned)`` for every array at the bottom of
    *array*: itself, when it holds no other.

    *unsigned* says which of them DuckDB typed UHUGEINT, laid out as the
    type is: ``True`` for such a leaf, a tuple of as many of these as the
    type has inside it, ``None`` for none.  Where it does not lie as Arrow's
    type does, which leaf is the unsigned one is not known, and every leaf
    below is taken for one.
    """
    inside = _arrays_inside(array)
    if not inside:
        yield array, unsigned is not None
        return
    if unsigned is None:
        below = (None,) * len(inside)
    elif isinstance(unsigned, tuple) and len(unsigned) == len(inside):
        below = unsigned
    else:
        below = (True,) * len(inside)
    for one, mark in zip(inside, below):
        yield from _leaves(one, mark)


def _chunks(column) -> list:
    return column.chunks if isinstance(column, pa.ChunkedArray) else [column]


def _no_form_outside(kind: pa.DataType):
    """The engine's name for *kind* when it is a type that has no form
    outside the engine, ``None`` for every other type."""
    if getattr(kind, "extension_name", None) == "arrow.opaque":
        return getattr(kind, "type_name", None) or "a type of the engine's own"
    return None


def refuse_types_no_result_holds(schema) -> None:
    """Raise ``ValueError`` for a result with a column of a type that has no
    form outside the engine, or with such a type inside a column: DuckDB
    hands such a value (a BIGNUM) to Arrow as opaque bytes, and the bytes
    were what was returned."""
    for field in schema or ():
        kind = field.type
        what = _no_form_outside(kind)
        if what:
            raise ValueError(
                f"column '{field.name}' of the result is of a type that has no form outside the "
                f"engine ({what}); write CAST(... AS VARCHAR) for its text"
            )
        what = kind.num_fields and _found_inside(kind, _no_form_outside)
        if what:
            raise ValueError(
                f"column '{field.name}' of the result holds values of a type that has no form "
                f"outside the engine ({what}); write CAST(... AS VARCHAR) for their text"
            )


def _refuse_a_time_past_the_day(table: pa.Table) -> None:
    """Raise ``ValueError`` for a time of day of 24:00:00, which DuckDB has
    and a frame has not: polars read it as NULL.  Asked of a column of
    times and of the times inside a column."""
    import pyarrow.compute as pc

    if table.num_rows == 0:
        return

    def refuse(times, name: str) -> None:
        counted = pa.int64() if pa.types.is_time64(times.type) else pa.int32()
        latest = pc.max(times.cast(counted)).as_py()
        if latest is not None and latest >= _UNITS_A_DAY.get(times.type.unit, latest + 1):
            raise ValueError(
                f"column '{name}' of the result holds the time of day 24:00:00, which a "
                f"result cannot hold; write CAST(... AS VARCHAR) for its text"
            )

    for position, field in enumerate(table.schema):
        kind = field.type
        if pa.types.is_time(kind):
            refuse(table.column(position), field.name)
        elif kind.num_fields and _found_inside(kind, pa.types.is_time):
            for chunk in _chunks(table.column(position)):
                for leaf, _unsigned in _leaves(chunk):
                    if pa.types.is_time(leaf.type) and len(leaf):
                        refuse(leaf, field.name)


def _is_bounded_temporal(kind: pa.DataType) -> bool:
    return (pa.types.is_date32(kind) or pa.types.is_timestamp(kind)
            or (pa.types.is_duration(kind) and kind.unit == "s"))


def _refuse_unrepresentable_temporal_values(table: pa.Table) -> None:
    """Guard DuckDB infinity and Polars second-to-millisecond overflow."""
    import pyarrow.compute as pc

    def check(values, name: str) -> None:
        kind = values.type
        is_date = pa.types.is_date32(kind)
        integer = pa.int32() if is_date else pa.int64()
        integers = values.cast(integer)
        limits = pc.min_max(integers).as_py()
        low, high = limits["min"], limits["max"]
        if high is None:
            return
        infinity = (2 ** 31 - 1) if is_date else (2 ** 63 - 1)
        if not pa.types.is_duration(kind):
            negative_infinity = low == -infinity or (
                low < -infinity and pc.any(pc.equal(integers, -infinity)).as_py()
            )
            if high == infinity or negative_infinity:
                sentinel = "infinity" if high == infinity else "-infinity"
                raise ValueError(
                    f"column {name!r} of the result holds {kind} {sentinel!r}; "
                    "cast it to VARCHAR for its text or convert it to NULL in SQL"
                )
        if getattr(kind, "unit", None) == "s":
            maximum = (2 ** 63 - 1) // 1000
            if low < -maximum or high > maximum:
                raise ValueError(
                    f"column {name!r} of the result exceeds the frame's millisecond "
                    "range; cast it to VARCHAR or return its numeric count"
                )

    if not table.num_rows:
        return
    for position, field in enumerate(table.schema):
        if _is_bounded_temporal(field.type):
            check(table.column(position), field.name)
        elif ((field.type.num_fields or pa.types.is_dictionary(field.type))
              and any(_is_bounded_temporal(kind) for kind in iter_arrow_types(field.type))):
            for values in iter_arrow_arrays(table.column(position)):
                if _is_bounded_temporal(values.type):
                    check(values, field.name)


def _refuse_types_no_frame_holds(schema: pa.Schema) -> None:
    """Raise ``ValueError`` for a column polars cannot hold.

    A union: Arrow can abort if it flattens a null-containing struct into a
    union child, so it is refused before the values are walked.  A struct with
    two fields of one name, as ``row(1, 2)`` and ``(a, b)`` make them: polars
    kept the last value and dropped the others without a word, or panicked.
    """
    for field in schema:
        if not (field.type.num_fields or pa.types.is_dictionary(field.type)):
            continue
        for kind in iter_arrow_types(field.type):
            if pa.types.is_union(kind):
                raise ValueError(
                    f"column {field.name!r} of the result cannot be returned as a frame "
                    f"({field.type}); cast it in the query, to VARCHAR for instance"
                )
            if pa.types.is_struct(kind) and len({below.name for below in kind}) < kind.num_fields:
                raise ValueError(
                    f"column {field.name!r} of the result holds a row whose fields have no names "
                    f"of their own ({field.type}), and a frame keeps one value for each name; "
                    f"name them in the query: struct_pack(a := ..., b := ...)"
                )


def _failed_python_conversion(error: BaseException) -> bool:
    return (isinstance(error, (OverflowError, ValueError))
            or type(error).__name__ == "PanicException")


def as_python(frame, read=None):
    """Convert frame values to Python, reporting conversion errors as exceptions."""
    try:
        return frame.rows() if read is None else read(frame)
    except BaseException as error:
        if not _failed_python_conversion(error):
            raise
        column_name = None
        for column in frame.iter_columns():
            try:
                column.to_list()
            except BaseException as failure:
                if not _failed_python_conversion(failure):
                    raise
                column_name = column.name
                break
        where = f"column {column_name!r} of the result" if column_name else "the result"
        raise NoPythonValue(
            f"{where} contains a value Python cannot represent; "
            "cast it to an appropriate type in the query, such as VARCHAR"
        ) from error


def _is_interval(kind: pa.DataType) -> bool:
    return kind == pa.month_day_nano_interval()


def _months_refused(name: str) -> IntervalHasMonths:
    return IntervalHasMonths(
        f"column '{name}' of the result is an INTERVAL that holds months, "
        f"which have no fixed length; write CAST(... AS VARCHAR) for its "
        f"text, or take its parts with date_part() or date_diff()"
    )


def _too_long(name: str) -> IntervalTooLong:
    return IntervalTooLong(
        f"column '{name}' of the result is an INTERVAL longer than a result "
        f"holds (106,751,991 days, about 292,000 years); write CAST(... AS "
        f"VARCHAR) for its text, or take its parts with date_part() or "
        f"date_diff()"
    )


def _too_wide(name: str) -> WholeNumberTooWide:
    return WholeNumberTooWide(
        f"column '{name}' of the result holds a whole number of more than 38 "
        f"digits, which a result cannot hold exactly; write CAST(... AS "
        f"VARCHAR) for its digits, or CAST(... AS DOUBLE) for a rounded number"
    )


def refuse_unsigned_past_the_sign(column, name: str = "") -> None:
    """Raise ``WholeNumberTooWide`` for a UHUGEINT column that holds a value
    from 2**127: Arrow shows it as a negative number, which no value of the
    column is."""
    if len(column) == 0 or not pa.types.is_decimal(column.type):
        return
    import pyarrow.compute as pc

    least = pc.min(column).as_py()
    if least is not None and least < 0:
        raise _too_wide(name)


def refuse_more_digits_than_held(column, name: str = "") -> None:
    """Raise ``WholeNumberTooWide`` for a decimal column that holds a value
    of more digits than its type says it has.

    Asked of the column's least and greatest value, which Arrow gives
    exactly.  (Its own full validation lets -2**127 through: it takes the
    absolute value in 128 bits, and that one has none.)"""
    kind = column.type
    if len(column) == 0 or not pa.types.is_decimal(kind):
        return
    import pyarrow.compute as pc
    from decimal import Decimal

    ends = pc.min_max(column).as_py()
    limit = Decimal(10) ** (kind.precision - kind.scale)
    for end in (ends.get("min"), ends.get("max")):
        # ``copy_abs`` and the comparison are exact; ``abs`` would round.
        if end is not None and end.copy_abs() >= limit:
            raise _too_wide(name)


def _is_what_a_hugeint_is_handed_as(kind: pa.DataType) -> bool:
    """Whether *kind* is what DuckDB hands Arrow for a HUGEINT and a
    UHUGEINT: the one type of a result that can hold more than it says."""
    return pa.types.is_decimal(kind) and kind.precision == 38 and kind.scale == 0


def columns_with_whole_numbers_inside(schema) -> tuple:
    """The positions of the columns of *schema* that hold, inside a list, a
    struct, a map or a union, what a HUGEINT is handed to Arrow as."""
    return tuple(position for position, kind in enumerate(schema.types if schema is not None else ())
                 if kind.num_fields and _found_inside(kind, _is_what_a_hugeint_is_handed_as))


def refuse_wide_numbers_inside(data, unsigned_inside=(), positions=None) -> None:
    """Raise ``WholeNumberTooWide`` for a whole number of more than 38
    digits inside a column of *data* (a table or a record batch, as the
    engine gave it): an element of a list, a field of a struct, a key or a
    value of a map, a member of a union, at any depth.

    *unsigned_inside*: ``(position, marks)`` for each column that holds a
    UHUGEINT inside it, the marks as ``_leaves`` reads them.  *positions*:
    the columns to ask, for a caller that has them from the schema already
    (``columns_with_whole_numbers_inside``).
    """
    if data.num_rows == 0:
        return
    if positions is None:
        positions = columns_with_whole_numbers_inside(data.schema)
    if not positions:
        return
    marks = dict(unsigned_inside or ())
    names = data.schema.names
    for position in positions:
        if not 0 <= position < data.num_columns:
            continue
        for chunk in _chunks(data.column(position)):
            for leaf, unsigned in _leaves(chunk, marks.get(position)):
                if not _is_what_a_hugeint_is_handed_as(leaf.type):
                    continue
                if unsigned:
                    refuse_unsigned_past_the_sign(leaf, names[position])
                refuse_more_digits_than_held(leaf, names[position])


def _interval_chunk_as_duration(chunk, name: str):
    """One Arrow array of intervals as durations, read from its buffer:
    sixteen bytes a value (months and days as 32 bits each, nanoseconds as
    64).  ``None`` when the buffer cannot be read that way, and when a value
    may be longer than 64 bits of microseconds hold: the caller then counts
    each value exactly."""
    try:
        import numpy as np

        layout = np.dtype([("months", "<i4"), ("days", "<i4"), ("nanos", "<i8")])
        data = np.frombuffer(chunk.buffers()[1], dtype=layout,
                             count=len(chunk), offset=chunk.offset * layout.itemsize)
        valid = (None if chunk.null_count == 0
                 else chunk.is_valid().to_numpy(zero_copy_only=False))
    except Exception:
        return None
    months = data["months"] if valid is None else data["months"][valid]
    if months.any():
        raise _months_refused(name)
    # 64 bits wrap in silence here, so what may not fit is not multiplied out.
    about = np.abs(data["days"].astype("float64") * _MICROS_A_DAY
                   + data["nanos"].astype("float64") / 1000)
    if valid is not None:
        about = about[valid]
    if about.size and about.max() > _MICROS_SURELY_HELD:
        return None
    micros = data["days"].astype("int64") * _MICROS_A_DAY + data["nanos"] // 1000
    return pa.array(micros, type=pa.int64(),
                    mask=None if valid is None else ~valid).cast(_INTERVAL_AS)


def _interval_as_duration(column, name: str = ""):
    """An Arrow month/day/nanosecond interval column as ``Duration('us')``.

    Raises ``IntervalHasMonths`` when a value holds months, and
    ``IntervalTooLong`` when one is longer than the duration holds.
    """
    chunks = column.chunks if isinstance(column, pa.ChunkedArray) else [column]
    converted = []
    for chunk in chunks:
        if len(chunk) == 0:
            converted.append(pa.array([], type=_INTERVAL_AS))
            continue
        quick = _interval_chunk_as_duration(chunk, name)
        if quick is not None:
            converted.append(quick)
            continue
        micros = []
        for value in chunk.to_pylist():
            if value is None:
                micros.append(None)
                continue
            months, days, nanos = value
            if months:
                raise _months_refused(name)
            length = days * _MICROS_A_DAY + nanos // 1000
            if not -2 ** 63 <= length < 2 ** 63:
                raise _too_long(name)
            micros.append(length)
        converted.append(pa.array(micros, type=pa.int64()).cast(_INTERVAL_AS))
    if isinstance(column, pa.ChunkedArray):
        return pa.chunked_array(converted, type=_INTERVAL_AS)
    return converted[0]


def conform_column(column, target: pa.DataType, name: str = ""):
    """*column* as *target*: a cast, or the one conversion Arrow has no cast
    for.  Raises as ``cast`` does, and ``IntervalHasMonths`` and
    ``IntervalTooLong``."""
    if _is_interval(column.type) and target == _INTERVAL_AS:
        return _interval_as_duration(column, name)
    if column.type == target:
        return column
    return column.cast(target)


def normalize_arrow_schema(
        schema: pa.Schema, *, for_pandas: bool = False, scale_zero_int64=None,
):
    """Apply the type rule to a schema alone. Returns ``(schema, changed)``.

    Split out so the buffered and streamed paths cannot drift: a stream must
    declare its schema before it has seen any data, so it needs the rule
    without a table to apply it to, and every batch is then cast to what this
    returned. See :func:`normalize_arrow_types` for the rule itself.
    ``scale_zero_int64`` carries materialize's whole-result decision per column;
    ``None`` applies the ordinary schema-only rule.
    """
    fields, changed = [], False
    for position, field in enumerate(schema):
        target = field.type
        if pa.types.is_decimal(field.type):
            if field.type.scale == 0 and (
                    scale_zero_int64 is None or scale_zero_int64[position]):
                target = pa.int64()
                changed = True
            elif for_pandas:
                target = pa.float64()
                changed = True
        elif _is_interval(field.type):
            target = _INTERVAL_AS
            changed = True
        if target is not field.type:
            fields.append(pa.field(field.name, target, field.nullable))
        else:
            fields.append(field)
    return (pa.schema(fields) if changed else schema), changed


def normalize_arrow_types(table: pa.Table, *, for_pandas: bool = False,
                          unsigned=(), scale_zero_int64=None) -> pa.Table:
    """Cast columns whose Arrow type converts badly to the target frame.

    *unsigned* are the positions of the columns DuckDB typed UHUGEINT.  A
    whole number of more than 38 digits is refused (``WholeNumberTooWide``):
    see the module's note.

    The two targets need different things, so this is not one rule:

    scale-zero decimals become int64 for BOTH. DuckDB types an integer SUM as
    decimal128(38, 0), and an integer is what it is — int64 is exact and usable.

    scaled decimals are left alone. They were widened to float64 when the
    target could be pandas, which has no Decimal type; polars does, and for a
    money column that exactness is the entire point — float64 silently loses
    cents at scale. The ``for_pandas`` switch is kept because the rule it
    encodes is real, but nothing in the library asks for pandas any more.
    """
    if table.num_columns == 0:
        return table

    target_schema, changed = normalize_arrow_schema(
        table.schema, for_pandas=for_pandas, scale_zero_int64=scale_zero_int64,
    )
    fields = list(target_schema)
    if not changed:
        return table

    for position in unsigned:
        if 0 <= position < table.num_columns:
            refuse_unsigned_past_the_sign(table.column(position), table.schema.names[position])

    if any(_is_interval(field.type) for field in table.schema):
        # No cast in Arrow for this one; the others are cast as they were.
        columns = []
        for position, target in enumerate(fields):
            column = table.column(position)
            if _is_interval(column.type):
                column = _interval_as_duration(column, target.name)
            elif target.type != column.type:
                try:
                    column = column.cast(target.type)
                except (pa.ArrowInvalid, pa.ArrowNotImplementedError):
                    # left as Decimal rather than lose a digit
                    refuse_more_digits_than_held(column, target.name)
            columns.append(column)
        return pa.Table.from_arrays(columns, names=table.schema.names)

    try:
        return table.cast(pa.schema(fields))
    except (pa.ArrowInvalid, pa.ArrowNotImplementedError) as e:
        # A value past 2**63 in one of the columns.  That column stays the
        # exact decimal it is; every other is still cast.
        logger.debug(f"[arrow] exact int cast failed, keeping the decimal: {e}")
        columns = []
        for position, target in enumerate(fields):
            column = table.column(position)
            if target.type != column.type:
                try:
                    column = column.cast(target.type)
                except (pa.ArrowInvalid, pa.ArrowNotImplementedError):
                    # left as Decimal rather than lose a digit
                    refuse_more_digits_than_held(column, target.name)
            columns.append(column)
        try:
            return pa.Table.from_arrays(columns, names=table.schema.names)
        except Exception:
            return table


def deduplicate_column_names(table: pa.Table) -> pa.Table:
    """Give repeated column names a suffix, as SQL engines do.

    Arrow permits duplicate field names and DuckDB produces them routinely —
    ``SELECT * FROM a JOIN b ON a.id = b.id`` yields two columns called ``id``.
    polars refuses to build a frame from that, so an ordinary join raised
    DuplicateError through ``execute()`` while ``stream()`` returned the rows
    unbothered: the same query, two different outcomes, depending only on how
    the caller asked for it.

    Renaming rather than dropping, because both columns carry real and
    different data. The first occurrence keeps the bare name so an unambiguous
    reference still resolves; later ones take ``_1``, ``_2``, which is what the
    pandas path did before the polars migration. A suffix that would itself
    collide is skipped rather than silently overwriting.
    """
    names = table.schema.names
    if len(set(names)) == len(names):
        return table                       # the overwhelmingly common case

    taken = set()
    renamed: List[str] = []
    for name in names:
        if name not in taken:
            renamed.append(name)
            taken.add(name)
            continue
        n = 1
        while f"{name}_{n}" in taken or f"{name}_{n}" in names:
            n += 1
        renamed.append(f"{name}_{n}")
        taken.add(f"{name}_{n}")
    logger.debug(f"[arrow] duplicate column names resolved: {names} -> {renamed}")
    return table.rename_columns(renamed)


def batches_to_polars(batches: List[pa.RecordBatch],
                      schema: Optional[pa.Schema] = None, unsigned=(), unsigned_inside=(),
                      _scale_zero_int64=None):
    """Assemble streamed batches into one polars frame.

    An empty result still needs its columns, which is why the schema is passed
    separately — a caller that selects nothing should get an empty frame with
    the right shape, not a shapeless one.

    *unsigned*: the positions of the columns DuckDB typed UHUGEINT (see
    ``normalize_arrow_types``).  *unsigned_inside*: the columns that hold a
    UHUGEINT inside them, and where (see ``refuse_wide_numbers_inside``).
    """
    import polars as pl

    if not batches:
        if schema is None:
            return pl.DataFrame()
        _refuse_types_no_frame_holds(schema)
        return _as_frame(deduplicate_column_names(
            normalize_arrow_types(
                schema.empty_table(), for_pandas=False,
                scale_zero_int64=_scale_zero_int64,
            )))
    table = pa.Table.from_batches(batches, schema=schema)
    _refuse_types_no_frame_holds(table.schema)
    # The numbers inside a column, before anything is made of the table:
    # ``normalize_arrow_types`` asks about the columns that are numbers.
    refuse_wide_numbers_inside(table, unsigned_inside)
    table = normalize_arrow_types(
        table, for_pandas=False, unsigned=unsigned,
        scale_zero_int64=_scale_zero_int64,
    )
    return _as_frame(deduplicate_column_names(table))


def _as_frame(table: pa.Table):
    """``polars.from_arrow``, with a refusal where polars panics.

    polars turns an Arrow type it does not know into a Rust panic, which
    reaches Python as a ``BaseException``: it went past every ``except
    Exception`` of the read path, and ``DataReader.execute`` raised where it
    returns an error status for everything else.  It is an error like any
    other here.
    """
    import polars as pl

    refuse_types_no_result_holds(table.schema)
    _refuse_a_time_past_the_day(table)
    _refuse_unrepresentable_temporal_values(table)
    if made_by_a_fork() and table.num_rows and any(
            column.num_chunks > 1 or pa.types.is_string(column.type) or pa.types.is_dictionary(column.type)
            for column in table.columns):
        # What polars makes on its threads; the other types it takes as they are.
        refuse_a_pool_without_threads("A read whose result is made into a frame")
    try:
        # A MAP that is NULL stays NULL: see the module's note.
        return pl.from_arrow(_maps_as_lists(table))
    except BaseException as e:
        if type(e).__name__ != "PanicException":
            raise
        kinds = ", ".join(f"{field.name}: {field.type}" for field in table.schema)
        raise ValueError(
            f"the result has a column of a type that cannot be returned as a "
            f"frame ({kinds}); cast it in the query, to VARCHAR for instance"
        ) from None


def _assemble_frames_incrementally(
        batches, schema, unsigned, unsigned_inside, scale_zero_int64=None,
):
    frame = None
    for batch in batches:
        if schema is None:
            schema = batch.schema
        piece = batches_to_polars(
            [batch], schema, unsigned=unsigned, unsigned_inside=unsigned_inside,
            _scale_zero_int64=scale_zero_int64,
        )
        if frame is None:
            frame = piece
        else:
            frame.vstack(piece, in_place=True)
    if frame is None:
        return batches_to_polars(
            [], schema, unsigned=unsigned, unsigned_inside=unsigned_inside,
            _scale_zero_int64=scale_zero_int64,
        )
    return frame


def _materialize_with_decimal_replay(batches, schema, unsigned, unsigned_inside, positions):
    """Spool raw batches to anonymous IPC storage while settling decimal casts."""
    import tempfile
    import pyarrow.compute as pc

    fits_int64 = [True] * len(schema)
    with tempfile.TemporaryFile() as spool:
        with pa.ipc.new_stream(spool, schema) as writer:
            for batch in batches:
                for position in unsigned:
                    refuse_unsigned_past_the_sign(
                        batch.column(position), schema.names[position],
                    )
                refuse_wide_numbers_inside(batch, unsigned_inside)
                for position in positions:
                    column = batch.column(position)
                    name = schema.names[position]
                    refuse_more_digits_than_held(column, name)
                    ends = pc.min_max(column).as_py()
                    for value in (ends.get("min"), ends.get("max")):
                        if value is not None and not -2 ** 63 <= value < 2 ** 63:
                            fits_int64[position] = False
                writer.write_batch(batch)
        spool.seek(0)
        reader = pa.ipc.open_stream(spool)
        return _assemble_frames_incrementally(
            reader, schema, unsigned, unsigned_inside, fits_int64,
        )


def materialize(handle):
    """Drain a stream into a DataFrame without retaining its Arrow batch list.

    Scale-zero decimals require a whole-result decision: every value must fit
    int64 before any batch casts to it. Those results are replayed from an
    anonymous IPC temporary file; other results are converted one batch at a
    time. The returned Polars frame still holds the result's own rows.
    """
    import polars as pl

    if handle is None:
        return pl.DataFrame()
    try:
        as_read = getattr(handle, "batches_as_read", None)
        unsigned = getattr(handle, "unsigned", None)
        unsigned = tuple(unsigned) if isinstance(unsigned, (tuple, list, set, frozenset)) else ()
        inside = getattr(handle, "unsigned_inside", None)
        inside = tuple(inside) if isinstance(inside, (tuple, list)) else ()
        schema = getattr(handle, "schema_as_read", None)
        use_as_read = callable(as_read) and isinstance(schema, pa.Schema)
        if not use_as_read:
            schema = getattr(handle, "schema", None)
        if isinstance(schema, pa.Schema):
            _refuse_types_no_frame_holds(schema)
            refuse_types_no_result_holds(schema)
        batches = as_read() if use_as_read else handle.batches()
        if isinstance(schema, pa.Schema):
            positions = tuple(
                position for position, field in enumerate(schema)
                if pa.types.is_decimal(field.type) and field.type.scale == 0
            )
            if positions:
                return _materialize_with_decimal_replay(
                    batches, schema, unsigned, inside, positions,
                )
        return _assemble_frames_incrementally(batches, schema, unsigned, inside)
    finally:
        handle.close()


class TableStreamHandle:
    """A closeable stream over an Arrow table already produced by a command."""

    def __init__(self, table: pa.Table):
        self.schema = table.schema
        self.schema_as_read = table.schema
        self.unsigned = ()
        self.unsigned_inside = ()
        self._table = table
        self._closed = False

    def batches_as_read(self):
        try:
            yield from self._table.to_batches()
        finally:
            self.close()

    def batches(self):
        return self.batches_as_read()

    def cancel(self, failed: str = ""):
        """No read is under way that could be stopped: the table is here."""
        self.close()

    def close(self):
        self._closed = True

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()
        return False


def _response_table(handle) -> pa.Table:
    """Consume a result stream into one normalized Arrow table.

    This deliberately retains Arrow as the only full-column intermediate. The
    old query_sql path made a Polars frame as well, then allocated a second set
    of Python row containers. Whole-result decimal typing still sees all batches,
    so an integer SUM that overflows late keeps the old exact Decimal semantics.
    """
    as_read = getattr(handle, "batches_as_read", None)
    schema = getattr(handle, "schema_as_read", None)
    unsigned = getattr(handle, "unsigned", ())
    unsigned = tuple(unsigned) if isinstance(unsigned, (tuple, list, set, frozenset)) else ()
    inside = getattr(handle, "unsigned_inside", ())
    inside = tuple(inside) if isinstance(inside, (tuple, list)) else ()
    if callable(as_read) and isinstance(schema, pa.Schema):
        batches = list(as_read())
    else:
        schema = getattr(handle, "schema", None)
        batches = list(handle.batches())
    if batches:
        table = pa.Table.from_batches(batches, schema=schema)
    elif isinstance(schema, pa.Schema):
        table = schema.empty_table()
    else:
        table = pa.table({})
    _refuse_types_no_frame_holds(table.schema)
    refuse_wide_numbers_inside(table, inside)
    table = normalize_arrow_types(table, for_pandas=False, unsigned=unsigned)
    return deduplicate_column_names(table)


def query_response(handle, transport):
    """Build ``(columns, rows, metadata)`` directly from guarded Arrow values.

    ``transport`` is the caller's recursive JSON-boundary policy. Values cross
    natively through one Series per column; lazy zip avoids both a Polars result
    frame and a retained second list of row dictionaries or tuples.
    """
    table = _maps_as_lists(_response_table(handle))
    # These are the same refusals _as_frame applies before the old Polars path.
    refuse_types_no_result_holds(table.schema)
    _refuse_a_time_past_the_day(table)
    _refuse_unrepresentable_temporal_values(table)

    import polars as pl

    columns = list(table.schema.names)
    # Only the schema crosses into Polars, to keep its established public dtype
    # spellings without allocating a single result cell in a Polars frame.
    # As a frame of no rows: a type polars panics at is an error like any other.
    dtypes = _as_frame(table.schema.empty_table()).schema
    metadata = [
        {"name": name, "type": str(dtypes[name]), "nullable": True}
        for name in columns
    ]
    rows = []
    # Bound the temporary Python column lists independently of result width or
    # length. The response itself grows; the second full set of values does not.
    for offset in range(0, table.num_rows, 8192):
        length = min(8192, table.num_rows - offset)
        values_by_column = []
        for position, name in enumerate(columns):
            try:
                # A Series per Arrow column uses the same native conversion as
                # the old frame.rows(), without constructing a full result frame.
                values = pl.from_arrow(
                    table.column(position).slice(offset, length)
                ).to_list()
            except BaseException as error:
                if not _failed_python_conversion(error):
                    raise
                raise NoPythonValue(
                    f"column {name!r} of the result contains a value Python cannot "
                    "represent; cast it to an appropriate type in the query, such as VARCHAR"
                ) from error
            values_by_column.append(values)
        # zip is lazy: no second list of row tuples is retained.
        rows.extend(
            [transport(value) for value in row]
            for row in zip(*values_by_column)
        )
    return columns, rows, metadata

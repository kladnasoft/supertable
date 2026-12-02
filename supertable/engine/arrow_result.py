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

A TYPE FOR A WHOLE COLUMN
    ``materialize`` holds the whole result before it makes a frame, and
    settles each column's type on all of its values: Int64 where every
    value fits, the exact decimal otherwise.  It used to be handed batches
    a stream had already cast, and a stream declares its types on its first
    batch: a result whose first value past 2**63 lay in a later batch was an
    error from ``execute`` and an answer when the rows came in another
    order.  A consumer that reads batch by batch (``stream``) still has its
    types from the first batch; it cannot have them from what it has not
    read.
"""

from __future__ import annotations

from typing import List, Optional

import pyarrow as pa

from supertable.config.defaults import logger
from supertable.utils.arrow_maps import _maps_as_lists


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


#: How many of its units a day has, for a time of day.
_UNITS_A_DAY = {"s": 86_400, "ms": 86_400_000, "us": 86_400_000_000, "ns": 86_400_000_000_000}


def refuse_types_no_result_holds(schema) -> None:
    """Raise ``ValueError`` for a result with a column of a type that has no
    form outside the engine: DuckDB hands such a value (a BIGNUM) to Arrow
    as opaque bytes, and the bytes were what was returned."""
    for field in schema or ():
        if getattr(field.type, "extension_name", None) == "arrow.opaque":
            what = getattr(field.type, "type_name", None) or "a type of the engine's own"
            raise ValueError(
                f"column '{field.name}' of the result is of a type that has no form outside the "
                f"engine ({what}); write CAST(... AS VARCHAR) for its text"
            )


def _refuse_a_time_past_the_day(table: pa.Table) -> None:
    """Raise ``ValueError`` for a time of day of 24:00:00, which DuckDB has
    and a frame has not: polars read it as NULL."""
    import pyarrow.compute as pc

    for position, field in enumerate(table.schema):
        if not pa.types.is_time(field.type) or table.num_rows == 0:
            continue
        counted = pa.int64() if pa.types.is_time64(field.type) else pa.int32()
        latest = pc.max(table.column(position).cast(counted)).as_py()
        if latest is not None and latest >= _UNITS_A_DAY.get(field.type.unit, latest + 1):
            raise ValueError(
                f"column '{field.name}' of the result holds the time of day 24:00:00, which a "
                f"result cannot hold; write CAST(... AS VARCHAR) for its text"
            )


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


def normalize_arrow_schema(schema: pa.Schema, *, for_pandas: bool = False):
    """Apply the type rule to a schema alone. Returns ``(schema, changed)``.

    Split out so the buffered and streamed paths cannot drift: a stream must
    declare its schema before it has seen any data, so it needs the rule
    without a table to apply it to, and every batch is then cast to what this
    returned. See :func:`normalize_arrow_types` for the rule itself.
    """
    fields, changed = [], False
    for field in schema:
        target = field.type
        if pa.types.is_decimal(field.type):
            if field.type.scale == 0:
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
                          unsigned=()) -> pa.Table:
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

    target_schema, changed = normalize_arrow_schema(table.schema, for_pandas=for_pandas)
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
                      schema: Optional[pa.Schema] = None, unsigned=()):
    """Assemble streamed batches into one polars frame.

    An empty result still needs its columns, which is why the schema is passed
    separately — a caller that selects nothing should get an empty frame with
    the right shape, not a shapeless one.

    *unsigned*: the positions of the columns DuckDB typed UHUGEINT (see
    ``normalize_arrow_types``).
    """
    import polars as pl

    if not batches:
        if schema is None:
            return pl.DataFrame()
        return _as_frame(deduplicate_column_names(
            normalize_arrow_types(schema.empty_table(), for_pandas=False)))
    table = normalize_arrow_types(pa.Table.from_batches(batches, schema=schema),
                                  for_pandas=False, unsigned=unsigned)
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


def materialize(handle):
    """Drain a stream handle into a DataFrame, always closing it.

    This is what makes ``execute`` a thin wrapper over ``stream`` rather than a
    second implementation: there is one way to read, and buffering is just a
    consumer that keeps everything.

    A handle that can hand its batches over as the engine gave them
    (``batches_as_read``) is asked for those, with the schema they have: each
    column's type is then settled here on all of its values, and not on the
    first batch as a stream has to settle it.
    """
    import polars as pl

    if handle is None:
        return pl.DataFrame()
    try:
        as_read = getattr(handle, "batches_as_read", None)
        unsigned = getattr(handle, "unsigned", None)
        unsigned = tuple(unsigned) if isinstance(unsigned, (tuple, list, set, frozenset)) else ()
        schema = getattr(handle, "schema_as_read", None)
        if callable(as_read) and isinstance(schema, pa.Schema):
            batches = list(as_read())
            return batches_to_polars(batches, schema, unsigned=unsigned)
        batches = list(handle.batches())
        return batches_to_polars(batches, getattr(handle, "schema", None), unsigned=unsigned)
    finally:
        handle.close()

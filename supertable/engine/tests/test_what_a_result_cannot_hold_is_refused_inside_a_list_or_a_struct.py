"""
What a result cannot hold is refused wherever in a column it lies.

The checks of a result (``arrow_result``) were asked of the top of a column
only.  The same values inside a column came back as something else, under
``Status.OK``:

* ``SELECT [TIME '24:00:00']`` as ``[NULL]``;
* ``SELECT [340282366920938463463374607431768211455::UHUGEINT]`` as ``[-1]``,
  through ``execute`` and through ``stream``;
* a HUGEINT of 39 digits in a list rounded to 38 by the frame's conversion
  to Python (``to_list``, ``rows``);
* a BIGNUM in a struct as its bytes.

They are refused as at the top of a column, inside a LIST, an ARRAY, a
STRUCT, a MAP (its keys and its values) and a UNION, to any depth.  Two
things stay as they were: a stream hands a time of day on as Arrow has it,
and what a result holds is returned with the types it had.

Held here on ``arrow_result`` and a ``StreamHandle`` over a DuckDB of its own;
``tests/characterization`` reads a table.
"""
from __future__ import annotations

import datetime as dt
from decimal import Decimal

import duckdb
import polars as pl
import pyarrow as pa
import pytest

from supertable.engine import arrow_result as ar
from supertable.engine.duckdb import (
    StreamHandle, _columns_typed_uhugeint, _columns_with_uhugeint_inside)

WIDE = pa.decimal128(38, 0)
MOST = 10 ** 38 - 1                     # the last number of 38 digits
LATE = "TIME '24:00:00'"
A_DAY = 86_400_000_000                  # 24:00:00 in microseconds
BIG = "'12345678901234567890123456789012345678901234567890'::BIGNUM"

#: Every way a value lies inside a column; ``{}`` is the value.
INSIDE = {
    "a list": "[{}]",
    "a list, after a NULL": "[NULL, {}]",
    "a struct": "{{'a': {}}}",
    "a list of structs": "[{{'a': {}}}]",
    "a struct of a list": "{{'a': 1, 'b': [{}]}}",
    "a list of lists": "[[{}]]",
    "the value of a map": "MAP {{'k': {}}}",
    "the key of a map": "MAP {{{}: 1}}",
    "a map in a map": "MAP {{'k': MAP {{'j': {}}}}}",
    "an array": "array_value({})",
}
EVERYWHERE = pytest.mark.parametrize("where", list(INSIDE))


def handle_of(sql: str, rows: int = 1000) -> StreamHandle:
    """A stream over *sql*, in batches of *rows*, as the engine makes one."""
    con = duckdb.connect()
    cursor = con.cursor()
    result = cursor.execute(sql)
    unsigned = _columns_typed_uhugeint(result)
    unsigned_inside = _columns_with_uhugeint_inside(result)
    reader = (result.to_arrow_reader(rows) if hasattr(result, "to_arrow_reader")
              else result.fetch_record_batch(rows))
    return StreamHandle(reader=reader, cursor=cursor, connection=con, views=[], dv_keys=[],
                        cache=None, unsigned=unsigned, unsigned_inside=unsigned_inside)


def frame_of(sql: str, rows: int = 1000) -> pl.DataFrame:
    return ar.materialize(handle_of(sql, rows))


def streamed(sql: str, rows: int = 1000) -> pa.Table:
    handle = handle_of(sql, rows)
    return pa.Table.from_batches(list(handle.batches()), schema=handle.schema)


def arrow_of(sql: str) -> pa.Table:
    """The result of *sql* as DuckDB hands it to Arrow (pyarrow itself makes
    no number of 39 digits of a type of 38)."""
    return duckdb.connect().execute(sql).to_arrow_table()


def select(where: str, value: str, name: str) -> str:
    return f"SELECT {INSIDE[where].format(value)} AS {name}, 1 AS k"


def leaves_of(table: pa.Table, name: str) -> list:
    return [value for chunk in table.column(name).chunks
            for leaf, _unsigned in ar._leaves(chunk) for value in leaf.to_pylist()]


# ---------------------------------------------------------------------------
# A time of day of 24:00:00
# ---------------------------------------------------------------------------

@EVERYWHERE
def test_a_time_of_24_hours_inside_a_column_is_refused(where):
    with pytest.raises(ValueError, match="column 'late' of the result holds the time of day 24:00:00"):
        frame_of(select(where, LATE, "late"))                # was NULL where the time is


@pytest.mark.parametrize("sql", [
    f"SELECT [TIME '23:59:59', {LATE}] AS late",
    f"SELECT [TIMETZ '24:00:00+00'] AS late",
    f"SELECT {{'at': CASE WHEN i = 700 THEN {LATE} ELSE TIME '12:00:00' END}} AS late FROM range(1000) t(i)",
    f"SELECT list(CASE WHEN i = 7 THEN {LATE} ELSE TIME '12:00:00' END) AS late FROM range(10) t(i)",
])
def test_one_such_time_among_others_is_enough(sql):
    with pytest.raises(ValueError, match="'late' of the result holds the time of day 24:00:00"):
        frame_of(sql)


@pytest.mark.parametrize("where", ["a list", "a struct", "the value of a map", "an array"])
def test_a_stream_hands_the_time_on_as_arrow_has_it(where):
    """As it does at the top of a column: Arrow holds 24:00:00, a frame does not."""
    table = streamed(select(where, LATE, "late"))

    assert A_DAY in [leaf.cast(pa.int64()).to_pylist()[0] for chunk in table.column("late").chunks
                     for leaf, _unsigned in ar._leaves(chunk) if pa.types.is_time(leaf.type)]


def test_every_other_time_of_day_inside_a_column_is_returned():
    frame = frame_of("SELECT [TIME '23:59:59.999999', TIME '00:00:00', NULL] AS l, "
                     "{'at': TIME '12:00:00'} AS s, MAP {TIME '01:02:03': TIME '04:05:06'} AS m")

    assert frame["l"].to_list() == [[dt.time(23, 59, 59, 999999), dt.time(0, 0), None]]
    assert frame["s"].to_list() == [{"at": dt.time(12, 0)}]
    assert frame["m"].to_list() == [[{"key": dt.time(1, 2, 3), "value": dt.time(4, 5, 6)}]]


# ---------------------------------------------------------------------------
# A whole number of more than 38 digits
# ---------------------------------------------------------------------------

@EVERYWHERE
@pytest.mark.parametrize("value", [
    f"{2 ** 128 - 1}::UHUGEINT",                             # came back as -1
    f"{2 ** 127}::UHUGEINT",
    "md5_number('b')",                                       # came back negative
])
def test_an_unsigned_number_from_2_to_the_127_inside_a_column_is_refused(where, value):
    sql = select(where, value, "wide")

    with pytest.raises(ar.WholeNumberTooWide, match="column 'wide' of the result .* more than 38 digits"):
        frame_of(sql)
    with pytest.raises(ar.WholeNumberTooWide, match="'wide'"):
        list(handle_of(sql).batches())                       # the stream handed the negative number on


@EVERYWHERE
@pytest.mark.parametrize("value", [
    f"{MOST + 1}::HUGEINT",
    f"{2 ** 127 - 1}::HUGEINT",
    f"(-{2 ** 127 - 1}::HUGEINT - 1)",                       # -2**127
    f"{MOST + 1}::UHUGEINT",                                 # 39 digits, and below 2**127
    "md5_number('a')",
])
def test_a_number_of_39_digits_inside_a_column_is_refused(where, value):
    sql = select(where, value, "wide")

    with pytest.raises(ar.WholeNumberTooWide, match="column 'wide' of the result .* more than 38 digits"):
        frame_of(sql)                                        # the frame held it, and gave it rounded
    with pytest.raises(ar.WholeNumberTooWide, match="'wide'"):
        list(handle_of(sql).batches())


def test_what_the_frame_made_of_such_a_number():
    """What the refusal is for: polars holds the 39 digits and hands 38."""
    number = 2 ** 127 - 1
    held = arrow_of(f"SELECT [{number}::HUGEINT] AS v")

    assert held.schema.field("v").type.value_type == WIDE
    assert pl.from_arrow(held)["v"].to_list() != [[Decimal(number)]]
    with pytest.raises(ar.WholeNumberTooWide, match="'v'"):
        ar.batches_to_polars(held.to_batches(), held.schema)


@EVERYWHERE
def test_a_number_that_fits_inside_a_column_is_returned_as_it_was(where):
    for value in (f"{MOST}::UHUGEINT", f"-{MOST}::HUGEINT", "5::UHUGEINT", "-7::HUGEINT"):
        sql = select(where, value, "n")
        number = Decimal(int(value.split("::")[0]))

        assert number in leaves_of(streamed(sql), "n")
        frame = frame_of(sql)
        assert frame.height == 1 and frame["k"].to_list() == [1]
        assert number in leaves_of(frame.to_arrow(), "n")


def test_the_types_inside_a_column_are_as_they_were():
    frame = frame_of(f"SELECT [{MOST}::UHUGEINT, 5::UHUGEINT, NULL] AS l, {{'h': -7::HUGEINT, 'u': 5::UHUGEINT}} AS s, "
                     "[sum(i)] AS total, sum(i) AS top FROM range(10) t(i)")

    assert frame["l"].to_list() == [[Decimal(MOST), Decimal(5), None]]
    assert frame["s"].to_list() == [{"h": Decimal(-7), "u": Decimal(5)}]
    assert frame["total"].to_list() == [[Decimal(45)]] and frame["top"].to_list() == [45]
    assert frame.schema["l"] == pl.List(pl.Decimal(38, 0)) and frame.schema["top"] == pl.Int64


# ---------------------------------------------------------------------------
# Which of the numbers inside a column are unsigned
# ---------------------------------------------------------------------------

MARKED = ("SELECT 5::UHUGEINT AS top, [5::UHUGEINT] AS l, {'h': 5::HUGEINT, 'u': 5::UHUGEINT} AS s, "
          "MAP {5::UHUGEINT: 5::HUGEINT} AS m, array_value(5::UHUGEINT) AS a, "
          "[{'x': 'a', 'y': [5::UHUGEINT]}] AS deep, [5::HUGEINT] AS signed, "
          "union_value(u := 5::UHUGEINT)::UNION(t VARCHAR, u UHUGEINT) AS un, 1 AS i, "
          "MAP {'k': MAP {5::HUGEINT: 5::UHUGEINT}} AS mm")


def test_where_the_unsigned_numbers_lie_is_asked_of_duckdb():
    result = duckdb.connect().cursor().execute(MARKED)

    assert _columns_typed_uhugeint(result) == (0,)
    assert _columns_with_uhugeint_inside(result) == (
        (1, (True,)),
        (2, (None, True)),
        (3, (True, None)),
        (4, (True,)),
        (5, ((None, (True,)),)),
        (7, (None, True)),
        (9, (None, (None, True))),
    )
    assert _columns_with_uhugeint_inside(object()) == ()


def test_the_marks_lie_as_arrows_types_do():
    """One mark for each type Arrow has inside the column's type, level by
    level: DuckDB lists an ARRAY's length and a UNION's tag besides, and
    neither is a type inside Arrow's."""
    result = duckdb.connect().cursor().execute(MARKED)
    marks = dict(_columns_with_uhugeint_inside(result))
    schema = result.to_arrow_reader(10).schema if hasattr(result, "to_arrow_reader") else result.fetch_record_batch(10).schema

    def alike(mark, kind) -> bool:
        if not isinstance(mark, tuple):
            return True
        inside = ar._kinds_inside(kind)
        return len(mark) == len(inside) and all(alike(one, below) for one, below in zip(mark, inside))

    assert marks and all(alike(mark, schema.field(position).type) for position, mark in marks.items())
    assert ar.columns_with_whole_numbers_inside(schema) == (1, 2, 3, 4, 5, 6, 7, 9)


@pytest.mark.parametrize("sql", [
    f"SELECT {{'h': -7::HUGEINT, 'u': {MOST}::UHUGEINT}} AS n",
    f"SELECT MAP {{-1::HUGEINT: {MOST}::UHUGEINT}} AS n",
    f"SELECT MAP {{{MOST}::UHUGEINT: -1::HUGEINT}} AS n",
    f"SELECT [{{'h': -{MOST}::HUGEINT, 'u': [5::UHUGEINT]}}] AS n",
    "SELECT [-1::HUGEINT] AS n",
])
def test_a_negative_number_beside_an_unsigned_one_is_not_taken_for_one(sql):
    assert frame_of(sql).height == 1
    assert streamed(sql).num_rows == 1


def test_a_wide_unsigned_number_beside_a_negative_one_is_refused():
    sql = f"SELECT {{'h': -7::HUGEINT, 'u': {2 ** 128 - 7}::UHUGEINT}} AS wide"

    with pytest.raises(ar.WholeNumberTooWide, match="'wide'"):
        frame_of(sql)                                        # {'h': -7, 'u': -7}
    with pytest.raises(ar.WholeNumberTooWide, match="'wide'"):
        list(handle_of(sql).batches())


def test_marks_that_do_not_lie_as_the_type_does_refuse_a_negative_number():
    """Which number is the unsigned one is then not known, and a negative
    one is not returned on a guess."""
    pair = pa.struct([("a", WIDE), ("b", WIDE)])
    table = pa.table({"s": pa.array([{"a": Decimal(-1), "b": Decimal(2)}], type=pair)})

    ar.refuse_wide_numbers_inside(table)                                 # no unsigned number: -1 is -1
    ar.refuse_wide_numbers_inside(table, ((0, (None, True)),))           # ``b`` is the unsigned one
    ar.refuse_wide_numbers_inside(table, ((1, (True, None)),))           # another column's marks
    with pytest.raises(ar.WholeNumberTooWide, match="'s'"):
        ar.refuse_wide_numbers_inside(table, ((0, (True, None)),))       # ``a`` is
    for unlike in ((True,), (True, None, None), True, ((True,), None)):
        with pytest.raises(ar.WholeNumberTooWide, match="'s'"):
            ar.refuse_wide_numbers_inside(table, ((0, unlike),))


# ---------------------------------------------------------------------------
# A union, which only a stream hands on
# ---------------------------------------------------------------------------

def test_a_union_is_asked_about_its_members():
    wide = f"SELECT union_value(u := {2 ** 128 - 1}::UHUGEINT)::UNION(t VARCHAR, u UHUGEINT) AS wide"

    with pytest.raises(ar.WholeNumberTooWide, match="'wide'"):
        list(handle_of(wide).batches())                      # -1
    with pytest.raises(ValueError, match="'wide'.*cannot be returned as a frame"):
        frame_of(wide)
    assert streamed("SELECT union_value(t := 'x')::UNION(t VARCHAR, u UHUGEINT) AS fine").num_rows == 1
    assert streamed(f"SELECT union_value(u := {MOST}::UHUGEINT)::UNION(t VARCHAR, u UHUGEINT) AS fine").num_rows == 1
    with pytest.raises(ValueError, match="'big' of the result holds values of a type that has no form"):
        list(handle_of(f"SELECT union_value(b := {BIG}) AS big").batches())


# ---------------------------------------------------------------------------
# A type that has no form outside the engine
# ---------------------------------------------------------------------------

@EVERYWHERE
def test_a_bignum_inside_a_column_is_refused_for_a_frame_and_for_a_stream(where):
    sql = select(where, BIG, "big")
    refused = r"column 'big' of the result holds values of a type that has no form outside the engine \(bignum\)"

    with pytest.raises(ValueError, match=refused):
        frame_of(sql)                                        # was its bytes
    with pytest.raises(ValueError, match=refused):
        list(handle_of(sql).batches())


def test_the_check_of_a_schema_goes_into_its_types():
    plain = pa.schema([("a", pa.list_(pa.int64())), ("b", pa.struct([("x", pa.binary())])),
                       ("c", pa.map_(pa.string(), pa.list_(pa.time64("us"))))])

    ar.refuse_types_no_result_holds(plain)
    assert ar._found_inside(plain.field("c").type, pa.types.is_time)
    assert not ar._found_inside(plain.field("a").type, pa.types.is_time)
    assert not ar._found_inside(pa.time64("us"), pa.types.is_time), "the type itself is not inside itself"


# ---------------------------------------------------------------------------
# What lies under a parent that is NULL
# ---------------------------------------------------------------------------

def under_a_null(kind: str, values, null_first: bool):
    """Two values, each in a parent of its own; the first parent NULL or not."""
    mask = pa.array([null_first, False])
    if kind == "list":
        return pa.ListArray.from_arrays(pa.array([0, 1, 2], type=pa.int32()), values, mask=mask)
    if kind == "array":
        return pa.FixedSizeListArray.from_arrays(values, 1, mask=mask)
    if kind == "struct":
        return pa.StructArray.from_arrays([values], names=["a"], mask=mask)
    return pa.MapArray.from_arrays(pa.array([0, 1, 2], type=pa.int32()), pa.array(["k", "j"]), values, mask=mask)


@pytest.mark.parametrize("kind", ["list", "array", "struct", "map"])
def test_what_lies_under_a_null_parent_is_not_asked(kind):
    """The engine may leave anything there, and it is no value of the result."""
    late = pa.array([A_DAY, 1], type=pa.time64("us"))
    wide = pa.array([Decimal(-1), Decimal(1)], type=WIDE)
    marks = ((0, (None, True) if kind == "map" else (True,)),)

    hidden = pa.table({"late": under_a_null(kind, late, True)})
    ar._refuse_a_time_past_the_day(hidden)
    frame = ar.batches_to_polars(hidden.to_batches(), hidden.schema)
    assert frame["late"].to_list()[0] is None and frame.height == 2
    ar.refuse_wide_numbers_inside(pa.table({"wide": under_a_null(kind, wide, True)}), marks)

    with pytest.raises(ValueError, match="'late' of the result holds the time of day 24:00:00"):
        ar._refuse_a_time_past_the_day(pa.table({"late": under_a_null(kind, late, False)}))
    with pytest.raises(ar.WholeNumberTooWide, match="'wide'"):
        ar.refuse_wide_numbers_inside(pa.table({"wide": under_a_null(kind, wide, False)}), marks)


def test_a_slice_is_asked_about_what_it_shows():
    late = pa.ListArray.from_arrays(pa.array([0, 1, 2], type=pa.int32()), pa.array([A_DAY, 1], type=pa.time64("us")))

    ar._refuse_a_time_past_the_day(pa.table({"late": late.slice(1)}))
    with pytest.raises(ValueError, match="24:00:00"):
        ar._refuse_a_time_past_the_day(pa.table({"late": late.slice(0, 1)}))


# ---------------------------------------------------------------------------
# Wherever in the result it lies
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("beside", ["", "i::HUGEINT AS n, "], ids=["alone", "beside a column of numbers"])
@pytest.mark.parametrize("at", [0, 2500, 4999])
def test_a_number_too_wide_inside_any_batch_is_refused(beside, at):
    """A stream of five batches: the first is looked at when the stream
    settles its types (beside a column of numbers), the others as they are
    read."""
    sql = (f"SELECT {beside}[CASE WHEN i = {at} THEN {2 ** 128 - 1}::UHUGEINT ELSE i::UHUGEINT END] AS wide "
           "FROM range(5000) t(i) ORDER BY i")

    with pytest.raises(ar.WholeNumberTooWide, match="'wide'"):
        list(handle_of(sql).batches())
    with pytest.raises(ar.WholeNumberTooWide, match="'wide'"):
        frame_of(sql)
    whole = frame_of(sql.replace(str(2 ** 128 - 1), str(MOST)))
    assert whole.height == 5000 and whole["wide"].to_list()[at] == [Decimal(MOST)]


def test_a_time_of_24_hours_inside_a_later_batch_is_refused():
    sql = (f"SELECT {{'at': CASE WHEN i = 4999 THEN {LATE} ELSE TIME '12:00:00' END}} AS late "
           "FROM range(5000) t(i) ORDER BY i")

    with pytest.raises(ValueError, match="'late' of the result holds the time of day 24:00:00"):
        frame_of(sql)


def test_an_empty_result_has_its_columns():
    frame = frame_of("SELECT [i::UHUGEINT] AS l, {'at': TIME '12:00:00'} AS s, MAP {i::HUGEINT: 1} AS m "
                     "FROM range(3) t(i) WHERE i > 5")

    assert frame.height == 0
    assert frame.schema["l"] == pl.List(pl.Decimal(38, 0)) and frame.schema["s"] == pl.Struct({"at": pl.Time})


def test_a_result_without_a_list_or_a_struct_is_asked_nothing_more(monkeypatch):
    def not_asked(array):
        raise AssertionError(f"walked into {array.type}")

    monkeypatch.setattr(ar, "_arrays_inside", not_asked)
    sql = "SELECT sum(i) AS s, 5::UHUGEINT AS u, 'x' AS x, i, i::DECIMAL(18, 3) AS d FROM range(10) t(i) GROUP BY i"

    assert frame_of(sql).height == 10
    handle = handle_of(sql)
    assert sum(batch.num_rows for batch in handle.batches()) == 10
    assert handle._whole_numbers_inside == ()


def test_a_handle_that_does_not_say_is_read_as_before():
    """A handle of another engine has no ``unsigned_inside``; what it holds
    inside a column is still asked whether it fits."""
    class Plain:
        def __init__(self, table):
            self.table, self.schema, self.closed = table, table.schema, False

        def batches(self):
            yield from self.table.to_batches()

        def close(self):
            self.closed = True

    fits = Plain(pa.table({"n": pa.array([[Decimal(-1), Decimal(MOST)]], type=pa.list_(WIDE))}))
    assert ar.materialize(fits)["n"].to_list() == [[Decimal(-1), Decimal(MOST)]] and fits.closed

    wide = Plain(arrow_of(f"SELECT [{MOST + 1}::HUGEINT] AS n"))
    with pytest.raises(ar.WholeNumberTooWide, match="'n'"):
        ar.materialize(wide)
    assert wide.closed


# ---------------------------------------------------------------------------
# A row whose fields have no names of their own
# ---------------------------------------------------------------------------

def response_of(sql: str):
    return ar.query_response(handle_of(sql), lambda value: value)


@pytest.mark.parametrize("answer", [frame_of, response_of], ids=["execute", "query_sql"])
@pytest.mark.parametrize("rows", ["", " WHERE false"], ids=["a row", "no row"])
@pytest.mark.parametrize("value", [
    "row(1, 2)", "(1, 2)", "[row(1, 2)]", "{'a': row(1, 'b')}", "MAP {1: row(1, 2)}", "row(row(1), 2)",
    "array_value(row(1, 2))"])
def test_a_row_without_names_is_refused_for_a_frame(value, rows, answer):
    # {'': 2} before: the 1 was gone.  Without a row, and through query_sql, polars' panic went past ``except Exception``.
    with pytest.raises(ValueError, match=r"column 'v' of the result holds a row whose fields have no names.*struct_pack"):
        answer(f"SELECT {value} AS v FROM (SELECT 1){rows}")


def test_a_stream_hands_a_row_without_names_on_whole():
    (column,) = streamed("SELECT row(1, 2) AS v").columns

    assert [child.to_pylist() for child in column.chunk(0).flatten()] == [[1], [2]]


@pytest.mark.parametrize("answer", [lambda sql: frame_of(sql).rows(), lambda sql: [tuple(r) for r in response_of(sql)[1]]],
                         ids=["execute", "query_sql"])
def test_rows_with_names_and_a_row_of_one_value_are_answered(answer):
    assert answer("SELECT struct_pack(a := 1, b := 2) AS v, row(3) AS w, t FROM (VALUES (4, 5)) t(a, b)") == [
        ({"a": 1, "b": 2}, {"": 3}, {"a": 4, "b": 5})]
    assert answer("SELECT 1 AS v WHERE (1, 2) IN (SELECT row(1, 2))") == [(1,)]


def test_a_type_polars_panics_at_is_an_error_like_any_other(monkeypatch):
    class PanicException(BaseException):
        pass

    def panics(*_args, **_kwargs):
        raise PanicException("called `Result::unwrap()`")

    handle = handle_of("SELECT 1 AS v")
    monkeypatch.setattr(pl, "from_arrow", panics)
    with pytest.raises(ValueError, match="cannot be returned as a frame"):
        ar.query_response(handle, lambda value: value)

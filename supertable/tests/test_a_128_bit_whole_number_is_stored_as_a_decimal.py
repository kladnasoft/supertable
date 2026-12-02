"""
A 128-bit whole number is stored as ``DECIMAL(38, 0)``.

polars writes an ``Int128`` (and a ``UInt128``) column as sixteen bytes with
nothing in the file that says they are a number, and the engine reads what the
file says.  The write succeeded; ``SELECT x`` returned ``b'\\x05\\x00...'``
for 5, and ``WHERE x = 5`` and ``sum(x)`` were errors.  Arrow refuses the
footer of such a file, so it had no statistics either.

The writer now holds such a column as ``Decimal(38, 0)`` before anything else
looks at the frame: the widest whole number the engine reads from a file, and
what a result holds a number past 64 bits as.  A value of more than 38 digits
has no place in it and the frame is refused.

Held here on the two functions; ``tests/characterization`` writes and reads
such a table.
"""
from __future__ import annotations

from decimal import Decimal

import polars as pl
import pytest

from supertable.data_writer import _held_as_a_decimal, _wide_whole_numbers_as_decimals

pytestmark = pytest.mark.skipif(not hasattr(pl, "Int128"), reason="this polars has no 128-bit whole numbers")

HELD = pl.Decimal(38, 0)
SIGNED = getattr(pl, "Int128", None)
KINDS = [kind for kind in (SIGNED, getattr(pl, "UInt128", None)) if kind is not None]
MOST = 10 ** 38 - 1                     # 38 nines: the last number DECIMAL(38, 0) holds


@pytest.mark.parametrize("kind", KINDS)
def test_the_column_becomes_a_decimal_of_38_digits(kind):
    frame = pl.DataFrame({"id": [1, 2, 3, 4], "x": pl.Series([5, 2 ** 100, None, MOST], dtype=kind)})

    held = _wide_whole_numbers_as_decimals(frame)

    assert dict(held.schema) == {"id": pl.Int64, "x": HELD}
    assert held["x"].to_list() == [Decimal(5), Decimal(2 ** 100), None, Decimal(MOST)]
    assert held["id"].to_list() == [1, 2, 3, 4]


def test_a_negative_number_is_kept():
    frame = pl.DataFrame({"x": pl.Series([-1, -MOST, -(2 ** 100)], dtype=SIGNED)})

    assert _wide_whole_numbers_as_decimals(frame)["x"].to_list() == [
        Decimal(-1), Decimal(-MOST), Decimal(-(2 ** 100))]


@pytest.mark.parametrize("kind, value", [
    (SIGNED, MOST + 1), (SIGNED, -(MOST + 1)), (SIGNED, 2 ** 127 - 1), (SIGNED, -(2 ** 127)),
] + [(kind, value) for kind in KINDS[1:] for value in (MOST + 1, 2 ** 127, 2 ** 128 - 1)])
def test_a_number_of_more_than_38_digits_is_refused(kind, value):
    frame = pl.DataFrame({"id": [1, 2], "wide": pl.Series([5, value], dtype=kind)})

    with pytest.raises(ValueError, match="Column 'wide' holds a whole number of more than 38 digits"):
        _wide_whole_numbers_as_decimals(frame)


def test_inside_a_list_an_array_and_a_struct():
    frame = pl.DataFrame({
        "l": pl.Series([[1, 2], None, [2 ** 100, None]], dtype=pl.List(SIGNED)),
        "a": pl.Series([[1, 2], None, [3, 4]], dtype=pl.Array(SIGNED, 2)),
        "s": pl.Series([{"n": 1, "t": "x"}, None, {"n": None, "t": "y"}],
                       dtype=pl.Struct({"n": SIGNED, "t": pl.Utf8})),
        "ll": pl.Series([[[1], [2, 3]], [], None], dtype=pl.List(pl.List(SIGNED))),
        "ls": pl.Series([[{"n": 7}], None, []], dtype=pl.List(pl.Struct({"n": SIGNED}))),
    })

    held = _wide_whole_numbers_as_decimals(frame)

    assert dict(held.schema) == {
        "l": pl.List(HELD), "a": pl.Array(HELD, 2), "s": pl.Struct({"n": HELD, "t": pl.Utf8}),
        "ll": pl.List(pl.List(HELD)), "ls": pl.List(pl.Struct({"n": HELD})),
    }
    assert held["l"].to_list() == [[Decimal(1), Decimal(2)], None, [Decimal(2 ** 100), None]]
    assert held["a"].to_list() == [[Decimal(1), Decimal(2)], None, [Decimal(3), Decimal(4)]]
    assert held["s"].to_list() == [{"n": Decimal(1), "t": "x"}, None, {"n": None, "t": "y"}]
    assert held["ll"].to_list() == [[[Decimal(1)], [Decimal(2), Decimal(3)]], [], None]
    assert held["ls"].to_list() == [[{"n": Decimal(7)}], None, []]


def test_a_number_too_wide_inside_a_list_is_refused_too():
    frame = pl.DataFrame({"l": pl.Series([[1], [MOST + 1]], dtype=pl.List(SIGNED))})

    with pytest.raises(ValueError, match="Column 'l'"):
        _wide_whole_numbers_as_decimals(frame)


def test_a_frame_without_one_is_handed_back_as_it_is():
    frame = pl.DataFrame({
        "id": [1], "d": [Decimal("1.5")], "l": [[1, 2]], "s": [{"a": 1}],
        "w": pl.Series([Decimal(2 ** 100)], dtype=HELD),
    })

    assert _wide_whole_numbers_as_decimals(frame) is frame
    assert _wide_whole_numbers_as_decimals(pl.DataFrame()).width == 0


@pytest.mark.parametrize("dtype", [
    pl.Int64, pl.UInt64, pl.Utf8, pl.Decimal(38, 0), pl.Decimal(20, 2), pl.Datetime("us", "UTC"),
    pl.List(pl.Int64), pl.Array(pl.Float64, 3), pl.Struct({"a": pl.Utf8, "b": pl.List(pl.Int32)}),
])
def test_a_type_without_one_is_itself(dtype):
    assert _held_as_a_decimal(dtype) is dtype


def test_an_array_of_two_dimensions():
    wide = pl.Array(SIGNED, (2, 2))
    frame = pl.DataFrame({"m": pl.Series([[[1, 2], [3, 4]], None], dtype=wide)})

    held = _wide_whole_numbers_as_decimals(frame)

    assert held.schema["m"] == pl.Array(HELD, (2, 2))
    assert held["m"].to_list() == [[[Decimal(1), Decimal(2)], [Decimal(3), Decimal(4)]], None]

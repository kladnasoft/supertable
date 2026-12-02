"""
A frame that cannot be stored as it is given is refused, by name, before
anything is written.

Smaller things from an audit of the write, each of which ended in something
other than a refusal the caller could read:

* **A column without a name.**  It was stored under a name the caller never
  gave (``column_0`` from an Arrow table, ``C0`` to the engine from a polars
  frame); the write reported success, and a keyed write on ``""`` was then
  refused for a column that "is not present".
* **An Arrow DECIMAL of more than 38 digits.**  polars panicked over it, and
  a panic reaches Python as a ``BaseException``, past every handler.
* **A key or a version column that is ``__rowid__`` or ``__timestamp__``.**
  The writer gives every row its own, so the write matched nothing: an
  "upsert" keyed on ``__rowid__`` inserted its rows beside the ones it was
  meant to replace.
* **A version column that is a list, an array or a struct.**  The engine's
  own error came out of the write (``cannot perform '>' comparison between
  series ...``) where every other version that cannot be compared is a
  ``VersionNotComparable``.

Held here on the parts; ``tests/characterization`` writes such frames.
"""
from __future__ import annotations

import decimal
from types import SimpleNamespace

import polars as pl
import pyarrow as pa
import pytest

from supertable import processing
from supertable.data_writer import DataWriter, _as_a_frame, _holds_a_decimal_of_256_bits
from supertable.processing import VersionNotComparable, _is_newer


# ---------------------------------------------------------------------------
# What polars does not take, or renames
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("data", [
    pa.table({"": [1, 2], "v": ["a", "b"]}),
    pa.table({"": [1]}).to_batches()[0],
    pl.DataFrame({"": [1, 2], "v": ["a", "b"]}),
], ids=["an Arrow table", "a record batch", "a polars frame"])
def test_a_column_without_a_name_is_refused(data):
    with pytest.raises(ValueError, match="A column has no name"):
        _as_a_frame(data)                                    # stored as column_0, or C0


WIDE = pa.decimal256(20, 2)


@pytest.mark.parametrize("kind", [
    WIDE, pa.list_(WIDE), pa.struct([pa.field("a", WIDE)]), pa.map_(pa.string(), WIDE), pa.list_(pa.list_(WIDE), 2),
], ids=str)
def test_a_decimal_of_more_than_38_digits_is_refused_by_name(kind):
    table = pa.table({"id": pa.array([1], pa.int64()), "wide": pa.array([None], kind)})

    assert _holds_a_decimal_of_256_bits(kind)
    with pytest.raises(ValueError, match="Column 'wide' is a DECIMAL of more than 38 digits"):
        _as_a_frame(table)                                   # a panic: no Exception at all


def test_a_decimal_of_38_digits_is_taken():
    table = pa.table({"d": pa.array([decimal.Decimal("1.50"), None], pa.decimal128(38, 2))})

    assert not _holds_a_decimal_of_256_bits(table.schema.field("d").type)
    assert _as_a_frame(table)["d"].to_list() == [decimal.Decimal("1.50"), None]


def test_a_panic_of_polars_is_a_refusal_like_any_other(monkeypatch):
    class PanicException(BaseException):
        pass

    def panics(_data):
        raise PanicException("Arrow datatype not supported")
    monkeypatch.setattr(pl, "from_arrow", panics)

    with pytest.raises(ValueError, match="cannot be taken .*Arrow datatype not supported"):
        _as_a_frame(pa.table({"k": [1]}))


def test_what_is_no_panic_is_raised_as_it_is(monkeypatch):
    def interrupted(_data):
        raise KeyboardInterrupt()
    monkeypatch.setattr(pl, "from_arrow", interrupted)

    with pytest.raises(KeyboardInterrupt):
        _as_a_frame(pa.table({"k": [1]}))


def test_a_frame_that_can_be_taken_is_what_it_was():
    frame = pl.DataFrame({"k": [1, 2], "v": ["a", None]})

    assert _as_a_frame(frame).equals(frame)
    taken = _as_a_frame(pa.table({"k": [1], "m": pa.array([None], pa.map_(pa.string(), pa.int64()))}))
    assert taken["m"].to_list() == [None], "a NULL map is still a NULL map"


# ---------------------------------------------------------------------------
# A key or a version that the writer gives every row
# ---------------------------------------------------------------------------

def validation(frame, keys, newer_than=None, delete_only=False):
    writer = SimpleNamespace(
        super_table=SimpleNamespace(super_name="lake"),
        _refuse_columns_a_read_takes_for_one=DataWriter._refuse_columns_a_read_takes_for_one)
    return DataWriter.validation(writer, frame, "facts", keys, newer_than, delete_only)


@pytest.mark.parametrize("system", [processing.ROWID_COL, processing.TIMESTAMP_COL])
def test_a_write_keyed_on_a_system_column_is_refused(system):
    frame = pl.DataFrame({system: [1], "k": [9]})

    with pytest.raises(ValueError, match=f"'{system}' is given to every row by the writer"):
        validation(frame, [system])                          # inserted beside the row it named
    with pytest.raises(ValueError, match=f"'{system}' is given to every row by the writer"):
        validation(frame, ["k", system])
    with pytest.raises(ValueError, match="given to every row by the writer"):
        validation(frame, ["k"], newer_than=system)


def test_a_delete_is_keyed_on_a_row_id_as_on_any_column():
    validation(pl.DataFrame({processing.ROWID_COL: [1]}), [processing.ROWID_COL], delete_only=True)


def test_a_frame_that_only_holds_such_a_column_is_written_as_before():
    """Its values are replaced by the writer's, as they always were."""
    validation(pl.DataFrame({processing.ROWID_COL: [1], "k": [9]}), ["k"])
    validation(pl.DataFrame({processing.ROWID_COL: [1], "k": [9]}), [])


# ---------------------------------------------------------------------------
# A version that has no order
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("incoming, existing", [
    (pl.List(pl.Int64), pl.List(pl.Int64)), (pl.Struct({"a": pl.Int64}), pl.Struct({"a": pl.Int64})),
    (pl.Array(pl.Int64, 2), pl.Array(pl.Int64, 2)), (pl.Int64, pl.List(pl.Int64)), (pl.List(pl.Utf8), pl.Utf8),
], ids=str)
def test_a_nested_version_is_not_comparable(incoming, existing):
    with pytest.raises(VersionNotComparable, match="'rev'.* is no version"):
        _is_newer(pl.col("a"), pl.col("b"), incoming, existing, column="rev")

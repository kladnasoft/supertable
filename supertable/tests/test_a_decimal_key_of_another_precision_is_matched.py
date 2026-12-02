"""
A DECIMAL key of the table's scale and another precision is matched, by its
value, as a read matches it.

A keyed write (an upsert, a delete by key, a write with ``newer_than``) joins
its keys with the key columns of the table's files.  The join refused two
DECIMALs of one scale and two precisions as two types (``SchemaError:
datatypes of join keys don't match - decimal[10,2] ... decimal[38,2]``), so
every keyed write whose key was written with another precision than the
table's files hold failed, whether or not one of its keys was in the table:

    files   Decimal(38, 2)   (polars' own type for a column of Python Decimals)
    frame   Decimal(10, 2)   (a column typed by a database or an Arrow schema)
    upsert, delete, newer_than: SchemaError, and the table could not be
    written by key from that source at all

while a read compares the same values as equal, and a DECIMAL of the wider
precision holds every value of either.  The two are now compared in it
(``_untyped_keys_typed``), and what the join takes is asked of the same
function (``_the_join_takes``), so the statistics and the key values of small
files rule such a file out exactly where the join would find nothing in it.

DECIMALs of two scales stay refused, as was decided for them.

``tests/characterization/test_a_decimal_key_of_another_precision_is_matched_end_to_end.py``
holds the writes through the public writer, on both ways a write finds its
rows.
"""
from __future__ import annotations

from decimal import Decimal

import polars as pl
import pytest

from supertable import processing
from supertable.processing import (
    ROWID_COL,
    _the_join_takes,
    _untyped_keys_typed,
    delete_pairs_to_list,
    filter_stale_incoming_rows,
    identify_deleted_rowids,
)

FILE = "file.parquet"


def _dec(values, precision: int, scale: int = 2) -> pl.Series:
    return pl.Series("k", [None if v is None else Decimal(v) for v in values], dtype=pl.Decimal(precision, scale))


# ---------------------------------------------------------------------------
# The two columns are made one type, exactly
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("left, right", [(38, 10), (10, 38), (18, 38), (38, 18), (10, 18), (18, 10)])
def test_two_precisions_of_one_scale_are_compared_in_the_wider(left, right):
    a = pl.DataFrame([_dec(["1.10", None, "99999999.99"], left)])
    b = pl.DataFrame([_dec(["1.10", "-0.01", None], right)])

    typed_a, typed_b = _untyped_keys_typed(a, b, ["k"])

    wider = pl.Decimal(max(left, right), 2)
    assert typed_a.schema["k"] == wider and typed_b.schema["k"] == wider
    assert typed_a["k"].to_list() == a["k"].to_list(), "no value changes"
    assert typed_b["k"].to_list() == b["k"].to_list(), "no value changes"
    matched = typed_a.join(typed_b, on="k", how="semi", nulls_equal=True)["k"].to_list()
    assert sorted(matched, key=lambda v: (v is None, v)) == [Decimal("1.10"), None]


def test_the_side_that_is_already_the_wider_is_left_as_it_is():
    wide = pl.DataFrame([_dec(["1.10"], 38)])
    narrow = pl.DataFrame([_dec(["1.10"], 10)])

    typed_wide, typed_narrow = _untyped_keys_typed(wide, narrow, ["k"])

    assert typed_wide is wide
    assert typed_narrow.schema["k"] == pl.Decimal(38, 2)
    assert _untyped_keys_typed(wide, wide, ["k"]) == (wide, wide)


def test_two_scales_are_left_to_the_join_which_refuses_them():
    a = pl.DataFrame([_dec(["1.10"], 10, 2)])
    b = pl.DataFrame([_dec(["1.1000"], 12, 4)])

    typed_a, typed_b = _untyped_keys_typed(a, b, ["k"])

    assert (typed_a, typed_b) == (a, b)
    with pytest.raises(pl.exceptions.SchemaError):
        typed_a.join(typed_b, on="k", how="semi", nulls_equal=True)


@pytest.mark.parametrize("stored, incoming, taken", [
    (pl.Decimal(10, 2), pl.Decimal(38, 2), True), (pl.Decimal(38, 2), pl.Decimal(10, 2), True),
    (pl.Decimal(18, 0), pl.Decimal(38, 0), True), (pl.Decimal(38, 10), pl.Decimal(20, 10), True),
    (pl.Decimal(10, 2), pl.Decimal(12, 4), False), (pl.Decimal(38, 2), pl.Decimal(38, 3), False),
    (pl.Decimal(10, 2), pl.Int64, False), (pl.Decimal(10, 2), pl.Float64, False),
])
def test_what_the_join_takes_is_what_the_comparison_makes_of_the_two(stored, incoming, taken):
    """The statistics and the key values of small files rule a file out only
    where the join would take its key: asked of the same function."""
    assert _the_join_takes(stored, incoming) is taken
    assert _the_join_takes(incoming, stored) is taken


# ---------------------------------------------------------------------------
# The rows a keyed write takes out, and the rows newer_than lets in
# ---------------------------------------------------------------------------

def _file(precision: int) -> pl.DataFrame:
    return pl.DataFrame([_dec(["1.10", "2.20", None, "3.30"], precision),
                         pl.Series("rev", [5, 5, 5, 5]),
                         pl.Series(ROWID_COL, [10, 11, 12, 13])])


@pytest.mark.parametrize("stored, sent", [(38, 10), (10, 38), (18, 38)])
def test_a_delete_or_an_upsert_names_the_rows_of_its_keys(stored, sent):
    cache = {FILE: _file(stored)}
    incoming = pl.DataFrame([_dec(["2.20", None, "9.90"], sent)])

    pairs = delete_pairs_to_list(identify_deleted_rowids(
        incoming, [(FILE, True, 1000)], ["k"], file_cache=cache))

    assert pairs == [(FILE, 11), (FILE, 12)], "2.20 and the NULL key; 9.90 is in no row"


@pytest.mark.parametrize("stored, sent", [(38, 10), (10, 38)])
def test_a_composite_key_with_a_decimal_of_another_precision(stored, sent):
    cache = {FILE: _file(stored).with_columns(pl.Series("i", [1, 1, 2, 2]))}
    incoming = pl.DataFrame([pl.Series("i", [1, 2]), _dec(["2.20", "2.20"], sent)])

    pairs = delete_pairs_to_list(identify_deleted_rowids(
        incoming, [(FILE, True, 1000)], ["i", "k"], file_cache=cache))

    assert pairs == [(FILE, 11)]


@pytest.fixture
def on_disk(tmp_path, monkeypatch):
    """The file written to a local disk, where the stale filter reads it."""
    from supertable.storage.local_storage import LocalStorage
    monkeypatch.setattr(processing, "_get_storage", lambda: LocalStorage())

    def written(frame: pl.DataFrame) -> list:
        path = tmp_path / FILE
        frame.write_parquet(str(path))
        return [(str(path), True, path.stat().st_size)]
    return written


@pytest.mark.parametrize("stored, sent", [(38, 10), (10, 38), (18, 38)])
def test_newer_than_compares_the_versions_of_the_rows_of_its_keys(on_disk, stored, sent):
    incoming = pl.DataFrame([_dec(["1.10", "2.20", "7.70", None], sent),
                             pl.Series("rev", [5, 6, 1, 4])])

    kept = filter_stale_incoming_rows(incoming, on_disk(_file(stored)), ["k"], "rev")

    assert sorted(kept.rows(), key=lambda row: (row[0] is None, row)) == [
        (Decimal("2.20"), 6), (Decimal("7.70"), 1)], "1.10 is not newer, 7.70 is a new key, NULL is stale"

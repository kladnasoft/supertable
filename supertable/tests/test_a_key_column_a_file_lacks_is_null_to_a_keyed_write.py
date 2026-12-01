"""
A key column that a file does not have is NULL in every row of it, to a keyed
write as to a read.

A table's files need not have the same columns: a write adds one, and the
files written before do not have it.  Every read of the table shows NULL
there for their rows.  A keyed write (an upsert, a delete by key, a write
with ``newer_than``) matched a key that is NULL in such a column against the
files that have the column, and passed over the files that do not
(``identify_deleted_rowids``, ``filter_stale_incoming_rows``):

    upsert  (k=1, g=NULL)   the old row (1, NULL) stayed beside the new one
    delete  (k=1, g=NULL)   deleted nothing, and returned 0 rows deleted
    newer_than              a stale row was let in beside the newer one

and the same write was right once a compaction had happened to copy the row
into a file that has the column, or when the DuckDB probe scanned the file
together with one that has it.

The same for a key column of no type (every value NULL, never given a type:
``pl.DataFrame({"g": [None]})``): on one side of the comparison it was refused
as a column of another type, and the write failed with a ``SchemaError``.
"""
from __future__ import annotations

import polars as pl
import pytest

from supertable import processing
from supertable.processing import (
    ROWID_COL,
    _untyped_keys_typed,
    _with_keys_it_lacks,
    delete_pairs_to_list,
    filter_stale_incoming_rows,
    identify_deleted_rowids,
)

OLDER = "older.parquet"          # written before the column ``g``
NEWER = "newer.parquet"


def _table() -> dict:
    """Two files of one table, as a write finds them in its cache of reads."""
    return {
        OLDER: pl.DataFrame({"k": [1, 2], "rev": [5, 5], ROWID_COL: [10, 11]}),
        NEWER: pl.DataFrame({"k": [1, 3, 4], "g": ["a", None, "b"], "rev": [5, 5, 5], ROWID_COL: [20, 21, 22]}),
    }


def _listed(cache: dict) -> list:
    return [(name, True, 1000) for name in cache]


def _keys(rows, g_dtype=pl.Utf8, **more) -> pl.DataFrame:
    return pl.DataFrame({"k": pl.Series([k for k, _g in rows], dtype=pl.Int64),
                         "g": pl.Series([g for _k, g in rows], dtype=g_dtype), **more})


def _pairs(incoming: pl.DataFrame, cache: dict, keys=("k", "g"), **options) -> list:
    return delete_pairs_to_list(identify_deleted_rowids(
        incoming, _listed(cache), list(keys), file_cache=cache, **options))


# ---------------------------------------------------------------------------
# Which rows a key names
# ---------------------------------------------------------------------------

def test_a_null_key_names_the_rows_of_a_file_without_the_column():
    """It named none of them: the file was passed over."""
    assert _pairs(_keys([(1, None)]), _table()) == [(OLDER, 10)]
    assert _pairs(_keys([(2, None), (3, None)]), _table()) == [(OLDER, 11), (NEWER, 21)]


def test_a_key_that_is_not_null_there_names_none_of_them():
    """(1, 'a') is the newer file's row; the older file's (1, NULL) is another key."""
    assert _pairs(_keys([(1, "a")]), _table()) == [(NEWER, 20)]
    assert _pairs(_keys([(2, "x")]), _table()) == []


def test_a_file_without_any_of_two_key_columns():
    cache = {OLDER: pl.DataFrame({"k": [1, 2], ROWID_COL: [10, 11]})}
    incoming = pl.DataFrame({"k": [1, 2, 2], "g": [None, None, "x"], "h": [None, 7, None]},
                            schema={"k": pl.Int64, "g": pl.Utf8, "h": pl.Int64})

    assert _pairs(incoming, cache, keys=("k", "g", "h")) == [(OLDER, 10)], "NULL in both, and in both only"


def test_a_file_without_the_only_key_column():
    """Every row of it has the key NULL."""
    cache = {OLDER: pl.DataFrame({"other": [1, 2], ROWID_COL: [10, 11]})}

    assert _pairs(pl.DataFrame({"g": [None]}, schema={"g": pl.Utf8}), cache, keys=("g",)) == [(OLDER, 10), (OLDER, 11)]
    assert _pairs(pl.DataFrame({"g": ["a"]}), cache, keys=("g",)) == []


def test_a_file_that_cannot_match_is_not_joined():
    """No incoming key is NULL in the column the file lacks: as before, without a join."""
    from supertable.utils.profiler import Profiler
    profiler = Profiler()

    assert _pairs(_keys([(1, "a"), (2, "b")]), {OLDER: _table()[OLDER]}, profiler=profiler) == []
    assert "delete.semi_join.n" not in profiler.emit_counts()


def test_rows_without_a_row_id_in_a_file_without_the_column_are_counted_for_the_refusal():
    """A file from before row ids and before the column: the rows a NULL key
    names cannot be put into the deletion vector, and the write is refused
    (``RowsWithoutRowIdError``) instead of leaving them."""
    cache = {OLDER: pl.DataFrame({"k": [1, 2]})}
    nameless: list = []

    assert _pairs(_keys([(1, None), (9, None)]), cache, without_rowid=nameless) == []
    assert nameless == [(OLDER, 1)]


def test_the_helper_adds_what_is_lacking_and_says_when_nothing_can_match():
    frame = pl.DataFrame({"k": [1], ROWID_COL: [10]})
    asked: dict = {}

    with_g = _with_keys_it_lacks(frame, _keys([(1, None)]), ["k", "g"], asked)
    assert with_g.schema == {"k": pl.Int64, ROWID_COL: pl.Int64, "g": pl.Utf8} and with_g["g"].to_list() == [None]
    assert _with_keys_it_lacks(frame, _keys([(1, "a")]), ["k", "g"], {}) is None
    assert _with_keys_it_lacks(frame, _keys([(1, None)]), ["k"], asked) is frame, "it lacks none"
    assert asked == {("g",): True}


# ---------------------------------------------------------------------------
# newer_than
# ---------------------------------------------------------------------------

@pytest.fixture
def on_disk(tmp_path, monkeypatch):
    """The files of a table written to a local disk (the stale filter reads
    them itself), as the candidates of a write."""
    from supertable.storage.local_storage import LocalStorage
    monkeypatch.setattr(processing, "_get_storage", lambda: LocalStorage())

    def written(cache: dict) -> list:
        files = []
        for name, frame in cache.items():
            path = str(tmp_path / name)
            frame.write_parquet(path)
            files.append((path, True, (tmp_path / name).stat().st_size))
        return files
    return written


def _fresh(incoming: pl.DataFrame, files: list, keys=("k", "g")) -> list:
    kept = filter_stale_incoming_rows(incoming, files, keys, "rev")
    return sorted(kept.select("k", "rev").rows())


def test_a_row_is_stale_against_a_row_of_a_file_without_the_column(on_disk):
    """Incoming rev 1 against the stored rev 5 of (1, NULL): it was let in."""
    incoming = _keys([(1, None), (2, None), (3, None)], rev=[1, 9, 5])

    assert _fresh(incoming, on_disk(_table())) == [(2, 9)], "only the one that is newer"


def test_a_key_that_is_not_null_there_is_new(on_disk):
    incoming = _keys([(2, "x"), (1, "a")], rev=[1, 9])

    assert _fresh(incoming, on_disk(_table())) == [(1, 9), (2, 1)]


def test_keys_given_as_a_tuple(on_disk):
    """With ``newer_than`` a tuple of key columns raised a ``TypeError``."""
    incoming = _keys([(1, None), (2, None)], rev=[9, 1])

    assert _fresh(incoming, on_disk(_table())) == [(1, 9)]
    assert _fresh(incoming, on_disk(_table()), keys=["k", "g"]) == [(1, 9)]


# ---------------------------------------------------------------------------
# A key column of no type
# ---------------------------------------------------------------------------

def test_an_incoming_key_column_of_no_type_is_null_keys():
    """``pl.DataFrame({"g": [None]})``: it raised ``SchemaError``."""
    incoming = _keys([(1, None), (3, None)], g_dtype=pl.Null)
    assert incoming.schema["g"] == pl.Null

    assert _pairs(incoming, _table()) == [(OLDER, 10), (NEWER, 21)]


def test_a_stored_key_column_of_no_type_is_null_keys():
    """A first batch written with every ``g`` NULL and no type: every later
    keyed write that had to open the file raised."""
    cache = {
        OLDER: pl.DataFrame({"k": [1, 2], "g": pl.Series([None, None], dtype=pl.Null), ROWID_COL: [10, 11]}),
        NEWER: _table()[NEWER],
    }

    assert _pairs(_keys([(1, None), (1, "a"), (2, "z")]), cache) == [(OLDER, 10), (NEWER, 20)]


def test_no_type_on_both_sides():
    cache = {OLDER: pl.DataFrame({"k": [1, 2], "g": pl.Series([None, None], dtype=pl.Null), ROWID_COL: [10, 11]})}

    assert _pairs(_keys([(2, None)], g_dtype=pl.Null), cache) == [(OLDER, 11)]


def test_no_type_and_newer_than(on_disk):
    incoming = _keys([(1, None), (2, None)], g_dtype=pl.Null, rev=[1, 9])

    assert _fresh(incoming, on_disk(_table())) == [(2, 9)]


def test_timestamps_in_two_units_are_compared_as_the_instants_they_are():
    """The finer one is brought down where it is whole, and where it is not
    it equals nothing in the coarser unit.  A NULL still matches a NULL."""
    us = lambda *values: pl.Series("g", list(values), dtype=pl.Int64).cast(pl.Datetime("us"))
    ns = lambda *values: pl.Series("g", list(values), dtype=pl.Int64).cast(pl.Datetime("ns"))
    stored_us = {OLDER: pl.DataFrame({"g": us(1_000, 2_000, None, -1), ROWID_COL: [10, 11, 12, 13]})}
    stored_ns = {OLDER: pl.DataFrame({"g": ns(1_000_000, 2_000_001, None, -1_000), ROWID_COL: [10, 11, 12, 13]})}

    finer = pl.DataFrame({"g": ns(1_000_000, 2_000_001, None, -1_000, -999)})
    assert _pairs(finer, stored_us, keys=("g",)) == [(OLDER, 10), (OLDER, 12), (OLDER, 13)]
    coarser = pl.DataFrame({"g": us(1_000, 2_000, None, -1)})
    assert _pairs(coarser, stored_ns, keys=("g",)) == [(OLDER, 10), (OLDER, 12), (OLDER, 13)]
    assert finer.schema["g"] == pl.Datetime("ns") and finer.height == 5, "the incoming frame is what it was"


def test_a_date_is_midnight_to_a_timestamp_without_a_zone():
    import datetime as dt
    stored = {OLDER: pl.DataFrame({"g": [dt.date(2024, 1, 1), dt.date(2024, 1, 2)], ROWID_COL: [10, 11]})}
    incoming = pl.DataFrame({"g": pl.Series([dt.datetime(2024, 1, 2), dt.datetime(2024, 1, 1, 12)], dtype=pl.Datetime("us"))})

    assert _pairs(incoming, stored, keys=("g",)) == [(OLDER, 11)]
    with pytest.raises(pl.exceptions.SchemaError):          # not with a zone: which midnight?
        _pairs(incoming.with_columns(pl.col("g").dt.replace_time_zone("UTC")), stored, keys=("g",))


def test_only_a_column_of_no_type_is_given_another():
    left = pl.DataFrame({"k": pl.Series([1], dtype=pl.Int32), "g": pl.Series([None], dtype=pl.Null)})
    right = pl.DataFrame({"k": pl.Series([1], dtype=pl.Int64), "g": ["a"]})

    typed_left, typed_right = _untyped_keys_typed(left, right, ["k", "g"])

    assert typed_left.schema == {"k": pl.Int32, "g": pl.Utf8} and typed_right is right
    assert _untyped_keys_typed(right, left, ["k", "g"])[1].schema == {"k": pl.Int32, "g": pl.Utf8}
    assert _untyped_keys_typed(right, right, ["k", "g"]) == (right, right)


# ---------------------------------------------------------------------------
# Many files, matched several at a time
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("seed", range(40))
def test_random_tables_against_a_model(seed):
    """Files with and without the second key column, some with it untyped;
    the pairs are those of the rows whose key, read as a read reads it, is an
    incoming key."""
    import random
    rng = random.Random(seed)
    cache, model, rowid = {}, [], 0
    for number in range(rng.randint(1, 9)):
        rows = rng.randint(0, 6)
        ks = [rng.choice([None, 1, 2, 3]) for _ in range(rows)]
        data = {"k": pl.Series(ks, dtype=pl.Int64)}
        kind = rng.random()
        if kind < 0.35:
            gs = [None] * rows                                   # the file has no ``g``
        elif kind < 0.5:
            gs = [None] * rows
            data["g"] = pl.Series(gs, dtype=pl.Null)             # untyped
        else:
            gs = [rng.choice([None, "a", "b"]) for _ in range(rows)]
            data["g"] = pl.Series(gs, dtype=pl.Utf8)
        ids = list(range(rowid, rowid + rows))
        rowid += rows
        data[ROWID_COL] = pl.Series(ids, dtype=pl.Int64)
        name = f"f{number}.parquet"
        cache[name] = pl.DataFrame(data)
        model.extend((name, i, k, g) for i, k, g in zip(ids, ks, gs))
    wanted = [(rng.choice([None, 1, 2, 3]), rng.choice([None, None, "a", "b"])) for _ in range(rng.randint(0, 5))]
    incoming = _keys(wanted, g_dtype=pl.Null if wanted and all(g is None for _k, g in wanted) and rng.random() < 0.5 else pl.Utf8)

    found = sorted(_pairs(incoming, cache))

    assert found == sorted((name, i) for name, i, k, g in model if (k, g) in set(wanted))

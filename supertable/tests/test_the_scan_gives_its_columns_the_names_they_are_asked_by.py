"""
The scan of a keyed write gives its columns back under the names it is asked
by, and is not asked at all of a file that spells one of them another way.

With ``SUPERTABLE_DUCKDB_WRITE_PROBE`` the rows a keyed write replaces are
found by one scan of the candidate files in DuckDB.  DuckDB finds a column
without regard to the case of A to Z, and names what it returns as the first
file it is handed spells it.  A table can hold both spellings (two producers,
one writing ``V`` and one ``v``; to a read they are one column):

    file: k = 1, V = 5         incoming: k = 1, v = 3, newer_than = "v"

Asked for ``"v"``, the scan returned a column ``V``.  What follows looked for
``v``, found none, compared nothing, and the incoming row replaced a newer
one: ``write`` returned ``(3, 1, 1, 1)`` where the row was stale.  The files
reach the scan in the order of a Python set, so with both spellings among
them the name was one or the other from run to run.  With the probe off the
join binds the name file by file (``_columns_bound_by_name``) and was right.

The same root on a key: ``k`` whole numbers in one file and ``K`` text in
another.  The join refuses text beside a number; the scan read both as one
text column, and a delete of ``k = 3`` took the row ``K = '3'`` out or was
refused, by the order of that set.  The gate that lets the scan stand in for
the join (``_the_scan_compares_as_the_join``) asked the statistics about the
name as the frame spells it, and so asked nothing about the other file.

Now:

  * the scan names every column as it is asked (``... AS "v"``);
  * a candidate that spells a key or the version column another way leaves
    the write to the join (``_spelled_another_way``);
  * a version column that is asked for and is not in what the scan returned
    is an error to what follows, and the write is left to the join.

``tests/characterization`` runs such writes through the writer, with the
probe on and off.
"""
from __future__ import annotations

import dataclasses

import polars as pl
import pyarrow.parquet as pq
import pytest

from supertable import processing as proc
from supertable.processing import (
    ROWID_COL,
    STATS_SCHEMA,
    TOMBSTONE_FILE_COL,
    _derive_stale_and_deletes,
    _duckdb_probe_overlap_matches,
    _spelled_another_way,
    _stats_rows_for_metadata,
    _the_scan_compares_as_the_join,
    delete_pairs_to_list,
    resolve_overwrite_writes,
)
from supertable.storage.local_storage import LocalStorage
from supertable.utils.profiler import Profiler


def table(folder, frames):
    """Files of one table on a local disk, as the candidates of a write, and
    the statistics describing them."""
    files, rows = [], []
    first = 0
    for number, frame in enumerate(frames):
        frame = frame.with_columns(
            pl.Series(ROWID_COL, range(first, first + frame.height), dtype=pl.Int64))
        first += frame.height
        path = str(folder / f"file_{number}.parquet")
        frame.write_parquet(path, statistics=True)
        files.append((path, True, (folder / f"file_{number}.parquet").stat().st_size))
        rows.extend(_stats_rows_for_metadata(path, pq.read_metadata(path)))
    return files, pl.DataFrame(rows, schema=STATS_SCHEMA)


@pytest.fixture
def probe_on(monkeypatch):
    from supertable.config.settings import settings
    monkeypatch.setattr(proc, "_get_storage", lambda: LocalStorage())
    monkeypatch.setattr(proc, "settings", dataclasses.replace(settings, SUPERTABLE_DUCKDB_WRITE_PROBE=True))


def scan(files, keys, incoming, newer_than=None):
    return _duckdb_probe_overlap_matches(
        [(f, s) for f, _overlap, s in files], list(keys), newer_than,
        incoming.select(list(keys)).unique())


def resolve(incoming, files, stats="not given", newer_than=None, keys=("k",)):
    profiler = Profiler()
    options = {} if isinstance(stats, str) else {"statistics": stats}
    filtered, pairs = resolve_overwrite_writes(
        incoming_df=incoming, overlapping_files=set(files), overwrite_columns=list(keys),
        newer_than_col=newer_than, profiler=profiler, **options)
    return filtered, sorted(delete_pairs_to_list(pairs)), profiler.emit_counts()


V_UPPER = pl.DataFrame({"k": [1], "V": [5], "tag": ["e5"]})
V_LOWER = pl.DataFrame({"k": [2], "v": [5], "tag": ["f5"]})


# ---------------------------------------------------------------------------
# The names the scan returns
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("frames", [[V_UPPER], [V_LOWER], [V_UPPER, V_LOWER], [V_LOWER, V_UPPER]],
                         ids=["V", "v", "V then v", "v then V"])
def test_a_version_column_is_returned_under_the_name_it_is_asked_by(tmp_path, probe_on, frames):
    files, _stats = table(tmp_path, frames)
    incoming = pl.DataFrame({"k": [1, 2], "v": [3, 3]})
    matched = scan(files, ["k"], incoming, newer_than="v")
    assert sorted(matched.columns) == sorted([ROWID_COL, "k", "v", TOMBSTONE_FILE_COL])
    assert sorted(matched.get_column("v").to_list()) == [5] * len(frames)


@pytest.mark.parametrize("asked", ["k", "K"])
def test_a_key_column_is_returned_under_the_name_it_is_asked_by(tmp_path, probe_on, asked):
    files, _stats = table(tmp_path, [pl.DataFrame({"K": [1, 2], "tag": ["a", "b"]}),
                                     pl.DataFrame({"k": [2, 3], "tag": ["c", "d"]})])
    incoming = pl.DataFrame({asked: [2]})
    for order in (files, files[::-1]):
        matched = scan(order, [asked], incoming)
        assert sorted(matched.columns) == sorted([ROWID_COL, asked, TOMBSTONE_FILE_COL])
        assert matched.get_column(asked).to_list() == [2, 2]


def test_a_column_that_is_a_key_and_the_version_is_returned_once(tmp_path, probe_on):
    files, _stats = table(tmp_path, [pl.DataFrame({"k": [1, 1], "v": [5, 6]})])
    matched = scan(files, ["k", "v"], pl.DataFrame({"k": [1, 1], "v": [5, 7]}), newer_than="v")
    assert sorted(matched.columns) == sorted([ROWID_COL, "k", "v", TOMBSTONE_FILE_COL])
    assert matched.select("k", "v").rows() == [(1, 5)]


# ---------------------------------------------------------------------------
# The reported write, on what follows the scan
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("frames", [[V_UPPER], [V_UPPER, V_LOWER], [V_LOWER, V_UPPER]],
                         ids=["V", "V then v", "v then V"])
@pytest.mark.parametrize("statistics", ["given", "not given"])
def test_an_older_row_does_not_replace_a_newer_one(tmp_path, probe_on, frames, statistics):
    files, stats = table(tmp_path, frames)
    incoming = pl.DataFrame({"k": [1, 2], "v": [3, 3], "tag": ["i3a", "i3b"]})
    filtered, pairs, _counts = resolve(
        incoming, files, stats if statistics == "given" else "not given", newer_than="v")
    held = {1, 2} if len(frames) == 2 else {1}
    assert filtered.get_column("k").to_list() == [k for k in (1, 2) if k not in held]     # was [1, 2]
    assert pairs == []                                                                   # was the row of k = 1


def test_a_newer_row_replaces_the_one_spelled_another_way(tmp_path, probe_on):
    files, stats = table(tmp_path, [V_UPPER])
    incoming = pl.DataFrame({"k": [1], "v": [7], "tag": ["i7"]})
    for given in (stats, "not given"):
        filtered, pairs, _counts = resolve(incoming, files, given, newer_than="v")
        assert filtered.get_column("tag").to_list() == ["i7"]
        assert pairs == [(files[0][0], 0)]


def test_what_follows_the_scan_refuses_a_result_without_the_version_column():
    """Nothing compared is not "every row is newer"."""
    incoming = pl.DataFrame({"k": [1], "v": [3]})
    as_duckdb_named_it = pl.DataFrame({
        TOMBSTONE_FILE_COL: ["f"], ROWID_COL: [0], "k": [1], "V": [5]})
    with pytest.raises(KeyError, match="no column 'v'"):
        _derive_stale_and_deletes(incoming, as_duckdb_named_it, ["k"], "v")
    # and with the column there it is compared
    filtered, pairs = _derive_stale_and_deletes(
        incoming, as_duckdb_named_it.rename({"V": "v"}), ["k"], "v")
    assert filtered.height == 0 and pairs.height == 0
    # a write without ``newer_than`` asks for none
    filtered, pairs = _derive_stale_and_deletes(incoming, as_duckdb_named_it, ["k"], None)
    assert filtered.height == 1 and pairs.height == 1


# ---------------------------------------------------------------------------
# A file that spells a column another way is the join's
# ---------------------------------------------------------------------------

def test_a_candidate_that_spells_a_column_another_way_is_found(tmp_path):
    files, stats = table(tmp_path, [V_UPPER, V_LOWER, pl.DataFrame({"k": [9], "É": [1]})])
    upper, lower, accented = [f for f, _o, _s in files]
    assert _spelled_another_way(stats, ["k", "v"], [upper]) is True
    assert _spelled_another_way(stats, ["k", "v"], [lower]) is False
    assert _spelled_another_way(stats, ["k", "v"], [lower, upper]) is True
    assert _spelled_another_way(stats, ["k", "V"], [lower]) is True
    assert _spelled_another_way(stats, ["k"], [upper, lower]) is False
    assert _spelled_another_way(stats, ["K"], [lower]) is True
    # É and é are two columns to a read, and to this
    assert _spelled_another_way(stats, ["é"], [accented]) is False
    assert _spelled_another_way(stats, ["k", "v"], []) is False


@pytest.mark.parametrize("frames, agrees", [
    ([V_LOWER], True),
    ([V_LOWER, V_LOWER.with_columns(pl.col("k") + 10)], True),
    ([V_UPPER], False),
    ([V_LOWER, V_UPPER], False),
])
def test_the_scan_stands_in_only_where_every_candidate_spells_the_columns_as_asked(tmp_path, frames, agrees):
    files, stats = table(tmp_path, frames)
    incoming = pl.DataFrame({"k": [1, 2], "v": [3, 3]})
    candidates = [(f, s) for f, _o, s in files]
    assert _the_scan_compares_as_the_join(incoming, ["k", "v"], candidates, stats) is agrees


def test_a_file_that_is_no_candidate_does_not_take_the_scan_from_the_write(tmp_path):
    files, stats = table(tmp_path, [V_LOWER, V_UPPER])
    incoming = pl.DataFrame({"k": [2], "v": [3]})
    only_lower = [(files[0][0], files[0][2])]
    assert _the_scan_compares_as_the_join(incoming, ["k", "v"], only_lower, stats) is True


def test_a_key_of_two_spellings_and_two_types_is_refused_whichever_file_comes_first(tmp_path, probe_on):
    """``k`` whole numbers in one file, ``K`` text in another: the join
    refuses text beside a number.  The scan read both as one text column,
    and a delete of ``k = 3`` took the row ``K = '3'`` out, or was refused,
    by the order the files came in."""
    files, stats = table(tmp_path, [pl.DataFrame({"k": [1, 5], "tag": ["n1", "n5"]}),
                                    pl.DataFrame({"K": ["3", "4"], "tag": ["t3", "t4"]})])
    incoming = pl.DataFrame({"k": [3]})
    for order in (files, files[::-1]):
        with pytest.raises(pl.exceptions.SchemaError):
            resolve(incoming, order, stats)
        # and with statistics that describe no file, which leave every write to the join
        with pytest.raises(pl.exceptions.SchemaError):
            resolve(incoming, order, stats.clear())

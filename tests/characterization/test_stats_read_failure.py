"""Fault-injection probe for the stats carry-forward read (audit Finding #3).

Mechanism under test
--------------------
``build_stats_file`` reads the previous external-stats parquet once to carry it forward.
On the LENIENT default path a failed read returns ``None``.  The new artifact was then
built from only the current write's rows -- every carried-forward per-file stat was
dropped, for good: the next write carried the truncated artifact forward, and nothing
said that most of the table had no statistics any more (an audit of 3.5.9, finding F9).

The read is still lenient (a write is not failed because its statistics could not be
read), but what the lost artifact held is now read again from the footers of the files
that stay in the table, as far as one write may (``_rows_for_files_not_described``).
The first test below seals that.

A file can still be without statistics: its footer could not be read either, or the
table is larger than one write describes again.  The sole write-side consumer is
stats-driven candidate pruning for overwrite/delete (``prune_overlapping_files_by_stats``),
whose contract is one-directional: every uncertainty, including a *missing* per-file
stat, resolves to RETAIN, never to DROP.  So a file without statistics can only cause
MORE files to be scanned, never fewer -- query and delete results stay identical, only
slower.  The second test seals that, as it always did.

What the second test does
-------------------------
Lands four keys in four separate data files (so there are carried-forward stats to lose),
then overwrites one key while a read failure is injected for the stats object AND for the
footers of the data files.  That truncates the stats artifact down to just the newly-written
file -- the other three files are now statless.  It then deletes a key that lives in one of
those statless files (no injection) and asserts the delete actually took effect:
``deleted == 1`` and the key is gone.  Had the pruner treated "no stat entry" as prunable,
that file would be dropped from the candidate set, the delete would tombstone nothing
(``deleted == 0``), and the row would survive.
"""

from __future__ import annotations

import os

import polars as pl
import pyarrow as pa

import supertable.processing as st_processing
from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.simple_table import SimpleTable
from supertable.super_table import SuperTable

ORG = "kladna-soft"
SUPER = "demo_sdv"
SIMPLE = "sfacts"
ROLE = "superadmin"
KEY = "grp"


def _rows(grps, amounts) -> pa.Table:
    return pa.table({KEY: list(grps), "amount": list(amounts)})


def _live_map() -> dict:
    dr = DataReader(super_name=SUPER, organization=ORG,
                    query=f"SELECT {KEY}, amount FROM {SIMPLE}")
    df, status, msg = dr.execute(role_name=ROLE, with_scan=False, engine=engine.AUTO)
    assert str(status).endswith("OK"), f"read failed: status={status} msg={msg}"
    pdf = df if isinstance(df, pl.DataFrame) else pl.from_pandas(df)
    # amount may be coerced int->float on the read path; int(...) normalises it.
    return {row[0]: int(row[1]) for row in pdf.select([KEY, "amount"]).iter_rows()}


def _stats_rows() -> int:
    st = SimpleTable(SuperTable(SUPER, ORG), SIMPLE)
    snap, _ = st.get_simple_table_snapshot()
    return int(snap.get("stats_rows") or 0)


def _make_stats_read_fail(delegate):
    """Wrap ``storage.read_parquet`` so reads of the ``/stats/`` object raise -- exactly
    as a corrupt/transient object-store read would -- while every other read (data,
    tombstone) is delegated through unchanged."""
    def failing(path, columns=None):
        if f"{os.sep}stats{os.sep}" in path or "/stats/" in path:
            raise RuntimeError(f"injected stats read failure: {path}")
        return delegate(path, columns=columns)
    return failing


def _make_footer_read_fail(delegate):
    """Wrap ``storage.read_bytes`` so the footer of a data file cannot be read either:
    the statistics the lost artifact held cannot be made again."""
    def failing(path):
        if f"{os.sep}data{os.sep}" in path or "/data/" in path:
            raise RuntimeError(f"injected footer read failure: {path}")
        return delegate(path)
    return failing


def _covered_files() -> set:
    st = SimpleTable(SuperTable(SUPER, ORG), SIMPLE)
    snap, _ = st.get_simple_table_snapshot()
    return set(pl.read_parquet(snap["stats_file"])["file_path"].to_list())


def _live_files() -> set:
    st = SimpleTable(SuperTable(SUPER, ORG), SIMPLE)
    snap, _ = st.get_simple_table_snapshot()
    return {r["file"] for r in snap["resources"]}


def test_a_statistics_file_that_cannot_be_read_is_made_again_from_the_footers():
    """The statistics of the files before this write were gone for good: the
    next artifact described the one file this write wrote."""
    SuperTable(SUPER, ORG)
    dw = DataWriter(super_name=SUPER, organization=ORG)
    for g, amt in [("a", 1), ("b", 2), ("c", 3), ("d", 4)]:
        dw.write(role_name=ROLE, simple_name=SIMPLE, data=_rows([g], [amt]),
                 overwrite_columns=[KEY])
    stats_rows_before = _stats_rows()
    assert _covered_files() == _live_files() and len(_live_files()) == 4

    st_processing._STATS_CACHE.clear()
    storage = st_processing._get_storage()
    sentinel = object()
    saved = storage.__dict__.get("read_parquet", sentinel)
    storage.read_parquet = _make_stats_read_fail(storage.read_parquet)
    try:
        dw.write(role_name=ROLE, simple_name=SIMPLE, data=_rows(["e"], [5]),
                 overwrite_columns=[])
    finally:
        if saved is sentinel:
            del storage.read_parquet
        else:
            storage.read_parquet = saved

    assert len(_live_files()) == 5
    assert _covered_files() == _live_files(), "every file of the table is described again"
    assert _stats_rows() > stats_rows_before
    assert _live_map() == {"a": 1, "b": 2, "c": 3, "d": 4, "e": 5}


def test_stats_read_failure_does_not_drop_live_files_from_delete():
    SuperTable(SUPER, ORG)  # bootstrap super table + default superadmin role/user
    dw = DataWriter(super_name=SUPER, organization=ORG)

    # --- seed: four keys, each landing in its own data file ----------------
    # Separate writes => separate files => four carried-forward stats rows.
    for g, amt in [("a", 1), ("b", 2), ("c", 3), ("d", 4)]:
        dw.write(role_name=ROLE, simple_name=SIMPLE, data=_rows([g], [amt]),
                 overwrite_columns=[KEY])
    assert _live_map() == {"a": 1, "b": 2, "c": 3, "d": 4}
    stats_rows_before = _stats_rows()
    assert stats_rows_before > 0  # four files' worth of carried-forward stats

    # --- overwrite "c" while the stats read fails -> truncates carried stats
    # Clear the in-process stats cache so both the pruning load AND the build
    # carry-forward read actually hit storage (cold cache == realistic).
    st_processing._STATS_CACHE.clear()
    storage = st_processing._get_storage()
    delegate = storage.read_parquet
    sentinel = object()
    saved = storage.__dict__.get("read_parquet", sentinel)
    saved_bytes = storage.__dict__.get("read_bytes", sentinel)
    storage.read_parquet = _make_stats_read_fail(delegate)
    # ...and neither can the footers, or the lost statistics would be made again
    storage.read_bytes = _make_footer_read_fail(storage.read_bytes)
    try:
        # A correctness-preserving fix may ABORT this write; tolerate that.
        try:
            dw.write(role_name=ROLE, simple_name=SIMPLE, data=_rows(["c"], [30]),
                     overwrite_columns=[KEY])
        except Exception:
            pass
    finally:
        if saved is sentinel:
            del storage.read_parquet
        else:
            storage.read_parquet = saved
        if saved_bytes is sentinel:
            del storage.read_bytes
        else:
            storage.read_bytes = saved_bytes

    # The overwrite itself must be correct regardless of the stats failure:
    # "c" updated to 30, every other key untouched.
    assert _live_map() == {"a": 1, "b": 2, "c": 30, "d": 4}

    # Prove the injection actually bit: with the carry-forward read failing and
    # no footer to read the statistics from again, build_stats_file built the
    # artifact from only the just-written "c" file, dropping a/b/d's stats -- so the snapshot's
    # stats_rows is now strictly smaller.  Without this, the delete assertions
    # below could pass trivially (files still had stats) instead of exercising the
    # retain-statless-files pruning path that is the whole point of the test.
    stats_rows_after = _stats_rows()
    assert stats_rows_after < stats_rows_before, (
        f"expected the injected stats-read failure to TRUNCATE the carried-forward "
        f"stats, but stats_rows went {stats_rows_before} -> {stats_rows_after}; the "
        f"delete assertions below would then pass trivially without ever exercising "
        f"the missing-stat pruning path"
    )

    # --- delete "a" (its file's stats were just truncated away) ------------
    # Force the pruner to read the truncated stats artifact from storage.
    st_processing._STATS_CACHE.clear()
    *_, deleted_a = dw.write(role_name=ROLE, simple_name=SIMPLE, data=_rows(["a"], [0]),
                             overwrite_columns=[KEY], delete_only=True)

    live = _live_map()
    assert deleted_a == 1, (
        f"delete of 'a' tombstoned {deleted_a} row(s), expected 1: the candidate file was "
        f"wrongly PRUNED because its stats entry was dropped by the failed carry-forward "
        f"read. The pruner must RETAIN files with no stat entry. live={live}"
    )
    assert "a" not in live, (
        f"key 'a' survived a delete after its file's stats were truncated -- stats-driven "
        f"pruning dropped a live candidate file. live={live}"
    )
    assert live == {"b": 2, "c": 30, "d": 4}

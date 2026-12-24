# processing.py

import decimal
import hashlib
import json
import logging
import os
import io
import re
import time
import threading
import weakref
import uuid
from array import array
from bisect import bisect_left
from collections import OrderedDict, deque
from concurrent.futures import ThreadPoolExecutor, TimeoutError as _FutureTimeout
from contextvars import ContextVar
from datetime import datetime, date, timedelta, timezone
from functools import lru_cache
from typing import Any, Callable, Collection, Dict, List, Set, Tuple, Optional

import polars
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from supertable.utils.helper import fold_column_name, generate_filename, hourly_partition_subpath
from supertable.config.defaults import default
from supertable.config.settings import settings
from supertable.legacy_columns import SYSTEM_COLUMNS, WITHOUT_ID_KEY
from supertable.storage.storage_factory import get_storage, register_storage_reset_hook
from supertable.storage.storage_interface import StorageInterface
from supertable.utils.polars_after_fork import refuse_a_pool_without_threads
from supertable.utils.profiler import Profiler, get_null_profiler
from supertable.utils.schema import frame_as_arrow, iter_arrow_arrays, iter_polars_types, polars_arrow_chunks
from supertable.data_classes import PredInterval

# Target row-group size for all Parquet writes.
# 122 880 rows ≈ 120 K — sits comfortably in the recommended 100 K–1 M range.
# Smaller groups mean tighter min/max statistics so DuckDB can skip more groups;
# larger groups reduce metadata overhead.  120 K is a good balance for the
# incremental-merge pattern used here.
_PARQUET_ROW_GROUP_SIZE = 122_880


def _resolve_limits(table_config: Optional[dict]) -> Tuple[int, int]:
    """Return (max_mem_bytes, max_files) for the given table config.

    Resolution order:
      1. Per-table value stored in Redis (table_config dict)
      2. Global default (from environment / defaults.py)
    """
    cfg = table_config or {}
    max_mem = int(cfg.get("max_memory_chunk_size") or getattr(default, "MAX_MEMORY_CHUNK_SIZE", 16 * 1024 * 1024))
    max_files = int(cfg.get("max_overlapping_files") or getattr(default, "MAX_OVERLAPPING_FILES", 100))
    return max_mem, max_files

_storage = None


def _reset_processing_storage() -> None:
    global _storage
    _storage = None


register_storage_reset_hook(_reset_processing_storage)


def _get_storage():
    global _storage
    if _storage is None:
        _storage = get_storage()
    return _storage

# =========================
# Schema helpers (robust, minimal)
# =========================

_NUMERIC_INTS = {
    polars.Int8, polars.Int16, polars.Int32, polars.Int64,
    polars.UInt8, polars.UInt16, polars.UInt32, polars.UInt64,
}
_NUMERIC_FLOATS = {polars.Float32, polars.Float64}


def _resolve_unified_dtype(dtypes: Set[polars.DataType]) -> polars.DataType:
    if not dtypes:
        return polars.Utf8
    if len(dtypes) == 1:
        return next(iter(dtypes))
    if polars.Utf8 in dtypes:
        return polars.Utf8
    ints = any(dt in _NUMERIC_INTS for dt in dtypes)
    floats = any(dt in _NUMERIC_FLOATS for dt in dtypes)
    if polars.Datetime in dtypes:
        return polars.Datetime("us", None)
    if polars.Date in dtypes:
        return polars.Date
    if floats or (ints and floats):
        return polars.Float64
    if ints:
        return polars.Int64
    return polars.Utf8


def _union_schema_many(frames: List[polars.DataFrame]) -> Dict[str, polars.DataType]:
    """Build a unified column-name → dtype mapping across N dataframes.

    The output dict preserves first-appearance order: a column that first
    appears in frame *i* takes position determined by frame *i*'s own order
    relative to columns that appeared earlier.  Dtypes are widened via
    ``_resolve_unified_dtype`` over the set of dtypes the column carries
    across all frames that contain it.
    """
    seen: Set[str] = set()
    cols: List[str] = []
    for f in frames:
        for c in f.columns:
            if c not in seen:
                seen.add(c)
                cols.append(c)
    target: Dict[str, polars.DataType] = {}
    for c in cols:
        types: Set[polars.DataType] = set()
        for f in frames:
            if c in f.columns:
                types.add(f[c].dtype)
        target[c] = _resolve_unified_dtype(types)
    return target


def _union_schema(a: polars.DataFrame, b: polars.DataFrame) -> Dict[str, polars.DataType]:
    return _union_schema_many([a, b])


def _is_column_pattern(name: str) -> bool:
    """Whether Polars expression selection interprets this name as a pattern."""
    return name == "*" or (name.startswith("^") and name.endswith("$"))


def _literal_columns(names):
    if any(_is_column_pattern(name) for name in names):
        from polars import selectors

        return selectors.by_name(*names)
    return names


def _align_to_schema(df: polars.DataFrame, target_schema: Dict[str, polars.DataType]) -> polars.DataFrame:
    """Project *df* into *target_schema*: same column names, same order, same dtypes.

    For every column in *target_schema*:
      - present in *df* with the target dtype → keep the existing series
      - present in *df* with a different dtype → cast (strict=False, so unconvertible values become null)
      - absent in *df*                          → fill with a typed null literal

    The resulting frame's column order is **exactly** ``list(target_schema.keys())``.
    This is the contract callers like :func:`concat_with_union` rely on:
    ``polars.concat(..., how="vertical_relaxed")`` aligns frames *positionally*,
    so it requires identical names at identical positions.

    Implementation note: ``df.select(exprs)`` is used (not ``with_columns``).
    ``with_columns`` preserves the input frame's column order and appends new
    columns at the end, which silently breaks the positional-concat contract
    when *df*'s order disagrees with *target_schema*'s order.
    """
    if not target_schema:
        return df
    # Zero-row defence: ``df.select([pl.lit(None), ...])`` on an empty frame
    # broadcasts the literal to a single null row, which would silently turn
    # a 0-row input into a 1-row output.  Materialise an explicit empty frame
    # with the target schema instead.
    if df.height == 0:
        return polars.DataFrame(schema=target_schema)
    exprs: List[polars.Expr | polars.Series] = []
    for col, dtype in target_schema.items():
        if col in df.columns:
            held = df.get_column(col) if _is_column_pattern(col) else polars.col(col)
            if df.schema[col] != dtype:
                held = held.cast(dtype, strict=False)
            exprs.append(held)
        else:
            exprs.append(polars.lit(None, dtype=dtype).alias(col))
    return df.select(exprs)


def concat_with_union(a: polars.DataFrame, b: polars.DataFrame) -> polars.DataFrame:
    """Vertically concatenate two frames with a unified schema.

    Computes the union of *a*'s and *b*'s schemas, aligns both frames to it
    (filling missing columns with nulls and widening conflicting dtypes), and
    then concatenates positionally.  After the union both frames have
    identical columns in identical positions, so the concat cannot fail with
    ``schema names differ``.
    """
    if a.height == 0:
        return b
    if b.height == 0:
        return a
    target = _union_schema_many([a, b])
    return polars.concat(
        [_align_to_schema(a, target), _align_to_schema(b, target)],
        how="vertical_relaxed",
    )


def concat_many_with_union(frames: List[polars.DataFrame]) -> polars.DataFrame:
    """Vertically concatenate N frames with a single unified schema.

    Equivalent to repeated :func:`concat_with_union` but computes the union
    schema once across all inputs (rather than re-deriving it pairwise), and
    issues a single ``polars.concat``.  Use this when merging an arbitrary
    set of parquet files with potentially different / dynamic column sets
    (e.g. GA4-style ``param_*`` dynamic columns where each batch contains a
    different subset of keys).

    Semantics:
      - Empty frames are skipped.
      - If all frames are empty, an empty frame with the union schema is returned.
      - If no frames are given, an empty zero-column frame is returned.

    Note on memory: this materialises every input frame in memory at once.
    For memory-bounded streaming compaction, callers should still iterate
    with chunked flushes via :func:`concat_with_union` — this helper is for
    callers that already have all frames in memory.
    """
    if not frames:
        return polars.DataFrame()
    non_empty = [f for f in frames if f.height > 0]
    if not non_empty:
        # All inputs are empty — return an empty frame carrying the union schema
        target = _union_schema_many(frames)
        return polars.DataFrame(schema=target)
    if len(non_empty) == 1:
        # Still project to its own schema explicitly so the output dtype map is
        # the same shape as the multi-frame path (callers can rely on it).
        target = _union_schema_many(non_empty)
        return _align_to_schema(non_empty[0], target)
    target = _union_schema_many(non_empty)
    aligned = [_align_to_schema(f, target) for f in non_empty]
    return polars.concat(aligned, how="vertical_relaxed")


def _has_dtype_conflict(frames: List[polars.DataFrame]) -> bool:
    """True when any column carries more than one dtype across *frames*.

    This is the exact condition under which an N-way union (one schema over
    all frames) can differ from folding :func:`concat_with_union` pairwise —
    see :func:`concat_fold_equivalent` for why.
    """
    seen: Dict[str, polars.DataType] = {}
    for f in frames:
        for c, dt in f.schema.items():
            prev = seen.get(c)
            if prev is None:
                seen[c] = dt
            elif prev != dt:
                return True
    return False


def concat_fold_equivalent(frames: List[polars.DataFrame]) -> polars.DataFrame:
    """Concatenate *frames* producing EXACTLY what folding pairwise produces.

    ``acc = f0; acc = concat_with_union(acc, f_i)`` re-derives the union schema
    and re-projects the whole accumulator on every step, so merging F files is
    O(F x rows) of pure copying — O(F^2) work when the files are similar sizes.
    This helper collapses the fold into a single pass **without changing the
    result**, which is not the same thing as calling
    :func:`concat_many_with_union` — that helper is NOT fold-equivalent:

      * ``_resolve_unified_dtype`` is not associative.  Folding
        ``{Boolean, Binary}`` yields ``Utf8`` and then ``{Utf8, Int64}`` stays
        ``Utf8``; resolving ``{Boolean, Binary, Int64}`` in one shot yields
        ``Int64`` — which then raises ``InvalidOperationError`` (BinaryView
        cannot cast to Int64).  The N-way form can hard-fail where the fold
        succeeds.
      * Even when the final dtype agrees, the fold casts through the
        intermediate types, and the intermediate casts are value-visible.
        Frames carrying ``Int64 / Float64 / Utf8`` for one column fold to
        ``'1.0'`` (Int64 -> Float64 -> Utf8) but resolve N-way to ``'1'``
        (Int64 -> Utf8).

    Both divergences require a column to carry **more than one dtype** across
    the frames: with one dtype per column every ``_resolve_unified_dtype`` call
    sees a singleton set and returns it unchanged, so every intermediate target
    equals the final one, no cast is ever emitted, and the union column order
    (first appearance, in both forms) coincides.  So:

      * no dtype conflict -> single-pass alignment + one ``polars.concat``
        (and, when every frame already shares one schema, not even that);
      * dtype conflict    -> fall back to the exact pairwise fold, which is
        bit-identical to the previous behaviour by construction.

    Empty frames are skipped, mirroring ``concat_with_union``'s short-circuits;
    a single surviving frame is returned verbatim, exactly as the fold's seed
    step does.
    """
    non_empty = [f for f in frames if f.height > 0]
    if not non_empty:
        # The fold's accumulator ends up holding the last frame it saw; every
        # caller gates its use on ``height > 0``, so any empty frame will do.
        return frames[-1] if frames else polars.DataFrame()
    if len(non_empty) == 1:
        # The fold seeds the accumulator with the frame itself — no projection.
        return non_empty[0]
    if _has_dtype_conflict(non_empty):
        acc = non_empty[0]
        for f in non_empty[1:]:
            acc = concat_with_union(acc, f)
        return acc
    first_cols = non_empty[0].columns
    first_dtypes = non_empty[0].dtypes
    if all(f.columns == first_cols and f.dtypes == first_dtypes for f in non_empty[1:]):
        # Identical schemas: ``_align_to_schema`` would be an identity
        # projection on every frame, so skip it entirely.
        return polars.concat(non_empty, how="vertical_relaxed")
    target = _union_schema_many(non_empty)
    return polars.concat(
        [_align_to_schema(f, target) for f in non_empty], how="vertical_relaxed"
    )


# =========================
# Safe storage I/O helpers
# =========================

def _safe_exists(path: str, profiler: Optional[Profiler] = None, strict: bool = False) -> bool:
    p = profiler or get_null_profiler()
    try:
        with p.span("io.exists"):
            return _get_storage().exists(path)
    except Exception:
        # A failed existence probe is normally treated as "absent" (lenient).
        # *strict* callers (carry-forward reads) must not mistake a backend
        # error for a genuine absence, so re-raise instead.
        if strict:
            raise
        return False


class SnapshotFileMissing(FileNotFoundError):
    """A file the table's current snapshot names is not in the storage.

    No write or compaction removes a data file or a part of the deletion
    vector that the current snapshot names, and the caller reads the snapshot
    under the table's lock, so no other writer has retired the file
    meanwhile.  The file is gone all the same: the table is being dropped
    (``SimpleTable.delete`` and ``SuperTable.delete`` remove a table's files
    and do not take the lock), or it was removed outside the library.  The
    operation is refused, because going on as if the file held nothing writes
    wrong data: an upsert leaves the rows it replaces, a delete deletes
    nothing, and a deletion vector read without one of its parts brings back
    the rows that part deleted.
    """


#: Arrow's own word that it cannot make a table of a file's contents.  Not
#: that it ran out of memory, and not that it was stopped: neither says
#: anything about the file.  (What Arrow fails to *fetch* is an ``OSError``,
#: which is none of these.)
_ARROW_REFUSALS: tuple = (pa.ArrowException,)
_NOT_ARROW_REFUSALS: tuple = (MemoryError,) + tuple(
    e for e in (getattr(pa.lib, "ArrowCancelled", None),) if e is not None
)


def _refused_by_arrow(error: Optional[BaseException]) -> bool:
    """Whether *error* is Arrow refusing a file's contents: raised as it is,
    or as what a storage raised in its place (``LocalStorage.read_parquet``
    raises a ``RuntimeError`` that carries the text; the error it was raised
    for is still the one being handled then, and is found behind it).

    A storage that could not hand the file over (a refused request, a failed
    download, a fault put there by a test) is not this: what it raises has no
    error of Arrow's behind it.
    """
    for _step in range(8):                 # an error behind an error, not a chain without end
        if error is None:
            return False
        if isinstance(error, _ARROW_REFUSALS) and not isinstance(error, _NOT_ARROW_REFUSALS):
            return True
        error = error.__cause__ or error.__context__
    return False


def _read_by_the_engine_that_wrote_it(
        path: str,
        columns: Optional[List[str]],
) -> Optional[polars.DataFrame]:
    """The file *path* as polars' own reader reads it, or ``None`` when that
    cannot read it either.

    For a file Arrow refuses (``_refused_by_arrow``).  The data files are
    written by polars, and its reader reads what its writer wrote; Arrow's
    does not in every case: a fixed-size list (``pl.Array``) that holds a
    NULL is written as a list of no elements, and Arrow, which expects every
    list of such a column to be of the size, refuses the whole file.  So does
    it a column of 128-bit whole numbers.

    For a file both read, the two give the same frame: the same columns in
    the same order, of the same types, holding the same values (sealed for
    every column type by ``test_a_file_arrow_refuses_is_read_by_the_engine``).
    *columns* is taken as a storage takes it (``_project_columns``): the
    columns of it the file has, in the order asked for, one it spells in
    another case under the file's spelling, and the whole file when it has
    none of them.

    Nothing is raised here: the caller raises what Arrow raised.
    """
    try:
        data = _get_storage().read_bytes(path)
        if not isinstance(data, (bytes, bytearray, memoryview)):
            return None                    # what stands in for a storage, and hands over no file
        wanted = None
        if columns:
            wanted = StorageInterface._project_columns(
                list(polars.read_parquet_schema(io.BytesIO(data))), columns)
        if not wanted:
            return polars.read_parquet(io.BytesIO(data))
        return polars.read_parquet(io.BytesIO(data), columns=wanted).select(wanted)
    except _KEY_VALUES_FAILURES as e:
        logging.info(f"[read] {path} could not be read by the engine's own reader either: {e}")
        return None


# ---------------------------------------------------------------------------
# The files a write or a compaction makes
# ---------------------------------------------------------------------------
# Nothing names them before the snapshot is published.  A write that ended
# before that left them behind, and so would a merge that is given up: on a
# full disk the half-written copies kept it full, for every table.  So each
# file is listed before it is stored, by whoever stores it, and who gives up
# removes what is listed.

#: The list of the write that is running; ``None`` outside one.
FILES_MADE: ContextVar[Optional[List[str]]] = ContextVar("supertable_files_made", default=None)


def note_file_made(path: str) -> None:
    made = FILES_MADE.get()
    if made is not None:
        made.append(path)


def remove_files_made(paths: List[str]) -> None:
    """Remove *paths*, files that no snapshot names.  Nothing is raised: what
    led here is the error to report.  A storage that refuses twice is asked no
    further, and the files that stay are logged."""
    refused = 0
    left = []
    for path in reversed(paths):
        if refused < 2:
            try:
                _get_storage().delete(path)
                continue
            except FileNotFoundError:
                continue
            except Exception as e:  # noqa: BLE001
                refused += 1
                logging.debug(f"[cleanup] {path} could not be removed: {e}")
        left.append(path)
    if left:
        logging.warning(f"[cleanup] {len(left)} file(s) that no snapshot names could not be removed: {left[:20]}")


def _read_parquet_safe(
        path: str,
        profiler: Optional[Profiler] = None,
        file_size: int = 0,
        columns: Optional[List[str]] = None,
        required: bool = False,
        must_exist: bool = False,
) -> Optional[polars.DataFrame]:
    """Read a parquet object into polars, or ``None`` when it is absent.

    When *required* is True a genuine read failure — the object exists but cannot
    be read (corrupt body, transient/persistent backend error) — is re-raised
    instead of being swallowed to ``None``.  Absence still returns ``None`` even
    when required (a missing object is a legitimate "no previous artifact"
    signal for a caller that asks for one that may not be there).

    *must_exist* is for a file the table's current snapshot names, read under
    the table's lock: it implies *required*, and absence raises
    ``SnapshotFileMissing`` instead of returning ``None``.  Such a file is
    there by the snapshot's word; taking it for empty is how a storage fault
    became wrong data that the caller reported as success (an upsert that
    kept the row it replaced, a delete that deleted nothing, a deletion
    vector carried forward without one of its parts).

    The file is read through Arrow, as it always was.  One whose contents
    Arrow refuses (``_refused_by_arrow``; not one the storage could not hand
    over) is read by the engine that wrote it
    (``_read_by_the_engine_that_wrote_it``), and counted as a file read
    (``files_read_by_the_engine`` says how many were).  A table with such a
    file could not be compacted, drained of its deleted rows or exported: the
    read raised each time, and nothing rewrites the file but those.  What
    neither reader can read is what it was: raised when *required*, ``None``
    otherwise, with Arrow's error.
    """
    p = profiler or get_null_profiler()
    required = required or must_exist
    try:
        with p.span("io.read_parquet"):
            # Project to *columns* when given so only those column chunks are
            # read (memory-bound fallback); gated so storages/test doubles that
            # only accept ``path`` keep working on the unprojected paths.
            storage = _get_storage()
            options = {"columns": columns} if columns else {}
            if columns and file_size and getattr(storage, "parquet_size_hint", False) is True:
                # An object store that knows the size fetches a small file in
                # one request and need not ask for the size first.
                options["size"] = int(file_size)
            tbl = storage.read_parquet(path, **options)  # -> pyarrow.Table
        with p.span("io.arrow_to_polars"):
            df = polars.from_arrow(tbl)
        p.add("files_read", 1)
        p.add("bytes_read", int(file_size))
        p.add("rows_read", int(df.height))
        if _KINDS_TO_LEARN:
            _learn_kinds_from_a_frame(path, df)
        return df
    except FileNotFoundError as e:
        if must_exist:
            raise SnapshotFileMissing(
                f"{path}: named by the table's snapshot and not found in the storage") from e
        logging.info(f"[race] file vanished before read: {path}")
        return None
    except Exception as e:
        if _refused_by_arrow(e):
            with p.span("io.read_parquet_by_the_engine"):
                df = _read_by_the_engine_that_wrote_it(path, columns)
            if df is not None:
                logging.info(f"[read] {path} was read by the engine's own reader; Arrow refused it: {e}")
                p.add("files_read", 1)
                p.add("files_read_by_the_engine", 1)
                p.add("bytes_read", int(file_size))
                p.add("rows_read", int(df.height))
                return df
        logging.warning(f"[read] failed to read parquet at {path}: {e}")
        if required:
            raise
        return None


# ---------------------------------------------------------------------------
# Candidate files, read ahead of their turn
# ---------------------------------------------------------------------------
# An upsert or delete reads every file it could not rule out and uses them in
# the order given.  The reads do not depend on one another, and most of what
# one costs is waiting: on an object store, a download for every file.
# So while the file whose turn it is is
# being used, the ones after it are already being read, by a few threads that
# the process keeps.
#
# What does not change:
#   * A file's frame is used for that file and no other, in its turn: the
#     frames are asked for by path and size, in the order the files were
#     given, and a file that is asked for out of that order is read the way
#     it always was.
#   * Whether a file is there and can be read is decided as it always was:
#     by a read of the caller's with no other read of the write beside it.
#     A store asked for several files at once may refuse some.  So a read
#     that did not return the file while others were on their way, on a
#     thread or by the caller, is not believed: the reads handed over are let
#     end, the file is read again by the caller, in its turn, and the files
#     after it in that pass over the files are read one after another.
#   * What the caller's own read finds is final, and a candidate file that
#     cannot be read or is not there ends the write (``must_exist``): the
#     files are the ones the table's snapshot names, read under the table's
#     lock.  Such a file used to be taken for a file with nothing in it, and
#     a write then matched nothing in it: an upsert left the rows it replaces
#     in the table beside the new ones, a delete deleted nothing, and both
#     reported success.
#   * A file that could be read is read once.  What its read raises that
#     ``_read_parquet_safe`` does not catch is raised when its turn comes.
#
# What does change, and why reading ahead is not chosen for an object store:
# a write asks the store for several files at once, and for as many more in
# the same time.  The caller's deciding read is alone among the reads of its
# own write, not among those of other writers, and it comes right after the
# write's own burst.  A store that limits requests by rate or by total has
# that much less room before it refuses one, and a refused deciding read ends
# the write.  One file after another has the same weakness, further from the
# limit.  On a local disk nothing refuses a second reader.
#   * The counters of a read are added when its file is used, so a write that
#     stops at a file has counted the files up to it and no others.  The span
#     timings (``io.exists``, ``io.read_parquet``, ``io.arrow_to_polars``) add
#     up the time the reads took where they ran, which is more than the time
#     the caller waited for them.
#
# What bounds it: ``_candidate_read_threads()`` files at a time for one
# write, ``_READ_AHEAD_MAX_THREADS`` reading threads in the process, and
# ``_READ_AHEAD_BYTES`` of files read ahead of the one in use (their size as
# stored; a file larger than that, or whose size is not stored, is read on
# its own).  A thread that has not started on a file when its turn comes
# loses it to the caller, who reads it as before, so a busy pool never makes
# a write wait for a read it could do itself.
#
# One write at a time: a write reads ahead only when no other write of the
# process is reading its candidate files, and reads one file after another
# otherwise.  Writers that run at once already compete for the interpreter;
# reading threads on top made each of four such writes 15% slower (measured),
# where a writer on its own gains.  It also means a process never asks the
# store for more than its writers and one write's files at once.
#
# What ends it: when the caller is done, a read no thread has started on is
# taken back and one that is running is waited for, so nothing of a write is
# being read once it has returned or raised.  A caller that is being stopped
# (KeyboardInterrupt, SystemExit) does not wait; the reads that are running
# end on their own, and the process waits for them when it exits, as it does
# for any thread of a pool.

_READ_AHEAD_MAX_THREADS = 8
_READ_AHEAD_BYTES = 8 * 1024 * 1024

# Files read at a time when the setting says "choose".  On a local disk a
# read is the reader's own work: a second thread is the most that helps, and
# small files gain nothing from more (measured).  On an object store a read is
# two round trips of waiting and several at a time is where the time is, but
# it is not chosen there (see the note above): it is for the operator who
# knows the store's limits to set.
_READ_AHEAD_THREADS_LOCAL = 2
_READ_AHEAD_THREADS_REMOTE = 1

# The caller looks up from waiting for a read this often.  A wait on a thread
# is not interrupted by a signal once polars has installed its handler, so a
# Ctrl-C would otherwise wait for the read.
_READ_AHEAD_WAIT_SECONDS = 0.1

# After the threads could not be started, the pool is not asked for again for
# this long: the files are read one after another meanwhile.
_READ_AHEAD_NO_POOL_SECONDS = 30.0

_read_ahead_pool: Optional[ThreadPoolExecutor] = None
_read_ahead_pool_lock = threading.Lock()
_read_ahead_no_pool_until = 0.0

# Writes of this process that are reading more than one candidate file now.
_candidate_passes = 0
_candidate_passes_lock = threading.Lock()


def _forget_read_ahead_pool() -> None:
    """A forked child has the pool object and none of its threads, and no write under way."""
    global _read_ahead_pool, _read_ahead_pool_lock, _read_ahead_no_pool_until
    global _candidate_passes, _candidate_passes_lock
    _read_ahead_pool = None
    _read_ahead_pool_lock = threading.Lock()
    _read_ahead_no_pool_until = 0.0
    _candidate_passes = 0
    _candidate_passes_lock = threading.Lock()


def _candidate_pass_begins() -> bool:
    """A write starts on its candidate files; True when no other write of the process is on its own."""
    global _candidate_passes
    with _candidate_passes_lock:
        alone = _candidate_passes == 0
        _candidate_passes += 1
    return alone


def _candidate_pass_ends() -> None:
    global _candidate_passes
    with _candidate_passes_lock:
        _candidate_passes = max(0, _candidate_passes - 1)


if hasattr(os, "register_at_fork"):  # pragma: no branch - always true on POSIX
    os.register_at_fork(after_in_child=_forget_read_ahead_pool)


def _start_every_thread(pool: ThreadPoolExecutor) -> None:
    """Make *pool* start all of its threads now.

    A pool starts a thread when work is handed to it and none is idle, after
    it has queued the work: a thread that cannot be started then leaves the
    work queued with nobody waiting for it.  Started here, on work that waits,
    the threads all exist before a file is handed over, and handing a file
    over never starts one.
    """
    go = threading.Event()
    try:
        for _ in range(_READ_AHEAD_MAX_THREADS):
            pool.submit(go.wait)
    finally:
        go.set()


def _read_ahead_executor() -> ThreadPoolExecutor:
    """The threads that read candidate files ahead, made on first use and kept.

    Raises ``RuntimeError`` when they cannot be started; the caller then reads
    one file after another.
    """
    global _read_ahead_pool, _read_ahead_no_pool_until
    pool = _read_ahead_pool
    if pool is None:
        with _read_ahead_pool_lock:
            pool = _read_ahead_pool
            if pool is None:
                if time.monotonic() < _read_ahead_no_pool_until:
                    raise RuntimeError("the threads that read ahead could not be started")
                pool = ThreadPoolExecutor(
                    max_workers=_READ_AHEAD_MAX_THREADS,
                    thread_name_prefix="supertable-read",
                )
                try:
                    _start_every_thread(pool)
                except BaseException:
                    _read_ahead_no_pool_until = time.monotonic() + _READ_AHEAD_NO_POOL_SECONDS
                    pool.shutdown(wait=False)
                    raise
                _read_ahead_pool = pool
    return pool


def _candidate_read_threads() -> int:
    """How many candidate files one write reads at a time; 1 is one after another.

    ``SUPERTABLE_WRITE_READ_AHEAD_THREADS``: ``0`` chooses by the storage
    (``_READ_AHEAD_THREADS_LOCAL`` on LOCAL, ``_READ_AHEAD_THREADS_REMOTE``
    elsewhere), ``1`` reads one file after another as before, a larger number
    is taken up to ``_READ_AHEAD_MAX_THREADS``.  A negative number, and
    anything that is not an integer, reads one after another.
    """
    try:
        threads = settings.SUPERTABLE_WRITE_READ_AHEAD_THREADS
        if type(threads) is not int:
            return 1
        if threads == 0:
            local = str(settings.STORAGE_TYPE or "").strip().upper() == "LOCAL"
            threads = _READ_AHEAD_THREADS_LOCAL if local else _READ_AHEAD_THREADS_REMOTE
    except Exception:
        return 1
    return max(1, min(threads, _READ_AHEAD_MAX_THREADS))


def _read_candidate(path: str, file_size: int, columns: Optional[List[str]]):
    """One candidate file, read while others are being read: ``(frame, counted, error)``.

    Run on a thread of the pool, and by the caller when it reads beside them.
    The read is the caller's own (``must_exist=True``): a failure and an
    absent file both raise.  A file that was read is ``(frame, counted,
    None)``.  One that was not is ``(None, counted, error)``.  Nothing is
    raised here; what becomes of it is the caller's to say, in the file's
    turn (``_CandidateReads._taken``).
    """
    counted = Profiler()
    try:
        frame = _read_parquet_safe(
            path, profiler=counted, file_size=file_size, columns=columns, must_exist=True)
    except BaseException as e:  # noqa: BLE001 - handed to the caller with what the read counted
        return None, counted, e
    return frame, counted, None


def _stored_bytes(file_size) -> int:
    """A file's size as the catalog has it, or more than may be read ahead when it has none."""
    try:
        size = int(file_size)
    except (TypeError, ValueError, OverflowError):
        return _READ_AHEAD_BYTES + 1
    return size if size > 0 else _READ_AHEAD_BYTES + 1


class _CandidateReads:
    """The candidate files of one write, each read once and used in its turn.

    *files* are ``(path, file_size)`` in the order they will be asked for.
    ``read(path, file_size)`` returns what ``_read_parquet_safe`` returns for
    that file.  Used in a ``with``: leaving it gives up the files that were
    read ahead and not asked for (``close``).  One write has one of these; it
    is not shared between threads.
    """

    __slots__ = ("_files", "_columns", "_profiler", "_threads", "_turn", "_handed", "_ahead", "_ahead_bytes",
                 "_in_a_pass")

    def __init__(
            self,
            files: List[Tuple[str, int]],
            read_columns: Optional[List[str]],
            profiler,
    ) -> None:
        self._files = files
        self._columns = read_columns
        self._profiler = profiler
        # One file needs nobody ahead of it.  More than one are read ahead
        # only when no other write of the process is reading its own.
        self._in_a_pass = len(files) > 1
        alone = _candidate_pass_begins() if self._in_a_pass else True
        self._threads = _candidate_read_threads() if (self._in_a_pass and alone) else 1
        self._turn = 0        # the file whose turn it is
        self._handed = 0      # files[:_handed] were handed to a thread or read here
        self._ahead: deque = deque()   # the reads of files[_turn:_handed], in order, with their bytes
        self._ahead_bytes = 0

    def __enter__(self) -> "_CandidateReads":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        # A caller that is being stopped does not wait for reads.
        stopped = exc_type is not None and issubclass(exc_type, (KeyboardInterrupt, SystemExit))
        self.close(wait=not stopped)

    def _read_here(self, path: str, file_size: int) -> Optional[polars.DataFrame]:
        # A candidate file is one the table's snapshot names, read under the
        # table's lock.  One that cannot be read, or is not there, ends the
        # write: matched against nothing, it left the rows an upsert replaces
        # in the table beside the new ones, and let a delete report success
        # having deleted nothing.
        return _read_parquet_safe(
            path, profiler=self._profiler, file_size=file_size, columns=self._columns,
            must_exist=True)

    def _hand_over(self) -> None:
        """Hand the next files to the pool, within the threads and the bytes allowed.

        Called when a file's turn has come: the first of ``_ahead``, if any,
        is that file, and its bytes are not bytes read ahead.
        """
        files = self._files
        while (
                self._threads > 1
                and self._handed < len(files)
                and len(self._ahead) < self._threads
        ):
            path, file_size = files[self._handed]
            size = _stored_bytes(file_size)
            if self._ahead and self._ahead_bytes - self._ahead[0][1] + size > _READ_AHEAD_BYTES:
                break
            try:
                future = _read_ahead_executor().submit(
                    _read_candidate, path, file_size, self._columns)
            except RuntimeError:
                # The pool takes no work (its threads could not be started, or
                # the interpreter is going down): the files left are read one
                # after another.
                self._threads = 1
                break
            self._ahead.append((future, size))
            self._ahead_bytes += size
            self._handed += 1

    @staticmethod
    def _wait_for(future):
        """What a read on a thread returned, waited for in short waits (see the constant)."""
        while True:
            try:
                return future.result(timeout=_READ_AHEAD_WAIT_SECONDS)
            except _FutureTimeout:
                continue

    def read(self, path: str, file_size: int) -> Optional[polars.DataFrame]:
        turn = self._turn
        if turn >= len(self._files) or self._files[turn] != (path, file_size):
            # Not the file whose turn it is: read by the caller, as it always
            # was.  The files read ahead keep their turn.
            return self._read_by_the_caller(path, file_size)
        self._hand_over()
        if not self._ahead:
            # One file after another: nothing was handed over.
            return self._read_here(path, file_size)

        # The read stays the first of _ahead until it has ended, so that a
        # caller stopped while it waits leaves nothing behind that close()
        # does not know of.
        future, size = self._ahead[0]
        outcome = None if future.cancel() else self._wait_for(future)
        self._ahead.popleft()
        self._ahead_bytes -= size
        self._turn = turn + 1
        if outcome is None:
            # No thread had started on it: it is read here, now.
            return self._read_by_the_caller(path, file_size)
        return self._taken(path, file_size, *outcome)

    def _read_by_the_caller(self, path: str, file_size: int) -> Optional[polars.DataFrame]:
        """The caller's own read of a file.

        With nothing handed over it is the read it always was, and what it
        finds is final.  Beside reads that were handed over it is one of
        several at once, like theirs, and is no more believed than theirs
        when it fails.
        """
        if not self._ahead:
            return self._read_here(path, file_size)
        return self._taken(path, file_size, *_read_candidate(path, file_size, self._columns))

    def _taken(self, path: str, file_size: int, frame, counted, error) -> Optional[polars.DataFrame]:
        """What a read made beside others comes to (see ``_read_candidate``)."""
        if frame is not None:
            self._profiler.merge(counted)
            return frame
        if error is not None and not isinstance(error, Exception):
            # What _read_parquet_safe does not catch: raised here as the
            # caller's own read would have raised it, with what it counted.
            self._profiler.merge(counted)
            raise error
        # The read did not return the file: it failed, or found no file.
        # Nothing it counted is kept; the read below counts.
        # Whether the file is there and can be read is decided as it always
        # was: by one read of the caller's, with no other read of this write
        # beside it.  The files after it are read one after another: a store
        # that refused a file is not asked for several at once again in this
        # pass over the files.
        self._one_after_another_from_here()
        return self._read_here(path, file_size)

    def _one_after_another_from_here(self) -> None:
        """Hand nothing more over, and let the reads that were handed over end.

        A read no thread has started on is taken back; its file is read here
        when its turn comes.  One that is running is waited for; what it
        returned is taken in its turn.
        """
        self._threads = 1
        for future, _ in self._ahead:
            if not future.cancel():
                self._until_done(future)

    @staticmethod
    def _until_done(future) -> None:
        """Wait, in short waits, until a read on a thread has ended; raises nothing of the read."""
        while True:
            try:
                future.exception(timeout=_READ_AHEAD_WAIT_SECONDS)
                return
            except _FutureTimeout:
                continue

    def close(self, wait: bool = True) -> None:
        """Give up what was read ahead and not asked for.

        A read no thread has started on is taken back.  One that is running
        is waited for unless *wait* is false, so that nothing of this write
        is being read once it has returned or raised.  What such a read
        returned is dropped.
        """
        if self._in_a_pass:
            self._in_a_pass = False
            _candidate_pass_ends()
        self._threads = 1
        running = []
        while self._ahead:
            future, _ = self._ahead.popleft()
            if not future.cancel():
                running.append(future)
        self._ahead_bytes = 0
        if wait:
            for future in running:
                self._until_done(future)


# =========================
# Original-style merge threshold logic
# =========================

def is_file_in_overlapping_files(file: str, overlapping_files: Set[Tuple[str, bool, int]]) -> bool:
    for f, _, _ in overlapping_files:
        if f == file:
            return True
    return False


def prune_not_overlapping_files_by_threshold(
        overlapping_files: Set[Tuple[str, bool, int]],
        table_config: Optional[dict] = None,
) -> Set[Tuple[str, bool, int]]:
    """
    Policy:
      - Always include entries with has_overlap=True
      - For has_overlap=False small files, include them only if either:
          total_size_of_all_candidates > MAX_MEMORY_CHUNK_SIZE
          OR count_of_false_items >= MAX_OVERLAPPING_FILES
        When the gate opens, ALL false items are included (downstream
        compaction handles chunked flushing at memory boundaries, so we
        must not drop files here).

    Limits are resolved per-table (table_config) with fallback to global default.
    """
    max_mem, max_files = _resolve_limits(table_config)

    # One pass.  This runs on every write over every file of the table, and it
    # used to walk the candidates four times (their sizes, the False items, the
    # True items, the False items again).
    total_size = 0
    # Always keep all True (overlapping) items
    result: Set[Tuple[str, bool, int]] = set()
    held_back: List[Tuple[str, bool, int]] = []
    for item in overlapping_files:
        total_size += item[2]
        has_overlap = item[1]
        if has_overlap is True:
            result.add(item)
        elif has_overlap is False:
            held_back.append(item)

    # Gate: only pull in False items if thresholds hit
    if total_size > max_mem or len(held_back) >= max_files:
        # Include ALL false items — downstream handles chunked flushing
        result.update(held_back)

    return result


# A merged file is written by accumulating SOURCE bytes up to
# ``max_memory_chunk_size`` and then re-encoding them, so the output lands
# *below* the very threshold that selected its inputs.  With "small" defined as
# ``file_size < max_mem`` the fresh output immediately re-qualifies, and the
# next small append drags the whole merged file through another full
# read-rewrite cycle: ~35 MiB of I/O to absorb a 1.6 MiB append, forever.
#
# Hysteresis breaks the loop.  A file that already reached this fraction of the
# chunk size is "big enough" and stops being a candidate, so a merge result is
# final instead of being immediately re-merged.  Compaction exists to stop
# small-file proliferation, not to drive every file to exactly max_mem.
_COMPACTION_TARGET_RATIO = 0.75


def _small_file_threshold(max_mem: int) -> int:
    """Size below which a file still counts as "small" for compaction."""
    return max(1, int(max_mem * _COMPACTION_TARGET_RATIO))


# ``max_memory_chunk_size`` is counted in STORED bytes, and a merge holds its
# chunk DECODED.  The two are far apart exactly where it hurts.  Batches of a
# million rows by fifty columns stored in 8 MiB each were "small", so every
# third append read three of them back: 1.2 GB of rows, 5 GB of memory and two
# seconds, to write one file instead of three.
#
# So a chunk has a second bound, on an estimate of its decoded size, and a file
# that already reaches that size is big enough whatever it weighs on disk.  The
# estimate is rows x columns x 8 bytes: what the snapshot records for every
# file, and the width of the numeric and timestamp values that compress this
# way.  The bound is a multiple of ``max_memory_chunk_size``, so the per-table
# setting scales both.
#
# The multiple is deliberately high.  Every file costs a reader something
# (0.2 to 1.4 ms a file depending on the query, measured), so this bound must
# not turn one file into several where the stored-size bound was doing its
# job.  At 32 it only comes into play for data stored in about a quarter of a
# byte a value or less, where a 16 MiB chunk would decode to more than half a
# gigabyte; anything that compresses less than that reaches the stored bytes
# first and is laid out as before.  Lowering it trades files for memory: at 8
# a merge of well-compressed rows peaked at 0.4 GB instead of 0.6 GB and left
# three times as many files.
#
# Text, and what lies inside lists and structs, decodes to more than 8 bytes a
# value, however few it takes stored: 99 appends of 2,000 rows with 10 KB of
# repetitive JSON are 2.8 MiB in storage and 1.9 GiB decoded.  Counted at 8
# bytes a value they were merged in one chunk, by an ordinary append, and a
# process of 4 GB was killed for it, by that append and by every one after it.
# So those bytes are counted as they are (``_decoded_size``), and each of them
# for four: a merge holds text in more copies than numbers (Arrow's, polars',
# the one the encoder is given), so at the default size a chunk is closed at
# 512 MiB of numbers or 128 MiB of text.  A file records what it decodes to
# (``decoded_size`` of its resource); of a file written before that was
# recorded, a merge finds it out before it reads the file whole
# (``_decoded_size_of_a_file``) and records it.
_DECODED_BYTES_PER_VALUE = 8
_COMPACTION_DECODED_RATIO = 32
_DECODED_TEXT_WEIGHT = 4


def _decoded_size_cap(max_mem: int) -> int:
    """Estimated decoded size at which a chunk being merged is closed."""
    return max(1, int(max_mem) * _COMPACTION_DECODED_RATIO)


def _decoded_size_threshold(max_mem: int) -> int:
    """Estimated decoded size below which a file still counts as "small".

    The same hysteresis as ``_small_file_threshold``: a chunk closed at the cap
    yields a file above this, so it is not picked up again.
    """
    return max(1, int(_decoded_size_cap(max_mem) * _COMPACTION_TARGET_RATIO))


def _as_count(value) -> int:
    """A row or column count from a snapshot resource, 0 when it is not one.

    ``columns`` is the number of columns in the files this module writes, and a
    list of column descriptions in some hand-built snapshots.
    """
    if type(value) is int:
        return value if value > 0 else 0
    if isinstance(value, bool):
        return 0
    if isinstance(value, (list, tuple, dict, set, frozenset)):
        return len(value)
    try:
        return max(0, int(value or 0))
    except (TypeError, ValueError, OverflowError):
        return 0


def _estimated_decoded_bytes(rows: int, columns: int) -> int:
    return max(0, int(rows)) * max(0, int(columns)) * _DECODED_BYTES_PER_VALUE


def _merge_weight(estimate: int, decoded_size) -> int:
    """What a file or frame counts towards the bound of a merge: its rows x
    columns x 8 (*estimate*), and what it decodes to beyond that, weighted.
    *decoded_size* is ``None`` where it is not recorded."""
    if type(decoded_size) is not int or decoded_size <= estimate:
        return estimate
    return estimate + _DECODED_TEXT_WEIGHT * (decoded_size - estimate)


def _resource_decoded_estimate(resource: Dict) -> int:
    """What a snapshot resource counts towards the bound of a merge
    (``_merge_weight``); 0 when it records no counts."""
    estimate = _as_count(resource.get("rows")) * _as_count(resource.get("columns")) * _DECODED_BYTES_PER_VALUE
    return _merge_weight(estimate, resource.get("decoded_size")) if estimate else 0


def _bytes_beyond_the_estimate(values: polars.Series) -> int:
    """What *values* decode to beyond eight bytes for each: the bytes of a
    text, and what is inside a list, an array or a struct.  Counted from the
    values: the size polars gives a series counts a buffer it shares whole.
    A text stored as categories is held once for all rows that have it."""
    dtype = values.dtype
    if isinstance(dtype, polars.Categorical):
        values, dtype = values.unique().cast(polars.String), polars.String
    # The lengths are 32-bit numbers, and so would their sum be.
    if dtype == polars.String:
        return int(values.str.len_bytes().cast(polars.UInt64).sum() or 0)
    if dtype == polars.Binary:
        return int(values.bin.size().cast(polars.UInt64).sum() or 0)
    if isinstance(dtype, polars.Struct):
        fields = values.struct.unnest().get_columns()
        return (max(0, len(fields) - 1) * len(values) * _DECODED_BYTES_PER_VALUE
                + sum(_bytes_beyond_the_estimate(field) for field in fields))
    if isinstance(dtype, (polars.List, polars.Array)):
        inner = dtype.inner
        if inner.is_nested() or inner in (polars.String, polars.Binary) or isinstance(inner, polars.Categorical):
            inside = values.explode()
            return len(inside) * _DECODED_BYTES_PER_VALUE + _bytes_beyond_the_estimate(inside)
        held = len(values) * dtype.size if isinstance(dtype, polars.Array) else int(values.list.len().sum() or 0)
        return held * _DECODED_BYTES_PER_VALUE
    return 0


def _decoded_size(frame: polars.DataFrame) -> int:
    """What the rows of *frame* take up decoded, about: eight bytes a value,
    and the bytes of its text and nested values.  No failure to count them
    fails the write or merge that asks."""
    size = _estimated_decoded_bytes(frame.height, frame.width)
    for column in frame.get_columns():
        try:
            size += _bytes_beyond_the_estimate(column)
        except _KEY_VALUES_FAILURES as e:
            logging.debug(f"[compact] what column {column.name!r} decodes to was not counted: {e}")
    return size


def _decoded_size_of_a_file(path: str, limit: int) -> Optional[int]:
    """What the data file *path* decodes to (``_decoded_size``), without
    decoding it whole: its columns of text and nested values are gone through
    a hundredth at a time (a thousand rows at most, for the file may hold a
    thousand of a megabyte each), and no further than until the file counts for
    *limit* in a merge.  The rows after that are taken to be like the ones
    before: the size is recorded, and has to hold when the table's limits are
    raised.  ``None`` when Arrow cannot say.

    Asked once of a file whose resource does not record it: one fetch of the
    file (which is small as stored) beside the one that reads it."""
    try:
        with pq.ParquetFile(io.BytesIO(_get_storage().read_bytes(path))) as parquet:
            schema = parquet.schema_arrow
            rows = parquet.metadata.num_rows
            estimate = _estimated_decoded_bytes(rows, len(schema))
            beyond = seen = 0
            longer = [field.name for field in schema
                      if pa.types.is_nested(field.type) or pa.types.is_dictionary(field.type)
                      or pa.types.is_string(field.type)
                      or pa.types.is_large_string(field.type) or pa.types.is_binary(field.type)
                      or pa.types.is_large_binary(field.type) or pa.types.is_fixed_size_binary(field.type)]
            if longer:
                for batch in parquet.iter_batches(batch_size=min(1000, rows // 100 + 1), columns=longer):
                    beyond += sum(_bytes_beyond_the_estimate(column)
                                  for column in polars.from_arrow(batch).get_columns())
                    seen += batch.num_rows
                    if _merge_weight(estimate, estimate + beyond) >= limit:
                        beyond = beyond * rows // seen
                        break
            return estimate + beyond
    except _KEY_VALUES_FAILURES as e:                # the read of the file says what is wrong with it
        logging.debug(f"[compact] what {path} decodes to could not be told beforehand: {e}")
        return None


def _measure(resource: Dict, kinds: Optional[Dict[str, Dict[str, str]]], limit: int, profiler: Profiler) -> None:
    """Give *resource*, a file whose ``decoded_size`` an older release did
    not record, that size; not where *kinds* (``kinds_for_merging``) says that
    its columns are numbers, which decode to what its rows and columns say."""
    file = resource["file"]
    if type(resource.get("decoded_size")) is int or (
            kinds is not None and file in kinds and all(map(_is_of_one_size, kinds[file].values()))):
        return
    decoded = _decoded_size_of_a_file(file, limit)
    profiler.add("compact_files_measured", 1)
    if decoded is not None:
        resource["decoded_size"] = decoded


def measure_small_files(
        resources: List[Dict],
        table_config: Optional[dict] = None,
        kinds: Optional[Dict[str, Dict[str, str]]] = None,
        profiler: Optional[Profiler] = None,
) -> None:
    """Find out which of *resources* are small only as stored, before a drain
    reads them whole for a merge that would leave them alone (``_measure``)."""
    max_mem, _max_files = _resolve_limits(table_config)
    for resource, _size in _small_files(resources, max_mem):
        _measure(resource, kinds, _decoded_size_threshold(max_mem), profiler or get_null_profiler())


def _small_files(resources, max_mem: int):
    """Yield ``(resource, stored size)`` for every small file of *resources*, in order.

    A file is small while it is small on disk AND small decoded: its
    ``file_size`` is under ``_small_file_threshold`` and its decoded size, as
    a merge counts it (``_resource_decoded_estimate``), is under
    ``_decoded_size_threshold``.  A resource that records no row
    or column count is judged on its stored size alone, as every resource was
    before.  Entries without a ``file`` are not files.

    The one definition behind the gate (``should_compact_small_files``), the
    count, the selection and the candidate set of ``compact_resources``, so
    they can never disagree: a gate that opens on files the merge then skips
    would re-fire on every write with nothing to do.

    The gate runs this over every file of the table on every write, so it is
    written for that: the thresholds are worked out once, a file that is large
    on disk costs what it always did, and the counts the writer records (two
    plain integers) are multiplied in place.
    """
    stored_threshold = _small_file_threshold(max_mem)
    decoded_threshold = _decoded_size_threshold(max_mem)
    per_value = _DECODED_BYTES_PER_VALUE
    for resource in resources or ():
        if not resource.get("file"):
            continue
        size = int(resource.get("file_size") or 0)
        if size >= stored_threshold:
            continue
        rows = resource.get("rows")
        columns = resource.get("columns")
        if type(rows) is int and type(columns) is int:
            if rows > 0 and columns > 0 and (
                    rows * columns * per_value >= decoded_threshold
                    or _merge_weight(rows * columns * per_value, resource.get("decoded_size")) >= decoded_threshold):
                continue
        elif rows is not None and columns is not None and (
                _resource_decoded_estimate(resource) >= decoded_threshold):
            continue
        yield resource, size


def _is_small_file(resource: Dict, max_mem: int) -> bool:
    """True while *resource* is a candidate for small-file compaction.

    One resource at a time; ``_small_files`` is the thing to loop with.
    """
    for _ in _small_files((resource,), max_mem):
        return True
    return False


def should_compact_small_files(
        resources: List[Dict],
        table_config: Optional[dict] = None,
) -> bool:
    """Return True when accumulated small files trip the auto-compaction gate.

    A file is "small" by ``_is_small_file``: its ``file_size`` is under
    ``_small_file_threshold`` and its estimated decoded size is under
    ``_decoded_size_threshold``.  The gate opens when EITHER the small-file
    count reaches ``max_overlapping_files`` OR the combined small-file size
    exceeds ``max_memory_chunk_size``.  Files that are big enough on their own
    are never counted.

    ``resources`` is a snapshot's resource list (dicts with ``file`` /
    ``file_size``).  Limits resolve per-table via ``_resolve_limits``.
    """
    max_mem, max_files = _resolve_limits(table_config)
    small_sizes = [size for _resource, size in _small_files(resources, max_mem)]
    if not small_sizes:
        return False
    return len(small_sizes) >= max_files or sum(small_sizes) > max_mem


def small_files(
        resources: List[Dict],
        table_config: Optional[dict] = None,
) -> List[Dict]:
    """The small files of *resources* (``_is_small_file``), in their order."""
    max_mem, _max_files = _resolve_limits(table_config)
    return [resource for resource, _size in _small_files(resources, max_mem)]


def count_small_files(
        resources: List[Dict],
        table_config: Optional[dict] = None,
) -> int:
    """How many of *resources* are small files (``_is_small_file``)."""
    max_mem, _max_files = _resolve_limits(table_config)
    return sum(1 for _ in _small_files(resources, max_mem))


# A merge that the file COUNT triggered used to take every small file, and what
# it wrote was small again: a hundred appends of 5,000 well-compressed rows
# merge into about 1 MiB.  So the next merge read that file back and rewrote
# it, with the hundred files that had arrived since, and the one after that
# read the result, each time a bigger file, until it passed the size threshold.
# Measured on 1,400 such appends: every row read back and rewritten five times,
# merges growing from 0.4 s to 0.9 s.  Smaller batches are worse in proportion; one-row
# appends rewrite the whole table every hundred writes.
#
# A file is now left out of such a merge while it is a large share of it: it
# joins once it would hold at most one row in ``_COMPACTION_TIER_FANIN`` of the
# rows merged.  Every time a row is rewritten it therefore lands in a file at
# least that many times bigger than the one it left, which bounds the rewrites
# of a row by a logarithm instead of by the table's size.  Ten files of one
# size are what it takes to merge them, so at most nine wait at each size.
_COMPACTION_TIER_FANIN = 10


def select_small_files_to_merge(
        resources: List[Dict],
        table_config: Optional[dict] = None,
) -> List[Dict]:
    """The small files a write merges once the auto-compaction gate is open.

    Returns resource dicts from *resources*, in the order they have there (the
    order they were written in, so their rows stay in timestamp order when the
    merge concatenates them).

    Every small file is returned, as before, when merging them all leaves
    nothing to merge again:

      - their stored bytes exceed ``max_memory_chunk_size`` (the gate's byte
        trigger: there is a full file's worth), or
      - their estimated decoded size reaches ``_decoded_size_threshold`` (what
        the merge writes is big enough by that measure).

    Otherwise the file count opened the gate and the result would be one more
    small file.  The largest files are then left out, one at a time, while the
    largest holds more than one row in ``_COMPACTION_TIER_FANIN`` of those
    still selected (see the note above).  They stay in the snapshot untouched
    and are merged by a later write, with files of their own size.

    The selection must still do what the gate is for.  If it would leave more
    than half of ``max_overlapping_files`` small files behind, sizes are too
    spread out for it and every small file is merged, as before.  Leaving one
    file out takes ten others to merge, so a table whose
    ``max_overlapping_files`` is ten or less has every small file merged too.

    Sizes are compared in rows, not bytes: the cost of a merge follows the rows
    it decodes, and the stored size of a file of a few rows is mostly its
    footer.  A resource that records no row count weighs nothing and is always
    selected, which is what happened to every file before.

    ``compact()`` does not use this: explicit compaction merges every small
    file.
    """
    max_mem, max_files = _resolve_limits(table_config)
    small = [resource for resource, _size in _small_files(resources, max_mem)]
    if len(small) < 2:
        return small
    if sum(int(r.get("file_size") or 0) for r in small) > max_mem:
        return small
    if sum(_resource_decoded_estimate(r) for r in small) >= _decoded_size_threshold(max_mem):
        return small

    rows = [_as_count(r.get("rows")) for r in small]
    # Stable: files of equal size keep their snapshot order.
    by_size = sorted(range(len(small)), key=rows.__getitem__)
    selected_rows = sum(rows)
    keep = len(by_size)
    while keep > 1 and rows[by_size[keep - 1]] * _COMPACTION_TIER_FANIN > selected_rows:
        selected_rows -= rows[by_size[keep - 1]]
        keep -= 1

    # One merged file replaces ``keep`` files: len(small) - keep + 1 remain.
    most_left = max(1, max_files // 2)
    if keep < 2 or len(small) - keep + 1 > most_left:
        return small
    chosen = set(by_size[:keep])
    return [r for i, r in enumerate(small) if i in chosen]


# ---------------------------------------------------------------------------
# Small files a merge left as they were
# ---------------------------------------------------------------------------
# A merge takes files that agree about their columns' types and leaves a file
# that has no like among the candidates as it is (``_MergeChunk``).  Such a
# file is still small, so it still counts towards the gate: two of them, of
# 9 MiB each and of two kinds, hold the gate open by their bytes alone, and
# every write from then on would read both again to merge nothing, and drain
# the deletion vector while it is at it.
#
# So the writer remembers, for a table, the small files its last merge
# selected and did not take, and leaves them out when it asks whether the
# gate is open.  They are selected again whenever the gate opens over the
# other small files, and are merged then if one of their like has come.  The
# memory is this process's: another process finds out by one merge of its
# own.  Nothing here decides what a merge does, only how often one is tried.
_LEFT_ALONE_BY_A_MERGE: "OrderedDict[str, frozenset]" = OrderedDict()
_LEFT_ALONE_BY_A_MERGE_MAX_TABLES = 1024
_LEFT_ALONE_BY_A_MERGE_LOCK = threading.Lock()


def remember_files_left_alone(data_dir: str, files) -> None:
    """Remember the small files of the table under *data_dir* that its last
    merge selected and did not take; none forgets what was remembered."""
    left = frozenset(f for f in (files or ()) if f)
    with _LEFT_ALONE_BY_A_MERGE_LOCK:
        if not left:
            _LEFT_ALONE_BY_A_MERGE.pop(data_dir, None)
            return
        _LEFT_ALONE_BY_A_MERGE[data_dir] = left
        _LEFT_ALONE_BY_A_MERGE.move_to_end(data_dir)
        while len(_LEFT_ALONE_BY_A_MERGE) > _LEFT_ALONE_BY_A_MERGE_MAX_TABLES:
            _LEFT_ALONE_BY_A_MERGE.popitem(last=False)


def files_left_alone_by_a_merge(data_dir: str) -> frozenset:
    """The files ``remember_files_left_alone`` was last told of for the table."""
    with _LEFT_ALONE_BY_A_MERGE_LOCK:
        return _LEFT_ALONE_BY_A_MERGE.get(data_dir, frozenset())


# ---------------------------------------------------------------------------
# Which small files have another to be merged with, by the statistics
# ---------------------------------------------------------------------------
# Whether two files agree about their columns' types is known for certain
# once both are read (``_MergeChunk``).  A merge that finds out only then
# reads files it has nothing to merge with, and reads them again the next
# time: with a column that is whole numbers in some files and fractions in
# others, and files of both kinds arriving in turn, merges read three to five
# times what they read before files were merged only with their like, wrote
# files a third of the size they were to have, and a process that makes one
# write (and so has no memory of what the last merge left) merged, and
# drained the deletion vector, on every write.
#
# The statistics record what each column of a file is (``exact_type``), so
# for files they describe that way the question is answered before anything
# is read: the files are put into groups that may be merged, a file that is
# alone in its group is neither counted towards the gate nor read, and a
# merge takes one group after another, each into files of the full size.
# Where a file is not described exactly (written before the exact type, or
# not described at all), nothing is known beforehand and everything is as it
# was: the files are read, and the merge finds out.
#
# This decides what is read and in which order, never what is merged: files
# are stacked only when the frames read from them agree.

def _kind_for_merging(exact: str) -> Optional[str]:
    """An exact type as far as it decides what a file's column is read as;
    ``None`` for a column of no type, which agrees with any.

    A DECIMAL is the same column whatever it is stored in, and a timestamp
    named by an older, converted type is the one its logical type names.
    What has no value (``_NO_VALUE``) keeps the mark."""
    if exact.startswith(_NO_VALUE):
        kind = _kind_for_merging(exact[len(_NO_VALUE):])
        return kind and _NO_VALUE + kind
    leaf, _in, where = exact.partition(_EXACT_TYPE_IN)
    physical, _space, logical = leaf.partition(" ")
    if logical == "UNKNOWN":
        return None
    if logical.startswith("DECIMAL("):
        leaf = logical
    elif logical.endswith(",converted)"):
        leaf = f"{physical} {logical[:-len(',converted)')]})"
    return leaf + (_EXACT_TYPE_IN + where if where else "")


def _is_of_one_size(kind: str) -> bool:
    """Whether a column of *kind* (``_kind_for_merging``) is one number of
    fixed width a row: no text, and nothing inside a list or a struct."""
    return kind.startswith(_NO_VALUE) or (
        _EXACT_TYPE_IN not in kind and not kind.startswith(("BYTE_ARRAY", "FIXED_LEN_BYTE_ARRAY")))


#: What a merge is told of a column without a single value: this, and what
#: the column would be.  It is merged with a column of another type, unless a
#: read makes one type of the two (``_family_to_a_read``).
_NO_VALUE = "NO VALUE "


def _holds_no_value(md, at: int) -> bool:
    """Whether the column at *at* of the file with the footer *md* is NULL in
    every row.  (The leaf of a list has more values than its file has rows,
    and one inside a struct says nothing of the struct.)"""
    column = md.schema.column(at)
    if column.max_repetition_level or column.path != column.name or not md.num_row_groups:
        return False
    for number in range(md.num_row_groups):
        group = md.row_group(number)
        told = group.column(at).statistics
        if told is None or not told.has_null_count or told.null_count != group.num_rows:
            return False
    return True


#: ``file path -> what its columns are`` (``kinds_for_merging``), as this
#: process found it: a data file never changes, so what was true of it stays
#: true.  The value is one object for all files that have the same columns
#: (a table's files nearly always do), so a file costs its path and a pointer.
_MERGE_KINDS_OF_FILE: "OrderedDict[str, Dict[str, str]]" = OrderedDict()
_MERGE_KINDS_OF_FILE_MAX = 65536
_MERGE_KINDS_SHARED: Dict[tuple, Dict[str, str]] = {}
_MERGE_KINDS_SHARED_MAX = 4096
_MERGE_KINDS_LOCK = threading.Lock()


def _merge_kinds_of(told: List[Tuple[str, Optional[str]]], kinds_of_text: Dict[str, Optional[str]]) -> Optional[Dict[str, str]]:
    """What the columns of one file are, from its ``(name, exact type)``
    pairs; ``None`` when one of them is not told, or two are one name."""
    kinds: Dict[str, str] = {}
    for name, exact in told:
        if not exact or name is None:
            return None                              # described before the exact type
        folded = fold_column_name(str(name))
        if folded in kinds:
            return None
        try:
            kind = kinds_of_text[exact]
        except KeyError:
            kind = kinds_of_text[exact] = _kind_for_merging(exact)
        kinds[folded] = kind if kind is not None else ""
    key = tuple(sorted((name, kind) for name, kind in kinds.items() if kind))
    shared = _MERGE_KINDS_SHARED.get(key)
    if shared is None:
        if len(_MERGE_KINDS_SHARED) >= _MERGE_KINDS_SHARED_MAX:
            _MERGE_KINDS_SHARED.clear()
        shared = _MERGE_KINDS_SHARED[key] = dict(key)
    return shared


def kinds_for_merging(
        stored_stats_df: Optional[polars.DataFrame],
        files: List[str],
        footers: Optional[Dict] = None,
) -> Optional[Dict[str, Dict[str, str]]]:
    """``file -> {column: what it is}`` for *files*, from the footers of the
    ones in *footers* (files this write wrote) and from the statistics for
    the rest; ``None`` unless every one of them is told exactly.

    A column is named as a read compares names (``fold_column_name``), and a
    column of no type is left out, and one without a single value is marked
    (``_NO_VALUE``).  A file two of whose columns are one name
    that way is not told, and so is no file.

    What a file was found to be is kept by the process: the statistics are
    asked about the files it has not met, which for a writer that goes on
    writing is the file it has just written.  Files with the same columns
    are given the same object.
    """
    try:
        footers = footers or {}
        out: Dict[str, Dict[str, str]] = {}
        unknown: List[str] = []
        with _MERGE_KINDS_LOCK:
            for file in files:
                known = _MERGE_KINDS_OF_FILE.get(file)
                if known is None:
                    unknown.append(file)
                else:
                    out[file] = known
        if not unknown:
            return out
        rows: Dict[str, List[Tuple[str, Optional[str]]]] = {}
        from_statistics: List[str] = []
        for file in unknown:
            md = footers.get(file)
            if md is None:
                from_statistics.append(file)
                continue
            exact = _exact_types(md)
            rows[file] = [
                (str(md.schema.column(at).path),
                 _NO_VALUE + exact[at] if exact[at] and _holds_no_value(md, at) else exact[at])
                for at in range(md.num_columns)
                if str(md.schema.column(at).path) not in _STATS_SYSTEM_COLUMNS]
        if from_statistics:
            if (stored_stats_df is None or stored_stats_df.height == 0
                    or "exact_type" not in stored_stats_df.columns):
                return None
            of_files = stored_stats_df.filter(polars.col(STATS_FILE_PATH_COL).is_in(from_statistics))
            recorded = of_files.filter(polars.col("row_group_id") == 0).select(
                STATS_FILE_PATH_COL, "column_name", "exact_type")
            with_a_value = set(of_files.filter(
                (polars.col("null_count") == polars.col("row_group_rows")).fill_null(False).not_()
            ).select(STATS_FILE_PATH_COL, "column_name").iter_rows())
            for file, name, exact in zip(recorded.get_column(STATS_FILE_PATH_COL).to_list(),
                                         recorded.get_column("column_name").to_list(),
                                         recorded.get_column("exact_type").to_list()):
                if exact and _EXACT_TYPE_IN not in exact and (file, name) not in with_a_value:
                    exact = _NO_VALUE + exact
                rows.setdefault(file, []).append((name, exact))
        kinds_of_text: Dict[str, Optional[str]] = {}
        found: Dict[str, Dict[str, str]] = {}
        with _MERGE_KINDS_LOCK:
            for file in unknown:
                told = rows.get(file)
                kinds = _merge_kinds_of(told, kinds_of_text) if told else None
                if kinds is None:
                    return None                      # not described, or not exactly
                found[file] = kinds
            for file, kinds in found.items():
                _MERGE_KINDS_OF_FILE[file] = kinds
            while len(_MERGE_KINDS_OF_FILE) > _MERGE_KINDS_OF_FILE_MAX:
                _MERGE_KINDS_OF_FILE.popitem(last=False)
        out.update(found)
        return {file: out[file] for file in files}
    except _KEY_VALUES_FAILURES as e:
        logging.debug(f"[compact] the files' columns could not be told beforehand: {e}")
        return None


def _merged_with(one: str, other: str) -> bool:
    """Whether columns of the two kinds are stacked: ``_MergeChunk.takes``."""
    if one == other:
        return True
    leaves = one.removeprefix(_NO_VALUE), other.removeprefix(_NO_VALUE)
    if leaves[0] == leaves[1]:
        return True
    if leaves == (one, other):
        return False
    families = set()
    for leaf in leaves:
        physical, _space, logical = ("INT64", "", "DECIMAL") if leaf.startswith("DECIMAL(") else leaf.partition(" ")
        families.add(_family_of_leaf(physical, logical.partition("(")[0], leaf))
    return len(families) == 2


def groups_that_may_be_merged(files: List[str], kinds: Dict[str, Dict[str, str]]) -> List[List[str]]:
    """*files*, in the order given, as groups whose files agree about every
    column two of them have (by *kinds*).  A file joins the first group it
    agrees with, as a frame joins the first chunk that takes it.

    Files that are given the same object of kinds join the same group (a
    group only ever learns of more columns, so what refused the first of
    them refuses the next): the group is looked for once for each object.
    """
    groups: List[Tuple[Dict[str, str], List[str]]] = []
    group_of: Dict[int, List[str]] = {}
    for file in files:
        mine = kinds[file]
        members = group_of.get(id(mine))
        if members is None:
            for known, members in groups:
                if all(_merged_with(known.get(name, kind), kind) for name, kind in mine.items()):
                    for name, kind in mine.items():
                        if name not in known or known[name].startswith(_NO_VALUE) and not kind.startswith(_NO_VALUE):
                            known[name] = kind
                    break
            else:
                members = []
                groups.append((dict(mine), members))
            group_of[id(mine)] = members
        members.append(file)
    return [members for _known, members in groups]


def small_file_groups(
        resources: List[Dict],
        table_config: Optional[dict],
        stored_stats_df: Optional[polars.DataFrame],
        footers: Optional[Dict] = None,
) -> Optional[List[List[Dict]]]:
    """The small files of *resources* as the groups that may be merged
    (``groups_that_may_be_merged``): lists of resources, each in the order
    the files have.  ``None`` unless the statistics tell every small file
    exactly (``kinds_for_merging``), and for fewer than two small files.

    Each group is a table of its own to the gate and to the selection: it is
    merged when it has gathered enough files, or enough bytes, by itself.
    Counted together, files of two kinds reached the count twice as fast as
    each of them could be merged, every merge left one small file of each
    kind, and those were read and written again by the next: rows were
    rewritten several times as often as in a table of one kind.
    """
    max_mem, _max_files = _resolve_limits(table_config)
    small = [resource for resource, _size in _small_files(resources, max_mem)]
    if len(small) < 2:
        return None
    by_file: Dict[str, Dict] = {}
    for resource in small:
        if resource["file"] in by_file:
            return None                              # listed twice: as before
        by_file[resource["file"]] = resource
    kinds = kinds_for_merging(stored_stats_df, list(by_file), footers=footers)
    if kinds is None:
        return None
    return [[by_file[file] for file in group] for group in groups_that_may_be_merged(list(by_file), kinds)]


def groups_to_merge(groups: List[List[Dict]], table_config: Optional[dict]) -> List[List[Dict]]:
    """The groups of *groups* (``small_file_groups``) that have gathered
    enough to be merged: each by the gate every table is asked
    (``should_compact_small_files``), for its own files."""
    return [group for group in groups if should_compact_small_files(group, table_config)]


# =========================
# Public API: Overlap selection (with compaction triggers)
# =========================

def find_overlapping_files(  # keep name/signature for compatibility
        last_simple_table: dict,
        df: polars.DataFrame,
        overwrite_columns: List[str],
        locking: object = None,  # deprecated: kept for signature compatibility
        table_config: Optional[dict] = None,
        profiler: Optional[Profiler] = None,
        want_candidates: bool = True,
) -> Set[Tuple[str, bool, int]]:
    """
    Builds the candidate set:
      - has_overlap=True for every existing file when overwrite_columns are given
        (snapshots carry no per-file key statistics, so non-overlap can't be proven)
      - has_overlap=False for small files in the pure-compaction path (< MAX_MEMORY_CHUNK_SIZE)
    Then applies prune_not_overlapping_files_by_threshold to decide the final merge set.

    Limits are resolved per-table (table_config) with fallback to global default.

    ``want_candidates=False`` is for a write without overwrite columns, which
    has no use for the set: an append matches no key.  The step's counters and
    timings are then recorded as they always were and an empty set is returned,
    without the set being built.  With overwrite columns the argument changes
    nothing.

    NOTE:
      - No per-file locking here (consistent with new locking model).
      - Return: set of tuples (file_path, has_overlap: bool, file_size)
    """
    p = profiler or get_null_profiler()
    resources = last_simple_table.get("resources", {}) or {}
    overlapping_files: Set[Tuple[str, bool, int]] = set()
    p.add("resources_total", len(resources))

    if not overwrite_columns and not want_candidates:
        if _record_append_overlap_counters(resources, table_config, p):
            return overlapping_files
        # A file listed twice: counted below, the way the set counts it.

    if overwrite_columns:
        # Snapshots carry no per-file key statistics, so a file cannot be proven
        # free of the incoming keys.  Every existing file is therefore a
        # delete/overwrite candidate and must be scanned for matching rowids.
        t0 = time.perf_counter()
        for resource in resources:
            file = resource["file"]
            file_size = int(resource.get("file_size") or 0)
            overlapping_files.add((file, True, file_size))
        p.mark("overlap.scan_resources", t0)

    else:
        # No overwrite columns → pure compaction path for small files.
        # The limit is the same for every file, so it is resolved once: it was
        # resolved again for each of them, which was most of what this step
        # cost a table of thousands of files.  Resolved at the first file, not
        # before the loop, so that what a malformed resource or a malformed
        # table configuration raises, and in which order, is as it was.
        _max_mem = None
        for resource in resources:
            file = resource["file"]
            file_size = int(resource.get("file_size") or 0)
            if _max_mem is None:
                _max_mem, _ = _resolve_limits(table_config)
            if file_size < _max_mem:
                overlapping_files.add((file, False, file_size))

    # Apply pruning logic to trigger compaction when many/large small files accumulate
    with p.span("overlap.prune"):
        overlapping_files = prune_not_overlapping_files_by_threshold(overlapping_files, table_config=table_config)

    files_true = files_false = total_bytes = 0
    for _, has_overlap, file_size in overlapping_files:
        if has_overlap:
            files_true += 1
        else:
            files_false += 1
        total_bytes += file_size
    p.add("overlap_files_true", files_true)
    p.add("overlap_files_false", files_false)
    p.add("overlap_files_total_bytes", total_bytes)

    # Per-file locks removed intentionally; higher-level simple/table lock handles concurrency
    if not overwrite_columns and not want_candidates:
        return set()
    return overlapping_files


def _record_append_overlap_counters(resources, table_config: Optional[dict], p) -> bool:
    """Record what ``find_overlapping_files`` records for an append, without its set.

    The set of an append holds one ``(file, False, size)`` for every file
    smaller than ``max_memory_chunk_size``, and the pruning then keeps all of
    them or none.  So the counters are the number of such files and their
    bytes, and one pass over the snapshot gives both: a third of the time the
    set took for a table of 3,000 small files.

    A set would count a file listed twice once.  That is not reproduced here:
    ``False`` is returned, nothing is recorded, and the caller counts with the
    set.  Malformed resources and a malformed configuration raise what they
    raised, in the same order.
    """
    seen: Set = set()
    small_files = 0
    small_bytes = 0
    _max_mem = None
    for resource in resources:
        file = resource["file"]
        file_size = int(resource.get("file_size") or 0)
        if _max_mem is None:
            _max_mem, _ = _resolve_limits(table_config)
        if file_size < _max_mem:
            seen.add(file)
            small_files += 1
            small_bytes += file_size
    if len(seen) != small_files:
        return False

    with p.span("overlap.prune"):
        max_mem, max_files = _resolve_limits(table_config)
        kept = small_bytes > max_mem or small_files >= max_files
    if kept:
        p.add("overlap_files_false", small_files)
        p.add("overlap_files_total_bytes", small_bytes)
    return True


# =========================
# Public API: standalone compaction (no incoming data)
# =========================

def compact_resources(
        snapshot: dict,
        data_dir: str,
        compression_level: int,
        table_config: Optional[dict] = None,
        small_only: bool = True,
        dead_rowids: Optional[Set[int]] = None,
        profiler: Optional[Profiler] = None,
        footer_md_out: Optional[Dict] = None,
        must_read: bool = False,
        kinds: Optional[Dict[str, Dict[str, str]]] = None,
        placed: Optional[Dict[str, List[str]]] = None,
        include_files: Collection[str] = (),
) -> Tuple[int, int, List[Dict], Set[str]]:
    """Compact small parquet files in a snapshot's resources list.

    Reads files and rewrites them in memory-bounded chunks, **without
    needing any incoming data**. Used by ``DataWriter.compact()`` and
    ``SimpleTable.export_to()``.

    A chunk is closed, and written as one file, when the stored bytes of its
    source files reach ``max_memory_chunk_size`` or their decoded size
    reaches ``_decoded_size_cap`` (32 times ``max_memory_chunk_size``, of rows
    x columns x 8 bytes and four times the bytes of text and nested values),
    whichever comes first.

    Args:
        snapshot: the current snapshot dict (read by the caller — must
            contain a ``resources`` list of resource dicts with at least
            ``file`` and ``file_size``).  A resource that does not record its
            ``decoded_size`` is given it, where this merge has to find it out.
        data_dir: where to write the new compacted parquet files.
        compression_level: zstd compression level.
        table_config: per-table config dict (or None for global defaults);
            used by ``_resolve_limits`` to pick up
            ``max_memory_chunk_size`` and ``max_overlapping_files``.
        small_only: when True (default), only files that are still small
            (``_is_small_file``: under three quarters of
            ``max_memory_chunk_size`` on disk and under
            ``_decoded_size_threshold`` decoded) are considered for
            compaction — large files are left untouched. When False,
            every file is rewritten regardless of size.
        dead_rowids: optional set of ``__rowid__`` values to physically
            drop from the output. When provided, each source file is
            anti-joined against this set before buffering, so the written
            files contain no logically-deleted rows. Used by ``export_to``
            to bake the deletion-vector into a standalone copy. ``None``
            (default) preserves every row.
        profiler: optional :class:`Profiler`.  When supplied, the reads of
            the small candidate files and the writes of the merged chunks are
            counted into the shared ``files_read``/``bytes_read``/
            ``files_written``/``bytes_written`` counters and ``io.*`` spans, so
            the auto-compaction I/O is attributable per write (the write path
            passes the live profiler; ``None`` -> no instrumentation).
        footer_md_out: optional dict the footer of every file written here is
            put into, keyed by the file's path: the parquet ``FileMetaData``
            parsed from the very bytes that were uploaded.  The caller reads
            statistics and schema of the new files from it and does not fetch
            them back from storage (``extract_stats_rows``'s
            ``footer_md_cache``).  ``None`` -> nothing is kept.
        must_read: a candidate file that cannot be read, or is not in the
            storage, raises instead of being left out.  For a compaction a
            file left out stays in the snapshot and nothing is lost, which is
            why the default passes it over.  For a copy of the table
            (``export_to``) a file left out is rows missing from the copy.
        kinds: what the statistics say each candidate's columns are
            (``kinds_for_merging``), when they say it of every one.  The
            candidates are then taken group by group
            (``groups_that_may_be_merged``): a file that is alone in its
            group is not read (unless *must_read*), and each group is merged
            into files of the full size before the next is begun.  ``None``,
            or a candidate it does not name: nothing is known beforehand and
            the candidates are read in the order they have, as before.  It
            decides what is read and in which order, never what is merged.
        placed: optional dict that is given, for every file written here,
            the files it was written from, in their order (``new file ->
            [source files]``).  The caller hands it on to
            ``SimpleTable.update``, which lets a new file stand in the
            table's list where the first of its sources stood.

    Returns:
        A 4-tuple ``(considered, total_rows, new_resources, sunset_files)``:

          - ``considered`` — number of files that qualified for compaction
            (i.e. that would be sunset if at least one new file was written).
          - ``total_rows`` — total rows written into the new files.
          - ``new_resources`` — list of resource dicts for the freshly
            written files (matches the shape used by
            ``simple_table.update``).
          - ``sunset_files`` — set of file paths that were merged into
            the new files. The caller passes this set to
            ``simple_table.update`` so the resource list is correctly
            replaced.

    Value-preservation properties enforced here:

      - Each source file is read **exactly once** via
        ``_read_parquet_safe`` (which returns ``None`` for races where
        another writer already sunset the file).
      - The merge stacks rows and changes none: no deduplication, no row
        drops, and no cast.  Files are merged only with files that agree
        with them about the type of every column they share
        (``_MergeChunk``); files that do not agree are merged each with
        their like, into a file of their own, and a file that has no like
        among the candidates stays in the table as it is (it is not in
        ``sunset_files``).  A merge used to turn such a column into one type
        by rules of its own, and values with it: a DECIMAL 1.99 into 2
        beside whole numbers, a whole number into a date, timestamps of two
        units into text.
      - Tombstone-driven row removal is a **separate** pre-step performed
        by ``compact_tombstones`` in the caller (so this function only sees
        the post-tombstone survivors when ``DataWriter.compact()`` invokes
        it).
      - All columns from every source file are preserved: a column that a
        file of the chunk does not have is ``null`` for its rows, never
        silently dropped.
      - Source files are added to ``sunset_files`` **only after** the file
        holding their rows has been written. If a read fails
        (``_read_parquet_safe`` returns ``None``), the file is left in the
        snapshot — the next compaction retries it.
    """
    p = profiler or get_null_profiler()
    resources = snapshot.get("resources") or []
    if not resources:
        return 0, 0, [], set()

    max_mem, _max_files = _resolve_limits(table_config)

    # Classify candidates. Per ``small_only``, a file is a compaction
    # candidate while ``_small_files`` yields it — the same test
    # ``should_compact_small_files`` gates on, so the gate and the candidate
    # set can never disagree (a gate that opens on files this loop then skips
    # would spin, re-firing every write with nothing to do).
    # When ``small_only=False`` every file is a candidate.
    decoded_cap = _decoded_size_cap(max_mem)
    candidates: List[Tuple[str, int]]
    if small_only:
        candidates = [
            (resource["file"], size) for resource, size in _small_files(resources, max_mem)
        ]
    else:
        candidates = [
            (resource["file"], int(resource.get("file_size") or 0))
            for resource in resources if resource.get("file")
        ]
    only_for_names = set(include_files).difference(file for file, _ in candidates) if include_files else set()
    if only_for_names:
        candidates.extend((resource["file"], int(resource.get("file_size") or 0))
                          for resource in resources if resource.get("file") in only_for_names)

    if not candidates:
        return 0, 0, [], set()

    new_resources: List[Dict] = []
    sunset_files: Set[str] = set()
    total_rows = 0
    # The frames read and not yet written, as chunks.  A chunk is what one
    # new file is written from, and the files of a chunk agree about the type
    # of every column two of them have (``_MergeChunk``): a file that agrees
    # with no open chunk opens one of its own.  For nearly every table that
    # is one chunk at a time, as it always was.
    #
    # The frames of a chunk are merged ONCE, when it is written: folding them
    # pairwise as they arrived re-projected and re-copied the whole
    # accumulated buffer on every file, which is O(F x rows) of pure copying
    # (O(F^2) for similar-sized files) and fires precisely when there are
    # many small files to merge.
    #
    # A chunk is written when the stored bytes of its files or the estimated
    # decoded size of its frames (the second flush bound, see
    # ``_COMPACTION_DECODED_RATIO``; taken from the frames as read, after any
    # dead rows are dropped, so it is what is resident) reach the bound.  The
    # same bounds hold for all open chunks together, so that no more is
    # resident with several of them than with one.  What is closed then is
    # the largest chunk that holds several files, which is a merge done; and
    # while every open chunk is one file, the one opened last, which is then
    # left as the file it is.  The older ones go on waiting for a file of
    # their like: closed oldest first, files of several kinds that come in
    # turn would each be let go just before its like arrived, and none of
    # them would ever be merged.  (A file that is let go is merged by a later
    # pass, with the files of its kind that are still small then.)
    open_chunks: List[_MergeChunk] = []
    # Whether two of the files read did not agree about a column's type.
    disagreed = False
    # Stored bytes of files that held no row: counted, as they were, into the
    # chunk that is open, or the next one.
    stored_ahead = 0

    # Normalise the deletion-vector to a one-column frame ONCE, outside the
    # loop.  It used to be a Python set that was re-listed per file
    # (``is_in(list(dead_rowids))``), which is O(vector) of Python object
    # churn on EVERY file — O(vector x files) overall — for something an
    # anti-join does natively.
    dead_ids_df: Optional[polars.DataFrame] = None
    if dead_rowids is not None:
        if isinstance(dead_rowids, polars.DataFrame):
            dead_ids_df = dead_rowids.select(
                polars.col(ROWID_COL).cast(polars.Int64)).unique()
        elif isinstance(dead_rowids, polars.Series):
            dead_ids_df = dead_rowids.cast(polars.Int64).unique().to_frame(ROWID_COL)
        elif dead_rowids:
            dead_ids_df = polars.DataFrame(
                {ROWID_COL: polars.Series(list(dead_rowids), dtype=polars.Int64)}
            ).unique()
        if dead_ids_df is not None and dead_ids_df.height == 0:
            dead_ids_df = None

    def _write(chunk: "_MergeChunk") -> None:
        """Write *chunk* as one file and take its source files out of the
        table; or leave them, when that would change nothing or cannot be
        done."""
        nonlocal total_rows
        if (len(chunk.files) == 1 and not chunk.changed and not must_read
                and (small_only or disagreed or chunk.files[0] in only_for_names)):
            # A small-file merge of one unchanged file cannot reduce the file
            # count.  Do not rewrite it merely because it is the only candidate.
            # Full re-encode (small_only=False), export (must_read=True), and a
            # frame changed by deleted rows or legacy names still write.
            p.add("compact_files_left_alone", 1)
            return
        try:
            chunk_df = chunk.merged()
        except polars.exceptions.PolarsError as e:
            # Frames that agree about every type are stacked without a cast,
            # so this is not expected for any.  If the engine refuses all the
            # same, the files stay in the table as they are: a merge is not
            # worth a write that fails, or a value that is changed.
            if must_read:
                raise
            logging.warning(
                f"[compact] {len(chunk.files)} file(s) could not be merged and are left as they are: {e}")
            p.add("compact_files_left_alone", len(chunk.files))
            return
        total_rows += chunk_df.shape[0]
        # No overwrite columns for plain compaction — we don't need to
        # pin a specific key for the resulting file.
        written_before = len(new_resources)
        write_parquet_and_collect_resources(
            write_df=chunk_df,
            overwrite_columns=[],
            data_dir=data_dir,
            new_resources=new_resources,
            compression_level=compression_level,
            profiler=p,
            footer_md_out=footer_md_out,
        )
        if placed is not None:
            for resource in new_resources[written_before:]:
                placed[resource.get("file")] = list(chunk.files)
        # Source files are taken out of the table only once their rows are in
        # a file that was written.
        sunset_files.update(chunk.files)

    p.add("compact_small_candidates", len(candidates))
    # Group by group where the statistics tell every candidate's columns
    # (see "Which small files have another to be merged with").
    group_of: Dict[str, int] = {}
    alone: Set[str] = set()
    if kinds is not None and len(candidates) > 1 and all(file in kinds for file, _size in candidates):
        try:
            groups = groups_that_may_be_merged([file for file, _size in candidates], kinds)
        except _KEY_VALUES_FAILURES as e:
            logging.debug(f"[compact] the candidates were not grouped beforehand: {e}")
            groups = []
        if len(groups) > 1:
            disagreed = True
            p.add("compact_groups", len(groups))
            for number, group in enumerate(groups):
                for file in group:
                    group_of[file] = number
                if len(group) == 1 and not must_read and group[0] not in include_files:
                    alone.add(group[0])
            sizes = dict(candidates)
            candidates = [(file, sizes[file]) for group in groups for file in group]
    in_group: Optional[int] = None

    # The files whose decoded size is not recorded (an older release wrote
    # them) and may be more than their rows and columns say.  None for a copy
    # of the table or a full rewrite: every file is read for those.
    unmeasured: Dict[str, Dict] = {
        resource["file"]: resource for resource in resources
        if resource.get("file") and type(resource.get("decoded_size")) is not int
    } if small_only and not must_read else {}

    for file_path, file_size in candidates:
        if group_of:
            if group_of[file_path] != in_group:
                # The group before this one is done: what is left of it is
                # written, so that this one fills files of its own.
                for chunk in open_chunks:
                    _write(chunk)
                open_chunks = []
                in_group = group_of[file_path]
            if file_path in alone:
                # No other candidate may be merged with it: not read.
                p.add("compact_files_left_alone", 1)
                p.add("compact_files_not_read", 1)
                continue
        if file_path in unmeasured and file_path not in only_for_names:
            threshold = _decoded_size_threshold(max_mem)
            _measure(unmeasured[file_path], kinds, threshold, p)
            if _resource_decoded_estimate(unmeasured[file_path]) >= threshold:
                # Not a small file, now that it is known: not read.
                p.add("compact_files_left_alone", 1)
                p.add("compact_files_not_read", 1)
                continue
        existing_df = _read_parquet_safe(
            file_path, profiler=p, file_size=file_size, must_exist=must_read)
        if existing_df is None:
            # Race: another writer already sunset this file. Skip and
            # leave it out of sunset_files — the snapshot still
            # references it; the next compaction will retry.
            continue

        # A legacy system-name variant is a user column. Its identity can
        # depend on an overlapping spelling in any file of the snapshot,
        # including one outside this compaction. Leave these layouts in place.
        if not must_read and _legacy_system_spellings(existing_df.columns):
            p.add("compact_files_left_alone", 1)
            continue

        # Physically drop logically-deleted rows when a deletion-vector
        # is supplied (export bakes the vector into the copy).
        rows_read = existing_df.height
        if dead_ids_df is not None and ROWID_COL in existing_df.columns:
            existing_df = existing_df.join(dead_ids_df, on=ROWID_COL, how="anti")

        if existing_df.height == 0:
            # A file without a row is not buffered and is taken out of the
            # table, as it always was: it contributes neither rows nor
            # columns to what is written.
            sunset_files.add(file_path)
            if open_chunks:
                open_chunks[-1].stored += int(file_size or 0)
            else:
                stored_ahead += int(file_size or 0)
                if stored_ahead >= max_mem:
                    # The bound is reached with nothing buffered: there is
                    # nothing to write, and the count starts again, as it did.
                    stored_ahead = 0
            chunk = open_chunks[-1] if open_chunks else None
        else:
            named = _normalise_legacy_columns(existing_df)
            chunk = next((c for c in open_chunks if c.takes(named)), None)
            if chunk is None:
                if open_chunks:
                    disagreed = True
                    p.add("compact_type_disagreements", 1)
                chunk = _MergeChunk()
                chunk.stored, stored_ahead = stored_ahead, 0
                open_chunks.append(chunk)
            chunk.add(file_path, named, int(file_size or 0),
                      changed=existing_df.height != rows_read or named is not existing_df)

        # Flush when the buffered chunk reaches the per-table cap, in stored
        # bytes or in decoded bytes (``_merge_weight``), whichever comes
        # first.  A chunk closed on the second holds at least ``decoded_cap``,
        # and the file written from it has every one of its rows and values
        # and no fewer columns than any source, so ``_is_small_file`` counts
        # it as big enough: it is not merged again.
        if chunk is not None and (chunk.stored >= max_mem or chunk.decoded >= decoded_cap):
            open_chunks.remove(chunk)
            _write(chunk)
        while len(open_chunks) > 1 and (
                sum(c.stored for c in open_chunks) >= max_mem
                or sum(c.decoded for c in open_chunks) >= decoded_cap):
            of_several = [c for c in open_chunks if len(c.files) > 1]
            closed = (max(of_several, key=lambda c: (c.decoded, c.stored))
                      if of_several else open_chunks[-1])
            open_chunks.remove(closed)
            _write(closed)

    # Final flush — whatever remains in the buffer is written out.
    for chunk in open_chunks:
        _write(chunk)

    # The frames are done with: drop this function's own references before
    # asking for their memory to be returned.
    open_chunks = []
    chunk = None
    existing_df = None
    if sunset_files:
        with p.span("compact.release_memory"):
            _release_merge_memory()

    return len(sunset_files), total_rows, new_resources, sunset_files


def _column_name_for_merge(name: str) -> str:
    folded = fold_column_name(name)
    # Keep the writer's exact system column separate from the legacy user column.
    return folded.upper() if folded in SYSTEM_COLUMNS and name != folded else folded


def _legacy_system_spellings(names) -> list[str]:
    return [name for name in names if (folded := fold_column_name(name)) in SYSTEM_COLUMNS and name != folded]


class _MergeChunk:
    """The frames of the files one new file is written from.

    A merge stacks the rows of several files.  It must not change one of
    them, and it did: where the files did not agree about a column's type,
    the column was turned into a type "wide enough" for all, by rules of the
    merge's own.  A DECIMAL 1.99 merged with a BIGINT file became 2; a whole
    number merged with a DATE file became a day in 1970; timestamps of two
    units, decimals of two precisions and structs with different fields
    became text; the largest unsigned number became NULL beside a signed
    one; and a binary column beside a text one made the merge raise, and
    with it every write to the table from then on.  A reader of the files
    gives such a column a type too, by the engine's rules, which are others:
    so the table also read differently after a merge than before it.

    So the files of a chunk agree: every column that two of them have is of
    the same type in both.  A column only some of them have is NULL for the
    rows of the others, and a column without a value in one file (every value
    NULL, whatever type it was written with) takes the type it has in
    another; neither changes a value.  (Not where a read makes one type of the
    two though one has no value, ``_family_to_a_read``: that type would be
    another after the merge.)  Files that do not agree are merged each with
    their like, and a file that has no like is left as it is.

    A column is the one a read takes it for: ``v`` in one file and ``V`` in
    another are one column (``fold_column_name``), stacked under the
    spelling the chunk met first.  Stacked by their exact names they became
    two columns of one file, which a read shows as ``v`` and ``V_1``: the
    rows of the second file then had no ``v`` any more, and a query that
    asked for it was given NULL where it was given the value before the
    merge.  A file that itself has two columns a read takes for one (``ID``
    and ``id``; a read shows them as ``ID`` and ``id_1``) is merged with no
    other file, since no stacking by name keeps both where a read finds
    them.
    """

    __slots__ = ("frames", "files", "schema", "stored", "decoded", "changed", "names", "alone", "empty")

    def __init__(self) -> None:
        self.frames: List[polars.DataFrame] = []
        self.files: List[str] = []
        # column -> type, in the order the columns are first met
        self.schema: Dict[str, polars.DataType] = {}
        self.stored = 0
        self.decoded = 0
        # whether rows were taken out of one of the frames after it was read
        self.changed = False
        # the spelling a column has here, by the name a read compares
        self.names: Dict[str, str] = {}
        # holds a file with two columns that are one name to a read
        self.alone = False
        # the columns no frame here has a value in
        self.empty: Set[str] = set()

    def takes(self, frame: polars.DataFrame) -> bool:
        """Whether *frame* agrees with the frames here about every column
        they share."""
        if self.alone or (self.frames and _legacy_system_spellings(frame.columns)):
            return False
        schema = self.schema
        names = self.names
        met = set()
        for name, dtype in frame.schema.items():
            folded = _column_name_for_merge(name)
            if folded in met:
                return not self.frames       # two columns of one name: with no other file
            met.add(folded)
            spelled = names.get(folded)
            if spelled is None:
                continue
            have = schema[spelled]
            if (have == dtype or _is_untyped(have) or _is_untyped(dtype)
                    or (spelled in self.empty or _has_no_value(frame, name))
                    and _family_to_a_read(have) != _family_to_a_read(dtype)):
                continue
            return False
        return True

    def add(self, file_path: str, frame: polars.DataFrame, stored: int, changed: bool = False) -> None:
        if (_legacy_system_spellings(frame.columns)
                or len({_column_name_for_merge(name) for name in frame.columns}) != frame.width):
            # Two of its columns are one name to a read: kept as it is.
            self.alone = True
            for name, dtype in frame.schema.items():
                self.schema.setdefault(name, dtype)
        else:
            respelled: Dict[str, str] = {}
            for name, dtype in frame.schema.items():
                folded = _column_name_for_merge(name)
                spelled = self.names.get(folded)
                has_no_value = _has_no_value(frame, name)
                if spelled is None:
                    self.names[folded] = name
                    self.schema[name] = dtype           # a key that is there keeps its place
                    if has_no_value:
                        self.empty.add(name)
                    continue
                if spelled != name:
                    respelled[name] = spelled
                if _is_untyped(self.schema[spelled]) and not _is_untyped(dtype) or (
                        spelled in self.empty and not has_no_value):
                    self.schema[spelled] = dtype
                if not has_no_value:
                    self.empty.discard(spelled)
            if respelled:
                frame = frame.rename(respelled)
        self.frames.append(frame)
        self.files.append(file_path)
        self.stored += stored
        self.decoded += _merge_weight(
            _estimated_decoded_bytes(frame.height, frame.width), _decoded_size(frame))
        self.changed = self.changed or changed

    def merged(self) -> polars.DataFrame:
        """The rows of the frames, one after another, under the columns of
        all of them.  One frame is returned as it is."""
        if len(self.frames) == 1:
            return self.frames[0]
        names = list(self.schema)
        dtypes = list(self.schema.values())
        aligned = [
            frame if frame.columns == names and frame.dtypes == dtypes
            # A column of another type has no value here: it is given anew.
            else _align_to_schema(frame.with_columns([
                polars.lit(None, dtype=self.schema[name]).alias(name)
                for name, dtype in frame.schema.items() if dtype != self.schema[name]]), self.schema)
            for frame in self.frames
        ]
        # ``vertical``, not ``vertical_relaxed``: the frames have the same
        # columns of the same types now, and a concat that would widen one
        # must fail instead.
        return polars.concat(aligned, how="vertical")


def _has_no_value(frame: polars.DataFrame, name: str) -> bool:
    return frame.get_column(name).null_count() == frame.height


def _family_to_a_read(dtype):
    """The types a read makes one type of, whether or not a file has a value in
    the column: BIGINT of INTEGER and BIGINT, one STRUCT of the fields of two.
    Of types of two families the one without a value does not count
    (``_types_read_file_by_file``)."""
    if dtype.is_integer() or dtype.is_decimal() or dtype == polars.Duration:
        return "number"
    if dtype.is_float():
        return "float"
    if dtype == polars.Date:
        return "instant"
    if dtype == polars.Datetime:
        return "zoned" if dtype.time_zone else "nanoseconds" if dtype.time_unit == "ns" else "instant"
    if dtype in (polars.String, polars.Binary, polars.Categorical, polars.Enum):
        return "text"
    return dtype.base_type()


def _is_untyped(dtype) -> bool:
    """A column of no type: every value NULL, and none ever given a type."""
    return dtype == polars.Null


def _release_merge_memory() -> None:
    """Return to the operating system the memory a finished merge decoded into.

    The files a merge reads are decoded into Arrow's memory pool, which keeps
    what is freed for its own reuse and returns nothing by itself.  Nothing in
    a write allocates on that scale again until the next merge, so a writer
    process stayed as large as its largest merge so far: 350 MB of freed
    buffers after a merge of 2,000,000 rows, measured, all of it returned by
    this call in 50 ms (it costs in proportion to what it returns, a few
    milliseconds for a merge of small files).

    Best effort: memory another thread still uses is not touched, a pool that
    cannot do it does nothing, and a failure is ignored.
    """
    try:
        pa.default_memory_pool().release_unused()
    except Exception as e:
        logging.debug(f"[compact] merge memory not returned to the system: {e}")


# =========================
# Write helpers
# =========================

def write_parquet_and_collect_resources(
        write_df, overwrite_columns, data_dir, new_resources, compression_level=10,
        profiler: Optional[Profiler] = None,
        footer_md_out: Optional[Dict] = None,
        key_columns: Optional[List[str]] = None,
):
    """Write a DataFrame as a single Parquet file and append a resource dict.

    *key_columns* (optional) names the columns the rows were matched on.  When
    the file is small their distinct values are remembered by this process, so
    that a later write whose keys the file does not hold need not read it
    (``remember_file_key_values``).  It changes nothing about the file.

    Sharding strategy:
      - If ``__timestamp__`` is present, the file is written into a Hive-style
        subdirectory ``data_dir/year=YYYY/month=MM/day=DD/`` whose date is the
        CURRENT write time — a single bucket for the whole frame, NOT a per-row
        split.  The folder only bounds how many files accumulate per directory;
        it is never read back as data.
      - If ``__timestamp__`` is absent (table has no dedup-on-read), the frame
        is written to the flat ``data_dir/`` as before.

    The folder is sharding metadata only: its date is derived from the path, the
    partition keys are NOT stored as columns inside the Parquet file, and the
    read side passes ``partitioning=None`` so they are never inferred either —
    the resource ``file`` path is the only thing the read side needs.  Crucially
    the bucket is NOT derived from each row's ``__timestamp__``: a compaction
    chunk whose rows span many days is still written as one file (it would
    otherwise be shredded into one tiny file per day, defeating compaction).
    ``__timestamp__`` itself stays in the body untouched.
    """
    if write_df.height == 0:
        return

    # --- Sharded write path: one current-time bucket, one file ----------
    # When ``__timestamp__`` is present the file is placed under a Hive-style
    # ``year=YYYY/month=MM/day=DD/`` folder.  That folder is PURELY a sharding
    # device to bound how many files pile up in a single directory — it is NOT
    # semantic: the read side passes ``partitioning=None`` (local_storage.py) and
    # locates every file by its resource path, never by the folder.  The bucket
    # is therefore derived from the CURRENT write time, NOT from each row's
    # ``__timestamp__``.
    #
    # Deriving it per-row (the old behaviour) shredded a memory-bounded compaction
    # chunk back into one tiny file per distinct row-day: merging small files whose
    # rows span N days emitted N small files instead of one ~16 MB file, so
    # compaction could never actually consolidate and the small-file gate stayed
    # permanently tripped.  Writing the whole chunk into a single current-time
    # bucket keeps it one ~chunk-sized file regardless of how many days its rows
    # span.  ``__timestamp__`` is untouched in the body — it stays the dedup
    # ORDER BY key and is hidden from query output by the read view's EXCLUDE
    # projection; only the *external folder* stops tracking it.
    if "__timestamp__" in write_df.columns:
        now = datetime.now(timezone.utc)
        partition_dir = os.path.join(
            data_dir,
            f"year={now.year}",
            f"month={now.month:02d}",
            f"day={now.day:02d}",
        )
        _write_single_parquet_file(
            write_df, overwrite_columns, partition_dir, new_resources, compression_level,
            profiler=profiler, footer_md_out=footer_md_out, key_columns=key_columns,
        )
    else:
        # --- Flat write path (no __timestamp__) — backward compatible ---
        _write_single_parquet_file(write_df, overwrite_columns, data_dir, new_resources, compression_level, profiler=profiler, footer_md_out=footer_md_out, key_columns=key_columns)


def _rows_already_in_order(write_df: polars.DataFrame, sort_cols: List[str]) -> bool:
    """True when sorting *write_df* by *sort_cols* would leave every row in place.

    Files written one after another carry ascending ``__timestamp__`` values,
    so a merge that reads them in snapshot order concatenates rows that are in
    order already.  Sorting them anyway moves nothing and is not free: polars
    first makes the frame contiguous and then gathers it, two more copies of
    the decoded rows (measured: a merge held 3.7 times its decoded input with
    the sort and 1.7 times without) and a tenth to a quarter of the merge's
    time.  ``is_sorted`` reads the one column and copies nothing.

    Answered only for the case every writer in this module is in, a sort by
    ``__timestamp__`` alone; any other sort is performed as before.  ``False``
    is always safe: it means "sort".
    """
    if sort_cols != ["__timestamp__"]:
        return False
    try:
        return bool(write_df.get_column("__timestamp__").is_sorted())
    except Exception:
        return False


SAFE_FLOAT_STATISTICS = "nan_safe_v2"
VERIFIED_FLOAT_KEY_COLUMNS = "verified_float_key_columns"


def parquet_statistics_are_safe(frame: polars.DataFrame) -> bool:
    """Whether Polars can compute sound Parquet bounds for this frame."""
    floats = (getattr(polars, "Float16", None), polars.Float32, polars.Float64)
    for name, dtype in frame.schema.items():
        if dtype in floats:
            if frame.get_column(name).is_nan().any():
                return False
        elif any(kind in floats for kind in iter_polars_types(dtype)):
            for column in polars_arrow_chunks(frame.get_column(name)):
                for values in iter_arrow_arrays(column):
                    if pa.types.is_float16(values.type):
                        values = values.cast(pa.float32())
                    if pa.types.is_floating(values.type) and pc.any(pc.is_nan(values)).as_py():
                        return False
    return True


def _parquet_leaf_statistics(path, array):
    """Yield each physical path, whether it has safe bounds, and its Arrow type."""
    dtype = array.type
    if pa.types.is_struct(dtype):
        for field, child in zip(dtype, array.flatten()):
            yield from _parquet_leaf_statistics(f"{path}.{field.name}", child)
    elif pa.types.is_list(dtype) or pa.types.is_large_list(dtype) or pa.types.is_fixed_size_list(dtype):
        yield from _parquet_leaf_statistics(f"{path}.list.element", pc.list_flatten(array))
    elif pa.types.is_floating(dtype):
        values = array.cast(pa.float32()) if pa.types.is_float16(dtype) else array
        yield path, not bool(pc.any(pc.is_nan(values)).as_py()), dtype
    else:
        yield path, True, dtype


class NotAParquetFile(RuntimeError):
    """What an encoder made is not one whole Parquet file of the frame's rows."""


def _footer_of_a_whole_file(buffer: io.BytesIO, rows: int):
    """The footer of the Parquet file in *buffer*, which has to be one file
    from its first byte to its last and to hold *rows* rows.

    Asked of every file before it is stored.  The footer alone does not say
    it: a file with other bytes before it has a footer that parses, with the
    right count of rows, and pages that nobody finds.  ``None`` for a whole
    file whose footer Arrow does not take (128-bit whole numbers); polars
    counts its rows.
    """
    with buffer.getbuffer() as data:
        whole = len(data) >= 12 and data[:4] == b"PAR1" and data[-4:] == b"PAR1"
    if whole:
        buffer.seek(0)
        try:
            footer = pq.read_metadata(buffer)
            held = footer.num_rows
        except pa.ArrowException:
            buffer.seek(0)
            footer, held = None, polars.scan_parquet(buffer).select(polars.len()).collect().item()
        if held == rows:
            return footer
    raise NotAParquetFile("The Parquet encoder did not make one whole file of the rows; nothing was stored.")


def write_parquet_with_safe_statistics(frame, destination, compression_level, *, statistics_safe):
    """Keep useful footer bounds without certifying unsafe floating statistics.

    *destination* is an empty ``BytesIO`` or a local path.  Returns the footer
    of the file, checked (``_footer_of_a_whole_file``).
    """
    if not isinstance(destination, io.BytesIO):
        buffer = io.BytesIO()
        footer = write_parquet_with_safe_statistics(
            frame, buffer, compression_level, statistics_safe=statistics_safe)
        with open(destination, "wb") as file:
            file.write(buffer.getbuffer())
        return footer
    options = {
        "compression": "zstd", "compression_level": int(compression_level),
        "row_group_size": _PARQUET_ROW_GROUP_SIZE,
    }
    if not statistics_safe:
        try:
            table = frame_as_arrow(frame)
            bounded, unbounded = set(), set()
            dictionaries = set()
            for index, (name, column) in enumerate(zip(table.column_names, table.columns)):
                dictionary_column = False
                for chunk in column.chunks:
                    for path, is_safe, dtype in _parquet_leaf_statistics(name, chunk):
                        (bounded if is_safe else unbounded).add(path)
                        is_dictionary = pa.types.is_dictionary(dtype)
                        dictionary_column |= is_dictionary
                        if is_dictionary or pa.types.is_string(dtype) or pa.types.is_large_string(dtype):
                            dictionaries.add(path)
                if dictionary_column and column.num_chunks > 1:
                    selection = table.select([index]).unify_dictionaries().combine_chunks()
                    table = table.set_column(index, table.schema.field(index), selection.column(0))
            # A literal dotted name can have the same Parquet path as a
            # nested leaf. Both must be safe before we enable their bounds.
            # Into a buffer of its own.  A writer that gave up writes its
            # footer once more when it is freed, which is after the handler
            # below: in a buffer the next encoder had taken over, that put
            # bytes in front of its file and moved every page of it.
            attempt = io.BytesIO()
            pq.write_table(table, attempt, write_statistics=sorted(bounded - unbounded),
                           use_dictionary=sorted(dictionaries), **options)
            footer = _footer_of_a_whole_file(attempt, frame.height)
            destination.write(attempt.getbuffer())
            return footer
        except (pa.ArrowException, polars.exceptions.PolarsError, NotAParquetFile):
            pass            # Some frames, such as a null fixed-size list, need Polars.
    frame.write_parquet(destination, statistics=statistics_safe, **options)
    return _footer_of_a_whole_file(destination, frame.height)


def _write_single_parquet_file(
        write_df, overwrite_columns, target_dir, new_resources, compression_level=10,
        profiler: Optional[Profiler] = None,
        footer_md_out: Optional[Dict] = None,
        key_columns: Optional[List[str]] = None,
):
    """Write a single Parquet file into *target_dir* and append a resource entry.

    Preserve row-group bounds when the encoder can compute them safely.
    """
    p = profiler or get_null_profiler()
    rows = write_df.shape[0]
    columns = write_df.shape[1]

    # Ensure the target directory exists.  makedirs is idempotent on local
    # storage and a no-op on object storage; calling it directly avoids a
    # pointless prefix HEAD (which always 404s) on object stores.
    with p.span("write.ensure_dir"):
        try:
            _get_storage().makedirs(target_dir)
        except Exception:
            pass

    new_parquet_file = generate_filename("data", "parquet")
    new_parquet_path = os.path.join(target_dir, new_parquet_file)
    note_file_made(new_parquet_path)

    # Sort before writing so each row group covers a tight min/max range.
    # DuckDB uses these zonemaps to skip entire row groups during filtered scans.
    sort_cols = (
        (["__timestamp__"] if "__timestamp__" in write_df.columns else [])
        + [c for c in (overwrite_columns or []) if c in write_df.columns and c != "__timestamp__"]
    )
    if sort_cols and write_df.height > 0 and not _rows_already_in_order(write_df, sort_cols):
        with p.span("write.sort"):
            write_df = write_df.sort(_literal_columns(sort_cols))

    # Write to the active storage backend.
    #
    # Ordinary files use Polars' fast native encoder. When the frame contains
    # NaN, the selective Arrow encoder preserves bounds on the columns for
    # which they are sound.
    #
    # The min/max land in the parquet ``min_value``/``max_value`` fields.
    # DuckDB's reader prunes on those - verified empirically, ~8x on a narrow
    # predicate over a 163-row-group file - even though its
    # ``parquet_metadata()`` view only surfaces the deprecated ``min``/``max``
    # columns and reports NULL for them.  Do not "fix" that NULL by reverting
    # this; check pruning, not the metadata view.
    # Polars can omit the bounds of a page containing NaN, then use bounds
    # from the other pages for the entire row group (including finite rows).
    statistics = parquet_statistics_are_safe(write_df)
    bounds_certified = False
    try:
        with p.span("write.parquet_encode"):
            buf = io.BytesIO()
            footer = write_parquet_with_safe_statistics(write_df, buf, compression_level, statistics_safe=statistics)
            data = buf.getvalue()

        if hasattr(_get_storage(), "write_bytes"):
            with p.span("write.upload_bytes"):
                _get_storage().write_bytes(new_parquet_path, data)
            bounds_certified = True
            # The uploaded bytes ARE ``data`` here, so its footer is kept for
            # stats reuse (no decode, no network round-trip).
            # The storage fallback may re-encode the frame, so only retain
            # metadata for the exact bytes that were uploaded.
            if footer_md_out is not None and footer is not None:
                footer_md_out[new_parquet_path] = footer
        elif hasattr(_get_storage(), "write_parquet"):
            with p.span("write.upload_parquet"):
                # This backend controls its own encoding and statistics.
                with p.span("write.to_arrow"):
                    arrow_tbl: pa.Table = write_df.to_arrow()
                _get_storage().write_parquet(arrow_tbl, new_parquet_path)
        else:
            with p.span("write.local_fallback"):
                write_parquet_with_safe_statistics(
                    write_df, new_parquet_path, compression_level, statistics_safe=statistics,
                )
            bounds_certified = True
    except Exception:
        # Fall back to polars' own encoder (it accepts dtype shapes pyarrow's
        # writer can reject) but keep the destination on the ACTIVE storage
        # backend.  ``new_parquet_path`` is a storage KEY, not a local path:
        # writing it to the local filesystem would drop the object outside the
        # configured store while the snapshot still records the key as written,
        # and the size lookup below would then mask it (storage.size() fails,
        # os.path.getsize() succeeds on the stray local file).
        _storage_be = _get_storage()
        with p.span("write.local_fallback"):
            if hasattr(_storage_be, "write_bytes"):
                _buf = io.BytesIO()
                write_parquet_with_safe_statistics(write_df, _buf, compression_level, statistics_safe=statistics)
                data = _buf.getvalue()
                _storage_be.write_bytes(new_parquet_path, data)
            else:
                write_parquet_with_safe_statistics(
                    write_df, new_parquet_path, compression_level, statistics_safe=statistics,
                )

        bounds_certified = True

    # Determine file size
    try:
        with p.span("write.size_lookup"):
            file_size = _get_storage().size(new_parquet_path)
    except Exception:
        try:
            file_size = os.path.getsize(new_parquet_path)
        except Exception:
            try:
                file_size = len(data)  # type: ignore[name-defined]
            except Exception:
                file_size = 0

    p.add("files_written", 1)
    p.add("rows_written", int(rows))
    p.add("bytes_written", int(file_size))

    resource = {"file": new_parquet_path, "file_size": int(file_size), "rows": rows, "columns": columns,
                "decoded_size": _decoded_size(write_df)}
    if bounds_certified:
        resource["float_statistics"] = SAFE_FLOAT_STATISTICS
    resource[WITHOUT_ID_KEY] = (
        write_df.get_column(ROWID_COL).null_count() if ROWID_COL in write_df.columns else rows)
    new_resources.append(resource)

    # The file is written and holds exactly the rows of write_df (sorting
    # moved rows, not values), under the size the snapshot will list it with.
    if key_columns:
        remember_file_key_values(new_parquet_path, int(file_size), write_df, key_columns)


# =========================
# Newer-than filtering (idempotency / conflict resolution)
# =========================

def _drop_tombstoned(frame: polars.DataFrame, dead_rowids) -> polars.DataFrame:
    """Remove rows whose ``__rowid__`` is in the deletion vector.

    A deleted row stays physically in its file until compaction rewrites it, so
    a watermark computed over raw file contents sees values belonging to rows
    that no longer exist. That let a deleted row veto its own replacement:

        write  id=1 rev=5      -> row exists
        delete id=1            -> row gone, still in the file, now in the DV
        write  id=1 rev=3 newer_than='rev'
               -> max(rev) for id=1 read as 5 from the dead row, 3 <= 5,
                  incoming row dropped and the re-insert silently lost

    And because compaction physically removes the dead row, the same operation
    sequence produced different data depending on whether compaction happened
    to have run (AUDIT_BUGS M1) -- non-determinism driven by background
    maintenance, which is worse than a wrong answer because a replay of the
    same ingest can yield two different tables.

    A polars anti-join, matching the one the write path already uses to avoid
    re-tombstoning: building a Python set of the vector measured 846ms against
    48ms for the join on a 1M/100k case.
    """
    if dead_rowids is None or ROWID_COL not in frame.columns:
        return frame
    if isinstance(dead_rowids, polars.DataFrame):
        if dead_rowids.height == 0 or ROWID_COL not in dead_rowids.columns:
            return frame
        dead = dead_rowids.select(ROWID_COL).unique()
    else:
        if not dead_rowids:
            return frame
        dead = polars.DataFrame({ROWID_COL: list(dead_rowids)})
    if dead.schema[ROWID_COL] != frame.schema[ROWID_COL]:
        dead = dead.with_columns(polars.col(ROWID_COL).cast(frame.schema[ROWID_COL]))
    return frame.join(dead, on=ROWID_COL, how="anti")


def filter_stale_incoming_rows(
        incoming_df: polars.DataFrame,
        overlapping_files: Set[Tuple[str, bool, int]],
        overwrite_columns: List[str],
        newer_than_col: str,
        file_cache: Optional[Dict[str, polars.DataFrame]] = None,
        profiler: Optional[Profiler] = None,
        read_columns: Optional[List[str]] = None,
        dead_rowids=None,
        version_order=None,
        observe_keys=None,
        saved_version_order=None,
) -> polars.DataFrame:
    """
    Remove rows from *incoming_df* that are stale or already present in existing data.

    For each incoming row (keyed by *overwrite_columns*), we find the maximum value of
    *newer_than_col* across all overlapping existing files.  If the existing max is >=
    the incoming value, the incoming row is dropped (it is either a replay or out-of-order).

    Edge cases:
      - Key not found in existing data            → keep incoming row (new key).
      - Existing file lacks the newer_than column → keep incoming row (legacy data).
      - incoming newer_than > existing max        → keep incoming row (genuine update).
      - Row is in the deletion vector             → ignored entirely: a deleted
        row has no watermark to beat, so it cannot veto a re-insert.  Requires
        *dead_rowids*; omitting it keeps the old, unsound behaviour and exists
        only for callers with no vector to hand.

    If file_cache dict is provided, read DataFrames are stored in it keyed by file path
    so downstream processing can reuse them without re-reading from storage.

    Returns the filtered incoming DataFrame (potentially empty).
    """
    p = profiler or get_null_profiler()
    if not overwrite_columns or not newer_than_col:
        return incoming_df

    # Collect only has_overlap=True files — those are the ones sharing keys with incoming data
    overlap_true_files = [(f, sz) for f, has_overlap, sz in overlapping_files if has_overlap]
    if not overlap_true_files:
        # No overlapping files → all incoming rows are new
        return incoming_df

    # Columns we need from existing files: overwrite keys + the newer_than column
    original_keys = list(overwrite_columns)
    original_version = newer_than_col
    original_names = list(dict.fromkeys(original_keys + [original_version]))
    aliases = _comparison_aliases(incoming_df.columns, original_names)
    original_df = incoming_df
    overwrite_columns = original_keys
    needed_cols = original_names
    if aliases:
        incoming_df = incoming_df.rename(aliases)
        overwrite_columns = [aliases.get(name, name) for name in original_keys]
        needed_cols = [aliases.get(name, name) for name in original_names]
        newer_than_col = aliases.get(newer_than_col, newer_than_col)
    # The incoming keys, made when a file turns out to lack a key column.
    incoming_keys: Optional[polars.DataFrame] = None
    lacking_asked: Dict[tuple, bool] = {}

    # Read and collect relevant rows from overlapping files
    existing_parts: List[polars.DataFrame] = []
    # Every one of these files is read: the ones after the file in use are
    # read ahead of their turn (see "Candidate files, read ahead of their turn").
    with _CandidateReads(overlap_true_files, read_columns, p) as reads:
        for file_path, file_size in overlap_true_files:
            part = reads.read(file_path, file_size)
            if part is None:
                continue
            if type(part) is polars.DataFrame:
                # A key or version column the file spells in another case.
                part = _columns_bound_by_name(part, original_names, file_path)
            # A small file that had to be read is known from here on (see "the key
            # values of small files"): the matching that follows finds it in
            # file_cache and reads nothing, so this is where it is met.
            remember_file_key_values(file_path, file_size, part, original_keys)
            if observe_keys is not None:
                observe_keys(file_path, part)
            # Cache the full DataFrame for downstream reuse (avoids double-read)
            if file_cache is not None:
                file_cache[file_path] = part
            if aliases:
                part = _alias_comparison_frame(part, original_names, aliases)
            # If the file doesn't have the newer_than column, skip it (legacy data → allow overwrite)
            if newer_than_col not in part.columns:
                continue
            # Drop rows the deletion vector has removed BEFORE their watermark is
            # taken, or a deleted row blocks its own replacement (AUDIT_BUGS M1).
            # Done here, per file, rather than after the concat: __rowid__ is
            # already in *part* (read_columns includes it) but the projection below
            # drops it, and a legacy file without one is simply left unfiltered
            # instead of forcing a schema union across parts.
            with p.span("newer_than.drop_tombstoned"):
                part = _drop_tombstoned(part, dead_rowids)
            if part.height == 0:
                continue

            # A key column the file does not have is NULL in every row of it,
            # as it is to a read: an incoming row whose key is NULL there has
            # these rows to be newer than (``_with_keys_it_lacks``).
            if type(part) is polars.DataFrame and any(c not in part.columns for c in overwrite_columns):
                if incoming_keys is None:
                    incoming_keys = incoming_df.select(overwrite_columns).unique()
                part = _with_keys_it_lacks(part, incoming_keys, overwrite_columns, lacking_asked)
                if part is None:
                    continue
            # Select only the columns we need, filtering to matching keys
            available_cols = [c for c in needed_cols if c in part.columns]
            if not all(c in available_cols for c in overwrite_columns):
                continue
            existing_parts.append(part.select(available_cols))

    if not existing_parts:
        # No existing data with the newer_than column → all incoming rows proceed
        return original_df

    # The files are taken by the types their key and version columns have:
    # the rows of files that agree are put end to end, and each such group is
    # asked for itself which incoming rows it holds a version for that is not
    # older.  They used to be put end to end all together, in a type "wide
    # enough" for all (``vertical_relaxed``), and compared in it: microseconds
    # beside a file of milliseconds became milliseconds, nanoseconds beside
    # microseconds became microseconds, a whole number beside a fraction a
    # fraction.  An incoming row that was newer by less than the coarser unit
    # was then dropped as stale, with the write reporting success, and whether
    # it was depended on a file that holds none of its keys (and so on what
    # the statistics, or this process's memory, had ruled out before).
    groups: Dict[tuple, List[polars.DataFrame]] = {}
    for part in existing_parts:
        groups.setdefault(tuple(part.schema.items()), []).append(part)

    position = _unused_column_name(incoming_df.columns)
    # The greatest version of a key is held beside the incoming rows under a
    # name none of their columns has.  It was held as ``__existing_max__``
    # whatever they were called: with a version column of that very name the
    # join kept the incoming column under it, the comparison compared the
    # column with itself, and every row whose key the table holds was dropped
    # as stale (a newer row was not written, and the write said so only in
    # its counts).
    greatest = _unused_column_name(list(incoming_df.columns) + [position], "__existing_max__")
    numbered = incoming_df.select(
        [polars.col(c) for c in dict.fromkeys(overwrite_columns + [newer_than_col])]
    ).with_row_index(position)
    incoming_type = incoming_df.schema[newer_than_col]
    comparison_type = version_order or incoming_type
    invalid_version = None
    if isinstance(comparison_type, polars.Enum):
        invalid_version = _unused_column_name(
            [*incoming_df.columns, position, greatest], "__version_without_category__",
        )
    stale: List[polars.Series] = []
    # The keys of every group are matched before any version is compared: a
    # key the join refuses is what such a write is refused for, whichever
    # group is met first (the files come in no order, and a version that
    # cannot be compared in another group would otherwise be named instead,
    # by one arrangement of the same files and not by another).
    matched: List[polars.DataFrame] = []
    for parts in groups.values():
        with p.span("newer_than.concat"):
            existing = parts[0] if len(parts) == 1 else polars.concat(parts, how="vertical")
        # Get max(newer_than_col) per key group from existing data
        with p.span("newer_than.group_agg"):
            stored_type = existing.schema[newer_than_col]
            aggregates = [_greatest_version(newer_than_col, stored_type, comparison_type).alias(greatest)]
            if invalid_version is not None and stored_type != comparison_type and _is_text_version(stored_type):
                version = polars.col(newer_than_col)
                ordered = version.cast(polars.String).cast(comparison_type, strict=False)
                aggregates.append((version.is_not_null() & ordered.is_null()).any().alias(invalid_version))
            existing_max = existing.group_by(overwrite_columns).agg(aggregates)
        # Inner join: only the incoming rows this group holds the key of are
        # compared with it.  nulls_equal=True so a NULL key compares against
        # the existing NULL group's max, consistent with the null-safe delete
        # semi-join — otherwise an older NULL-keyed row would skip the stale
        # filter yet still tombstone the newer existing NULL-keyed row.
        with p.span("newer_than.join_filter"):
            # A key column that is of no type on one side is given the other's.
            typed, existing_max = _untyped_keys_typed(numbered, existing_max, overwrite_columns)
            try:
                joined = typed.join(
                    existing_max, on=overwrite_columns, how="inner", nulls_equal=True
                )
            except polars.exceptions.SchemaError as refused:
                _name_the_key_refused(refused, existing_max, numbered, overwrite_columns)
                raise
        if joined.height:
            matched.append(joined)
        for shown, keys in _read_equivalent_keys(existing_max, numbered, overwrite_columns):
            keys, shown = _untyped_keys_typed(keys, shown, overwrite_columns)
            joined = keys.join(shown, on=overwrite_columns, how="inner", nulls_equal=True)
            if joined.height:
                matched.append(joined)
    # A delete compares in the table's order, as an upsert does
    # (``data_writer._version_order``).  An incoming version that order does
    # not hold, or an Enum declaration an upsert is refused for (one that is
    # not the table's categories in their order, some of them left out), has
    # no place to be compared in: a delete is refused for it where it meets
    # a live version, with the words an upsert is refused with before it
    # gets here.  (An Enum that adds categories to the order is the order
    # this write compares in, and never gets here.)
    contradicts = False
    if (isinstance(comparison_type, polars.Enum) and isinstance(incoming_type, polars.Enum)
            and comparison_type != incoming_type):
        table_list, own_list = comparison_type.categories.to_list(), incoming_type.categories.to_list()
        own_set = set(own_list)
        contradicts = not (own_set <= set(table_list) and [c for c in table_list if c in own_set] == own_list)
    # *saved_version_order*: the table's order as it stood before this
    # write's Enum declaration added categories to it.  The longer list is
    # recorded by the commit; a write that publishes nothing makes none, and
    # must not decide by a place no record keeps (see below).  A row is
    # stale "by the place" where its comparison sets a category the saved
    # order lacks against another value: another declaration could have
    # placed that category on the other side.  It is stale "by the order"
    # where the comparison is of two values the saved order holds, of equal
    # values, or of no incoming version: no place changes that.  A row is
    # stale when one group of files holds a version not older than it, so it
    # rests on no record only where every group that makes it stale does so
    # by the place.
    saved_type = polars.Enum(saved_version_order) if saved_version_order is not None else None
    by_place: List[polars.Series] = []
    by_order: List[polars.Series] = []
    for joined in matched:
        with p.span("newer_than.join_filter"):
            if invalid_version is not None and invalid_version in joined.columns and joined.get_column(invalid_version).any():
                raise VersionNotComparable(
                    f"newer_than: a live version in column {original_version!r} is outside "
                    "the table's Enum category list. Declare its category in an Enum that keeps the "
                    "table's categories in their order, in a write that stores a row (a plain write, "
                    "or a row that is new or newer), then repeat this write."
                )
            # An incoming row is kept where the group has no version for its
            # key (every one of them NULL), or an older one.
            incoming = polars.col(newer_than_col)
            if comparison_type != incoming_type:
                ordered = incoming.cast(polars.String).cast(comparison_type, strict=False)
                if isinstance(comparison_type, polars.Enum):
                    met = polars.col(greatest).is_not_null() & incoming.is_not_null()
                    if joined.select((met & (ordered.is_null() | contradicts)).any()).item():
                        raise VersionNotComparable(
                            f"newer_than: column {original_version!r} uses an incompatible Enum category order. "
                            "Include the existing categories in their saved order when adding categories."
                            if contradicts else
                            f"newer_than: an incoming version in column {original_version!r} is outside the "
                            "table's Enum category list. Declare the new category in an Enum that preserves "
                            "the saved order."
                        )
                incoming = ordered
            newer = _is_newer(
                incoming, polars.col(greatest),
                comparison_type, joined.schema[greatest],
                column=original_version)
            kept = (polars.col(greatest).is_null() | newer).fill_null(False)
            stale.append(joined.filter(~kept).get_column(position))
            if saved_type is not None:
                version, there = polars.col(newer_than_col), polars.col(greatest)
                unplaced = (version.cast(polars.String).cast(saved_type, strict=False).is_null()
                            | there.cast(polars.String).cast(saved_type, strict=False).is_null())
                placed_by_this_write = (
                    version.is_not_null() & unplaced
                    & (version.cast(polars.String) != there.cast(polars.String))
                ).fill_null(False)
                by_place.append(joined.filter(~kept & placed_by_this_write).get_column(position))
                by_order.append(joined.filter(~kept & ~placed_by_this_write).get_column(position))

    if not stale:
        return original_df
    stale_rows = polars.concat(stale).unique()
    if stale_rows.len() == 0:
        return original_df
    if by_place and stale_rows.len() == original_df.height and polars.concat(by_place).is_in(
            polars.concat(by_order).implode()).not_().any():
        # Every row is stale, so the write publishes nothing (an upsert stores
        # no row, a delete makes no commit), and with it no record of where
        # the new category stands; and a row is stale only by that place: a
        # later declaration could place the category elsewhere, and the same
        # version over the same row would then get in.
        raise VersionNotComparable(
            f"newer_than: column {original_version!r} declares an Enum category the table's order does not "
            "hold yet, and a row of this write is stale only by where that declaration places it. The write "
            "would publish nothing, and so record no place for the category. Declare the category in a write "
            "that stores a row (a plain write, or a row that is new or newer), then repeat this one."
        )
    return (
        original_df.with_row_index(position)
        .filter(~polars.col(position).is_in(stale_rows.implode()))
        .drop(position)
    )


def _is_lexical_version(dtype) -> bool:
    return dtype == polars.String or dtype is polars.Categorical or isinstance(dtype, polars.Categorical)

def _is_text_version(dtype) -> bool:
    return isinstance(dtype, polars.Enum) or _is_lexical_version(dtype)



def _greatest_version(column: str, dtype, incoming_type) -> "polars.Expr":
    """The greatest value of the version column *column* in a group of rows,
    in the order versions are compared in (``_is_newer``).

    That order has NaN above every number, as the engine's has.  The
    aggregate's own ``max`` does not: within one chunk of rows it leaves NaN
    out, and over two chunks put end to end it returns NaN.  So for a key
    whose live versions are NaN and 1.0, an incoming 2.0 was stale when the
    two rows lay in two files and got in when they lay in one, and always
    got in with the write probe on, whose rows arrive as one chunk.  A group
    that holds a NaN has NaN for its greatest, wherever its rows lie.
    """
    value = polars.col(column)
    if dtype != incoming_type:
        if isinstance(incoming_type, polars.Enum) and _is_text_version(dtype):
            return value.cast(polars.String).cast(incoming_type, strict=False).max()
        if isinstance(dtype, polars.Enum) and _is_lexical_version(incoming_type):
            lexical = polars.Enum(sorted(dtype.categories))
            return value.cast(lexical).max().cast(polars.String)
    if isinstance(dtype, polars.Categorical) and getattr(dtype, "ordering", None) == "physical":
        return value.cast(polars.String).max()
    greatest = value.max()
    if dtype.is_float():
        return (polars.when(value.is_nan().any())
                .then(polars.lit(float("nan"), dtype=dtype)).otherwise(greatest))
    return greatest


_TIME_UNIT_ORDER = {"ms": 0, "us": 1, "ns": 2}


class VersionNotComparable(TypeError):
    """A write with ``newer_than`` met a row of the table whose version is of
    another type than the incoming one, and the two cannot be compared
    exactly.

    The write is refused and changes nothing.  Compared as the engine
    compares the two types, a newer row was dropped as stale, or an older one
    replaced a newer, with the write reporting success: a fraction beside a
    DECIMAL is compared as fractions, a DECIMAL beside one of another scale
    that does not fit a common one compares as NULL, a date beside a whole
    number as the days since 1970.  Writing the column in the type the table
    has it in is what the caller can do.
    """


_SIGNED_WHOLE = (polars.Int8, polars.Int16, polars.Int32, polars.Int64)
_UNSIGNED_WHOLE = (polars.UInt8, polars.UInt16, polars.UInt32, polars.UInt64)
#: For each whole-number type: its lowest value and one more than its
#: highest, as the powers of two they are (every one of them a DOUBLE), and
#: the decimal digits its values can have.
_WHOLE_SPAN = {
    polars.Int8: (-2.0 ** 7, 2.0 ** 7, 3), polars.Int16: (-2.0 ** 15, 2.0 ** 15, 5),
    polars.Int32: (-2.0 ** 31, 2.0 ** 31, 10), polars.Int64: (-2.0 ** 63, 2.0 ** 63, 19),
    polars.UInt8: (0.0, 2.0 ** 8, 3), polars.UInt16: (0.0, 2.0 ** 16, 5),
    polars.UInt32: (0.0, 2.0 ** 32, 10), polars.UInt64: (0.0, 2.0 ** 64, 20),
}
_DECIMAL_DIGITS = 38


def _whole_number_type(dtype):
    """*dtype* as the key of ``_WHOLE_SPAN`` when it is a whole number of at most 64 bits."""
    for known in _WHOLE_SPAN:
        if dtype == known:
            return known
    return None


def _none_where_either_is_null(a: "polars.Expr", b: "polars.Expr", answer: "polars.Expr") -> "polars.Expr":
    """*answer*, and NULL where *a* or *b* is: what a comparison of the two gives."""
    return (polars.when(a.is_null() | b.is_null())
            .then(polars.lit(None, dtype=polars.Boolean)).otherwise(answer))


def _whole_newer_than_fraction(whole: "polars.Expr", fraction: "polars.Expr", whole_type) -> "polars.Expr":
    """``whole > fraction``, exactly.

    Both as fractions, which is how the two are compared otherwise, a whole
    number past 2^53 is the nearest fraction: 2^53 + 1 is 2^53, and is then
    not newer than it.  A whole number is greater than a fraction when it is
    greater than the fraction rounded down, and that is a whole number of
    the same type wherever it lies inside the type's range.  NaN is the
    greatest value, as it is to the engine.
    """
    lowest, past, _digits = _WHOLE_SPAN[whole_type]
    fraction = fraction.cast(polars.Float64)            # a FLOAT is that DOUBLE, exactly
    down = fraction.floor()
    return _none_where_either_is_null(whole, fraction, (
        polars.when(fraction.is_nan() | (down >= past)).then(False)
        .when(down < lowest).then(True)
        .otherwise(whole > down.cast(whole_type, strict=False))
    ))


def _fraction_newer_than_whole(fraction: "polars.Expr", whole: "polars.Expr", whole_type) -> "polars.Expr":
    """``fraction > whole``, exactly: the fraction rounded up is greater."""
    lowest, past, _digits = _WHOLE_SPAN[whole_type]
    fraction = fraction.cast(polars.Float64)
    up = fraction.ceil()
    return _none_where_either_is_null(whole, fraction, (
        polars.when(fraction.is_nan() | (up >= past)).then(True)
        .when(up <= lowest).then(False)
        .otherwise(up.cast(whole_type, strict=False) > whole)
    ))


def _as_decimal(expr: "polars.Expr", dtype, scale: int) -> Optional["polars.Expr"]:
    """*expr* as a DECIMAL of 38 digits with *scale* of them after the point,
    or ``None`` when a value of *dtype* may not fit one."""
    if isinstance(dtype, polars.Decimal):
        before_the_point = int(dtype.precision or _DECIMAL_DIGITS) - int(dtype.scale or 0)
    else:
        before_the_point = _WHOLE_SPAN[dtype][2]
    if before_the_point + scale > _DECIMAL_DIGITS:
        return None
    return expr.cast(polars.Decimal(_DECIMAL_DIGITS, scale))


def _is_newer(incoming: "polars.Expr", existing: "polars.Expr", incoming_type, existing_type,
              column: str = "") -> "polars.Expr":
    """``incoming > existing``, exactly, for a version column.

    Two values of one type are compared as the engine compares them.  Two
    types that hold the same kind of value are compared here, because the
    engine compares them in a type "wide enough" for both, and that type
    loses what made a version newer:

    * two timestamps in different units: as the whole numbers they are
      stored as, the finer one divided down (the coarser unit loses the
      rest, the finer one can leave the range);
    * a duration beside a whole number or a duration in another unit: as
      the whole number its file stores, which is what a read of the table
      shows for it;
    * a date beside a timestamp without a zone: as that day's midnight;
    * two timestamps of one unit in two zones: as the instants they are;
    * whole numbers with and without a sign: by the sign, then as unsigned
      (as fractions 2^53 + 1 is 2^53);
    * a whole number beside a fraction: against the fraction rounded down,
      or up (``_whole_newer_than_fraction``);
    * a DECIMAL beside one of another scale, or beside a whole number: both
      as DECIMALs of the larger scale, where every value of both fits one;
    * text beside text stored as categories: as the texts.

    Every other pair of types is refused (``VersionNotComparable``): a
    DECIMAL beside a fraction, a timestamp with a zone beside one without or
    beside a date, a number beside text, a date, a duration or a truth
    value, and whatever else the engine refuses or compares without saying
    how.
    """
    a, b = incoming_type, existing_type
    # A list, an array or a struct has no order a version could have.  Two of
    # one type were handed to the engine to compare, and what came back was
    # its own error from deep inside the write (``cannot perform '>'
    # comparison between series ... of dtype: list[i64]``).
    if any(isinstance(kind, (polars.List, polars.Array, polars.Struct)) for kind in (a, b)):
        raise VersionNotComparable(
            f"newer_than: the version column {column!r} is {a} in the incoming rows and {b} in a file "
            f"of the table; a list, an array or a struct is no version, and cannot be compared")
    if a == b and isinstance(a, polars.Categorical) and getattr(a, "ordering", None) == "physical":
        return incoming.cast(polars.String) > existing.cast(polars.String)
    if a == b or _is_untyped(a) or _is_untyped(b):
        return incoming > existing

    # A date is the midnight it begins with, in the coarsest unit there is.
    if a == polars.Date and isinstance(b, polars.Datetime) and not b.time_zone:
        return _is_newer(incoming.cast(polars.Datetime("ms")), existing, polars.Datetime("ms"), b, column)
    if b == polars.Date and isinstance(a, polars.Datetime) and not a.time_zone:
        return _is_newer(incoming, existing.cast(polars.Datetime("ms")), a, polars.Datetime("ms"), column)

    # A duration is the whole number its file stores: what every read of the
    # table shows for it, and what the scan compares (``_untyped_keys_typed``).
    duration_a, duration_b = isinstance(a, polars.Duration), isinstance(b, polars.Duration)
    if (duration_a and (duration_b or _whole_number_type(b) is not None)) or (
            duration_b and _whole_number_type(a) is not None):
        return _is_newer(
            incoming.to_physical() if duration_a else incoming,
            existing.to_physical() if duration_b else existing,
            polars.Int64 if duration_a else a, polars.Int64 if duration_b else b, column)

    both_timestamps = (isinstance(a, polars.Datetime) and isinstance(b, polars.Datetime)
                       and bool(a.time_zone) == bool(b.time_zone))
    if both_timestamps:
        x, y = incoming.to_physical(), existing.to_physical()
        finer = _TIME_UNIT_ORDER[a.time_unit] - _TIME_UNIT_ORDER[b.time_unit]
        factor = 1000 ** abs(finer)
        if finer > 0:
            # incoming = q * factor + r with 0 <= r < factor: it is greater
            # than ``existing * factor`` when q is, or when q is equal and r > 0.
            whole = x.floordiv(factor)
            return (whole > y) | ((whole == y) & ((x - whole * factor) > 0))
        if finer < 0:
            # ``incoming * factor > existing`` exactly when incoming is greater
            # than existing divided down (floored).
            return x > y.floordiv(factor)
        # One unit, two zones: the same instants, compared as such.
        return x > y

    whole_a, whole_b = _whole_number_type(a), _whole_number_type(b)
    if whole_a is not None and whole_b is not None:
        if (whole_a in _SIGNED_WHOLE) == (whole_b in _SIGNED_WHOLE):
            return incoming > existing                  # one type holds both
        if whole_a in _SIGNED_WHOLE:
            return _none_where_either_is_null(incoming, existing, (
                (incoming >= 0)
                & (incoming.cast(polars.UInt64, strict=False) > existing.cast(polars.UInt64))))
        return _none_where_either_is_null(incoming, existing, (
            (existing < 0)
            | (incoming.cast(polars.UInt64) > existing.cast(polars.UInt64, strict=False))))
    if whole_a is not None and b.is_float():
        return _whole_newer_than_fraction(incoming, existing, whole_a)
    if a.is_float() and whole_b is not None:
        return _fraction_newer_than_whole(incoming, existing, whole_b)
    if a.is_float() and b.is_float():
        return incoming > existing                      # a FLOAT is a DOUBLE, exactly

    decimal_a, decimal_b = isinstance(a, polars.Decimal), isinstance(b, polars.Decimal)
    if (decimal_a or whole_a is not None) and (decimal_b or whole_b is not None):
        scale = max(int(a.scale or 0) if decimal_a else 0, int(b.scale or 0) if decimal_b else 0)
        x = _as_decimal(incoming, a if decimal_a else whole_a, scale)
        y = _as_decimal(existing, b if decimal_b else whole_b, scale)
        if x is not None and y is not None:
            return x > y

    # The incoming representation determines the order. Text requests use
    # lexical order. Enum requests use their declared order for stored text,
    # with out-of-category values rejected by the caller before comparison.
    if isinstance(a, polars.Enum) and _is_lexical_version(b):
        return incoming > existing.cast(polars.String).cast(a)
    text_a, text_b = a == polars.Utf8 or _is_text_by_category(a), b == polars.Utf8 or _is_text_by_category(b)
    if text_a and text_b and not (isinstance(a, polars.Enum) and isinstance(b, polars.Enum)):
        return incoming.cast(polars.Utf8) > existing.cast(polars.Utf8)

    raise VersionNotComparable(
        f"newer_than: the version column {column!r} is {a} in the incoming rows and {b} in a file "
        f"of the table, and the two cannot be compared exactly; write it in the type the table has")


# =========================
# Tombstone (rowid deletion-vector) helpers
# =========================
#
# Deletes and upserts no longer rewrite data files in the common case.
# Instead, the ``__rowid__`` of every logically-removed row is recorded in a
# per-table deletion-vector parquet (columns ``__file__`` + ``__rowid__``).
# The read path anti-joins live data against that vector on ``__rowid__``.
# Physical removal happens lazily, only when the vector grows past
# ``max_tombstone_rows`` (see ``compact_tombstones``).

ROWID_COL = "__rowid__"
TOMBSTONE_FILE_COL = "__file__"

# The file a pair of the deletion vector names once a drain has not found its
# row in the file the pair used to name (``compact_tombstones``' *left_out*).
# No data file has this name.  The pair goes on hiding the row from every
# read, which knows rows by their id alone, and it is never counted against a
# data file: ``reclaim_fully_dead_files`` drops a file once the vector names
# as many of its rows as it has, so a pair kept under the name of a file that
# does not hold its row would, with the file's real deletes, add up to a file
# that is dropped with live rows in it.
TOMBSTONE_NO_FILE = ""

# Delete pairs travel as a two-column polars frame, never as Python tuples.
#
# They used to: the probe produced a frame, ``iter_rows()`` turned it into a
# list of tuples, the writer filtered that list against a Python ``set`` built
# from the ENTIRE deletion-vector, and ``build_tombstone_file`` rebuilt a frame
# from the survivors — polars -> Python -> polars, three times, on data that
# never needed to leave polars.  Measured on a 1M-row vector and a 100k-row
# batch: 846ms for the round-trip versus 48ms for the equivalent anti-join.
_PAIRS_SCHEMA: Dict[str, polars.DataType] = {
    TOMBSTONE_FILE_COL: polars.Utf8,
    ROWID_COL: polars.Int64,
}


def empty_delete_pairs() -> polars.DataFrame:
    """An empty (file, rowid) frame with the canonical schema."""
    return polars.DataFrame(schema=_PAIRS_SCHEMA)


def delete_pairs_to_list(pairs) -> List[Tuple[str, int]]:
    """Materialise delete pairs as ``[(file, rowid)]``.

    Only for callers that genuinely need Python objects — comparisons and
    assertions. The write path itself must stay on the frame; converting is
    exactly the cost the frame representation exists to avoid.
    """
    frame = as_delete_pairs(pairs)
    if frame.height == 0:
        return []
    return [(f, int(r)) for f, r in frame.iter_rows()]


def as_delete_pairs(pairs) -> polars.DataFrame:
    """Normalise delete pairs to a frame.

    Accepts the frame form (pass-through) and the legacy ``[(file, rowid)]``
    list form, so external callers and older tests keep working.
    """
    if isinstance(pairs, polars.DataFrame):
        if pairs.height == 0:
            return empty_delete_pairs()
        return pairs.select(
            polars.col(TOMBSTONE_FILE_COL).cast(polars.Utf8),
            polars.col(ROWID_COL).cast(polars.Int64),
        )
    if not pairs:
        return empty_delete_pairs()
    return polars.DataFrame(
        {
            TOMBSTONE_FILE_COL: [f for f, _ in pairs],
            ROWID_COL: [int(r) for _, r in pairs],
        },
        schema=_PAIRS_SCHEMA,
    )


def _max_tombstone_rows(table_config: Optional[dict]) -> int:
    """Return the deletion-vector row count that triggers physical compaction.

    Per-table ``max_tombstone_rows`` override falls back to the global
    ``MAX_TOMBSTONE_ROWS`` default (env-configurable, like
    ``MAX_MEMORY_CHUNK_SIZE`` / ``MAX_OVERLAPPING_FILES``).
    """
    cfg = table_config or {}
    return int(cfg.get("max_tombstone_rows") or getattr(default, "MAX_TOMBSTONE_ROWS", 1_000_000))


def _write_df_parquet(
        write_df: polars.DataFrame,
        path: str,
        compression_level: int = 1,
        profiler: Optional[Profiler] = None,
        label: str = "artifact",
) -> int:
    """Write a Polars DataFrame to a single parquet file on the active storage.

    Minimal writer for the immutable system artifacts (the tombstone
    deletion-vector and the column-stats parquet). Returns the file size.

    *label* names the encode span.  It is a parameter because this function
    serves BOTH artifacts: a hardcoded span attributed the stats parquet's
    encode time to the tombstone, which reads as "tombstones are expensive" on
    an append-only workload that creates none.
    """
    note_file_made(path)
    p = profiler or get_null_profiler()
    data = None
    wrote_exact_bytes = False
    try:
        with p.span(f"{label}.encode"):
            # polars' own writer, not pyarrow's: several times faster and it
            # emits markedly smaller files at the same zstd level, while still
            # writing the per-row-group min/max DuckDB prunes on and the
            # per-column compressed sizes the stats artifact records.
            buf = io.BytesIO()
            write_df.write_parquet(
                buf,
                compression="zstd",
                compression_level=int(compression_level),
                statistics=True,
                row_group_size=_PARQUET_ROW_GROUP_SIZE,
            )
            _footer_of_a_whole_file(buf, write_df.height)
            data = buf.getvalue()
        if hasattr(_get_storage(), "write_bytes"):
            _get_storage().write_bytes(path, data)
            # We PUT exactly these bytes, so len(data) IS the object size —
            # no need for a follow-up size() HEAD round-trip below.
            wrote_exact_bytes = True
        elif hasattr(_get_storage(), "write_parquet"):
            _get_storage().write_parquet(write_df.to_arrow(), path)
        else:
            write_df.write_parquet(file=path, compression="zstd", compression_level=int(compression_level), statistics=True, row_group_size=_PARQUET_ROW_GROUP_SIZE)
    except Exception:
        # Same contract as _write_single_parquet_file's fallback: re-encode with
        # polars if pyarrow choked, but keep the object on the ACTIVE storage
        # backend.  ``path`` is a storage key, so writing it to the local
        # filesystem would leave the deletion-vector / stats artifact outside
        # the configured store while the snapshot points at the key.
        _storage_be = _get_storage()
        if hasattr(_storage_be, "write_bytes"):
            _buf = io.BytesIO()
            write_df.write_parquet(
                _buf,
                compression="zstd",
                compression_level=int(compression_level),
                statistics=True,
                row_group_size=_PARQUET_ROW_GROUP_SIZE,
            )
            _footer_of_a_whole_file(_buf, write_df.height)
            data = _buf.getvalue()
            _storage_be.write_bytes(path, data)
            wrote_exact_bytes = True
        else:
            write_df.write_parquet(file=path, compression="zstd", compression_level=int(compression_level), statistics=True, row_group_size=_PARQUET_ROW_GROUP_SIZE)
    # Fast path: the write_bytes backend (MinIO/S3/local) stored precisely
    # `data`, so return its length and skip the extra HEAD.  Only the
    # write_parquet / fallback branches (which may re-encode) consult size().
    if wrote_exact_bytes and data is not None:
        # Count it: the deletion-vector and stats artifacts are real objects and
        # were previously invisible in files_written / bytes_written, which only
        # _write_single_parquet_file incremented.  A delete-only write reported
        # zero bytes written while rewriting the whole vector every time.
        p.add("files_written", 1)
        p.add("bytes_written", int(len(data)))
        p.add("rows_written", int(write_df.height))
        return len(data)
    try:
        size = int(_get_storage().size(path))
    except Exception:
        try:
            size = os.path.getsize(path)
        except Exception:
            size = len(data) if data is not None else 0
    p.add("files_written", 1)
    p.add("bytes_written", int(size))
    p.add("rows_written", int(write_df.height))
    return size


# An upsert or delete used to run one semi join for every candidate file.  A
# join of a small frame costs what the thread pool costs to start it, not what
# the rows cost: 4.6 ms for a file of a hundred rows as for one of a hundred
# thousand, on a 16-thread pool.  Every small upsert leaves a small file whose
# keys later upserts cannot rule out by range, so a table under steady upserts
# holds dozens of them, and a 100-key upsert took 174 ms with under twenty live
# files and 741 ms with eighty or more.
#
# The candidate files are now joined several at a time: the key and row-id
# columns of the files are put end to end and matched in one join.  What is
# put together at once is bounded in bytes, so a write holds at most this much
# of the key columns in addition to the file it is reading; a file that is
# larger on its own is joined on its own, as every file was.
_OVERLAP_JOIN_BATCH_BYTES = 8 * 1024 * 1024


def _unused_column_name(taken, base: str = "__st_row_position__") -> str:
    """A column name that is not in *taken*."""
    name = base
    while name in taken:
        name += "_"
    return name


def _comparison_aliases(columns, names):
    """Names used in joins and grouping where Polars expands selectors."""
    literal = [name for name in names if _is_column_pattern(name)]
    if not literal:
        return {}
    taken = set(columns) | set(names) | {ROWID_COL, TOMBSTONE_FILE_COL}
    aliases = {}
    for name in dict.fromkeys(literal):
        alias = _unused_column_name(taken, "__st_literal__")
        aliases[name] = alias
        taken.add(alias)
    return aliases


def _alias_comparison_frame(frame, names, aliases):
    requested = dict.fromkeys([*names, ROWID_COL])
    return frame.select(_literal_columns([name for name in requested if name in frame.columns])).rename(
        {name: alias for name, alias in aliases.items() if name in frame.columns}
    )


# ---------------------------------------------------------------------------
# A key column a file does not have, or has without a type
# ---------------------------------------------------------------------------
# A table's files need not have the same columns: a write adds one, and the
# files before it do not have it.  To every read the rows of those files hold
# NULL there.  A keyed write matched a NULL key against the files that have
# the column and passed over the files that do not: an upsert of
# ``(k=1, g=NULL)`` left the row ``(1, NULL)`` of an older file beside the one
# it wrote, a delete of that key deleted nothing and said so, and a write
# with ``newer_than`` let a stale row in.  The same write was right once a
# compaction had happened to copy the row into a file that has the column.
#
# So a key column a file does not have is NULL in every row of it, here as
# for a read.  And a key column that is of no type on one side (every value
# NULL, never given one: ``pl.DataFrame({"g": [None]})``) is given the type
# it has on the other before the two are compared; the join refused the two
# as columns of different types, and the write failed.

def _coalesce_physical_columns(frame: polars.DataFrame, names: List[str]):
    """An expression for disjoint spellings of the same type, or None."""
    from polars import selectors as cs

    if len({frame.schema[name] for name in names}) != 1:
        return None
    columns = [cs.by_name(name) for name in names]
    simultaneous = frame.select(
        (polars.sum_horizontal([col.is_not_null().cast(polars.UInt32) for col in columns]) > 1).any()
    ).item()
    return None if simultaneous else polars.coalesce(columns)


def _columns_bound_by_name(frame: polars.DataFrame, wanted: List[str], path: str = "") -> polars.DataFrame:
    """Bind requested columns as the reader does, with exact system names."""
    if not wanted:
        return frame
    from supertable.legacy_columns import ColumnNamedTwice, SYSTEM_COLUMNS

    columns = frame.columns
    there = set(columns)
    asked = set(wanted)
    groups: Dict[str, List[str]] = {}
    for name in columns:
        folded = fold_column_name(name)
        if folded not in SYSTEM_COLUMNS:
            groups.setdefault(folded, []).append(name)
    renamed = {}
    for name in dict.fromkeys(wanted):
        folded = fold_column_name(name)
        if folded in SYSTEM_COLUMNS:
            continue
        matches = [other for other in groups.get(folded, ())
                   if other == name or (other not in asked and other not in renamed)]
        if len(matches) == 1 and name not in there:
            renamed[matches[0]] = name
        elif len(matches) > 1:
            expression = _coalesce_physical_columns(frame, matches)
            if expression is None:
                raise ColumnNamedTwice(
                    f"Legacy file {path!r} has multiple physical columns {matches!r} for {name!r}. "
                    "Rewrite those columns under distinct names before matching rows by this column."
                )
            frame = frame.with_columns(expression.alias(name)).drop(
                _literal_columns([other for other in matches if other != name])
            )
    return frame.rename(renamed) if renamed else frame


def _normalise_legacy_columns(frame: polars.DataFrame) -> polars.DataFrame:
    """Coalesce disjoint spellings of ordinary columns within one file."""
    from supertable.legacy_columns import names_need_attention

    columns = frame.columns
    if not names_need_attention(columns):
        return frame
    from polars import selectors as cs

    groups: Dict[str, List[str]] = {}
    for name in columns:
        folded = fold_column_name(name)
        if folded not in SYSTEM_COLUMNS:
            groups.setdefault(folded, []).append(name)
    replaced = {}
    dropped = set()
    for group in groups.values():
        if len(group) > 1:
            expression = _coalesce_physical_columns(frame, group)
            if expression is not None:
                replaced[group[0]] = expression.alias(group[0])
                dropped.update(group[1:])
    if not replaced:
        return frame
    return frame.select([replaced.get(name, cs.by_name(name)) for name in columns if name not in dropped])


def _incoming_null_keys(incoming_keys: polars.DataFrame, columns: tuple) -> bool:
    """Whether a row of *incoming_keys* is NULL in every one of *columns*."""
    if not columns:
        return True
    return bool(incoming_keys.select(
        polars.all_horizontal([polars.col(c).is_null() for c in columns]).any()
    ).item())


def _with_keys_it_lacks(
        frame: polars.DataFrame,
        incoming_keys: polars.DataFrame,
        overwrite_columns: List[str],
        asked: Dict[tuple, bool],
) -> Optional[polars.DataFrame]:
    """*frame*, the rows of one file, with every key column it does not have
    added as NULL; ``None`` when no row of it can match.

    No row can match when the incoming keys hold no row that is NULL in all
    the columns the file lacks.  *asked* remembers that answer for a set of
    columns: files written before a column was added all lack the same one.
    """
    lacking = tuple(c for c in overwrite_columns if c not in frame.columns)
    if not lacking:
        return frame
    can_match = asked.get(lacking)
    if can_match is None:
        can_match = asked[lacking] = _incoming_null_keys(incoming_keys, lacking)
    if not can_match:
        return None
    return frame.with_columns([
        polars.lit(None, dtype=incoming_keys.schema[c]).alias(c) for c in lacking
    ])


def _is_text_by_category(dtype) -> bool:
    """A column of texts stored as numbered categories."""
    return isinstance(dtype, (polars.Categorical, polars.Enum))


def _untyped_keys_typed(
        left: polars.DataFrame,
        right: polars.DataFrame,
        on: List[str],
) -> Tuple[polars.DataFrame, polars.DataFrame]:
    """*left* and *right* with the columns of *on* made comparable where that
    can be done exactly, for a join that keeps only the rows that match.

    The join refuses two columns of different types.  Where the two types
    hold the same kind of value, the values are compared instead:

    * a column of no type (nothing but NULLs) is cast to the type it has on
      the other side;
    * a column of categories is compared as the texts its categories are, with
      a text column or with other categories (a file stores both as text);
    * two timestamps of one unit in two zones (``UTC`` and
      ``Europe/Budapest``) are the same instants: the right one is shown in
      the left one's zone;
    * two timestamps in two units, both with a zone or both without: the
      finer one is brought down to the coarser unit where it is a whole
      number of it, and the rows where it is not are left out of its side,
      since no value of the coarser unit equals them (a NULL stays: it
      matches a NULL);
    * a date beside a timestamp without a zone is that day's midnight (not
      beside nanoseconds, whose range does not hold every date).
    * a duration is the whole number its file stores for it, beside whole
      numbers and beside durations counted in another unit.  A file says of
      such a column that it holds whole numbers and nothing more (the unit
      is a note of the writer's beside the schema), every read of the table
      shows those numbers, and the scan matches them: so 5 matches a
      duration of 5 of its unit, and 5 ms does not match 5,000 us;
    * two DECIMALs of one scale and two precisions (``Decimal(10, 2)`` in a
      file, ``Decimal(38, 2)`` in the incoming rows) are compared in the
      wider precision, which holds every value of either exactly.  The join
      refused them as two types: every upsert, delete and ``newer_than``
      write whose key was written with another precision than the table's
      files hold failed, whether or not a key matched, while a read compares
      the same values as equal.

    A timestamp with a zone beside one without, or beside a date, is left to
    the join's refusal: which instant a time without a zone is depends on the
    zone it is read in.  So are two DECIMALs of two scales.  Whole numbers of
    different widths and signs, and fractions of two widths, the join
    compares itself, exactly.
    """
    to_left: Dict[str, Any] = {}
    to_right: Dict[str, Any] = {}
    keep_left: List[Any] = []
    keep_right: List[Any] = []
    for column in on:
        a, b = left.schema.get(column), right.schema.get(column)
        if a is None or b is None or a == b:
            continue
        col = polars.col(column)
        if a == polars.Null:
            to_left[column] = col.cast(b)
        elif b == polars.Null:
            to_right[column] = col.cast(a)
        elif ((_is_text_by_category(a) or a == polars.Utf8)
              and (_is_text_by_category(b) or b == polars.Utf8)):
            if a != polars.Utf8:
                to_left[column] = col.cast(polars.Utf8)
            if b != polars.Utf8:
                to_right[column] = col.cast(polars.Utf8)
        elif (isinstance(a, polars.Datetime) and isinstance(b, polars.Datetime)
              and bool(a.time_zone) == bool(b.time_zone)):
            steps = _TIME_UNIT_ORDER[a.time_unit] - _TIME_UNIT_ORDER[b.time_unit]
            if steps:
                # The finer side, where it is whole in the coarser unit.
                whole = (col.to_physical() % (1000 ** abs(steps)) == 0) | col.is_null()
                if steps > 0:
                    keep_left.append(whole)
                    to_left[column] = col.dt.cast_time_unit(b.time_unit)
                else:
                    keep_right.append(whole)
                    to_right[column] = col.dt.cast_time_unit(a.time_unit)
            if a.time_zone and a.time_zone != b.time_zone:
                to_right[column] = to_right.get(column, col).dt.convert_time_zone(a.time_zone)
        elif a == polars.Date and isinstance(b, polars.Datetime) and not b.time_zone and b.time_unit != "ns":
            to_left[column] = col.cast(b)
        elif b == polars.Date and isinstance(a, polars.Datetime) and not a.time_zone and a.time_unit != "ns":
            to_right[column] = col.cast(a)
        elif isinstance(a, polars.Duration) or isinstance(b, polars.Duration):
            # A duration is the whole number its file stores (see the note
            # in the docstring): beside whole numbers, and beside durations
            # counted in another unit, it is compared as that number.
            if isinstance(a, polars.Duration) and (isinstance(b, polars.Duration) or b.is_integer()):
                to_left[column] = col.to_physical()
            if isinstance(b, polars.Duration) and (isinstance(a, polars.Duration) or a.is_integer()):
                to_right[column] = col.to_physical()
        elif (isinstance(a, polars.Decimal) and isinstance(b, polars.Decimal)
              and int(a.scale or 0) == int(b.scale or 0)):
            # One scale, two precisions: both in the wider one, which holds
            # every value of either (a precision not given is the widest).
            wider = polars.Decimal(
                max(int(a.precision or _DECIMAL_DIGITS), int(b.precision or _DECIMAL_DIGITS)),
                int(a.scale or 0))
            if a != wider:
                to_left[column] = col.cast(wider)
            if b != wider:
                to_right[column] = col.cast(wider)
    if keep_left:
        left = left.filter(polars.all_horizontal(keep_left))
    if keep_right:
        right = right.filter(polars.all_horizontal(keep_right))
    return (left.with_columns([expr.alias(name) for name, expr in to_left.items()]) if to_left else left,
            right.with_columns([expr.alias(name) for name, expr in to_right.items()]) if to_right else right)


# ---------------------------------------------------------------------------
# A file whose key the join would refuse is not ruled out before it
# ---------------------------------------------------------------------------
# The join refuses a key of another type than a file's where the two do not
# hold the same kind of value (text beside a number, a truth value beside a
# whole number, a timestamp with a zone beside one without).  Whether a file
# met the join was decided before it, by what the statistics and this
# process's memory of small files had ruled out: the same write went through
# where the file's bounds, or another key column's values, happened to rule
# it out, and failed where they did not, or in a process that had not met
# the file.  So a file is ruled out only where the join would take its key
# columns, all of them; any other file is left for the join, which then
# refuses the write wherever its keys lie.
#
# What the join takes is asked of the join itself, once for a pair of types.

_JOIN_TAKES: Dict[tuple, bool] = {}
_JOIN_TAKES_MAX = 4096


def _the_join_takes(file_type, incoming_type) -> bool:
    """Whether a key column of *file_type* in a file and of *incoming_type*
    in the incoming rows are matched by the join, and not refused."""
    key = (file_type, incoming_type)
    try:
        return _JOIN_TAKES[key]
    except KeyError:
        pass
    except TypeError:                                  # a type that cannot be a key of the table
        key = None
    try:
        left = polars.DataFrame({"k": polars.Series([], dtype=file_type)})
        right = polars.DataFrame({"k": polars.Series([], dtype=incoming_type)})
        left, right = _untyped_keys_typed(left, right, ["k"])
        left.join(right, on="k", how="semi", nulls_equal=True)
        answer = True
    except _KEY_VALUES_FAILURES:
        answer = False
    if key is not None:
        if len(_JOIN_TAKES) >= _JOIN_TAKES_MAX:
            _JOIN_TAKES.clear()
        _JOIN_TAKES[key] = answer
    return answer


class KeyOfAnotherType(polars.exceptions.SchemaError):
    """The join refused a key column: a file holds it as *held* and the
    incoming rows as *own*.  *position* is its place among the key columns
    (a column can have another name while it is compared).  The writer says it
    in the words of a refusal (``DataWriter.write``)."""

    def __init__(self, words: str, position: int, held, own):
        super().__init__(words)
        self.position, self.held, self.own = position, held, own


def _name_the_key_refused(refused: Exception, existing, incoming, on: List[str]) -> None:
    """Raise ``KeyOfAnotherType`` for the join's error *refused*, with the
    first column of *on* whose types in the files' rows *existing* and in the
    *incoming* ones the join does not take.  Returns where there is none."""
    for position, name in enumerate(on):
        held, own = existing.schema.get(name), incoming.schema.get(name)
        if held is not None and own is not None and not _the_join_takes(held, own):
            raise KeyOfAnotherType(str(refused), position, held, own) from refused


_WHOLE_BY_WIDTH = {
    (8, True): polars.Int8, (16, True): polars.Int16, (32, True): polars.Int32, (64, True): polars.Int64,
    (8, False): polars.UInt8, (16, False): polars.UInt16, (32, False): polars.UInt32, (64, False): polars.UInt64,
}
_PLAIN_KINDS = {
    "BOOLEAN": polars.Boolean, "INT32": polars.Int32, "INT64": polars.Int64, "FLOAT": polars.Float32,
    "DOUBLE": polars.Float64, "BYTE_ARRAY": polars.Binary, "BYTE_ARRAY STRING": polars.Utf8,
    "INT32 DATE": polars.Date, "INT32 UNKNOWN": polars.Null,
}
_TIME_UNITS_BY_NAME = {"milliseconds": "ms", "microseconds": "us", "nanoseconds": "ns"}
_EXACT_WITH_NUMBERS = re.compile(r"^(?:[A-Z0-9_]+(?:\(\d+\))?) (INT|DECIMAL|TIMESTAMP)\(([a-z0-9]+),([a-z0-9]+)(,converted)?\)$")


def _type_of_exact_type(exact: str):
    """The type a column recorded as *exact* is read as, as far as a join
    of keys asks; ``None`` for a nested column and for a text that is not
    known here.  (A zone is ``UTC`` whichever it was: the statistics say
    that there is one.)"""
    if not exact or _EXACT_TYPE_IN in exact:
        return None
    plain = _PLAIN_KINDS.get(exact)
    if plain is not None:
        return plain
    found = _EXACT_WITH_NUMBERS.match(exact)
    if not found:
        return None
    what, one, other, _converted = found.groups()
    try:
        if what == "INT":
            return _WHOLE_BY_WIDTH.get((int(one), other == "signed"))
        if what == "DECIMAL":
            return polars.Decimal(int(one), int(other))
        unit = _TIME_UNITS_BY_NAME.get(one)
        return polars.Datetime(unit, "UTC" if other == "utc" else None) if unit else None
    except (TypeError, ValueError):
        return None


def _the_join_takes_a_file_of(exact: str, incoming_type, asked: Dict[tuple, bool]) -> bool:
    """Whether a key column a file records as *exact* is matched by the
    join beside *incoming_type*; ``False`` also for a text that is not known
    here, or when it cannot be found out.  *asked* remembers the answers of
    one pass over the statistics."""
    key = (exact, incoming_type)
    try:
        return asked[key]
    except KeyError:
        pass
    except TypeError:
        key = None
    try:
        file_type = _type_of_exact_type(exact)
        answer = file_type is not None and _the_join_takes(file_type, incoming_type)
    except _KEY_VALUES_FAILURES:
        answer = False
    if key is not None:
        asked[key] = answer
    return answer


def _timestamps_the_join_compares(one: str, other: str) -> bool:
    """Whether a key of exact type *one* and a column of exact type *other*,
    both of the timestamp lane, are compared by the join (``_untyped_keys_typed``)
    or refused by it."""
    if one == other:
        return True

    def kind(text: str) -> str:
        if text.endswith(" DATE"):
            return "date"
        if ",utc" in text:
            return "zoned"
        return "nanoseconds" if "(nanoseconds," in text else "local"
    kinds = {kind(one), kind(other)}
    if "zoned" in kinds:
        return kinds == {"zoned"}
    return kinds != {"date", "nanoseconds"}


def _key_as_read(expr: polars.Expr, dtype) -> Optional[polars.Expr]:
    """Return a key expression truncated to the precision DuckDB reads."""
    zoned_ns = isinstance(dtype, polars.Datetime) and dtype.time_unit == "ns" and dtype.time_zone
    if dtype == polars.Time or zoned_ns:
        physical = expr.to_physical()
        remainder = physical % 1_000
        # DuckDB truncates toward zero, including timestamps before 1970.
        delta = polars.when((physical < 0) & (remainder != 0)).then(remainder - 1_000).otherwise(remainder)
        cut = physical - delta
        if zoned_ns:
            edge = 2 ** 63 - 1
            # Keep historical infinity sentinels out of the finite key range.
            cut = polars.when(physical.is_in([-edge, edge])).then(physical).otherwise(cut)
        return cut.cast(dtype)
    if isinstance(dtype, polars.Struct):
        fields = []
        for field in dtype.fields:
            cut = _key_as_read(polars.field(field.name), field.dtype)
            if cut is not None:
                fields.append(cut.alias(field.name))
        return expr.struct.with_fields(fields) if fields else None
    if isinstance(dtype, (polars.List, polars.Array)):
        cut = _key_as_read(polars.element(), dtype.inner)
        if cut is None:
            return None
        if isinstance(dtype, polars.Array):
            return expr.cast(polars.List(dtype.inner)).list.eval(cut).cast(dtype)
        return expr.list.eval(cut)
    return None


def _read_equivalent_keys(existing, incoming, on):
    """Yield match inputs for the precision choices present in the incoming keys.

    An off-grid component uses the stored value exactly. Another component
    of the same key can still use the value shown by a read.
    """
    cuts = []
    schema = existing.schema
    for name in on:
        dtype = schema[name]
        if dtype != polars.Time and not isinstance(dtype, (polars.Datetime, polars.Struct, polars.List, polars.Array)):
            continue
        expr = _key_as_read(polars.col(name), dtype)
        if expr is not None:
            cuts.append((name, expr))
    if not cuts:
        return
    shown = existing.with_columns(expr.alias(name) for name, expr in cuts)
    changed = [name for name, _ in cuts
               if not shown.get_column(name).equals(existing.get_column(name))]
    if not changed:
        return
    comparisons = []
    for name in changed:
        column = polars.col(name)
        cut = _key_as_read(column, incoming.schema[name])
        comparisons.append(column.eq_missing(cut) if cut is not None else polars.lit(True))
    if len(changed) == 1:
        keys = incoming.filter(comparisons[0])
        if keys.height:
            yield shown, keys
        return

    taken = set(incoming.columns)
    masks = {}
    for expr in comparisons:
        name = _unused_column_name(taken, "__st_time_precision__")
        taken.add(name)
        masks[name] = expr
    choices = incoming.with_columns(**masks).partition_by(list(masks), as_dict=True, include_key=False)
    for aligned, keys in choices.items():
        if not any(aligned):
            continue
        frame = shown if all(aligned) else existing.with_columns(
            shown.get_column(name) for name, use_visible in zip(changed, aligned) if use_visible
        )
        yield frame, keys


def _matching_key_rows(existing, incoming, on):
    """Match original row identities by exact and read-equivalent keys."""
    if type(existing) is not polars.DataFrame:
        return existing.join(incoming, on=on, how="semi", nulls_equal=True)
    try:
        return _key_rows_matched(existing, incoming, on)
    except polars.exceptions.SchemaError as refused:
        _name_the_key_refused(refused, existing, incoming, on)
        raise


def _key_rows_matched(existing, incoming, on):
    """``_matching_key_rows`` of a polars frame."""
    alternatives = _read_equivalent_keys(existing, incoming, on)
    first = next(alternatives, None)
    if first is None:
        left, right = _untyped_keys_typed(existing, incoming, on)
        return left.join(right, on=on, how="semi", nulls_equal=True, maintain_order="left")

    position = _unused_column_name(existing.columns)
    numbered = existing.with_row_index(position)
    left, right = _untyped_keys_typed(numbered, incoming, on)
    positions = left.join(right, on=on, how="semi", nulls_equal=True).get_column(position)
    while first is not None:
        shown, keys = first
        left, right = _untyped_keys_typed(shown.with_row_index(position), keys, on)
        extra = left.join(right, on=on, how="semi", nulls_equal=True).get_column(position)
        positions = polars.concat([positions, extra]).unique()
        first = next(alternatives, None)
    return numbered.filter(polars.col(position).is_in(positions.implode())).drop(position)


def _delete_pairs_of_one_file(
        existing_df,
        file: str,
        incoming_keys: polars.DataFrame,
        overwrite_columns: List[str],
        p,
        without_rowid: Optional[List[Tuple[str, int]]] = None,
) -> Optional[polars.DataFrame]:
    """The ``(file, __rowid__)`` pairs of one file, by a join of its own.

    The way every file was matched before files were joined several at a time.
    Kept for whatever is handed over in place of a polars frame (a subclass, a
    stand-in): it is asked exactly what it was always asked.
    """
    with p.span("delete.semi_join"):
        matched = _matching_key_rows(existing_df, incoming_keys, overwrite_columns)
    if matched.height == 0:
        return None
    if without_rowid is not None:
        nameless = int(matched.get_column(ROWID_COL).null_count())
        if nameless:
            without_rowid.append((file, nameless))

    part = (
        matched.select(polars.col(ROWID_COL).cast(polars.Int64))
        .drop_nulls()
        .with_columns(polars.lit(file, dtype=polars.Utf8).alias(TOMBSTONE_FILE_COL))
        .select(TOMBSTONE_FILE_COL, ROWID_COL)
    )
    return part if part.height else None


def _delete_pairs_of_batch(
        frames: List[polars.DataFrame],
        files: List[str],
        incoming_keys: polars.DataFrame,
        overwrite_columns: List[str],
        p,
        without_rowid: Optional[List[Tuple[str, int]]] = None,
) -> Optional[polars.DataFrame]:
    """The ``(file, __rowid__)`` pairs of several files, by one join.

    *frames* are the key and row-id columns of *files*, one frame a file, all of
    one schema.  The result is what joining each file on its own and putting
    the results end to end gives: the files in the order given, the rows of a
    file in the order they have in it, rows without a row id left out.

    The rows are numbered before the join, and the number says which file a
    matched row came from, so no file path is carried per row.  One file needs
    no numbers.
    """
    if len(frames) == 1:
        position = None
        batch = frames[0]
    else:
        position = _unused_column_name(frames[0].columns)
        batch = polars.concat(frames, how="vertical").with_row_index(position)
    with p.span("delete.semi_join"):
        matched = _matching_key_rows(batch, incoming_keys, overwrite_columns)
    if matched.height == 0:
        return None

    rowids = matched.get_column(ROWID_COL).cast(polars.Int64)
    with_rowid = rowids.is_not_null() if rowids.null_count() else None
    if with_rowid is not None:
        if without_rowid is not None:
            # Matched rows that cannot be named in the vector: said, not passed
            # over (the caller refuses the write).  Which file is not worked
            # out for several: the first stands for them.
            without_rowid.append((files[0], int(rowids.len() - with_rowid.sum())))
        rowids = rowids.filter(with_rowid)
    if rowids.len() == 0:
        return None

    if position is None:
        paths = polars.Series(
            TOMBSTONE_FILE_COL, [files[0]], dtype=polars.Utf8,
        ).new_from_index(0, rowids.len())
    else:
        positions = matched.get_column(position)
        if with_rowid is not None:
            positions = positions.filter(with_rowid)
        # ends[i] is the number of rows in files 0..i, so the file of the row
        # numbered n is the count of ends at or below n.  (A file without rows
        # repeats the end before it and is never the answer.)
        ends: List[int] = []
        total = 0
        for frame in frames:
            total += frame.height
            ends.append(total)
        file_of_row = polars.Series(ends, dtype=positions.dtype).search_sorted(
            positions, side="right")
        paths = polars.Series(TOMBSTONE_FILE_COL, files, dtype=polars.Utf8).gather(file_of_row)

    return polars.DataFrame([paths, rowids])


def identify_deleted_rowids(
        df: polars.DataFrame,
        overlapping_files: Set[Tuple[str, bool, int]],
        overwrite_columns: List[str],
        file_cache: Optional[Dict[str, polars.DataFrame]] = None,
        profiler: Optional[Profiler] = None,
        read_columns: Optional[List[str]] = None,
        without_rowid: Optional[List[Tuple[str, int]]] = None,
        observe_keys=None,
) -> List[Tuple[str, int]]:
    """Find the ``(file, __rowid__)`` pairs of existing rows matching a delete predicate.

    Every overlapping data file is semi-joined against the unique
    *overwrite_columns* key tuples present in *df*, and the ``__rowid__`` of
    each matched row is collected with the file it lives in. These pairs
    are appended to the tombstone deletion-vector by the caller.

    The files are read one at a time, in the order given, and joined several
    at a time: files that follow each other and have the same types in the key
    and row-id columns are matched by one join, up to
    ``_OVERLAP_JOIN_BATCH_BYTES`` of those columns (see the note above).  The
    pairs come out as one join per file gave them: file by file in the order
    given, the rows of a file in the order they have in it.

    Files lacking a ``__rowid__`` column (legacy data written before rowids
    existed) cannot be tombstoned by id, and neither can a row whose id is
    NULL: they give no pair.  When *without_rowid* is given, the rows that
    match and have no id are counted into it as ``(file, rows)``, so that the
    caller can refuse a delete that would leave them in the table.  A file
    that cannot be read, or is not in the storage, raises
    (``_CandidateReads``): it is not taken for a file without a matching row.
    """
    p = profiler or get_null_profiler()
    parts: List[polars.DataFrame] = []
    if not overwrite_columns:
        return empty_delete_pairs()

    key_cols = [c for c in overwrite_columns if c in df.columns]
    if key_cols != list(overwrite_columns):
        # Not all predicate columns present in the incoming df — nothing to match.
        return empty_delete_pairs()
    with p.span("delete.incoming_keys"):
        incoming_keys = df.select(_literal_columns(overwrite_columns)).unique()

    # The columns a file is matched on and read from; the row id once, also
    # when it is itself a key.
    original_keys = overwrite_columns
    original_names = list(dict.fromkeys(list(overwrite_columns) + [ROWID_COL]))
    aliases = _comparison_aliases(df.columns, original_keys)
    needed = original_names
    if aliases:
        incoming_keys = incoming_keys.rename(aliases)
        overwrite_columns = [aliases.get(name, name) for name in original_keys]
        needed = [aliases.get(name, name) for name in original_names]

    # Whether a row of the incoming keys is NULL in a set of key columns:
    # asked once for the columns a file lacks (``_with_keys_it_lacks``).
    lacking_asked: Dict[tuple, bool] = {}

    # The files waiting to be joined together, their paths, the bytes of their
    # key and row-id columns, and the types of those columns.
    waiting_frames: List[polars.DataFrame] = []
    waiting_files: List[str] = []
    waiting_bytes = 0
    waiting_schema = None

    def _keep(part: Optional[polars.DataFrame]) -> None:
        if part is not None:
            parts.append(part)
            p.add("delete_rows_matched", part.height)

    def _match_waiting() -> None:
        """Join the files that wait, and forget them."""
        nonlocal waiting_frames, waiting_files, waiting_bytes, waiting_schema
        frames, files = waiting_frames, waiting_files
        waiting_frames, waiting_files, waiting_bytes, waiting_schema = [], [], 0, None
        if not frames:
            return
        try:
            noted = len(without_rowid) if without_rowid is not None else 0
            part = _delete_pairs_of_batch(
                frames, files, incoming_keys, overwrite_columns, p, without_rowid)
        except Exception as e:
            if len(frames) == 1:
                # One file, the join it always met: what it raises is raised.
                raise
            # Joining several files at once is a faster way to the same pairs
            # and never a reason for a write to fail.  Each of the files is
            # joined on its own, the way it always was, and what one of them
            # raises then is what it always raised.
            logging.info(
                f"[delete] {len(frames)} files could not be matched in one join, "
                f"matching them one by one: {e}"
            )
            p.add("delete_join_one_by_one", 1)
            if without_rowid is not None:
                del without_rowid[noted:]       # counted again, file by file
            for frame, file in zip(frames, files):
                _keep(_delete_pairs_of_one_file(
                    frame, file, incoming_keys, overwrite_columns, p, without_rowid))
            return
        _keep(part)

    # The files that will be read, in the order their turn comes: the ones
    # after the file in use are read ahead (see "Candidate files, read ahead
    # of their turn").  A file found in file_cache is not read.
    candidates = list(overlapping_files)
    to_read = [
        (file, file_size) for file, has_overlap, file_size in candidates
        if has_overlap and not (file_cache is not None and file in file_cache)
    ]
    with _CandidateReads(to_read, read_columns, p) as reads:
        for file, has_overlap, file_size in candidates:
            if not has_overlap:
                continue
            p.add("delete_files_seen", 1)

            if file_cache is not None and file in file_cache:
                existing_df = file_cache.get(file)
                if type(existing_df) is polars.DataFrame:
                    existing_df = _columns_bound_by_name(existing_df, original_names, file)
            else:
                existing_df = reads.read(file, file_size)
                # A key column the file spells in another case is that column
                # (``_columns_bound_by_name``).
                if type(existing_df) is polars.DataFrame:
                    existing_df = _columns_bound_by_name(existing_df, original_names, file)
                # A small file that had to be read is known from here on: the next
                # write of this process whose keys it does not hold will not read
                # it (see "the key values of small files").  Only a frame read
                # here is taken for the file: what a caller put in file_cache is
                # the caller's, and may be less than the file.
                if existing_df is not None:
                    remember_file_key_values(file, file_size, existing_df, original_keys)
                    if observe_keys is not None:
                        observe_keys(file, existing_df)
            if existing_df is None:
                continue
            if aliases:
                existing_df = _alias_comparison_frame(existing_df, original_names, aliases)
            if type(existing_df) is polars.DataFrame:
                # A key column the file does not have is NULL in every row of
                # it (see the note above ``_with_keys_it_lacks``).
                existing_df = _with_keys_it_lacks(
                    existing_df, incoming_keys, overwrite_columns, lacking_asked)
                if existing_df is None:
                    continue
            if ROWID_COL not in existing_df.columns:
                # A file from before row ids.  None of its rows can be named,
                # so those that match are counted for the caller to refuse.
                if without_rowid is not None and all(
                        c in existing_df.columns for c in overwrite_columns):
                    nameless = _matching_key_rows(existing_df, incoming_keys, overwrite_columns).height
                    if nameless:
                        without_rowid.append((file, int(nameless)))
                continue
            if not all(c in existing_df.columns for c in overwrite_columns):
                continue          # what stands in for a frame, without the column

            if type(existing_df) is not polars.DataFrame:
                # Not a frame this module read: matched on its own, the old way,
                # after the files before it.
                _match_waiting()
                _keep(_delete_pairs_of_one_file(
                    existing_df, file, incoming_keys, overwrite_columns, p, without_rowid))
                continue

            # Only the key and row-id columns are held while a file waits.
            keyed = (
                existing_df if existing_df.columns == needed
                else polars.DataFrame([existing_df.get_column(c) for c in needed])
            )
            schema = tuple(keyed.dtypes)
            size = int(keyed.estimated_size())

            # Files are put end to end only when their columns have the same
            # types, so a file whose key has another type meets the join it always
            # met, and only while they fit the bound, so a large file is joined on
            # its own.  A file never moves past another: the order is the order
            # the files were given in.
            if waiting_frames and (
                    schema != waiting_schema
                    or waiting_bytes + size > _OVERLAP_JOIN_BATCH_BYTES):
                _match_waiting()

            waiting_frames.append(keyed)
            waiting_files.append(file)
            waiting_bytes += size
            waiting_schema = schema

    _match_waiting()

    if not parts:
        return empty_delete_pairs()
    return polars.concat(parts, how="vertical")


def identify_all_rowids(
        resources: list,
        file_cache: Optional[Dict[str, polars.DataFrame]] = None,
        profiler: Optional[Profiler] = None,
) -> List[Tuple[str, int]]:
    """Collect every ``(file, __rowid__)`` pair across all data files.

    Not what a delete of every row does any more: ``DataWriter.write`` takes
    the files themselves out of the table for it, which needs no row id and
    leaves no row behind (the rows of files without ``__rowid__`` were left by
    this).  Kept for callers that want the pairs.

    This was the delete-all tombstone set used by ``delete_only`` writes that
    pass no *overwrite_columns*: the whole table is logically emptied by
    tombstoning every live ``__rowid__``. Files lacking a ``__rowid__`` column
    (legacy data written before rowids existed) cannot be tombstoned by id and
    are skipped.  A file that cannot be read, or is not in the storage,
    raises: its rows would stay in the table that was to be emptied.
    """
    p = profiler or get_null_profiler()
    parts: List[polars.DataFrame] = []
    for resource in resources or []:
        if not isinstance(resource, dict):
            continue
        file = resource.get("file")
        if not file:
            continue
        file_size = int(resource.get("file_size") or 0)
        if file_cache is not None and file in file_cache:
            existing_df = file_cache.get(file)
        else:
            # Only __rowid__ is consumed below, so read just that column chunk.
            # A delete-all can touch every file; a full-width read would pull all
            # columns of every file into memory for nothing.
            # must_exist: a file that cannot be read ends the delete.  Passed
            # over, its rows stayed in the table while the delete reported
            # every row deleted.
            existing_df = _read_parquet_safe(
                file, profiler=p, file_size=file_size, columns=[ROWID_COL],
                must_exist=True,
            )
        if existing_df is None or ROWID_COL not in existing_df.columns:
            continue
        part = (
            existing_df.select(polars.col(ROWID_COL).cast(polars.Int64))
            .drop_nulls()
            .with_columns(polars.lit(file, dtype=polars.Utf8).alias(TOMBSTONE_FILE_COL))
            .select(TOMBSTONE_FILE_COL, ROWID_COL)
        )
        if part.height:
            parts.append(part)
            p.add("delete_rows_matched", part.height)

    if not parts:
        return empty_delete_pairs()
    return polars.concat(parts, how="vertical")


# =========================
# Pushdown overwrite resolution (DuckDB probe, polars fallback)
# =========================
#
# The legacy path (``filter_stale_incoming_rows`` + ``identify_deleted_rowids``)
# reads EVERY overlapping data file FULLY (all columns, all rows) into polars,
# then group/join over the whole table — cost O(table size), independent of how
# few rows are actually written.  ``resolve_overwrite_writes`` replaces both with
# ONE column-projected DuckDB ``parquet_scan`` that reads only the key /
# ``__rowid__`` / newer-than columns and only the rows whose key matches an
# incoming key (null-safe SEMI JOIN), then derives both results in-memory from
# that small matched set.  The two legacy functions are retained as the exact
# semantic oracle and the fallback for any environment/schema the probe can't
# handle.


def _storage_duckdb_path(storage, key: str, force_presign: bool = False) -> str:
    """Resolve a storage key to a path string DuckDB can read directly.

    Mirrors the read path's ``DataEstimator._to_duckdb_path``: DuckDB cannot read
    a private object-store file unless the URL is **presigned**, so when
    ``SUPERTABLE_DUCKDB_PRESIGNED`` is set (or *force_presign* is True — used by
    the probe's reactive retry after an HTTP/auth error) the bare object key is
    signed via ``storage.presign(key)``.  Otherwise object stores expose
    ``to_duckdb_path`` (→ ``s3://``/``http(s)://``); local storage has none, so
    the on-disk path is already DuckDB-readable and returned unchanged.  Anything
    already a URL passes through untouched (presign takes a key, never a URL).
    """
    if not key:
        return key

    # Proactive (or forced) presign — sign the bare object key, never a URL.
    if (force_presign or settings.SUPERTABLE_DUCKDB_PRESIGNED) and "://" not in key:
        presign_fn = getattr(storage, "presign", None)
        if callable(presign_fn):
            try:
                url = presign_fn(key)
                if isinstance(url, str) and url:
                    return url
            except Exception as e:
                logging.debug(f"[write-probe] presign failed for {key}: {e}")

    if "://" in key:
        return key
    fn = getattr(storage, "to_duckdb_path", None)
    if callable(fn):
        try:
            url = fn(key)
            if isinstance(url, str) and url:
                return url
        except NotImplementedError:
            pass
        except Exception as e:
            logging.debug(f"[write-probe] to_duckdb_path failed for {key}: {e}")
    return key


# Error substrings that signal an unsigned/expired object-store read which a
# presigned URL can fix.  Mirrors create_reflection_view_with_presign_retry so
# the write-side probe retries the same way the read path does.
_PRESIGN_RETRY_TOKENS = (
    "HTTP Error", "HTTP GET error", "301", "Moved Permanently",
    "AccessDenied", "SignatureDoesNotMatch", "403", "400",
)


def _duckdb_probe_overlap_matches(
        overlap_true_files: List[Tuple[str, int]],
        overwrite_columns: List[str],
        newer_than_col: Optional[str],
        incoming_keys: polars.DataFrame,
        profiler: Optional[Profiler] = None,
) -> Optional[polars.DataFrame]:
    """Column-projected pushdown probe over the overlapping data files.

    Runs one ``parquet_scan`` (union_by_name, ranged GETs, row-group skipping)
    null-safe ``SEMI JOIN``-ed against the unique *incoming_keys*, projecting only
    ``__rowid__`` + the overwrite columns (+ *newer_than_col* when given) plus the
    source ``filename``.  Returns a polars frame with columns ``__file__`` (the
    original storage key), ``__rowid__``, the overwrite columns and the
    newer-than column — i.e. every existing row whose key matches an incoming
    key.  Returns ``None`` on any failure or unsupported schema (e.g. a referenced
    column absent from EVERY candidate file → DuckDB binder error), signalling the
    caller to fall back to the polars full-read path.
    """
    p = profiler or get_null_profiler()
    if not overlap_true_files or not overwrite_columns:
        return None

    try:
        import duckdb  # noqa: F401  (imported for availability check / errors)
        from supertable.engine.engine_common import (
            get_pooled_duckdb_connection,
            configure_httpfs_and_s3,
            escape_parquet_path,
            quote_identifier,
        )
    except Exception as e:
        logging.info(f"[write-probe] duckdb unavailable, using polars path: {e}")
        return None

    storage = _get_storage()
    file_keys = [fk for fk, _sz in overlap_true_files]

    def _resolve(force_presign: bool):
        """Resolve keys → (duck_paths, {duck_path: original_key}).

        When *force_presign* (or SUPERTABLE_DUCKDB_PRESIGNED) is set, the paths
        are presigned URLs; the map still keys on the exact string handed to
        DuckDB so its returned ``filename`` resolves back to the storage key.
        """
        d2k: Dict[str, str] = {}
        paths: List[str] = []
        for k in file_keys:
            dp = _storage_duckdb_path(storage, k, force_presign=force_presign)
            d2k[dp] = k
            paths.append(dp)
        return paths, d2k

    # Proactive: honours SUPERTABLE_DUCKDB_PRESIGNED exactly like the read path.
    duck_paths, duck_to_key = _resolve(force_presign=False)

    # Each column is given back under the name it is asked by.  DuckDB finds
    # a column without regard to the case of A to Z and names what it returns
    # as the first file it is handed spells it: asked for "v" of files that
    # spell it "V", it returned a column "V", which was no version column to
    # what follows, and a stale row replaced a newer one.  The files come in
    # the order of a set, so with both spellings among them the name was one
    # or the other from run to run.
    def as_asked(column: str) -> str:
        quoted = quote_identifier(column)
        return f"src.{quoted} AS {quoted}"

    select_cols = ["filename", as_asked(ROWID_COL)]
    select_cols += [as_asked(c) for c in overwrite_columns if c != ROWID_COL]
    if newer_than_col and newer_than_col != ROWID_COL and newer_than_col not in overwrite_columns:
        select_cols.append(as_asked(newer_than_col))
    join_cond = " AND ".join(
        f"src.{quote_identifier(c)} IS NOT DISTINCT FROM k.{quote_identifier(c)}"
        for c in overwrite_columns
    )
    ik_name = f"__st_ik_{uuid.uuid4().hex}"

    def _run(paths):
        files_sql = ", ".join(f"'{escape_parquet_path(dp)}'" for dp in paths)
        sql = (
            f"SELECT {', '.join(select_cols)} "
            f"FROM parquet_scan([{files_sql}], union_by_name=TRUE, "
            f"filename=TRUE, hive_partitioning=FALSE) AS src "
            f"SEMI JOIN {ik_name} AS k ON {join_cond}"
        )
        logging.debug(
            f"[write-probe] duckdb scan: {len(paths)} file(s), "
            f"project={select_cols}, semi-join on {incoming_keys.height} key(s)"
        )
        with p.span("io.duckdb_probe"):
            return con.execute(sql).pl()

    con = None
    try:
        # Reuse this thread's pooled connection (cold-built exactly like the
        # read path: same pragmas, pinned home_directory so the probe never
        # falls back to the OS home, which is absent under a restricted service
        # user).  The pool re-applies httpfs/S3 for remote paths, so a warm
        # connection is configured for the current probe's object store.
        con = get_pooled_duckdb_connection(temp_dir="write_probe", for_paths=duck_paths)
        con.register(ik_name, incoming_keys.to_arrow())
        try:
            matched = _run(duck_paths)
        except Exception as e:
            # Reactive presign fallback — mirrors the read path's
            # create_reflection_view_with_presign_retry: a private object store
            # rejects an unsigned/expired read (403 / AccessDenied /
            # SignatureDoesNotMatch / HTTP …); presign the keys and retry once.
            msg = str(e)
            if getattr(storage, "presign", None) and any(
                tok in msg for tok in _PRESIGN_RETRY_TOKENS
            ):
                logging.warning(f"[write-probe] presign fallback after: {msg}")
                duck_paths, duck_to_key = _resolve(force_presign=True)
                configure_httpfs_and_s3(con, duck_paths)
                matched = _run(duck_paths)
            else:
                raise
    except Exception as e:
        logging.info(f"[write-probe] probe failed, using polars path: {e}")
        return None
    finally:
        if con is not None:
            # Return the connection to the thread-local pool (do NOT close it);
            # only drop the per-probe registered relation so the uuid-named
            # keys table can't accumulate across reuses.
            try:
                con.unregister(ik_name)
            except Exception:
                pass

    if matched is None or "filename" not in matched.columns:
        return None
    # Restore the original storage key (DuckDB's ``filename`` is the path we
    # passed in) as __file__ via a join so the tombstone stores keys, not URLs.
    map_df = polars.DataFrame(
        {"filename": list(duck_to_key.keys()),
         TOMBSTONE_FILE_COL: list(duck_to_key.values())}
    )
    matched = matched.join(map_df, on="filename", how="left").drop("filename")
    if matched.get_column(TOMBSTONE_FILE_COL).null_count() > 0:
        # A returned filename did not map back — refuse to emit ambiguous
        # tombstones; let the caller fall back to the polars path.
        logging.info("[write-probe] unmapped filename in probe result; using polars path")
        return None
    p.add("probe_files", len(duck_paths))
    p.add("probe_rows_matched", int(matched.height))
    logging.debug(
        f"[write-probe] duckdb scan matched {matched.height} existing row(s) "
        f"across {len(duck_paths)} file(s) (only key/__rowid__ columns read, "
        f"row groups skipped by footer min/max)"
    )
    return matched


def _align_keys_to_incoming(
        matched: polars.DataFrame,
        incoming_df: polars.DataFrame,
        overwrite_columns: List[str],
        newer_than_col: Optional[str],
) -> polars.DataFrame:
    """Cast probe-result key / newer-than columns to the incoming df's dtypes.

    DuckDB → Arrow → polars round-trips can yield a different (if compatible)
    dtype than the in-memory incoming frame; polars joins/comparisons want
    matching dtypes.  Casts are best-effort; an unrepresentable cast raises and
    the caller falls back to the polars path.
    """
    casts = []
    for c in overwrite_columns:
        if c in matched.columns and c in incoming_df.columns:
            if matched.schema[c] != incoming_df.schema[c]:
                if c in (ROWID_COL, TIMESTAMP_COL):
                    raise TypeError(f"The scan cannot cast the system column {c!r} to a key type.")
                casts.append(polars.col(c).cast(incoming_df.schema[c]))
    if newer_than_col and newer_than_col in matched.columns and newer_than_col in incoming_df.columns:
        if matched.schema[newer_than_col] != incoming_df.schema[newer_than_col]:
            if newer_than_col in (ROWID_COL, TIMESTAMP_COL):
                raise TypeError(f"The scan cannot cast the system column {newer_than_col!r} to a version type.")
            casts.append(polars.col(newer_than_col).cast(incoming_df.schema[newer_than_col]))
    return matched.with_columns(casts) if casts else matched


def _derive_stale_and_deletes(
        incoming_df: polars.DataFrame,
        matched: polars.DataFrame,
        overwrite_columns: List[str],
        newer_than_col: Optional[str],
        profiler: Optional[Profiler] = None,
        dead_rowids=None,
        without_rowid: Optional[List[Tuple[str, int]]] = None,
) -> Tuple[polars.DataFrame, List[Tuple[str, int]]]:
    """Derive (filtered incoming df, delete pairs) from the probe's matched rows.

    Mirrors the legacy two-function semantics exactly:
      * stale filter — drop incoming rows whose newer-than value is <= the max
        existing value for that key (null existing max ⇒ new/legacy key ⇒ keep);
        skipped entirely when *newer_than_col* is falsy;
      * delete pairs — ``(file, __rowid__)`` of existing rows matched by the
        SURVIVING incoming keys (null-safe), so stale rows tombstone nothing and
        rows without a ``__rowid__`` (legacy files) are dropped.
    """
    p = profiler or get_null_profiler()
    matched = _align_keys_to_incoming(matched, incoming_df, overwrite_columns, newer_than_col)

    if newer_than_col and newer_than_col not in matched.columns:
        # The scan was asked for the version column and names every column
        # as it is asked: without it here nothing would be filtered, and
        # every incoming row would be taken for newer.  The caller leaves
        # the write to the join.
        raise KeyError(
            f"the scan returned no column {newer_than_col!r} to compare versions by")
    if newer_than_col:
        # Dead rows carry no watermark (AUDIT_BUGS M1).  Applied to the
        # aggregation only: the delete pairs below are derived from the
        # unfiltered set, where an already-tombstoned rowid is harmless and is
        # de-duplicated by the writer anyway.
        with p.span("newer_than.drop_tombstoned"):
            live = _drop_tombstoned(matched, dead_rowids)
        # Under a name no incoming column has: see ``filter_stale_incoming_rows``.
        # With a version column called ``__existing_max__`` the join kept the
        # incoming column under that name, nothing was newer than itself, and
        # every incoming row was dropped, a new key's row among them.
        greatest = _unused_column_name(incoming_df.columns, "__existing_max__")
        with p.span("newer_than.group_agg"):
            existing_max = live.group_by(overwrite_columns).agg(
                _greatest_version(
                    newer_than_col, live.schema[newer_than_col], incoming_df.schema[newer_than_col],
                )
                .alias(greatest)
            )
        with p.span("newer_than.join_filter"):
            # nulls_equal=True keeps this consistent with the null-safe delete
            # semi-join below and the polars fallback oracle.
            joined = incoming_df.join(
                existing_max, on=overwrite_columns, how="left", nulls_equal=True
            )
            filtered = joined.filter(
                polars.col(greatest).is_null()
                | _is_newer(
                    polars.col(newer_than_col), polars.col(greatest),
                    joined.schema[newer_than_col], joined.schema[greatest], column=newer_than_col,
                )
            ).drop(greatest)
    else:
        filtered = incoming_df

    pairs = empty_delete_pairs()
    if ROWID_COL in matched.columns:
        surviving_keys = filtered.select(overwrite_columns).unique()
        with p.span("delete.semi_join"):
            matched_surviving = matched.join(
                surviving_keys, on=overwrite_columns, how="semi", nulls_equal=True
            )
        if without_rowid is not None:
            # Matched rows no pair can name: counted for the caller to refuse.
            nameless = int(matched_surviving.get_column(ROWID_COL).null_count())
            if nameless:
                without_rowid.append(("", nameless))
        pairs = as_delete_pairs(
            matched_surviving.select([TOMBSTONE_FILE_COL, ROWID_COL]).drop_nulls()
        )
        p.add("delete_rows_matched", pairs.height)
    elif without_rowid is not None and matched.height:
        # Only files from before row ids were matched.
        nameless = matched.join(
            filtered.select(overwrite_columns).unique(),
            on=overwrite_columns, how="semi", nulls_equal=True,
        ).height
        if nameless:
            without_rowid.append(("", int(nameless)))
    return filtered, pairs


# ---------------------------------------------------------------------------
# Where the scan may stand in for the join
# ---------------------------------------------------------------------------
# The rows a keyed write replaces are found by a join here (polars), or, with
# ``SUPERTABLE_DUCKDB_WRITE_PROBE``, by one scan of the candidate files in
# DuckDB, which reads only the key columns and skips row groups.  The scan is
# a faster way to the same rows, and it is that only where the two compare
# alike.  They did not everywhere:
#
#   * DuckDB holds a timestamp with a zone in microseconds.  A key or a
#     version of ``Datetime("ns", zone)`` was matched cut to the microsecond:
#     a delete of T + 1 ns deleted nothing, a delete of T took T + 1 ns with
#     it, and an older version replaced a newer one.
#   * The scan gives a column one type over the files it is handed
#     (``union_by_name``).  Where the files do not agree about a key's type,
#     that type, and with it what matches, depended on which files the
#     statistics had left: a whole number 16777217 beside a FLOAT file was
#     compared as a FLOAT, a timestamp beside a text file as text, a
#     timestamp without a zone beside a zoned one in the session's zone.
#   * An incoming key of another type than the files' was coerced by the
#     scan and refused by the join.
#
# So the scan is used only where the statistics show that every candidate
# file holds each key and version column in the one kind the incoming frame
# has it in, and that kind is one DuckDB holds exactly.  In every other case
# the join decides, as it does with the probe off: both give the same rows,
# or the same refusal.

# ---------------------------------------------------------------------------
# Files described before the exact type, told by the scan
# ---------------------------------------------------------------------------
# A file described before ``exact_type`` was recorded says of a timestamp only
# that it is one, and of a DECIMAL only that it is one: not the unit, the
# zone, the precision or the scale, which are what the scan and the join
# disagree about.  Left to the join for that reason, every keyed write to a
# table written before the change lost the scan, for as long as its files are
# not rewritten: an upsert of 100 keys with ``newer_than`` on a timestamp went
# from 145 ms to 636 ms over forty files on a local disk, and over an object
# store the join downloads every candidate file whole.
#
# So such a file is asked what its key and version columns are, once: by the
# engine that is about to scan it, which reads the footers of many files at
# a time and of each no more than the footer (``parquet_schema``).  What it
# says is turned into the text ``_exact_leaf_type`` makes, strictly: a
# description that is not understood to the letter is no description, and
# the file is then left to the join as before.  The answer is kept by the
# process, and the write that learned it puts it into the statistics, so
# that a file is asked once and not once a process.

#: ``file path -> {column: exact type or None}``, as the scan told it.
_KINDS_TOLD_BY_THE_SCAN: "OrderedDict[str, Dict[str, Optional[str]]]" = OrderedDict()
_KINDS_TOLD_BY_THE_SCAN_MAX_FILES = 65536
#: What was told and is not in a statistics file yet: ``file path ->
#: {column: exact type}`` (``build_stats_file`` takes it from here).
_KINDS_TO_RECORD: "OrderedDict[str, Dict[str, str]]" = OrderedDict()
_KINDS_TO_RECORD_MAX_FILES = 16384
_KINDS_TOLD_LOCK = threading.Lock()

_SCAN_PHYSICAL_TYPES = frozenset((
    "BOOLEAN", "INT32", "INT64", "INT96", "FLOAT", "DOUBLE", "BYTE_ARRAY", "FIXED_LEN_BYTE_ARRAY"))
_SCAN_WHOLE_NUMBERS = {
    "INT_8": "INT(8,signed)", "INT_16": "INT(16,signed)", "INT_32": "INT(32,signed)", "INT_64": "INT(64,signed)",
    "UINT_8": "INT(8,unsigned)", "UINT_16": "INT(16,unsigned)", "UINT_32": "INT(32,unsigned)",
    "UINT_64": "INT(64,unsigned)",
}
_SCAN_TIME_TYPE = re.compile(
    r"^(Timestamp|Time)Type\(isAdjustedToUTC=([01]), unit=TimeUnit\("
    r"MILLIS=(<null>|MilliSeconds\(\)), MICROS=(<null>|MicroSeconds\(\)), NANOS=(<null>|NanoSeconds\(\))\)\)$")
_SCAN_TIME_UNITS = ("milliseconds", "microseconds", "nanoseconds")


def _exact_type_told_by_the_scan(physical, length, converted, scale, precision, logical) -> Optional[str]:
    """One row of DuckDB's ``parquet_schema`` as the text ``_exact_leaf_type``
    makes of the same column, or ``None`` when it is not understood to the
    letter.  Only what a file's schema says outright is taken: a column
    named by an older, converted type alone is not."""
    physical = str(physical or "").upper()
    if physical not in _SCAN_PHYSICAL_TYPES:
        return None
    if physical == "FIXED_LEN_BYTE_ARRAY":
        try:
            text = f"{physical}({int(length)})"
        except (TypeError, ValueError):
            return None
    else:
        text = physical
    logical = str(logical or "")
    converted = str(converted or "").upper()
    if not logical:
        return text if not converted else None
    if logical == "StringType()":
        return f"{text} STRING" if converted == "UTF8" else None
    if logical == "DateType()":
        return f"{text} DATE" if converted == "DATE" else None
    if logical.startswith("IntType("):
        whole = _SCAN_WHOLE_NUMBERS.get(converted)
        return f"{text} {whole}" if whole else None
    if logical.startswith("DecimalType("):
        if converted != "DECIMAL" or precision is None or scale is None:
            return None
        if logical != f"DecimalType(scale={int(scale)}, precision={int(precision)})":
            return None
        return f"{text} DECIMAL({int(precision)},{int(scale)})"
    found = _SCAN_TIME_TYPE.match(logical)
    if found:
        units = [unit for unit, said in zip(_SCAN_TIME_UNITS, found.groups()[2:]) if said != "<null>"]
        if len(units) != 1:
            return None
        zone = "utc" if found.group(2) == "1" else "local"
        return f"{text} {found.group(1).upper()}({units[0]},{zone})"
    return None


def _columns_told_by_the_scan(rows: List[tuple]) -> Optional[Dict[str, Optional[str]]]:
    """The columns of one file from its ``parquet_schema`` rows, ``(name,
    type, type_length, num_children, converted_type, scale, precision,
    logical_type)`` in the order of the schema: ``column -> exact type`` for
    every column that is not nested.  ``None`` when the rows are not one
    schema from its root to its last leaf, or two columns have one name."""
    if not rows or not rows[0][3]:
        return None
    told: Dict[str, Optional[str]] = {}
    at = 1

    def passed_over(start: int) -> Optional[int]:
        """The row after the node at *start* and everything inside it."""
        if start >= len(rows):
            return None
        after = start + 1
        for _child in range(int(rows[start][3] or 0)):
            after = passed_over(after)
            if after is None:
                return None
        return after

    for _column in range(int(rows[0][3])):
        if at >= len(rows):
            return None
        name, physical, length, children, converted, scale, precision, logical = rows[at]
        if children:
            after = passed_over(at)                  # a nested column: not told
            if after is None:
                return None
            at = after
            continue
        if name is None or name in told:
            return None
        told[str(name)] = _exact_type_told_by_the_scan(physical, length, converted, scale, precision, logical)
        at += 1
    return told if at == len(rows) else None


def _describe_by_the_scan(
        files: List[str],
        profiler: Optional[Profiler] = None,
) -> Optional[Dict[str, Dict[str, Optional[str]]]]:
    """``file -> {column: exact type or None}`` for the columns of *files*
    that are not nested, read from the files' footers by DuckDB.  A file
    whose description is not understood is not in the answer; ``None`` when
    the engine cannot be asked at all."""
    p = profiler or get_null_profiler()
    if not files:
        return {}
    try:
        from supertable.engine.engine_common import (
            get_pooled_duckdb_connection,
            configure_httpfs_and_s3,
            escape_parquet_path,
        )
    except Exception as e:
        logging.info(f"[write-probe] duckdb unavailable, files not described: {e}")
        return None
    storage = _get_storage()

    def _resolve(force_presign: bool):
        d2k: Dict[str, str] = {}
        paths: List[str] = []
        for k in files:
            dp = _storage_duckdb_path(storage, k, force_presign=force_presign)
            d2k[dp] = k
            paths.append(dp)
        return paths, d2k

    def _run(con, paths):
        files_sql = ", ".join(f"'{escape_parquet_path(dp)}'" for dp in paths)
        with p.span("io.duckdb_describe"):
            return con.execute(
                "SELECT file_name, name, type, type_length, num_children, converted_type, "
                f"scale, precision, logical_type FROM parquet_schema([{files_sql}])").fetchall()

    try:
        duck_paths, duck_to_key = _resolve(force_presign=False)
        con = get_pooled_duckdb_connection(temp_dir="write_probe", for_paths=duck_paths)
        try:
            rows = _run(con, duck_paths)
        except Exception as e:
            msg = str(e)
            if getattr(storage, "presign", None) and any(tok in msg for tok in _PRESIGN_RETRY_TOKENS):
                duck_paths, duck_to_key = _resolve(force_presign=True)
                configure_httpfs_and_s3(con, duck_paths)
                rows = _run(con, duck_paths)
            else:
                raise
    except Exception as e:
        logging.info(f"[write-probe] the files could not be described, using the polars path: {e}")
        return None

    out: Dict[str, Dict[str, Optional[str]]] = {}
    for name, its_rows in _schema_rows_of_each_file(rows).items():
        key = duck_to_key.get(name)
        if key is None:
            continue
        told = _columns_told_by_the_scan(its_rows)
        if told is not None:
            out[key] = told
    p.add("probe_files_described", len(out))
    return out


def _schema_rows_of_each_file(rows: List[tuple]) -> Dict[str, List[tuple]]:
    """The rows of a ``parquet_schema`` answer by the file they are of,
    without the file's name.

    The rows of a file come in the order of its schema; the files come in
    any order, and the rows of two of them are not taken to alternate: a
    file whose rows are not all together is left out, and is then not
    described."""
    of_file: Dict[str, List[tuple]] = {}
    closed: Set[str] = set()
    broken: Set[str] = set()
    last = None
    for row in rows:
        name = row[0]
        if name != last:
            if last is not None:
                closed.add(last)
            if name in closed:
                broken.add(name)
            last = name
        of_file.setdefault(name, []).append(tuple(row[1:]))
    return {name: its_rows for name, its_rows in of_file.items() if name not in broken}


def _kinds_told_by_the_scan(
        files: List[str],
        columns: List[str],
        profiler: Optional[Profiler] = None,
) -> Optional[Dict[str, Dict[str, Optional[str]]]]:
    """``file -> {column: exact type or None}`` for *columns* of *files*,
    from what this process was told before and, for the rest, from the scan
    (``_describe_by_the_scan``).  A column a file does not have, has nested,
    or has in a way that is not understood is ``None``.  ``None`` altogether
    when the engine cannot be asked."""
    answer: Dict[str, Dict[str, Optional[str]]] = {}
    unknown: List[str] = []
    with _KINDS_TOLD_LOCK:
        for file in files:
            known = _KINDS_TOLD_BY_THE_SCAN.get(file)
            if known is not None and all(c in known for c in columns):
                _KINDS_TOLD_BY_THE_SCAN.move_to_end(file)
                answer[file] = known
            else:
                unknown.append(file)
    if not unknown:
        return answer
    described = _describe_by_the_scan(unknown, profiler=profiler)
    if described is None:
        return None
    with _KINDS_TOLD_LOCK:
        for file in unknown:
            told = described.get(file)
            # Kept for the columns that were asked for: a table has many
            # more, and a process many files.
            kept = dict(_KINDS_TOLD_BY_THE_SCAN.get(file) or {})
            kept.update({c: (told.get(c) if told is not None else None) for c in columns})
            _KINDS_TOLD_BY_THE_SCAN[file] = kept
            _KINDS_TOLD_BY_THE_SCAN.move_to_end(file)
            answer[file] = kept
            if told:
                # What was asked for and told is put into the statistics by
                # the write that asked (``_with_the_kinds_the_scan_told``).
                to_record = {c: told[c] for c in columns if told.get(c)}
                if to_record:
                    waiting = dict(_KINDS_TO_RECORD.get(file) or {})
                    waiting.update(to_record)
                    _KINDS_TO_RECORD[file] = waiting
                    _KINDS_TO_RECORD.move_to_end(file)
        while len(_KINDS_TOLD_BY_THE_SCAN) > _KINDS_TOLD_BY_THE_SCAN_MAX_FILES:
            _KINDS_TOLD_BY_THE_SCAN.popitem(last=False)
        while len(_KINDS_TO_RECORD) > _KINDS_TO_RECORD_MAX_FILES:
            _KINDS_TO_RECORD.popitem(last=False)
    return answer


def _with_the_kinds_the_scan_told(combined: polars.DataFrame) -> polars.DataFrame:
    """*combined*, a statistics frame about to be written, with the exact
    type filled in where a row has none and the scan told it
    (``_KINDS_TO_RECORD``); what is filled in is no longer waiting.

    Only a column that is not nested is filled in, and only where the row's
    own two type names agree with the text: the row and the text are of the
    same file, read at two times by two readers."""
    if not _KINDS_TO_RECORD or combined.height == 0 or "exact_type" not in combined.columns:
        return combined
    try:
        described = set(combined.get_column(STATS_FILE_PATH_COL).unique().to_list())
        with _KINDS_TOLD_LOCK:
            ready = {file: told for file, told in _KINDS_TO_RECORD.items() if file in described}
            for file in ready:
                del _KINDS_TO_RECORD[file]
        if not ready:
            return combined
        files: List[str] = []
        names: List[str] = []
        texts: List[str] = []
        for file, told in ready.items():
            for name, text in told.items():
                files.append(file)
                names.append(name)
                texts.append(text)
        learned = polars.DataFrame({
            STATS_FILE_PATH_COL: polars.Series(files, dtype=combined.schema[STATS_FILE_PATH_COL]),
            "column_name": polars.Series(names, dtype=combined.schema["column_name"]),
            "__told__": polars.Series(texts, dtype=polars.Utf8),
        })
        # A name that is in a file twice (a column and a nested field of the
        # same dotted name) is not filled in: which row is the column is
        # what the text was to say.
        once = (polars.col("column_name").count().over(STATS_FILE_PATH_COL, "row_group_id", "column_name") == 1)
        agrees = polars.col("__told__").str.starts_with(polars.col("physical_type").fill_null(""))
        filled = combined.join(
            learned, on=[STATS_FILE_PATH_COL, "column_name"], how="left", maintain_order="left",
        ).with_columns(
            polars.when(polars.col("exact_type").is_null() & polars.col("__told__").is_not_null() & once & agrees)
            .then(polars.col("__told__")).otherwise(polars.col("exact_type")).alias("exact_type")
        ).drop("__told__")
        return filled.select(combined.columns)
    except _KEY_VALUES_FAILURES as e:
        logging.debug(f"[stats] what the scan told of the files' types was not recorded: {e}")
        return combined


# ---------------------------------------------------------------------------
# A key column of a file described before the exact type, and the join
# ---------------------------------------------------------------------------
# "A file whose key the join would refuse is not ruled out before it" was
# asked of the exact type alone, and a file described before that was
# recorded has none: it was ruled out by its bounds as before, and the write
# then met the join's refusal or not by where its keys lay.  Over tables an
# earlier release had described, an upsert whose key had a zone, sent to a
# table of keys without one, was refused when the key lay inside a file's
# bounds and went through when it lay outside them, leaving a key column of
# two kinds; a truth value sent to a table of whole numbers went through
# either way.
#
# What such a row does say is its physical type and the name of its logical
# type.  For most columns that is all there is to say (whole numbers of 64
# bits, text, a date), and the join is asked about that.  For a timestamp it
# leaves the unit and the zone open, for a whole number of a named width the
# width and the sign: the file is ruled out only if the join takes the key
# whichever of them the column is.  Otherwise it is left for the join, which
# reads it; the frame it is read into says what the column is, and that is
# kept and put into the statistics like what the scan tells
# (``_KINDS_TO_RECORD``), so that such a file is read for this once.

#: ``file path -> {column: (physical type, logical type)}``: the key columns
#: whose exact type the next read of the file is to tell.
_KINDS_TO_LEARN: "OrderedDict[str, Dict[str, Tuple[str, str]]]" = OrderedDict()
_KINDS_TO_LEARN_MAX_FILES = 16384


def _exact_types_a_row_may_be(column: str, physical: str, logical: str) -> Optional[Tuple[str, ...]]:
    """The exact types a statistics row without one may stand for, from its
    physical type and the name of its logical type; ``None`` when that is
    not known here (a decimal, a name with a dot in it, which may be a field
    inside a nested column, and anything else not listed)."""
    if "." in column or physical not in _SCAN_PHYSICAL_TYPES:
        return None
    if not logical:
        return (physical,)
    if logical in ("STRING", "DATE"):
        return (f"{physical} {logical}",)
    if logical == "TIMESTAMP":
        return tuple(f"{physical} TIMESTAMP({unit},{zone})"
                     for unit in _SCAN_TIME_UNITS for zone in ("utc", "local"))
    if logical == "INT":
        widths = {"INT64": (64,), "INT32": (8, 16, 32)}.get(physical, ())
        return tuple(f"{physical} INT({width},{sign})"
                     for width in widths for sign in ("signed", "unsigned")) or None
    return None


def _the_join_takes_a_file_not_told(
        file: str, column: str, physical: str, logical: str, incoming_type, asked: Dict[tuple, bool],
) -> bool:
    """Whether the join takes the key *column* of *file*, whose statistics
    row has no exact type, beside *incoming_type*, whatever the column is
    exactly.  ``False`` leaves the file for the join."""
    with _KINDS_TOLD_LOCK:
        told = (_KINDS_TOLD_BY_THE_SCAN.get(file) or {}).get(column)
    if told:
        return _the_join_takes_a_file_of(told, incoming_type, asked)
    may_be = _exact_types_a_row_may_be(column, physical, logical)
    answers = [_the_join_takes_a_file_of(text, incoming_type, asked) for text in may_be or ()]
    if answers and all(answers):
        return True
    if may_be is None or any(answers):
        # Not settled by what the row says: the read of the file will tell.
        with _KINDS_TOLD_LOCK:
            waiting = dict(_KINDS_TO_LEARN.get(file) or {})
            waiting[column] = (physical, logical)
            _KINDS_TO_LEARN[file] = waiting
            _KINDS_TO_LEARN.move_to_end(file)
            while len(_KINDS_TO_LEARN) > _KINDS_TO_LEARN_MAX_FILES:
                _KINDS_TO_LEARN.popitem(last=False)
    return False


_TIME_UNIT_NAMES = {"ms": "milliseconds", "us": "microseconds", "ns": "nanoseconds"}


def _exact_type_a_frame_tells(physical: str, logical: str, dtype) -> Optional[str]:
    """The exact type of a column whose statistics row says *physical* and
    *logical*, from the type a frame read from its file has for it: the text
    ``_exact_leaf_type`` makes.  ``None`` where the two do not settle it."""
    if logical == "TIMESTAMP" and physical == "INT64" and isinstance(dtype, polars.Datetime):
        unit = _TIME_UNIT_NAMES.get(dtype.time_unit)
        return f"INT64 TIMESTAMP({unit},{'utc' if dtype.time_zone else 'local'})" if unit else None
    if logical == "INT":
        for (width, signed), kind in _WHOLE_BY_WIDTH.items():
            if dtype == kind and physical == ("INT64" if width == 64 else "INT32"):
                return f"{physical} INT({width},{'signed' if signed else 'unsigned'})"
    return None


def _learn_kinds_from_a_frame(path: str, frame: polars.DataFrame) -> None:
    """Take from *frame*, read from the file *path*, the exact type of the
    key columns that are waiting to be told (``_KINDS_TO_LEARN``)."""
    try:
        with _KINDS_TOLD_LOCK:
            waiting = _KINDS_TO_LEARN.get(path)
            if not waiting:
                return
            learned: Dict[str, str] = {}
            for column, (physical, logical) in list(waiting.items()):
                if column not in frame.columns:
                    continue
                del waiting[column]
                text = _exact_type_a_frame_tells(physical, logical, frame.schema[column])
                if text:
                    learned[column] = text
            if not waiting:
                del _KINDS_TO_LEARN[path]
            if not learned:
                return
            kept = dict(_KINDS_TOLD_BY_THE_SCAN.get(path) or {})
            kept.update(learned)
            _KINDS_TOLD_BY_THE_SCAN[path] = kept
            _KINDS_TOLD_BY_THE_SCAN.move_to_end(path)
            to_record = dict(_KINDS_TO_RECORD.get(path) or {})
            to_record.update(learned)
            _KINDS_TO_RECORD[path] = to_record
            _KINDS_TO_RECORD.move_to_end(path)
            while len(_KINDS_TOLD_BY_THE_SCAN) > _KINDS_TOLD_BY_THE_SCAN_MAX_FILES:
                _KINDS_TOLD_BY_THE_SCAN.popitem(last=False)
            while len(_KINDS_TO_RECORD) > _KINDS_TO_RECORD_MAX_FILES:
                _KINDS_TO_RECORD.popitem(last=False)
    except Exception as e:                                  # pragma: no cover
        logging.debug(f"[stats] what the read of {path} told of its key columns was not kept: {e}")


#: The key and version types DuckDB holds as polars does.  Not a timestamp of
#: nanoseconds with a zone (cut to microseconds), not a time of day or a
#: duration (nanoseconds here), not what is compared by more than its value
#: (categories), and not a column of no type.
def _the_scan_holds(dtype) -> bool:
    if dtype in _PROBE_BIGINT_DTYPES or dtype in _PROBE_FLOAT_DTYPES:
        return True
    if dtype in (polars.UInt64, polars.Boolean, polars.Utf8, polars.Date):
        return True
    if isinstance(dtype, polars.Datetime):
        return not (dtype.time_unit == "ns" and dtype.time_zone)
    return isinstance(dtype, polars.Decimal)


_INCOMING_KINDS: Dict[tuple, Dict[str, Tuple[str, str, Optional[str]]]] = {}
_INCOMING_KINDS_MAX = 1024


def _incoming_kinds(incoming_df: polars.DataFrame, columns: List[str]) -> Dict[str, Tuple[str, str, Optional[str]]]:
    """``column -> (physical type, logical type, exact type)`` as a file
    written from *incoming_df* records them: taken from the footer of that
    file without a row."""
    # A writer hands over frames of the same columns write after write: what
    # a schema is recorded as is kept for it (the file without a row costs a
    # millisecond and a half to write and read back).
    try:
        key = tuple((c, incoming_df.schema[c]) for c in columns)
        known = _INCOMING_KINDS.get(key)
    except TypeError:
        key, known = None, None
    if known is not None:
        return dict(known)
    buffer = io.BytesIO()
    incoming_df.select(columns).clear().write_parquet(buffer)
    buffer.seek(0)
    md = pq.read_metadata(buffer)
    exact = _exact_types(md)
    kinds: Dict[str, Tuple[str, str, Optional[str]]] = {}
    for at in range(md.num_columns):
        column = md.schema.column(at)
        logical = str(getattr(column.logical_type, "type", "") or "")
        kinds[str(column.path)] = (
            str(column.physical_type or ""), "" if logical.upper() == "NONE" else logical, exact[at])
    if key is not None:
        if len(_INCOMING_KINDS) >= _INCOMING_KINDS_MAX:
            _INCOMING_KINDS.clear()
        _INCOMING_KINDS[key] = dict(kinds)
    return kinds


def _the_scan_compares_as_the_join(
        incoming_df: polars.DataFrame,
        columns: List[str],
        candidate_files: List[Tuple[str, int]],
        stored_stats_df: Optional[polars.DataFrame],
        profiler: Optional[Profiler] = None,
        kinds_seen: Optional[Dict[str, Set[tuple]]] = None,
) -> bool:
    """Whether the scan finds for *columns* what the join finds (see above).

    *stored_stats_df* is the table's statistics.  ``False`` without them, or
    when a candidate file is not described by them: what the scan would make
    of the files is then not known.

    A file described before the exact type was recorded is told apart by
    its two type names, which is all that is needed for every kind but two:
    of a timestamp and of a DECIMAL the scan is asked what the file holds
    (``_kinds_told_by_the_scan``), for the candidates, which are the files
    it would be handed.

    *kinds_seen* is what the pruning before this met in the statistics for
    each column (``prune_overlapping_files_by_stats``' *kinds_out*); with it
    for every column asked about, the rows are not filtered a second time.
    """
    try:
        if any(not _the_scan_holds(incoming_df.schema[c]) for c in columns):
            return False
        # The scan hands back each matched row with the file it is in, under
        # the name the deletion vector has for that (``__file__``).  A key or
        # a version column of that very name was returned under it instead:
        # the caller's values went into the vector as file names, no pair
        # named a file of the table, and the vector could never be drained.
        # The join takes a row's file from the file it read, not from a
        # column: such a write is left to it.
        if any(fold_column_name(str(c)) == TOMBSTONE_FILE_COL for c in columns):
            return False
        if TIMESTAMP_COL in columns or (
                ROWID_COL in columns and incoming_df.schema[ROWID_COL] != polars.Int64):
            return False
        if stored_stats_df is None or stored_stats_df.height == 0:
            return False
        described = stats_derived(
            stored_stats_df, ("described files",),
            lambda: frozenset(stored_stats_df.get_column(STATS_FILE_PATH_COL).unique().to_list()))
        candidates = [file for file, _size in candidate_files]
        if any(file not in described for file in candidates):
            return False
        incoming = _incoming_kinds(incoming_df, columns)
        if set(incoming) != set(columns):
            return False                     # a nested column among them
        # A candidate that spells one of these columns in another case of A
        # to Z.  To the scan, as to a read, it is the same column; the rows
        # below are found by the name as the frame spells it, so nothing here
        # would be asked about what that file holds under the other spelling
        # (text where the frame has whole numbers, another scale).  The join
        # binds the name file by file and is the reference: it is left the
        # write.
        bound_columns = columns if ROWID_COL in columns else [*columns, ROWID_COL]
        if _spelled_another_way(stored_stats_df, bound_columns, candidates):
            return False
        # A file that holds one of these columns as a nested one (a struct,
        # a list).  The statistics name a nested column by its leaves, each
        # under its dotted path, so the rows asked for below, which are
        # found by the column's own name, have none of such a file: nothing
        # was asked about it, the scan was handed it, and beside a version
        # column that is a struct in the file and text in the frame it
        # declared every incoming row stale, where the join refuses the
        # write.  It is left the write.
        shown = columns_shown_by_statistics(stored_stats_df)
        if shown is None:
            return False
        for column in columns:
            folded = fold_column_name(column)
            if any(text and _EXACT_TYPE_IN in text for _leaf, text in shown.columns.get(folded, ())):
                return False
            # A dotted name that does not say which column it belongs to (a
            # row from before the exact type) may be a field of this one.
            if any(name.startswith(folded + ".") for name in shown.dotted):
                return False
        kind_columns = [c for c in _KIND_COLUMNS if c in stored_stats_df.columns]

        def _recorded() -> polars.DataFrame:
            return stored_stats_df.filter(
                polars.col("column_name").is_in(columns) & (polars.col("row_group_id") == 0)
            ).select(STATS_FILE_PATH_COL, "column_name", *kind_columns)

        # The distinct kinds each column is recorded as: met by the pruning
        # before this, or taken apart here (a table's files nearly always
        # record one kind for a column, and the engine's own ``unique``
        # costs more than walking the rows of a few thousand files).
        recorded: Optional[polars.DataFrame] = None
        if kinds_seen is not None and all(c in kinds_seen for c in columns):
            seen = {(c,) + tuple(kind) for c in columns for kind in kinds_seen[c]}
        else:
            recorded = _recorded()
            names = recorded.get_column("column_name").to_list()
            said = [recorded.get_column(c).to_list() if c in recorded.columns else None for c in _KIND_COLUMNS]
            seen = {(name,) + tuple(values[at] if values is not None else None for values in said)
                    for at, name in enumerate(names)}
        # The two names do not say a timestamp's unit or zone, or a
        # DECIMAL's precision and scale, and those are what the scan and the
        # join disagree about: of such a column the scan is asked what a
        # file described before the exact type holds.
        asked = {c for c in columns
                 if isinstance(incoming_df.schema[c], (polars.Datetime, polars.Decimal))}
        ask_the_files = False
        for name, there_physical, there_logical, there in seen:
            physical, logical, exact = incoming[name]
            if there:
                if _EXACT_TYPE_IN in there:
                    continue                 # a field inside a nested column, not the key
                if there != exact:
                    return False
            elif (there_physical or "") != physical or (there_logical or "") != logical:
                # A file described before the exact type: by the two names,
                # which is what the statistics knew of it.
                return False
            elif name in asked:
                ask_the_files = True
        if not ask_the_files:
            return True
        # Asked of the candidates, the files the scan would be handed: a
        # file of the table that is not among them is not read by it.  A
        # name twice in one file (a column, and a nested field of the same
        # dotted name) is two rows here: such a file is asked like the rest,
        # and what it is told is of the column.
        if recorded is None:
            recorded = _recorded()
        untold = polars.col("column_name").is_in(list(asked)) & polars.col(STATS_FILE_PATH_COL).is_in(candidates)
        if "exact_type" in recorded.columns:
            untold = untold & (polars.col("exact_type").is_null() | (polars.col("exact_type") == ""))
        of_the_asked = recorded.filter(untold)
        if of_the_asked.height == 0:
            return True
        wanted: Dict[str, Set[str]] = {}
        for file, column in zip(of_the_asked.get_column(STATS_FILE_PATH_COL).to_list(),
                                of_the_asked.get_column("column_name").to_list()):
            wanted.setdefault(file, set()).add(column)
        told_by_the_scan = _kinds_told_by_the_scan(
            list(wanted), [c for c in columns if c in asked], profiler=profiler)
        if told_by_the_scan is None:
            return False
        for file, its_columns in wanted.items():
            known = told_by_the_scan.get(file) or {}
            for column in its_columns:
                if known.get(column) != incoming[column][2] or not incoming[column][2]:
                    return False
        return True
    except _KEY_VALUES_FAILURES as e:
        logging.debug(f"[write-probe] the files' key types could not be compared, using the polars path: {e}")
        return False


def _spelled_another_way(
        stored_stats_df: polars.DataFrame,
        columns: List[str],
        candidates: List[str],
) -> bool:
    """Whether one of the files *candidates* holds a column that is one of
    *columns* to a read (``fold_column_name``) and is spelled another way.

    The names the statistics hold are taken once for a statistics frame;
    nearly every table spells a column one way, and is answered from them
    without a look at its rows.
    """
    names = stats_derived(
        stored_stats_df, ("column names",),
        lambda: frozenset(
            name for name in stored_stats_df.get_column("column_name").unique().to_list()
            if name is not None))
    asked = set(columns)
    folded = {fold_column_name(c) for c in columns}
    others = [name for name in names if name not in asked and fold_column_name(name) in folded]
    if not others:
        return False
    return stored_stats_df.filter(
        polars.col("column_name").is_in(others)
        & polars.col(STATS_FILE_PATH_COL).is_in(candidates)
    ).height > 0


#: ``resolve_overwrite_writes`` was not told about the table's statistics.
_STATISTICS_NOT_GIVEN: Any = object()


def resolve_overwrite_writes(
        incoming_df: polars.DataFrame,
        overlapping_files: Set[Tuple[str, bool, int]],
        overwrite_columns: List[str],
        newer_than_col: Optional[str] = None,
        profiler: Optional[Profiler] = None,
        dead_rowids=None,
        without_rowid: Optional[List[Tuple[str, int]]] = None,
        statistics: Any = _STATISTICS_NOT_GIVEN,
        kinds_seen: Optional[Dict[str, Set[tuple]]] = None,
        never_ruled_out: Collection[str] = (),
        version_order=None,
        unsafe_float_files: Collection[str] = (),
        verified_float_columns: Optional[Dict[str, list[str]]] = None,
        saved_version_order=None,
) -> Tuple[polars.DataFrame, List[Tuple[str, int]]]:
    """Single-pass overwrite resolution: stale filtering + delete-vector pairs.

    Returns ``(filtered_incoming_df, delete_pairs)``.  When the DuckDB pushdown
    probe is enabled (``SUPERTABLE_DUCKDB_WRITE_PROBE``) it is computed from ONE
    probe over the overlapping files.  Falls back to the original polars
    full-read path (``filter_stale_incoming_rows`` + ``identify_deleted_rowids``)
    when the probe is disabled (the default), DuckDB is unavailable, the probe
    fails, or the file schema can't be probed — semantics are identical on both
    paths.

    *newer_than_col* falsy ⇒ no stale filtering (delete/upsert without conflict
    resolution); the incoming df is returned unchanged and every overlapping row
    matched by an incoming key is tombstoned.

    *without_rowid*, when given, receives ``(file, rows)`` for the matched
    rows that have no row id and so give no pair (see
    ``identify_deleted_rowids``): a caller that must not leave them behind
    refuses the write.

    *statistics* is the table's statistics frame, or ``None`` when it has
    none.  With it the probe is used only where it compares as the join does
    (``_the_scan_compares_as_the_join``); the writer always gives it.  A
    caller that does not is given the probe whenever the setting is on, as
    before.  *kinds_seen* is what the pruning of the same write met in those
    statistics (``prune_overlapping_files_by_stats``' *kinds_out*), or
    ``None``.
    """
    p = profiler or get_null_profiler()
    overlap_true = [(f, sz) for f, has_overlap, sz in overlapping_files if has_overlap]
    if not overlap_true or not overwrite_columns:
        return incoming_df, empty_delete_pairs()

    key_cols = [c for c in overwrite_columns if c in incoming_df.columns]
    if key_cols != list(overwrite_columns):
        # Incoming df lacks a key column → no existing row can match (mirrors the
        # polars path, which returns no pairs and filters nothing).
        return incoming_df, empty_delete_pairs()

    incoming_keys = incoming_df.select(_literal_columns(overwrite_columns)).unique()

    # The small files this process knows to hold none of these keys are not
    # candidates: neither the probe, nor the stale filter, nor the matching
    # below opens them.  With none left there is nothing to match, which is
    # what no candidate at all has always meant.
    every_overlap_true = overlap_true
    overlapping_files = drop_files_without_incoming_keys(
        overlapping_files, incoming_keys, overwrite_columns, profiler=p,
        never_ruled_out=never_ruled_out,
    )
    overlap_true = [(f, sz) for f, has_overlap, sz in overlapping_files if has_overlap]
    dropped = len(every_overlap_true) - len(overlap_true)
    if dropped:
        logging.debug(
            f"[key-values] {dropped}/{len(every_overlap_true)} overlapping file(s) "
            f"hold none of the incoming keys on {overwrite_columns} (not opened)"
        )
    if not overlap_true:
        return incoming_df, empty_delete_pairs()

    logging.debug(
        f"[write-probe] resolve: {len(overlap_true)} overlapping file(s), "
        f"{incoming_keys.height} unique incoming key(s) on {overwrite_columns}, "
        f"newer_than={newer_than_col}"
    )
    # The DuckDB pushdown probe is opt-in (SUPERTABLE_DUCKDB_WRITE_PROBE).  When
    # disabled (the default), skip it entirely and use the polars fallback below,
    # which reads only the projected key columns via the storage SDK and needs no
    # httpfs extension — the safe path for environments without one.
    matched = None
    compared = list(overwrite_columns) + (
        [newer_than_col] if newer_than_col and newer_than_col not in overwrite_columns else [])
    use_the_scan = bool(settings.SUPERTABLE_DUCKDB_WRITE_PROBE) and not any(
        _is_column_pattern(name) for name in compared
    )
    if isinstance(version_order, polars.Enum):
        use_the_scan = False
    if use_the_scan and any(
        _probe_lane_for_dtype(incoming_keys.schema[name]) == "double"
        and incoming_keys.get_column(name).is_nan().any()
        for name in overwrite_columns
    ):
        # A scan can trust old finite Parquet bounds that omit a NaN.
        use_the_scan = False
    if use_the_scan and never_ruled_out:
        use_the_scan = not any(file in never_ruled_out for file, _ in overlap_true)
    if use_the_scan and unsafe_float_files:
        # An uncertified float key can have incorrect finite bounds even
        # when the incoming key contains no NaN.
        use_the_scan = not any(file in unsafe_float_files for file, _ in overlap_true)
    if use_the_scan and statistics is not _STATISTICS_NOT_GIVEN:
        use_the_scan = (
            all(c in incoming_df.columns for c in compared)
            and _the_scan_compares_as_the_join(
                incoming_df, compared, every_overlap_true, statistics, profiler=p,
                kinds_seen=kinds_seen))
        if not use_the_scan:
            p.add("probe_left_to_the_join", 1)
    if use_the_scan:
        matched = _duckdb_probe_overlap_matches(
            overlap_true, overwrite_columns, newer_than_col, incoming_keys, profiler=p,
        )
        if matched is None and dropped:
            # The scan binds its columns by name over the files it is given:
            # a key column that only dropped files have is read as NULL from
            # the others when they are scanned together, and is no column at
            # all when they are scanned alone, so the probe fails where it
            # found rows.  Before the probe is given up it is given every
            # candidate, as it always was; what it finds then is what it
            # found.  The files read below are the ones that are left.
            p.add("probe_retry_all_files", 1)
            matched = _duckdb_probe_overlap_matches(
                every_overlap_true, overwrite_columns, newer_than_col, incoming_keys,
                profiler=p,
            )
    if matched is not None:
        try:
            noted = len(without_rowid) if without_rowid is not None else 0
            return _derive_stale_and_deletes(
                incoming_df, matched, overwrite_columns, newer_than_col, profiler=p,
                dead_rowids=dead_rowids, without_rowid=without_rowid,
            )
        except Exception as e:
            logging.warning(f"[write-probe] derive failed, using polars path: {e}")
            if without_rowid is not None:
                del without_rowid[noted:]       # counted again below

    # ---- Fallback: original polars full-read path (semantics oracle) ----
    p.add("overwrite_resolve_fallback", 1)
    # Project reads to only the columns the fallback consumes — overwrite keys
    # (+ newer-than for stale filtering) + __rowid__ (for the delete vector) —
    # so wide tables are not fully materialised into memory.  The shared
    # file_cache holds this projected union; each consumer selects its subset.
    read_columns = list(dict.fromkeys(
        list(overwrite_columns)
        + ([newer_than_col] if newer_than_col else [])
        + [ROWID_COL]
    ))
    logging.debug(
        f"[write-probe] polars full-read fallback over {len(overlap_true)} file(s), "
        f"reading only {read_columns}"
    )
    file_cache: Dict[str, polars.DataFrame] = {}
    observe_keys = None
    if verified_float_columns is not None:
        def remember_finite_columns(file, frame):
            if file not in unsafe_float_files or file in never_ruled_out:
                return
            names = [fold_column_name(name) for name in overwrite_columns
                     if name in frame.columns and frame.schema[name] in _PROBE_FLOAT_DTYPES
                     and not frame.get_column(name).is_nan().any()]
            if names:
                verified_float_columns[file] = names

        observe_keys = remember_finite_columns
    if newer_than_col:
        filtered = filter_stale_incoming_rows(
            incoming_df=incoming_df,
            overlapping_files=overlapping_files,
            overwrite_columns=overwrite_columns,
            newer_than_col=newer_than_col,
            file_cache=file_cache,
            profiler=p,
            read_columns=read_columns,
            dead_rowids=dead_rowids,
            version_order=version_order,
            observe_keys=observe_keys,
            saved_version_order=saved_version_order,
        )
    else:
        filtered = incoming_df
    pairs = identify_deleted_rowids(
        filtered, overlapping_files, overwrite_columns,
        file_cache=file_cache, profiler=p, read_columns=read_columns,
        without_rowid=without_rowid,
        observe_keys=observe_keys,
    )
    return filtered, pairs


def _partitioned_new_path(base_dir: str, alias: str) -> str:
    """Return a fresh versioned artifact path under an hour-partitioned subdir.

    Spreads immutable tombstone/stats artifacts across
    ``<base_dir>/year=YYYY/month=MM/day=DD/hour=HH/`` (UTC) so no single folder
    accumulates hundreds of thousands of files under heavy writes — which slows
    directory listing and per-file creation on object stores and real
    filesystems alike.  The partition subdir is created idempotently (a no-op
    prefix on object stores); the returned path is stored verbatim in the
    snapshot metadata, so reads are unaffected and pre-existing flat-layout
    files need no migration.
    """
    part_dir = os.path.join(base_dir, hourly_partition_subpath())
    try:
        # Direct makedirs (idempotent local, no-op object) — avoids a 404 prefix HEAD.
        _get_storage().makedirs(part_dir)
    except Exception:
        pass
    return os.path.join(part_dir, generate_filename(alias, "parquet"))


def tombstone_parts(pointer) -> List[str]:
    """Normalise a snapshot ``tombstone`` pointer to a list of part paths.

    The pointer is a LIST of immutable parts: a checkpoint base followed by
    per-write deltas.  Snapshots written before that change hold a single
    string, which is simply a one-part vector — accepted here so existing
    tables keep reading without migration.
    """
    if pointer is None:
        return []
    if isinstance(pointer, str) and pointer:
        return [pointer]
    if isinstance(pointer, (list, tuple)) and all(isinstance(part, str) and part for part in pointer):
        return list(pointer)
    raise ValueError("Invalid deletion-vector pointer. Restore the snapshot's vector metadata "
                     "before reading or modifying the table.")


# ---------------------------------------------------------------------------
# A vector the writer vouches for
# ---------------------------------------------------------------------------
# Every pair this writer puts into a deletion vector names the file its row
# was read from.  A vector that holds nothing else can be believed by name:
# as many pairs under a file's name as the file has rows is every row of the
# file (``reclaim_fully_dead_files``), with no file read to make sure.
#
# A part written by something else (an earlier library, another tool) can
# name a file for a row the file does not hold.  So the writer says which
# vector it vouches for: the snapshot records a mark of the vector's parts
# when the vector was empty, or vouched for, before the write that made
# them.  A vector whose parts are not the ones marked (a part was added or
# replaced by something that did not mark it), and one of a snapshot that
# has no mark (written before this), is not vouched for: its names are then
# checked against the files.

#: The snapshot's key for the mark of the vector the writer vouches for.
TOMBSTONE_VOUCHED_KEY = "tombstone_vouched"


def vouch_for(pointer) -> Optional[str]:
    """The mark of the vector *pointer* names (a snapshot's ``tombstone``);
    ``None`` for no vector."""
    parts = tombstone_parts(pointer)
    if not parts:
        return None
    return hashlib.sha1("\n".join(str(part) for part in parts).encode("utf-8")).hexdigest()[:16]


def vector_is_vouched_for(snapshot: Optional[Dict]) -> bool:
    """Whether the writer vouches for the deletion vector of *snapshot*:
    it has none, or its parts are the ones the snapshot marks."""
    if not isinstance(snapshot, dict):
        return False
    mark = vouch_for(snapshot.get("tombstone"))
    return mark is None or snapshot.get(TOMBSTONE_VOUCHED_KEY) == mark


def mark_the_vector(snapshot: Dict, vouched: bool) -> None:
    """Record in *snapshot* whether its deletion vector, as it stands now,
    is vouched for: *vouched* says whether it was before this write, which
    has added only pairs of its own."""
    mark = vouch_for(snapshot.get("tombstone")) if vouched else None
    if mark is None:
        snapshot.pop(TOMBSTONE_VOUCHED_KEY, None)
    else:
        snapshot[TOMBSTONE_VOUCHED_KEY] = mark


def _max_tombstone_parts() -> int:
    """Part count that triggers a checkpoint (merge parts into one base)."""
    try:
        return max(1, int(settings.SUPERTABLE_TOMBSTONE_MAX_PARTS))
    except Exception:
        return 100


def build_tombstone_file(
        tombstone_dir: str,
        prev_tombstone_path,
        new_pairs,
        compression_level: int,
        profiler: Optional[Profiler] = None,
        prev_df: Optional[polars.DataFrame] = None,
) -> Tuple[Optional[List[str]], Optional[polars.DataFrame]]:
    """Append this write's deletions to the vector as a NEW delta part.

    The vector is an append-only list of immutable two-column parquets
    (``__file__``, ``__rowid__``).  Each write adds ONE part holding only the
    rowids IT removed — it does not restate the rows every earlier write
    removed.

    That restatement was the old behaviour and it is quadratic: measured over
    100 deletes of 2,000 rows, 200,000 deletions caused 10,100,000 rows to be
    written (50x), and the cost of an identical 2,000-row delete grew from
    8.2ms to 56.6ms purely because the vector had grown.  History is not lost
    by writing deltas — it was never lost by writing full copies either, since
    every version is retained; deltas simply stop duplicating it, and older
    snapshots share the parts they already referenced.

    A checkpoint merges the parts back into a single base once there are more
    than ``SUPERTABLE_TOMBSTONE_MAX_PARTS`` of them, bounding both the part
    count and the per-query read fan-out.

    *prev_df* is the already-loaded full vector (the writer holds it to exclude
    already-tombstoned rows), so no re-read is needed to compute the union.

    Returns ``(parts, combined_df)``:
      - no new pairs → ``(previous parts, None)`` — carry-forward, no write.
      - new pairs → ``(parts, combined_df)`` where *combined_df* is the FULL
        vector (callers run threshold compaction against it without re-reading).
    """
    p = profiler or get_null_profiler()
    prev_parts = tombstone_parts(prev_tombstone_path)
    new_df = as_delete_pairs(new_pairs)
    if new_df.height == 0:
        return (prev_parts or None), None

    if prev_df is None and prev_parts:
        # required=True: refuse to build a truncated vector if the previous one
        # exists but cannot be read (it would resurrect dead rows).
        prev_df = load_tombstone_parts(prev_parts, profiler=p, required=True)
    if prev_df is not None and prev_df.height > 0 and ROWID_COL in prev_df.columns:
        combined = polars.concat(
            [prev_df.select([TOMBSTONE_FILE_COL, ROWID_COL]), new_df],
            how="vertical",
        ).unique(subset=[ROWID_COL], keep="first")
    else:
        combined = new_df.unique(subset=[ROWID_COL], keep="first")

    # Checkpoint: collapse to a single base once the parts get too numerous.
    # Cheap — it only rewrites tombstone files, never data files (that is the
    # separate, expensive drain in compact_tombstones).
    if len(prev_parts) + 1 > _max_tombstone_parts():
        base_path = _partitioned_new_path(tombstone_dir, "deleted")
        _write_df_parquet(combined, base_path, compression_level, profiler=p,
                          label="tombstone")
        p.add("tombstone_checkpoints", 1)
        p.add("tombstone_checkpoint_rows", int(combined.height))
        return [base_path], combined

    # Normal path: write ONLY this write's delta.
    delta_path = _partitioned_new_path(tombstone_dir, "deleted")
    _write_df_parquet(new_df, delta_path, compression_level, profiler=p,
                      label="tombstone")
    p.add("tombstone_delta_rows", int(new_df.height))
    return prev_parts + [delta_path], combined


def rows_the_vector_hides(
        vector: Optional[polars.DataFrame],
        resources: List[Dict],
        profiler: Optional[Profiler] = None,
) -> int:
    """How many rows of the files in *resources* the deletion *vector* hides.

    What a delete of everything reports is the rows of the table's files less
    these.  It used to be less the vector's height, and a vector can hold
    pairs that hide no row of the table: pairs that name a file the table no
    longer lists, and pairs without a file name whose row is in no file.  A
    table of six live rows and two such pairs reported four rows deleted.

    A pair that names a listed file hides a row of it, and no more of them
    than the file has rows.  A pair that names another file hides none.  A
    pair without a file name (a vector part this library did not write, or
    what a drain could not take out) says nothing of where its row is: when
    there is one, the files are asked for their row ids, which is the only
    time a file is read for this.
    """
    if vector is None or vector.height == 0 or ROWID_COL not in vector.columns:
        return 0
    rows_of = {r.get("file"): int(r.get("rows") or 0)
               for r in resources or [] if isinstance(r, dict) and r.get("file")}
    if TOMBSTONE_FILE_COL not in vector.columns:
        named, nameless = None, vector.select(ROWID_COL)
    else:
        no_name = polars.col(TOMBSTONE_FILE_COL).is_null() | (polars.col(TOMBSTONE_FILE_COL) == TOMBSTONE_NO_FILE)
        named, nameless = vector.filter(~no_name), vector.filter(no_name).select(ROWID_COL)
    hidden = 0
    if named is not None and named.height:
        counted = named.unique().group_by(TOMBSTONE_FILE_COL).agg(polars.len().alias("__n__"))
        for file, n in counted.iter_rows():
            hidden += min(int(n), rows_of.get(file, 0))
    if nameless.height:
        pairs = identify_all_rowids(list(resources or []), profiler=profiler)
        if pairs is not None and pairs.height:
            held = pairs.select(polars.col(ROWID_COL).cast(polars.Int64))
            # a row a named pair hides as well is hidden once
            if named is not None and named.height:
                held = held.join(named.select(polars.col(ROWID_COL).cast(polars.Int64)).unique(),
                                 on=ROWID_COL, how="anti")
            hidden += held.join(nameless.select(polars.col(ROWID_COL).cast(polars.Int64)).unique(),
                                on=ROWID_COL, how="semi").height
    return min(hidden, sum(rows_of.values()))


def _row_ids_of_the_files_that_may_be_dead(
        may_be_dead: Dict[str, Tuple[int, int]],
        named_by_this_write: Optional[polars.DataFrame],
        profiler: Optional[Profiler] = None,
) -> Dict[str, polars.Series]:
    """``file -> its row ids`` for the files of *may_be_dead* (``file ->
    (rows, size)``) whose row ids could be established: from the pairs this
    write made where they name as many rows as the file has, from the file
    itself otherwise.  A file that cannot be read, that has no row id column
    or a row without an id is left out."""
    p = profiler or get_null_profiler()
    known: Dict[str, polars.Series] = {}
    if named_by_this_write is not None and named_by_this_write.height \
            and TOMBSTONE_FILE_COL in named_by_this_write.columns:
        named = named_by_this_write.filter(
            polars.col(TOMBSTONE_FILE_COL).is_in(list(may_be_dead)) & polars.col(ROWID_COL).is_not_null()
        ).unique()
        for (f,), pairs in named.group_by(TOMBSTONE_FILE_COL):
            if pairs.height >= may_be_dead[f][0]:
                known[f] = pairs.get_column(ROWID_COL).cast(polars.Int64)
    for f, (_rows, size) in may_be_dead.items():
        if f in known:
            continue
        try:
            frame = _read_parquet_safe(f, profiler=p, file_size=size, columns=[ROWID_COL])
        except Exception as e:
            logging.warning(f"[reclaim] the row ids of {f} could not be read; the file is kept: {e}")
            continue
        if frame is None or ROWID_COL not in frame.columns:
            continue
        ids = frame.get_column(ROWID_COL)
        if ids.null_count() or ids.len() == 0:
            continue
        p.add("reclaim_files_asked", 1)
        known[f] = ids.cast(polars.Int64)
    return known


def reclaim_fully_dead_files(
        resources: List[Dict],
        combined_dv: polars.DataFrame,
        tombstone_dir: str,
        compression_level: int,
        profiler: Optional[Profiler] = None,
        named_by_this_write: Optional[polars.DataFrame] = None,
        names_are_true: bool = False,
        keep: Optional[Callable[[frozenset], Collection[str]]] = None,
) -> Tuple[Set[str], Optional[str], Optional[polars.DataFrame]]:
    """Drop data files whose every physical row is in the deletion-vector.

    Merge-on-read defers physical deletes to the compaction threshold, so a
    file whose rows are *all* tombstoned otherwise lingers in the snapshot —
    re-scanned by every later overwrite probe and inflating the resource list.
    Such a file is 100% dead and can be removed for free: no rewrite, just drop
    it from ``resources`` and drop its ``__rowid__``s from the vector.

    A file is fully dead when every row id it holds is in *combined_dv*.

    That used to be told by a count: as many pairs under the file's name as
    the file has rows.  A pair names a file by what the vector's part says,
    and a part this library did not write (an earlier one, another tool) can
    name a file for a row id the file does not hold, or name a row twice.
    Such a pair counted too: a file of three rows with two of them deleted
    and one such pair beside them was dropped with its live row, and the row
    the pair did hide was read again.

    So the count is believed only of a vector the writer vouches for
    (*names_are_true*: ``vector_is_vouched_for``), which is every vector this
    library built from an empty one.  Of any other it only says which files
    may be dead, and of those:

      - a file all of whose rows *named_by_this_write* names (the pairs this
        write made, from rows it read out of that very file) is dead without
        being asked: that is the write that replaces every row of a file;
      - any other is asked for its row ids (one column), and is dead when
        the vector holds them all.  A file that cannot be asked is kept: the
        next drain reads it.

    And the pairs taken out of the vector are the ones of the row ids that
    left with a file, under whichever name: a pair that names a dropped file
    for a row another file holds stays, and that row stays hidden.

    *keep* (optional) is given the files found fully dead and says which of
    them stay all the same, with the pairs that hide their rows.

    Returns ``(sunset_files, new_tombstone_path, new_dv)``:
      - nothing fully dead → ``(set(), None, None)`` — caller keeps its current
        tombstone pointer / frame unchanged;
      - some fully dead → the reclaimed file keys, plus a freshly written
        tombstone holding only the surviving rowids, or
        ``(sunset_files, None, None)`` when the vector is emptied entirely.
    """
    p = profiler or get_null_profiler()
    if combined_dv is None or combined_dv.height == 0 or not resources:
        return set(), None, None

    dead_counts = (
        combined_dv.group_by(TOMBSTONE_FILE_COL).agg(polars.len().alias("__dead__"))
    )
    dead_map = {f: int(n) for f, n in dead_counts.iter_rows()}

    may_be_dead: Dict[str, Tuple[int, int]] = {}
    for r in resources:
        if not isinstance(r, dict):
            continue
        f = r.get("file")
        rows = int(r.get("rows") or 0)
        if f and rows > 0 and dead_map.get(f, 0) >= rows:
            may_be_dead[f] = (rows, int(r.get("file_size") or 0))

    if not may_be_dead:
        return set(), None, None

    fully_dead: Set[str] = set()
    if names_are_true:
        # Every pair names the file its row is in: the count is the file's
        # dead rows, and the pairs under its name are its row ids.
        fully_dead = set(may_be_dead)
        held = combined_dv.filter(polars.col(TOMBSTONE_FILE_COL).is_in(list(fully_dead))).select(
            TOMBSTONE_FILE_COL, polars.col(ROWID_COL).cast(polars.Int64))
        ids_of = {}
    else:
        ids_of = _row_ids_of_the_files_that_may_be_dead(may_be_dead, named_by_this_write, profiler=p)
    if ids_of:
        held = polars.concat(
            [polars.DataFrame({TOMBSTONE_FILE_COL: polars.Series([f] * ids.len(), dtype=polars.Utf8),
                               ROWID_COL: ids}) for f, ids in ids_of.items()])
        alive = held.join(combined_dv.select(ROWID_COL).unique(), on=ROWID_COL, how="anti")
        with_a_live_row = set(alive.get_column(TOMBSTONE_FILE_COL).unique().to_list())
        fully_dead = {f for f in ids_of if f not in with_a_live_row}
        if with_a_live_row:
            logging.warning(
                f"[reclaim] {len(with_a_live_row)} file(s) are named by as many pairs of the deletion "
                f"vector as they have rows and hold a row it does not name; they are kept"
            )
    if keep is not None and fully_dead:
        fully_dead = fully_dead - set(keep(frozenset(fully_dead)))
    if not fully_dead:
        return set(), None, None

    # The pairs of the row ids that leave with the files, whatever file a
    # pair names for them.  A pair without a file name, and one that names a
    # dropped file for a row id it did not hold, stay.
    gone = held.filter(polars.col(TOMBSTONE_FILE_COL).is_in(list(fully_dead))).select(ROWID_COL).unique()
    survivors = combined_dv.join(gone, on=ROWID_COL, how="anti", maintain_order="left")
    if survivors.height == 0:
        return fully_dead, None, None

    new_path = _partitioned_new_path(tombstone_dir, "deleted")
    _write_df_parquet(survivors, new_path, compression_level, profiler=p, label="tombstone")
    p.add("reclaimed_dead_files", len(fully_dead))
    return fully_dead, new_path, survivors


# =========================
# Column-statistics artifact (external "stats parquet")
# =========================
#
# A per-table, immutable, versioned parquet built by reading the FOOTERS of the
# data parquet files (no data scan).  One row per (file × row_group × column).
# It mirrors the tombstone deletion-vector exactly: never overwritten, carried
# forward on each write (minus rows for sunset files, plus rows for new files),
# and referenced by the snapshot via ``stats_file`` / ``stats_rows``.  The two
# consumers (write-path overwrite/delete pruning and read-path SELECT pruning)
# use it to skip data files whose row-group min/max ranges cannot overlap a
# predicate.  ``stats_available=False`` rows are always retained by both
# consumers (decimal / unsupported / no footer stats → never used to exclude).

TIMESTAMP_COL = "__timestamp__"

# Schema (column order is significant — keep it stable, the artifact is sealed).
STATS_SCHEMA: Dict[str, polars.DataType] = {
    "file_path": polars.Utf8,
    "row_group_id": polars.Int64,
    "column_name": polars.Utf8,
    "physical_type": polars.Utf8,
    "logical_type": polars.Utf8,
    "min_bigint": polars.Int64,
    "max_bigint": polars.Int64,
    "min_double": polars.Float64,
    "max_double": polars.Float64,
    "min_timestamp": polars.Datetime("us"),
    "max_timestamp": polars.Datetime("us"),
    "min_string": polars.Utf8,
    "max_string": polars.Utf8,
    "null_count": polars.Int64,
    "row_group_rows": polars.Int64,
    # On-disk (compressed) size of this column-chunk, from the parquet footer.
    # Drives projection-aware read estimation: a query that selects N of M
    # columns scans only the selected columns' chunks, not the whole file.
    # Nullable so a stats file written before this column carries forward.
    "compressed_bytes": polars.Int64,
    "stats_available": polars.Boolean,
    "min_is_exact": polars.Boolean,
    "max_is_exact": polars.Boolean,
    # What the file's own schema says the column is, in full: the width and
    # the sign of a whole number, the unit and the zone of a timestamp, the
    # precision and the scale of a decimal, and where a nested field sits
    # (``_exact_types``).  ``physical_type`` and ``logical_type`` give two
    # names, which are the same for an INT of 8 and of 16 bits.  Added last,
    # and empty in every row written before it: such a row is read as it was
    # before the column (its file is taken to agree with the others), and a
    # library from before it drops the column when it carries the rows on.
    "exact_type": polars.Utf8,
}

STATS_FILE_PATH_COL = "file_path"

# Internal system columns never emitted into the stats artifact (they must not
# leak, same as everywhere else).
_STATS_SYSTEM_COLUMNS = {ROWID_COL, TIMESTAMP_COL}


def _logical_type_name(stat) -> str:
    """Return the parquet logical type name (e.g. ``TIMESTAMP``/``STRING``) or ``""``."""
    try:
        lt = stat.logical_type
        if lt is None:
            return ""
        name = getattr(lt, "type", None)
        if name is None or str(name).upper() == "NONE":
            return ""
        return str(name)
    except Exception:
        return ""


# ---------------------------------------------------------------------------
# What a column is, exactly (the ``exact_type`` column of the artifact)
# ---------------------------------------------------------------------------
# A reader of several files gives a column one type that all of them can be
# read as.  A read that is handed fewer files must be handed files that show
# it the same types (``_with_the_columns_of_all``), and for that the
# statistics have to tell the types apart.  The physical type and the name of
# the logical type do not: INT32 / INT is a whole number of 8 or of 16 bits,
# signed or not; INT64 / TIMESTAMP is in milli-, micro- or nanoseconds, with a
# zone or without; INT64 / DECIMAL has any precision and scale; and ``s.a`` is
# the field ``a`` of a struct ``s`` or a column whose name has a dot in it.
#
# The text is made here from the numbers and names in the file's schema and
# not from a type printed by a library: the same schema must give the same
# text whatever wrote the row, or files that agree would be taken to differ.
# Where it cannot be made it is left empty, which is what every row written
# before the column holds.

#: Between a nested leaf's own type and the steps that lead to it, in the
#: text.  A leaf's own type is type names, numbers and a few words in lower
#: case, none of them ``in``: the first of these in a text is the separator.
_EXACT_TYPE_IN = " in "

#: A step into a list's elements, a map's keys and a map's values, on the way
#: from a column to one of its leaves.  A step into a struct's field is the
#: field's name, a text, so the three cannot be taken for a name.
_INTO_LIST, _INTO_MAP_KEYS, _INTO_MAP_VALUES = 0, 1, 2


#: The texts already made, by what they were made from: a table has a
#: handful of types, and every file of it the same ones.
_EXACT_LEAF_TYPES: Dict[tuple, Optional[str]] = {}
_EXACT_LEAF_TYPES_MAX = 4096


def _exact_leaf_type(column) -> Optional[str]:
    """One leaf of a file's schema as a text: its physical type, the length of
    a fixed-length one, and its logical type with what that carries.

    ``INT32 INT(8,signed)``, ``INT64 TIMESTAMP(microseconds,utc)``,
    ``FIXED_LEN_BYTE_ARRAY(16) DECIMAL(38,9)``, ``BYTE_ARRAY STRING``,
    ``DOUBLE``.  *column* is a ``pyarrow.parquet.ColumnSchema``.  ``None``
    when the schema does not say enough to make the text.
    """
    physical = str(column.physical_type or "").upper()
    if not physical:
        return None
    logical = column.logical_type
    length = int(column.length) if physical == "FIXED_LEN_BYTE_ARRAY" else 0
    # What the logical type prints as holds all it carries; the text is made
    # from the numbers and names themselves, once for each.
    key = (physical, length, str(logical), str(getattr(column, "converted_type", "") or ""))
    try:
        return _EXACT_LEAF_TYPES[key]
    except KeyError:
        pass
    try:
        text = _exact_leaf_type_made(physical, length, logical, key[3].upper())
    except Exception:
        text = None
    if len(_EXACT_LEAF_TYPES) >= _EXACT_LEAF_TYPES_MAX:
        _EXACT_LEAF_TYPES.clear()
    _EXACT_LEAF_TYPES[key] = text
    return text


def _exact_leaf_type_made(physical: str, length: int, logical, converted: str) -> Optional[str]:
    """``_exact_leaf_type``, worked out."""
    text = f"{physical}({length})" if physical == "FIXED_LEN_BYTE_ARRAY" else physical
    name = str(getattr(logical, "type", "") or "").upper()
    if not name or name == "NONE":
        # A file from before logical types names an older, converted type at
        # most; the reader of the schema turns nearly all of them into a
        # logical type, and what is left is named as it is.
        return text if not converted or converted == "NONE" else f"{text} ~{converted}"
    if name == "INT":
        said = json.loads(logical.to_json())
        return f"{text} INT({int(said['bitWidth'])},{'signed' if said['isSigned'] else 'unsigned'})"
    if name == "DECIMAL":
        said = json.loads(logical.to_json())
        return f"{text} DECIMAL({int(said['precision'])},{int(said['scale'])})"
    if name in ("TIMESTAMP", "TIME"):
        said = json.loads(logical.to_json())
        zone = "utc" if said["isAdjustedToUTC"] else "local"
        # A timestamp named only by its converted type is read as one in UTC
        # by one reader and as one without a zone by another: not the same
        # column as one whose logical type says which.
        converted_only = ",converted" if said.get("is_from_converted_type") else ""
        return f"{text} {name}({str(said['timeUnit'])},{zone}{converted_only})"
    return f"{text} {name}"


def _steps_to_leaves(arrow_type, steps: tuple, out: List[tuple]) -> None:
    """Append to *out* the steps from a column to each of its leaves, in the
    order a file lists them: a field's name into a struct, ``_INTO_LIST`` into
    a list, ``_INTO_MAP_KEYS`` and ``_INTO_MAP_VALUES`` into a map."""
    storage = getattr(arrow_type, "storage_type", None)
    if storage is not None:                       # an extension type: what it is stored as
        arrow_type = storage
    if arrow_type.num_fields == 0:                # nothing inside: nearly every column
        out.append(steps)
    elif pa.types.is_struct(arrow_type):
        for at in range(arrow_type.num_fields):
            field = arrow_type.field(at)
            _steps_to_leaves(field.type, steps + (str(field.name),), out)
    elif pa.types.is_map(arrow_type):
        _steps_to_leaves(arrow_type.key_type, steps + (_INTO_MAP_KEYS,), out)
        _steps_to_leaves(arrow_type.item_type, steps + (_INTO_MAP_VALUES,), out)
    elif hasattr(arrow_type, "value_type") and not pa.types.is_dictionary(arrow_type):
        # every kind of list (plain, large, fixed size, the two views)
        _steps_to_leaves(arrow_type.value_type, steps + (_INTO_LIST,), out)
    else:
        out.append(steps)


def _exact_types(md) -> List[Optional[str]]:
    """The ``exact_type`` of every leaf column of a file, in footer order.

    A leaf's own type (``_exact_leaf_type``) and, for a leaf inside a nested
    column, the steps that lead to it, as JSON: ``INT64 in ["s","a"]`` for the
    field ``a`` of the struct ``s``, where a column named ``"s.a"`` is
    ``INT64``; ``INT64 in ["tags",0]`` for the elements of a list.

    *md* is the file's footer.  Its nesting is not offered leaf by leaf (a
    leaf is named by a dotted path, which is what cannot be told apart), so
    it is taken from the footer's schema as a whole and matched with the
    leaves by their number and their names; when they do not match, or
    anything else about a schema is not understood, the texts are ``None``:
    the file is then read as one written before the column.
    """
    count = int(md.num_columns)
    nothing: List[Optional[str]] = [None] * count
    try:
        schema = md.schema
        leaves: List[tuple] = []
        for field in schema.to_arrow_schema():
            _steps_to_leaves(field.type, (str(field.name),), leaves)
        if len(leaves) != count:
            return nothing
        out: List[Optional[str]] = []
        for at, steps in enumerate(leaves):
            column = schema.column(at)
            path = str(column.path)
            if all(isinstance(step, str) for step in steps):
                if ".".join(steps) != path:
                    return nothing
            elif not path.startswith(steps[0] + "."):
                return nothing
            try:
                text = _exact_leaf_type(column)
            except Exception:
                text = None
            if text is not None and len(steps) > 1:
                text += _EXACT_TYPE_IN + json.dumps(list(steps), separators=(",", ":"), ensure_ascii=True)
            out.append(text)
        return out
    except Exception:
        return nothing


def _to_us_datetime(v) -> Optional[datetime]:
    """Normalise a footer min/max into a tz-naive microsecond ``datetime``.

    ``datetime`` (tz-aware → converted to UTC wall time, tz dropped) and ``date``
    (→ midnight) are supported; anything else returns ``None`` (→ unsupported,
    stats_available stays False so the column never prunes).
    """
    if isinstance(v, datetime):
        if v.tzinfo is not None:
            v = v.astimezone(timezone.utc).replace(tzinfo=None)
        return v
    # NOTE: ``datetime`` is a subclass of ``date`` — handled above first.
    if isinstance(v, date):
        return datetime(v.year, v.month, v.day)
    return None


#: The whole numbers the ``*_bigint`` columns of the artifact hold.
_BIGINT_MIN, _BIGINT_MAX = -(2 ** 63), 2 ** 63 - 1

#: The length from which a text bound may have been cut by the writer.  Polars
#: keeps 64 bytes of a longer one, less the bytes of a character that would be
#: cut in two (the upper bound moved up so that it still bounds), and the
#: footer does not say that it did: a bound of this length or more is a bound,
#: and is not taken for a value of the column.
#:
#: That holds for the lower bound, which is the text cut off.  The upper one
#: is moved up after the cut so that it still bounds: its last character is
#: raised by one, and a last character that cannot be raised is dropped and
#: the one before it raised.  What is left can be of any length: the greatest
#: of ``'x' * 10 + '\U0010ffff' * 20`` is recorded as ``'xxxxxxxxxy'``.  So an
#: upper text bound is a value for certain only where it is the lower one as
#: well (``_route_stats_exactly``); it used to be said to be one whenever it
#: was short.
_TEXT_BOUND_CUT = 61

_EPOCH = datetime(1970, 1, 1)


def _timestamp_unit(stat) -> str:
    """The unit a TIMESTAMP column's values are stored in (``nanoseconds``,
    ``microseconds``, ``milliseconds``), or ``""`` when the footer does not
    say."""
    try:
        return str(json.loads(stat.logical_type.to_json()).get("timeUnit") or "")
    except Exception:
        return ""


def _nanosecond_bounds(stat) -> Optional[Tuple[datetime, datetime, bool, bool]]:
    """The bounds of a nanosecond TIMESTAMP column as microsecond datetimes
    that still bound it: the lower one rounded down, the upper one rounded up.

    The artifact holds microseconds.  Both bounds used to be cut to the
    microsecond below, and an upper bound below the column's greatest value
    is no bound: a file whose last row was at ``00:00:05.000000999`` was
    recorded as ending at ``00:00:05`` and ruled out for ``t > '...00:00:05'``.
    Returns ``(min, max, min is exact, max is exact)``, or ``None`` when the
    footer does not give the stored whole numbers.
    """
    try:
        lo, hi = int(stat.min_raw), int(stat.max_raw)
    except Exception:
        return None
    low, high = lo // 1000, -(-hi // 1000)
    try:
        return (_EPOCH + timedelta(microseconds=low), _EPOCH + timedelta(microseconds=high),
                lo % 1000 == 0, hi % 1000 == 0)
    except OverflowError:
        return None


def _route_stats_exactly(stat) -> Tuple[Optional[str], object, object, bool, bool]:
    """Route a footer ``Statistics`` to a typed column.

    Returns ``(category, min_val, max_val, min is exact, max is exact)`` where
    ``category`` is one of ``bigint`` / ``double`` / ``timestamp`` / ``string``
    (with normalised values), or ``(None, None, None, False, False)`` when the
    type is unsupported for pruning (decimal — lossy as double, binary, time,
    etc.) or the bounds are ones the artifact cannot hold.  Conservative: an
    unsupported type yields no usable range, so the column is never used to
    exclude a file.

    A bound is exact when it is a value the column holds.  One that is not is
    still a bound: it is at or below every value (the lower one) or at or
    above (the upper one).
    """
    nothing = (None, None, None, False, False)
    # Decimal is intentionally unsupported: routing through double is lossy and
    # could cause false negatives.
    #
    # The logical-type test runs BEFORE the bounds are read, and the order is
    # load-bearing. Polars writes a Decimal column as INT64 carrying a DECIMAL
    # logical type, and the footer advertises ``has_min_max = True`` — but
    # PyArrow cannot decode bounds in that encoding, so touching ``stat.min``
    # raises ``ArrowNotImplementedError: Cannot extract statistics for type``.
    # Reading the values only to discover we had no use for them aborted the
    # entire write: a table with one Decimal column could not be ingested at
    # all, even though the decimal data itself round-trips intact.
    logical = _logical_type_name(stat).upper()
    if logical == "DECIMAL":
        return nothing

    # Nanoseconds do not fit the artifact's microseconds: rounded outwards,
    # from the whole numbers the footer stores.
    if logical == "TIMESTAMP" and _timestamp_unit(stat) == "nanoseconds":
        rounded = _nanosecond_bounds(stat)
        if rounded is None:
            return nothing
        return ("timestamp",) + rounded

    try:
        mn, mx = stat.min, stat.max
    except Exception:
        # A bound no Python value holds: a timestamp past the year 9999 (the
        # last day of that year, in a zone west of UTC, is one in UTC), a
        # date before the year 1.  No range, as for any bound that cannot be
        # used; raised from here, it failed the write that carried the value.
        return nothing
    # Second, value-based check: an encoding may decode to Decimal without
    # declaring a DECIMAL logical type (PyArrow's FIXED_LEN_BYTE_ARRAY form
    # decodes fine, so this branch is reachable and is not dead).
    if isinstance(mn, decimal.Decimal) or isinstance(mx, decimal.Decimal):
        return nothing
    # date / timestamp → micros (datetime is a date subclass; both routed here)
    if isinstance(mn, date):
        a = _to_us_datetime(mn)
        b = _to_us_datetime(mx)
        if a is None or b is None:
            return nothing
        return "timestamp", a, b, True, True
    # bool(0/1) and all integer widths → bigint (bool is an int subclass)
    if isinstance(mn, bool):
        return "bigint", int(mn), int(mx), True, True
    if isinstance(mn, int):
        mn, mx = int(mn), int(mx)
        # An unsigned 64-bit column can hold more than the artifact's signed
        # column does.  Such a row group has no usable range; putting the
        # number into the frame raised, and the write with it.
        if not (_BIGINT_MIN <= mn <= _BIGINT_MAX and _BIGINT_MIN <= mx <= _BIGINT_MAX):
            return nothing
        return "bigint", mn, mx, True, True
    if isinstance(mn, float):
        mn, mx = float(mn), float(mx)
        if mn != mn or mx != mx:
            return nothing               # not a number: bounds nothing
        return "double", mn, mx, True, True
    if isinstance(mn, str):
        mn, mx = str(mn), str(mx)
        min_exact = len(mn.encode("utf-8", "replace")) < _TEXT_BOUND_CUT
        # The upper bound of a text is a value only where nothing says it
        # may have been moved up: see ``_TEXT_BOUND_CUT``.
        return "string", mn, mx, min_exact, min_exact and mx == mn
    # bytes / binary / anything else → unsupported
    return nothing


def _route_stats(stat) -> Tuple[Optional[str], object, object]:
    """``_route_stats_exactly`` without the two exactness answers."""
    return _route_stats_exactly(stat)[:3]


def _read_footer_metadata(path: str, profiler: Optional[Profiler] = None):
    """Read just the parquet footer (FileMetaData) for *path*, or ``None``.

    Reads the file's bytes from the active storage backend and parses only the
    footer via ``pq.read_metadata`` — no data pages are decoded.  Returns
    ``None`` on a race (file already sunset) or any read/parse error.
    """
    p = profiler or get_null_profiler()
    if not _safe_exists(path, profiler=p):
        logging.info(f"[stats] file already sunset before footer read: {path}")
        return None
    try:
        with p.span("stats.read_footer"):
            data = _get_storage().read_bytes(path)
            return pq.read_metadata(io.BytesIO(data))
    except FileNotFoundError:
        logging.info(f"[stats] file vanished before footer read: {path}")
        return None
    except Exception as e:
        logging.warning(f"[stats] failed to read footer at {path}: {e}")
        return None


def _columns_stored_as_categories(md) -> Set[str]:
    """The columns of a file that are texts stored as numbered categories (a
    polars Enum or Categorical), by what the schema kept in its footer says;
    none when that cannot be read.

    The bounds the writer records for such a column are those of its
    categories, used by a row or not: an Enum of ``a``, ``m``, ``z`` whose
    rows are all ``m`` has the bounds ``a`` and ``z``.  They bound the
    column, and neither need be a value of it.
    """
    try:
        return {field.name for field in md.schema.to_arrow_schema() if pa.types.is_dictionary(field.type)}
    except Exception:
        return set()


def _stats_rows_for_metadata(file_path: str, md) -> List[dict]:
    """Build the per-(row_group × column) stats rows for one file's footer."""
    rows: List[dict] = []
    by_category = _columns_stored_as_categories(md)
    # What each column is, exactly: a matter of the file's schema, the same
    # in every row group.
    exact_types: Optional[List[Optional[str]]] = None
    for rg in range(md.num_row_groups):
        g = md.row_group(rg)
        rg_rows = int(g.num_rows)
        if exact_types is None:
            exact_types = _exact_types(md)
        for c in range(g.num_columns):
            col = g.column(c)
            name = col.path_in_schema
            if name in _STATS_SYSTEM_COLUMNS:
                continue
            stat = col.statistics if col.is_stats_set else None
            row = {k: None for k in STATS_SCHEMA}
            row["file_path"] = file_path
            row["row_group_id"] = int(rg)
            row["column_name"] = name
            row["physical_type"] = str(col.physical_type or "")
            row["logical_type"] = _logical_type_name(stat) if stat is not None else ""
            row["exact_type"] = exact_types[c] if c < len(exact_types) else None
            # Not known when the footer has no statistics for the column: a
            # count of 0 would say that there are no NULLs.
            row["null_count"] = (
                int(stat.null_count)
                if stat is not None and stat.null_count is not None
                and getattr(stat, "has_null_count", True)
                else None
            )
            row["row_group_rows"] = rg_rows
            # On-disk (compressed) bytes of this column-chunk — the bytes a
            # projection-pushdown scan actually fetches for this column.
            try:
                tcs = col.total_compressed_size
                row["compressed_bytes"] = int(tcs) if tcs is not None else None
            except Exception:
                row["compressed_bytes"] = None
            # Whether each bound is a value of the column, or only bounds it
            # (a text cut short by the writer, a nanosecond rounded outwards).
            # Not known, and left empty, where there are no bounds.
            row["min_is_exact"] = None
            row["max_is_exact"] = None
            row["stats_available"] = False

            if stat is not None and stat.has_min_max:
                category, mn, mx, min_exact, max_exact = _route_stats_exactly(stat)
                if category == "bigint":
                    row["min_bigint"], row["max_bigint"] = mn, mx
                elif category == "double":
                    row["min_double"], row["max_double"] = mn, mx
                elif category == "timestamp":
                    row["min_timestamp"], row["max_timestamp"] = mn, mx
                elif category == "string":
                    row["min_string"], row["max_string"] = mn, mx
                # else: unsupported type → stats_available stays False
                if category is not None:
                    row["stats_available"] = True
                    if name in by_category:
                        # The bounds of its categories, not of its rows.
                        min_exact = max_exact = False
                    row["min_is_exact"], row["max_is_exact"] = bool(min_exact), bool(max_exact)
            rows.append(row)
    return rows


def _empty_stats_df() -> polars.DataFrame:
    return polars.DataFrame(schema=STATS_SCHEMA)


def _conform_stats_schema(df: polars.DataFrame) -> polars.DataFrame:
    """Project *df* onto ``STATS_SCHEMA``, adding any absent column as a typed
    all-null column.

    Lets a stats artifact written before a schema *addition* (e.g.
    ``compressed_bytes``) carry forward without a ``ColumnNotFoundError`` — the
    older rows simply get NULLs for the new column, and consumers treat NULL as
    "unknown" (falling back to whole-file sizing).  Only ever adds columns the
    schema gained; it never drops or reorders the sealed set.
    """
    missing = [name for name in STATS_SCHEMA if name not in df.columns]
    if missing:
        df = df.with_columns(
            [polars.lit(None).cast(STATS_SCHEMA[name]).alias(name) for name in missing]
        )
    return df.select(list(STATS_SCHEMA.keys()))


def extract_stats_rows(
        file_paths: List[str],
        profiler: Optional[Profiler] = None,
        footer_md_cache: Optional[Dict] = None,
        outcomes: Optional[Dict[str, str]] = None,
        described_paths: Optional[Set[str]] = None,
) -> polars.DataFrame:
    """Read the footers of *file_paths* and return their stats rows.

    One row per (file × row_group × column), excluding the internal
    ``__rowid__`` / ``__timestamp__`` columns.  Files whose footer cannot be
    read (race / corruption) are skipped.  Returns a frame with ``STATS_SCHEMA``
    (possibly empty).

    *footer_md_cache* (optional) maps a file path to a parquet ``FileMetaData``
    already parsed in memory at write time (from the exact bytes that were
    uploaded).  When a path is present its footer is reused directly, skipping a
    whole-object download; otherwise the footer is read with ranged storage I/O.

    When *outcomes* is supplied it records ``described`` or ``failed`` for every
    attempted path. A readable file with no row groups is still ``described``.
    *described_paths*, when supplied, collects each successfully read footer,
    including one that produces no user-column statistics rows.
    """
    p = profiler or get_null_profiler()
    cache = footer_md_cache or {}
    all_rows: List[dict] = []
    for path in file_paths:
        if not path:
            continue
        md = cache.get(path)
        if md is None:
            md = _read_footer_metadata(path, profiler=p)
        else:
            p.add("stats_footer_cache_hit", 1)
        if md is None:
            if outcomes is not None:
                outcomes[path] = "failed"
            continue
        try:
            rows_for_file = _stats_rows_for_metadata(path, md)
        except Exception as error:
            logging.warning(f"[stats] failed to extract footer statistics at {path}: {error}")
            if outcomes is not None:
                outcomes[path] = "failed"
            continue
        if described_paths is not None:
            described_paths.add(path)
        all_rows.extend(rows_for_file)
        if outcomes is not None:
            outcomes[path] = "described"
    if not all_rows:
        return _empty_stats_df()
    p.add("stats_rows_extracted", len(all_rows))
    return polars.DataFrame(all_rows, schema=STATS_SCHEMA)


#: How much of a table is read again in one write to describe files the
#: statistics no longer describe (``build_stats_file``): a footer is read with
#: its whole file, so the work is bounded by files and by bytes, and a table
#: larger than that is described over several writes.
#:
#: Over several writes it was not: the write that found the statistics gone
#: described this many files, and from then on there was a statistics file
#: that could be read, so nothing looked for the files it had no row for
#: until a compaction did.  A table of 301 files stayed with 257 of them
#: described.  The snapshot now records how many files a write left without
#: statistics (``STATS_NOT_DESCRIBED_KEY``), and a write that finds that
#: number goes on where the last one stopped (``build_stats_file``'s *fill*).
_STATS_REBUILD_MAX_FILES = 256
_STATS_REBUILD_MAX_BYTES = 512 << 20

#: The snapshot's key for the number of data files a write knows to be
#: without statistics; absent when it knows of none.
STATS_NOT_DESCRIBED_KEY = "stats_files_not_described"


def statistics_are_to_be_filled(snapshot: Optional[Dict]) -> bool:
    """Whether the next write to the table of *snapshot* is to look for data
    files the statistics do not describe: the snapshot says a write left
    some.

    Not for a table whose snapshot names no statistics at all.  Nothing was
    lost there, and a write does not start reading through a table that may
    be large: a compaction describes it, as before."""
    if not isinstance(snapshot, dict):
        return False
    try:
        return int(snapshot.get(STATS_NOT_DESCRIBED_KEY) or 0) > 0
    except (TypeError, ValueError):
        return True


def record_files_not_described(snapshot: Dict, left: Optional[int]) -> None:
    """Record in *snapshot* how many data files a pass over the statistics
    left without them; *left* is ``None`` when no pass was made (what the
    snapshot says then stands)."""
    if left is None:
        return
    if left > 0:
        snapshot[STATS_NOT_DESCRIBED_KEY] = int(left)
    else:
        snapshot.pop(STATS_NOT_DESCRIBED_KEY, None)


def _rows_for_files_not_described(
        described: Optional[polars.DataFrame],
        surviving: List[Tuple[str, int]],
        profiler: Optional[Profiler] = None,
) -> Tuple[Optional[polars.DataFrame], int]:
    """Statistics rows, read from the footers, for the files of *surviving*
    that *described* has no row for.

    *surviving* is ``[(path, size in bytes)]``.  Returns ``(rows or None,
    files left for another time)``: at most ``_STATS_REBUILD_MAX_FILES`` files
    and ``_STATS_REBUILD_MAX_BYTES`` are read in one call (one file always
    is).  A file whose footer cannot be read gets no rows and remains in the
    reported backlog; a valid footer with no user-column rows counts as read.
    """
    known: Set[str] = set()
    if described is not None and described.height and STATS_FILE_PATH_COL in described.columns:
        known = set(described.get_column(STATS_FILE_PATH_COL).unique().to_list())
    missing = [(path, int(size or 0)) for path, size in surviving if path and path not in known]
    if not missing:
        return None, 0
    take: List[str] = []
    taken = 0
    for path, size in missing:
        if take and (len(take) >= _STATS_REBUILD_MAX_FILES or taken + size > _STATS_REBUILD_MAX_BYTES):
            break
        take.append(path)
        taken += size
    described_paths: Set[str] = set()
    rows = extract_stats_rows(
        take, profiler=profiler, described_paths=described_paths,
    )
    described = described_paths.intersection(take)
    return (rows if rows.height else None), len(missing) - len(described)


def build_stats_file(
        stats_dir: str,
        prev_stats_path: Optional[str],
        new_rows: Optional[polars.DataFrame],
        removed_files: Optional[Set[str]],
        compression_level: int,
        profiler: Optional[Profiler] = None,
        surviving: Optional[Callable[[], List[Tuple[str, int]]]] = None,
        verify: bool = False,
        fill: bool = False,
        left_out: Optional[List[int]] = None,
) -> Tuple[Optional[str], Optional[polars.DataFrame]]:
    """Carry forward the previous stats parquet and apply this write's delta.

    The new stats parquet = (previous rows, MINUS any row whose ``file_path`` is
    in *removed_files*) + *new_rows*.  Mirrors :func:`build_tombstone_file`: each
    change writes a NEW immutable, versioned file — an existing artifact is never
    mutated.

    *surviving* returns the data files that stay in the table, as ``[(path,
    size in bytes)]``.  It is asked for when the artifact the snapshot names
    cannot be read (it is gone, or damaged): what it held is then read again
    from the footers of those files, as far as one write may
    (``_rows_for_files_not_described``).  Without it the new artifact held
    this write's files and nothing else, every file from before was left
    without statistics for good, and nothing said so.  With *verify* the same
    is done for an artifact that was read: the files it has no row for are
    looked for and described.  That costs a pass over the artifact, so it is
    what a compaction asks for and a write does not.

    *fill*: the table's snapshot says files are without statistics
    (``statistics_are_to_be_filled``).  The pass is then made by a write as
    well, also by one that brings no file and removes none, and describes as
    many more files as one write may.  *left_out*, when given, is told how
    many files a pass left without statistics (appended; nothing when no
    pass was made).

    Returns ``(stats_path, combined_df)``:
      - no new rows AND nothing removed → ``(prev_stats_path, None)`` — pure
        carry-forward; the new snapshot reuses the previous file, no rewrite.
      - otherwise → ``(new_path, combined_df)`` where ``combined_df`` is the
        full stats artifact (so the caller can record ``stats_rows`` without
        re-reading the file).
    """
    p = profiler or get_null_profiler()
    removed = set(removed_files or set())
    new_df = new_rows if new_rows is not None else _empty_stats_df()
    has_new = new_df.height > 0

    # Nothing new and nothing removed: the statistics stay the file they are,
    # unless the files they have no row for are to be looked for (*fill*,
    # *verify*).  A compaction that had nothing to merge or drain returned
    # here before it looked, so "a compaction describes them" held only for
    # one that rewrote a file.
    if not has_new and not removed and not ((fill or verify) and surviving is not None):
        return prev_stats_path, None

    # Serve the previous stats from the in-process cache: the prune phase of
    # THIS same write already loaded this exact (latest) version via
    # load_stats(allow_cache=True), so on the warm path this is a memory hit
    # with no storage round-trip.  prev_stats_path is the table's CURRENT latest
    # version here, so allow_cache=True is correct; a genuine miss falls through
    # to a fresh read (identical to the former _read_parquet_safe behaviour).
    prev_df = load_stats(prev_stats_path, allow_cache=True, profiler=p) if prev_stats_path else None
    if prev_df is not None and prev_df.height > 0 and STATS_FILE_PATH_COL in prev_df.columns:
        # Conform (not a bare select): a stats file written before a schema
        # addition lacks the new column, so add it as NULL rather than raise.
        kept_prev = _conform_stats_schema(prev_df)
        if removed:
            kept_prev = kept_prev.filter(
                ~polars.col(STATS_FILE_PATH_COL).is_in(list(removed))
            )
        if has_new:
            combined = polars.concat([kept_prev, new_df], how="vertical_relaxed")
        else:
            combined = kept_prev
    else:
        combined = new_df

    if surviving is not None and (verify or fill or (prev_stats_path and prev_df is None)):
        again, left = _rows_for_files_not_described(combined, surviving(), profiler=p)
        if left_out is not None:
            left_out.append(int(left))
        if again is not None:
            combined = polars.concat([combined, again], how="vertical_relaxed")
            p.add("stats_files_described_again", int(again.get_column(STATS_FILE_PATH_COL).n_unique()))
        elif not has_new and not removed:
            # Asked to fill, and there was nothing to add: the statistics
            # stay the file they are.
            return prev_stats_path, None
        if prev_stats_path and prev_df is None:
            logging.warning(
                f"[stats] the statistics file {prev_stats_path} could not be read; "
                f"the files it described are read again from their footers"
            )
        if left:
            logging.warning(
                f"[stats] {left} data file(s) are still without statistics under {stats_dir}; "
                f"a compaction describes them, and until then reads of the table rule no file out"
            )

    # What the scan told of files described before the exact type (see
    # "Files described before the exact type, told by the scan").
    combined = _with_the_kinds_the_scan_told(combined)

    new_path = _partitioned_new_path(stats_dir, "stats")
    _write_df_parquet(combined, new_path, compression_level, profiler=p, label="stats")
    p.add("stats_rows_total", int(combined.height))
    return new_path, combined


# ---------------------------------------------------------------------------
# The columns a table's files hold, as the statistics show them
# ---------------------------------------------------------------------------
# A snapshot's ``schema`` lists the columns a query may name, and it is to
# list a column for as long as a file of the table holds it.  Which columns
# the files hold is not in the snapshot (a file is listed with the number of
# its columns), and reading footers to find out is a read of every file.  The
# statistics have it: a row for every column of every file they describe, in
# every row group, whether or not the column has bounds (the two system
# columns aside, which are not described).
#
# A row names a leaf: a column, or a field somewhere inside a nested column,
# by its dotted path.  The column it belongs to is said by ``exact_type``
# (``... in ["s","a"]`` is the field ``a`` of the column ``s``; no ``in``:
# the row is a column of that very name, dots and all).  A row written before
# ``exact_type`` does not say: ``s.a`` is then the column ``s.a`` or a field
# of ``s``, and it is taken for either, so that neither is said to be gone.
#
# What is shown is true of the files that are described.  Whether that is
# every file of the table is for the caller to ask (``files_described``)
# before it concludes that a column is in none of them.

class ColumnsShown:
    """The columns of the files a statistics frame describes.

    ``columns``: every column a row names for certain, by the name a read
    compares (``fold_column_name``), with the leaves its rows are recorded
    as.  ``dotted``: the same for the rows that do not say which column they
    belong to (a dot in the name, and no ``exact_type``).

    A leaf is ``(column_name, exact_type)`` as the rows have them (no exact
    type: ``None``).  The name alone does not say which rows are meant:
    ``s.f`` is the name of the rows of a column ``s.f`` and of the rows of
    the field ``f`` of a struct ``s``, and only the exact type tells them
    apart.
    """

    __slots__ = ("columns", "dotted")

    def __init__(self, columns: Dict[str, Set[tuple]], dotted: Dict[str, Set[tuple]]) -> None:
        self.columns = columns
        self.dotted = dotted

    def holds(self, name: str) -> bool:
        """Whether a described file may hold the column *name*: a row names
        it, or a row that does not say where it sits is *name* or lies
        inside it."""
        folded = fold_column_name(str(name))
        if folded in self.columns:
            return True
        inside = folded + "."
        return any(leaf == folded or leaf.startswith(inside) for leaf in self.dotted)

    def not_among(self, listed) -> Set[tuple]:
        """The leaves of the rows that name no column of *listed* (names,
        compared as a read compares them): columns the files hold and
        *listed* lacks.  A row that does not say where it sits is among them
        unless it is a column of *listed* or lies inside one.  (Such a row
        that lies inside a listed column is taken to belong to it.  Where a
        table has both a nested column and, in another file described the
        same old way, a column named like one of its dotted paths, that
        second column is not found here; the footer of a file that is
        written, or read for another column, lists it.)
        """
        have = {fold_column_name(str(name)) for name in listed}
        out: Set[tuple] = set()
        for folded, recorded in self.columns.items():
            if folded not in have:
                out |= recorded
        for leaf, recorded in self.dotted.items():
            if leaf in have:
                continue
            if any(leaf.startswith(name + ".") for name in have):
                continue
            out |= recorded
        return out


def _columns_shown(stats_df: polars.DataFrame) -> ColumnsShown:
    """``columns_shown_by_statistics``, worked out of the frame."""
    with_exact = "exact_type" in stats_df.columns
    told = stats_df.select(["column_name"] + (["exact_type"] if with_exact else [])).unique()
    names = told.get_column("column_name").to_list()
    exact = told.get_column("exact_type").to_list() if with_exact else [None] * len(names)
    columns: Dict[str, Set[tuple]] = {}
    dotted: Dict[str, Set[tuple]] = {}
    for name, text in zip(names, exact):
        if name is None:
            continue
        name = str(name)
        leaf = (name, str(text) if text else None)
        column: Optional[str] = None
        if text:
            _leaf, said, where = str(text).partition(_EXACT_TYPE_IN)
            if not said:
                column = name                            # a column of this very name
            else:
                try:
                    steps = json.loads(where)
                    if isinstance(steps, list) and steps and isinstance(steps[0], str):
                        column = steps[0]
                except ValueError:
                    column = None
        elif "." not in name:
            column = name
        if column is not None:
            columns.setdefault(fold_column_name(column), set()).add(leaf)
        else:
            dotted.setdefault(fold_column_name(name), set()).add(leaf)
    return ColumnsShown(columns, dotted)


def columns_shown_by_statistics(stats_df: Optional[polars.DataFrame]) -> Optional[ColumnsShown]:
    """What *stats_df*, a table's statistics, shows of the columns of the
    files it describes; ``None`` without a frame of statistics.

    One pass over the frame's column names, made once per frame
    (``stats_derived``)."""
    if stats_df is None or not isinstance(stats_df, polars.DataFrame):
        return None
    if stats_df.height == 0 or "column_name" not in stats_df.columns:
        return None
    return stats_derived(stats_df, ("columns shown",), lambda: _columns_shown(stats_df))


def files_described(stats_df: Optional[polars.DataFrame]) -> frozenset:
    """The files *stats_df* has a row for."""
    if stats_df is None or not isinstance(stats_df, polars.DataFrame):
        return frozenset()
    if stats_df.height == 0 or STATS_FILE_PATH_COL not in stats_df.columns:
        return frozenset()
    return stats_derived(
        stats_df, ("described files",),
        lambda: frozenset(stats_df.get_column(STATS_FILE_PATH_COL).unique().to_list()))


def files_showing(stats_df: polars.DataFrame, leaves) -> Dict[tuple, List[str]]:
    """``leaf -> the files that have a row of it``, for the leaves *leaves*:
    ``(column_name, exact_type)`` pairs as ``ColumnsShown.not_among`` gives
    them.  A file is among those of a leaf only when it has a row of that
    name and of that exact type (or, for ``None``, of none)."""
    wanted = set(leaves)
    if not wanted:
        return {}
    with_exact = "exact_type" in stats_df.columns
    rows = stats_df.filter(
        polars.col("column_name").is_in(sorted({name for name, _exact in wanted}))
    ).select(["column_name"] + (["exact_type"] if with_exact else []) + [STATS_FILE_PATH_COL]).unique()
    names = rows.get_column("column_name").to_list()
    exact = rows.get_column("exact_type").to_list() if with_exact else [None] * len(names)
    out: Dict[tuple, List[str]] = {}
    for name, text, file in zip(names, exact, rows.get_column(STATS_FILE_PATH_COL).to_list()):
        leaf = (name, str(text) if text else None)
        if leaf in wanted:
            out.setdefault(leaf, []).append(file)
    return out


def columns_of_a_footer(md) -> Optional[Dict[str, polars.DataType]]:
    """``column -> type`` of a data file, from its footer *md*: the columns
    a read of the file gives, not their leaves.  ``None`` when Arrow cannot
    make a schema of the footer."""
    try:
        return dict(polars.from_arrow(md.schema.to_arrow_schema().empty_table()).schema)
    except Exception:
        return None


def columns_of_a_file(path: str, profiler: Optional[Profiler] = None) -> Optional[Dict[str, polars.DataType]]:
    """``column -> type`` of the data file *path*, read from its footer; by
    the engine that wrote the file where Arrow refuses its schema (see
    ``_read_by_the_engine_that_wrote_it``).  ``None`` when the file cannot be
    read or is not there: nothing is raised.

    A footer is read with its file (a storage hands over whole objects), so
    this is for the few files a caller cannot do without.
    """
    p = profiler or get_null_profiler()
    try:
        with p.span("schema.read_footer"):
            data = _get_storage().read_bytes(path)
        if not isinstance(data, (bytes, bytearray, memoryview)):
            return None
        p.add("schema_footers_read", 1)
        try:
            columns = columns_of_a_footer(pq.read_metadata(io.BytesIO(data)))
        except Exception:
            columns = None
        if columns is None:
            columns = dict(polars.read_parquet_schema(io.BytesIO(data)))
        return columns
    except _KEY_VALUES_FAILURES as e:
        logging.info(f"[schema] the columns of {path} could not be read from its footer: {e}")
        return None


# ===========================================================================
# Consumer 5a: stats-driven file pruning for overwrite / delete
# ---------------------------------------------------------------------------
# Given the incoming dataframe's per-key-column range ("probe") and the stored
# external stats artifact, drop candidate files that *provably* contain none of
# the incoming keys.  The contract is one-directional: pruning may only remove
# files with zero matching keys.  Every uncertainty (missing file/row-group/
# column stat, unsupported type, lane mismatch, NULL keys) resolves to RETAIN,
# never to drop — so the tombstone output is bit-identical with or without
# pruning.  Pruning is a pure performance optimisation, never a correctness one.
# ===========================================================================

# polars dtypes that route into the bigint lane (signed ints + the unsigned
# widths that fit losslessly in Int64).  UInt64 is deliberately excluded: its
# range can exceed Int64, so we never prune on it (→ retain).
_PROBE_BIGINT_DTYPES = {
    polars.Int8, polars.Int16, polars.Int32, polars.Int64,
    polars.UInt8, polars.UInt16, polars.UInt32,
}
_PROBE_FLOAT_DTYPES = {polars.Float32, polars.Float64}


def _intervals_overlap(a_lo, a_hi, b_lo, b_hi) -> bool:
    """Closed-interval overlap test: ``[a_lo,a_hi]`` ∩ ``[b_lo,b_hi]`` ≠ ∅.

    The robust, type-agnostic primitive behind all pruning: two ranges overlap
    iff ``a_lo <= b_hi and b_lo <= a_hi``.  Both endpoints are inclusive
    (footer min/max are inclusive bounds).  Only ever called with non-None,
    same-lane values.
    """
    return a_lo <= b_hi and b_lo <= a_hi


def _probe_lane_for_dtype(dtype) -> Optional[str]:
    """Map an incoming polars key-column dtype to a stored stats lane.

    Returns ``bigint`` / ``double`` / ``timestamp`` / ``string`` to match
    :func:`_route_stats`, or ``None`` for any type we never prune on (decimal,
    UInt64, binary, …).  ``None`` ⇒ that column contributes no constraint, so
    no file can be excluded by it.
    """
    if dtype == polars.Boolean:
        return "bigint"
    if dtype in _PROBE_BIGINT_DTYPES:
        return "bigint"
    if dtype in _PROBE_FLOAT_DTYPES:
        return "double"
    if dtype == polars.Date or isinstance(dtype, polars.Datetime):
        return "timestamp"
    if dtype == polars.Utf8:
        return "string"
    return None


def _normalise_probe_bounds(lane: str, lo, hi):
    """Coerce a column's min/max into the same normalised form the stored lane
    uses, so probe and stored values are directly comparable.  Returns
    ``(lo, hi)`` or ``None`` if the values can't be normalised."""
    if lane == "bigint":
        return int(lo), int(hi)
    if lane == "double":
        return float(lo), float(hi)
    if lane == "string":
        return str(lo), str(hi)
    if lane == "timestamp":
        a, b = _to_us_datetime(lo), _to_us_datetime(hi)
        if a is None or b is None:
            return None
        return a, b
    return None


def probe_ranges_from_df(
        df: polars.DataFrame,
        key_cols: List[str],
) -> Dict[str, Optional[Tuple[str, object, object]]]:
    """Derive the incoming dataframe's per-key-column range ("probe").

    For each column in *key_cols* returns ``(lane, lo, hi)`` — the closed range
    of that column's values, normalised to the stored lane — or ``None`` when
    the column must not be used to prune:

      - any NULL present (footer min/max exclude NULLs, but overwrite equality
        uses ``nulls_equal=True``: a NULL key could match a file whose range
        doesn't cover it → must retain);
      - unsupported dtype (decimal / UInt64 / binary → :func:`_probe_lane_for_dtype`
        returns None);
      - empty column (min/max are None).

    A column mapped to ``None`` simply drops out of the constraint set, so it
    can never exclude a file.  This is the df-probe: because the file we just
    wrote carries identical footer min/max, comparing the in-memory df range
    against the stored stats is mathematically equivalent to comparing footers,
    without opening a single file.

    """
    out: Dict[str, Optional[Tuple[str, object, object]]] = {}
    for name in key_cols:
        if name not in df.columns:
            out[name] = None
            continue
        col = df[name]
        lane = _probe_lane_for_dtype(col.dtype)
        if lane is None:
            out[name] = None
            continue
        if col.null_count() > 0 or (lane == "double" and col.is_nan().any()):
            out[name] = None
            continue
        # A value no Python object holds has no range here, and the column
        # then rules nothing out: a timestamp in the year 10000 or before the
        # year 1, the last day of 9999 in a zone west of UTC (a day later in
        # UTC), the largest value a column can store.  Taking the least and
        # the greatest of such a column raised, as did turning them to UTC,
        # and the write with it: an upsert of a key a plain append had put
        # into the table a write earlier.
        try:
            if isinstance(col.dtype, polars.Datetime) and col.dtype.time_zone:
                # The instants as they are stored.  A Python value with a
                # named zone has its wall time from the rules inside polars
                # and its offset from the installed tz database: where the
                # two differ it is another instant, and the file that holds
                # the key was ruled out.
                col = col.dt.convert_time_zone("UTC").dt.replace_time_zone(None)
            lo, hi = col.min(), col.max()
            bounds = None if lo is None or hi is None else _normalise_probe_bounds(lane, lo, hi)
        except _KEY_VALUES_FAILURES as e:
            logging.debug(f"[probe] no range for the key column {name}: {e}")
            bounds = None
        if bounds is None:
            out[name] = None
            continue
        out[name] = (lane, bounds[0], bounds[1])
    return out


def probe_kinds_from_df(
        df: polars.DataFrame,
        probe_ranges: Dict[str, Optional[Tuple[str, object, object]]],
) -> Dict[str, str]:
    """The exact type of every key column of *probe_ranges* that is of the
    timestamp lane, as a file written from *df* records it.

    For ``prune_overlapping_files_by_stats``: the lane is one for a date and
    for a timestamp of every unit, with a zone or without, and a file whose
    key is of another of those than the incoming one is not ruled out by its
    bounds.  A column whose type cannot be told is left out, and is then
    compared as before.
    """
    columns = [name for name, found in (probe_ranges or {}).items()
               if found is not None and found[0] == "timestamp" and name in df.columns]
    if not columns:
        return {}
    try:
        kinds = _incoming_kinds(df, columns)
    except _KEY_VALUES_FAILURES:
        return {}
    return {name: kind[2] for name, kind in kinds.items() if kind[2]}


def _stored_lane(row: dict) -> Optional[Tuple[str, object, object]]:
    """Read a stored stats row's typed range as ``(lane, min, max)``.

    Returns ``None`` when the row carries no usable range (``stats_available``
    False, or no lane populated) — meaning the file/row-group can't be excluded
    on that column.
    """
    if not row.get("stats_available"):
        return None
    if row.get("min_bigint") is not None and row.get("max_bigint") is not None:
        return "bigint", row["min_bigint"], row["max_bigint"]
    if row.get("min_double") is not None and row.get("max_double") is not None:
        return "double", row["min_double"], row["max_double"]
    if row.get("min_timestamp") is not None and row.get("max_timestamp") is not None:
        return "timestamp", row["min_timestamp"], row["max_timestamp"]
    if row.get("min_string") is not None and row.get("max_string") is not None:
        return "string", row["min_string"], row["max_string"]
    return None


def _record_group_rows(groups: Dict[int, Optional[int]], group: int, rows: Optional[int]) -> None:
    if groups.setdefault(group, rows) != rows:
        groups[group] = None


def _described_row_count(groups: Dict[int, Optional[int]]) -> Optional[int]:
    """Return the number of rows described by a consecutive run of groups."""
    group_count = len(groups)
    if not group_count:
        return None
    total = 0
    for group, rows in groups.items():
        if type(group) is not int or not 0 <= group < group_count or type(rows) is not int or rows <= 0:
            return None
        total += rows
    return total


def _row_group_sizes_by_file(stats: polars.DataFrame) -> Dict[str, Dict[int, Optional[int]]]:
    groups: Dict[str, Dict[int, Optional[int]]] = {}
    if "row_group_rows" in stats.columns:
        # A footer records the same size for every column of a row group.
        # Collapse consecutive repeats while retaining conflicting counts.
        fields = [STATS_FILE_PATH_COL, "row_group_id", "row_group_rows"]
        sizes = stats.select(
            polars.struct(fields).rle().struct.field("value").alias("group")
        ).unnest("group")
        for path, group, rows in sizes.iter_rows():
            _record_group_rows(groups.setdefault(path, {}), group, rows)
    return groups


def _has_full_group_coverage(bounds, sizes, total_rows) -> bool:
    return (type(total_rows) is int and bounds.keys() == sizes.keys()
            and total_rows == _described_row_count(sizes))


def prune_overlapping_files_by_stats(
        overlapping_files: Set[Tuple[str, bool, int]],
        stored_stats_df: Optional[polars.DataFrame],
        probe_ranges: Dict[str, Optional[Tuple[str, object, object]]],
        profiler: Optional[Profiler] = None,
        probe_kinds: Optional[Dict[str, str]] = None,
        incoming_types: Optional[Dict[str, Any]] = None,
        also_walk: Optional[List[str]] = None,
        kinds_out: Optional[Dict[str, Set[tuple]]] = None,
        rows_of: Optional[Dict[str, int]] = None,
        never_ruled_out: Collection[str] = (),
        unsafe_float_files: Collection[str] = (),
) -> Set[Tuple[str, bool, int]]:
    """Narrow the overwrite/delete candidate set using the stored stats.

    A file is dropped **only** when, for every row group, at least one probed
    key column's range provably does NOT overlap the stored range (so that row
    group cannot hold any incoming key) — i.e. no row group can match.  The
    decision is AND-within-row-group (every constrained column must overlap),
    OR-across-row-groups (one matching row group keeps the file).

    Every uncertainty retains the file:
      - no usable probe constraints → return the input unchanged;
      - no stored stats → return the input unchanged;
      - file absent from the stats → retained;
      - a (row-group, column) stat missing / ``stats_available`` False / lane
        mismatch → that column can't exclude that row group → treated as a
        potential match.

    ``has_overlap=False`` entries (pure-compaction candidates) are passed
    through untouched — pruning only applies to overwrite/delete candidates.

    *probe_kinds* (``probe_kinds_from_df``) says what the incoming timestamp
    keys are exactly.  A file that records another exact type for such a key
    is not ruled out by it: see the note in the body.

    *incoming_types* is the type of every key column of the incoming rows,
    ruled out by or not.  A file that records, for one of them, a type the
    join would refuse beside it is not ruled out at all (see "A file whose
    key the join would refuse is not ruled out before it").  A file
    described before the exact type is asked what its rows do say, and is
    ruled out only where the join takes the key whatever the column is
    exactly ("A key column of a file described before the exact type, and
    the join").

    *kinds_out*, when given, is told what the rows walked here record each
    column as: ``column -> {(physical type, logical type, exact type)}``, for
    the key columns and the columns of *also_walk* (the version column of a
    write with ``newer_than``), over every file of the table.  The matching
    that follows asks the same of the same rows
    (``_the_scan_compares_as_the_join``) and need not filter them again.
    Nothing is told when this returns before the rows are walked.

    With snapshot counts in *rows_of*, the bounds must cover every recorded
    group and the recorded group sizes must agree and add up to the file's
    row count.
    """
    p = profiler or get_null_profiler()
    probe_kinds = probe_kinds or {}
    constraints = {c: v for c, v in (probe_ranges or {}).items() if v is not None}
    if not constraints:
        return overlapping_files
    if stored_stats_df is None or stored_stats_df.height == 0:
        return overlapping_files

    constrained_cols = list(constraints.keys())
    # The rows of every key column are walked, also of one that rules
    # nothing out by itself: what it is in a file is asked all the same.
    incoming_types = incoming_types or {}
    walked_cols = constrained_cols + [c for c in incoming_types if c not in constraints]
    walked_cols += [c for c in (also_walk or ()) if c not in walked_cols]
    # The Python walk consumes bounds and type metadata.
    needed = stored_stats_df.select(
        col for col in stored_stats_df.columns
        if col not in ("row_group_rows", "null_count", "compressed_bytes", "min_is_exact", "max_is_exact")
    ).filter(polars.col("column_name").is_in(walked_cols))
    must_be_met: Set[str] = set()
    asked: Dict[tuple, bool] = {}
    met_kinds: Dict[str, Set[tuple]] = {c: set() for c in walked_cols}
    # index: file_path -> row_group_id -> column_name -> (lane,min,max)|None
    #
    # A key names a column.  The statistics name a field inside a nested
    # column by its path, and the path of the field ``x`` of a struct ``s`` is
    # the name of a column ``"s.x"``: a file that has both has two rows under
    # one name, and the bounds of whichever came last were taken for the
    # key's.  With the struct after the key column, a file holding the key 2
    # was ruled out by the struct's 1000 to 3000, and the upsert left the old
    # row beside the new one.  So a row that says it is a field inside a
    # nested column (``exact_type``) is not a key's, and where two rows of one
    # row group share the name and nothing says which is the column (rows
    # written before the exact type), the column rules that row group out of
    # nothing.
    index: Dict[str, Dict[int, Dict[str, Optional[Tuple[str, object, object]]]]] = {}
    for row in needed.iter_rows(named=True):
        fp = row["file_path"]
        rg = row["row_group_id"]
        col = row["column_name"]
        there = row.get("exact_type") or ""
        if kinds_out is not None and rg == 0:
            met_kinds[col].add((row.get("physical_type") or "", row.get("logical_type") or "", there))
        if _EXACT_TYPE_IN in there:
            continue
        if col in incoming_types:
            if there:
                taken = _the_join_takes_a_file_of(there, incoming_types[col], asked)
            else:
                # Described before the exact type: see "A key column of a
                # file described before the exact type, and the join".
                taken = _the_join_takes_a_file_not_told(
                    fp, col, row.get("physical_type") or "", row.get("logical_type") or "",
                    incoming_types[col], asked)
            if not taken:
                must_be_met.add(fp)
        of_group = index.setdefault(fp, {}).setdefault(rg, {})
        stored = None if col in of_group else _stored_lane(row)
        if stored is not None and stored[0] == "double" and fp in unsafe_float_files:
            stored = None
        if stored is not None and stored[0] == "timestamp" and there:
            # A date, and a timestamp of every unit, with a zone or without,
            # are one lane.  The join that follows compares most of them with
            # each other exactly (``_untyped_keys_typed``), and refuses a
            # timestamp with a zone beside one without.  A file whose key the
            # join would refuse is not ruled out here, so that the write
            # meets that refusal whichever files the bounds would have left;
            # ruled out, the same write went through or failed by where its
            # keys happened to lie.
            wanted = probe_kinds.get(col)
            if wanted and not _timestamps_the_join_compares(wanted, there):
                stored = None
        incoming_type = incoming_types.get(col)
        if (stored is not None and stored[0] == "timestamp"
                and ("(nanoseconds,utc)" in there or (
                    not there and isinstance(incoming_type, polars.Datetime) and incoming_type.time_zone
                ))):
            # Old artifacts inferred a microsecond upper bound by flooring
            # the stored ns value. A pre-epoch zoned value reads rounded
            # toward zero. Learning the physical type preserves those old bounds.
            stored = _upper_bound_made_safe(stored, row.get("logical_type"))
        of_group[col] = stored

    kept: Set[Tuple[str, bool, int]] = set()
    groups_by_file = None
    pruned = 0
    for entry in overlapping_files:
        file_path, has_overlap, _file_size = entry
        if not has_overlap or file_path in must_be_met or file_path in never_ruled_out:
            kept.add(entry)
            continue
        rgs = index.get(file_path)
        if not rgs:
            kept.add(entry)  # no stats for this file → cannot prove absence
            continue
        file_can_match = False
        for _rg_id, cols in rgs.items():
            rg_matches = True
            for col, (lane, lo, hi) in constraints.items():
                stored = cols.get(col)
                if stored is None:
                    continue  # missing / unavailable stat → can't exclude
                s_lane, s_min, s_max = stored
                if s_lane != lane:
                    continue  # lane mismatch → can't compare → assume overlap
                if lane == "double" and (s_min != s_min or s_max != s_max):
                    continue
                if not _intervals_overlap(lo, hi, s_min, s_max):
                    rg_matches = False
                    break
            if rg_matches:
                file_can_match = True
                break
        if file_can_match:
            kept.add(entry)
            continue
        if rows_of is not None:
            if groups_by_file is None:
                # A non-key column may still describe a group missing from
                # the key statistics, or disagree about its row count.
                groups_by_file = stats_derived(
                    stored_stats_df, ("row group sizes",),
                    lambda: _row_group_sizes_by_file(stored_stats_df),
                )
            groups = groups_by_file.get(file_path, {})
            total_rows = rows_of.get(file_path)
            if not _has_full_group_coverage(rgs, groups, total_rows):
                kept.add(entry)
                continue
        pruned += 1
    p.add("stats_pruned_files", pruned)
    if kinds_out is not None:
        kinds_out.update(met_kinds)
    return kept


# ===========================================================================
# Consumer 5a, second test: the key values of small files
# ---------------------------------------------------------------------------
# The range test above cannot rule out a file whose few keys are spread over
# the key range, and that is what every small upsert leaves behind: a file of
# 100 keys drawn from the whole table has the table's minimum and maximum.
# Each later upsert then read every such file to find nothing in it, until a
# merge collected them (measured: 2.7 ms a file, a 100-key upsert rising from
# 0.12 s to 0.33 s as 99 of them gathered).
#
# A small file's key values are few enough to keep, so they are kept: the
# distinct non-null values of each key column, exactly.  A file none of whose
# values of some key column is among the incoming ones cannot hold a matching
# row, and is not read.
#
# They are kept by the process, not in the table.  A data file is immutable
# and its name is never used twice (millisecond stamp plus 64 random bits), so
# what was true of a file stays true; an entry is also tied to the file's
# size.  The values come from the frame a file was written from, or from the
# frame this module read it into the first time it had to be read (never from
# a frame a caller handed in).  A process that has not met a file reads it
# once, as before, and then knows it.
#
# The contract is the one of the range test: a file is dropped only when it
# is proven to hold none of the incoming keys.  Everything else keeps it:
#   - a file not remembered, or remembered for other columns;
#   - a key column that is not of an integer type or a string (values are
#     compared as the join compares them only where that is exact: integers
#     of the widths below as integers, strings byte for byte; never across
#     the two, never floats, dates, decimals or categoricals);
#   - an incoming NULL in the column (it matches a NULL in a file, and NULLs
#     are not among the kept values);
#   - more incoming values than ``_KEY_VALUES_MAX_INCOMING``.
# ===========================================================================

# A file of more rows than this is not remembered.
_KEY_VALUES_MAX_ROWS = 4096
# A string column whose values take more bytes than this is not remembered
# (the integers of a file never take more than 32 KiB).
_KEY_VALUES_MAX_STRING_BYTES = 256 * 1024
# With more distinct incoming values of a column than this, the column is not
# used: turning them into Python values would cost a large write more than a
# few skipped small files give back.
_KEY_VALUES_MAX_INCOMING = 16384

_KEY_VALUES_INT = "int"
_KEY_VALUES_STR = "str"
#: The types a file's key columns have, as one object for all the files that
#: have the same ones (a table's files nearly always do): what an entry of
#: ``_FileKeyValues`` holds beside the values, at the cost of a pointer.
_KEY_TYPES_SHARED: Dict[tuple, Dict[str, Any]] = {}
_KEY_TYPES_SHARED_MAX = 4096


def _shared_key_types(types: Dict[str, Any]) -> Dict[str, Any]:
    try:
        key = tuple(types.items())
        shared = _KEY_TYPES_SHARED.get(key)
        if shared is None:
            if len(_KEY_TYPES_SHARED) >= _KEY_TYPES_SHARED_MAX:
                _KEY_TYPES_SHARED.clear()
            shared = _KEY_TYPES_SHARED[key] = dict(types)
        return shared
    except TypeError:                                  # a type that cannot be a key of the table
        return dict(types)


# What an entry is counted as against the bound, measured on CPython 3.10: the
# key, its place in the table and the dict of columns (plus the length of the
# path), a column that is known and cannot be kept, a column of values (plus 8
# bytes an integer, or 88 bytes and its own bytes a string: the object and
# its place in the set).
_KEY_VALUES_ENTRY_BYTES = 544
_KEY_VALUES_NO_COLUMN_BYTES = 16
_KEY_VALUES_COLUMN_BYTES = 136
_KEY_VALUES_STRING_BYTES = 88

# polars reports a failure inside its native code (a string that is not valid
# UTF-8 turned into a Python value, say) with an exception that is not an
# ``Exception``.  Nothing here may end a write, so it is caught by name.
_KEY_VALUES_FAILURES: tuple = (Exception,) + tuple(
    e for e in (getattr(polars.exceptions, "PanicException", None),) if e is not None
)


def _key_values_family(dtype) -> Optional[str]:
    """``int`` / ``str`` for a column whose values can be kept, else ``None``.

    The integer widths are the ones the range test compares as integers
    (UInt64 can exceed Int64 and is left out, Boolean is not an integer here).
    Two integer columns of different widths are joined on their common wider
    type, so their values are equal exactly when the integers are.
    """
    if dtype in _PROBE_BIGINT_DTYPES:
        return _KEY_VALUES_INT
    if dtype == polars.Utf8:
        return _KEY_VALUES_STR
    return None


def _key_values_as_python(values: polars.Series, family: str) -> list:
    """The values of a column as the Python values they are compared as.

    Integers as integers.  Strings as their bytes: the join compares strings
    byte for byte, and a string read from a file need not be valid UTF-8, in
    which case it has bytes and no Python string.
    """
    if family == _KEY_VALUES_STR:
        values = values.cast(polars.Binary)
    return values.to_list()


def _distinct_key_values(column: polars.Series):
    """``(family, values, bytes)`` of a column, or ``None`` when not kept.

    The values are the distinct non-null ones: integers in a sorted ``array``
    of 64-bit integers (8 bytes each, searched by bisection), strings as
    ``bytes`` in a ``frozenset``.

    polars is asked for the column and nothing else.  Its ``unique`` goes
    through the thread pool and costs half a millisecond for a hundred values
    on sixteen threads, on every file written or first read; numpy sorts and
    de-duplicates the same integers in twenty microseconds, and a set of the
    strings needs no order.
    """
    family = _key_values_family(column.dtype)
    if family is None:
        return None
    values = column.drop_nulls() if column.null_count() else column
    if family == _KEY_VALUES_INT:
        import numpy  # the package's own requirement; imported by polars for to_numpy anyway

        kept = array("q")
        kept.frombytes(
            numpy.unique(values.to_numpy()).astype(numpy.int64, copy=False).tobytes())
        return family, kept, _KEY_VALUES_COLUMN_BYTES + 8 * len(kept)
    # Every value's bytes, before any of them is turned into a Python object.
    if int(values.str.len_bytes().sum() or 0) > _KEY_VALUES_MAX_STRING_BYTES:
        return None
    kept = frozenset(_key_values_as_python(values, family))
    return (family, kept,
            _KEY_VALUES_COLUMN_BYTES + _KEY_VALUES_STRING_BYTES * len(kept) + sum(map(len, kept)))


class _FileKeyValues:
    """What this process knows of the key values of small data files.

    ``(file path, file size) -> {column: (family, values) | None}``; ``None``
    says the column was looked at and cannot be kept, so it is not looked at
    again.  Least recently used entries go first once what is kept exceeds
    the bound, which is in bytes and read at every call
    (``SUPERTABLE_KEY_VALUES_CACHE_MAX_BYTES``; ``<= 0`` keeps nothing and
    turns the test off).
    """

    __slots__ = ("_lock", "_entries", "_bytes", "_cap_getter")

    def __init__(self, cap_getter: Callable[[], int]) -> None:
        self._lock = threading.Lock()
        # (path, size) -> [columns, bytes]
        self._entries: "OrderedDict[Tuple[str, int], list]" = OrderedDict()
        self._bytes = 0
        self._cap_getter = cap_getter

    def cap(self) -> int:
        """The bound in bytes; 0 when it cannot be read or is not an integer."""
        try:
            cap = self._cap_getter()
        except Exception:
            return 0
        if type(cap) is not int:
            return 0
        return cap

    def get(self, file: str, file_size: int) -> Optional[dict]:
        """The columns known of a file (not a copy: read only), or ``None``."""
        key = (file, int(file_size or 0))
        with self._lock:
            entry = self._entries.get(key)
            if entry is None:
                return None
            self._entries.move_to_end(key)
            return entry[0]

    def types(self, file: str, file_size: int) -> Optional[dict]:
        """The type each key column has in a known file (read only), or
        ``None`` where that was not told (``set_types``)."""
        with self._lock:
            entry = self._entries.get((file, int(file_size or 0)))
            return entry[2] if entry is not None and len(entry) > 2 else None

    def set_types(self, file: str, file_size: int, types: dict) -> None:
        """Tell the types of key columns of a file that is known; what was
        told of a column before stays.  Nothing for a file that is not."""
        if not types:
            return
        with self._lock:
            entry = self._entries.get((file, int(file_size or 0)))
            if entry is None:
                return
            if len(entry) > 2:
                if all(column in entry[2] for column in types):
                    return
                entry[2] = _shared_key_types({**types, **entry[2]})
            else:
                entry.append(_shared_key_types(types))

    def unknown(self, file: str, file_size: int, columns) -> List[str]:
        """The columns of *columns* nothing is known about for this file."""
        with self._lock:
            entry = self._entries.get((file, int(file_size or 0)))
            if entry is None:
                return list(columns)
            return [c for c in columns if c not in entry[0]]

    def add(self, file: str, file_size: int, found: dict) -> None:
        """Add ``{column: (answer, bytes)}`` to what is known of a file.

        What is known of a column already is not replaced, and is not counted
        a second time.
        """
        cap = self.cap()
        if cap <= 0 or not found:
            return
        key = (file, int(file_size or 0))
        with self._lock:
            entry = self._entries.get(key)
            if entry is None:
                nbytes = (_KEY_VALUES_ENTRY_BYTES + len(file)
                          + sum(int(b) for _, b in found.values()))
                if nbytes > cap:
                    return  # larger than the bound on its own: nothing makes room for it
                # A new dict per change: a reader holding the old one is not
                # shown a dict that changes under it.
                self._entries[key] = [{c: v for c, (v, _) in found.items()}, nbytes]
                self._bytes += nbytes
            else:
                fresh = {c: vb for c, vb in found.items() if c not in entry[0]}
                if not fresh:
                    return
                nbytes = sum(int(b) for _, b in fresh.values())
                entry[0] = {**entry[0], **{c: v for c, (v, _) in fresh.items()}}
                entry[1] += nbytes
                self._bytes += nbytes
            self._entries.move_to_end(key)
            while self._entries and self._bytes > cap:
                _, gone = self._entries.popitem(last=False)
                self._bytes -= gone[1]

    def stats(self) -> Tuple[int, int]:
        """``(files, bytes)`` held now."""
        with self._lock:
            return len(self._entries), self._bytes

    def clear(self) -> None:
        with self._lock:
            self._entries.clear()
            self._bytes = 0


def _key_values_cache_cap() -> int:
    return settings.SUPERTABLE_KEY_VALUES_CACHE_MAX_BYTES


_FILE_KEY_VALUES = _FileKeyValues(_key_values_cache_cap)


def remember_file_key_values(
        file: str,
        file_size: int,
        frame: polars.DataFrame,
        columns: List[str],
) -> None:
    """Keep the distinct values *frame* has in *columns*, as those of *file*.

    *frame* must hold every row of the file: the frame it was written from, or
    the one it was read into.  Nothing is kept for a file of more than
    ``_KEY_VALUES_MAX_ROWS`` rows, for a column the frame lacks, or when the
    file's columns are known already.  Keeping is never a reason for a write
    to fail: whatever goes wrong here leaves the file unknown, which only
    means it is read.
    """
    try:
        if not file or not columns or _FILE_KEY_VALUES.cap() <= 0:
            return
        if type(frame) is not polars.DataFrame or frame.height > _KEY_VALUES_MAX_ROWS:
            return
        unknown = _FILE_KEY_VALUES.unknown(file, file_size, columns)
        if not unknown:
            return
        found: dict = {}
        for column in unknown:
            if column not in frame.columns:
                continue
            got = _distinct_key_values(frame.get_column(column))
            if got is None:
                found[column] = (None, _KEY_VALUES_NO_COLUMN_BYTES)
            else:
                found[column] = ((got[0], got[1]), got[2])
        _FILE_KEY_VALUES.add(file, file_size, found)
        # What each key column is in the file, beside its values: a file is
        # ruled out only where the join would take every key column of it
        # (``_known_file_cannot_match``).
        _FILE_KEY_VALUES.set_types(
            file, file_size, {column: frame.schema[column] for column in columns if column in frame.columns})
    except _KEY_VALUES_FAILURES as e:
        logging.debug(f"[key-values] not kept for {file}: {e}")


# ---------------------------------------------------------------------------
# The float key columns of older files that were read and hold no NaN
# ---------------------------------------------------------------------------
# A file without the current float statistics marker can carry float bounds
# that leave finite rows out (a NaN in one page of a row group of several), so
# a write keyed on a float column reads such a file whatever its bounds say.
# The read shows whether the column holds a NaN.  Where it holds none the
# bounds are right, and the write records that in the snapshot it publishes
# (``VERIFIED_FLOAT_KEY_COLUMNS``): the writes after it trust those bounds.
#
# A write that publishes nothing recorded nothing.  A ``newer_than`` write
# whose rows are all stale is one, and every such write read every such file
# again, the whole table on each call, however often it was repeated.
#
# So what a read proved is kept by the process as well, like the key values
# above: by the file's path and size, for as long as the process lives.  A
# data file is immutable and its name is never used twice, so what was true of
# a file stays true.  A later write of the process keyed on the column trusts
# the file's bounds instead of reading it, and records the proof in the
# snapshot it publishes, for the processes after it.  A process that has not
# met a file reads it once, as before.
#
# Only ``DataWriter`` tells and asks, and it tells only what
# ``resolve_overwrite_writes`` observed in a frame holding every row of the
# file, dead rows included.  Least recently used files go first once more
# than ``_PROVED_FLOAT_COLUMNS_MAX_FILES`` are kept; a file that went is read
# again.

_PROVED_FLOAT_COLUMNS_MAX_FILES = 65536


class _ProvedFloatColumns:
    """``(file path, file size) -> the float columns proved to hold no NaN``,
    as a sorted tuple of folded names."""

    __slots__ = ("_lock", "_entries")

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._entries: "OrderedDict[Tuple[str, int], Tuple[str, ...]]" = OrderedDict()

    def get(self, file: str, file_size) -> Tuple[str, ...]:
        key = (file, int(file_size or 0))
        with self._lock:
            known = self._entries.get(key)
            if known is None:
                return ()
            self._entries.move_to_end(key)
            return known

    def add(self, file: str, file_size, columns) -> None:
        key = (file, int(file_size or 0))
        with self._lock:
            known = self._entries.get(key, ())
            if not all(column in known for column in columns):
                self._entries[key] = tuple(sorted({*known, *columns}))
            self._entries.move_to_end(key)
            while len(self._entries) > _PROVED_FLOAT_COLUMNS_MAX_FILES:
                self._entries.popitem(last=False)

    def clear(self) -> None:
        with self._lock:
            self._entries.clear()


_PROVED_FLOAT_COLUMNS = _ProvedFloatColumns()


def _forget_float_proofs_after_fork():
    # A parent thread may hold the old cache's lock indefinitely in the child.
    global _PROVED_FLOAT_COLUMNS
    _PROVED_FLOAT_COLUMNS = _ProvedFloatColumns()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_forget_float_proofs_after_fork)


def proved_float_columns(file: str, file_size) -> Tuple[str, ...]:
    """The float columns of *file* this process has proved to hold no NaN
    (folded names), or ``()``.  Never a reason for a write to fail: whatever
    goes wrong here leaves the file unproved, which only means it is read."""
    try:
        return _PROVED_FLOAT_COLUMNS.get(file, file_size) if file else ()
    except (TypeError, ValueError, OverflowError):
        return ()


def remember_proved_float_columns(proved: Dict[str, Collection[str]], resources) -> None:
    """Keep, for the life of the process, the float columns *proved* names as
    holding no NaN: ``file -> folded column names``, as
    ``resolve_overwrite_writes`` observed them (*verified_float_columns*).
    *resources* are the snapshot's, for each file's size.  Keeping is never a
    reason for a write to fail."""
    if not proved:
        return
    try:
        for resource in resources or ():
            if not isinstance(resource, dict):
                continue
            columns = proved.get(resource.get("file"))
            if columns:
                _PROVED_FLOAT_COLUMNS.add(resource["file"], resource.get("file_size"), columns)
    except (TypeError, ValueError, OverflowError) as e:
        logging.debug(f"[float-bounds] what was proved is not kept: {e}")


class _IncomingKeyValues:
    """The distinct values of one key column of the incoming rows."""

    __slots__ = ("family", "as_set", "_sorted")

    def __init__(self, family: str, values: list) -> None:
        self.family = family
        self.as_set = set(values)
        self._sorted: Optional[list] = None

    def __len__(self) -> int:
        return len(self.as_set)

    def in_order(self) -> list:
        if self._sorted is None:
            self._sorted = sorted(self.as_set)
        return self._sorted


def _incoming_key_values(
        incoming_keys: polars.DataFrame, column: str,
) -> Optional[_IncomingKeyValues]:
    """One key column of the incoming keys, or ``None`` when it rules nothing out."""
    values = incoming_keys.get_column(column)
    family = _key_values_family(values.dtype)
    if family is None or values.null_count() > 0:
        return None
    if values.len() > _KEY_VALUES_MAX_INCOMING:
        if incoming_keys.width == 1:
            # The rows of a single key column are distinct already.
            return None
        values = values.unique()
        if values.len() > _KEY_VALUES_MAX_INCOMING:
            return None
    return _IncomingKeyValues(family, _key_values_as_python(values, family))


def _no_common_value(file_values, incoming: _IncomingKeyValues) -> bool:
    """True when none of a file's kept values is an incoming one.

    Whichever side is the smaller is the one walked.  Two sets do that by
    themselves (strings).  A file's integers are a sorted array: a few
    incoming values are searched for in it, otherwise its values are looked
    up among the incoming ones.
    """
    n = len(file_values)
    if n == 0:
        return True
    if isinstance(file_values, frozenset):
        return incoming.as_set.isdisjoint(file_values)
    if len(incoming) * 8 < n:
        for value in incoming.in_order():
            at = bisect_left(file_values, value)
            if at < n and file_values[at] == value:
                return False
        return True
    return incoming.as_set.isdisjoint(file_values)


def drop_files_without_incoming_keys(
        overlapping_files,
        incoming_keys: polars.DataFrame,
        overwrite_columns: List[str],
        profiler: Optional[Profiler] = None,
        never_ruled_out: Collection[str] = (),
):
    """Drop the candidates this process knows to hold none of the incoming keys.

    *incoming_keys* holds the key columns of the incoming rows.  A candidate
    is dropped when, for one of the key columns, the file's kept values and
    the incoming values have nothing in common: a matching row would need the
    same value in every key column.  A file that is not known, a column that
    cannot be compared and ``has_overlap=False`` entries are kept, as in
    :func:`prune_overlapping_files_by_stats`.

    The collection that was given is returned itself when nothing is dropped;
    otherwise a set for a set and a list for anything else, the kept entries
    in the order they were met.  Dropping is never a reason for a write to
    fail: whatever goes wrong here returns the candidates as they were given.
    """
    p = profiler or get_null_profiler()
    if not overwrite_columns or _FILE_KEY_VALUES.cap() <= 0:
        return overlapping_files

    try:
        incoming: Dict[str, Optional[_IncomingKeyValues]] = {}
        kept = []
        dropped = 0
        for entry in overlapping_files:
            file, has_overlap, file_size = entry
            if has_overlap and file not in never_ruled_out:
                known = _FILE_KEY_VALUES.get(file, file_size)
                if known and _known_file_cannot_match(
                        known, incoming_keys, overwrite_columns, incoming,
                        types=_FILE_KEY_VALUES.types(file, file_size)):
                    dropped += 1
                    continue
            kept.append(entry)
    except _KEY_VALUES_FAILURES as e:
        logging.debug(f"[key-values] no candidate dropped: {e}")
        return overlapping_files
    if not dropped:
        return overlapping_files
    p.add("key_values_pruned_files", dropped)
    if isinstance(overlapping_files, (set, frozenset)):
        return type(overlapping_files)(kept)
    return kept


def _known_file_cannot_match(
        known: dict,
        incoming_keys: polars.DataFrame,
        overwrite_columns: List[str],
        incoming: Dict[str, Optional[_IncomingKeyValues]],
        types: Optional[Dict[str, Any]] = None,
) -> bool:
    """True when a key column of a known file shares no value with the incoming keys.

    *incoming* collects each column of the incoming keys the first time a
    known file asks for it, so a write whose candidates are all unknown never
    turns its keys into Python values.

    Not when the file holds a key column in a type the join would refuse
    beside the incoming one (*types*: what each key column is in the file):
    the file is then left for the join (``_the_join_takes``), whatever its
    other key columns hold.

    And not while it is not known what one of the write's key columns is in
    the file.  A file is remembered for the key columns of the write that
    met it: one written by a write keyed on ``k`` says nothing of ``g``.  A
    later write keyed on ``k`` and ``g`` was ruled out of it by the values
    of ``k``, and never met the join that refuses its ``g`` (text, beside
    the file's whole numbers): the same write was refused where its ``k``
    lay in the file, and in a process that had not met the file.
    """
    # (A file whose types were never told at all, an entry made before they
    # were kept, is judged by its values as it was: *types* is ``None``.)
    if types is not None:
        for column in overwrite_columns:
            if column not in incoming_keys.columns:
                continue
            file_type = types.get(column)
            if file_type is None or not _the_join_takes(file_type, incoming_keys.schema[column]):
                return False
    for column in overwrite_columns:
        of_file = known.get(column)
        if of_file is None:
            continue  # not kept for this file, or cannot be kept
        if column not in incoming:
            incoming[column] = (
                _incoming_key_values(incoming_keys, column)
                if column in incoming_keys.columns else None
            )
        of_incoming = incoming[column]
        if of_incoming is None or of_incoming.family != of_file[0]:
            continue
        if _no_common_value(of_file[1], of_incoming):
            return True
    return False


# ===========================================================================
# Read-path pruning (consumer 5b) — prune files by SQL WHERE predicates
# ---------------------------------------------------------------------------
# The write path probes the *incoming dataframe's* range against the stored
# stats.  The read path instead derives an *allowed range* per column from the
# query's WHERE predicate (a :class:`PredInterval`) and drops any file whose
# every row group provably cannot satisfy it.  Same conservative contract:
# a file is dropped ONLY when no row group can match; every uncertainty (no
# stats, missing/​unavailable stat, lane it can't compare) retains the file.
# ===========================================================================



def _to_us_datetime_from_text(value) -> Optional[datetime]:
    """Parse a date/time literal into a naive microsecond datetime, or None.

    Accepts the forms SQL writers actually use for a timestamp column:
    ``2025-12-01``, ``2025-12-01 13:45:00``, ``2025-12-01T13:45:00``, with an
    optional fractional part and a trailing ``Z``.  Anything else returns None
    and the caller keeps the file.
    """
    if value is None:
        return None
    if isinstance(value, datetime):
        return _to_us_datetime(value)
    if isinstance(value, date):
        return _to_us_datetime(value)
    if not isinstance(value, str):
        return None
    text = value.strip()
    if text.endswith(("Z", "z")):
        text = text[:-1]
    text = text.replace("T", " ", 1)
    for fmt in ("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S",
                "%Y-%m-%d %H:%M", "%Y-%m-%d"):
        try:
            return datetime.strptime(text, fmt)
        except ValueError:
            continue
    return None


@lru_cache(maxsize=64)
def _ends_of_moments(texts: Tuple[str, ...]) -> Optional[Tuple[datetime, datetime]]:
    """The earliest and the latest of the moments *texts* are, or None when
    one of them is not read as one here.  Kept: it is asked for each row group
    of each file."""
    moments = [_to_us_datetime_from_text(text) for text in texts]
    return None if None in moments else (min(moments), max(moments))


# The widest UTC offsets in use: -12:00 (Baker Island) to +14:00 (Kiribati).
# A naive timestamp literal denotes an instant only once a zone is chosen, so
# it spans [L - 14h, L + 12h] across every zone that could be in effect.
_MAX_UTC_OFFSET_EAST = timedelta(hours=14)
_MAX_UTC_OFFSET_WEST = timedelta(hours=12)


# ---------------------------------------------------------------------------
# Session timezone, as reported by the engine that will run the query
# ---------------------------------------------------------------------------
#
# The bound above is sound but blunt: 26 hours of padding on every naive
# literal, to cover a planet's worth of zones. On a server in Europe/Budapest
# (+1/+2) that turns a 24-hour window into a 50-hour scan — 2.08x the range
# actually asked for. Wide windows barely notice; narrow ones pay double, and
# narrow ones are the common shape (dashboards, "last 24h", keyset paging).
#
# Knowing the session's real zone collapses the padding to that zone's own
# offset range. The zone is NOT guessed from this process's locale — DuckDB
# resolves its own default and a caller may SET it — so the ENGINE reports
# what it actually resolved (``engine_common._publish_session_timezone``) and
# the pruner reads it here.
#
# Unknown zone, unloadable zone, or a process that has seen two different
# ones: fall back to the planet-wide bound. This can only tighten the padding
# from a provably safe starting point, never loosen it past what the engine
# really does.
_session_timezone_name: Optional[str] = None
_session_timezone_conflict = False
_session_timezone_lock = threading.Lock()


def set_session_timezone(name: Optional[str]) -> None:
    """Record the timezone the query engine resolves naive literals in.

    Called by the engine once per connection setup. If two different zones are
    ever reported into one process the pruner stops trusting either and goes
    back to the planet-wide bound: one global cannot describe two sessions,
    and being wrong here drops rows.
    """
    global _session_timezone_name, _session_timezone_conflict
    if not name:
        return
    name = str(name).strip()
    if not name:
        return
    with _session_timezone_lock:
        if _session_timezone_name is None:
            _session_timezone_name = name
        elif _session_timezone_name != name:
            if not _session_timezone_conflict:
                # module convention here is the logging module directly
                logging.warning(
                    "[prune.tz] two session timezones seen in one process "
                    "(%s, %s); reverting to the planet-wide timestamp bound",
                    _session_timezone_name, name,
                )
            _session_timezone_conflict = True


#: The names of a zone that is UTC at every moment (in lower case).  A zone
#: that is at +00:00 today need not have been always: Africa/Abidjan was not
#: before 1912.
_UTC_ZONE_NAMES = frozenset(name.lower() for name in (
    "UTC", "Etc/UTC", "UCT", "Etc/UCT", "GMT", "Etc/GMT", "GMT0", "Etc/GMT0",
    "GMT+0", "Etc/GMT+0", "GMT-0", "Etc/GMT-0", "Greenwich", "Etc/Greenwich",
    "Universal", "Etc/Universal", "Zulu", "Etc/Zulu",
))


def session_timezone_is_utc() -> bool:
    """True when the engine has said that it reads in UTC, and has never said
    anything else.  False while it has said nothing: on a process's first
    read."""
    with _session_timezone_lock:
        name = _session_timezone_name
        conflict = _session_timezone_conflict
    return bool(name) and not conflict and name.strip().lower() in _UTC_ZONE_NAMES


def reset_session_timezone() -> None:
    """Forget the recorded zone. For tests and engine teardown."""
    global _session_timezone_name, _session_timezone_conflict
    with _session_timezone_lock:
        _session_timezone_name = None
        _session_timezone_conflict = False


@lru_cache(maxsize=256)
def _zone_offsets_of_year(name: str, year: int):
    from supertable.utils.engine_reading import offsets_of_zone

    return offsets_of_zone(name, year)


@lru_cache(maxsize=512)
def _offset_span_for_day(name: str, year: int, month: int, day: int):
    """DuckDB's offsets near the bound and at the year's seasonal extremes."""
    if name.lower() in _UTC_ZONE_NAMES:
        return timedelta(0), timedelta(0)
    try:
        first, offsets = _zone_offsets_of_year(name, year)
    except Exception:
        return None
    at = (date(year, month, day) - first).days
    january = (date(year, 1, 15) - first).days
    july = (date(year, 7, 15) - first).days
    probes = [offsets[day] for day in (at - 1, at, at + 1, january, july)
              if 0 <= day < len(offsets)]
    return (min(probes), max(probes)) if probes else None


def _session_offset_span(at: datetime):
    """The (min, max) UTC offset the session zone uses around *at*.

    Returns None when no zone is known or it cannot be loaded, which sends the
    caller back to the planet-wide bound.
    """
    with _session_timezone_lock:
        name = _session_timezone_name
        conflict = _session_timezone_conflict
    if not name or conflict:
        return None
    return _offset_span_for_day(name, at.year, at.month, at.day)


def _widen_naive_timestamp_bounds(plo, phi):
    """Widen naive predicate bounds to cover every timezone they could mean.

    The stats artifact stores timestamps as UTC instants. DuckDB, comparing a
    naive literal against a ``TIMESTAMPTZ`` column, resolves that literal in the
    SESSION timezone — so ``TIMESTAMP '2025-12-02 00:00:00'`` at +01:00 means
    the instant ``2025-12-01 23:00:00Z``, an hour EARLIER than the same text
    read as UTC. Comparing the literal directly against UTC stats therefore
    prunes files whose last hour genuinely matches, and the error window is
    exactly the UTC offset — invisible on a UTC+0 machine, silent data loss
    anywhere else. Measured on a 100-file table: 1,323 rows lost from a 30-day
    window, 2.8% of the answer on a narrow one.

    The lane recorded in the stats is ``"timestamp"`` for both naive and
    zone-aware columns, so the pruner cannot tell which it is, and the session
    timezone is the engine's, not ours. Rather than plumb both through and risk
    a second silent-loss bug when either is wrong, the bound is widened to the
    union of every timezone it could denote. Pruning is an optimisation and may
    keep a file it did not need to; it may never drop one it did.

    An already zone-aware bound is unambiguous and is left alone.

    WHEN THE SESSION ZONE IS KNOWN
    ------------------------------
    The engine reports the zone it actually resolves literals in (see
    :func:`set_session_timezone`), which collapses the padding from a planet
    to one zone's offset range.

    A naive literal ``L`` can denote either of two things, and the bound must
    cover both because the stats lane cannot say which:

      * the column is naive      -> the instant is ``L`` itself;
      * the column is zone-aware -> the instant is ``L - offset``, for any
        offset the zone uses near that date.

    So the union of those two is ``[L - max(o_max, 0), L + max(-o_min, 0)]``,
    one-sided for any given zone: an eastern zone can only move the instant
    earlier, a western one only later.

    A zone with daylight saving has a third reading (see the code below): a
    naive column against an instant, where a value up to the size of the
    change ``s = o_max - o_min`` away can meet the bound on either side.  With
    it the bound is ``[L - max(o_max, s, 0), L + max(-o_min, s, 0)]``:

      Europe/Budapest,  o in {+1h, +2h}  ->  [L - 2h,  L + 1h]
      America/New_York, o in {-5h, -4h}  ->  [L - 1h,  L + 5h]
      Asia/Tokyo,       o = +9h          ->  [L - 9h,  L     ]
      UTC,              o = 0            ->  [L,       L     ]

    Each is a superset of every reading, which is the only property that
    matters — pruning may keep a file it did not need to, never drop one it
    did.
    """
    lo_pad, hi_pad = _MAX_UTC_OFFSET_EAST, _MAX_UTC_OFFSET_WEST

    # Each end is padded with the offsets the zone uses around that end's own
    # date.  Both used to be padded with those of the lower end, and a zone's
    # offsets are not the same in every year: America/Santiago kept -3 all
    # through 2015 and is at -4 in a later winter, so the upper end of
    # ``BETWEEN '2015-06-01' AND '2023-07-01'`` was moved by three hours
    # where the engine reads it four hours on, and a file whose rows all lie
    # in that last hour was ruled out.  (So America/Los_Angeles with a lower
    # end in 1974, and America/Caracas across 2007.)
    lo_span = _session_offset_span(plo) if isinstance(plo, datetime) else None
    hi_span = _session_offset_span(phi) if isinstance(phi, datetime) else None
    # A third reading, in a zone that changes its offset: a naive column
    # compared with an instant (a TIMESTAMPTZ literal, which is a naive bound
    # here like any other).  The engine turns the column's wall-clock times
    # into instants, each with the offset of its own side of the change, and
    # a time in the hour that is skipped moves forward: a naive 02:15 on that
    # night is 03:15 to it.  A value can then meet the bound from up to the
    # size of the change away, on either side, so neither pad is less than
    # that.
    if lo_span is not None:
        o_min, o_max = lo_span
        lo_pad = max(o_max, o_max - o_min, timedelta(0))
    if hi_span is not None:
        o_min, o_max = hi_span
        hi_pad = max(-o_min, o_max - o_min, timedelta(0))

    # A bound at the first or the last moment there is cannot be moved past
    # it: left open on that side, which rules nothing out.
    if isinstance(plo, datetime) and plo.tzinfo is None:
        try:
            plo = plo - lo_pad
        except OverflowError:
            plo = None
    if isinstance(phi, datetime) and phi.tzinfo is None:
        try:
            phi = phi + hi_pad
        except OverflowError:
            phi = None
    return plo, phi


def _floor_text_lower_bound_to_day(plo):
    """Drop the time from a text lower bound, because the engine may drop it too.

    A bare string literal is cast to the COLUMN's type. Against a ``DATE``
    column that cast discards the time, so DuckDB evaluates

        event_date >= '2025-04-05 23:59:59'

    as ``event_date >= DATE '2025-04-05'`` — and every row on the 5th matches.
    Verified directly against DuckDB:

        DATE '2025-04-05' >= '2025-04-05 23:59:59'            -> True
        DATE '2025-04-05' >= TIMESTAMP '2025-04-05 23:59:59'  -> False

    The two forms genuinely differ: an explicit TIMESTAMP literal promotes the
    DATE to a timestamp at midnight instead of truncating the literal, so only
    the TEXT lane is affected. Holding the full ``23:59:59`` for the text form
    pruned files whose final day matched — 277 rows lost on a 96k-row table.

    The stats lane is ``"timestamp"`` for DATE and TIMESTAMP columns alike, so
    the pruner cannot tell which it is and must assume the truncating one. On a
    genuine TIMESTAMP column this costs at most the files whose max falls
    inside that single day.
    """
    if isinstance(plo, datetime) and plo.tzinfo is None:
        return plo.replace(hour=0, minute=0, second=0, microsecond=0)
    return plo


# ===========================================================================
# String pruning under the engine's case-insensitive collation
# ---------------------------------------------------------------------------
# Every read runs on a connection that has done
#
#     PRAGMA default_collation='nocase'        (engine/engine_common.py)
#
# so the ENGINE matches `WHERE name = 'BANANA'` against a stored 'banana'.
# Measured against DuckDB 1.5, that collation is exactly "lowercase both sides,
# then compare code points" — `'_' < 'A'` is true under it and false byte-wise,
# and `ORDER BY` returns `_under, A1, a_, apple, APPLE, Banana, zebra, ZZZ`,
# which is the code-point order of the lowercased values.
#
# The stats artifact, by contrast, carries the parquet footer's min/max, which
# are BYTE-ordered.  Comparing a literal against those byte-wise proved files
# "cannot match" that the engine would have matched, and they were dropped with
# no error: 'BANANA' < 'apple' byte-wise, so an all-lowercase file was excluded.
#
# Folding the two stored endpoints is NOT enough, and is in fact worse: the
# footer min/max are the extremes under the BYTE order, and folding does not
# preserve that order, so the folded endpoints need not bracket the folded
# values.  A file holding {'ZZZ', 'apple'} has byte min 'ZZZ' and byte max
# 'apple'; folded that is ['zzz', 'apple'] — an inverted interval that excludes
# every file.  So the endpoints are turned into a provable ENVELOPE instead:
#
#   * upper — the largest `lower(v)` reachable by any v in `[s_min, s_max]`,
#     computed greedily below.  It is deliberately loose where it has to be:
#     'bZebra' sorts below 'banana' byte-wise but folds ABOVE it, so a file
#     with max 'banana' genuinely can hold a value folding to 'bz…'.
#   * lower — the smallest, by the mirror of the same walk.  `s_min` itself is
#     already a sound floor (folding never decreases an ASCII character, so
#     `lower(v) >= v >= s_min`), but it sits 32 code points low for uppercase
#     data: measured over 100 files of disjoint uppercase keys, the raw floor
#     took the prune rate from 99.0% to 49.5%, because every file's UPPERCASE
#     minimum sorts below any folded literal.  The walk gives it back.
#
# Widening is the right direction here: pruning is an optimisation and may keep
# a file it did not need to; it may never drop one it did.
# ===========================================================================

_FOLD_SHIFT = 32
_ORD_UPPER_A, _ORD_UPPER_Z = ord("A"), ord("Z")
#: Highest ordinal that folding leaves untouched below 'A'.
_ORD_BELOW_UPPER = _ORD_UPPER_A - 1
_ORD_MAX = 0x10FFFF
#: Smallest character whose fold is SMALLER than itself.  180 code points fold
#: downwards — U+0130 to 'i', U+212A KELVIN SIGN to 'k' — and U+0130 is both
#: the first of them and the one with the smallest result, so nothing above
#: ASCII can fold below 'i'.  A range topping out below U+0130 need not
#: consider the case at all.
_ORD_FIRST_SHRINKING = 0x130
_ORD_FOLD_FLOOR = ord("i")


def _nocase_fold(value: str) -> str:
    """The engine's comparison key for a string."""
    return value.lower()


def _max_fold_ordinal(lo: int, hi: int) -> Tuple[int, int]:
    """``(best, arg)`` — the largest ordinal ``lower(chr(b))`` can take for
    ``lo <= b <= hi``, and the SMALLEST ``b`` that attains it.

    Folding is not monotone (``'Z'`` folds to ``'z'``, which is above ``'['``),
    so the maximum has to be taken over three separate runs rather than read off
    the top of the range.  The smallest attaining ``b`` is returned on purpose:
    whenever the maximum is reachable strictly below ``hi``, everything after
    that position is unconstrained, and the caller must widen rather than keep
    walking.
    """
    best = arg = None

    def offer(value: int, at: int) -> None:
        nonlocal best, arg
        if best is None or value > best or (value == best and at < arg):
            best, arg = value, at

    below = min(hi, _ORD_BELOW_UPPER)          # unchanged by folding
    if lo <= below:
        offer(below, below)
    a, z = max(lo, _ORD_UPPER_A), min(hi, _ORD_UPPER_Z)
    if a <= z:                                  # 'A'..'Z' -> +32
        offer(z + _FOLD_SHIFT, z)
    if hi > _ORD_UPPER_Z and lo <= hi:          # '[' and above, unchanged
        offer(hi, hi)
    return best, arg


def _fold_upper_envelope(s_min: str, s_max: str) -> Tuple[str, bool]:
    """``(text, open_ended)`` bounding ``lower(v)`` for every ``s_min<=v<=s_max``.

    ``open_ended`` False means ``lower(v) <= text``.  True means the bound is
    ``text`` followed by anything — reached as soon as a position can be filled
    strictly below ``s_max``'s character, because then every later position is
    free (and may hold non-ASCII, which folds anywhere).
    """
    out: List[str] = []
    tight_lo = True
    for i, ch in enumerate(s_max):
        hi_c = ord(ch)
        if tight_lo and i < len(s_min):
            lo_c = ord(s_min[i])
        else:
            lo_c, tight_lo = 0, False
        if lo_c > hi_c:                         # inverted stats — bound nothing
            return "", True
        best, arg = _max_fold_ordinal(lo_c, hi_c)
        out.append(chr(best))
        if arg < hi_c:
            return "".join(out), True
        tight_lo = tight_lo and arg == lo_c
    return "".join(out), False


def _min_fold_ordinal(lo: int, hi: int) -> Tuple[int, int]:
    """``(best, arg)`` — the smallest ordinal ``lower(chr(b))`` can start with
    for ``lo <= b <= hi``, and the LARGEST ``b`` that attains it.

    The mirror of :func:`_max_fold_ordinal`, with one extra run: once the range
    reaches past ASCII it can contain a character that folds DOWNWARDS, and the
    floor for those is ``'i'``.  A fold that expands to several characters only
    appends, so its first character is the whole story for a minimum.  The
    largest attaining ``b`` is returned so that a minimum reachable strictly
    above ``lo`` ends the walk — everything after it is then free.
    """
    best = arg = None

    def offer(value: int, at: int) -> None:
        nonlocal best, arg
        if best is None or value < best or (value == best and at > arg):
            best, arg = value, at

    if lo <= min(hi, _ORD_BELOW_UPPER):         # unchanged by folding
        offer(lo, lo)
    a, z = max(lo, _ORD_UPPER_A), min(hi, _ORD_UPPER_Z)
    if a <= z:                                  # 'A'..'Z' -> +32
        offer(a + _FOLD_SHIFT, a)
    if hi > _ORD_UPPER_Z:                       # '[' and above, unchanged
        offer(max(lo, _ORD_UPPER_Z + 1), max(lo, _ORD_UPPER_Z + 1))
    if hi >= _ORD_FIRST_SHRINKING:              # ...unless it folds downwards
        offer(_ORD_FOLD_FLOOR, hi)
    return best, arg


def _fold_lower_envelope(s_min: str, s_max: str) -> str:
    """Lower bound on ``lower(v)`` for every ``s_min <= v <= s_max``."""
    out: List[str] = []
    tight_hi = True
    for i, ch in enumerate(s_min):
        lo_c = ord(ch)
        if not tight_hi:
            hi_c = _ORD_MAX
        elif i < len(s_max):
            hi_c = ord(s_max[i])
        else:
            break                               # v would have to exceed s_max
        if lo_c > hi_c:                         # inverted stats — bound nothing
            return ""
        best, arg = _min_fold_ordinal(lo_c, hi_c)
        out.append(chr(best))
        if arg > lo_c:
            break                               # tail unconstrained below
        tight_hi = tight_hi and arg == hi_c
    return "".join(out)


def _string_lane_overlaps(pred: PredInterval, s_min: str, s_max: str) -> bool:
    """String-lane overlap, decided the way the engine's collation decides it.

    Returns True (retain) on anything it cannot bound.  A non-ASCII BOUND is
    one of those: the engine folds Unicode as well (``'Ä' = 'ä'`` holds), and
    Python's ``lower()`` is not always the same fold — DuckDB makes
    ``'İ' = 'i'`` true while ``'İ'.lower()`` is two characters — so outside
    ASCII the two comparisons cannot be relied on to agree and the column
    simply stops pruning.

    A non-ASCII VALUE between two ASCII bounds is a different matter, and is
    handled rather than excluded: it can only occur at a position where the
    stored max no longer constrains the value, and both walks account for that
    — the ceiling goes open-ended, and the floor drops to ``'i'``, below
    anything a character can fold down to.

    With SUPERTABLE_DUCKDB_TEXT_COLLATION=binary the engine compares text in
    the order the stored bounds are in, and nothing is folded.
    """
    for raw in (s_min, s_max, pred.lo, pred.hi):
        if raw is None:
            continue
        if not isinstance(raw, str) or not raw.isascii():
            return True

    if settings.SUPERTABLE_DUCKDB_TEXT_COLLATION == "binary":
        lo, hi = pred.lo, pred.hi
        return not (
            (lo is not None and (s_max < lo or (s_max == lo and not pred.lo_incl)))
            or (hi is not None and (s_min > hi or (s_min == hi and not pred.hi_incl)))
            or (lo is not None and hi is not None
                and (lo > hi or (lo == hi and not (pred.lo_incl and pred.hi_incl)))))

    plo = None if pred.lo is None else _nocase_fold(pred.lo)
    phi = None if pred.hi is None else _nocase_fold(pred.hi)

    # A predicate that folds to an empty range (`x > 'B' AND x < 'b'`) matches
    # nothing anywhere.
    if plo is not None and phi is not None:
        if plo > phi or (plo == phi and not (pred.lo_incl and pred.hi_incl)):
            return False

    # Lower side: nothing in the file folds below the envelope, so a predicate
    # capped below that cannot be met.
    if phi is not None:
        floor = _fold_lower_envelope(s_min, s_max)
        if phi < floor or (phi == floor and not pred.hi_incl):
            return False

    # Upper side: nothing in the file folds above the envelope.
    if plo is not None:
        text, open_ended = _fold_upper_envelope(s_min, s_max)
        if open_ended:
            if plo > text and not plo.startswith(text):
                return False
        else:
            if plo > text or (plo == text and not pred.lo_incl):
                return False

    return True


# A numeric bound of a predicate is compared with a file's bounds the way the
# engine compares the column with the literal, and that depends on what the
# literal is (``sql_parser._numeric_literal``): a whole number (``int``), a
# DECIMAL (``decimal.Decimal``) or a DOUBLE (``float``).
#
# They were all compared as Python compares numbers, which is exactly.  The
# engine does not: against a DOUBLE literal it turns a BIGINT column into
# DOUBLE, and 9007199254740993 then equals 9007199254740992e0; against a
# whole number or a DECIMAL it turns a FLOAT column's literal into a FLOAT,
# and the FLOAT that 0.1 becomes is 0.100000001490116.  A file whose rows the
# engine would have returned was ruled out in both cases.

#: By how much a bound is moved outwards before it is compared with a FLOAT or
#: DOUBLE column, when the literal is not a DOUBLE and so is first turned into
#: the column's type.  A FLOAT holds a value to one part in 2^24; turning a
#: literal into one can be off by a unit and a half of its last place.  Two
#: units, relative, and four times the smallest FLOAT for values around zero.
#: A DOUBLE column loses nothing it needs by the same margin.
_FLOAT_SLACK = 2.0 ** -22
_FLOAT_TINY = 2.0 ** -147


def _whole_number_pred_is_empty(pred: PredInterval) -> bool:
    """Whether no whole number at all can be between the two bounds of *pred*.

    Told only for two bounds that are compared alike (both as DOUBLE, or both
    exactly); ``False`` for any other pair, which keeps the file.
    """
    lo, hi = pred.lo, pred.hi
    if lo is None or hi is None or isinstance(lo, float) != isinstance(hi, float):
        return False
    return lo > hi or (lo == hi and not (pred.lo_incl and pred.hi_incl))


def _numeric_overlaps_whole_numbers(pred: PredInterval, s_min, s_max) -> bool:
    """Whether a value between the whole numbers *s_min* and *s_max* can meet
    *pred*, for a column of whole numbers (or of booleans).

    A whole-number or DECIMAL bound is compared exactly, as the engine
    compares it.  A DOUBLE bound is compared with the DOUBLE the stored value
    becomes: turning a whole number into a DOUBLE keeps the order, so if the
    largest value of the file does not reach a lower bound as a DOUBLE, none
    does, and likewise for the smallest and an upper bound.
    """
    try:
        if _whole_number_pred_is_empty(pred):
            return False
        lo, hi = pred.lo, pred.hi
        if lo is not None:
            top = float(s_max) if isinstance(lo, float) else s_max
            if top < lo or (top == lo and not pred.lo_incl):
                return False
        if hi is not None:
            bottom = float(s_min) if isinstance(hi, float) else s_min
            if bottom > hi or (bottom == hi and not pred.hi_incl):
                return False
        return True
    except (TypeError, ValueError, ArithmeticError):
        return True      # bounds that cannot be compared rule nothing out


def _float_bound(value, inclusive: bool, lower: bool):
    """A bound of a predicate as it is compared with a FLOAT or DOUBLE column:
    ``(value as DOUBLE, inclusive)``.

    A DOUBLE literal is compared as it is.  Any other is turned into the
    column's type by the engine first, which is not reproduced here: neither
    which type that is (the statistics hold FLOAT and DOUBLE alike) nor how a
    DECIMAL is converted (9007199254740993.5 becomes 9007199254740992 as a
    DOUBLE, one step from the nearest).  It is moved outwards by
    ``_FLOAT_SLACK`` instead and taken as inclusive.
    """
    if isinstance(value, float):
        return value, inclusive
    as_double = float(value)
    slack = abs(as_double) * _FLOAT_SLACK + _FLOAT_TINY
    return (as_double - slack if lower else as_double + slack), True


def _numeric_overlaps_floats(pred: PredInterval, s_min, s_max) -> bool:
    """Whether a value between *s_min* and *s_max* can meet *pred*, for a
    FLOAT or DOUBLE column (the statistics hold both as DOUBLE, exactly)."""
    try:
        if s_min != s_min or s_max != s_max:
            return True              # a bound that is not a number bounds nothing
        lo = hi = None
        if pred.lo is not None:
            lo, lo_incl = _float_bound(pred.lo, pred.lo_incl, lower=True)
            if s_max < lo or (s_max == lo and not lo_incl):
                return False
        if pred.hi is not None:
            hi, hi_incl = _float_bound(pred.hi, pred.hi_incl, lower=False)
            if s_min > hi or (s_min == hi and not hi_incl):
                return False
        if lo is not None and hi is not None:
            # a predicate no value can meet, judged by the bounds as compared
            if lo > hi or (lo == hi and not (lo_incl and hi_incl)):
                return False
        return True
    except (TypeError, ValueError, ArithmeticError):
        return True      # bounds that cannot be compared rule nothing out


def _pred_overlaps_stored(pred: PredInterval, stored: Tuple[str, object, object]) -> bool:
    """True if a value in the stored row-group range ``[s_min, s_max]`` could
    satisfy the predicate interval *pred*.

    Returns ``True`` (assume overlap → retain) whenever the predicate lane and
    the stored lane can't be compared — never a false "no overlap", so pruning
    stays sound.
    """
    p_lane = pred.lane
    s_lane, s_min, s_max = stored
    if p_lane == "numeric" and s_lane == "bigint":
        return _numeric_overlaps_whole_numbers(pred, s_min, s_max)
    if p_lane == "numeric" and s_lane == "double":
        return _numeric_overlaps_floats(pred, s_min, s_max)
    if p_lane == "timestamp" and s_lane == "timestamp":
        smin, smax = s_min, s_max
        plo, phi = _widen_naive_timestamp_bounds(pred.lo, pred.hi)
    elif p_lane == "string" and s_lane == "string":
        # Decided separately: the engine compares strings case-insensitively,
        # so the generic interval arithmetic below (which assumes the stored
        # endpoints bracket the stored values in the SAME order the predicate
        # is compared in) does not apply.  See _string_lane_overlaps.
        return _string_lane_overlaps(pred, s_min, s_max)
    elif p_lane == "string" and s_lane == "timestamp":
        # A date/time literal written WITHOUT a cast — `event_ts >= '2025-12-01'`
        # — parses as a string, because the lane is taken from the literal and
        # not from the column.  Left incomparable, that silently disabled
        # pruning for the most common analytical filter there is: measured on a
        # 100-file table, the cast form pruned 89% of files and the bare-string
        # form pruned 0%.
        #
        # Coerce here rather than in the parser, which does not know column
        # types.  An unparseable string stays incomparable and retains the file,
        # so the conservative contract is unchanged.
        texts = getattr(pred, "texts", None)
        if texts:
            # An IN list: its ends are the earliest and the latest moment,
            # not the least and the greatest text.
            ends = _ends_of_moments(texts)
            if ends is None:
                return True
            plo, phi = ends
            pred = pred._replace(lo_incl=True, hi_incl=True)
        else:
            plo = _to_us_datetime_from_text(pred.lo)
            phi = _to_us_datetime_from_text(pred.hi)
            if (pred.lo is not None and plo is None) or (pred.hi is not None and phi is None):
                return True
        # A bare string parses naive, so it carries the timezone ambiguity —
        # and, against a DATE column, the engine truncates it to a day.
        plo = _floor_text_lower_bound_to_day(plo)
        plo, phi = _widen_naive_timestamp_bounds(plo, phi)
        smin, smax = s_min, s_max
    else:
        return True  # incomparable lanes → cannot exclude

    # Effective lower bound = the greater of [smin (inclusive), plo].
    if plo is None or smin > plo:
        low, low_incl = smin, True
    elif smin < plo:
        low, low_incl = plo, pred.lo_incl
    else:
        low, low_incl = smin, pred.lo_incl
    # Effective upper bound = the lesser of [smax (inclusive), phi].
    if phi is None or smax < phi:
        high, high_incl = smax, True
    elif smax > phi:
        high, high_incl = phi, pred.hi_incl
    else:
        high, high_incl = smax, pred.hi_incl

    if low < high:
        return True
    if low == high:
        return low_incl and high_incl
    return False


def _occurrence_excludes_file(
        occ: Dict[str, PredInterval],
        rgs: Dict[int, Dict[str, Optional[Tuple[str, object, object]]]],
        unsafe_floats: bool = False,
) -> bool:
    """True if *every* row group of a file fails at least one of this
    occurrence's column predicates (so the file cannot contribute any row).

    AND-within-row-group (all constrained columns must be able to overlap),
    OR-across-row-groups (one possibly-matching row group keeps the file).
    """
    for _rg_id, cols in rgs.items():
        rg_matches = True
        for col, pred in occ.items():
            stored = cols.get(col)
            if stored is None:
                continue  # missing / unavailable stat → can't exclude
            if unsafe_floats and stored[0] == "double":
                continue
            if not _pred_overlaps_stored(pred, stored):
                rg_matches = False
                break
        if rg_matches:
            return False
    return True


def _bounds_index(
        stored_stats_df: polars.DataFrame,
        constrained_cols: List[str],
) -> Dict[str, Dict[int, Dict[str, Optional[Tuple[str, object, object]]]]]:
    """Index usable bounds by file and row group."""
    refuse_a_pool_without_threads("A read that looks up the statistics of its files")
    needed = stored_stats_df.filter(polars.col("column_name").is_in(constrained_cols))
    index: Dict[str, Dict[int, Dict[str, Optional[Tuple[str, object, object]]]]] = {}
    for row in needed.iter_rows(named=True):
        col = row["column_name"]
        exact = row.get("exact_type") or ""
        if _EXACT_TYPE_IN in exact or (not exact and "." in col):
            continue
        fp = row["file_path"]
        rg = row["row_group_id"]
        bounds = index.setdefault(fp, {}).setdefault(rg, {})
        bounds[col] = None if col in bounds else _upper_bound_made_safe(
            _stored_lane(row), row.get("logical_type"))
    return index


#: By how much the greatest value recorded for a timestamp column is taken to
#: be too low (``_upper_bound_made_safe``).
_TIMESTAMP_BOUND_SLACK = timedelta(microseconds=1)


def _upper_bound_made_safe(stored, logical_type):
    """*stored*, with the upper bound of a timestamp column moved up by a
    microsecond.

    The artifact holds microseconds, and the greatest value of a nanosecond
    column was recorded cut to the microsecond below: up to 999 ns under a
    value of the column.  Rows are written with the bound rounded up now, but
    the rows of every file written before stay as they are for as long as the
    file does, and nothing in a row says which way it was written.  So every
    timestamp upper bound is read as a microsecond more than recorded.  A
    DATE column has whole days and is left alone.
    """
    if not stored or stored[0] != "timestamp" or str(logical_type or "").upper() == "DATE":
        return stored
    lane, low, high = stored
    try:
        return lane, low, high + _TIMESTAMP_BOUND_SLACK
    except Exception:
        return stored            # the last moment there is: nothing above it


def prune_files_by_predicates(
        file_keys: List[str],
        stored_stats_df: Optional[polars.DataFrame],
        occurrences: List[Dict[str, PredInterval]],
        profiler: Optional[Profiler] = None,
        rows_of: Optional[Dict[str, int]] = None,
        never_ruled_out: Collection[str] = (),
        unsafe_float_files: Collection[str] = (),
) -> List[str]:
    """Return the subset of *file_keys* that could satisfy the query predicates.

    *occurrences* is one constraint dict per place the physical table is scanned
    (alias / subquery scope).  Because the executor scans a table once and reuses
    it for every occurrence, the surviving set is the **union** of what each
    occurrence needs: a file is dropped only when **every** occurrence excludes
    it.  Conservative guards (all retain the full list):

      - no occurrences, or any occurrence carries no usable constraint;
      - no stored stats;
      - pruning that would empty the list (keeps the estimator's "≥1 file"
        invariant and lets the executor return the correct empty result).

    Files absent from the stats are always retained.  ``file_keys`` are matched
    against the stats ``file_path`` column, so callers must pass the raw storage
    keys (not resolved/presigned URLs).

    With snapshot counts in *rows_of*, each exclusion also requires the
    recorded group sizes to account for every row of the file. Files in
    *never_ruled_out* are retained even if their bounds would exclude them.

    The files returned show a reader the columns that all of *file_keys* show
    it: the same names in the same order, of the same kinds
    (``_with_the_columns_of_all``).  For a table whose files differ in their
    columns this adds files back, and when one of the files is absent from the
    stats while another would be dropped, all are returned: what a reader of
    all of them finds is then not known.
    """
    p = profiler or get_null_profiler()
    if not occurrences or any(not occ for occ in occurrences):
        return file_keys
    if stored_stats_df is None or stored_stats_df.height == 0:
        return file_keys

    # What each file's columns are.  A file the statistics do not describe
    # could hold any column of any type, and what a reader of all the files
    # makes of them is then not known: nothing is ruled out.
    try:
        of_file, kinds = stats_derived(
            stored_stats_df, ("column kinds",), lambda: _column_kinds(stored_stats_df))
        listed = {of_file[fk] for fk in file_keys}
    except Exception:
        return file_keys
    # A column that is not of one kind in every file is compared by the
    # engine in a type that none of the files may have (a BIGINT and a FLOAT
    # file together are read as FLOAT, a DATE and a TIMESTAMP file as
    # TIMESTAMP), and a file's own bounds do not say what its values are in
    # that type.  No file is ruled out by such a column.
    several = _columns_of_several_kinds(listed, kinds)
    if several:
        occurrences = [
            {c: pred for c, pred in occ.items() if fold_column_name(c) not in several}
            for occ in occurrences
        ]
        if any(not occ for occ in occurrences):
            return file_keys

    constrained_cols = sorted({c for occ in occurrences for c in occ})
    # The bounds of these columns, per file and row group.  They depend on the
    # frame and on the columns, not on what the query compares them with, so
    # they are read from the frame once and kept with it (stats_derived).
    index = stats_derived(
        stored_stats_df, ("bounds", tuple(constrained_cols)),
        lambda: _bounds_index(stored_stats_df, constrained_cols),
    )

    kept: List[str] = []
    groups_by_file = None
    pruned = 0
    for fk in file_keys:
        rgs = index.get(fk)
        if not rgs or fk in never_ruled_out:
            kept.append(fk)  # no stats for this file → cannot prove absence
            continue
        unsafe_floats = fk in unsafe_float_files
        if not all(_occurrence_excludes_file(occ, rgs, unsafe_floats) for occ in occurrences):
            kept.append(fk)
            continue
        if rows_of is not None:
            if groups_by_file is None:
                groups_by_file = stats_derived(stored_stats_df, ("row group sizes",),
                                               lambda: _row_group_sizes_by_file(stored_stats_df))
            if not _has_full_group_coverage(rgs, groups_by_file.get(fk, {}), rows_of.get(fk)):
                kept.append(fk)
                continue
        pruned += 1

    # Pruning proved no file can match.  The reflection scan cannot be built
    # from an empty list (``create_reflection_view`` raises), so SOMETHING has
    # to be handed back — but handing back everything means a query we have
    # proven returns nothing opens the whole table.  Measured on the generated
    # corpus: 33 of 595 time-predicate queries, 792 files, 18.6% of their wall
    # time, all to produce zero rows.
    #
    # Hand back the smallest set that still exposes the same schema instead.
    # The query keeps its own WHERE clause, so those files yield no rows on
    # their own; the only thing they are needed for is binding column names.
    if not kept:
        covering = _schema_covering_subset(file_keys, stored_stats_df)
        covering = _with_the_columns_of_all(file_keys, covering, stored_stats_df)
        p.add("read_pruned_files", len(file_keys) - len(covering))
        p.add("read_prune_emptied", 1)
        return covering
    # The files left must look to a reader as all of them do: see
    # ``_with_the_columns_of_all``.
    if len(kept) < len(file_keys):
        kept = _with_the_columns_of_all(file_keys, kept, stored_stats_df)
    p.add("read_pruned_files", len(file_keys) - len(kept))
    return kept


#: From how many rows on the statistics are grouped by the query engine to
#: find each file's columns (``_column_kinds``).  Below it the rows are walked
#: here, which is faster for a small frame: one expression costs the engine a
#: millisecond or two whatever the frame.
_COLUMN_KINDS_IN_ENGINE_FROM = 15000


def _column_kinds(
        stored_stats_df: polars.DataFrame,
) -> Tuple[Dict[str, int], List[Tuple[Tuple[str, str, str, str], ...]]]:
    """Which columns each file has and of which kind, in footer order.

    ``_column_sequences`` with the kind of each column beside its name: the
    physical and the logical type the statistics record for it, and its exact
    type where they record that too.  Returns ``(file_path -> n, kinds)``
    where ``kinds[n]`` is the file's ``(name, physical type, logical type,
    exact type)`` for every column; files that agree in all of it share one
    *n*.  The exact type is ``""`` for a file described before it was
    recorded.

    Made once for a statistics frame and asked by every read with a
    condition, so a large frame is not walked row by row: each file's columns
    are joined into one text by the engine, and only the files that differ
    from all before them are looked at here (``_column_kinds_of_many_rows``).
    """
    if stored_stats_df.height >= _COLUMN_KINDS_IN_ENGINE_FROM:
        try:
            return _column_kinds_of_many_rows(stored_stats_df)
        except Exception:                                  # pragma: no cover
            pass                    # walked instead: slower, and the same answer
    return _column_kinds_row_by_row(stored_stats_df)


#: The columns of the statistics that say a column's kind.
_KIND_COLUMNS = ("physical_type", "logical_type", "exact_type")


def _kind_columns(stored_stats_df: polars.DataFrame) -> Tuple[list, list, list]:
    """The three columns of the statistics that say a column's kind, or empty
    texts for a frame that does not record one of them (a frame without any
    tells the files apart by name alone)."""
    def kind(column: str) -> list:
        if column in stored_stats_df.columns:
            return stored_stats_df.get_column(column).to_list()
        return [None] * stored_stats_df.height
    physical, logical, exact = (kind(column) for column in _KIND_COLUMNS)
    return physical, logical, exact


def _column_kinds_row_by_row(
        stored_stats_df: polars.DataFrame,
) -> Tuple[Dict[str, int], List[Tuple[Tuple[str, str, str, str], ...]]]:
    """``_column_kinds``, every row looked at here."""
    physicals, logicals, exacts = _kind_columns(stored_stats_df)
    by_file: Dict[str, List[Tuple[str, str, str, str]]] = {}
    for group, fp, name, physical, logical, exact in zip(
            stored_stats_df.get_column("row_group_id").to_list(),
            stored_stats_df.get_column("file_path").to_list(),
            stored_stats_df.get_column("column_name").to_list(),
            physicals, logicals, exacts):
        if group == 0 and fp is not None and name is not None:
            by_file.setdefault(fp, []).append((name, physical or "", logical or "", exact or ""))
    known: Dict[Tuple[Tuple[str, str, str, str], ...], int] = {}
    kinds: List[Tuple[Tuple[str, str, str, str], ...]] = []
    of_file: Dict[str, int] = {}
    for fp, columns in by_file.items():
        sequence = tuple(columns)
        n = known.get(sequence)
        if n is None:
            n = known[sequence] = len(kinds)
            kinds.append(sequence)
        of_file[fp] = n
    return of_file, kinds


def _column_kinds_of_many_rows(
        stored_stats_df: polars.DataFrame,
) -> Tuple[Dict[str, int], List[Tuple[Tuple[str, str, str, str], ...]]]:
    """``_column_kinds`` for a large frame: the same answer, in the same order.

    The engine joins the columns of each file into one text (name, physical,
    logical and exact type, in the order of the rows).  Files with the same
    text have the same columns, so the rows of one file a text are all that
    is walked here: for a table whose files agree, the rows of one file.
    """
    def text(column: str):
        if column in stored_stats_df.columns:
            return polars.col(column).cast(polars.Utf8).fill_null("")
        return polars.lit("")

    # Only the columns that are asked about are filtered: the frame has some
    # twenty more, and a filter copies what it is given.
    first_groups = stored_stats_df.select(
        "row_group_id", "file_path", "column_name",
        *[text(column).alias(column) for column in _KIND_COLUMNS],
    ).filter(
        (polars.col("row_group_id") == 0)
        & polars.col("file_path").is_not_null() & polars.col("column_name").is_not_null())
    joined = first_groups.group_by("file_path", maintain_order=True).agg(
        polars.concat_str(
            [polars.col("column_name").cast(polars.Utf8)]
            + [polars.col(column) for column in _KIND_COLUMNS],
            separator="\x1f",
        ).str.join("\x1e").alias("__columns__"))
    paths = joined.get_column("file_path").to_list()
    texts = joined.get_column("__columns__").to_list()

    number_of_text: Dict[str, int] = {}
    one_file_a_text: List[str] = []
    of_file: Dict[str, int] = {}
    for fp, columns in zip(paths, texts):
        n = number_of_text.get(columns)
        if n is None:
            n = number_of_text[columns] = len(one_file_a_text)
            one_file_a_text.append(fp)
        of_file[fp] = n

    # The columns themselves, read from the rows of one file a text: not
    # taken apart from the text, which a column name could hold a piece of.
    sample = first_groups.filter(polars.col("file_path").is_in(one_file_a_text))
    physicals, logicals, exacts = _kind_columns(sample)
    of_sample: Dict[str, List[Tuple[str, str, str, str]]] = {}
    for fp, name, physical, logical, exact in zip(
            sample.get_column("file_path").to_list(),
            sample.get_column("column_name").to_list(), physicals, logicals, exacts):
        of_sample.setdefault(fp, []).append((name, physical or "", logical or "", exact or ""))
    kinds = [tuple(of_sample.get(fp, ())) for fp in one_file_a_text]

    # Two texts can stand for the same columns only if a name holds a
    # separator; then the numbers are made one again, as the walk gives them.
    if len(set(kinds)) != len(kinds):
        known: Dict[Tuple[Tuple[str, str, str, str], ...], int] = {}
        merged: List[Tuple[Tuple[str, str, str, str], ...]] = []
        renumbered: Dict[int, int] = {}
        for n, sequence in enumerate(kinds):
            if sequence not in known:
                known[sequence] = len(merged)
                merged.append(sequence)
            renumbered[n] = known[sequence]
        of_file = {fp: renumbered[n] for fp, n in of_file.items()}
        kinds = merged
    return of_file, kinds


def _columns_of_several_kinds(
        listed: Set[int],
        kinds: List[Tuple[Tuple[str, str, str, str], ...]],
) -> Set[str]:
    """The columns (in lower case) that the files numbered *listed* do not
    agree about: recorded with another physical or logical type in one file
    than in another, or twice in one file (the statistics give a struct's
    field ``s.a`` and a column named ``"s.a"`` the same name).

    The exact type is not asked here.  Files that differ in it alone hold the
    same kind of value under bounds of the same kind (whole numbers of 8 and
    of 16 bits, timestamps in two units), and a file's bounds say the same
    about its values whichever of them the column is read as.
    """
    seen: Dict[str, Tuple[str, str]] = {}
    several: Set[str] = set()
    for n in listed:
        here: Set[str] = set()
        for name, physical, logical, _exact in kinds[n]:
            low = fold_column_name(name)
            if low in here:
                several.add(low)
            here.add(low)
            if seen.setdefault(low, (physical, logical)) != (physical, logical):
                several.add(low)
    return several


def columns_of_several_types(
        file_keys: List[str],
        stored_stats_df: Optional[polars.DataFrame],
        *,
        decimal_metadata: Optional[dict] = None,
        include_floats: bool = False,
) -> Optional[Tuple[str, ...]]:
    """The columns the files *file_keys* do not all hold as one type, named
    as a reader of the files in that order names them; ``None`` when the
    statistics cannot say.

    A reader of several files gives a column one type that every file can be
    read as: a BIGINT and a DOUBLE file are read as DOUBLE, a DATE and a
    TIMESTAMP file as TIMESTAMP, DECIMAL(10,2) and DECIMAL(10,4) as
    DECIMAL(12,4).  The query engine compares such a column with a constant
    inside each file, and for that it turns the constant into the file's own
    type: ``n = -15.5`` is asked of the BIGINT file as ``n = -16``, and
    ``n < 0.5`` as ``n < 0``.  Rows came back that the condition does not
    hold for, and rows it holds for were lost.  The reader is told which
    columns these are and keeps their comparisons out of the files
    (``engine_common.reflection_view_select``).

    Unlike ``_columns_of_several_kinds`` the exact type is asked: two scales
    of a decimal are INT64 / DECIMAL both, and the constant is rounded to the
    file's scale all the same.  For a column of which every file records its
    exact type, that alone decides: it says all the two type names do, and a
    file whose footer has no bounds for a column records no logical type for
    it.

    A file described before the exact type was recorded is taken to agree
    with the others where its two type names do, as every file was then.
    Not so a DECIMAL: nothing says its scale, so it is one of these columns
    for as long as such a file is among them.

    A column inside a nested one is named by the column it is in: the whole
    column is what a reader shows.  A name is spelled as the first file that
    holds the column spells it, which is the name the reader has it under
    (``union_by_name``; the reader renames a column that is named in another
    spelling), and a column is named once (``fold_column_name``).

    ``None``: there are no statistics, a file is not described by them, or
    a column cannot be told from the field of a struct where that matters (a
    dot in its name, in a file described before the exact type).  What the
    files hold is then not known, and the reader takes every column for one
    of these.

    Tables whose files all agree, which is nearly every table, are answered
    after one look-up per file.
    """
    # A single file has one type, but its Parquet min/max may omit NaN.
    # The last writer's schema may describe a file since deleted.
    if not file_keys or (len(file_keys) == 1 and not include_floats):
        return ()
    # What a single file is planned for is a time of day alone
    # (``_layouts_with_a_time_to_show``).  One the statistics do not describe
    # is left to the caller.
    alone = len(file_keys) == 1
    if stored_stats_df is None or stored_stats_df.height == 0:
        if decimal_metadata is not None and not alone:
            decimal_metadata.update(dict.fromkeys(file_keys))
        return None
    try:
        of_file, kinds = stats_derived(
            stored_stats_df, ("column kinds",), lambda: _column_kinds(stored_stats_df))
        met: Set[int] = set()
        in_turn: List[int] = []          # the numbers, as the files meet them
        for fk in file_keys:
            n = of_file.get(fk)
            if n not in met:
                met.add(n)
                in_turn.append(n)
        if decimal_metadata is not None:
            # Only heterogeneous decimal schemas and old or unrecorded
            # schemas (their decimals and timestamps) need a plan. Exact
            # current metadata requires no footer.
            has_decimal, needs_footer, mixed, with_a_time = stats_derived(
                stored_stats_df, ("decimal scan types",),
                lambda: (*_decimal_kinds(kinds), _types_read_file_by_file(kinds),
                         _layouts_with_a_time_to_show(kinds)),
            )
            if alone:
                has_decimal = needs_footer = frozenset()
            mixed = mixed and len(in_turn) > 1 and _types_read_file_by_file(
                [kinds[n] for n in in_turn if n is not None])
            # What a file holds that no statistics describe is known when its
            # footer is read: until then it can be another type.
            mixed = mixed or None in met and not alone
            if (met & needs_footer or mixed or met & with_a_time
                    or (len(in_turn) > 1 and met & has_decimal)):
                noted = (_kinds_with_notes(stored_stats_df, kinds, met - {None})
                         if mixed or met & needs_footer else kinds)
                for key in file_keys:
                    number = of_file.get(key)
                    decimal_metadata[key] = noted[number] if number is not None else None
        if None in met:
            return None
        floats = set()
        if include_floats:
            for n in in_turn:
                for name, physical, logical, _exact in kinds[n]:
                    if not physical:
                        return None
                    if physical in ("FLOAT", "DOUBLE") or logical == "FLOAT16":
                        floats.add(fold_column_name(name))
        if not floats and len(in_turn) == 1 and not any(
                not exact and _is_decimal(logical)
                for _name, _physical, logical, exact in kinds[in_turn[0]]):
            # Every file has the same columns, of the same types, and the
            # statistics tell all there is to a type.
            return ()
        # Worked out for each read: it is a walk over the columns of one
        # file for each of the numbers, and what is kept with the frame
        # (``stats_derived``) is few, and costs more to make again.
        return _columns_of_several_types(kinds, in_turn, floats)
    except Exception:
        if decimal_metadata is not None and not alone:
            decimal_metadata.update(dict.fromkeys(file_keys))
        return None                      # a file the statistics do not describe


def _decimal_kinds(kinds) -> Tuple[Set[int], Set[int]]:
    has_decimal = set()
    needs_footer = set()
    for number, columns in enumerate(kinds):
        for name, physical, logical, exact in columns:
            decimal = _is_decimal(logical) or " DECIMAL(" in exact
            if decimal:
                has_decimal.add(number)
            if not exact and (decimal or physical == "FIXED_LEN_BYTE_ARRAY"
                              # with a zone or without, and in which unit?  (The
                              # writer's own column is the same in every file.)
                              or logical == "TIMESTAMP" and name != "__timestamp__"):
                needs_footer.add(number)
    return has_decimal, needs_footer


def is_time_marked_utc(exact: str) -> bool:
    """Whether the exact type of a leaf is that of a time of day marked as one
    in UTC (``isAdjustedToUTC``).  A Parquet file has no offset for a time of
    day, and some writers set the mark on every one (pyarrow 18 does, 23 does
    not unless it is told to)."""
    return ",utc" in exact.partition(_EXACT_TYPE_IN)[0].partition(" TIME(")[2]


def _layouts_with_a_time_to_show(kinds) -> Set[int]:
    """The numbers of the *kinds* that hold a time of day the engine reads
    with an offset (``is_time_marked_utc``), or one described before the
    exact type, whose footer says which it is."""
    return {number for number, columns in enumerate(kinds)
            if any(is_time_marked_utc(exact) if exact else logical == "TIME"
                   for _name, _physical, logical, exact in columns)}


#: What is said of a leaf's values behind its type, in the kinds that are
#: handed to a scan of files of several types (``engine.decimal_scan``).
#: ``EMPTY``: no file that holds the column as this type has a value in it.
#: ``WIDE``: whole numbers a DOUBLE rounds may be among them.  ``FAR``: a
#: date or a timestamp that nanoseconds do not reach may be.
KIND_NOTE = " | "
KIND_EMPTY, KIND_WIDE, KIND_FAR = "EMPTY", "WIDE", "FAR"


def _types_read_file_by_file(layouts) -> bool:
    """Whether files of these *layouts* hold a column as types that a scan
    of them all at once would not read exactly (``engine.decimal_scan``
    reads such files one type at a time): FLOAT or DOUBLE beside whole
    numbers or decimals, a timestamp with a zone beside one without, one in
    nanoseconds beside one in another unit, text beside anything else."""
    seen: Dict[str, Set[str]] = {}
    for layout in layouts:
        for name, physical, logical, exact in layout:
            leaf = exact.partition(_EXACT_TYPE_IN)[0]
            if logical == "UNKNOWN" or leaf.endswith(" UNKNOWN"):
                continue                    # a column of no type is read as the others
            seen.setdefault(fold_column_name(name), set()).add(_family_of_leaf(physical, logical, leaf))
    return any(len(kinds) > 1 for kinds in seen.values())


def _family_of_leaf(physical: str, logical: str, leaf: str) -> str:
    """``_family_to_a_read`` of a leaf, from its exact type (*leaf*) and the
    names of its physical and its logical type."""
    if physical in ("FLOAT", "DOUBLE") or logical == "FLOAT16":
        return "float"
    if logical in ("TIMESTAMP", "DATE") or " TIMESTAMP(" in leaf or leaf.endswith(" DATE"):
        return "zoned" if ",utc" in leaf else "nanoseconds" if "(nanoseconds," in leaf else "instant"
    if physical == "BYTE_ARRAY":
        return "text"
    if logical == "TIME":
        return "time"                       # stored as a whole number, and not read beside one
    if physical in ("INT32", "INT64", "FIXED_LEN_BYTE_ARRAY"):
        return "number"
    return physical


def _kinds_with_notes(stats: polars.DataFrame, kinds, numbers: Set[int]):
    """*kinds* with what the statistics say of the values of the leaves
    behind their exact types (``KIND_NOTE``), for the layouts *numbers*.

    It is said of a type as the whole table holds it and not of one file, so
    that a read of some of the files gives a column the type a read of all
    of them does."""
    def told():
        def text(column):
            return (polars.col(column).fill_null("") if column in stats.columns
                    else polars.lit("").alias(column))
        filled = polars.col("null_count") == polars.col("row_group_rows")
        rows = stats.lazy().select(
            "column_name", *[text(column).alias(column) for column in _KIND_COLUMNS],
            filled.fill_null(False).alias("empty"),
            "min_bigint", "max_bigint", "min_timestamp", "max_timestamp",
        ).group_by("column_name", *_KIND_COLUMNS).agg(
            polars.col("empty").all(),
            (~polars.col("empty") & (
                polars.col("min_bigint").is_null() | polars.col("max_bigint").is_null()
                | (polars.col("min_bigint") < -(2 ** 53)) | (polars.col("max_bigint") > 2 ** 53)
            )).any().alias("wide"),
            (~polars.col("empty") & (
                polars.col("min_timestamp").is_null() | polars.col("max_timestamp").is_null()
                | (polars.col("min_timestamp") < datetime(1677, 9, 21, 0, 12, 44))
                | (polars.col("max_timestamp") > datetime(2262, 4, 11, 23, 47, 16))
            )).any().alias("far"),
        ).collect()
        return {tuple(row[:4]): row[4:] for row in rows.rows()}
    of_type = stats_derived(stats, ("notes on kinds",), told)

    def noted(leaf):
        name, physical, logical, exact = leaf
        empty, wide, far = of_type.get(leaf, (False, True, True))
        # A leaf of a list has more values than its file has rows: how many
        # of them are NULL does not say that all are.
        if empty and _EXACT_TYPE_IN not in exact and (exact or "." not in name):
            note = KIND_EMPTY
        elif physical == "INT64" and logical in ("", "INT") and wide:
            note = KIND_WIDE
        elif logical in ("TIMESTAMP", "DATE") and ",utc" not in exact and "(nanoseconds," not in exact and far:
            note = KIND_FAR
        else:
            return leaf
        own, separator, where = exact.partition(_EXACT_TYPE_IN)
        return name, physical, logical, f"{own}{KIND_NOTE}{note}{separator}{where}"
    return [tuple(map(noted, layout)) if number in numbers else layout for number, layout in enumerate(kinds)]


def _is_decimal(logical: str) -> bool:
    return str(logical or "").upper() == "DECIMAL"


def _columns_of_several_types(
        kinds: List[Tuple[Tuple[str, str, str, str], ...]],
        in_turn: List[int],
        several: Set[str],
) -> Optional[Tuple[str, ...]]:
    """``columns_of_several_types`` for files of the numbers *in_turn*, in
    the order the files meet them."""
    told: Dict[str, Set[str]] = {}                  # the leaf's own exact type
    names: Dict[str, Set[Tuple[str, str]]] = {}     # physical and logical type
    not_told: Dict[str, Set[Tuple[str, str]]] = {}  # the same, of files without the exact type
    for n in in_turn:
        for name, physical, logical, exact in kinds[n]:
            low = fold_column_name(name)
            names.setdefault(low, set()).add((physical, logical))
            if exact:
                told.setdefault(low, set()).add(exact.partition(_EXACT_TYPE_IN)[0])
            else:
                not_told.setdefault(low, set()).add((physical, logical))
    for low, found in names.items():
        if len(told.get(low, ())) > 1:
            several.add(low)
        elif low in not_told and (
                len(found) > 1 or any(_is_decimal(logical) for _physical, logical in not_told[low])):
            several.add(low)
    if not several:
        return ()
    return _columns_as_first_spelled(
        kinds, in_turn, lambda name, _physical, _logical, _exact: fold_column_name(name) in several)


def _column_of_leaf(name: str, exact: str) -> Optional[str]:
    """The column a leaf of the statistics is in, or ``None`` where that is
    not told: a name with a dot in it, in a file described before the exact
    type, is the field of a struct or a column of that name."""
    where = exact.partition(_EXACT_TYPE_IN)[2]
    if where:
        first = json.loads(where)[0]                # the first step into it
        return first if isinstance(first, str) else None
    if "." in name and not exact:
        return None
    return name


def uncertified_float_columns(stored_stats_df, resources) -> Optional[Tuple[str, ...]]:
    """Names with potentially incomplete float bounds, or None for unknown layouts."""
    from supertable.legacy_columns import SYSTEM_COLUMNS

    if not resources:
        return ()
    if stored_stats_df is None or not stored_stats_df.height:
        return None
    try:
        layouts, kinds = stats_derived(
            stored_stats_df, ("column kinds",), lambda: _column_kinds(stored_stats_df))
        floats = set()
        checked = set()
        for path, column_count in resources.items():
            layout = layouts[path]
            if (layout, column_count) in checked:
                continue
            checked.add((layout, column_count))
            names = set()
            ambiguous = False
            for name, physical, logical, exact in kinds[layout]:
                top = _column_of_leaf(name, exact)
                can_be_float = physical in {"FLOAT", "DOUBLE"} or logical == "FLOAT16"
                if not physical or (top is None and can_be_float):
                    return None
                if top is None:
                    ambiguous = True
                names.add(top)
                if can_be_float:
                    floats.add(fold_column_name(top))
            if ambiguous:
                # The distinct prefixes are a lower bound on the number of
                # physical user columns. Equality accounts for every column
                # even where a dotted leaf can't be assigned to its parent.
                names = {fold_column_name(name.partition(".")[0]) for name, *_ in kinds[layout]}
            if column_count != len(names) + len(SYSTEM_COLUMNS):
                return None
        return tuple(sorted(floats))
    except (ValueError, KeyError, TypeError, IndexError, polars.exceptions.PolarsError):
        return None


def legacy_file_candidates(snapshot: Optional[Dict], stored_stats_df) -> frozenset[str]:
    """Files whose physical names may need to be read separately."""
    from supertable.legacy_columns import (
        SYSTEM_COLUMNS, UNCHECKED_FILES_KEY, names_checked, names_need_attention,
    )

    if not snapshot:
        return frozenset()
    pending = frozenset(snapshot.get(UNCHECKED_FILES_KEY) or ()) if names_checked(snapshot) else None
    if pending == frozenset():
        return pending
    columns_of = {resource["file"]: resource.get("columns")
                  for resource in snapshot.get("resources", ())
                  if isinstance(resource, dict) and resource.get("file")
                  and (pending is None or resource["file"] in pending)}
    if not columns_of or stored_stats_df is None or not stored_stats_df.height:
        return frozenset(columns_of)

    def layouts_to_check():
        by_file, layouts = stats_derived(stored_stats_df, ("column kinds",),
                                         lambda: _column_kinds(stored_stats_df))
        counts = {}
        for position, layout in enumerate(layouts):
            names = tuple(dict.fromkeys(_column_of_leaf(name, exact) for name, _, _, exact in layout))
            if None not in names and not names_need_attention(names):
                counts[position] = len(names) + len(SYSTEM_COLUMNS)
            elif None in names:
                # Each distinct prefix requires at least one physical column.
                # If that lower bound accounts for the complete file width,
                # none of those prefixes can hide another spelling or column.
                prefixes = {fold_column_name(name.partition(".")[0]) for name, _, _, _ in layout}
                if "" not in prefixes and not prefixes.intersection(SYSTEM_COLUMNS):
                    counts[position] = len(prefixes) + len(SYSTEM_COLUMNS)
        return by_file, counts

    try:
        by_file, counts = stats_derived(stored_stats_df, ("legacy column layouts",), layouts_to_check)
    except (ValueError, KeyError, TypeError, IndexError, polars.exceptions.PolarsError):
        return frozenset(columns_of)
    return frozenset(file for file, count in columns_of.items()
                     if count is None or counts.get(by_file.get(file)) != count)


#: Whether a legacy file holds two spellings of one system column that a
#: read shows as two columns (set in one row, or of two types), by
#: ``(storage, path, folded name)``: the file does not change, so it is read
#: for this once a process (``files_kept_for_their_names``).
_SPELLINGS_APART: "OrderedDict[Tuple[Any, str, str], bool]" = OrderedDict()
#: A row id whose value under a spelling is set, by ``(storage, path,
#: spelling)``: while the deletion vector does not hide it, the file holds a
#: live value there, and is not read again to be told so.
_LIVE_VALUE_AT: "OrderedDict[Tuple[Any, str, str], Any]" = OrderedDict()
_SPELLINGS_APART_LOCK = threading.Lock()
_SPELLINGS_APART_LIMIT = 65536


def _remembered(cache: "OrderedDict", key, value=None, *, store: bool = False):
    with _SPELLINGS_APART_LOCK:
        if store:
            cache[key] = value
            while len(cache) > _SPELLINGS_APART_LIMIT:
                cache.popitem(last=False)
            return value
        if key in cache:
            cache.move_to_end(key)
            return cache[key]
        return None


def _as_a_read_types_it(dtype):
    """*dtype*, read by polars from a Parquet file, as DuckDB types that
    column when a read compares two columns' types (``DESCRIBE``): a column
    of no type is an INTEGER, categories are text, a duration is a BIGINT,
    a timestamp is one type at milli- and microseconds and another at
    nanoseconds, every zoned timestamp one type."""
    base = dtype.base_type()
    if dtype == polars.Null:
        return polars.Int32
    if base in (polars.Categorical, polars.Enum):
        return polars.String
    if base == polars.Duration:
        return polars.Int64
    if base == polars.Datetime:
        if dtype.time_zone is not None:
            return ("TIMESTAMP WITH TIME ZONE",)
        return polars.Datetime("ns" if dtype.time_unit == "ns" else "us")
    if base in (polars.List, polars.Array):
        return ("LIST", _as_a_read_types_it(dtype.inner))
    if base == polars.Struct:
        return ("STRUCT", tuple((field.name, _as_a_read_types_it(field.dtype)) for field in dtype.fields))
    return dtype


def files_kept_for_their_names(snapshot: Optional[Dict], stored_stats_df, dead,
                               combined_dv: Optional[polars.DataFrame] = None,
                               profiler: Optional[Profiler] = None, *,
                               incoming_suffixes=()) -> frozenset[str]:
    """Of *dead*, the files a write that is about to drop them keeps.

    A user column spelled as a case variant of a system column
    (``__ROWID__``) is shown under a name that a read decides from every
    file of the table holding such a spelling, in the snapshot's order
    (``engine.legacy_columns.file_projections``): a column for each spelling
    where a file holds two spellings of the column set in one row or of two
    types, one column named by the first spelling met otherwise, and the
    suffixes in the order the spellings are met.  Dropping a file can change
    that, and a value of a row that stays is then shown under another name.
    Such a file stays, hidden by the deletion vector as ``compact_tombstones``
    keeps it; of several, the fewest that leave every value where it was.  A
    file whose leaving moves no value of a row that stays leaves, as before.

    The names are the statistics' (a file's footer where they do not tell
    them).  A file is read only where the names cannot answer: whether its
    two spellings of a column are set in one row (once a process), and
    whether a value that would be shown under another name is in a row that
    stays (*combined_dv* hides a row by its id).  Where a file cannot be
    read, every file of *dead* that holds such a spelling stays.
    """
    from supertable.legacy_columns import is_suffixed_system_column, unused_spelling

    candidates = legacy_file_candidates(snapshot, stored_stats_df)
    if not candidates or not (dead or incoming_suffixes):
        return frozenset()
    # A perfectly ordinary file can occupy a suffix needed by another
    # file. Include it in the layout comparison when reclaim might free it.
    inspect = candidates.union(dead)
    if incoming_suffixes:
        # Even a modern file can already hold a literal suffix.
        inspect = {r["file"] for r in snapshot["resources"] if r.get("file")}
    order = [resource.get("file") for resource in (snapshot or {}).get("resources", ())
             if isinstance(resource, dict) and resource.get("file") in inspect]
    p = profiler or get_null_profiler()
    # Until every name is known, any dead file might reserve a suffix.
    dropped: Optional[List[str]] = None
    try:
        columns_of = {resource.get("file"): resource.get("columns")
                      for resource in snapshot.get("resources", ()) if isinstance(resource, dict)}
        by_file, layouts = ({}, []) if stored_stats_df is None or not stored_stats_df.height else \
            stats_derived(stored_stats_df, ("column kinds",), lambda: _column_kinds(stored_stats_df))

        def names_of(file: str) -> Tuple[str, ...]:
            if file in by_file:
                names = tuple(dict.fromkeys(_column_of_leaf(name, exact) or name.partition(".")[0]
                                            for name, _, _, exact in layouts[by_file[file]]))
                if columns_of.get(file) == len(names) + len(SYSTEM_COLUMNS):
                    return names
            footer = _read_footer_metadata(file, profiler=p)
            if footer is None:
                raise ValueError(f"the columns of {file} cannot be told")
            return tuple(name for name in footer.schema.to_arrow_schema().names if name not in SYSTEM_COLUMNS)

        names = {file: names_of(file) for file in order}
        spelled = {file: [(position, name) for position, name in enumerate(names[file])
                          if fold_column_name(name) in SYSTEM_COLUMNS]
                   for file in order}
        holders = [file for file in order if spelled[file]]
        dropped = [file for file in order if file in dead and (
            spelled[file] or any(map(is_suffixed_system_column, names[file])))]
        if not dropped and not incoming_suffixes:
            return frozenset()
        # Names a suffix must not take: the columns of every file that stays.
        every = {file: {fold_column_name(_column_of_leaf(name, exact) or name.partition(".")[0])
                        for name, _, _, exact in layouts[n]} for file, n in by_file.items()}
        every.update((file, {fold_column_name(name) for name in names[file]}) for file in order)

        def taken_without(leaving: Set[str]) -> Set[str]:
            return {name for file, held in every.items() if file not in leaving for name in held}

        storage = getattr(_get_storage(), "endpoint", None)

        def apart(file: str, folded: str) -> bool:
            spellings = [name for _, name in spelled[file] if fold_column_name(name) == folded]
            if len(spellings) < 2:
                return False
            key = (storage, file, folded)
            known = _remembered(_SPELLINGS_APART, key)
            if known is not None:
                return known
            frame = _read_parquet_safe(file, profiler=p, columns=spellings, must_exist=True)
            if len({_as_a_read_types_it(frame.schema[name]) for name in spellings}) > 1:
                answer = True
            else:
                answer = bool(frame.select(polars.sum_horizontal(
                    [polars.col(name).is_not_null().cast(polars.Int32) for name in spellings]) > 1).to_series().any())
            return _remembered(_SPELLINGS_APART, key, answer, store=True)

        def shown(leaving: Set[str]) -> Dict[Tuple[str, int], str]:
            # engine.legacy_columns.file_projections, for these spellings.
            files = [file for file in holders if file not in leaving]
            apart_columns = {folded for folded in SYSTEM_COLUMNS
                             if any(apart(file, folded) for file in files)}
            free = taken_without(leaving)
            assigned: Dict[Tuple[str, ...], str] = {}
            out: Dict[Tuple[str, int], str] = {}
            for file in files:
                first: Dict[str, int] = {}
                for position, name in spelled[file]:
                    folded = fold_column_name(name)
                    if folded not in apart_columns and folded in first:
                        out[(file, position)] = out[(file, first[folded])]
                        continue
                    first.setdefault(folded, position)
                    key = (folded, name) if folded in apart_columns else (folded,)
                    if key not in assigned:
                        assigned[key] = unused_spelling(name, free)
                    out[(file, position)] = assigned[key]
            return out

        dead_ids = (combined_dv.select(polars.col(ROWID_COL).cast(polars.Int64)).unique()
                    if combined_dv is not None and combined_dv.height else None)
        live: Dict[Tuple[str, str], bool] = {}

        def has_a_live_value(file: str, name: str) -> bool:
            if (file, name) in live:
                return live[(file, name)]
            key = (storage, file, name)
            seen = _remembered(_LIVE_VALUE_AT, key)
            if seen is not None and (dead_ids is None or not dead_ids.filter(
                    polars.col(ROWID_COL) == seen).height):
                live[(file, name)] = True
                return True
            # A file without row ids holds no row the vector hides.
            frame = _read_parquet_safe(file, profiler=p, must_exist=True, columns=[name, ROWID_COL])
            frame = frame.filter(polars.col(name).is_not_null())
            if ROWID_COL in frame.columns:
                frame = frame.select(polars.col(ROWID_COL).cast(polars.Int64))
                if dead_ids is not None:
                    frame = frame.join(dead_ids, on=ROWID_COL, how="anti")
                if frame.height:
                    _remembered(_LIVE_VALUE_AT, key, frame.item(0, 0), store=True)
            live[(file, name)] = frame.height > 0
            return live[(file, name)]

        before = shown(set())
        if incoming_suffixes:
            assigned = {fold_column_name(alias) for alias in before.values()}
            for name in incoming_suffixes:
                if fold_column_name(name) in assigned:
                    raise ValueError(f"Column {name!r} is already the displayed name of a legacy "
                                     "column. Choose a different name to preserve existing values.")
            return frozenset()

        def moves(leaving: Set[str]) -> bool:
            after = shown(leaving)
            return any(before[place] != name and has_a_live_value(place[0], names[place[0]][place[1]])
                       for place, name in after.items())

        if not moves(set(dropped)):
            return frozenset()
        # The fewest: each in turn, the latest first, leaves if the others'
        # leaving with it moves nothing.
        leaving: Set[str] = set()
        for file in reversed(dropped):
            if not moves(leaving | {file}):
                leaving.add(file)
        return frozenset(file for file in dropped if file not in leaving)
    except Exception as e:  # noqa: BLE001 - what cannot be told is kept
        if incoming_suffixes:
            raise ValueError(f"Cannot safely add a suffixed column to this legacy layout. {e}") from e
        logging.warning(f"[reclaim] the files that decide how legacy columns are shown could not be "
                        f"told; every such file this write empties is kept: {e}")
        return frozenset(dead if dropped is None else dropped)


def recorded_file_column_names(stats) -> frozenset[str]:
    """Names to reserve when exposing legacy physical columns under suffixes."""
    if stats is None or not stats.height:
        return frozenset()

    def names():
        _, layouts = stats_derived(stats, ("column kinds",), lambda: _column_kinds(stats))
        return frozenset(_column_of_leaf(name, exact) or name
                         for layout in layouts for name, _, _, exact in layout)

    try:
        return stats_derived(stats, ("physical name spellings",), names)
    except (ValueError, KeyError, TypeError, IndexError, polars.exceptions.PolarsError):
        return frozenset()


def _columns_as_first_spelled(
        kinds: List[Tuple[Tuple[str, str, str, str], ...]],
        in_turn: List[int],
        wanted_leaf: Callable[[str, str, str, str], bool],
) -> Optional[Tuple[str, ...]]:
    """The columns that hold a leaf *wanted_leaf* says yes to, each once and
    spelled as the first file that holds the column spells it (the files of
    the numbers *in_turn*, in that order); ``None`` where that is not told.

    These are names a reader is to find in its scan: a scan names a column
    as the first file holding it does (``union_by_name``), and compares
    names as ``fold_column_name`` does."""
    wanted: Set[str] = set()
    for n in in_turn:
        for name, physical, logical, exact in kinds[n]:
            if wanted_leaf(name, physical, logical, exact):
                column = _column_of_leaf(name, exact)
                if column is None:
                    return None
                wanted.add(fold_column_name(column))
    if not wanted:
        return ()
    spelled: Dict[str, str] = {}
    for n in in_turn:
        for name, _physical, _logical, exact in kinds[n]:
            column = _column_of_leaf(name, exact)
            if column is not None:
                spelled.setdefault(fold_column_name(column), column)
            elif any(fold_column_name(maybe) in wanted and fold_column_name(maybe) not in spelled
                     for maybe in (name, name.partition(".")[0])):
                return None              # which file spells it first is not told
    return tuple(spelled[folded] for folded in spelled if folded in wanted)


def _is_a_date(logical: str, exact: str) -> bool:
    """Whether a leaf of the statistics is a DATE that a reader can keep
    from being compared by its bounds: a column, or a field of a struct.
    Not one inside a list or a map (``columns_of_dates_and_zones`` says
    why)."""
    if exact:
        leaf, _in, where = exact.partition(_EXACT_TYPE_IN)
        if not leaf.endswith(" DATE"):
            return False
        return not where or all(isinstance(step, str) for step in json.loads(where))
    return str(logical or "").upper() == "DATE"


def _zone_of_a_timestamp(physical: str, logical: str, exact: str) -> Optional[bool]:
    """``True`` for a leaf that is a timestamp with a zone, ``False`` for one
    that is not (and for what is no timestamp), ``None`` where the
    statistics do not record which."""
    if exact:
        leaf = exact.partition(_EXACT_TYPE_IN)[0]
        if " TIMESTAMP(" in leaf:
            said = leaf.partition(" TIMESTAMP(")[2]
            # One named only by its converted type is read with a zone by
            # one reader and without by another.
            return None if "converted" in said else ",utc" in said
        return None if "~TIMESTAMP" in leaf.upper() else False
    return None if str(logical or "").upper() == "TIMESTAMP" else False


def columns_of_dates_and_zones(
        file_keys: List[str],
        stored_stats_df: Optional[polars.DataFrame],
) -> Optional[Tuple[Tuple[str, ...], frozenset, frozenset]]:
    """Of the files *file_keys*: the columns that hold a DATE, named as a
    reader of the files in that order names them; the columns that hold a
    timestamp with a zone; and those that hold a timestamp of which the
    statistics do not record whether it has one (a file described before the
    exact type).  The last two as ``fold_column_name`` gives names.  ``None``
    when the statistics cannot say.

    What it is for: the query engine decides a comparison of a DATE with a
    value that has a zone from the column's least and greatest value where
    it can, taking a date's midnight for midnight in UTC, while row by row
    it takes it for midnight in the session's zone.  In a session that is
    not in UTC, with the bounds close around the day compared with (a file
    a day, and the files narrowed to that day), the row of that day was
    lost or let through:

        TimeZone Europe/Budapest, k DATE, one file holding 2024-03-31
        WHERE k = TIMESTAMPTZ '2024-03-31 00:00:00'   returned nothing
        WHERE k > TIMESTAMPTZ '2024-03-31 00:00:00'   returned the row

    An in-memory table does the same, so does ``now()`` for the constant,
    and a zoned column in a join.  The reader shows DATE columns through an
    expression in such a read, which keeps the column's bounds from the
    comparison (``engine_common.files_read``); these are the columns, and
    what a query needs to be such a read.

    A field of a struct is named by the column it is in.  A DATE inside a
    list or a map is not named: the engine carries a list's bounds through
    the expression, so ``l[1] = TIMESTAMPTZ '...'`` is decided as it was
    whatever the reader shows (sealed in the tests, which say so when a
    release changes it).  A DATE is told by its exact type, or by its
    logical type in a file described before that; one whose footer has no
    bounds for it there is not seen.
    """
    if not file_keys:
        return (), frozenset(), frozenset()
    if stored_stats_df is None or stored_stats_df.height == 0:
        return None
    try:
        of_file, kinds = stats_derived(
            stored_stats_df, ("column kinds",), lambda: _column_kinds(stored_stats_df))
        met: Set[int] = set()
        in_turn: List[int] = []
        for fk in file_keys:
            n = of_file[fk]
            if n not in met:
                met.add(n)
                in_turn.append(n)
        dates = _columns_as_first_spelled(
            kinds, in_turn, lambda _name, _physical, logical, exact: _is_a_date(logical, exact))
        if dates is None:
            return None
        with_zone: Set[str] = set()
        not_recorded: Set[str] = set()
        for n in in_turn:
            for name, physical, logical, exact in kinds[n]:
                zone = _zone_of_a_timestamp(physical, logical, exact)
                if zone is False:
                    continue
                column = _column_of_leaf(name, exact)
                # A name that cannot be placed is taken for both it can be.
                for maybe in ((column,) if column is not None else (name, name.partition(".")[0])):
                    (with_zone if zone else not_recorded).add(fold_column_name(maybe))
        return dates, frozenset(with_zone), frozenset(not_recorded - with_zone)
    except Exception:
        return None                      # a file the statistics do not describe


def columns_held(file_keys: List[str], stored_stats_df: Optional[polars.DataFrame]):
    """Names present in the scan, and the subset known to be plain scalars
    with no temporal type in *any* of the file layouts. Never take the last
    published schema as proof of the types in older files."""
    if not file_keys or stored_stats_df is None or stored_stats_df.height == 0:
        return None, frozenset()
    try:
        of_file, kinds = stats_derived(
            stored_stats_df, ("column kinds",), lambda: _column_kinds(stored_stats_df))
        held, uncertain = set(), set()
        for n in {of_file[fk] for fk in file_keys}:
            for name, _physical, _logical, exact in kinds[n]:
                column = _column_of_leaf(name, exact)
                if column is None:
                    return None, frozenset()
                folded = fold_column_name(column)
                held.add(folded)
                if exact not in {"INT32", "INT64", "BOOLEAN", "FLOAT", "DOUBLE", "BYTE_ARRAY STRING"}:
                    uncertain.add(folded)
        return frozenset(held), frozenset(held - uncertain)
    except Exception:
        return None, frozenset()


#: From how many kinds of one column on the order of the files can decide the
#: type a reader gives it (``_kinds_shown``).
_KINDS_THE_ORDER_DECIDES_FROM = 3


def _kinds_shown(
        kinds: List[Tuple[Tuple[str, str, str, str], ...]],
        numbers: Set[int],
) -> Tuple[Dict[int, frozenset], frozenset, Dict[int, Tuple[Tuple[str, str], ...]]]:
    """What the files numbered *numbers* show a reader, the columns whose
    type depends on the order they are read in, and each file's leaves.

    Returns ``(n -> the kinds of its columns, columns, n -> its leaves in
    footer order)``.  A kind is ``(name in lower case, physical type, logical
    type, exact type)``.

    A file described before the exact type was recorded has none.  It is
    taken to agree with the other files, as every file was then: where the
    files that do record one all record the same for a column, the file is
    given that one.  Where they record two or more, or none does, its exact
    type stays empty, a kind of its own.

    Not so a name with a dot in it.  Before the exact type, ``s.a`` named a
    struct's field and a column called ``"s.a"`` alike, and nothing says
    which of the two such a file has: given the one the other files record,
    a file with the column was taken for one with the struct, was left out
    of a read as showing nothing new, and the read then knew no column
    ``"s.a"``.  Its exact type stays empty, so one file of the kind is
    handed over with the rest.

    The second value names the columns of three or more kinds.  A reader
    takes the files in turn and widens a column's type with each kind it
    meets; for two kinds the result is the same in either order, for three it
    need not be (BIGINT, UBIGINT and DECIMAL(10,2) are DECIMAL(38,2) in that
    order and DECIMAL(22,2) with the decimal file second; sealed against the
    engine in the tests).  What decides it is the order in which the kinds
    are first met.

    A leaf is ``(name as the file spells it, where it sits)``: the second is
    empty for a column and the steps into a nested column for one of its
    fields, so that the field ``a`` of a struct ``s`` and a column named
    ``"s.a"`` are two leaves, as they are two columns to a reader.
    """
    recorded: Dict[Tuple[str, str, str], Set[str]] = {}
    for n in numbers:
        for name, physical, logical, exact in kinds[n]:
            known = recorded.setdefault((fold_column_name(name), physical, logical), set())
            if exact:
                known.add(exact)
    shown: Dict[int, frozenset] = {}
    leaves: Dict[int, Tuple[Tuple[str, str], ...]] = {}
    of_column: Dict[str, Set[Tuple[str, str, str, str]]] = {}
    for n in numbers:
        here = set()
        found: List[Tuple[str, str]] = []
        for name, physical, logical, exact in kinds[n]:
            low = fold_column_name(name)
            if not exact and "." not in name:
                known = recorded[(low, physical, logical)]
                if len(known) == 1:
                    exact = next(iter(known))
            kind = (low, physical, logical, exact)
            here.add(kind)
            of_column.setdefault(low, set()).add(kind)
            found.append((name, exact.partition(_EXACT_TYPE_IN)[2]))
        shown[n] = frozenset(here)
        leaves[n] = tuple(found)
    decided_by_order = frozenset(
        low for low, found in of_column.items() if len(found) >= _KINDS_THE_ORDER_DECIDES_FROM)
    return shown, decided_by_order, leaves


def _leaves_read_together(
        sequence_of_each_file: List[int],
        leaves: Dict[int, Tuple[Tuple[str, str], ...]],
) -> Tuple[Tuple[str, str], ...]:
    """The leaves a reader of these files finds, in its order:
    ``_columns_read_together`` for leaves that say where they sit
    (``_kinds_shown``).  Every leaf where it first appears, the files taken
    in turn; names are compared without case and spelled as first met."""
    taken: Set[int] = set()
    seen: Set[Tuple[str, str]] = set()
    out: List[Tuple[str, str]] = []
    for n in sequence_of_each_file:
        if n in taken:
            continue
        taken.add(n)
        for name, where in leaves[n]:
            key = (fold_column_name(name), where)
            if key not in seen:
                seen.add(key)
                out.append((name, where))
    return tuple(out)


def _with_the_columns_of_all(
        file_keys: List[str],
        kept: List[str],
        stored_stats_df: Optional[polars.DataFrame],
) -> List[str]:
    """*kept*, with as many of the other files of *file_keys* added back as it
    takes for a reader of them to find the columns a reader of all would.

    A table's files need not have the same columns: a column is added by one
    write and missing from the files before it.  The scan reads them by name
    (``union_by_name``), so the columns a query sees are those of the files it
    is handed: every name where it first appears, each with a type that all
    files holding it can be read as.  Handed fewer files, ``SELECT *`` came
    back with fewer columns, a column named in the query could be unknown to
    the reader, and a column could change its type.  Which files hold rows
    for a query is no reason for any of that.

    So the files left by pruning are compared with all of them by what the
    statistics record for each file: its columns in footer order, each with
    its physical, its logical and its exact type (``_kinds_shown``).  A file
    is added back for every column or kind of column the rest would otherwise
    not show; the rows it holds are filtered by the query's own ``WHERE``
    like any other.  For a column of three or more kinds the first file of
    each kind is added back, so that the kinds are met in the order a reader
    of all files meets them.  When the order of the columns cannot be kept
    that way, or a file is not described by the statistics at all, every file
    is handed over.

    Tables whose files all agree, which is nearly every table, are answered
    after one look-up per file.

    The exact type (``exact_type``) tells apart what the two type names do
    not: the width and the sign of a whole number, the unit and the zone of a
    timestamp, the precision and scale of a decimal, and a struct's field
    ``s.a`` from a column named ``"s.a"``.  A file described before it was
    recorded is taken to agree with the others in all of that, as before; a
    read handed such a file can give its column another type than a read of
    all (no row is lost by it).
    """
    if stored_stats_df is None or stored_stats_df.height == 0 or len(kept) >= len(file_keys):
        return kept
    try:
        of_file, kinds = stats_derived(
            stored_stats_df, ("column kinds",), lambda: _column_kinds(stored_stats_df))
        listed = [of_file[fk] for fk in file_keys]
    except KeyError:
        return file_keys                 # a file the statistics do not describe
    except Exception:                                  # pragma: no cover
        return file_keys
    distinct = set(listed)
    if len(distinct) == 1:
        return kept                      # every file has the same columns

    shown, decided_by_order, leaves = stats_derived(
        stored_stats_df, ("kinds shown", tuple(sorted(distinct))),
        lambda: _kinds_shown(kinds, distinct))
    wanted: Set[Tuple[str, str, str, str]] = set()
    for n in distinct:
        wanted |= shown[n]

    chosen = set(kept)
    have: Set[Tuple[str, str, str, str]] = set()
    for n in {of_file[fk] for fk in kept}:
        have |= shown[n]
    if decided_by_order:
        # The first file of each kind of such a column.  It is the first file
        # of its number: files of one number show the same kinds.
        met: Set[int] = set()
        first: Set[Tuple[str, str, str, str]] = set()
        for fk, n in zip(file_keys, listed):
            if n in met:
                continue
            met.add(n)
            new = {kind for kind in shown[n] if kind[0] in decided_by_order} - first
            if new:
                first |= new
                chosen.add(fk)
                have |= shown[n]
            if len(met) == len(distinct):
                break
    if have != wanted:
        for fk, n in zip(file_keys, listed):
            if fk in chosen or shown[n] <= have:
                continue
            chosen.add(fk)
            have |= shown[n]
            if have == wanted:
                break
    together = [fk for fk in file_keys if fk in chosen]
    if (_leaves_read_together([of_file[fk] for fk in together], leaves)
            != _leaves_read_together(listed, leaves)):
        return file_keys
    return together


def _schema_covering_subset(
        file_keys: List[str],
        stored_stats_df: Optional[polars.DataFrame],
) -> List[str]:
    """Smallest subset of *file_keys* exposing every column the full set does.

    Used only when pruning excluded every file. One file is almost always
    enough — but not always, and that is the whole difficulty. The reflection
    scan runs with ``union_by_name=TRUE`` precisely because a lake's files can
    carry different schemas after an evolution, so a query projecting a column
    that only the newer files have would fail to bind against an arbitrary
    single file. Covering the union keeps any projection that bound against
    the unpruned set binding against this one.

    Greedy set cover, which is not guaranteed minimal but is within a log
    factor and runs on a handful of files in the only case that reaches here.
    Ties break on the caller's ordering, so the result is deterministic.

    Falls back to the full list whenever the columns cannot be established —
    a missing stats frame, or files absent from it. Returning too many is
    slow; returning too few fails the query.
    """
    if stored_stats_df is None or stored_stats_df.height == 0:
        return file_keys

    def _columns_by_file() -> Dict[str, Set[str]]:
        grouped = (
            stored_stats_df
            .select(["file_path", "column_name"])
            .group_by("file_path")
            .agg(polars.col("column_name").unique())
        )
        return {
            row["file_path"]: set(row["column_name"])
            for row in grouped.iter_rows(named=True)
        }

    try:
        cols_by_file = stats_derived(stored_stats_df, ("columns by file",), _columns_by_file)
    except Exception:                                  # pragma: no cover
        return file_keys

    # Only reason about files we actually have column information for. A file
    # with none could be hiding any column, so its presence forces the safe
    # answer rather than a guess.
    if any(fk not in cols_by_file for fk in file_keys):
        return file_keys

    universe: Set[str] = set()
    for fk in file_keys:
        universe |= cols_by_file[fk]
    if not universe:
        return file_keys

    chosen: List[str] = []
    covered: Set[str] = set()
    remaining = list(file_keys)
    while covered != universe and remaining:
        best = max(remaining, key=lambda fk: len(cols_by_file[fk] - covered))
        gain = cols_by_file[best] - covered
        if not gain:
            break            # no file adds anything; cannot cover the union
        chosen.append(best)
        covered |= gain
        remaining.remove(best)

    if covered != universe or not chosen:
        return file_keys     # could not prove the schema is preserved

    # Restore the caller's ordering: downstream matches these against the
    # stats frame and against resolved paths, and a stable order keeps plans
    # and seals reproducible.
    order = {fk: i for i, fk in enumerate(file_keys)}
    return sorted(chosen, key=order.__getitem__)


# ===========================================================================
# Consumer 5c: the order a table's files are handed to a top-N read in
# ---------------------------------------------------------------------------
# ``SELECT ... FROM t ORDER BY c DESC LIMIT n`` has no predicate, so no file
# is pruned, and DuckDB reads the files in the order it is given them: the
# order they were written in, oldest first.  Its top-N operator skips a row
# group once it holds n rows that beat the group's bounds, which never happens
# while every file it opens next holds newer rows than all before it: the
# whole table is read for n rows (1.5 s for 1,000 of 10,000,000 rows on two
# threads; 85 ms with the same files newest first).
#
# So for that shape (``SQLParser.get_scan_order``) the files are handed over
# in the order of the column's stored bounds.  The order of the files is a
# hint to the engine and never decides which rows come back, but it is seen in
# one place: a reader of several files takes each column's name, and for
# ``SELECT *`` its position, from the first file that has it.  The files are
# therefore reordered only when the statistics show that this comes out the
# same either way; in every other case they are left as they are listed.
# ===========================================================================

#: The statistics' typed bounds, as ``_stored_lane`` reads them.
_STATS_LANES = (
    ("bigint", "min_bigint", "max_bigint"),
    ("double", "min_double", "max_double"),
    ("timestamp", "min_timestamp", "max_timestamp"),
    ("string", "min_string", "max_string"),
)


def _file_bounds(
        stored_stats_df: polars.DataFrame,
        column: str,
) -> Dict[str, Tuple[str, object, object]]:
    """``file_path -> (lane, lowest min, highest max)`` of *column*, named in
    any case, over the file's row groups.

    A file is left out when none of its row groups has bounds for the column
    (no statistics, only NULLs, a type that is not routed) or when its row
    groups disagree about the lane.

    The frame's columns are taken as they are and walked here: on a frame of
    a few hundred rows one polars expression costs milliseconds in its query
    engine, and this runs for the first read of every new statistics file.
    """
    wanted = fold_column_name(column)
    names = stored_stats_df.get_column("column_name").to_list()
    at = [i for i, name in enumerate(names) if name is not None and fold_column_name(name) == wanted]
    if not at:
        return {}

    def taken(name: str) -> list:
        return stored_stats_df.get_column(name).gather(at).to_list()

    paths, available = taken("file_path"), taken("stats_available")
    lanes = [(lane, taken(lo), taken(hi)) for lane, lo, hi in _STATS_LANES]
    out: Dict[str, Tuple[str, object, object]] = {}
    mixed: Set[str] = set()
    for k, fp in enumerate(paths):
        if fp is None or not available[k]:
            continue
        for lane, lows, highs in lanes:           # the first lane that is filled: _stored_lane
            lo, hi = lows[k], highs[k]
            if lo is not None and hi is not None:
                break
        else:
            continue
        if lo != lo or hi != hi:                  # NaN orders nothing
            continue
        seen = out.get(fp)
        if seen is None:
            out[fp] = (lane, lo, hi)
        elif seen[0] != lane:
            mixed.add(fp)
        else:
            out[fp] = (lane, min(seen[1], lo), max(seen[2], hi))
    for fp in mixed:
        out.pop(fp, None)
    return out


def _column_sequences(
        stored_stats_df: polars.DataFrame,
) -> Tuple[Dict[str, int], List[Tuple[str, ...]]]:
    """Which columns each file has, in the order its footer lists them.

    Returns ``(file_path -> n, sequences)`` where ``sequences[n]`` is the
    file's column paths; files with the same columns in the same order share
    one *n*.  The statistics hold a row for every column of every row group,
    written in footer order (``_stats_rows_for_metadata``) and kept in that
    order when they are carried forward (``build_stats_file`` filters and
    appends), so the rows of a file's first row group are its columns as a
    reader finds them.  The system columns are not recorded; no read returns
    them.

    Taken from ``_column_kinds``, which a read with a condition asks for the
    same frame: the names there, without the kinds, and the files that differ
    in kinds alone numbered as one."""
    of_kind, kinds = stats_derived(
        stored_stats_df, ("column kinds",), lambda: _column_kinds(stored_stats_df))
    known: Dict[Tuple[str, ...], int] = {}
    sequences: List[Tuple[str, ...]] = []
    number: List[int] = []
    for sequence in kinds:
        names = tuple(name for name, _physical, _logical, _exact in sequence)
        n = known.get(names)
        if n is None:
            n = known[names] = len(sequences)
            sequences.append(names)
        number.append(n)
    return {fp: number[k] for fp, k in of_kind.items()}, sequences


def _columns_read_together(
        sequence_of_each_file: List[int],
        sequences: List[Tuple[str, ...]],
) -> Tuple[str, ...]:
    """The columns a reader of these files finds, in its order.

    Every name where it first appears, the files taken in turn; names are
    compared without case and spelled as first met.  That is DuckDB's
    ``union_by_name`` (sealed against the engine in the tests)."""
    taken: Set[int] = set()
    seen: Set[str] = set()
    out: List[str] = []
    for n in sequence_of_each_file:
        if n in taken:
            continue
        taken.add(n)
        for name in sequences[n]:
            low = fold_column_name(name)
            if low not in seen:
                seen.add(low)
                out.append(name)
    return tuple(out)


def order_files_by_stats(
        file_keys: List[str],
        stored_stats_df: Optional[polars.DataFrame],
        column: str,
        descending: bool,
        every_column: bool,
) -> List[str]:
    """*file_keys* in the order of *column*'s stored bounds, for a read that
    takes its first rows by that column.

    Descending: the file with the highest value first; ascending: the one with
    the lowest.  Files the statistics give no bounds for go last, as listed.

    Returns *file_keys* itself, unchanged, unless the statistics show that
    the read returns the same columns either way:

    * every file is described by the statistics;
    * the files have the same columns in the same order; or, when they do
      not, the columns a reader finds (each name where it first appears,
      spelled as first met) are the same in both orders, and no column is
      nested;
    * with nested columns and *every_column* (``SELECT *``) the files are
      left as listed even when they agree: the statistics name a nested field
      by a dotted path, which cannot be told from a column whose name has a
      dot in it, and ``SELECT *`` shows the difference;
    * no column is of three or more kinds in the files (``_kinds_shown``):
      the type a reader gives such a column can depend on the order in which
      it meets the kinds.  For one kind or two it does not (sealed against
      the engine in the tests).

    Which rows come back never depends on the order: this is called only for
    a query whose own ORDER BY pins them.
    """
    if stored_stats_df is None or stored_stats_df.height == 0 or len(file_keys) < 2:
        return file_keys
    if len(set(file_keys)) != len(file_keys):
        return file_keys

    bounds = stats_derived(
        stored_stats_df, ("file bounds", fold_column_name(column)),
        lambda: _file_bounds(stored_stats_df, column),
    )
    bounded = [fk for fk in file_keys if fk in bounds]
    if not bounded:
        return file_keys
    # Whole numbers and fractions order together; nothing else does.
    lanes = {"number" if bounds[fk][0] in ("bigint", "double") else bounds[fk][0]
             for fk in bounded}
    if len(lanes) != 1:
        return file_keys

    if descending:
        ordered = sorted(bounded, key=lambda fk: (bounds[fk][2], bounds[fk][1]), reverse=True)
    else:
        ordered = sorted(bounded, key=lambda fk: (bounds[fk][1], bounds[fk][2]))
    if len(bounded) != len(file_keys):
        ordered.extend(fk for fk in file_keys if fk not in bounds)
    if ordered == file_keys:
        return file_keys

    of_file, sequences = stats_derived(
        stored_stats_df, ("column sequences",),
        lambda: _column_sequences(stored_stats_df),
    )
    try:
        listed = [of_file[fk] for fk in file_keys]
    except KeyError:
        return file_keys                 # a file the statistics do not describe
    distinct = set(listed)
    nested = any("." in name for n in distinct for name in sequences[n])
    if len(distinct) > 1:
        if nested:
            return file_keys
        reordered = [of_file[fk] for fk in ordered]
        if (_columns_read_together(listed, sequences)
                != _columns_read_together(reordered, sequences)):
            return file_keys
    elif nested and every_column:
        return file_keys
    # The kinds of the columns, which the names do not show.
    kind_of, kinds = stats_derived(
        stored_stats_df, ("column kinds",), lambda: _column_kinds(stored_stats_df))
    try:
        numbers = {kind_of[fk] for fk in file_keys}
    except KeyError:                                   # pragma: no cover
        return file_keys
    if len(numbers) > 1:
        _shown, decided_by_order, _leaves = stats_derived(
            stored_stats_df, ("kinds shown", tuple(sorted(numbers))),
            lambda: _kinds_shown(kinds, numbers))
        if decided_by_order:
            return file_keys
    return ordered


# ===========================================================================
# Stats + tombstone artifact accessors + in-process caches
# ---------------------------------------------------------------------------
# The stats parquet is read on every overwrite/delete (write-path pruning) and
# on every filtered read (query estimation); the tombstone (deletion-vector)
# parquet is read on every overwrite/delete to carry the vector forward.
# Re-reading either from object storage each time would defeat the point of
# having one consolidated artifact, so we keep the *latest* version of each
# table's stats — and, symmetrically, its deletion-vector — in memory.
#
# Cache semantics (deliberately minimal):
#   * Keyed by the table's stats directory; each entry holds exactly one
#     ``(path, DataFrame)`` — the most recent version seen for that table.
#   * A versioned stats filename is immutable, so a cache hit (cached path ==
#     requested path) can never be stale: a new write produces a NEW path, which
#     misses and reads fresh.
#   * Historical (time-travel) reads pass ``allow_cache=False`` so they read the
#     old version fresh WITHOUT evicting the table's cached latest.
#   * Writers call :func:`cache_stats` with the just-built frame, so the next
#     read is served from memory with no storage round-trip at all.
# ===========================================================================

# The hour folders a statistics file or a deletion-vector part is filed under.
_FRAME_CACHE_PARTITION_TAIL = re.compile(r"(?:[/\\]+(?:year|month|day|hour)=\d+)+$")


class _PathKeyedFrameCache:
    """Process-wide LRU of each table's latest artifact frame (one per table).

    Keyed by the artifact's *directory*; each entry holds exactly one
    ``(path, DataFrame)`` — the most recent version seen for that table.  A
    versioned artifact filename is immutable, so a cache hit (cached path ==
    requested path) can never be stale: a new write produces a NEW path, which
    misses and reads fresh.  The cap is resolved dynamically per call via
    *cap_getter* (so a settings change / test patch takes effect immediately);
    ``<= 0`` disables the cache.  Backs both the stats and tombstone caches.
    """

    __slots__ = ("_lock", "_entries", "_cap_getter")

    def __init__(self, cap_getter: Callable[[], int]) -> None:
        self._lock = threading.Lock()
        # table_key -> (path, DataFrame)
        self._entries: "OrderedDict[str, Tuple[str, polars.DataFrame]]" = OrderedDict()
        self._cap_getter = cap_getter

    @staticmethod
    def _key(path: str) -> str:
        # All versions of a table's artifact live under one directory: in it,
        # or, since they are filed by the hour, in year=/month=/day=/hour=
        # folders below it (``hourly_partition_subpath``).  Those folders are
        # left out of the key.  With them in it a table had an entry for
        # every hour it was written in, and the frames of the hours gone by,
        # which no path asks for again, were kept until as many newer entries
        # as the cap allows had pushed them out: one frame of a table's
        # statistics and one of its deletion vector for every hour, where the
        # cache is meant to hold the latest of each.
        directory = os.path.dirname(path)
        return _FRAME_CACHE_PARTITION_TAIL.sub("", directory) or directory

    def _cap(self) -> int:
        try:
            return int(self._cap_getter())
        except Exception:
            return 64

    def get(self, path: str) -> Optional[polars.DataFrame]:
        """Return the cached frame iff the cached path matches *exactly*."""
        if self._cap() <= 0:
            return None
        key = self._key(path)
        with self._lock:
            entry = self._entries.get(key)
            if entry is not None and entry[0] == path:
                self._entries.move_to_end(key)
                return entry[1]
        return None

    def put(self, path: str, df: polars.DataFrame) -> None:
        cap = self._cap()
        if cap <= 0:
            return
        key = self._key(path)
        with self._lock:
            self._entries[key] = (path, df)
            self._entries.move_to_end(key)
            while len(self._entries) > cap:
                self._entries.popitem(last=False)

    def clear(self) -> None:
        with self._lock:
            self._entries.clear()


def _stats_cache_cap() -> int:
    return int(settings.SUPERTABLE_STATS_CACHE_MAX_TABLES)


def _tombstone_cache_cap() -> int:
    return int(settings.SUPERTABLE_TOMBSTONE_CACHE_MAX_TABLES)


_STATS_CACHE = _PathKeyedFrameCache(_stats_cache_cap)
_TOMBSTONE_CACHE = _PathKeyedFrameCache(_tombstone_cache_cap)


# ---------------------------------------------------------------------------
# What a read derives from a statistics frame, kept for as long as the frame
# ---------------------------------------------------------------------------
# Pruning needs each file's bounds for the columns a query constrains, and
# projection sizing each file's stored bytes for the columns it names.  Both
# were worked out of the frame again for every read, with polars, on a frame
# of a few hundred rows, where one polars call costs milliseconds on its
# thread pool: 6 to 9 ms for pruning and 7 to 14 ms for sizing, of every read
# that has a predicate and names its columns.
#
# What is derived depends on the frame and on the columns asked about, not on
# the values a query compares them with, so it is kept: per frame object,
# under the columns.  A frame is never changed in place (a write builds a new
# frame under a new path, and the cache above then holds that one), so
# nothing derived from a frame can go stale while the frame lives, and it is
# found only through that very object (a weak reference: a frame that is gone
# is not kept alive, and what was derived from it is dropped the next time
# something is kept).  A frame that is not cached (time travel, the cache
# switched off) is a new object for every read and derives what it derived
# before.
#
# What is handed out is shared between reads and must not be changed.
# ---------------------------------------------------------------------------

#: Values remembered per frame; the least recently asked for goes first.  A
#: bounds index takes about 1 KB of Python memory a file (measured: 3.3 to
#: 4.5 MiB for one to three columns of 4,000 files, whose frame is 3.7 MiB;
#: 0.13 MiB for 100 files), the stored bytes of a column set 0.25 KB a file.
_STATS_DERIVED_MAX_PER_FRAME = 8
_STATS_DERIVED_LOCK = threading.Lock()
# id(frame) -> (weak reference to the frame, key -> what was derived)
_STATS_DERIVED: Dict[int, Tuple[Any, "OrderedDict[Any, Any]"]] = {}


def stats_derived(frame: Any, key: Any, build: Callable[[], Any]) -> Any:
    """What *build* makes of the statistics *frame* for *key*, made once per frame.

    *key* names what is derived and for which columns; *build* takes no
    argument and derives it.  The value of an earlier call with the same frame
    object and an equal key is returned without calling *build*.  An exception
    from *build* is the caller's and nothing is kept.
    """
    if frame is None:
        return build()
    ident = id(frame)
    with _STATS_DERIVED_LOCK:
        entry = _STATS_DERIVED.get(ident)
        # ``is``: an id is used again once its object is gone.
        if entry is not None and entry[0]() is frame and key in entry[1]:
            entry[1].move_to_end(key)
            return entry[1][key]

    value = build()

    try:
        reference = weakref.ref(frame)
    except TypeError:                       # cannot be remembered: derived every time
        return value
    with _STATS_DERIVED_LOCK:
        entry = _STATS_DERIVED.get(ident)
        if entry is None or entry[0]() is not frame:
            # A frame not seen before.  Whatever was kept for frames that are
            # gone goes now: there is no other moment at which it would.
            for gone in [i for i, (ref, _) in _STATS_DERIVED.items() if ref() is None]:
                del _STATS_DERIVED[gone]
            entry = (reference, OrderedDict())
            _STATS_DERIVED[ident] = entry
        kept = entry[1]
        kept[key] = value
        kept.move_to_end(key)
        while len(kept) > _STATS_DERIVED_MAX_PER_FRAME:
            kept.popitem(last=False)
    return value


def forget_stats_derived() -> None:
    """Drop everything derived from statistics frames (tests)."""
    with _STATS_DERIVED_LOCK:
        _STATS_DERIVED.clear()


def load_stats(
        stats_path: Optional[str],
        *,
        allow_cache: bool = True,
        profiler: Optional[Profiler] = None,
) -> Optional[polars.DataFrame]:
    """Load a table's stats parquet, serving the latest version from memory.

    *allow_cache* must be ``True`` only when *stats_path* is the table's CURRENT
    (latest) stats version — that version is what gets memoised.  Time-travel
    reads of an older version must pass ``allow_cache=False`` so they read fresh
    without disturbing the cached latest.
    """
    if not stats_path:
        return None
    p = profiler or get_null_profiler()
    cached = _STATS_CACHE.get(stats_path)
    if cached is not None:
        p.add("stats_cache_hit", 1)
        return cached
    p.add("stats_cache_miss", 1)
    df = _read_parquet_safe(stats_path, profiler=p)
    if df is not None and allow_cache:
        _STATS_CACHE.put(stats_path, df)
    return df


def cache_stats(stats_path: Optional[str], df: Optional[polars.DataFrame]) -> None:
    """Seed the cache with a freshly built latest-version stats frame.

    Called by writers right after :func:`build_stats_file` so the very next
    read (this process's next overwrite/delete or query) needs no storage read.
    """
    if stats_path and df is not None:
        _STATS_CACHE.put(stats_path, df)


def load_tombstone(
        tombstone_path: Optional[str],
        *,
        allow_cache: bool = True,
        required: bool = False,
        profiler: Optional[Profiler] = None,
) -> Optional[polars.DataFrame]:
    """Load a table's deletion-vector parquet, serving the latest from memory.

    Symmetric to :func:`load_stats`.  *allow_cache* must be ``True`` only when
    *tombstone_path* is the table's CURRENT (latest) deletion-vector version —
    that version is what gets memoised; time-travel/older reads must pass
    ``allow_cache=False``.

    A required load raises if any named part cannot be read. Only complete
    loads enter the cache, so a lenient caller can never seed a truncated
    vector for a later writer. An empty pointer needs no read.
    """
    parts = tombstone_parts(tombstone_path)
    if not parts:
        return None
    p = profiler or get_null_profiler()
    # The cache key is the whole part list: a delta appended by the next write
    # produces a different list, which misses and re-reads — the same
    # immutability guarantee the single-path form relied on.
    cache_key = _parts_cache_key(parts)
    cached = _TOMBSTONE_CACHE.get(cache_key)
    if cached is not None:
        p.add("tombstone_cache_hit", 1)
        return cached
    p.add("tombstone_cache_miss", 1)
    df = load_tombstone_parts(parts, profiler=p, required=required)
    if df is not None and allow_cache and required:
        _TOMBSTONE_CACHE.put(cache_key, df)
    return df


def _parts_cache_key(parts: List[str]) -> str:
    """Stable cache key for a part list.

    Keeps the directory as the leading component so _PathKeyedFrameCache still
    evicts per table (it keys on os.path.dirname).
    """
    if len(parts) == 1:
        return parts[0]
    digest = hashlib.sha1("\n".join(parts).encode("utf-8")).hexdigest()[:16]
    return os.path.join(os.path.dirname(parts[-1]), f"__parts_{len(parts)}_{digest}")


def load_tombstone_parts(
        parts: List[str],
        profiler: Optional[Profiler] = None,
        required: bool = False,
) -> Optional[polars.DataFrame]:
    """Read and union the deletion-vector parts.

    Returns None only when NO part yielded rows.  With *required*, a part
    that cannot be read, is not in the storage, or is no deletion-vector part
    (it has no ``__rowid__`` column) raises: the parts are the ones the
    table's snapshot names, and a vector put together without one of them
    brings back exactly the rows that part recorded.  A missing part used to
    be passed over even then, and the next checkpoint, reclaim or drain wrote
    the shortened vector down as the table's.
    """
    p = profiler or get_null_profiler()
    frames: List[polars.DataFrame] = []
    for part in parts:
        df = _read_parquet_safe(part, profiler=p, required=required, must_exist=required)
        if required and (df is None or ROWID_COL not in df.columns):
            raise ValueError(
                f"{part}: named by the table's snapshot as a part of its deletion "
                f"vector, and has no {ROWID_COL} column")
        if df is not None and df.height and ROWID_COL in df.columns:
            frames.append(df)
    if not frames:
        return None
    if len(frames) == 1:
        # Return the frame itself — no projection, no copy.  Single-part is the
        # common case (right after a checkpoint, and for every table that has
        # never been deleted from more than once).
        return frames[0]
    return polars.concat(
        [f.select([TOMBSTONE_FILE_COL, ROWID_COL]) for f in frames],
        how="vertical",
    ).unique(subset=[ROWID_COL], keep="first")


def cache_tombstone(tombstone_path: Optional[str], df: Optional[polars.DataFrame]) -> None:
    """Seed the cache with a freshly built latest-version deletion-vector frame.

    Called by writers right after the tombstone pointer is finalised so the next
    write's carry-forward read (this process's next overwrite/delete) needs no
    storage round-trip.  No-op when the vector was fully consumed this write
    (``tombstone_path`` is ``None``) or unchanged with no frame in hand.
    """
    parts = tombstone_parts(tombstone_path)
    if parts and df is not None:
        _TOMBSTONE_CACHE.put(_parts_cache_key(parts), df)


def compact_tombstones(
        snapshot: dict,
        tombstone_df: polars.DataFrame,
        data_dir: str,
        compression_level: int,
        table_config: Optional[dict] = None,
        profiler: Optional[Profiler] = None,
        footer_md_out: Optional[Dict] = None,
        left_out: Optional[List[polars.DataFrame]] = None,
        placed: Optional[Dict[str, List[str]]] = None,
        unread: Optional[Set[str]] = None,
) -> Tuple[int, List[Dict], Set[str]]:
    """Physically drop tombstoned rows from the data files that hold them.

    *tombstone_df* is the deletion-vector (columns ``__file__`` + ``__rowid__``).
    Only the data files named in ``__file__`` are read and rewritten — a
    targeted compaction. For each, rows whose ``__rowid__`` is in the vector
    are anti-joined out and the survivors written to a new file; the original
    is sunset. Survivors keep their original ``__rowid__`` (no remapping).

    The caller clears the pointer only when no pairs remain. Older snapshots
    can still reference the original files. Where removal could change legacy
    column names, the current snapshot keeps the file and its deletion pairs.

    *left_out* (optional) takes the pairs of the vector that were NOT taken
    out, as ``(__file__, __rowid__)`` frames: a pair that names a file the
    snapshot does not list, or a row id that is not in the file it is said to
    be in.  The writer produces no such pair: it drains before it merges,
    and a pair is made from the row as it is read from its file.  But the
    row such a pair hides may still be in another file (files merged by
    something that did not drain first, a vector or snapshot put there by
    hand), and reads hide it by its id wherever it is.  The caller keeps
    those pairs as the table's vector (``undrained_vector``) instead of
    clearing the pointer over them, which would bring every such row back.
    A pair whose row is not in the live file it names is kept under
    ``TOMBSTONE_NO_FILE``, so that it is not counted against that file.
    Without the list the caller cannot know, as before.

    *footer_md_out* (optional) takes the footer of every file written here,
    keyed by path, as ``compact_resources`` documents: the caller then needs
    no read of a new file to know its statistics or its schema.

    *placed* (optional) is given, for every file written here, the file it
    was written from (``new file -> [source file]``), as ``compact_resources``
    documents: the survivors of a file then stand where the file stood.

    *unread* (optional, with *left_out*) is given the files that could not be
    read or are not there.  They stay in the table and their pairs in the
    vector, so no row comes back and none is lost: the drain a write does on
    its way must not fail the write for a file the write has no need of.
    Without it such a file raises, which is what an explicit compaction does.

    Returns ``(removed_rows, new_resources, sunset_files)``.
    """
    p = profiler or get_null_profiler()
    if tombstone_df is None or tombstone_df.height == 0:
        return 0, [], set()

    resources = snapshot.get("resources") or []
    by_path = {r.get("file"): r for r in resources if r.get("file")}

    removed = 0
    new_resources: List[Dict] = []
    sunset_files: Set[str] = set()

    files_with_deletes = (
        tombstone_df.select(TOMBSTONE_FILE_COL).unique().get_column(TOMBSTONE_FILE_COL).to_list()
    )
    p.add("tombstone_files_total", len(files_with_deletes))

    # Split the deletion-vector by data file ONCE.  Selecting a file's dead
    # row-ids with ``tombstone_df.filter(col(__file__) == file_path)`` inside
    # the loop re-scans the WHOLE vector per file — O(vector x files), and the
    # vector runs to ``MAX_TOMBSTONE_ROWS`` (1 M by default) while ``compact()``
    # processes the full vector, even when some pairs must be kept.
    # One ``partition_by`` is O(vector) total.
    # ``include_key=False`` keeps the (wide, repeated) path column out of the
    # partitions; each partition is therefore already the single ``__rowid__``
    # column the anti-join needs.
    with p.span("tombstone.partition_vector"):
        dead_by_file: Dict[str, polars.DataFrame] = {
            (key[0] if isinstance(key, tuple) else key): part
            for key, part in tombstone_df.select(
                [TOMBSTONE_FILE_COL, ROWID_COL]
            ).partition_by(
                TOMBSTONE_FILE_COL, as_dict=True, include_key=False
            ).items()
        }

    def _leave(file_path: Optional[str], rowids: polars.DataFrame) -> None:
        """Pairs that stay in the vector: their rows were not taken out."""
        if left_out is None or rowids is None or rowids.height == 0:
            return
        left_out.append(rowids.select(
            polars.lit(file_path or TOMBSTONE_NO_FILE, dtype=polars.Utf8).alias(TOMBSTONE_FILE_COL),
            polars.col(ROWID_COL).cast(polars.Int64),
        ))
        p.add("tombstone_rows_left", int(rowids.height))

    for file_path in files_with_deletes:
        resource = by_path.get(file_path)
        if not resource:
            # The snapshot does not list the file the pairs name: nothing is
            # rewritten for them, and they are not consumed.
            _leave(file_path, dead_by_file.get(file_path))
            continue
        file_size = int(resource.get("file_size") or 0)
        # required=True: this is the ONLY physical drain (Phase B is row-preserving
        # and never re-drops these rows), and the callers clear the deletion-vector
        # pointer unconditionally once the vector was non-empty.  If a transient
        # backend error here were swallowed to None, this file's tombstoned rows
        # would be silently skipped yet the pointer cleared -> the rows RESURRECT on
        # read.  Failing loud aborts the write/compact with the prior snapshot +
        # vector intact for retry (matches the carry-forward DV-pointer reads).  A
        # genuine absence still returns None (file already sunset/raced -> its rows
        # are gone, so skipping it is correct).
        # must_exist: a file the snapshot lists and the storage does not have
        # ends the compaction as an unreadable one does.  Passed over, its
        # pairs were consumed with the rest.
        part = dead_by_file.get(file_path)
        try:
            existing_df = _read_parquet_safe(
                file_path, profiler=p, file_size=file_size, must_exist=True
            )
        except Exception as e:
            if unread is None or left_out is None:
                raise
            unread.add(file_path)
            p.add("tombstone_files_unread", 1)
            logging.warning(f"[tombstone] {file_path} could not be read; its deleted rows stay in the vector: {e}")
            _leave(file_path, part)
            continue
        if existing_df is None or ROWID_COL not in existing_df.columns:
            # A file without row ids holds no row the vector can name.
            _leave(TOMBSTONE_NO_FILE, part)
            continue

        if part is None:
            # Cannot happen: every key of ``files_with_deletes`` came from the
            # same column the partition was built on.  Treated as "no deletes".
            continue
        dead_ids = part.unique()
        with p.span("tombstone.anti_join"):
            kept_df = existing_df.join(dead_ids, on=ROWID_COL, how="anti")
        difference = existing_df.height - kept_df.height
        if left_out is not None:
            # The row ids the vector says are in this file and that are not.
            # Looked for id by id, not by counting the rows taken out: a file
            # in which a row id is there twice would make up in the count for
            # an id that is not there at all.
            _leave(TOMBSTONE_NO_FILE, dead_ids.join(
                existing_df.select(polars.col(ROWID_COL).cast(dead_ids.schema[ROWID_COL])),
                on=ROWID_COL, how="anti"))
        if difference == 0:
            continue

        legacy_spellings = _legacy_system_spellings(existing_df.columns)
        from supertable.legacy_columns import is_suffixed_system_column

        reserves_suffix = kept_df.is_empty() and any(map(is_suffixed_system_column, existing_df.columns))
        if reserves_suffix or (legacy_spellings and (kept_df.is_empty() or len(legacy_spellings) > len({
                fold_column_name(name) for name in legacy_spellings}))):
            # Dropping the file or an overlapping row can change the suffix
            # assigned to a legacy user column across the entire table.
            # Keep its original file and the vector that hides its dead rows.
            _leave(file_path, dead_ids.join(
                existing_df.select(polars.col(ROWID_COL).cast(dead_ids.schema[ROWID_COL])),
                on=ROWID_COL, how="semi"))
            continue

        removed += difference
        sunset_files.add(file_path)
        p.add("tombstone_files_touched", 1)

        if kept_df.height > 0:
            written_before = len(new_resources)
            with p.span("tombstone.write_kept"):
                write_parquet_and_collect_resources(
                    write_df=_normalise_legacy_columns(kept_df),
                    overwrite_columns=[],
                    data_dir=data_dir,
                    new_resources=new_resources,
                    compression_level=compression_level,
                    profiler=p,
                    footer_md_out=footer_md_out,
                )
            if placed is not None:
                for resource in new_resources[written_before:]:
                    placed[resource.get("file")] = [file_path]

    return removed, new_resources, sunset_files


def undrained_vector(
        left_out: Optional[List[polars.DataFrame]],
        tombstone_dir: str,
        compression_level: int,
        profiler: Optional[Profiler] = None,
        drained: Optional[polars.DataFrame] = None,
        pointer=None,
        earlier: Optional[polars.DataFrame] = None,
        earlier_pointer=None,
        not_asked: Optional[polars.DataFrame] = None,
) -> Tuple[Any, Optional[polars.DataFrame]]:
    """The deletion vector a drain leaves behind: the pairs it did not take out.

    *left_out* is what ``compact_tombstones`` put there.  Empty, as it is for
    every table whose pairs name the file their row is in, the vector is
    consumed: ``(None, None)``, and the caller clears the pointer as it
    always did.  Otherwise the pairs are written as one part and returned
    with it, ``([path], frame)``, to be the table's vector from here on: the
    rows they name are hidden from every read as before, wherever they are.
    They are not removed by a later drain either (the file they name is not
    where the row is), which is the price of not bringing them back.

    A vector that is already written is not written again.  *drained* and
    *pointer* are the vector the drain was given and the pointer to it;
    *earlier* and *earlier_pointer* the vector the table had before the write
    that drained added its own pairs.  When the pairs left are one of those,
    pair for pair, that pointer and frame come back and no file is written:
    a table that carries such pairs does not get a new vector file, and its
    readers a vector to load again, at every drain.

    *not_asked* is the part of the vector the drain was not given, because it
    was not to rewrite the files those pairs name.  It is kept beside what the
    drain left.
    """
    misplaced = sum(f.height for f in (left_out or []) if f is not None)
    if not_asked is not None:
        not_asked = not_asked.select(
            polars.col(TOMBSTONE_FILE_COL).cast(polars.Utf8), polars.col(ROWID_COL).cast(polars.Int64))
    frames = [f for f in (*(left_out or []), not_asked) if f is not None and f.height]
    if not frames:
        return None, None
    # A pair without a row id names no row: nothing is hidden by it, and it
    # is not kept.
    left = (
        polars.concat(frames, how="vertical")
        .filter(polars.col(ROWID_COL).is_not_null())
        .unique(subset=[ROWID_COL], keep="first")
    )
    if left.height == 0:
        return None, None
    for was_pointer, was in ((pointer, drained), (earlier_pointer, earlier)):
        if not was_pointer or was is None or was.height != left.height:
            continue
        if TOMBSTONE_FILE_COL not in was.columns or ROWID_COL not in was.columns:
            continue
        pairs = was.select(
            polars.col(TOMBSTONE_FILE_COL).cast(polars.Utf8),
            polars.col(ROWID_COL).cast(polars.Int64),
        )
        if left.join(pairs, on=[TOMBSTONE_FILE_COL, ROWID_COL], how="anti",
                     nulls_equal=True).height == 0:
            return was_pointer, was
    path = _partitioned_new_path(tombstone_dir, "deleted")
    _write_df_parquet(left, path, compression_level, profiler=profiler, label="tombstone")
    if misplaced:
        logging.warning(
            f"[tombstone] {misplaced} row(s) of the deletion vector were not where the "
            f"vector says, or in a file that has to stay, and remain in it (hidden from reads, not removed): {path}")
    return [path], left

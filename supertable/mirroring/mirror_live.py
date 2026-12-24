# route: supertable.mirroring.mirror_live
"""
A mirror holds the table's rows, not its files.

A delete or an upsert does not rewrite the files that hold the rows it takes
out: it adds their ``(file, row id)`` to the table's deletion vector, and
every read of the table leaves those rows out.  The mirrors (Parquet, Delta,
Iceberg) are copies of the table's files, made for readers that know nothing
of the vector.  They copied the files as they are, so a mirror went on
showing every row a delete had taken out, and after an upsert both the row
that was replaced and the one that replaced it, until a compaction happened
to drain the vector (by default once it holds a million rows).

``live_snapshot`` gives the mirror writers the snapshot they are to copy: the
table's files, with every file the vector names rows of replaced by a file
that holds its live rows only.  Those files are kept beside the table, in
``tables/<table>/mirror_live``, named by what they are made from (the data
file and how many of its rows the vector names), with their rows and their
size in the name:

    <state>_r<rows>_s<bytes>_<name of the data file>

so that a later mirror of the same state finds them by a listing and reads
nothing, and a file is made again only when more of its rows have been
deleted.  A table without a vector is mirrored exactly as before, from the
files it has.

A vector names the file each of its rows is in; the writer makes a pair from
the row as it reads it.  A pair that names no file of the table (left behind
by a drain that did not find its row, see ``processing.undrained_vector``)
hides its row wherever it is, as a read does: such pairs are applied to
every file.
"""
from __future__ import annotations

import hashlib
import io
import os
import re
from bisect import bisect_left, bisect_right
from collections import OrderedDict
from threading import Lock
from typing import Any, Dict, List, Optional, Set, Tuple
from weakref import WeakKeyDictionary

import polars

from supertable.config.defaults import logger
from supertable.mirroring.mirror_common import put_whole, sha256_object
from supertable.storage.local_storage import LocalStorage
from supertable.storage.storage_interface import ask_before_change

#: The folder, beside a table's ``data``, of the files made for its mirrors.
LIVE_DIR = "mirror_live"

_STATE = r"(?:[0-9a-f]{16}|[0-9a-f]{64})"
_LIVE_NAME = re.compile(rf"^(?P<state>{_STATE})(?:_g(?P<global>{_STATE}))?_r(?P<rows>\d+)_s(?P<size>\d+)_")
_VERIFIED_NAME = re.compile(rf"^[0-9a-f]{{64}}(?:_g{_STATE})?_r\d+_s\d+_(?P<sha256>[0-9a-f]{{64}})_")

#: The level the files made here are compressed at.  They are copies for
#: other readers; what is written fast is what matters under the table's lock.
_COMPRESSION_LEVEL = 1
_UNTOUCHED_STATES = WeakKeyDictionary()
_UNTOUCHED_LOCK = Lock()
_UNTOUCHED_MAX = 4096
_ROW_ID_RANGES = WeakKeyDictionary()
_ROW_ID_RANGE_LIMIT = 65536


def live_dir(super_table, table_name: str) -> str:
    return os.path.join(
        super_table.organization, super_table.super_name, "tables", table_name, LIVE_DIR)


def _listed(storage, directory: str) -> Dict[str, Tuple[str, int, int]]:
    """``state -> (path, rows, bytes)`` of the files in *directory* that were
    made here."""
    try:
        if hasattr(storage, "list_files"):
            entries = storage.list_files(directory, "*") or []
        elif hasattr(storage, "ls"):
            entries = storage.ls(directory) or []
        elif hasattr(storage, "listdir"):
            entries = storage.listdir(directory) or []
        else:
            entries = []
    except FileNotFoundError:
        entries = []
    found: Dict[str, Tuple[str, int, int]] = {}
    for entry in entries:
        name = str(entry).rstrip("/").split("/")[-1]
        match = _LIVE_NAME.match(name)
        if match:
            entry = (
                os.path.join(directory, name), int(match.group("rows")), int(match.group("size")))
            found[match["state"]] = entry
            if match["global"]:
                found[match["global"]] = entry
    return found


def _state(path: str, named: int, elsewhere: int) -> str:
    """What a live file is made from: the data file, how many of its rows the
    vector names, and how many rows it names without their file.  A file's
    rows are only ever added to the vector, so the count says which rows."""
    return hashlib.md5(f"{path}\x1f{named}\x1f{elsewhere}".encode("utf-8")).hexdigest()[:16]


def _row_id_digest(frame, column):
    values = frame.get_column(column).sort().to_numpy().astype("<i8", copy=False)
    return hashlib.sha256(values.tobytes()).hexdigest()


def _legacy_state(path, identity, verified):
    text = f"v1\x1f{path}\x1f\x1f{identity}" if verified else f"{path}\x1f{identity}"
    digest = hashlib.sha256(text.encode()).hexdigest()
    return digest if verified else digest[:16]


def _in_range(frame, ids, limits):
    first, last = limits
    start = bisect_left(ids, first) if first is not None else 0
    stop = bisect_right(ids, last) if last is not None else 0
    return frame.slice(start, stop - start) if start or stop < frame.height else frame


def _footer_row_id_range(footer, rowid_col):
    columns = [i for i in range(footer.num_columns) if footer.schema.column(i).path == rowid_col]
    if not columns:
        return None, None
    if len(columns) != 1:
        return None
    first = last = None
    for i in range(footer.num_row_groups):
        group = footer.row_group(i)
        column = group.column(columns[0])
        stats = column.statistics
        if column.physical_type not in {"INT32", "INT64"} or column.num_values != group.num_rows or stats is None:
            return None
        if stats.null_count == group.num_rows:
            continue
        if not stats.has_min_max or type(stats.min) is not int or type(stats.max) is not int or stats.min > stats.max:
            return None
        first = stats.min if first is None else min(first, stats.min)
        last = stats.max if last is None else max(last, stats.max)
    return first, last


def _remember_range(ranges, key, limits):
    if ranges is not None:
        with _UNTOUCHED_LOCK:
            ranges[key] = limits
            ranges.move_to_end(key)
            if len(ranges) > _ROW_ID_RANGE_LIMIT:
                ranges.popitem(last=False)


def _row_id_range(storage, path, key, rowid_col, source_footers, ranges):
    footer = (source_footers or {}).get(path)
    if footer is None and ranges is not None:
        with _UNTOUCHED_LOCK:
            limits = ranges.get(key)
            if limits is not None:
                ranges.move_to_end(key)
                return limits
    try:
        if footer is None:
            footer = storage.read_parquet_metadata(path)
        limits = _footer_row_id_range(footer, rowid_col)
    except (AttributeError, OSError, TypeError, ValueError):
        return None
    if limits is not None:
        _remember_range(ranges, key, limits)
    return limits


def live_snapshot(super_table, table_name: str, simple_snapshot: Dict[str, Any],
                  footers: Optional[Dict[str, Any]] = None, *, verified: bool = False,
                  source_footers: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """*simple_snapshot* as a mirror is to copy it: every file of it holds
    live rows only.

    Returns *simple_snapshot* itself when the table has no deletion vector.
    Otherwise a copy whose ``resources`` name, for every data file the vector
    takes rows out of, a file with the rows that are left (and its ``rows``
    and ``file_size``); a file with no row left is not named at all.

    Raises when the vector or a file it names rows of cannot be read: a
    mirror is then not made, and stays as the last one left it.  Copying the
    files as they are instead is what put deleted rows into mirrors.

    *footers*: a dict the Parquet footer of every file made here is put
    into, by the file's path, for the mirrors that state the table's columns
    (the bytes are at hand here; they would read the file back for it).
    """
    from supertable import processing

    storage = super_table.storage
    directory = live_dir(super_table, table_name)
    pointer = simple_snapshot.get("tombstone")
    vector: Optional[polars.DataFrame] = None
    if processing.tombstone_parts(pointer):
        vector = processing.load_tombstone(pointer, allow_cache=True, required=True)
    made = _listed(storage, directory)

    if vector is None or vector.height == 0:
        _remove(storage, made, keep=set())
        return simple_snapshot

    file_col, rowid_col = processing.TOMBSTONE_FILE_COL, processing.ROWID_COL
    resources: List[Dict[str, Any]] = list(simple_snapshot.get("resources") or [])
    files = [r.get("file") for r in resources if isinstance(r, dict) and r.get("file")]
    pairs = vector.select(
        polars.col(file_col).cast(polars.Utf8).fill_null(processing.TOMBSTONE_NO_FILE),
        polars.col(rowid_col).cast(polars.Int64),
    ).drop_nulls(rowid_col).unique()
    global_identity = None
    untouched = None
    ranges = None
    global_ids = None
    by_file: Dict[str, polars.DataFrame] = {}
    if processing.vector_is_vouched_for(simple_snapshot):
        of_the_table = polars.col(file_col).is_in(files)
        elsewhere = pairs.filter(~of_the_table).select(rowid_col).unique()
        by_file = {
            (key[0] if isinstance(key, tuple) else key): part
            for key, part in pairs.filter(of_the_table).partition_by(
                file_col, as_dict=True, include_key=False).items()
        }
    else:
        # Older vectors can name the wrong file even while it is still live.
        # The reader uses the row ID globally, as must each mirror.
        elsewhere = pairs.select(rowid_col).unique().sort(rowid_col)
        global_ids = elsewhere.get_column(rowid_col).to_numpy()
        global_identity = _row_id_digest(elsewhere, rowid_col)
        try:
            with _UNTOUCHED_LOCK:
                untouched = _UNTOUCHED_STATES.setdefault(storage, OrderedDict())
                ranges = _ROW_ID_RANGES.setdefault(storage, OrderedDict())
        except TypeError:
            # A custom storage need not support weak references or hashing.
            pass

    outside = (_row_id_digest(elsewhere, rowid_col) if global_identity is None else global_identity) if verified else None
    out: List[Dict[str, Any]] = []
    needed: Set[str] = set()
    for resource in resources:
        path = resource.get("file") if isinstance(resource, dict) else None
        named = by_file.get(path) if path else None
        elsewhere_here = elsewhere
        outside_here = outside
        identity_here = global_identity
        range_key = (path, int(resource.get("file_size") or 0)) if path and global_identity is not None else None
        if range_key is not None:
            limits = _row_id_range(storage, path, range_key, rowid_col, source_footers, ranges)
            if limits is not None:
                elsewhere_here = _in_range(elsewhere, global_ids, limits)
                if elsewhere_here is not elsewhere:
                    identity_here = _row_id_digest(elsewhere_here, rowid_col)
                    if verified:
                        outside_here = identity_here
        if not path or (named is None and elsewhere_here.height == 0):
            out.append(resource)                      # no row of it is taken out
            continue
        if verified:
            inside = _row_id_digest(named, rowid_col) if named is not None else ""
            state = hashlib.sha256(f"v1\x1f{path}\x1f{inside}\x1f{outside_here}".encode()).hexdigest()
        elif identity_here is None:
            state = _state(path, named.height if named is not None else 0, elsewhere_here.height)
        else:
            state = _legacy_state(path, identity_here, verified=False)
        if untouched is not None:
            with _UNTOUCHED_LOCK:
                if state in untouched:
                    untouched.move_to_end(state)
                    out.append(resource)
                    continue
        found = made.get(state)
        if found is not None and not verified and isinstance(storage, LocalStorage):
            # A file on a disk can be the beginning of one: its write was cut
            # off (a full disk, a killed process) after the name was there.
            # The name says how long it is.  An object store has an object
            # whole or not at all, and is not asked.
            try:
                if storage.size(found[0]) != found[2]:
                    logger.warning(f"[mirror] {found[0]} is not whole and is made again")
                    found = None
            except FileNotFoundError:
                found = None
        if found is not None and verified:
            live_path, _, _ = found
            match = _VERIFIED_NAME.match(os.path.basename(live_path))
            try:
                if match is None or sha256_object(storage, live_path) != match["sha256"]:
                    found = None
            except FileNotFoundError:
                found = None
        if found is None:
            state, found = _make(
                processing, storage, directory, state, path, resource, named, elsewhere_here, rowid_col,
                footers=footers, verified=verified, ranges=ranges, range_key=range_key,
                global_state=_legacy_state(path, global_identity, verified) if global_identity else None,
            )
            if found is None:
                # The vector removes nothing from this file.
                out.append(resource)
                if untouched is not None:
                    with _UNTOUCHED_LOCK:
                        untouched[state] = None
                        if len(untouched) > _UNTOUCHED_MAX:
                            untouched.popitem(last=False)
                continue
        live_path, rows, size = found
        needed.add(live_path)
        if rows > 0:
            live = {**resource, "file": live_path, "file_size": size, "rows": rows}
            if verified:
                live["mirror_live_sha256"] = _VERIFIED_NAME.match(os.path.basename(live_path))["sha256"]
            out.append(live)

    _remove(storage, made, keep=needed)
    logger.info(
        f"[mirror] '{table_name}': {len(needed)} of {len(resources)} file(s) mirrored "
        f"without the rows the deletion vector names")
    return {**simple_snapshot, "resources": out}


def is_live_file(name: str) -> bool:
    """Whether *name* (a file's name, without its folder) is one made here."""
    return _LIVE_NAME.match(name) is not None


def has_live_files(super_table, table_name: str) -> bool:
    """Whether anything made for the table's mirrors is there to forget."""
    return bool(_listed(super_table.storage, live_dir(super_table, table_name)))


def forget_live_files(super_table, table_name: str) -> int:
    """Delete the files made for the table's mirrors; how many there were.

    For a table that is no longer mirrored: the files are of use to no one,
    and nothing else removes them before the table is dropped."""
    made = _listed(super_table.storage, live_dir(super_table, table_name))
    _remove(super_table.storage, made, keep=set())
    return len({entry[0] for entry in made.values()})


def read_whole(processing, storage, path: str, size: int) -> polars.DataFrame:
    """Every row and column of the table's file at *path*; raises when it cannot be read."""
    try:
        frame = processing._read_parquet_safe(path, file_size=size, must_exist=True)
    except processing.SnapshotFileMissing:
        raise
    except Exception as first:
        # The library's reader of a whole file goes through Arrow, which
        # refuses some files it wrote itself (a fixed-size list holding a
        # NULL).  A mirror that is not made for that stays as the last one
        # left it, for every later write as well.  The engine the file was
        # written with reads it; what that cannot read either is raised.
        # (That reader now reads such a file by the engine's reader itself,
        # ``_read_parquet_safe``: this is reached by what failed otherwise.)
        try:
            frame = polars.read_parquet(io.BytesIO(storage.read_bytes(path)))
        except Exception:
            raise first
        logger.warning(f"[mirror] {path} was read by the engine's own reader after: {first}")
    if frame is None:                                  # pragma: no cover - must_exist raises
        raise RuntimeError(f"{path}: named by the table's snapshot and could not be read")
    return frame


def _make(processing, storage, directory: str, state: str, path: str, resource: Dict[str, Any],
          named: Optional[polars.DataFrame], elsewhere: polars.DataFrame,
          rowid_col: str, footers: Optional[Dict[str, Any]] = None,
          *, verified: bool = False, ranges=None, range_key=None,
          global_state=None) -> Tuple[str, Optional[Tuple[str, int, int]]]:
    """Return the state and the live file, or the state and ``None`` for an untouched file."""
    frame = read_whole(processing, storage, path, int(resource.get("file_size") or 0))
    if range_key is not None:
        # Use the system column read by this mirror, not a file name in the
        # older vector. These bounds describe an immutable data file.
        values = frame.get_column(rowid_col) if rowid_col in frame.columns else None
        limits = (None, None) if values is None else (
            (values.min(), values.max()) if values.dtype in {polars.Int32, polars.Int64} else None
        )
        if limits is not None:
            _remember_range(ranges, range_key, limits)
            local = _in_range(elsewhere, elsewhere.get_column(rowid_col).to_numpy(), limits)
            if local is not elsewhere:
                elsewhere = local
                state = _legacy_state(path, _row_id_digest(elsewhere, rowid_col), verified)
    if rowid_col not in frame.columns:
        return state, None
    dead = named if named is not None else elsewhere
    if named is not None and elsewhere.height:
        dead = polars.concat([named, elsewhere]).unique()
    # A filter, not a join: the rows keep the order the file has them in,
    # and it is the faster of the two for a set of ids of any size (2 ms
    # against 6 for a file of 20,000 rows, measured).  A row without an id
    # is named by no pair and stays.
    dead_ids = dead.get_column(rowid_col).cast(frame.schema[rowid_col])
    live = frame.filter((~polars.col(rowid_col).is_in(dead_ids.implode())).fill_null(True))
    if live.height == frame.height:
        return state, None
    data = b""
    if live.height:
        buffer = io.BytesIO()
        processing.write_parquet_with_safe_statistics(
            live, buffer, _COMPRESSION_LEVEL, statistics_safe=processing.parquet_statistics_are_safe(live),
        )
        data = buffer.getvalue()
    # A file with no row left is written too, empty: its name is what tells
    # the next mirror, without a read, that nothing of the data file is left.
    suffix = f"{hashlib.sha256(data).hexdigest()}_data.parquet" if verified else os.path.basename(path)
    # The scoped identity is stable across unrelated deletes. The global
    # identity also lets a new process reuse it for the same deletion vector.
    fallback = f"_g{global_state}" if global_state and global_state != state else ""
    name = f"{state}{fallback}_r{live.height}_s{len(data)}_{suffix}"
    live_path = os.path.join(directory, name)
    storage.makedirs(directory)
    # Whole or not at all: the name says it is whole, and later mirrors go by it.
    put_whole(storage, live_path, data)
    if footers is not None and data:
        try:
            import pyarrow.parquet as pq
            footers[live_path] = pq.read_metadata(io.BytesIO(data))
        except Exception as e:                         # the mirror reads the file for it instead
            logger.debug(f"[mirror] the footer of {live_path} was not kept: {e}")
    return state, (live_path, int(live.height), len(data))


def _remove(storage, made: Dict[str, Tuple[str, int, int]], keep: Set[str]) -> None:
    """Delete the files made for states the table is no longer in."""
    gone = {entry[0] for entry in made.values()} - keep
    if gone:
        ask_before_change()
    for path in gone:
        try:
            storage.delete(path)
        except Exception as e:
            logger.warning(f"[mirror] could not remove {path}: {e}")

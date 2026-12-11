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
from collections import OrderedDict
from threading import Lock
from typing import Any, Dict, List, Optional, Set, Tuple
from weakref import WeakKeyDictionary

import polars

from supertable.config.defaults import logger
from supertable.mirroring.mirror_common import put_whole, sha256_object

#: The folder, beside a table's ``data``, of the files made for its mirrors.
LIVE_DIR = "mirror_live"

_LIVE_NAME = re.compile(r"^(?P<state>[0-9a-f]{16}|[0-9a-f]{64})_r(?P<rows>\d+)_s(?P<size>\d+)_")
_VERIFIED_NAME = re.compile(r"^[0-9a-f]{64}_r\d+_s\d+_(?P<sha256>[0-9a-f]{64})_")

#: The level the files made here are compressed at.  They are copies for
#: other readers; what is written fast is what matters under the table's lock.
_COMPRESSION_LEVEL = 1
_UNTOUCHED_STATES = WeakKeyDictionary()
_UNTOUCHED_LOCK = Lock()
_UNTOUCHED_MAX = 4096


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
            found[match.group("state")] = (
                os.path.join(directory, name), int(match.group("rows")), int(match.group("size")))
    return found


def _state(path: str, named: int, elsewhere: int) -> str:
    """What a live file is made from: the data file, how many of its rows the
    vector names, and how many rows it names without their file.  A file's
    rows are only ever added to the vector, so the count says which rows."""
    return hashlib.md5(f"{path}\x1f{named}\x1f{elsewhere}".encode("utf-8")).hexdigest()[:16]


def _row_id_digest(frame, column):
    values = frame.get_column(column).sort().to_numpy().astype("<i8", copy=False)
    return hashlib.sha256(values.tobytes()).hexdigest()


def live_snapshot(super_table, table_name: str, simple_snapshot: Dict[str, Any],
                  footers: Optional[Dict[str, Any]] = None, *, verified: bool = False) -> Dict[str, Any]:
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
        elsewhere = pairs.select(rowid_col).unique()
        global_identity = _row_id_digest(elsewhere, rowid_col)
        try:
            with _UNTOUCHED_LOCK:
                untouched = _UNTOUCHED_STATES.setdefault(storage, OrderedDict())
        except TypeError:
            # A custom storage need not support weak references or hashing.
            pass

    outside = (_row_id_digest(elsewhere, rowid_col) if global_identity is None else global_identity) if verified else None
    out: List[Dict[str, Any]] = []
    needed: Set[str] = set()
    for resource in resources:
        path = resource.get("file") if isinstance(resource, dict) else None
        named = by_file.get(path) if path else None
        if not path or (named is None and elsewhere.height == 0):
            out.append(resource)                      # no row of it is taken out
            continue
        if verified:
            inside = _row_id_digest(named, rowid_col) if named is not None else ""
            state = hashlib.sha256(f"v1\x1f{path}\x1f{inside}\x1f{outside}".encode()).hexdigest()
        elif global_identity is None:
            state = _state(path, named.height if named is not None else 0, elsewhere.height)
        else:
            state = hashlib.sha256(f"{path}\x1f{global_identity}".encode()).hexdigest()[:16]
        if untouched is not None:
            with _UNTOUCHED_LOCK:
                if state in untouched:
                    untouched.move_to_end(state)
                    out.append(resource)
                    continue
        needed.add(state)
        found = made.get(state)
        if found is not None and verified:
            live_path, _, _ = found
            match = _VERIFIED_NAME.match(os.path.basename(live_path))
            try:
                if match is None or sha256_object(storage, live_path) != match["sha256"]:
                    found = None
            except FileNotFoundError:
                found = None
        if found is None:
            found = _make(processing, storage, directory, state, path, resource, named, elsewhere, rowid_col,
                          footers=footers, verified=verified)
            if found is None:
                # The vector removes nothing from this file.
                needed.discard(state)
                out.append(resource)
                if untouched is not None:
                    with _UNTOUCHED_LOCK:
                        untouched[state] = None
                        if len(untouched) > _UNTOUCHED_MAX:
                            untouched.popitem(last=False)
                continue
        live_path, rows, size = found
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


def forget_live_files(super_table, table_name: str) -> int:
    """Delete the files made for the table's mirrors; how many there were.

    For a table that is no longer mirrored: the files are of use to no one,
    and nothing else removes them before the table is dropped."""
    made = _listed(super_table.storage, live_dir(super_table, table_name))
    _remove(super_table.storage, made, keep=set())
    return len(made)


def _make(processing, storage, directory: str, state: str, path: str, resource: Dict[str, Any],
          named: Optional[polars.DataFrame], elsewhere: polars.DataFrame,
          rowid_col: str, footers: Optional[Dict[str, Any]] = None,
          *, verified: bool = False) -> Optional[Tuple[str, int, int]]:
    """Write the live rows of the data file *path* and return ``(path, rows,
    bytes)`` of what was written, or ``None`` if it can be reused as it is. The
    footer of what was written is put into *footers*, when one is given."""
    try:
        frame = processing._read_parquet_safe(
            path, file_size=int(resource.get("file_size") or 0), must_exist=True)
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
    if rowid_col not in frame.columns:
        return None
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
        return None
    data = b""
    if live.height:
        buffer = io.BytesIO()
        live.write_parquet(
            buffer, compression="zstd", compression_level=_COMPRESSION_LEVEL, statistics=True,
            row_group_size=processing._PARQUET_ROW_GROUP_SIZE)
        data = buffer.getvalue()
    # A file with no row left is written too, empty: its name is what tells
    # the next mirror, without a read, that nothing of the data file is left.
    suffix = f"{hashlib.sha256(data).hexdigest()}_data.parquet" if verified else os.path.basename(path)
    name = f"{state}_r{live.height}_s{len(data)}_{suffix}"
    live_path = os.path.join(directory, name)
    storage.makedirs(directory)
    if verified:
        put_whole(storage, live_path, data)
    else:
        storage.write_bytes(live_path, data)
    if footers is not None and data:
        try:
            import pyarrow.parquet as pq
            footers[live_path] = pq.read_metadata(io.BytesIO(data))
        except Exception as e:                         # the mirror reads the file for it instead
            logger.debug(f"[mirror] the footer of {live_path} was not kept: {e}")
    return live_path, int(live.height), len(data)


def _remove(storage, made: Dict[str, Tuple[str, int, int]], keep: Set[str]) -> None:
    """Delete the files made for states the table is no longer in."""
    for state, (path, _rows, _size) in made.items():
        if state in keep:
            continue
        try:
            storage.delete(path)
        except Exception as e:
            logger.warning(f"[mirror] could not remove {path}: {e}")

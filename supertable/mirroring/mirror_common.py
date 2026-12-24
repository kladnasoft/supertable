# route: supertable.mirroring.mirror_common
"""
What the Delta and the Iceberg mirror keep of themselves.

Both copied every file of the table into their own folder at every write, and
the Delta mirror named its commits by the table's snapshot version.  A table
of 3,000 files was copied 3,000 files at a time for each row written; a write
whose mirror was skipped (mirroring switched off for a while, a mirror step
that failed, a write published without the table lock) left a hole in the
Delta log, which a reader refuses; and a table that was dropped and written
again began at version 1 again, beside the commits of the table before it.

A mirror now keeps a record of what its newest version holds, in
``_mirror_state.json`` in its own folder: the copies it has, by name, with
their size, their row count and their columns.  A write is then the
difference between that record and the files it is handed:

  * the files that are new to the mirror are copied, and no other;
  * the copies the table no longer has are removed, once the version that
    does not name them is written;
  * the mirror's versions count on from the mirror's own last one, whatever
    the table's snapshot version is.

The record is written after the version it describes.  When the two do not
agree (a process that stopped between them, a folder that was restored or
emptied by hand) the writers say so in the log and work the state out again
from what is there, or begin the mirror anew; neither ever writes over a
version a reader may have read.

A name that begins with ``_`` is hidden to the readers of both formats.
"""
from __future__ import annotations

import hashlib
import os
from typing import Any, Dict, Iterable, List, NamedTuple, Optional

from supertable.config.defaults import logger
from supertable.mirroring import mirror_schema
from supertable.storage.local_storage import LocalStorage
from supertable.storage.storage_interface import ask_before_change

#: The key under which ``MirrorFormats.mirror_if_enabled`` hands the writers
#: what the write already knows, in the snapshot it hands them (a copy of the
#: table's, never the table's own): ``{"footers": {path: footer}, "tidy":
#: bool}``.  The writers are called with the snapshot and nothing else, and
#: stand-ins for them in tests take exactly that.
HANDED = "__mirror__"

STATE_FILE = "_mirror_state.json"

#: The layout of the record.  A record of another layout is not understood,
#: and a mirror with one is begun anew.
LAYOUT = 1


def handed(simple_snapshot: Dict[str, Any]) -> Dict[str, Any]:
    """What ``mirror_if_enabled`` put beside the snapshot; ``{}`` for a
    snapshot handed over by anyone else."""
    options = simple_snapshot.get(HANDED)
    return options if isinstance(options, dict) else {}


def copy_name(source: str) -> str:
    """The name the copy of the file at *source* has in a mirror's folder:
    eight characters of the path's hash and the file's own name."""
    base_name = source.rstrip("/").split("/")[-1]
    return f"{hashlib.md5(source.encode('utf-8')).hexdigest()[:8]}_{base_name}"


class Wanted(NamedTuple):
    """A file a mirror is to hold.  ``rows`` is -1 when the snapshot does not
    give the file's row count.  ``cast``: the columns the copy has in another
    type than the file, and which (``mirror_cast``, which writes that copy);
    ``size`` is then the copy's."""
    source: str
    size: int
    rows: int
    resource: Dict[str, Any]
    cast: Optional[Dict[str, str]] = None


def _rows(resource: Dict[str, Any]) -> int:
    for key in ("rows", "numRecords", "record_count"):
        value = resource.get(key)
        if value is not None:
            try:
                return int(value)
            except (TypeError, ValueError):
                return -1
    return -1


def wanted(simple_snapshot: Dict[str, Any]) -> Dict[str, Wanted]:
    """``name of the copy -> file`` for the files of *simple_snapshot*, in
    the snapshot's order."""
    out: Dict[str, Wanted] = {}
    for resource in simple_snapshot.get("resources") or []:
        if not isinstance(resource, dict):
            continue
        source = str(resource.get("file") or resource.get("path") or "").strip()
        if not source:
            continue
        name = copy_name(source)
        there = out.get(name)
        if there is not None:
            if there.source != source:
                # Two files whose copies would have one name.  A file's own
                # name is a time and sixteen random characters; this is not
                # expected, and a mirror cannot hold both.
                raise RuntimeError(f"{there.source} and {source} would be copied under one name ({name})")
            continue                                   # the snapshot names the file twice
        out[name] = Wanted(
            source,
            int(resource.get("file_size") or resource.get("size") or 0),
            _rows(resource),
            resource,
        )
    return out


# ---------------------------------------------------------------------------
# The record
# ---------------------------------------------------------------------------

def read_state(storage, base: str, fmt: str) -> Optional[Dict[str, Any]]:
    """The record of the mirror in *base*, or ``None`` when it has none that
    can be used: none was written, or what is there is not one of *fmt*.

    A record that is there and cannot be fetched raises: the mirror is then
    not written this time, which costs nothing, where taking the record for
    lost would begin the mirror anew.
    """
    try:
        state = storage.read_json(os.path.join(base, STATE_FILE))
    except FileNotFoundError:
        return None
    except ValueError as e:
        logger.warning(f"[mirror] {os.path.join(base, STATE_FILE)} cannot be understood ({e}): the mirror is made anew")
        return None
    if (not isinstance(state, dict) or state.get("layout") != LAYOUT or state.get("format") != fmt
            or not isinstance(state.get("files"), dict) or not isinstance(state.get("shapes"), list)
            or not isinstance(state.get("version"), int)):
        logger.warning(f"[mirror] {os.path.join(base, STATE_FILE)} is not a record of a {fmt} mirror: "
                       f"the mirror is made anew")
        return None
    return state


def write_state(storage, base: str, state: Dict[str, Any]) -> None:
    ask_before_change()
    storage.write_json(os.path.join(base, STATE_FILE), state)


def new_state(fmt: str) -> Dict[str, Any]:
    return {"layout": LAYOUT, "format": fmt, "version": -1, "shapes": [], "files": {}, "left_out": {}}


def record_follows(state: Dict[str, Any], snapshot_version: int) -> bool:
    """Whether the record covers this or the immediately preceding snapshot."""
    recorded = state.get("snapshot_version")
    return (type(recorded) is int and recorded in (snapshot_version, snapshot_version - 1)
            and state.get("counted_at") == state["version"])


def record_snapshot(state: Dict[str, Any], snapshot_version: int) -> bool:
    """Record the mirror's coverage and report whether it changed."""
    changed = (state.get("snapshot_version") != snapshot_version
               or state.get("counted_at") != state["version"])
    state.update(snapshot_version=snapshot_version, counted_at=state["version"])
    return changed


class Shapes:
    """The columns of a mirror's files: a few lists, for many files.

    A record names for each file one of them by its place in the list.  The
    files of a table nearly all have the same columns.
    """

    def __init__(self, shapes: Optional[Iterable[Any]] = None):
        self.shapes: List[Any] = []
        self._place: Dict[str, int] = {}
        for shape in shapes or []:
            self.place(shape)

    @staticmethod
    def _key(shape: Any) -> str:
        return repr(shape)

    def place(self, shape: Any) -> int:
        key = self._key(shape)
        at = self._place.get(key)
        if at is None:
            at = self._place[key] = len(self.shapes)
            self.shapes.append(shape)
        return at

    def at(self, place: Any) -> Any:
        if isinstance(place, int) and 0 <= place < len(self.shapes):
            return self.shapes[place]
        return None


def columns_of_file(storage, source: str, footers: Optional[Dict[str, Any]]) -> mirror_schema.Columns:
    """The columns of the file at *source*: from the footer the write has at
    hand (it wrote the file), or read from the storage."""
    footer = (footers or {}).get(source)
    if footer is not None:
        try:
            return mirror_schema.columns_of(footer)
        except Exception as e:
            logger.debug(f"[mirror] the footer at hand for {source} was not understood ({e}); the file is read")
    return mirror_schema.read_columns(storage, source)


def rows_of_file(storage, source: str, footers: Optional[Dict[str, Any]]) -> int:
    """How many rows the file at *source* has, by its footer: the one the
    write has at hand, or the file's own."""
    footer = (footers or {}).get(source)
    if footer is None:
        reader = getattr(storage, "read_parquet_metadata", None)
        if callable(reader):
            footer = reader(source)
        else:
            import io

            import pyarrow.parquet as pq
            footer = pq.read_metadata(io.BytesIO(storage.read_bytes(source)))
    return int(footer.num_rows)


class Stock(NamedTuple):
    """A mirror's record set against the files it is handed."""
    #: What the mirror is to hold: ``name -> [bytes, rows, place of its columns in shapes]``.
    holds: Dict[str, List[Any]]
    #: The columns the places name.
    shapes: List[Any]
    #: The files that are new to the mirror, to be copied: ``(name, file)``.
    new: List[Any]
    #: The copies it has of files it is no longer handed.
    gone: List[str]
    #: Whether columns were looked up for a file the record already names.
    learned: bool

    def shapes_as_read(self) -> List[Any]:
        """The different columns the files have, in the order a read of the
        files meets them."""
        return [self.shapes[place] for place in dict.fromkeys(entry[2] for entry in self.holds.values())]


def stock(storage, files: Dict[str, Wanted], state: Dict[str, Any],
          footers: Optional[Dict[str, Any]]) -> Stock:
    """What a mirror whose record is *state* has to do to hold *files*.

    A file the record names, with the size and the row count it has now, is
    there: it is not copied and not looked at.  Every other file is new, and
    its columns are taken from *footers* or read from the file.
    """
    had: Dict[str, Any] = state.get("files") or {}
    before = Shapes(state.get("shapes"))
    now = Shapes()
    moved: Dict[int, int] = {}                 # a place in the record's list -> the place in the new one
    holds: Dict[str, List[Any]] = {}
    new: List[Any] = []
    learned = False
    for name, file in files.items():
        there = had.get(name)
        same = (isinstance(there, list) and len(there) == 3
                and there[0] == file.size and there[1] == file.rows)
        place = None
        if same and isinstance(there[2], int):
            place = moved.get(there[2])
            if place is None:
                columns = before.at(there[2])
                if columns is not None:
                    place = moved[there[2]] = now.place(columns)
        if place is None:
            # A file that is new to the mirror, or one the record names
            # without its columns (a record worked out from a log).
            place = now.place(columns_of_file(storage, file.source, footers))
            learned = learned or same
        holds[name] = [file.size, file.rows, place]
        if not same:
            new.append((name, file))
    return Stock(holds, now.shapes, new, [name for name in had if name not in files], learned)


# ---------------------------------------------------------------------------
# The storage
# ---------------------------------------------------------------------------

def names_in(storage, directory: str) -> List[str]:
    """The names of what is in *directory* (one level); ``[]`` when there is
    no such folder."""
    try:
        entries = storage.list_files(directory, "*") or []
    except FileNotFoundError:
        return []
    return [name for name in (str(entry).rstrip("/").split("/")[-1] for entry in entries) if name]


def sha256_object(storage, path: str) -> str:
    if isinstance(storage, LocalStorage):
        digest = hashlib.sha256()
        with open(storage.absolute_path(path), "rb") as source:
            for block in iter(lambda: source.read(1024 * 1024), b""):
                digest.update(block)
        return digest.hexdigest()
    return hashlib.sha256(storage.read_bytes(path)).hexdigest()


def put_whole(storage, path: str, data: bytes) -> None:
    """Write *data* to *path* so that a reader finds all of it or none.

    An object store puts an object whole.  A file on a disk is written in
    place by ``write_bytes``, and a reader that opens it meanwhile finds the
    beginning of a commit: it is written beside its place and moved there
    (``write_bytes_atomic``) by a backend that has to.

    A mirror's commit is put by this: a writer whose claim on the mirror's
    folder is no longer surely its own puts none (``ask_before_change``).
    """
    ask_before_change()
    atomic = getattr(storage, "write_bytes_atomic", None)
    if callable(atomic):
        atomic(path, data)
    else:
        storage.write_bytes(path, data)


def remove(storage, path: str, what: str) -> bool:
    """Delete *path*; a file that is already gone is gone.  Whatever else
    goes wrong is logged and leaves the file: it is named by no version, and
    the next tidying finds it."""
    ask_before_change()
    try:
        storage.delete(path)
        return True
    except FileNotFoundError:
        return False
    except Exception as e:
        logger.warning(f"[mirror] could not remove {what} {path}: {e}")
        return False


def tidy_copies(storage, directory: str, holds: Dict[str, Any], files: Dict[str, Wanted], copy,
                version: str, said: str) -> None:
    """Make *directory* hold the copies the mirror's newest version names
    (*holds*): remove what it does not name, and copy again what it names
    and is not there.

    The first is left by a write that stopped after its copies and before
    its version; the second by whatever removes files from a folder that is
    not this library.  Both are found by a listing, which is what a tidying
    is for.  *copy* is the writer's own ``(storage, source, destination) ->
    bool``; *files* names the sources.  What goes wrong is logged and leaves
    the folder as it is.
    """
    try:
        there = set(names_in(storage, directory))
    except Exception as e:
        logger.warning(f"{said} {directory} was not looked through: {e}")
        return
    for name in sorted(there - set(holds)):
        remove(storage, os.path.join(directory, name), f"a copy no {version} names")
    for name in sorted(set(holds) - there):
        file = files.get(name)
        put_back = False
        if file is not None:
            ask_before_change()
            try:
                if file.cast:
                    from supertable.mirroring.mirror_cast import copy_again
                    put_back = copy_again(storage, file, os.path.join(directory, name))
                else:
                    put_back = bool(copy(storage, file.source, os.path.join(directory, name)))
            except Exception as e:
                logger.warning(f"{said} {name}: {e}")
        logger.warning(
            f"{said} {os.path.join(directory, name)}, which the newest {version} names, was not there"
            + (" and is copied again" if put_back else " and could not be copied again"))

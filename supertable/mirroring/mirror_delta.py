# route: supertable.mirroring.mirror_delta
"""
Delta Lake mirror: the table's current files as a Delta table.

    <org>/<super>/delta/<table>/
        _delta_log/<20 digits>.json    one commit for each change of the mirror
        files/<hash>_<name>            copies of the files the newest version names
        _mirror_state.json             what the newest version holds (mirror_common)

A commit says what changed since the commit before it: the files that are no
longer the table's (``remove``), the files that are new (``add``), and, when
they changed, the table's columns (``metaData``) and what a reader has to
understand to read them (``protocol``).  The commits are numbered 0, 1, 2 and
so on by the mirror itself.

What this replaces, and why:

  * ``metaData.schemaString`` was the snapshot's schema with its polars type
    names in lower case.  ``float64``, ``int16``, ``uint32``,
    ``decimal(precision=12, scale=2)``, ``list(int64)`` are not Delta types,
    and delta-rs could not open a table that had such a column.  The columns
    are now taken from the files (``mirror_schema``).
  * A commit was named by the table's snapshot version.  A write that was
    not mirrored left a hole, which readers refuse; a table that was dropped
    and written again began at 1 again, beside the commits of the table
    before it; and no log began at 0, which Spark requires of a log without
    a checkpoint.
  * Every commit added every file of the table again, with ``dataChange``,
    after copying every one of them again.  The log grew by the whole file
    list at every write, and a reader that follows a table by its commits
    was told at every write that all its rows were new.

A log that this writer cannot count on from (it was written by the writer
before this one, or commits are missing from it) is gone on above, and never
emptied first: the next number of the log gets a commit and a checkpoint that
hold the whole table by themselves, under a new table id (to a reader that
knew the old log this is another table, and it is), and the files of the log
below it are deleted after that.  A reader finds the old version or the new
one at every moment, whatever fails in between, and a file of the old log that
cannot be deleted lies below the checkpoint, where no reader looks.

Every tenth version writes a Parquet checkpoint. Commit files remain in the
log, and copies of files that left the table are deleted when the commit that
removes them is in, so a version before the newest cannot be read.
"""

from __future__ import annotations

import json
import os
import re
import uuid
import io
import pyarrow as pa
import pyarrow.parquet as pq
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

from supertable.config.defaults import logger
from supertable.mirroring import mirror_cast, mirror_common, mirror_schema


# ---- Delta stats normalization helpers ----

def _normalize_delta_stats(stats: Any, *, num_records: Any = None) -> Optional[str]:
    """Return a Delta-compatible stats JSON string.

    Delta's add.stats is a JSON string with structure like:
        {"numRecords": N, "minValues": {...}, "maxValues": {...}, "nullCount": {...}}

    We accept legacy formats like:
        {"col": {"min": ..., "max": ...}, ...}
    and convert them.
    """
    if stats is None:
        return None

    # Accept JSON string
    if isinstance(stats, str):
        try:
            stats_obj = json.loads(stats)
        except Exception:
            return None
    else:
        stats_obj = stats

    if not isinstance(stats_obj, dict):
        return None

    # Already Delta-like
    if any(k in stats_obj for k in ("numRecords", "minValues", "maxValues", "nullCount")):
        out: Dict[str, Any] = dict(stats_obj)
        if num_records is not None and "numRecords" not in out:
            try:
                out["numRecords"] = int(num_records)
            except Exception:
                pass
        return json.dumps(out, separators=(",", ":"))

    # Legacy per-column {col: {min,max}}
    min_values: Dict[str, Any] = {}
    max_values: Dict[str, Any] = {}
    null_count: Dict[str, Any] = {}

    legacy = True
    for col, v in stats_obj.items():
        if not isinstance(v, dict):
            legacy = False
            break
        if "min" in v:
            min_values[col] = v.get("min")
        if "max" in v:
            max_values[col] = v.get("max")
        if "nullCount" in v:
            null_count[col] = v.get("nullCount")

    if not legacy:
        return None

    out2: Dict[str, Any] = {
        "minValues": min_values,
        "maxValues": max_values,
        "nullCount": null_count,
    }
    if num_records is not None:
        try:
            out2["numRecords"] = int(num_records)
        except Exception:
            pass

    return json.dumps(out2, separators=(",", ":"))


# -----------------------------------------------------------------------------

#: What a reader and a writer of the mirror have to understand.
_PROTOCOL = {"minReaderVersion": 1, "minWriterVersion": 4}

#: The same for a table with a timestamp that has no zone (``timestamp_ntz``),
#: a type a table may hold only when its protocol names the feature, which
#: only this form of the protocol can.  The writer features after the first
#: are the ones writer version 4 stood for, so that the table says of itself
#: what it said before.
_PROTOCOL_NTZ = {
    "minReaderVersion": 3,
    "minWriterVersion": 7,
    "readerFeatures": ["timestampNtz"],
    "writerFeatures": ["timestampNtz", "appendOnly", "invariants", "checkConstraints",
                       "changeDataFeed", "generatedColumns"],
}

_CONFIGURATION = {
    "delta.enableChangeDataFeed": "true",
    "delta.autoOptimize.optimizeWrite": "true",
    "delta.autoOptimize.autoCompact": "true",
}

_ENGINE = "Apache-Spark/3.4.3.5.3.20250511.1 Delta-Lake/2.4.0.24"

_COMMIT = re.compile(r"^(\d{20})\.json$")
_CHECKPOINT = re.compile(r"^(\d{20})\.checkpoint\.parquet$")
_NUMBERED = re.compile(r"^(\d{20})\.")


def _pad_version(version: int) -> str:
    return f"{int(version):020d}"


def _commit_path(log_dir: str, version: int) -> str:
    return os.path.join(log_dir, _pad_version(version) + ".json")


def _now_ms() -> int:
    return int(datetime.now(timezone.utc).timestamp() * 1000)


def _stable_table_id(organization: str, super_name: str, table_name: str) -> str:
    """
    Stable UUIDv5-like id from table coordinates to keep metaData.id consistent.
    Allows overriding via simple_snapshot['delta_meta_id'] or ['metadata_id'] if provided.
    """
    seed = f"{organization}/{super_name}/{table_name}"
    return str(uuid.uuid5(uuid.NAMESPACE_URL, seed))


def _binary_copy_if_possible(storage, src_path: str, dst_path: str) -> bool:
    """Copy through the backend so logical keys and base prefixes stay intact.

    MinioStorage.copy() is itself a server-side copy. Other backends use their
    own copy implementation, with a byte-copy fallback.
    """
    if hasattr(storage, "copy"):
        try:
            storage.makedirs(os.path.dirname(dst_path))
            storage.copy(src_path, dst_path)
            return True
        except Exception as e:
            logger.warning(f"[mirror][delta] storage.copy failed ({src_path} -> {dst_path}): {e}")

    # --- Byte copy fallback --------------------------------------------------
    read_bytes = getattr(storage, "read_bytes", None)
    write_bytes = getattr(storage, "write_bytes", None)
    if callable(read_bytes) and callable(write_bytes):
        try:
            storage.makedirs(os.path.dirname(dst_path))
            mirror_common.put_whole(storage, dst_path, read_bytes(src_path))
            return True
        except Exception as e:
            logger.warning(f"[mirror][delta] byte copy failed ({src_path} -> {dst_path}): {e}")

    return False


# ---------------------------------------------------------------------------
# What the log's newest commit left
# ---------------------------------------------------------------------------

def _records(add: Dict[str, Any]) -> int:
    """The rows an ``add`` says its file has; -1 when it does not say."""
    try:
        return int(json.loads(add.get("stats") or "{}")["numRecords"])
    except Exception:
        return -1


def _actions(storage, log_dir: str, begins: int, version: int):
    """The actions of the log up to *version*: those of the checkpoint
    *begins* (-1: the log has none and begins at commit 0), then those of the
    commits after it."""
    if begins >= 0:
        for row in pq.read_table(io.BytesIO(storage.read_bytes(_checkpoint_path(log_dir, begins)))).to_pylist():
            yield {name: action for name, action in row.items() if action is not None}
    for commit in range(begins + 1, version + 1):
        for line in storage.read_bytes(_commit_path(log_dir, commit)).decode("utf-8").splitlines():
            if line.strip():
                yield json.loads(line)


def _replayed(storage, log_dir: str, begins: int, version: int) -> Optional[Dict[str, Any]]:
    """The record the log adds up to at *version* (``_actions``); ``None``
    when it is not a log of this writer.

    The columns of the files are not in a commit: they are looked up again
    for the files the table still has, by the write that asked for this.
    """
    state = mirror_common.new_state("delta")
    meta: Optional[Dict[str, Any]] = None
    protocol: Optional[Dict[str, Any]] = None
    files: Dict[str, List[Any]] = {}
    try:
        for action in _actions(storage, log_dir, begins, version):
            if "metaData" in action:
                meta = action["metaData"]
            elif "protocol" in action:
                protocol = {name: value for name, value in action["protocol"].items() if value is not None}
            elif "add" in action:
                path = str(action["add"]["path"])
                if not path.startswith("files/") or "/" in path[len("files/"):]:
                    return None                        # a file this writer did not put there
                files[path[len("files/"):]] = [int(action["add"]["size"]), _records(action["add"]), None]
            elif "remove" in action:
                path = str(action["remove"]["path"])
                if path.startswith("files/"):
                    files.pop(path[len("files/"):], None)
    except Exception as e:
        logger.warning(f"[mirror][delta] the commits in {log_dir} cannot be read through ({e})")
        return None
    if not isinstance(meta, dict) or not isinstance(protocol, dict) or not meta.get("schemaString"):
        return None
    state.update(
        version=version,
        id=str(meta.get("id") or uuid.uuid4()),
        created=int(meta.get("createdTime") or _now_ms()),
        schema=str(meta["schemaString"]),
        protocol=protocol,
        files=files,
    )
    return state


def _the_mirror_as_it_is(storage, base: str, log_dir: str, stable_id: str,
                         whole: bool = False, snapshot_version: int = 0) -> Tuple[Dict[str, Any], bool, List[str]]:
    """The record of the mirror in *base*, whether its folder is to be
    looked through for copies no commit names, and the files of a log that
    is not counted on from (``[]`` for one that is).

    The record is the one kept beside the log when it is the log's: its
    commit is there and none after it.  Otherwise it is worked out from the
    log, when that is this writer's and nothing a reader needs of it is
    missing; and when it is not, the mirror begins again above it: the
    record is a new one, of no files, whose version is the log's highest
    number.  Nothing is removed here: the old log is what readers have until
    the new version is complete.

    *whole*: look at every commit's name as well, which costs a listing of
    the log (a tidying asks for it).  A commit that was removed from the
    middle of a log is found by nothing less, and a reader refuses the log.
    """
    state = recorded = mirror_common.read_state(storage, base, "delta")
    names: Optional[List[str]] = None
    if state is not None:
        version = state["version"]
        missed_snapshot = not mirror_common.record_follows(state, snapshot_version)
        if version < 0 or not storage.exists(_commit_path(log_dir, version)):
            logger.warning(f"[mirror][delta] {base}: the record names commit {version}, which is not in the log")
            state = None
        elif storage.exists(_commit_path(log_dir, version + 1)):
            # A write that stopped between its commit and its record.  The
            # commit is in, and may have been read: it is not written again.
            logger.warning(f"[mirror][delta] {base}: the log has a commit after the record's ({version}); "
                           f"the record is worked out from the log")
            state = None
        elif whole or missed_snapshot:
            names = mirror_common.names_in(storage, log_dir)
            newest, begins = _the_log_of(names)
            if newest != version or begins is None:
                reason = ("the log holds unrecorded commits" if newest > version
                          else "commits are missing from the log")
                logger.warning(f"[mirror][delta] {base}: {reason} at recorded version {version}")
                state = None
        if state is not None:
            return state, missed_snapshot, []

    if names is None:
        names = mirror_common.names_in(storage, log_dir)
    newest, begins = _the_log_of(names)
    if begins is not None:
        replayed = _replayed(storage, log_dir, begins, newest)
        if replayed is not None:
            return replayed, True, []
    fresh = mirror_common.new_state("delta")
    if recorded is not None:
        # The columns keep their order, and a protocol only goes up.
        fresh.update({name: recorded[name] for name in ("schema", "protocol") if recorded.get(name)})
    if names or recorded is not None:
        # Commits named by the table's snapshot versions (the writer before
        # this one: they begin at 1 and have holes), or a log with commits
        # missing.  No commit alone can be added that makes it a log again.
        logger.warning(f"[mirror][delta] {base}: the log cannot be counted on from "
                       f"({len(names)} file(s)); the mirror begins again at commit {newest + 1}")
        fresh["id"] = str(uuid.uuid4())
    else:
        fresh["id"] = stable_id
    fresh["version"] = newest
    return fresh, True, names


def _versions(pattern, names: List[str]) -> List[int]:
    """The versions of the files of one kind among the names of a log's files, in order."""
    return sorted(int(found.group(1)) for found in map(pattern.match, names) if found)


def _the_log_of(names: List[str]) -> Tuple[int, Optional[int]]:
    """The highest version *names*, the files of a log, have (-1: none), and
    where a reader of it begins: at its newest checkpoint, or -1 for commit 0.
    ``None`` in the place of that when a commit a reader needs is missing.

    What lies below a checkpoint is not needed: a commit that is gone from
    there, or an old one that is left, is no fault of the log.
    """
    commits, checkpoints = _versions(_COMMIT, names), _versions(_CHECKPOINT, names)
    newest = max(_versions(_NUMBERED, names), default=-1)
    begins = checkpoints[-1] if checkpoints else -1
    return newest, (begins if newest >= 0 and set(range(begins + 1, newest + 1)) <= set(commits) else None)


def _column_names(schema_string: Any) -> List[str]:
    """The names of the columns of a ``schemaString``, in its order."""
    try:
        return [str(field["name"]) for field in json.loads(schema_string)["fields"]]
    except Exception:
        return []


def _tidy(storage, files_dir: str, holds: Dict[str, Any], files: Dict[str, Any]) -> None:
    """Make *files_dir* hold what the newest commit names: remove what it
    does not name, and copy again what it names and is not there."""
    mirror_common.tidy_copies(storage, files_dir, holds, files, _binary_copy_if_possible, "commit", "[mirror][delta]")


_CHECKPOINT_EVERY = 10


def _checkpoint_path(log_dir: str, version: int) -> str:
    return os.path.join(log_dir, f"{_pad_version(version)}.checkpoint.parquet")


def _write_checkpoint(storage, base: str, state: Dict[str, Any], version: int) -> None:
    """Write the current Delta state as a standard Parquet checkpoint."""
    add_type = pa.struct([
        pa.field("path", pa.string()),
        pa.field("partitionValues", pa.map_(pa.string(), pa.string())),
        pa.field("size", pa.int64()),
        pa.field("modificationTime", pa.int64()),
        pa.field("dataChange", pa.bool_()),
        pa.field("stats", pa.string()),
        pa.field("tags", pa.map_(pa.string(), pa.string())),
    ])
    remove_type = pa.struct([
        pa.field("path", pa.string()),
        pa.field("deletionTimestamp", pa.int64()),
        pa.field("dataChange", pa.bool_()),
        pa.field("extendedFileMetadata", pa.bool_()),
        pa.field("partitionValues", pa.map_(pa.string(), pa.string())),
        pa.field("size", pa.int64()),
    ])
    metadata_type = pa.struct([
        pa.field("id", pa.string()),
        pa.field("name", pa.string()),
        pa.field("description", pa.string()),
        pa.field("format", pa.struct([
            pa.field("provider", pa.string()),
            pa.field("options", pa.map_(pa.string(), pa.string())),
        ])),
        pa.field("schemaString", pa.string()),
        pa.field("partitionColumns", pa.list_(pa.string())),
        pa.field("createdTime", pa.int64()),
        pa.field("configuration", pa.map_(pa.string(), pa.string())),
    ])
    protocol_type = pa.struct([
        pa.field("minReaderVersion", pa.int32()),
        pa.field("minWriterVersion", pa.int32()),
        pa.field("readerFeatures", pa.list_(pa.string())),
        pa.field("writerFeatures", pa.list_(pa.string())),
    ])
    transaction_type = pa.struct([
        pa.field("appId", pa.string()),
        pa.field("version", pa.int64()),
        pa.field("lastUpdated", pa.int64()),
    ])
    schema = pa.schema([
        pa.field("add", add_type), pa.field("remove", remove_type),
        pa.field("metaData", metadata_type), pa.field("protocol", protocol_type),
        pa.field("txn", transaction_type),
    ])
    moment = _now_ms()
    rows = [{
        "protocol": state.get("protocol") or dict(_PROTOCOL),
    }, {
        "metaData": {
            "id": state["id"],
            "format": {"provider": "parquet", "options": {}},
            "schemaString": state.get("schema") or "",
            "partitionColumns": [],
            "createdTime": int(state.get("created") or moment),
            "configuration": dict(_CONFIGURATION),
        },
    }]
    for name, record in (state.get("files") or {}).items():
        rows_count = int(record[1])
        add = {
            "path": f"files/{name}",
            "partitionValues": {},
            "size": int(record[0]),
            "modificationTime": moment,
            "dataChange": True,
            "tags": {},
        }
        if rows_count >= 0:
            add["stats"] = json.dumps({"numRecords": rows_count}, separators=(",", ":"))
        rows.append({"add": add})

    buffer = io.BytesIO()
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), buffer, compression="snappy")
    mirror_common.put_whole(storage, _checkpoint_path(os.path.join(base, "_delta_log"), version),
                            buffer.getvalue())


def _columns_for_no_files(storage, files_dir: str, names: List[str]) -> List[Any]:
    """The columns to state for a table that has no file and whose mirror
    begins again: those of one of the copies *names* the old log left."""
    for name in names:
        try:
            return [mirror_schema.read_columns(storage, os.path.join(files_dir, name))]
        except Exception as e:
            logger.warning(f"[mirror][delta] the columns of {name} could not be read: {e}")
    return []


def _checkpoint_if_due(storage, base: str, state: Dict[str, Any]) -> None:
    version = int(state.get("version", -1))
    if version <= 0 or version % _CHECKPOINT_EVERY:
        return
    path = _checkpoint_path(os.path.join(base, "_delta_log"), version)
    if storage.exists(path):
        return
    _write_checkpoint(storage, base, state, version)
    state["checkpoint_version"] = version
    mirror_common.write_state(storage, base, state)


def write_delta_table(super_table, table_name: str, simple_snapshot: Dict[str, Any]) -> Dict[str, str]:
    """
    Bring the Delta mirror of *table_name* to *simple_snapshot*: one commit
    with what changed since the mirror's last one, or none when nothing did.
    Returns the columns that are not in the mirror's schema, each with why.

    Directory layout:
      base = <org>/<super>/delta/<table>
        _delta_log/
        files/
    """
    storage = super_table.storage
    base = os.path.join(super_table.organization, super_table.super_name, "delta", table_name)
    log_dir = os.path.join(base, "_delta_log")
    files_dir = os.path.join(base, "files")

    storage.makedirs(log_dir)
    storage.makedirs(files_dir)

    options = mirror_common.handed(simple_snapshot)
    footers = options.get("footers")
    files = mirror_common.wanted(simple_snapshot)
    snapshot_version = int(simple_snapshot.get("snapshot_version", 0) or 0)

    stable_id = (
        simple_snapshot.get("delta_meta_id")
        or simple_snapshot.get("metadata_id")
        or _stable_table_id(super_table.organization, super_table.super_name, table_name)
    )
    state, look, old_log = _the_mirror_as_it_is(
        storage, base, log_dir, str(stable_id), whole=bool(options.get("tidy")),
        snapshot_version=snapshot_version)
    had: Dict[str, List[Any]] = state["files"]
    # A log that is gone on above: this version says the whole table.
    above = bool(old_log) and state["version"] >= 0
    first = above or state["version"] < 0
    if first and not above and not files:
        logger.info(f"[mirror][delta] '{table_name}' has no files yet; no commit")
        return {}
    there = set(mirror_common.names_in(storage, files_dir)) if above else set()

    # --- What the mirror holds after this, and what of it is new -------------
    # The copies whose columns are given the type of the others' are written here.
    taken, files, cast, not_cast = mirror_cast.settled(
        mirror_schema.DELTA, storage, files_dir, files, state, footers)
    holds, to_add, to_remove = taken.holds, taken.new, taken.gone
    if above:
        # What the old log may name.  A reader that is at its last version
        # takes this commit for the next one, and has to let go of them.
        to_remove = sorted(there - set(holds))

    # --- The table's columns --------------------------------------------------
    schema_string = state.get("schema")
    left: Dict[str, str] = state.get("left_out") or {}
    without_zone = False
    shapes = taken.shapes_as_read()
    if above and not holds and not schema_string:
        shapes = _columns_for_no_files(storage, files_dir, to_remove)
        if not shapes:
            # The old log has no row to show: it names no file, or none that
            # is there.  The first write that adds one begins the mirror again.
            logger.warning(f"[mirror][delta] '{table_name}' has no files and its mirror's old log no copy to take "
                           f"the columns from; no commit")
            return {}
    if shapes:
        columns = mirror_schema.described(
            mirror_schema.DELTA, shapes, first=_column_names(schema_string))
        schema = mirror_schema.delta_schema(columns)
        if not schema["fields"]:
            raise RuntimeError(f"none of the columns of '{table_name}' has a Delta type")
        schema_string = json.dumps(schema, separators=(",", ":"))
        left = mirror_cast.with_reasons(mirror_schema.left_out(columns), not_cast)
        without_zone = mirror_schema.has_timestamp_without_zone(columns)
    if left and left != (state.get("left_out") or {}):
        logger.warning(
            f"[mirror][delta] '{table_name}': not in the mirror's schema: "
            + "; ".join(f"{name} ({why})" for name, why in left.items()))

    protocol = state.get("protocol") or dict(_PROTOCOL)
    if without_zone and "timestampNtz" not in (protocol.get("readerFeatures") or []):
        protocol = dict(_PROTOCOL_NTZ)         # never taken back: a protocol only goes up

    new_columns = first or schema_string != state.get("schema")
    new_protocol = first or protocol != state.get("protocol")
    tidy = bool(look or options.get("tidy"))

    if not (to_add or to_remove or new_columns or new_protocol):
        if tidy:
            _tidy(storage, files_dir, holds, files)
        if mirror_common.record_snapshot(state, snapshot_version) or taken.learned:
            state.update(shapes=taken.shapes, files=holds, left_out=left, **cast)
            mirror_common.write_state(storage, base, state)
        _checkpoint_if_due(storage, base, state)
        logger.info(f"[mirror][delta] '{table_name}': nothing changed since commit {state['version']}; no commit")
        return left

    # --- The copies of the files that are new ---------------------------------
    # Before the commit that names them.  A write that stops here has copied
    # files no commit names; they are written over when it is tried again.
    for name, file in to_add:
        if file.cast:
            continue                                   # written above
        if name in there and storage.size(os.path.join(files_dir, name)) == file.size:
            # The copy the old log has of the same file, whole: a file of the
            # table is never written over, and its copy is named by its path.
            continue
        mirror_common.ask_before_change()
        if not _binary_copy_if_possible(storage, file.source, os.path.join(files_dir, name)):
            raise RuntimeError(f"Failed to copy data file into Delta table dir: {file.source}")

    # --- The commit -----------------------------------------------------------
    version = state["version"] + 1
    if (to_add or above) and storage.exists(_commit_path(log_dir, version)):
        # Copying takes as long as the files are large, and the table lock
        # this runs under can be lost meanwhile: another writer has mirrored
        # a newer snapshot.  Its commit stands; this one is not written over
        # it, and the next write counts on from the log.
        raise RuntimeError(
            f"commit {version} of the Delta mirror of '{table_name}' was written by another writer meanwhile")
    moment = _now_ms()
    created = int(state.get("created") or moment)
    # Files were added and nothing that was there was touched.
    appended = bool(to_add) and not above and not to_remove and not any(name in had for name, _file in to_add)
    actions: List[Dict[str, Any]] = [{
        "commitInfo": {
            "timestamp": moment,
            "operation": "WRITE" if appended else "MANUAL UPDATE",
            "operationParameters": {"mode": "Append", "partitionBy": "[]"} if appended else {},
            "isolationLevel": "Serializable",
            "isBlindAppend": appended,
            "operationMetrics": {
                "numFiles": str(len(to_add)),
                "numOutputRows": str(sum(max(file.rows, 0) for _name, file in to_add)),
                "numOutputBytes": str(sum(file.size for _name, file in to_add)),
                "numRemovedFiles": str(len(to_remove)),
            },
            "engineInfo": _ENGINE,
            "txnId": uuid.uuid4().hex,
        }
    }]
    if new_protocol:
        actions.append({"protocol": protocol})
    if new_columns:
        actions.append({
            "metaData": {
                "id": state["id"],
                "format": {"provider": "parquet", "options": {}},
                "schemaString": schema_string,
                "partitionColumns": [],
                "configuration": dict(_CONFIGURATION),
                "createdTime": created,
            }
        })
    for name in to_remove:
        remove: Dict[str, Any] = {"path": f"files/{name}", "deletionTimestamp": moment, "dataChange": True}
        if name in had:
            remove.update(extendedFileMetadata=True, partitionValues={}, size=int(had[name][0]))
        actions.append({"remove": remove})
    for name, file in to_add:
        # A file whose row count the snapshot does not give (-1) is added
        # without one, as it was: a count that is said is one readers answer
        # ``count(*)`` from.
        rows_val = file.rows if file.rows >= 0 else None
        stats_val = None
        try:
            resource = file.resource
            raw_stats = None
            if isinstance(resource.get("stats_json"), str):
                raw_stats = resource["stats_json"]
            elif isinstance(resource.get("stats"), dict):
                raw_stats = resource["stats"]
            stats_val = _normalize_delta_stats(raw_stats, num_records=rows_val)
            if stats_val is None and rows_val is not None:
                stats_val = _normalize_delta_stats({"numRecords": rows_val}, num_records=rows_val)
        except Exception:
            stats_val = None
        add: Dict[str, Any] = {
            "path": f"files/{name}",           # relative to the table's folder
            "partitionValues": {},
            "size": file.size,
            "modificationTime": moment,
            "dataChange": True,
            "tags": {},
        }
        if stats_val is not None:
            add["stats"] = stats_val
        actions.append({"add": add})
    commit = "".join(json.dumps(action, separators=(",", ":")) + "\n" for action in actions)
    mirror_common.put_whole(storage, _commit_path(log_dir, version), commit.encode("utf-8"))

    # --- The record of it, and what the commit removed ------------------------
    state.update(
        version=version,
        created=created,
        schema=schema_string,
        protocol=protocol,
        shapes=taken.shapes,
        files=holds,
        left_out=left,
        **cast,
    )
    if above:
        # With this the version is read without the log below it.  Until it
        # is written a reader has that log and the commit, which are the
        # same table where they can be read; when it fails the write says so,
        # and the next one begins again above.
        _write_checkpoint(storage, base, state, version)
        state["checkpoint_version"] = version
    mirror_common.record_snapshot(state, snapshot_version)
    mirror_common.write_state(storage, base, state)
    _checkpoint_if_due(storage, base, state)
    # The one file without a number is another library's word for where to
    # begin (``_last_checkpoint``): it goes before the checkpoint it names.
    for name in sorted(old_log, key=lambda name: (_NUMBERED.match(name) is not None, name)):
        mirror_common.remove(storage, os.path.join(log_dir, name), "a file of the log below the mirror's checkpoint")

    # After the commit: until it is in, the commit before it names them.
    for name in to_remove:
        mirror_common.remove(storage, os.path.join(files_dir, name), "the copy of a file the table no longer has")
    if tidy:
        _tidy(storage, files_dir, holds, files)

    logger.info(
        f"[mirror][delta] v{version} wrote {_pad_version(version)}.json  "
        f"(add={len(to_add)}, remove={len(to_remove)}; files={len(holds)})"
    )
    return left

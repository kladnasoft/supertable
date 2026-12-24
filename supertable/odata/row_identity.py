# route: supertable.odata.row_identity
"""Stable row identities for OData entity keys.

OData needs every row to have a key that means the same row tomorrow. The lake
already has one: ``__rowid__``, assigned once at insert from a per-table Redis
counter (``reserve_rowids``, an INCRBY) and carried unchanged through every
later rewrite, because data files are immutable and versioned.

So this module does not create identities. It answers one question a server
must not guess at: **can this snapshot's rowids be trusted as keys?**

WHY THE CHEAP PROOF, AND NOT THE THOROUGH ONE

An earlier design sealed per-resource integrity facts on every write — null
count, min/max, distinct count, and a SHA-256 over eight bytes per row. That is
O(rows) on the write path, paid by every writer whether or not anyone ever
serves OData from the table.

This proves the same property from two numbers that already exist:

    live rows in the snapshot  <=  rowids ever reserved

Rowids are handed out by INCRBY and never reused, so if the table holds no more
live rows than the counter has issued, it cannot be serving a duplicate key.
The watermark costs one dict entry on write; the row count is already in the
snapshot. Nothing is hashed and nothing is scanned.

WHAT THIS DELIBERATELY DOES NOT DO

It does not run ``count(DISTINCT __rowid__)``. A previous version called that
from the tombstone view for EVERY query — not just OData ones — which put an
uncached distinct-count SEMI-JOIN across all deletion-vector files on the
normal read path. Uniqueness is a writer invariant; verifying it on every read
is paying forever for a bug that would be a one-off.

ROWS THAT HAVE NO ID

The two numbers say nothing of a row that has no id at all: a file written
before row ids existed (by a release before 2.3.0), or one a compaction made of
such a file and others. Its rows cannot be keys, and a page bounded by
``__rowid__ > n`` leaves them out. So the entry of each data file in the
snapshot says how many of its rows have none (``WITHOUT_ID_KEY``), which the
writer knows when it writes the file. The entries of older releases do not say
it; ``count_rows_without_id`` asks the footers of those files, once in a
process.

The trade is explicit: a writer bug that issued duplicate rowids would be
caught here only as a count mismatch, not identified row by row. That is the
right trade for a property the allocator makes structurally true.
"""

from __future__ import annotations

import logging
import threading
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple

from supertable.config.settings import settings
from supertable.legacy_columns import WITHOUT_ID_KEY

logger = logging.getLogger(__name__)

#: Snapshot key holding the highest rowid ever reserved for the table.
WATERMARK_KEY = "rowid_high_watermark"

#: The system column that carries the identity.
ROWID_COLUMN = "__rowid__"


@dataclass(frozen=True)
class IdentityVerdict:
    """Why a snapshot can — or cannot — back OData entity keys."""

    stable: bool
    reason: str
    watermark: int = 0
    live_rows: int = 0

    def __bool__(self) -> bool:
        return self.stable


def snapshot_live_rows(snapshot: Dict[str, Any]) -> int:
    """Rows visible in this snapshot: resource rows minus deleted ones."""
    resources = snapshot.get("resources") or []
    physical = sum(int(r.get("rows") or 0) for r in resources
                   if isinstance(r, dict))
    deleted = int(snapshot.get("tombstone_rows") or 0)
    return max(0, physical - deleted)


def snapshot_watermark(snapshot: Dict[str, Any]) -> Optional[int]:
    """The recorded high watermark, or None on a snapshot written before it."""
    value = snapshot.get(WATERMARK_KEY)
    if value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _file_of(resource: Dict[str, Any]) -> Tuple[str, int]:
    return str(resource.get("file") or ""), int(resource.get("file_size") or 0)


def _rows_without_id(snapshot: Dict[str, Any], counted) -> Tuple[int, List[Tuple[str, int]]]:
    """``(rows known to have no id, the files that are not known)``."""
    rows, unknown = 0, []
    if settings.SUPERTABLE_ODATA_ALLOW_ROWS_WITHOUT_ID:
        return rows, unknown
    for resource in snapshot.get("resources") or []:
        if not isinstance(resource, dict):
            continue
        held = resource.get(WITHOUT_ID_KEY)
        if held is None:
            held = (counted or {}).get(_file_of(resource))
        if held is None:
            unknown.append(_file_of(resource))
        else:
            rows += int(held)
    return rows, unknown


#: ``(file, size) -> rows without an id``. A data file is never changed.
_COUNTED: "OrderedDict[Tuple[str, int], int]" = OrderedDict()
_COUNTED_MAX = 65_536
_COUNTED_LOCK = threading.Lock()


def may_hold_rows_without_id(snapshot: Dict[str, Any]) -> bool:
    """Whether a file of the snapshot has rows without an id, or is not known
    to have none. Asks the entries and what this process counted before, and
    reads nothing."""
    for resource in snapshot.get("resources") or []:
        if not isinstance(resource, dict):
            continue
        held = resource.get(WITHOUT_ID_KEY)
        if held is None:
            held = _COUNTED.get(_file_of(resource))
        if held is None or int(held):
            return True
    return False


def _count_in_file(storage: Any, path: str) -> int:
    footer = storage.read_parquet_metadata(path)
    rows = 0
    for number in range(footer.num_row_groups):
        group = footer.row_group(number)
        ids = next((group.column(c) for c in range(group.num_columns)
                    if group.column(c).path_in_schema == ROWID_COLUMN), None)
        if ids is None:
            rows += group.num_rows
        elif ids.statistics is not None and ids.statistics.has_null_count:
            rows += ids.statistics.null_count
        else:
            return storage.read_parquet(path, columns=[ROWID_COLUMN]).column(ROWID_COLUMN).null_count
    return rows


def count_rows_without_id(snapshot: Dict[str, Any], storage: Any) -> Dict[Tuple[str, int], int]:
    """What the footers say of the files whose entry does not say how many of
    their rows have no id, for ``verify_stable_identity``.

    Nothing is read for a snapshot whose entries all say it, nor twice for one
    file in a process. A file that cannot be read is left out, with a warning.
    """
    counted, ask = {}, []
    with _COUNTED_LOCK:
        for file in _rows_without_id(snapshot, None)[1]:
            if file in _COUNTED:
                _COUNTED.move_to_end(file)
                counted[file] = _COUNTED[file]
            else:
                ask.append(file)
    if not ask:
        return counted

    def count(file):
        try:
            return _count_in_file(storage, file[0])
        except Exception as error:
            logger.warning("Whether every row of %s has a row id could not be read: %s", file[0], error)
            return None

    with ThreadPoolExecutor(max_workers=min(8, len(ask)), thread_name_prefix="row-id-count") as pool:
        found = {file: rows for file, rows in zip(ask, pool.map(count, ask)) if rows is not None}
    with _COUNTED_LOCK:
        _COUNTED.update(found)
        while len(_COUNTED) > _COUNTED_MAX:
            _COUNTED.popitem(last=False)
    return {**counted, **found}


def verify_stable_identity(
        snapshot: Dict[str, Any], counted: Optional[Dict[Tuple[str, int], int]] = None) -> IdentityVerdict:
    """Decide whether this snapshot's ``__rowid__`` values are usable as keys.

    Fails CLOSED. A snapshot written before the watermark existed cannot prove
    anything, so it is refused rather than assumed good — serving an unstable
    key silently is worse than refusing to serve one. So is one that has a row
    without an id, and one that does not say whether it has: *counted* is what
    ``count_rows_without_id`` found for the files whose entries do not.
    """
    watermark = snapshot_watermark(snapshot)
    if watermark is None:
        return IdentityVerdict(
            False,
            "snapshot predates rowid_high_watermark; a write that adds rows "
            "records it",
        )

    live = snapshot_live_rows(snapshot)
    if watermark < 0:
        return IdentityVerdict(False, f"negative watermark {watermark}",
                               watermark, live)
    if live > watermark:
        # More live rows than ids ever issued: some id must be duplicated.
        return IdentityVerdict(
            False,
            f"{live} live rows exceed {watermark} reserved ids — rowids are "
            f"not unique in this snapshot",
            watermark, live,
        )
    rows, unknown = _rows_without_id(snapshot, counted)
    if rows:
        return IdentityVerdict(
            False,
            f"{rows} rows have no row id (their files were written before row ids "
            f"existed); delete every row of the table (a delete without key "
            f"columns) and write it again to give its rows ids",
            watermark, live,
        )
    if unknown:
        return IdentityVerdict(
            False,
            f"it is not known whether every row of {len(unknown)} data files has a "
            f"row id: their entries do not say it (count_rows_without_id reads it "
            f"from the files)",
            watermark, live,
        )
    return IdentityVerdict(True, "ok", watermark, live)


def next_watermark(previous: Optional[Dict[str, Any]],
                   start_rowid: int, inserted_rows: int) -> int:
    """The watermark to record after a write that reserved a rowid block.

    Monotonic by construction: a delete-only write reserves nothing and carries
    the previous value forward, so the watermark never goes backwards even
    though the live row count does.
    """
    prior = 0
    if previous:
        prior = snapshot_watermark(previous) or 0
    if inserted_rows > 0 and start_rowid > 0:
        return max(prior, start_rowid + inserted_rows - 1)
    return prior


def identity_column_present(schema: Any) -> bool:
    """Whether a snapshot schema carries the identity column.

    The column is written by the writer and hidden from query output by the
    tombstone view, so it is absent from a user-facing schema but present in
    the snapshot's own. Both are checked by callers for different reasons.
    """
    if isinstance(schema, dict):        # {name: type}, the snapshot's own form
        return ROWID_COLUMN in schema
    for field in schema or []:          # [{"name": ..., "type": ...}]
        if isinstance(field, dict) and field.get("name") == ROWID_COLUMN:
            return True
    return False

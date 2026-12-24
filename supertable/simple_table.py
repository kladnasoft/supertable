# supertable/simple_table.py

from __future__ import annotations

import os
import uuid
from datetime import datetime

from supertable.config.defaults import logger
from supertable.errors import DeletionInProgressError, TableNotFoundError
from supertable.redis_catalog import RedisCatalog, ReplicaBootstrapRefused
from supertable.super_table import SuperTable
from supertable.utils.helper import collect_schema, fold_column_name, generate_filename
from supertable.legacy_columns import NAMES_CHECKED_KEY, UNCHECKED_FILES_KEY
from supertable.utils.profiler import Profiler, get_null_profiler
from supertable.storage.storage_interface import before_change
import json
from typing import Any, Dict, List, Optional


def refuse_a_linked_share(simple_name: str, what: str, *documents: Any) -> None:
    """Raise ``PermissionError`` when *documents* (a table's catalog entry, its
    payload, its snapshot) carry the marker of a linked share.

    A share is read through the provider's row filter and column list.  What
    writes, merges, mirrors or exports a table works on whole files and knows
    of neither: it copied the hidden rows and columns into the consumer's lake,
    where they stayed when the share was withdrawn, and a table written once no
    longer followed the provider's.  ``SUPERTABLE_LINKED_SHARE_WRITES`` lets
    it be done all the same.
    """
    from supertable.config.settings import settings
    from supertable.meta_reader import _carries_linked_share

    if _carries_linked_share(*documents) and not settings.SUPERTABLE_LINKED_SHARE_WRITES:
        raise PermissionError(
            f"Table '{simple_name}' is a linked share of another SuperTable. Cannot {what}: "
            f"the rows and columns the share hides would be copied into this SuperTable. "
            f"Write to a table of its own (SUPERTABLE_LINKED_SHARE_WRITES=true allows it)."
        )


def _spark_type_from_polars_dtype(dtype: Any) -> str:
    """Best-effort mapping from Polars dtype to Spark/Delta type string."""
    try:
        import polars as pl
    except Exception:  # pragma: no cover
        return "string"

    if dtype in (pl.Utf8, pl.String):
        return "string"
    if dtype == pl.Boolean:
        return "boolean"

    if dtype == pl.Int8:
        return "byte"
    if dtype == pl.Int16:
        return "short"
    if dtype == pl.Int32:
        return "integer"
    if dtype == pl.Int64:
        return "long"

    if dtype == pl.UInt8:
        return "short"
    if dtype == pl.UInt16:
        return "integer"
    if dtype == pl.UInt32:
        return "long"
    if dtype == pl.UInt64:
        return "decimal(20,0)"

    if dtype == pl.Float32:
        return "float"
    if dtype == pl.Float64:
        return "double"

    if dtype == pl.Date:
        return "date"
    if dtype == pl.Datetime:
        return "timestamp"
    if dtype == pl.Binary:
        return "binary"

    # Decimal can be parametric; treat conservatively
    try:
        if isinstance(dtype, pl.Decimal):
            return f"decimal({dtype.precision},{dtype.scale})"
    except Exception:
        pass

    return "string"


def _schema_list_from_polars_df(model_df: Any) -> List[Dict[str, Any]]:
    """Build a Delta-friendly schema list from a Polars DataFrame."""
    try:
        schema = model_df.schema
    except Exception:
        return []

    out: List[Dict[str, Any]] = []
    for name, dtype in schema.items():
        out.append(
            {
                "name": name,
                "type": _spark_type_from_polars_dtype(dtype),
                "nullable": True,
                "metadata": {},
            }
        )
    return out
from supertable.rbac.access_control import check_write_access


def _with_the_columns_it_had(previous: Any, new: Any) -> Any:
    """*new*, and after its own columns the ones *previous* has and *new* lacks.

    Both are a snapshot's ``schema``: a dict of column name to type as
    ``collect_schema`` writes it, or the list of field dicts older snapshots
    hold.  A column of *new* is as *new* has it.  A column only *previous*
    has is kept as it was written there, type and all: nothing is put
    together again from a type's name, which loses a timestamp's zone and a
    decimal's scale.  (Of a list-shaped *previous* a column's ``type`` is
    kept, which is what the readers of a schema take from such an entry.)

    Returns *new* itself when it is not a dict of columns or lacks none.
    """
    if not isinstance(new, dict) or not new:
        return new
    kept: Dict[str, Any] = {}
    if isinstance(previous, dict):
        kept = {name: kind for name, kind in previous.items() if name not in new}
    elif isinstance(previous, list):
        for field in previous:
            if isinstance(field, dict) and field.get("name") is not None:
                name = str(field["name"])
                if name not in new and name not in kept:
                    kept[name] = str(field.get("type", ""))
    return {**new, **kept} if kept else new


# ---------------------------------------------------------------------------
# The schema lists the columns the table's files hold
# ---------------------------------------------------------------------------
# A query's columns are checked against the snapshot's ``schema``, and one it
# does not list is refused ("Missing required column(s)", ``DataEstimator``),
# whatever the files hold.  The schema was the frame of the last write: after
# a write whose frame lacked a column that older files have, that column
# could not be named in a query any more, while ``SELECT *`` went on
# returning it; which columns of a table could be asked for depended on which
# of its writers had come last.
#
# The schema lists a column for as long as a file of the table holds it, and
# no longer.  Its type is the one the last write that carried it gave it
# (files need not agree about a column's type; a read gives it one type that
# all of them can be read as).  A write that brings no rows to stay (a
# delete) leaves the schema as it is.
#
# A writer knows the columns of the files it writes.  Of the files it leaves
# alone it knows what the schema says, when the schema is known to list every
# column they hold: the snapshot says so under ``SCHEMA_OF_FILES_KEY``, by
# naming its own version.  A snapshot written by a library from before this
# carries the field on unchanged under a new version, and so says nothing:
# the schema of such a snapshot may be the last frame's, and the writer asks
# the table's statistics what the files hold
# (``DataWriter._columns_the_files_hold``).
#
# A schema that lists every column the files hold may list more: a delete
# leaves the schema as it is and may take the last file of a column out of
# the table, and a frame that brings no row brings columns no file holds.
# The snapshot says that too (``SCHEMA_LISTS_MORE_KEY``), and the next write
# that brings rows finds out which of the listed columns no file holds, if
# it does not carry them all itself.

#: A snapshot field: the ``snapshot_version`` of the snapshot whose
#: ``schema`` was made to list every column the table's files hold.  It says
#: that of a snapshot only when it is that snapshot's own version.
SCHEMA_OF_FILES_KEY = "schema_of_files_at"

#: A snapshot field, beside ``SCHEMA_OF_FILES_KEY`` and read only with it:
#: true when the schema may also list columns that no file holds any more.
SCHEMA_LISTS_MORE_KEY = "schema_may_list_more"


def schema_covers_the_files(snapshot: Any) -> bool:
    """Whether *snapshot*'s ``schema`` is known to list every column its
    files hold (see ``SCHEMA_OF_FILES_KEY``)."""
    if not isinstance(snapshot, dict) or not isinstance(snapshot.get("schema"), dict):
        return False
    said, version = snapshot.get(SCHEMA_OF_FILES_KEY), snapshot.get("snapshot_version")
    return type(said) is int and type(version) is int and said == version


def schema_is_of_the_files(snapshot: Any) -> bool:
    """Whether *snapshot*'s ``schema`` is known to list exactly the columns
    its files hold: every one of them, and no other."""
    return schema_covers_the_files(snapshot) and not snapshot.get(SCHEMA_LISTS_MORE_KEY)


class FilesColumns:
    """What a writer knows of the columns the files of the snapshot it is
    about to write hold, beside the columns of its own frame.

    ``still_held``: the columns of the previous schema that a file still
    holds, by the name a read compares (``fold_column_name``); ``None`` when
    every one of them is (no file left the table) or it cannot be told (they
    are all kept then).  ``found``: ``column -> type`` of columns the files
    hold that neither the frame nor the previous schema lists.

    What the snapshot then says of its schema: ``covers``, that it lists
    every column the files hold; ``exact``, that it also lists no other
    (which is not known where ``covers`` is not).

    ``model_is_rebuilt``: the model that comes with this is not what a file
    says.  It is the schema before, put together again from the names of
    its types, because no footer of a file that was written could be read
    (``DataWriter._build_compact_model_df``).  It says of no column that a
    file holds it, and of no type more than the schema before does (a name
    does not carry a timestamp's zone or a decimal's precision): it is left
    out, and the schema before is what is kept or taken from.
    """

    __slots__ = ("still_held", "found", "covers", "exact", "model_is_rebuilt")

    def __init__(self, still_held: Optional[frozenset] = None, found: Optional[Dict[str, str]] = None,
                 exact: bool = False, covers: Optional[bool] = None, model_is_rebuilt: bool = False) -> None:
        self.still_held = still_held
        self.found = dict(found or {})
        self.covers = bool(exact) if covers is None else bool(covers)
        self.exact = bool(exact) and self.covers
        self.model_is_rebuilt = bool(model_is_rebuilt)

    def __repr__(self) -> str:      # pragma: no cover - for failed assertions
        return (f"FilesColumns(still_held={self.still_held!r}, found={self.found!r}, "
                f"exact={self.exact!r}, covers={self.covers!r}, model_is_rebuilt={self.model_is_rebuilt!r})")


def _columns_recorded(schema: Any) -> Dict[str, Any]:
    """A snapshot's ``schema`` as ``column -> type``, in its order: the dict
    ``collect_schema`` writes, or the list of field dicts older snapshots
    hold (of which a column's ``type`` is kept, and the first of two fields
    of one name)."""
    if isinstance(schema, dict):
        return schema
    out: Dict[str, Any] = {}
    if isinstance(schema, list):
        for field in schema:
            if isinstance(field, dict) and field.get("name") is not None:
                out.setdefault(str(field["name"]), str(field.get("type", "")))
    return out


def _schema_of_the_files(previous: Any, model: Any, held: FilesColumns) -> Any:
    """The schema of a snapshot: the columns of *model*, then the columns
    *previous* has that a file still holds, then the ones the files were
    found to hold beside those.

    *model* is ``column -> type`` of the frame a write brings (or of the
    files a compaction wrote), or ``None``.  *previous* is the schema of the
    snapshot before.  A column is the one a read takes it for
    (``fold_column_name``): one that *model* spells in another case than
    *previous* is that column, under *model*'s spelling and with *model*'s
    type, which is the type the last write gave it.  A column only
    *previous* has is kept as it was written there, type and all.

    With ``held.model_is_rebuilt`` there is no *model*: what was given as
    one is *previous* over again (see ``FilesColumns``).

    Returns *previous* itself, untouched, when there is no *model* and
    nothing to take out or add; and *model* itself when it is not a dict of
    columns (a schema in another shape is not put together with anything).
    """
    if held.model_is_rebuilt:
        model = None
    if model is None and held.still_held is None and not held.found:
        return previous
    if model is not None and not isinstance(model, dict):
        return model
    if model and not held.found and isinstance(previous, dict) and all(name in model for name in previous):
        # Every column the schema had is the model's own, letter for letter:
        # the frame a writer brings write after write.  Nothing to compare.
        return model
    listed: Dict[str, Any] = dict(model or {})
    of_the_model = {fold_column_name(str(name)) for name in listed}
    taken = set(of_the_model)
    for name, kind in _columns_recorded(previous).items():
        folded = fold_column_name(str(name))
        if folded in of_the_model:
            continue
        if held.still_held is not None and folded not in held.still_held:
            continue
        taken.add(folded)
        listed[name] = kind
    for name, kind in held.found.items():
        folded = fold_column_name(str(name))
        if folded not in taken:
            taken.add(folded)
            listed[name] = kind
    return listed


def _in_the_places_of(current: List[Dict[str, Any]], sunset: set, new_resources: List[Dict[str, Any]],
                      placed: Optional[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """A table's files after a write: the ones that stay, in the order they
    had, and the new ones.

    A new file goes to the end of the list, as it always did, unless it was
    written from files of the table that are leaving it (*placed*: ``new
    file -> [source files]``, a source being a file of *current* or another
    new file that has sources of its own).  Then it stands where the first
    of those files stood.

    The order of the list is the order a read takes the files in, and two
    things are decided by it: the order of the columns of ``SELECT *`` (each
    where it first appears), and the type of a column that is of three or
    more kinds in the table's files (which depends on the order the kinds
    are first met in).  A merge or a drain rewrites rows and changes none;
    with what it wrote put at the end, a file that had not been touched came
    to stand before the rows of files it had followed, and a read after it
    could show the columns in another order, or a DECIMAL column in another
    precision, than the read before it.
    """
    kept = [res for res in current if res.get("file") not in sunset]
    if not placed or not new_resources:
        return kept + list(new_resources)
    position = {res.get("file"): at for at, res in enumerate(current)}

    def first_place(path) -> Optional[int]:
        """The earliest place, in *current*, of a leaving file *path* was
        written from; through new files that were written from others."""
        found: Optional[int] = None
        seen = set()
        waiting = [path]
        while waiting:
            for source in placed.get(waiting.pop()) or ():
                if source in seen:
                    continue
                seen.add(source)
                at = position.get(source)
                if at is None:
                    waiting.append(source)
                elif source in sunset and (found is None or at < found):
                    found = at
        return found

    standing_at: Dict[int, List[Dict[str, Any]]] = {}
    at_the_end: List[Dict[str, Any]] = []
    for res in new_resources:
        at = first_place(res.get("file"))
        if at is None:
            at_the_end.append(res)
        else:
            standing_at.setdefault(at, []).append(res)
    if not standing_at:
        return kept + at_the_end
    out: List[Dict[str, Any]] = []
    for at, res in enumerate(current):
        out.extend(standing_at.get(at, ()))
        if res.get("file") not in sunset:
            out.append(res)
    return out + at_the_end


class SimpleTable:
    """
    Simple-table layout on storage (heavy data) + Redis leaf pointer (meta).

    Args:
        super_table: Parent ``SuperTable`` (already constructed).
        simple_name: Name of this simple table.
        create_if_missing: When True (default), bootstrap the simple
            table (mkdirs, initial empty snapshot JSON, Redis ``meta:leaf``
            pointer) if it does not exist. When False, raise
            ``TableNotFoundError`` instead. Read-side callers
            (``MetaReader`` and friends) pass ``False`` so a missing
            table surfaces as an error instead of being silently
            materialized as a side effect of constructing the Python
            object.
        keep_leaf: For a caller that opens a table and asks for its
            snapshot straight away, as a write does under the table lock.
            The table's catalog entry is then read once: that read decides
            whether the table exists, and the next
            ``get_simple_table_snapshot()`` uses the entry it returned
            instead of reading it again.  Only that one call does; a later
            one reads the catalog as always.  Honoured with
            ``create_if_missing=False`` only: whether to create a table is
            still decided by the existence check (``leaf_exists``).
        at_first_commit: With ``create_if_missing=True``, for a writer:
            a table that does not exist is not created here.  Nothing is
            stored, in Redis or on storage; the object stands for a table
            that is to come into being with the first snapshot published
            for it (``to_be_created``), and hands out the snapshot of a
            table without files to build that one from
            (``get_simple_table_snapshot``).  A table that exists is opened
            as always.
    """

    def __init__(
        self,
        super_table: SuperTable,
        simple_name: str,
        *,
        create_if_missing: bool = True,
        keep_leaf: bool = False,
        at_first_commit: bool = False,
    ):
        self.super_table = super_table
        self.identity = "tables"
        self.simple_name = simple_name

        # Storage is the same as SuperTable's
        self.storage = self.super_table.storage
        self.catalog = RedisCatalog()


        # Data layout
        self.simple_dir = os.path.join(
            super_table.organization, super_table.super_name, self.identity, self.simple_name
        )
        self.data_dir = os.path.join(self.simple_dir, "data")
        self.snapshot_dir = os.path.join(self.simple_dir, "snapshots")
        # Set for a table that does not exist and is to be created by the
        # first snapshot published for it (``at_first_commit``).
        self.to_be_created = False

        # Fast path: if meta:leaf exists, don't touch storage
        if keep_leaf and not create_if_missing:
            # Two round trips instead of four.  The existence check and the
            # snapshot read that follows it each resolved the lake's replica
            # state (a read of meta:root) and then went to the entry: EXISTS
            # here, GET there.  The entry itself answers both.  An entry that
            # is there but holds nothing (an empty value, a JSON null) reads
            # as absent here; the caller then meets what it always met, since
            # the existence check and the snapshot read are still what it
            # falls back to.  A Redis error raises, as it does from
            # ``leaf_exists``: a failed read is not an absent table.
            leaf = self.catalog.get_leaf(
                self.super_table.organization, self.super_table.super_name, self.simple_name
            )
            if leaf is not None:
                self._opened_leaf = leaf
                return
        elif self.catalog.leaf_exists(
                self.super_table.organization, self.super_table.super_name, self.simple_name
        ):
            return

        # Read-only opt-out: refuse to bootstrap as a side effect. Readers
        # opt out so a query against a missing name fails fast rather than
        # materializing an empty table. (The writer asks for a table that
        # its first commit creates, below.)
        if not create_if_missing:
            raise TableNotFoundError(
                self.super_table.organization,
                self.super_table.super_name,
                simple_name,
            )

        if at_first_commit:
            # A writer's first write to this name.  The table used to be
            # created here: an empty snapshot and the catalog entry that
            # names it, before the write had written anything.  A write that
            # then failed had to take the table back, and could not when it
            # had no way to: the process had died, or Redis had stopped
            # answering after the creating call.  The empty table stayed,
            # under a name that was unknown before a write that had failed.
            # Now nothing is stored until the write publishes its snapshot,
            # and the entry that publication stores is the table's first.
            self.to_be_created = True
            return

        # As for a table a write creates (``DataWriter.validation``): the key
        # patterns let one line break at the end through.
        if simple_name.endswith("\n"):
            raise ValueError(f"Invalid table name: {simple_name!r}. It ends with a line break.")

        self.init_simple_table()

    def _snapshot_of_no_files(self) -> Dict[str, Any]:
        """The snapshot of this table before anything was written to it."""
        return {
            "simple_name": self.simple_name,
            "location": self.simple_dir,
            "snapshot_version": 0,
            "last_updated_ms": int(datetime.now().timestamp() * 1000),
            "previous_snapshot": None,
            "schema": [],
            "resources": [],
            "tombstone": None,
            "tombstone_rows": 0,
            "stats_file": None,
            "stats_rows": 0,
        }

    def init_simple_table(self) -> None:
        """
        Initialize simple table:
          * If Redis meta:leaf already exists -> skip any folder checks/creations and bootstrapping.
          * Otherwise, create folders and bootstrap an initial empty snapshot and leaf pointer.
        """

        org, sup = self.super_table.organization, self.super_table.super_name

        # First-time initialization: ensure directories in storage (best-effort)
        for p in (self.simple_dir, self.data_dir, self.snapshot_dir):
            try:
                if not self.storage.exists(p):
                    self.storage.makedirs(p)
            except Exception:
                # Object storage may no-op; that's fine
                pass

        # Bootstrap leaf pointer in Redis (version=0, empty initial snapshot)
        initial_snapshot_file = generate_filename(alias=self.identity)
        new_simple_path = os.path.join(self.snapshot_dir, initial_snapshot_file)
        snapshot_data = self._snapshot_of_no_files()
        self.storage.write_json(new_simple_path, snapshot_data)

        # The entry that names it (version 0), stored only when the table has
        # none.  It used to be stored over whatever was there: a writer that
        # had found no entry and lost its lock put an empty table in place of
        # the one another writer had created and committed to in between.
        #
        # ``created_snapshot_path`` is that snapshot when this object created
        # the table, and ``None`` when it did not (an entry was there, or the
        # catalog cannot say).  The writer took back, by it, a table of its
        # own whose first write had failed; it no longer creates a table
        # ahead of its commit (``at_first_commit``), and this is for a caller
        # that makes one.
        now_ms = int(datetime.now().timestamp() * 1000)
        self.created_snapshot_path = None
        create = getattr(self.catalog, "create_leaf_if_absent", None)
        try:
            created = (
                create(org, sup, self.simple_name, snapshot_data, new_simple_path, now_ms=now_ms)
                if callable(create) else None
            )
        except AttributeError:
            # A catalog put together without its scripts (a stand-in): it has
            # the call and cannot make it.  Stored as before, below.
            created = None
        except ReplicaBootstrapRefused:
            try:
                self.storage.delete(new_simple_path)
            except Exception as error:
                logger.warning(f"Could not remove unpublished snapshot {new_simple_path}: {error}")
            raise
        if created is True:
            self.created_snapshot_path = new_simple_path
            return
        if created is False:
            # Another writer's entry stands; the snapshot written above is
            # named by nothing.
            try:
                self.storage.delete(new_simple_path)
            except Exception:
                pass
            return

        # A catalog without that call (a stand-in): the entry stored as before.
        try:
            # Prefer storing snapshot payload in Redis so readers can avoid storage reads.
            self.catalog.set_leaf_payload_cas(
                org, sup, self.simple_name, snapshot_data, new_simple_path, now_ms=now_ms,
            )
        except Exception:
            # Backward compatible fallback.
            self.catalog.set_leaf_path_cas(
                org, sup, self.simple_name, new_simple_path, now_ms=now_ms,
            )

    @classmethod
    def resume_delete(cls, super_table: SuperTable, simple_name: str, role_name: str) -> None:
        """Retry table deletion even when its catalog entry has been removed."""
        cls(super_table, simple_name, at_first_commit=True)._delete(role_name, pending_only=True)

    def delete(self, role_name: str) -> None:
        """Drop this table: its data, then its catalog pointer.

        Requires WRITE, the same permission that created it. A writer owns the
        tables it was granted — it can create them by writing, fill them, and
        drop them. The bound on that power is the role's table grants, not the
        permission tier: a writer granted ``{"orders": ...}`` can only ever
        drop ``orders``. Dropping the *lake* is CONTROL and lives on
        :meth:`SuperTable.delete`.
        """
        self._delete(role_name)

    def _delete(self, role_name: str, *, pending_only: bool = False) -> None:
        check_write_access(
            super_name=self.super_table.super_name,
            organization=self.super_table.organization,
            role_name=role_name,
            table_name=self.simple_name,
        )

        # Remove folder (heavy data) from storage.
        #
        # Delete by prefix listing, never by existence: on object storage a
        # folder is not an object, so ``exists(folder)`` is False with the
        # whole table still under it and an ``if exists(...)`` guard silently
        # skips the wipe (AUDIT_BUGS C2).  ``delete_tree`` lists the prefix
        # and removes every key it finds; a return of 0 means the listing came
        # back empty, which is the only reading of "already gone" that is not
        # a guess.  Any failure raises and the catalog pointer below is left
        # in place, because a table whose data still exists must remain
        # findable.
        simple_table_folder = os.path.join(
            self.super_table.organization, self.super_table.super_name, self.identity, self.simple_name
        )
        # The table's mirrors go first: they are copies of its rows, and a
        # mirror left behind is the dropped table still being served to
        # whoever reads the mirror.  A failure raises like the wipe below,
        # with the table and its pointer still in place.
        from supertable.mirroring.mirror_formats import MirrorFormats

        org, sup = self.super_table.organization, self.super_table.super_name
        if pending_only and not self.catalog.table_deletion_pending(org, sup, self.simple_name):
            return
        # The lock first, and the table's storage claimed under it
        # (``remove_table``): a drop that meets a mirror step, a compaction
        # or another drop waits for the lock as any writer does.  What it can
        # then still meet is the claim of a worker that lost the lock and is
        # at work yet, and that one refuses it.  The claim goes with the
        # table's catalog entry, or else with the lock.
        token = uuid.uuid4().hex
        released = False
        lease = token
        previous_guard = before_change.get()
        try:
            lease = self.catalog.acquire_simple_lock(
                org, sup, self.simple_name, ttl_s=30, timeout_s=60, token=token,
            )
            if not lease:
                # Work that claims the table's storage (a mirror step, a
                # compaction's, another drop) outlasted the wait: refused as
                # a drop that met it was before it waited.  Any other holder
                # of the lock times the drop out, as it always did.
                if self.catalog.storage_claim_stands(org, sup, self.simple_name):
                    raise DeletionInProgressError(org, sup, self.simple_name, storage_active=True)
                raise TimeoutError(f"Could not acquire lock for simple '{self.simple_name}'")
            if pending_only and not self.catalog.table_deletion_pending(org, sup, self.simple_name):
                return
            with self.catalog.storage_claim(org, sup, self.simple_name, lease):
                mirrored = MirrorFormats.remove_table(self.super_table, self.simple_name,
                                                       publication=(self.catalog, lease))
                if mirrored:
                    logger.info(f"Deleted Table (mirrors): {self.simple_name} ({mirrored} object(s) removed)")
                # The claim, not the lock, fences what follows: a drop whose
                # lock ran out while its claim did not is the only worker the
                # name can have (a writer is refused by the intent, another
                # drop by the claim), and it finishes rather than leave the
                # table half removed.  One whose claim ran out removes
                # nothing more (``storage_claim``).
                removed = self.storage.delete_tree(simple_table_folder)
                self.catalog.delete_simple_table(org, sup, self.simple_name, lock_token=lease)
        finally:
            # An interruption (Ctrl-C) that stops the release before it has
            # run to its end leaves the lock renewed for as long as the
            # process lives.  So the release is sent again, three times at
            # most, until one sending has returned or raised an Exception.
            # Every ``finally`` here begins with ``try``: CPython 3.10 raises
            # a pending interruption at the first instruction of a clause
            # that an exception enters, unless that instruction opens a ``try``.
            try:
                self.catalog.release_simple_lock(org, sup, self.simple_name, lease or token)
                released = True
            except Exception:
                released = True
                raise
            finally:
                try:
                    if not released:
                        self.catalog.release_simple_lock(org, sup, self.simple_name, lease or token)
                    released = True
                except Exception:
                    released = True
                finally:
                    try:
                        if not released:
                            self.catalog.release_simple_lock(org, sup, self.simple_name, lease or token)
                    except Exception:
                        pass
                    finally:
                        # A pending interruption can reach the with machinery
                        # between entry and body and skip the inner __exit__.
                        # Restore the caller's guard at this outer boundary too.
                        before_change.set(previous_guard)

        logger.info(
            f"Deleted Table (storage): {simple_table_folder} ({removed} object(s) removed)"
        )

    def get_simple_table_snapshot(self):
        """
        Read the current heavy snapshot via the Redis leaf pointer.

        If the Redis leaf stores a snapshot payload, use it to avoid storage reads.

        For a table that is to be created by its first commit
        (``to_be_created``) nothing is read: the snapshot is that of a table
        without files, and its path is ``None``: it is in no file, and it was
        read from no entry (``snapshot_entry_version`` is ``None``).  The
        snapshot built from it is published over nothing
        (``RedisCatalog.commit_leaf_and_bump_root(over_nothing=True)``).

        ``refuse_if_shared(what)`` then answers for what was read: a share can
        be marked on the entry, in its payload or in the snapshot file only.
        """
        if self.__dict__.get("to_be_created"):
            self.snapshot_entry_version = None
            self._read_from = ()
            return self._snapshot_of_no_files(), None

        # The entry this object was opened with (``keep_leaf``), used once.
        ptr = self.__dict__.pop("_opened_leaf", None)
        if ptr is None:
            ptr = self.catalog.get_leaf(self.super_table.organization, self.super_table.super_name, self.simple_name)
        if not ptr or not ptr.get("path"):
            raise FileNotFoundError("No path found in simple table leaf pointer.")
        path = ptr["path"]

        # The version of the entry this snapshot is read from.  A writer names
        # it when it publishes the snapshot it builds from this one, and Redis
        # then publishes only over this very entry
        # (``RedisCatalog.commit_leaf_and_bump_root``).  ``None`` for an entry
        # that carries no whole number as its version: nothing is compared then.
        version = ptr.get("version") if isinstance(ptr, dict) else None
        self.snapshot_entry_version = version if type(version) is int else None

        payload = ptr.get("payload") if isinstance(ptr, dict) else None
        self._read_from = (ptr, payload)
        if isinstance(payload, dict):
            # Common: payload is the snapshot dict itself.
            if isinstance(payload.get("resources"), list):
                return payload, path
            # Also support nested snapshot shapes.
            snap = payload.get("snapshot") if isinstance(payload.get("snapshot"), dict) else None
            if isinstance(snap, dict) and isinstance(snap.get("resources"), list):
                self._read_from = (ptr, payload, snap)
                return snap, path

        data = self.storage.read_json(path)
        self._read_from = (ptr, payload, data)
        return data, path

    def refuse_if_shared(self, what: str) -> None:
        """Refuse *what* when the snapshot last read is that of a linked share."""
        refuse_a_linked_share(self.simple_name, what, *self.__dict__.get("_read_from", ()))

    def export_to(self, target_dir: str, compression_level: int = 3, small_only: bool = False):
        """Write a standalone copy of the current data into ``target_dir``.

        Reads the current snapshot's parquet resources and re-writes them
        as memory-bounded parquet chunks (each ~``max_memory_chunk_size``,
        from the per-table config or the global default) under
        ``target_dir``.  This is a pure copy: it does NOT create a new
        snapshot, advance the Redis leaf, or touch ``data/``/``snapshots/``.

        Logically-deleted rows are physically dropped: the snapshot's
        deletion-vector (``tombstone`` pointer) is read and its
        ``__rowid__`` values are anti-joined out of the exported files, so
        a standalone export never contains tombstoned rows.

        The copy is the table or it is not made: a deletion-vector part or a
        data file that cannot be read, or is not in the storage, raises.
        Passed over, the first put deleted rows into the copy and the second
        left live rows out of it, and the export reported success either way.

        Args:
            target_dir: destination directory for the exported parquet
                files (created if missing).  Typically an
                ``export/<timestamp>/`` folder next to ``data/``.
            compression_level: zstd level for the exported parquet.
            small_only: when False (default) every resource is read and
                re-chunked; when True only files smaller than
                ``max_memory_chunk_size`` are included.

        Returns:
            ``dict`` with ``files`` (list of written paths),
            ``files_written``, ``total_rows`` and ``total_bytes``.
        """
        from supertable.processing import (
            compact_resources, ROWID_COL, load_tombstone_parts, tombstone_parts,
        )

        snapshot, _path = self.get_simple_table_snapshot()
        self.refuse_if_shared("export it")
        table_config = self.catalog.get_table_config(
            self.super_table.organization,
            self.super_table.super_name,
            self.simple_name,
        ) or {}

        # Read the deletion-vector (if any) so its rows are dropped from
        # the export rather than copied verbatim.
        dead_rowids = None
        tombstone_path = snapshot.get("tombstone")
        if tombstone_path:
            # The vector is a list of parts (older snapshots hold one string).
            # required: every part, or no export.
            tomb_df = load_tombstone_parts(tombstone_parts(tombstone_path), required=True)
            if tomb_df is not None and ROWID_COL in tomb_df.columns:
                # Hand the frame over as-is: materialising the whole vector as
                # a Python set costs O(deleted rows) of object churn for a
                # filter polars performs natively.
                dead_rowids = tomb_df.select(ROWID_COL).drop_nulls()

        _considered, total_rows, new_resources, _sunset = compact_resources(
            snapshot=snapshot,
            data_dir=target_dir,
            compression_level=compression_level,
            table_config=table_config,
            small_only=small_only,
            dead_rowids=dead_rowids,
            must_read=True,
        )

        files = [r.get("file") for r in new_resources if isinstance(r, dict) and r.get("file")]
        total_bytes = sum(
            int(r.get("file_size") or 0) for r in new_resources if isinstance(r, dict)
        )
        return {
            "files": files,
            "files_written": len(files),
            "total_rows": int(total_rows),
            "total_bytes": int(total_bytes),
        }

    def update(self, new_resources, sunset_files, model_df, last_snapshot=None, last_snapshot_path=None, lineage=None, profiler: Optional[Profiler] = None,
               keep_columns: bool = False, placed: Optional[Dict[str, Any]] = None,
               files_columns: Optional[FilesColumns] = None, unchecked_name_files=None):
        """
        Build and write a new heavy snapshot on storage.
        Returns: (snapshot_dict, snapshot_path)

        If last_snapshot and last_snapshot_path are provided, skips the redundant
        snapshot read (caller already holds the data under lock).

        Args:
            model_df: Polars DataFrame whose schema becomes the new snapshot's
                ``schema`` / ``schemaString`` (see docs/03_data_model.md
                "Schema behavior").  By itself it is all of the schema; with
                *files_columns*, which the writer gives, it is the part a
                write's own frame decides, and the columns the table's other
                files hold stay beside it.  Pass ``None`` to PRESERVE the
                previous snapshot's schema unchanged — used by delete-only
                writes which must not alter the table shape.  Only update
                paths are allowed to change schema; deletes never are.
            lineage: Optional dict of data provenance metadata.  Stored in the
                snapshot JSON so historical versions carry their origin.
            keep_columns: the columns the previous snapshot's schema has and
                *model_df* lacks stay in the schema, as they were, after
                *model_df*'s own.  For a compaction, whose *model_df* is the
                schema of the files it rewrote: the files it left alone are
                still the table's, and a query is refused a column the
                schema does not list (``DataEstimator``: "Missing required
                column(s)"), so a compaction that rewrote only files without
                a column made that column unreadable by name.  Asked only
                of a caller that does not give *files_columns*, which says
                the same and more; the writer gives it.
            placed: for a new file that was written from files of the table
                (a merge, a drain of the deletion vector), those files:
                ``new file -> [source files]`` (``_in_the_places_of``).  The
                new file then stands in the list where the first of them
                stood, instead of at its end.
            files_columns: what the writer knows of the columns the files of
                this snapshot hold beside those of *model_df*
                (``FilesColumns``).  With it the schema is *model_df*'s
                columns, then the columns of the previous schema that a file
                still holds, then the ones the files were found to hold and
                no schema listed (``_schema_of_the_files``); *keep_columns*
                is not asked.  A column the last write did not carry stays
                in the schema for as long as a file holds it, and leaves it
                with the last such file.  With ``model_df=None`` and nothing
                to take out or add, the schema is left untouched, as
                without it.  The snapshot records whether its schema is
                known to list every column the files hold
                (``SCHEMA_OF_FILES_KEY``) and whether it may list more
                (``SCHEMA_LISTS_MORE_KEY``): a caller that does not give
                *files_columns* leaves the fields as they were, under a new
                version, which says that nothing is known.
        """
        p = profiler or get_null_profiler()
        if last_snapshot is not None and (
                last_snapshot_path is not None or self.__dict__.get("to_be_created")):
            # (A table that is to be created has a snapshot to build from and
            # no file of it: its first snapshot has no previous one.)
            last_simple_table = last_snapshot
            last_simple_table_path = last_snapshot_path
        else:
            # Fallback: read current snapshot (backward compatible)
            with p.span("simple_update.read_snapshot"):
                last_simple_table, last_simple_table_path = self.get_simple_table_snapshot()

        with p.span("simple_update.merge_resources"):
            current_resources = last_simple_table.get("resources", [])
            sunset_set = set(sunset_files)
            updated_resources = _in_the_places_of(current_resources, sunset_set, new_resources, placed)
            last_simple_table["resources"] = updated_resources

        # Update metadata
        last_simple_table["previous_snapshot"] = last_simple_table_path
        last_simple_table["last_updated_ms"] = int(datetime.now().timestamp() * 1000)
        last_simple_table["snapshot_version"] = int(last_simple_table.get("snapshot_version", 0)) + 1
        version = last_simple_table["snapshot_version"]
        from supertable import __version__

        last_simple_table["written_by"] = {"version": __version__, "snapshot_version": version}
        last_simple_table.pop(UNCHECKED_FILES_KEY, None)
        if unchecked_name_files is not None:
            last_simple_table[NAMES_CHECKED_KEY] = version
            if unchecked_name_files:
                last_simple_table[UNCHECKED_FILES_KEY] = sorted(unchecked_name_files)
        else:
            last_simple_table.pop(NAMES_CHECKED_KEY, None)

        # Schema policy: only "update" callers (those that supply a model_df)
        # may change the snapshot schema.  Delete-only writers pass
        # model_df=None so the previous snapshot's schema / schemaString carry
        # forward verbatim — a delete must never shrink the metadata view of
        # the table even though the delete-predicate dataframe only carries
        # the key columns.
        if model_df is not None or files_columns is not None:
            with p.span("simple_update.collect_schema"):
                schema_list = None
                if model_df is not None:
                    schema_list = collect_schema(model_df)
                    if not schema_list:
                        # Fallback: derive schema from Polars dtypes if helper returns empty.
                        schema_list = _schema_list_from_polars_df(model_df)
                was = last_simple_table.get("schema")
                if files_columns is not None:
                    # The columns the table's files hold beside the model's:
                    # see "The schema lists the columns the table's files hold".
                    schema_list = _schema_of_the_files(was, schema_list, files_columns)
                elif keep_columns:
                    schema_list = _with_the_columns_it_had(was, schema_list)
                if schema_list is not was:
                    last_simple_table["schema"] = schema_list
                    # Also store a Spark StructType JSON for downstream Delta mirrors.
                    try:
                        last_simple_table["schemaString"] = json.dumps({"type": "struct", "fields": schema_list}, separators=(",", ":"))
                    except Exception:
                        pass
                # else: nothing to take out or add, and no model: untouched.
        # else: leave last_simple_table["schema"] and ["schemaString"] untouched.

        # Whether this snapshot's schema is known to list every column its
        # files hold: said by naming this snapshot's own version, and unsaid
        # by any other value (the one a caller that does not know leaves).
        # And whether it may list more than they hold.
        if files_columns is not None:
            last_simple_table.pop(SCHEMA_LISTS_MORE_KEY, None)
            if files_columns.covers and isinstance(last_simple_table.get("schema"), dict):
                last_simple_table[SCHEMA_OF_FILES_KEY] = last_simple_table["snapshot_version"]
                if not files_columns.exact:
                    last_simple_table[SCHEMA_LISTS_MORE_KEY] = True
            else:
                last_simple_table.pop(SCHEMA_OF_FILES_KEY, None)

        # Data lineage — record provenance of this write
        if lineage and isinstance(lineage, dict):
            last_simple_table["lineage"] = lineage

        # Write new heavy snapshot file
        new_simple_path = os.path.join(self.snapshot_dir, generate_filename(alias=self.identity))
        from supertable.processing import note_file_made
        note_file_made(new_simple_path)
        with p.span("simple_update.write_json"):
            self.storage.write_json(new_simple_path, last_simple_table)

        p.add("snapshot_resources_count", len(updated_resources))
        p.add("snapshot_sunset_count", len(sunset_set))
        p.add("snapshot_new_resources_count", len(new_resources))

        return last_simple_table, new_simple_path

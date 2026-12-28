# supertable/data_writer.py
from __future__ import annotations

import ast
import hashlib
import io
from collections.abc import Iterable
from itertools import chain
import json
import os
import shutil
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextvars import copy_context
from datetime import datetime, timezone
import re

import polars
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import redis
from polars import DataFrame

from supertable.config.defaults import logger
from supertable.config.settings import settings
from supertable.column_types import _kind_of, _named, fit_to_the_table
from supertable.errors import (
    CommitNotReplicatedError,
    CommitOutcome,
    CommitOutcomeUnknownError,
    DeletionInProgressError,
    LockLostError,
    OperationReceiptError,
    RowIdCounterUnstableError,
    RowsWithoutRowIdError,
    SecondaryOutputError,
    SnapshotSupersededError,
    SuperTableNotFoundError,
    TableNotFoundError,
)
from supertable.monitoring.partitions import MONITORING_SINK_TABLES
from supertable.monitoring_writer import MonitoringWriter  # async monitoring
from supertable.utils.diagnostic_redaction import redact_diagnostic
from supertable.super_table import SuperTable
from supertable import redis_keys as RK
from supertable.simple_table import (
    FilesColumns,
    SimpleTable,
    _columns_recorded,
    _in_the_places_of,
    schema_covers_the_files,
    schema_is_of_the_files,
)
from supertable.utils.helper import columns_read_as_one, fold_column_name
from supertable.utils.diagnostic_redaction import redact_data, redact_text
from supertable.legacy_columns import is_suffixed_system_column, names_need_attention, warn_legacy_share_columns, warn_legacy_writer
from supertable.utils.schema import (
    frame_as_arrow,
    iter_arrow_arrays,
    iter_arrow_types,
    iter_polars_types,
    polars_arrow_chunks,
)
from supertable.utils.arrow_maps import _holds_a_map, _list_of, _maps_as_lists, _without_maps  # noqa: F401
from supertable.utils.polars_after_fork import refuse_a_pool_without_threads
from supertable.utils.timer import Timer
from supertable.utils.profiler import Profiler, get_null_profiler
from supertable.processing import (
    ROWID_COL,
    TOMBSTONE_FILE_COL,
    SAFE_FLOAT_STATISTICS,
    VERIFIED_FLOAT_KEY_COLUMNS,
    proved_float_columns,
    remember_proved_float_columns,
    TIMESTAMP_COL,
    load_tombstone_parts,
    tombstone_parts,
    as_delete_pairs,
    empty_delete_pairs,
    find_overlapping_files,
    resolve_overwrite_writes,
    KeyOfAnotherType,
    _is_text_version,
    VersionNotComparable,
    identify_all_rowids,
    build_tombstone_file,
    reclaim_fully_dead_files,
    rows_the_vector_hides,
    vector_is_vouched_for,
    mark_the_vector,
    statistics_are_to_be_filled,
    legacy_file_candidates,
    files_kept_for_their_names,
    record_files_not_described,
    build_stats_file,
    extract_stats_rows,
    probe_ranges_from_df,
    probe_kinds_from_df,
    prune_overlapping_files_by_stats,
    load_stats,
    cache_stats,
    load_tombstone,
    cache_tombstone,
    write_parquet_and_collect_resources,
    compact_resources,
    compact_tombstones,
    undrained_vector,
    should_compact_small_files,
    select_small_files_to_merge,
    files_left_alone_by_a_merge,
    remember_files_left_alone,
    kinds_for_merging,
    small_file_groups,
    groups_to_merge,
    count_small_files,
    columns_shown_by_statistics,
    files_described,
    files_showing,
    columns_of_a_footer,
    columns_of_a_file,
    _max_tombstone_rows,
    _read_parquet_safe,
    SnapshotFileMissing,
    _columns_bound_by_name,
    _KEY_VALUES_FAILURES as _MAINTENANCE_FAILURES,
    FILES_MADE,
    remove_files_made,
    small_files,
    measure_small_files,
)
from supertable.storage.local_storage import LocalStorage
from supertable.rbac.access_control import check_write_access  # noqa: F401
from supertable.odata import row_identity
from supertable.redis_catalog import LeafPayloadNotStorable, RedisCatalog
from supertable.mirroring.mirror_formats import FormatMirror, MirrorFormats
from supertable.mirroring.mirror_schema import ONLY_NULL
from supertable.audit import emit as _audit_emit, EventCategory, Actions, Severity, make_detail


class _CommitProgress:
    """Publication state belongs to this invocation, even if an error is reused."""

    def __init__(self, operation_id=None, role_name=None):
        self.outcome: CommitOutcome | None = None
        # The commit was answered, by as many replicas as are waited for: true,
        # or the error that says how many there were.  False: not known.
        self.replicated: bool | CommitNotReplicatedError = False
        self.snapshot_path: str | None = None       # what the commit is to publish
        self.operation_id = operation_id
        self.role_name = role_name.lower() if operation_id is not None else None

    def __enter__(self):
        self._files_made = FILES_MADE.set([])
        return self

    def annotate(self, error):
        if self.operation_id is None:
            error.__dict__.pop("supertable_operation_id", None)
        else:
            error.supertable_operation_id = self.operation_id
        if self.outcome is None:
            error.__dict__.pop("supertable_commit", None)
        else:
            error.supertable_commit = self.outcome

    def __exit__(self, _kind, error, _traceback):
        made = FILES_MADE.get()
        FILES_MADE.reset(self._files_made)
        if error is not None:
            self.annotate(error)
            if self.outcome is None and made:
                # The commit was never sent, so no snapshot names a file this
                # invocation stored, or began to store.
                remove_files_made(made)


#: In the snapshot: what the table had when a write last gave up maintenance.
MAINTENANCE_WAIT_KEY = "maintenance_wait"


def _maintenance_waits(snapshot, name, now) -> bool:
    """Whether a trigger that has *now* small files, or rows in the deletion
    vector (*name*), is left for a later write: one before this gave the work
    up, and the count has not grown by a tenth (and by ten) since.  A count
    below the one recorded says that the work has been done."""
    wait = snapshot.get(MAINTENANCE_WAIT_KEY)
    then = wait.get(name) if isinstance(wait, dict) else None
    return type(then) is int and then <= now < then + max(10, then // 10)


class _NoRoom(OSError):
    """The local disk has no room for the copies a maintenance step makes."""


class _Upkeep:
    """The maintenance a write does on its way: it takes fully deleted files
    out of the table, drains the deletion vector and merges small files.

    None of it is what the caller asked for.  A step that fails (a full disk,
    a file that is not there, a storage that refuses) is given up whole: the
    files it made are removed, what it noted of them is forgotten, and the
    write goes on with the table as it was before the step.  The steps after
    it are not tried.  It used to end the write, and its half-written files
    stayed: on a full local disk a three-row upsert was refused, and then
    every write to every table.
    """

    def __init__(self, storage, directory, still_to_write, noted, profiler, lp):
        self.failed = None
        self._storage, self._directory = storage, directory
        self._still_to_write = [path for path in still_to_write if path]
        self._noted, self._profiler, self._lp = noted, profiler, lp

    def _ask_for_room(self, rewrites: int) -> None:
        """Raise ``_NoRoom`` when a local disk has no room for *rewrites*
        bytes beside the statistics and the snapshot the write has yet to
        store.  An object store cannot be asked."""
        if not isinstance(self._storage, LocalStorage):
            return
        try:
            free = shutil.disk_usage(self._storage.absolute_path(self._directory)).free
            spare = sum(os.path.getsize(self._storage.absolute_path(path)) for path in self._still_to_write)
        except (OSError, ValueError):
            return
        needed = int(rewrites) + 2 * spare + (1 << 20)
        if free < needed:
            raise _NoRoom(f"{needed:,} bytes are needed on the disk and {free:,} are free")

    def run(self, step, call, *args, rewrites=0, **kwargs):
        """What *call* returns; ``None`` when it failed, or a step before it
        did.  *rewrites*: the stored size of the files it copies."""
        if self.failed is not None:
            return None
        made = FILES_MADE.get()
        before = len(made) if made is not None else 0
        try:
            self._ask_for_room(rewrites)
            result = call(*args, **kwargs)
            self._ask_for_room(0)
            return result
        except _MAINTENANCE_FAILURES as e:
            self.failed = step
            taken_back = made[before:] if made is not None else []
            if taken_back:
                del made[before:]
                remove_files_made(taken_back)
            for known in self._noted:
                for path in taken_back:
                    known.pop(path, None)
            self._profiler.add("maintenance_failed", 1)
            logger.warning(self._lp(
                f"maintenance given up ({step}): {type(e).__name__}: {redact_text(str(e))[:300]}. The write goes on without it, "
                f"and the next try waits until the table has grown. compact() does the same work and reports the error."
            ))
            return None


def _safe_json(obj):
    """Serialize redacted diagnostic JSON without a raw-value fallback."""
    try:
        return json.dumps(redact_data(obj), ensure_ascii=False, separators=(",", ":"))
    except Exception:
        return "{}"


def _operation_value_type(dtype):
    """Use logical dictionary values in the receipt fingerprint."""
    if dtype == polars.Categorical or isinstance(dtype, polars.Enum):
        return polars.String
    if isinstance(dtype, polars.Struct):
        return polars.Struct([polars.Field(field.name, _operation_value_type(field.dtype)) for field in dtype.fields])
    if isinstance(dtype, polars.List):
        return polars.List(_operation_value_type(dtype.inner))
    if isinstance(dtype, polars.Array):
        return polars.Array(_operation_value_type(dtype.inner), dtype.size)
    return dtype


def _operation_fingerprint(kind, options, frame=None):
    """Hash the validated operation before adding generated IDs or timestamps."""
    schema = frame.schema if frame is not None else {}
    types = [(name, str(dtype)) for name, dtype in schema.items()]
    header = json.dumps(["supertable-operation-v1", kind, options, types], ensure_ascii=False,
                        sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")
    digest = hashlib.sha256()
    digest.update(len(header).to_bytes(8, "big"))
    digest.update(header)
    if frame is not None and frame.width:
        # Materialize a fixed batch layout, including for sliced input and
        # equivalent Arrow tables supplied as different record batches.
        logical = {}
        for name, dtype in schema.items():
            target = _operation_value_type(dtype)
            if target != dtype:
                logical[name] = target
        if logical:
            frame = frame.with_columns(polars.selectors.by_name(name).cast(dtype) for name, dtype in logical.items())
        table = frame_as_arrow(frame.rechunk())

        class DigestStream(io.RawIOBase):
            def writable(self):
                return True

            def write(self, data):
                digest.update(data)
                return len(data)

        with DigestStream() as stream, pa.ipc.new_stream(stream, table.schema) as writer:
            for batch in table.to_batches(max_chunksize=65536):
                positions = pa.array(range(batch.num_rows), type=pa.int64())
                writer.write_batch(batch.take(positions))
    return digest.hexdigest()


def _operation_lineage(lineage):
    return json.dumps(json.loads(_safe_json(lineage or {})), sort_keys=True, ensure_ascii=False)


def _validate_table_name(simple_name, super_name):
    if len(simple_name) == 0 or len(simple_name) > 128:
        raise ValueError("SimpleTable name can't be empty or longer than 128")
    if simple_name == super_name:
        raise ValueError("SimpleTable name can't match with SuperTable name")
    if not re.match(r"^[A-Za-z_][A-Za-z0-9_]*$", simple_name):
        raise ValueError(
            f"Invalid table name: '{simple_name}'. "
            "Table names must start with a letter/underscore and contain only alphanumeric/underscore characters."
        )


def _holds_a_decimal_of_256_bits(arrow_type) -> bool:
    """Whether *arrow_type* holds an Arrow decimal256."""
    return any(pa.types.is_decimal256(kind) for kind in iter_arrow_types(arrow_type))


def _arrow_input(data):
    """Give table-like Arrow inputs the same schema and value checks."""
    if isinstance(data, (pa.Table, pa.RecordBatch, pa.Array, pa.ChunkedArray)):
        return data
    if isinstance(data, pa.RecordBatchReader):
        return data.read_all()
    if callable(getattr(data, "__arrow_c_array__", None)):
        return pa.record_batch(data)
    if callable(getattr(data, "__arrow_c_stream__", None)):
        return pa.RecordBatchReader.from_stream(data).read_all()
    if isinstance(data, Iterable) and not isinstance(data, (str, bytes, dict)):
        items = list(data)
        if items and all(isinstance(item, (pa.Table, pa.RecordBatch)) for item in items):
            schema = items[0].schema
            if any(not schema.equals(item.schema) for item in items[1:]):
                raise ValueError("Arrow tables and record batches in one write must share one schema.")
            batches = chain.from_iterable(
                item.to_batches() if isinstance(item, pa.Table) else (item,) for item in items
            )
            return pa.Table.from_batches(batches, schema=schema)
        return items
    return data


def _storage_type(arrow_type):
    """*arrow_type* with every extension type in it as its storage type."""
    types = pa.types
    if isinstance(arrow_type, pa.BaseExtensionType):
        return _storage_type(arrow_type.storage_type)
    if types.is_dictionary(arrow_type):
        value = _storage_type(arrow_type.value_type)
        if isinstance(arrow_type.value_type, pa.BaseExtensionType):
            if types.is_string(value) or types.is_large_string(value):
                return value
            if getattr(types, "is_string_view", lambda _: False)(value):
                return pa.large_string()
            if getattr(types, "is_binary_view", lambda _: False)(value):
                return pa.large_binary()
        return pa.dictionary(arrow_type.index_type, value, ordered=arrow_type.ordered)
    if types.is_map(arrow_type):
        key, item = arrow_type.key_field, arrow_type.item_field
        return pa.map_(key.with_type(_storage_type(key.type)), item.with_type(_storage_type(item.type)),
                       keys_sorted=arrow_type.keys_sorted)
    if types.is_struct(arrow_type):
        fields = [arrow_type.field(at) for at in range(arrow_type.num_fields)]
        return pa.struct([field.with_type(_storage_type(field.type)) for field in fields])
    if types.is_fixed_size_list(arrow_type) or types.is_large_list(arrow_type) or types.is_list(arrow_type):
        value = arrow_type.value_field
        return _list_of(arrow_type)(value.with_type(_storage_type(value.type)))
    if arrow_type.num_fields:
        # In particular, casting a list view containing an extension map
        # can terminate the process inside Arrow's child validation.
        raise ValueError(f"Unsupported Arrow container {arrow_type} around an extension type. "
                         "Convert the column to an ordinary list or struct before writing.")
    return arrow_type


def _holds_an_extension(arrow_type):
    """Whether an Arrow extension type is in *arrow_type* (a flat type is asked one question)."""
    if isinstance(arrow_type, pa.BaseExtensionType):
        return True
    if not arrow_type.num_fields and not pa.types.is_dictionary(arrow_type):
        return False
    if pa.types.is_dictionary(arrow_type):
        return _holds_an_extension(arrow_type.value_type)
    return any(_holds_an_extension(arrow_type.field(i).type) for i in range(arrow_type.num_fields))


def _storage_array(array, target):
    """Preserve all buffers of extension storage, including view data.

    Arrow casts through an extension can silently lose the external
    buffers of string_view and binary_view. Strip each wrapper at its
    own level and rebuild only containers whose children changed.
    """
    while isinstance(array, pa.ExtensionArray):
        array = array.storage
    if array.type == target:
        return array
    if pa.types.is_dictionary(array.type):
        if pa.types.is_dictionary(target):
            values = _storage_array(array.dictionary, target.value_type)
            return pa.DictionaryArray.from_arrays(array.indices, values, ordered=target.ordered)
        # Preserve text, rather than introducing a categorical column.
        # take has no view kernel, so convert the bare values first.
        values = array.dictionary
        while isinstance(values, pa.ExtensionArray):
            values = values.storage
        return pc.take(values if values.type == target else values.cast(target), array.indices)
    if pa.types.is_struct(target):
        # A sliced struct's fields already include its offset.
        return pa.StructArray.from_arrays(
            [_storage_array(array.field(i), field.type) for i, field in enumerate(target)],
            fields=list(target), mask=array.is_null() if array.null_count else None)
    if pa.types.is_fixed_size_list(target) and target.list_size > 0:
        # A slice has its own validity mask but still exposes the full
        # child. Rebase the child and mask to the same set of parent rows.
        size = target.list_size
        values = array.values.slice(array.offset * size, len(array) * size)
        return pa.FixedSizeListArray.from_arrays(
            _storage_array(values, target.value_type), type=target,
            mask=array.is_null() if array.null_count else None)
    if pa.types.is_map(target) or _list_of(target) is not None:
        # List and map values are unsliced. Keep offsets and validity.
        child = _storage_array(array.values, target.field(0).type)
        return pa.Array.from_buffers(target, len(array), array.buffers()[:target.num_buffers],
                                     children=[child], null_count=array.null_count, offset=array.offset)
    raise ValueError(f"Cannot preserve Arrow type {array.type} as {target}.")


def _storage_column(column):
    if not _holds_an_extension(column.type):
        return column
    target = _storage_type(column.type)
    return pa.chunked_array([_storage_array(chunk, target) for chunk in column.chunks], type=target)


def _extensions_as_storage(data):
    """An Arrow table or record batch with every column of an extension type
    (``pa.opaque``, ``arrow.uuid``, a registered ``pa.ExtensionType``), and
    every such type inside a list, a struct, a map or a dictionary, as its
    storage type.

    An extension type is a name over a storage type, and polars loads the
    storage.  The checks made of an Arrow table before polars has it look at
    types: under the name they saw no seconds, no time of day and no map, so
    ``timestamp[s]`` 2^63-1 was stored as -1 s, a time of day past 24:00 as
    NULL and a NULL map as an empty one, where the same column without the
    name is refused or kept.  pyarrow gives the storage of what it is handed
    (the values are not copied), and everything after sees the column polars
    was going to load.  A table without an extension type is asked nothing
    but its types.
    """
    schema = data.schema
    if not any(map(_holds_an_extension, schema.types)):
        return data
    table = data if isinstance(data, pa.Table) else pa.Table.from_batches([data])
    try:
        columns = [_storage_column(column) for column in table.columns]
        fields = [field.with_type(column.type) for field, column in zip(schema, columns)]
        return pa.Table.from_arrays(columns, schema=pa.schema(fields, metadata=schema.metadata))
    except pa.ArrowException as refused:
        raise ValueError(
            f"The frame holds an Arrow extension type that cannot be taken as its storage type "
            f"({str(refused)[:200]}). Cast the column to its storage type before writing it."
        ) from None


_POLARS_EXTENSION = getattr(polars, "BaseExtension", None)


def _polars_storage(expr, dtype):
    """*expr* with every polars extension type of *dtype* as its storage
    type, or ``None`` when *dtype* has none."""
    if isinstance(dtype, _POLARS_EXTENSION):
        storage = expr.ext.storage()
        inner = _polars_storage(storage, dtype.ext_storage())
        return storage if inner is None else inner
    if isinstance(dtype, (polars.List, polars.Array)):
        inner = _polars_storage(polars.element(), dtype.inner)
        if inner is None:
            return None
        if isinstance(dtype, polars.List):
            return expr.list.eval(inner)
        # By a list: ``arr.eval`` cannot give a Date of an extension type (polars 1.40.1 panics).
        return expr.arr.to_list().list.eval(inner).list.to_array(dtype.size)
    if isinstance(dtype, polars.Struct):
        fields = [(field.name, _polars_storage(polars.field(field.name), field.dtype)) for field in dtype.fields]
        fields = [inner.alias(name) for name, inner in fields if inner is not None]
        return expr.struct.with_fields(fields) if fields else None
    return None


def _polars_extensions_as_storage(frame, schema):
    """*frame* with every polars extension type in it (``polars.Extension``:
    what ``ext.to`` makes, and what polars loads an Arrow extension type as
    when it is registered or told to) as its storage type.

    The writer's checks of a frame look at its types, and saw none under an
    extension: a date the engine reads as infinity, a time of day finer than
    a microsecond and a 128-bit whole number were stored unchecked.  The
    files held the storage type already; now the frame does.  A frame
    without an extension type is asked nothing but its types (*schema*).
    """
    if _POLARS_EXTENSION is None:
        return frame
    for name, dtype in schema.items():
        if not isinstance(dtype, (_POLARS_EXTENSION, polars.List, polars.Array, polars.Struct)):
            continue                                   # a flat type is asked one question
        if not any(isinstance(kind, _POLARS_EXTENSION) for kind in iter_polars_types(dtype)):
            continue
        try:
            storage = frame.get_column(name).to_frame().select(_polars_storage(polars.nth(0), dtype)).to_series()
        except BaseException as e:
            # What polars cannot give as its storage is handed on as it is.
            if type(e).__name__ != "PanicException" and not isinstance(e, polars.exceptions.PolarsError):
                raise
            continue
        frame = frame.with_columns(storage.alias(name))
    return frame


_INT64_EDGE = 2 ** 63 - 1
_MILLISECOND_LIMIT = _INT64_EDGE // 1_000
_CLOCK_UNITS = {"s": 1, "ms": 1_000, "us": 1_000_000, "ns": 1_000_000_000}


def _refuse_struct_collision(name, fields, *, delete_only=False) -> None:
    for group in columns_read_as_one(fields):
        if delete_only and len(set(group)) == len(group):
            continue
        raise ValueError(
            f"Column {name!r} contains conflicting Struct fields {', '.join(map(repr, group))}. "
            "Rename the fields so each has a distinct name."
        )


_VERSION_ORDERS = "version_orders"


def _saved_text_order(dtype):
    dtype = str(dtype)
    enum_prefix = "Enum(categories="
    if dtype.startswith(enum_prefix) and dtype.endswith(")"):
        return ast.literal_eval(dtype[len(enum_prefix):-1])
    if dtype.casefold().startswith(("categorical", "string", "utf8", "varchar")):
        return "lexical"
    return None


def _is_part_of_the_order(some, others) -> bool:
    """Whether every category of *some* is in *others*, in the same order."""
    held = set(some)
    return [category for category in others if category in held] == some


def _no_file_holds(snapshot, column) -> bool:
    """Whether it is known that no data file of the table has *column*.

    The statistics are only asked for a column the schema does not rule out,
    and then have to describe every file."""
    files = {r["file"] for r in (snapshot.get("resources") or ()) if isinstance(r, dict) and r.get("file")}
    if not files:
        return True
    name = fold_column_name(column)
    listed = name in {fold_column_name(str(n)) for n in _columns_recorded(snapshot.get("schema"))}
    if schema_covers_the_files(snapshot) and (not listed or schema_is_of_the_files(snapshot)):
        return not listed
    statistics = load_stats(snapshot.get("stats_file"), allow_cache=True) if snapshot.get("stats_file") else None
    shown = columns_shown_by_statistics(statistics)
    return shown is not None and files <= files_described(statistics) and not shown.holds(column)


def _version_order(snapshot, frame, column, delete_only=False):
    """Keep the order first established for each textual column in the snapshot.

    It is the order of the versions the table holds.  Where no file has the
    column any more there is none to keep to, and a write that declares
    another one (an Enum) sets it.  Plain text declares none: it is compared
    in the order that is recorded.
    """
    orders = snapshot.get(_VERSION_ORDERS) or {}
    changes = {}
    order = saved = None
    active_key = fold_column_name(column) if column is not None else None
    # Older snapshots have a schema but no version_orders. Capture its
    # declarations before an append or compaction can replace the schema.
    for name, dtype in _columns_recorded(snapshot.get("schema")).items():
        key = fold_column_name(name)
        if key in orders or key in changes:
            continue
        try:
            declaration = _saved_text_order(dtype)
        except (ValueError, SyntaxError):
            if key == active_key:
                raise VersionNotComparable(
                    f"newer_than: the saved Enum declaration for {column!r} cannot be read"
                ) from None
            continue
        if declaration is not None:
            changes[key] = declaration

    incoming_schema = frame.schema if frame is not None else {}
    for name, incoming in incoming_schema.items():
        if delete_only and name != column:
            continue
        if not _is_text_version(incoming):
            continue
        key = fold_column_name(name)
        categories = incoming.categories.to_list() if isinstance(incoming, polars.Enum) else None
        declaration = orders.get(key, changes.get(key, categories if categories is not None else "lexical"))
        if categories is not None and declaration != categories and not delete_only and not (
            isinstance(declaration, list)
            and (_is_part_of_the_order(declaration, categories) or _is_part_of_the_order(categories, declaration))
        ) and _no_file_holds(snapshot, name):
            declaration = categories
        if isinstance(declaration, list) and categories is not None and declaration != categories:
            old = set(declaration)
            new = set(categories)
            if old <= new and [item for item in categories if item in old] == declaration:
                if name == column:
                    saved = declaration
                declaration = categories
            elif name == column and not delete_only and (
                not new <= old or [item for item in declaration if item in new] != categories
            ):
                raise VersionNotComparable(
                    f"newer_than: column {column!r} uses an incompatible Enum category order. "
                    "Include the existing categories in their saved order when adding categories."
                )
        if key not in orders or declaration != orders[key]:
            changes[key] = declaration
        if name == column:
            order = _checked_version_order(frame, column, incoming, declaration, delete_only)
    return order, {**orders, **changes} if changes else None, saved


def _checked_version_order(frame, column, incoming, declaration, delete_only=False):
    if declaration == "lexical":
        return polars.String
    if isinstance(declaration, list) and all(isinstance(item, str) for item in declaration):
        order = polars.Enum(declaration)
        if incoming != order and not delete_only:
            values = frame.get_column(column)
            ranked = values.cast(polars.String).cast(order, strict=False)
            if ranked.null_count() != values.null_count():
                raise VersionNotComparable(
                    f"newer_than: an incoming version in column {column!r} is outside the table's Enum category list. "
                    "Declare the new category in an Enum that preserves the saved order."
                )
        return order
    raise VersionNotComparable(f"newer_than: the saved ordering for column {column!r} cannot be read")


def _timelike_before_polars(dtype):
    return pa.types.is_time(dtype) or (
        (pa.types.is_timestamp(dtype) or pa.types.is_duration(dtype)) and dtype.unit == "s"
    )


def _arrow_integer_bounds(value):
    integers = value.view(pa.int32() if value.type.bit_width == 32 else pa.int64())
    if len(integers) and not integers.null_count:
        # Arrow can expose the physical values without copying the buffer.
        values = integers.to_numpy(zero_copy_only=True)
        return int(values.min()), int(values.max()), integers
    bounds = pc.min_max(integers).as_py()
    return bounds["min"], bounds["max"], integers


def _check_arrow_times(column, name) -> None:
    for value in iter_arrow_arrays(column):
        kind = value.type
        if not _timelike_before_polars(kind):
            continue
        low, high, _integers = _arrow_integer_bounds(value)
        if low is None:
            continue
        if pa.types.is_time(kind):
            if low < 0 or high >= 86_400 * _CLOCK_UNITS[kind.unit]:
                raise ValueError(
                    f"Column {name!r} holds a time of day outside the range 00:00:00 to 24:00:00 "
                    "(exclusive). Supply a time inside the day or use a duration."
                )
        elif low < -_MILLISECOND_LIMIT or high > _MILLISECOND_LIMIT:
            raise ValueError(
                f"Column {name!r} holds a value in seconds that does not fit in milliseconds. "
                f"Use NULL or a value between {-_MILLISECOND_LIMIT} and {_MILLISECOND_LIMIT} seconds."
            )


def _as_a_frame(data, uses_value=None, *, delete_only=False):
    """Convert writer input without losing names, map validity, or temporal values.

    Check the values in columns that the operation stores or compares.
    """
    try:
        if isinstance(data, polars.DataFrame):
            schema = data.schema
            stored = _polars_extensions_as_storage(data, schema)
            if stored is not data:
                data, schema = stored, stored.schema
            for name, dtype in schema.items():
                if uses_value is not None and not uses_value(name):
                    continue
                if any(kind == polars.Object for kind in iter_polars_types(dtype)):
                    raise ValueError(
                        f"Column {name!r} holds Python objects. Convert it to a supported scalar "
                        "type such as text or bytes before writing."
                    )
            frame = data
        else:
            data = _arrow_input(data)
            if isinstance(data, (pa.Table, pa.RecordBatch)):
                data = _extensions_as_storage(data)
                for position, field in enumerate(data.schema):
                    if field.name == "":
                        raise ValueError(
                            "A column has no name. Every column of a table is read by its name; give it one."
                        )
                    check_values = False
                    for kind in iter_arrow_types(field.type):
                        if pa.types.is_decimal256(kind):
                            raise ValueError(
                                f"Column '{field.name}' is a DECIMAL of more than 38 digits ({field.type}). "
                                "Cast it to a decimal128 column or to text."
                            )
                        if pa.types.is_struct(kind):
                            _refuse_struct_collision(
                                field.name, (nested.name for nested in kind), delete_only=delete_only
                            )
                        check_values |= _timelike_before_polars(kind)
                    if check_values and (uses_value is None or uses_value(field.name)):
                        _check_arrow_times(data.column(position), field.name)
            try:
                converted = _maps_as_lists(data)
            except pa.ArrowNotImplementedError:
                for field in data.schema:
                    for kind in iter_arrow_types(field.type):
                        if (getattr(pa.types, "is_list_view", lambda _: False)(kind)
                                or getattr(pa.types, "is_large_list_view", lambda _: False)(kind)) and _holds_a_map(kind):
                            raise ValueError(
                                f"Arrow column {field.name!r} contains a list view of maps. "
                                "Convert the view to an ordinary list before writing to preserve NULL maps."
                            ) from None
                raise
            frame = polars.from_arrow(converted)
    except BaseException as e:
        if type(e).__name__ != "PanicException" and not isinstance(e, polars.exceptions.ComputeError):
            raise
        raise ValueError(
            f"The frame holds a column that cannot be taken ({str(e)[:200]}). "
            "Cast it to a type a table holds before writing it."
        ) from None
    if not isinstance(frame, polars.DataFrame):
        raise ValueError("A write requires named columns. Pass a DataFrame or an Arrow table.")
    if "" in frame.columns:
        raise ValueError(
            "A column has no name. Every column of a table is read by its name; give it one.")
    return frame


def _refuse_instants_no_read_returns(dataframe: DataFrame) -> None:
    """Check that storing a finite timestamp or date preserves its value."""
    for name, dtype in dataframe.schema.items():
        if name in (ROWID_COL, TIMESTAMP_COL):
            continue
        if not any(kind == polars.Date or isinstance(kind, polars.Datetime) for kind in iter_polars_types(dtype)):
            continue
        for value in chain.from_iterable(map(iter_arrow_arrays, polars_arrow_chunks(dataframe.get_column(name)))):
            kind = value.type
            timestamp = pa.types.is_timestamp(kind)
            if not (timestamp or pa.types.is_date32(kind)):
                continue
            low, high, integers = _arrow_integer_bounds(value)
            if low is None:
                continue
            edge = _INT64_EDGE if timestamp else 2 ** 31 - 1
            negative_infinity = low == -edge or (low < -edge and pc.any(pc.equal(integers, -edge)).as_py())
            if high == edge or negative_infinity:
                raise ValueError(
                    f"Column {name!r} holds a timestamp or date value the engine reads as infinity. "
                    "Use NULL or a representable finite value."
                )
            if not timestamp:
                continue
            if kind.unit == "ms" and (low < -_MILLISECOND_LIMIT or high > _MILLISECOND_LIMIT):
                raise ValueError(
                    f"Column {name!r} holds a timestamp outside the engine's microsecond range. "
                    "Use NULL or a timestamp in range."
                )
            if kind.unit == "ns" and kind.tz:
                try:
                    value.cast(pa.timestamp("us", tz=kind.tz))
                except pa.ArrowInvalid:
                    raise ValueError(
                        f"Column {name!r} holds a zoned timestamp finer than a microsecond. "
                        "Round or truncate it explicitly, or use a timezone-free nanosecond column."
                    ) from None


#: The whole numbers of 128 bits polars has, where it has them.
_WHOLE_NUMBERS_OF_128_BITS = tuple(
    kind for kind in (getattr(polars, "Int128", None), getattr(polars, "UInt128", None))
    if kind is not None)


def _held_as_a_decimal(dtype):
    """*dtype* with every 128-bit whole number in it as ``Decimal(38, 0)``;
    *dtype* itself when it has none."""
    if any(dtype == kind for kind in _WHOLE_NUMBERS_OF_128_BITS):
        return polars.Decimal(38, 0)
    if isinstance(dtype, polars.List):
        inner = _held_as_a_decimal(dtype.inner)
        return dtype if inner is dtype.inner else polars.List(inner)
    if isinstance(dtype, polars.Array):
        inner = _held_as_a_decimal(dtype.inner)
        return dtype if inner is dtype.inner else polars.Array(inner, dtype.size)
    if isinstance(dtype, polars.Struct):
        fields = [(field, _held_as_a_decimal(field.dtype)) for field in dtype.fields]
        if all(held is field.dtype for field, held in fields):
            return dtype
        return polars.Struct([polars.Field(field.name, held) for field, held in fields])
    return dtype


def _wide_whole_numbers_as_decimals(dataframe):
    """*dataframe* with its 128-bit whole numbers (``Int128``, ``UInt128``,
    alone or inside a list, an array or a struct) as ``Decimal(38, 0)``.

    polars writes such a column as sixteen bytes with nothing that says they
    are a number, and the engine reads what the file says: the write
    succeeded, ``SELECT x`` returned ``b'\\x05\\x00...'`` for 5, and
    ``WHERE x = 5`` and ``sum(x)`` were errors.  No file of the kind has
    statistics either (Arrow refuses its footer).  ``DECIMAL(38, 0)`` is the
    widest whole number the engine reads from a file, and what a result
    holds a number past 64 bits as; it is what the column is stored as.

    A value of more than 38 digits (from 10^38: such a column can hold up to
    39) has no place in it, and the frame is refused with ``ValueError``
    before anything is reserved or written.

    A frame without such a column is asked nothing but its types.
    """
    wide = {}
    for name, dtype in dataframe.schema.items():
        held = _held_as_a_decimal(dtype)
        if held is not dtype:
            wide[name] = held
    for name, held in wide.items():
        column = dataframe.get_column(name)
        try:
            converted = column.cast(held)
        except polars.exceptions.InvalidOperationError:
            # A value that does not fit; or polars refusing the cast for
            # another reason (an array of two dimensions with a NULL row is
            # one).  The cast that makes a NULL of what does not fit tells
            # them apart: it has made one exactly when a value did not fit.
            try:
                converted = column.cast(held, strict=False)
            except polars.exceptions.PolarsError as refused:
                raise ValueError(
                    f"Column '{name}' holds 128-bit whole numbers that cannot be stored as "
                    f"DECIMAL(38, 0), the widest whole number the engine reads: {refused}"
                ) from None
            if _nulls_under(converted) != _nulls_under(column):
                raise ValueError(
                    f"Column '{name}' holds a whole number of more than 38 digits. A 128-bit whole "
                    "number is stored as DECIMAL(38, 0), the widest whole number the engine reads, "
                    "and that holds 38 digits. Store the column as text, or as Float64 where a "
                    "rounded number will do."
                ) from None
        dataframe = dataframe.with_columns(converted)
    return dataframe


def _refuse_beside_raw_128_bit_numbers(snapshot: dict, columns) -> None:
    """Raise ``ValueError`` when the table's files hold one of *columns* as
    the sixteen raw bytes a 128-bit whole number used to be written as.

    Such a table was written before the writer stored these numbers as
    ``DECIMAL(38, 0)``.  The engine reads its files' column as bytes, and
    cannot read bytes and decimals as one column: a file of each kind in one
    table makes every read of the column an error, and a keyed write on it
    is refused by the join.  The table is left as it is instead.

    Told by the type the snapshot's schema records for the column, which is
    the type of its files for as long as no write of another type was taken.
    """
    try:
        recorded = {fold_column_name(str(name)): str(kind)
                    for name, kind in dict(snapshot.get("schema") or {}).items()}
    except (TypeError, ValueError, AttributeError):
        return
    for name in columns:
        was = recorded.get(fold_column_name(str(name)), "")
        if "Int128" in was:
            raise ValueError(
                f"Column '{name}' is held by this table's files as raw 128-bit whole numbers "
                f"({was}), written before such numbers were stored as DECIMAL(38, 0). The engine "
                "reads those files' column as bytes and cannot read the two as one column. Write "
                "the values to a column of another name, or write the table anew."
            )


def _columns_no_file_has(snapshot: dict, columns, statistics) -> list:
    """The ones of *columns* the table does not have: the snapshot's schema
    does not list them and no file of the table holds them.  None of a table
    without files.

    The schema of a snapshot written before the writer recorded every column
    (3.5.8: the columns of the last write) does not say what the other files
    hold.  Such a table is asked further: its statistics, and the footers of
    the files they do not describe.  A column is only said to be missing when
    every file was asked.  An ordinary write asks the schema and nothing else.
    """
    resources = [r for r in (snapshot.get("resources") or ()) if isinstance(r, dict) and r.get("file")]
    recorded = _columns_recorded(snapshot.get("schema"))
    missing = [name for name in columns if name not in recorded and name not in (ROWID_COL, TIMESTAMP_COL)]
    if not resources or not missing:
        return []
    listed = {fold_column_name(str(name)) for name in recorded}
    missing = [name for name in missing if fold_column_name(name) not in listed]
    if not missing or schema_covers_the_files(snapshot):
        return missing
    shown = columns_shown_by_statistics(statistics)
    # A name with a dot in older statistics (``s.a``) is a column or a field
    # inside one: which of the two is for the footers to say.
    unclear = False
    if shown is not None:
        missing = [name for name in missing if fold_column_name(name) not in shown.columns]
        unclear = any(shown.holds(name) for name in missing)
    described = files_described(statistics)
    for resource in resources:
        if not missing:
            break
        if resource["file"] in described and not unclear:
            continue
        held = columns_of_a_file(resource["file"])
        if held is None:
            return []                    # not known: the matching reads the file, and says what is wrong
        held = {fold_column_name(str(name)) for name in held}
        missing = [name for name in missing if fold_column_name(name) not in held]
    return missing


def _refuse_keys_the_table_lacks(frame, keys, newer_than, delete_only, snapshot, statistics, table) -> tuple:
    """Raise ``ValueError`` for a keyed write that would take rows by a column
    the table does not have.

    A key column a file lacks is NULL in every row of the file, as it is to
    a read.  Of a column that no file has that is no answer but a mistake (a
    misspelt name, a column renamed at the source): one NULL in it named
    every row of the table, and a delete or a one-row upsert emptied it.  A
    SELECT of the column is refused, and so is

    * a delete whose key or ``newer_than`` column the table does not have
      (without that version column every delete is newer than every row);
    * an upsert with a NULL key when the table has none of its key columns.

    An upsert that adds one key column to others the table has is the first
    write after a change of the key, and goes on: its rows that are NULL in
    the new column replace the rows the other columns name, one each (see
    ``_one_key_takes_several_rows``).

    Returns ``(match_nothing, added)``: whether the write has to go on as if
    no row matched (``SUPERTABLE_REFUSE_UNKNOWN_KEY_COLUMNS`` is off), and
    the key columns such an upsert adds, when a row is NULL in all of them.
    A delete that only lacks its version column then goes on as it always
    did: the rows its keys name have no version, and are deleted.
    """
    asked = list(keys) + ([newer_than] if delete_only and newer_than and newer_than not in keys else [])
    absent = _columns_no_file_has(snapshot, asked, statistics) if frame.height else []
    if not absent:
        return False, []
    names = ", ".join(repr(name) for name in absent)
    if delete_only:
        problem = f"A delete from table '{table}' names column(s) {names}, which the table does not have."
    else:
        if not frame.select(polars.all_horizontal(
                [polars.selectors.by_name(name).is_null() for name in absent]).any()).item():
            return False, []             # no stored row can match, and none is taken
        if len(absent) < len(keys):
            return False, absent
        problem = (f"An upsert into table '{table}' is keyed on column(s) {names}, which the table does not have, "
                   "and holds a row that is NULL in all of them: it would replace every row of the table.")
    if settings.SUPERTABLE_REFUSE_UNKNOWN_KEY_COLUMNS:
        raise ValueError(
            problem + " Check the spelling, or leave the column out. (SUPERTABLE_REFUSE_UNKNOWN_KEY_COLUMNS=false "
            "lets the write through: a key column the table does not have then matches no row, and a newer_than "
            "column it does not have keeps no row from a delete.)")
    if delete_only and not set(absent) & set(keys):
        logger.warning(problem + " The rows its keys name are deleted (SUPERTABLE_REFUSE_UNKNOWN_KEY_COLUMNS is off).")
        return False, []
    logger.warning(problem + " No row is matched (SUPERTABLE_REFUSE_UNKNOWN_KEY_COLUMNS is off).")
    return True, []


def _one_key_takes_several_rows(pairs, frame, keys, added, table) -> bool:
    """For an upsert that is NULL in the key columns *added*, which the table
    does not have: whether two of the rows it would replace (*pairs*) have
    the same values in the other key columns.

    One incoming row would then stand for all of them.  That is what a
    misspelt column beside a coarse one does (every row of a region for one
    row of it), and not what the first write under a longer key does to a
    table that was kept by the shorter one.  Raises ``ValueError``, or
    returns ``True`` where that is switched off: nothing is matched then.
    """
    known = [name for name in keys if name not in added]
    rows = []
    for (file,), named in pairs.group_by(TOMBSTONE_FILE_COL):
        stored = _columns_bound_by_name(
            _read_parquet_safe(file, columns=[*known, ROWID_COL], must_exist=True), [*known, ROWID_COL], file)
        stored = stored.join(named.select(ROWID_COL), on=ROWID_COL, how="semi")
        rows.append(stored.select([
            (polars.selectors.by_name(name) if name in stored.columns else polars.lit(None)).cast(
                frame.schema[name], strict=False).alias(f"k{at}")
            for at, name in enumerate(known)]))
    if not rows or not polars.concat(rows).is_duplicated().any():
        return False
    names = ", ".join(repr(name) for name in added)
    problem = (f"An upsert into table '{table}' is keyed on column(s) {names}, which the table does not have. A row "
               f"that is NULL there would replace several rows that agree in {known}.")
    if settings.SUPERTABLE_REFUSE_UNKNOWN_KEY_COLUMNS:
        raise ValueError(
            problem + " Check the spelling, or give the column a value. (SUPERTABLE_REFUSE_UNKNOWN_KEY_COLUMNS=false "
            "lets the write through as one that matches no row.)")
    logger.warning(problem + " No row is matched (SUPERTABLE_REFUSE_UNKNOWN_KEY_COLUMNS is off).")
    return True


def _footer_alone(storage, file: str):
    """The footer of the data file *file*, read without the rest of it;
    ``None`` when it cannot be."""
    try:
        return storage.read_parquet_metadata(file)
    except Exception as error:  # noqa: BLE001 - the caller takes it as not known
        logger.warning(f"[write] the footer of {file} could not be read: {error}")
        return None


def _resolved_or_refused(table_name: str, *, overwrite_columns, **options):
    """``resolve_overwrite_writes``, with a key column whose type is not
    compared with the table's refused in words that name it."""
    try:
        return resolve_overwrite_writes(overwrite_columns=overwrite_columns, **options)
    except KeyOfAnotherType as refused:
        raise ValueError(
            f"Column {overwrite_columns[refused.position]!r} of table {table_name!r} cannot be matched as a key. "
            f"The frame holds it as {_named(_kind_of(refused.own))}, the table's files as "
            f"{_named(_kind_of(refused.held))}, and the two are not compared. Nothing was written. "
            "Convert the column to the table's type."
        ) from refused


def _refuse_types_left_beside(conflicts, snapshot: dict, new_pairs, dead) -> None:
    """Raise ``ValueError`` for the first of *conflicts* (``column_types``)
    whose files keep a row after this write: neither one of *new_pairs*, the
    rows it takes out, nor one of *dead*, the deletion vector before it."""
    gone: dict = {}
    for pairs in (new_pairs, dead):
        if pairs is not None and pairs.height and TOMBSTONE_FILE_COL in pairs.columns:
            for file, rows in pairs.group_by(TOMBSTONE_FILE_COL).len().rows():
                gone[file] = gone.get(file, 0) + rows
    rows_of = {resource.get("file"): int(resource.get("rows") or 0)
               for resource in snapshot.get("resources") or () if isinstance(resource, dict)}
    for conflict in conflicts:
        if not conflict.files or any(gone.get(file, 0) < rows_of.get(file, 1) for file in conflict.files):
            raise ValueError(conflict.message)


def _nulls_under(series) -> int:
    """How many NULLs *series* has among the values under its lists, arrays
    and structs (a list that is NULL or empty counts as one)."""
    dtype = series.dtype
    if isinstance(dtype, polars.List):
        return _nulls_under(series.explode())
    if isinstance(dtype, polars.Array):
        return _nulls_under(series.arr.explode())
    if isinstance(dtype, polars.Struct):
        return sum(_nulls_under(field) for field in series.struct.unnest().get_columns())
    return series.null_count()


def _holds_a_time_in_nanoseconds(arrow_type) -> bool:
    """Whether *arrow_type* is a time of day in nanoseconds or has one inside it."""
    if pa.types.is_time64(arrow_type):
        return arrow_type.unit == "ns"
    if pa.types.is_struct(arrow_type):
        return any(_holds_a_time_in_nanoseconds(arrow_type.field(at).type)
                   for at in range(arrow_type.num_fields))
    return _list_of(arrow_type) is not None and _holds_a_time_in_nanoseconds(arrow_type.value_type)


def _times_in_microseconds(arrow_type):
    """*arrow_type* with every time of day in it in microseconds."""
    if pa.types.is_time64(arrow_type):
        return pa.time64("us")
    if pa.types.is_struct(arrow_type):
        fields = [arrow_type.field(at) for at in range(arrow_type.num_fields)]
        return pa.struct([pa.field(field.name, _times_in_microseconds(field.type), field.nullable)
                          for field in fields])
    make = _list_of(arrow_type)
    if make is not None:
        return make(_times_in_microseconds(arrow_type.value_type))
    return arrow_type


def _holds_a_time(dtype) -> bool:
    """Whether the polars *dtype* is a time of day or has one inside it."""
    if dtype == polars.Time:
        return True
    if isinstance(dtype, (polars.List, polars.Array)):
        return _holds_a_time(dtype.inner)
    if isinstance(dtype, polars.Struct):
        return any(_holds_a_time(field.dtype) for field in dtype.fields)
    return False


def _refuse_times_finer_than_a_microsecond(dataframe) -> None:
    """Raise ``ValueError`` for a frame that holds a time of day off the
    microsecond.

    A polars ``Time`` counts nanoseconds and is written so; the engine's
    ``TIME`` counts microseconds, and reads the file's value cut to them.
    ``00:00:00.000000001`` was stored, read back as ``00:00:00``, and
    counted by ``WHERE t = TIME '00:00:00'`` beside the row that is
    midnight, while a keyed write on ``t`` at midnight replaced that one row
    only: the writer and a read took the same value for two keys.  (A time
    of day a Python ``datetime.time`` can hold is on the microsecond, and is
    what nearly every frame has.)

    Whether a value would be cut is asked of Arrow: its cast to microseconds
    refuses to lose one, in a list or a struct as well.  A frame without a
    time of day is asked nothing but its types.
    """
    for name, dtype in dataframe.schema.items():
        if name in (ROWID_COL, TIMESTAMP_COL):
            continue
        if not _holds_a_time(dtype):
            continue
        columns = [column for column in polars_arrow_chunks(dataframe.get_column(name), whole=True)
                   if _holds_a_time_in_nanoseconds(column.type)]
        try:
            for column in columns:
                column.cast(_times_in_microseconds(column.type))
        except pa.ArrowInvalid:
            raise ValueError(
                f"Column '{name}' holds a time of day finer than a microsecond. The engine reads "
                "a time of day to the microsecond: a read would return another value than was "
                "written, and take for one time what a keyed write takes for two. Cut or round "
                "the column to microseconds before writing it."
            ) from None


#: ``(organization, lake, table)`` whose outputs failed in this process while
#: Redis could not be told.  The storage may have the record of it, and the
#: next write that brings the outputs in looks there.
_FAILURES_REDIS_WAS_NOT_TOLD_OF: set = set()


class DataWriter:
    def __init__(self, super_name: str, organization: str):
        self.super_table = SuperTable(super_name, organization)
        self.catalog = RedisCatalog()
        self._table_config_cache: dict = {}
        #: What became of the last write's or compaction's outputs (the
        #: schema record, the mirrors).  They follow the commit: a failure of
        #: theirs is said here and not raised, unless
        #: SUPERTABLE_RAISE_ON_OUTPUT_FAILURE asks for it.
        self.last_output_status = {
            "native": "unattempted", "secondary": "not_run",
            "errors": [], "repair_path": None, "repair_recorded": False, "left_out": {},
        }

    timer = Timer()

    # ---- Table configuration (per-table limits) -----------------------------

    def configure_table(
            self,
            role_name: str,
            simple_name: str,
            max_memory_chunk_size: int | None = None,
            max_overlapping_files: int | None = None,
            max_tombstone_rows: int | None = None,
    ) -> None:
        """Set per-table limit overrides.

        This is a one-time (or infrequent) operation.  The configuration is
        persisted in Redis and cached locally so subsequent ``write()`` /
        ``compact()`` calls pick up the overrides without an extra Redis
        round-trip.

        Args:
            role_name: RBAC role performing the configuration.
            simple_name: Name of the SimpleTable to configure.
            max_memory_chunk_size: Override MAX_MEMORY_CHUNK_SIZE (bytes) for
                this table.  None leaves the existing value unchanged.
            max_overlapping_files: Override MAX_OVERLAPPING_FILES for this
                table.  None leaves the existing value unchanged.
            max_tombstone_rows: Maximum number of rows in the deletion-vector
                before physical compaction is triggered.  Overrides
                MAX_TOMBSTONE_ROWS (default 1,000,000) for this table.
                None leaves the existing value unchanged.
        """
        check_write_access(
            super_name=self.super_table.super_name,
            organization=self.super_table.organization,
            role_name=role_name,
            table_name=simple_name,
        )

        # Only fetch existing Redis config when a limit override is being set,
        # preserving the cache-population guarantee for callers that omit them.
        if max_memory_chunk_size is not None or max_overlapping_files is not None or max_tombstone_rows is not None:
            existing = self.catalog.get_table_config(
                self.super_table.organization,
                self.super_table.super_name,
                simple_name,
            ) or {}
        else:
            existing = self._table_config_cache.get(simple_name) or {}
        config = dict(existing)
        if max_memory_chunk_size is not None:
            if max_memory_chunk_size <= 0:
                raise ValueError("max_memory_chunk_size must be a positive integer")
            config["max_memory_chunk_size"] = int(max_memory_chunk_size)
        if max_overlapping_files is not None:
            if max_overlapping_files <= 0:
                raise ValueError("max_overlapping_files must be a positive integer")
            config["max_overlapping_files"] = int(max_overlapping_files)
        if max_tombstone_rows is not None:
            if max_tombstone_rows <= 0:
                raise ValueError("max_tombstone_rows must be a positive integer")
            config["max_tombstone_rows"] = int(max_tombstone_rows)

        self.catalog.set_table_config(
            self.super_table.organization,
            self.super_table.super_name,
            simple_name,
            config,
        )

        # Update local cache so the next write() sees it immediately
        self._table_config_cache[simple_name] = config

    def _assert_lock_still_held(self, simple_name: str, token, lp) -> None:
        """Compatibility lock check; never used as a publication fallback.

        Atomic publication verifies ownership in Redis in the same script as
        the write. Legacy callers of this helper still get fail-closed behavior.
        """
        if not token:
            raise LockLostError(
                self.super_table.organization, self.super_table.super_name, simple_name,
            )
        verify = getattr(self.catalog, "verify_simple_lock", None)
        if not callable(verify):
            raise RuntimeError("Atomic publication requires lock ownership verification")
        still_held = verify(
            self.super_table.organization,
            self.super_table.super_name,
            simple_name,
            token,
        )
        if still_held is False:
            raise LockLostError(
                self.super_table.organization,
                self.super_table.super_name,
                simple_name,
            )

    #: How many times a commit that got no answer is sent, and how long is
    #: waited before each sending after the first.  The table lock is held all
    #: the while (its heartbeat renews it as long as Redis can be reached), so
    #: the waits are short: a second and a half in all, for a connection that
    #: is being made again.
    _COMMIT_ATTEMPTS = 4
    _COMMIT_PAUSES_S = (0.1, 0.4, 1.0)

    #: Errors that are no answer: the commit may have reached Redis and run,
    #: or not.  Anything else Redis said itself, and then nothing is on its way.
    _NO_ANSWER = (redis.exceptions.ConnectionError, redis.exceptions.TimeoutError,
                  ConnectionError, TimeoutError, OSError)

    #: What ``_publish_snapshot`` returns when the snapshot is the table's and
    #: the table lock is not this writer's any more: it was given up to learn
    #: what became of the commit, or had been lost by the time the commit
    #: turned out to be in.  The steps that follow a commit under the lock
    #: are recovered under a new lock for the current snapshot.
    PUBLISHED_WITHOUT_THE_LOCK = "published, without the lock"
    _OUTPUT_RECOVERY_LOCK_TIMEOUT_S = 10

    #: How far back the table's snapshots are followed to find the one a write
    #: published (``_was_published``): each step past the first is a read of a
    #: snapshot file.
    _PUBLISHED_CHAIN_STEPS = 64

    #: What ``_publish_snapshot`` is given as the snapshot a first write was
    #: built from: there is none, the table did not exist.  (Not ``None``,
    #: which says that the caller does not know what it was built from.)
    BUILT_FROM_NO_TABLE = object()

    def _publish_snapshot(self, simple_name: str, token, snapshot: dict,
                          snapshot_path: str, lp, profiler=None, base_version=None,
                          base_path=None, progress: _CommitProgress | None = None,
                          receipt=None):
        """Make *snapshot* the table's current one: lock check, leaf, root bump.

        One round trip to Redis.  The catalog's ``commit_leaf_and_bump_root``
        has Redis compare the lock token, compare the version of the entry the
        snapshot was built from (*base_version*), set the leaf and bump the
        root in one script, so nothing can take the lock, or publish, between
        the checks and the commit.  ``LockLostError`` means what it meant, and
        nothing was published.

        The first snapshot of a table that does not exist (*base_path* is
        ``BUILT_FROM_NO_TABLE``) has no entry it was built from.  The script
        publishes it over nothing only, and that publication is what creates
        the table: a first write has stored nothing for it until then.

        A commit that fails is never followed by separate leaf and root calls.
        (``_commit_in_one_script``) sends the same script again when there was
        no answer, and reads what became of the commit from the table's entry
        and the snapshots it leads back to (``_was_published``; *base_path* is
        the snapshot this one was built from).  A write returns when its
        snapshot was published, raises when it was not, and raises
        ``CommitOutcomeUnknownError`` when that cannot be determined.

        A snapshot the entry cannot hold (a number that is not finite) is
        published by the same script as an entry without payload, which
        readers follow to the snapshot file.  A catalog without atomic
        publication, a missing lock token, and a malformed commit reply all
        refuse the write before changing the leaf or root.

        Returns ``None``, or ``PUBLISHED_WITHOUT_THE_LOCK`` when the snapshot
        is published and this writer no longer holds the table's lock.
        """
        org, sup = self.super_table.organization, self.super_table.super_name
        now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
        p = profiler if profiler is not None else get_null_profiler()
        progress = progress if progress is not None else _CommitProgress()
        progress.snapshot_path = snapshot_path

        if not token:
            if receipt is not None:
                raise OperationReceiptError("Operation IDs require atomic receipt publication")
            raise RuntimeError("Atomic snapshot publication requires a table lock token")
        in_one_script = getattr(self.catalog, "commit_leaf_and_bump_root", None)
        if not callable(in_one_script):
            if receipt is not None:
                raise OperationReceiptError("Operation IDs require atomic receipt publication")
            raise RuntimeError("The catalog does not support atomic snapshot publication")

        with p.span("redis.set_leaf"):
            try:
                published = self._commit_in_one_script(
                    in_one_script, simple_name, token, snapshot, snapshot_path,
                    now_ms, base_version, base_path, lp, progress, receipt=receipt,
                )
            except BaseException as interrupted:
                if (not isinstance(interrupted, Exception)
                        and progress.outcome is CommitOutcome.UNKNOWN):
                    try:
                        self._settle_unanswered_commit(simple_name, token, snapshot_path,
                                                       base_path, interrupted, lp, progress, receipt)
                    except CommitOutcomeUnknownError:
                        # The interruption keeps its type. Its caller gets the outcome.
                        pass
                    except BaseException as later:
                        if later is not interrupted:
                            progress.outcome = CommitOutcome.UNKNOWN
                            progress.annotate(interrupted)
                            raise
                raise
        if published:
            # The root was bumped by the same script; the span is kept so
            # that a write still reports both timings.
            with p.span("redis.bump_root"):
                pass
            return (self.PUBLISHED_WITHOUT_THE_LOCK
                    if published is self.PUBLISHED_WITHOUT_THE_LOCK else None)
        raise RuntimeError("Atomic publication returned no valid two-version proof")

    def _commit_in_one_script(self, commit, simple_name: str, token, snapshot: dict,
                              snapshot_path: str, now_ms: int, base_version, base_path, lp,
                              progress: _CommitProgress, receipt=None):
        """Publish with the catalog's one script; true once the snapshot is in.

        ``True`` when it is published and the lock is still this writer's,
        ``PUBLISHED_WITHOUT_THE_LOCK`` when it is published and the lock is
        not.  Every other way out is an exception, and each says what became
        of the write:

        * ``LockLostError`` and ``SnapshotSupersededError``: Redis refused,
          nothing was published;
        * the error of Redis or of the connection: nothing was published, and
          Redis was asked;
        * ``CommitOutcomeUnknownError``: the commit was sent and what became
          of it could not be read.

        A commit that got no answer is sent again, up to ``_COMMIT_ATTEMPTS``
        times.  That is safe because of what the script compares: if the first
        one ran, the entry is no longer at the version the snapshot was built
        from and the second is refused, and the entry then names this
        snapshot, which is how the refusal is told from another writer's
        commit.  (The client library may send a command again by itself, with
        the same result.)

        Once a sending has gone without an answer, a commit can be on its
        way in a connection this side has closed.  From then on nothing is
        concluded while the lock is held: whatever ends the attempts (the last
        one unanswered too, the lock reported lost, an error of Redis), the
        lock is given up first and the table read after
        (``_settle_unanswered_commit``).  A commit that arrives after the
        release finds the lock gone and writes nothing, so what is read then
        is the outcome and not a moment of it.
        """
        org, sup = self.super_table.organization, self.super_table.super_name
        options = {"now_ms": now_ms, "lock_token": token}
        if receipt is not None:
            options["receipt"] = receipt
        if base_path is self.BUILT_FROM_NO_TABLE:
            # The first snapshot of a table that does not exist: published
            # only where the table has no entry, and that publication is what
            # creates it.
            options["over_nothing"] = True
        elif type(base_version) is int:
            options["expected_version"] = base_version
        unanswered = None           # the last error that was no answer
        attempt = 0
        while True:
            attempt += 1
            try:
                progress.outcome = CommitOutcome.UNKNOWN
                try:
                    versions = commit(org, sup, simple_name, snapshot, snapshot_path, **options)
                except CommitNotReplicatedError as short:
                    # Published; the write goes on and says so at its end.
                    progress.replicated, versions = short, (0, 0)
            except LockLostError as refused:
                # Redis answered (or the heartbeat had): this call published
                # nothing.  One before it may have, its answer lost.
                if unanswered is not None or receipt is not None:
                    return self._settle_unanswered_commit(
                        simple_name, token, snapshot_path, base_path, refused, lp, progress, receipt)
                if not isinstance(refused, SnapshotSupersededError):
                    progress.outcome = CommitOutcome.NOT_PUBLISHED
                    raise
                # Refused for the entry's version on the first sending: another
                # writer's commit, or this very commit sent twice by the client.
                published = self._was_published(simple_name, snapshot_path, base_path, lp, token)
                if published is True:
                    progress.outcome = CommitOutcome.PUBLISHED
                    logger.info(lp("the commit was in: its answer had been lost"))
                    return True
                if published is None:
                    raise CommitOutcomeUnknownError(org, sup, simple_name, snapshot_path) from refused
                progress.outcome = CommitOutcome.NOT_PUBLISHED
                raise
            except (OperationReceiptError, DeletionInProgressError, PermissionError) as refused:
                if unanswered is not None:
                    return self._settle_unanswered_commit(
                        simple_name, token, snapshot_path, base_path, refused, lp, progress, receipt)
                progress.outcome = CommitOutcome.NOT_PUBLISHED
                raise
            except LeafPayloadNotStorable:
                # Refused before anything was sent: the entry cannot hold this
                # snapshot.  Published as an entry without payload, by the same
                # script and under the same two checks.
                if options.get("path_only"):
                    if unanswered is not None:
                        return self._settle_unanswered_commit(
                            simple_name, token, snapshot_path, base_path, unanswered, lp, progress, receipt)
                    progress.outcome = CommitOutcome.NOT_PUBLISHED
                    raise
                if unanswered is None:
                    progress.outcome = CommitOutcome.NOT_PUBLISHED
                options["path_only"] = True
                attempt -= 1
                continue
            except Exception as error:   # noqa: BLE001 - each kind is told apart below
                if isinstance(error, self._NO_ANSWER):
                    unanswered = error
                    if attempt < self._COMMIT_ATTEMPTS:
                        logger.warning(lp(
                            f"commit got no answer ({error!s}); sending it again "
                            f"({attempt + 1} of {self._COMMIT_ATTEMPTS})"))
                        time.sleep(self._COMMIT_PAUSES_S[
                            min(attempt, len(self._COMMIT_PAUSES_S)) - 1])
                        continue
                    return self._settle_unanswered_commit(
                        simple_name, token, snapshot_path, base_path, error, lp, progress, receipt)
                # An undecodable response cannot establish that the sending
                # is over. Fence it before looking for a missing publication.
                if unanswered is not None or receipt is not None or isinstance(error, redis.InvalidResponse):
                    return self._settle_unanswered_commit(
                        simple_name, token, snapshot_path, base_path, error, lp, progress, receipt)
                # Redis said no in its own words, or the call failed on this
                # side, and no sending went unanswered: nothing is on its way.
                # The entry can still prove that the commit ran.
                published = self._was_published(simple_name, snapshot_path, base_path, lp, token)
                if published is True:
                    progress.outcome = CommitOutcome.PUBLISHED
                    if getattr(self.catalog, "_atomic_leaf_and_root", False) is True:
                        return True
                    logger.warning(lp(
                        f"the commit is in although it reported an error ({error!s}); "
                        f"bumping the root"))
                    try:
                        self.catalog.bump_root(org, sup, now_ms=now_ms)
                    except Exception as bump_error:   # noqa: BLE001 - the snapshot is published
                        logger.error(lp(f"root not bumped after the commit: {bump_error!s}"))
                    return True
                if ((published is None or not isinstance(error, redis.RedisError))
                        and callable(getattr(self.catalog, "give_up_simple_lock", None))):
                    return self._settle_unanswered_commit(
                        simple_name, token, snapshot_path, base_path, error, lp, progress)
                if published is False:
                    progress.outcome = CommitOutcome.NOT_PUBLISHED
                raise
            else:
                if type(versions) is tuple and len(versions) == 2:
                    if unanswered is None or receipt is None:
                        # This sending wrote the commit, whatever became of
                        # one before it.  Only a receipt answers for another.
                        progress.replicated = progress.replicated or True
                    if unanswered is not None and receipt is not None:
                        return self._settle_unanswered_commit(
                            simple_name, token, snapshot_path, base_path, unanswered, lp, progress, receipt)
                    progress.outcome = CommitOutcome.PUBLISHED
                    return True
                malformed = redis.InvalidResponse(
                    f"Atomic snapshot publication returned an invalid reply: {versions!r}")
                if unanswered is not None or receipt is not None:
                    return self._settle_unanswered_commit(
                        simple_name, token, snapshot_path, base_path, malformed, lp, progress, receipt)
                progress.outcome = CommitOutcome.NOT_PUBLISHED
                raise malformed

    def _settle_unanswered_commit(self, simple_name: str, token, snapshot_path: str,
                                  base_path, error: BaseException, lp, progress: _CommitProgress,
                                  receipt=None):
        """What became of a commit of which one sending got no answer.

        The lock is given up first: once Redis has released it (or has said
        that it was not this writer's any more), a commit still on its way
        finds the lock gone and writes nothing, and the table read after that
        does not change again on this write's account.  Returns
        ``PUBLISHED_WITHOUT_THE_LOCK`` when the snapshot was published after
        all, raises *error* when it was not, and ``CommitOutcomeUnknownError``
        when Redis could not be asked.
        """
        org, sup = self.super_table.organization, self.super_table.super_name
        give_up = getattr(self.catalog, "give_up_simple_lock", None)
        try:
            if not callable(give_up):
                raise TypeError("the catalog cannot say whether it released the lock")
            give_up(org, sup, simple_name, token)
        except Exception as release_error:   # noqa: BLE001 - whatever it is, nobody knows
            logger.error(lp(
                f"a sending of the commit got no answer (last: {error!s}) and the lock could "
                f"not be given up ({release_error!s}): the outcome is not known"))
            raise CommitOutcomeUnknownError(org, sup, simple_name, snapshot_path) from error
        if receipt is None:
            published = self._was_published(simple_name, snapshot_path, base_path, lp, token)
        else:
            operation_id, fingerprint, _ = receipt
            try:
                record = self.catalog.get_operation_receipt(org, sup, simple_name, progress.role_name, operation_id)
            except Exception:
                record = {}
            published = None
            if record.get("fingerprint") == fingerprint:
                if record.get("state") == "published" and not record.get("retired"):
                    published = record.get("snapshot_path") == snapshot_path
                elif record.get("state") in ("fenced", "no_op"):
                    published = False
            elif base_path is self.BUILT_FROM_NO_TABLE and self._first_write_pending(simple_name, token):
                # A lake drop removes the receipt even for a request that
                # never reached the commit script.
                published = False
        if published is None and isinstance(base_path, str) and base_path:
            # If the drop removed our base, the commit did not run. Otherwise
            # a drop can have erased the only evidence that it ran.
            dropped_at = getattr(self.catalog, "dropped_at", None)
            try:
                if callable(dropped_at) and dropped_at(org, sup, simple_name, base_path) is True:
                    published = False
            except redis.RedisError:
                pass
        if published is True:
            progress.outcome = CommitOutcome.PUBLISHED
            logger.warning(lp(
                f"the commit is in although a sending of it got no answer (last: {error!s})"))
            return self.PUBLISHED_WITHOUT_THE_LOCK
        if published is None:
            raise CommitOutcomeUnknownError(org, sup, simple_name, snapshot_path) from error
        # Nothing was published, and the lock is released.
        progress.outcome = CommitOutcome.NOT_PUBLISHED
        raise error

    def _first_write_pending(self, simple_name, token):
        pending = getattr(self.catalog, "first_write_pending", None)
        try:
            return callable(pending) and pending(
                self.super_table.organization, self.super_table.super_name, simple_name, token) is True
        except redis.RedisError:
            return False

    def _was_published(self, simple_name: str, snapshot_path: str, base_path, lp, token=None):
        """Whether *snapshot_path* was published: it is the table's snapshot,
        or the table's snapshot was built on it.

        ``True`` or ``False`` as Redis and the snapshots have it; ``None``
        when that could not be read (Redis out of reach, a snapshot file that
        cannot be read, a catalog that has no such read).

        A snapshot's file name is made for one write, so an entry that names
        it was written by that write's commit and by nothing else.  An entry
        that names another snapshot does not say that the commit failed: the
        lock may have gone to another writer after the commit was in, and
        that writer has built its snapshot on this one and published it.
        Each snapshot names the one it was built from, so the table's
        snapshots are followed back from the entry until this one is met (it
        was published) or *base_path*, the one this write was built from, is
        (it was not: the table moved on from there without it).  Without a
        *base_path* only the entry itself is looked at.

        ``BUILT_FROM_NO_TABLE`` as *base_path*: the snapshot is the first of
        a table that did not exist.  No snapshot is the one it was built
        from, so the table's snapshots are followed back to the first of
        them. A missing entry or an unrelated history cannot distinguish
        a commit that never ran from one followed by a drop.
        """
        org, sup = self.super_table.organization, self.super_table.super_name
        read = getattr(self.catalog, "get_own_leaf", None)
        if base_path is self.BUILT_FROM_NO_TABLE and token and self._first_write_pending(simple_name, token):
            return False
        try:
            if not callable(read):
                return None
            entry = read(org, sup, simple_name)
        except Exception as e:   # noqa: BLE001 - whatever it is, the entry was not read
            logger.warning(lp(f"the table's entry could not be read after the commit: {e!s}"))
            return None
        if entry is None:
            return False if base_path is None else None
        if not isinstance(entry, dict):
            return None
        path = entry.get("path")
        if path == snapshot_path:
            return True
        if base_path is None or path == base_path:
            return False
        held = entry.get("payload") if isinstance(entry.get("payload"), dict) else None
        if held is not None and "previous_snapshot" not in held:
            held = None
        for _step in range(self._PUBLISHED_CHAIN_STEPS):
            if held is None:
                try:
                    held = self.super_table.storage.read_json(path)
                except Exception as e:   # noqa: BLE001 - not read, so not known
                    logger.warning(lp(f"snapshot {path} could not be read after the commit: {e!s}"))
                    return None
            if not isinstance(held, dict) or "previous_snapshot" not in held:
                return None
            previous = held["previous_snapshot"]
            if previous == snapshot_path:
                return True
            if previous == base_path:
                return False
            if not previous:
                return None
            path, held = previous, None
        return None

    def _require_replicas(self, simple_name, progress: _CommitProgress) -> None:
        """Raise when replicas are waited for and did not confirm the commit.

        At the very end of the write: its other outputs, the audit log's entry
        among them, belong to a snapshot that is the table's current one,
        whatever the replicas have."""
        if progress.outcome is not CommitOutcome.PUBLISHED or progress.replicated is True:
            return
        wanted = settings.SUPERTABLE_REDIS_WAIT_REPLICAS
        if wanted > 0:
            raise CommitNotReplicatedError(
                self.super_table.organization, self.super_table.super_name, simple_name, progress.snapshot_path,
                progress.operation_id, wanted, getattr(progress.replicated, "acknowledged", None))

    def _require_replicas_of_the_first_call(self, simple_name, token, progress: _CommitProgress) -> None:
        """The same for an operation that is repeated: the call that published
        it may have raised because too few replicas had it."""
        wanted = settings.SUPERTABLE_REDIS_WAIT_REPLICAS
        if wanted <= 0:
            return
        org, sup = self.super_table.organization, self.super_table.super_name
        held_by = self.catalog.replicas_in_step(org, sup, simple_name, token, wanted)
        if held_by >= wanted:
            return
        record = self.catalog.get_operation_receipt(org, sup, simple_name, progress.role_name, progress.operation_id)
        if record["state"] == "published":          # and not an operation that had nothing to write
            progress.outcome = CommitOutcome.PUBLISHED
            raise CommitNotReplicatedError(org, sup, simple_name, record["snapshot_path"],
                                           progress.operation_id, wanted, held_by)

    def _output_failure(self, simple_name, snapshot_path, operation_id, failures):
        org, sup = self.super_table.organization, self.super_table.super_name
        safe = {str(name): redact_text(error) for name, error in failures.items()}
        try:
            key = RK.meta_output_repair(org, sup, simple_name, operation_id, snapshot_path)
            self.catalog.r.set(key, json.dumps({
                "operation_id": operation_id,
                "snapshot_path": snapshot_path,
                "failed_outputs": safe,
                "recorded_at_ms": int(datetime.now(timezone.utc).timestamp() * 1000),
            }, ensure_ascii=False, allow_nan=False))
            _FAILURES_REDIS_WAS_NOT_TOLD_OF.discard((org, sup, simple_name))
        except Exception as error:
            safe["repair_marker"] = redact_text(error)
            _FAILURES_REDIS_WAS_NOT_TOLD_OF.add((org, sup, simple_name))
        return SecondaryOutputError(
            org, sup, simple_name, snapshot_path, operation_id, safe,
        )

    def _recovery_failure(self, simple_name, snapshot_path, operation_id, error, lp):
        """What ``_output_failure`` returns, for an error that reached the
        write from outside the outputs themselves; recorded as theirs are."""
        self._record_output_failure(simple_name, snapshot_path, error, lp)
        failure = self._output_failure(simple_name, snapshot_path, operation_id, {"recovery": error})
        failure.__cause__ = error
        return failure

    @staticmethod
    def _raise_if_asked(output_error) -> None:
        """Raise the failure of a committed write's outputs where the
        operator wants it raised; the last thing a write does."""
        if output_error is not None and settings.SUPERTABLE_RAISE_ON_OUTPUT_FAILURE:
            raise output_error

    def _clear_output_repairs(self, simple_name):
        org, sup = self.super_table.organization, self.super_table.super_name
        catalog = getattr(self, "catalog", None)
        client = getattr(catalog, "r", None)
        if client is not None:
            client.delete(RK.meta_output_repair_current(org, sup, simple_name))

    def _output_repair_path(self, simple_name: str) -> str:
        return os.path.join(
            self.super_table.organization, self.super_table.super_name,
            "tables", simple_name, "_output_repair.json",
        )

    def _record_output_failure(self, simple_name, snapshot_path, error, lp) -> None:
        """Expose a published-with-output-errors outcome and its durable repair state."""
        path = self._output_repair_path(simple_name)
        detail = {
            "table": simple_name,
            "snapshot_path": redact_diagnostic(snapshot_path),
            "error_type": type(error).__name__,
            "message": redact_diagnostic(str(error)),
        }
        recorded = False
        try:
            self.super_table.storage.write_json(path, {
                "version": 1,
                "native": "published",
                "needs_repair": True,
                "updated_at_ns": time.time_ns(),
                **detail,
            })
            recorded = True
        except Exception as repair_error:
            detail["repair_error"] = redact_diagnostic(str(repair_error))
        self.last_output_status = {
            "native": "published", "secondary": "failed", "errors": [detail],
            "repair_path": path, "repair_recorded": recorded, "left_out": {},
        }
        logger.error(lp(
            f"mirroring failed after publication; secondary outputs require repair; "
            f"repair_recorded={recorded}: "
            f"{detail['message']}"
        ))

    def _outputs_are_in(self, simple_name: str, lp, *, recorded: bool = True, left_out=None) -> None:
        """The outputs hold the published snapshot: say so, and clear the
        records of a failure before, where there may be any (*recorded*).

        The rows are committed and the outputs are written: a record that
        cannot be cleared is logged and fails nothing.  The one in the
        storage goes first, so that the one in Redis, which the next write
        is told of, stays while either may be there.

        *left_out*: ``format -> {column: why}`` of the columns the table has
        and a mirror's schema has not.  A mirror without the values of a
        column is not all of the table, and its status is ``partial``.
        """
        path = self._output_repair_path(simple_name)
        left_out = left_out or {}
        table = (self.super_table.organization, self.super_table.super_name, simple_name)
        recorded = recorded or table in _FAILURES_REDIS_WAS_NOT_TOLD_OF
        if recorded:
            try:
                storage = self.super_table.storage
                if storage.exists(path):
                    storage.delete(path)
                self._clear_output_repairs(simple_name)
                _FAILURES_REDIS_WAS_NOT_TOLD_OF.discard(table)
                recorded = False
            except Exception as error:   # noqa: BLE001 - whatever it is, the write is in
                logger.warning(lp(
                    f"the outputs are up to date, but the record of an earlier failure could not be "
                    f"cleared: {redact_diagnostic(str(error))}"))
        self.last_output_status = {
            "native": "published",
            "secondary": "partial" if any(why != ONLY_NULL for columns in left_out.values()
                                          for why in columns.values()) else "ok",
            "errors": [], "repair_path": path, "repair_recorded": recorded, "left_out": left_out,
        }

    def _sync_snapshot_outputs(self, simple_name, snapshot, footers, lp, *, tidy=False,
                               store_schema=True, token=None, snapshot_path=None,
                               operation_id=None):
        """Refresh every secondary output, or report the authoritative snapshot."""
        enabled = None
        failures = {}
        # Asked by the schema's round trip; not asked, it may be there.
        recorded = True
        if store_schema:
            org, sup = self.super_table.organization, self.super_table.super_name
            schema = snapshot.get("schema", {})
            if isinstance(schema, list):
                schema = {key: value for field in schema if isinstance(field, dict)
                          for key, value in field.items()}
            schema_json = json.dumps(schema if isinstance(schema, dict) else {}, ensure_ascii=False)
            store = getattr(self.catalog, "store_schema_and_read_mirrors", None)
            try:
                if callable(store):
                    fence = {"lock_token": token} if token else {}
                    try:
                        formats = store(org, sup, simple_name, schema_json, **fence)
                    except redis.RedisError:
                        formats = store(org, sup, simple_name, schema_json, **fence)
                    if isinstance(formats, list):
                        enabled = formats
                    on_record = getattr(self.catalog, "output_failure_on_record", None)
                    if token and callable(on_record):
                        recorded = bool(on_record(org, sup, simple_name))
                else:
                    self.catalog.r.set(RK.schema(org, sup, simple_name), schema_json)
                    self.catalog.r.sadd(RK.meta_table_names(org, sup), simple_name)
            except Exception as error:
                failures["schema"] = error

        options = {"mirrors": enabled} if enabled is not None else {}
        if token and snapshot_path:
            options["publication"] = (self.catalog, token, snapshot_path)
        if tidy:
            options["tidy"] = True
        report = None
        try:
            report = MirrorFormats.mirror_if_enabled(
                super_table=self.super_table, table_name=simple_name,
                simple_snapshot=snapshot, footers=footers, **options,
            )
        except (Exception, polars.exceptions.PanicException) as error:
            # A panic of the frame library is no ``Exception``, and the rows are in.
            # The dispatcher can report the configured format set; this marker
            # names the output family even when the failure is format-specific.
            format_names = set(FormatMirror.normalize(enabled or []))
            failures.update({name: error for name in format_names} or {"mirrors": error})

        if failures:
            # Preserve the explicit published-with-output-errors exception and
            # expose the durable repair state/status added by the remote branch.
            self._record_output_failure(
                simple_name, snapshot_path, next(reversed(failures.values())), lp,
            )
            raise self._output_failure(simple_name, snapshot_path, operation_id, failures)
        self._outputs_are_in(simple_name, lp, recorded=recorded,
                             left_out=report.get("left_out") if isinstance(report, dict) else None)

    def _recover_snapshot_outputs(self, simple_name, footers, lp, *, tidy=False, operation_id=None):
        """Recover a published write's outputs from the latest fenced snapshot."""
        org, sup = self.super_table.organization, self.super_table.super_name
        token = uuid.uuid4().hex
        released = False
        try:
            token = self.catalog.acquire_simple_lock(org, sup, simple_name,
                                                     timeout_s=self._OUTPUT_RECOVERY_LOCK_TIMEOUT_S,
                                                     token=token, for_write=True)
            if not token:
                raise TimeoutError("Published snapshot outputs could not be refreshed under the table lock")
            leaf = self.catalog.get_own_leaf(org, sup, simple_name)
            if leaf is None:
                # The table was dropped after publication. It owns no outputs now.
                self._outputs_are_in(simple_name, lp)
                return
            snapshot = leaf.get("payload")
            if isinstance(snapshot, dict) and isinstance(snapshot.get("snapshot"), dict):
                snapshot = snapshot["snapshot"]
            if not isinstance(snapshot, dict) or not isinstance(snapshot.get("resources"), list):
                snapshot = self.super_table.storage.read_json(leaf["path"])
            if not isinstance(snapshot, dict) or not isinstance(snapshot.get("resources"), list):
                raise ValueError(f"Could not resolve current snapshot for {org}/{sup}/{simple_name}")
            if not self.catalog.verify_simple_lock(org, sup, simple_name, token):
                raise LockLostError(org, sup, simple_name)
            self._sync_snapshot_outputs(simple_name, snapshot, footers, lp, tidy=tidy,
                                        token=token, snapshot_path=leaf["path"],
                                        operation_id=operation_id)
        finally:
            # An interruption (Ctrl-C) that stops the release before it has run
            # to its end leaves the lock renewed for as long as the process
            # lives.  So the release is sent again, three times at most, until
            # one sending has returned or raised an Exception.  Every ``finally``
            # here begins with ``try``: CPython 3.10 raises a pending interruption
            # at the first instruction of a clause that an exception enters,
            # unless that instruction opens a ``try``.
            try:
                if token:
                    self.catalog.release_simple_lock(org, sup, simple_name, token)
                released = True
            except Exception:
                released = True
                raise
            finally:
                try:
                    if token and not released:
                        self.catalog.release_simple_lock(org, sup, simple_name, token)
                    released = True
                except Exception:
                    released = True
                finally:
                    try:
                        if token and not released:
                            self.catalog.release_simple_lock(org, sup, simple_name, token)
                    except Exception:
                        pass

    @staticmethod
    def _files_that_stay(snapshot: dict, removed) -> list:
        """The data files of *snapshot* that a write leaves in the table, as
        ``[(path, size in bytes)]``: what ``build_stats_file`` describes again
        when the statistics before this write cannot be read."""
        gone = set(removed or ())
        stay = []
        for resource in (snapshot.get("resources") or []):
            path = resource.get("file") if isinstance(resource, dict) else None
            if path and path not in gone:
                stay.append((path, int(resource.get("file_size") or 0)))
        return stay

    @staticmethod
    def _unchecked_column_name_files(snapshot, stats, sunset, new_resources, footers):
        """Carry legacy candidates and check the new footers already in memory."""
        pending = set(legacy_file_candidates(snapshot, stats)).difference(sunset)
        for resource in new_resources:
            path = resource.get("file")
            if not path or path in sunset:
                continue
            footer = footers.get(path)
            try:
                if footer is None or names_need_attention(footer.schema.to_arrow_schema().names):
                    pending.add(path)
            except (TypeError, ValueError, pa.ArrowException):
                pending.add(path)
        return pending if len(pending) <= 1024 else None

    def _warn_about_legacy_clients(self, simple_name, snapshot):
        lake = self.super_table.super_name
        if "_allowed_columns" in snapshot:
            warn_legacy_share_columns(lake, simple_name)
        writer = snapshot.get("written_by")
        if isinstance(writer, dict) and writer.get("snapshot_version") != snapshot.get("snapshot_version"):
            warn_legacy_writer(lake, simple_name)

    def _explain_missing_file_during_drop(self, simple_name, error):
        source = error
        seen = set()
        while source is not None and id(source) not in seen:
            if isinstance(source, SnapshotFileMissing):
                try:
                    self.catalog.check_deletion_pending(
                        self.super_table.organization, self.super_table.super_name, simple_name,
                    )
                except DeletionInProgressError as pending:
                    raise pending from error
                except (redis.RedisError, OSError):
                    pass
                return
            seen.add(id(source))
            source = source.__cause__ or source.__context__

    def _get_table_config(self, simple_name: str) -> dict:
        """Return table config from local cache, falling back to Redis once."""
        if simple_name not in self._table_config_cache:
            config = self.catalog.get_table_config(
                self.super_table.organization,
                self.super_table.super_name,
                simple_name,
            )
            self._table_config_cache[simple_name] = config or {}
        return self._table_config_cache[simple_name]

    # ── Schema derivation for ``compact()`` ─────────────────────────────
    #
    # Helper used by ``compact()`` only — kept here so both ``compact``
    # and the matching unit tests can monkey-patch the parquet-read step.

    # Snapshot ``schema`` entries are Spark-style strings
    # (``long``/``double``/``boolean``/...), polars dtypes are the
    # canonical Python types. This map converts the former to the
    # latter so ``_build_compact_model_df`` can reconstruct a Polars
    # frame from the snapshot's existing schema as a fallback.
    _SPARK_TYPE_TO_POLARS = {
        "string":    "Utf8",
        "boolean":   "Boolean",
        "byte":      "Int8",
        "short":     "Int16",
        "integer":   "Int32",
        "long":      "Int64",
        "float":     "Float32",
        "double":    "Float64",
        "date":      "Date",
        "timestamp": "Datetime",
        "binary":    "Binary",
    }

    def _greatest_rowid_held(self, snapshot: dict, lp=None) -> int | None:
        """The greatest row id the files and the deletion vector of
        *snapshot* hold; ``None`` when they hold none.

        For a snapshot that records no high-water mark.  The vector is asked
        as well as the files: it can name a row whose file is gone, and a new
        row given that id would be hidden by it.  Each file is asked for its
        ``__rowid__`` column alone. Every named file and deletion-vector
        part must be readable before new IDs can safely be allocated.
        How many rows of a file have no id is noted in its entry, which the
        write records: the column that says it is in hand.
        """
        greatest = None
        for resource in snapshot.get("resources") or []:
            path = resource.get("file") if isinstance(resource, dict) else None
            if not path:
                continue
            try:
                frame = _read_parquet_safe(path, columns=[ROWID_COL], must_exist=True)
            except Exception as error:
                message = (f"Cannot establish the row-id high-water mark from data file {path!r}. "
                           "Restore the file and retry. If the file is lost, restore the table "
                           "from backup or explicitly empty it before writing new rows.")
                if isinstance(error, SnapshotFileMissing):
                    raise SnapshotFileMissing(message) from error
                raise RuntimeError(message) from error
            if frame is None or ROWID_COL not in frame.columns:
                resource[row_identity.WITHOUT_ID_KEY] = int(resource.get("rows") or 0) if frame is None else frame.height
                continue
            resource[row_identity.WITHOUT_ID_KEY] = frame.get_column(ROWID_COL).null_count()
            held = frame.get_column(ROWID_COL).max()
            if held is not None and (greatest is None or int(held) > greatest):
                greatest = int(held)
        try:
            vector = load_tombstone(snapshot.get("tombstone"), allow_cache=True, required=True)
        except Exception as error:
            message = ("Cannot establish the row-id high-water mark from the deletion vector. "
                       "Restore all parts and retry. If a part is lost, restore the table "
                       "from a verified backup before writing new rows.")
            if isinstance(error, SnapshotFileMissing):
                raise SnapshotFileMissing(message) from error
            raise RuntimeError(message) from error
        if vector is not None and ROWID_COL in vector.columns and vector.height:
            held = vector.get_column(ROWID_COL).max()
            if held is not None and (greatest is None or int(held) > greatest):
                greatest = int(held)
        return greatest

    def _reserve_rowids_above(self, simple_name: str, count: int, floor: int) -> tuple[int, bool]:
        """Reserve *count* contiguous row ids, all above *floor*.

        *floor* is the highest row id the table's snapshot records as ever
        reserved; the caller holds the table's lock.  Returns ``(start,
        behind)``: the first id of the block, and whether the counter was
        behind the floor.

        One more reservation is enough unless the counter is behind: it has
        counted every id that came from it, so what it hands out now is above
        them all.  When that block is not above the floor either, the counter
        was lost: a block that reaches past the floor is reserved and its
        tail used, which also leaves the counter where it belongs.  Each
        reservation is one INCRBY, the block it returns is this writer's
        alone, and only ids above the floor are used, whatever other writers
        reserve meanwhile: they find this write's ids under their own floor.

        Made with ``reserve_rowids`` alone, so that a catalog that stands in
        for ``RedisCatalog`` needs nothing new.
        """
        org, sup = self.super_table.organization, self.super_table.super_name
        start = int(self.catalog.reserve_rowids(org, sup, simple_name, count))
        if start > floor:
            return start, False
        block_size = count
        for _ in range(4):
            short = max(0, floor - (start + block_size - 1))
            block_size = short + count
            start = int(self.catalog.reserve_rowids(org, sup, simple_name, block_size))
            tail = start + short
            if tail > floor:
                return tail, True
        raise RowIdCounterUnstableError(
            f"The row-id counter of {org}/{sup}/{simple_name} could not reserve IDs above "
            f"its high-water mark {floor}. Check Redis for counter eviction or resets and retry."
        )

    def _build_compact_model_df(
        self, new_resources: list, last_snapshot: dict,
        footer_md_cache: dict | None = None,
        told: dict | None = None,
    ) -> "DataFrame":
        """Build a zero-row Polars DataFrame whose schema mirrors the
        post-compaction file schema.

        ``simple_table.update()`` derives the snapshot's ``schema``
        field from this frame's dtypes — get this wrong and the
        snapshot metadata gets corrupted (e.g. every column reported
        as Utf8), even though the on-disk Parquet files are intact.

        Resolution order:

          1. Union the schemas of **every** new Parquet file. Within
             one chunk ``concat_with_union`` guarantees one schema; but
             ``compact_resources`` may produce **multiple chunks**
             (one per ``max_memory_chunk_size`` worth of data) and each
             chunk's schema is independent. Reading just the first
             chunk would miss columns that only appear in later chunks
             — a real risk with schema-evolving tables. We read **all**
             new files' schemas and union them.
          2. Reconstruct from the previous snapshot's ``schema``
             field. Compaction preserves logical schema by definition,
             so the pre-compaction schema is correct for the new
             snapshot as well.
          3. Empty frame — last resort.

        ``footer_md_cache`` maps a file path to the parquet ``FileMetaData``
        parsed from the bytes the writer uploaded for it (see
        ``compact_resources``'s ``footer_md_out``). A file found there is not
        read back: fetching it was a download of the whole object, made a
        second time after the one for its statistics, to parse a footer that
        was in memory when the file was written. A file not found there is
        read from storage as before.

        ``told`` (optional) is given ``"from"``: ``"files"`` when the frame
        is what the footers of new files say, ``"schema"`` when it is the
        previous snapshot's schema put together again (resolution 2, which
        keeps of a type what its name carries and no more), ``None`` when
        there is no frame.
        """
        if told is not None:
            told["from"] = None
        # --- 1. Read the schemas of all new files and union them ------
        # ``concat_with_union`` semantics: column order is "a's columns
        # then b's new columns", types widened via _resolve_unified_dtype.
        # We mirror that here.
        if new_resources:
            union_schema: dict = {}
            success_count = 0
            cached_footers = footer_md_cache or {}
            for r in new_resources:
                first_path = r.get("file") if isinstance(r, dict) else None
                if not first_path:
                    continue
                try:
                    # Footer only.  ``read_parquet`` fully decodes the file —
                    # for a freshly merged 16 MiB / 1.1M-row chunk that measured
                    # ~260ms per compacting write (6.8% of all write time) — and
                    # then discards every row.  Only the schema is wanted, and
                    # the footer carries it.
                    md = cached_footers.get(first_path)
                    if md is None:
                        raw = self.super_table.storage.read_bytes(first_path)
                        md = pq.read_metadata(io.BytesIO(raw))
                    sample = polars.from_arrow(
                        md.schema.to_arrow_schema().empty_table()
                    )
                except Exception as e:
                    logger.debug(
                        f"[compact] could not read schema from {first_path}: {e}"
                    )
                    continue
                success_count += 1
                for col, dtype in zip(sample.columns, sample.dtypes):
                    if col not in union_schema:
                        union_schema[col] = dtype
                    # else: keep first-seen dtype (compaction-time dtypes
                    # are already resolved by concat_with_union, so they
                    # should be consistent across new files).
            if success_count > 0 and union_schema:
                if told is not None:
                    told["from"] = "files"
                return polars.DataFrame(schema=union_schema)
            # If we got AT LEAST one successful read but the resulting
            # schema is empty (zero-column files), fall through to the
            # snapshot-schema fallback rather than returning empty.

        # --- 2. Reconstruct from the prior snapshot's schema ------
        # Two on-disk shapes are supported.  ``collect_schema`` (the path every
        # normal write takes) stores a DICT of polars dtype reprs
        # -- {"id": "Int64", "ts": "Datetime(time_unit='us', ...)"} -- while
        # older/aternate snapshots carry a LIST of Spark-typed field dicts.
        prior_schema = (last_snapshot or {}).get("schema")
        schema_dict: dict = {}
        if isinstance(prior_schema, dict) and prior_schema:
            for name, type_repr in prior_schema.items():
                dtype = self._polars_dtype_from_repr(type_repr)
                if name and dtype is not None:
                    schema_dict[name] = dtype
        elif isinstance(prior_schema, list) and prior_schema:
            for col in prior_schema:
                if not isinstance(col, dict):
                    continue
                name = col.get("name")
                spark_type = (col.get("type") or "").lower()
                pl_name = self._SPARK_TYPE_TO_POLARS.get(spark_type)
                if name and pl_name and hasattr(polars, pl_name):
                    schema_dict[name] = getattr(polars, pl_name)
        if schema_dict:
            frame = self._frame_from_schema_dict(schema_dict)
            if frame is not None:
                if told is not None:
                    told["from"] = "schema"
                return frame

        # --- 3. Unknown schema — preserve the previous one --------
        # Returning a zero-column frame here would make simple_table.update
        # derive an EMPTY schema and overwrite the snapshot's real one.
        # ``None`` is update()'s explicit "leave the schema untouched" signal,
        # which is what an unresolvable schema must fall back to: compaction
        # never changes the logical schema, so the prior one stays correct.
        return None

    @classmethod
    def _polars_dtype_from_repr(cls, type_repr) -> object | None:
        """Resolve a stored dtype string to a polars dtype, or None.

        Accepts a polars repr (``"Int64"``, ``"Datetime(time_unit='us')"`` —
        parameters are dropped, the base class is returned) and, as a
        convenience, a Spark-style name (``"long"``).
        """
        if not isinstance(type_repr, str) or not type_repr.strip():
            return None
        base = type_repr.split("(", 1)[0].strip()
        dtype = getattr(polars, base, None)
        if dtype is not None:
            return dtype
        pl_name = cls._SPARK_TYPE_TO_POLARS.get(base.lower())
        if pl_name:
            return getattr(polars, pl_name, None)
        return None

    @staticmethod
    def _frame_from_schema_dict(schema_dict: dict) -> "DataFrame | None":
        """Build a zero-row frame, dropping any column polars rejects.

        Nested dtypes (``List``, ``Struct``) lose their inner type in the
        stored repr and can fail to instantiate bare; those columns are skipped
        rather than losing the whole schema.
        """
        try:
            return polars.DataFrame(schema=schema_dict)
        except Exception:
            usable = {}
            for name, dtype in schema_dict.items():
                try:
                    polars.DataFrame(schema={name: dtype})
                except Exception:
                    continue
                usable[name] = dtype
            if not usable:
                return None
            try:
                return polars.DataFrame(schema=usable)
            except Exception:
                return None

    # ── The columns the table's files hold, for the snapshot's schema ────
    #
    # See "The schema lists the columns the table's files hold" in
    # ``simple_table.py`` for what the schema is to say.  Here: what a write
    # or a compaction knows of the files of the snapshot it is about to
    # publish, and what it has to ask.
    #
    #   * Nothing left the table, and the schema before listed exactly what
    #     its files hold: every column it listed is still held.  Nothing is
    #     asked, and nothing is worked out: this is every append.
    #   * Files left the table (a merge, a drain, a file whose every row was
    #     deleted), or the schema before may list more than the files hold
    #     (a delete took a file out and left the schema as it is).  A column
    #     the schema listed is held when one of the files written holds it,
    #     which their footers say, and they are in hand: the frame of the
    #     write, the files a merge wrote.  For a table whose writes all bring
    #     its columns that settles every column.  Only a column no written
    #     file holds is asked of the statistics, which have a row for every
    #     column of every file they describe: held by a file that stays, or
    #     gone with the last file that held it.
    #   * The schema before is not known to list what the files hold (a
    #     snapshot written by a library from before this, whose schema is the
    #     last frame's): the statistics are asked what the files hold.  A
    #     column they show and no schema lists is read from the footer of the
    #     smallest file that has it, once: the next snapshot lists it.
    #
    # A column is taken out of the schema only when the statistics describe
    # every file of the table and show it in none.  Whatever cannot be told
    # keeps the schema's columns as they are.

    #: How much is read in one write to learn the name and type of columns
    #: the files hold and the schema does not list.  A footer is read with
    #: its file, so the files are few: the first is always read, others while
    #: within these bounds, and what is left is learned by a later write.
    _SCHEMA_FOOTERS_MAX_FILES = 16
    _SCHEMA_FOOTERS_MAX_BYTES = 64 << 20

    def _columns_the_files_hold(
            self,
            previous_schema,
            previous_covers: bool,
            previous_exact: bool,
            previous_resources: list,
            model_columns,
            wrote_model: bool,
            new_resources: list,
            sunset_files,
            stats_after=None,
            footers: dict | None = None,
            profiler: Profiler | None = None,
            lp=None,
    ) -> FilesColumns:
        """What is known of the columns the files of the next snapshot hold.

        *previous_schema* and *previous_resources* are of the snapshot
        before, as it was read; *previous_covers* and *previous_exact* what
        it says of its schema (``schema_covers_the_files``,
        ``schema_is_of_the_files``).  *model_columns* are the columns of the
        frame the schema is taken from first (``None`` without one), and
        *wrote_model* says whether a file of the next snapshot holds them.
        *new_resources* and *sunset_files* are what this operation wrote and
        took out; *footers* the footers of files it wrote
        (``footer_md_out``).  *stats_after* is the statistics frame that
        describes the files of the next snapshot, or ``None``; or a call
        that returns one of the two, made only if the statistics are asked.

        Never raises: what cannot be found out is not known, and the
        schema's columns are kept (``FilesColumns()``).
        """
        p = profiler or get_null_profiler()
        say = lp or (lambda message: message)
        try:
            # Every append: nothing left, and what was listed is what the
            # files hold.  Nothing is worked out for it, not even the names.
            if previous_exact and wrote_model and not sunset_files:
                return FilesColumns(None, None, True)

            previous = _columns_recorded(previous_schema)
            if previous_covers and wrote_model:
                # The frame carries every column that was listed, letter for
                # letter, and a file was written from it: each of them is
                # held, whatever left the table.  Asked before any name is
                # compared without its case, which this then needs none of.
                carried = set(model_columns or ())
                if all(name in carried or name == ROWID_COL or name == TIMESTAMP_COL for name in previous):
                    return FilesColumns(None, None, True)

            sunset = set(sunset_files or ())
            model = {fold_column_name(str(name)) for name in (model_columns or ())}
            previous_folded = {fold_column_name(str(name)) for name in previous}
            if previous_exact and not sunset:
                # A frame that brought no row: no file holds its columns
                # unless the table's files already did.
                return FilesColumns(None, None, exact=model <= previous_folded, covers=True)

            system = {fold_column_name(ROWID_COL), fold_column_name(TIMESTAMP_COL)}
            if previous_covers and wrote_model and previous_folded <= (model | system):
                # The same where the frame spells one of them in another
                # case.  (The batch that is deleted and written again, the
                # upsert that empties a file.)  No footer is looked at.
                return FilesColumns(None, None, True)

            stay = [
                resource.get("file") for resource in (previous_resources or ())
                if isinstance(resource, dict) and resource.get("file") and resource.get("file") not in sunset]
            new_files = [
                resource.get("file") for resource in (new_resources or ())
                if isinstance(resource, dict) and resource.get("file") and resource.get("file") not in sunset]

            # The columns of the files this operation wrote, from their footers.
            written: dict = {}
            every_footer = True
            for file in new_files:
                md = (footers or {}).get(file)
                columns = columns_of_a_footer(md) if md is not None else None
                if columns is None:
                    every_footer = False
                    continue
                for name, dtype in columns.items():
                    written.setdefault(str(name), str(dtype))
            certain = {fold_column_name(name) for name in written}
            if wrote_model:
                certain |= model
            # Whether a file holds every column of the frame.
            model_is_held = wrote_model or model <= certain

            found: dict = {}
            taken = model | previous_folded
            for name, kind in written.items():
                folded = fold_column_name(name)
                if folded not in taken:
                    taken.add(folded)
                    found[name] = kind

            if not stay and every_footer:
                # No file of the snapshot before stays: of what it listed,
                # only what was written is held.
                return self._schema_said(previous, model, FilesColumns(
                    frozenset(certain), found, exact=model_is_held, covers=True), p, say)

            asked = [name for name in previous
                     if fold_column_name(str(name)) not in certain and fold_column_name(str(name)) not in system]
            if previous_covers and not asked:
                # Every column that was listed is in a file that was written
                # (or is one the writer puts into every file), and the files
                # that stay hold no column that was not listed.
                return FilesColumns(None, found, exact=model_is_held, covers=True)

            if callable(stats_after):
                stats_after = stats_after()
            shown = columns_shown_by_statistics(stats_after)
            if shown is None:
                # Nothing is known of the files that stay but what the schema
                # said of them.
                return FilesColumns(None, found, exact=False, covers=previous_covers)
            p.add("schema_statistics_asked", 1)
            described = files_described(stats_after)
            complete = all(file in described for file in stay) and all(
                file in described for file in new_files)

            still = None
            if complete:
                still = frozenset(
                    folded for folded, name in ((fold_column_name(str(name)), name) for name in previous)
                    if folded in certain or folded in system or shown.holds(name))

            # Columns the files hold and nothing lists: their names and types
            # are in the footers of the files that have them.
            sizes: dict = {}
            for resource in list(previous_resources or ()) + list(new_resources or ()):
                if isinstance(resource, dict) and resource.get("file"):
                    sizes[resource["file"]] = int(resource.get("file_size") or 0)
            resolved = True
            unlisted = shown.not_among(list(previous) + list(model_columns or ()) + list(written))
            if unlisted:
                resolved = self._columns_read_from_footers(
                    unlisted, stats_after, set(stay) | set(new_files), sizes, taken, found, p)
            if not previous_covers and not system <= taken and (stay or new_files):
                # The two columns the writer puts into every file are not in
                # the statistics, and a schema that was the frame of a write
                # without rows lacks one.  The footer of one file says
                # whether the table's files have them.
                smallest = min(stay + new_files, key=lambda f: (sizes.get(f, 0), f))
                for name, dtype in (columns_of_a_file(smallest, profiler=p) or {}).items():
                    folded = fold_column_name(str(name))
                    if folded in system and folded not in taken:
                        taken.add(folded)
                        found[str(name)] = str(dtype)
            covers = resolved and (previous_covers or complete)
            if not model_is_held:
                # (A system column is in every file the writer wrote.)
                model_is_held = all(
                    name in certain or name in system or shown.holds(name) for name in model)
            return self._schema_said(previous, model, FilesColumns(
                still, found, exact=covers and complete and model_is_held, covers=covers), p, say)
        except Exception as e:  # noqa: BLE001 - the schema keeps its columns, the write goes on
            logger.warning(say(f"the columns the table's files hold could not be worked out: {e!s}"))
            return FilesColumns()

    @staticmethod
    def _schema_said(previous: dict, model: set, held: FilesColumns, p, say) -> FilesColumns:
        """*held*, with what it changes about the schema counted and logged."""
        if held.still_held is not None:
            left = [name for name in previous
                    if fold_column_name(str(name)) not in held.still_held
                    and fold_column_name(str(name)) not in model]
            if left:
                p.add("schema_columns_left", len(left))
                logger.info(say(
                    f"schema: column(s) {left} are in none of the table's files any more "
                    f"and leave the schema"))
        if held.found:
            p.add("schema_columns_found", len(held.found))
            logger.info(say(
                f"schema: column(s) {list(held.found)} are in the table's files and were not "
                f"in the schema; added"))
        return held

    def _columns_read_from_footers(self, unlisted, stats_after, files_of_the_table: set, sizes: dict,
                                   taken: set, found: dict, p) -> bool:
        """Learn, from the footers of files that have them, the columns the
        statistics show as the leaves *unlisted* and no schema lists.

        Each column a read footer has and *taken* (names as a read compares
        them) lacks is put into *found* with its type, and into *taken*.
        Returns whether every leaf of *unlisted* was accounted for; one that
        was not (its files could not be read, or are beyond what one write
        reads, ``_SCHEMA_FOOTERS_MAX_*``) is left for a later write.
        """
        holders = files_showing(stats_after, unlisted)
        leaves_of: dict = {}
        for leaf, files in holders.items():
            for file in files:
                if file in files_of_the_table:
                    leaves_of.setdefault(file, set()).add(leaf)
        waiting = set(unlisted)
        read_files = 0
        read_bytes = 0
        failed: set = set()
        while waiting:
            # The smallest file that has a leaf still waiting.
            candidates = [file for file, leaves in leaves_of.items()
                          if file not in failed and leaves & waiting]
            if not candidates:
                break
            file = min(candidates, key=lambda f: (sizes.get(f, 0), f))
            size = sizes.get(file, 0)
            if read_files and (read_files >= self._SCHEMA_FOOTERS_MAX_FILES
                               or read_bytes + size > self._SCHEMA_FOOTERS_MAX_BYTES):
                break
            read_files += 1
            read_bytes += size
            columns = columns_of_a_file(file, profiler=p)
            if columns is None:
                failed.add(file)
                continue
            for name, dtype in columns.items():
                folded = fold_column_name(str(name))
                if folded not in taken:
                    taken.add(folded)
                    found[str(name)] = str(dtype)
            waiting -= leaves_of[file]
        return not waiting

    def prepare_operation(self, role_name: str, simple_name: str, operation: str = "write",
                          *, ttl_seconds: int = 86400) -> str:
        """Create an operation ID to save before a recoverable write or compaction."""
        _validate_table_name(simple_name, self.super_table.super_name)
        if operation not in ("write", "compact"):
            raise ValueError("operation must be 'write' or 'compact'")
        if type(ttl_seconds) is not int or ttl_seconds < 1:
            raise ValueError("ttl_seconds must be a positive integer")
        org, sup = self.super_table.organization, self.super_table.super_name
        if operation == "compact" and not self.catalog.leaf_exists(org, sup, simple_name):
            raise TableNotFoundError(org, sup, simple_name)
        check_write_access(super_name=sup, organization=org, role_name=role_name, table_name=simple_name)
        return self.catalog.prepare_operation(org, sup, simple_name, role_name.lower(), operation, ttl_seconds)

    def get_operation_receipt(self, role_name: str, simple_name: str, operation_id: str) -> dict:
        """Get the retained state and result of an operation under the caller's role."""
        _validate_table_name(simple_name, self.super_table.super_name)
        org, sup = self.super_table.organization, self.super_table.super_name
        try:
            check_write_access(super_name=sup, organization=org, role_name=role_name, table_name=simple_name)
            return self.catalog.get_operation_receipt(org, sup, simple_name, role_name.lower(), operation_id)
        except redis.RedisError:
            return {"operation_id": operation_id, "state": "unknown"}

    def _was_let_in(self, role_name, simple_name, progress: _CommitProgress) -> bool:
        """Whether a write that is refused now was made, or is being made, by an
        earlier call.

        A role can be limited between a write and its retry.  What was
        published before is answered from its receipt, or a job of several
        writes (a replace is a delete of every row and its appends) could not
        be finished and left the table empty.  An earlier call that is still at
        work (``pending``: it holds the table's lock) may publish yet, so the
        retry waits for the lock, as every retry does, and looks then.

        Raises ``PermissionError`` for a role that may not write to the table
        at all, and what Redis raises when it cannot be asked: an outage is to
        be retried, and is no refusal.
        """
        if progress.operation_id is None:
            return False
        org, sup = self.super_table.organization, self.super_table.super_name
        check_write_access(super_name=sup, organization=org, role_name=role_name, table_name=simple_name)
        receipt = self.catalog.get_operation_receipt(
            org, sup, simple_name, progress.role_name, progress.operation_id)
        return receipt["state"] in ("published", "no_op", "pending")

    def _no_op_receipt(self, simple_name, token, progress, fingerprint, result):
        if progress.operation_id is None:
            return result
        org, sup = self.super_table.organization, self.super_table.super_name
        progress.outcome = CommitOutcome.NOT_PUBLISHED
        recorded = self.catalog.complete_no_op(
            org, sup, simple_name, token, progress.operation_id, fingerprint, result,
        )
        return tuple(recorded) if isinstance(result, tuple) else recorded

    def write(self, role_name, simple_name, data, overwrite_columns, compression_level=1,
              newer_than=None, delete_only=False, lineage=None, *, operation_id=None):
        """
        Writes an Arrow table into the target SimpleTable with overlap handling.

        Monitoring is fully decoupled: we only enqueue a metric AFTER the lock is released.

        Args:
            lineage: Optional dict describing the upstream origin of this data.
                Stored as a JSON string in the monitoring stats for data lineage
                tracing.  Conventioned keys:

                    source_type     — "staging_ingest", "pipe_transform",
                                      "api_upload", "spark_job", "backfill",
                                      "manual"
                    source_id       — identifier of the upstream source
                    source_tables   — list of upstream table names
                    source_query    — SQL/transform that produced this data
                    staging_name    — staging area name (ingest path)
                    pipe_name       — pipe name (ingest path)
                    job_id          — batch job correlation id
                    run_id          — batch run correlation id
                    source_files    — list of upstream file paths/URIs
                    schema_version  — version tag of the incoming schema
                    tags            — free-form dict for filtering/grouping

        Save an ID from ``prepare_operation`` and pass it as ``operation_id``
        for recoverable retries with the same input.
        If an interruption reaches publication, call ``commit_outcome(error)``
        on the raised exception before retrying.
        """
        with _CommitProgress(operation_id, role_name) as progress:
            return self._write(role_name, simple_name, data, overwrite_columns,
                               compression_level, newer_than, delete_only, lineage, progress)

    def _write(self, role_name, simple_name, data, overwrite_columns, compression_level,
               newer_than, delete_only, lineage, progress: _CommitProgress):
        qid = str(uuid.uuid4())
        lp = lambda msg: f"[write][qid={qid}][super={self.super_table.super_name}][table={simple_name}] {msg}"

        t0 = time.time()
        t_last = t0
        profiler = Profiler()
        # Convenience view: top-level stages still indexed by the original
        # short names ("lock", "snapshot", "overlap", ...) so the existing
        # log line keeps working unchanged.
        timings = profiler.timings

        def mark(stage: str):
            nonlocal t_last
            now = time.time()
            timings[stage] = now - t_last
            t_last = now

        token = None
        released = False
        fingerprint = None
        result_tuple = None
        stats_payload = None
        output_error = None
        self.last_output_status = {
            "native": "pending", "secondary": "pending", "errors": [],
            "repair_path": self._output_repair_path(simple_name),
            "repair_recorded": False, "left_out": {},
        }

        try:
            logger.debug(lp(f"➡️ Starting write(overwrite_cols={overwrite_columns}, compression={compression_level}, newer_than={newer_than}, delete_only={delete_only})"))

            # --- Access control ------------------------------------------------
            refused = None
            try:
                check_write_access(
                     super_name=self.super_table.super_name,
                     organization=self.super_table.organization,
                     role_name=role_name,
                     table_name=simple_name,
                     keyed=bool(delete_only or overwrite_columns),
                )
            except PermissionError as error:
                if not self._was_let_in(role_name, simple_name, progress):
                    raise
                refused = error
            mark("access")
            refuse_a_pool_without_threads(f"A write to table '{simple_name}'")

            # --- Convert input -------------------------------------------------
            if delete_only:
                used = list(overwrite_columns or ()) + ([newer_than] if isinstance(newer_than, str) else [])
                uses_value = used.__contains__
            else:
                uses_value = lambda name: name not in (ROWID_COL, TIMESTAMP_COL)
            given = _as_a_frame(data, uses_value, delete_only=delete_only)
            empty_write = not delete_only and all(
                name in (ROWID_COL, TIMESTAMP_COL) for name in given.columns
            )
            dataframe: DataFrame = given if empty_write else _wide_whole_numbers_as_decimals(given)
            # The columns that came as 128-bit whole numbers.
            made_decimals = [] if dataframe is given else [
                name for name, dtype in given.schema.items() if dataframe.schema[name] != dtype]
            del given
            incoming_rows = dataframe.height
            incoming_columns = dataframe.width
            mark("convert")

            # --- Validate ------------------------------------------------------
            # Runs before __rowid__ reservation so invalid input never burns a
            # range of the per-table Redis id counter.
            self.validation(dataframe, simple_name, overwrite_columns, newer_than, delete_only)
            mark("validate")

            if progress.operation_id is not None:
                # Claim before allocating row IDs or staging files.
                org, sup = self.super_table.organization, self.super_table.super_name
                names = [name for name in dataframe.columns if uses_value(name)]
                fingerprint = _operation_fingerprint("write", {
                    "keys": list(overwrite_columns or ()), "newer_than": newer_than,
                    "delete_only": bool(delete_only), "compression_level": compression_level,
                    "lineage": _operation_lineage(lineage), "columns": incoming_columns,
                    "made_decimals": [name for name in made_decimals if uses_value(name)],
                }, dataframe.select(polars.selectors.by_name(*names)) if names else None)
                token = uuid.uuid4().hex
                token = self.catalog.acquire_simple_lock(org, sup, simple_name, ttl_s=30, timeout_s=60,
                                                         token=token, for_write=True)
                if not token:
                    raise TimeoutError(f"Could not acquire lock for simple '{simple_name}'")
                prior = self.catalog.claim_operation(
                    org, sup, simple_name, progress.role_name, "write", token, progress.operation_id, fingerprint,
                )
                if prior is not None:
                    self._require_replicas_of_the_first_call(simple_name, token, progress)
                    return tuple(prior)
                if refused is not None:
                    raise refused

            # System columns are populated by the writer. With no user
            # columns, an append has no data to publish.
            if empty_write:
                logger.info(lp("the frame has no user columns: nothing is written"))
                return self._no_op_receipt(simple_name, token, progress, fingerprint, (0, 0, 0, 0))

            # The row-ID allocation belongs to the same lake as the commit.
            # Lake teardown removes the counter and revokes existing leases.
            if token is None:
                token = uuid.uuid4().hex
                token = self.catalog.acquire_simple_lock(
                    self.super_table.organization, self.super_table.super_name, simple_name,
                    ttl_s=30, timeout_s=60, token=token, for_write=True,
                )
                if not token:
                    raise TimeoutError(f"Could not acquire lock for simple '{simple_name}'")
            mark("lock")

            # --- Assign table-unique __rowid__ --------------------------------
            # Reserve a contiguous block of ids from the per-table Redis
            # counter (INCRBY) so every inserted row gets a value unique
            # within the table, even across concurrent writers. Skipped for
            # delete_only writes, whose dataframe carries only delete-predicate
            # columns (no rows are inserted). with_columns overwrites any
            # caller-supplied __rowid__ so uniqueness is always enforced.
            start_rowid = 0
            if not delete_only and incoming_rows > 0:
                start_rowid = self.catalog.reserve_rowids(
                    self.super_table.organization,
                    self.super_table.super_name,
                    simple_name,
                    incoming_rows,
                )
                dataframe = dataframe.with_columns(
                    polars.int_range(
                        start_rowid, start_rowid + incoming_rows, dtype=polars.Int64
                    ).alias("__rowid__")
                )
            mark("rowid")

            # --- Inject __timestamp__ system column ---------------------------
            # Added to every non-delete write (drives the date-partitioned
            # layout and tight row-group zonemaps). Together with __rowid__ it
            # is hidden from query output by the read view's
            # ``EXCLUDE (__rowid__, __timestamp__)`` projection.
            #
            # System-owned, exactly like __rowid__ above: ALWAYS overwrite any
            # caller-supplied __timestamp__ instead of preserving it.  It is a
            # reserved internal column that is both the dedup ORDER BY key (newest
            # per key wins) and the source of the __p_year__/month/day partition
            # derivation (processing.py); letting a caller inject an arbitrary value
            # (wrong dtype, non-UTC, or chosen to game which row wins) would
            # silently corrupt partitioning and dedup.  ``newer_than`` is the
            # supported, explicit mechanism for caller-controlled conflict
            # resolution.
            table_config = self._get_table_config(simple_name)
            if not delete_only:
                dataframe = dataframe.with_columns(
                    polars.lit(datetime.now(timezone.utc)).alias("__timestamp__")
                )
            mark("dedup_ts")

            # --- Read last snapshot (via leaf pointer) ------------------------
            # Open, do not bootstrap.  Creating a table is a decision, not a
            # fallback: with the default ``create_if_missing=True`` any answer
            # of "no leaf" — including one invented by a swallowed Redis error
            # — silently materialised an empty snapshot over a live table and
            # returned success (AUDIT_BUGS C3).  ``leaf_exists`` now
            # propagates ``RedisError`` rather than answering ``False``, and
            # this call refuses to create, so the only way to reach the
            # bootstrap below is a catalog that positively reported the leaf
            # absent.
            # ``keep_leaf``: the entry read to open the table is the one the
            # snapshot is taken from two lines below, so the table lock is
            # held across a single read of it instead of an existence check
            # and a read (two round trips where there were four).
            try:
                simple_table = SimpleTable(
                    self.super_table, simple_name, create_if_missing=False,
                    keep_leaf=True,
                )
            except TableNotFoundError:
                # Explicit table creation: first write to a new name. Logged
                # because creating a table is a material event, not a detail.
                if delete_only:
                    # A delete of rows of a name that is no table has nothing
                    # to delete, and creates nothing.  It used to create the
                    # table first: an empty one, without a schema, which a
                    # read then refused ("No parquet files and no declared
                    # schema") where the name had been unknown.
                    logger.info(lp("table does not exist: a delete has nothing to delete, and creates none"))
                    return self._no_op_receipt(
                        simple_name, token, progress, fingerprint, (incoming_columns, 0, 0, 0),
                    )
                # The table comes into being with this write's commit, and
                # not before it.  It used to be created here, empty, and
                # taken back when the write failed: which a write cannot do
                # that has died, or that Redis has stopped answering, and the
                # empty table then stayed.  Nothing is stored for it now
                # until the snapshot is published (``at_first_commit``), so a
                # first write that fails, however it fails, leaves the name
                # as unknown as it found it.
                logger.info(lp("table does not exist → this write creates it with its commit (first write)"))
                simple_table = SimpleTable(
                    self.super_table, simple_name, create_if_missing=True,
                    at_first_commit=True,
                )
            # For a table that is to be created: the snapshot of a table
            # without files, and no path: it is in no file and was read from
            # no entry.  The commit then publishes over nothing only.
            built_from_no_table = getattr(simple_table, "to_be_created", False) is True
            last_simple_table, last_simple_table_path = simple_table.get_simple_table_snapshot()
            simple_table.refuse_if_shared("write to it")

            # --- A column the table's files hold as raw 128-bit numbers --------
            if made_decimals:
                _refuse_beside_raw_128_bit_numbers(last_simple_table, made_decimals)

            # --- Column types that cannot stand beside the table's -------------
            # Before anything compares or stores a value: a column whose
            # values fit the table's type exactly is of that type from here
            # on.  The statistics are loaded here instead of a little later,
            # when this write's own are added to them.  A delete stores
            # nothing: only its keys are looked at, and none is refused.
            type_conflicts: list = []
            if settings.SUPERTABLE_WRITE_TYPE_CHECK_ENABLED and (not delete_only or overwrite_columns):
                dataframe, type_conflicts = fit_to_the_table(
                    dataframe, last_simple_table,
                    lambda: load_stats(last_simple_table.get("stats_file"), allow_cache=True, profiler=profiler),
                    table_name=simple_name, only=set(overwrite_columns) if delete_only else None,
                    footer=lambda file: _footer_alone(self.super_table.storage, file),
                )
                if delete_only:
                    type_conflicts = []
                for conflict in type_conflicts:
                    # A keyed write can take the other type out of the table
                    # (asked once its rows are known), by keys that compare.
                    if not overwrite_columns or conflict.column in overwrite_columns:
                        raise ValueError(conflict.message)
                mark("column_types")

            # A delete with ``newer_than`` compares its versions in the
            # table's order, as an upsert does (see ``_version_order``).
            version_order, new_version_orders, saved_version_order = (
                (None, None, None) if delete_only and not newer_than else _version_order(
                    last_simple_table, dataframe, newer_than, delete_only=delete_only,
                ))
            # Whether the table's deletion vector is one this writer vouches
            # for (``processing.vector_is_vouched_for``): asked now, of the
            # snapshot as it was read.
            vector_vouched_for = vector_is_vouched_for(last_simple_table)
            self._warn_about_legacy_clients(simple_name, last_simple_table)
            # The version of the catalog entry that snapshot was read from: the
            # commit names it, and Redis publishes only over that very entry.
            base_entry_version = getattr(simple_table, "snapshot_entry_version", None)
            mark("snapshot")

            # --- Row ids above every id the table has handed out ---------------
            # The ids were reserved from the Redis counter before the lock.
            # The snapshot records the highest id ever reserved for the table,
            # and it is the table: a counter that is behind it (the key was
            # lost, evicted or restored from an older copy) hands out ids that
            # rows of the table already have.  Two rows with one id are one
            # row to the deletion vector, which knows rows by their id alone:
            # deleting either hides both.  So ids at or below the mark are not
            # used; a new range is reserved above it.  (A range can also be
            # below the mark for no fault at all, when another writer reserved
            # later and committed first.  It is given up the same way: which of
            # the two it is cannot be told from here.)
            #
            # A snapshot that records no mark (it was written before the mark
            # was, or a delete has since recorded 0 for it) says nothing about
            # the ids its rows have.  The counter was then believed as it was:
            # with the counter lost as well, the rows of an append were
            # numbered from 1 again, beside rows that had those ids, and the
            # delete of one hid the other.  The mark of such a table is taken
            # from what it holds, once: this write records it.
            if not delete_only and incoming_rows > 0:
                _mark = row_identity.snapshot_watermark(last_simple_table)
                if not _mark and (last_simple_table.get("resources")
                                  or tombstone_parts(last_simple_table.get("tombstone"))):
                    _held = self._greatest_rowid_held(last_simple_table, lp)
                    mark("rowid_mark_from_files")
                    if _held is not None:
                        _mark = max(_held, _mark or 0)
                        logger.info(lp(
                            f"the snapshot of '{simple_name}' records no row-id high-water mark; "
                            f"the greatest row id its files and deletion vector hold is {_mark}"
                        ))
                if _mark is not None and start_rowid <= _mark:
                    start_rowid, _behind = self._reserve_rowids_above(
                        simple_name, incoming_rows, _mark)
                    dataframe = dataframe.with_columns(
                        polars.int_range(
                            start_rowid, start_rowid + incoming_rows, dtype=polars.Int64
                        ).alias("__rowid__")
                    )
                    if _behind:
                        logger.warning(lp(
                            f"the row-id counter of '{simple_name}' was behind the "
                            f"table's high-water mark {_mark} and has been raised; "
                            f"this write's rows are numbered from {start_rowid}"
                        ))
                    else:
                        logger.debug(lp(
                            f"row ids reserved again above the high-water mark {_mark}: "
                            f"from {start_rowid}"
                        ))
                    mark("rowid_above_mark")

            # --- Detect overlaps ----------------------------------------------
            # The candidates are used below only when there are overwrite
            # columns to match on.  Without them the step still records its
            # counters, and no longer builds a set of every small file of the
            # table to throw it away.
            overlapping_files = find_overlapping_files(
                last_simple_table, dataframe, overwrite_columns, locking=None,
                table_config=table_config,
                profiler=profiler,
                want_candidates=bool(overwrite_columns),
            )
            mark("overlap")
            if overwrite_columns:
                _snap_files = len(last_simple_table.get("resources") or [])
                _cand = sum(1 for _, ov, _ in overlapping_files if ov)
                logger.debug(lp(
                    f"step[overlap]: {_cand}/{_snap_files} existing file(s) are overwrite "
                    f"candidates on {overwrite_columns} "
                    f"(snapshot has no per-file key stats → every file is suspect)"
                ))

            # --- Stats-driven file pruning (consumer 5a) ----------------------
            # Narrow the overwrite/delete candidate set using the external stats
            # artifact: drop files that provably hold none of the incoming keys.
            # Conservative — only removes files with zero possible matches, so
            # the tombstone result is identical to the unpruned path. The probe
            # is the in-memory dataframe range (df-probe): the file we are about
            # to write carries identical footer min/max, so comparing the df
            # range to the stored stats is equivalent to comparing footers,
            # without opening any file.
            # The table's statistics, for the pruning here and for the
            # matching below (which asks them whether the files agree about
            # the key's type before it lets DuckDB scan them).
            stored_stats_df = None
            unsafe_float_files = set()
            verified_float_columns: dict[str, list[str]] = {}
            # What the pruning met in the statistics for the key and version
            # columns: the matching asks the same of the same rows.
            stats_kinds_seen: dict = {}
            if overwrite_columns:
                incoming_types = {
                    name: dataframe.schema[name] for name in overwrite_columns if name in dataframe.columns
                }
                float_keys = {fold_column_name(name) for name, kind in incoming_types.items() if kind.is_float()}
                if float_keys:
                    unsafe_float_files = {
                        resource["file"] for resource in (last_simple_table.get("resources") or ())
                        if resource.get("file") and resource.get("float_statistics") != SAFE_FLOAT_STATISTICS
                        and not float_keys.issubset(resource.get(VERIFIED_FLOAT_KEY_COLUMNS) or ())
                    }
                    if unsafe_float_files:
                        # What this process has itself proved of these files
                        # in an earlier write, which may have published
                        # nothing to record it in (``processing``: "The float
                        # key columns of older files that were read and hold
                        # no NaN").  A file it clears is not read again, and
                        # this write records of it what it would have recorded
                        # had it read it.
                        for resource in last_simple_table.get("resources") or ():
                            file = resource.get("file")
                            if file not in unsafe_float_files:
                                continue
                            proved = proved_float_columns(file, resource.get("file_size"))
                            if proved and float_keys.issubset(
                                    {*proved, *(resource.get(VERIFIED_FLOAT_KEY_COLUMNS) or ())}):
                                unsafe_float_files.discard(file)
                                verified_float_columns[file] = sorted(float_keys)
                stats_file = last_simple_table.get("stats_file")
                if stats_file:
                    stored_stats_df = load_stats(stats_file, allow_cache=True, profiler=profiler)
                    legacy_names = legacy_file_candidates(last_simple_table, stored_stats_df)
                    if stored_stats_df is not None and stored_stats_df.height > 0:
                        probe = probe_ranges_from_df(dataframe, overwrite_columns)
                        _probe_desc = {
                            c: (f"{v[0]}[{v[1]}..{v[2]}]" if v else "unconstrained(null/unsupported)")
                            for c, v in probe.items()
                        }
                        before = len(overlapping_files)
                        overlapping_files = prune_overlapping_files_by_stats(
                            overlapping_files,
                            stored_stats_df,
                            probe,
                            profiler=profiler,
                            probe_kinds=probe_kinds_from_df(dataframe, probe),
                            incoming_types=incoming_types,
                            also_walk=[newer_than] if newer_than else None,
                            kinds_out=stats_kinds_seen,
                            rows_of={
                                r["file"]: r.get("rows")
                                for r in (last_simple_table.get("resources") or ()) if r.get("file")
                            },
                            never_ruled_out=legacy_names,
                            unsafe_float_files=unsafe_float_files,
                        )
                        pruned = before - len(overlapping_files)
                        logger.debug(lp(
                            f"step[stats-prune]: df-probe {_probe_desc} vs {stored_stats_df.height} "
                            f"stored stat row(s) → kept {len(overlapping_files)}/{before}, "
                            f"pruned {pruned} (no data file opened)"
                        ))
                        if pruned > 0:
                            logger.info(lp(f"stats pruning: skipped {pruned}/{before} candidate files"))
                    else:
                        logger.debug(lp(
                            "step[stats-prune]: stats artifact empty → no pruning, all candidates retained"
                        ))
                else:
                    legacy_names = legacy_file_candidates(last_simple_table, None)
                    logger.debug(lp(
                        "step[stats-prune]: snapshot has no stats_file → no pruning, all candidates retained"
                    ))
                mark("stats_prune")

            # --- A key column the table does not have ---------------------------
            _added_keys: list = []
            _all_incoming = dataframe
            if overwrite_columns:
                _match_nothing, _added_keys = _refuse_keys_the_table_lacks(
                    dataframe, overwrite_columns, newer_than, delete_only,
                    last_simple_table, stored_stats_df, simple_name)
                if _match_nothing:
                    overlapping_files = set()

            # File cache: kept for callers that look at it; a delete of every row
            # opens no file any more (see "delete-all" below).
            file_cache = {}

            # --- Overwrite resolution: stale-row filtering + delete-pair -------
            # identification in one DuckDB-pushdown probe over the overlapping
            # files (column projection, row-group skipping, ranged GETs, native
            # null-safe SEMI JOIN) instead of full-file polars reads.  Returns
            # the stale-filtered incoming df plus the (file, __rowid__) delete
            # pairs derived from the surviving keys; falls back to the polars
            # oracle on any probe/derive failure.  delete_only (no
            # overwrite_columns) is handled separately in the deletion block.
            resolved_delete_pairs = empty_delete_pairs()
            # The deletion vector is needed BEFORE stale filtering, not only for
            # the re-tombstone check further down: a deleted row is still in its
            # file, so its watermark would veto its own replacement
            # (AUDIT_BUGS M1).  Loaded here and reused there -- the same
            # cache-first load hoisted, not a second one -- and only when there
            # is a watermark to compute, so append/upsert/delete writes are
            # untouched.
            stale_dv_df = None
            if overwrite_columns and newer_than:
                _stale_dv_path = last_simple_table.get("tombstone")
                if _stale_dv_path:
                    stale_dv_df = load_tombstone(
                        _stale_dv_path, allow_cache=True, required=True,
                        profiler=profiler,
                    )
            if overwrite_columns:
                pre_filter_count = dataframe.height
                # Rows that match and have no row id cannot be named in the
                # deletion vector.  They are counted here and the write is
                # refused: passed over, a delete reported success with the row
                # still in the table, and an upsert left the old row beside
                # the new one.
                rows_without_rowid: list = []
                dataframe, resolved_delete_pairs = _resolved_or_refused(
                    simple_name,
                    incoming_df=dataframe,
                    overlapping_files=overlapping_files,
                    overwrite_columns=overwrite_columns,
                    newer_than_col=newer_than,
                    profiler=profiler,
                    dead_rowids=stale_dv_df,
                    without_rowid=rows_without_rowid,
                    statistics=stored_stats_df,
                    kinds_seen=stats_kinds_seen or None,
                    never_ruled_out=legacy_names,
                    version_order=version_order,
                    saved_version_order=saved_version_order,
                    unsafe_float_files=unsafe_float_files,
                    verified_float_columns=verified_float_columns if unsafe_float_files else None,
                )
                if rows_without_rowid:
                    raise RowsWithoutRowIdError(
                        self.super_table.organization, self.super_table.super_name,
                        simple_name, sum(int(n) for _file, n in rows_without_rowid),
                    )
                # Normalise at the boundary so everything downstream is a frame,
                # whatever shape the resolver handed back (it returns a frame;
                # a legacy caller or a test double may still return tuples).
                resolved_delete_pairs = as_delete_pairs(resolved_delete_pairs)
                if unsafe_float_files:
                    # What the matching proved of the older files it read is
                    # kept by the process too: a write whose rows are all
                    # stale ends below, with no snapshot to record it in.
                    remember_proved_float_columns(
                        {file: verified_float_columns[file] for file in unsafe_float_files
                         if file in verified_float_columns},
                        last_simple_table.get("resources"),
                    )
                mark("resolve_overwrite")
                _counts = profiler.counts
                _fallback = bool(_counts.get("overwrite_resolve_fallback"))
                # Neither ran when no candidate was left to look at: none at
                # all, or every one ruled out by its key values.
                _via = (
                    "polars-fallback" if _fallback
                    else "duckdb-pushdown" if _counts.get("probe_files")
                    else "nothing (no candidate file left)"
                )
                logger.debug(lp(
                    f"step[probe-resolve] via {_via}: "
                    f"matched {_counts.get('probe_rows_matched', _counts.get('delete_rows_matched', 0))} "
                    f"existing row(s) on {overwrite_columns} → "
                    f"{resolved_delete_pairs.height} (file,__rowid__) delete pair(s); "
                    f"{dataframe.height}/{pre_filter_count} incoming row(s) survive"
                ))
                if newer_than:
                    skipped = pre_filter_count - dataframe.height
                    if skipped > 0:
                        logger.info(lp(f"newer_than={newer_than}: skipped {skipped}/{pre_filter_count} stale rows"))
                    if dataframe.height == 0:
                        logger.info(lp("newer_than: all incoming rows are stale — skipping write"))
                        mark("newer_than")
                        total_columns = incoming_columns
                        result_tuple = self._no_op_receipt(
                            simple_name, token, progress, fingerprint, (total_columns, 0, 0, 0),
                        )
                        stats_payload = {
                            "query_id": qid,
                            "recorded_at": datetime.now(timezone.utc).isoformat(),
                            "organization": self.super_table.organization,
                            "super_name": self.super_table.super_name,
                            "role_name": role_name,
                            "table_name": simple_name,
                            "overwrite_columns": overwrite_columns,
                            "compression_level": compression_level,
                            "newer_than": newer_than,
                            "delete_only": delete_only,
                            "incoming_rows": incoming_rows,
                            "incoming_columns": incoming_columns,
                            "inserted": 0,
                            "deleted": 0,
                            "total_rows": 0,
                            "total_columns": total_columns,
                            "new_resources": 0,
                            "sunset_files": 0,
                            "skipped_stale": skipped,
                            "lineage": _safe_json(lineage or {}),
                            "duration": round(time.time() - t0, 6),
                            "timings": profiler.emit_timings(),
                            "counts": profiler.emit_counts(),
                        }
                        # Don't return here — fall through to finally (lock release)
                        # and the post-finally monitoring block.  Returning inside the
                        # try block would either skip monitoring or run it while the
                        # Redis data lock is still held.
                    else:
                        mark("newer_than")

            # --- Deletion-vector (tombstone) logic ----------------------------
            # Merge-on-read model: every write tombstones the __rowid__s of the
            # old matching rows (delete + upsert) and appends the incoming rows
            # as a brand-new immutable file — no in-place merge of old files.
            # The deletion-vector is carried forward and extended each write;
            # dead rows are physically dropped only at the compaction threshold.
            # Skip if early exit already set result_tuple (all rows were stale).
            if result_tuple is None:
                prev_tombstone_path = last_simple_table.get("tombstone")
                new_resources = []
                sunset_files = set()

                # The current deletion-vector, loaded once and only by a write
                # that needs it: to exclude already-tombstoned rows from this
                # write's deletes and, via prev_df, to extend the vector without
                # a second read (below, once the write is known to delete
                # anything), or to drain it (Phase A, which loads it when no
                # one has).  A write that deletes nothing and drains nothing
                # carries the pointer forward and never opens the vector: an
                # append from a process that had not written the table read
                # every part of it, under the table's lock, to use none.
                # required=True: a DV that exists but cannot be read must abort
                # the write, never be treated as empty — silently dropping the
                # carried-forward vector would resurrect previously deleted rows.
                # Cache-first: if this process wrote the table on a prior loop
                # iteration, the current deletion-vector is already in memory
                # (seeded below after the pointer is pinned), so this is a hit
                # with no storage round-trip.  required=True preserves the
                # carry-forward safety on a genuine miss (abort, never truncate).
                prev_dv_df = stale_dv_df
                # 1. Identify which existing rows this write deletes/replaces.
                #    overwrite_columns drives the anti-join key (delete + upsert);
                #    pure appends (no overwrite_columns) tombstone nothing.  The
                #    pairs were already derived (from the surviving keys) by the
                #    resolve_overwrite_writes probe above.  Pairs are a polars
                #    frame (__file__, __rowid__) all the way through.
                new_delete_pairs = empty_delete_pairs()
                # delete-all: no overwrite_columns.  Every file leaves the
                # table and the vector with them (below, once the vector's
                # pointer is in hand); no file is opened.  The rows used to
                # be tombstoned one by one, which read every file of the
                # table for its row ids and left in the table every row that
                # has none: the rows of files written before row ids were
                # still read after a delete of everything that reported
                # success.
                delete_all = bool(delete_only and not overwrite_columns)
                if overwrite_columns:
                    new_delete_pairs = as_delete_pairs(resolved_delete_pairs)

                # Never re-tombstone rows already in the deletion-vector.  The
                # overlap probe scans the *physical*
                # files, which still hold logically-deleted rows until
                # compaction; without this filter every write re-counts those
                # already-dead rows — inflating ``deleted`` and forcing a
                # needless tombstone rewrite even when nothing live was removed.
                # Excluding them makes ``deleted`` the true count of live rows
                # removed and lets unchanged writes carry the vector forward.
                #
                # A polars anti-join, NOT a Python set.  Building
                # ``set(prev_dv_df[...].to_list())` re-materialised the entire
                # deletion-vector as Python ints on every delete: measured 6.5x
                # growth in this stage as the vector approached its 1M-row
                # threshold, and 846ms vs 48ms against the anti-join on a 1M/100k
                # case.  Only run it when this write tombstones anything —
                # a pure append has no pairs to filter.
                dv_excluded = 0
                if (new_delete_pairs.height and prev_dv_df is None
                        and prev_tombstone_path):
                    prev_dv_df = load_tombstone(
                        prev_tombstone_path, allow_cache=True, required=True,
                        profiler=profiler)
                if (new_delete_pairs.height and prev_dv_df is not None
                        and ROWID_COL in prev_dv_df.columns):
                    dv_excluded = prev_dv_df.height
                    new_delete_pairs = new_delete_pairs.join(
                        prev_dv_df.select(ROWID_COL), on=ROWID_COL, how="anti",
                    )
                if _added_keys and new_delete_pairs.height and _one_key_takes_several_rows(
                        new_delete_pairs, dataframe, overwrite_columns, _added_keys, simple_name):
                    new_delete_pairs, dataframe = empty_delete_pairs(), _all_incoming
                deleted = new_delete_pairs.height
                if delete_all:
                    # Every row the table has: the rows of its files, less the
                    # ones of them the vector already hides.  That is not the
                    # vector's height: a pair that names a file the table no
                    # longer lists hides no row of it
                    # (``rows_the_vector_hides``).
                    _hidden = int(last_simple_table.get("tombstone_rows", 0) or 0)
                    if _hidden and prev_tombstone_path:
                        if prev_dv_df is None:
                            prev_dv_df = load_tombstone(
                                prev_tombstone_path, allow_cache=True, required=True,
                                profiler=profiler)
                        _hidden = rows_the_vector_hides(
                            prev_dv_df, last_simple_table.get("resources") or [], profiler=profiler)
                    deleted = max(0, sum(
                        int(r.get("rows") or 0)
                        for r in (last_simple_table.get("resources") or [])
                        if isinstance(r, dict)
                    ) - _hidden)
                if type_conflicts:
                    # A keyed write may bring a column in another type when
                    # it takes out every row of the files that hold the old
                    # one: known now, and before anything is written.
                    _refuse_types_left_beside(
                        type_conflicts, last_simple_table, new_delete_pairs, prev_dv_df)
                mark("identify_deletes")
                logger.debug(lp(
                    f"step[deletes]: tombstoning {deleted} live row(s) this write "
                    f"(excluded {dv_excluded} row(s) already in the deletion-vector)"
                ))

                # 2. + 3.  Write the incoming rows as a new data file (insert/
                #    upsert side) AND carry-forward/extend the deletion-vector
                #    tombstone file.  These two object-store PUTs are independent:
                #    neither reads the other's output and they write to disjoint
                #    dirs (data/ vs tombstone/), so they run concurrently to
                #    overlap the two round-trips.  delete_only carries only
                #    predicate columns → nothing to insert.  No new deletes →
                #    build_tombstone reuses the previous file (combined_df=None).
                #
                #    Profiler is NOT thread-safe, so each branch records into its
                #    own sub-profiler which the parent merges after the join;
                #    each branch also measures its own wall time so the per-phase
                #    monitoring timings stay meaningful despite the overlap.
                #    Footers of files written via the write_bytes path are captured
                #    in footer_md_cache so stats extraction (step 6) reuses them
                #    instead of re-downloading each freshly-written file.
                footer_md_cache = {}
                tombstone_dir = os.path.join(simple_table.simple_dir, "tombstone")
                do_insert = (not delete_only and dataframe.height > 0)
                if do_insert and last_simple_table.get("resources"):
                    suffixes = [name for name in dataframe.columns if name.startswith("__")
                                and is_suffixed_system_column(name)]
                    if suffixes:
                        files_kept_for_their_names(last_simple_table, stored_stats_df, (),
                                                  profiler=profiler, incoming_suffixes=suffixes)

                def _write_data_branch():
                    sub = Profiler()
                    t = time.perf_counter()
                    write_parquet_and_collect_resources(
                        write_df=dataframe,
                        overwrite_columns=[],
                        data_dir=simple_table.data_dir,
                        new_resources=new_resources,
                        compression_level=compression_level,
                        profiler=sub,
                        footer_md_out=footer_md_cache,
                        # A small upsert file is known to this process by the
                        # keys it holds, so its later upserts need not read it.
                        key_columns=overwrite_columns,
                    )
                    return sub, time.perf_counter() - t

                def _write_tombstone_branch():
                    sub = Profiler()
                    t = time.perf_counter()
                    tp, cdf = build_tombstone_file(
                        tombstone_dir=tombstone_dir,
                        prev_tombstone_path=prev_tombstone_path,
                        new_pairs=new_delete_pairs,
                        compression_level=compression_level,
                        profiler=sub,
                        prev_df=prev_dv_df,
                    )
                    return tp, cdf, sub, time.perf_counter() - t

                if do_insert:
                    with ThreadPoolExecutor(max_workers=2) as _ex:
                        # In copies of this context: what each branch
                        # stores is listed as this write's (FILES_MADE).
                        _f_data = _ex.submit(copy_context().run, _write_data_branch)
                        _f_tomb = _ex.submit(copy_context().run, _write_tombstone_branch)
                        # .result() re-raises in the parent: a failure in either
                        # PUT aborts the write before any snapshot commit, exactly
                        # as the former sequential path did (an orphaned immutable
                        # file no snapshot references is harmless garbage).
                        data_sub, data_secs = _f_data.result()
                        tombstone_path, combined_tombstone_df, tomb_sub, tomb_secs = (
                            _f_tomb.result()
                        )
                    profiler.merge(data_sub)
                    profiler.merge(tomb_sub)
                    inserted = dataframe.height
                else:
                    tombstone_path, combined_tombstone_df, tomb_sub, tomb_secs = (
                        _write_tombstone_branch()
                    )
                    profiler.merge(tomb_sub)
                    data_secs = 0.0
                    inserted = 0

                # Assign the two per-phase timings from each branch's own measured
                # wall time (they overlapped, so the serial mark() deltas would
                # misattribute the time), then advance the mark() baseline.
                timings["write_parquet"] = data_secs
                timings["build_tombstone"] = tomb_secs
                t_last = time.time()
                logger.debug(lp(
                    f"step[write]: appended {inserted} incoming row(s) as {len(new_resources)} "
                    f"new immutable file(s) (no existing data file rewritten)"
                ))

                # Track the live deletion-vector row count so meta reads can
                # deduct dead rows from the physical resource row totals.
                # New deletes → combined_tombstone_df is the full deduped DV
                # (exact count); pure carry-forward → reuse the previous count.
                tombstone_rows = (
                    combined_tombstone_df.height
                    if combined_tombstone_df is not None
                    else int(last_simple_table.get("tombstone_rows", 0) or 0)
                )
                if delete_all:
                    sunset_files |= {
                        r.get("file") for r in (last_simple_table.get("resources") or [])
                        if isinstance(r, dict) and r.get("file")
                    }
                    tombstone_path, combined_tombstone_df, tombstone_rows = None, None, 0
                logger.debug(lp(
                    f"step[tombstone]: deletion-vector now {tombstone_rows} row(s) "
                    f"({'rewritten' if combined_tombstone_df is not None else 'carried forward unchanged'})"
                ))

                # 3b. Eager reclamation of fully-dead files.  Any existing data
                #     file whose every physical row is now tombstoned is 100%
                #     dead: drop it from the snapshot for free (no rewrite) and
                #     remove its rowids from the vector.  Without this, fully
                #     deleted files linger until the compaction threshold,
                #     bloating the snapshot and getting re-scanned by every later
                #     overwrite probe.  Only runs when the vector changed this
                #     write (combined_tombstone_df is not None) — a carry-forward
                #     can create no newly-dead file.
                #     Cheap pre-check first: a file can only be fully dead if the
                #     vector holds at least as many rows as the smallest live
                #     file has.  Comparing two integers skips the group_by over
                #     the ENTIRE vector that this otherwise runs on every single
                #     delete — measured 2.68x growth with vector size for an
                #     outcome that, on a spread-out delete workload, is almost
                #     never reached.
                _live = [
                    int(r.get("rows") or 0)
                    for r in (last_simple_table.get("resources") or [])
                    if isinstance(r, dict) and int(r.get("rows") or 0) > 0
                ]
                _reclaim_possible = (
                    combined_tombstone_df is not None
                    and bool(_live)
                    and combined_tombstone_df.height >= min(_live)
                )
                # A file whose leaving would show a value of another file
                # under another name stays with its vector pairs, as a drain
                # keeps it (files_kept_for_their_names).
                _kept_for_names: set = set()
                # What each file the maintenance below writes was written
                # from: it takes that file's place in the table's list
                # (``SimpleTable.update``).
                _placed: dict = {}
                # None of the maintenance from here on ends the write.
                upkeep = _Upkeep(
                    simple_table.storage, simple_table.simple_dir,
                    (last_simple_table.get("stats_file"), last_simple_table_path),
                    (footer_md_cache, _placed), profiler, lp)
                if _reclaim_possible:
                    def _keep(dead, _found=_kept_for_names, _dv=combined_tombstone_df):
                        kept = files_kept_for_their_names(last_simple_table, stored_stats_df, dead,
                                                          _dv, profiler=profiler)
                        _found.update(kept)
                        return kept
                    reclaimed_files, reclaimed_tomb_path, reclaimed_dv = (
                        upkeep.run(
                            "taking fully deleted files out of the table", reclaim_fully_dead_files,
                            resources=last_simple_table.get("resources") or [],
                            combined_dv=combined_tombstone_df,
                            tombstone_dir=tombstone_dir,
                            compression_level=compression_level,
                            profiler=profiler,
                            named_by_this_write=new_delete_pairs,
                            names_are_true=vector_vouched_for,
                            keep=_keep,
                        ) or (set(), None, None)
                    )
                    if reclaimed_files:
                        sunset_files |= reclaimed_files
                        # Reclaim rewrites the vector whole, so it becomes one part.
                        tombstone_path = ([reclaimed_tomb_path]
                                          if reclaimed_tomb_path else None)
                        combined_tombstone_df = reclaimed_dv
                        tombstone_rows = (
                            reclaimed_dv.height if reclaimed_dv is not None else 0
                        )
                        logger.info(lp(
                            f"reclaimed {len(reclaimed_files)} fully-deleted "
                            f"file(s); deletion-vector now {tombstone_rows} rows"
                        ))
                for conflict in type_conflicts:
                    # The files all of whose rows went stayed in the table
                    # (for their names): their type did too.
                    if not conflict.files <= sunset_files:
                        raise ValueError(conflict.message)
                mark("reclaim_dead_files")

                # 4. Threshold compaction (two triggers, same physical step):
                #      (a) the deletion-vector grew past max_tombstone_rows, or
                #      (b) the small files tripped the auto-compaction gate.
                #    Both must FIRST physically drop tombstoned rows (Phase A)
                #    and only THEN merge small files (Phase B): compact_resources
                #    rewrites data files WITHOUT consulting the deletion-vector,
                #    so sunsetting a vector-referenced file would orphan its dead
                #    rows (hidden on read, never reclaimable).  Draining first
                #    guarantees Phase B only ever sees vector-free survivors.
                post_write_resources = (
                    [r for r in (last_simple_table.get("resources") or [])
                     if r.get("file") not in sunset_files]
                    + new_resources
                )
                # Not counted: the small files the last merge selected and
                # could not merge with any other (they agree with none about
                # their columns' types).  Counted, they would open the gate on
                # every write, for a merge that has nothing to merge.
                _left_alone = files_left_alone_by_a_merge(simple_table.data_dir)
                _countable = (
                    [r for r in post_write_resources if r.get("file") not in _left_alone]
                    if _left_alone else post_write_resources)
                compaction_gate = should_compact_small_files(_countable, table_config)
                # Where the statistics say what every small file's columns
                # are, the files that may be merged with one another are a
                # group, and each group is asked for itself whether it has
                # gathered enough (``small_file_groups``): a file no other
                # may be merged with opens no gate, and files of two kinds
                # are not merged before either kind has a file's worth.
                # This is what a process knows that has merged nothing yet
                # (one that makes a single write knows nothing else).  It is
                # asked only when the gate would open: the statistics are
                # then read here instead of a little later, when this
                # write's own are added to them.
                _merge_stats = stored_stats_df
                _told_apart = False
                if compaction_gate:
                    try:
                        if _merge_stats is None and last_simple_table.get("stats_file"):
                            _merge_stats = load_stats(
                                last_simple_table.get("stats_file"), allow_cache=True, profiler=profiler)
                        _groups = small_file_groups(
                            _countable, table_config, _merge_stats, footers=footer_md_cache)
                    except Exception as e:  # noqa: BLE001 - only how often a merge is tried
                        logger.debug(lp(f"the small files were not told apart beforehand: {e}"))
                        _groups = None
                    if _groups is not None:
                        _told_apart = True
                        compaction_gate = bool(groups_to_merge(_groups, table_config))
                        if not compaction_gate:
                            profiler.add("compact_gate_no_group_has_enough", 1)
                # The pairs of a file kept for its names are not counted: no
                # drain takes them out, and counted they would start one at
                # every later delete.
                _pairs_kept = (
                    combined_tombstone_df.filter(
                        polars.col(TOMBSTONE_FILE_COL).is_in(list(_kept_for_names))).height
                    if _kept_for_names and combined_tombstone_df is not None else 0
                )
                tombstone_threshold_hit = (
                    combined_tombstone_df is not None
                    and combined_tombstone_df.height - _pairs_kept >= _max_tombstone_rows(table_config)
                )
                # Maintenance that failed in an earlier write is not tried
                # again by each one after it.
                if last_simple_table.get(MAINTENANCE_WAIT_KEY) and (compaction_gate or tombstone_threshold_hit):
                    if compaction_gate and _maintenance_waits(
                            last_simple_table, "small_files", count_small_files(post_write_resources, table_config)):
                        compaction_gate = False
                        profiler.add("maintenance_waits", 1)
                    if tombstone_threshold_hit and _maintenance_waits(
                            last_simple_table, "tombstone_rows", tombstone_rows):
                        tombstone_threshold_hit = False
                        profiler.add("maintenance_waits", 1)

                # Snapshot the shared I/O counters BEFORE the compaction phases so
                # the reads/writes they perform can be attributed precisely (the
                # incoming-data write already ran above, so any delta below is
                # purely compaction).  Trackers default to "phase did not run".
                _cio_files0 = profiler.counts.get("files_written", 0)
                _cio_bw0 = profiler.counts.get("bytes_written", 0)
                _cio_fr0 = profiler.counts.get("files_read", 0)
                _cio_br0 = profiler.counts.get("bytes_read", 0)
                _live_before = len(post_write_resources)
                _tomb_phase_ran = False
                _drained_this_write = False
                _tomb_removed = 0
                _tomb_files_touched = 0
                _tomb_files_written = 0
                _tomb_files_total = 0
                _comp_considered = 0
                _comp_files_written = 0
                _comp_rows = 0

                # Phase A — drain the deletion-vector when either trigger fires
                # and a vector is actually live (freshly built this write OR
                # carried forward from a prior one).
                _unread: set = set()
                if tombstone_threshold_hit or compaction_gate:
                    dv_to_drain = combined_tombstone_df
                    if dv_to_drain is None and tombstone_path:
                        # Pure carry-forward: the pointer is unchanged, so the
                        # live vector is the one this write found.  It is in
                        # hand when the write had pairs to check against it
                        # (and found them all tombstoned already) or a
                        # newer_than to compute; otherwise it is loaded here,
                        # from this process's memory when it wrote the table
                        # last.  required: every part, or no drain — and no
                        # merge after it of files the vector still names.
                        if prev_dv_df is None:
                            prev_dv_df = upkeep.run(
                                "loading the deletion vector", load_tombstone,
                                tombstone_path, allow_cache=True, required=True,
                                profiler=profiler)
                        dv_to_drain = prev_dv_df
                    # Small files that are to be merged need their own dead
                    # rows taken out, and no other file's.  The whole vector
                    # used to be drained for them: a hundred small upserts,
                    # and the next one copied every large file that had one
                    # dead row.  The other files' pairs stay in the vector
                    # until it has grown to max_tombstone_rows.
                    _whole_dv, _not_asked = dv_to_drain, None
                    if (dv_to_drain is not None and not tombstone_threshold_hit
                            and TOMBSTONE_FILE_COL in dv_to_drain.columns):
                        # Small as stored and a gigabyte decoded, as the
                        # merges of an older release left them: found out
                        # first, for the drain reads a file whole.
                        _in_dv = set(dv_to_drain.get_column(TOMBSTONE_FILE_COL).unique().to_list())
                        _to_drain = [r for r in small_files(post_write_resources, table_config) if r["file"] in _in_dv]
                        measure_small_files(_to_drain, table_config, kinds_for_merging(
                            _merge_stats, [r["file"] for r in _to_drain], footers=footer_md_cache), profiler)
                        _in_small = polars.col(TOMBSTONE_FILE_COL).is_in(
                            [r["file"] for r in small_files(post_write_resources, table_config)]
                        ).fill_null(False)
                        _not_asked = dv_to_drain.filter(~_in_small)
                        dv_to_drain = dv_to_drain.filter(_in_small)
                    if dv_to_drain is not None and dv_to_drain.height > 0:
                        # footer_md_out: the footers of the files both phases
                        # write join the incoming file's in footer_md_cache, so
                        # step 6 and the schema below read none of them back.
                        # Each was fetched whole for step 6, and once more for
                        # the schema when files were merged, under this lock.
                        _not_drained: list = []

                        def _drain():
                            drained = compact_tombstones(
                                snapshot=last_simple_table,
                                tombstone_df=dv_to_drain,
                                data_dir=simple_table.data_dir,
                                compression_level=compression_level,
                                table_config=table_config,
                                profiler=profiler,
                                footer_md_out=footer_md_cache,
                                left_out=_not_drained,
                                placed=_placed,
                                unread=_unread,
                            )
                            # The vector is consumed, apart from the pairs whose
                            # rows were not where it said: those stay the table's
                            # vector, or the rows come back (undrained_vector).
                            return (*drained, *undrained_vector(
                                _not_drained, tombstone_dir, compression_level,
                                profiler=profiler, drained=_whole_dv,
                                pointer=tombstone_path,
                                earlier=prev_dv_df, earlier_pointer=prev_tombstone_path,
                                not_asked=_not_asked))

                        _named = (set(dv_to_drain.get_column(TOMBSTONE_FILE_COL).unique().to_list())
                                  if TOMBSTONE_FILE_COL in dv_to_drain.columns else set())
                        drained = upkeep.run("draining the deletion vector", _drain, rewrites=sum(
                            int(r.get("file_size") or 0) for r in (last_simple_table.get("resources") or [])
                            if r.get("file") in _named))
                        if drained is not None:
                            removed, tomb_new, tomb_sunset, tombstone_path, combined_tombstone_df = drained
                            new_resources.extend(tomb_new)
                            sunset_files |= tomb_sunset
                            tombstone_rows = (
                                combined_tombstone_df.height
                                if combined_tombstone_df is not None else 0
                            )
                            _drained_this_write = True
                            _tomb_phase_ran = True
                            _tomb_removed = removed
                            _tomb_files_touched = len(tomb_sunset)
                            _tomb_files_written = len(tomb_new)
                            # Distinct files named in the deletion-vector — set by
                            # compact_tombstones this call (one call per write).
                            _tomb_files_total = int(
                                profiler.counts.get("tombstone_files_total", 0)
                            )
                            logger.info(lp(
                                f"tombstone compaction removed {removed} rows "
                                f"from {len(tomb_sunset)} files"
                            ))

                # 5. Pin the (carried-forward / new / cleared) tombstone pointer
                #    and its row count.
                last_simple_table["tombstone"] = tombstone_path
                last_simple_table["tombstone_rows"] = tombstone_rows
                # This write added only pairs of its own to the vector, each
                # naming the file its row was read from: the vector is
                # vouched for as it was before.
                mark_the_vector(last_simple_table, vector_vouched_for)
                # Seed the in-process cache so the NEXT write's carry-forward read
                # (prev_dv_df above) is a pure memory hit.  The frame is the fresh
                # build/reclaim result when this write changed the vector, else the
                # already-loaded prev frame for a pure carry-forward.  No-op when
                # the vector was fully consumed this write (tombstone_path is None).
                cache_tombstone(
                    tombstone_path,
                    combined_tombstone_df if (combined_tombstone_df is not None
                                              or _drained_this_write) else prev_dv_df,
                )
                mark("compact_tombstones")

                # Phase B — auto small-file compaction.  Merge the accumulated
                # small files (existing survivors + the file just written) once
                # the gate is open so the file count stays bounded.  The vector
                # was drained above, so every surviving file is safe to sunset.
                # Result folds into the SAME snapshot commit below (new_resources
                # / sunset_files feed build_stats and simple_table.update).
                compaction_ran = False
                _comp_left = 0
                if compaction_gate and upkeep.failed is None:
                    live_resources = [
                        r for r in (last_simple_table.get("resources") or [])
                        if r.get("file") not in sunset_files
                    ]
                    live_resources += [
                        r for r in new_resources if r.get("file") not in sunset_files
                    ]
                    # A file the vector still names is not merged: its dead
                    # rows would go on into a file no pair names.
                    _live_dv = combined_tombstone_df if (
                        combined_tombstone_df is not None or _drained_this_write) else prev_dv_df
                    _still_named = (set(_live_dv.get_column(TOMBSTONE_FILE_COL).unique().to_list())
                                    if _live_dv is not None else set())
                    _set_aside = [r.get("file") for r in small_files(live_resources, table_config)
                                  if r.get("file") in _still_named] if _still_named else []
                    if _set_aside:
                        live_resources = [r for r in live_resources if r.get("file") not in _still_named]
                    # Not every small file, every time.  A merge the file
                    # count triggered writes a file that is small again, so
                    # taking it into each later merge read and rewrote it,
                    # bigger every time: each row rewritten five times and
                    # merges growing to 0.9 s over 1,400 small appends.  The files
                    # that are a large share of the merge are left for a later
                    # write (select_small_files_to_merge).
                    to_merge = select_small_files_to_merge(
                        live_resources, table_config)
                    if _told_apart:
                        # Group by group: the groups that have enough, each
                        # selected from as a table is.  (Asked again: the
                        # drain above may have written files anew.)
                        try:
                            _groups = small_file_groups(
                                live_resources, table_config, _merge_stats, footers=footer_md_cache)
                        except Exception as e:  # noqa: BLE001
                            logger.debug(lp(f"the small files were not told apart beforehand: {e}"))
                            _groups = None
                        if _groups is not None:
                            _chosen = {
                                r.get("file")
                                for group in groups_to_merge(_groups, table_config)
                                for r in select_small_files_to_merge(group, table_config)}
                            to_merge = [r for r in live_resources if r.get("file") in _chosen]
                    _comp_left = max(0, count_small_files(
                        live_resources, table_config) - len(to_merge))
                    # What each of them is, where the statistics (and the
                    # footers of the files this write wrote) say it of all:
                    # the merge then reads no file it has nothing to merge
                    # with, and takes files of one kind together.
                    merged = upkeep.run(
                        "merging small files", compact_resources,
                        rewrites=sum(int(r.get("file_size") or 0) for r in to_merge),
                        snapshot={"resources": to_merge},
                        data_dir=simple_table.data_dir,
                        compression_level=compression_level,
                        table_config=table_config,
                        small_only=True,
                        profiler=profiler,
                        footer_md_out=footer_md_cache,
                        kinds=kinds_for_merging(
                            _merge_stats, [r.get("file") for r in to_merge], footers=footer_md_cache),
                        placed=_placed,
                    )
                    considered, comp_rows, comp_new, comp_sunset = merged or (0, 0, [], set())
                    if merged is not None:
                        remember_files_left_alone(simple_table.data_dir, _set_aside + [
                            r.get("file") for r in to_merge if r.get("file") not in comp_sunset])
                    if comp_new or comp_sunset:
                        _comp_considered = considered
                        _comp_files_written = len(comp_new)
                        _comp_rows = comp_rows
                        sunset_files |= comp_sunset
                        # A file written above (incoming or tombstone survivor)
                        # may have been re-merged here; drop any new_resources
                        # entry that is now sunset so the snapshot never lists a
                        # file as both live and gone.
                        new_resources = [
                            r for r in (new_resources + comp_new)
                            if r.get("file") not in sunset_files
                        ]
                        compaction_ran = True
                        logger.info(lp(
                            f"auto-compaction merged {considered} small files "
                            f"into {len(comp_new)} file(s) ({comp_rows} rows)"
                        ))
                mark("compact_small")
                if compaction_gate or tombstone_threshold_hit:
                    # What was tried here and not done waits; what was done
                    # does not any more.
                    _wait = dict(last_simple_table.pop(MAINTENANCE_WAIT_KEY, None) or {})
                    if compaction_gate:
                        _wait.pop("small_files", None)
                        if upkeep.failed is not None:
                            _wait["small_files"] = count_small_files(
                                [r for r in (last_simple_table.get("resources") or [])
                                 if r.get("file") not in sunset_files] + new_resources, table_config)
                    if tombstone_threshold_hit:
                        _wait.pop("tombstone_rows", None)
                        # The rows of a file that cannot be read can keep the
                        # vector full: not every write drains the others for it.
                        if _unread or not _drained_this_write:
                            _wait["tombstone_rows"] = int(tombstone_rows)
                    if _wait:
                        last_simple_table[MAINTENANCE_WAIT_KEY] = _wait

                # Precise, single-line attribution of the compaction work done
                # INSIDE this write: which gate fired, what each phase touched,
                # and the I/O it cost.  Only emitted when a phase actually ran so
                # ordinary writes stay quiet.  This is the line that makes a
                # "compaction happened during the write" visible at a glance.
                if _tomb_phase_ran or compaction_ran:
                    _final_live = len(
                        [r for r in (last_simple_table.get("resources") or [])
                         if r.get("file") not in sunset_files]
                        + [r for r in new_resources
                           if r.get("file") not in sunset_files]
                    )
                    _triggers = []
                    if tombstone_threshold_hit:
                        _triggers.append("tombstone_threshold")
                    if compaction_gate:
                        _triggers.append("small_file_gate")
                    _cio_files = profiler.counts.get("files_written", 0) - _cio_files0
                    _cio_bw = profiler.counts.get("bytes_written", 0) - _cio_bw0
                    _cio_fr = profiler.counts.get("files_read", 0) - _cio_fr0
                    _cio_br = profiler.counts.get("bytes_read", 0) - _cio_br0
                    logger.info(lp(
                        "compaction during write "
                        f"[trigger={'+'.join(_triggers) or 'none'}]: "
                        f"tombstone phase removed {_tomb_removed} row(s) from "
                        f"{_tomb_files_touched}/{_tomb_files_total} deletion-vector file(s), "
                        f"wrote {_tomb_files_written} file(s); "
                        f"small-file phase merged {_comp_considered} small file(s) -> "
                        f"{_comp_files_written} file(s) ({_comp_rows} row(s)); "
                        + (f"{_comp_left} small file(s) left for a later merge; "
                           if _comp_left else "")
                        + f"large files left untouched; live files {_live_before} -> {_final_live}; "
                        f"compaction io: read {_cio_fr} file(s)/{_cio_br / 1048576:.1f} MiB, "
                        f"wrote {_cio_files} file(s)/{_cio_bw / 1048576:.1f} MiB"
                    ))

                # 6. Carry forward + extend the external column-statistics parquet.
                #    Read the footers of the newly written data files, drop the
                #    rows of any sunset file, and append the new ones. No new
                #    files and nothing sunset → reuse the previous stats file.
                stats_dir = os.path.join(simple_table.simple_dir, "stats")
                new_data_files = [
                    r.get("file") for r in new_resources
                    if isinstance(r, dict) and r.get("file")
                ]
                new_stats_rows = extract_stats_rows(
                    new_data_files, profiler=profiler, footer_md_cache=footer_md_cache
                )
                # A write goes on describing the files an earlier one left
                # without statistics, where the snapshot says there are some.
                _not_described: list = []
                stats_path, combined_stats_df = build_stats_file(
                    stats_dir=stats_dir,
                    prev_stats_path=last_simple_table.get("stats_file"),
                    new_rows=new_stats_rows,
                    removed_files=sunset_files,
                    compression_level=compression_level,
                    profiler=profiler,
                    surviving=lambda: self._files_that_stay(last_simple_table, sunset_files),
                    fill=statistics_are_to_be_filled(last_simple_table),
                    left_out=_not_described,
                )
                record_files_not_described(last_simple_table, _not_described[-1] if _not_described else None)
                stats_rows = (
                    combined_stats_df.height
                    if combined_stats_df is not None
                    else int(last_simple_table.get("stats_rows", 0) or 0)
                )
                last_simple_table["stats_file"] = stats_path
                last_simple_table["stats_rows"] = stats_rows
                # Seed the in-process cache so the next read (this process's next
                # overwrite/delete or query) needs no storage round-trip.
                if combined_stats_df is not None:
                    cache_stats(stats_path, combined_stats_df)
                mark("build_stats")

                total_rows = inserted
                # Logical (user-facing) width: the injected __rowid__/__timestamp__
                # system columns are hidden from query output, so they are not
                # counted here.
                total_columns = incoming_columns

                # --- Update snapshot on storage -----------------------------------
                # Build effective lineage — auto-generate if caller didn't provide
                eff_lineage = lineage if lineage and isinstance(lineage, dict) else {}
                if not eff_lineage:
                    eff_lineage = {
                        "source_type": "delete" if delete_only else "write",
                        "role_name": role_name,
                        "overwrite_columns": overwrite_columns or [],
                        "delete_only": delete_only,
                        "incoming_rows": incoming_rows,
                        "incoming_columns": incoming_columns,
                        "write_id": qid,
                    }

                # Schema policy: only true update paths change the snapshot
                # schema.  A delete-only write must preserve the previous
                # snapshot's schema because the incoming `dataframe` only
                # carries the delete-predicate columns — passing it as
                # model_df would shrink schema / schemaString to that partial
                # shape even though all parquet files still have full schema.
                # See docs/03_data_model.md "Schema behavior".
                #
                # A write that brings rows records its frame's columns, as
                # the frame types them, and beside them the columns the
                # table's other files hold (``_columns_the_files_hold``).
                # Its frame was all of the schema: a write whose frame
                # lacked a column that older files have made that column
                # unreadable by name ("Missing required column(s)"), while
                # SELECT * still returned it.
                #
                # A delete-only write that merged files on its way records,
                # as before, the columns of the files it wrote beside the
                # ones the schema had (keep_columns).
                if delete_only:
                    _model_told: dict = {}
                    schema_model_df = (
                        self._build_compact_model_df(
                            new_resources, last_simple_table,
                            footer_md_cache=footer_md_cache, told=_model_told,
                        ) if compaction_ran else None
                    )
                    # Every column it listed stays listed.  It still lists
                    # every column the files hold when it did (a delete
                    # brings none, and what a drain or a merge wrote holds
                    # what the files it was written from held), and no other
                    # when it did and no file left the table.
                    files_columns = FilesColumns(
                        None, None,
                        exact=schema_is_of_the_files(last_simple_table) and not sunset_files,
                        covers=schema_covers_the_files(last_simple_table),
                        model_is_rebuilt=_model_told.get("from") == "schema")
                else:
                    schema_model_df = dataframe
                    files_columns = self._columns_the_files_hold(
                        previous_schema=last_simple_table.get("schema"),
                        previous_covers=schema_covers_the_files(last_simple_table),
                        previous_exact=schema_is_of_the_files(last_simple_table),
                        previous_resources=last_simple_table.get("resources") or [],
                        model_columns=dataframe.columns,
                        wrote_model=do_insert,
                        new_resources=new_resources,
                        sunset_files=sunset_files,
                        # Nothing added and nothing taken out leaves the
                        # statistics the ones the write found: in hand when
                        # it matched keys against them, and read only if
                        # they are asked otherwise (a frame without rows
                        # written to a table whose schema is not known to
                        # list what its files hold).
                        stats_after=(
                            combined_stats_df if combined_stats_df is not None
                            else stored_stats_df if stored_stats_df is not None
                            else (lambda: load_stats(
                                last_simple_table.get("stats_file"), allow_cache=True, profiler=profiler)
                                if last_simple_table.get("stats_file") else None)),
                        footers=footer_md_cache,
                        profiler=profiler,
                        lp=lp,
                    )
                # Record the highest rowid ever reserved. This is what lets a
                # reader prove __rowid__ is safe as an OData entity key without
                # scanning anything: live rows <= ids issued means no duplicate
                # can exist. O(1) — two ints the writer already holds.
                last_simple_table[row_identity.WATERMARK_KEY] = (
                    row_identity.next_watermark(
                        last_simple_table, start_rowid, incoming_rows
                        if not delete_only else 0)
                )
                # A delete that merged: the schema is then the columns of the
                # files it wrote (schema_model_df) and, beside them, every
                # column it listed before: the files the merge did not take
                # are still the table's.
                if do_insert or (delete_only and newer_than):
                    if new_version_orders is not None:
                        last_simple_table[_VERSION_ORDERS] = new_version_orders
                elif schema_model_df is not None:
                    _, compacted_orders, _ = _version_order(last_simple_table, None, None)
                    if compacted_orders is not None:
                        last_simple_table[_VERSION_ORDERS] = compacted_orders
                if verified_float_columns:
                    for resource in last_simple_table.get("resources") or ():
                        certified = verified_float_columns.get(resource.get("file"))
                        if certified:
                            resource[VERIFIED_FLOAT_KEY_COLUMNS] = sorted(
                                set(resource.get(VERIFIED_FLOAT_KEY_COLUMNS) or ()).union(certified),
                            )
                new_snapshot_dict, new_snapshot_path = simple_table.update(
                    new_resources, sunset_files, schema_model_df,
                    last_snapshot=last_simple_table,
                    last_snapshot_path=last_simple_table_path,
                    lineage=eff_lineage,
                    profiler=profiler,
                    keep_columns=bool(compaction_ran),
                    placed=_placed,
                    files_columns=files_columns,
                    unchecked_name_files=self._unchecked_column_name_files(
                        last_simple_table,
                        combined_stats_df if combined_stats_df is not None else stored_stats_df,
                        sunset_files, new_resources, footer_md_cache),
                )
                mark("update_simple")

                # --- Fence + publish: lock still ours, leaf pointer, root bump ----
                # The leaf write is last-write-wins, so committing after losing
                # the lock silently clobbers whichever writer took it next.  The
                # heartbeat can lose a lock mid-write (process stalled past the
                # TTL, key evicted, operator DEL), and until this check nothing
                # told the writer.  Everything written so far is immutable and
                # unreferenced, so aborting here leaks only harmless garbage.
                result_tuple = (total_columns, total_rows, inserted, deleted)
                receipt = ((progress.operation_id, fingerprint, result_tuple)
                           if progress.operation_id is not None else None)
                without_the_lock = self._publish_snapshot(
                    simple_name, token, new_snapshot_dict, new_snapshot_path, lp,
                    profiler=profiler, base_version=base_entry_version,
                    base_path=(self.BUILT_FROM_NO_TABLE if built_from_no_table
                               else last_simple_table_path),
                    progress=progress, receipt=receipt,
                ) is self.PUBLISHED_WITHOUT_THE_LOCK
                # The table is there from here on, whoever asks this object.
                if built_from_no_table:
                    simple_table.to_be_created = False
                mark("bump_root")

                # The rows are in.  A caller told of an error writes them
                # again, so what fails from here on is reported (the status,
                # the log, the metric) and the write goes on to its end.
                try:
                    if without_the_lock:
                        self._recover_snapshot_outputs(
                            simple_name, footer_md_cache, lp, operation_id=progress.operation_id,
                        )
                    else:
                        self._sync_snapshot_outputs(simple_name, new_snapshot_dict, footer_md_cache, lp,
                                                    token=token, snapshot_path=new_snapshot_path,
                                                    operation_id=progress.operation_id)
                except SecondaryOutputError as error:
                    output_error = error
                except Exception as error:
                    output_error = self._recovery_failure(
                        simple_name, new_snapshot_path, progress.operation_id, error, lp)
                mark("mirror")

                # Prepare monitoring payload (NOT writing, only enqueue later)
                stats_payload = {
                    "query_id": qid,
                    "recorded_at": datetime.now(timezone.utc).isoformat(),
                    "organization": self.super_table.organization,
                    "super_name": self.super_table.super_name,
                    "role_name": role_name,
                    "table_name": simple_name,
                    "overwrite_columns": overwrite_columns,
                    "compression_level": compression_level,
                    "newer_than": newer_than,
                    "delete_only": delete_only,
                    "incoming_rows": incoming_rows,
                    "incoming_columns": incoming_columns,
                    "inserted": inserted,
                    "deleted": deleted,
                    "total_rows": total_rows,
                    "total_columns": total_columns,
                    "new_resources": len(new_resources),
                    "sunset_files": len(sunset_files),
                    "skipped_stale": 0,
                    "lineage": _safe_json(lineage or {}),
                    "duration": round(time.time() - t0, 6),
                    "output_status": self.last_output_status,
                    "timings": profiler.emit_timings(),
                    "counts": profiler.emit_counts(),
                }
                mark("prepare_monitor")

                total_duration = time.time() - t0
                logger.info(
                    lp(
                        "Timing(s): "
                        f"total={total_duration:.3f} | "
                        f"convert={timings.get('convert', 0):.3f} | dedup_ts={timings.get('dedup_ts', 0):.3f} | validate={timings.get('validate', 0):.3f} | "
                        f"lock={timings.get('lock', 0):.3f} | snapshot={timings.get('snapshot', 0):.3f} | "
                        f"overlap={timings.get('overlap', 0):.3f} | stats_prune={timings.get('stats_prune', 0):.3f} | resolve_overwrite={timings.get('resolve_overwrite', 0):.3f} | newer_than={timings.get('newer_than', 0):.3f} | "
                        f"identify_deletes={timings.get('identify_deletes', 0):.3f} | write_parquet={timings.get('write_parquet', 0):.3f} | "
                        f"build_tombstone={timings.get('build_tombstone', 0):.3f} | compact_tombstones={timings.get('compact_tombstones', 0):.3f} | compact_small={timings.get('compact_small', 0):.3f} | build_stats={timings.get('build_stats', 0):.3f} | "
                        f"update_simple={timings.get('update_simple', 0):.3f} | bump_root={timings.get('bump_root', 0):.3f} | "
                        f"mirror={timings.get('mirror', 0):.3f} | prepare_monitor={timings.get('prepare_monitor', 0):.3f}"
                    )
                )

        except BaseException as e:
            # Whatever ended the write: an error, Ctrl-C, a panic of the frame
            # library (which reaches Python as a ``BaseException``).  Nothing
            # is taken back here: a first write stores nothing for its table
            # before its commit, so there is nothing of it to remove.
            state = progress.outcome.value if progress.outcome is not None else "unattempted"
            logger.error(lp(f"write() ended with commit outcome {state}: {e!s}"))
            if progress.outcome is None and token:
                self._explain_missing_file_during_drop(simple_name, e)
            raise
        finally:
            # Release per-simple lock first
            try:
                if token:
                    ok = self.catalog.release_simple_lock(
                        self.super_table.organization, self.super_table.super_name, simple_name, token
                    )
                    if not ok:
                        logger.debug(lp("Lock release skipped (token mismatch or already expired)."))
                released = True
            except Exception:
                released = True
            finally:
                # An interruption (Ctrl-C) that stops the release before it has
                # run to its end leaves the lock renewed for as long as the
                # process lives.  So the release is sent again, three times at
                # most, until one sending has returned or raised an Exception.
                # Every ``finally`` here begins with ``try``: CPython 3.10 raises
                # a pending interruption at the first instruction of a clause
                # that an exception enters, unless that instruction opens a ``try``.
                try:
                    if token and not released:
                        self.catalog.release_simple_lock(
                            self.super_table.organization, self.super_table.super_name, simple_name, token,
                        )
                    released = True
                except Exception:
                    released = True
                finally:
                    try:
                        if token and not released:
                            self.catalog.release_simple_lock(
                                self.super_table.organization, self.super_table.super_name, simple_name, token,
                            )
                    except Exception:
                        pass

        # ---------- LOCK IS RELEASED HERE ----------
        # Monitoring enqueue + flush is fully outside any data locks.
        # MonitoringWriter.__exit__ calls request_flush() so the metric is
        # guaranteed to reach Redis before this scope closes.
        #
        # Loop guard: writes targeted at a monitoring sink table
        # (``__writes__``/``__reads__``/``__mcp__``/``__plans__``)
        # are deliberately not measured — the external orchestrator
        # that drained the partition is *writing back* the metric,
        # and re-emitting it would create a 1:1 amplification cycle.
        try:
            if stats_payload is not None and simple_name not in MONITORING_SINK_TABLES:
                # Monitoring is org-wide as of SDK 2.2.0 — record the
                # touched supertable in the payload's ``supertables``
                # field. A DataWriter only touches one supertable, but
                # the list shape is uniform with cross-sup events.
                stats_payload["supertables"] = [self.super_table.super_name]
                with MonitoringWriter(
                    organization=self.super_table.organization,
                    monitor_type="writes",
                ) as monitor:
                    monitor.log_metric(stats_payload)
        except Exception as me:
            logger.error(lp(f"monitoring enqueue failed: {me}"))

        # ---------- DATA QUALITY: notify scheduler of new data ----------
        # Producer side of the DQ pipeline: set a debounced "pending" flag in
        # Redis so the background scheduler (started via
        # ``supertable.quality.start_scheduler``) picks this table up on its
        # next tick, respecting debounce + lock + cooldown.  ``notify_ingest``
        # has its own internal guard and never raises; the outer guard here
        # only covers an unexpected import-time failure so a write can never
        # fail due to quality scheduling.  We log (not silently ``pass``) so a
        # future packaging regression is visible instead of a dead no-op.
        try:
            from supertable.quality.scheduler import notify_ingest
            notify_ingest(
                self.catalog.r,
                self.super_table.organization,
                self.super_table.super_name,
                simple_name,
            )
        except Exception as qe:
            logger.warning(lp(f"data-quality notify_ingest skipped: {qe}"))

        # ---------- AUDIT LOG ----------
        try:
            if result_tuple is not None:
                _cols, _rows, _ins, _del = result_tuple
                _audit_emit(
                    category=EventCategory.DATA_MUTATION, action=Actions.DATA_WRITE,
                    organization=self.super_table.organization,
                    super_name=self.super_table.super_name,
                    resource_type="table", resource_id=simple_name,
                    detail=make_detail(
                        table=simple_name, row_count=_rows, inserted=_ins, deleted=_del,
                        duration_ms=round((time.time() - t0) * 1000),
                        role_name=role_name, delete_only=delete_only,
                    ),
                )
        except Exception:
            pass  # Never fail a write due to audit

        self._require_replicas(simple_name, progress)
        self._raise_if_asked(output_error)
        return result_tuple

    def compact(
        self,
        role_name: str,
        simple_name: str,
        force_tombstones: bool = True,
        small_only: bool = True,
        compression_level: int = 1,
        lineage: dict | None = None,
        *,
        operation_id: str | None = None,
    ) -> dict:
        """Explicit, lock-protected compaction for one simple table.

        Does the same things ``write()`` would do for an empty input
        **without rewriting any file that doesn't need to be rewritten**:

          1. Acquire the per-table Redis lock (same TTL as ``write``).
          2. Read the current snapshot via the leaf pointer. The simple
             table must already exist — compaction is **not** a
             bootstrap.
          3. Process a nonempty deletion vector before merging files.
             Remove matching rows where the file can be rewritten safely.
             Keep pairs whose rows could not be located or whose removal
             could change a legacy column name. Clear the vector only when
             no pairs remain. The write threshold does not apply here.
          4. Consider all small Parquet files for merging in memory-bounded
             chunks. With ``small_only=False``, also consider larger files.
             Incompatible types and legacy layouts can prevent a merge.
          5. Commit the new snapshot via ``simple_table.update``,
             leaf-CAS, ``bump_root``, optional mirroring, and the same
             monitoring + audit pipeline as ``write``.

        Compaction does **not** garbage-collect: the small files it
        merges away are left in storage (still referenced by older
        snapshot versions for time-travel) for an external GC to
        reclaim later.

        Concurrency: compaction is serialised against writes through
        the same per-simple lock. A concurrent ``write()`` either
        runs first (compaction sees the updated snapshot) or waits.

        Args:
            role_name: RBAC role performing the compaction. Must have
                write access on the target table (checked via
                ``check_write_access`` — same as ``write``).
            simple_name: target table.
            force_tombstones: retained for API and lineage compatibility.
                Both values process the vector and preserve unresolved pairs.
            small_only: limit merging to small files by stored and estimated
                decoded size. False removes this size filter.
            compression_level: zstd compression level for new parquets.
            lineage: optional provenance dict — same conventions as
                ``write``. If omitted a minimal compaction lineage is
                auto-generated.
            operation_id: ID returned by ``prepare_operation(..., operation="compact")``.

        Returns:
            ``dict`` with keys mirroring the ``write`` stats_payload
            plus a few compaction-specific fields. Safe to pass to
            ``json.dumps`` / monitoring sinks.

        Raises:
            TimeoutError: lock could not be acquired within 60 s.
            TableNotFoundError: the simple table does not exist.
                Compaction never bootstraps a missing table.
            PermissionError: RBAC check denied write access.

        If an interruption reaches publication, call ``commit_outcome(error)``
        on the raised exception before retrying.
        """
        with _CommitProgress(operation_id, role_name) as progress:
            return self._compact(role_name, simple_name, force_tombstones, small_only,
                                 compression_level, lineage, progress)

    def _compact(self, role_name, simple_name, force_tombstones, small_only,
                 compression_level, lineage, progress: _CommitProgress) -> dict:
        qid = str(uuid.uuid4())
        lp = lambda msg: (
            f"[compact][qid={qid}]"
            f"[super={self.super_table.super_name}]"
            f"[table={simple_name}] {msg}"
        )

        t0 = time.time()
        t_last = t0
        timings: dict = {}

        def mark(stage: str):
            nonlocal t_last
            now = time.time()
            timings[stage] = now - t_last
            t_last = now

        token = None
        released = False
        fingerprint = None
        stats_payload: dict | None = None
        output_error = None
        self.last_output_status = {
            "native": "pending", "secondary": "pending", "errors": [],
            "repair_path": self._output_repair_path(simple_name),
            "repair_recorded": False, "left_out": {},
        }
        result: dict = {
            "query_id": qid,
            "recorded_at": datetime.now(timezone.utc).isoformat(),
            "organization": self.super_table.organization,
            "super_name": self.super_table.super_name,
            "role_name": role_name,
            "table_name": simple_name,
            "compression_level": compression_level,
            "force_tombstones": force_tombstones,
            "small_only": small_only,
            "files_before": 0,
            "files_after": 0,
            "files_compacted": 0,
            "tombstone_rows_removed": 0,
            "tombstone_files_rewritten": 0,
            "new_resources": 0,
            "sunset_files": 0,
            "total_rows_written": 0,
            "duration": 0.0,
            "lineage": _safe_json(lineage or {}),
        }

        try:
            logger.debug(lp(
                f"➡️ Starting compact(force_tombstones={force_tombstones}, "
                f"small_only={small_only}, compression={compression_level})"
            ))

            # --- Pre-flight: refuse to bootstrap on a missing table ----------
            # Same invariant as ``DataReader``: compaction must NEVER
            # mint catalog state on a missing target. ``check_write_access``
            # (next) builds ``RoleManager`` which bootstraps RBAC role
            # storage for the supertable if it doesn't exist. We must
            # verify existence FIRST so a compact() call against a ghost
            # name raises ``TableNotFoundError`` (or
            # ``SuperTableNotFoundError``) without side effects.
            org = self.super_table.organization
            sup = self.super_table.super_name
            if not self.catalog.root_exists(org, sup):
                raise SuperTableNotFoundError(org, sup)
            if progress.operation_id is None and not self.catalog.leaf_exists(org, sup, simple_name):
                raise TableNotFoundError(org, sup, simple_name)

            # --- Access control ------------------------------------------------
            # Compaction is a mutation — same write-access check as ``write``.
            # Safe to run now that we know the target exists.
            check_write_access(
                super_name=self.super_table.super_name,
                organization=self.super_table.organization,
                role_name=role_name,
                table_name=simple_name,
            )
            mark("access")
            refuse_a_pool_without_threads(f"A compaction of table '{simple_name}'")

            # --- Per-simple Redis lock ----------------------------------------
            token = uuid.uuid4().hex
            token = self.catalog.acquire_simple_lock(
                self.super_table.organization,
                self.super_table.super_name,
                simple_name,
                ttl_s=30,
                timeout_s=60,
                token=token,
                for_write=True,
            )
            if not token:
                raise TimeoutError(f"Could not acquire lock for simple '{simple_name}'")
            mark("lock")

            if progress.operation_id is not None:
                fingerprint = _operation_fingerprint("compact", {
                    "force_tombstones": force_tombstones, "small_only": small_only,
                    "compression_level": compression_level, "lineage": _operation_lineage(lineage),
                })
                prior = self.catalog.claim_operation(
                    org, sup, simple_name, progress.role_name, "compact", token, progress.operation_id, fingerprint,
                )
                if prior is not None:
                    self._require_replicas_of_the_first_call(simple_name, token, progress)
                    return prior

            # --- Read last snapshot — refuse to bootstrap ---------------------
            # Compaction is an in-place operation on existing data, so we
            # pass ``create_if_missing=False``. A missing leaf raises
            # ``TableNotFoundError`` rather than silently creating a fresh
            # empty table.
            simple_table = SimpleTable(
                self.super_table, simple_name, create_if_missing=False,
            )
            last_simple_table, last_simple_table_path = (
                simple_table.get_simple_table_snapshot()
            )
            simple_table.refuse_if_shared("compact it")
            # As in ``write``: the commit publishes only over this entry.
            base_entry_version = getattr(simple_table, "snapshot_entry_version", None)
            # As in ``write``: asked of the snapshot as it was read.
            vector_vouched_for = vector_is_vouched_for(last_simple_table)
            self._warn_about_legacy_clients(simple_name, last_simple_table)
            table_config = self._get_table_config(simple_name)
            files_before = len(last_simple_table.get("resources") or [])
            result["files_before"] = files_before
            # The table's files as the snapshot lists them, before the two
            # phases change the list in place: what the schema is said of.
            resources_as_read = list(last_simple_table.get("resources") or [])
            mark("snapshot")

            # --- Phase A: tombstone compaction -------------------------------
            # Physically remove tombstoned rows from the data files named in
            # the deletion-vector, then clear the pointer. This MUST run
            # whenever a deletion-vector exists — Phase B (compact_resources)
            # rewrites data files without consulting the vector, so a file
            # named in ``__file__`` that Phase B sunsets would carry its dead
            # rows into the new compacted file while the vector keeps pointing
            # at the (now gone) original. The rows would stay hidden on read
            # (anti-join is rowid-only) but become permanently unreclaimable.
            # Draining the vector first guarantees Phase B only ever sees clean
            # survivor files. The lazy ``max_tombstone_rows`` threshold gates
            # the *write* path; compact() is explicit maintenance and always
            # consumes the vector.
            tombstone_path = last_simple_table.get("tombstone")
            # required=True: a DV that exists but cannot be read must abort the
            # compaction, never be treated as empty. A swallowed read here would
            # set should_run_tombstones=False, skipping both Phase A and the
            # pointer-clear below, so Phase B would carry the dead rows into the
            # new file while the vector kept pointing at the sunset __file__ —
            # leaving them permanently unreclaimable. Failing loud leaves the
            # prior snapshot + vector intact for a retry, and matches the
            # write-path carry-forward read (required=True) above.  Read directly
            # without using the in-process cache. This pass can leave
            # vector entries in place for unmatched IDs and legacy files.
            tombstone_df = (
                load_tombstone_parts(
                    tombstone_parts(tombstone_path), required=True)
                if tombstone_path is not None else None
            )
            tombstone_rows = (
                tombstone_df.height if tombstone_df is not None else 0
            )

            tomb_new_resources: list = []
            tomb_sunset: set = set()
            tomb_compacted_rows = 0

            # path -> the footer of each file this compaction writes, parsed
            # from the bytes as they were uploaded.  Statistics and schema of
            # the new files are read from it below.  They used to be read back
            # from storage, each file fetched whole once for its statistics and
            # once more for its schema, with the table lock held throughout.
            footer_md_cache: dict = {}

            # What each file written below was written from: it takes that
            # file's place in the table's list (``SimpleTable.update``).
            placed: dict = {}

            should_run_tombstones = tombstone_rows > 0
            # The pairs the drain could not take out (compact_tombstones'
            # ``left_out``): they stay the table's vector.
            tomb_not_drained: list = []
            if should_run_tombstones:
                tomb_compacted_rows, tomb_new_resources, tomb_sunset = compact_tombstones(
                    snapshot=last_simple_table,
                    tombstone_df=tombstone_df,
                    data_dir=simple_table.data_dir,
                    compression_level=compression_level,
                    table_config=table_config,
                    footer_md_out=footer_md_cache,
                    left_out=tomb_not_drained,
                    placed=placed,
                )
                logger.info(lp(
                    f"tombstone compaction removed {tomb_compacted_rows} rows "
                    f"from {len(tomb_sunset)} file(s)"
                ))
                # Apply the tombstone-step delta to the snapshot *in memory*
                # so the small-file step works against the post-tombstone
                # resource set.
                # The survivors of a file stand where the file stood.
                current_resources = last_simple_table.get("resources") or []
                last_simple_table["resources"] = _in_the_places_of(
                    current_resources, set(tomb_sunset), tomb_new_resources, placed)

            result["tombstone_rows_removed"] = tomb_compacted_rows
            result["tombstone_files_rewritten"] = len(tomb_sunset)
            mark("tombstone_compact")

            # --- Phase B: small-file compaction ------------------------------
            # What each file is, where the statistics say it of every
            # candidate: files of one kind are then merged together, and a
            # file no other may be merged with is not read.
            source_stats = None
            try:
                if last_simple_table.get("stats_file"):
                    source_stats = load_stats(last_simple_table["stats_file"], allow_cache=True)
                _merge_kinds = kinds_for_merging(
                    source_stats,
                    [r.get("file") for r in (last_simple_table.get("resources") or []) if r.get("file")],
                    footers=footer_md_cache)
            except Exception as e:  # noqa: BLE001 - only what is read, and in which order
                logger.debug(lp(f"the files' columns were not told beforehand: {e}"))
                _merge_kinds = None
            considered, small_total_rows, small_new_resources, small_sunset = (
                compact_resources(
                    snapshot=last_simple_table,
                    data_dir=simple_table.data_dir,
                    compression_level=compression_level,
                    table_config=table_config,
                    small_only=small_only,
                    footer_md_out=footer_md_cache,
                    kinds=_merge_kinds,
                    placed=placed,
                    include_files=legacy_file_candidates(last_simple_table, source_stats),
                )
            )
            mark("small_file_compact")

            # --- Aggregate the two phases ------------------------------------
            #
            # Critical filter: a file produced by Phase A (tombstone
            # compaction) can be picked up as a small-file candidate
            # by Phase B (compact_resources) and then sunset there.
            # If we leave it in ``all_new_resources`` it would land in the
            # new snapshot **and** in ``all_sunset`` at the same time.
            # Filter the file out of new_resources when it also appears
            # in any sunset set so the snapshot stays consistent.
            all_sunset = set(tomb_sunset) | set(small_sunset)
            all_new_resources = [
                r for r in (list(tomb_new_resources) + list(small_new_resources))
                if r.get("file") not in all_sunset
            ]
            # ``all_new_resources`` is the full set of files written by THIS
            # compaction; it feeds stats extraction, the schema model_df and the
            # result metrics below, all of which need every new file.
            #
            # For ``simple_table.update`` it must NOT be reused verbatim, though:
            # Phase A's outputs were already spliced into
            # ``last_simple_table["resources"]`` (the in-memory baseline that
            # ``update`` starts from) right after Phase A ran.  ``update`` does
            # ``(baseline - sunset) + new_resources`` with no dedup, so any
            # Phase-A output that Phase B did NOT consume (left un-sunset because
            # it exceeded the ``small_only`` threshold, or its read failed) would
            # be counted once from the baseline AND once from new_resources —
            # i.e. the same file listed twice in the new snapshot.  Hand ``update``
            # only Phase B's brand-new files, which are the only resources genuinely
            # absent from that baseline.
            update_new_resources = [
                r for r in small_new_resources if r.get("file") not in all_sunset
            ]
            result["files_compacted"] = considered
            result["new_resources"] = len(all_new_resources)
            result["sunset_files"] = len(all_sunset)
            result["total_rows_written"] = small_total_rows

            # The vector the drain leaves.  None for every table whose pairs
            # name the file their row is in: the dead rows are off the disk
            # and the pointer is cleared.  Pairs whose rows were not where the
            # vector said are not dropped with it: they stay the table's
            # vector (undrained_vector).  Worked out before the short-circuit
            # below, because a vector that changed is something to commit
            # even when no file was rewritten (a pair that is kept under
            # TOMBSTONE_NO_FILE because its row is not in the file it named).
            tombstone_after, tombstone_after_df = tombstone_path, tombstone_df
            if should_run_tombstones:
                tombstone_after, tombstone_after_df = undrained_vector(
                    tomb_not_drained,
                    os.path.join(simple_table.simple_dir, "tombstone"),
                    compression_level,
                    drained=tombstone_df,
                    pointer=tombstone_path,
                )
            vector_changed = tombstone_after is not tombstone_path

            # Short-circuit: nothing to do, skip the snapshot rewrite
            # and the leaf-CAS / root-bump / mirror path. BUT do
            # NOT return here — execution must fall through to the
            # ``finally`` (which releases the lock) AND the monitoring
            # + audit emission blocks after the try/finally so the
            # compaction attempt is still observable.
            if not all_new_resources and not all_sunset and not vector_changed:
                result["files_after"] = files_before
                result["duration"] = round(time.time() - t0, 6)
                result["timings"] = {k: round(v, 6) for k, v in timings.items()}
                result = self._no_op_receipt(simple_name, token, progress, fingerprint, result)
                stats_payload = dict(result)
                logger.info(lp(
                    f"compact: nothing to do (files_before={files_before})"
                ))
            else:
                # --- Update snapshot on storage -------------------------------
                eff_lineage = lineage if lineage and isinstance(lineage, dict) else {}
                if not eff_lineage:
                    eff_lineage = {
                        "source_type": "compact",
                        "role_name": role_name,
                        "force_tombstones": force_tombstones,
                        "small_only": small_only,
                        "files_compacted": considered,
                        "tombstone_rows_removed": tomb_compacted_rows,
                        "write_id": qid,
                    }

                # Clear the deletion-vector pointer now that the dead rows
                # have been physically dropped (or set it to what the drain
                # left, see above). ``simple_table.update`` writes the updated
                # snapshot below.
                if should_run_tombstones:
                    last_simple_table["tombstone"] = tombstone_after
                    last_simple_table["tombstone_rows"] = (
                        tombstone_after_df.height
                        if tombstone_after_df is not None else 0
                    )
                    # What the drain left is pairs of the vector as it was.
                    mark_the_vector(last_simple_table, vector_vouched_for)

                # Carry forward + extend the external column-statistics parquet
                # for the compacted file set: drop rows of every sunset file and
                # append footer stats for the newly written compacted files.
                stats_dir = os.path.join(simple_table.simple_dir, "stats")
                new_data_files = [
                    r.get("file") for r in all_new_resources
                    if isinstance(r, dict) and r.get("file")
                ]
                new_stats_rows = extract_stats_rows(
                    new_data_files, footer_md_cache=footer_md_cache,
                )
                _not_described: list = []
                stats_path, combined_stats_df = build_stats_file(
                    stats_dir=stats_dir,
                    prev_stats_path=last_simple_table.get("stats_file"),
                    new_rows=new_stats_rows,
                    removed_files=all_sunset,
                    compression_level=compression_level,
                    surviving=lambda: self._files_that_stay(last_simple_table, all_sunset),
                    verify=True,
                    fill=statistics_are_to_be_filled(last_simple_table),
                    left_out=_not_described,
                )
                record_files_not_described(last_simple_table, _not_described[-1] if _not_described else None)
                last_simple_table["stats_file"] = stats_path
                last_simple_table["stats_rows"] = (
                    combined_stats_df.height
                    if combined_stats_df is not None
                    else int(last_simple_table.get("stats_rows", 0) or 0)
                )
                if combined_stats_df is not None:
                    cache_stats(stats_path, combined_stats_df)
                mark("build_stats")

                # Derive the post-compaction schema for ``simple_table.update``.
                # update() builds the new snapshot's ``schema`` field from
                # the model_df's Polars dtypes, so we MUST hand it a frame
                # whose dtypes match the actual compacted data — otherwise
                # the snapshot's schema metadata gets corrupted (e.g. every
                # column reported as Utf8) and downstream consumers
                # (MetaReader, mirroring, query estimation) see a broken
                # schema even though the Parquet files on disk are intact.
                #
                # Strategy: read the schema (no data — n_rows=0) of the
                # first freshly-written compacted file. By construction
                # every compacted file in this call has the same union
                # schema (``concat_with_union`` enforces this in
                # ``compact_resources``), so any of them is representative.
                #
                # Fallback chain on read failure:
                #   1. Reconstruct from the previous snapshot's ``schema``
                #      field — compaction preserves logical schema, so the
                #      pre-compaction schema is the right answer.
                #   2. Empty frame — last resort, only on a pre-compaction
                #      schema that's already empty / missing.
                #
                # A compaction that wrote no file (only the deletion vector
                # changed, or files were only retired) has no file to take a
                # schema from, and keeps the snapshot's as it is (``None``).
                # Rebuilt from the snapshot's type names it lost what a name
                # does not carry: a timestamp's zone and unit, a decimal's
                # scale, every list and struct column.
                model_told: dict = {}
                model_df = (
                    self._build_compact_model_df(
                        all_new_resources, last_simple_table,
                        footer_md_cache=footer_md_cache, told=model_told,
                    )
                    if all_new_resources else None
                )
                model_is_rebuilt = model_told.get("from") == "schema"
                model_is_of_the_files = model_df is not None and model_told.get("from") == "files"

                # The schema of the files this compaction wrote, and beside
                # it the columns the snapshot's schema has that a file of the
                # table still holds (``_columns_the_files_hold``).  The files
                # a compaction leaves alone are still the table's: a column
                # only they hold stays.  A column whose last file left the
                # table here (a file whose every row was deleted is drained
                # to nothing) leaves the schema with it.
                files_columns = self._columns_the_files_hold(
                    previous_schema=last_simple_table.get("schema"),
                    previous_covers=schema_covers_the_files(last_simple_table),
                    previous_exact=schema_is_of_the_files(last_simple_table),
                    previous_resources=resources_as_read,
                    # The model is the columns of the files written when
                    # their footers could be read: a file then holds each of
                    # them.  When none could it is the schema before, put
                    # together again: it says nothing of the files, and is
                    # not taken for a model.
                    model_columns=model_df.columns if model_is_of_the_files else None,
                    wrote_model=model_is_of_the_files,
                    new_resources=all_new_resources,
                    sunset_files=all_sunset,
                    stats_after=(
                        combined_stats_df if combined_stats_df is not None
                        else (lambda: load_stats(last_simple_table.get("stats_file"), allow_cache=True)
                              if last_simple_table.get("stats_file") else None)),
                    footers=footer_md_cache,
                    lp=lp,
                )
                files_columns.model_is_rebuilt = model_is_rebuilt
                if model_is_of_the_files:
                    _, compacted_orders, _ = _version_order(last_simple_table, None, None)
                    if compacted_orders is not None:
                        last_simple_table[_VERSION_ORDERS] = compacted_orders
                # The work a write gave up is done.
                last_simple_table.pop(MAINTENANCE_WAIT_KEY, None)
                new_snapshot_dict, new_snapshot_path = simple_table.update(
                    update_new_resources,
                    all_sunset,
                    model_df,
                    last_snapshot=last_simple_table,
                    last_snapshot_path=last_simple_table_path,
                    lineage=eff_lineage,
                    keep_columns=True,
                    placed=placed,
                    files_columns=files_columns,
                    unchecked_name_files=self._unchecked_column_name_files(
                        last_simple_table, combined_stats_df, all_sunset, all_new_resources, footer_md_cache),
                )
                mark("update_simple")

                new_resources_list = new_snapshot_dict.get("resources") or []
                result["files_after"] = len(new_resources_list)
                receipt = None
                if progress.operation_id is not None:
                    result["duration"] = round(time.time() - t0, 6)
                    result["timings"] = {k: round(v, 6) for k, v in timings.items()}
                    receipt = (progress.operation_id, fingerprint, result)

                # --- Fence + publish: lock still ours, leaf pointer, root bump ---
                # Same hazard as write(): compaction sunsets files, so
                # committing without the lock can drop a concurrent writer's
                # resources from the snapshot.
                without_the_lock = self._publish_snapshot(
                    simple_name, token, new_snapshot_dict, new_snapshot_path, lp,
                    base_version=base_entry_version, base_path=last_simple_table_path,
                    progress=progress, receipt=receipt,
                ) is self.PUBLISHED_WITHOUT_THE_LOCK
                mark("bump_root")

                try:
                    if without_the_lock:
                        self._recover_snapshot_outputs(
                            simple_name, footer_md_cache, lp, tidy=True,
                            operation_id=progress.operation_id,
                        )
                    else:
                        self._sync_snapshot_outputs(simple_name, new_snapshot_dict, footer_md_cache,
                                                    lp, tidy=True, store_schema=False,
                                                    token=token, snapshot_path=new_snapshot_path,
                                                    operation_id=progress.operation_id)
                except SecondaryOutputError as error:
                    output_error = error
                except Exception as error:
                    output_error = self._recovery_failure(
                        simple_name, new_snapshot_path, progress.operation_id, error, lp)
                mark("mirror")

                # --- Final stats payload -----------------------------------------
                stats_payload = dict(result)
                stats_payload["output_status"] = self.last_output_status
                stats_payload["duration"] = round(time.time() - t0, 6)
                stats_payload["timings"] = {k: round(v, 6) for k, v in timings.items()}
                if receipt is None:
                    result.update(duration=stats_payload["duration"], timings=stats_payload["timings"],
                                  output_status=self.last_output_status)

                logger.info(lp(
                    f"compact: files {files_before} → {len(new_resources_list)} "
                    f"(compacted={considered}, tomb_rows={tomb_compacted_rows}, "
                    f"duration={result['duration']:.3f}s)"
                ))

        except BaseException as e:
            state = progress.outcome.value if progress.outcome is not None else "unattempted"
            logger.error(lp(f"compact() ended with commit outcome {state}: {e!s}"))
            if progress.outcome is None and token:
                self._explain_missing_file_during_drop(simple_name, e)
            raise
        finally:
            # Release per-simple lock first
            try:
                if token:
                    ok = self.catalog.release_simple_lock(
                        self.super_table.organization,
                        self.super_table.super_name,
                        simple_name,
                        token,
                    )
                    if not ok:
                        logger.debug(lp("Lock release skipped (token mismatch or already expired)."))
                released = True
            except Exception:
                released = True
            finally:
                # Sent again after an interruption, as in ``write``.
                try:
                    if token and not released:
                        self.catalog.release_simple_lock(
                            self.super_table.organization, self.super_table.super_name, simple_name, token,
                        )
                    released = True
                except Exception:
                    released = True
                finally:
                    try:
                        if token and not released:
                            self.catalog.release_simple_lock(
                                self.super_table.organization, self.super_table.super_name, simple_name, token,
                            )
                    except Exception:
                        pass

        # ---------- LOCK IS RELEASED HERE ----------
        # Monitoring + audit run after the lock is released so a slow
        # Redis ship doesn't hold up concurrent writers. Same loop
        # guard as ``write``: compaction targeting a monitoring sink
        # table skips the metric emission.
        try:
            if stats_payload is not None and simple_name not in MONITORING_SINK_TABLES:
                stats_payload["supertables"] = [self.super_table.super_name]
                with MonitoringWriter(
                    organization=self.super_table.organization,
                    monitor_type="compact",
                ) as monitor:
                    monitor.log_metric(stats_payload)
        except Exception as me:
            logger.error(lp(f"monitoring enqueue failed: {me}"))

        # ---------- AUDIT LOG ----------
        try:
            _audit_emit(
                category=EventCategory.DATA_MUTATION,
                action=Actions.DATA_WRITE,
                organization=self.super_table.organization,
                super_name=self.super_table.super_name,
                resource_type="table",
                resource_id=simple_name,
                detail=make_detail(
                    table=simple_name,
                    operation="compact",
                    files_before=result["files_before"],
                    files_after=result["files_after"],
                    files_compacted=result["files_compacted"],
                    tombstone_rows_removed=result["tombstone_rows_removed"],
                    duration_ms=round((time.time() - t0) * 1000),
                    role_name=role_name,
                ),
            )
        except Exception:
            pass

        self._require_replicas(simple_name, progress)
        self._raise_if_asked(output_error)
        return result

    @staticmethod
    def _refuse_columns_a_read_takes_for_one(columns) -> None:
        """Raise ``ValueError`` for a frame two of whose columns are one
        column to a read, or one of whose columns is a system column to it.

        A table's files are read by column name, and the engine compares
        names without the case of the letters A to Z
        (``helper.fold_column_name``).  A frame with ``ID`` and ``id`` was
        written as it is: the file holds both, a read shows them as ``ID``
        and ``id_1``, a query that names ``id`` is given the values of
        ``ID``, and a keyed write or a merge takes each by its own name: no
        treatment of such a file agrees with a read's.

        The same for a column that is ``__rowid__`` or ``__timestamp__`` in
        another case, beside the two columns the writer adds under those
        names.  A read then took the caller's column for the system one: with
        ``__ROWID__`` in the frame, the rows a delete had named by their row
        ids were hidden by the values of the caller's column, so the deleted
        row was still returned and another row was not, until a compaction;
        and the system column was shown to queries as ``__rowid___1``.  (A
        column named exactly as a system column is not refused: its values
        are replaced by the writer's, as before.)

        The frame is refused whole, before anything is reserved or written.
        A column the frame spells in another case than the table's files
        have it is not refused here or later: it is that column (a key or a
        version column as well, ``processing._columns_bound_by_name``).
        """
        clashing = columns_read_as_one(columns)
        if clashing:
            groups = "; ".join(" and ".join(f"'{name}'" for name in group) for group in clashing)
            raise ValueError(
                f"Columns that differ only in the case of their letters: {groups}. "
                "A table's files are read by column name without regard to the case of the "
                "letters A to Z, so a read would take them for one column. Rename all but one."
            )
        system = {fold_column_name(name): name for name in (ROWID_COL, TIMESTAMP_COL)}
        for name in columns:
            reserved = system.get(fold_column_name(str(name)))
            if reserved is not None and name != reserved:
                raise ValueError(
                    f"Column '{name}' differs from the system column '{reserved}' only in the case "
                    f"of its letters. The writer adds '{reserved}' to every row, and a read would "
                    "take the two for one column. Rename it."
                )

    def validation(self, dataframe: DataFrame, simple_name: str, overwrite_columns: list, newer_than: str = None, delete_only: bool = False):
        _validate_table_name(simple_name, self.super_table.super_name)
        # The pattern lets one line break at the end through. A table that an
        # older release created under such a name can still be written to.
        if simple_name.endswith("\n") and not self.catalog.leaf_exists(
                self.super_table.organization, self.super_table.super_name, simple_name):
            raise ValueError(f"Invalid table name: {simple_name!r}. It ends with a line break.")
        if isinstance(overwrite_columns, str):
            raise ValueError("overwrite columns must be list")
        self._refuse_columns_a_read_takes_for_one(dataframe.columns)
        if not delete_only:
            for name, dtype in dataframe.schema.items():
                if name in (ROWID_COL, TIMESTAMP_COL):
                    continue
                for kind in iter_polars_types(dtype):
                    if isinstance(kind, polars.Struct):
                        _refuse_struct_collision(name, (field.name for field in kind.fields))
        if overwrite_columns and not all(col in dataframe.columns for col in overwrite_columns):
            raise ValueError("Some overwrite columns are not present in the dataset")
        # A write that stores rows gives each its own ``__rowid__`` and
        # ``__timestamp__``, whatever the frame holds under those names.  As
        # a key or a version of such a write the column therefore matched
        # nothing: an "upsert" keyed on ``__rowid__`` inserted every row
        # again, beside the row it was meant to replace, and said so only in
        # its counts.  (A delete stores nothing, and is keyed on a row id as
        # on any column: it deletes the row of that id.)
        if not delete_only:
            for name in list(overwrite_columns or []) + ([newer_than] if isinstance(newer_than, str) else []):
                if name in (ROWID_COL, TIMESTAMP_COL):
                    raise ValueError(
                        f"'{name}' is given to every row by the writer, whatever the frame holds under "
                        "that name, so a write keyed on it or versioned by it matches no row. Key the "
                        "write on a column of the frame's own; to remove rows by their row id, send a "
                        "delete (delete_only=True)."
                    )
        # delete_only with no overwrite_columns is the delete-all path (tombstone
        # every existing row); with overwrite_columns it deletes the matches.
        if newer_than is not None:
            if not isinstance(newer_than, str):
                raise ValueError("newer_than must be a column name string")
            if newer_than not in dataframe.columns:
                raise ValueError(f"newer_than column '{newer_than}' is not present in the dataset")
            if not overwrite_columns:
                raise ValueError("newer_than requires overwrite_columns to be set")
        # A delete stores nothing, and has to be able to name what a file
        # written before holds.
        if not delete_only:
            _refuse_times_finer_than_a_microsecond(dataframe)
            _refuse_instants_no_read_returns(dataframe)

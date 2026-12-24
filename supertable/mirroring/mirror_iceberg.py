# route: supertable.mirroring.mirror_iceberg

import os
import uuid
from typing import Dict, Any, List
from datetime import datetime, timezone

from supertable.config.defaults import logger


def _now_ms() -> int:
    return int(datetime.now(timezone.utc).timestamp() * 1000)


def _stable_table_uuid(organization: str, super_name: str, table_name: str) -> str:
    # Stable UUID from logical identity (no need to persist a separate uuid file)
    seed = f"st://{organization}/{super_name}/{table_name}"
    return str(uuid.uuid5(uuid.NAMESPACE_URL, seed))


def _schema_fields_from_catalog(schema_any: Any) -> List[Dict[str, Any]]:
    """
    Expecting SuperTable's collect_schema output (usually a list of dicts).
    Also handles dict-shaped schemas like {"fields": [...]}.
    We map minimally to Iceberg-ish fields. If unknown, we pass through name/type.
    """
    fields = []
    # Unwrap dict-shaped schemas (e.g. {"fields": [...]})
    if isinstance(schema_any, dict):
        schema_any = schema_any.get("fields", [])
    if isinstance(schema_any, list):
        for idx, col in enumerate(schema_any):
            # col can be {"name": "...", "type": "..."} or similar
            name = col.get("name") if isinstance(col, dict) else None
            typ = col.get("type") if isinstance(col, dict) else None
            if not name:
                continue
            fields.append({
                "id": idx + 1,
                "name": name,
                "required": False,
                "type": typ or "string",
            })
    return fields


def write_iceberg_table(super_table, table_name: str, simple_snapshot: Dict[str, Any]) -> None:
    """
    'Iceberg-lite' mirror:
      - metadata/<version>.json with a minimal, current-only spec
      - manifests/<version>.json listing data files (we don't produce true Avro manifests)
    """
    base = os.path.join(super_table.organization, super_table.super_name, "iceberg", table_name)
    metadata_dir = os.path.join(base, "metadata")
    manifests_dir = os.path.join(base, "manifests")
    super_table.storage.makedirs(metadata_dir)
    super_table.storage.makedirs(manifests_dir)

    version = int(simple_snapshot.get("snapshot_version", 0))
    resources: List[Dict[str, Any]] = simple_snapshot.get("resources", [])
    schema_any = simple_snapshot.get("schema", [])

    now_ms = _now_ms()
    table_uuid = _stable_table_uuid(super_table.organization, super_table.super_name, table_name)
    fields = _schema_fields_from_catalog(schema_any)

    # "Manifest list" (JSON, not Avro) – latest only
    manifest_list_path = os.path.join(manifests_dir, f"{version:020d}.json")
    manifest_payload = {
        "version": version,
        "generated_at_ms": now_ms,
        "data_files": [
            {"path": r["file"], "file_size": int(r.get("file_size", 0)), "format": "parquet"}
            for r in resources
        ],
    }
    super_table.storage.write_json(manifest_list_path, manifest_payload)

    # Minimal metadata – latest only
    metadata_path = os.path.join(metadata_dir, f"{version:020d}.json")
    metadata_payload = {
        "format-version": 2,
        "table-uuid": table_uuid,
        "location": base,
        "last-sequence-number": version,
        "last-updated-ms": now_ms,
        "schemas": [
            {
                "schema-id": 0,
                "type": "struct",
                "fields": fields,
            }
        ],
        "current-schema-id": 0,
        "partition-spec": [],
        "default-spec-id": 0,
        "properties": {
            "created-by": "supertable",
            "mirror": "iceberg-lite",
        },
        "current-snapshot-id": version,
        "snapshots": [
            {
                "snapshot-id": version,
                "sequence-number": version,
                "timestamp-ms": now_ms,
                "summary": {"operation": "replace"},
                "manifest-list": manifest_list_path,
            }
        ],
    }
    super_table.storage.write_json(metadata_path, metadata_payload)

    # Convenience pointer
    super_table.storage.write_json(
        os.path.join(base, "latest.json"),
        {"version": version, "metadata": metadata_path, "manifest_list": manifest_list_path},
    )

    logger.debug(f"[mirror][iceberg] wrote {metadata_path} with {len(resources)} files")



# ---------------------------------------------------------------------------
# Standard Iceberg writer (v2 metadata + Avro manifests)
# ---------------------------------------------------------------------------
# Notes:
# - We keep the existing "iceberg-lite" JSON mirror above for backward compatibility.
# - The standard writer writes Iceberg V2 metadata and Avro manifests under:
#     <org>/<super>/iceberg/<table>/{data,metadata}
#   and updates metadata/version-hint.text to point to vN.metadata.json.
#
#     metadata/v<N>.metadata.json    the table: its columns, its one snapshot
#     metadata/snap-...avro          that snapshot's manifest list
#     metadata/<uuid>-m0.avro        its manifest: every data file of the table
#     metadata/version-hint.text     N
#     data/<hash>_<name>             copies of the files version N names
#     _mirror_state.json             what version N holds (mirror_common)
#
# - A version names every file of the table as added by its one snapshot; the
#   copies of files that left the table are deleted when the version that
#   does not name them is written, so no version before the newest is named.
#   Versions are counted by the mirror itself.  They were the table's
#   snapshot version plus one: a table that was dropped and written again
#   began at 2 again, below the versions of the table before it, and a reader
#   that looks for the newest version found one of those.
# - The table's columns are taken from its files (mirror_schema), each with a
#   number it keeps from one version to the next.  The schema used to be made
#   from a list of columns, and a snapshot's schema is a dict: it had no
#   fields, and no reader could find a column.
# - Only the files that are new to the mirror are copied, and the copies of
#   files the table no longer has are removed (mirror_common).  Every file
#   was copied at every write, and only the copies of ``mirror_live`` files
#   were ever removed.
#
# References:
# - Iceberg spec: https://iceberg.apache.org/spec/
#   (manifest list fields, manifest entry/data file fields, table metadata fields)

import json as _json
import re as _re
import struct as _struct
import uuid as _uuid
from typing import Optional, Tuple

from supertable.mirroring import mirror_cast, mirror_common, mirror_schema


_AVRO_MAGIC = b"Obj\x01"


def _zigzag(n: int) -> int:
    # zigzag for signed longs
    return (n << 1) ^ (n >> 63)


def _encode_varint(n: int) -> bytes:
    # LEB128 encoding for unsigned int
    out = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        if n:
            out.append(b | 0x80)
        else:
            out.append(b)
            break
    return bytes(out)


def _encode_long(n: int) -> bytes:
    return _encode_varint(_zigzag(int(n)))


def _encode_int(n: int) -> bytes:
    return _encode_long(int(n))


def _encode_bool(v: bool) -> bytes:
    return b"\x01" if v else b"\x00"


def _encode_bytes(b: bytes) -> bytes:
    return _encode_long(len(b)) + b


def _encode_string(s: str) -> bytes:
    b = s.encode("utf-8")
    return _encode_bytes(b)


def _encode_float(v: float) -> bytes:
    return _struct.pack("<f", float(v))


def _encode_double(v: float) -> bytes:
    return _struct.pack("<d", float(v))


def _encode_map_str_keys(val: Dict[str, Any], value_schema: Any) -> bytes:
    # Avro maps have string keys.
    if not val:
        return _encode_long(0)
    items = list(val.items())
    out = bytearray()
    out.extend(_encode_long(len(items)))
    for k, v in items:
        out.extend(_encode_string(str(k)))
        out.extend(_encode_datum(value_schema, v))
    out.extend(_encode_long(0))
    return bytes(out)


def _encode_array(items: List[Any], item_schema: Any) -> bytes:
    if not items:
        return _encode_long(0)
    out = bytearray()
    out.extend(_encode_long(len(items)))
    for it in items:
        out.extend(_encode_datum(item_schema, it))
    out.extend(_encode_long(0))
    return bytes(out)


def _normalize_schema(schema: Any) -> Any:
    # Allow schema to be referenced by name (string) inside the same file.
    return schema


def _encode_union(schemas: List[Any], value: Any) -> bytes:
    # Choose branch based on value type / None.
    if value is None:
        # prefer 'null' if present
        for idx, s in enumerate(schemas):
            if s == "null" or (isinstance(s, dict) and s.get("type") == "null"):
                return _encode_long(idx)
        # otherwise first branch
        return _encode_long(0) + _encode_datum(schemas[0], value)

    # Non-null: pick first non-null branch that matches roughly.
    for idx, s in enumerate(schemas):
        if s == "null" or (isinstance(s, dict) and s.get("type") == "null"):
            continue
        return _encode_long(idx) + _encode_datum(s, value)
    # fallback
    return _encode_long(0) + _encode_datum(schemas[0], value)


def _encode_record(schema: Dict[str, Any], value: Dict[str, Any]) -> bytes:
    out = bytearray()
    for f in schema.get("fields", []):
        name = f["name"]
        f_schema = f["type"]
        out.extend(_encode_datum(f_schema, value.get(name)))
    return bytes(out)


def _encode_datum(schema: Any, value: Any) -> bytes:
    schema = _normalize_schema(schema)
    if isinstance(schema, list):
        return _encode_union(schema, value)
    if isinstance(schema, str):
        if schema == "null":
            return b""
        if schema == "boolean":
            return _encode_bool(bool(value))
        if schema == "int":
            return _encode_int(int(value))
        if schema == "long":
            return _encode_long(int(value))
        if schema == "float":
            return _encode_float(float(value))
        if schema == "double":
            return _encode_double(float(value))
        if schema == "bytes":
            return _encode_bytes(value if isinstance(value, (bytes, bytearray)) else bytes(value))
        if schema == "string":
            return _encode_string("" if value is None else str(value))
        raise ValueError(f"Unsupported primitive schema: {schema}")

    if isinstance(schema, dict):
        t = schema.get("type")
        if isinstance(t, list):
            return _encode_union(t, value)
        if t == "record":
            return _encode_record(schema, value or {})
        if t == "array":
            return _encode_array(value or [], schema["items"])
        if t == "map":
            return _encode_map_str_keys(value or {}, schema["values"])
        if t == "fixed":
            size = int(schema["size"])
            b = value if isinstance(value, (bytes, bytearray)) else bytes(value)
            if len(b) != size:
                raise ValueError(f"Fixed size mismatch: expected {size}, got {len(b)}")
            return bytes(b)
        raise ValueError(f"Unsupported complex schema type: {t}")

    raise ValueError(f"Unsupported schema: {schema!r}")


def _encode_avro_header(schema: Dict[str, Any], metadata: Dict[str, bytes]) -> Tuple[bytes, bytes]:
    schema_json = _json.dumps(schema, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    # The blocks are written as they are.  A file that does not name its
    # codec is one without compression by Avro's own rule, but pyiceberg
    # takes it for the table's default (gzip) and refuses it: the codec is
    # named.
    meta_map: Dict[str, bytes] = {"avro.schema": schema_json, "avro.codec": b"null", **metadata}

    out = bytearray()
    out.extend(_AVRO_MAGIC)

    # metadata map: map<string, bytes>
    out.extend(_encode_map_str_keys(meta_map, "bytes"))

    sync = _uuid.uuid4().bytes  # 16 bytes
    out.extend(sync)
    return bytes(out), sync


def _avro_ocf_dump(schema: Dict[str, Any], records: List[Dict[str, Any]], metadata: Optional[Dict[str, bytes]] = None) -> bytes:
    payload = bytearray()
    for r in records:
        payload.extend(_encode_datum(schema, r))
    return _avro_ocf(schema, len(records), bytes(payload), metadata)


def _avro_ocf(schema: Dict[str, Any], count: int, payload: bytes, metadata: Optional[Dict[str, bytes]] = None) -> bytes:
    """An Avro object container file of *count* records of *schema*, whose
    encoding is *payload*: a header and one block."""
    header, sync = _encode_avro_header(schema, metadata or {})
    if not count:
        return header                                # a file of no records has no block
    return header + _encode_long(count) + _encode_long(len(payload)) + payload + sync


def _new_snapshot_id() -> int:
    # Similar to Iceberg's Java reference suggestion: XOR halves of uuid4, keep positive.
    u = _uuid.uuid4().bytes
    hi = int.from_bytes(u[:8], "big", signed=False)
    lo = int.from_bytes(u[8:], "big", signed=False)
    val = (hi ^ lo) & ((1 << 63) - 1)
    # ensure non-zero
    return val or 1


def _storage_path_to_uri(storage: Any, object_path: str) -> str:
    """*object_path* as a reader outside this process finds it.

    An Iceberg table names its files by where they are, in full: its
    location, its manifests and every data file.  A path relative to the
    lake's folder means something to this process only.
    """
    if "://" in object_path:
        return object_path
    from supertable.storage.local_storage import LocalStorage
    if isinstance(storage, LocalStorage):
        return "file://" + os.path.normpath(storage.absolute_path(object_path))
    # The object's key is the path under the storage's base prefix.
    key = object_path.lstrip("/")
    with_base = getattr(storage, "_with_base", None)
    if callable(with_base):
        try:
            key = str(with_base(object_path))
        except Exception:
            pass
    container = getattr(storage, "container_name", None)
    if isinstance(container, str) and container:
        # Azure, as this library itself is pointed at a container
        # (``azure_storage._parse_abfss``).
        account = getattr(getattr(storage, "svc", None), "account_name", None)
        if isinstance(account, str) and account:
            return f"abfss://{container}@{account}.dfs.core.windows.net/{key}"
        return object_path
    bucket = getattr(storage, "bucket_name", None)
    if not isinstance(bucket, str):
        bucket = getattr(storage, "bucket", None)
    if isinstance(bucket, str) and bucket:
        scheme = "gs" if type(storage).__name__ == "GCSStorage" else "s3"
        return f"{scheme}://{bucket}/{key}"
    return object_path


def _binary_copy_if_possible(storage: Any, src_path: str, dst_path: str) -> bool:
    """Copy bytes, return True on success, False on failure.

    Signature matches the Delta/Parquet writers for consistency.
    """
    storage.makedirs(os.path.dirname(dst_path))

    if hasattr(storage, "copy"):
        try:
            storage.copy(src_path, dst_path)
            return True
        except Exception as e:
            logger.warning(f"[mirror][iceberg] storage.copy failed ({src_path} -> {dst_path}): {e}")

    read_bytes = getattr(storage, "read_bytes", None)
    write_bytes = getattr(storage, "write_bytes", None)
    if callable(read_bytes) and callable(write_bytes):
        try:
            mirror_common.put_whole(storage, dst_path, read_bytes(src_path))
            return True
        except Exception as e:
            logger.warning(f"[mirror][iceberg] byte copy failed ({src_path} -> {dst_path}): {e}")

    return False


def _read_json_if_exists(storage: Any, path: str) -> Optional[Dict[str, Any]]:
    read_json = getattr(storage, "read_json", None)
    if callable(read_json):
        try:
            return read_json(path)
        except Exception:
            return None
    read_bytes = getattr(storage, "read_bytes", None)
    if callable(read_bytes):
        try:
            return _json.loads(read_bytes(path).decode("utf-8"))
        except Exception:
            return None
    return None


def _read_text_if_exists(storage: Any, path: str) -> Optional[str]:
    read_bytes = getattr(storage, "read_bytes", None)
    if callable(read_bytes):
        try:
            return read_bytes(path).decode("utf-8")
        except Exception:
            return None
    return None


# The two Avro schemas below name the fields a format-version 2 table must
# have, with the numbers the Iceberg specification gives them, and none of
# the optional ones: a reader takes a manifest's fields by their numbers and
# reads one that is not there as NULL.  The optional ones this writer has
# nothing to put into (the column statistics of a data file, the partition
# summaries of a manifest) are maps and lists whose keys and elements have
# numbers of their own; written as plain Avro maps and arrays, without those
# numbers, they made the files unreadable ("missing element-id").

def _manifest_file_avro_schema(partition_record_name: str = "r102") -> Dict[str, Any]:
    """The entries of a manifest (``manifest_entry``) of an unpartitioned table."""
    partition_schema = {"type": "record", "name": partition_record_name, "fields": []}

    data_file = {
        "type": "record",
        "name": "r2",
        "fields": [
            {"name": "content", "type": "int", "field-id": 134},
            {"name": "file_path", "type": "string", "field-id": 100},
            {"name": "file_format", "type": "string", "field-id": 101},
            {"name": "partition", "type": partition_schema, "field-id": 102},
            {"name": "record_count", "type": "long", "field-id": 103},
            {"name": "file_size_in_bytes", "type": "long", "field-id": 104},
        ],
    }

    manifest_entry = {
        "type": "record",
        "name": "manifest_entry",
        "fields": [
            {"name": "status", "type": "int", "field-id": 0},
            {"name": "snapshot_id", "type": ["null", "long"], "default": None, "field-id": 1},
            {"name": "sequence_number", "type": ["null", "long"], "default": None, "field-id": 3},
            {"name": "file_sequence_number", "type": ["null", "long"], "default": None, "field-id": 4},
            {"name": "data_file", "type": data_file, "field-id": 2},
        ],
    }
    return manifest_entry


def _manifest_list_avro_schema() -> Dict[str, Any]:
    """The entries of a manifest list (``manifest_file``)."""
    manifest_file = {
        "type": "record",
        "name": "manifest_file",
        "fields": [
            {"name": "manifest_path", "type": "string", "field-id": 500},
            {"name": "manifest_length", "type": "long", "field-id": 501},
            {"name": "partition_spec_id", "type": "int", "field-id": 502},
            {"name": "content", "type": "int", "field-id": 517},
            {"name": "sequence_number", "type": "long", "field-id": 515},
            {"name": "min_sequence_number", "type": "long", "field-id": 516},
            {"name": "added_snapshot_id", "type": "long", "field-id": 503},
            {"name": "added_files_count", "type": "int", "field-id": 504},
            {"name": "existing_files_count", "type": "int", "field-id": 505},
            {"name": "deleted_files_count", "type": "int", "field-id": 506},
            {"name": "added_rows_count", "type": "long", "field-id": 512},
            {"name": "existing_rows_count", "type": "long", "field-id": 513},
            {"name": "deleted_rows_count", "type": "long", "field-id": 514},
        ],
    }
    return manifest_file


def _manifest_entries(snapshot_id: int, files: List[Tuple[str, int, int]]) -> bytes:
    """The entries of a manifest for *files*, ``(where it is, rows, bytes)``
    each, as ``_encode_datum`` writes them from ``_manifest_file_avro_schema``.

    Every version names every file of the table, so this is written for
    every file at every write.  Through the schema, value by value, it took
    50 microseconds a file, which for a table of 3,000 files was most of
    what the mirror cost a write.  The entries differ in three values: they
    are written here as the bytes they are.  (That the two agree is tested:
    a field added to the schema has to be added here.)
    """
    # status 1, added by this snapshot; snapshot_id, the second of ["null",
    # "long"]; no sequence number and no file sequence number (the
    # snapshot's, as for every file a snapshot adds); content 0, data.
    before = b"\x02" + b"\x02" + _encode_long(snapshot_id) + b"\x00" + b"\x00" + b"\x00"
    file_format = _encode_string("PARQUET")          # and after it the partition: of no fields, no bytes
    out = bytearray()
    for where, rows, size in files:
        path = where.encode("utf-8")
        out += before
        out += _encode_long(len(path))
        out += path
        out += file_format
        out += _encode_long(rows)
        out += _encode_long(size)
    return bytes(out)


_METADATA_FILE = _re.compile(r"^v(\d+)\.metadata\.json$")
_HINT = "version-hint.text"


def _metadata_path(metadata_dir: str, version: int) -> str:
    return os.path.join(metadata_dir, f"v{int(version)}.metadata.json")


def _current_schema(metadata: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    """The schema a table's metadata says is the current one."""
    if not isinstance(metadata, dict):
        return None
    schemas = metadata.get("schemas")
    if isinstance(schemas, list) and schemas:
        current = metadata.get("current-schema-id")
        for schema in schemas:
            if isinstance(schema, dict) and schema.get("schema-id") == current:
                return schema
        return schemas[-1] if isinstance(schemas[-1], dict) else None
    schema = metadata.get("schema")                  # format-version 1
    return schema if isinstance(schema, dict) else None


def _the_mirror_as_it_is(storage, base: str, metadata_dir: str,
                         snapshot_version: int = 0) -> Tuple[Dict[str, Any], Optional[Dict[str, Any]], bool]:
    """The record of the mirror in *base*, the metadata of its newest
    version, and whether its folders are to be looked through for what no
    version names.

    A mirror without a record that can be used was written by the writer
    before this one, or not at all.  What that left is not counted on (it
    named every data file by a path only this process understands, and its
    schema had no fields), but the table stays the table it was to a reader:
    its uuid is kept, its sequence numbers and its versions count on, and
    whatever numbers its columns had are theirs still.
    """
    state = mirror_common.read_state(storage, base, "iceberg")
    if state is not None:
        recorded = int(state["version"])
        before = _read_json_if_exists(storage, _metadata_path(metadata_dir, recorded))
        if isinstance(before, dict):
            # A write that stopped after its metadata and before its record
            # left a version above the record's.  It may have been read: the
            # next version counts on from it, in its sequence numbers and in
            # the numbers of its columns as well as in its name.
            newest = recorded
            while storage.exists(_metadata_path(metadata_dir, newest + 1)):
                newest += 1
            missed_snapshot = not mirror_common.record_follows(state, snapshot_version)
            if missed_snapshot:
                versions = (int(match.group(1)) for name in mirror_common.names_in(storage, metadata_dir)
                            if (match := _METADATA_FILE.match(name)))
                newest = max(newest, max(versions, default=0))
            if newest == recorded:
                return state, before, False
            logger.warning(f"[mirror][iceberg] {base}: version {newest} is there and the record is of "
                           f"{recorded}; the next version counts on from {newest}")
            later = _read_json_if_exists(storage, _metadata_path(metadata_dir, newest))
            state["version"] = newest
            return state, (later if isinstance(later, dict) else before), True
        logger.warning(f"[mirror][iceberg] {base}: the record names version {state['version']}, "
                       f"whose metadata is not there; the mirror is made anew")

    versions = sorted(
        int(found.group(1)) for found in map(_METADATA_FILE.match, mirror_common.names_in(storage, metadata_dir))
        if found)
    hinted: Optional[int] = None
    try:
        hinted = int((_read_text_if_exists(storage, os.path.join(metadata_dir, _HINT)) or "").strip())
    except ValueError:
        hinted = None
    before = None
    for version in ([hinted] if hinted is not None else []) + versions[::-1]:
        before = _read_json_if_exists(storage, _metadata_path(metadata_dir, version))
        if isinstance(before, dict):
            break
        before = None
    fresh = mirror_common.new_state("iceberg")
    fresh["version"] = max(versions + [hinted or 0, int(state["version"]) if state is not None else 0])
    return fresh, before, True


def _remove_unnamed(storage, directory: str, named, what: str) -> int:
    """Delete from *directory* every file whose name is not in *named*; how
    many.  What goes wrong leaves the files where they are."""
    removed = 0
    try:
        for name in mirror_common.names_in(storage, directory):
            if name not in named and mirror_common.remove(storage, os.path.join(directory, name), what):
                removed += 1
    except Exception as e:
        logger.warning(f"[mirror][iceberg] {directory} was not looked through for {what}: {e}")
    return removed


def _write_iceberg_standard(super_table, table_name: str, simple_snapshot: Dict[str, Any]) -> Dict[str, str]:
    """Bring the Iceberg mirror of *table_name* to *simple_snapshot*: a new
    version that names the table's files, or none when nothing changed.
    Returns the columns that are not in the mirror's schema, each with why."""
    base = os.path.join(super_table.organization, super_table.super_name, "iceberg", table_name)
    metadata_dir = os.path.join(base, "metadata")
    data_dir = os.path.join(base, "data")

    storage = super_table.storage
    storage.makedirs(metadata_dir)
    storage.makedirs(data_dir)
    write_bytes = getattr(storage, "write_bytes", None)
    if not callable(write_bytes):
        raise RuntimeError("storage.write_bytes is required for standard Iceberg mirroring")

    options = mirror_common.handed(simple_snapshot)
    footers = options.get("footers")
    files = mirror_common.wanted(simple_snapshot)

    snapshot_version = int(simple_snapshot.get("snapshot_version", 0) or 0)
    state, before, look = _the_mirror_as_it_is(storage, base, metadata_dir, snapshot_version)
    if before is None and not files:
        logger.info(f"[mirror][iceberg] '{table_name}' has no files yet; nothing written")
        return {}

    # --- What the mirror holds after this, and what of it is new -------------
    # The copies whose columns are given the type of the others' are written here.
    taken, files, cast, not_cast = mirror_cast.settled(
        mirror_schema.ICEBERG, storage, data_dir, files, state, footers)

    # --- The table's columns --------------------------------------------------
    # With the numbers they had in the version before, and in its order.
    before_schema = _current_schema(before)
    before_fields = (before_schema or {}).get("fields") or []
    fields = before_fields
    last_column_id = int((before or {}).get("last-column-id") or 0)
    left: Dict[str, str] = state.get("left_out") or {}
    before_mapping: Any = None
    try:
        before_mapping = _json.loads(((before or {}).get("properties") or {}).get("schema.name-mapping.default") or "null")
    except Exception:
        before_mapping = None
    name_mapping = before_mapping if isinstance(before_mapping, list) else []
    if taken.holds:
        shapes = taken.shapes_as_read()
        columns = mirror_schema.described(
            mirror_schema.ICEBERG, shapes,
            first=[str(field.get("name")) for field in before_fields if isinstance(field, dict)])
        fields, last_column_id = mirror_schema.iceberg_schema(columns, before_schema, last_column_id)
        if not fields:
            raise RuntimeError(f"none of the columns of '{table_name}' has an Iceberg type")
        left = mirror_cast.with_reasons(mirror_schema.left_out(columns), not_cast)
        name_mapping, last_column_id = mirror_schema.iceberg_name_mapping(
            fields, shapes, before_mapping, last_column_id)
    if left and left != (state.get("left_out") or {}):
        logger.warning(
            f"[mirror][iceberg] '{table_name}': not in the mirror's schema: "
            + "; ".join(f"{name} ({why})" for name, why in left.items()))
    schema_id = int((before_schema or {}).get("schema-id") or 0)
    if before_schema is not None and fields != before_fields:
        schema_id += 1                               # another schema, to a reader that keeps them by number
    tidy = bool(look or options.get("tidy") or not mirror_common.record_follows(state, snapshot_version))
    kept: List[Any] = [entry for entry in (state.get("artifacts") or [])
                       if isinstance(entry, list) and len(entry) == 2 and isinstance(entry[1], list)]

    if not (look or taken.new or taken.gone or fields != before_fields):
        if mirror_common.record_snapshot(state, snapshot_version) or taken.learned:
            state.update(shapes=taken.shapes, files=taken.holds, left_out=left, **cast)
            mirror_common.write_state(storage, base, state)
        if tidy:
            mirror_common.tidy_copies(storage, data_dir, taken.holds, files, _binary_copy_if_possible,
                                      "version", "[mirror][iceberg]")
            _remove_unnamed(storage, metadata_dir, {_HINT} | {name for _version, names in kept for name in names},
                            "a file no version names")
        logger.info(f"[mirror][iceberg] '{table_name}': nothing changed since version {state['version']}; "
                    f"nothing written")
        return left

    # --- The copies of the files that are new ---------------------------------
    # A file that cannot be copied makes no version: the last one stays.  It
    # used to be named where it lies in the table's own folder, which the
    # table deletes it from when it is done with it.
    for name, file in taken.new:
        if file.cast:
            continue                                   # written above
        mirror_common.ask_before_change()
        if not _binary_copy_if_possible(storage, file.source, os.path.join(data_dir, name)):
            raise RuntimeError(f"Failed to copy data file into Iceberg table dir: {file.source}")

    # --- The version ----------------------------------------------------------
    # One above the mirror's newest, whatever the table's snapshot version
    # is, and never one that is there: a reader may have read it.
    version = max(int(state["version"]), 0) + 1
    while look and storage.exists(_metadata_path(metadata_dir, version)):
        version += 1
    if not look and taken.new and storage.exists(_metadata_path(metadata_dir, version)):
        # Copying takes as long as the files are large, and the table lock
        # this runs under can be lost meanwhile: another writer has mirrored
        # a newer snapshot.  Its version stands, and the next write counts
        # on from it.
        raise RuntimeError(
            f"version {version} of the Iceberg mirror of '{table_name}' was written by another writer meanwhile")
    now_ms = _now_ms()
    table_uuid = (before or {}).get("table-uuid") or _stable_table_uuid(
        super_table.organization, super_table.super_name, table_name)
    sequence_number = int((before or {}).get("last-sequence-number") or 0) + 1
    snapshot_id = _new_snapshot_id()
    schema_obj = {"type": "struct", "schema-id": schema_id, "fields": fields}

    # Where the copies are, to a reader: the folder's name once, not each file's.
    data_uri = _storage_path_to_uri(storage, data_dir).rstrip("/")
    named: List[Tuple[str, int, int]] = []
    for name, file in files.items():
        # A manifest has to say how many rows a file has (readers answer
        # ``count(*)`` from it): where the snapshot does not, the file does.
        rows = file.rows if file.rows >= 0 else mirror_common.rows_of_file(storage, file.source, footers)
        named.append((f"{data_uri}/{name}", int(rows), int(file.size)))
    added_rows = sum(rows for _where, rows, _size in named)
    added_bytes = sum(size for _where, _rows, size in named)

    artifacts: List[str] = []
    manifest_list_records: List[Dict[str, Any]] = []
    manifest_name = ""
    if named:
        manifest_name = f"{_uuid.uuid4().hex}-m0.avro"
        manifest_path_obj = os.path.join(metadata_dir, manifest_name)
        manifest_bytes = _avro_ocf(_manifest_file_avro_schema(), len(named), _manifest_entries(snapshot_id, named), metadata={
            "schema": _json.dumps(schema_obj, separators=(",", ":"), ensure_ascii=False).encode("utf-8"),
            "schema-id": str(schema_id).encode("utf-8"),
            "partition-spec": b"[]",
            "partition-spec-id": b"0",
            "format-version": b"2",
            "content": b"data",
        })
        write_bytes(manifest_path_obj, manifest_bytes)
        artifacts.append(manifest_name)
        manifest_list_records.append(
            {
                "manifest_path": _storage_path_to_uri(storage, manifest_path_obj),
                "manifest_length": len(manifest_bytes),
                "partition_spec_id": 0,
                "content": 0,
                "sequence_number": sequence_number,
                "min_sequence_number": sequence_number,
                "added_snapshot_id": snapshot_id,
                "added_files_count": len(named),
                "existing_files_count": 0,
                "deleted_files_count": 0,
                "added_rows_count": added_rows,
                "existing_rows_count": 0,
                "deleted_rows_count": 0,
            }
        )

    manifest_list_name = f"snap-{snapshot_id}-{version}-{_uuid.uuid4().hex}.avro"
    manifest_list_obj = os.path.join(metadata_dir, manifest_list_name)
    write_bytes(manifest_list_obj, _avro_ocf_dump(_manifest_list_avro_schema(), manifest_list_records, metadata={
        "snapshot-id": str(snapshot_id).encode("utf-8"),
        "parent-snapshot-id": b"null",
        "sequence-number": str(sequence_number).encode("utf-8"),
        "format-version": b"2",
    }))
    artifacts.append(manifest_list_name)

    # Iceberg v2 metadata json.  One snapshot: the table as it is now.  The
    # copies of the files of a version before it are gone, so no version
    # before it is named as one that can be read.
    metadata_payload = {
        "format-version": 2,
        "table-uuid": table_uuid,
        "location": _storage_path_to_uri(storage, base),
        "last-sequence-number": sequence_number,
        "last-updated-ms": int(now_ms),
        "last-column-id": int(last_column_id),
        "schemas": [schema_obj],
        "current-schema-id": schema_id,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "default-spec-id": 0,
        "last-partition-id": 999,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "default-sort-order-id": 0,
        "properties": {
            "created-by": "supertable",
            "write.format.default": "parquet",
            # The files carry no field numbers: which name in a file is
            # which field of the schema.
            "schema.name-mapping.default": _json.dumps(name_mapping, separators=(",", ":"), ensure_ascii=False),
        },
        "current-snapshot-id": snapshot_id,
        "snapshots": [
            {
                "snapshot-id": snapshot_id,
                "sequence-number": sequence_number,
                "timestamp-ms": int(now_ms),
                "summary": {
                    "operation": "append",
                    "added-data-files": str(len(named)),
                    "added-records": str(added_rows),
                    "added-files-size": str(added_bytes),
                    "total-data-files": str(len(named)),
                    "total-records": str(added_rows),
                    "total-files-size": str(added_bytes),
                    "total-delete-files": "0",
                    "total-position-deletes": "0",
                    "total-equality-deletes": "0",
                },
                "manifest-list": _storage_path_to_uri(storage, manifest_list_obj),
                "schema-id": schema_id,
            }
        ],
        "snapshot-log": [{"timestamp-ms": int(now_ms), "snapshot-id": snapshot_id}],
        "metadata-log": [],
        "refs": {"main": {"snapshot-id": snapshot_id, "type": "branch"}},
    }

    # Write vN.metadata.json and version-hint.text, each whole: a reader that
    # opens one while it is written finds the one before it.
    meta_path = _metadata_path(metadata_dir, version)
    mirror_common.put_whole(
        storage, meta_path, _json.dumps(metadata_payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8"))
    artifacts.append(os.path.basename(meta_path))
    mirror_common.put_whole(storage, os.path.join(metadata_dir, _HINT), str(version).encode("utf-8"))

    # Convenience pointer (keep previous behavior, but point to the standard metadata)
    mirror_common.ask_before_change()
    storage.write_json(
        os.path.join(base, "latest.json"),
        {
            "version": version,
            "metadata": meta_path,
            "manifest_list": manifest_list_obj,
            "iceberg": {"version_hint": os.path.join(metadata_dir, _HINT)},
        },
    )

    # --- The record of it, and what the version no longer names --------------
    # The files of the version before this one are kept, for a reader that
    # has just been handed it; those of the versions before that are removed.
    still, done_with = kept[-1:], kept[:-1]
    state.update(
        version=version,
        shapes=taken.shapes,
        files=taken.holds,
        left_out=left,
        artifacts=still + [[version, artifacts]],
        **cast,
    )
    mirror_common.record_snapshot(state, snapshot_version)
    mirror_common.write_state(storage, base, state)

    for name in taken.gone:
        mirror_common.remove(storage, os.path.join(data_dir, name), "the copy of a file the table no longer has")
    for _version, names in done_with:
        for name in names:
            mirror_common.remove(storage, os.path.join(metadata_dir, str(name)), "a file of an earlier version")
    if tidy:
        mirror_common.tidy_copies(storage, data_dir, taken.holds, files, _binary_copy_if_possible,
                                  "version", "[mirror][iceberg]")
        _remove_unnamed(storage, metadata_dir,
                        {_HINT} | {str(name) for _version, names in state["artifacts"] for name in names},
                        "a file no version names")

    logger.info(
        f"[mirror][iceberg] wrote standard v{version} "
        f"(files={len(named)}, copied={len(taken.new)}, removed={len(taken.gone)}, "
        f"manifest={manifest_name or '-'}, manifest_list={manifest_list_name})"
    )
    return left


# Patch the original entrypoint to *also* attempt writing standard Iceberg.
_write_iceberg_table_iceberg_lite = write_iceberg_table


def write_iceberg_table(super_table, table_name: str, simple_snapshot: Dict[str, Any]) -> Dict[str, str]:  # type: ignore[override]
    """
    Mirror as:
    1) Standard Iceberg v2 (metadata + Avro manifests) under metadata/ + data/
    2) Iceberg-lite JSON (legacy) under metadata/ + manifests/ (best-effort fallback)

    Raises what the standard writer raised, after the fallback: no reader of
    Iceberg reads that, and the table it is pointed to is the last one.
    """
    try:
        return _write_iceberg_standard(super_table, table_name, simple_snapshot)
    except Exception as e:
        logger.warning(f"[mirror][iceberg] standard writer failed, falling back to iceberg-lite: {e}")
        # Not for a worker whose claim on the folder is over: this raises.
        mirror_common.ask_before_change()
        _write_iceberg_table_iceberg_lite(super_table, table_name, simple_snapshot)
        raise

"""Publish a Parquet mirror as an immutable, verified generation."""

import hashlib
import json
import posixpath
import re
import uuid

from supertable.mirroring.mirror_common import names_in, put_whole, sha256_object
from supertable.mirroring.mirror_parquet import _binary_copy_if_possible

FORMAT = "PARQUET_MANIFEST"
FOLDER = "parquet_manifest"


def _base(super_table, table):
    return posixpath.join(super_table.organization, super_table.super_name, FOLDER, table)


def _path(base, key, prefix):
    if (not isinstance(key, str) or not key.startswith(prefix + "/") or "\\" in key
            or any(part in {"", ".", ".."} for part in key.split("/"))):
        raise ValueError(f"Invalid Parquet mirror path {key!r}")
    return posixpath.join(base, key)


def _read_manifest(storage, base, pointer):
    data = storage.read_bytes(_path(base, pointer["manifest"], "manifests"))
    if hashlib.sha256(data).hexdigest() != pointer["sha256"]:
        raise ValueError("Parquet mirror manifest checksum mismatch")
    manifest = json.loads(data)
    if (manifest["format_version"] != 1 or manifest["generation"] != pointer["generation"]
            or manifest["snapshot_path"] != pointer["snapshot_path"]
            or manifest["leaf_version"] != pointer["leaf_version"]):
        raise ValueError("Parquet mirror manifest identity mismatch")
    for file in manifest["files"]:
        _path(base, file["file"], "objects")
    return manifest


def published_generations(super_table, table):
    """The generations the table's manifests folder names: every one that
    was published, by this release or an earlier one, and is still there."""
    names = names_in(super_table.storage, posixpath.join(_base(super_table, table), "manifests"))
    return sorted(name[:-5] for name in names if re.fullmatch(r"[0-9a-f]{32}\.json", name))


def resolve_manifest(super_table, table, catalog):
    """Resolve one generation for the lifetime of a reader's scan."""
    org, sup = super_table.organization, super_table.super_name
    pointer = catalog.get_parquet_manifest(org, sup, table)
    if pointer is None:
        raise FileNotFoundError(f"No published Parquet mirror manifest for {org}/{sup}/{table}")
    base = _base(super_table, table)
    return {**_read_manifest(super_table.storage, base, pointer), "base_path": base}


def write_parquet_manifest(super_table, table, snapshot, *, catalog, token, snapshot_path):
    org, sup = super_table.organization, super_table.super_name
    storage = super_table.storage
    leaf = catalog.get_own_leaf(org, sup, table)
    if not leaf or leaf["path"] != snapshot_path:
        raise RuntimeError(f"Native snapshot changed before mirroring {org}/{sup}/{table}")
    base = _base(super_table, table)
    generation = uuid.uuid4().hex
    pointer = catalog.get_parquet_manifest(org, sup, table)
    prior = {}
    if pointer:
        try:
            prior = {item["source"]: item for item in _read_manifest(storage, base, pointer)["files"]}
        except (OSError, KeyError, TypeError, ValueError):
            pass

    files = []
    for resource in snapshot["resources"]:
        source = resource["file"]
        expected_rows = resource.get("rows")
        if expected_rows is not None:
            expected_rows = int(expected_rows)
        source_id = hashlib.sha256(source.encode()).hexdigest()
        size = storage.size(source)
        if resource.get("file_size") and size != int(resource["file_size"]):
            raise ValueError(f"Parquet mirror source size changed: {source}")
        old = prior.get(source_id)
        if (old is not None and old["size"] == size
                and (expected_rows is None or old["rows"] == expected_rows)):
            old_path = _path(base, old["file"], "objects")
            try:
                if storage.size(old_path) == size and sha256_object(storage, old_path) == old["sha256"]:
                    files.append(old)
                    continue
            except FileNotFoundError:
                pass

        key = f"objects/{generation}/{len(files)}.parquet"
        destination = _path(base, key, "objects")
        expected = resource.get("mirror_live_sha256") or sha256_object(storage, source)
        if (not _binary_copy_if_possible(storage, source, destination)
                or storage.size(destination) != size or sha256_object(storage, destination) != expected):
            raise ValueError(f"Parquet mirror copy could not be verified: {source}")
        footer = storage.read_parquet_metadata(destination)
        if expected_rows is not None and footer.num_rows != expected_rows:
            raise ValueError(f"Parquet mirror row count changed: {source}")
        file_schema = hashlib.sha256(memoryview(footer.schema.to_arrow_schema().serialize())).hexdigest()
        files.append({"file": key, "source": source_id, "rows": footer.num_rows, "size": size, "sha256": expected,
                      "schema_sha256": file_schema})

    manifest = {
        "format_version": 1,
        "generation": generation,
        "snapshot_path": snapshot_path,
        "leaf_version": leaf["version"],
        "snapshot_version": snapshot["snapshot_version"],
        "schema": snapshot.get("schema", {}),
        "rows": sum(file["rows"] for file in files),
        "files": files,
    }
    key = f"manifests/{generation}.json"
    path = _path(base, key, "manifests")
    storage.makedirs(posixpath.dirname(path))
    data = json.dumps(manifest, ensure_ascii=False, allow_nan=False).encode()
    put_whole(storage, path, data)
    if storage.read_bytes(path) != data:
        raise ValueError("Parquet mirror manifest could not be verified")
    publication = {"generation": generation, "manifest": key, "snapshot_path": snapshot_path,
                   "leaf_version": leaf["version"], "sha256": hashlib.sha256(data).hexdigest()}
    if not catalog.publish_parquet_manifest(org, sup, table, token, snapshot_path, generation, publication):
        raise RuntimeError(f"Parquet mirror publication was fenced for {org}/{sup}/{table}")
    return manifest

# route: supertable.mirroring.mirror_parquet
"""
Parquet mirror (latest-only projection)

Behavior:
- Copies current snapshot parquet files into a co-located table folder:
    <org>/<super>/parquet/<table>/files/
- Removes any previously co-located files that are not part of the current snapshot.
- Does **not** write any transaction logs or JSON metadata.
- No-op if there are no file changes (but still verifies dirs exist).

This mirrors the copy/delete semantics used by the Delta writer, minus _delta_log.
"""

from __future__ import annotations

import os
import hashlib
from typing import Any, Dict, List, Set, Tuple

from supertable.config.defaults import logger
from supertable.storage.storage_interface import ask_before_change


def _binary_copy_if_possible(storage, src_path: str, dst_path: str) -> bool:
    """Copy bytes from src_path to dst_path as efficiently as the backend allows.

    For MinIO, prefer server-side copy_object using CopySource (no download/upload).
    Falls back to storage.copy(), then read_bytes/write_bytes.
    """

    # --- MinIO fast-path (server-side copy) ---------------------------------
    client = getattr(storage, "client", None)
    if client is not None and hasattr(client, "copy_object"):
        # Try to discover bucket name from common attributes
        bucket = (
            getattr(storage, "bucket", None)
            or getattr(storage, "bucket_name", None)
            or getattr(storage, "_bucket", None)
            or getattr(storage, "_bucket_name", None)
        )
        if isinstance(bucket, str) and bucket:
            try:
                from minio.commonconfig import CopySource  # type: ignore

                storage.makedirs(os.path.dirname(dst_path))
                client.copy_object(bucket, dst_path, CopySource(bucket, src_path))
                return True
            except Exception as e:
                logger.warning(f"[mirror][minio] copy_object failed ({src_path} -> {dst_path}): {e}")

    # --- Generic backend copy ------------------------------------------------
    if hasattr(storage, "copy"):
        try:
            storage.makedirs(os.path.dirname(dst_path))
            storage.copy(src_path, dst_path)
            return True
        except Exception as e:
            logger.warning(f"[mirror] storage.copy failed ({src_path} -> {dst_path}): {e}")

    # --- Byte copy fallback --------------------------------------------------
    read_bytes = getattr(storage, "read_bytes", None)
    write_bytes = getattr(storage, "write_bytes_atomic", None)
    if not callable(write_bytes):
        write_bytes = getattr(storage, "write_bytes", None)
    if callable(read_bytes) and callable(write_bytes):
        try:
            storage.makedirs(os.path.dirname(dst_path))
            write_bytes(dst_path, read_bytes(src_path))
            return True
        except Exception as e:
            logger.warning(f"[mirror] byte copy failed ({src_path} -> {dst_path}): {e}")

    return False


def _list_co_located_paths(storage, table_files_dir: str) -> Set[str]:
    """
    Return set of already present co-located file relative names as 'files/<name>'.

    Tries storage.ls -> storage.listdir -> storage.list_files (StorageInterface
    canonical method) so that standard backends always succeed.

    Raises when the folder cannot be listed.  The failure used to be taken
    for an empty folder: nothing was then known to be obsolete, the files of
    the new snapshot were copied in beside every file of the last one, and
    the mirror held the rows a delete had just taken out beside the rows
    that stayed (a table of 1, 3, 4 mirrored as 1, 1, 2, 3, 3, 4, 4), with
    nothing logged.  A mirror that cannot be listed is not written: the last
    one stays as it is, and the caller reports the failure.
    """
    rels: Set[str] = set()
    try:
        entries: List[str] = []
        if hasattr(storage, "ls"):
            entries = storage.ls(table_files_dir) or []
        elif hasattr(storage, "listdir"):
            entries = ["/".join((table_files_dir.rstrip("/"), e)) for e in (storage.listdir(table_files_dir) or [])]
        elif hasattr(storage, "list_files"):
            # StorageInterface canonical listing method
            entries = storage.list_files(table_files_dir, "*") or []
    except Exception as e:
        raise RuntimeError(
            f"the folder of the Parquet mirror could not be listed ({table_files_dir}): {e}") from e
    for p in entries:
        fn = p.rstrip("/").split("/")[-1]
        if fn:
            rels.add("/".join(("files", fn)))
    return rels


def _mirror_path(catalog_file_path: str) -> str:
    """The stable relative location of a source file in the mirror."""
    base_name = catalog_file_path.rstrip("/").split("/")[-1]  # robust basename for URIs
    h = hashlib.md5(catalog_file_path.encode("utf-8")).hexdigest()[:8]
    return f"files/{h}_{base_name}"


def _remove_copy(storage, path: str) -> bool:
    for _ in range(2):
        try:
            storage.delete(path)
            return True
        except FileNotFoundError:
            return True
        except Exception as error:
            logger.warning(f"[mirror][parquet] failed to remove {path}: {error}")
    return False


def write_parquet_table(super_table, table_name: str, simple_snapshot: Dict[str, Any]) -> None:
    """
    Materialize a latest-only Parquet mirror for `table_name`:

      base = <org>/<super>/parquet/<table>
        files/

    Uses `simple_snapshot["resources"]` with entries like:
      { "file": "<uri>", "file_size": <int>, "rows": <int>, ... }
    """
    base = os.path.join(super_table.organization, super_table.super_name, "parquet", table_name)
    files_dir = os.path.join(base, "files")

    # Ensure target dirs exist
    super_table.storage.makedirs(files_dir)

    resources: List[Dict[str, Any]] = simple_snapshot.get("resources", [])

    # Previously co-located files (relative 'files/<name>')
    prev_paths = _list_co_located_paths(super_table.storage, files_dir)

    storage = super_table.storage
    current: Set[str] = set()
    new_destinations: List[str] = []
    try:
        for resource in resources:
            source = resource["file"]
            rel = _mirror_path(source)
            destination = os.path.join(base, rel)
            if rel in current:
                continue
            current.add(rel)
            already_present = rel in prev_paths
            if already_present:
                try:
                    existing_size = storage.size(destination)
                except FileNotFoundError:
                    already_present = False
                else:
                    expected = resource.get("file_size") or storage.size(source)
                    if existing_size == expected:
                        continue
            if not already_present:
                new_destinations.append(destination)
            ask_before_change()
            if not _binary_copy_if_possible(storage, source, destination):
                raise RuntimeError(f"Failed to copy data file into Parquet mirror: {source}")
    except BaseException:
        for destination in new_destinations:
            _remove_copy(storage, destination)
        raise

    to_remove = sorted(prev_paths - current)
    if to_remove:
        ask_before_change()
    left = [rel for rel in to_remove if not _remove_copy(storage, os.path.join(base, rel))]

    if left:
        # The mirror is every file in its folder: one that is obsolete and
        # still there is rows the table no longer has, served beside the
        # ones it does.  That was a warning under a write that reported the
        # mirror written; it is the mirror step's failure.  The next write
        # removes what is obsolete then.
        raise RuntimeError(
            f"{len(left)} obsolete file(s) could not be removed from the Parquet mirror of "
            f"'{table_name}'; until they are, it holds rows the table no longer has")

    logger.info(
        f"[mirror][parquet] updated '{table_name}' (files now={len(current)}, removed={len(to_remove)})"
    )

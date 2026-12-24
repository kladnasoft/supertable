# route: supertable.storage.local_storage
import errno
import fnmatch
import hashlib
import json
import os
import ntpath
import glob
import pyarrow as pa
import pyarrow.parquet as pq
import shutil
import tempfile
import time

from typing import Any, Dict, List, Optional

from supertable.config.homedir import get_app_home, unwritable_app_home
from supertable.config.settings import settings
from supertable.storage.storage_interface import (
    StorageInterface, _has_parent_segment, ask_before_change, before_change, json_text,
)


def _stage_prefix(path: str) -> str:
    # A successor may revoke only another attempt at the very same name.
    digest = hashlib.sha256(os.fsencode(os.path.basename(path))).hexdigest()
    return f".st-stage-{digest}-"


def _publish_claimed(temporary: str, target: str) -> None:
    """Invalidate a stalled predecessor's rename before replacing a pointer.

    A lease check alone cannot protect the interval inside rename. List
    before checking the lease, so a delayed cleanup never sees staging
    names created by its successor. Each attempt uses a new random name.
    Missing source means this attempt was superseded. No persistent lock
    survives a process exit, and a stopped process cannot block publication.
    """
    folder = os.path.dirname(target)
    name = os.path.basename(target)
    if ((os.path.basename(folder) == "_delta_log" and name.endswith(".json"))
            or (os.path.basename(folder) == "metadata" and name.endswith(".metadata.json"))):
        # Both formats number immutable versions. A new version must never
        # replace an existing one, including during recovery.
        ask_before_change()
        os.link(temporary, target)
        return
    prefix = _stage_prefix(target)
    stale = [entry for entry in os.listdir(folder)
             if entry.startswith(prefix) and entry != os.path.basename(temporary)]
    ask_before_change()
    for entry in stale:
        try:
            os.unlink(os.path.join(folder, entry))
        except FileNotFoundError:
            pass
    ask_before_change()
    os.replace(temporary, target)


class LocalStorage(StorageInterface):
    """
    A local disk-based implementation of StorageInterface.
    """

    def __init__(self, root: Optional[str] = None, allowed_roots=None):
        self._root = os.path.abspath(os.path.expanduser(os.fspath(root))) if root else None
        self._allowed_roots = tuple(
            os.path.realpath(os.path.abspath(os.path.expanduser(os.fspath(item))))
            for item in (allowed_roots or ())
        )
        self._resolved_roots_key = None
        self._resolved_roots = ()

    @property
    def root(self) -> str:
        return self._root or get_app_home()

    def _roots_for_validation(self, root: str) -> tuple:
        """Resolve configured roots once; data paths remain live-resolved."""
        configured = settings.SUPERTABLE_DUCKDB_FILE_ACCESS_DIRECTORIES
        key = (root, configured)
        if self._resolved_roots_key != key:
            resolved = [os.path.realpath(root), *self._allowed_roots]
            resolved.extend(
                os.path.realpath(os.path.abspath(os.path.expanduser(item)))
                for item in configured.split(os.pathsep) if item.strip()
            )
            self._resolved_roots = tuple(resolved)
            self._resolved_roots_key = key
        return self._resolved_roots

    def absolute_path(self, path: str, follow_final: bool = True) -> str:
        """Resolve a key beneath the lake root or an explicitly allowed root.

        ``follow_final=False`` retains a final symlink's name while still
        containing its parent, for atomic-replace mutation paths.
        """
        key = os.fsdecode(os.fspath(path))
        if "\0" in key:
            raise ValueError("Local storage path contains a NUL character")
        if "://" in key:
            raise ValueError("Local storage raw paths must not be URIs")
        if _has_parent_segment(key):
            raise ValueError("Local storage path escapes its root through path traversal")
        if os.name != "nt" and ntpath.splitdrive(key)[0]:
            raise ValueError("Local storage path has an unexpected drive qualification")
        if os.path.splitdrive(key)[0] and not os.path.isabs(key):
            raise ValueError("Local storage path has a drive but no absolute root")

        root = self.root
        physical = os.path.abspath(
            key if os.path.isabs(key) else os.path.join(root, key)
        )
        if (self._root is None and os.path.isabs(key)
                and not self._allowed_roots
                and not getattr(settings, "SUPERTABLE_DUCKDB_FILE_ACCESS_DIRECTORIES", "")):
            # Legacy application-home mode accepts absolute caller paths. Any
            # explicit root or allow-list switches containment back on.
            return physical
        candidate = (
            os.path.realpath(physical) if follow_final else os.path.join(
                os.path.realpath(os.path.dirname(physical)),
                os.path.basename(physical),
            )
        )
        for allowed_root in self._roots_for_validation(root):
            try:
                if os.path.normcase(os.path.commonpath([candidate, allowed_root])) == os.path.normcase(allowed_root):
                    return physical
            except ValueError:
                continue
        raise ValueError(f"Local storage path escapes its root: resolves outside every allowed root: {key!r}")

    def _mutation_path(self, path: str, follow_final: bool = True) -> str:
        if self._root is None and not os.path.isabs(path):
            configured = unwritable_app_home()
            if configured is not None:
                raise RuntimeError(
                    f"LOCAL storage cannot modify {path!r} while SUPERTABLE_HOME "
                    f"{configured!r} is unavailable. Use a writable SUPERTABLE_HOME "
                    "that points to the lake."
                )
        return self.absolute_path(path, follow_final=follow_final)

    def to_duckdb_path(self, key: str, prefer_httpfs: Optional[bool] = None) -> str:
        return self.absolute_path(key) if key and "://" not in key else key

    def read_json(self, path: str) -> Dict[str, Any]:
        """
        Robust JSON reader:
          - fast path: read once
          - if file is empty or decoding fails, retry briefly (handles concurrent atomic replace)
        """
        # quick existence check
        full = self.absolute_path(path)
        if not os.path.isfile(full):
            try:
                os.stat(full)  # raises where a folder above it may not be entered
            except (FileNotFoundError, NotADirectoryError):
                pass
            raise FileNotFoundError(f"File not found: {path}")

        # micro-retry window for transient writer activity
        attempts = 5
        backoff = 0.02  # 20 ms

        for attempt in range(1, attempts + 1):
            try:
                # if a writer is mid-replace and we catch a brand new file entry that is still size 0,
                # back off and retry once more
                try:
                    if os.path.getsize(full) == 0:
                        if attempt == attempts:
                            raise ValueError(f"File is empty: {path}")
                        time.sleep(backoff)
                        continue
                except FileNotFoundError:
                    # vanished between exists() and getsize(); retry
                    if attempt == attempts:
                        raise FileNotFoundError(f"File not found: {path}")
                    time.sleep(backoff)
                    continue

                with open(full, "r", encoding="utf-8") as f:
                    return json.load(f)

            except json.JSONDecodeError as e:
                # reader may have raced with a writer that just replaced the file;
                # give it a tiny moment to settle, then retry
                if attempt == attempts:
                    raise ValueError(f"Invalid JSON in {path}") from e
                time.sleep(backoff)
            except FileNotFoundError:
                # replaced again during open—retry
                if attempt == attempts:
                    raise
                time.sleep(backoff)

        # Should never get here
        raise RuntimeError(f"Unexpected failure reading JSON at {path}")

    def write_json(self, path: str, data: Dict[str, Any]) -> None:
        """
        Atomic JSON write:
          - write to a temp file in the same directory
          - fsync file
          - os.replace() to atomically swap into place
          - fsync directory entry
        """
        full = self._mutation_path(path)
        directory = os.path.dirname(full)
        os.makedirs(directory, exist_ok=True)

        # write to a temp file in the same directory to ensure atomic rename on the same filesystem
        claimed = before_change.get() is not None
        prefix = _stage_prefix(full) + os.urandom(16).hex() if claimed else ".tmp-json-"
        fd, tmp_path = tempfile.mkstemp(prefix=prefix, dir=directory)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as tmpf:
                tmpf.write(json_text(data))
                tmpf.flush()
                os.fsync(tmpf.fileno())

            if claimed:
                _publish_claimed(tmp_path, full)
            else:
                os.replace(tmp_path, full)

            # fsync the directory to persist the rename on POSIX
            try:
                dir_fd = os.open(directory, os.O_DIRECTORY)
                try:
                    os.fsync(dir_fd)
                finally:
                    os.close(dir_fd)
            except Exception:
                # best-effort; not all platforms allow this
                pass
        finally:
            # if something failed before replace(), make sure temp is gone
            try:
                if os.path.exists(tmp_path):
                    os.remove(tmp_path)
            except Exception:
                pass

    def exists(self, path: str) -> bool:
        return os.path.exists(self.absolute_path(path))

    def size(self, path: str) -> int:
        full = self.absolute_path(path)
        if not os.path.isfile(full):
            raise FileNotFoundError(f"File not found: {path}")
        return os.path.getsize(full)

    def makedirs(self, path: str) -> None:
        os.makedirs(self._mutation_path(path), exist_ok=True)

    def list_files(self, path: str, pattern: str = "*") -> List[str]:
        """
        Lists files in 'path' matching the given pattern (non-recursive).

        A folder that does not exist is empty. One that cannot be read (no
        permission for it or for a folder above it, a failing disk) raises, as
        on the object stores. ``os.path.isdir`` and ``glob`` take it for an
        empty one: an audit export was short, and uploads counted as gone.
        """
        try:
            names = os.listdir(self.absolute_path(path))
        except (FileNotFoundError, NotADirectoryError):
            return []
        wanted = os.path.join(path, pattern)
        self.absolute_path(wanted)
        if os.path.dirname(pattern):
            # Looks into folders beneath 'path', which no caller here does.
            return sorted(glob.glob(wanted, root_dir=self.root))
        if not pattern.startswith("."):
            names = [name for name in names if not name.startswith(".")]
        folder = os.path.dirname(wanted)
        return sorted(os.path.join(folder, name) for name in fnmatch.filter(names, pattern))

    def delete(self, path: str) -> None:
        """
        Deletes a file or a folder from local disk.

        For files and symlinks, os.remove() is used.
        For directories, shutil.rmtree() is used to remove the directory and its contents.
        """
        full = self._mutation_path(path, follow_final=False)
        if before_change.get() is not None and os.unlink in os.supports_dir_fd:
            # Drop and mirror cleanup remove individual entries. Pin the
            # parent *before* checking the lease, so a pause after the
            # check cannot redirect unlink to a re-created directory.
            parent, name = os.path.split(full)
            fd = os.open(parent, getattr(os, "O_PATH", os.O_RDONLY) | os.O_DIRECTORY)
            try:
                ask_before_change()
                os.unlink(name, dir_fd=fd)
            finally:
                os.close(fd)
            return
        ask_before_change()
        if os.path.isfile(full) or os.path.islink(full):
            os.remove(full)
        elif os.path.isdir(full):
            shutil.rmtree(full)
        else:
            raise FileNotFoundError(f"File or folder not found: {path}")

    def _remove_emptied_folder(self, path: str) -> bool:
        """``delete_tree``'s last step on a disk: the folder *path*, once
        every file listed beneath it is removed.

        Only empty directories are removed here (``os.rmdir``, from the
        bottom up): this step never removes a file by itself, so a worker
        stopped in it for longer than its storage claim lasts, that goes on to
        find the name written again, removes nothing that was written.  It
        used to be one ``shutil.rmtree``, which took the folder with whatever
        it held by then.  What came into the folder after the listing is
        removed as the listed files were, one by one, each asked about first
        (``_delete_if_present``); a link is removed, never followed.
        """
        full = self._mutation_path(path)
        if os.path.islink(full) or not os.path.isdir(full):
            return self._delete_if_present(path)
        ask_before_change()
        for _ in range(3):
            try:
                for root, dirs, _files in os.walk(full, topdown=False):
                    for name in dirs:
                        if os.path.islink(os.path.join(root, name)):
                            self._delete_if_present(os.path.join(root, name))
                    try:
                        os.rmdir(root)
                    except FileNotFoundError:
                        if root == full:
                            return False
                return True
            except OSError as error:
                if error.errno not in (errno.ENOTEMPTY, errno.EEXIST):
                    raise
            for key in self._iter_tree_keys(path):
                self._delete_if_present(key)
        os.rmdir(full)
        return True

    def get_directory_structure(self, path: str) -> dict:
        """
        Recursively builds and returns a nested dictionary that represents
        the folder structure under 'path'. For example:
        {
          "subfolder1": {
            "fileA.txt": None,
            "fileB.json": None
          },
          "subfolder2": {
            "nested": {
              "fileC.parquet": None
            }
          }
        }
        """
        directory_structure = {}
        full = self.absolute_path(path)
        if not os.path.isdir(full):
            return directory_structure

        for root, dirs, files in os.walk(full):
            folder = os.path.relpath(root, full)
            if folder == ".":
                folders = []
            else:
                folders = folder.split(os.sep)

            subdir = dict.fromkeys(files)
            parent = directory_structure
            for sub in folders:
                parent = parent.setdefault(sub, {})

            if subdir:
                parent.update(subdir)

        return directory_structure

    def write_parquet(self, table: pa.Table, path: str) -> None:
        """
        Writes a PyArrow table to a local Parquet file at 'path'.
        """
        path = self._mutation_path(path)
        directory = os.path.dirname(path)
        if directory:
            os.makedirs(directory, exist_ok=True)

        pq.write_table(table, path)

    def read_parquet(self, path: str, columns: Optional[List[str]] = None) -> pa.Table:
        full = self.absolute_path(path)
        if not os.path.isfile(full):
            raise FileNotFoundError(f"Parquet file not found at: {path}")

        try:
            proj = self._project_columns(pq.read_schema(full).names, columns) if columns else None
            # partitioning=None: read only the file's own footer columns; never let
            # pyarrow infer Hive year/month/day from a ``year=YYYY/...`` path.  The
            # object-store backends read from a BytesIO buffer (no path) and so never
            # infer -- this keeps LocalStorage consistent with them and upholds the
            # "partition columns are path-only, never in the body" contract.  Without
            # it a full read injects int32 year/month/day that compaction bakes into
            # the rewritten body, leaking them into query output and breaking later
            # reads with an int32-vs-dictionary merge error.
            return (
                pq.read_table(full, columns=proj, partitioning=None) if proj
                else pq.read_table(full, partitioning=None)
            )
        except Exception as e:
            raise RuntimeError(f"Failed to read Parquet file at '{path}': {e}")

    def read_parquet_metadata(self, path: str):
        """The footer of the Parquet file at *path* (a ``FileMetaData``).

        Only the end of the file is read, where an object store without a
        ranged read has to fetch the file whole to get at it.
        """
        full = self.absolute_path(path)
        if not os.path.isfile(full):
            raise FileNotFoundError(f"Parquet file not found at: {path}")
        return pq.read_metadata(full)

    def write_bytes(self, path: str, data: bytes) -> None:
        path = self._mutation_path(path)
        directory = os.path.dirname(path)
        if directory:
            os.makedirs(directory, exist_ok=True)
        with open(path, "wb") as f:
            f.write(data)

    def write_bytes_atomic(self, path: str, data: bytes) -> None:
        """``write_bytes`` for a file that other processes read while this
        one writes it: a reader finds the file whole, or does not find it.

        ``write_bytes`` creates the file and then fills it, and a reader that
        opens it in between reads an empty file, or the beginning of one.
        Here the bytes are written beside *path* and moved there in one step.
        The file has the permissions any new file has; ``write_json`` does
        the same move from a file only its owner can read, which is right
        for the catalog's own files and not for one written for other
        readers.
        """
        path = self._mutation_path(path)
        directory = os.path.dirname(path)
        os.makedirs(directory, exist_ok=True)
        claimed = before_change.get() is not None
        if claimed:
            beside = os.path.join(directory, _stage_prefix(path) + os.urandom(16).hex())
        else:
            beside = os.path.join(directory, f".{os.path.basename(path)}.{os.getpid()}.{time.monotonic_ns()}.tmp")
        fd = os.open(beside, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o666)
        try:
            with os.fdopen(fd, "wb") as f:
                f.write(data)
                f.flush()
                os.fsync(f.fileno())
            if claimed:
                _publish_claimed(beside, path)
            else:
                os.replace(beside, path)
        finally:
            try:
                if os.path.exists(beside):
                    os.remove(beside)
            except Exception:
                pass

    def read_bytes(self, path: str) -> bytes:
        full = self.absolute_path(path)
        if not os.path.isfile(full):
            raise FileNotFoundError(f"File not found: {path}")
        with open(full, "rb") as f:
            return f.read()

    def read_range(self, path: str, offset: int, length: int) -> bytes:
        if offset < 0 or length < 0:
            raise ValueError("offset and length must be non-negative")
        if length == 0:
            return b""
        full = self.absolute_path(path)
        if not os.path.isfile(full):
            raise FileNotFoundError(f"File not found: {path}")
        with open(full, "rb") as handle:
            handle.seek(offset)
            data = handle.read(length)
        if len(data) != length:
            raise IOError(f"Short ranged read at {path}: expected {length}, got {len(data)}")
        return data

    def write_text(self, path: str, text: str, encoding: str = "utf-8") -> None:
        path = self._mutation_path(path)
        directory = os.path.dirname(path)
        if directory:
            os.makedirs(directory, exist_ok=True)
        with open(path, "w", encoding=encoding) as f:
            f.write(text)

    def read_text(self, path: str, encoding: str = "utf-8") -> str:
        full = self.absolute_path(path)
        if not os.path.isfile(full):
            raise FileNotFoundError(f"File not found: {path}")
        with open(full, "r", encoding=encoding) as f:
            return f.read()

    def copy(self, src_path: str, dst_path: str) -> None:
        src_path = self.absolute_path(src_path)
        dst_path = self._mutation_path(dst_path)
        directory = os.path.dirname(dst_path)
        if directory:
            os.makedirs(directory, exist_ok=True)
        temporary = f"{dst_path}.{os.urandom(8).hex()}.tmp"
        try:
            shutil.copyfile(src_path, temporary)
            ask_before_change()
            os.replace(temporary, dst_path)
        finally:
            try:
                os.unlink(temporary)
            except FileNotFoundError:
                pass

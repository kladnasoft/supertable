# route: supertable.storage.storage_interface
import abc
import io
import json
import os
import posixpath
import re
import threading
from contextvars import ContextVar
from typing import Any, Callable, Dict, Iterator, List, Optional, Set
import pyarrow as pa
import pyarrow.parquet as pq

from supertable.utils.helper import fold_column_name


def _has_parent_segment(path: str) -> bool:
    """Recognize traversal on either separator, independent of the host OS."""
    return ".." in str(path).replace("\\", "/").split("/")


def _logical_object_key(path, *, label: str = "path") -> str:
    """Validate and normalize one bucket-relative logical key before any I/O."""
    key = os.fsdecode(os.fspath(path))
    if "\0" in key:
        raise ValueError(f"Storage {label} contains a NUL character")
    if key.startswith(("/", "\\")):
        raise ValueError(f"Storage {label} must be relative to its configured prefix")
    if "://" in key or re.match(r"^[A-Za-z]:", key):
        raise ValueError(f"Storage {label} must not be a URI or drive-qualified path")
    if _has_parent_segment(key):
        raise ValueError(f"Storage {label} contains path traversal")
    if not key:
        return ""
    normalized = posixpath.normpath(key)
    return "" if normalized == "." else normalized


def _storage_prefix(value) -> str:
    """``SUPERTABLE_PREFIX`` as the start of every key: without the slashes
    around it, which every release has taken off.

    What is left is used as it stands or not at all.  Releases up to 3.5.8
    stored under ``ten//ant`` or ``./tenant`` letter by letter; normalized, as
    a path is, such a prefix looks for the lake in another place and finds an
    empty one.
    """
    text = os.fsdecode(os.fspath(value or ""))
    prefix = text.strip("/")
    try:
        key = _logical_object_key(prefix, label="base_prefix")
    except ValueError as e:
        raise ValueError(f"SUPERTABLE_PREFIX {text!r} cannot be used: {e}") from None
    if key != prefix:
        raise ValueError(
            f"SUPERTABLE_PREFIX {text!r} cannot be used: storage base_prefix has an empty or '.' part "
            f"between its slashes. Set it to {key!r} if the lake's objects are stored under that name; "
            "objects stored under the name as it was written have to be moved there first")
    return key


def _put_in_tree(root: Dict[str, Any], parts: List[str]) -> None:
    """Add one object to a ``get_directory_structure`` result.

    On an object store ``a`` and ``a/b`` can both be objects.  A name that is
    both is shown as the folder: only that has room for what is below it.
    """
    cursor = root
    for part in parts[:-1]:
        below = cursor.get(part)
        if below is None:
            below = cursor[part] = {}
        cursor = below
    cursor.setdefault(parts[-1], None)


# ---------------------------------------------------------------------------
# SDK clients and forks
# ---------------------------------------------------------------------------
# An SDK client keeps connections open between requests.  A forked child gets
# a copy of the client and, with it, the parent's sockets: two processes that
# then send on one of them each read whichever answer comes first, and a read
# returns the bytes of an object that another process asked for, without an
# error when the lengths agree.  The factory's cache is emptied in the child,
# but a SuperTable, a DataWriter or a Staging built before the fork holds the
# storage itself.  So the storage notices, whoever holds it.

_RECONNECT_LOCK = threading.RLock()

#: What was the parent's: kept, so that nothing of it is closed or collected
#: here, where a lock it needs may have been held when the process forked.
_INHERITED: List[Any] = []


def _new_reconnect_lock() -> None:
    global _RECONNECT_LOCK
    _RECONNECT_LOCK = threading.RLock()


if hasattr(os, "register_at_fork"):  # pragma: no branch - always true on POSIX
    os.register_at_fork(after_in_child=_new_reconnect_lock)


class ProcessOwned:
    """An attribute of a storage that only the process that set it may use:
    an SDK client, or what was made from one.

    The first use in another process (a forked child) has the storage connect
    again (``_connect_again``, which sets the attribute anew) and gives the
    new value.
    """

    def __set_name__(self, owner, name: str) -> None:
        self._name = name
        # Not the attribute's own name: ``mock.patch.object`` would take the
        # pair found there for the client, and put it back as one.
        self._kept_as = f"_{name}_and_its_process"

    def __get__(self, storage, owner=None):
        if storage is None:
            return self
        value, pid = self._held(storage)
        if pid == os.getpid():
            return value
        with _RECONNECT_LOCK:
            if self._held(storage)[1] != os.getpid():
                _INHERITED.append(value)
                storage._connect_again()
            return self._held(storage)[0]

    def __set__(self, storage, value) -> None:
        storage.__dict__[self._kept_as] = (value, os.getpid())

    def __delete__(self, storage) -> None:
        self._held(storage)
        del storage.__dict__[self._kept_as]

    def _held(self, storage):
        try:
            return storage.__dict__[self._kept_as]
        except KeyError:
            raise AttributeError(self._name) from None

    def inherited(self, storage):
        """The value as it stands, whichever process set it."""
        return self._held(storage)[0]


def _give_own_pools(managers: Callable[[], Iterator[Any]]) -> None:
    """Give a client that the caller built connection pools of this process.

    *managers* finds the ``urllib3`` pool managers in the client.  It is for a
    client whose settings only the caller knows; one the library built is
    built again.
    """
    try:
        for manager in list(managers()):
            _INHERITED.append(manager.pools)
            manager.pools = type(manager.pools)(getattr(manager.pools, "_maxsize", 10))
    except AttributeError as e:
        raise RuntimeError(
            "The storage client was built before this process was forked, and cannot be given "
            f"connections of its own ({e}). Build the client and the storage in the child process."
        ) from e


def _session_pool_managers(session) -> Iterator[Any]:
    """The pool managers of a ``requests`` session (none before its first use)."""
    for adapter in list(session.adapters.values()) if session is not None else ():
        yield adapter.poolmanager
        yield from adapter.proxy_manager.values()


def json_text(data: Any) -> str:
    """*data* as the JSON text every backend's ``write_json`` stores.

    One line, no spaces.  It used to be indented, and indentation is the one
    thing that takes ``json.dumps`` off its C encoder and onto the Python one:
    a table's snapshot is written on every write, and for a table of 3,000
    files that was 30 ms of encoding against 8 ms, and a file a fifth larger.
    A reader parses either form to the same document; ``ensure_ascii=False``
    and the handling of non-finite numbers are as they were.
    """
    return json.dumps(data, ensure_ascii=False, separators=(",", ":"))


#: What work that runs under a storage claim (a drop, a mirror step: see
#: ``RedisCatalog.storage_claim``) has asked before each change it makes: a
#: call that raises once the claim is no longer surely the worker's.  Set for
#: the thread that does the work, and ``None`` for everything else, which is
#: asked nothing.
before_change: ContextVar[Optional[Callable[[], None]]] = ContextVar("supertable_before_change", default=None)


def ask_before_change() -> None:
    """Raise what the work's claim raises when the work must stop here."""
    ask = before_change.get()
    if ask is not None:
        ask()


#: A Parquet file of this size or less is fetched whole, in one request,
#: whatever is wanted of it.  Reading parts of a file takes three requests or
#: more, one after another (its size, its footer, the columns), and on an
#: object store a request costs about what transferring a megabyte does.
WHOLE_PARQUET_BYTES = 2 * 1024 * 1024


class StorageRangeReader(io.RawIOBase):
    """A seekable, read-only Parquet source backed by bounded storage reads.

    An object of up to *whole_up_to* bytes is fetched in one request by the
    first read, and the reads that follow are answered from it.
    """

    def __init__(self, storage, path: str, whole_up_to: int = 0):
        super().__init__()
        self._storage = storage
        self._path = path
        self._size = int(storage.size(path))
        self._position = 0
        self._whole_up_to = whole_up_to
        self._whole: Optional[bytes] = None

    def readable(self):
        return True

    def seekable(self):
        return True

    def tell(self):
        return self._position

    def seek(self, offset, whence=io.SEEK_SET):
        if whence == io.SEEK_SET:
            position = offset
        elif whence == io.SEEK_CUR:
            position = self._position + offset
        elif whence == io.SEEK_END:
            position = self._size + offset
        else:
            raise ValueError(f"invalid whence: {whence}")
        if position < 0:
            raise ValueError("negative seek position")
        self._position = int(position)
        return self._position

    def readinto(self, target):
        if self.closed:
            raise ValueError("I/O operation on closed file")
        view = memoryview(target).cast("B")
        length = min(len(view), max(0, self._size - self._position))
        if length == 0:
            return 0
        if self._size <= self._whole_up_to:
            if self._whole is None:
                self._whole = self._fetch(0, self._size)
            data = self._whole[self._position:self._position + length]
        else:
            data = self._fetch(self._position, length)
        view[:length] = data
        self._position += length
        return length

    def _fetch(self, offset: int, length: int) -> bytes:
        data = self._storage.read_range(self._path, offset, length)
        if len(data) != length:
            raise IOError(
                f"short ranged read for {self._path!r}: expected {length}, got {len(data)}"
            )
        return data


class StorageInterface(abc.ABC):
    """
    Abstract base class for a storage interface that can handle both local and
    cloud/object storage in a unified manner.
    """

    base_prefix: str = ""

    #: Whether ``read_parquet`` takes ``size``, the size of the file as the
    #: caller knows it: the object stores do, and need not ask for it.
    parquet_size_hint: bool = False

    def _with_base(self, path: str) -> str:
        """Return a validated physical key beneath exactly ``base_prefix``."""
        base = _logical_object_key(self.base_prefix or "", label="base_prefix")
        key = _logical_object_key(path)
        if base:
            return f"{base}/{key}" if key else base
        return key

    def _without_base(self, physical_path: str) -> str:
        """Turn a listed physical key back into the logical path API contract."""
        physical = _logical_object_key(physical_path, label="listed path")
        base = _logical_object_key(self.base_prefix or "", label="base_prefix")
        if not base:
            return physical
        if physical == base:
            return ""
        if not physical.startswith(base + "/"):
            raise ValueError("Listed path is outside the configured base_prefix")
        return physical[len(base) + 1:]


    @abc.abstractmethod
    def read_json(self, path: str) -> Dict[str, Any]:
        """
        Reads and returns JSON data from the given path.
        Raises FileNotFoundError, ValueError, etc. on error.
        """
        pass

    @abc.abstractmethod
    def write_json(self, path: str, data: Dict[str, Any]) -> None:
        """
        Writes JSON data to the given path.
        Overwrites if it already exists.
        """
        pass

    @abc.abstractmethod
    def exists(self, path: str) -> bool:
        """
        Returns True if the given path exists, False otherwise.
        For cloud storage, 'path' might be a prefix / object key.
        """
        pass

    @abc.abstractmethod
    def size(self, path: str) -> int:
        """
        Returns the size (in bytes) of the object at the given path.
        Raises FileNotFoundError if not found.
        """
        pass

    @abc.abstractmethod
    def makedirs(self, path: str) -> None:
        """
        Creates directories (or the equivalent in cloud storage) if needed.
        No-op if already present.
        """
        pass

    @abc.abstractmethod
    def list_files(self, path: str, pattern: str = "*") -> List[str]:
        """
        Returns a list of files/objects found in `path` matching the given pattern.
        This may be limited to a single "directory" level, depending on implementation.
        For recursive scans, either extend with a `recursive=True` parameter or
        provide an additional method.
        """
        pass

    @abc.abstractmethod
    def delete(self, path: str) -> None:
        """
        Deletes a file/object at the given path.
        Raises FileNotFoundError if the path does not exist.
        """
        pass

    # -------------------------
    # Recursive deletion (prefix-listed, not existence-guarded)
    # -------------------------
    def delete_tree(self, path: str) -> int:
        """Delete *path* and every object beneath it.

        Object storage has no directories.  A "folder" is just a set of keys
        sharing a prefix, and ``exists(folder)`` is a HEAD on a key that was
        never created, so it is ``False`` on S3/MinIO/Azure/GCS however much
        data sits underneath.  Guarding a wipe with ``if exists(folder)``
        therefore skips the wipe everywhere except a local filesystem, where
        the guard happens to be ``os.path.isdir`` — the shape of AUDIT_BUGS
        C2.  This lists the prefix instead of stat-ing it, and deletes what
        the listing returns.

        The object stores this library ships delete the keys as they are
        listed (:meth:`_delete_keys_beneath`).  For any other backend,
        enumeration goes through :meth:`get_directory_structure` rather than
        :meth:`list_files` for two reasons: it is the only interface method
        that is recursive on every backend (``list_files`` returns a single
        delimited level), and it reports paths *relative* to ``path``, so the
        keys can be rejoined with the caller's logical path without
        re-applying ``base_prefix`` — which ``list_files`` returns baked into
        its result (AUDIT_BUGS M4).  It is also a single listing pass rather
        than one per directory level.

        Each key is removed with an exact-key :meth:`delete`.  The backends'
        prefix-recursive ``delete()`` convenience is deliberately not used:
        the four disagree about an already-empty prefix (S3 returns silently,
        MinIO/Azure/GCS raise ``FileNotFoundError``), and depending on it
        would make this method's contract backend-specific.

        Returns:
            The number of objects removed.  ``0`` means the prefix listed
            nothing, which is the only condition under which an absent folder
            may be read as success.  Anything that fails to delete raises, so
            a caller that reaches the next statement knows the data is gone
            and may drop its catalog pointer to it.
        """
        if self._list_keys is not None:
            return self._delete_keys_beneath(path)

        removed = 0
        for key in self._iter_tree_keys(path):
            if self._delete_if_present(key):
                removed += 1

        # ``path`` itself: an exact object when a key and a prefix collide on
        # a flat namespace, or — on a local filesystem — the directory tree
        # that is now empty.  Either way it must go.
        if self.exists(path) and self._remove_emptied_folder(path) and removed == 0:
            removed = 1

        return removed

    # A backend whose folders are nothing but the beginnings of keys defines
    # these three.  They take and give keys as the store has them, with the
    # base prefix, and never normalized: ``a/`` (the empty object by which many
    # tools mark a folder) and ``a//b`` are keys that no path stands for.
    #: ``_list_keys(prefix)`` yields every key that begins with *prefix*.
    _list_keys: Optional[Callable[[str], Iterator[str]]] = None
    #: ``_delete_key(key)`` removes one object; False when it was not there.
    _delete_key: Optional[Callable[[str], bool]] = None
    #: ``_has_key(key)`` says whether the object is there.
    _has_key: Optional[Callable[[str], bool]] = None

    _MAX_LISTINGS = 100

    def _delete_keys_beneath(self, path: str) -> int:
        """``delete_tree`` on a flat key space: what the listing names is
        deleted by that name, folder markers included, and the prefix is
        listed again until it names nothing new.

        Again, because one listing need not be all: MinIO shows ``a`` and not
        ``a/b`` where both are objects, until ``a`` is gone.  A key that is
        listed once more after it was deleted is asked for by name: a listing
        may lag behind, an object that is still there may not be passed over.
        """
        root = self._with_base(path)
        gone: Set[str] = set()
        removed = 0
        for _ in range(self._MAX_LISTINGS):
            new = 0
            listed_again = []
            for key in self._keys_of_a_tree(root):
                ask_before_change()
                deleted = self._delete_key(key)
                if key in gone:
                    listed_again.append(key)
                    continue
                gone.add(key)
                new += 1
                removed += bool(deleted)
            if not new:
                for key in listed_again:
                    if self._has_key(key):
                        raise OSError(f"The storage reports {key!r} deleted and still has it")
                return removed
        raise OSError(
            f"Objects were still being written under {root!r} after it was listed and emptied "
            f"{self._MAX_LISTINGS} times, the last one {key!r}. Stop what writes there, and retry.")

    def _keys_of_a_tree(self, root: str) -> Iterator[str]:
        """The keys below *root*, then *root* itself where it is an object."""
        yield from self._list_keys(f"{root}/" if root else "")
        if root and self._has_key(root):
            yield root

    def _remove_emptied_folder(self, path: str) -> bool:
        """``delete_tree``'s last step: *path* itself, once every object
        listed beneath it is removed.  A backend whose folders are things of
        their own (a disk) removes only what is empty here."""
        return self._delete_if_present(path)

    def _iter_tree_keys(self, path: str) -> Iterator[str]:
        """Yield every object key beneath *path*, as logical (un-prefixed) paths."""
        base = path.rstrip("/")
        stack = [(base, self.get_directory_structure(path))]
        while stack:
            parent, node = stack.pop()
            if not isinstance(node, dict):
                continue
            for name, child in node.items():
                full = f"{parent}/{name}" if parent else name
                if isinstance(child, dict):
                    stack.append((full, child))
                else:
                    yield full

    def _delete_if_present(self, path: str) -> bool:
        """``delete(path)``, tolerating only "it was already gone".

        A drop asks first (``before_change``).  A worker stopped for longer
        than its claim lasts goes on to find the folder another's: what is
        under it then is not this worker's to remove.
        """
        ask_before_change()
        try:
            self.delete(path)
            return True
        except FileNotFoundError:
            # Lost a race with another deleter; the post-condition still holds.
            return False

    @abc.abstractmethod
    def get_directory_structure(self, path: str) -> dict:
        """
        Recursively builds and returns a nested dictionary representing
        the folder structure under 'path'. For local storage, uses os.walk.
        For S3/MinIO, lists objects by prefix. The dictionary format might look like:
            {
                "subfolderA": {
                    "file1.parquet": None,
                    "file2.json": None
                },
                "subfolderB": {
                    "nested": {
                        "file3.parquet": None
                    }
                }
            }
        """
        pass

    @abc.abstractmethod
    def write_parquet(self, table: pa.Table, path: str) -> None:
        """
        Writes a PyArrow table to the given path (local or cloud/object storage) in Parquet format.
        For local, use pyarrow.parquet.write_table.
        For cloud, you may rely on s3fs or a custom upload method.
        """
        pass

    def read_parquet_metadata(self, path: str):
        """Read a Parquet footer through bounded ranges when the backend allows it."""
        try:
            source = StorageRangeReader(self, path)
            try:
                return pq.read_metadata(source)
            finally:
                source.close()
        except NotImplementedError:
            # Custom backends written before read_range() retain whole-file reads.
            return pq.read_metadata(io.BytesIO(self.read_bytes(path)))

    @abc.abstractmethod
    def read_parquet(self, path: str, columns: Optional[List[str]] = None) -> pa.Table:
        """
        Reads and returns a PyArrow Table from the given Parquet path.

        When *columns* is given, only those columns are read (projection is
        pushed down to the parquet reader so other column chunks are skipped);
        ``None`` reads every column.  Raises FileNotFoundError, ValueError, etc.
        on error.
        """
        pass

    @staticmethod
    def _project_columns(available, columns: Optional[List[str]]) -> Optional[List[str]]:
        """Intersect requested *columns* with those *available* in the file.

        Parquet files within one table can carry heterogeneous schemas, so a
        requested column a given file lacks is silently dropped rather than
        raising a binder error.  Returns the projection list to hand the parquet
        reader, or ``None`` to read every column (nothing requested, or none of
        the requested columns exist in this file).

        The list names the columns as the file spells them.  A requested
        column the file has only in another case (``ID`` for ``id``) is in it
        under the file's spelling; the caller that asked knows which name it
        asked for.
        """
        if not columns:
            return None
        from supertable.legacy_columns import SYSTEM_COLUMNS

        there = set(available)
        present = [c for c in columns if c in there]
        asked = set(columns)
        keys = {fold_column_name(name) for name in asked} - SYSTEM_COLUMNS
        lower = {name.lower() for name in keys}
        variants: Dict[str, List[str]] = {}
        for name in available:
            if name not in asked and name.lower() in lower:
                folded = fold_column_name(name)
                if folded in keys:
                    variants.setdefault(folded, []).append(name)
        if variants:
            for name in columns:
                present.extend(variants.pop(fold_column_name(name), ()))
        return present or None

    # -------------------------
    # Byte / text / copy operations
    # -------------------------
    @abc.abstractmethod
    def write_bytes(self, path: str, data: bytes) -> None:
        """
        Writes raw bytes to the given path.
        Creates parent directories/prefixes as needed.
        """
        pass

    @abc.abstractmethod
    def read_bytes(self, path: str) -> bytes:
        """
        Reads and returns raw bytes from the given path.
        Raises FileNotFoundError if the path does not exist.
        """
        pass

    def read_range(self, path: str, offset: int, length: int) -> bytes:
        """Read exactly *length* bytes starting at *offset* when supported."""
        if offset < 0 or length < 0:
            raise ValueError("offset and length must be non-negative")
        raise NotImplementedError(f"{self.__class__.__name__} does not implement ranged reads")

    @abc.abstractmethod
    def write_text(self, path: str, text: str, encoding: str = "utf-8") -> None:
        """
        Writes a string to the given path using the specified encoding.
        """
        pass

    @abc.abstractmethod
    def read_text(self, path: str, encoding: str = "utf-8") -> str:
        """
        Reads and returns text from the given path using the specified encoding.
        Raises FileNotFoundError if the path does not exist.
        """
        pass

    @abc.abstractmethod
    def copy(self, src_path: str, dst_path: str) -> None:
        """
        Copies an object from src_path to dst_path within the same storage backend.
        """
        pass

    # -------------------------
    # Optional parity helpers (object stores)
    # -------------------------
    def to_duckdb_path(self, key: str, prefer_httpfs: Optional[bool] = None) -> str:
        """
        Return a path usable by DuckDB readers.

        Implementations may return either:
        - s3://bucket/key
        - http(s)://... URLs (when prefer_httpfs=True)
        """
        raise NotImplementedError(f"{self.__class__.__name__} does not implement to_duckdb_path()")

    def presign(self, key: str, expiry_seconds: int = 3600) -> str:
        """
        Return a presigned GET URL for the object.
        """
        raise NotImplementedError(f"{self.__class__.__name__} does not implement presign()")

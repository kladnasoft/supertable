# route: supertable.errors
"""
Public exception hierarchy for SuperTable.

The exceptions defined here are part of the SDK's stable public surface
and are raised at well-known boundaries (read-path pre-flight checks,
constructor opt-outs, etc.). API layers wrap them into HTTP responses;
CLI layers print their messages directly.

Hierarchy
---------

    LookupError                                 (stdlib)
      └── SupertableLookupError                 (this module)
            ├── SuperTableNotFoundError
            └── TableNotFoundError

Inheriting from the stdlib ``LookupError`` means existing
``except LookupError`` / ``except KeyError`` callers keep working — every
SuperTable lookup failure is a "key not found" at heart.
"""
from __future__ import annotations


class SupertableLookupError(LookupError):
    """Base for catalog lookup failures on read paths.

    Carries the ``organization`` it was raised against so API/CLI layers
    can format the error without re-parsing the message.
    """

    def __init__(self, message: str, organization: str):
        super().__init__(message)
        self.organization = organization


class SuperTableNotFoundError(SupertableLookupError):
    """Raised when a SuperTable name is referenced but no Redis ``meta:root``
    pointer exists for it.

    Read-side code (``DataReader``, ``MetaReader``, ``DataEstimator``)
    raises this instead of silently bootstrapping a new supertable as a
    side effect of constructing the Python object.
    """

    def __init__(self, organization: str, super_name: str):
        super().__init__(
            f"SuperTable not found: {organization}/{super_name}",
            organization=organization,
        )
        self.super_name = super_name


class TableNotFoundError(SupertableLookupError):
    """Raised when a SimpleTable (``super.simple``) is referenced but no
    Redis ``meta:leaf:doc:{simple}`` pointer exists for it.

    Read-side code raises this instead of silently bootstrapping a new
    empty table as a side effect of constructing the Python object.
    """

    def __init__(self, organization: str, super_name: str, simple_name: str):
        super().__init__(
            f"Table not found: {organization}/{super_name}/{simple_name}",
            organization=organization,
        )
        self.super_name = super_name
        self.simple_name = simple_name


class LockLostError(RuntimeError):
    """Raised when a writer discovers it no longer owns the table lock.

    The per-table lock is what makes the leaf pointer safe to overwrite, so a
    writer that lost it must not publish: the leaf write is last-write-wins and
    would clobber whichever writer holds the lock now. Everything the aborted
    write produced is immutable and unreferenced, so nothing is corrupted —
    the operation is simply not committed and can be retried.

    Not a ``LookupError``: nothing was missing, the mutation was refused.
    """

    def __init__(self, organization: str, super_name: str, simple_name: str):
        super().__init__(
            f"Lock lost during write, refusing to publish snapshot: "
            f"{organization}/{super_name}/{simple_name}"
        )
        self.organization = organization
        self.super_name = super_name
        self.simple_name = simple_name

    def __reduce__(self):
        # Made again from what it was made of: an error crosses a process
        # boundary pickled, and one built from a message alone cannot be.
        return (type(self), (self.organization, self.super_name, self.simple_name))


class SnapshotSupersededError(LockLostError):
    """Raised when the table's current snapshot is not the one a write was
    built from.

    A writer reads the table's snapshot under the table lock, builds the next
    one from it and publishes that.  The commit names the version of the
    catalog entry the snapshot was read from, and Redis compares it with the
    entry that is there, in the script that publishes.  They differ when
    something published in between, which the lock is there to prevent: the
    lock was lost and taken back without this writer learning of it, or the
    entry was written by something that takes no lock.  Publishing would have
    erased what the other one published.

    Nothing was published.  A ``LockLostError``, because it is the same
    refusal for the same reason and is answered the same way: the write can be
    made again, and is then built from the snapshot that is current.

    *built_from_no_table*: the snapshot was the first of a table that did not
    exist, to be published over nothing, and an entry was there: the table
    was created in between.
    """

    def __init__(self, organization: str, super_name: str, simple_name: str,
                 expected_version=None, found_version=None, built_from_no_table: bool = False):
        built_from = ("no table" if built_from_no_table
                      else f"entry version {expected_version}")
        found = (f"an entry of version {found_version}" if built_from_no_table
                 else f"{found_version}")
        RuntimeError.__init__(
            self,
            f"Table changed during write, refusing to publish snapshot: "
            f"{organization}/{super_name}/{simple_name} "
            f"(built from {built_from}, found {found})"
        )
        self.organization = organization
        self.super_name = super_name
        self.simple_name = simple_name
        self.expected_version = expected_version
        self.found_version = found_version
        self.built_from_no_table = built_from_no_table

    def __reduce__(self):
        return (type(self), (self.organization, self.super_name, self.simple_name,
                             self.expected_version, self.found_version, self.built_from_no_table))


class CommitOutcomeUnknownError(RuntimeError):
    """Raised when a commit got no answer and Redis could not be asked what
    became of it.

    Every other failure of a write means that nothing was published.  This
    one does not: the commit may be in.  It is raised only when the commit
    got no answer, each time it was sent, and the table's catalog entry could
    not be read afterwards either, so Redis was out of reach for the whole of
    it.  (That includes a Redis that was never reached at all: the connection
    does not tell a command that was not sent from one whose answer was lost.)

    ``snapshot_path`` is the snapshot the write would have published.  The
    table has the write exactly when its current snapshot is that one, or was
    built on it: ask before writing the same rows again, because an append
    made twice is two copies of its rows.
    """

    def __init__(self, organization: str, super_name: str, simple_name: str,
                 snapshot_path: str):
        super().__init__(
            f"Commit outcome unknown, Redis could not be asked: "
            f"{organization}/{super_name}/{simple_name} "
            f"may or may not be at snapshot {snapshot_path}; "
            f"read the table before writing these rows again"
        )
        self.organization = organization
        self.super_name = super_name
        self.simple_name = simple_name
        self.snapshot_path = snapshot_path

    def __reduce__(self):
        return (type(self), (self.organization, self.super_name, self.simple_name,
                             self.snapshot_path))


class RowsWithoutRowIdError(RuntimeError):
    """Raised when a delete or an upsert matches rows that have no row id.

    A row is deleted, and replaced by an upsert, by its ``__rowid__``: the
    deletion vector names the rows that are gone.  A file written before row
    ids existed (by a release before 2.3.0) has none, and its rows cannot be
    named.  The delete used to report success with the row still in the
    table, and the upsert to leave the old row beside the new one.

    Nothing was written.  The rows can be removed by deleting every row of
    the table (a delete without key columns drops the files themselves), so a
    table of such files is brought up to date by reading it, deleting all of
    it and writing it back.  ``rows`` is how many matched rows have no id.
    """

    def __init__(self, organization: str, super_name: str, simple_name: str, rows: int):
        super().__init__(
            f"{rows} row(s) of {organization}/{super_name}/{simple_name} matched by this write "
            f"have no row id (they are in files written before row ids existed) and cannot be "
            f"deleted or replaced one by one; nothing was written. Delete every row of the "
            f"table (a delete without key columns) and write it again to give its rows ids."
        )
        self.organization = organization
        self.super_name = super_name
        self.simple_name = simple_name
        self.rows = rows

    def __reduce__(self):
        return (type(self), (self.organization, self.super_name, self.simple_name, self.rows))


__all__ = [
    "SupertableLookupError",
    "SuperTableNotFoundError",
    "TableNotFoundError",
    "LockLostError",
    "SnapshotSupersededError",
    "CommitOutcomeUnknownError",
    "RowsWithoutRowIdError",
]

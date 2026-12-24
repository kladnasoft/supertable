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

from enum import Enum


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


class DeletionInProgressError(RuntimeError):
    """A drop is active or interrupted and must finish before publication."""

    def __init__(self, organization: str, super_name: str, simple_name: str | None = None,
                 storage_active: bool = False):
        self.organization = organization
        self.super_name = super_name
        self.simple_name = simple_name
        self.storage_active = storage_active
        path = f"{organization}/{super_name}"
        if simple_name is not None:
            path = f"{path}/{simple_name}"
        if storage_active:
            message = (f"Storage work is active for {path}. Retry after it finishes. The claim of a worker "
                       "that has stopped ends by itself within 30 seconds of its last renewal.")
        elif simple_name is not None:
            message = (f"Deletion is pending for table {path}. Call SimpleTable.resume_delete "
                       "with the lake, table name and role to finish the drop.")
        else:
            message = f"Deletion is pending for lake {path}. Retry SuperTable.delete to finish the drop."
        super().__init__(message)

    def __reduce__(self):
        return (type(self), (self.organization, self.super_name, self.simple_name, self.storage_active))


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


class OperationReceiptError(RuntimeError):
    """A prepared operation cannot be resumed with the supplied ID and intent."""


class CommitOutcomeUnknownError(RuntimeError):
    """A commit was attempted and its outcome could not be established.

    ``snapshot_path`` is the snapshot the write would have published.  The
    table has the write exactly when its current snapshot is that one, or was
    built on it: ask before writing the same rows again, because an append
    made twice is two copies of its rows.
    """

    def __init__(self, organization: str, super_name: str, simple_name: str,
                 snapshot_path: str):
        table = f"{organization}/{super_name}/{simple_name}"
        snapshot = (f" at snapshot {snapshot_path}" if snapshot_path and
                    snapshot_path.startswith(f"{organization}/{super_name}/tables/{simple_name}/snapshots/")
                    and "?" not in snapshot_path else "")
        super().__init__(
            f"Commit outcome unknown for {table}{snapshot}. The commit could not be verified. "
            "Check the operation receipt or the table history before writing these rows again."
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


class RowIdCounterUnstableError(RuntimeError):
    """Reservations repeatedly failed to yield a block above the watermark."""


class CommitOutcome(str, Enum):
    """Publication state of an interrupted write or compaction."""

    PUBLISHED = "published"
    NOT_PUBLISHED = "not_published"
    UNKNOWN = "unknown"


class SecondaryOutputError(RuntimeError):
    """The primary snapshot is published, but one or more outputs failed."""

    def __init__(self, organization, super_name, simple_name, snapshot_path,
                 operation_id, failed_outputs):
        self.organization = organization
        self.super_name = super_name
        self.simple_name = simple_name
        self.snapshot_path = snapshot_path
        self.supertable_operation_id = operation_id
        self.failed_outputs = failed_outputs
        self.supertable_commit = CommitOutcome.PUBLISHED
        names = ", ".join(sorted(failed_outputs)) or "unknown"
        super().__init__(
            f"Primary snapshot {snapshot_path} is published; secondary output(s) "
            f"failed: {names}. Repair the outputs from this snapshot; do not append again."
        )


class CommitNotReplicatedError(SecondaryOutputError):
    """The snapshot is published, and too few replicas are known to hold it.

    Raised only with ``SUPERTABLE_REDIS_WAIT_REPLICAS`` set.  The rows are in
    the table; they are lost if the Redis master is lost before a replica has
    the commit.  Do not append them again: look at the table when Redis is
    healthy.  ``acknowledged`` is the number of replicas that confirmed in
    time, ``None`` when the answer to the commit itself was lost.
    """

    def __init__(self, organization, super_name, simple_name, snapshot_path,
                 operation_id=None, wanted=0, acknowledged=None):
        super().__init__(organization, super_name, simple_name, snapshot_path, operation_id,
                         {"replicas": f"{acknowledged} of {wanted} confirmed"})
        self.wanted = wanted
        self.acknowledged = acknowledged
        told = ("the answer to the commit was lost" if acknowledged is None
                else f"{acknowledged} of {wanted} replica(s) confirmed it in time")
        self.args = (
            f"Snapshot {snapshot_path} is published, but not known to be on enough Redis replicas: "
            f"{told}. A failover now could lose it. Do not append again.",
        )

    def __reduce__(self):
        return (type(self), (self.organization, self.super_name, self.simple_name, self.snapshot_path,
                             getattr(self, "supertable_operation_id", None), self.wanted, self.acknowledged))


def commit_outcome(error: BaseException) -> CommitOutcome | None:
    """Return the outcome attached to a failure that reached publication."""
    if isinstance(error, CommitOutcomeUnknownError):
        return CommitOutcome.UNKNOWN
    outcome = getattr(error, "supertable_commit", None)
    return outcome if isinstance(outcome, CommitOutcome) else None


__all__ = [
    "SupertableLookupError",
    "SuperTableNotFoundError",
    "TableNotFoundError",
    "LockLostError",
    "DeletionInProgressError",
    "SnapshotSupersededError",
    "CommitOutcomeUnknownError",
    "OperationReceiptError",
    "SecondaryOutputError",
    "CommitNotReplicatedError",
    "CommitOutcome",
    "commit_outcome",
    "RowIdCounterUnstableError",
    "RowsWithoutRowIdError",
]

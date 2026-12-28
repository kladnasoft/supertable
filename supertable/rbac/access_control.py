# supertable/rbac/access_control.py

import functools as _functools
import json as _json
import re as _re
from fnmatch import fnmatchcase as _fnmatchcase
from typing import Any, Dict, List, Optional, Tuple

import redis as _redis

from supertable.config.defaults import logger
from supertable.data_classes import TableDefinition
# Imported at module scope, not per call: ``_check_readonly_guard`` runs on
# every write, and both of these were function-local — a needless sys.modules
# lookup and frame setup on the hot path. No cycle: ``redis_catalog`` imports
# ``rbac.permissions`` (a leaf) and never imports this module.
from supertable.redis_catalog import RedisCatalog, _role_error
from supertable.rbac import role_manager as _role_manager
from supertable.rbac.role_manager import RoleManager
from supertable.rbac.permissions import has_permission, Permission, RoleType
from supertable.rbac.filter_builder import FilterBuilder
from supertable.rbac.row_column_security import (
    EXACT_POLICY_IDENTIFIERS,
    names_a_table,
    normalize_allowed_columns,
    normalize_excluded_columns,
    restricts_its_table,
    uses_exact_policy_identifiers,
)
from supertable.utils.helper import fold_column_name
from supertable.utils.sql_parser import SQLParser

_CATALOG_AS_DEFINED = RedisCatalog

#: The table the quality checks write their results to
#: (``quality.history.HISTORY_TABLE``).  Its rows hold the smallest, largest
#: and average value of the columns of every table, read as superadmin.
_QUALITY_HISTORY = "__data_quality__"


def _resolve_role(role_manager: RoleManager, role_name: str) -> dict:
    """Resolve a role_name to its role document.

    Raises ``PermissionError`` if the role does not exist or is disabled.
    """
    return _usable_role(role_manager.get_role_by_name(role_name), role_name)


def _usable_role(role_info: dict, role_name: str) -> dict:
    """The role document read for *role_name*, if it is one that can be used.

    The half of :func:`_resolve_role` that follows the lookup, for a caller
    that has read the document some other way.

    Raises ``PermissionError`` if the role does not exist or is disabled.
    """
    if not role_info:
        logger.error(f"Role not found: {role_name}")
        raise PermissionError(f"Invalid or nonexistent role: {role_name}")
    # Check if role is disabled (enabled field missing = enabled for backward compat)
    enabled_val = role_info.get("enabled")
    if isinstance(enabled_val, bytes):
        enabled_val = enabled_val.decode("utf-8")
    if isinstance(enabled_val, str) and enabled_val.lower() in ("false", "0"):
        logger.warning(f"Role '{role_name}' is disabled")
        raise PermissionError(f"Role '{role_name}' is disabled.")
    if isinstance(enabled_val, bool) and not enabled_val:
        logger.warning(f"Role '{role_name}' is disabled")
        raise PermissionError(f"Role '{role_name}' is disabled.")
    return role_info


def _normalize_tables(role_tables) -> dict:
    """Normalise the ``tables`` field from a role document.

    Handles both the **new** per-table dict format and the **legacy**
    list-of-table-names format that may still exist in Redis for roles
    created before the per-table RBAC redesign.

    Legacy ``["*"]``              → ``{"*": {"columns": ["*"], "filters": ["*"]}}``
    Legacy ``["t1", "t2"]``       → ``{"t1": {"columns": ["*"], "filters": ["*"]}, ...}``
    New    ``{"t1": {…}}``        → returned as-is
    Missing / ``None`` / ``{}``   → ``{}``
    """
    if isinstance(role_tables, dict):
        return role_tables
    if isinstance(role_tables, list):
        return {
            t: {"columns": ["*"], "filters": ["*"]}
            for t in role_tables
        }
    return {}


def _resolve_table_entry(role_tables: dict, table_name: str, writing: bool = False) -> dict:
    """Look up a table's permission entry from the role definition.

    Returns the table-specific entry if it exists, otherwise the ``"*"``
    default entry.  Returns ``None`` if neither exists.

    A table's name is in lower case (the catalog takes no other), and a role
    is a document someone wrote: an entry ``"Orders"`` can only be meant for
    ``orders``.  It was looked for by its exact spelling, never found, and
    beside a ``"*"`` entry the table was given the wildcard's access: a role
    written ``{"Orders": <two columns, one region>, "*": <everything>}``
    read every column and row of ``orders``.  An entry whose name, in lower
    case, is the table's is the table's entry.  Two such entries for one
    table say two things about it, and neither is taken: the table is then
    not covered by the role (not by its ``"*"`` either).

    The name asked for is taken as it is.  A table asked for as ``ORDERS``
    is no table, and is not looked up under the entry ``orders``: it is
    refused here as it always was.

    Two tables are not covered by the ``"*"`` entry, though they have no
    entry of their own (:func:`_why_the_wildcard_is_not_taken`):

      * the history of the quality checks, for a role that is restricted on
        any table: it holds values of the columns and rows of all of them;
      * a table a restricting entry may have been written for under a key that
        names no table (``"hr_*"``, ``"lake.payroll"``, ``"payroll "``).  Such
        an entry was never found, and the table had the wildcard's access.

    *writing* asks for a check that takes no notice of columns and filters: an
    entry that only narrows a read lets an append pass under its own name, and
    under a key that names no table as well.  (A keyed write is held by both:
    :func:`_check_keyed_write`.)
    """
    entry = role_tables.get(table_name)
    if table_name in role_tables and entry != {}:
        return entry
    if table_name != "*" and isinstance(table_name, str):
        spelled_otherwise = [
            name for name in role_tables
            if isinstance(name, str) and name not in ("*", table_name)
            and fold_column_name(name) == table_name
        ]
        if len(spelled_otherwise) > 1:
            return None
        if spelled_otherwise:
            entry = role_tables[spelled_otherwise[0]]
            if entry != {}:
                return entry
        if "*" in role_tables and _why_the_wildcard_is_not_taken(role_tables, table_name, writing):
            return None
    return role_tables.get("*")


def _why_the_wildcard_is_not_taken(role_tables: dict, table_name: str, writing: bool = False) -> str:
    """Why a table without an entry of its own is not read under ``"*"``, with
    what to do about it, for the refusal; ``""`` when it is."""
    if table_name == _QUALITY_HISTORY and any(map(restricts_its_table, role_tables.values())):
        return (
            f" It holds values of the columns and rows of every table, and this role is "
            f"restricted on some: its '*' entry does not cover it. Add an entry "
            f"'{_QUALITY_HISTORY}' to the role to allow it."
        )
    for name, entry in role_tables.items():
        if names_a_table(name) or not _may_mean(name, table_name):
            continue
        holds_back = not _entry_allows_access(entry) if writing else restricts_its_table(entry)
        if holds_back:
            return (
                f" The role has an entry {name!r}, which names no table and may be meant for "
                f"this one: the '*' entry is not taken for it. Ask the role owner to write "
                f"one entry for each table under its simple name."
            )
    return ""


def _may_mean(key, table_name: str) -> bool:
    """Whether an entry's *key* that names no table may be meant for *table_name*.

    Only letters, digits and wildcards are compared: quotes, spaces and the
    SuperTable's name in front of the table's say how the key was written and
    not which table is meant.  A key can also list several (``"payroll,
    salaries"``), and is then meant for each.
    """
    text = fold_column_name(str(key)).replace("%", "*")
    name = _re.sub(r"[^a-z0-9]", "", table_name)
    listed = (text, *_re.split(r"[\s,;|/&+]+", text))
    meant = (_re.sub(r"[^a-z0-9*?]", "", part)
             for each in listed for part in (each, each.rsplit(".", 1)[-1]))
    return any(part and _fnmatchcase(name, part) for part in meant)


def _check_table_access(
    role_tables: dict, table_name: str, permission_label: str, writing: bool = False,
) -> None:
    """Raise ``PermissionError`` if the table is not covered by the role.

    ``permission_label`` is used in the error message (e.g. "WRITE", "META").
    """
    entry = _resolve_table_entry(role_tables, table_name, writing)
    if not _entry_allows_access(entry):
        raise PermissionError(
            f"You don't have permission to {permission_label} table '{table_name}'."
            f"{_reason(role_tables, table_name, writing)}"
        )


def _reason(role_tables: dict, table_name: str, writing: bool = False) -> str:
    """What a refusal of *table_name* adds when a ``"*"`` entry that grants
    access was not taken for it."""
    if (_entry_allows_access(role_tables.get("*"))
            and _resolve_table_entry(role_tables, table_name, writing) is None):
        return _why_the_wildcard_is_not_taken(role_tables, table_name, writing)
    return ""


def _role_tables(role_info: dict) -> dict:
    """The table entries of a role document, as the checks look them up.

    Entries that restrict nothing because no table can have their name are
    reported in the log, once for each role and set of names.

    A superadmin reads every table whole whatever the entries say, so the
    history of the quality checks is its under ``"*"``
    (:func:`_why_the_wildcard_is_not_taken`): that entry is written out for it.
    """
    tables = _normalize_tables(role_info.get("tables", {}))
    if "*" not in tables:
        return tables
    stray = tuple(name for name in tables if not names_a_table(name))
    if stray:
        _report_entries_without_a_table(
            str(role_info.get("role_name") or role_info.get("role_id") or "?"), stray)
    if (
        role_info.get("role") == RoleType.SUPERADMIN.value
        and _resolve_table_entry(tables, _QUALITY_HISTORY) is None
    ):
        return {**tables, _QUALITY_HISTORY: tables["*"]}
    return tables


@_functools.lru_cache(maxsize=1024)
def _report_entries_without_a_table(role_name: str, names: tuple) -> None:
    logger.warning(
        f"[rbac] role '{role_name}' has entries that name no table and restrict nothing: "
        f"{', '.join(map(repr, names))}. A table such an entry may be meant for is refused to "
        f"the role where its '*' entry would have been taken. Write one entry for each table "
        f"under its simple name."
    )


def _check_operation_access(
    super_name: str,
    organization: str,
    role_name: str,
    table_name: str,
    permission: Permission,
    label: str,
    keyed: bool = False,
) -> dict:
    """Shared enforcement for table-scoped operations.

    Checks:
      1. Role exists and has a role type.
      2. Role type has the required ``permission`` in the matrix.
      3. ``table_name`` is covered by the role's table definitions.
      4. With *keyed*, the role reads the whole table.

    Raises ``PermissionError`` on any failure.
    """
    role_info = _check_scope_access(
        super_name, organization, role_name, permission, label,
    )
    role_tables = _role_tables(role_info)
    _check_table_access(role_tables, table_name, label,
                        writing=permission in (Permission.WRITE, Permission.CONTROL))
    if keyed:
        _check_keyed_write(role_info["role"], role_tables, role_name, table_name)
    return role_tables


def policy_snapshot_columns(snapshot: dict) -> list[str]:
    """The complete names of the pinned snapshot for a legacy policy."""
    from supertable.processing import columns_of_a_file
    from supertable.simple_table import _columns_recorded, schema_covers_the_files

    resources = snapshot.get("resources") or ()
    if not resources or schema_covers_the_files(snapshot):
        return list(_columns_recorded(snapshot.get("schema")))
    names = set()
    for resource in resources:
        name = resource.get("file")
        columns = columns_of_a_file(name) if name else None
        if columns is None:
            raise PermissionError("Cannot establish the complete column names for this legacy role policy.")
        names.update(columns)
    return sorted(names)


def _legacy_identifier_resolver(columns_for_table):
    columns = None

    def resolve(name):
        nonlocal columns
        stripped = name.strip()
        if name == stripped:
            return name
        if columns is None:
            columns = {fold_column_name(column) for column in columns_for_table()}
        if fold_column_name(name) in columns:
            return name
        folded = fold_column_name(stripped)
        if stripped and folded not in {"*", "__rowid__", "__timestamp__"} and folded in columns:
            return stripped
        raise PermissionError(f"Legacy role column {name!r} is missing. Update the policy with the intended spelling.")

    return resolve


def _check_scope_access(
    super_name: str,
    organization: str,
    role_name: str,
    permission: Permission,
    label: str,
) -> dict:
    """Resolve a role and require *permission*, without any table scoping.

    The SuperTable-wide half of :func:`_check_operation_access`. Split out
    because some operations are not table-scoped at all — administering roles
    and users is a property of the SuperTable, and passing a table name for it
    would mean inventing one and then checking the role's grants against a
    table that does not exist.

    Returns the role document so a table-scoped caller can go on to check
    grants against it.
    """
    try:
        role_manager = RoleManager(super_name=super_name, organization=organization)
        role_info = _resolve_role(role_manager, role_name)
    except _redis.RedisError as error:
        raise _role_error(error) from None
    _require_permission(role_info, role_name, permission, label)
    return role_info


def _require_permission(
    role_info: dict,
    role_name: str,
    permission: Permission,
    label: str,
) -> None:
    """Require that the role document's type holds *permission*.

    The half of :func:`_check_scope_access` that follows the role's
    resolution.  Raises ``PermissionError`` for a document without a role
    type, with one that is no ``RoleType``, or whose type lacks *permission*.
    """
    role_type_str = role_info.get("role")
    if not role_type_str:
        logger.error(f"Role '{role_name}' has no role type")
        raise PermissionError(f"You don't have permission to {label}.")

    try:
        role_type = RoleType(role_type_str)
    except ValueError:
        logger.error(f"Role '{role_name}' has invalid role type: {role_type_str}")
        raise PermissionError(f"You don't have permission to {label}.")

    if not has_permission(role_type, permission):
        logger.error(f"Role '{role_name}' does not have {permission.name} permission.")
        raise PermissionError(f"You don't have permission to {label}.")


def _check_readonly_guard(
    super_name: str, organization: str, label: str, *, check_replica: bool = False,
) -> None:
    """Block mutations on read-only SuperTables (snapshot clones, replicas, locked).

    A flag that cannot be read fails **closed**, whatever the cause. An outage
    raises a Redis error of its own kind, which says to retry. It passed here
    once, on the reasoning that the role lookup after it needs Redis too and
    would fail as well; an outage that ended between the two let a write into
    a locked lake.

    Anything else is a ``PermissionError``. The root document can be
    unreadable while Redis is perfectly healthy: ``get_root``
    catches only ``redis.RedisError``, so a malformed ``meta:root`` raises
    ``JSONDecodeError`` straight through. Under the old blanket
    ``except Exception: pass`` that was a silent skip — one corrupt key and
    writes were accepted on a read-only replica, with the role check passing
    normally because it reads a different key. An unverifiable flag is not an
    absent flag.
    """
    try:
        root = RedisCatalog().get_root(organization, super_name)
    except _redis.RedisError as e:
        raise _unread_root(super_name, organization, label, e) from e
    except PermissionError:
        raise
    except Exception as e:
        raise _unverifiable_root(super_name, organization, label, e)

    _refuse_if_read_only(root, label, super_name if check_replica else None)


def _unread_root(
    super_name: str, organization: str, label: str, error: _redis.RedisError,
) -> Exception:
    """The error to raise when Redis did not give the lake's root document.

    An outage keeps its kind, for callers that retry one. A Redis that
    answers and will not hand the document out (missing rights, a key of
    another type) is not one: that is a refusal, as for a malformed document.
    """
    if isinstance(error, _redis.exceptions.NoPermissionError) or str(error).startswith("WRONGTYPE"):
        return _unverifiable_root(super_name, organization, label, error)
    kind = (_redis.TimeoutError if isinstance(error, _redis.TimeoutError) else
            _redis.ConnectionError if isinstance(error, _redis.ConnectionError) else _redis.RedisError)
    return kind(
        f"Could not read from Redis whether this SuperTable is read-only. Cannot {label}. Retry the request."
    )


def _unverifiable_root(
    super_name: str, organization: str, label: str, error: Exception,
) -> PermissionError:
    """Log that the lake's read-only state cannot be told; return the refusal.

    The fail-closed half of :func:`_check_readonly_guard`, for its two
    readers of the root document.  The caller raises what is returned.
    """
    logger.error(
        "[readonly-guard] cannot determine read-only state of %s/%s: %s "
        "— refusing rather than assuming writable",
        organization, super_name, error,
    )
    return PermissionError(
        f"Cannot verify whether this SuperTable is read-only. Cannot {label}."
    )


def _refuse_if_read_only(root, label: str, lake: str | None = None) -> None:
    """Raise ``PermissionError`` when *root* marks the lake as read-only.

    What :func:`_check_readonly_guard` decides once it has the root document.
    """
    if root and root.get("read_only"):
        clone_type = root.get("clone_type", "")
        if clone_type == "replica":
            reason = "a live replica"
        elif clone_type == "readonly":
            reason = "a read-only snapshot clone"
        elif root.get("cloned_from"):
            reason = "a read-only clone"
        else:
            reason = "locked"
        raise PermissionError(
            f"This SuperTable is {reason}. Cannot {label}."
        )
    if lake is not None and _CATALOG_AS_DEFINED._replica_info_of(root, lake) is not None:
        raise PermissionError(f"This SuperTable is a live replica. Cannot {label}.")


#: The functions of this module the one read stands for, as the module
#: defines them.  A caller that has put another in the place of one of them
#: (a test does, to switch a check off or to watch it) is asked the one it
#: put there: see ``_checks_are_this_modules``.
_ONE_READ_STANDS_FOR = (
    _check_readonly_guard,
    _check_operation_access,
    _check_scope_access,
    _resolve_role,
)


def _checks_are_this_modules() -> bool:
    """Whether the guard and the role's resolution are still this module's."""
    return (
        _check_readonly_guard,
        _check_operation_access,
        _check_scope_access,
        _resolve_role,
    ) == _ONE_READ_STANDS_FOR


def _guard_table_mutation(super_name: str, organization: str, label: str) -> None:
    if _check_readonly_guard is _ONE_READ_STANDS_FOR[0]:
        _check_readonly_guard(super_name, organization, label, check_replica=True)
    else:
        _check_readonly_guard(super_name, organization, label)


def _guard_and_role_in_one_read(
    super_name: str,
    organization: str,
    role_name: str,
    label: str,
):
    """The read-only guard and the role's lookup, on one read of Redis.

    A mutation's access check read Redis five times, one round trip each: the
    lake's root for :func:`_check_readonly_guard`, two checks that the role
    store is initialised when ``RoleManager`` is constructed, the role name's
    id and the role's document.  ``RoleManager.read_for_access_check`` reads
    the five at once.

    Returns the role document for *role_name* (``{}`` when the name stands
    for no role), with the guard already applied to the root read with it:
    ``PermissionError`` is raised here for a lake that is read-only, or whose
    root document cannot be read as one, exactly as the guard raises it.

    Returns ``None`` when that one read is not to be had, and the caller then
    checks as it always did, with the guard's own read and a constructed
    ``RoleManager``: the role store is not initialised, the collaborators are
    not the ones that know the read (an older catalog, a test double in the
    place of ``RoleManager`` or ``RedisCatalog``, another function in the
    place of this module's guard or role resolution), or the read failed.  A
    read that failed says nothing about the lake: the guard's own read follows
    it, with the failure handling the guard has.
    """
    if not _checks_are_this_modules():
        return None
    # The guard read the root through this module's catalog and the role came
    # from the catalog a manager builds for itself.  The one read asks one
    # catalog for both, so the two have to be one class: with another put in
    # the place of either, each is asked what it was asked before.
    if getattr(_role_manager, "RedisCatalog", None) is not RedisCatalog:
        return None
    try:
        reader = getattr(RoleManager, "read_for_access_check", None)
        if not callable(reader):
            return None
        answer = reader(
            super_name=super_name,
            organization=organization,
            role_name=role_name,
            redis_catalog=RedisCatalog(),
        )
    except Exception:
        return None
    if type(answer) is not tuple or len(answer) != 2:
        return None
    root_text, role_info = answer
    if not (root_text is None or type(root_text) is str) or type(role_info) is not dict:
        return None

    try:
        # As RedisCatalog.get_root makes the document of the stored text.
        root = _json.loads(root_text) if root_text else None
    except Exception as e:
        raise _unverifiable_root(super_name, organization, label, e)
    _refuse_if_read_only(root, label, super_name)
    return role_info


def _role_in_one_read(super_name: str, organization: str, role_name: str):
    """The role document for *role_name*, on one read of Redis.

    A check without a read-only guard (a query) read Redis four times for its
    role, one round trip each: two checks that the role store is initialised
    when ``RoleManager`` is constructed, the role name's id and the role's
    document.  ``RoleManager.read_for_access_check`` reads the four at once,
    and leaves the lake's root alone.

    Returns the role document (``{}`` when the name stands for no role).

    Returns ``None`` when that one read is not to be had, and the caller then
    constructs a ``RoleManager`` and asks it, as it always did: the role store
    is not initialised (the constructor then makes the default role), Redis
    does not run the read's script, ``RoleManager`` is not the class that
    knows the read (a test double, a subclass), this module's role resolution
    has had another function put in its place, or the read failed.
    """
    if not _checks_are_this_modules():
        return None
    try:
        reader = getattr(RoleManager, "read_for_access_check", None)
        if not callable(reader):
            return None
        answer = reader(
            super_name=super_name,
            organization=organization,
            role_name=role_name,
            with_root=False,
        )
    except Exception:
        return None
    if type(answer) is not tuple or len(answer) != 2:
        return None
    role_info = answer[1]
    if type(role_info) is not dict:
        return None
    return role_info


def check_control_access(
    super_name: str,
    organization: str,
    role_name: str,
    table_name: str,
) -> None:
    """
    Check whether *role_name* is allowed to perform a CONTROL operation on
    *table_name* — dropping the whole SuperTable, and nothing else.

    Dropping a single *table* is WRITE, not CONTROL: a writer owns the tables
    it was granted and can create and drop them, bounded by its table grants.

    Raises ``PermissionError`` if the role lacks the necessary permission.
    """
    _check_readonly_guard(super_name, organization, "control this table")
    _check_operation_access(
        super_name, organization, role_name, table_name,
        Permission.CONTROL, "control this table",
    )


def check_rbac_access(
    super_name: str,
    organization: str,
    role_name: str,
) -> None:
    """Check whether *role_name* may administer roles and users.

    Requires :attr:`Permission.RBAC`, held by ``SUPERADMIN`` and ``ADMIN``.
    Not table-scoped: a role grants access to tables, so checking "which
    table is this role change about" has no answer.

    Raises ``PermissionError`` if the role may not administer access.
    """
    _check_readonly_guard(super_name, organization, "administer roles and users")
    _check_scope_access(
        super_name, organization, role_name,
        Permission.RBAC, "administer roles and users",
    )


def _check_keyed_write(role_type: str, role_tables: dict, role_name: str, table_name: str) -> None:
    """Refuse a write by key to a role that is not shown the table whole.

    An upsert and a delete go through every row of the table, whatever the role
    is shown of it.  Their counts say whether a key is there: a delete keyed on
    a hidden ``ssn`` answered 1 for a value that is stored and 0 for one that
    is not, and took the row with it.  An append looks at no row and stays.
    """
    if role_type == RoleType.SUPERADMIN.value:
        return
    if restricts_its_table(_resolve_table_entry(role_tables, table_name)):
        raise PermissionError(
            f"Role '{role_name}' does not read every row and column of table '{table_name}'. "
            f"It may append to it, but not replace or delete rows of it."
            f"{_reason(role_tables, table_name)}"
        )


def check_write_access(
    super_name: str,
    organization: str,
    role_name: str,
    table_name: str,
    *,
    keyed: bool = False,
) -> None:
    """
    Check whether *role_name* is allowed to WRITE to *table_name*.

    With *keyed* the write replaces or deletes rows that are stored (an upsert,
    a delete by key or of every row), which a role with a row filter or hidden
    columns on the table may not do.

    Raises ``PermissionError`` if the role lacks the necessary permission.

    One round trip to Redis where there were five: the lake's root and the
    role are read together (:func:`_guard_and_role_in_one_read`), and the
    checks made on them are the ones below, in the same order.  When that
    read is not to be had, the guard and the role's lookup read Redis one
    after the other, as before.
    """
    label = "write to this table"
    role_info = _guard_and_role_in_one_read(super_name, organization, role_name, label)
    if role_info is None:
        _guard_table_mutation(super_name, organization, label)
        _check_operation_access(
            super_name, organization, role_name, table_name,
            Permission.WRITE, label, keyed,
        )
        return

    # The read-only guard has passed on the root read with the role.  What
    # follows is _check_operation_access on a role document already read.
    role_info = _usable_role(role_info, role_name)
    _require_permission(role_info, role_name, Permission.WRITE, label)
    role_tables = _role_tables(role_info)
    _check_table_access(role_tables, table_name, label, writing=True)
    if keyed:
        _check_keyed_write(role_info["role"], role_tables, role_name, table_name)


def check_meta_access(
    super_name: str,
    organization: str,
    role_name: str,
    table_name: str,
    *,
    return_policy: bool = False,
) -> dict | None:
    """
    Check whether *role_name* may read metadata for *table_name* — schemas,
    statistics, and table/SuperTable listings. No row data.

    Deliberately does NOT call :func:`_check_readonly_guard`. META is a pure
    read: every call site in the tree reads and none mutates, so the guard
    could only ever produce a false denial. On a read-only snapshot clone or
    a live replica it did exactly that — ``SELECT`` succeeded through
    :func:`restrict_read_access` while listing tables, reading a schema or
    fetching stats all failed with "Cannot modify metadata". Worse, the
    listing helpers filter ``PermissionError`` per item, so the replica did
    not error: it silently appeared empty.

    The name is historical. It was once described as an ALTER-style
    operation, which is what put the mutation guard here.

    With ``return_policy`` an aggregate can reuse the role's table map to
    enumerate its permitted tables. Raises ``PermissionError`` if the role
    lacks the necessary permission.
    """
    policy = _check_operation_access(
        super_name, organization, role_name, table_name,
        Permission.META, "META data",
    )
    return policy if return_policy else None


def _read_scope(
        super_name: str,
        organization: str,
        role_name: str,
        named_from: str = "",
):
    """What *role_name* may read in *super_name*: ``None`` when nothing there
    restricts it (a superadmin, an admin without an entry, or one wildcard
    entry and no other), else the role's table entries.

    Raises ``PermissionError`` when there is no such role in that SuperTable,
    when it is disabled, or when it cannot read at all.  *named_from* is the
    reader's SuperTable when *super_name* is another one a query names: the
    refusal then says which SuperTable the role is missing in.
    """
    try:
        # The role, on one read of Redis where there were four; when that
        # read is not to be had, from a constructed RoleManager, as before.
        # Either way it is the same document, put to the same test of
        # existence and of being enabled.
        role_info = _role_in_one_read(super_name, organization, role_name)
        if role_info is None:
            role_manager = RoleManager(super_name=super_name, organization=organization)
            role_info = _resolve_role(role_manager, role_name)
        else:
            role_info = _usable_role(role_info, role_name)

        role_type_str = role_info.get("role")
        if not role_type_str:
            raise PermissionError("You don't have permission to read the table.")

        try:
            role_type = RoleType(role_type_str)
        except ValueError:
            raise PermissionError("You don't have permission to read the table.")

        if not has_permission(role_type, Permission.READ):
            raise PermissionError("You don't have permission to read the table.")
    except _redis.RedisError as error:
        raise _role_error(error) from None
    except PermissionError as refused:
        if named_from and named_from != super_name:
            raise PermissionError(
                f"{str(refused).rstrip('.')}. A table of SuperTable "
                f"'{super_name}' is read under the role '{role_name}' of that "
                f"SuperTable, not under the role of '{named_from}'."
            ) from None
        raise

    if role_type is RoleType.SUPERADMIN:
        return None

    # An admin without an entry has no rule to be held to.  One that has an
    # entry is held to it as every other role is: it was not, unless an entry
    # denied a table or excluded a column, and an admin limited to two columns
    # and one region of ``customers`` read all of it, and every other table.
    # What cannot be read as entries ('', null, 0) is not "no entry": it says
    # that some were stored, and covers no table.
    if role_type is RoleType.ADMIN and role_info.get("tables", {}) in ({}, []):
        return None

    role_tables = _role_tables(role_info)
    default_entry = role_tables.get("*")

    # Fast path: if the only entry is "*" with all-wildcards, no views needed
    if (
        _entry_allows_access(default_entry)
        and len(role_tables) == 1
        and default_entry.get("columns", ["*"]) == ["*"]
        and default_entry.get("filters", ["*"]) == ["*"]
        and default_entry.get("exclude_columns") in (None, [])
    ):
        return None
    return role_tables, not uses_exact_policy_identifiers(role_info)


def show_every_table_whole(scopes: Dict[str, Any]) -> bool:
    """Whether *scopes*, as :func:`restrict_read_access` fills them in, show
    every row and column of every table, also of the tables that are yet to
    come, in each of their SuperTables.  Without a scope it is not known, and
    ``False``.
    """
    return bool(scopes) and all(
        scope is None or ("*" in scope[0] and not any(map(restricts_its_table, scope[0].values())))
        for scope in scopes.values()
    )


def restrict_read_access(
        super_name: str,
        organization: str,
        role_name: str,
        tables: List[TableDefinition],
        physical_tables: List[TableDefinition],
        *, policy_columns=None,
        scopes: Optional[Dict[str, Any]] = None,
) -> Dict[str, "RbacViewDef"]:
    """
    Check whether *role_name* can read the requested tables/columns.

    Validation uses *physical_tables* (CTE-free, merged by
    ``SQLParser.get_physical_tables()``) to check table and column
    access against the role's per-table definitions.

    View definitions are built per *alias* (from *tables* /
    ``SQLParser.get_table_tuples()``) so the engine can create one
    filtered view per alias.

    Returns a dict of ``{alias: RbacViewDef}`` for each alias that needs
    RBAC filtering.  An empty dict means the role is unrestricted
    (superadmin, or wildcard columns+filters on all tables).

    Raises ``PermissionError`` if the role lacks READ access entirely,
    if a requested table is not in the role's allowed table set, or if
    a requested column is not in the role's per-table allowed columns.

    A table of another SuperTable (``other.orders`` in a query read through
    this one) is held to the role named *role_name* in THAT SuperTable, and
    refused when it has none: see the comment at the top of the body.

    *scopes*, an empty dict, is filled in with what the role was found to read
    in each of those SuperTables, for a caller that needs it once more
    (:func:`show_every_table_whole`).  Looked up again later, the role can be
    another one, and a lookup in a lake that was dropped since makes that lake
    a new role store.

    Role table definition format::

        role_info["tables"] = {
            "*": {"columns": ["*"], "filters": ["*"]},       # default
            "orders": {"columns": ["id", "amount"], "filters": [...]},
            "customers": {"columns": ["*"], "filters": ["*"]},
        }
    """
    from supertable.data_classes import RbacViewDef

    # A table is read under the role of this name in ITS OWN SuperTable.
    #
    # The role used to be looked up once, in the reader's SuperTable, and
    # every table of the query was held to it by its simple name, whichever
    # SuperTable it was in.  Roles are kept for each SuperTable: a role of
    # lake A says nothing of lake B.  So a reader of ``lake_a`` whose role
    # there grants ``*`` read ``lake_b.salaries``, a table of a lake in
    # which that role does not exist; and a row filter the role had for
    # ``lake_a.orders`` was what filtered ``lake_b.orders``.
    #
    # The reader's own SuperTable is asked first, always, and refuses what
    # it always refused (no such role, a disabled one, one that cannot
    # read), whether the query names a table of it or not.  Each other
    # SuperTable the query names is then asked for the role of the same
    # name: the answer is the one a reader of that SuperTable would get.
    scopes = {} if scopes is None else scopes
    scopes[super_name] = _read_scope(super_name, organization, role_name)
    for pt in physical_tables:
        lake = pt.super_name or super_name
        if lake not in scopes:
            scopes[lake] = _read_scope(
                lake, organization, role_name, named_from=super_name)

    # No SuperTable of the query restricts the role: no views needed.
    if all(scope is None for scope in scopes.values()):
        return {}

    resolvers = {}

    def identifier_resolver(lake, table, legacy):
        if not legacy or policy_columns is None:
            return None
        key = (lake, table)
        if key not in resolvers:
            resolvers[key] = _legacy_identifier_resolver(lambda: policy_columns(lake, table))
        return resolvers[key]

    # ── Phase 1: Validate physical tables (merged, CTE-free) ──────── #
    #
    # This validates the *complete* set of physical columns the query
    # touches per table — columns from SELECT, WHERE, JOIN ON, GROUP BY,
    # HAVING, window functions, ORDER BY — all merged and deduplicated
    # by get_physical_tables().

    for pt in physical_tables:
        lake = pt.super_name or super_name
        scope = scopes[lake]
        if scope is None:
            # Unrestricted in that table's SuperTable.
            continue
        role_tables, legacy = scope
        table_entry = _resolve_table_entry(role_tables, pt.simple_name)
        if not _entry_allows_access(table_entry):
            raise PermissionError(
                f"You don't have permission to read table '{pt.simple_name}'."
                f"{_reason(role_tables, pt.simple_name)}"
            )

        allowed_columns, excluded_columns = _column_policy(
            table_entry, resolve_identifier=identifier_resolver(lake, pt.simple_name, legacy),
        )
        if not allowed_columns:
            raise PermissionError(
                f"You don't have permission to read any columns in '{pt.simple_name}'."
            )

        # pt.columns is [] when SELECT * or t.* was used.
        # In that case we cannot enumerate the requested columns at parse
        # time — the RBAC view will enforce column projection at execution.
        _check_column_policy(allowed_columns, excluded_columns, pt.columns, pt.simple_name)

    # ── Phase 2: Build per-alias RbacViewDef ──────────────────────── #
    #
    # Only aliases of physical tables need a view. Resolving a wildcard
    # policy for a CTE could both look for a nonexistent snapshot and
    # overwrite an actual table's policy under a reused alias.
    read_as_tables = {(pt.super_name or super_name, pt.simple_name) for pt in physical_tables}
    rbac_views: Dict[str, RbacViewDef] = {}

    for td in tables:
        lake = td.super_name or super_name
        if (lake, td.simple_name) not in read_as_tables:
            continue
        scope = scopes.get(lake)
        if scope is None:
            continue
        role_tables, legacy = scope
        table_entry = _resolve_table_entry(role_tables, td.simple_name)
        if not _entry_allows_access(table_entry):
            # Not a physical table in the role (CTE alias) — the engine
            # will also skip this alias since it has no snapshot.
            continue

        resolve_identifier = identifier_resolver(lake, td.simple_name, legacy)
        allowed_columns, excluded_columns = _column_policy(table_entry, resolve_identifier=resolve_identifier)
        filters = table_entry.get("filters", ["*"])

        # Row-level filtering from per-table filters
        where_clause = ""
        if filters != ["*"]:
            try:
                fb = FilterBuilder(
                    table_name="__PLACEHOLDER__",
                    columns=["*"],
                    role_info={"filters": filters},
                    resolve_identifier=resolve_identifier,
                )
            except PermissionError:
                raise
            except Exception as exc:
                # A filter that cannot be rendered is a broken policy.  Serving
                # the table unfiltered would turn a rendering bug straight into
                # a missing control, so deny instead (S9/S6).  The catch is
                # deliberately broad: a malformed filter document raises
                # TypeError/KeyError rather than ValueError, and *every* way of
                # failing to render a configured restriction has to land on
                # "deny", never on "no filter".
                logger.error(
                    f"Role '{role_name}' has an unusable row filter on "
                    f"'{td.simple_name}': {exc}"
                )
                raise PermissionError(
                    f"You don't have permission to read table "
                    f"'{td.simple_name}'. The row filter of role '{role_name}' cannot be "
                    f"applied; an administrator has to save the role with a valid one."
                ) from exc

            generated = fb.filter_query
            where_idx = generated.upper().find("WHERE ")
            if where_idx >= 0:
                where_clause = generated[where_idx + 6:]

            if not where_clause:
                # Belt and braces: the decision to skip the view must be driven
                # by the *policy* (is it restrictive?), never by whether we
                # managed to render it.
                logger.error(
                    f"Role '{role_name}' has a non-wildcard row filter on "
                    f"'{td.simple_name}' that produced no WHERE clause"
                )
                raise PermissionError(
                    f"You don't have permission to read table "
                    f"'{td.simple_name}'."
                )

        # Only add an entry if there's actual filtering to apply
        if allowed_columns != ["*"] or excluded_columns or where_clause:
            rbac_views[td.alias] = RbacViewDef(
                allowed_columns=list(allowed_columns),
                where_clause=where_clause,
                excluded_columns=excluded_columns,
            )

    return rbac_views


# ---------------------------------------------------------------------------
# Table-policy enforcement for platform callers
#
# These were public in 2.5.x and removed in 3.4.0, but the decisions they make
# are still needed by any service that authorizes an object without building a
# SQL view for it -- staging files, catalog entries, metadata pages.  They are
# restored here rather than reimplemented by the caller: an authorization rule
# that exists in two places eventually disagrees with itself.  Each one is a
# thin composition over the internals above, so there is one implementation of
# "does this role reach this table/column" in the process.
# ---------------------------------------------------------------------------

import hashlib as _hashlib
from dataclasses import dataclass as _dataclass
from typing import Iterable as _Iterable, Optional as _Optional


@_dataclass(frozen=True)
class RoleAccessContext:
    """One fully validated role policy for one SuperTable namespace."""

    role_info: dict
    role_type: RoleType
    tables: Dict[str, dict]
    fingerprint: str


def _entry_allows_access(entry: _Optional[dict]) -> bool:
    if not isinstance(entry, dict):
        return False
    access = entry.get("access")
    return access is None or (isinstance(access, str) and access.strip().lower() == "allow")


def granted_table_names(role_tables: dict, table_names: List[str]) -> List[str]:
    """Keep the tables allowed by an already authorized metadata policy."""
    return [name for name in table_names if _entry_allows_access(_resolve_table_entry(role_tables, name))]


def _column_policy(entry: dict, *, resolve_identifier=None) -> tuple[List[str], List[str]]:
    allowed = normalize_allowed_columns(entry.get("columns"))
    if resolve_identifier is not None and allowed != ["*"]:
        allowed = list(dict.fromkeys(resolve_identifier(name) for name in allowed))
    try:
        excluded = normalize_excluded_columns(entry.get("exclude_columns"))
    except ValueError as error:
        raise PermissionError("Invalid column exclusion in the table's role policy") from error
    if excluded and allowed != ["*"]:
        excluded_names = {fold_column_name(name) for name in excluded}
        allowed = [name for name in allowed if fold_column_name(name) not in excluded_names]
    return allowed, excluded


def _check_column_policy(
    allowed: List[str],
    excluded: List[str],
    columns: _Optional[_Iterable[str]],
    table_name: str,
) -> None:
    """Check requested names with the same ASCII folding as the SQL engine."""
    if not columns or (allowed == ["*"] and not excluded):
        return
    requested = {fold_column_name(str(name)) for name in columns}
    denied = requested & {fold_column_name(name) for name in excluded}
    if allowed != ["*"]:
        denied |= requested - {fold_column_name(name) for name in allowed}
    if denied:
        spelling = any(name != name.strip() and fold_column_name(name.strip()) in denied for name in allowed)
        remedy = " Ask the role owner to update the policy with the intended column spellings." if spelling else ""
        raise PermissionError(
            f"You don't have permission to columns: {denied} "
            f"in table '{table_name}'.{remedy}"
        )


def _requested_columns_denied(entry: dict, columns, table_name: str) -> None:
    _check_column_policy(*_column_policy(entry), columns, table_name)


def resolve_role_access_context(
    super_name: str,
    organization: str,
    role_name: str,
    permission: Permission = Permission.META,
    label: str = "META data",
) -> RoleAccessContext:
    """Validate a role once and return its policy plus a stable fingerprint.

    The fingerprint covers role id, type, enabled flag and the whole table map,
    so a caller can cache against it and have the cache fall out of date the
    moment the grant changes.
    """
    role_manager = RoleManager(super_name=super_name, organization=organization)
    role_info = _resolve_role(role_manager, role_name)
    raw_type = role_info.get("role")
    role_type: _Optional[RoleType] = None
    if isinstance(raw_type, str):
        try:
            role_type = RoleType(raw_type)
        except (TypeError, ValueError):
            role_type = None
    if role_type is None:
        logger.error("Persisted role type is invalid")
        raise PermissionError(f"You don't have permission to {label}.")
    if not has_permission(role_type, permission):
        raise PermissionError(f"You don't have permission to {label}.")
    tables = _role_tables(role_info)
    identity = {
        "role_id": role_info.get("role_id", ""),
        "role": role_type.value,
        "enabled": role_info.get("enabled", True),
        EXACT_POLICY_IDENTIFIERS: role_info.get(EXACT_POLICY_IDENTIFIERS),
        "tables": tables,
    }
    fingerprint = _hashlib.sha256(
        _json.dumps(
            identity,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8")
    ).hexdigest()
    return RoleAccessContext(role_info, role_type, tables, fingerprint)


def resolve_table_policy(
    context: RoleAccessContext,
    table_name: str,
    permission_label: str = "access",
) -> dict:
    """Return the effective policy for one table, or deny it.

    SUPERADMIN is the unconditional control-plane bypass.  ADMIN keeps every
    operation permission but an explicitly scoped ADMIN still honours the same
    table and column denies as any other role.
    """
    if context.role_type is RoleType.SUPERADMIN:
        return {"columns": ["*"], "filters": ["*"]}
    entry = _resolve_table_entry(context.tables, table_name)
    if not _entry_allows_access(entry):
        raise PermissionError(
            f"You don't have permission to {permission_label} table '{table_name}'."
            f"{_reason(context.tables, table_name)}"
        )
    return entry


def check_requested_columns(
    entry: dict,
    columns: _Optional[_Iterable[str]],
    table_name: str,
) -> None:
    """Enforce one resolved table policy against requested columns.

    Obtain ``entry`` from :func:`resolve_table_policy` first.
    """
    _requested_columns_denied(entry, columns, table_name)


def visible_columns_for_policy(
    entry: dict,
    available_columns: _Iterable[str],
    *, snapshot: Optional[dict] = None,
    role_info: Optional[dict] = None,
) -> List[str]:
    """Resolve include-minus-exclude against the schema's actual spellings."""
    available = [str(name) for name in available_columns]
    folded_available: Dict[str, str] = {}
    for name in available:
        folded = fold_column_name(name)
        if folded in folded_available:
            raise PermissionError("Schema contains case-colliding columns")
        folded_available[folded] = name
    resolve_identifier = None
    if snapshot is not None and role_info is not None and not uses_exact_policy_identifiers(role_info):
        resolve_identifier = _legacy_identifier_resolver(lambda: policy_snapshot_columns(snapshot))
    allowed, exclusions = _column_policy(entry, resolve_identifier=resolve_identifier)
    excluded = {fold_column_name(name) for name in exclusions}
    if allowed == ["*"]:
        allowed_set = set(folded_available)
    else:
        allowed_set = {fold_column_name(name) for name in allowed}
    return [
        name for name in available
        if fold_column_name(name) in allowed_set and fold_column_name(name) not in excluded
    ]


def check_read_access(
    super_name: str,
    organization: str,
    role_name: str,
    table_name: str,
    columns: _Optional[_Iterable[str]] = None,
    *,
    require_unfiltered: bool = False,
) -> None:
    """Authorize a direct bounded read without constructing SQL views.

    Most reads go through :func:`restrict_read_access` because they need row
    and column policy views.  Control-plane objects such as staging files have
    no SQL table of their own, but exposing their row values still requires
    READ, never merely META.  ``require_unfiltered`` refuses a scoped policy
    outright, because a staging object cannot have a row filter applied to it.

    With it, ``"*"`` and the SuperTable's own name ask for the lake as a whole:
    a staged file does not say which table its rows belong to.  Every entry of
    the role has to show its table whole then.  The ``"*"`` entry alone was
    looked at, and a role ``{"*": <everything>, "payroll": <two columns>}``
    was let read a staged payroll file with every column.  A caller that knows
    the table the rows belong to names it, and is held to that table's entry.
    """
    if type(require_unfiltered) is not bool:
        raise TypeError("require_unfiltered must be a boolean")
    context = resolve_role_access_context(
        super_name, organization, role_name,
        Permission.READ, "read this table",
    )
    entry = resolve_table_policy(context, table_name, "read")
    _requested_columns_denied(entry, columns, table_name)
    if require_unfiltered and (
        entry.get("columns", ["*"]) != ["*"]
        or bool(entry.get("exclude_columns"))
        or entry.get("filters", ["*"]) != ["*"]
    ):
        raise PermissionError(
            f"Scoped table policy for '{table_name}' cannot read an "
            "unfiltered staging object."
        )
    if (require_unfiltered and table_name in ("*", super_name)
            and context.role_type is not RoleType.SUPERADMIN):
        for name, table_entry in {"*": None, **context.tables}.items():
            if restricts_its_table(table_entry):
                raise PermissionError(
                    f"Role '{role_name}' may not read all of table '{name}', and a staged "
                    f"file does not say which table its rows belong to: this role cannot "
                    f"read an unfiltered staging object."
                )


def check_create_access(
    super_name: str,
    organization: str,
    role_name: str,
    table_name: str,
    columns: _Optional[_Iterable[str]] = None,
) -> None:
    """Authorize creating a table, plus the target table/column policy.

    3.4.0's ``Permission`` enum has no CREATE member -- creation is authorized
    as WRITE, which is what ``SimpleTable`` itself checks.
    """
    _guard_table_mutation(super_name, organization, "create this table")
    context = resolve_role_access_context(
        super_name, organization, role_name,
        Permission.WRITE, "create this table",
    )
    entry = resolve_table_policy(context, table_name, "create")
    _requested_columns_denied(entry, columns, table_name)

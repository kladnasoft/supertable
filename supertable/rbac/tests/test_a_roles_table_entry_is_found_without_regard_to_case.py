"""
A role's entry for a table is found without regard to the case of its name,
and a query's columns are held against a role's as the engine compares them.

**The table.**  A table's name is in lower case; the catalog takes no other.
A role is a document someone wrote, and its entry for a table was looked for
by its exact spelling (``role_tables.get(name) or role_tables.get("*")``):

    {"Orders": {"columns": ["k", "region"], "filters": [region = eu]},
     "*":      {"columns": ["*"], "filters": ["*"]}}

``Orders`` was never found, and ``orders`` was given the wildcard's access:
every column, every row.  Column names in a role were compared without case
all along.  An entry whose name, in lower case, is the table's is the table's
entry now.  Two such entries for one table say two things about it: the role
then does not cover the table at all.  The name asked for is taken as it is:
a table asked for as ``ORDERS`` is no table, and is refused as it was.

**The columns.**  The check of a query's columns against the role's folded
both with ``lower()``, which makes ``É`` the ``é`` a role is allowed; to the
engine they are two columns.  They are folded as the engine folds them
(``fold_column_name``).

Held here on ``_resolve_table_entry`` and on ``restrict_read_access`` with
the role handed to it; ``tests/characterization`` reads under such roles.
"""
from __future__ import annotations

from unittest.mock import patch

import pytest

from supertable.data_classes import TableDefinition
from supertable.rbac import access_control
from supertable.rbac.access_control import _check_table_access, _resolve_table_entry, restrict_read_access

RESTRICTED = {"columns": ["k", "region"], "filters": [{"region": {"operation": "=", "type": "value", "value": "eu"}}]}
EVERYTHING = {"columns": ["*"], "filters": ["*"]}
OTHER = {"columns": ["k"], "filters": ["*"]}


# ---------------------------------------------------------------------------
# The entry of a table
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("spelled", ["Orders", "ORDERS", "oRdErS"])
def test_an_entry_spelled_in_another_case_is_the_tables(spelled):
    assert _resolve_table_entry({spelled: RESTRICTED, "*": EVERYTHING}, "orders") is RESTRICTED    # was EVERYTHING
    assert _resolve_table_entry({spelled: RESTRICTED}, "orders") is RESTRICTED                     # was None
    assert _resolve_table_entry({"*": EVERYTHING, spelled: RESTRICTED}, "orders") is RESTRICTED


def test_the_entry_under_the_tables_own_name_comes_first():
    tables = {"Orders": OTHER, "orders": RESTRICTED, "*": EVERYTHING}
    assert _resolve_table_entry(tables, "orders") is RESTRICTED
    assert _resolve_table_entry({"orders": RESTRICTED, "*": EVERYTHING}, "orders") is RESTRICTED


def test_two_entries_for_one_table_cover_it_with_neither():
    """Nor with the wildcard: which of the two was meant is not the
    library's to choose, and the wider answer is the wrong one to guess."""
    tables = {"Orders": RESTRICTED, "ORDERS": OTHER, "*": EVERYTHING}
    assert _resolve_table_entry(tables, "orders") is None
    with pytest.raises(PermissionError, match="orders"):
        _check_table_access(tables, "orders", "READ")
    # one entry, misspelt, is what a write or a metadata read is checked against too
    _check_table_access({"Orders": RESTRICTED}, "orders", "WRITE")              # was refused
    with pytest.raises(PermissionError, match="items"):
        _check_table_access({"Orders": RESTRICTED}, "items", "WRITE")
    # another table of the same role is found as before
    assert _resolve_table_entry(tables, "items") is EVERYTHING


def test_what_was_found_before_is_found_as_before():
    tables = {"orders": RESTRICTED, "*": EVERYTHING}
    assert _resolve_table_entry(tables, "items") is EVERYTHING
    assert _resolve_table_entry({"orders": RESTRICTED}, "items") is None
    assert _resolve_table_entry({}, "orders") is None
    assert _resolve_table_entry({"*": EVERYTHING}, "*") is EVERYTHING
    # the scope of a whole lake is asked for as "*", and is no table's entry
    assert _resolve_table_entry({"Orders": RESTRICTED}, "*") is None
    # an entry that says nothing leaves the table to the wildcard, as it did
    assert _resolve_table_entry({"orders": {}, "*": EVERYTHING}, "orders") is EVERYTHING
    assert _resolve_table_entry({"Orders": {}, "*": EVERYTHING}, "orders") is EVERYTHING


def test_a_table_asked_for_in_another_case_is_not_the_entrys_table():
    """As before: there is no table ``ORDERS``, and an access check for one
    is refused under a role that names ``orders``."""
    assert _resolve_table_entry({"orders": RESTRICTED}, "ORDERS") is None
    assert _resolve_table_entry({"orders": RESTRICTED, "*": EVERYTHING}, "ORDERS") is EVERYTHING
    assert _resolve_table_entry({"Orders": RESTRICTED}, "ORDERS") is None
    with pytest.raises(PermissionError, match="ORDERS"):
        _check_table_access({"orders": RESTRICTED}, "ORDERS", "WRITE")


def test_a_name_that_differs_by_more_than_the_case_of_a_to_z_is_another_name():
    tables = {"ordérs": RESTRICTED, "order_s": OTHER, "*": EVERYTHING}
    assert _resolve_table_entry(tables, "orders") is EVERYTHING
    assert _resolve_table_entry({"ÉVENTS": RESTRICTED, "*": EVERYTHING}, "événts") is EVERYTHING


# ---------------------------------------------------------------------------
# Through the check of a read
# ---------------------------------------------------------------------------

def restricted_to(role_tables, columns, table="orders"):
    """``restrict_read_access`` for a query of *columns* of *table*, under a
    role whose tables are *role_tables*."""
    definition = TableDefinition(super_name="lake", simple_name=table, alias=table, columns=list(columns))
    with patch.object(access_control, "_read_scope", return_value=(role_tables, False)):
        return restrict_read_access("lake", "org", "role", [definition], [definition])


def test_a_read_under_the_misspelt_entry_is_held_to_it():
    views = restricted_to({"Orders": RESTRICTED, "*": EVERYTHING}, [])
    assert views["orders"].allowed_columns == ["k", "region"]                       # was ["*"]
    assert views["orders"].where_clause == "\"region\" = 'eu'"                      # was no filter
    with pytest.raises(PermissionError, match="amount"):
        restricted_to({"Orders": RESTRICTED, "*": EVERYTHING}, ["k", "amount"])     # was allowed


def test_a_read_of_another_table_takes_the_wildcard_as_before():
    views = restricted_to({"Orders": RESTRICTED, "*": EVERYTHING}, [], table="items")
    assert "items" not in views          # every column and row: no view is made for it
    assert restricted_to({"Orders": RESTRICTED, "*": EVERYTHING}, ["k", "amount"], table="items") == {}


def test_a_column_that_differs_from_an_allowed_one_by_a_letter_outside_a_to_z_is_refused():
    role = {"inner_t": {"columns": ["k", "é"], "filters": ["*"]}}
    with pytest.raises(PermissionError, match="É"):
        restricted_to(role, ["k", "É"], table="inner_t")                             # was let through
    assert restricted_to(role, ["k", "é"], table="inner_t")["inner_t"].allowed_columns == ["k", "é"]
    # the case of A to Z is no difference, as before
    assert restricted_to(role, ["K"], table="inner_t")["inner_t"].allowed_columns == ["k", "é"]
    capital = {"inner_t": {"columns": ["K", "Region"], "filters": ["*"]}}
    assert restricted_to(capital, ["k", "region"], table="inner_t")["inner_t"].allowed_columns == ["K", "Region"]

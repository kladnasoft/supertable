"""
A CTE's name is not looked up as a table of a legacy role.

A role saved before policies kept their exact spellings may name a column, or
the key of a filter, with padding (``"a "``, ``" region"``).  Such a name is
resolved for each table that is read, against the columns of the snapshot the
read takes its files from: the exact spelling if the table has it, else the
trimmed one (``_legacy_identifier_resolver``).

``restrict_read_access`` makes a view definition for every name the query
reads from, and a CTE's name is among them (``SQLParser.get_table_tuples``).
Under a role with a ``"*"`` entry the CTE's name is given that entry.  Its
padded names were resolved like a table's: the catalog was asked for a table
called like the CTE, there is none, and every query with a CTE was refused
with "Cannot establish the snapshot for this legacy role policy", whether or
not it touched the padded column.  3.5.9 and ``7191449`` answer such a query.

A name the query reads no table under has no snapshot, and its entry is taken
as it is written.  The engine applies that definition to nothing; the table
inside the CTE is held to the role by its own definition, resolved as before.

Held here on ``restrict_read_access`` with the role handed to it;
``tests/characterization`` reads such queries end to end.
"""
from __future__ import annotations

from unittest.mock import patch

import pytest

from supertable.data_classes import TableDefinition
from supertable.rbac import access_control
from supertable.rbac.access_control import restrict_read_access

EU = {"operation": "=", "type": "value", "value": "eu"}
PADDED_COLUMNS = {"*": {"columns": ["k", "a "], "filters": ["*"]}}
PADDED_FILTER = {"*": {"columns": ["*"], "filters": [{" region": EU}]}}


def _table(name, alias=None, columns=()):
    return TableDefinition(super_name="lake", simple_name=name, alias=alias or name, columns=list(columns))


class _Catalog:
    """What a reader hands in as ``policy_columns``: the columns of a table's
    snapshot, and a refusal for a name the catalog has no table under."""

    def __init__(self, **tables):
        self.tables = tables
        self.asked = []

    def __call__(self, lake, table):
        self.asked.append((lake, table))
        if table not in self.tables:
            raise PermissionError("Cannot establish the snapshot for this legacy role policy.")
        return list(self.tables[table])


def _views(role_tables, tables, physical, catalog, legacy=True):
    with patch.object(access_control, "_read_scope", return_value=(role_tables, legacy)):
        return restrict_read_access("lake", "org", "role", tables, physical, policy_columns=catalog)


def test_a_cte_under_a_padded_column_list_is_not_refused():
    # WITH c AS (SELECT k FROM t) SELECT k FROM c
    catalog = _Catalog(t=["k", "a", "region"])
    t = _table("t", columns=["k"])

    views = _views(PADDED_COLUMNS, [_table("c"), t], [t], catalog)      # was PermissionError

    assert catalog.asked == [("lake", "t")]                               # and never for ("lake", "c")
    assert views["t"].allowed_columns == ["k", "a"]                       # the table's, resolved as before


def test_a_cte_under_a_padded_filter_key_is_not_refused():
    catalog = _Catalog(t=["k", "a", "region"])
    t = _table("t", columns=["k"])

    views = _views(PADDED_FILTER, [_table("c"), t], [t], catalog)        # was PermissionError

    assert catalog.asked == [("lake", "t")]
    assert views["t"].where_clause == "\"region\" = 'eu'"
    assert views["t"].allowed_columns == ["*"]


def test_a_cte_named_like_a_table_the_query_does_not_read_is_not_resolved_against_it():
    """It was: against the columns of a table that has nothing to do with the
    query ("Legacy role column 'a ' is missing")."""
    catalog = _Catalog(t=["k", "a", "region"], other=["z"])
    t = _table("t", columns=["k"])

    views = _views(PADDED_COLUMNS, [_table("other"), t], [t], catalog)   # was PermissionError

    assert catalog.asked == [("lake", "t")]
    assert views["t"].allowed_columns == ["k", "a"]


def test_the_table_inside_the_cte_is_held_to_the_exact_spelling_it_has():
    """The twin of a padded name is never read in its place: with ``a `` in
    the table, ``a `` is what the role is shown, and ``a`` is refused."""
    catalog = _Catalog(t=["k", "a", "a ", "region", " region"])
    t = _table("t", columns=["k", "a "])

    views = _views(PADDED_COLUMNS, [_table("c"), t], [t], catalog)
    assert views["t"].allowed_columns == ["k", "a "]
    with pytest.raises(PermissionError, match="columns"):
        _views(PADDED_COLUMNS, [_table("c"), _table("t", columns=["k", "a"])], [_table("t", columns=["k", "a"])], catalog)
    assert _views(PADDED_FILTER, [_table("c"), t], [t], catalog)["t"].where_clause == "\" region\" = 'eu'"


def test_a_padded_name_the_table_lacks_is_still_refused_for_the_table():
    catalog = _Catalog(t=["k", "region"])
    t = _table("t", columns=["k"])
    with pytest.raises(PermissionError, match="Legacy role column 'a ' is missing"):
        _views(PADDED_COLUMNS, [_table("c"), t], [t], catalog)
    with pytest.raises(PermissionError, match="Legacy role column 'a ' is missing"):
        _views(PADDED_COLUMNS, [t], [t], catalog)


@pytest.mark.parametrize("legacy", [True, False])
def test_a_cte_never_overwrites_a_physical_alias_with_the_default_entry(legacy):
    catalog = _Catalog(t=["k", "a", "region"])
    physical = _table("t", alias="x", columns=["k"])
    role = {"*": {"columns": ["k", "a "]}, "t": {"columns": ["k"]}}
    views = _views(role, [physical, _table("c", alias="x")], [physical], catalog, legacy=legacy)
    assert views["x"].allowed_columns == ["k"]


def test_a_cte_named_like_a_table_the_query_reads_is_resolved_with_that_table():
    # WITH t AS (SELECT k FROM t AS x) SELECT k FROM t: the name stands for the table too
    catalog = _Catalog(t=["k", "a", "region"])
    x = _table("t", alias="x", columns=["k"])
    physical = _table("t", columns=["k"])

    views = _views(PADDED_COLUMNS, [x, _table("t")], [physical], catalog)

    assert set(catalog.asked) == {("lake", "t")}
    assert views["x"].allowed_columns == views["t"].allowed_columns == ["k", "a"]


def test_a_role_that_is_not_legacy_asks_the_catalog_nothing():
    catalog = _Catalog()
    t = _table("t", columns=["k"])
    views = _views(PADDED_COLUMNS, [_table("c"), t], [t], catalog, legacy=False)
    assert catalog.asked == []
    assert "c" not in views
    assert views["t"].allowed_columns == ["k", "a "]


def test_a_legacy_role_without_padding_is_given_what_it_was():
    plain = {"*": {"columns": ["k", "a"], "filters": [{"region": EU}]}}
    catalog = _Catalog(t=["k", "a", "region"])
    t = _table("t", columns=["k"])
    views = _views(plain, [_table("c"), t], [t], catalog)
    assert catalog.asked == []                                            # nothing to resolve
    assert "c" not in views
    assert views["t"].allowed_columns == ["k", "a"]
    assert views["t"].where_clause == "\"region\" = 'eu'"

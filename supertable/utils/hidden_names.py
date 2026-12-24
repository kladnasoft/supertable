"""A name of a hidden column that another table would answer.

A role reads a table through a view that does not have the columns it may not
see.  To DuckDB such a column is not there, and a name written without its
table is then looked for further out in the query::

    SELECT o.id FROM orders o
     WHERE o.customer_id IN (SELECT c.id FROM customers c WHERE status = 'active')

For a role without ``customers.status`` that was ``orders.status``: other rows
than were asked for, and no error.  ``c.status`` is refused, and so is the bare
name here.

What is refused is a name that leaves a SELECT which has a table with a hidden
column of that name.  A name is answered where it stands when something of that
SELECT's FROM shows the role a column of it (a derived table and a CTE
included), or when it is an alias the SELECT gives.  A name of a SELECT around
that one is looked for there, whatever the tables inside hide.  A name with its
table, ``c.status``, is refused too: a table further out may also be called
``c``.

The right side of a SEMI or ANTI JOIN is there for the join's condition only,
and what stands under a PIVOT for the PIVOT only: they answer no name of the
SELECT.

The query is taken as DuckDB reads it.  What a table holds is the schema of its
snapshot, and what the statistics say of its files where that schema does not
claim to list it.
"""

from __future__ import annotations

from itertools import islice, product
from typing import Any, Callable, Dict, FrozenSet, List, Optional, Set, Tuple

from supertable.utils.engine_reading import _READ, _ask, _statement_of, name_as_compared

#: What a relation shows the role, and what it hides: name -> table.
_Columns = Tuple[FrozenSet[str], Dict[str, str]]
#: A name that was not found where it stands: its parts, whether it stands in
#: that very SELECT, and the first (name, table) that hides it.
_Name = Tuple[List[str], bool, Optional[Tuple[str, str]]]

_NOTHING: _Columns = (frozenset(), {})


class _Found(Exception):
    """Raised with the (column, table) that is asked for."""


def _named_by_position(columns: _Columns, aliases: Any) -> _Columns:
    """*columns* of a relation whose first columns are given *aliases*."""
    return columns[0] | {name_as_compared(name) for name in aliases or ()}, columns[1]


class _Resolver:
    def __init__(self, columns_of: Callable[[str, str, str], Optional[_Columns]]) -> None:
        self.columns_of = columns_of

    # -- queries -----------------------------------------------------------

    def query(self, node: Dict[str, Any], ctes: Dict[str, _Columns]) -> Tuple[_Columns, List[_Name]]:
        """What *node* gives, and the names in it that it does not answer."""
        ctes, left_over = dict(ctes), []
        for entry in (node.get("cte_map") or {}).get("map") or ():
            columns, names = self.query(entry["value"]["query"]["node"], ctes)
            left_over += names
            ctes[name_as_compared(entry["key"])] = _named_by_position(columns, entry["value"].get("aliases"))
        kind = node.get("type")
        if kind == "SELECT_NODE":
            columns, names = self.select(node, ctes)
        elif kind == "CTE_NODE":
            given, names = self.query(node["query"], ctes)
            name = name_as_compared(node.get("ctename") or node.get("cte_name"))
            columns, more = self.query(node["child"], {**ctes, name: _named_by_position(given, node.get("aliases"))})
            names += more
        else:
            columns, names = self.query(node["left"], ctes)
            if kind == "RECURSIVE_CTE_NODE":
                columns = _named_by_position(columns, node.get("aliases"))
                name = name_as_compared(node.get("ctename") or node.get("cte_name"))
                ctes[name] = columns
            other, more = self.query(node["right"], ctes)
            by_name = str(node.get("setop_type") or "").endswith("BY_NAME")
            columns = (columns[0] | (other[0] if by_name else frozenset()), {**other[1], **columns[1]})
            names += more
        return columns, left_over + names

    def select(self, node: Dict[str, Any], ctes: Dict[str, _Columns]) -> Tuple[_Columns, List[_Name]]:
        relations: List[Tuple[str, _Columns]] = []
        names: List[_Name] = []
        self.relation(node.get("from_table"), ctes, relations, names)
        # An alias answers a name of its SELECT, but none in the FROM and in
        # the list only one that stands after it.
        names = [(parts, False, hides) for parts, _, hides in names]
        given: set = set()
        for item in node["select_list"]:
            of_item: List[_Name] = []
            self.names_in(item, ctes, of_item)
            names += [(parts, own and parts[0] in given, hides) for parts, own, hides in of_item]
            given.add(name_as_compared(item.get("alias") or ""))
        self.names_in({key: value for key, value in node.items()
                       if key not in ("cte_map", "from_table", "select_list")}, ctes, names)

        aliases = {name_as_compared(item["alias"]) for item in node["select_list"] if item.get("alias")}
        return self.given(node["select_list"], relations), self.unanswered(names, relations, aliases)

    @staticmethod
    def shown_and_hidden(relations: List[Tuple[str, _Columns]]) -> _Columns:
        hidden: Dict[str, str] = {}
        for _, columns in relations:
            hidden = {**columns[1], **hidden}
        return frozenset().union(*(columns[0] for _, columns in relations)), hidden

    def unanswered(self, names: List[_Name], relations: List[Tuple[str, _Columns]],
                   aliases: Any = frozenset()) -> List[_Name]:
        """Those of *names* that no one of *relations* answers."""
        shown, hidden = self.shown_and_hidden(relations)
        called = {name for name, _ in relations}
        unanswered: List[_Name] = []
        for parts, own, hides in names:
            name = parts[0]
            if len(parts) > 1 and name in called:
                # t.c: that table's.  Where it does not show c, DuckDB looks
                # for a t.c further out.
                of = [columns for relation, columns in relations if relation == name]
                if not any(parts[1] in columns[0] for columns in of):
                    for columns in of:
                        if parts[1] in columns[1]:
                            raise _Found((parts[1], columns[1][parts[1]]))
                continue
            if name in shown:
                if hides:
                    raise _Found(hides)       # it left a SELECT that hides it
                continue
            if hides is None and (name in called and name not in hidden or own and name in aliases):
                continue
            if hides is None and name in hidden:
                hides = (name, hidden[name])
            unanswered.append((parts, False, hides))
        return unanswered

    @staticmethod
    def given(items: List[Dict[str, Any]], relations) -> _Columns:
        """The columns a SELECT list gives."""
        names, hides = set(), {}
        for item in items:
            if item.get("alias"):
                names.add(name_as_compared(item["alias"]))
            elif item.get("class") == "COLUMN_REF":
                names.add(name_as_compared(item["column_names"][-1]))
            elif item.get("class") == "STAR":
                of = name_as_compared(item.get("relation_name") or "")
                stars = [columns for name, columns in relations if not of or name == of]
                left_out = {name_as_compared(name) for name in item.get("exclude_list") or ()}
                left_out |= {name_as_compared(name["column"]) for name in item.get("qualified_exclude_list") or ()}
                for name in item.get("rename_list") or ():
                    left_out.add(name_as_compared(name["key"]["column"]))
                    names.add(name_as_compared(name["value"]))
                if not item.get("expr"):      # COLUMNS('a|b') gives an unknown part of them
                    names.update(name for columns in stars for name in columns[0] - left_out)
                for columns in stars:
                    hides.update({name: table for name, table in columns[1].items() if name not in left_out})
        return frozenset(names), {name: table for name, table in hides.items() if name not in names}

    # -- relations ---------------------------------------------------------

    def relation(self, ref: Any, ctes: Dict[str, _Columns], relations: List[Tuple[str, _Columns]],
                 names: List[_Name]) -> None:
        """Add what *ref* names to *relations*, and the names in it to *names*."""
        if not isinstance(ref, dict):
            return
        kind, alias = ref.get("type"), ref.get("alias") or ""
        read = ("alias",)
        if kind == "JOIN" and str(ref.get("join_type") or "").upper() in ("SEMI", "ANTI"):
            left: List[Tuple[str, _Columns]] = []
            right: List[Tuple[str, _Columns]] = []
            inside: List[_Name] = []
            self.relation(ref["left"], ctes, left, names)
            self.relation(ref["right"], ctes, right, inside)
            self.names_in(ref.get("condition"), ctes, inside)
            names += self.unanswered(inside, left + right)
            relations += left
            return
        if kind == "JOIN":
            read = ("left", "right")
            self.relation(ref["left"], ctes, relations, names)
            self.relation(ref["right"], ctes, relations, names)
        elif kind == "BASE_TABLE":
            name, schema = ref["table_name"], ref.get("schema_name") or ""
            columns = None if schema else ctes.get(name_as_compared(name))
            if columns is None:
                columns = self.columns_of(schema, name, alias) or _NOTHING
            relations.append((name_as_compared(alias or name), columns))
        elif kind == "SUBQUERY":
            read = ("subquery",)
            columns, more = self.query(ref["subquery"]["node"], ctes)
            names += more
            relations.append((name_as_compared(alias), columns))
        elif kind == "TABLE_FUNCTION":
            name = name_as_compared(ref["function"]["function_name"])
            relations.append((name_as_compared(alias) or name, (frozenset({name}), {})))
        elif kind == "PIVOT":
            read = ("alias", "source", "aggregates", "pivots")
            relations.append((name_as_compared(alias), self.pivot(ref, ctes, names)))
        else:
            relations.append((name_as_compared(alias), _NOTHING))
        if ref.get("column_name_alias") and relations:
            relations[-1] = relations[-1][0], _named_by_position(relations[-1][1], ref["column_name_alias"])
        self.names_in({key: value for key, value in ref.items() if key not in read}, ctes, names)

    def pivot(self, ref: Dict[str, Any], ctes: Dict[str, _Columns], names: List[_Name]) -> _Columns:
        """The columns a PIVOT or an UNPIVOT gives.  Its source is a FROM of
        its own, which what is written in it is looked for in first."""
        source: List[Tuple[str, _Columns]] = []
        inside: List[_Name] = []
        self.relation(ref["source"], ctes, source, inside)
        aggregates, pivots = ref.get("aggregates") or [], ref.get("pivots") or []
        used: List[_Name] = []
        self.names_in([aggregates, pivots], ctes, used)
        groups = [name_as_compared(name) for name in ref.get("groups") or ()]
        names += self.unanswered(inside + used + [([name], False, None) for name in groups], source)

        listed = [pivot.get("entries") or [] for pivot in pivots]
        taken = {parts[-1] for parts, _, _ in used}
        made: Set[str] = set(groups)
        if aggregates:
            # A column for each value, or combination of values, and aggregate.
            ends = ["_" + item["alias"] if item.get("alias") else "" for item in aggregates]
            called = ([entry.get("alias") or "_".join(str(value.get("value")) for value in entry.get("values") or ())
                       for entry in entries] for entries in listed)
            made.update(name_as_compared("_".join(parts) + end)
                        for parts in islice(product(*called), 100_000) for end in ends)
        else:
            taken |= {name_as_compared(str(value.get("value"))) for entries in listed for entry in entries
                      for value in entry.get("values") or ()}
            made.update(name_as_compared(name) for part in (ref, *pivots) for name in part.get("unpivot_names") or ())
        if groups:
            return frozenset(made), {}
        shown, hidden = self.shown_and_hidden(source)
        return shown - taken | made, {name: table for name, table in hidden.items() if name not in taken | made}

    # -- expressions -------------------------------------------------------

    def names_in(self, node: Any, ctes: Dict[str, _Columns], names: List[_Name]) -> None:
        if isinstance(node, list):
            for item in node:
                self.names_in(item, ctes, names)
            return
        if not isinstance(node, dict):
            return
        kind = node.get("class")
        if kind == "COLUMN_REF":
            names.append(([name_as_compared(part) for part in node["column_names"]], True, None))
        elif kind == "SUBQUERY":
            names += self.query(node["subquery"]["node"], ctes)[1]
            self.names_in(node.get("child"), ctes, names)
        elif kind == "LAMBDA":
            given: List[_Name] = []
            inside: List[_Name] = []
            self.names_in(node.get("lhs"), ctes, given)
            self.names_in(node.get("expr"), ctes, inside)
            parameters = {parts[0] for parts, _, _ in given}
            names += [name for name in inside if name[0][0] not in parameters]
        else:
            for value in node.values():
                self.names_in(value, ctes, names)


def hidden_name_asked(
        sql: str, columns_of: Callable[[str, str, str], Optional[_Columns]]) -> Optional[Tuple[str, str]]:
    """The first (column, table) that *sql* asks for where the role may not
    see it, and that another table would answer or none; ``None`` without one.

    *columns_of* is given a table as it is written (schema, name, alias) and
    returns the names it shows the role and those it hides, each with the
    table's name, all as DuckDB compares names.
    """
    try:
        node = _statement_of(_ask(_READ, sql)[0], "this query")["node"]
        for _, _, hides in _Resolver(columns_of).query(node, {})[1]:
            if hides:
                return hides
    except _Found as found:
        return found.args[0]
    return None

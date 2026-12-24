"""Identify reads that need to decode Parquet before comparing legacy floats."""

from sqlglot import exp

from supertable.utils.helper import fold_column_name


def _references_unsafe_float(expression, columns):
    return any(
        columns is None or any(fold_column_name(part.name) in columns for part in column.parts)
        for column in expression.find_all(exp.Column)
        if not column.is_star
    )


def _only_decodes_floats(query, columns):
    """Prove that a simple SELECT only reads float values, even if it filters other columns."""
    if not isinstance(query, exp.Select):
        return False
    allowed = {"expressions", "from", "from_", "where", "group", "order", "limit", "offset"}
    if any(value for key, value in query.args.items() if key not in allowed):
        return False
    source = query.args.get("from_") or query.args.get("from")
    if source is None or not isinstance(source.this, exp.Table) or not isinstance(source.this.this, exp.Identifier):
        return False
    if source.this.args.get("pivots"):
        return False  # It groups by every column, and its own names can stand for a float.

    projected = set()
    for expression in query.expressions:
        body = expression.this if isinstance(expression, exp.Alias) else expression
        if body.find(exp.Subquery, exp.Anonymous, exp.Columns) is not None:
            return False
        if _references_unsafe_float(body, columns):
            if expression.alias:
                projected.add(fold_column_name(expression.alias))
            if isinstance(body, exp.Round):
                digits = body.args.get("decimals")
                if digits is not None and not isinstance(digits, exp.Literal):
                    return False
                body = body.this
            if not (isinstance(body, exp.Column) or
                    isinstance(body, (exp.Sum, exp.Count)) and isinstance(body.this, exp.Column)):
                return False
        for star in body.find_all(exp.Star):
            if any(star.args.values()) or not isinstance(body, (exp.Star, exp.Column, exp.Count)):
                return False

    for key in ("where", "group", "order"):
        clause = query.args.get(key)
        if clause is None:
            continue
        if clause.args.get("all") or clause.find(
            exp.Subquery, exp.Star, exp.Anonymous, exp.Columns, exp.Var,
        ) is not None:
            return False
        if key in ("group", "order") and any(
            isinstance(item.this if isinstance(item, exp.Ordered) else item, exp.Literal)
            for item in clause.expressions
        ):
            return False  # An ordinal can denote a float projection.
        if _references_unsafe_float(clause, columns):
            return False
        if any(fold_column_name(col.name) in projected for col in clause.find_all(exp.Column)):
            return False
    return True


def tables_needing_float_materialization(reflection, parser):
    uncertain = [(snapshot, snapshot.unsafe_float_columns) for snapshot in reflection.supers
                 if getattr(snapshot, "unsafe_float_columns", ()) != ()]
    if not uncertain:
        return set()
    policies = getattr(reflection, "rbac_views", None) or {}
    filtered = any(getattr(policy, "where_clause", "") for policy in policies.values())
    query = getattr(parser, "_parsed", None)
    return {(snapshot.super_name, snapshot.simple_name) for snapshot, columns in uncertain
            if filtered or not _only_decodes_floats(query, columns)}

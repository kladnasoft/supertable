"""Types and expressions for which Spark reads must use the DuckDB lane."""

from __future__ import annotations

from sqlglot import exp


_TYPE_MARKERS = ("list(", "array(", "struct(", "map(", "interval", "duration")
_NESTED_FUNCTIONS = {
    "array_agg", "histogram", "list_pack", "list_value", "map",
    "map_from_entries", "row", "struct_pack",
}


def spark_fallback_required(reflection, parser) -> bool:
    """Whether Spark cannot preserve a declared or syntactically nested result."""
    for snapshot in getattr(reflection, "supers", ()) or ():
        # Spark's Parquet view builder needs at least one file. DuckDB already
        # builds a typed zero-row relation from this declared snapshot schema.
        if getattr(snapshot, "files", None) == [] and getattr(snapshot, "column_types", None):
            return True
        for declared in (getattr(snapshot, "column_types", None) or {}).values():
            normalized = str(declared).replace(" ", "").lower()
            if any(marker in normalized for marker in _TYPE_MARKERS):
                return True

    query = getattr(parser, "_parsed", None)
    if query is None:
        return False
    nested_nodes = [exp.Array, exp.Interval]
    for name in ("Map", "Struct"):
        node = getattr(exp, name, None)
        if isinstance(node, type):
            nested_nodes.append(node)
    if any(query.find(node) is not None for node in nested_nodes):
        return True
    return any(
        function.sql_name().lower() in _NESTED_FUNCTIONS
        for function in query.find_all(exp.Func)
    )

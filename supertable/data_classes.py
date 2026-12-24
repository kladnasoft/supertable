from dataclasses import dataclass, field
from typing import Dict, List, NamedTuple, Optional, Set, Tuple


class PredInterval(NamedTuple):
    """A closed/open range of values a column is *allowed* to take, derived from
    a SQL WHERE predicate, used for read-path file pruning.

    ``lane`` is one of ``"numeric"`` / ``"string"`` / ``"timestamp"`` and selects
    which stored stats lane the interval is compared against (numeric unifies the
    stored ``bigint``/``double`` lanes).  ``lo``/``hi`` are the bounds with
    ``None`` meaning unbounded (-inf / +inf); ``lo_incl``/``hi_incl`` mark
    whether each bound is inclusive.  Examples: ``col = 5`` →
    ``(lane, 5, True, 5, True)``; ``col > 5`` → ``(lane, 5, False, None, True)``.

    ``texts`` are the texts of an ``IN`` list that may be dates or times, when
    there are several: ``lo`` and ``hi`` are the least and the greatest of
    them as text, and a column of dates or times compares them as moments,
    where others may be (``'2024-1-9'`` is before ``'2024-1-10'``).  Only the
    pruner knows the column's type, so the list is left to it.
    """
    lane: str
    lo: object
    lo_incl: bool
    hi: object
    hi_incl: bool
    texts: Optional[Tuple[str, ...]] = None


@dataclass
class TableDefinition:
    super_name: str
    simple_name: str
    alias: str
    columns: List[str] = field(default_factory=list)
    #: Names referenced where a SELECT alias is legal but which may equally be
    #: a real column — a GROUP BY identifier, for instance. They cannot be
    #: classified without the table's schema, so they are carried separately
    #: from ``columns``:
    #:
    #:   * the missing-column check ignores them (an alias is not a column, and
    #:     demanding one rejected valid queries), and
    #:   * the executor adds them to the projection only if the snapshot
    #:     actually declares them, which is what keeps DuckDB's physical-column
    #:     precedence intact.
    #:
    #: Empty for every query that does not group by a projected alias.
    optional_columns: List[str] = field(default_factory=list)
    #: Every other name the engine reads in the place of a column anywhere in
    #: the query, as the engine compares names
    #: (``engine_reading.name_as_compared``), for a table that is not read in
    #: full.  Nothing says here which table each belongs to: the name of a
    #: column of another table, of an alias, of a field of a struct.  The
    #: executor shows one in this table's view where the table's files hold a
    #: column of that name and the role may read it, and leaves it out
    #: otherwise, without an error either way.  A name the engine would find
    #: in this table is then found in it, and not in the next table that has
    #: a column of that name (``SQLParser._apply_engine_reading``).
    possible_columns: List[str] = field(default_factory=list)

@dataclass
class SuperSnapshot:
    super_name: str
    simple_name: str
    simple_version: int
    files: List[str] = field(default_factory=list)
    columns: Set[str] = field(default_factory=set)
    #: Declared column name -> polars type name, from the snapshot schema.
    #: Needed only when ``files`` is empty: an existing table with no resources
    #: has no parquet footer to read a schema from, so this is the sole source
    #: of types for building a typed zero-row relation. Empty otherwise, since
    #: a real scan gets its types from the files.
    column_types: Dict[str, str] = field(default_factory=dict)
    #: The same ``files`` in the order a query that takes its first rows by a
    #: column (``ORDER BY c LIMIT n``) is best handed them: by that column's
    #: stored bounds, so that the engine's top-N meets the rows that win first
    #: and can skip the rest.  ``None`` for every other query, and whenever
    #: the order of the files could show in the result: the files are then
    #: read as ``files`` lists them.  Set by ``DataEstimator.estimate``, used
    #: by the DuckDB engine only.
    files_in_read_order: Optional[List[str]] = None
    #: The columns that ``files`` do not all hold as one type (BIGINT in one
    #: file and DOUBLE in another), named as a reader of the files names
    #: them; ``None`` where that is not known, which stands for every column.
    #: The engine compares such a column with a constant inside each file
    #: with the constant turned into the file's own type, and returned rows
    #: the comparison does not hold for; told which columns they are, it
    #: compares them as they are read (``engine_common.files_read``).  Empty
    #: for a snapshot that is not made by ``DataEstimator.estimate``: its
    #: files are read as they always were.  Used by the DuckDB engine only.
    columns_of_several_types: Optional[Tuple[str, ...]] = ()
    #: The columns of ``files`` that hold a DATE, named as a reader of the
    #: files names them; ``None`` where that is not known, which stands for
    #: every column.  And ``columns_with_a_zone``: the columns that hold a
    #: timestamp with a zone, or one of which that is not known, as DuckDB
    #: compares names (``fold_column_name``); ``None`` where that is not
    #: known, which stands for "some do".  The engine decides a comparison
    #: of a DATE column with a value that has a zone from the column's
    #: bounds, in UTC whatever zone the session is in; in a session that is
    #: not in UTC it shows DATE columns as it shows the columns of several
    #: types, to a query that can hold such a value
    #: (``DuckDBEngine._dates_compared_as_read``).  Both are set by
    #: ``DataEstimator.estimate`` while the engine has not said that it reads
    #: in UTC, and are empty otherwise.
    columns_of_dates: Optional[Tuple[str, ...]] = ()
    columns_with_a_zone: Optional[Tuple[str, ...]] = ()
    #: The columns ``files`` hold, as DuckDB compares names, by their
    #: statistics (``processing.columns_held``); ``None`` where that is not
    #: known.  What a view of the files shows, for the engine to say of a
    #: name that it is this table's column without binding the query
    #: (``engine.duckdb._quantified_casts_to_check``).  Set with the two
    #: above; and for a reader with a policy on a table whose schema does not
    #: say that it lists what the files hold (``utils.hidden_names``).
    columns_held: Optional[frozenset] = None
    plain_columns: frozenset = frozenset()  # every leaf is a known non-temporal scalar
    #: Resolved scan path -> storage key for files with uncertain physical names.
    files_to_check_names: Dict[str, str] = field(default_factory=dict)
    #: Resolved scan path -> (storage key, recorded leaves) for possible decimal coercion.
    decimal_scan_metadata: Dict[str, Tuple[str, Optional[tuple]]] = field(default_factory=dict)
    #: Columns whose Parquet bounds may omit NaNs. None means unknown columns.
    unsafe_float_columns: Optional[Tuple[str, ...]] = ()
    #: Physical names to reserve when assigning aliases to legacy columns.
    legacy_physical_names: frozenset[str] = frozenset()
    #: Columns whose stored statistics record a zoned timestamp leaf.
    confirmed_zoned_columns: frozenset[str] = frozenset()


@dataclass
class RbacViewDef:
    """RBAC view definition for a single table alias.

    Produced by restrict_read_access(), consumed by executors to create
    a filtered view on top of the reflection table.

    - allowed_columns: columns the role can see, or ["*"] for unrestricted.
    - where_clause: SQL WHERE predicate from role filters, or "" if none.
    """
    allowed_columns: List[str] = field(default_factory=lambda: ["*"])
    where_clause: str = ""
    excluded_columns: List[str] = field(default_factory=list)


@dataclass
class TombstoneDef:
    """Tombstone (deletion-vector) definition for a single table alias.

    Produced by DataReader from the snapshot's ``tombstone`` pointer,
    consumed by executors to create a view that anti-joins the data on
    ``__rowid__`` against the deletion-vector parquet, hiding rows that
    have been logically deleted but not yet physically compacted.

    - tombstone_path: storage path of the deletion-vector parquet
      (columns ``__file__`` + ``__rowid__``).  ``None`` means no
      tombstone exists, so no anti-join is applied.  This may be a
      presigned/object-store URL that rotates per request, so it is
      *not* stable enough to use as a cache key.
    - cache_key: the bare, stable storage key of the same deletion-vector
      parquet (no presign).  Stable across pure appends (carry-forward
      returns the previous tombstone), so DuckDB engines use it to key the
      materialised deletion-vector table cache.  ``None`` disables caching
      for this alias (falls back to inline ``read_parquet``).
    - parts_key: the bare, stable storage keys of the vector's parts, one for
      each entry of ``tombstone_path`` and in the same order.  A part is
      immutable, and a delete adds one to the end of the list, so a cached
      table of a version whose parts are the first parts of this one is this
      vector short of the parts added since: the cache builds the new table
      from it and reads only those (``TombstoneCache.acquire``).  ``None``:
      every part is read.
    - with_id_only: hide the rows that have no row id as well (they were
      written before row ids existed).  For an OData feed, which keys each row
      on its id (``DataReader.stream``).
    """
    tombstone_path: Optional[object] = None   # str | list[str] (parts)
    cache_key: Optional[str] = None
    parts_key: Optional[tuple] = None
    with_id_only: bool = False


@dataclass
class Reflection:
    storage_type: str
    reflection_bytes: int
    total_reflections: int
    supers: List[SuperSnapshot]
    # Max last_updated_ms across all snapshots.  Used by the engine
    # auto-picker to distinguish fresh (still-churning) data from stable
    # data where caching pays off.  0 means unknown.
    freshness_ms: int = 0
    # alias -> RbacViewDef.  Empty dict means no RBAC filtering.
    rbac_views: Dict[str, RbacViewDef] = field(default_factory=dict)
    # alias -> TombstoneDef.  Empty dict means no tombstone filtering.
    tombstone_views: Dict[str, TombstoneDef] = field(default_factory=dict)


def has_row_filter_or_exclusions(reflection: Reflection) -> bool:
    views = getattr(reflection, "rbac_views", None) or {}
    return any(
        view.where_clause or getattr(view, "excluded_columns", None)
        for view in views.values()
    )

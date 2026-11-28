# supertable/engine/duckdb.py

from __future__ import annotations

import threading
import uuid as _uuid
from typing import Optional, List

import duckdb

from supertable.config.defaults import logger
from supertable.config.settings import settings
from supertable.query_plan_manager import QueryPlanManager
from supertable.utils.sql_parser import SQLParser
from supertable.data_classes import Reflection
from supertable.processing import ROWID_COL as ROWID_SYSTEM_COL, TIMESTAMP_COL as TIMESTAMP_SYSTEM_COL

from supertable.engine.engine_common import (
    hashed_table_name,
    configure_httpfs_and_s3,
    create_reflection_table_with_presign_retry,
    create_reflection_view_with_presign_retry,
    reflections_are_materialised,
    rewrite_query_with_hashed_tables,
    init_connection,
    apply_runtime_pragmas,
    create_rbac_view,
    rbac_view_select,
    create_tombstone_view,
    reflection_view_select,
    tombstone_select,
    vector_parts,
    widen_projection_for_row_filter,
    TombstoneCache,
    KeptViews,
    kept_view_table_id,
    lock_file_access,
    has_remote_path,
    FILE_ACCESS_LOCAL,
    FILE_ACCESS_OPEN,
)


# Shared per-thread engine state.
#
# `data_reader` builds a fresh Executor — and therefore a fresh DuckDBEngine —
# for every query, which is fine in itself: the engine object is cheap. What is
# NOT fine is holding the expensive, reusable state on that object. Cached on
# `self`, the connection was rebuilt on every single query (five queries, five
# connections, while the log said "persistent connection created" each time)
# at a measured 51.6ms/query — 18% of read wall — and the deletion-vector
# table cache was thrown away with it.
#
# So the state lives here instead, keyed per thread. Thread-local rather than
# process-global because a DuckDB connection is not safe to share across
# threads; this mirrors the write path's pooled probe connection. The stats
# artifact cache already works this way (a module-level cache in processing),
# which is why it never had this problem.
_SHARED = threading.local()


def _shared_state():
    """Per-thread holder for the connection and the deletion-vector cache."""
    st = getattr(_SHARED, "state", None)
    if st is None:
        # "file_access" is what lock_file_access did to "con": None until the
        # connection's first query has locked it.
        # "kept_views" are the views "con" keeps from one query to the next
        # (KeptViews); like the deletion-vector tables, they live on the
        # connection and are forgotten with it.
        st = {"con": None, "httpfs": False, "file_access": None,
              "tombstone_cache": None, "kept_views": None}
        _SHARED.state = st
    return st


def reset_shared_duckdb_state() -> None:
    """Drop this thread's connection and caches (tests / eviction hook)."""
    st = _shared_state()
    con = st.get("con")
    st["con"] = None
    st["httpfs"] = False
    st["file_access"] = None
    st["tombstone_cache"] = None
    st["kept_views"] = None
    if con is not None:
        try:
            con.close()
        except Exception:
            pass


class DuckDBEngine:
    """
    Per-query DuckDB executor backed by a single persistent connection.

    The connection is created once (lazily) and reused across all queries so
    that DuckDB's HTTP metadata cache, external file cache, and httpfs
    configuration survive between requests.  This eliminates the per-query
    overhead of re-fetching parquet footer metadata from remote storage.

    Query isolation is preserved: VIEWs are created with unique names, and a
    view that is a query's own is dropped when its handle closes.  A view
    over local files is kept on the connection instead and read through by
    the next query that would create it with the same SELECT
    (``engine_common.KeptViews``); it is found by that whole text only, so no
    query reads through a view of other files, columns or role than its own.
    Of TABLE state only the deletion-vector tables are retained between
    queries (``TombstoneCache``).

    Cache layers (innermost to outermost):
      1. DuckDB external file cache  -- disk-level data block cache (DuckDB >= 1.3)
      2. DuckDB HTTP metadata cache  -- connection-level parquet footer cache
      3. ParquetMetadataCache        -- module-level Python dict, version-aware

    Thread safety:
      A lock guards connection creation and httpfs initialisation only.
      DuckDB allows concurrent reads on the same connection so query execution
      runs outside the lock.
    """

    def __init__(self, storage: Optional[object] = None):
        self.storage = storage
        self._lock = threading.Lock()
        # Shared deletion-vector table cache: per-table eviction (idle TTL +
        # per-table version cap), bounded by config. Tables live on the
        # persistent connection and are forgotten when it resets.
        st = _shared_state()
        if st["tombstone_cache"] is None:
            st["tombstone_cache"] = TombstoneCache(
                settings.SUPERTABLE_DUCKDB_TOMBSTONE_CACHE_MAX_PER_TABLE,
                settings.SUPERTABLE_DUCKDB_TOMBSTONE_CACHE_TTL_SEC,
            )
        self._tombstone_cache = st["tombstone_cache"]
        # Views kept between queries, on the same connection as those tables.
        if st.get("kept_views") is None:
            st["kept_views"] = KeptViews(
                settings.SUPERTABLE_DUCKDB_VIEW_CACHE_MAX,
                settings.SUPERTABLE_DUCKDB_VIEW_CACHE_TTL_SEC,
                settings.SUPERTABLE_DUCKDB_VIEW_CACHE_MAX_CHARS,
            )
        self._kept_views = st["kept_views"]

    # ------------------------------------------------------------------
    # Connection lifecycle
    # ------------------------------------------------------------------

    def _get_connection(self, temp_dir: str) -> duckdb.DuckDBPyConnection:
        """Return the persistent connection, creating and configuring it once."""
        st = _shared_state()
        if st["con"] is not None:
            return st["con"]

        con = duckdb.connect()
        init_connection(con, temp_dir=temp_dir)
        # httpfs (and both cache settings) are configured lazily on the first
        # query via _ready_connection → configure_httpfs_and_s3.  They cannot be
        # applied here because the httpfs extension is not loaded yet.
        st["con"] = con
        st["httpfs"] = False
        st["file_access"] = None
        logger.info("[duckdb] persistent connection created")
        return con

    def _ready_connection(
            self,
            con: duckdb.DuckDBPyConnection,
            temp_dir: str,
            paths: List[str],
    ) -> duckdb.DuckDBPyConnection:
        """Configure httpfs, then lock file access: each once per connection.

        Returns the connection the query is to run on, which is *con* unless
        *con* was locked before it had httpfs and *paths* now hold a URL.  An
        extension cannot be loaded into a locked connection, so that one is
        replaced: streams still open on it keep the cursors they read through,
        and its views and deletion-vector tables go when the last one closes.

        The order is the lock's condition: what ``configure_httpfs_and_s3``
        loads has to be loaded before ``lock_file_access``, and the spill
        directory ``_get_connection`` set cannot be changed after it.
        """
        st = _shared_state()
        with self._lock:
            if st["file_access"] == FILE_ACCESS_LOCAL and has_remote_path(paths):
                logger.warning(
                    "[duckdb.lock] this connection was locked for local files "
                    "and the query reads URLs; replacing it"
                )
                self._reset_connection()
                con = self._get_connection(temp_dir=temp_dir)
            if not st["httpfs"]:
                configure_httpfs_and_s3(con, paths)
                st["httpfs"] = True
            if st["file_access"] is None:
                st["file_access"] = lock_file_access(con, paths)
        return con

    def _reset_connection(self) -> None:
        """Close and discard the connection on unrecoverable error."""
        st = _shared_state()
        if st["con"] is not None:
            try:
                st["con"].close()
            except Exception:
                pass
            st["con"] = None
            st["httpfs"] = False
            st["file_access"] = None
            # Tables died with the connection — just forget the registry.
            # The kept views went the same way, and first: one of them may
            # hold a table the other registry is about to forget.
            self._kept_views.clear_registry()
            self._tombstone_cache.clear_registry()
            logger.warning("[duckdb] connection reset")

    # ------------------------------------------------------------------
    # Core execution
    # ------------------------------------------------------------------

    def _reads_vector_from_a_store(self, tomb_def) -> bool:
        """True when this query has to read *tomb_def*'s parts from an object
        store itself: the parts are URLs, and the cache holds no table of
        this version of the vector (or is off).

        Such a read keeps a view per layer, the reflection first.  An object
        store that refuses the data files unsigned refuses the vector's parts
        too, and the parts are then signed before they are asked for
        (``read_vector_parts_with_presign_retry``): whether the data files
        were refused has to be known before the vector is read, and it is
        known once the reflection has been bound.  Folded into one view, the
        vector would have to be read before that view exists.
        """
        parts = vector_parts(tomb_def)
        if not parts or not has_remote_path(parts):
            return False
        return not self._tombstone_cache.holds(getattr(tomb_def, "cache_key", None))

    def _build_view_chain(
            self,
            con,
            reflection: Reflection,
            parser: SQLParser,
            alias_to_table_name: dict,
            alias_to_files: dict,
            alias_to_columns: dict,
            alias_to_column_types: dict,
            created_views: List[str],
            acquired_dv_keys: List[str],
            timer_capture,
            log_prefix: str = "",
            explain: bool = False,
            explain_options: str = "",
            expose_rowid: bool = False,
            alias_to_filter_only: Optional[dict] = None,
            created_tables: Optional[List[str]] = None,
            kept_views: Optional[List[str]] = None,
            alias_to_version: Optional[dict] = None,
    ):
        """Build reflection -> tombstone -> RBAC views and rewrite the query.

        Extracted so ``execute`` and ``stream`` share one definition of what a
        query actually reads. A streamed read must see exactly the chain a
        buffered read sees — the same deletion-vector anti-join, the same RBAC
        column and row filtering — otherwise streaming would quietly become a
        way to bypass both.

        The reflection and the tombstone layer of a table are ONE view where
        they can be: the reflection is a subquery of the view that strips the
        system columns and anti-joins the deletion vector.  DuckDB resolves a
        view's files when the view is created and again whenever something is
        bound over it, and opens every file each time, so a reflection that
        was a view of its own cost every read one more pass over all its files
        (0.19 ms a file).  The layers are the same SELECTs either way
        (``reflection_view_select``, ``tombstone_select``); the RBAC view on
        top is made as it always was.  Two cases keep a view per layer:

          * ``SUPERTABLE_DUCKDB_MATERIALIZE=table``, where the reflection is
            a table;
          * a deletion vector whose parts this query has to read from an
            object store (see ``_reads_vector_from_a_store``).

        ``created_views`` and ``acquired_dv_keys`` are appended in place so the
        CALLER owns teardown: a buffered query tears down when it returns, a
        stream only when its reader is closed.

        ``alias_to_filter_only`` names, per alias, the columns that are in the
        reflection ONLY so the RBAC/share row filter can bind. The RBAC view
        drops them again, so a widened projection never reaches the caller.

        ``created_tables`` takes the reflections that were materialised as
        TABLES (``SUPERTABLE_DUCKDB_MATERIALIZE=table``): a table is not
        dropped by ``DROP VIEW``, so the caller's teardown has to know which
        is which.

        ``kept_views`` takes the views this query reads through that are kept
        on the connection for the next query (``KeptViews``): the one view of
        a table's files and vector, and a role's view over it, when the files
        and the vector's parts are local.  Such a view is created only when
        the connection holds none made with the same SELECT, and the caller
        RELEASES it at teardown instead of dropping it.  Without the list
        (``None``) nothing is kept and every view is in ``created_views``, as
        it was.  ``alias_to_version`` says which snapshot version each alias
        reads; a kept view of an older version of the same table is dropped
        when one of a newer version is kept.

        Returns ``(executing_query, tried_presign)``.
        """
        # Per-query suffix so concurrent requests on the same table do not
        # collide on a shared view name (CREATE OR REPLACE would silently
        # corrupt a sibling query's view mid-execution).
        query_suffix = _uuid.uuid4().hex[:8]
        query_alias_to_name = dict(alias_to_table_name)

        # A materialised reflection is this query's own copy of the rows: it
        # is named for the query and dropped with it.  Under the reflection's
        # shared name the table outlived the query (teardown dropped views
        # only), so the second read of a table on a connection failed with
        # "Table ... already exists", and a table shared by name could be
        # dropped by one query while another still read through it.
        materialised = reflections_are_materialised()
        materialised_names: set = set()
        tombstone_views = getattr(reflection, "tombstone_views", None) or {}

        # alias -> the view that already holds its tombstone layer, and what
        # each such view was made of (a table named twice in a query, with
        # the same columns, has one view: the second would be the same
        # statement, and one more pass over every file).
        folded: dict = {}
        folded_from: dict = {}

        keeper = self._kept_views if kept_views is not None else None
        if keeper is not None and not keeper.enabled:
            keeper = None
        versions = alias_to_version or {}

        def free_name(wanted: str, named) -> str:
            """*wanted*, or the same name with another suffix when a view the
            connection keeps is called that.  A view is never created under
            the name of a kept one: ``CREATE OR REPLACE`` would put another
            SELECT where a later query, or one reading now, expects the
            first.  (The suffix is random; two views of one table meet on it
            once in four billion, and a table named twice in a query whose
            two readings differ meets its own first view.)"""
            name = wanted
            while keeper is not None and keeper.has_name(name):
                name = named(_uuid.uuid4().hex[:8])
            return name

        tried_presign = False
        for alias, table_name in alias_to_table_name.items():
            files = alias_to_files[alias]
            cols = alias_to_columns[alias]
            tomb_def = tombstone_views.get(alias)

            if not materialised and not self._reads_vector_from_a_store(tomb_def):
                # One view for the files and the vector, named for this query
                # like the tombstone view it stands in for.
                view = f"{table_name}_{query_suffix}"
                cache_key = getattr(tomb_def, "cache_key", None) if tomb_def else None
                tomb_path = getattr(tomb_def, "tombstone_path", None) if tomb_def else None
                made_of = (files, cols, cache_key, tomb_path)
                if view in folded_from and folded_from[view][0] == made_of:
                    folded[alias] = folded_from[view][1]
                    continue
                # A table the cache already holds, or parts on the local disk:
                # nothing here asks an object store for the vector.
                dv_table = self._tombstone_cache.acquire(
                    con, cache_key, tomb_path,
                    storage=self.storage, presigned=tried_presign,
                )
                if dv_table:
                    acquired_dv_keys.append(cache_key)
                parts = [] if dv_table else vector_parts(tomb_def)

                def over(select, _name=table_name, _dv=dv_table, _parts=parts):
                    return tombstone_select(
                        f"({select}) AS {_name}", _name,
                        dv_table=_dv, parts=_parts, expose_rowid=expose_rowid,
                    )

                # A view over local files that the connection already holds,
                # made with this very SELECT, is read through as it is: the
                # SELECT names every file in order, the columns, the vector
                # and what is stripped, so the view found is the one that
                # would be created.  Files or parts that are URLs are never
                # kept: a signed URL differs with every read.
                # Nor is a view that reads a vector table its cache keeps
                # only for the length of a query (an idle time of nothing):
                # the view would hold the table for its own lifetime.
                body = None
                if (keeper is not None and files
                        and not has_remote_path(files)
                        and not has_remote_path(parts)
                        and not (dv_table and getattr(
                            self._tombstone_cache, "ttl_seconds", 0) <= 0)):
                    body = over(reflection_view_select(
                        view, files, cols, alias_to_column_types.get(alias)))
                    held = keeper.acquire(con, body)
                    if held:
                        kept_views.append(held)
                        folded[alias] = held
                        folded_from[view] = (made_of, held)
                        continue

                name = free_name(view, lambda suffix: f"{table_name}_{suffix}")
                used_presign = create_reflection_view_with_presign_retry(
                    con, self.storage, name, files, cols, log_prefix,
                    column_types=alias_to_column_types.get(alias), over=over,
                )
                if (body is not None and not used_presign and keeper.keep(
                        con, name, body,
                        table_id=kept_view_table_id(files),
                        version=versions.get(alias),
                        tombstones=self._tombstone_cache,
                        dv_key=cache_key if dv_table else None,
                        dv_path=tomb_path)):
                    kept_views.append(name)
                else:
                    created_views.append(name)
                folded[alias] = name
                folded_from[view] = (made_of, name)
                if used_presign:
                    tried_presign = True
                continue

            # Use VIEW (lazy, default). Set SUPERTABLE_DUCKDB_MATERIALIZE=table to revert.
            if materialised:
                table_name = f"{table_name}_{query_suffix}"
                query_alias_to_name[alias] = table_name
                if table_name in materialised_names:
                    # The same table under a second alias (a self-join) with
                    # the same columns: one copy serves both.
                    continue
                materialised_names.add(table_name)
                if created_tables is not None:
                    # Recorded before the CREATE, so a statement that fails
                    # half-way still has its name on the teardown list.
                    created_tables.append(table_name)
            used_presign = create_reflection_view_with_presign_retry(
                con, self.storage, table_name, files, cols, log_prefix,
                column_types=alias_to_column_types.get(alias),
            )
            if not materialised:
                created_views.append(table_name)
            if used_presign:
                tried_presign = True

        timer_capture("CREATING_REFLECTION")

        # Tombstone / system-column layer — there for EVERY alias so the
        # system columns (__rowid__, __timestamp__) are always stripped and
        # the deletion-vector (when present) is anti-joined out.  Sits on
        # the reflection directly, before RBAC: inside the alias's one view
        # where the loop above made one, a view of its own otherwise.
        for alias in list(query_alias_to_name.keys()):
            if alias in folded:
                # Its one view already does both.
                query_alias_to_name[alias] = folded[alias]
                continue
            source = query_alias_to_name[alias]
            tomb_def = tombstone_views.get(alias)
            view = f"tomb_{source}_{query_suffix}"
            # Reuse a materialised deletion-vector table when the cache is
            # enabled and the alias has a stable key; otherwise the call
            # falls back to the inline read_parquet path (dv_table=None).
            cache_key = getattr(tomb_def, "cache_key", None) if tomb_def else None
            tomb_path = getattr(tomb_def, "tombstone_path", None) if tomb_def else None
            # The vector's parts are resolved as the data files are, so a
            # store that refused the data files unsigned refuses these too:
            # both reads of them fall back to presigned URLs, and go there
            # at once when the data files of this query already had to.
            dv_table = self._tombstone_cache.acquire(
                con, cache_key, tomb_path,
                storage=self.storage, presigned=tried_presign,
            )
            if dv_table:
                acquired_dv_keys.append(cache_key)
            if create_tombstone_view(con, source, view, tomb_def, dv_table=dv_table,
                                     expose_rowid=expose_rowid,
                                     storage=self.storage, presigned=tried_presign,
                                     log_prefix=log_prefix):
                tried_presign = True
            created_views.append(view)
            query_alias_to_name[alias] = view

        # RBAC views (column + row filtering) on top of stripped data.
        rbac_views = getattr(reflection, "rbac_views", None) or {}
        filter_only = alias_to_filter_only or {}
        if rbac_views:
            for alias in list(query_alias_to_name.keys()):
                view_def = rbac_views.get(alias)
                if view_def:
                    source = query_alias_to_name[alias]
                    view = f"rbac_{source}_{query_suffix}"
                    # Over a kept view the role's view is kept too, found by
                    # its SELECT like the one underneath: the SELECT names
                    # that view, the role's columns and its row filter.
                    body = None
                    if keeper is not None and keeper.holds(source):
                        body = rbac_view_select(
                            source, view_def,
                            projected_columns=alias_to_columns.get(alias),
                            filter_only_columns=filter_only.get(alias),
                        )
                        held = keeper.acquire(con, body)
                        if held:
                            kept_views.append(held)
                            query_alias_to_name[alias] = held
                            continue
                    view = free_name(view, lambda suffix: f"rbac_{source}_{suffix}")
                    create_rbac_view(
                        con, source, view, view_def,
                        projected_columns=alias_to_columns.get(alias),
                        filter_only_columns=filter_only.get(alias),
                    )
                    if body is not None and keeper.keep(
                            con, view, body, source=source):
                        kept_views.append(view)
                    else:
                        created_views.append(view)
                    query_alias_to_name[alias] = view

        executing_query = rewrite_query_with_hashed_tables(
            parser.original_query, query_alias_to_name,
        )
        # EXPLAIN [ANALYZE] wrapper: ask DuckDB for the plan of the rewritten
        # query (over the reflection/tombstone/RBAC view chain) instead of
        # the rows. The prefix is applied to the final SQL so the plan
        # reflects exactly what a real read would execute.
        if explain:
            _opts = (explain_options or "").strip()
            executing_query = (
                f"EXPLAIN {(_opts + ' ') if _opts else ''}{executing_query}"
            )
        parser.executing_query = executing_query

        return executing_query, tried_presign



    # ------------------------------------------------------------------
    # Execution
    # ------------------------------------------------------------------
    #
    # There is no buffered execute() here any more. It called fetchdf(),
    # which built the whole result in memory before the caller saw a row —
    # the reason unbounded queries needed a LIMIT — and it was a SECOND
    # implementation of the view chain that could drift from the streamed
    # one. Buffering is now a consumer: Executor.execute drains stream()
    # through arrow_result.materialize.
    #
    # Removing it also removed fetchdf's float64 coercion of DuckDB's
    # decimal128 sums, which silently corrupted integer totals above 2**53.

    # ------------------------------------------------------------------
    # Streaming execution
    # ------------------------------------------------------------------

    def stream(
            self,
            reflection: Reflection,
            parser: SQLParser,
            query_manager: QueryPlanManager,
            timer_capture,
            log_prefix: str = "",
            engine_config=None,
            batch_rows: int = 0,
            explain: bool = False,
            explain_options: str = "",
            expose_rowid: bool = False,
    ) -> "StreamHandle":
        """Execute and return an Arrow reader instead of a materialised frame.

        ``execute`` calls ``fetchdf()``, which builds the WHOLE result in memory
        before the caller sees a row — the reason unbounded queries needed a
        LIMIT. This returns a ``pyarrow.RecordBatchReader`` that DuckDB fills
        incrementally: measured on a 5M-row query, the first batch arrived in
        13.7ms out of 541ms total.

        The query runs on a dedicated CURSOR, not on the shared connection.
        A cursor sees views created on its parent, so the view chain is built
        once on the shared connection and read from the cursor; meanwhile the
        shared connection stays free for other queries, and ``interrupt()`` on
        the cursor cancels THIS stream without touching anything else. Both are
        verified in test_streaming_engine.

        The caller must close the returned handle. Views and deletion-vector
        references stay alive until it does — they are what the reader is
        reading through.
        """
        with self._lock:
            try:
                con = self._get_connection(temp_dir=query_manager.temp_dir)
            except Exception:
                self._reset_connection()
                con = self._get_connection(temp_dir=query_manager.temp_dir)

        timer_capture("CONNECTING")

        snapshots_by_key = {
            (sup.super_name, sup.simple_name): sup for sup in reflection.supers
        }
        rbac_views = getattr(reflection, "rbac_views", None) or {}
        alias_to_table_name, alias_to_files, alias_to_columns = {}, {}, {}
        alias_to_column_types: dict = {}
        alias_to_filter_only: dict = {}
        alias_to_version: dict = {}
        for td in parser.get_table_tuples():
            sup = snapshots_by_key.get((td.super_name, td.simple_name))
            if not sup:
                continue
            cols = list(td.columns or [])
            if cols:
                # Conditional references — a GROUP BY identifier shadowed by a
                # projected alias — are columns only if this table declares
                # one. DuckDB binds the real column over the alias
                # (`SELECT a AS b ... GROUP BY b` groups by the physical b), so
                # a name that does exist must be read or the bind fails; a name
                # that does not is the alias and must not be demanded. The
                # snapshot schema is the first place that can tell them apart,
                # which is why the parser deferred the decision to here.
                known = {str(c).lower() for c in (sup.columns or [])}
                have = {x.lower() for x in cols}
                _rbac = rbac_views.get(td.alias)
                _allowed = [str(c) for c in (getattr(_rbac, "allowed_columns", None) or ["*"])]
                _allowed_lower = None if "*" in _allowed else {c.lower() for c in _allowed}
                for candidate in (td.optional_columns or []):
                    low = candidate.lower()
                    if low not in have and low in known:
                        # The name IS a column of this table, so DuckDB would
                        # group by it. If the role may not read it, that is a
                        # permission failure and has to say so — dropping it
                        # instead would surface as a confusing binder error,
                        # which is precisely the STREAD-013 defect.
                        if _allowed_lower is not None and low not in _allowed_lower:
                            raise PermissionError(
                                f"You don't have permission to columns: "
                                f"{{'{candidate}'}} in table '{td.simple_name}'"
                            )
                        cols.append(candidate)
                        have.add(low)

                lower = {x.lower() for x in cols}
                for c in (ROWID_SYSTEM_COL, TIMESTAMP_SYSTEM_COL):
                    if c not in lower:
                        cols.append(c)
                # The RBAC/share row filter is applied ABOVE this projection,
                # on a relation that only has what we read here — so a filter
                # on a column the query never named could not bind and every
                # projected query under a row-filtered role failed. Read it
                # too, then let create_rbac_view drop it again.
                cols, extra = widen_projection_for_row_filter(
                    cols, rbac_views.get(td.alias), sup.columns, td.alias,
                )
                if extra:
                    alias_to_filter_only[td.alias] = extra
                    logger.debug(
                        f"{log_prefix}[rbac] projection widened for "
                        f"'{td.alias}' with row-filter column(s) {extra}"
                    )
            alias_to_table_name[td.alias] = hashed_table_name(
                sup.super_name, sup.simple_name, sup.simple_version, cols,
            )
            # A top-N read is handed the files in the order of the column it
            # takes its rows by, when the estimator worked one out; every
            # other read, and every other engine, takes them as listed.
            alias_to_files[td.alias] = list(
                getattr(sup, "files_in_read_order", None) or sup.files)
            alias_to_columns[td.alias] = cols
            # Only consulted when the file list is empty: an existing
            # table with no resources has no footer to take a schema from.
            alias_to_column_types[td.alias] = dict(sup.column_types or {})
            alias_to_version[td.alias] = sup.simple_version

        # Every path this query hands DuckDB: the data files, and the parts of
        # each deletion vector, which are resolved as the data files are.
        paths = [f for files in alias_to_files.values() for f in files]
        for tomb_def in (getattr(reflection, "tombstone_views", None) or {}).values():
            tomb_path = getattr(tomb_def, "tombstone_path", None)
            paths.extend([tomb_path] if isinstance(tomb_path, str)
                         else [x for x in (tomb_path or []) if x])
        con = self._ready_connection(con, query_manager.temp_dir, paths)
        st_file_access = _shared_state()["file_access"]

        created_views: List[str] = []
        created_tables: List[str] = []
        acquired_dv_keys: List[str] = []
        # Views this query reads through that stay on the connection for the
        # next one: released at teardown, not dropped (KeptViews).
        kept_views: List[str] = []
        cursor = None
        try:
            executing_query, _ = self._build_view_chain(
                con, reflection, parser, alias_to_table_name, alias_to_files,
                alias_to_columns, alias_to_column_types, created_views, acquired_dv_keys,
                timer_capture, log_prefix, explain, explain_options,
                expose_rowid, alias_to_filter_only,
                created_tables=created_tables,
                kept_views=kept_views, alias_to_version=alias_to_version,
            )
            apply_runtime_pragmas(con, engine_config)

            cursor = con.cursor()
            rows = int(batch_rows or settings.SUPERTABLE_STREAM_BATCH_ROWS)
            logger.debug(f"{log_prefix}[duckdb.stream] {executing_query}")
            result = cursor.execute(executing_query)
            reader = (result.to_arrow_reader(rows)
                      if hasattr(result, "to_arrow_reader")
                      else result.fetch_record_batch(rows))
            return StreamHandle(
                reader=reader, cursor=cursor, connection=con,
                views=created_views, dv_keys=acquired_dv_keys,
                cache=self._tombstone_cache, tables=created_tables,
                kept_views=kept_views, keeper=self._kept_views,
            )
        except Exception as e:
            if (type(e).__name__ == "PermissionException"
                    and st_file_access not in (None, FILE_ACCESS_OPEN)):
                # DuckDB names the file and says "disabled by configuration";
                # which configuration is for the operator's log.
                logger.warning(
                    f"{log_prefix}[duckdb.lock] DuckDB refused a file this "
                    f"connection is locked away from "
                    f"(SUPERTABLE_DUCKDB_FILE_ACCESS_LOCK; a LOCAL lake outside "
                    f"SUPERTABLE_HOME is named in "
                    f"SUPERTABLE_DUCKDB_FILE_ACCESS_DIRECTORIES): {e}"
                )
            # Nothing will close the handle if we never return one.  The
            # kept views this query took are given up with it: whatever
            # failed, the next read makes its views anew.
            StreamHandle(
                reader=None, cursor=cursor, connection=con,
                views=created_views, dv_keys=acquired_dv_keys,
                cache=self._tombstone_cache, tables=created_tables,
                kept_views=kept_views, keeper=self._kept_views,
                kept_broken=True,
            ).close()
            raise
        except BaseException:
            # An interrupt (Ctrl-C in a notebook) is no ``Exception``.  What
            # this query took of the connection's kept views has to be handed
            # back all the same: a view left held is never dropped, and
            # neither is the vector table it holds.
            StreamHandle(
                reader=None, cursor=cursor, connection=con,
                views=created_views, dv_keys=acquired_dv_keys,
                cache=self._tombstone_cache, tables=created_tables,
                kept_views=kept_views, keeper=self._kept_views,
                kept_broken=True,
            ).close()
            raise


class StreamHandle:
    """An open Arrow stream plus everything that must outlive it.

    A streamed result is not self-contained: it reads through per-query views
    and a materialised deletion-vector table. Dropping those while the reader is
    still open would fail the query mid-flight, so teardown is deferred to
    ``close`` instead of happening when the producing call returns.

    ``cancel`` is safe from another thread — that is the whole point. It
    interrupts the cursor, which raises inside whichever ``read_next_batch``
    is in flight.
    """

    def __init__(self, reader, cursor, connection, views, dv_keys, cache,
                 tables=None, kept_views=None, keeper=None, kept_broken=False):
        self.reader = reader
        self._cursor = cursor
        self._con = connection
        self._views = views
        #: Views read through that the connection keeps for the next query
        #: (``KeptViews``): released on close, where ``_views`` are dropped.
        #: ``_kept_broken`` gives them up instead: the query failed.
        self._kept_views = list(kept_views or []) if keeper is not None else []
        self._keeper = keeper
        self._kept_broken = bool(kept_broken)
        #: Reflections materialised as tables for this query alone
        #: (SUPERTABLE_DUCKDB_MATERIALIZE=table); dropped after the views.
        self._tables = list(tables or [])
        self._dv_keys = dv_keys
        self._cache = cache
        self._closed = False
        #: Memoized ``(schema, cast_needed)``, settled once: what the consumer
        #: was told must not change between batches. See ``_prepare``.
        self._schema_cache = None
        #: The batch ``_prepare`` peeked to settle the schema, held so the
        #: first consumer receives it rather than it being consumed twice.
        self._pending = None
        # Guards cancel/close against each other. Without it a watcher thread
        # can call interrupt() on a cursor the main thread has already closed,
        # which is a use-after-free in DuckDB's C++ layer and aborts the
        # process with "terminate called without an active exception".
        self._teardown_lock = threading.Lock()
        #: Rows handed to the consumer so far. A streamed query has no row
        #: count until it ends, so monitoring is written on close, not on
        #: execute — see DataReader.stream.
        self.rows_streamed = 0
        #: Called once with (rows, columns) when the stream is closed.
        self.on_close = None

    @property
    def schema(self):
        """The schema the consumer sees — normalized, like a buffered read.

        DuckDB types an integer ``SUM`` as ``decimal128(38, 0)``. The buffered
        path casts that to int64 (see ``arrow_result``), so the same query
        returned a Python ``int`` through ``execute`` and a ``Decimal`` through
        ``stream`` — one value described by two types, decided only by how the
        caller asked for it. The rule is shared rather than re-implemented, so
        the two paths cannot drift apart again.
        """
        if self.reader is None:
            return None
        return self._prepare()[0]

    def _prepare(self):
        """Settle the declared schema, from the first batch. ``(schema, cast)``.

        The decision is made against real data rather than the type alone,
        because int64 cannot hold every ``decimal128(38, 0)``: an integer sum
        past 2**63 does not fit. The buffered path can discover that late and
        widen the whole table to float64, but a stream has already told its
        consumer what to expect, so it has to know *before* it answers.

        Peeking one batch is what makes that possible. If it casts, int64 is
        advertised and every batch is cast to it; if it does not, the raw
        decimal is advertised and nothing is touched — which is exactly the
        behaviour that existed before, so an oversized sum still reaches
        ``normalize_arrow_types`` and still widens to float there.

        The peeked batch is held and handed to the first consumer, so nothing
        is consumed twice and the read stays as lazy as one batch.
        """
        if self._schema_cache is not None:
            return self._schema_cache

        from supertable.engine.arrow_result import normalize_arrow_schema

        raw = self.reader.schema
        normalized, changed = normalize_arrow_schema(raw, for_pandas=False)
        if not changed:
            self._schema_cache = (raw, False)
            return self._schema_cache

        try:
            self._pending = next(iter(self.reader))
        except StopIteration:
            # No rows: nothing can contradict the normalized schema, and an
            # empty result still needs its columns to have the right types.
            self._schema_cache = (normalized, True)
            return self._schema_cache

        conformed = self._conform(self._pending, normalized)
        if conformed is None:
            # A value outside int64. Advertise what DuckDB gave us and leave
            # the data alone, rather than promise a type it does not fit.
            logger.debug(
                "[duckdb.stream] scale-zero decimal exceeds int64; "
                "streaming the raw decimal type"
            )
            self._schema_cache = (raw, False)
        else:
            self._pending = conformed
            self._schema_cache = (normalized, True)
        return self._schema_cache

    def batches(self):
        """Yield record batches until exhausted, then release resources.

        Every batch matches :attr:`schema`, because a consumer that builds a
        frame from ``(batches, schema)`` — which is what ``materialize`` does —
        fails outright if a batch disagrees with it.
        """
        if self.reader is None:
            return
        try:
            target, cast_needed = self._prepare()
            if self._pending is not None:
                batch, self._pending = self._pending, None
                self.rows_streamed += batch.num_rows
                yield batch
            for batch in self.reader:
                self.rows_streamed += batch.num_rows
                if not cast_needed:
                    yield batch
                    continue
                conformed = self._conform(batch, target)
                if conformed is None:
                    # The first batch fit int64 and a later one does not, so the
                    # consumer already holds a schema this value contradicts.
                    # Nothing can be salvaged silently at that point.
                    raise ValueError(
                        "a streamed value does not fit the column type this "
                        "result already declared (an integer SUM beyond 2**63 "
                        "is the usual cause). Select CAST(SUM(col) AS DOUBLE), "
                        "or SUM over a DECIMAL column, to choose a type that "
                        "holds it."
                    )
                yield conformed
        except Exception:
            # The read failed under way (a file gone, an interrupt): the kept
            # views it went through are given up, as for a query that failed
            # before its first batch.
            self._kept_broken = True
            raise
        finally:
            self.close()

    @staticmethod
    def _conform(batch, target):
        """Cast *batch* to *target*, or ``None`` when a value does not fit."""
        import pyarrow as pa

        try:
            return pa.RecordBatch.from_arrays(
                [column.cast(field.type)
                 for column, field in zip(batch.columns, target)],
                schema=target,
            )
        except (pa.ArrowInvalid, pa.ArrowNotImplementedError):
            return None

    def cancel(self) -> None:
        """Interrupt the in-flight read. Safe to call from another thread.

        A no-op once closed: interrupting a cursor that has been torn down
        reaches freed C++ state rather than a live query.
        """
        with self._teardown_lock:
            if self._closed or self._cursor is None:
                return
            try:
                self._cursor.interrupt()
            except Exception:
                pass

    def close(self) -> None:
        with self._teardown_lock:
            if self._closed:
                return
            # Set INSIDE the lock so a concurrent cancel() either interrupts a
            # live cursor or sees closed — never interrupts one being freed.
            self._closed = True
        for obj in (self.reader, self._cursor):
            try:
                if obj is not None and hasattr(obj, "close"):
                    obj.close()
            except Exception:
                pass
        # Views last: the reader was reading through them.
        for view in reversed(self._views):
            try:
                self._con.execute(f"DROP VIEW IF EXISTS {view};")
            except Exception:
                pass
        # Then the tables those views stood on.  DROP VIEW does not drop a
        # table; left behind, each one kept its rows in the connection for
        # as long as the process ran.
        for table in reversed(self._tables):
            try:
                self._con.execute(f"DROP TABLE IF EXISTS {table};")
            except Exception:
                pass
        # The kept views are handed back, a role's view before the one it is
        # made over; the connection keeps them or drops them (KeptViews).
        for view in reversed(self._kept_views):
            try:
                self._keeper.release(self._con, view, broken=self._kept_broken)
            except Exception:
                pass
        for key in self._dv_keys:
            try:
                self._cache.release(self._con, key)
            except Exception:
                pass
        if self.on_close is not None:
            try:
                ncols = len(self.reader.schema) if self.reader is not None else 0
                self.on_close(self.rows_streamed, ncols)
            except Exception:
                # Monitoring must never break a query that already succeeded.
                pass

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()
        return False

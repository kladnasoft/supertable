# route: supertable.data_reader

from __future__ import annotations

import math
import re
from enum import Enum
from typing import Optional, Tuple, Any, List, Dict

import polars as pl
from sqlglot import exp

from supertable.config.defaults import logger
from supertable.errors import SuperTableNotFoundError, TableNotFoundError
from supertable.storage.storage_factory import get_storage
from supertable.storage.storage_interface import StorageInterface
from supertable.utils.timer import Timer
from supertable.query_plan_manager import QueryPlanManager
from supertable.utils.sql_parser import SQLParser
from supertable.utils.sql_compat import normalize_read_sql, parse_read_one
from supertable.plan_extender import extend_execution_plan
from supertable.engine.plan_stats import PlanStats
from supertable.rbac.access_control import restrict_read_access  # noqa: F401

from supertable.engine.data_estimator import DataEstimator
from supertable.engine.executor import Executor
from supertable.engine.engine_enum import Engine as engine
from supertable.data_classes import TombstoneDef, RbacViewDef
from supertable.redis_catalog import RedisCatalog
from supertable.system_query import classify_query, CommandKind, admit_row_predicate

# The catalog as the library defines it.  The check that a query's tables exist
# is made on one read of the catalog only where the catalog is this class
# itself: with anything else under its name (a test double, a subclass) every
# call is made as it always was.
_CATALOG_AS_DEFINED = RedisCatalog


class Status(Enum):
    OK = "ok"
    ERROR = "error"


from collections import defaultdict
from typing import List, Tuple



class ReadAccessUnavailable(RuntimeError):
    """A control the read depends on could not be established.

    Raised instead of returning rows when the deletion vector or a share row
    filter cannot be resolved. Both are enforced by views the reader builds, so
    failing to build one does not degrade the result — it removes the control
    entirely, and the rows it would have hidden are exactly the rows nobody is
    supposed to see.

    A subclass per control so a caller can tell "stale deletes may be visible"
    from "another tenant's rows may be visible"; the second is the more urgent
    page.
    """


class DeletionVectorUnavailable(ReadAccessUnavailable):
    """The deletion vector could not be read; deleted rows would reappear."""


class ShareFilterUnavailable(ReadAccessUnavailable):
    """A share row filter could not be read; the full table would be served."""


def _a_key_can_be_built(organization: str, super_name: str, simple_name: Optional[str] = None) -> bool:
    """Whether the catalog can have a lake of this name (and, with
    *simple_name*, a table of that name in it): whether its key can be
    built.  An organization no key can be built from is not a matter of the
    query's names, and raises as it always did."""
    from supertable import redis_keys as RK

    RK.meta_root(organization, "a")
    try:
        if simple_name is None:
            RK.meta_root(organization, super_name)
        else:
            RK.meta_leaf(organization, super_name, simple_name)
    except ValueError:
        return False
    return True


def _narrow_to_the_shares_columns(rbac_views: dict, alias: str, share_columns) -> None:
    """Narrow what may be read of *alias* to *share_columns*, a linked
    share's ``_allowed_columns``, in *rbac_views* (alias -> ``RbacViewDef``).

    The list is read as a role's is (``normalize_allowed_columns``): ``["*"]``
    is every column, a list of names those columns, an empty list none.
    Beside a role's own list the columns both allow are left.  Raises
    ``ValueError`` for a list in a shape that is not known, and
    ``PermissionError`` when no column is left: the caller fails the read.
    """
    from supertable.rbac.row_column_security import normalize_allowed_columns
    from supertable.utils.helper import fold_column_name

    allowed = normalize_allowed_columns(share_columns)
    if allowed == ["*"]:
        return
    existing = rbac_views.get(alias)
    if existing is not None and list(existing.allowed_columns) != ["*"]:
        shared = {fold_column_name(str(name)) for name in allowed}
        allowed = [name for name in existing.allowed_columns if fold_column_name(str(name)) in shared]
    if not allowed:
        raise PermissionError("no column may be read under the share's column list")
    if existing is not None:
        existing.allowed_columns = allowed
    else:
        rbac_views[alias] = RbacViewDef(allowed_columns=allowed, where_clause="")


class DataReader:
    """
    Facade — preserves the original interface; now delegates:
      - Estimation to DataEstimator
      - Execution to Executor (DuckDB/Spark)
    """

    def __init__(
        self,
        super_name: str,
        organization: str,
        query: str,
        source: str = "sdk",
    ):
        self.super_name = super_name
        self.organization = organization
        self.query = query
        # Query origin surfaced in the reads monitoring tab. "sdk" is the
        # default for direct SDK callers; the API/OData/MCP entry points
        # pass "api"/"odata"/"mcp" so each query records where it came from.
        self.source = source

        self.storage: StorageInterface = get_storage()

        self.timer: Optional[Timer] = None
        self.plan_stats: Optional[PlanStats] = None
        self.query_plan_manager: Optional[QueryPlanManager] = None

        self._log_ctx = ""
        # Set by stream(); when present, execute() hands back an open Arrow
        # reader through it instead of a materialised frame.
        self._stream_out: Optional[Dict[str, Any]] = None

    def _lp(self, msg: str) -> str:
        return f"{self._log_ctx}{msg}"

    def _assert_targets_exist(self, physical_tables) -> None:
        """Fail fast if any referenced (super, simple) is missing in Redis.

        The read path must never create catalog entries as a side effect
        of resolving a query. ``SuperTable`` / ``SimpleTable``
        constructors used to do exactly that for callers that didn't pass
        ``create_if_missing=False`` — this guard is the SDK-level
        invariant that says "reads cannot mint tables".

        Raises:
            SuperTableNotFoundError: when the supertable's
                ``meta:root`` pointer is missing.
            TableNotFoundError: when the simple table's
                ``meta:leaf:doc:{simple}`` pointer is missing.
        """
        if not physical_tables:
            return
        # One catalog handle for the whole loop — cheaper than letting
        # each .exists() call open a fresh connection.
        catalog = RedisCatalog()

        # One round trip for each lake the query names, where the loop below
        # makes three for each table: see _targets_in_one_read.  What that
        # read found decides here exactly what the loop decides, in the order
        # the tables are named.
        read = self._targets_in_one_read(catalog, physical_tables)
        if read is not None:
            targets, by_lake = read
            for super_name, simple_name in targets:
                root_exists, leaf_exists = by_lake[super_name]
                if not root_exists:
                    raise SuperTableNotFoundError(self.organization, super_name)
                if not leaf_exists[simple_name]:
                    raise TableNotFoundError(
                        self.organization, super_name, simple_name
                    )
            return

        # Dedup by (super, simple) — SQL may mention the same table
        # multiple times via different aliases.
        seen = set()
        for td in physical_tables:
            super_name = td.super_name
            simple_name = td.simple_name
            if not super_name or not simple_name:
                continue
            key = (super_name, simple_name)
            if key in seen:
                continue
            seen.add(key)
            # A name no catalog key can be built from (``FROM T``: a table's
            # name is in lower case) is the name of no lake and of no table.
            # The key's own error used to come out of ``execute`` raised
            # ("Invalid Redis key segment for 'simple': 'T'"), where every
            # other unknown name is an error status.  Asked of the names the
            # query gives, and of nothing else: whatever else the catalog
            # raises for (a replica of a lake that cannot be named) is
            # raised as it was.
            if not _a_key_can_be_built(self.organization, super_name):
                raise SuperTableNotFoundError(self.organization, super_name)
            if not catalog.root_exists(self.organization, super_name):
                raise SuperTableNotFoundError(self.organization, super_name)
            if not _a_key_can_be_built(self.organization, super_name, simple_name):
                raise TableNotFoundError(
                    self.organization, super_name, simple_name
                )
            if not catalog.leaf_exists(self.organization, super_name, simple_name):
                raise TableNotFoundError(
                    self.organization, super_name, simple_name
                )

    def _targets_in_one_read(self, catalog, physical_tables):
        """Whether a query's lakes and tables are there, each lake asked once.

        ``RedisCatalog.root_and_leaves_exist`` asks, in one transaction, what
        ``root_exists`` and ``leaf_exists`` ask one after the other for every
        table.

        Returns ``(targets, by_lake)``: the distinct ``(super, simple)`` pairs
        in the order the query names them, and that read's answer for each
        lake.  Returns ``None`` when the one read is not to be had, and the
        caller then asks the separate calls from the first, as it always did:
        the catalog is not the library's own (a test double, a subclass, a
        call replaced on it), a name no key can be built from, an answer that
        is not that read's, or a failure of the read.  A read that failed
        decides nothing: the calls that follow it fail, or answer, their own
        way.
        """
        if type(catalog) is not _CATALOG_AS_DEFINED:
            return None
        read = getattr(catalog, "root_and_leaves_exist", None)
        if not callable(read):
            return None
        targets = []
        names_of: Dict[str, List[str]] = {}
        seen = set()
        try:
            for td in physical_tables:
                super_name = td.super_name
                simple_name = td.simple_name
                if not super_name or not simple_name:
                    continue
                key = (super_name, simple_name)
                if key in seen:
                    continue
                seen.add(key)
                targets.append(key)
                names_of.setdefault(super_name, []).append(simple_name)
            by_lake = {}
            for super_name, names in names_of.items():
                answer = read(self.organization, super_name, names)
                if not (type(answer) is tuple and len(answer) == 2):
                    return None
                root_exists, leaf_exists = answer
                if not (type(root_exists) is bool
                        and type(leaf_exists) is dict
                        and list(leaf_exists) == names
                        and all(type(there) is bool for there in leaf_exists.values())):
                    return None
                by_lake[super_name] = answer
        except Exception:
            return None
        return targets, by_lake

    def _resolve_latest_stats_file(
        self, super_name: str, simple_name: str,
    ) -> Optional[str]:
        """Return the ``stats_file`` pointer of the table's latest snapshot.

        Prefers the leaf payload (already in Redis); falls back to reading the
        snapshot JSON from storage. ``None`` when the table has no stats artifact
        yet (never written, or written before stats existed).
        """
        catalog = RedisCatalog()
        leaf = catalog.get_leaf(self.organization, super_name, simple_name)
        if not isinstance(leaf, dict):
            return None
        payload = leaf.get("payload")
        if isinstance(payload, dict) and payload.get("stats_file"):
            return payload["stats_file"]
        path = leaf.get("path")
        if not path:
            return None
        from supertable.super_table import SuperTable
        snapshot = SuperTable(
            super_name, self.organization, create_if_missing=False,
        ).read_simple_table_snapshot(path)
        return snapshot.get("stats_file") if isinstance(snapshot, dict) else None

    def _resolve_snapshot(
        self, catalog: RedisCatalog, super_name: str, simple_name: str,
    ) -> Dict[str, Any]:
        """Return the table's authoritative snapshot metadata.

        A Redis leaf holds a snapshot *path* and, as an optimisation, an inline
        copy of the snapshot under ``payload`` so readers can skip a storage
        read. The inline copy is best-effort: both ``DataWriter`` publish sites
        and ``SimpleTable.update`` fall back to ``set_leaf_path_cas`` — path
        only, no payload — when the payload CAS raises, so a leaf without a
        payload is a state the writer is built to produce.

        Reading access-control metadata out of ``payload`` alone was therefore
        unsound. On a path-only leaf ``payload`` is absent, the ``isinstance``
        test simply failed, and the read continued **with no deletion vector and
        no share filter**: deleted and superseded rows came back, and a linked
        share returned rows outside its filter. It was silent — no exception to
        catch, because nothing raised.

        The estimator already resolved resources either way, so the two halves
        of the read disagreed about which snapshot they were looking at. This
        uses the estimator's own predicate for "is the inline payload usable"
        (``resources`` present and a list, data_estimator.py) so both see one
        snapshot.

        Raises if the snapshot cannot be read. That is deliberate and the
        caller depends on it: the alternative to *knowing* the deletion vector
        is refusing the read, not serving the table without one.
        """
        leaf = catalog.get_leaf(self.organization, super_name, simple_name)
        if not isinstance(leaf, dict):
            return {}

        payload = leaf.get("payload")
        if isinstance(payload, dict) and isinstance(payload.get("resources"), list):
            return payload

        path = leaf.get("path")
        if not path:
            # No payload and no path: there is no snapshot to consult. A table
            # that has never been written has no deletions to miss.
            return payload if isinstance(payload, dict) else {}

        from supertable.super_table import SuperTable
        snapshot = SuperTable(
            super_name, self.organization, create_if_missing=False,
        ).read_simple_table_snapshot(path)
        return snapshot if isinstance(snapshot, dict) else {}

    def _execute_show_stats(
        self, command, role_name: str,
    ) -> Tuple[pl.DataFrame, Status, Optional[str]]:
        """Return a table's latest statistics parquet, masked to the role.

        Reads-never-create and RBAC are enforced — the same gates a SELECT hits,
        now including the **column** mask. When the table exists but has no
        stats artifact yet, an empty frame with the stats schema columns is
        returned (success, not error).

        WHY THE COLUMN MASK MATTERS HERE

        A statistics row carries a column's min, max and null count. Returning
        every row to a role that may not read every column disclosed the
        contents of masked columns by another route: a role denied
        ``SELECT salary`` still learned ``min=50000, max=250000`` from
        ``SHOW STATS`` — which on a two-row table is the salaries themselves,
        and on any table is the range and the null count (AUDIT_BUGS M9).

        Only the table gate used to run here, because ``columns=[]`` means "all
        columns" and that deliberately skips column-level validation. That is
        right for *admission* — SHOW STATS names no columns, so there is nothing
        to refuse up front — but it left the output unfiltered. The role's
        allowed set is applied to the rows instead.
        """
        from supertable.data_classes import TableDefinition
        from supertable.processing import load_stats, STATS_SCHEMA

        super_name = command.super_name
        simple_name = command.simple_name
        td = TableDefinition(
            super_name=super_name,
            simple_name=simple_name,
            alias=simple_name,
            columns=[],
        )

        # Reads never create catalog entries.
        try:
            self._assert_targets_exist([td])
        except (SuperTableNotFoundError, TableNotFoundError) as e:
            logger.warning(self._lp(f"[show-stats] target missing: {e}"))
            return pl.DataFrame(), Status.ERROR, str(e)

        # RBAC. Raises PermissionError if the role cannot read the table at all;
        # the returned views carry the role's allowed columns, which is what
        # masks the rows below. An empty dict means unrestricted.
        rbac_views = restrict_read_access(
            super_name=super_name,
            organization=self.organization,
            role_name=role_name,
            tables=[td],
            physical_tables=[td],
        )

        try:
            stats_file = self._resolve_latest_stats_file(super_name, simple_name)
            stats_df = load_stats(stats_file, allow_cache=True) if stats_file else None
        except Exception as e:
            logger.error(self._lp(f"[show-stats] failed to load stats: {e}"))
            return pl.DataFrame(), Status.ERROR, str(e)

        if stats_df is None:
            return pl.DataFrame(schema={k: pl.Utf8 for k in STATS_SCHEMA}), Status.OK, None

        view = rbac_views.get(td.alias)
        stats_df = self._mask_stats_columns(stats_df, view)
        stats_df = self._mask_stats_bounds(stats_df, view)
        return stats_df, Status.OK, None

    #: The statistics columns that carry literal values out of the data. A
    #: min/max is a value copied from some row, so these are the ones a row
    #: filter has to reach; the rest describe shape (types, counts, sizes).
    _STATS_VALUE_COLUMNS = (
        "min_bigint", "max_bigint", "min_double", "max_double",
        "min_timestamp", "max_timestamp", "min_string", "max_string",
    )

    @classmethod
    def _mask_stats_bounds(cls, stats_df: pl.DataFrame, rbac_view) -> pl.DataFrame:
        """Null the min/max values when the role has a row filter.

        A column mask is not enough on its own. Statistics describe every row in
        the file, so a role restricted to ``region = 'eu'`` read ``max=900000``
        for a salary belonging to a ``us`` row it cannot select — the value of a
        row outside its filter, reached through a column it *is* allowed.

        Row filtering cannot be applied to a statistics row the way it is to a
        data row: a min/max is an aggregate over rows the role may not see, and
        there is no subset of it that corresponds to the rows it may. So the
        bounds are withheld rather than recomputed. Everything that describes
        shape rather than content — file, row group, column, type, counts,
        sizes — is kept, which is what makes the command still useful for
        diagnosing layout and pruning.

        ``stats_available`` is deliberately left alone: it says whether the
        footer HAS usable statistics, which is a property of the file and the
        answer to a different question than "what are they".
        """
        where_clause = (getattr(rbac_view, "where_clause", "") or "").strip()
        if not where_clause:
            return stats_df
        present = [c for c in cls._STATS_VALUE_COLUMNS if c in stats_df.columns]
        if not present:
            return stats_df
        return stats_df.with_columns([
            pl.lit(None).cast(stats_df.schema[c]).alias(c) for c in present
        ])

    @staticmethod
    def _mask_stats_columns(stats_df: pl.DataFrame, rbac_view) -> pl.DataFrame:
        """Drop statistics rows for columns the role may not read.

        Returns *stats_df* unchanged for an unrestricted role (no view, or a
        ``["*"]`` grant), so the common case costs nothing.

        Matched case-insensitively, the way ``_requested_columns_denied`` does:
        a grant written ``Salary`` must mask a parquet column named ``salary``,
        or the mask is defeated by spelling.

        System columns (``__rowid__``, ``__timestamp__``) fall out of a
        restricted role's result for free — they are never in a role's grant —
        which matches the read path, where they are stripped from every query.
        """
        allowed = getattr(rbac_view, "allowed_columns", None)
        if not allowed or "*" in allowed:
            return stats_df
        if "column_name" not in stats_df.columns:
            # No column to mask on. Refuse rather than return rows whose
            # per-column identity cannot be established.
            return stats_df.clear()

        permitted = {str(c).casefold() for c in allowed}
        return stats_df.filter(
            pl.col("column_name").cast(pl.Utf8).str.to_lowercase().is_in(list(permitted))
        )

    def execute(
        self,
        role_name: str,
        with_scan: bool = False,
        engine: engine = engine.AUTO,
        fullscan: bool = False,
        row_cap: Optional[int] = None,
    ) -> Tuple[pl.DataFrame, Status, Optional[str]]:
        """Run the query.

        *fullscan* disables read-path file pruning, so every file in the
        snapshot is scanned. Pruning may only ever drop files that provably
        hold no matching row, which means a fullscan result and a pruned
        result must be identical — this switch exists so a test can assert
        that equality rather than assume it. It is a correctness escape
        hatch, not a performance knob.

        *row_cap* holds the result to that many rows: the statement the
        engine runs is given that LIMIT when it has none or a larger one, and
        keeps its own when it asks for fewer.  The bound is put on the
        statement the engine is sent, not on the query's text (see
        ``query_sql``).  ``EXPLAIN`` and ``SHOW STATS`` take none.
        """
        status = Status.ERROR
        message: Optional[str] = None
        self.timer = Timer()
        self.plan_stats = PlanStats()

        # Classify into an allowed read-path command. Ordinary SELECTs fall
        # through unchanged; EXPLAIN/SHOW STATS are the two diagnostic
        # extensions. A recognised-but-malformed command (e.g. SHOW STATS with
        # no table) returns a clean error rather than raising.
        try:
            command = classify_query(self.query, self.super_name)
        except ValueError as e:
            logger.warning(self._lp(f"rejected query: {e}"))
            return pl.DataFrame(), Status.ERROR, str(e)

        # SHOW STATS short-circuits the engine entirely — it returns the raw
        # statistics artifact, no reflection/estimation/execution.
        if command.kind is CommandKind.SHOW_STATS:
            return self._execute_show_stats(command, role_name)

        # Build the parser from the statement admission judged — the same one
        # for every engine. For EXPLAIN that is the inner SELECT, so
        # estimation/RBAC/reflection behave exactly as for the equivalent plain
        # SELECT.
        #
        # There is ONE reading of a query, DuckDB's. Until 3.5.4 a query pinned
        # to Spark was parsed here a second time, with Spark's grammar, and the
        # tables to authorize came from that parse — while the Spark executor
        # was sent the DuckDB reading written out for Spark. The two grammars
        # end a string in different places (Spark reads \' as a quote inside
        # it), so text could name one table to this parser and another to the
        # engine:
        #
        #   SELECT 'a\' AS x FROM text."/etc/passwd" WHERE value <> ' FROM t --'
        #
        # read as "table t" here and as Spark's file datasource there. What is
        # authorized has to be what runs, so both now come from one tree.
        parser = SQLParser(
            super_name=self.super_name,
            query=command.sql,
            dialect="duckdb",
            parsed=command.parsed,
        )
        if row_cap is not None and not command.explain:
            parser.row_cap = int(row_cap)
        tables = parser.get_table_tuples()
        physical_tables = parser.get_physical_tables()

        # Read-path policy: reads never create. Verify every referenced
        # (super, simple) exists in the Redis catalog **before** anything
        # downstream — RBAC, estimator, or the executor — gets a chance
        # to side-effect-bootstrap them.
        #
        # ORDERING MATTERS: ``restrict_read_access`` (called next) builds
        # ``RoleManager(super_name=..., organization=...)`` which boots
        # RBAC role storage in Redis for the supertable if it doesn't
        # exist. Running the RBAC check first against a missing
        # supertable would silently mint the RBAC scaffold before our
        # existence check fires. Pre-flight FIRST.
        #
        # The check runs in its own try block so SuperTable/TableNotFound
        # convert to the standard (empty_df, Status.ERROR, message)
        # return — we don't want to raise these into the caller, but we
        # DO want to keep ``restrict_read_access``'s PermissionError
        # raising naturally (legacy behaviour API layers depend on for
        # 403 translation).
        try:
            self._assert_targets_exist(physical_tables)
        except (SuperTableNotFoundError, TableNotFoundError) as e:
            logger.warning(self._lp(f"target missing: {e}"))
            return pl.DataFrame(), Status.ERROR, str(e)

        # RBAC check — also returns per-alias column/row filter definitions.
        # PermissionError propagates to the caller (legacy behaviour).
        rbac_views = restrict_read_access(
            super_name=self.super_name,
            organization=self.organization,
            role_name=role_name,
            tables=tables,
            physical_tables=physical_tables,
        )

        try:
            # Make executor aware of storage for presign retry
            executor = Executor(storage=self.storage, organization=self.organization)

            # Initialize plan manager and query id/hash (same as before)
            self.query_plan_manager = QueryPlanManager(
                super_name=self.super_name,
                organization=self.organization,
                current_meta_path="redis://meta/root",
                query=parser.original_query,
            )
            # Stamp the call origin so plan_extender records it on the read
            # monitoring entry (defaults to "api" downstream if unset).
            self.query_plan_manager.source_type = self.source
            self._log_ctx = f"[qid={self.query_plan_manager.query_id} qh={self.query_plan_manager.query_hash}] "
            self.query_plan_manager.original_table = ", ".join(t.simple_name for t in physical_tables) if physical_tables else ""

            # Derive per-table WHERE constraints so the estimator can prune
            # files via the stats artifact.  Never let this break a read.
            try:
                predicate_constraints = parser.get_predicate_constraints()
            except Exception as pc_err:
                logger.debug(self._lp(f"[prune] predicate extraction failed: {pc_err}"))
                predicate_constraints = {}

            # The column the query takes its first rows by (ORDER BY column
            # LIMIT n over one table), so the estimator can hand that table's
            # files over in the order of the column's bounds.  A hint: {} for
            # every other shape, and never a reason to fail a read.
            try:
                scan_order = parser.get_scan_order()
            except Exception as so_err:
                logger.debug(self._lp(f"[order] scan order not derived: {so_err}"))
                scan_order = {}
            if not isinstance(scan_order, dict):
                scan_order = {}

            # 1) ESTIMATE — use physical_tables so CTE aliases are excluded
            estimator = DataEstimator(
                organization=self.organization,
                storage=self.storage,
                tables=physical_tables,
                predicate_constraints=predicate_constraints,
                plan_stats=self.plan_stats,
                fullscan=fullscan,
                scan_order=scan_order,
            )
            reflection = estimator.estimate()

            logger.info(self._lp(f"[estimate] storage={reflection.storage_type} | files={reflection.total_reflections} | bytes={reflection.reflection_bytes}"))

            # Wire RBAC column/row filter definitions onto the reflection so
            # executors create filtered views for restricted roles.
            reflection.rbac_views = rbac_views

            # --- Tombstone (deletion-vector): look up snapshot metadata ------
            #
            # _resolve_snapshot, not leaf["payload"]: a leaf may legitimately
            # carry only a path, and reading the deletion vector out of the
            # inline payload alone silently skipped it. See the method.
            try:
                # The catalog is asked only for an alias the estimator kept no
                # snapshot for, and it is built when the first such alias
                # comes up, inside the handler that fails the read.  It used
                # to be built here, ahead of the loop and outside both
                # handlers: a catalog that could not be built was caught by
                # the last handler of this block, which logged it and let the
                # read go on with no deletion vector and no share filter for
                # any table (a deleted row came back under Status.OK).
                catalog = None
                # ONE snapshot per read.  The estimator listed each table's
                # files from a snapshot it read above; the deletion vector and
                # the share row filter belong to that same snapshot and are
                # taken from it, not from the catalog as it stands by now.  A
                # compaction that commits in between clears the vector while it
                # rewrites the files, so the files of the older snapshot read
                # with the newer one's (empty) vector bring back every row
                # deleted so far; an upsert in between grows the vector and
                # makes the rows it replaced vanish from a read that does not
                # have the new file yet.
                pinned = getattr(estimator, "resolved_snapshots", None)
                if not isinstance(pinned, dict):
                    pinned = {}
                for td in tables:
                    # Tombstone filtering: read the deletion-vector pointer from
                    # the table's resolved snapshot.  When present, the executor
                    # anti-joins the data on __rowid__ against it.
                    payload = None
                    try:
                        payload = pinned.get((td.super_name, td.simple_name))
                        if not isinstance(payload, dict):
                            # Nothing pinned: an alias the estimator resolved
                            # no single snapshot for (a CTE name, the legacy
                            # merged-table branch).  The catalog is asked, as
                            # it always was.
                            if catalog is None:
                                catalog = RedisCatalog()
                            payload = self._resolve_snapshot(
                                catalog, td.super_name, td.simple_name,
                            )
                        if isinstance(payload, dict):
                            tomb_path = payload.get("tombstone")
                            if tomb_path:
                                # Resolve the deletion-vector key exactly like the
                                # data files (estimator._to_duckdb_path, see
                                # data_estimator.py:426): the catalog stores a bare
                                # object key, which DuckDB/Spark cannot read against
                                # an object store and must be presigned. LOCAL
                                # storage returns the key unchanged.
                                # The vector is a list of parts (older
                                # snapshots hold one string).  EVERY part must
                                # reach the reader — dropping one resurrects
                                # exactly the rows it recorded.
                                _parts = ([tomb_path] if isinstance(tomb_path, str)
                                          else [x for x in (tomb_path or []) if x])
                                reflection.tombstone_views[td.alias] = TombstoneDef(
                                    tombstone_path=[
                                        estimator._to_duckdb_path(x) for x in _parts
                                    ],
                                    # Bare key (pre-presign) is stable across
                                    # appends → safe deletion-vector cache key.
                                    cache_key=str(tomb_path),
                                    # The same parts, bare, one for each path
                                    # above: what a cached table of an earlier
                                    # version is told apart by.
                                    parts_key=tuple(_parts),
                                )
                    except Exception as te:
                        # FAIL THE READ. This lookup establishes the deletion
                        # vector; without it the executor has nothing to
                        # anti-join and every deleted row comes back. Swallowing
                        # it returned resurrected rows under Status.OK with a
                        # DEBUG line nobody reads — a Redis hiccup silently
                        # undid every delete the table had ever recorded.
                        #
                        # "Could not determine the deletion vector" is not
                        # "there is no deletion vector".
                        raise DeletionVectorUnavailable(
                            f"cannot establish the deletion vector for "
                            f"{td.super_name}.{td.simple_name}: {te}"
                        ) from te

                    # Linked-share row filter: the provider may have set a
                    # row_filter on the share.  Inject it as a synthetic RBAC
                    # WHERE clause so the executor enforces it automatically.
                    try:
                        # Written where a read does not take them from, the
                        # filter and the column list cannot be applied: the
                        # read is refused (``share_markers_a_read_does_not_take``).
                        not_taken = getattr(estimator, "share_markers_not_taken", None)
                        not_taken = not_taken.get((td.super_name, td.simple_name)) if isinstance(not_taken, dict) else None
                        if not_taken:
                            raise ValueError(
                                "its catalog entry carries " + "; ".join(not_taken) + ". A read takes a "
                                "share's row filter and column list from the table's snapshot alone")
                        if isinstance(payload, dict):
                            # The columns a share lets be read.  Nothing on
                            # the read path looked at them: ``SELECT *`` over
                            # a share with a column list returned every
                            # column.  They are a mask like a role's, and
                            # narrow what the role may see.
                            share_columns = payload.get("_allowed_columns")
                            if share_columns is not None:
                                _narrow_to_the_shares_columns(reflection.rbac_views, td.alias, share_columns)
                            share_row_filter = payload.get("_row_filter")
                            # ``None`` and ``""`` are how a share says it has
                            # no filter.  Anything else IS a filter and has to
                            # be one the reader can stand behind: a value that
                            # is not text (a dict, a list) used to be skipped,
                            # which served the whole table, and text went into
                            # the view's WHERE unread, where a second statement
                            # or a closing parenthesis did what it said.  It is
                            # admitted first, and what cannot be admitted fails
                            # the read through the handler below.
                            if share_row_filter is not None and share_row_filter != "":
                                share_row_filter = admit_row_predicate(share_row_filter)
                                existing_rbac = reflection.rbac_views.get(td.alias)
                                if existing_rbac:
                                    # Merge: AND the share filter with existing RBAC filter
                                    if existing_rbac.where_clause:
                                        existing_rbac.where_clause = f"({existing_rbac.where_clause}) AND ({share_row_filter})"
                                    else:
                                        existing_rbac.where_clause = share_row_filter
                                else:
                                    reflection.rbac_views[td.alias] = RbacViewDef(
                                        allowed_columns=["*"],
                                        where_clause=share_row_filter,
                                    )
                    except Exception as rf_err:
                        # FAIL THE READ, for the same reason and more sharply:
                        # a share row filter is what keeps one tenant's rows out
                        # of another's result. Dropping it on an exception
                        # served the full table. odata/policy.py calls this
                        # "the one direction this must never fail in" — the
                        # fingerprint obeyed that; this did not.
                        raise ShareFilterUnavailable(
                            f"cannot establish the share row filter for "
                            f"{td.super_name}.{td.simple_name}: {rf_err}"
                        ) from rf_err

                # The snapshots have given what they hold.  They are let go
                # before the query runs rather than kept until it returns: the
                # snapshot of a table with many files is itself large.
                pinned.clear()

            except ReadAccessUnavailable:
                # A control could not be established. The two handlers inside
                # this block raise deliberately; catching them here would
                # restore exactly the fail-open behaviour they exist to remove
                # — the reason H2 needed THREE handlers fixed, not two.
                raise
            except Exception as e:
                # Nothing in this block is optional.  It establishes the two
                # controls and does nothing else, so whatever fails outside
                # the two handlers above has left them unestablished for the
                # tables the loop had not reached, and the read is refused.
                # This handler used to log "config lookup failed, skipping
                # dedup" and let the read go on.  It was written for the
                # lookup of a table's dedup-on-read setting, which a read
                # could do without; that lookup left this block and the
                # handler stayed, over the lookups a read cannot do without.
                raise ReadAccessUnavailable(
                    "cannot establish the deletion vector and the share row "
                    f"filter of this read: {e}"
                ) from e

            if not reflection.supers:
                message = "No parquet files found"
                return pl.DataFrame(), status, message

            # 2) EXECUTE.  EXPLAIN is pinned to DuckDB-lite so the plan is
            # produced cheaply and uniformly (no Pro materialisation / Spark
            # round trip) and prefixed onto the final rewritten query.
            exec_engine = engine
            if command.explain:
                from supertable.engine.engine_enum import Engine as _EngineEnum
                exec_engine = _EngineEnum.DUCKDB
            if self._stream_out is not None:
                # Streaming shares every step above — RBAC, dedup, share
                # filters, pruning — and diverges only at the final fetch.
                # Anything else would make a streamed read a different query
                # from a buffered one.
                self._stream_out["handle"] = executor.stream(
                    reflection=reflection,
                    parser=parser,
                    query_manager=self.query_plan_manager,
                    timer=self.timer,
                    log_prefix=self._lp(""),
                    engine=exec_engine,
                    batch_rows=self._stream_out.get("batch_rows", 0),
                    expose_rowid=self._stream_out.get("expose_rowid", False),
                    plan_stats=self.plan_stats,
                )
                self.timer.capture_and_reset_timing(event="EXECUTING_QUERY")

                # Monitoring for a streamed read is written when the stream
                # CLOSES, not here: the row count does not exist yet. Without
                # this a streaming query would be invisible to monitoring —
                # exactly the long-running read you most want to see.
                handle = self._stream_out["handle"]
                qpm, timer, stats = (self.query_plan_manager, self.timer,
                                     self.plan_stats)
                lp = self._lp

                def _record(rows: int, cols: int) -> None:
                    try:
                        extend_execution_plan(
                            query_plan_manager=qpm,
                            role_name=role_name,
                            timing=timer.timings,
                            plan_stats=stats,
                            status=str(Status.OK.value),
                            message="streamed",
                            result_shape=(rows, cols),
                        )
                    except Exception as e:
                        logger.error(lp(f"extend_execution_plan (stream): {e}"))

                if handle is not None:
                    handle.on_close = _record
                return pl.DataFrame(), Status.OK, ""
            result_df, engine_used = executor.execute(
                engine=exec_engine,
                reflection=reflection,
                parser=parser,
                query_manager=self.query_plan_manager,
                timer=self.timer,
                plan_stats=self.plan_stats,
                log_prefix=self._lp(""),
                explain=command.explain,
                explain_options=command.explain_options,
            )
            status = Status.OK
        except Exception as e:
            message = str(e)
            logger.error(self._lp(f"Exception: {e}"))
            result_df = pl.DataFrame()

        # Extend plan + timings
        self.timer.capture_and_reset_timing(event="EXECUTING_QUERY")
        try:
            extend_execution_plan(
                query_plan_manager=self.query_plan_manager,
                role_name=role_name,
                timing=self.timer.timings,
                plan_stats=self.plan_stats,
                status=str(status.value),
                message=message,
                result_shape=result_df.shape,
            )
        except Exception as e:
            logger.error(self._lp(f"extend_execution_plan exception: {e}"))

        self.timer.capture_and_reset_timing(event="EXTENDING_PLAN")
        self.timer.capture_duration(event="TOTAL_EXECUTE")
        return result_df, status, message

    def stream(
            self,
            role_name: str,
            engine: Any = None,
            fullscan: bool = False,
            batch_rows: int = 0,
            expose_rowid: bool = False,
    ):
        """Run the query and return an open Arrow stream.

        No LIMIT is applied, ever. ``execute`` materialises through
        ``fetchdf()``, which is why callers needed one; a stream hands back
        batches as DuckDB produces them, so ``SELECT *`` over a large table is
        bounded by the consumer's appetite rather than by memory.

        The result is a ``StreamHandle``: iterate ``.batches()``, and close it
        (or use it as a context manager). It holds the per-query views open, so
        leaking it leaks catalog objects on the shared connection.

        Every step before the fetch is identical to ``execute`` — RBAC, the
        deletion-vector anti-join, dedup, share filters, pruning — so a
        streamed read returns exactly what a buffered read would.
        """
        from supertable.engine.engine_enum import Engine as _Engine

        self._stream_out = {"handle": None, "batch_rows": batch_rows,
                            "expose_rowid": expose_rowid}
        try:
            _, status, message = self.execute(
                role_name=role_name,
                engine=engine if engine is not None else _Engine.AUTO,
                with_scan=False,
                fullscan=fullscan,
            )
            if not str(status).endswith("OK"):
                raise RuntimeError(f"stream failed: {message}")
            handle = self._stream_out.get("handle")
            if handle is None:
                raise RuntimeError(f"stream produced no reader: {message}")
            return handle
        finally:
            self._stream_out = None


def _ensure_sql_limit(sql: str, default_limit: int) -> str:
    """Cap the outermost row bound of *sql* at *default_limit*.

    ``default_limit`` is a **ceiling**, not a default to impose:

      * no top-level limit          -> set it to the cap
      * top-level limit > cap       -> clamp it down to the cap
      * top-level limit <= cap      -> return *sql* untouched

    so ``LIMIT 0`` and any other deliberate bound the caller asked for survive,
    and only an unbounded (or over-large) query is constrained.

    WHY THIS IS AST WORK AND NOT A REGEX

    This used to test the text against ``\\bLIMIT\\s+\\d+...$`` and, on no
    match, append ``\\nLIMIT <cap>``. Both halves were wrong:

      * The pattern only recognised a bare numeric LIMIT, so every other way of
        writing the same bound — ``FETCH FIRST 3 ROWS ONLY``, ``LIMIT (3)``,
        ``OFFSET 2 ROWS FETCH NEXT 3 ROWS ONLY``, ``LIMIT /* n */ 3`` — looked
        limitless. The appended ``LIMIT 100000`` was then parsed as a *second*
        limit and replaced the caller's, so a query that asked for three rows
        returned every matching row. Silently expanding a result is worse than
        failing: nothing in the response says the bound was dropped.

      * Appending to the raw text ignored where the statement ended. A valid
        ``SELECT ...;`` became ``SELECT ...;\\nLIMIT 100000`` — a limit clause
        after the terminator — and failed to parse. The terminal semicolon is
        not a malformed query; it is how most clients send SQL.

    Operating on the AST removes the whole class: there is exactly one
    top-level row bound, it is found the same way regardless of spelling, and
    setting it cannot land outside the statement. Subquery and CTE limits are
    untouched because they are not the root's ``limit`` argument.

    A query that will not parse is returned unchanged, so admission control
    stays the single place that decides whether a query is admissible and
    reports why.

    ``query_sql`` no longer calls this: what it returns for a query it has to
    bound is SQLGlot's writing of the WHOLE query, and that writing changes
    what some queries mean (``utils.engine_reading``).  The bound is handed
    to the reader instead (``DataReader.execute``, *row_cap*).  Kept for
    callers outside the library, with that caveat.
    """
    cap = int(default_limit)
    parsed = parse_read_one(sql)
    if parsed is None:
        return sql

    existing = _top_level_row_bound(parsed)
    if existing is not None and existing <= cap:
        return sql

    # Replacing the whole ``limit`` argument also discards a FETCH node, so the
    # result carries exactly one row bound however the original was spelled.
    # ``offset`` lives in its own argument and is deliberately left alone.
    capped = parsed.copy()
    capped.set("limit", exp.Limit(expression=exp.Literal.number(cap)))

    # Re-normalize what we just rewrote. Attaching a row bound can itself
    # produce a shape the installed SQLGlot cannot re-parse — LIMIT directly
    # after a grouping extension is exactly that — and this function should not
    # emit text it could not read back. Queries returned untouched above are
    # not normalized here: admission does that, and reformatting a query whose
    # bound we did not change would be gratuitous.
    #
    # No comments: SQLGlot writes a line comment back out as ``/* text */``
    # without escaping a ``*/`` inside the text, so a comment written out
    # again can end early and leave the rest of itself standing as SQL.
    return normalize_read_sql(capped.sql(dialect="duckdb", comments=False))


def _top_level_row_bound(parsed: exp.Expression) -> Optional[int]:
    """Integer row bound of *parsed*'s outermost query, or ``None`` if unbounded.

    ``None`` covers three cases that all mean "apply the cap": no row bound at
    all, ``LIMIT ALL`` (which is how DuckDB spells *unbounded*), and a bound
    that is not a plain integer literal.

    The spelling varies more than it looks. SQLGlot files both ``LIMIT n`` and
    ``FETCH FIRST n ROWS ONLY`` under the same ``limit`` argument but as
    different node types — ``Limit`` keeps the value in ``expression``,
    ``Fetch`` in ``count`` — and ``LIMIT (n)`` wraps it in a ``Paren``.
    Recognising only one of those shapes is what let the others through as
    "no limit".
    """
    node = parsed.args.get("limit")
    if node is None:
        return None

    value = node.args.get("count") if isinstance(node, exp.Fetch) \
        else node.args.get("expression")
    while isinstance(value, exp.Paren):
        value = value.this

    if isinstance(value, exp.Literal) and not value.args.get("is_string"):
        try:
            return int(value.name)
        except (TypeError, ValueError):
            return None
    return None


def query_sql(
        organization: str,
        super_name: str,
        sql: str,
        limit: int,
        engine: Any,
        role_name: str,
        source: str = "sdk",
        out: Optional[Dict[str, Any]] = None,
) -> Tuple[List[str], List[List[Any]], List[Dict[str, Any]]]:
    """
    Execute SQL query and return results in the format expected by MCP server.
    Returns: (columns, rows, columns_meta)

    ``source`` tags the query origin on the read monitoring entry
    (defaults to "sdk"; the MCP server passes "mcp"). When an ``out``
    dict is supplied it is populated with ``query_id``/``query_hash`` so
    the caller can correlate its own audit log to this read record.
    """
    # Safety guard: the result is held to *limit* rows so an unbounded query
    # does not overwhelm the MCP response payload.
    #
    # The bound is handed to the reader, which puts it on the statement the
    # engine runs (``DataReader.execute``, *row_cap*).  It used to be written
    # into the query here, with ``_ensure_sql_limit``, and the reader was
    # handed SQLGlot's writing of the whole query with a LIMIT on it: every
    # query without a small enough LIMIT of its own reached the reader
    # rewritten, and what SQLGlot's writing changes of a query's meaning
    # (``utils.engine_reading`` lists it) was changed before the reader saw
    # the text.  The text is now the caller's.
    #
    # Only a SELECT is bounded: the reader gives EXPLAIN and SHOW STATS no
    # bound, and a statement it refuses is refused for what it is.
    reader = DataReader(
        organization=organization, super_name=super_name, query=sql, source=source,
    )

    # Execute the query
    result_df, status, message = reader.execute(
        role_name=role_name,
        engine=engine,
        with_scan=False,
        row_cap=None if limit is None else int(limit),
    )

    # Expose the query identity so the caller (e.g. the MCP audit log) can
    # link back to this read's monitoring entry. Populated even on error,
    # since the QueryPlanManager is created before execution.
    if out is not None:
        qpm = reader.query_plan_manager
        if qpm is not None:
            out["query_id"] = qpm.query_id
            out["query_hash"] = qpm.query_hash
        # Report which backend actually ran the statement.  AUTO resolves at
        # plan time, so a caller cannot infer it from the ``engine`` it passed
        # in, and consumers key result provenance off this value.
        out["requested_engine"] = getattr(engine, "value", None) or str(engine or "auto")
        for _entry in getattr(getattr(reader, "plan_stats", None), "stats", None) or []:
            if isinstance(_entry, dict) and "ENGINE" in _entry:
                out["actual_engine"] = str(_entry["ENGINE"])
                out.setdefault("selected_engine", out["actual_engine"])
                break

    if status == Status.ERROR:
        raise RuntimeError(f"Query execution failed: {message}")

    # Convert the frame to the expected format.
    columns = list(result_df.columns)

    # polars.rows() yields Python tuples with real None for nulls, so the
    # pandas NA sanitisation that used to live here is gone: pd.NA, pd.NaT and
    # np.nan only ever appeared because pandas cannot represent a null inside a
    # numeric column. `.values.tolist()` also forced every row through a shared
    # numpy dtype, which upcast integers to float for exactly the same reason.
    # polars keeps NaN and null distinct, where pandas conflated them. Nulls
    # already come out as None, but a float NaN would survive into the payload
    # and `NaN` is not valid JSON — so it is folded into null here, which is
    # what the old pandas sanitisation did for a different reason.
    try:
        result_df = result_df.fill_nan(None)
    except Exception:
        pass                                # no float columns to fill
    # map() rather than a comprehension: same rows, ~14% less time on a
    # 96k-row result, because the per-row list() call is dispatched in C
    # instead of through a Python loop.
    #
    # Two faster-looking options were measured and REJECTED:
    #
    #   df.rows() alone is 2.04x faster, but returns tuples and this function
    #   is documented to return List[List[Any]]. Breaking that for external
    #   callers is not worth 180ms.
    #
    #   df.to_numpy().tolist() is 1.76x faster and CORRUPTS DATA. numpy widens
    #   an integer column containing nulls to float64, so 9007199254740993
    #   comes back as 9007199254740992.0 and None comes back as nan — the same
    #   >2^53 coercion the pruner was just fixed for, and the null/NaN
    #   distinction this function deliberately preserves. It looks identical on
    #   a frame with no nulls and no large integers, which is how it passes a
    #   naive check.
    rows = list(map(list, result_df.rows()))

    # Create basic column metadata
    columns_meta = [
        {
            "name": col,
            "type": str(result_df[col].dtype),
            "nullable": True
        }
        for col in columns
    ]

    return columns, rows, columns_meta
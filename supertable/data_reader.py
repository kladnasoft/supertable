# route: supertable.data_reader

from __future__ import annotations

import math
import re
import weakref
from collections import defaultdict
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
from supertable.utils.sql_read import limited
from supertable.plan_extender import extend_execution_plan
from supertable.engine.plan_stats import PlanStats
from supertable.rbac.access_control import (
    policy_snapshot_columns, reads_every_table_whole, restrict_read_access,
)

from supertable.engine.data_estimator import DataEstimator, share_markers_a_read_does_not_take
from supertable.engine.executor import Executor
from supertable.engine.engine_enum import Engine as engine
from supertable.data_classes import TombstoneDef, RbacViewDef
from supertable.processing import tombstone_parts
from supertable.redis_catalog import RedisCatalog
from supertable.system_query import classify_query, CommandKind, admit_row_predicate
from supertable.utils.helper import fold_column_name
from supertable.utils.diagnostic_redaction import failure_sentence, redact_diagnostic, redact_text

# The catalog as the library defines it.  The check that a query's tables exist
# is made on one read of the catalog only where the catalog is this class
# itself: with anything else under its name (a test double, a subclass) every
# call is made as it always was.
_CATALOG_AS_DEFINED = RedisCatalog


# Explicit migration sentinel for shares intentionally unrestricted by rows.
# Empty text is never interpreted this way.
SHARE_UNRESTRICTED = "TRUE"


class Status(Enum):
    OK = "ok"
    ERROR = "error"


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

    allowed = normalize_allowed_columns(share_columns)
    if allowed == ["*"]:
        return
    existing = rbac_views.get(alias)
    if existing is not None:
        if existing.allowed_columns != ["*"]:
            shared = {fold_column_name(name) for name in allowed}
            allowed = [name for name in existing.allowed_columns if fold_column_name(name) in shared]
        exclusions = {fold_column_name(name) for name in existing.excluded_columns}
        allowed = [name for name in allowed if fold_column_name(name) not in exclusions]
    if not allowed:
        raise PermissionError("no column may be read under the share's column list")
    if existing is not None:
        existing.allowed_columns = allowed
    else:
        rbac_views[alias] = RbacViewDef(allowed_columns=allowed, where_clause="")


def _apply_share_policy(rbac_views: dict, table, snapshot, misplaced_markers) -> None:
    """Apply the share restrictions carried by the snapshot being read."""
    try:
        if misplaced_markers:
            raise ValueError(
                "its catalog entry carries " + "; ".join(misplaced_markers) + ". A read takes a "
                "share's row filter and column list from the table's snapshot alone"
            )
        if not isinstance(snapshot, dict):
            return
        columns = snapshot.get("_allowed_columns")
        if columns is not None:
            from supertable.legacy_columns import warn_legacy_share_columns

            warn_legacy_share_columns(table.super_name, table.simple_name)
            _narrow_to_the_shares_columns(rbac_views, table.alias, columns)
        row_filter = snapshot.get("_row_filter")
        if row_filter is None:
            return
        if isinstance(row_filter, str) and row_filter.strip().upper() == SHARE_UNRESTRICTED:
            return
        if not isinstance(row_filter, str) or not row_filter.strip():
            raise ValueError("share row filter is empty; use the explicit TRUE sentinel to migrate")
        predicate = admit_row_predicate(row_filter)
        view = rbac_views.get(table.alias)
        if view is None:
            rbac_views[table.alias] = RbacViewDef(where_clause=predicate)
        else:
            view.where_clause = f"({view.where_clause}) AND ({predicate})" if view.where_clause else predicate
    except Exception as error:
        raise ShareFilterUnavailable(
            f"cannot establish the share row filter for "
            f"{table.super_name}.{table.simple_name}: {error}"
        ) from error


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

    def _resolve_stats_snapshot(self, super_name: str, simple_name: str):
        """Resolve statistics and share policy from the same catalog entry."""
        leaf = RedisCatalog().get_leaf(self.organization, super_name, simple_name)
        snapshot = self._snapshot_from_leaf(
            leaf, super_name,
        ) if isinstance(leaf, dict) and leaf.get("path") else {}
        return snapshot, share_markers_a_read_does_not_take(leaf, snapshot)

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
        return self._snapshot_from_leaf(
            catalog.get_leaf(self.organization, super_name, simple_name), super_name,
        )

    def _snapshot_from_leaf(self, leaf, super_name: str) -> Dict[str, Any]:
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
        """Return the snapshot's statistics under the role and share policy."""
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
            logger.warning(f"[show-stats] target missing: {redact_text(e)}")
            return pl.DataFrame(), Status.ERROR, redact_text(e)

        stats_snapshot = None

        def columns_for_policy(lake, table):
            nonlocal stats_snapshot
            stats_snapshot = self._resolve_stats_snapshot(lake, table)
            return policy_snapshot_columns(stats_snapshot[0])

        # RBAC. Raises PermissionError if the role cannot read the table at all;
        # the returned views carry the role's allowed columns, which is what
        # masks the rows below. An empty dict means unrestricted.
        rbac_views = restrict_read_access(
            super_name=super_name,
            organization=self.organization,
            role_name=role_name,
            tables=[td],
            physical_tables=[td],
            policy_columns=columns_for_policy,
        )

        try:
            snapshot, misplaced_markers = stats_snapshot or self._resolve_stats_snapshot(super_name, simple_name)
            _apply_share_policy(rbac_views, td, snapshot, misplaced_markers)
            rows_hidden = bool(tombstone_parts(snapshot.get("tombstone")))
            stats_file = snapshot.get("stats_file")
            stats_df = load_stats(stats_file, allow_cache=True) if stats_file else None
        except Exception as e:
            logger.error(f"[show-stats] failed to load stats: {redact_text(e)}")
            return pl.DataFrame(), Status.ERROR, redact_text(e)

        if stats_df is None:
            return pl.DataFrame(schema={k: pl.Utf8 for k in STATS_SCHEMA}), Status.OK, None

        view = rbac_views.get(td.alias)
        stats_df = self._mask_stats_columns(stats_df, view)
        stats_df = self._mask_stats_bounds(stats_df, view, rows_hidden=rows_hidden)
        return stats_df, Status.OK, None

    #: The statistics columns that carry literal values out of the data. A
    #: min/max is a value copied from some row, so these are the ones a row
    #: filter has to reach; the rest describe shape (types, counts, sizes).
    _STATS_VALUE_COLUMNS = (
        "min_bigint", "max_bigint", "min_double", "max_double",
        "min_timestamp", "max_timestamp", "min_string", "max_string",
    )

    @classmethod
    def _mask_stats_bounds(
        cls, stats_df: pl.DataFrame, rbac_view, *, rows_hidden: bool = False,
    ) -> pl.DataFrame:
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
        answer to a different question than "what are they". ``min_is_exact``
        and ``max_is_exact`` speak of the bounds, and go with them.
        """
        where_clause = (getattr(rbac_view, "where_clause", "") or "").strip()
        if not where_clause and not rows_hidden:
            return stats_df
        present = [c for c in (*cls._STATS_VALUE_COLUMNS, "min_is_exact", "max_is_exact")
                   if c in stats_df.columns]
        if not present:
            return stats_df
        return stats_df.with_columns([
            pl.lit(None).cast(stats_df.schema[c]).alias(c) for c in present
        ])

    @staticmethod
    def _mask_stats_columns(stats_df: pl.DataFrame, rbac_view) -> pl.DataFrame:
        """Mask each statistics leaf by its owning top-level column."""
        if rbac_view is None:
            return stats_df
        allowed = rbac_view.allowed_columns
        excluded = getattr(rbac_view, "excluded_columns", None) or []
        if allowed == ["*"] and not excluded:
            return stats_df
        if not allowed or "column_name" not in stats_df.columns:
            return stats_df.clear()

        from supertable.processing import columns_shown_by_statistics

        shown = columns_shown_by_statistics(stats_df)
        if shown is None:
            return stats_df.clear()
        permitted = None if allowed == ["*"] else {fold_column_name(c) for c in allowed}
        excluded_names = {fold_column_name(c) for c in excluded}

        def visible(name):
            return name not in excluded_names and (permitted is None or name in permitted)

        selected = set()
        withheld = set()
        for owner, leaves in shown.columns.items():
            (selected if visible(owner) else withheld).update(leaves)
        for name, leaves in shown.dotted.items():
            owners = [name, *(name[:i] for i, char in enumerate(name) if char == ".")]
            (selected if all(map(visible, owners)) else withheld).update(leaves)
        selected.difference_update(withheld)
        if not selected:
            return stats_df.clear()

        withheld_names = {name for name, _ in withheld}
        whole = sorted({name for name, _ in selected if name not in withheld_names})
        name_column = pl.col("column_name")
        checks = [name_column.is_in(whole)]
        if "exact_type" in stats_df.columns:
            by_name = defaultdict(list)
            for name, exact in selected:
                if name in withheld_names:
                    by_name[name].append(exact or "")
            for name, exact in by_name.items():
                checks.append((name_column == name) & pl.col("exact_type").fill_null("").is_in(exact))
        return stats_df.filter(pl.any_horizontal(checks))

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
        result, status, message = self._run(role_name, engine, fullscan, row_cap)
        return result, status, redact_text(message) if message is not None else None

    def _failure_to_record(self, role_name: str, lakes: set, message: str) -> str:
        """*message*, the error of a read, as its monitoring record keeps it.

        The engine's text can quote a cell, and others than the reader read
        the record.  It is kept for a role that reads every table of *lakes*
        whole.  Of any other, and where that cannot be told, the record says
        what kind of failure it was.  The reader itself is told *message*.
        """
        try:
            if all(reads_every_table_whole(lake, self.organization, role_name) for lake in lakes):
                return message
        except Exception as error:
            logger.debug(f"{self._log_ctx}The role's access is not known: {redact_text(error)}")
        return failure_sentence(message)

    def _run(
        self,
        role_name: str,
        engine: engine,
        fullscan: bool,
        row_cap: Optional[int] = None,
        *,
        stream_request: Optional[Dict[str, Any]] = None,
    ) -> Tuple[pl.DataFrame, Status, Optional[str]]:
        status = Status.ERROR
        message: Optional[str] = None
        timer = self.timer = Timer()
        plan_stats = self.plan_stats = PlanStats()
        log_prefix = ""
        query_plan_manager = None

        # Classify into an allowed read-path command. Ordinary SELECTs fall
        # through unchanged; EXPLAIN/SHOW STATS are the two diagnostic
        # extensions. A recognised-but-malformed command (e.g. SHOW STATS with
        # no table) returns a clean error rather than raising.
        try:
            command = classify_query(self.query, self.super_name)
        except ValueError as e:
            logger.warning(f"rejected query: {redact_text(e)}")
            return pl.DataFrame(), Status.ERROR, redact_text(e)

        # SHOW STATS applies policy to the stored statistics without an executor.
        if command.kind is CommandKind.SHOW_STATS:
            result, command_status, command_message = self._execute_show_stats(command, role_name)
            if stream_request is not None and command_status is Status.OK:
                from supertable.engine.arrow_result import TableStreamHandle

                stream_request["handle"] = TableStreamHandle(result.to_arrow())
                return pl.DataFrame(), Status.OK, ""
            return result, command_status, command_message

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
        lakes = {self.super_name, *(t.super_name or self.super_name for t in physical_tables)}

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
            logger.warning(f"target missing: {redact_text(e)}")
            return pl.DataFrame(), Status.ERROR, redact_text(e)

        # RBAC check — also returns per-alias column/row filter definitions.
        # PermissionError propagates to the caller (legacy behaviour).
        policy_snapshots = {}
        policy_catalog = None

        def columns_for_policy(lake, table):
            nonlocal policy_catalog
            if policy_catalog is None:
                policy_catalog = RedisCatalog()
            leaf = policy_catalog.get_leaf(self.organization, lake, table)
            if not isinstance(leaf, dict) or not leaf.get("path"):
                raise PermissionError("Cannot establish the snapshot for this legacy role policy.")
            snapshot = self._snapshot_from_leaf(leaf, lake)
            policy_snapshots[(lake, table)] = ({**leaf, "table_name": table}, snapshot)
            return policy_snapshot_columns(snapshot)

        rbac_views = restrict_read_access(
            super_name=self.super_name,
            organization=self.organization,
            role_name=role_name,
            tables=tables,
            physical_tables=physical_tables,
            policy_columns=columns_for_policy,
        )

        try:
            # Make executor aware of storage for presign retry
            executor = Executor(storage=self.storage, organization=self.organization)

            # Initialize plan manager and query id/hash (same as before)
            query_plan_manager = self.query_plan_manager = QueryPlanManager(
                super_name=self.super_name,
                organization=self.organization,
                current_meta_path="redis://meta/root",
                query=parser.original_query,
            )
            # Stamp the call origin so plan_extender records it on the read
            # monitoring entry (defaults to "api" downstream if unset).
            query_plan_manager.source_type = self.source
            log_prefix = self._log_ctx = (
                f"[qid={query_plan_manager.query_id} qh={query_plan_manager.query_hash}] "
            )
            query_plan_manager.original_table = ", ".join(t.simple_name for t in physical_tables)

            # Derive per-table WHERE constraints so the estimator can prune
            # files via the stats artifact.  Never let this break a read.
            try:
                predicate_constraints = parser.get_predicate_constraints()
            except Exception as pc_err:
                logger.debug(f"{log_prefix}[prune] predicate extraction failed: {redact_text(pc_err)}")
                predicate_constraints = {}

            # The column the query takes its first rows by (ORDER BY column
            # LIMIT n over one table), so the estimator can hand that table's
            # files over in the order of the column's bounds.  A hint: {} for
            # every other shape, and never a reason to fail a read.
            try:
                scan_order = parser.get_scan_order()
            except Exception as so_err:
                logger.debug(f"{log_prefix}[order] scan order not derived: {redact_text(so_err)}")
                scan_order = {}
            if not isinstance(scan_order, dict):
                scan_order = {}

            # 1) ESTIMATE — use physical_tables so CTE aliases are excluded
            estimator = DataEstimator(
                organization=self.organization,
                storage=self.storage,
                tables=physical_tables,
                predicate_constraints=predicate_constraints,
                plan_stats=plan_stats,
                fullscan=fullscan,
                scan_order=scan_order,
            )
            if policy_snapshots:
                estimator.policy_snapshots = policy_snapshots
            if predicate_constraints and not fullscan and isinstance(rbac_views, dict) and rbac_views:
                # What the role shows of each table the query reads: a
                # condition on a column it does not show is no condition on
                # that table's rows, and rules none of its files out
                # (``data_estimator.bounds_on_columns_shown``).
                reader_views: Dict[Tuple[str, str], List[RbacViewDef]] = {}
                for td in tables:
                    view = rbac_views.get(td.alias)
                    if view is not None:
                        reader_views.setdefault((td.super_name or self.super_name, td.simple_name), []).append(view)
                estimator.reader_views = reader_views
            estimator.has_quantified_comparison = bool(parser.quantified_operands())
            reflection = estimator.estimate()

            logger.info(f"{log_prefix}[estimate] storage={reflection.storage_type} | files={reflection.total_reflections} | bytes={reflection.reflection_bytes}")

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
                            # A synthetic alias or estimator without a pinned
                            # snapshot goes through the compatibility lookup.
                            if catalog is None:
                                catalog = RedisCatalog()
                            payload = self._resolve_snapshot(
                                catalog, td.super_name, td.simple_name,
                            )
                        if isinstance(payload, dict):
                            tomb_path = payload.get("tombstone")
                            parts = tombstone_parts(tomb_path) if tomb_path is not None else ()
                            if parts:
                                # Resolve the deletion-vector key exactly like the
                                # data files (estimator._to_duckdb_path, see
                                # data_estimator.py:426): the catalog stores a bare
                                # object key, which DuckDB/Spark cannot read against
                                # an object store and must be presigned. LOCAL
                                # storage resolves the key beneath the home.
                                reflection.tombstone_views[td.alias] = TombstoneDef(
                                    tombstone_path=[
                                        estimator._to_duckdb_path(x) for x in parts
                                    ],
                                    # Bare key (pre-presign) is stable across
                                    # appends → safe deletion-vector cache key.
                                    cache_key=str(tomb_path),
                                    # The same parts, bare, one for each path
                                    # above: what a cached table of an earlier
                                    # version is told apart by.
                                    parts_key=tuple(parts),
                                )
                            if stream_request is not None and stream_request.get("with_id_only"):
                                from supertable.odata.row_identity import may_hold_rows_without_id

                                if may_hold_rows_without_id(payload):
                                    reflection.tombstone_views.setdefault(
                                        td.alias, TombstoneDef()).with_id_only = True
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

                    misplaced = getattr(estimator, "share_markers_not_taken", None)
                    markers = misplaced.get((td.super_name, td.simple_name)) if isinstance(misplaced, dict) else None
                    _apply_share_policy(reflection.rbac_views, td, payload, markers)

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
                if (reflection.tombstone_views
                        or (isinstance(rbac_views, dict) and rbac_views)):
                    raise PermissionError(
                        "EXPLAIN is unavailable when a table has row or column restrictions "
                        "or a deletion vector."
                    )
                from supertable.engine.engine_enum import Engine as _EngineEnum
                exec_engine = _EngineEnum.DUCKDB
            if stream_request is not None:
                # Streaming shares every step above — RBAC, dedup, share
                # filters, pruning — and diverges only at the final fetch.
                # Anything else would make a streamed read a different query
                # from a buffered one.
                handle = stream_request["handle"] = executor.stream(
                    reflection=reflection,
                    parser=parser,
                    query_manager=query_plan_manager,
                    timer=timer,
                    log_prefix=log_prefix,
                    engine=exec_engine,
                    batch_rows=stream_request["batch_rows"],
                    expose_rowid=stream_request["expose_rowid"],
                    plan_stats=plan_stats,
                    explain=command.explain,
                    explain_options=command.explain_options,
                )
                timer.capture_and_reset_timing(event="EXECUTING_QUERY")

                # Monitoring for a streamed read is written when the stream
                # CLOSES, not here: the row count does not exist yet. Without
                # this a streaming query would be invisible to monitoring —
                # exactly the long-running read you most want to see.
                # The handle holds this function, so it is not held in turn: a
                # stream dropped without close() would keep its database and
                # its views until the garbage collector found the two.
                opened = weakref.ref(handle) if handle is not None else None

                def _record(rows: int, cols: int) -> None:
                    # A read that broke off under way has failed, however
                    # many rows it had handed on. One that was cancelled has not.
                    closing = opened()
                    error = getattr(closing, "error", None)
                    ended = "cancelled" if getattr(closing, "cancelled", False) else "streamed"
                    if error:
                        ended = redact_diagnostic(error)
                        # The words of a caller that gave the read up are no
                        # words of the engine.
                        if error not in (getattr(closing, "_cancelled_for", None),
                                         getattr(closing, "_stopped_for", None)):
                            ended = self._failure_to_record(role_name, lakes, ended)
                    try:
                        extend_execution_plan(
                            query_plan_manager=query_plan_manager,
                            role_name=role_name,
                            timing=timer.timings,
                            plan_stats=plan_stats,
                            status=str((Status.ERROR if error else Status.OK).value),
                            message=ended,
                            result_shape=(rows, cols),
                        )
                    except Exception as e:
                        logger.error(f"{log_prefix}extend_execution_plan (stream): {redact_text(e)}")

                if handle is not None:
                    handle.on_close = _record
                return pl.DataFrame(), Status.OK, ""
            result_df, engine_used = executor.execute(
                engine=exec_engine,
                reflection=reflection,
                parser=parser,
                query_manager=query_plan_manager,
                timer=timer,
                plan_stats=plan_stats,
                log_prefix=log_prefix,
                explain=command.explain,
                explain_options=command.explain_options,
            )
            status = Status.OK
        except Exception as e:
            message = redact_diagnostic(str(e))
            logger.error(f"{log_prefix}Exception: {message}")
            result_df = pl.DataFrame()

        # Extend plan + timings
        timer.capture_and_reset_timing(event="EXECUTING_QUERY")
        try:
            extend_execution_plan(
                query_plan_manager=query_plan_manager,
                role_name=role_name,
                timing=timer.timings,
                plan_stats=plan_stats,
                status=str(status.value),
                message=message if status is Status.OK
                else self._failure_to_record(role_name, lakes, message),
                result_shape=result_df.shape,
            )
        except Exception as e:
            logger.error(f"{log_prefix}extend_execution_plan exception: {redact_text(e)}")

        timer.capture_and_reset_timing(event="EXTENDING_PLAN")
        timer.capture_duration(event="TOTAL_EXECUTE")
        return result_df, status, redact_text(message) if message is not None else None

    def stream(
            self,
            role_name: str,
            engine: Any = None,
            fullscan: bool = False,
            batch_rows: int = 0,
            expose_rowid: bool = False,
            row_cap: Optional[int] = None,
            with_id_only: bool = False,
    ):
        """Run the query and return an open Arrow stream.

        *row_cap* applies the same optional statement-level LIMIT as execute.
        Without it, a stream hands back batches as DuckDB produces them, so a
        large result is bounded by the consumer's appetite rather than memory.

        The result is a ``StreamHandle``: iterate ``.batches()``, and close it
        (or use it as a context manager). It holds the per-query views open, so
        leaking it leaks catalog objects on the shared connection.

        *with_id_only* reads each table without its rows that have no row id
        (written before row ids existed), which an OData feed cannot key.

        Every step before the fetch is identical to ``execute`` — RBAC, the
        deletion-vector anti-join, dedup, share filters, pruning — so a
        streamed read returns exactly what a buffered read would.
        """
        from supertable.engine.engine_enum import Engine as _Engine

        stream_request = {"handle": None, "batch_rows": batch_rows,
                          "expose_rowid": expose_rowid, "with_id_only": with_id_only}
        try:
            _, status, message = self._run(
                role_name=role_name,
                engine=engine if engine is not None else _Engine.AUTO,
                fullscan=fullscan,
                row_cap=row_cap,
                stream_request=stream_request,
            )
            if status is not Status.OK:
                raise RuntimeError(f"stream failed: {message}")
            handle = stream_request["handle"]
            if handle is None:
                raise RuntimeError(f"stream produced no reader: {message}")
            return handle
        except BaseException:
            handle = stream_request["handle"]
            if handle is not None:
                try:
                    handle.close()
                except Exception as error:
                    logger.warning(f"Could not close the failed read stream: {redact_text(error)}")
            raise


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
    return normalize_read_sql(capped.sql(dialect=limited("duckdb"), comments=False))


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


def _json_transport_value(value):
    """Tag non-finite floats at the MCP response boundary; keep NULL as None."""
    if isinstance(value, float):
        if math.isnan(value):
            return {"$number": "nan"}
        if math.isinf(value):
            return {"$number": "+inf" if value > 0 else "-inf"}
        return value
    if isinstance(value, list):
        return [_json_transport_value(item) for item in value]
    if isinstance(value, tuple):
        return tuple(_json_transport_value(item) for item in value)
    if isinstance(value, dict):
        return {key: _json_transport_value(item) for key, item in value.items()}
    return value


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

    handle = None
    try:
        try:
            handle = reader.stream(
                role_name=role_name,
                engine=engine,
                fullscan=False,
                row_cap=None if limit is None else int(limit),
            )
        except Exception as error:
            # Only DataReader's Status.ERROR translation is wrapped here. A
            # direct RBAC/read-control exception kept its public type before
            # query_sql used streams and must keep it now.
            message = str(error)
            if not message.startswith("stream failed: "):
                raise
            message = message[len("stream failed: "):]
            raise RuntimeError(f"Query execution failed: {redact_text(message)}") from error
        from supertable.engine.arrow_result import query_response

        try:
            return query_response(handle, _json_transport_value)
        except Exception as error:
            raise RuntimeError(f"Query execution failed: {redact_text(error)}") from error
    finally:
        # Populate identity and actual engine even when execution/conversion
        # failed, so the caller can correlate the same audit record as before.
        if out is not None:
            qpm = reader.query_plan_manager
            if qpm is not None:
                out["query_id"] = qpm.query_id
                out["query_hash"] = qpm.query_hash
            out["requested_engine"] = getattr(engine, "value", None) or str(engine or "auto")
            for _entry in getattr(getattr(reader, "plan_stats", None), "stats", None) or []:
                if isinstance(_entry, dict) and "ENGINE" in _entry:
                    out["actual_engine"] = str(_entry["ENGINE"])
                    out.setdefault("selected_engine", out["actual_engine"])
                    break
        if handle is not None:
            handle.close()

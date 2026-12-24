# supertable/engine/executor.py

from __future__ import annotations

import os
import time
from typing import Optional, Tuple

import polars as pl

from supertable.engine.plan_stats import PlanStats
from supertable.utils.timer import Timer
from supertable.query_plan_manager import QueryPlanManager
from supertable.utils.sql_parser import SQLParser

from supertable.config.settings import settings
from supertable.engine.arrow_result import materialize
from supertable.engine.engine_enum import Engine
from supertable.engine.duckdb import DuckDBEngine
from supertable.engine.engine_config import resolve_engine_configs, EngineRuntimeConfig
from supertable.utils.spark_clusters import spark_cluster_accepts
from supertable.data_classes import Reflection, has_row_filter_or_exclusions
from supertable.config.defaults import logger
from supertable.utils.diagnostic_redaction import redact_text


class Executor:
    """
    Chooses execution engine and runs the query against the provided file list.
    """

    def __init__(self, storage: Optional[object] = None, organization: str = ""):
        self.storage = storage
        self.organization = organization
        self.duck_exec = DuckDBEngine(storage=storage)
        self.spark_exec = None
        self._catalog = None  # lazily created RedisCatalog for live config reads

    def _get_catalog(self):
        """Lazily create a RedisCatalog for live engine-config reads.

        Returns None when Redis is unreachable so config resolution degrades to
        environment variables and built-in defaults instead of failing a query.
        """
        if self._catalog is None:
            try:
                from supertable.redis_catalog import RedisCatalog
                self._catalog = RedisCatalog()
            except Exception:
                self._catalog = False  # sentinel: construction failed, do not retry
        return self._catalog or None

    def _active_spark_clusters(self) -> list:
        """Active Spark Thrift clusters registered for this org (best-effort).

        Returns ``[]`` when no catalog is reachable or none are active, which
        makes AUTO stay on DuckDB instead of routing to a fleet that cannot run
        the job.
        """
        catalog = self._get_catalog()
        if catalog is None:
            return []
        try:
            clusters = catalog.list_spark_clusters(self.organization) or []
        except Exception:
            return []
        return [
            c for c in clusters
            if isinstance(c, dict) and c.get("status") == "active"
        ]

    def _spark_min_bytes(self, cfg: EngineRuntimeConfig, active_clusters: Optional[list] = None) -> int:
        """Return the legacy fleet-wide floor for compatibility.

        AUTO uses :func:`spark_cluster_accepts` directly so it also honors
        maximums and gaps between windows. This helper retains the old minimum
        calculation for callers that import it.
        """
        if active_clusters is None:
            active_clusters = self._active_spark_clusters()
        mins = []
        for c in active_clusters:
            try:
                mins.append(int(c.get("min_bytes", 0)))
            except (TypeError, ValueError):
                continue
        if mins:
            return min(mins)
        return cfg.engine_spark_min_bytes

    def _auto_pick(self, reflection: Reflection, cfg: EngineRuntimeConfig) -> Engine:
        """Pick DuckDB or Spark.

        With one DuckDB engine the choice is binary: hand the query to Spark
        only when at least one active cluster's complete byte window accepts
        the job. The same predicate is used by concrete cluster selection.

        Data freshness does not participate. ``engine_spark_min_bytes`` remains
        available through :meth:`_spark_min_bytes` for compatibility, but AUTO
        uses actual eligibility rather than a fleet-wide minimum.
        """
        bytes_total = reflection.reflection_bytes

        # There is one DuckDB engine; Spark requires a cluster whose complete
        # configured window accepts this query.
        active_clusters = self._active_spark_clusters()
        eligible_clusters = [
            cluster for cluster in active_clusters
            if spark_cluster_accepts(cluster, bytes_total)
        ]

        if eligible_clusters:
            chosen = Engine.SPARK_SQL
            reason = (
                f"{len(eligible_clusters)} eligible cluster(s) for bytes={bytes_total}"
            )
        elif active_clusters:
            chosen = Engine.DUCKDB
            reason = f"no active Spark cluster accepts bytes={bytes_total}"
        else:
            chosen = Engine.DUCKDB
            reason = "no active Spark cluster"

        logger.info(
            f"[engine.auto] {chosen.value} — {reason} "
            f"(files={reflection.total_reflections}, bytes={bytes_total})"
        )
        return chosen

    def _get_spark(self):
        """Lazily build the Spark executor; shared by execute() and stream()."""
        if self.spark_exec is None:
            from supertable.engine.spark_thrift import SparkThriftExecutor
            self.spark_exec = SparkThriftExecutor(
                storage=self.storage, organization=self.organization,
            )
        return self.spark_exec

    def _choose_engine(self, engine: Engine, reflection: Reflection, cfg: EngineRuntimeConfig,
                       parser: Optional[SQLParser] = None) -> Engine:
        if engine is not Engine.DUCKDB and has_row_filter_or_exclusions(reflection):
            if engine is Engine.SPARK_SQL:
                raise PermissionError("Use DuckDB for queries with row filters or column exclusions.")
            return Engine.DUCKDB
        if engine is not Engine.DUCKDB:
            from supertable.engine.spark_fallback import spark_fallback_required
            if spark_fallback_required(reflection, parser):
                return Engine.DUCKDB
        chosen = engine if engine is not Engine.AUTO else self._auto_pick(reflection, cfg)
        if chosen is Engine.SPARK_SQL:
            from supertable.engine.float_scan import tables_needing_float_materialization

            if tables_needing_float_materialization(reflection, parser):
                if engine is Engine.SPARK_SQL:
                    raise ValueError("Use DuckDB for this read or re-encode files with legacy float statistics.")
                return Engine.DUCKDB
        if chosen is Engine.SPARK_SQL and settings.SUPERTABLE_SPARK_PROVEN_SQL_ONLY:
            from supertable.engine.spark_proven_sql import not_proven

            refused = not_proven(reflection, parser)
            if refused is not None:
                if engine is Engine.SPARK_SQL:
                    raise refused
                logger.info(f"[engine.auto] duckdb — {refused.what} was not proven on Spark")
                return Engine.DUCKDB
        if chosen is Engine.SPARK_SQL and engine is Engine.AUTO:
            # Redis registration is only a routing hint.  AUTO must prove a real
            # Thrift round trip before it runs the user's query.  Forced Spark
            # keeps its strict behavior and reports any connection error.
            try:
                available = self._get_spark().thrift_available(reflection.reflection_bytes)
            except Exception:
                available = False
            if not available:
                return Engine.DUCKDB
        return chosen

    @staticmethod
    def _duckdb_answers_instead(error: Exception, engine: Engine) -> bool:
        """Whether DuckDB is asked for what Spark failed to answer: always
        where Spark cannot return a type exactly, and under AUTO after every
        failure but a timeout, whose limit the caller has waited for already.
        """
        from supertable.engine.spark_thrift import SparkQueryStopped, UnsupportedSparkResultType

        if isinstance(error, UnsupportedSparkResultType):
            logger.info("[engine.spark] result type cannot be preserved; retrying with DuckDB")
            return True
        if engine is not Engine.AUTO or isinstance(error, SparkQueryStopped):
            return False
        # Spark's message goes on with the statement, its plan and a Java stack.
        reason = redact_text(error).replace("\\n", "\n").partition("\n")[0][:500]
        logger.warning(f"[engine.auto] Spark did not answer; retrying with DuckDB: {reason}")
        return True

    def stream(
        self,
        reflection: Reflection,
        parser: SQLParser,
        query_manager: QueryPlanManager,
        timer: Timer,
        log_prefix: str,
        engine: Engine = Engine.AUTO,
        batch_rows: int = 0,
        explain: bool = False,
        explain_options: str = "",
        expose_rowid: bool = False,
        plan_stats: Optional[PlanStats] = None,
    ):
        """Return an open Arrow stream for this query.

        Both engines stream. DuckDB pulls Arrow batches straight out of the
        result; Spark pulls rows with ``fetchmany`` over Thrift and converts
        each batch to Arrow. Neither collects the whole result first.

        AUTO routes the same way a buffered query would, so a caller does not
        get a different engine merely for asking to stream.

        ``plan_stats`` is optional only so an older caller keeps working, but a
        stream that omits it records no ``ENGINE`` stat — which leaves that
        read's monitoring row saying ``engine: "unknown"`` and strips
        ``actual_engine`` from the caller's result provenance.
        """
        cfgs = resolve_engine_configs(self.organization, self._get_catalog())
        duck_cfg = cfgs["lite"]
        chosen = self._choose_engine(engine, reflection, duck_cfg, parser)

        def timer_capture(evt: str):
            timer.capture_and_reset_timing(evt)

        # Noted before the engine runs, so that a read that fails says which one
        # it failed on, and changed when DuckDB is asked instead of Spark: one
        # entry, the last engine tried.
        tried = {"ENGINE": "spark_sql" if chosen == Engine.SPARK_SQL else "duckdb"}
        if plan_stats is not None:
            plan_stats.add_stat(tried)

        if chosen == Engine.SPARK_SQL:
            rows = int(batch_rows or settings.SUPERTABLE_STREAM_BATCH_ROWS)
            try:
                handle = self._get_spark().execute(
                    reflection=reflection,
                    parser=parser,
                    query_manager=query_manager,
                    timer_capture=timer_capture,
                    log_prefix=log_prefix,
                    force=(engine == Engine.SPARK_SQL),
                    stream_batch_rows=rows,
                )
            except Exception as error:
                if not self._duckdb_answers_instead(error, engine):
                    raise
                tried["ENGINE"] = "duckdb"
                handle = self.duck_exec.stream(
                    reflection=reflection, parser=parser, query_manager=query_manager,
                    timer_capture=timer_capture, log_prefix=log_prefix,
                    engine_config=duck_cfg, batch_rows=batch_rows,
                    explain=explain, explain_options=explain_options, expose_rowid=expose_rowid,
                )
        else:
            handle = self.duck_exec.stream(
                reflection=reflection,
                parser=parser,
                query_manager=query_manager,
                timer_capture=timer_capture,
                log_prefix=log_prefix,
                engine_config=duck_cfg,
                batch_rows=batch_rows,
                explain=explain,
                explain_options=explain_options,
                expose_rowid=expose_rowid,
            )

        return handle

    def execute(
        self,
        engine: Engine,
        reflection: Reflection,
        parser: SQLParser,
        query_manager: QueryPlanManager,
        timer: Timer,
        plan_stats: PlanStats,
        log_prefix: str,
        explain: bool = False,
        explain_options: str = "",
    ) -> Tuple[pl.DataFrame, str]:
        # Resolve engine config live (Redis → env → default) for this query so
        # UI changes take effect immediately without restart or cache.  Lite and
        # Pro carry independent DuckDB pragmas; the shared auto-pick thresholds
        # are identical in both, so either may drive the routing decision.
        cfgs = resolve_engine_configs(self.organization, self._get_catalog())
        duck_cfg = cfgs["lite"]

        chosen = self._choose_engine(engine, reflection, duck_cfg, parser)

        def timer_capture(evt: str):
            timer.capture_and_reset_timing(evt)

        if chosen not in (Engine.DUCKDB, Engine.SPARK_SQL):
            raise ValueError(f"Unsupported engine: {engine}")
        # One entry, the last engine tried, as in stream().
        tried = {"ENGINE": "spark_sql" if chosen == Engine.SPARK_SQL else "duckdb"}
        plan_stats.add_stat(tried)

        # Buffering is now just a consumer that keeps every batch. There is
        # one read implementation, so a buffered result and a streamed result
        # cannot drift — they are produced by the same code with the same view
        # chain, the same deletion-vector anti-join and the same RBAC filter.
        if chosen == Engine.DUCKDB:
            handle = self.duck_exec.stream(
                reflection=reflection,
                parser=parser,
                query_manager=query_manager,
                timer_capture=timer_capture,
                log_prefix=log_prefix,
                engine_config=duck_cfg,
                explain=explain,
                explain_options=explain_options,
            )
            df = materialize(handle)

        else:
            try:
                handle = self._get_spark().execute(
                    reflection=reflection,
                    parser=parser,
                    query_manager=query_manager,
                    timer_capture=timer_capture,
                    log_prefix=log_prefix,
                    force=(engine == Engine.SPARK_SQL),
                    stream_batch_rows=settings.SUPERTABLE_STREAM_BATCH_ROWS,
                )
                df = materialize(handle)
            except Exception as error:
                if not self._duckdb_answers_instead(error, engine):
                    raise
                tried["ENGINE"] = "duckdb"
                handle = self.duck_exec.stream(
                    reflection=reflection, parser=parser, query_manager=query_manager,
                    timer_capture=timer_capture, log_prefix=log_prefix,
                    engine_config=duck_cfg, explain=explain, explain_options=explain_options,
                )
                df = materialize(handle)

        return df, tried["ENGINE"]

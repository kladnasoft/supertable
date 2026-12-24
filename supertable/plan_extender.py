import json
import logging
import os
import re
from datetime import datetime, timezone
from typing import Dict, Any, Tuple

from supertable.query_plan_manager import QueryPlanManager
from supertable.engine.plan_stats import PlanStats
from supertable.monitoring.partitions import MONITORING_SINK_TABLES
from supertable.monitoring_writer import MonitoringWriter
from supertable.utils.diagnostic_redaction import redact_data, redact_diagnostic, redact_text

logger = logging.getLogger(__name__)


#: Comfortably larger than any hand-written query while staying an order of
#: magnitude below a typical 512 KB per-entry monitoring budget.  The ceiling
#: exists so one generated statement cannot push a row past the reader-side
#: per-entry limit, which drops the *whole* record rather than just the SQL.
_DEFAULT_MONITOR_SQL_MAX_CHARS = 64_000


def _monitor_sql_max_chars() -> int:
    """Character ceiling for the ``sql`` field of a ``plans`` monitoring row.

    ``0`` or a negative value disables truncation entirely.
    """
    raw = str(os.environ.get("SUPERTABLE_MONITOR_SQL_MAX_CHARS", "")).strip()
    try:
        return int(raw) if raw else _DEFAULT_MONITOR_SQL_MAX_CHARS
    except (TypeError, ValueError):
        return _DEFAULT_MONITOR_SQL_MAX_CHARS


def _monitor_sql_raw_allowed(organization: str) -> bool:
    """Whether *organization* may store un-redacted SQL in monitoring.

    Monitoring rows live in a plain Redis partition with a 7-day TTL and are
    **not** passed through the audit encryption helper, so a literal in a
    ``WHERE`` clause is a literal on disk.  Storing the query shape instead is
    therefore the default, and recording the real statement is something an
    operator turns on for a named organization that has accepted it.

    ``SUPERTABLE_MONITOR_SQL_RAW`` takes a comma-separated list of
    organizations, or ``1``/``true``/``all`` to allow every one.  Unset (the
    default) allows none.
    """
    raw = str(os.environ.get("SUPERTABLE_MONITOR_SQL_RAW", "")).strip()
    if not raw:
        return False
    if raw.lower() in {"1", "true", "yes", "all", "*"}:
        return True
    return organization in {item.strip() for item in raw.split(",") if item.strip()}


def _sql_shape(text: str) -> str:
    """Return the SQL structure with every literal replaced by a placeholder.

    Falls back to the empty string rather than the raw statement: a shape that
    cannot be produced must not silently degrade into the un-redacted query it
    was supposed to replace.

    Redacted by token span, not by rewriting the parse tree. Parsing the query,
    deep-copying the AST to replace each literal node and re-rendering it cost
    470ms on a query carrying a 1,000-value IN list — 3.5x a bare parse — and it
    ran on every read, synchronously, before ``execute`` returned. That is what
    made the read benchmark's random_1000_by_key scenario 61% slower (915 ->
    1477ms) at ca0da6c. The tokenizer already identifies the literal spans,
    which is the only thing this needs to know.

    One visible consequence: the shape keeps the caller's own spelling and
    spacing instead of SQLGlot's normalised rendering, so a shape recorded
    before this change and one recorded after will not group together. The
    monitoring rows carry a 7-day TTL, so that resolves itself; the property
    that matters — no literal is ever written to a monitoring row — is
    unchanged.
    """
    from supertable.utils.sql_compat import redact_literals

    try:
        return redact_literals(text, dialect="duckdb") or ""
    except Exception:  # noqa: BLE001 - any failure redacts completely
        return ""


def _monitor_sql(query_plan_manager: QueryPlanManager) -> str:
    """Return the SQL to record on the monitoring row, bounded and redacted.

    Redaction is decided per organization by :func:`_monitor_sql_raw_allowed`;
    the length ceiling applies either way.
    """
    sql = getattr(query_plan_manager, "query", "") or ""
    if not sql:
        return ""
    organization = getattr(query_plan_manager, "organization", "") or ""
    if not _monitor_sql_raw_allowed(organization):
        sql = _sql_shape(sql)
    sql = redact_text(redact_diagnostic(sql), bounded=False)
    limit = _monitor_sql_max_chars()
    if limit > 0 and len(sql) > limit:
        return sql[:limit]
    return sql


def _query_targets_sink_table(original_table: str) -> bool:
    """True if any of the comma-joined targets in ``original_table``
    is a monitoring sink table.

    ``original_table`` is built in ``data_reader.execute()`` as
    ``", ".join(t.simple_name for t in physical_tables)``. We split it
    back and check each name against :data:`MONITORING_SINK_TABLES`.
    Defensive against whitespace and empty strings.
    """
    if not original_table:
        return False
    for name in original_table.split(","):
        if name.strip() in MONITORING_SINK_TABLES:
            return True
    return False


#: The longest JSON text of one field of a monitoring row, in characters.
_MAX_JSON_CHARS = 16_000
_CUT = "…<truncated>"
#: How a value is made shorter, one step after the other, until its JSON fits:
#: the longest line of a text, and the most lines, entries or fields kept.
_SHORTER = tuple((int(4000 * 0.7 ** step), int(1000 * 0.7 ** step)) for step in range(12))
#: Then the fields of a plan's operators are left out, but for those that name
#: and measure it and hold the operators below, and then the lowest operators.
_KEPT_LONGEST = re.compile(r"(?i)name|timing|cardinality|latency|engine|children|truncated")
_DEPTHS = (32, 20, 12, 8, 4, 2)


def _shortened(value: Any, width: int, count: int, depth: int = 100, brief: bool = False) -> Any:
    """A copy of *value* with its long texts, lists and objects cut and marked.

    A text is cut line by line: a line of a Spark plan is an operator and
    begins with its name.
    """
    if isinstance(value, str):
        text = value.removesuffix(_CUT)
        lines = text.split("\n")
        if len(lines) <= count and all(len(line) <= width for line in lines):
            return value
        text = "\n".join(line if len(line) <= width else line[:width] + "…" for line in lines[:count])
        return text.removesuffix("…") + _CUT
    if isinstance(value, (dict, list, tuple)) and depth <= 0:
        return _CUT
    if isinstance(value, dict):
        kept = [(key, item) for key, item in value.items()
                if not brief or _KEPT_LONGEST.search(str(key))]
        short = {key[:width] if isinstance(key, str) else key: _shortened(item, width, count, depth - 1, brief)
                 for key, item in kept[:count]}
        if len(short) < len(value):
            short["truncated"] = True
        return short
    if isinstance(value, (list, tuple)):
        short = [_shortened(item, width, count, depth - 1, brief) for item in value[:count]]
        return short + [_CUT] if len(short) < len(value) else short
    return value


def _safe_json(obj: Any) -> str:
    """Redacted diagnostics as valid JSON of at most ``_MAX_JSON_CHARS``.

    What is too long is made shorter before it is written, never the written
    text, which would be no JSON any more. An object then says
    ``"truncated": true``, a list ends with a mark. Without a raw-string
    fallback.
    """
    try:
        value = redact_data(obj)
        try:
            text = json.dumps(value, ensure_ascii=False, allow_nan=False)
        except ValueError:
            # NaN and the infinities have no JSON: their names are written.
            value = json.loads(json.dumps(value, ensure_ascii=False), parse_constant=str)
            text = json.dumps(value, ensure_ascii=False)
        steps = [(*step, 100, False) for step in _SHORTER]
        steps += [(*_SHORTER[-1], depth, True) for depth in _DEPTHS]
        for number, step in enumerate(steps):
            if len(text) <= _MAX_JSON_CHARS:
                return text
            if number % 2 and len(text) > 2 * _MAX_JSON_CHARS and step != steps[-1]:
                continue        # far from it: two steps at once
            value = _shortened(value, *step)
            if isinstance(value, dict):
                value["truncated"] = True
            elif isinstance(value, list) and value[-1:] != [_CUT]:
                value.append(_CUT)
            text = json.dumps(value, ensure_ascii=False)
        return text if len(text) <= _MAX_JSON_CHARS else json.dumps({"truncated": True})
    except Exception:  # noqa: BLE001 - never fall back to the raw value
        return "{}"


def _read_local_json(path: str) -> Dict[str, Any]:
    """
    Read a JSON file from the local filesystem.

    DuckDB writes its profile JSON to a local disk path (via PRAGMA
    profile_output).  This helper reads it back using stdlib I/O,
    avoiding the remote-storage backend which operates on object-store
    keys (S3, MinIO) and would never find a local temp file.
    """
    with open(path, "r", encoding="utf-8") as fh:
        return json.load(fh)


def extend_execution_plan(
    query_plan_manager: QueryPlanManager,
    role_name: str,
    timing: Dict[str, float] | None,
    plan_stats: PlanStats,
    status: str,
    message: str | None,
    result_shape: Tuple[int, int] | None,
) -> None:
    """
    Extend the DuckDB profile JSON with app timings & stats,
    log a single metric through MonitoringLogger, then delete the raw plan.

    Robustness goals:
    - Never raise from this function (monitoring must not break reads).
    - Handle missing/invalid JSON profile gracefully.
    - Avoid gigantic payloads by JSON-encoding nested parts into strings.

    Note: the plan JSON is read from the *local filesystem* (where DuckDB
    wrote it via PRAGMA profile_output), not from the remote storage backend.
    """

    # Load the raw plan from local disk, if present
    base_plan: Dict[str, Any] = {}
    plan_path = getattr(query_plan_manager, "query_plan_path", None) if query_plan_manager else None
    try:
        if plan_path and os.path.isfile(plan_path):
            base_plan = redact_diagnostic(_read_local_json(plan_path))
        elif plan_path:
            logger.debug("Plan JSON does not exist at %s", plan_path)
    except Exception as e:  # noqa: BLE001
        logger.warning("Could not read plan JSON (%s): %s", plan_path or "?", redact_text(e))
        base_plan = {}

    # Normalize and redact at both persistence and in-memory API boundaries.
    clean_plan = redact_data(base_plan)
    base_plan = clean_plan if isinstance(clean_plan, dict) else {"redaction": clean_plan}
    timing = redact_data(timing or {})
    message = redact_text(message or "")
    result_shape = result_shape or (0, 0)

    # Stash the parsed plan onto the query_plan_manager so upstream callers
    # (e.g. execute.py API) can include it in the response without re-reading
    # the file (which is deleted below).
    if query_plan_manager is not None:
        query_plan_manager.query_profile = base_plan

    # Build extended (in-memory) representation
    extended_plan = {
        "execution_timings": timing,
        "profile_overview": plan_stats.summary() if hasattr(plan_stats, "summary") else plan_stats.stats,
        "query_profile": base_plan,
    }

    # Prepare flat metric payload for the monitoring table
    try:
        # Extract engine from plan_stats (stored as {"ENGINE": "duckdb_lite"} entry)
        _engine_used = "unknown"
        for _entry in (plan_stats.stats if hasattr(plan_stats, "stats") else []):
            if isinstance(_entry, dict) and "ENGINE" in _entry:
                _engine_used = str(_entry["ENGINE"])
                break

        stats = {
            "query_id": getattr(query_plan_manager, "query_id", ""),
            "query_hash": getattr(query_plan_manager, "query_hash", ""),
            "organization": getattr(query_plan_manager, "organization", ""),
            "super_name": getattr(query_plan_manager, "super_name", ""),
            "role_name": role_name,
            "source_type": getattr(query_plan_manager, "source_type", "api"),
            "recorded_at": datetime.now(timezone.utc).isoformat(),
            "table_name": getattr(query_plan_manager, "original_table", ""),
            "engine": _engine_used,
            "status": status,
            "message": message,
            "result_rows": int(result_shape[0]),
            "result_columns": int(result_shape[1]),
        }
        # The SQL is redacted and cut to its own limit already. Store complex
        # parts as JSON strings to keep row schema flat. Each is redacted
        # before it is written: the redaction of a text would cut the JSON,
        # and take its quote for the end of a secret.
        profiles = {
            "sql": _monitor_sql(query_plan_manager),
            "execution_timings": _safe_json(extended_plan["execution_timings"]),
            "profile_overview": _safe_json(extended_plan["profile_overview"]),
            "query_profile": _safe_json(extended_plan["query_profile"]),
        }
    except Exception as e:  # noqa: BLE001
        logger.error("Failed to build monitoring stats payload: %s", redact_text(e))
        return  # nothing else to do safely

    clean_stats = redact_data(stats)
    stats = {**clean_stats, **profiles} if isinstance(clean_stats, dict) else {
        "status": status, "message": "<redaction failed>",
    }

    # Log the metric (buffered; background writer flushes).
    # Monitoring is org-wide as of SDK 2.2.0 — the touched supertable
    # is recorded in the payload's ``supertables: [str]`` field.
    #
    # Loop guard: SELECTs that target a monitoring sink table
    # (``__writes__``/``__reads__``/``__mcp__``/``__plans__``) skip
    # the plans-metric emission. The orchestrator analysing the sink
    # tables would otherwise generate fresh ``plans`` partitions for
    # tomorrow's flush, leading to slow amplification.
    if _query_targets_sink_table(stats.get("table_name", "")):
        logger.debug("Skipping plans metric for sink-table query")
    else:
        try:
            stats["supertables"] = [redact_text(query_plan_manager.super_name)]
            with MonitoringWriter(
                organization=query_plan_manager.organization,
                monitor_type="plans",
            ) as monitor:
                monitor.log_metric(stats)
                logger.debug("Extended plan metrics queued for logging.")
        except Exception as e:  # noqa: BLE001
            logger.warning("Monitoring logging failed (non-fatal): %s", redact_text(e))

    # Delete the raw plan JSON from local disk (best-effort)
    try:
        if plan_path and os.path.isfile(plan_path):
            os.remove(plan_path)
            logger.debug("Deleted plan JSON: %s", plan_path)
    except Exception as e:  # noqa: BLE001
        logger.warning("Failed to delete plan JSON (non-fatal): %s", redact_text(e))

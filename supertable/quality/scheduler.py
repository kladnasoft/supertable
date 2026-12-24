# route: supertable.quality.scheduler
# supertable/quality/scheduler.py
"""
Lightweight background scheduler for Data Quality checks.

Runs as a daemon thread inside the FastAPI process — no external service needed.
Supports cron expressions for quick and deep profiles.

Post-ingest trigger uses a three-layer protection:

  1. DEBOUNCE — ingest sets a Redis "pending" key (not immediate execution).
     The scheduler loop picks it up on the next tick.  100 ingests in 5 min
     → 1 pending key → 1 quality check.

  2. LOCK — only one check can run per table at a time.
     If a check is already running, the pending flag stays for the next tick.

  3. COOLDOWN — after a check completes, a cooldown key is set (default 5 min;
     a run asked for with cooldown 0 sets none).
     No new check can start for that table until cooldown expires.
     This prevents rapid re-triggering even if ingests keep coming.

Redis keys used:

  supertable:{org}:lakes:{sup}:quality:pending:{table}   — SET by ingest, TTL 10 min
  supertable:{org}:lakes:{sup}:quality:running:{table}   — SET NX by scheduler, TTL 5 min (safety)
  supertable:{org}:lakes:{sup}:quality:cooldown:{table}  — SET by scheduler after check, TTL configurable
"""
from __future__ import annotations

import json
import logging
import math
import re
import threading
import time
import traceback
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

from supertable.engine.arrow_result import as_python

logger = logging.getLogger(__name__)


#: Identity the *profiler* runs as — never the identity a user-defined rule
#: runs as.
#:
#: Named rather than spelled "superadmin" inline at five call sites, because
#: the distinction is the whole point: profiling executes library-generated
#: SQL over a single declared table and legitimately needs to see every row,
#: while a rule executes caller-supplied SQL and must not. Conflating the two
#: is what let ``{"rule_type": "custom_sql", "sql": "SELECT * FROM salaries"}``
#: read anything in the lake.
PROFILER_ROLE = "superadmin"

# ──────────────────────────────────────────────────────────────────────
# Constants
# ──────────────────────────────────────────────────────────────────────

DEFAULT_COOLDOWN_SECONDS = 300       # 5 minutes between checks on same table
DEFAULT_PENDING_TTL_SECONDS = 600    # pending flag expires after 10 min
DEFAULT_RUNNING_TTL_SECONDS = 300    # safety: running lock expires after 5 min
TICK_INTERVAL_SECONDS = 60           # scheduler wakes up every 60s
STARTUP_DELAY_SECONDS = 10           # first tick waits for the host to start

# Singleton state
_scheduler_thread: Optional[threading.Thread] = None
_scheduler_lock = threading.Lock()
# Set by stop_scheduler until the thread is gone. The loop waits on it
# instead of sleeping, and a tick checks it between lakes and tables.
_scheduler_stop = threading.Event()

# Reading the schedule costs one Redis round trip, and the write path calls
# ``notify_ingest`` after every table write.  With automatic checks off — the
# default — that round trip buys nothing, so the "not enabled" verdict is
# remembered per lake for one scheduler tick.  Only the negative verdict is
# cached: the moment a schedule says ``enabled: True`` every write takes the
# normal path again.  Bounding the map keeps a process that touches many lakes
# from growing it without limit.
_DISABLED_MEMO_TTL_SECONDS = TICK_INTERVAL_SECONDS
_DISABLED_MEMO_MAX_ENTRIES = 1024
_disabled_memo: Dict[Tuple[str, str], float] = {}
_disabled_memo_lock = threading.Lock()


def _recently_disabled(org: str, sup: str) -> bool:
    """True while this lake's last observed schedule said "not enabled"."""
    with _disabled_memo_lock:
        expires_at = _disabled_memo.get((org, sup))
        if expires_at is None:
            return False
        if expires_at <= time.monotonic():
            del _disabled_memo[(org, sup)]
            return False
        return True


def _remember_disabled(org: str, sup: str) -> None:
    """Skip this lake's schedule read until the memo expires."""
    with _disabled_memo_lock:
        if len(_disabled_memo) >= _DISABLED_MEMO_MAX_ENTRIES:
            _disabled_memo.clear()
        _disabled_memo[(org, sup)] = time.monotonic() + _DISABLED_MEMO_TTL_SECONDS


def forget_disabled_memo() -> None:
    """Drop every remembered verdict so the next write re-reads the schedule.

    ``DQConfig.set_schedule`` calls this so enabling quality inside one process
    takes effect on the next write instead of after the memo expires.  Another
    process still observes the change within ``_DISABLED_MEMO_TTL_SECONDS``,
    which is the tick the scheduler would have acted on anyway.
    """
    with _disabled_memo_lock:
        _disabled_memo.clear()


# ──────────────────────────────────────────────────────────────────────
# Public API — called from ingest code
# ──────────────────────────────────────────────────────────────────────

def notify_ingest(r, org: str, sup: str, table_name: str) -> None:
    """
    Called by the ingest/write path after data is loaded into a table.

    Does NOT run a quality check — just sets a "pending" flag in Redis.
    The scheduler loop will pick it up on the next tick, respecting
    debounce, lock, and cooldown.

    This is safe to call at any frequency — 1000 calls/sec will still
    result in at most 1 quality check per cooldown period.
    """
    try:
        # Skip system tables — they are written by quality checks themselves
        if table_name.startswith("__") and table_name.endswith("__"):
            return
        if _recently_disabled(org, sup):
            return
        from supertable.quality.config import DQConfig
        dqc = DQConfig(r, org, sup)
        schedule = dqc.get_schedule()
        # Opt-in only: a missing key, a partially written schedule, and the
        # unconfigured default all mean "off", so automatic profiling can never
        # start charging the write path without an operator asking for it.
        if schedule.get("enabled") is not True:
            _remember_disabled(org, sup)
            return
        if not schedule.get("post_ingest", True):
            return

        key = _pending_key(org, sup, table_name)
        # SET with TTL — overwrites previous pending (debounce reset)
        r.set(key, _now_iso(), ex=DEFAULT_PENDING_TTL_SECONDS)
        logger.debug(f"[dq-ingest] Pending flag set for {org}/{sup}/{table_name}")
    except Exception as e:
        # Never fail the ingest path due to quality scheduling
        logger.warning(f"[dq-ingest] Failed to set pending flag: {e}")


# ──────────────────────────────────────────────────────────────────────
# Scheduler thread
# ──────────────────────────────────────────────────────────────────────


def _scheduler_loop() -> None:
    """Main loop — checks every 60s if any cron expression is due.

    Every wait is on ``_scheduler_stop``, so :func:`stop_scheduler` ends the
    loop at once while it waits, and otherwise when the tick returns.
    """
    # Wait for the app to fully initialize
    if _scheduler_stop.wait(STARTUP_DELAY_SECONDS):
        return

    last_quick_run: Dict[str, float] = {}  # "org:sup:table" -> epoch
    last_deep_run: Dict[str, float] = {}
    last_custom_run: Dict[str, float] = {}

    while not _scheduler_stop.is_set():
        try:
            _scheduler_tick(last_quick_run, last_deep_run, last_custom_run)
        except Exception:
            logger.error(f"[dq-scheduler] Error in tick:\n{traceback.format_exc()}")
        if _scheduler_stop.wait(TICK_INTERVAL_SECONDS):
            break


def start_scheduler() -> bool:
    """Start the Data Quality background scheduler (idempotent).

    Launches :func:`_scheduler_loop` in a single daemon thread.  The thread
    drains post-ingest "pending" flags and runs cron-based checks, respecting
    the debounce / lock / cooldown rules documented at the top of this module.

    Call this once during host-application startup (e.g. a FastAPI lifespan
    hook), and :func:`stop_scheduler` at shutdown.  Calling it again is a
    safe no-op while a thread is already alive; once that thread has
    stopped, it starts a new one.

    Returns:
        ``True`` if this call started the thread, ``False`` if one was already
        running.
    """
    global _scheduler_thread
    with _scheduler_lock:
        if _scheduler_thread is not None and _scheduler_thread.is_alive():
            logger.debug("[dq-scheduler] Already running; start_scheduler() is a no-op")
            return False
        _scheduler_stop.clear()
        t = threading.Thread(
            target=_scheduler_loop,
            name="supertable-dq-scheduler",
            daemon=True,
        )
        _scheduler_thread = t
        t.start()
        logger.info("[dq-scheduler] Background scheduler started")
        return True


def stop_scheduler(timeout_s: float = 10.0) -> bool:
    """Stop the background scheduler, waiting up to *timeout_s* seconds.

    The thread exits at its next stop check: at once while it waits between
    ticks, otherwise once the table it is checking is done. A check already
    running is not interrupted, so a long one can outlast the deadline; the
    thread then exits when it finishes, and ``start_scheduler`` returns
    ``False`` until it has.

    Returns ``True`` when no scheduler thread is left running (also when none
    was started), ``False`` when it was still finishing a check at the
    deadline. Raises ``ValueError`` unless *timeout_s* is a non-negative,
    finite number.
    """
    global _scheduler_thread
    if (
        isinstance(timeout_s, bool)
        or not isinstance(timeout_s, (int, float))
        or not math.isfinite(timeout_s)
        or timeout_s < 0
    ):
        raise ValueError("timeout_s must be a non-negative, finite number of seconds")
    with _scheduler_lock:
        _scheduler_stop.set()
        thread = _scheduler_thread
    if thread is not None and thread is not threading.current_thread():
        thread.join(timeout=timeout_s)
    if thread is not None and thread.is_alive():
        # The signal stays set, so the thread exits when its check ends.
        logger.warning(
            f"[dq-scheduler] Scheduler still finishing a check after {timeout_s}s"
        )
        return False
    with _scheduler_lock:
        if _scheduler_thread is thread:
            # Gone, or never started: nothing is left for the signal to stop.
            _scheduler_thread = None
            _scheduler_stop.clear()
    if thread is not None:
        logger.info("[dq-scheduler] Background scheduler stopped")
    return True


def _scheduler_tick(
    last_quick_run: Dict[str, float],
    last_deep_run: Dict[str, float],
    last_custom_run: Dict[str, float],
) -> None:
    """Single scheduler tick — process cron-based and pending (post-ingest) checks.

    A cron check that ran is recorded whether it succeeded or failed, so it
    waits for its next interval either way; only a skipped one (cooldown, or
    another check's lock) is tried again on the next tick. A check that fails
    every time, a broken custom rule say, would otherwise run on every tick.
    A pending flag is cleared only by a success.
    """
    try:
        from supertable.quality.config import DQConfig
        from supertable.redis_connector import create_redis_client
    except ImportError:
        logger.debug("[dq-scheduler] Dependencies not available yet, skipping tick")
        return

    try:
        r = create_redis_client()
    except Exception as e:
        logger.warning(f"[dq-scheduler] Cannot connect to Redis: {e}")
        return

    pairs = _discover_dq_pairs(r)
    if not pairs:
        return

    now = time.time()

    # stop_scheduler is honoured between lakes and between tables, never
    # inside a check: a check cut short would still be given its cooldown.
    for org, sup in pairs:
        if _scheduler_stop.is_set():
            return
        dqc = DQConfig(r, org, sup)
        if (r.exists(RK.quality_doc(org, sup, "history"))
                or r.exists(RK.quality_doc(org, sup, "history_replay"))):
            from supertable.quality.history import replay_history_fallback
            replay_history_fallback(org, sup, redis_client=r)
        schedule = dqc.get_schedule()

        # Same opt-in rule as the ingest producer, so a lake that never
        # enabled quality is not enumerated or profiled by the daemon either.
        if schedule.get("enabled") is not True:
            continue

        quick_cron = schedule.get("quick_cron", "0 */4 * * *")
        deep_cron = schedule.get("deep_cron", "0 2 * * *")
        custom_cron = schedule.get("custom_cron", "0 */6 * * *")
        cooldown_sec = int(schedule.get("cooldown_seconds", DEFAULT_COOLDOWN_SECONDS))

        tables = _list_tables(r, org, sup)

        for table_name in tables:
            if _scheduler_stop.is_set():
                return
            tkey = f"{org}:{sup}:{table_name}"

            # Table-specific schedule override
            ts = dqc.get_table_schedule(table_name)
            if ts and not ts.get("enabled", True):
                continue

            table_quick_cron = (ts or {}).get("quick_cron") or quick_cron

            # ── CRON-BASED QUICK CHECK ────────────────────────────
            quick_interval = _cron_to_seconds(table_quick_cron)
            last_q = last_quick_run.get(tkey, 0)

            if now - last_q >= quick_interval:
                outcome = run_check(r, org, sup, table_name, "quick", dqc, cooldown_sec)
                if outcome.state != "skipped":
                    last_quick_run[tkey] = now

            # ── CRON-BASED DEEP CHECK ─────────────────────────────
            table_deep_cron = (ts or {}).get("deep_cron") or deep_cron
            deep_interval = _cron_to_seconds(table_deep_cron)
            last_d = last_deep_run.get(tkey, 0)
            deep_enabled = (ts or {}).get("deep_enabled", True)

            if deep_enabled and now - last_d >= deep_interval:
                eff_config = dqc.get_effective_config(table_name)
                has_deep = any(v.get("enabled") for k, v in (eff_config.get("checks") or {}).items()
                               if k.startswith("D"))
                if has_deep:
                    outcome = run_check(r, org, sup, table_name, "deep", dqc, cooldown_sec)
                    if outcome.state != "skipped":
                        last_deep_run[tkey] = now

            # ── CRON-BASED CUSTOM RULES CHECK ─────────────────────
            table_custom_cron = (ts or {}).get("custom_cron") or custom_cron
            custom_interval = _cron_to_seconds(table_custom_cron)
            last_c = last_custom_run.get(tkey, 0)
            custom_enabled = (ts or {}).get("custom_enabled", True)

            if custom_enabled and now - last_c >= custom_interval:
                has_rules = bool(dqc.list_rules_for_table(table_name))
                if has_rules:
                    outcome = run_check(r, org, sup, table_name, "custom", dqc, cooldown_sec)
                    if outcome.state != "skipped":
                        last_custom_run[tkey] = now

            # ── POST-INGEST PENDING CHECK ─────────────────────────
            pending_key = _pending_key(org, sup, table_name)
            if r.exists(pending_key):
                # Determine which tiers to run on ingest
                pi_quick = schedule.get("post_ingest_quick", schedule.get("post_ingest", True) not in (False,))
                pi_custom = schedule.get("post_ingest_custom", schedule.get("post_ingest", True) not in (False,))
                pi_deep = schedule.get("post_ingest_deep", False)

                ran_any = False
                if pi_quick:
                    if run_check(r, org, sup, table_name, "quick", dqc, cooldown_sec):
                        ran_any = True
                if pi_custom and dqc.list_rules_for_table(table_name):
                    if run_check(r, org, sup, table_name, "custom", dqc, cooldown_sec):
                        ran_any = True
                if pi_deep:
                    if run_check(r, org, sup, table_name, "deep", dqc, cooldown_sec):
                        ran_any = True

                if ran_any:
                    r.delete(pending_key)
                # If nothing succeeded (locked, cooling down or failed),
                # the pending key stays — we'll retry on the next tick.


_LUA_RELEASE_IF_TOKEN = """
local cur = redis.call('GET', KEYS[1])
if cur and cur == ARGV[1] then
  redis.call('DEL', KEYS[1])
  return 1
end
return 0
"""


def _release_running_lock(r, running_key: str, token: str) -> None:
    """Compare-and-delete the running lock; never raise out of a finally."""
    try:
        r.eval(_LUA_RELEASE_IF_TOKEN, 1, running_key, token)
    except Exception as e:
        # Falling back to an unconditional DEL would reintroduce the very
        # cross-worker deletion this guards against, so leave the key to its
        # TTL instead.
        logger.warning(
            f"[dq-scheduler] running-lock release failed for {running_key}: {e}"
        )


@dataclass(frozen=True)
class CheckRunOutcome:
    """What one :func:`run_check` call did.

    ``state`` is ``"success"`` when the check ran to its end and recorded its
    result, ``"failed"`` when it raised (its schema read, a statement or a
    result write failed) or the call was invalid, and ``"skipped"`` when a
    cooldown was active or another check held the table's running lock.
    ``message`` is a fixed description of the state, never an error's text.

    Truthy only for success, so ``if run_check(...)`` counts what it always
    counted: a bool used to say False both for a skip and for a failure.
    """

    mode: str
    state: str
    message: str = ""

    @property
    def successful(self) -> bool:
        return self.state == "success"

    def __bool__(self) -> bool:
        return self.successful


def run_check(
    r,
    org: str,
    sup: str,
    table_name: str,
    mode: str,
    dqc,
    cooldown_sec: int,
) -> CheckRunOutcome:
    """
    Run one quality check with lock + cooldown protection.

    *mode* is ``"quick"``, ``"deep"`` or ``"custom"``. A success keeps the
    table's next check away for *cooldown_sec* seconds; 0 leaves no cooldown
    behind, for a run an operator asks for. Any cooldown already set still
    skips the run, whichever mode set it.

    Returns a :class:`CheckRunOutcome`: skipped while a cooldown is active or
    another check holds the table's running lock; failed when the check
    raises, and, before anything runs, when *cooldown_sec* is not a
    non-negative integer; success otherwise. A check raises when its schema
    read, one of its statements or the write of its result fails, so a
    success has recorded its result.
    """
    if type(cooldown_sec) is not int or cooldown_sec < 0:
        logger.error(
            f"[dq-scheduler] Not running {mode} check for {table_name}: "
            f"cooldown_sec must be a non-negative integer, got {cooldown_sec!r}"
        )
        return CheckRunOutcome(mode, "failed", "invalid cooldown")

    running_key = _running_key(org, sup, table_name)
    cooldown_key = _cooldown_key(org, sup, table_name)

    # ── Check cooldown ────────────────────────────────────────
    if r.exists(cooldown_key):
        ttl = r.ttl(cooldown_key)
        logger.debug(
            f"[dq-scheduler] Skipping {table_name} ({mode}): "
            f"cooldown active, {ttl}s remaining"
        )
        return CheckRunOutcome(mode, "skipped", "cooldown active")

    # ── Acquire lock (SET NX = only if not exists) ────────────
    # The value is a per-attempt token, not a timestamp, so the release below
    # can prove ownership.  A check that outruns DEFAULT_RUNNING_TTL_SECONDS
    # has its key expire and possibly re-acquired by another worker; an
    # unconditional DEL at that point would free somebody else's lock.
    running_token = uuid.uuid4().hex
    acquired = r.set(
        running_key,
        running_token,
        nx=True,                          # only set if key does not exist
        ex=DEFAULT_RUNNING_TTL_SECONDS,   # safety TTL in case of crash
    )
    if not acquired:
        logger.debug(
            f"[dq-scheduler] Skipping {table_name} ({mode}): "
            f"another check is already running"
        )
        return CheckRunOutcome(mode, "skipped", "another check is running")

    # ── Execute the check ─────────────────────────────────────
    try:
        logger.info(f"[dq-scheduler] Running {mode} check: {org}/{sup}/{table_name}")

        if mode == "deep":
            _run_deep_check(r, org, sup, table_name, dqc)
        elif mode == "custom":
            _run_custom_check(r, org, sup, table_name, dqc)
        else:
            _run_quick_check(r, org, sup, table_name, dqc)

        # ── Set cooldown ──────────────────────────────────────
        # Only for a positive one: Redis refuses EX 0, and the error used to
        # turn a check that had run into a failure.
        if cooldown_sec > 0:
            r.set(cooldown_key, _now_iso(), ex=cooldown_sec)
        return CheckRunOutcome(mode, "success")

    except Exception:
        logger.error(
            f"[dq-scheduler] {mode} check failed for {table_name}:\n"
            f"{traceback.format_exc()}"
        )
        return CheckRunOutcome(mode, "failed", "check failed")

    finally:
        # ── Release lock (only if we still own it) ────────────
        _release_running_lock(r, running_key, running_token)


# ──────────────────────────────────────────────────────────────────────
# Check execution
# ──────────────────────────────────────────────────────────────────────

def _table_fqn(sup: str, table_name: str) -> str:
    """The table as the checks' statements name it, both parts quoted.

    Unquoted, a SuperTable named with a hyphen -- ``medicare-example_dev_bronze``
    -- parsed as a subtraction, and every check on it failed.
    """
    from supertable.quality.checker import _quote
    return f"{_quote(sup)}.{_quote(table_name)}"


def _standing_rule_results(previous: Optional[Dict[str, Any]], table_name: str,
                           dqc) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """What the last custom check found that still stands: ``(rule_results,
    anomalies)`` of the rules that are still in force on the table."""
    previous = previous or {}
    results = previous.get("rule_results") or []
    found = [a for a in previous.get("anomalies") or []
             if a.get("check_id", "").startswith("R_")]
    if not (results or found):
        return [], []
    rules = dqc.ids_of_rules_in_force(table_name)
    return ([result for result in results if result.get("rule_id") in rules],
            [a for a in found if a["check_id"][len("R_"):] in rules])


def _run_quick_check(r, org: str, sup: str, table_name: str, dqc) -> None:
    """Execute a quick profile check for one table.

    The custom rules and the deep profile have schedules of their own. What
    they last found stays in the result, and in its status, until they run
    again: a quick check used to write a table with a violated critical rule
    ``ok``, and to drop the deep figures of every column.

    Raises when the schema read, the profile statement or the write of the
    result fails, so :func:`run_check` reports the run failed. These used to
    be logged and returned from, and the run counted as a success that had
    recorded nothing.
    """
    _check_start_ms = int(time.time() * 1000)

    from supertable.quality.checker import (
        build_quick_sql, parse_quick_result, build_custom_rule_sql,
        evaluate_custom_rule, compute_quality_score, is_profilable_column,
    )
    from supertable.quality.anomaly import detect_anomalies, detect_schema_drift
    from supertable.meta_reader import MetaReader
    from supertable.data_reader import DataReader, Status

    eff = dqc.get_effective_config(table_name)
    checks = eff.get("checks", {})

    # Get schema
    mr = MetaReader(super_name=sup, organization=org)
    schema_raw = mr.get_table_schema(table_name, PROFILER_ROLE)
    if not schema_raw or not schema_raw[0]:
        raise RuntimeError(f"No schema for {table_name}")
    schema_dict = schema_raw[0]
    # Exclude system columns the read view hides (__rowid__/__timestamp__)
    # plus _sys_ internals: profiling them builds SQL that cannot bind
    # against the read path and fails the whole quick check.
    columns = [(name, ctype) for name, ctype in schema_dict.items()
                if is_profilable_column(name)]

    # Build and execute quick SQL
    table_fqn = _table_fqn(sup, table_name)
    inc_col = eff.get("incremental_column")
    last_ts = None
    if inc_col and eff.get("scope") == "incremental":
        prev = dqc.get_latest(table_name)
        if prev:
            last_ts = prev.get("checked_at")

    sql = build_quick_sql(table_fqn, columns, inc_col, last_ts)

    dr = DataReader(super_name=sup, organization=org, query=sql)
    if dr.query_plan_manager:
        dr.query_plan_manager.source_type = "system"
    # Elevated on purpose, and unlike a rule this is safe to be.
    #
    # ``build_quick_sql`` is library-generated: the table is the one being
    # profiled, the columns come from that table's own schema, and no part
    # of it is caller-supplied SQL. Profiling *is* a whole-table
    # measurement — a null rate computed through one role's row filters
    # would be a wrong answer, not a safer one — so it reads unfiltered.
    #
    # The rule path below is the opposite case and runs as the role that
    # registered the rule. See _run_custom_rules.
    result_df, status, message = dr.execute(role_name=PROFILER_ROLE)
    # The reader answers a statement that fails with an empty frame and an
    # error status rather than raising. Its frames are polars, which has
    # neither ``.empty`` nor ``to_dict(orient=...)``: the pandas calls this
    # made raised on every run, and the run was logged and counted a success.
    if status != Status.OK:
        raise RuntimeError(f"Quick SQL failed for {table_name}: {message}")
    if result_df.is_empty():
        raise RuntimeError(f"Quick SQL returned no row for {table_name}")
    row = as_python(result_df, lambda frame: frame.row(0, named=True))

    parsed = parse_quick_result(row, columns)

    # Anomaly detection
    previous = dqc.stored_result(table_name)
    prev_parsed = previous.get("parsed") if previous else None
    anomalies = detect_anomalies(parsed, prev_parsed, checks)

    # Schema drift
    prev_schema = previous.get("schema") if previous else None
    if prev_schema:
        prev_schema_tuples = [tuple(s) for s in prev_schema]
        schema_anomalies = detect_schema_drift(columns, prev_schema_tuples, checks)
        anomalies.extend(schema_anomalies)

    # Custom rules run on their own schedule (custom_cron) — not during quick check
    rule_results, rule_anomalies = _standing_rule_results(previous, table_name, dqc)
    anomalies.extend(rule_anomalies)

    score = compute_quality_score(parsed.get("columns", {}), anomalies)

    n_warnings = sum(1 for a in anomalies if a.get("severity") == "warning")
    n_critical = sum(1 for a in anomalies if a.get("severity") == "critical")
    # The rules count as in _run_custom_check, which takes them out again.
    total_checks = len([c for c in checks.values() if c.get("enabled")]) + len(rule_results)
    passed = total_checks - n_warnings - n_critical

    latest = {
        "checked_at": _now_iso(),
        "check_type": "quick",
        "row_count": parsed.get("total", 0),
        "quality_score": score,
        "status": "critical" if n_critical > 0 else ("warning" if n_warnings > 0 else "ok"),
        "total_checks": total_checks,
        "passed": max(0, passed),
        "warnings": n_warnings,
        "critical": n_critical,
        "anomalies": anomalies,
        "rule_results": rule_results,
        "parsed": parsed,
        "schema": [list(c) for c in columns],
    }
    if previous and previous.get("custom_checked_at"):
        latest["custom_checked_at"] = previous["custom_checked_at"]

    # DQConfig's setters log a Redis error and return False.
    if not (dqc.set_latest(table_name, latest)
            and dqc.set_anomalies(table_name, anomalies)):
        raise RuntimeError(f"Could not record the quick check of {table_name}")

    for col_name, col_data in parsed.get("columns", {}).items():
        col_data["checked_at"] = latest["checked_at"]
        # The profile's own: the custom check does not write the columns, so a
        # rule that holds again would stay an issue of its column.
        col_issues = [a for a in anomalies
                      if a.get("column") == col_name and a not in rule_anomalies]
        col_data["status"] = "critical" if any(a["severity"] == "critical" for a in col_issues) \
            else ("warning" if col_issues else "ok")
        col_data["issues"] = [a.get("message", "") for a in col_issues]
        # col_data is the profile of this check and goes into its history row.
        stored = dqc.stored_result(table_name, col_name) or {}
        deep = {}
        if (stored.get("deep") or {}).get("category") == col_data.get("category"):
            deep = {key: stored.get(key) for key in ("deep", "deep_checked_at")}
        if not dqc.set_latest_column(table_name, col_name, {**col_data, **deep}):
            raise RuntimeError(
                f"Could not record the quick check of {table_name}.{col_name}"
            )

    logger.info(
        f"[dq-scheduler] Quick check done: {table_name} — "
        f"score={score}, anomalies={len(anomalies)}"
    )

    # ── Write to __data_quality__ history table ───────────────
    _check_elapsed_ms = int(time.time() * 1000) - _check_start_ms
    try:
        from supertable.quality.history import write_history, write_history_via_sql
        if not write_history(org, sup, table_name, "quick", latest, _check_elapsed_ms):
            write_history_via_sql(org, sup, table_name, "quick", latest, _check_elapsed_ms)
    except Exception as e:
        logger.debug(f"[dq-scheduler] History write skipped for {table_name}: {e}")


def _run_deep_check(r, org: str, sup: str, table_name: str, dqc) -> None:
    """Execute deep profile checks for enabled columns.

    Raises when the schema read fails, and, once every other column has been
    profiled and recorded, when a column's statement or the write of its
    result failed; the history row is written only for a run with no failed
    column.
    """
    _deep_start_ms = int(time.time() * 1000)

    from supertable.quality.checker import (
        build_deep_string_sql, build_deep_numeric_sql, _col_category,
        is_profilable_column,
    )
    from supertable.meta_reader import MetaReader
    from supertable.data_reader import DataReader, Status

    eff = dqc.get_effective_config(table_name)
    checks = eff.get("checks", {})
    deep_enabled = any(v.get("enabled") for k, v in checks.items() if k.startswith("D"))
    if not deep_enabled:
        return

    mr = MetaReader(super_name=sup, organization=org)
    schema_raw = mr.get_table_schema(table_name, PROFILER_ROLE)
    if not schema_raw or not schema_raw[0]:
        raise RuntimeError(f"No schema for {table_name}")
    schema_dict = schema_raw[0]

    table_fqn = _table_fqn(sup, table_name)
    failed_columns = []
    profiles = {}

    for col_name, col_type in schema_dict.items():
        if not is_profilable_column(col_name):
            continue

        cat = _col_category(col_type)
        if cat == "numeric":
            sql = build_deep_numeric_sql(table_fqn, col_name)
        elif cat == "string":
            sql = build_deep_string_sql(table_fqn, col_name)
        else:
            continue

        try:
            dr = DataReader(super_name=sup, organization=org, query=sql)
            if dr.query_plan_manager:
                dr.query_plan_manager.source_type = "system"
            result_df, status, message = dr.execute(role_name=PROFILER_ROLE)
            if status != Status.OK:
                raise RuntimeError(f"Deep SQL failed: {message}")
            if result_df.is_empty():
                raise RuntimeError("Deep SQL returned no row")
            deep_result = as_python(result_df, lambda frame: frame.row(0, named=True))
            deep_result["check_type"] = "deep"
            deep_result["checked_at"] = _now_iso()
            deep_result["column_name"] = col_name
            deep_result["column_type"] = col_type
            deep_result["category"] = cat

            existing = dqc.stored_result(table_name, col_name) or {}
            existing["deep"] = deep_result
            existing["deep_checked_at"] = deep_result["checked_at"]
            if not dqc.set_latest_column(table_name, col_name, existing):
                raise RuntimeError("Could not record the deep result")
            profiles[col_name] = {"column_type": col_type, "category": cat, "deep": deep_result}

        except Exception as e:
            logger.warning(f"[dq-scheduler] Deep check failed for {table_name}.{col_name}: {e}")
            failed_columns.append(col_name)

    if failed_columns:
        raise RuntimeError(
            f"Deep check failed for {len(failed_columns)} column(s) of "
            f"{table_name}: {', '.join(failed_columns)}"
        )

    logger.info(f"[dq-scheduler] Deep check done: {table_name}")

    # ── Write to __data_quality__ history table ───────────────
    _deep_elapsed_ms = int(time.time() * 1000) - _deep_start_ms
    try:
        from supertable.quality.history import write_history, write_history_via_sql
        # Build a minimal latest-like dict for the deep check history row
        deep_latest = {
            "checked_at": _now_iso(),
            "check_type": "deep",
            "quality_score": 0,
            "status": "ok",
            "row_count": 0,
            "total_checks": 0,
            "passed": 0,
            "warnings": 0,
            "critical": 0,
            "anomalies": [],
            "rule_results": [],
            "parsed": {"total": 0, "columns": profiles},
        }
        # Merge with existing quick check latest for context
        existing_latest = dqc.get_latest(table_name)
        if existing_latest:
            deep_latest["quality_score"] = existing_latest.get("quality_score", 0)
            deep_latest["status"] = existing_latest.get("status", "ok")
            deep_latest["row_count"] = existing_latest.get("row_count", 0)
        if not write_history(org, sup, table_name, "deep", deep_latest, _deep_elapsed_ms):
            write_history_via_sql(org, sup, table_name, "deep", deep_latest, _deep_elapsed_ms)
    except Exception as e:
        logger.debug(f"[dq-scheduler] History write skipped for deep {table_name}: {e}")


def _run_custom_check(r, org: str, sup: str, table_name: str, dqc) -> None:
    """Execute custom rules for one table on their own schedule.

    Runs all enabled custom rules, evaluates results, merges into the
    existing latest (from Redis), recomputes score, and stores back.

    Raises, before anything is recorded, at the first rule that cannot run or
    whose result cannot be evaluated, and when the write of the result fails.
    The counts cover the rules that ran: one skipped for having no recorded
    role, or for building no SQL, is not counted as passed.
    """
    _custom_start_ms = int(time.time() * 1000)

    from supertable.quality.checker import (
        build_custom_rule_sql, evaluate_custom_rule, compute_quality_score,
    )
    from supertable.data_reader import DataReader, Status

    custom_rules = dqc.list_rules_for_table(table_name)
    if not custom_rules:
        return

    table_fqn = _table_fqn(sup, table_name)
    rule_results = []
    rule_anomalies = []

    for rule in custom_rules:
        rule_sql = build_custom_rule_sql(rule, table_fqn)
        if not rule_sql:
            continue

        # Execute as the role that registered the rule, never as superadmin.
        #
        # A rule is caller-supplied SQL — ``custom_sql`` is passed through
        # verbatim — so running it elevated meant whoever could register a
        # rule read any table with every row filter, column mask and table
        # grant bypassed, and had the rows published to ``latest:{table}``
        # and the DQ history table where they could read them back. Running
        # it as the registering role bounds a rule by the same grants its
        # author has everywhere else.
        #
        # A rule with no recorded role is SKIPPED rather than run elevated.
        # Those predate the role being stamped on rules, so there is no way
        # to tell whose authority they carry — and "unknown" must not resolve
        # to "unrestricted". Re-saving one through ``update_rule`` stamps the
        # current actor and revives it.
        rule_role = rule.get("created_by_role")
        if not rule_role:
            logger.warning(
                "[dq-scheduler] rule %s has no created_by_role and will not "
                "run; re-save it to record the role it executes as",
                rule.get("rule_id"),
            )
            continue

        try:
            dr = DataReader(super_name=sup, organization=org, query=rule_sql)
            if dr.query_plan_manager:
                dr.query_plan_manager.source_type = "system"
            r_df, status, message = dr.execute(role_name=rule_role)
            if status != Status.OK:
                raise RuntimeError(message)
            r_result = as_python(r_df, type(r_df).to_dicts)
            eval_result = evaluate_custom_rule(rule, r_result)
            rule_results.append({
                "rule_id": rule["rule_id"],
                "rule_type": rule["rule_type"],
                "description": rule.get("description", ""),
                **eval_result,
            })
            if eval_result["status"] != "ok":
                rule_anomalies.append({
                    "check_id": f"R_{rule['rule_id']}",
                    "check_name": f"Custom: {rule.get('description', rule['rule_type'])}",
                    "column": rule.get("column_name"),
                    "severity": rule.get("severity", "warning"),
                    "message": eval_result.get("detail", ""),
                    "value": eval_result.get("value"),
                    "detected_at": _now_iso(),
                })
        except Exception as e:
            # A rule that could not run used to be logged and skipped, and
            # still counted as passed. A failed statement comes back as an
            # empty frame with an error status, so a rule on a missing column,
            # read as no rows, passed as well.
            raise RuntimeError(f"Custom rule {rule['rule_id']} could not run") from e

    # ── Merge into existing latest ────────────────────────────
    existing = dqc.stored_result(table_name) or {}
    existing_parsed = existing.get("parsed", {"total": 0, "columns": {}})

    # Combine: keep built-in anomalies, replace custom rule anomalies
    builtin_anomalies = [a for a in existing.get("anomalies", [])
                         if not (a.get("check_id", "").startswith("R_"))]
    all_anomalies = builtin_anomalies + rule_anomalies

    # Recompute score with combined anomalies
    score = compute_quality_score(existing_parsed.get("columns", {}), all_anomalies)

    n_warnings = sum(1 for a in all_anomalies if a.get("severity") == "warning")
    n_critical = sum(1 for a in all_anomalies if a.get("severity") == "critical")
    builtin_count = existing.get("total_checks", 0) - len(existing.get("rule_results", []))
    total_checks = max(0, builtin_count) + len(rule_results)
    passed = total_checks - n_warnings - n_critical

    # Update the latest record in place
    existing.update({
        "quality_score": score,
        "status": "critical" if n_critical > 0 else ("warning" if n_warnings > 0 else "ok"),
        "total_checks": total_checks,
        "passed": max(0, passed),
        "warnings": n_warnings,
        "critical": n_critical,
        "anomalies": all_anomalies,
        "rule_results": rule_results,
        "custom_checked_at": _now_iso(),
    })

    if not (dqc.set_latest(table_name, existing)
            and dqc.set_anomalies(table_name, all_anomalies)):
        raise RuntimeError(f"Could not record the custom rules of {table_name}")

    logger.info(
        f"[dq-scheduler] Custom rules check done: {table_name} — "
        f"{len(custom_rules)} rules, {len(rule_anomalies)} issues, score={score}"
    )

    # ── Write to __data_quality__ history table ───────────────
    _custom_elapsed_ms = int(time.time() * 1000) - _custom_start_ms
    try:
        from supertable.quality.history import write_history, write_history_via_sql
        if not write_history(org, sup, table_name, "custom", existing, _custom_elapsed_ms):
            write_history_via_sql(org, sup, table_name, "custom", existing, _custom_elapsed_ms)
    except Exception as e:
        logger.debug(f"[dq-scheduler] History write skipped for custom {table_name}: {e}")


# ──────────────────────────────────────────────────────────────────────
# Redis key helpers
# ──────────────────────────────────────────────────────────────────────

from supertable import redis_keys as RK


def _pending_key(org: str, sup: str, table: str) -> str:
    return RK.quality_table_key(org, sup, "pending", table)


def _running_key(org: str, sup: str, table: str) -> str:
    return RK.quality_table_key(org, sup, "running", table)


def _cooldown_key(org: str, sup: str, table: str) -> str:
    return RK.quality_table_key(org, sup, "cooldown", table)


# ──────────────────────────────────────────────────────────────────────
# General helpers
# ──────────────────────────────────────────────────────────────────────

def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _discover_dq_pairs(r) -> List[Tuple[str, str]]:
    """Find all org:sup pairs that have root meta keys."""
    from supertable import redis_keys as RK
    pairs = []
    try:
        cursor = 0
        while True:
            cursor, keys = r.scan(
                cursor=cursor,
                match=RK.meta_root_pattern_all_orgs(),
                count=500,
            )
            for key in keys:
                k = key if isinstance(key, str) else key.decode("utf-8")
                parsed = RK.parse_lake_key(k)
                if parsed is not None:
                    pairs.append(parsed)
            if cursor == 0:
                break
    except Exception as e:
        logger.warning(f"[dq-scheduler] discover pairs failed: {e}")
    return list(set(pairs))


def _list_tables(r, org: str, sup: str) -> List[str]:
    """List all table names for an org:sup."""
    from supertable import redis_keys as RK
    tables = []
    try:
        pattern = RK.meta_leaf_pattern(org, sup)
        cursor = 0
        while True:
            cursor, keys = r.scan(cursor=cursor, match=pattern, count=1000)
            for key in keys:
                k = key if isinstance(key, str) else key.decode("utf-8")
                simple = k.rsplit("meta:leaf:doc:", 1)[-1]
                if simple and not simple.startswith("__"):
                    tables.append(simple)
            if cursor == 0:
                break
    except Exception as e:
        logger.warning(f"[dq-scheduler] list_tables failed: {e}")
    return sorted(set(tables))


def _cron_to_seconds(cron_expr: str) -> int:
    """
    Simplified cron-to-interval converter.
    Handles common patterns: */N hours, daily, etc.
    Falls back to 4 hours for complex expressions.
    """
    parts = cron_expr.strip().split()
    if len(parts) != 5:
        return 4 * 3600

    minute, hour, dom, month, dow = parts

    if hour.startswith("*/"):
        try:
            return int(hour[2:]) * 3600
        except ValueError:
            pass

    if minute.startswith("*/"):
        try:
            return int(minute[2:]) * 60
        except ValueError:
            pass

    if dom == "*" and month == "*" and dow == "*" and not hour.startswith("*"):
        return 24 * 3600

    if hour == "*/1":
        return 3600

    return 4 * 3600

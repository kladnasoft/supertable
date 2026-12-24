# route: supertable.quality.config
# supertable/quality/config.py
"""
Redis-backed configuration for Data Quality checks.

Key layout (under supertable:{org}:lakes:{sup}:quality:):

  config:__global__             — default check toggles + thresholds
  config:{table}                — per-table overrides
  rules:index                   — SET of custom rule IDs
  rules:doc:{rule_id}           — HASH per custom rule
  schedule                      — global schedule config
  schedule:{table}              — per-table schedule override
  latest:{table}                — last run summary (fast UI cache)
  latest:{table}:{column}       — last column-level result
  anomalies:{table}             — active anomalies list

The prefix is centralised in ``supertable.redis_keys.quality_prefix``.
"""
from __future__ import annotations

import json
import time
import uuid
import logging
from copy import deepcopy
from typing import Any, Dict, List, Optional

import redis

logger = logging.getLogger(__name__)


def _now_iso() -> str:
    from datetime import datetime, timezone
    return datetime.now(timezone.utc).isoformat()


def _now_ms() -> int:
    return int(time.time() * 1000)


# ──────────────────────────────────────────────────────────────────────
# Key helpers
# ──────────────────────────────────────────────────────────────────────

from supertable import redis_keys as RK


def _dq_key(org: str, sup: str, *parts: str) -> str:
    return RK.quality_doc(org, sup, *parts)


# ──────────────────────────────────────────────────────────────────────
# Default built-in check definitions
# ──────────────────────────────────────────────────────────────────────

#: Every built-in check ships **disabled**.  Profiling a lake costs a scan, so
#: an organization that has never opened the Data Quality page must not have
#: work scheduled on its behalf — an operator opts in per check.  This mirrors
#: the schedule document, whose ``enabled`` also defaults to ``False``.
BUILTIN_CHECKS: Dict[str, Dict[str, Any]] = {
    # Table-level
    "T1": {"name": "Row count delta",       "level": "table",  "group": "quick", "enabled": False, "threshold": 30,   "unit": "%",     "description": "Alert when row count changes by more than threshold %"},
    "T2": {"name": "Freshness",             "level": "table",  "group": "quick", "enabled": False, "threshold": 24,   "unit": "hours", "description": "Alert when table not updated within threshold hours"},
    "T3": {"name": "Schema drift",          "level": "table",  "group": "quick", "enabled": False, "threshold": None, "unit": None,    "description": "Alert on any column addition, removal, or type change"},
    "T5": {"name": "Table size trend",      "level": "table",  "group": "quick", "enabled": False, "threshold": 50,   "unit": "%",     "description": "Alert when storage size changes by more than threshold %"},
    # Column-level quick
    "C1": {"name": "NULL rate",             "level": "column", "group": "quick", "enabled": False, "threshold": 5,    "unit": "pp",    "description": "Alert when NULL rate spikes by more than threshold percentage points"},
    "C2": {"name": "Distinct count shift",  "level": "column", "group": "quick", "enabled": False, "threshold": 50,   "unit": "%",     "description": "Alert when distinct value count changes by more than threshold %"},
    "C3": {"name": "Min/Max breach",        "level": "column", "group": "quick", "enabled": False, "threshold": None, "unit": None,    "description": "Alert when values exceed previously observed min/max boundaries"},
    "C4": {"name": "Uniqueness ratio",      "level": "column", "group": "quick", "enabled": False, "threshold": None, "unit": None,    "description": "Track uniqueness ratio trend (distinct / non-null)"},
    "C5": {"name": "Zero/negative rate",    "level": "column", "group": "quick", "enabled": False, "threshold": 5,    "unit": "pp",    "description": "Alert when zero or negative value rate spikes (numeric columns)"},
    "C6": {"name": "Mean + Stddev drift",   "level": "column", "group": "quick", "enabled": False, "threshold": 2.0,  "unit": "σ",     "description": "Alert when mean drifts beyond threshold standard deviations"},
    # Column-level deep
    "D1": {"name": "String length stats",   "level": "column", "group": "deep",  "enabled": False, "threshold": None, "unit": None,    "description": "Track avg/min/max/median string length over time"},
    "D2": {"name": "Shannon entropy",       "level": "column", "group": "deep",  "enabled": False, "threshold": 20,   "unit": "%",     "description": "Alert when entropy changes by more than threshold %"},
    "D3": {"name": "Top N values shift",    "level": "column", "group": "deep",  "enabled": False, "threshold": None, "unit": None,    "description": "Track top 10 most frequent values and their coverage"},
    "D4": {"name": "Histogram",             "level": "column", "group": "deep",  "enabled": False, "threshold": None, "unit": None,    "description": "Track value distribution in 10 equal-frequency buckets"},
    "D5": {"name": "Percentiles (IQR)",     "level": "column", "group": "deep",  "enabled": False, "threshold": 30,   "unit": "%",     "description": "Alert when IQR changes by more than threshold % (numeric)"},
    "D7": {"name": "Placeholder rate",      "level": "column", "group": "deep",  "enabled": False, "threshold": 10,   "unit": "%",     "description": "Alert when placeholder values (n/a, unknown, etc.) exceed threshold %"},
}


class DQConfig:
    """
    CRUD operations for Data Quality configuration stored in Redis.
    """

    def __init__(self, r: redis.Redis, org: str, sup: str,
                 actor_role_name: Optional[str] = None):
        """
        ``actor_role_name`` is the role on whose authority rules are written.
        Required to create, update or delete a rule; unnecessary to read one,
        because the scheduler reads them on a background thread with no actor.

        A rule is not inert configuration. It is SQL that the scheduler later
        executes, so whoever can register one chooses what gets read — which
        is why writing a rule needs authority over the table the rule names,
        and why the role that registered it is recorded and re-used at
        execution time (see :meth:`create_rule`).
        """
        self.r = r
        self.org = org
        self.sup = sup
        self._actor_role_name = actor_role_name

    # ── Key shortcuts ─────────────────────────────────────────────────

    def _key(self, *parts: str) -> str:
        return _dq_key(self.org, self.sup, *parts)

    # ── Authorisation ─────────────────────────────────────────────────

    def _require_table_authority(self, table_name: str, action: str) -> str:
        """Demand WRITE on *table_name* from this instance's actor.

        WRITE rather than META: a rule changes what the lake *does* — the
        scheduler runs its SQL and publishes the results — so it belongs with
        the other per-table configuration (``configure_table`` is WRITE too),
        not with reading a schema.

        A rule targeting ``"*"`` runs against every table, so it needs the
        wildcard grant. That falls out of passing the name through: the table
        map is checked with ``get(name) or get("*")``.

        Returns the validated actor role name, which the caller records on
        the rule so the scheduler can execute it as that role instead of as
        superadmin.
        """
        if not self._actor_role_name:
            raise PermissionError(
                f"Cannot {action}: no actor role was supplied. Construct "
                f"DQConfig(..., actor_role_name=<role>) with a role holding "
                f"WRITE on the table the rule targets."
            )
        # Local import: the quality package is optional and must not drag the
        # RBAC layer in at module import time.
        from supertable.rbac.access_control import check_write_access

        check_write_access(
            super_name=self.sup,
            organization=self.org,
            role_name=self._actor_role_name,
            table_name=table_name or "*",
        )
        return self._actor_role_name

    # ── Global config ─────────────────────────────────────────────────

    def get_global_config(self) -> Dict[str, Any]:
        """Return global check config.  Falls back to BUILTIN_CHECKS defaults."""
        try:
            raw = self.r.get(self._key("config", "__global__"))
            if raw:
                return json.loads(raw)
        except Exception as e:
            logger.error(f"[dq-config] get_global_config error: {e}")
        # Return defaults
        return {
            "checks": {cid: {"enabled": c["enabled"], "threshold": c["threshold"]}
                        for cid, c in BUILTIN_CHECKS.items()},
        }

    def set_global_config(self, config: Dict[str, Any], updated_by: str = "") -> bool:
        self._require_table_authority("*", "change global quality configuration")
        try:
            config["updated_by"] = updated_by
            config["updated_at"] = _now_iso()
            self.r.set(self._key("config", "__global__"), json.dumps(config, default=str))
            return True
        except Exception as e:
            logger.error(f"[dq-config] set_global_config error: {e}")
            return False

    # ── Per-table config ──────────────────────────────────────────────

    def get_table_config(self, table: str) -> Optional[Dict[str, Any]]:
        try:
            raw = self.r.get(self._key("config", table))
            if raw:
                return json.loads(raw)
        except Exception as e:
            logger.error(f"[dq-config] get_table_config error: {e}")
        return None

    def set_table_config(self, table: str, config: Dict[str, Any], updated_by: str = "") -> bool:
        self._require_table_authority(table, "change table quality configuration")
        try:
            config["updated_by"] = updated_by
            config["updated_at"] = _now_iso()
            self.r.set(self._key("config", table), json.dumps(config, default=str))
            return True
        except Exception as e:
            logger.error(f"[dq-config] set_table_config error: {e}")
            return False

    def delete_table_config(self, table: str) -> bool:
        self._require_table_authority(table, "delete table quality configuration")
        try:
            self.r.delete(self._key("config", table))
            return True
        except Exception as e:
            logger.error(f"[dq-config] delete_table_config error: {e}")
            return False

    def get_effective_config(self, table: str) -> Dict[str, Any]:
        """Merge global defaults with table-specific overrides."""
        g = self.get_global_config()
        t = self.get_table_config(table)
        if not t:
            return g
        merged = deepcopy(g)
        # Merge check overrides
        for cid, overrides in (t.get("checks") or {}).items():
            if cid in merged.get("checks", {}):
                merged["checks"][cid].update(overrides)
            else:
                merged["checks"][cid] = overrides
        # Merge top-level fields
        for field in ("scope", "incremental_column"):
            if field in t:
                merged[field] = t[field]
        return merged

    # ── Custom rules ──────────────────────────────────────────────────

    def _read_rules(self) -> List[Dict[str, Any]]:
        rule_ids = self.r.smembers(self._key("rules", "index")) or set()
        rules = []
        for rid_raw in rule_ids:
            rid = rid_raw if isinstance(rid_raw, str) else rid_raw.decode("utf-8")
            raw = self.r.get(self._key("rules", "doc", rid))
            if raw:
                rules.append(json.loads(raw))
        return sorted(rules, key=lambda x: x.get("created_at", ""))

    def list_rules(self) -> List[Dict[str, Any]]:
        try:
            return self._read_rules()
        except Exception as e:
            logger.error(f"[dq-config] list_rules error: {e}")
            return []

    def get_rule(self, rule_id: str) -> Optional[Dict[str, Any]]:
        try:
            raw = self.r.get(self._key("rules", "doc", rule_id))
            if raw:
                return json.loads(raw)
        except Exception as e:
            logger.error(f"[dq-config] get_rule error: {e}")
        return None

    def create_rule(self, rule: Dict[str, Any], created_by: str = "") -> Dict[str, Any]:
        """Register a rule. Requires WRITE on the table it targets.

        A rule that already has the given ``rule_id`` is replaced, which takes
        WRITE on the table that one targets as well: ``update_rule`` and
        ``delete_rule`` ask for it, and a role with WRITE on ``public`` alone
        used to remove the rule that guards ``salaries`` by creating one for
        ``public`` under its id.

        The actor role is stamped onto the rule as ``created_by_role``, and
        the scheduler executes the rule's SQL **as that role**. This is the
        whole of the fix for the escalation: a rule used to run as
        ``superadmin``, so ``{"rule_type": "custom_sql", "sql": "SELECT * FROM
        salaries"}`` was read with every row filter, column mask and table
        grant bypassed, and the rows were then published to
        ``latest:{table}`` and the DQ history table where the author could
        read them.

        Running as the registering role bounds a rule by the same grants its
        author has everywhere else. Legitimate cross-table rules (referential
        integrity, say) still work — they are simply bounded — which is why
        this is an identity fix rather than a restriction on the SQL.

        Writes fail loudly. The Redis error used to be logged and swallowed,
        so a rule that never persisted was still returned to the caller as
        though it had.
        """
        table_name = rule.get("table_name") or "*"
        actor = self._require_table_authority(table_name, "create a quality rule")

        rule_id = rule.get("rule_id") or f"rule_{uuid.uuid4().hex[:8]}"
        rule["rule_id"] = rule_id
        rule.setdefault("enabled", True)
        rule.setdefault("severity", "warning")
        rule["created_by"] = created_by
        rule["created_by_role"] = actor
        rule["created_at"] = _now_iso()
        try:
            key, document = self._key("rules", "doc", rule_id), json.dumps(rule, default=str)
            if not self.r.set(key, document, nx=True):
                self._replace_rule(key, document)
            self.r.sadd(self._key("rules", "index"), rule_id)
        except PermissionError:
            raise
        except Exception as e:
            logger.error(f"[dq-config] create_rule error: {e}")
            raise
        return rule

    def _replace_rule(self, key: str, document: str) -> None:
        """Put *document* in the place of the rule at *key*, as that rule was
        when WRITE on its table was asked for."""
        with self.r.pipeline() as pipe:
            while True:
                try:
                    pipe.watch(key)
                    stored = pipe.get(key)
                    if stored:
                        self._require_table_authority(
                            json.loads(stored).get("table_name") or "*", "replace a quality rule")
                    pipe.multi()
                    pipe.set(key, document)
                    pipe.execute()
                    return
                except redis.WatchError:
                    continue

    def update_rule(self, rule_id: str, updates: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Update a rule. Requires WRITE on both the old and new target table.

        Both, because ``table_name`` is updatable: checking only the new one
        would let a role with WRITE on ``public`` retarget a rule that runs
        against ``salaries``, and checking only the old one would let it aim
        an existing rule at a table it has no grant on.

        ``created_by_role`` is re-stamped to the actor making the change —
        the rule now runs on *this* caller's authority, not the original
        author's, so editing a rule cannot borrow someone else's reach.
        """
        existing = self.get_rule(rule_id)
        if not existing:
            return None

        old_table = existing.get("table_name") or "*"
        new_table = updates.get("table_name", old_table) or "*"
        actor = self._require_table_authority(old_table, "update a quality rule")
        if new_table != old_table:
            self._require_table_authority(new_table, "retarget a quality rule")

        existing.update(updates)
        existing["created_by_role"] = actor
        existing["updated_at"] = _now_iso()
        try:
            self.r.set(self._key("rules", "doc", rule_id), json.dumps(existing, default=str))
        except Exception as e:
            logger.error(f"[dq-config] update_rule error: {e}")
            raise
        return existing

    def delete_rule(self, rule_id: str) -> bool:
        """Delete a rule. Requires WRITE on the table it targets.

        A missing rule is authorised against ``"*"``, so a narrowly-granted
        role cannot probe which rule ids exist.
        """
        existing = self.get_rule(rule_id)
        table_name = (existing or {}).get("table_name") or "*"
        self._require_table_authority(table_name, "delete a quality rule")
        try:
            self.r.delete(self._key("rules", "doc", rule_id))
            self.r.srem(self._key("rules", "index"), rule_id)
            return True
        except Exception as e:
            logger.error(f"[dq-config] delete_rule error: {e}")
            return False

    @staticmethod
    def _in_force(rules: List[Dict[str, Any]], table: str) -> List[Dict[str, Any]]:
        return [r for r in rules
                if r.get("enabled") and r.get("table_name") in (table, "*")]

    def list_rules_for_table(self, table: str) -> List[Dict[str, Any]]:
        return self._in_force(self.list_rules(), table)

    def stored_result(self, table: str, *column: str) -> Optional[Dict[str, Any]]:
        """The stored result of *table*, or of one *column* of it, for a check
        that writes it again with its own part changed. A Redis error is raised:
        the getters log it and answer None, and the parts of the other checks
        would then be written away."""
        raw = self.r.get(self._key("latest", table, *column))
        return json.loads(raw) if raw else None

    def ids_of_rules_in_force(self, table: str) -> set:
        """The rules that apply to *table*. A Redis error is raised: "no rule"
        would drop what they found."""
        return {r.get("rule_id") for r in self._in_force(self._read_rules(), table)}

    # ── Schedule config ───────────────────────────────────────────────

    def get_schedule(self) -> Dict[str, Any]:
        try:
            raw = self.r.get(self._key("schedule"))
            if raw:
                return json.loads(raw)
        except Exception as e:
            logger.error(f"[dq-config] get_schedule error: {e}")
        return {
            "quick_cron": "0 */4 * * *",
            "deep_cron": "0 2 * * *",
            "custom_cron": "0 */6 * * *",
            "post_ingest": True,
            "post_ingest_quick": True,
            "post_ingest_custom": True,
            "post_ingest_deep": False,
            # Automatic profiling is opt-in: an unconfigured lake must not put
            # work on the write path.  The cron/mode presets above stay ready
            # so enabling the schedule is the only step an operator needs.
            "enabled": False,
        }

    def set_schedule(self, schedule: Dict[str, Any]) -> bool:
        self._require_table_authority("*", "change the global quality schedule")
        try:
            schedule["updated_at"] = _now_iso()
            self.r.set(self._key("schedule"), json.dumps(schedule, default=str))
        except Exception as e:
            logger.error(f"[dq-config] set_schedule error: {e}")
            return False

        # The ingest producer remembers "quality is off" to keep the write path
        # free of a Redis read.  Enabling a schedule must not wait for that memo
        # to expire, so drop it now — after the store succeeded, and without
        # letting a failure here report the stored schedule as unwritten.
        try:
            from supertable.quality.scheduler import forget_disabled_memo
            forget_disabled_memo()
        except Exception as e:
            logger.warning(f"[dq-config] could not clear the disabled memo: {e}")
        return True

    def get_table_schedule(self, table: str) -> Optional[Dict[str, Any]]:
        try:
            raw = self.r.get(self._key("schedule", table))
            if raw:
                return json.loads(raw)
        except Exception as e:
            logger.error(f"[dq-config] get_table_schedule error: {e}")
        return None

    def set_table_schedule(self, table: str, schedule: Dict[str, Any]) -> bool:
        self._require_table_authority(table, "change a table quality schedule")
        try:
            schedule["updated_at"] = _now_iso()
            self.r.set(self._key("schedule", table), json.dumps(schedule, default=str))
            return True
        except Exception as e:
            logger.error(f"[dq-config] set_table_schedule error: {e}")
            return False

    def delete_table_schedule(self, table: str) -> bool:
        """Remove a per-table schedule override (reverts to global)."""
        self._require_table_authority(table, "delete a table quality schedule")
        try:
            self.r.delete(self._key("schedule", table))
            return True
        except Exception as e:
            logger.error(f"[dq-config] delete_table_schedule error: {e}")
            return False

    def get_all_table_schedules(self) -> Dict[str, Dict[str, Any]]:
        """Scan all dq:schedule:{table} keys and return {table_name: schedule}."""
        results = {}
        try:
            prefix = self._key("schedule") + ":"
            cursor = 0
            keys_found = []
            while True:
                cursor, keys = self.r.scan(cursor=cursor, match=prefix + "*", count=500)
                keys_found.extend(keys)
                if cursor == 0:
                    break
            if keys_found:
                pipe = self.r.pipeline(transaction=False)
                for key in keys_found:
                    pipe.get(key)
                values = pipe.execute()
                for key, raw in zip(keys_found, values):
                    k = key if isinstance(key, str) else key.decode("utf-8")
                    suffix = k[len(prefix):]
                    if raw:
                        results[suffix] = json.loads(raw)
        except Exception as e:
            logger.error(f"[dq-config] get_all_table_schedules error: {e}")
        return results

    # ── Latest results (fast UI cache) ────────────────────────────────

    def get_latest(self, table: str) -> Optional[Dict[str, Any]]:
        try:
            raw = self.r.get(self._key("latest", table))
            if raw:
                return json.loads(raw)
        except Exception as e:
            logger.error(f"[dq-config] get_latest error: {e}")
        return None

    def set_latest(self, table: str, result: Dict[str, Any]) -> bool:
        try:
            self.r.set(self._key("latest", table), json.dumps(result, default=str))
            return True
        except Exception as e:
            logger.error(f"[dq-config] set_latest error: {e}")
            return False

    def get_latest_column(self, table: str, column: str) -> Optional[Dict[str, Any]]:
        try:
            raw = self.r.get(self._key("latest", table, column))
            if raw:
                return json.loads(raw)
        except Exception as e:
            logger.error(f"[dq-config] get_latest_column error: {e}")
        return None

    def set_latest_column(self, table: str, column: str, result: Dict[str, Any]) -> bool:
        try:
            self.r.set(self._key("latest", table, column), json.dumps(result, default=str))
            return True
        except Exception as e:
            logger.error(f"[dq-config] set_latest_column error: {e}")
            return False

    def get_anomalies(self, table: str) -> List[Dict[str, Any]]:
        try:
            raw = self.r.get(self._key("anomalies", table))
            if raw:
                return json.loads(raw)
        except Exception as e:
            logger.error(f"[dq-config] get_anomalies error: {e}")
        return []

    def set_anomalies(self, table: str, anomalies: List[Dict[str, Any]]) -> bool:
        try:
            self.r.set(self._key("anomalies", table), json.dumps(anomalies, default=str))
            return True
        except Exception as e:
            logger.error(f"[dq-config] set_anomalies error: {e}")
            return False

    # ── Bulk listing (for overview page) ──────────────────────────────

    def get_all_latest(self) -> Dict[str, Dict[str, Any]]:
        """Scan all dq:latest:{table} keys and return {table_name: latest_result}."""
        results = {}
        try:
            prefix = self._key("latest") + ":"
            cursor = 0
            table_keys = []  # (redis_key, table_name)
            while True:
                cursor, keys = self.r.scan(cursor=cursor, match=prefix + "*", count=500)
                for key in keys:
                    k = key if isinstance(key, str) else key.decode("utf-8")
                    # Only table-level keys (no column sub-keys)
                    suffix = k[len(prefix):]
                    if ":" not in suffix:
                        table_keys.append((key, suffix))
                if cursor == 0:
                    break
            # Batch fetch with pipeline instead of N individual GETs
            if table_keys:
                pipe = self.r.pipeline(transaction=False)
                for rkey, _ in table_keys:
                    pipe.get(rkey)
                values = pipe.execute()
                for (_, table_name), raw in zip(table_keys, values):
                    if raw:
                        results[table_name] = json.loads(raw)
        except Exception as e:
            logger.error(f"[dq-config] get_all_latest error: {e}")
        return results

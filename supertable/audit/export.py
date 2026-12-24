# route: supertable.audit.export
"""
Audit log export for compliance reporting.

Provides structured exports aligned to:
  - DORA RTS/ITS incident reporting templates
  - SOC 2 Trust Services Criteria evidence packages

Output formats: JSON-lines, CSV.

Full implementation: Phase 7.

Compliance: DORA Art. 11, 19; SOC 2 CC7.3.
"""
from __future__ import annotations

import csv
import io
import json
import logging
from typing import Any, Dict, List, Optional

from supertable.audit.events import AuditEvent

logger = logging.getLogger(__name__)

# Most events one query of an export returns.
EXPORT_LIMIT = 50_000


class AuditExportIncomplete(RuntimeError):
    """The export was refused because it would not hold every event."""


def _all_events(organization: str, what: str, limit: int, **query: Any) -> List[Dict[str, Any]]:
    """Every event of the query, from both tiers, or an error: an evidence
    file does not show that something is missing from it."""
    from supertable.audit.reader import query_audit_log

    # One more than allowed, to tell "exactly the limit" from "cut at it".
    events = query_audit_log(organization, limit=limit + 1, source="all", **query)
    reasons = list(getattr(events, "reasons", ()))
    if len(events) > limit:
        reasons = [f"it holds more than {limit} events"]
    if not reasons:
        return list(events)

    message = (
        f"The {what} of {organization} would be incomplete: {'; '.join(reasons)}. "
        "Export a shorter period or pass a higher limit."
    )
    from supertable.config.settings import settings
    if not settings.SUPERTABLE_AUDIT_EXPORT_ALLOW_INCOMPLETE:
        raise AuditExportIncomplete(message)
    logger.error("[audit-export] %s", message)
    return list(events)[:limit]


def export_events(
    events: List[Dict[str, Any]],
    output_format: str = "json",
) -> bytes:
    """Export a list of audit event dicts to the specified format.

    Formats:
      "json"  — JSON-lines (one JSON object per line)
      "csv"   — CSV with header row
    """
    if output_format == "csv":
        return _to_csv(events)
    return _to_jsonlines(events)


def _to_jsonlines(events: List[Dict[str, Any]]) -> bytes:
    lines = []
    for event in events:
        lines.append(json.dumps(event, ensure_ascii=False, separators=(",", ":")))
    return ("\n".join(lines) + "\n").encode("utf-8")


def _spreadsheet_safe(value: Any) -> Any:
    if not isinstance(value, str):
        return value
    stripped = value.lstrip(" \t\r")
    if stripped.startswith(("=", "+", "-", "@")) or value.startswith(("\t", "\r")):
        return "'" + value
    return value


def _to_csv(events: List[Dict[str, Any]]) -> bytes:
    if not events:
        return b""
    buf = io.StringIO()
    # A column for every field that any event has: the fields of the audit log
    # in their order, then the others as they come.
    present = dict.fromkeys(key for event in events for key in event)
    known = [name for name in AuditEvent.__dataclass_fields__ if name in present]
    fieldnames = list(dict.fromkeys([*known, *present]))
    writer = csv.DictWriter(buf, fieldnames=fieldnames)
    writer.writerow({name: _spreadsheet_safe(name) for name in fieldnames})
    for event in events:
        writer.writerow({key: _spreadsheet_safe(value) for key, value in event.items()})
    return buf.getvalue().encode("utf-8")


def export_dora_incident_report(
    organization: str,
    incident_id: str,
    start_ms: int,
    end_ms: int,
    output_format: str = "json",
    limit: int = EXPORT_LIMIT,
) -> bytes:
    """Export audit events for a specific time window in DORA-aligned format.

    Raises :class:`AuditExportIncomplete` when the window holds more than
    *limit* events.

    TODO Phase 7: align with RTS/ITS templates (Regulation 2024/1772).
    """
    events = _all_events(
        organization, "DORA incident report", limit, start_ms=start_ms, end_ms=end_ms,
    )
    return export_events(events, output_format)


def export_soc2_evidence(
    organization: str,
    criteria: str,
    period_start_ms: int,
    period_end_ms: int,
    output_format: str = "json",
    limit: int = EXPORT_LIMIT,
) -> bytes:
    """Export audit events relevant to a specific SOC 2 criterion.

    Maps each SOC 2 Trust Services Criterion to specific event categories
    and actions.  CC7.3 (incident response) spans all categories.

    Supported criteria: CC6.1, CC6.2, CC6.3, CC7.1, CC7.2, CC7.3,
    CC8.1, PI1.3, A1.2.

    Raises :class:`AuditExportIncomplete` when a category (or an action, where
    the criterion names actions) has more than *limit* events in the period.
    """
    # Map SOC 2 criteria to (category, [actions]) tuples.
    # None category means "all categories" for that criterion.
    # Empty actions list means "all actions within the category".
    criteria_map: Dict[str, Dict[str, Any]] = {
        "CC6.1": {
            "category": "authentication",
            "actions": [],  # all auth events
        },
        "CC6.2": {
            "category": "authorization",
            "actions": [],
        },
        "CC6.3": {
            "category": "rbac_change",
            "actions": [],
        },
        "CC7.1": {
            "category": "system",
            "actions": [],
        },
        "CC7.2": {
            "categories": ["security_alert", "authentication"],
            "actions": [
                "brute_force_detected",
                "privilege_escalation",
                "unusual_access_pattern",
                "login_failure",
                "token_auth_failure",
                "mcp_auth_failure",
            ],
        },
        "CC7.3": {
            "category": None,  # all categories — incident response
            "actions": [],
        },
        "CC8.1": {
            "category": "config_change",
            "actions": [],
        },
        "PI1.3": {
            "category": "data_mutation",
            "actions": [],
        },
        "A1.2": {
            "categories": ["system", "config_change"],
            "actions": [
                "service_start",
                "service_stop",
                "health_check_failure",
                "retention_execute",
                "legal_hold_change",
                "engine_config_change",
            ],
        },
    }

    spec = criteria_map.get(criteria)
    if spec is None:
        raise ValueError(f"Unsupported SOC 2 criterion: {criteria!r}")

    category_filter = spec.get("category")
    categories = set(spec.get("categories", []))
    if not categories:
        categories = {category_filter}
    actions = set(spec.get("actions", [])) or {None}

    events: List[Dict[str, Any]] = []
    seen_ids: set = set()
    for category in categories:
        for action in actions:
            matches = _all_events(
                organization,
                f"SOC 2 evidence for {criteria}",
                limit,
                start_ms=period_start_ms,
                end_ms=period_end_ms,
                category=category,
                action=action,
            )
            for event in matches:
                event_id = event.get("event_id", "")
                if event_id and event_id in seen_ids:
                    continue
                if event_id:
                    seen_ids.add(event_id)
                events.append(event)

    events.sort(key=lambda event: int(event.get("timestamp_ms", 0) or 0), reverse=True)
    return export_events(events, output_format)

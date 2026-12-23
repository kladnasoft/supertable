# route: supertable.audit.reader
"""
Audit event query interface.

Provides a unified query API that automatically routes to Redis Streams
(hot tier, last 24h) or Parquet files (warm tier, historical) based
on the requested time range.

Also provides chain integrity verification: replays the SHA-256 chain
from Parquet batch files for a given day and compares against the stored
Merkle proof.

Compliance: DORA Art. 12 (record keeping), SOC 2 CC7.3 (forensic integrity).
"""
from __future__ import annotations

import logging
import time
from typing import Any, Dict, List, Optional

from supertable.audit.chain import (
    GENESIS_HASH,
    compute_batch_hash,
    compute_content_hash,
    verify_batch_chain,
    verify_merkle_proof,
    verify_merkle_signature,
)

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Event filtering (shared by Redis and Parquet query paths)
# ---------------------------------------------------------------------------

def _apply_filters(
    events: List[Dict[str, Any]],
    *,
    category: Optional[str] = None,
    action: Optional[str] = None,
    actor_id: Optional[str] = None,
    resource_type: Optional[str] = None,
    resource_id: Optional[str] = None,
    outcome: Optional[str] = None,
    severity: Optional[str] = None,
    correlation_id: Optional[str] = None,
    start_ms: Optional[int] = None,
    end_ms: Optional[int] = None,
    limit: int = 500,
) -> List[Dict[str, Any]]:
    """Apply field filters and time-range bounds to a list of event dicts."""
    filtered = []
    for event in events:
        if category and event.get("category") != category:
            continue
        if action and event.get("action") != action:
            continue
        if actor_id and event.get("actor_id") != actor_id:
            continue
        if resource_type and event.get("resource_type") != resource_type:
            continue
        if resource_id and event.get("resource_id") != resource_id:
            continue
        if outcome and event.get("outcome") != outcome:
            continue
        if severity and event.get("severity") != severity:
            continue
        if correlation_id and event.get("correlation_id") != correlation_id:
            continue
        # Time-range bounds (for Parquet results which are not pre-filtered)
        ts = 0
        try:
            ts = int(event.get("timestamp_ms", 0))
        except (TypeError, ValueError):
            pass
        if start_ms and ts and ts < start_ms:
            continue
        if end_ms and ts and ts > end_ms:
            continue
        filtered.append(event)
    # Sort by timestamp descending (newest first) then apply limit
    filtered.sort(key=lambda e: int(e.get("timestamp_ms", 0) or 0), reverse=True)
    return filtered[:limit]


# ---------------------------------------------------------------------------
# Redis (hot tier) query
# ---------------------------------------------------------------------------

def _previous_stream_id(stream_id: str) -> Optional[str]:
    try:
        milliseconds, sequence = (int(part) for part in stream_id.split("-", 1))
    except (TypeError, ValueError, AttributeError):
        raise ValueError(f"Invalid Redis stream ID: {stream_id!r}")
    if sequence > 0:
        return f"{milliseconds}-{sequence - 1}"
    if milliseconds > 0:
        return f"{milliseconds - 1}-18446744073709551615"
    return None


def _query_redis(
    organization: str,
    start_ms: Optional[int],
    end_ms: Optional[int],
    limit: int,
    filters: Optional[Dict[str, Any]] = None,
) -> List[Dict[str, Any]]:
    """Read filtered Redis pages without treating the first raw page as a limit."""
    from supertable.redis_infra import redis_client
    from supertable.audit.writer_redis import RedisAuditWriter

    if limit <= 0:
        return []
    writer = RedisAuditWriter(redis_client, organization, "", maxlen=0)
    filters = dict(filters or {"limit": limit})
    matched: List[Dict[str, Any]] = []
    seen_ids = set()
    before_id = None
    while len(matched) < limit:
        page = writer.query(
            start_ms=start_ms,
            end_ms=end_ms,
            count=limit,
            before_id=before_id,
        )
        if not page:
            break
        unique = []
        for event in page:
            event_id = event.get("event_id", "")
            if event_id and event_id in seen_ids:
                continue
            if event_id:
                seen_ids.add(event_id)
            unique.append(event)
        page_filters = dict(filters)
        page_filters["limit"] = limit - len(matched)
        matched.extend(_apply_filters(unique, **page_filters))
        if len(matched) >= limit or len(page) < limit:
            break
        before_id = _previous_stream_id(page[-1].get("_stream_id", ""))
        if before_id is None:
            break
    return _apply_filters(matched, **filters)


# ---------------------------------------------------------------------------
# Parquet (warm tier) query
# ---------------------------------------------------------------------------

def _query_parquet(
    organization: str,
    start_ms: Optional[int],
    end_ms: Optional[int],
    limit: int,
    filters: Optional[Dict[str, Any]] = None,
) -> List[Dict[str, Any]]:
    """Stream newest-first Parquet batches until the filtered limit is met."""
    from datetime import datetime, timedelta, timezone
    from supertable.audit.writer_parquet import ParquetAuditWriter

    if limit <= 0:
        return []
    writer = ParquetAuditWriter()
    now_ms = int(time.time() * 1000)
    eff_start_ms = start_ms if start_ms else 0
    eff_end_ms = end_ms if end_ms else now_ms
    start_dt = datetime.fromtimestamp(eff_start_ms / 1000, tz=timezone.utc)
    end_dt = datetime.fromtimestamp(eff_end_ms / 1000, tz=timezone.utc)

    matched: List[Dict[str, Any]] = []
    seen_ids = set()
    start_date = start_dt.date()
    end_date = min(end_dt.date(), start_date + timedelta(days=366))
    filters = dict(filters or {"limit": limit})
    current_date = end_date

    while current_date >= start_date and len(matched) < limit:
        batches = writer.iter_batch_events(
            organization,
            year=current_date.year,
            month=current_date.month,
            day=current_date.day,
            reverse=True,
        )
        for batch in batches:
            unique = []
            for event in batch.get("events", []):
                event_id = event.get("event_id", "")
                if event_id and event_id in seen_ids:
                    continue
                if event_id:
                    seen_ids.add(event_id)
                unique.append(event)
            batch_filters = dict(filters)
            batch_filters["limit"] = limit - len(matched)
            matched.extend(_apply_filters(unique, **batch_filters))
            if len(matched) >= limit:
                break
        current_date -= timedelta(days=1)

    return _apply_filters(matched, **filters)


# ---------------------------------------------------------------------------
# Unified query
# ---------------------------------------------------------------------------

def query_audit_log(
    organization: str,
    *,
    start_ms: Optional[int] = None,
    end_ms: Optional[int] = None,
    category: Optional[str] = None,
    action: Optional[str] = None,
    actor_id: Optional[str] = None,
    resource_type: Optional[str] = None,
    resource_id: Optional[str] = None,
    outcome: Optional[str] = None,
    severity: Optional[str] = None,
    correlation_id: Optional[str] = None,
    limit: int = 500,
    source: str = "auto",
) -> List[Dict[str, Any]]:
    """Query audit events with filters.

    source="auto" (default):
      - If the query range falls entirely within the last 24h, queries
        Redis only (fast path).
      - If the range extends beyond 24h, queries Parquet for the
        historical portion and Redis for the recent portion, then
        merges the results.
    source="redis": queries Redis only (hot tier).
    source="parquet": queries Parquet only (warm tier).
    """
    if not organization or limit <= 0:
        return []

    now_ms = int(time.time() * 1000)
    cutoff_24h = now_ms - (24 * 3600 * 1000)

    filter_kwargs = dict(
        category=category,
        action=action,
        actor_id=actor_id,
        resource_type=resource_type,
        resource_id=resource_id,
        outcome=outcome,
        severity=severity,
        correlation_id=correlation_id,
        start_ms=start_ms,
        end_ms=end_ms,
        limit=limit,
    )

    results: List[Dict[str, Any]] = []

    if source == "redis":
        results = _query_redis(organization, start_ms, end_ms, limit, filter_kwargs)
        return _apply_filters(results, **filter_kwargs)

    if source == "parquet":
        results = _query_parquet(organization, start_ms, end_ms, limit, filter_kwargs)
        return _apply_filters(results, **filter_kwargs)

    # source == "auto"
    query_is_recent = (start_ms is None or start_ms >= cutoff_24h)

    if query_is_recent:
        # Everything falls within the Redis hot tier
        results = _query_redis(organization, start_ms, end_ms, limit, filter_kwargs)
        return _apply_filters(results, **filter_kwargs)

    # Read each tier up to the filtered limit so older Parquet matches cannot
    # crowd newer Redis matches out before the final newest-first merge.
    parquet_events = _query_parquet(
        organization, start_ms, cutoff_24h, limit, filter_kwargs,
    )
    redis_events: List[Dict[str, Any]] = []
    eff_end = end_ms if end_ms else now_ms
    if eff_end > cutoff_24h:
        redis_events = _query_redis(
            organization, cutoff_24h, end_ms, limit, filter_kwargs,
        )

    combined = redis_events + parquet_events

    # Deduplicate by event_id (a batch may appear in both tiers
    # if it was written right around the 24h boundary)
    seen_ids: set = set()
    deduped: List[Dict[str, Any]] = []
    for event in combined:
        eid = event.get("event_id", "")
        if eid and eid in seen_ids:
            continue
        if eid:
            seen_ids.add(eid)
        deduped.append(event)

    return _apply_filters(deduped, **filter_kwargs)


# ---------------------------------------------------------------------------
# Chain integrity verification
# ---------------------------------------------------------------------------

def verify_chain_integrity(
    organization: str,
    date: str,
) -> Dict[str, Any]:
    """Verify a retained day against its anchored instance-chain proof.

    A proof binds each instance's starting anchor, ending head and absolute
    batch count.  A legacy first-day proof without explicit start fields is
    accepted only when its ending count equals the number of retained batches,
    which makes the genesis anchor unambiguous.
    """
    from datetime import datetime as _dt
    from supertable.audit.events import AuditEvent

    result: Dict[str, Any] = {
        "valid": False,
        "status": "invalid",
        "date": date,
        "organization": organization,
        "instances": {},
        "merkle_proof": None,
        "total_batches": 0,
        "total_events": 0,
        "problems": [],
    }

    if not organization or not date:
        result["error"] = "Organization and date are required"
        return result

    clean_date = date.replace("-", "")
    try:
        dt = _dt.strptime(clean_date, "%Y%m%d")
        year, month, day = dt.year, dt.month, dt.day
    except ValueError:
        result["error"] = f"Invalid date format: {date}"
        return result

    try:
        from supertable.audit.writer_parquet import ParquetAuditWriter
        writer = ParquetAuditWriter()
        batches = writer.read_batch_events(organization, year, month, day)
    except Exception as e:
        logger.error("[audit-reader] Failed to read batch events for %s: %s", date, e)
        result["status"] = "error"
        result["error"] = f"Failed to read Parquet files: {e}"
        return result

    try:
        proof = writer.load_chain_proof(organization, clean_date)
    except Exception as e:
        logger.error("[audit-reader] Failed to read chain proof for %s: %s", date, e)
        result["status"] = "error"
        result["error"] = f"Failed to read chain proof: {e}"
        return result

    if not batches:
        result["status"] = "no_data"
        result["info"] = "No audit data found for this date; no integrity proof was verified"
        if proof and (proof.instances or proof.total_events):
            result["status"] = "invalid"
            result["problems"].append("The chain proof describes batches that are missing from storage")
        return result

    if proof is None:
        result["status"] = "incomplete"
        result["problems"].append("No chain proof is available")
        return result

    from supertable.config.settings import settings
    signature_result = verify_merkle_signature(proof, settings.SUPERTABLE_AUDIT_PROOF_KEY)
    result["signature"] = signature_result
    merkle_result = verify_merkle_proof(proof)
    result["merkle_proof"] = merkle_result
    has_invalid = not merkle_result.get("valid", False) or signature_result["reason"] == "mismatch"
    has_incomplete = signature_result["reason"] in ("missing_key", "missing_signature")
    if proof.date.replace("-", "") != clean_date:
        has_invalid = True
        result["problems"].append("The proof date does not match the requested date")

    instance_batches: Dict[str, List[Dict[str, Any]]] = {}
    for batch in batches:
        inst = str(batch.get("instance_id") or "unknown")
        instance_batches.setdefault(inst, []).append(batch)
    for inst_batches in instance_batches.values():
        inst_batches.sort(key=lambda b: (int(b.get("min_timestamp_ms", 0)), b.get("file_path", "")))

    if set(proof.instances) != set(instance_batches):
        has_invalid = True
        result["problems"].append("The proof and retained data contain different instances")

    for inst_id, inst_batches in instance_batches.items():
        inst_result: Dict[str, Any] = {
            "batches": len(inst_batches),
            "events": sum(len(batch.get("events") or []) for batch in inst_batches),
            "chain_valid": False,
            "gaps": [],
        }
        result["instances"][inst_id] = inst_result
        record = proof.instances.get(inst_id)
        if not isinstance(record, dict):
            has_incomplete = True
            inst_result["gaps"].append({"reason": "missing instance proof"})
            continue

        try:
            end_count = int(record["batches"])
            expected_head = str(record["head"])
            if "start_head" in record and "start_batch_count" in record:
                starting_hash = str(record["start_head"])
                start_count = int(record["start_batch_count"])
                if not starting_hash or start_count < 0:
                    raise ValueError("invalid starting anchor")
            elif "start_head" not in record and "start_batch_count" not in record and end_count == len(inst_batches):
                starting_hash = GENESIS_HASH
                start_count = 0
            else:
                raise KeyError("missing retained-range starting anchor")
        except (KeyError, TypeError, ValueError) as e:
            has_incomplete = True
            inst_result["gaps"].append({"reason": str(e)})
            continue

        prepared = []
        structurally_valid = True
        for i, batch in enumerate(inst_batches):
            events = list(batch.get("events") or [])
            try:
                event_hashes = [AuditEvent.from_dict(event).event_hash() for event in events]
                content_hash = compute_content_hash(event_hashes)
                event_ids = sorted(str(event.get("event_id", "")) for event in events)
                if not events or event_ids != sorted(batch.get("event_ids") or []):
                    raise ValueError("event IDs do not match the retained events")
                if batch.get("event_count") != len(events):
                    raise ValueError("event count does not match the retained events")
                recorded_hash = str(batch.get("chain_hash") or "")
                if not recorded_hash:
                    raise ValueError("missing batch chain hash")
                if {str(event.get("chain_hash") or "") for event in events} != {recorded_hash}:
                    raise ValueError("events disagree on their batch chain hash")
                if {str(event.get("instance_id") or "") for event in events} != {inst_id}:
                    raise ValueError("events disagree on their instance ID")
            except Exception as e:
                structurally_valid = False
                inst_result["gaps"].append({
                    "batch_index": i,
                    "file_path": batch.get("file_path", ""),
                    "reason": str(e),
                })
                content_hash = ""
                event_ids = list(batch.get("event_ids") or [])
                recorded_hash = str(batch.get("chain_hash") or "")
            prepared.append({
                "event_ids": event_ids,
                "file_hash": content_hash,
                "chain_hash": recorded_hash,
            })

        verification = verify_batch_chain(
            prepared,
            expected_head=expected_head,
            starting_hash=starting_hash,
        )
        inst_result["gaps"].extend(verification["gaps"])
        inst_result["computed_head"] = verification["computed_head"]
        inst_result["starting_hash"] = starting_hash
        inst_result["ending_batch_count"] = start_count + len(inst_batches)
        count_valid = inst_result["ending_batch_count"] == end_count
        if not count_valid:
            inst_result["gaps"].append({
                "reason": "batch count mismatch",
                "expected": end_count,
                "computed": inst_result["ending_batch_count"],
            })
        inst_result["chain_valid"] = bool(
            verification["valid"] and structurally_valid and count_valid
        )
        if not inst_result["chain_valid"]:
            has_invalid = True

    result["total_batches"] = sum(item["batches"] for item in result["instances"].values())
    result["total_events"] = sum(item["events"] for item in result["instances"].values())
    if proof.total_events != result["total_events"]:
        has_invalid = True
        result["problems"].append({
            "reason": "event count mismatch",
            "expected": proof.total_events,
            "computed": result["total_events"],
        })

    result["status"] = "invalid" if has_invalid else "incomplete" if has_incomplete else "valid"
    result["valid"] = result["status"] == "valid"
    return result

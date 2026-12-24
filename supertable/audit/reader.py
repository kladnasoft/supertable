# route: supertable.audit.reader
"""
Audit event query interface.

Provides a unified query API that automatically routes to Redis Streams
(hot tier, the newest events) or Parquet files (warm tier, all events) based
on the requested time range and on how far back the stream reaches.

Also provides chain integrity verification: replays the SHA-256 chain
from Parquet batch files for a given day and compares against the stored
Merkle proof.

Compliance: DORA Art. 12 (record keeping), SOC 2 CC7.3 (forensic integrity).
"""
from __future__ import annotations

import heapq
import logging
import time
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, Iterable, List, Optional

from supertable.audit.chain import (
    GENESIS_HASH,
    compute_batch_hash,
    compute_content_hash,
    verify_batch_chain,
    verify_merkle_proof,
    verify_merkle_signature,
)

logger = logging.getLogger(__name__)


_DAY_MS = 24 * 3600 * 1000
# Allowed difference between the clock of the Redis server and a writer's.
_CLOCK_MARGIN_MS = 5 * 60 * 1000
# An event is recorded after it happened: normally some 50 ms later, more when
# a sink is slow or the queue is long. Entries of the stream are looked at up
# to this long after the end of the asked range,
_REDIS_DELAY_MS = 15 * 60 * 1000
# and files of the next day up to this long after it.
_PARQUET_DELAY_MS = 6 * 3600 * 1000
_REDIS_PAGE_MAX = 10_000
# A longer range is read from the list of the days that exist.
_MAX_DAYS_ASKED_ONE_BY_ONE = 62


class AuditEvents(list):
    """The events of a query, newest first.

    ``truncated`` is True when the asked range may hold more events than the
    list, and ``reasons`` says why.
    """

    def __init__(self, events: Iterable[Dict[str, Any]] = (), reasons: Iterable[str] = ()):
        super().__init__(events)
        self.reasons: List[str] = list(dict.fromkeys(reasons))
        # Set by the Redis reader when it read the whole range: when the
        # oldest event of the stream was recorded (None: the stream is empty).
        self.stream_start_ms: Optional[int] = None

    @property
    def truncated(self) -> bool:
        return bool(self.reasons)


def _limit_reason(limit: int) -> str:
    return f"more than {limit} events may match (limit={limit})"


def _event_ms(event: Dict[str, Any]) -> int:
    try:
        return int(event.get("timestamp_ms", 0) or 0)
    except (TypeError, ValueError):
        return 0


def _newest_are_found(matched: List[Dict[str, Any]], limit: int, unread_ms: int) -> bool:
    """Whether *limit* events are found that are all newer than *unread_ms*,
    the newest time an event not read yet can have. Events are recorded in
    another order than they happened, so the first *limit* found need not be
    the newest ones."""
    if len(matched) < limit:
        return False
    return heapq.nlargest(limit, map(_event_ms, matched))[-1] >= unread_ms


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
) -> "AuditEvents":
    """Read filtered Redis pages, newest first, until the newest *limit*
    matches are found or the range is read.

    The ID of an entry is the time it was recorded, which is later than the
    event. The range is read with a margin at both ends, and the events are
    then judged by their own time.
    """
    from supertable.audit.writer_redis import RedisAuditWriter, audit_redis

    if limit <= 0:
        return AuditEvents()
    writer = RedisAuditWriter(audit_redis(), organization, "", maxlen=0)
    filters = dict(filters or {"limit": limit})
    # A little more than asked: often the only page. Then larger ones, so that
    # a rare event does not take a round trip for every few entries.
    page_size = min(limit + 200, _REDIS_PAGE_MAX)
    matched: List[Dict[str, Any]] = []
    seen_ids = set()
    before_id = None
    exhausted = False
    while not exhausted:
        page = writer.query(
            start_ms=max(1, start_ms - _CLOCK_MARGIN_MS) if start_ms else None,
            end_ms=end_ms + _REDIS_DELAY_MS if end_ms else None,
            count=page_size,
            before_id=before_id,
        )
        unique = []
        for event in page:
            event_id = event.get("event_id", "")
            if event_id and event_id in seen_ids:
                continue
            if event_id:
                seen_ids.add(event_id)
            unique.append(event)
        matched.extend(_apply_filters(unique, **{**filters, "limit": len(unique)}))
        if len(page) < page_size:
            exhausted = True
            break
        last_id = page[-1].get("_stream_id", "")
        before_id = _previous_stream_id(last_id)
        exhausted = before_id is None
        if _newest_are_found(matched, limit, int(last_id.split("-", 1)[0]) + 5_000):
            break
        page_size = min(max(limit, 1_000), _REDIS_PAGE_MAX)

    more = len(matched) > limit or not exhausted
    events = AuditEvents(
        _apply_filters(matched, **filters), [_limit_reason(limit)] if more else [],
    )
    if exhausted:
        # Asked last: whatever the stream lost while it was read is older.
        events.stream_start_ms = writer.oldest_entry_ms()
    return events


# ---------------------------------------------------------------------------
# Parquet (warm tier) query
# ---------------------------------------------------------------------------

def _day(at_ms: int) -> date:
    return datetime.fromtimestamp(at_ms / 1000, tz=timezone.utc).date()


def _days_newest_first(writer, organization: str, first: Optional[date], last: date) -> Iterable[date]:
    if first is not None and (last - first).days <= _MAX_DAYS_ASKED_ONE_BY_ONE:
        return [last - timedelta(days=back) for back in range((last - first).days + 1)]
    from supertable.audit.retention import _parse_partition_date

    stored = {_parse_partition_date(path) for path in writer.list_partitions(organization)}
    days = {found.date() for found in stored if found is not None}
    return sorted(
        (day for day in days if day <= last and (first is None or day >= first)), reverse=True,
    )


def _query_parquet(
    organization: str,
    start_ms: Optional[int],
    end_ms: Optional[int],
    limit: int,
    filters: Optional[Dict[str, Any]] = None,
    written_to_ms: Optional[int] = None,
) -> "AuditEvents":
    """Read Parquet batches, newest first, until the newest *limit* matches
    are found or the range is read.

    A batch lies in the folder of the day it was written, so the first hours
    of the day after the range belong to it as well. ``written_to_ms`` leaves
    out newer files (the caller has their events from Redis).
    """
    from supertable.audit.writer_parquet import ParquetAuditWriter, written_at_ms

    if limit <= 0:
        return AuditEvents()
    writer = ParquetAuditWriter()
    # Nothing is written in the future, but for the clocks of other hosts.
    newest_ms = int(time.time() * 1000) + 3600 * 1000
    end = min(end_ms, newest_ms) if end_ms else newest_ms
    late_ms = min(end + _PARQUET_DELAY_MS, newest_ms)
    if written_to_ms is not None:
        late_ms = min(late_ms, written_to_ms)
    first_day = _day(start_ms) if start_ms else None

    matched: List[Dict[str, Any]] = []
    seen_ids = set()
    filters = dict(filters or {"limit": limit})
    stopped = False
    for day in _days_newest_first(writer, organization, first_day, _day(late_ms)):
        batches = writer.iter_batch_events(
            organization,
            year=day.year,
            month=day.month,
            day=day.day,
            reverse=True,
            written_from_ms=start_ms - _CLOCK_MARGIN_MS if start_ms else None,
            written_to_ms=late_ms if day > _day(end) else written_to_ms,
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
            matched.extend(_apply_filters(unique, **{**filters, "limit": len(unique)}))
            written = written_at_ms(batch.get("file_path", ""))
            unread_ms = 0 if written is None else written + 1_000
            if _newest_are_found(matched, limit, unread_ms):
                stopped = True
                break
        if stopped:
            break

    more = stopped or len(matched) > limit
    return AuditEvents(_apply_filters(matched, **filters), [_limit_reason(limit)] if more else [])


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
) -> "AuditEvents":
    """Query audit events with filters; returns the newest *limit* matches.

    The result is a list. Its ``truncated`` attribute is True when the range
    may hold more events than it returns, and ``reasons`` says why.

    source="auto" (default):
      - The newest events are read from Redis, and those recorded before the
        oldest entry of the stream from Parquet. For a range that begins more
        than 24 h ago, the part before that is always read from Parquet.
      - Without start_ms only Redis is asked, unless end_ms lies more than
        24 h back; the result is then marked as truncated.
      - An event that could not be stored in Redis in the last 24 h, because
        Redis was unreachable, is only found by the sources below.
    source="all": reads the whole range from both tiers. The compliance
      exports use it.
    source="redis": queries Redis only (hot tier).
    source="parquet": queries Parquet only (warm tier).
    """
    if not organization or limit <= 0:
        return AuditEvents()

    cutoff_24h = int(time.time() * 1000) - _DAY_MS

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

    if source == "redis":
        events = _query_redis(organization, start_ms, end_ms, limit, filter_kwargs)
        if not events.truncated and not _stream_reaches(events, start_ms):
            events.reasons.append(_stream_reason(events))
        return events

    if source == "parquet":
        return _query_parquet(organization, start_ms, end_ms, limit, filter_kwargs)

    if source == "all":
        # No upper bound for the stream: an event recorded late is judged by
        # its own time like any other.
        return _merge(
            _query_redis(organization, start_ms, None, limit, filter_kwargs),
            _query_parquet(organization, start_ms, end_ms, limit, filter_kwargs),
            filter_kwargs,
        )

    # source == "auto"
    ends_before_24h = bool(end_ms) and end_ms <= cutoff_24h
    if start_ms and ends_before_24h:
        return _query_parquet(organization, start_ms, end_ms, limit, filter_kwargs)

    redis_start = max(start_ms, cutoff_24h) if start_ms else None
    redis_events = _query_redis(organization, redis_start, end_ms, limit, filter_kwargs)
    if len(redis_events) >= limit:
        # What only Parquet holds is older than these.
        return AuditEvents(redis_events, [_limit_reason(limit)])

    reaches = _stream_reaches(redis_events, redis_start)
    if reaches and start_ms and start_ms >= cutoff_24h:
        return redis_events
    if not start_ms and not ends_before_24h:
        redis_events.reasons.append(_stream_reason(redis_events))
        return redis_events

    if reaches:
        parquet_events = _query_parquet(
            organization, start_ms, cutoff_24h, limit, filter_kwargs,
        )
    else:
        stream_start = getattr(redis_events, "stream_start_ms", None)
        written_to = None
        if stream_start is not None:
            written_to = stream_start + _CLOCK_MARGIN_MS
            if start_ms and start_ms < cutoff_24h:
                written_to = max(written_to, (cutoff_24h // _DAY_MS + 1) * _DAY_MS)
        parquet_events = _query_parquet(
            organization, start_ms, end_ms, limit, filter_kwargs, written_to,
        )
    return _merge(redis_events, parquet_events, filter_kwargs)


def _stream_reaches(events: List[Dict[str, Any]], start_ms: Optional[int]) -> bool:
    """Whether the stream still holds everything recorded since *start_ms*."""
    stream_start = getattr(events, "stream_start_ms", None)
    return bool(start_ms) and stream_start is not None and (
        stream_start + _CLOCK_MARGIN_MS <= start_ms
    )


def _stream_reason(events: List[Dict[str, Any]]) -> str:
    stream_start = getattr(events, "stream_start_ms", None)
    if stream_start is None:
        return "the Redis stream is empty; events may be in Parquet"
    begins = datetime.fromtimestamp(stream_start / 1000, tz=timezone.utc).isoformat()
    return f"only the Redis stream was read, which begins at {begins}; older events are in Parquet"


def _merge(
    redis_events: List[Dict[str, Any]],
    parquet_events: List[Dict[str, Any]],
    filters: Dict[str, Any],
) -> "AuditEvents":
    """Both tiers' events once each (most events are in both), newest first."""
    seen_ids: set = set()
    merged: List[Dict[str, Any]] = []
    for event in list(redis_events) + list(parquet_events):
        event_id = event.get("event_id", "")
        if event_id and event_id in seen_ids:
            continue
        if event_id:
            seen_ids.add(event_id)
        merged.append(event)
    reasons = [
        *getattr(redis_events, "reasons", []), *getattr(parquet_events, "reasons", []),
    ]
    if len(merged) > filters["limit"]:
        reasons.append(_limit_reason(filters["limit"]))
    return AuditEvents(_apply_filters(merged, **filters), reasons)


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

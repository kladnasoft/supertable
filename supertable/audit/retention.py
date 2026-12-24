# route: supertable.audit.retention
"""
Audit log retention policy enforcement and legal hold management.

Retention deletes Parquet partitions older than AUDIT_RETENTION_DAYS
(default: 2555 ≈ 7 years, DORA Art. 12 minimum), and with each day its
chain proof.  Legal hold is a
global kill switch that prevents ALL audit deletions.

Legal hold state is persisted in Redis (not in the frozen Settings
dataclass) so it can be toggled at runtime without a restart.  The
Settings field ``SUPERTABLE_AUDIT_LEGAL_HOLD`` serves as the initial
default — once ``set_legal_hold()`` is called, the Redis value takes
precedence.

All deletions are recorded as audit events (meta-event: the audit log
audits its own cleanup).  If audit emission fails, the deletion still
proceeds — audit failures must never block retention.

Compliance: DORA Art. 12 (5+ year retention), SOC 2 A1.2.
"""
from __future__ import annotations

import logging
import re
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

from supertable import redis_keys as RK

logger = logging.getLogger(__name__)


def _legal_hold_key(org: str) -> str:
    return RK.audit_legal_hold(org)


# ---------------------------------------------------------------------------
# Partition path parsing
# ---------------------------------------------------------------------------

_PARTITION_RE = re.compile(
    r"year=(\d{4})[/\\]month=(\d{2})[/\\]day=(\d{2})/?$"
)


def _parse_partition_date(partition_path: str) -> Optional[datetime]:
    """Extract the date from a Hive-style partition path.

    Matches paths like ``…/year=2024/month=03/day=15`` or
    ``…/year=2024/month=03/day=15/``.

    Returns a timezone-aware UTC datetime at midnight, or None if the
    path does not match the expected partition naming convention.
    """
    m = _PARTITION_RE.search(partition_path)
    if not m:
        return None
    try:
        return datetime(
            year=int(m.group(1)),
            month=int(m.group(2)),
            day=int(m.group(3)),
            tzinfo=timezone.utc,
        )
    except (ValueError, OverflowError):
        return None


_PROOF_RE = re.compile(r"chain_(\d{8})\.json$")


def _parse_proof_date(proof_path: str) -> Optional[datetime]:
    """The day (UTC midnight) a ``…/_chain/chain_YYYYMMDD.json`` is about."""
    m = _PROOF_RE.search(proof_path)
    if not m:
        return None
    try:
        return datetime.strptime(m.group(1), "%Y%m%d").replace(tzinfo=timezone.utc)
    except ValueError:
        return None


# ---------------------------------------------------------------------------
# Legal hold — query
# ---------------------------------------------------------------------------

def _legal_hold(organization: str) -> Tuple[bool, str]:
    """Whether a legal hold counts as active, and why it does."""
    try:
        from supertable.audit.writer_redis import audit_redis
        val = audit_redis().get(_legal_hold_key(organization))
        if val is not None:
            decoded = val if isinstance(val, str) else val.decode("utf-8")
            # Anything but a clear "no" is a hold.
            if decoded.strip().lower() in ("0", "false", "no", "off"):
                return False, ""
            return True, "legal hold"
    except Exception as e:
        # The hold may be set and nobody can say so: the settings only hold
        # the state before set_legal_hold() was ever called.
        logger.error(
            "[audit-retention] The legal hold of %s cannot be looked up, so it counts as active: %s",
            organization, e,
        )
        return True, "legal hold unknown"

    # Redis answered that no override exists.
    try:
        from supertable.config.settings import settings
        return (True, "legal hold") if settings.SUPERTABLE_AUDIT_LEGAL_HOLD else (False, "")
    except Exception:
        return True, "legal hold unknown"


def is_legal_hold_active(organization: str) -> bool:
    """Check whether legal hold is active for this organization.

    Resolution order:
      1. Redis runtime override (set by ``set_legal_hold()``)
      2. Settings default (``SUPERTABLE_AUDIT_LEGAL_HOLD``), only when Redis
         answered that there is no override

    Fail-safe: if either lookup fails, returns True (hold active) so
    that data is never accidentally deleted.
    """
    return _legal_hold(organization)[0]


# ---------------------------------------------------------------------------
# Legal hold — set
# ---------------------------------------------------------------------------

def set_legal_hold(enabled: bool, organization: str = "") -> Dict[str, Any]:
    """Activate or deactivate legal hold for an organization.

    Persists the state in Redis so it takes effect immediately without
    a process restart.  Emits a CONFIG_CHANGE audit event.

    Returns: {"ok": True, "legal_hold": bool, "organization": str}
    """
    if not organization:
        try:
            from supertable.config.settings import settings
            organization = settings.SUPERTABLE_ORGANIZATION or ""
        except Exception:
            pass
    if not organization:
        return {"ok": False, "error": "organization required"}

    # Persist to Redis
    try:
        from supertable.audit.writer_redis import audit_redis
        audit_redis().set(_legal_hold_key(organization), "1" if enabled else "0")
    except Exception as e:
        logger.error("[audit-retention] Failed to persist legal hold to Redis: %s", e)
        return {"ok": False, "error": f"Redis persistence failed: {e}"}

    logger.info(
        "[audit-retention] Legal hold %s for org=%s",
        "activated" if enabled else "deactivated",
        organization,
    )

    # Audit the change (never fail the operation if audit fails)
    try:
        from supertable.audit import emit as _audit, EventCategory, Actions, Severity, make_detail
        _audit(
            category=EventCategory.CONFIG_CHANGE,
            action=Actions.LEGAL_HOLD_CHANGE,
            organization=organization,
            resource_type="audit_legal_hold",
            resource_id=organization,
            severity=Severity.CRITICAL,
            detail=make_detail(
                legal_hold=enabled,
                action="activated" if enabled else "deactivated",
            ),
        )
    except Exception:
        pass

    return {"ok": True, "legal_hold": enabled, "organization": organization}


# ---------------------------------------------------------------------------
# Retention enforcement
# ---------------------------------------------------------------------------

def enforce_retention(organization: str) -> Dict[str, Any]:
    """Delete audit Parquet partitions older than the configured retention period.

    Scans the storage partition tree, identifies day-level partitions
    whose date is older than ``now - AUDIT_RETENTION_DAYS``, and deletes
    them, each after its chain proof: a proof without its day reads as
    tampering, a day without its proof only as not proven, until the next run.
    Proofs whose day an earlier release deleted alone go as well.  Each run
    is recorded as an audit event (meta-event).

    Skips all deletions if legal hold is active.

    Returns:
        {
            "deleted_partitions": int,
            "skipped_legal_hold": bool,
            "skipped_reason": str,       # "legal hold", "legal hold unknown" or ""
            "retention_days": int,
            "cutoff_date": str,          # ISO date
            "errors": [...],             # partition paths that failed
            "deleted_paths": [...],      # paths that were deleted
            "deleted_proofs": int,       # chain proofs that were deleted
        }
    """
    result: Dict[str, Any] = {
        "deleted_partitions": 0,
        "skipped_legal_hold": False,
        "skipped_reason": "",
        "retention_days": 0,
        "cutoff_date": "",
        "errors": [],
        "deleted_paths": [],
        "deleted_proofs": 0,
        "organization": organization,
    }

    if not organization:
        result["errors"].append("organization is empty")
        return result

    # ── Legal hold check (fail-safe: if check fails, do not delete) ──
    if is_legal_hold_active(organization):
        result["skipped_legal_hold"] = True
        # Asked again for the reason alone; whatever the answer is now, this
        # run deletes nothing.
        result["skipped_reason"] = _legal_hold(organization)[1] or "legal hold"
        logger.info(
            "[audit-retention] %s — skipping retention for %s", result["skipped_reason"], organization,
        )
        return result

    # ── Load retention period ──
    try:
        from supertable.config.settings import settings
        retention_days = int(settings.SUPERTABLE_AUDIT_RETENTION_DAYS)
    except Exception:
        retention_days = 2555  # ~7 years default

    if retention_days <= 0:
        logger.info("[audit-retention] Retention disabled (days=%d) for %s", retention_days, organization)
        result["retention_days"] = retention_days
        return result

    result["retention_days"] = retention_days
    cutoff = datetime.now(timezone.utc) - timedelta(days=retention_days)
    result["cutoff_date"] = cutoff.strftime("%Y-%m-%d")

    # ── Enumerate partitions ──
    try:
        from supertable.audit.writer_parquet import ParquetAuditWriter
        writer = ParquetAuditWriter()
        partitions = writer.list_partitions(organization)
        proofs = {_parse_proof_date(path): path for path in writer.list_chain_proofs(organization)}
    except Exception as e:
        logger.error("[audit-retention] Failed to enumerate partitions: %s", e)
        result["errors"].append(f"partition enumeration failed: {e}")
        return result

    old_proofs = {day: path for day, path in proofs.items() if day is not None and day < cutoff}
    if not partitions and not old_proofs:
        logger.debug("[audit-retention] No partitions found for %s", organization)
        return result

    # ── Identify and delete old partitions ──
    try:
        from supertable.storage.storage_factory import get_storage
        storage = get_storage()
    except Exception as e:
        logger.error("[audit-retention] Failed to get storage backend: %s", e)
        result["errors"].append(f"storage init failed: {e}")
        return result

    deleted_count = 0

    def delete_proof(proof_path: str) -> bool:
        """Whether the proof is gone."""
        try:
            storage.delete(proof_path)
            result["deleted_proofs"] += 1
            logger.info("[audit-retention] Deleted chain proof %s", proof_path)
        except FileNotFoundError:
            pass
        except Exception as e:
            logger.error("[audit-retention] Failed to delete %s: %s", proof_path, e)
            result["errors"].append(f"{proof_path}: {e}")
            return False
        return True

    for partition_path in partitions:
        partition_date = _parse_partition_date(partition_path)
        if partition_date is None:
            logger.debug("[audit-retention] Skipping unparseable partition: %s", partition_path)
            continue

        if partition_date >= cutoff:
            # This partition is within retention — and since the list is
            # sorted, all subsequent partitions will also be within retention.
            break

        proof_path = old_proofs.pop(partition_date, None)
        if proof_path is not None and not delete_proof(proof_path):
            continue  # The next run tries both again.

        # Delete the partition directory
        try:
            storage.delete(partition_path)
            deleted_count += 1
            result["deleted_paths"].append(partition_path)
            logger.info(
                "[audit-retention] Deleted partition %s (date=%s, cutoff=%s)",
                partition_path, partition_date.strftime("%Y-%m-%d"), result["cutoff_date"],
            )
        except FileNotFoundError:
            # Already deleted (race condition or concurrent cleanup) — not an error
            pass
        except Exception as e:
            logger.error("[audit-retention] Failed to delete %s: %s", partition_path, e)
            result["errors"].append(f"{partition_path}: {e}")

    for proof_path in old_proofs.values():
        delete_proof(proof_path)

    result["deleted_partitions"] = deleted_count

    # ── Audit the retention run itself (meta-event) ──
    try:
        from supertable.audit import emit as _audit, EventCategory, Actions, Severity, make_detail
        _audit(
            category=EventCategory.SYSTEM,
            action=Actions.RETENTION_EXECUTE,
            organization=organization,
            resource_type="audit_retention",
            resource_id=organization,
            severity=Severity.WARNING if deleted_count or result["deleted_proofs"] else Severity.INFO,
            detail=make_detail(
                retention_days=retention_days,
                cutoff_date=result["cutoff_date"],
                deleted_partitions=deleted_count,
                deleted_proofs=result["deleted_proofs"],
                error_count=len(result["errors"]),
            ),
        )
    except Exception:
        pass

    return result

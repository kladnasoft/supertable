# route: supertable.audit.writer_parquet
"""
Warm-tier audit writer — Parquet files on the configured storage backend.

This is the system of record for audit events. Files are append-only,
partitioned by date, and named with instance_id + UUID for safe
concurrent writes from multiple server instances.

Partition layout:
    {storage_root}/{org}/__audit__/year=YYYY/month=MM/day=DD/
        audit_{date}_{time}_{instance_id}_{uuid8}.parquet

Chain proofs:
    {storage_root}/{org}/__audit__/_chain/chain_{date}.json

Compliance: DORA Art. 12 (record keeping, 5+ year retention),
            SOC 2 CC7.3 (forensic integrity).
"""
from __future__ import annotations

import io
import json
import logging
import re
import time
import uuid
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Dict, List, Optional

logger = logging.getLogger(__name__)

# PyArrow is a required dependency for SuperTable — safe to import at module level.
try:
    import pyarrow as pa
    import pyarrow.parquet as pq
except ImportError:
    pa = None  # type: ignore
    pq = None  # type: ignore

from supertable.audit.chain import MerkleProof, compute_file_hash, sign_merkle_proof
from supertable.audit.events import INSTANCE_ID


# ---------------------------------------------------------------------------
# Parquet schema — mirrors AuditEvent fields exactly
# ---------------------------------------------------------------------------

_PARQUET_SCHEMA = None


def _get_schema():
    """Lazily build the PyArrow schema (avoids import-time pa dependency check)."""
    global _PARQUET_SCHEMA
    if _PARQUET_SCHEMA is not None:
        return _PARQUET_SCHEMA
    if pa is None:
        raise ImportError("pyarrow is required for audit Parquet writer")
    _PARQUET_SCHEMA = pa.schema([
        ("event_id", pa.string()),
        ("timestamp_ms", pa.int64()),
        ("category", pa.string()),
        ("action", pa.string()),
        ("severity", pa.string()),
        ("actor_type", pa.string()),
        ("actor_id", pa.string()),
        ("actor_username", pa.string()),
        ("actor_ip", pa.string()),
        ("actor_user_agent", pa.string()),
        ("organization", pa.string()),
        ("super_name", pa.string()),
        ("correlation_id", pa.string()),
        ("session_id", pa.string()),
        ("server", pa.string()),
        ("resource_type", pa.string()),
        ("resource_id", pa.string()),
        ("detail", pa.string()),
        ("outcome", pa.string()),
        ("reason", pa.string()),
        ("chain_hash", pa.string()),
        ("instance_id", pa.string()),
    ])
    return _PARQUET_SCHEMA


# ---------------------------------------------------------------------------
# Path helpers
# ---------------------------------------------------------------------------

def _audit_base(org: str) -> str:
    return f"{org}/__audit__"


def _partition_dir(org: str, dt: datetime) -> str:
    return f"{_audit_base(org)}/year={dt.year}/month={dt.month:02d}/day={dt.day:02d}"


def _batch_filename(dt: datetime, batch_id: Optional[str] = None) -> str:
    """Generate a unique filename, or a stable one for an idempotent retry."""
    ts = dt.strftime("%Y%m%d_%H%M%S")
    inst = INSTANCE_ID.replace("/", "_").replace("\\", "_")[:40]
    if batch_id is not None:
        if re.fullmatch(r"[0-9a-f]{64}", batch_id) is None:
            raise ValueError("batch_id must be a lowercase SHA-256 digest")
        uid = batch_id[:16]
    else:
        uid = uuid.uuid4().hex[:8]
    return f"audit_{ts}_{inst}_{uid}.parquet"


_WRITTEN_AT_RE = re.compile(r"audit_(\d{8}_\d{6})_[^/\\]*$")


def written_at_ms(file_path: str) -> Optional[int]:
    """When a batch file was written (to the second), from its name."""
    match = _WRITTEN_AT_RE.search(file_path or "")
    if match is None:
        return None
    try:
        written = datetime.strptime(match.group(1), "%Y%m%d_%H%M%S")
    except ValueError:
        return None
    return int(written.replace(tzinfo=timezone.utc).timestamp() * 1000)


def _chain_proof_path(org: str, date_str: str) -> str:
    """Path for daily chain proof file: _chain/chain_YYYYMMDD.json"""
    return f"{_audit_base(org)}/_chain/chain_{date_str}.json"


# ---------------------------------------------------------------------------
# ParquetAuditWriter
# ---------------------------------------------------------------------------

class ParquetAuditWriter:
    """Write audit event batches to Parquet files on the storage backend.

    Uses the same StorageInterface as the rest of SuperTable — so audit
    files go to the same S3/MinIO/Azure/GCP/local backend.

    Thread-safety: NOT thread-safe. The AuditLogger's background worker
    serializes all calls.
    """

    def __init__(self, storage=None):
        """Initialize with a storage backend.

        If storage is None, it is lazily resolved from storage_factory
        on first write (avoids import-time circular dependencies).
        """
        self._storage = storage
        self._storage_resolved = storage is not None

    def _get_storage(self):
        if not self._storage_resolved:
            try:
                from supertable.storage.storage_factory import get_storage
                self._storage = get_storage()
                self._storage_resolved = True
            except Exception as e:
                logger.error("[audit-parquet] Failed to resolve storage: %s", e)
                raise
        return self._storage

    # ── Write batch ────────────────────────────────────────

    def write_batch(
        self,
        org: str,
        events: List[Dict[str, Any]],
        *,
        batch_id: Optional[str] = None,
        partition_ms: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Write a batch of event dicts to a Parquet file.

        Returns:
            {
                "path": "acme/__audit__/year=2025/.../audit_..._xxx.parquet",
                "file_hash": "sha256...",
                "event_count": 42,
                "bytes_written": 12345,
            }
        """
        if not events:
            return {"path": "", "file_hash": "", "event_count": 0, "bytes_written": 0}

        if pa is None or pq is None:
            raise ImportError("pyarrow is required for audit Parquet writer")

        schema = _get_schema()
        storage = self._get_storage()

        # Build columnar arrays from event dicts
        columns = {field.name: [] for field in schema}
        for event in events:
            for field_name in columns:
                val = event.get(field_name, "")
                if field_name == "timestamp_ms":
                    columns[field_name].append(int(val) if val else 0)
                else:
                    # The value of an Enum, as Redis and the hash chain take it.
                    val = val.value if isinstance(val, Enum) else val
                    columns[field_name].append(str(val) if val is not None else "")

        table = pa.table(columns, schema=schema)

        # Write to an in-memory buffer
        buf = io.BytesIO()
        pq.write_table(
            table,
            buf,
            compression="snappy",
            write_statistics=True,
        )
        parquet_bytes = buf.getvalue()

        # Compute file hash for chain integrity
        file_hash = compute_file_hash(parquet_bytes)

        # Retry identity includes its original partition, even across midnight.
        now = (
            datetime.fromtimestamp(int(partition_ms) / 1000, tz=timezone.utc)
            if partition_ms is not None else datetime.now(timezone.utc)
        )
        partition = _partition_dir(org, now)
        filename = _batch_filename(now, batch_id=batch_id)
        full_path = f"{partition}/{filename}"

        # A returned path is a persistence acknowledgement: never hide failure.
        storage.write_bytes(full_path, parquet_bytes)
        logger.debug(
            "[audit-parquet] Written %d events to %s (%d bytes)",
            len(events), full_path, len(parquet_bytes),
        )

        return {
            "path": full_path,
            "file_hash": file_hash,
            "event_count": len(events),
            "bytes_written": len(parquet_bytes),
        }

    # ── Chain proof ────────────────────────────────────────

    def save_chain_proof(self, org: str, proof: MerkleProof) -> bool:
        """Save the daily Merkle proof as a JSON file in storage.

        Refused (False, and an error in the log) for a day that is not closed:
        batches that still come are not covered by the proof, and nobody can
        tell all of them from ones that were put in.
        """
        if not proof.date:
            return False
        try:
            from supertable.audit.reader import _day_closed_ms
            from supertable.config.settings import settings
            closed_ms = _day_closed_ms(datetime.strptime(proof.date.replace("-", ""), "%Y%m%d"))
            made_ms = min(time.time() * 1000, proof.created_ms)
            if made_ms < closed_ms and not settings.SUPERTABLE_AUDIT_PROOF_ALLOW_OPEN_DAY:
                closed_at = datetime.fromtimestamp(closed_ms / 1000, tz=timezone.utc).isoformat()
                raise ValueError(
                    f"{proof.date} can be signed from {closed_at} on, when its last batch is "
                    "stored, with a proof made then (SUPERTABLE_AUDIT_PROOF_ALLOW_OPEN_DAY=true "
                    "signs it earlier)"
                )
            sign_merkle_proof(proof, settings.SUPERTABLE_AUDIT_PROOF_KEY)
            storage = self._get_storage()
            path = _chain_proof_path(org, proof.date.replace("-", ""))
            storage.write_json(path, proof.to_dict())
            logger.info("[audit-parquet] Saved chain proof for %s/%s", org, proof.date)
            return True
        except Exception as e:
            logger.error("[audit-parquet] save_chain_proof failed: %s", e)
            return False

    def load_chain_proof(self, org: str, date_str: str) -> Optional[MerkleProof]:
        """Load a daily chain proof. date_str format: YYYYMMDD or YYYY-MM-DD.

        None where there is none, ValueError where the file holds no proof."""
        clean = date_str.replace("-", "")
        try:
            storage = self._get_storage()
            path = _chain_proof_path(org, clean)
            return MerkleProof.from_dict(storage.read_json(path))
        except FileNotFoundError:
            return None
        except RecursionError as e:
            raise ValueError(f"{type(e).__name__}: {e}") from e

    def list_chain_proofs(self, org: str) -> List[str]:
        """List the paths of all daily chain proofs of an organization."""
        try:
            return self._get_storage().list_files(f"{_audit_base(org)}/_chain", "chain_*.json")
        except FileNotFoundError:
            return []

    # ── Listing (for verification and export) ──────────────

    def list_partition_files(self, org: str, year: int, month: int, day: int) -> List[str]:
        """List all Parquet files in a day partition."""
        partition = f"{_audit_base(org)}/year={year}/month={month:02d}/day={day:02d}"
        try:
            storage = self._get_storage()
            files = storage.list_files(partition, "*.parquet")
            return [f for f in files if f.endswith(".parquet")]
        except FileNotFoundError:
            return []

    def list_partitions(self, org: str) -> List[str]:
        """List all day-level partition paths for an organization.

        Traverses the year=/month=/day= directory hierarchy using
        list_files at each level (works on all storage backends).
        """
        base = _audit_base(org)
        partitions = []
        try:
            storage = self._get_storage()
            year_entries = storage.list_files(base, "year=*")
            for year_path in year_entries:
                month_entries = storage.list_files(year_path, "month=*")
                for month_path in month_entries:
                    day_entries = storage.list_files(month_path, "day=*")
                    for day_path in day_entries:
                        partitions.append(day_path)
            return sorted(partitions)
        except FileNotFoundError:
            return []

    def read_batch_events(
        self,
        org: str,
        year: int,
        month: int,
        day: int,
    ) -> List[Dict[str, Any]]:
        """Read all audit events from Parquet files for a specific day.

        Returns a list of dicts, one per Parquet file (batch), containing:
          - file_path: storage path
          - file_hash: SHA-256 of the raw file bytes
          - events: list of event dicts from that file
          - chain_hash: the chain_hash stamped on events in this batch
          - instance_id: the server instance that wrote this batch
          - event_ids: sorted list of event IDs in this batch
          - min_timestamp_ms: earliest event timestamp
        """
        return list(self.iter_batch_events(org, year, month, day))

    def iter_batch_events(
        self,
        org: str,
        year: int,
        month: int,
        day: int,
        *,
        reverse: bool = False,
        written_from_ms: Optional[int] = None,
        written_to_ms: Optional[int] = None,
    ):
        """Yield one fully checked batch at a time; never skip unreadable files.

        ``written_from_ms`` and ``written_to_ms`` leave out the files whose
        names say that they were written before or after.  A file whose name
        has no time is never left out; with *reverse* such files come first.
        """
        if pa is None or pq is None:
            raise ImportError("pyarrow is required to read audit Parquet files")

        files = self.list_partition_files(org, year, month, day)
        if not files:
            return
        storage = self._get_storage()

        for file_path in sorted(files, key=lambda path: (written_at_ms(path) is None, path), reverse=reverse):
            written = written_at_ms(file_path)
            if written is not None and (
                (written_from_ms is not None and written + 999 < written_from_ms)
                or (written_to_ms is not None and written > written_to_ms)
            ):
                continue
            raw_bytes = storage.read_bytes(file_path)
            file_hash = compute_file_hash(raw_bytes)
            # On this thread alone. A batch is small, and the threads that
            # read_table starts now and then abort a process that ends soon
            # after (exit code 134), such as a script that writes an export.
            table = pq.ParquetFile(io.BytesIO(raw_bytes)).read(use_threads=False)
            rows = table.to_pydict()
            num_rows = table.num_rows
            if num_rows == 0:
                continue

            events = [
                {col: rows[col][i] for col in rows}
                for i in range(num_rows)
            ]
            chain_hash = events[0].get("chain_hash", "")
            instance_id = events[0].get("instance_id", "")
            event_ids = sorted(str(e.get("event_id", "")) for e in events)
            timestamps = [int(e.get("timestamp_ms", 0)) for e in events]
            yield {
                "file_path": file_path,
                "file_hash": file_hash,
                "chain_hash": chain_hash,
                "instance_id": instance_id,
                "event_ids": event_ids,
                "event_count": num_rows,
                "events": events,
                "min_timestamp_ms": min(timestamps) if timestamps else 0,
            }

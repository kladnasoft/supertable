# route: supertable.audit.chain
"""
Tamper-evident hash chain for the audit trail.

Each server instance maintains its own SHA-256 chain. A daily Merkle
proof aggregates all instance chains into a single verifiable root.

Design:
  batch_hash = SHA-256(sorted_event_ids + parquet_file_hash)
  chain_hash = SHA-256(previous_chain_hash + batch_hash)

The chain head is persisted in Redis for fast append and in storage
as daily proof files for offline verification.

Compliance: DORA Art. 12 (record keeping), SOC 2 CC7.3 (forensic integrity).
"""
from __future__ import annotations

import hashlib
import hmac
import json
import logging
import time
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

GENESIS_HASH = "0" * 64  # Chain starts here (no previous batch)


# ---------------------------------------------------------------------------
# Hash computation
# ---------------------------------------------------------------------------

def compute_batch_hash(event_ids: List[str], file_hash: str = "") -> str:
    """Hash a batch of event IDs plus a digest binding the batch payload.

    Event IDs are sorted to ensure deterministic ordering regardless
    of the order events were queued.

    *file_hash* is whatever digest the caller uses to bind the batch's
    contents — see :func:`compute_content_hash`.  Event ids alone record
    *which* events were written but nothing about *what* they said, so a chain
    built from ids only stays valid after an event's fields are edited in
    place.
    """
    payload = "\n".join(sorted(event_ids)) + "\n" + (file_hash or "")
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def compute_content_hash(event_hashes: List[str]) -> str:
    """Digest binding the CONTENT of every event in a batch.

    Feeds :func:`compute_batch_hash` so the chain covers event fields, not
    just their ids: altering ``detail`` / ``actor_id`` / ``outcome`` while
    preserving ``event_id`` now breaks verification.  Sorted for the same
    reason event ids are — queue order must not change the digest.
    """
    if not event_hashes:
        return ""
    payload = "\n".join(sorted(event_hashes))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def compute_chain_hash(previous_hash: str, batch_hash: str) -> str:
    """Extend the chain: SHA-256(previous || batch)."""
    payload = (previous_hash or GENESIS_HASH) + batch_hash
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def compute_file_hash(data: bytes) -> str:
    """SHA-256 of raw file bytes (Parquet file content)."""
    return hashlib.sha256(data).hexdigest()


# ---------------------------------------------------------------------------
# Per-instance chain state
# ---------------------------------------------------------------------------

@dataclass
class InstanceChain:
    """Mutable chain state for a single server instance.

    Thread-safety: callers must hold a lock when calling advance().
    The AuditLogger holds this lock.
    """
    instance_id: str
    head: str = GENESIS_HASH
    batch_count: int = 0

    def advance(self, event_ids: List[str], file_hash: str = "") -> str:
        """Append a batch to the chain. Returns the new chain head."""
        batch_hash = compute_batch_hash(event_ids, file_hash)
        self.head = compute_chain_hash(self.head, batch_hash)
        self.batch_count += 1
        return self.head

    def to_dict(self) -> Dict[str, Any]:
        return {
            "instance_id": self.instance_id,
            "head": self.head,
            "batch_count": self.batch_count,
        }

    @classmethod
    def from_dict(cls, d: Dict[str, Any]) -> "InstanceChain":
        return cls(
            instance_id=d.get("instance_id", ""),
            head=d.get("head", GENESIS_HASH),
            batch_count=int(d.get("batch_count", 0)),
        )


# ---------------------------------------------------------------------------
# Daily Merkle proof (aggregates all instance chains)
# ---------------------------------------------------------------------------

@dataclass
class MerkleProof:
    """Daily aggregation of all instance chains into a single verifiable root."""
    date: str = ""  # "2025-01-15"
    instances: Dict[str, Dict[str, Any]] = field(default_factory=dict)
    merkle_root: str = ""
    total_events: int = 0
    created_ms: int = field(default_factory=lambda: int(time.time() * 1000))
    signature: str = ""

    def add_instance(
        self,
        chain: InstanceChain,
        event_count: int = 0,
        *,
        start_head: Optional[str] = None,
        start_batch_count: Optional[int] = None,
    ) -> None:
        """Register an instance chain and its optional retained-range anchor."""
        record = {
            "head": chain.head,
            "batches": chain.batch_count,
        }
        if start_head is not None:
            record["start_head"] = start_head
        if start_batch_count is not None:
            record["start_batch_count"] = int(start_batch_count)
        self.instances[chain.instance_id] = record
        self.total_events += event_count

    def compute_root(self) -> str:
        """Compute the Merkle root from sorted instance heads.

        Sorting by instance_id ensures deterministic root regardless
        of the order instances are added.
        """
        if not self.instances:
            self.merkle_root = GENESIS_HASH
            return self.merkle_root

        sorted_heads = [
            self.instances[k]["head"]
            for k in sorted(self.instances.keys())
        ]
        combined = "\n".join(sorted_heads)
        self.merkle_root = hashlib.sha256(combined.encode("utf-8")).hexdigest()
        return self.merkle_root

    def to_dict(self) -> Dict[str, Any]:
        return {
            "date": self.date,
            "instances": self.instances,
            "merkle_root": self.merkle_root,
            "total_events": self.total_events,
            "created_ms": self.created_ms,
            "signature": self.signature,
        }

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), indent=2, ensure_ascii=False)

    @classmethod
    def from_dict(cls, d: Dict[str, Any]) -> "MerkleProof":
        """The proof that :meth:`to_dict` made; ValueError for anything else.

        Whoever can write to the archive can put anything in its place, and
        what cannot be verified then must not look like an outage.
        """
        try:
            proof = cls(
                date=d.get("date", ""),
                instances=d.get("instances", {}),
                merkle_root=d.get("merkle_root", ""),
                total_events=int(d.get("total_events", 0)),
                created_ms=int(d.get("created_ms", 0)),
                signature=str(d.get("signature", "")),
            )
            heads = [record["head"] for record in proof.instances.values()]
            # Its root and signature are made of this text.
            json.dumps(proof.to_dict(), allow_nan=False, ensure_ascii=False).encode("utf-8")
        except (AttributeError, KeyError, TypeError, ValueError, OverflowError) as e:
            raise ValueError(f"{type(e).__name__}: {e}") from e
        if not all(isinstance(text, str) for text in (proof.date, proof.merkle_root, *heads)):
            raise ValueError("its date, root and heads must be text")
        if proof.created_ms < 0 or not proof.signature.isascii():
            raise ValueError("its time or its signature cannot be one")
        return proof


def _proof_signature(proof: MerkleProof, key: str) -> str:
    document = proof.to_dict()
    document.pop("signature", None)
    canonical = json.dumps(document, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hmac.new(key.encode("utf-8"), canonical.encode("utf-8"), hashlib.sha256).hexdigest()


def sign_merkle_proof(proof: MerkleProof, key: str) -> str:
    """Authenticate all proof fields with a key held outside audit storage."""
    if not key:
        raise ValueError("SUPERTABLE_AUDIT_PROOF_KEY is required to sign audit proofs")
    proof.signature = _proof_signature(proof, key)
    return proof.signature


def verify_merkle_signature(proof: MerkleProof, key: str) -> Dict[str, Any]:
    """Verify a proof signature and identify missing versus forged state."""
    if not key:
        return {"valid": False, "reason": "missing_key"}
    if not proof.signature:
        return {"valid": False, "reason": "missing_signature"}
    valid = hmac.compare_digest(_proof_signature(proof, key), proof.signature)
    return {"valid": valid, "reason": "verified" if valid else "mismatch"}


# ---------------------------------------------------------------------------
# Verification
# ---------------------------------------------------------------------------

def verify_batch_chain(
    batches: List[Dict[str, Any]],
    expected_head: str,
    starting_hash: str = GENESIS_HASH,
) -> Dict[str, Any]:
    """Verify a sequence of batches against an expected chain head.

    Each batch dict must contain:
      - event_ids: List[str]
      - file_hash: str
      - chain_hash: str (the recorded chain hash after this batch)

    Returns:
      {"valid": bool, "batches_checked": int, "gaps": [...], "computed_head": str}
    """
    current = starting_hash
    gaps = []
    checked = 0

    for i, batch in enumerate(batches):
        event_ids = batch.get("event_ids", [])
        file_hash = batch.get("file_hash", "")
        recorded_hash = batch.get("chain_hash", "")

        batch_hash = compute_batch_hash(event_ids, file_hash)
        expected = compute_chain_hash(current, batch_hash)

        if expected != recorded_hash:
            gaps.append({
                "batch_index": i,
                "expected": expected,
                "recorded": recorded_hash,
                "previous_hash": current,
            })

        current = recorded_hash  # Continue with recorded hash to detect further gaps
        checked += 1

    return {
        "valid": len(gaps) == 0 and current == expected_head,
        "batches_checked": checked,
        "gaps": gaps,
        "computed_head": current,
        "expected_head": expected_head,
    }


def verify_merkle_proof(proof: MerkleProof) -> Dict[str, Any]:
    """Verify a daily Merkle proof by recomputing the root.

    Returns:
      {"valid": bool, "computed_root": str, "recorded_root": str}
    """
    recomputed = MerkleProof(
        date=proof.date,
        instances=proof.instances,
        total_events=proof.total_events,
    )
    computed_root = recomputed.compute_root()

    return {
        "valid": computed_root == proof.merkle_root,
        "computed_root": computed_root,
        "recorded_root": proof.merkle_root,
        "instance_count": len(proof.instances),
        "date": proof.date,
    }

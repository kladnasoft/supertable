from __future__ import annotations

import importlib
import importlib.util
import sys
from types import ModuleType, SimpleNamespace
from unittest.mock import MagicMock

import pytest

from supertable.audit.chain import (
    GENESIS_HASH,
    MerkleProof,
    compute_batch_hash,
    compute_chain_hash,
    compute_content_hash,
    sign_merkle_proof,
    verify_merkle_signature,
)
from supertable.audit.events import AuditEvent
from supertable.audit.reader import verify_chain_integrity
from supertable.audit.writer_parquet import ParquetAuditWriter


DATE = "2026-12-22"
INSTANCE = "audit-host-1"
PROOF_KEY = "synthetic-audit-proof-key"


def _load_middleware(monkeypatch):
    if importlib.util.find_spec("starlette") is None:
        starlette = ModuleType("starlette")
        starlette.__path__ = []
        base = ModuleType("starlette.middleware.base")
        requests = ModuleType("starlette.requests")
        responses = ModuleType("starlette.responses")

        class BaseHTTPMiddleware:
            def __init__(self, app):
                self.app = app

        base.BaseHTTPMiddleware = BaseHTTPMiddleware
        requests.Request = type("Request", (), {})
        responses.Response = type("Response", (), {})
        monkeypatch.setitem(sys.modules, "starlette", starlette)
        monkeypatch.setitem(sys.modules, "starlette.middleware.base", base)
        monkeypatch.setitem(sys.modules, "starlette.requests", requests)
        monkeypatch.setitem(sys.modules, "starlette.responses", responses)
    sys.modules.pop("supertable.audit.middleware", None)
    return importlib.import_module("supertable.audit.middleware")


def _honest_day():
    head = GENESIS_HASH
    batches = []
    event_count = 0
    for batch_index in range(2):
        events = [
            AuditEvent(
                event_id=f"event-{batch_index}-{row}",
                timestamp_ms=1_700_000_000_000 + batch_index * 100 + row,
                category="system",
                action="service_start",
                organization="org",
                detail=f"batch={batch_index},row={row}",
                instance_id=INSTANCE,
            )
            for row in range(2)
        ]
        ids = sorted(event.event_id for event in events)
        content_hash = compute_content_hash([event.event_hash() for event in events])
        head = compute_chain_hash(head, compute_batch_hash(ids, content_hash))
        event_dicts = []
        for event in events:
            value = event.to_dict()
            value["chain_hash"] = head
            event_dicts.append(value)
        batches.append({
            "file_path": f"org/__audit__/batch-{batch_index}.parquet",
            "file_hash": "unused-file-digest",
            "chain_hash": head,
            "instance_id": INSTANCE,
            "event_ids": ids,
            "event_count": len(event_dicts),
            "events": event_dicts,
            "min_timestamp_ms": min(event["timestamp_ms"] for event in event_dicts),
        })
        event_count += len(event_dicts)
    proof = MerkleProof(date=DATE, total_events=event_count)
    proof.instances[INSTANCE] = {
        "head": head,
        "batches": len(batches),
        "start_head": GENESIS_HASH,
        "start_batch_count": 0,
    }
    proof.compute_root()
    sign_merkle_proof(proof, PROOF_KEY)
    return batches, proof


def _install_day(monkeypatch, batches, proof):
    config_module = importlib.import_module("supertable.config.settings")
    monkeypatch.setattr(config_module, "settings", SimpleNamespace(SUPERTABLE_AUDIT_PROOF_KEY=PROOF_KEY))
    monkeypatch.setattr(
        ParquetAuditWriter,
        "read_batch_events",
        lambda self, *args, **kwargs: batches,
    )
    if isinstance(proof, BaseException):
        monkeypatch.setattr(
            ParquetAuditWriter,
            "load_chain_proof",
            lambda self, *args, **kwargs: (_ for _ in ()).throw(proof),
        )
    else:
        monkeypatch.setattr(
            ParquetAuditWriter,
            "load_chain_proof",
            lambda self, *args, **kwargs: proof,
        )


def test_two_content_hashed_batches_verify_from_an_explicit_anchor(monkeypatch):
    batches, proof = _honest_day()
    _install_day(monkeypatch, batches, proof)

    result = verify_chain_integrity("org", DATE)

    assert result["status"] == "valid"
    assert result["valid"] is True
    assert result["total_batches"] == 2
    assert result["total_events"] == 4
    assert result["instances"][INSTANCE]["gaps"] == []


def test_editing_event_content_invalidates_the_first_batch(monkeypatch):
    batches, proof = _honest_day()
    batches[0]["events"][0]["detail"] = "tampered"
    _install_day(monkeypatch, batches, proof)

    result = verify_chain_integrity("org", DATE)

    assert result["status"] == "invalid"
    assert result["valid"] is False
    assert result["instances"][INSTANCE]["gaps"]


@pytest.mark.parametrize("deleted_index", [0, 1])
def test_deleting_either_batch_is_detected(monkeypatch, deleted_index):
    batches, proof = _honest_day()
    del batches[deleted_index]
    _install_day(monkeypatch, batches, proof)

    result = verify_chain_integrity("org", DATE)

    assert result["status"] == "invalid"
    assert result["valid"] is False


def test_missing_proof_is_incomplete(monkeypatch):
    batches, _ = _honest_day()
    _install_day(monkeypatch, batches, None)

    result = verify_chain_integrity("org", DATE)

    assert result["status"] == "incomplete"
    assert result["valid"] is False


def test_a_later_day_without_its_starting_anchor_is_incomplete(monkeypatch):
    batches, proof = _honest_day()
    del proof.instances[INSTANCE]["start_head"]
    del proof.instances[INSTANCE]["start_batch_count"]
    proof.instances[INSTANCE]["batches"] = 10
    proof.compute_root()
    sign_merkle_proof(proof, PROOF_KEY)
    _install_day(monkeypatch, batches, proof)

    result = verify_chain_integrity("org", DATE)

    assert result["status"] == "incomplete"
    assert result["valid"] is False


def test_no_data_is_not_an_integrity_success(monkeypatch):
    _install_day(monkeypatch, [], None)

    result = verify_chain_integrity("org", DATE)

    assert result["status"] == "no_data"
    assert result["valid"] is False


def test_recomputing_unkeyed_hashes_does_not_forge_a_signed_history(monkeypatch):
    batches, proof = _honest_day()
    batches[0]["events"][0]["detail"] = "forged"
    head = GENESIS_HASH
    for batch in batches:
        hashes = [AuditEvent.from_dict(event).event_hash() for event in batch["events"]]
        ids = sorted(event["event_id"] for event in batch["events"])
        head = compute_chain_hash(head, compute_batch_hash(ids, compute_content_hash(hashes)))
        batch["chain_hash"] = head
        batch["event_ids"] = ids
        for event in batch["events"]:
            event["chain_hash"] = head
    proof.instances[INSTANCE]["head"] = head
    proof.compute_root()
    _install_day(monkeypatch, batches, proof)

    result = verify_chain_integrity("org", DATE)

    assert result["status"] == "invalid"
    assert result["signature"]["reason"] == "mismatch"


def test_missing_proof_key_makes_the_result_incomplete(monkeypatch):
    batches, proof = _honest_day()
    _install_day(monkeypatch, batches, proof)
    config_module = importlib.import_module("supertable.config.settings")
    monkeypatch.setattr(config_module, "settings", SimpleNamespace(SUPERTABLE_AUDIT_PROOF_KEY=""))

    result = verify_chain_integrity("org", DATE)

    assert result["status"] == "incomplete"
    assert result["signature"]["reason"] == "missing_key"


def test_legacy_unsigned_proof_is_incomplete(monkeypatch):
    batches, proof = _honest_day()
    proof.signature = ""
    _install_day(monkeypatch, batches, proof)

    result = verify_chain_integrity("org", DATE)

    assert result["status"] == "incomplete"
    assert result["signature"]["reason"] == "missing_signature"


def test_save_chain_proof_signs_and_missing_key_does_not_write(monkeypatch):
    config_module = importlib.import_module("supertable.config.settings")
    storage = MagicMock()
    writer = ParquetAuditWriter(storage=storage)
    _, proof = _honest_day()
    monkeypatch.setattr(config_module, "settings", SimpleNamespace(SUPERTABLE_AUDIT_PROOF_KEY=PROOF_KEY))

    assert writer.save_chain_proof("org", proof) is True
    stored = storage.write_json.call_args.args[1]
    assert verify_merkle_signature(
        MerkleProof.from_dict(stored), PROOF_KEY,
    ) == {"valid": True, "reason": "verified"}

    storage.write_json.reset_mock()
    monkeypatch.setattr(config_module, "settings", SimpleNamespace(SUPERTABLE_AUDIT_PROOF_KEY=""))
    assert writer.save_chain_proof("org", proof) is False
    storage.write_json.assert_not_called()


def test_an_unreadable_batch_is_an_error_not_a_partial_verification(monkeypatch):
    _, proof = _honest_day()
    _install_day(monkeypatch, OSError("storage unavailable"), proof)
    monkeypatch.setattr(
        ParquetAuditWriter,
        "read_batch_events",
        lambda self, *args, **kwargs: (_ for _ in ()).throw(OSError("storage unavailable")),
    )

    result = verify_chain_integrity("org", DATE)

    assert result["status"] == "error"
    assert result["valid"] is False
    assert "storage unavailable" in result["error"]


def test_failed_parquet_write_is_not_acknowledged():
    storage = MagicMock()
    storage.write_bytes.side_effect = OSError("disk full")
    writer = ParquetAuditWriter(storage=storage)

    with pytest.raises(OSError, match="disk full"):
        writer.write_batch("org", [AuditEvent(event_id="one").to_dict()])


def test_query_parameters_cannot_select_an_audit_tenant(monkeypatch):
    middleware_module = _load_middleware(monkeypatch)
    from supertable.config.settings import settings

    request = SimpleNamespace(
        state=SimpleNamespace(session_org=None),
        query_params={"org": "other_tenant", "organization": "other_tenant"},
    )

    assert middleware_module._extract_org(request) == settings.SUPERTABLE_ORGANIZATION
    assert middleware_module._extract_org(request) != "other_tenant"

    request.state.session_org = "authenticated_tenant"
    assert middleware_module._extract_org(request) == "authenticated_tenant"


def test_error_event_uses_authenticated_tenant_not_query_parameter(monkeypatch):
    import supertable.audit as audit_package
    middleware_module = _load_middleware(monkeypatch)

    emitted = []
    monkeypatch.setattr(audit_package, "emit", lambda **kwargs: emitted.append(kwargs))
    request = SimpleNamespace(
        state=SimpleNamespace(
            session_org="authenticated_tenant",
            session_username="alice",
            correlation_id="correlation",
        ),
        query_params={"org": "other_tenant"},
        client=None,
        headers={},
        url=SimpleNamespace(path="/failure"),
        method="GET",
    )

    middleware_module.AuditMiddleware(object())._emit_error_event(request, 500, "failure", 0)

    assert len(emitted) == 1
    assert emitted[0]["organization"] == "authenticated_tenant"

"""A day that retention deleted is "no data", not "invalid".

Retention deleted the folder of a day and left its proof, which then named
batches that are not there: what verification takes for tampering.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

import supertable.config.settings as config
from supertable.audit import reader, retention
from supertable.audit.chain import InstanceChain, MerkleProof, compute_content_hash
from supertable.audit.events import AuditEvent
from supertable.audit.writer_parquet import ParquetAuditWriter
from supertable.storage.local_storage import LocalStorage

TODAY = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
EXPIRED, OLDER, KEPT = (TODAY - timedelta(days=days) for days in (31, 40, 29))


class Store(LocalStorage):
    """Fails to delete what ``refuse`` accepts, and may end the run there."""

    def refuse(self, path):
        return None

    def delete(self, path):
        error = self.refuse(path)
        if error is not None:
            raise error
        super().delete(path)


class Killed(BaseException):
    """The process ends here."""


@pytest.fixture
def archive(monkeypatch, tmp_path):
    """Three days, each with one batch and its signed proof."""
    store = Store(root=str(tmp_path))
    monkeypatch.setattr("supertable.storage.storage_factory.get_storage", lambda *_args: store)
    monkeypatch.setattr(config, "settings", SimpleNamespace(
        SUPERTABLE_AUDIT_RETENTION_DAYS=30, SUPERTABLE_AUDIT_PROOF_KEY="a key for this test"))
    emitted = []
    monkeypatch.setattr("supertable.audit.emit", lambda **event: emitted.append(event))
    hold = [False]
    monkeypatch.setattr(retention, "_legal_hold", lambda org: (hold[0], "legal hold" if hold[0] else ""))
    for day in (OLDER, EXPIRED, KEPT):
        at_ms = int(day.timestamp() * 1000)
        event = AuditEvent(
            event_id=f"{day:%Y%m%d}", timestamp_ms=at_ms, instance_id="host-1",
            severity="info", outcome="success", actor_type="system",  # as emit() passes them
        )
        chain = InstanceChain("host-1")
        head = chain.advance([event.event_id], compute_content_hash([event.event_hash()]))
        ParquetAuditWriter().write_batch("acme", [{**event.to_dict(), "chain_hash": head}], partition_ms=at_ms)
        proof = MerkleProof(date=f"{day:%Y-%m-%d}")
        proof.add_instance(chain, event_count=1)
        proof.compute_root()
        assert ParquetAuditWriter().save_chain_proof("acme", proof)
        assert _status(day) == "valid"
    return SimpleNamespace(store=store, emitted=emitted, hold=hold)


def _status(day):
    return reader.verify_chain_integrity("acme", f"{day:%Y-%m-%d}")["status"]


def _folder(day):
    return f"acme/__audit__/year={day:%Y}/month={day:%m}/day={day:%d}"


def _proof(day):
    return f"acme/__audit__/_chain/chain_{day:%Y%m%d}.json"


def _proofs(archive):
    return archive.store.list_files("acme/__audit__/_chain")


def test_the_proof_goes_with_its_day(archive):
    result = retention.enforce_retention("acme")

    assert [_status(day) for day in (OLDER, EXPIRED, KEPT)] == ["no_data", "no_data", "valid"]
    assert _proofs(archive) == [_proof(KEPT)]
    assert (result["deleted_partitions"], result["deleted_proofs"], result["errors"]) == (2, 2, [])
    # Core lets nothing but the folders of days pass here.
    assert result["deleted_paths"] == [_folder(OLDER), _folder(EXPIRED)]
    assert '"deleted_proofs":2' in archive.emitted[0]["detail"]


@pytest.mark.parametrize("the_only_days_left", [False, True])
def test_a_proof_an_earlier_run_left_behind_goes(archive, the_only_days_left):
    archive.store.delete(_folder(OLDER))
    if the_only_days_left:
        archive.store.delete(_folder(EXPIRED))
        archive.store.delete(_folder(KEPT))
    assert _status(OLDER) == "invalid"

    retention.enforce_retention("acme")

    assert _status(OLDER) == _status(EXPIRED) == "no_data"
    # The proof of a day that is not due says that its batches are missing.
    assert _proofs(archive) == [_proof(KEPT)]
    assert _status(KEPT) == ("invalid" if the_only_days_left else "valid")


@pytest.mark.parametrize("cut_at", range(4))
def test_a_run_that_is_cut_off_leaves_no_false_alarm(archive, cut_at):
    deletions = []

    def cut(path):
        deletions.append(path)
        return Killed() if len(deletions) > cut_at else None

    archive.store.refuse = cut
    with pytest.raises(Killed):
        retention.enforce_retention("acme")

    assert "invalid" not in {_status(day) for day in (OLDER, EXPIRED, KEPT)}
    archive.store.refuse = lambda path: None
    retention.enforce_retention("acme")
    assert [_status(day) for day in (OLDER, EXPIRED, KEPT)] == ["no_data", "no_data", "valid"]


def test_a_day_whose_proof_cannot_be_deleted_stays(archive):
    archive.store.refuse = lambda path: OSError("no") if path == _proof(OLDER) else None

    result = retention.enforce_retention("acme")

    assert [_status(day) for day in (OLDER, EXPIRED, KEPT)] == ["valid", "no_data", "valid"]
    assert result["errors"] == [f"{_proof(OLDER)}: no"]


def test_nothing_is_deleted_when_the_proofs_cannot_be_listed(archive, monkeypatch):
    def failing(self, org):
        raise OSError("no listing")

    monkeypatch.setattr(ParquetAuditWriter, "list_chain_proofs", failing)

    result = retention.enforce_retention("acme")

    assert result["deleted_partitions"] == 0 and "no listing" in result["errors"][0]
    assert [_status(day) for day in (OLDER, EXPIRED, KEPT)] == ["valid"] * 3


def test_a_legal_hold_keeps_the_proofs(archive):
    archive.store.delete(_folder(OLDER))
    archive.hold[0] = True

    assert retention.enforce_retention("acme")["skipped_legal_hold"] is True

    assert _proofs(archive) == [_proof(OLDER), _proof(EXPIRED), _proof(KEPT)]


def test_other_files_beside_the_proofs_are_left_alone(archive):
    others = ["chain_20180230.json", "chain_2018.json", "notes.txt", "chain_20180101.json.bak"]
    for name in others:
        archive.store.write_text(f"acme/__audit__/_chain/{name}", "{}")

    retention.enforce_retention("acme")

    left = {path.rsplit("/", 1)[1] for path in _proofs(archive)}
    assert left == {*others, f"chain_{KEPT:%Y%m%d}.json"}

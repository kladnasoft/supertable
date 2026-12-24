"""A proof made while its day still runs covers what was there, no more.

The next event made such a day "invalid", the word for tampering. A batch that
goes on from the proven head, or of a process the proof cannot know, is later.
Such a day is "incomplete", with later batches or without: whether one of them
was taken away, the proof cannot say. Whatever else differs stays "invalid".
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

import supertable.config.settings as config
from supertable.audit import reader
from supertable.audit.chain import InstanceChain, MerkleProof, compute_content_hash, sign_merkle_proof
from supertable.audit.events import AuditEvent
from supertable.audit.writer_parquet import ParquetAuditWriter, _chain_proof_path
from supertable.storage.local_storage import LocalStorage

KEY = "a key for this test"
DAY = "2026-05-20"
MIDNIGHT = datetime(2026, 5, 20, tzinfo=timezone.utc)
HOUR = 3_600_000


def _at(hours):
    return int(MIDNIGHT.timestamp() * 1000) + int(hours * HOUR)


class Archive:
    """Batches of one event an hour, as the logger chains and files them."""

    def __init__(self):
        self.writer = ParquetAuditWriter()
        self.store = self.writer._get_storage()
        self.chains = {}
        self.paths = {}

    def batch(self, hour, instance="host-1", happened=None):
        event = AuditEvent(
            event_id=f"{instance}-{hour}", timestamp_ms=_at(hour if happened is None else happened),
            organization="acme", detail="as it was", instance_id=instance,
            severity="info", outcome="success", actor_type="system",  # as emit() passes them
        )
        chain = self.chains.setdefault(instance, InstanceChain(instance))
        head = chain.advance([event.event_id], compute_content_hash([event.event_hash()]))
        self.paths[hour] = self.put({**event.to_dict(), "chain_hash": head}, _at(hour))

    def put(self, event, written_ms):
        return self.writer.write_batch("acme", [event], partition_ms=written_ms)["path"]

    def event(self, hour):
        year, month, day = MIDNIGHT.year, MIDNIGHT.month, MIDNIGHT.day
        return next(
            batch["events"][0] for batch in self.writer.iter_batch_events("acme", year, month, day)
            if batch["file_path"] == self.paths[hour]
        )

    def change(self, hour, **fields):
        event = {**self.event(hour), **fields}
        self.store.delete(self.paths[hour])
        self.paths[hour] = self.put(event, _at(hour))

    def prove(self, at_hour, anchored=True):
        """The proof as it could be made from what is there at *at_hour*,
        put where it belongs without asking whether the day is over."""
        proof = MerkleProof(date=DAY, created_ms=_at(at_hour))
        for chain in self.chains.values():
            start = {"start_head": "0" * 64, "start_batch_count": 0} if anchored else {}
            proof.add_instance(chain, event_count=chain.batch_count, **start)
        proof.compute_root()
        sign_merkle_proof(proof, KEY)
        self.store.write_json(_chain_proof_path("acme", "20260520"), proof.to_dict())


@pytest.fixture
def archive(monkeypatch, tmp_path):
    store = LocalStorage(root=str(tmp_path))
    monkeypatch.setattr("supertable.storage.storage_factory.get_storage", lambda *_args: store)
    monkeypatch.setattr(config, "settings", SimpleNamespace(
        SUPERTABLE_AUDIT_PROOF_KEY=KEY, SUPERTABLE_AUDIT_PROOF_ALLOW_OPEN_DAY=False))
    made = Archive()
    for hour in (1, 2, 3):
        made.batch(hour)
    return made


def _verify():
    return reader.verify_chain_integrity("acme", DAY)


@pytest.mark.parametrize("later", [
    [(5, "host-1")], [(5, "host-1"), (6, "host-1")], [(5, "host-2")], [(5, "host-1"), (6, "host-2")],
    [(4.01, "host-2")],  # on its way to the archive when the proof was made
])
def test_later_batches_make_a_running_day_incomplete(archive, later):
    archive.prove(at_hour=4.02)
    before = _verify()
    assert (before["status"], before["uncovered_batches"]) == ("incomplete", 0)
    assert ["whether later batches are missing" in str(problem) for problem in before["problems"]] == [True]

    for hour, instance in later:
        archive.batch(hour, instance)

    result = _verify()
    assert result["status"] == "incomplete" and result["valid"] is False
    assert (result["uncovered_batches"], result["uncovered_events"]) == (len(later), len(later))
    assert any("later batch(es)" in str(problem) for problem in result["problems"])

    # Taking them away again made the day "valid".
    for hour, _instance in later:
        archive.store.delete(archive.paths[hour])
    assert _verify() == before


@pytest.mark.parametrize("anchored", [True, False])
def test_a_proof_without_an_anchor_gives_no_false_alarm_either(archive, anchored):
    archive.prove(at_hour=4, anchored=anchored)
    archive.batch(5)

    assert _verify()["status"] == "incomplete"


def _swap(archive):
    first, second = archive.event(1), archive.event(2)
    archive.change(1, chain_hash=second["chain_hash"])
    archive.change(2, chain_hash=first["chain_hash"])


TAMPERING = {
    "the first batch is missing": lambda a: a.store.delete(a.paths[1]),
    "one in the middle is missing": lambda a: a.store.delete(a.paths[2]),
    "the last proven one is missing": lambda a: a.store.delete(a.paths[3]),
    "the first is changed": lambda a: a.change(1, detail="changed"),
    "the last proven one is changed": lambda a: a.change(3, detail="changed"),
    "the time of an event is changed": lambda a: a.change(2, timestamp_ms=_at(2.5)),
    "two are reordered": _swap,
    "one is there twice": lambda a: a.put(a.event(2), _at(2.5)),
    "one is inserted into the chain": lambda a: a.put({**a.event(2), "event_id": "new"}, _at(2.5)),
    "one of another process is inserted": lambda a: a.put(
        {**a.event(2), "event_id": "new", "instance_id": "host-9"}, _at(2.5)),
    "a process is gone": lambda a: a.store.delete(a.paths[0.5]),
}


@pytest.mark.parametrize("later", [False, True])
@pytest.mark.parametrize("what", TAMPERING)
def test_tampering_with_what_the_proof_covers_stays_invalid(archive, what, later):
    if what == "a process is gone":
        archive.batch(0.5, "host-2")
    archive.prove(at_hour=4)
    if later:
        archive.batch(5)
        archive.batch(6, "host-3")

    TAMPERING[what](archive)

    result = _verify()
    assert result["status"] == "invalid", what


@pytest.mark.parametrize("what", sorted({*TAMPERING} - {"the first is changed", "two are reordered"}))
def test_a_proof_without_an_anchor_hides_no_tampering(archive, what):
    """The batch that begins the chain is the anchor. When that one is changed,
    as the two do that are left out here, the day stays "incomplete"."""
    if what == "a process is gone":
        archive.batch(0.5, "host-2")
    archive.prove(at_hour=4, anchored=False)
    archive.batch(5)
    result = _verify()
    assert (result["status"], result["uncovered_batches"]) == ("incomplete", 1)

    TAMPERING[what](archive)

    assert _verify()["status"] == "invalid", what


@pytest.mark.parametrize("tamper", [
    lambda a: a.change(6, detail="changed"),
    lambda a: a.store.delete(a.paths[5]),
])
def test_later_batches_that_do_not_go_on_from_the_proof_are_invalid(archive, tamper):
    archive.prove(at_hour=4)
    archive.batch(5)
    archive.batch(6)

    tamper(archive)

    result = _verify()
    assert result["status"] == "invalid" and result["uncovered_batches"] == 0


@pytest.mark.parametrize("instance", ["host-1", "host-2"])
def test_nothing_is_later_than_a_proof_of_a_closed_day(archive, instance):
    archive.prove(at_hour=30)
    assert _verify()["status"] == "valid"

    archive.batch(23.9, instance)

    assert _verify()["status"] == "invalid"


def test_a_proof_of_a_closed_day_cannot_be_dated_back(archive):
    """Its signature covers the time it was made."""
    archive.prove(at_hour=30)
    archive.batch(23.9)
    path = _chain_proof_path("acme", "20260520")
    archive.store.write_json(path, {**archive.store.read_json(path), "created_ms": _at(4)})

    assert _verify()["status"] == "invalid"


@pytest.mark.parametrize("closed", [False, True])
def test_an_event_recorded_after_a_later_one_is_no_tampering(archive, closed):
    archive.batch(3.1, happened=0.1)  # before the events of all other batches
    archive.prove(at_hour=30 if closed else 4)
    assert _verify()["status"] == ("valid" if closed else "incomplete")
    if not closed:
        archive.batch(5, happened=0.2)
        assert _verify()["status"] == "incomplete"


# --------------------------------------------------------------------------- #
# Signing
# --------------------------------------------------------------------------- #

def _sign(monkeypatch, now):
    proof = MerkleProof(date=DAY)
    proof.compute_root()
    monkeypatch.setattr("supertable.audit.writer_parquet.time.time", lambda: now.timestamp())
    return ParquetAuditWriter().save_chain_proof("acme", proof)


@pytest.mark.parametrize("hours,signed", [(12, False), (24.1, False), (29.9, False), (30, True), (999, True)])
def test_a_day_is_signed_when_its_last_batch_is_stored(archive, monkeypatch, caplog, hours, signed):
    with caplog.at_level("ERROR"):
        assert _sign(monkeypatch, MIDNIGHT + timedelta(hours=hours)) is signed

    assert ParquetAuditWriter().list_chain_proofs("acme") == (
        [_chain_proof_path("acme", "20260520")] if signed else [])
    assert ("can be signed from 2026-05-21T06:00:00+00:00" in caplog.text) is not signed


def test_a_proof_made_too_early_is_not_signed_later_either(archive, monkeypatch, caplog):
    """It would be stored as the day's proof, and never make the day valid."""
    proof = MerkleProof(date=DAY, created_ms=_at(29.9))
    proof.compute_root()
    monkeypatch.setattr("supertable.audit.writer_parquet.time.time", lambda: _at(31) / 1000)

    with caplog.at_level("ERROR"):
        assert ParquetAuditWriter().save_chain_proof("acme", proof) is False

    assert "with a proof made then" in caplog.text


def test_the_setting_signs_a_running_day(archive, monkeypatch):
    config.settings.SUPERTABLE_AUDIT_PROOF_ALLOW_OPEN_DAY = True

    assert _sign(monkeypatch, MIDNIGHT + timedelta(hours=12)) is True


def _rename(archive, hour, to_hour):
    """The file of the batch of *hour* under the name of another hour."""
    old = archive.paths[hour]
    name = f"audit_{datetime.fromtimestamp(_at(to_hour) / 1000, tz=timezone.utc):%Y%m%d_%H%M%S}_"
    folder, _, file = old.rpartition("/")
    new = f"{folder}/{name}{file.split('_', 3)[3]}"
    archive.store.write_bytes(new, archive.store.read_bytes(old))
    archive.store.delete(old)


def _found(hour):
    around = {"start_ms": _at(hour) - HOUR // 4, "end_ms": _at(hour) + HOUR // 4}
    return [e["event_id"] for e in reader.query_audit_log("acme", source="parquet", **around)]


def test_a_file_renamed_to_another_day_is_not_valid(archive):
    """The proof covers what is in the files, but a query goes by their names."""
    archive.prove(at_hour=31)
    assert _verify()["status"] == "valid" and _found(2) == ["host-1-2"]

    _rename(archive, 2, to_hour=-22)

    assert _found(2) == []
    result = _verify()
    assert result["status"] == "invalid" and result["total_events"] == 3
    assert ["file names of another day" in str(problem) for problem in result["problems"]] == [True]


@pytest.mark.parametrize("happened, stored, renamed_to", [
    (2, 2.1, 1),         # before its event
    (-0.5, 0.2, 20),     # of the evening before, and hours after it was stored
    (-0.5, 7.5, None),   # not renamed: its process hung for eight hours
])
def test_a_file_a_query_cannot_find_by_its_name_leaves_the_day_incomplete(archive, happened, stored, renamed_to):
    archive.batch(stored, "host-2", happened=happened)
    archive.prove(at_hour=31)
    if renamed_to is not None:
        assert _verify()["status"] == "valid" and f"host-2-{stored}" in _found(happened)
        _rename(archive, stored, renamed_to)

    assert f"host-2-{stored}" not in _found(happened)
    result = _verify()
    assert result["status"] == "incomplete" and not result["uncovered_batches"]
    assert ["queries leave them out" in str(problem) for problem in result["problems"]] == [True]


def test_a_process_without_an_event_of_the_day_is_not_missing(archive):
    """A job that signs every chain it knows also names those that did not move."""
    archive.prove(at_hour=31)
    path = _chain_proof_path("acme", "20260520")
    signed = MerkleProof(date=DAY, created_ms=_at(31), total_events=3)
    signed.instances = dict(archive.store.read_json(path)["instances"])

    def verified_with(**record):
        signed.instances["host-9"] = record
        signed.compute_root()
        sign_merkle_proof(signed, KEY)
        archive.store.write_json(path, signed.to_dict())
        return _verify()["status"]

    idle = {"head": "a" * 64, "batches": 7, "start_head": "a" * 64, "start_batch_count": 7}
    assert verified_with(**idle) == "valid"
    # Its batches were taken away, or the proof does not say.
    assert verified_with(**{**idle, "batches": 8, "head": "b" * 64}) == "invalid"
    assert verified_with(head="a" * 64, batches=7) == "invalid"


IDLE = {"head": "a" * 64, "batches": 7, "start_head": "a" * 64, "start_batch_count": 7}


def _next_day_with(archive, records, *, key=KEY, date="2026-05-21", events=0, at_hour=31):
    """What is said of the day after ``DAY``, of which there are no files."""
    proof = MerkleProof(date=date, created_ms=_at(24 + at_hour), total_events=events)
    proof.instances = records
    proof.compute_root()
    if key:
        sign_merkle_proof(proof, key)
    archive.store.write_json(_chain_proof_path("acme", "20260521"), proof.to_dict())
    return reader.verify_chain_integrity("acme", "2026-05-21")


@pytest.mark.parametrize("records", [{}, {"host-1": IDLE, "host-2": IDLE}])
def test_a_day_on_which_nothing_was_recorded_is_no_alarm(archive, monkeypatch, records):
    result = _next_day_with(archive, records)
    assert (result["status"], result["valid"], result["problems"]) == ("no_data", False, [])
    assert "nothing was recorded" in result["info"]

    # The answers below said that batches are missing, though the proof names none.
    for unproven, reason in (
        (dict(key=None), "missing_signature"), (dict(at_hour=4), "before the day was closed"),
    ):
        result = _next_day_with(archive, records, **unproven)
        assert result["status"] == "incomplete", unproven
        assert [reason in problem for problem in result["problems"]] == [True]

    config.settings.SUPERTABLE_AUDIT_PROOF_KEY = ""  # of the process that verifies
    result = _next_day_with(archive, records)
    assert (result["status"], result["signature"]["reason"]) == ("incomplete", "missing_key")


@pytest.mark.parametrize("forged", [
    dict(key="another key"), dict(date="2026-05-20"), dict(events=3),
    dict(records={"host-1": {**IDLE, "batches": 8, "head": "b" * 64}}),
    dict(records={"host-1": {"head": "a" * 64, "batches": 7}}),
])
def test_a_proof_of_a_day_without_files_that_is_not_right_is_invalid(archive, forged):
    assert _next_day_with(archive, **{"records": {"host-1": IDLE}, **forged})["status"] == "invalid"


def test_a_proof_from_before_the_events_does_not_say_that_there_were_none(archive):
    """Two events after a proof that named idle processes only, and both files gone."""
    archive.chains = {"host-1": InstanceChain("host-1", "a" * 64, 7)}
    for hour in (1, 2, 3):
        archive.store.delete(archive.paths[hour])
    proof = MerkleProof(date=DAY, created_ms=_at(4), instances={"host-1": IDLE})
    proof.compute_root()
    sign_merkle_proof(proof, KEY)
    archive.store.write_json(_chain_proof_path("acme", "20260520"), proof.to_dict())
    archive.batch(10)
    archive.batch(11)
    result = _verify()
    assert (result["status"], result["uncovered_batches"]) == ("incomplete", 2)

    for hour in (10, 11):
        archive.store.delete(archive.paths[hour])

    result = _verify()
    assert result["status"] == "incomplete" and "info" not in result


DAMAGED = {
    "no JSON": b"{",
    "nothing in the file": b"",
    "an empty record": b"{}",
    "null": b"null",
    "a list": b"[1]",
    "lists too deep to be read": b"[" * 100_000 + b"]" * 100_000,
    "instances are a list": {"instances": ["host-1"]},
    "instances are a text": {"instances": "host-1"},
    "an instance is a text": {"instances": {"host-1": "a"}},
    "an instance without a head": {"instances": {"host-1": {"batches": 3}}},
    "a head that is no text": {"instances": {"host-1": {"head": 5, "batches": 3}}},
    "a count without end": {"instances": {"host-1": {"head": "a", "batches": float("inf")}}},
    "half a character in a name": {"instances": {"host-\ud800": {"head": "a", "batches": 3}}},
    "a date that is no text": {"date": 20260520},
    "a root that is no text": {"merkle_root": ["a"]},
    "a time that is no number": {"created_ms": "in May"},
    "a time before all time": {"created_ms": -10**30},
    "a number of events that is none": {"total_events": "three"},
    "a signature that is none": {"signature": "\u00e9"},
}


@pytest.mark.parametrize("files", [True, False])
@pytest.mark.parametrize("what", DAMAGED)
def test_a_damaged_proof_is_tampering_and_not_an_outage(archive, what, files):
    """It raised, which a caller takes for an archive that cannot be read."""
    archive.prove(at_hour=31)
    if not files:
        for hour in (1, 2, 3):
            archive.store.delete(archive.paths[hour])
    path = _chain_proof_path("acme", "20260520")
    damage = DAMAGED[what]
    if isinstance(damage, dict):
        damage = json.dumps({**archive.store.read_json(path), **damage}).encode()
    archive.store.write_bytes(path, damage)

    result = _verify()

    assert (result["status"], result["valid"]) == ("invalid", False)
    assert result["problems"]


@pytest.mark.parametrize("at", [float(_at(4)) + 0.5, str(_at(4))])
def test_a_time_that_is_no_whole_number_is_hashed_as_it_is_stored(archive, at):
    event = AuditEvent(event_id="odd", timestamp_ms=at, organization="acme", instance_id="host-1")
    chain = archive.chains["host-1"]
    head = chain.advance([event.event_id], compute_content_hash([event.event_hash()]))
    archive.put({**event.to_dict(), "chain_hash": head}, _at(4))
    archive.prove(at_hour=31)
    assert _verify()["status"] == "valid"


def test_values_that_are_not_text_do_not_make_a_day_invalid(archive):
    """The archive stores them as text, and the hash was of what they were."""
    event = AuditEvent(
        event_id="odd", timestamp_ms=_at(4), organization="acme", instance_id="host-1",
        actor_id=None, resource_id=5, reason=None)
    chain = archive.chains["host-1"]
    head = chain.advance([event.event_id], compute_content_hash([event.event_hash()]))
    archive.put({**event.to_dict(), "chain_hash": head}, _at(4))
    archive.prove(at_hour=31)
    assert _verify()["status"] == "valid"


@pytest.mark.parametrize("changed_to", [-10**15, -1, 0, 2**62])
def test_a_time_that_is_no_date_is_tampering_and_not_an_outage(archive, changed_to):
    """It raised for a year before 1, which a caller takes for an archive that cannot be read."""
    archive.prove(at_hour=31)

    archive.change(2, timestamp_ms=changed_to)

    assert _verify()["status"] == "invalid"

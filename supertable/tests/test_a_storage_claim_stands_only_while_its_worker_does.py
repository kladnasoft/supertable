"""What Redis keeps of a storage claim, and what its worker knows of it.

Work that changes a table's folders and that no script can fence (a mirror step, a drop) runs under a claim:
a field of the lake's storage workers hash.  The field used to hold the worker's token and nothing else, so a
claim whose worker was gone stood for good.  It now says when the claim ends as well:

* while the worker holds the table's lock the claim ends when that lock would, so a worker that died leaves
  neither for longer than its lease;
* a worker that lost its lock and is still at work keeps its claim for 30 seconds from each renewal, as a
  lake drop does, which takes no lock;
* a claim past its end, or one that says no end, does not stand, and the hash expires with its last claim.

The worker asks before each change it makes: by its own clock, and by Redis when its clock does not say that
the claim is still its own.

The catalog runs over a fake Redis; the tests of processes that are killed and stopped are in
``test_suite/test_a_stopped_worker_holds_nothing_for_longer_than_its_lease.py``.
"""

from __future__ import annotations

import time
from types import SimpleNamespace

import fakeredis
import pytest

from supertable import redis_catalog
from supertable import redis_keys as RK
from supertable.errors import DeletionInProgressError, LockLostError
from supertable.redis_catalog import RedisCatalog
from supertable.storage.storage_interface import ask_before_change, before_change
from supertable.storage.tests.fake_object_store import FakeObjectStore

ORG, SUP, TABLE = "org", "lake", "t"
LOCK = RK.lock_leaf(ORG, SUP, TABLE)
INTENT = RK.meta_table_deletion_intent(ORG, SUP, TABLE)
CLAIMS = RK.meta_storage_workers(ORG, SUP)
LIFE_MS = RedisCatalog._STORAGE_CLAIM_MS


@pytest.fixture
def side(monkeypatch):
    client = fakeredis.FakeRedis(server=fakeredis.FakeServer(), decode_responses=True)
    trips = []
    command = client.execute_command

    def execute_command(*args, **options):
        trips.append(str(args[0]).upper())
        return command(*args, **options)

    client.execute_command = execute_command
    with monkeypatch.context() as patched:
        patched.setattr(redis_catalog, "RedisConnector", lambda options=None: SimpleNamespace(r=client))
        yield SimpleNamespace(client=client, catalog=RedisCatalog(), trips=trips)


def _locked(side, token="worker", ttl_s=30):
    assert side.catalog.acquire_simple_lock(ORG, SUP, TABLE, ttl_s=ttl_s, token=token) == token
    return token


def _claim_ends_in(side) -> float:
    token, ends = side.client.hget(CLAIMS, TABLE).split(":")
    seconds, micros = side.client.time()
    return float(ends) - (seconds * 1000 + micros / 1000)


def test_a_claim_ends_with_its_workers_lock(side):
    _locked(side, ttl_s=2)
    side.catalog.begin_table_deletion(ORG, SUP, TABLE, "worker")
    lock_left = side.client.pttl(LOCK)
    # The fake's scripts read the clock a little after they began: a tenth of
    # a second is more than that, and far less than the claim's own 30 seconds.
    assert 0 < _claim_ends_in(side) <= lock_left + 100

    # The worker stops here: nothing renews its lock or its claim.
    side.catalog._locker._stop_heartbeat()
    deadline = time.monotonic() + 30
    while side.client.exists(LOCK):
        assert time.monotonic() < deadline
        time.sleep(0.01)
    _locked(side, token="retry")
    side.catalog.begin_table_deletion(ORG, SUP, TABLE, "retry")
    assert side.client.hget(CLAIMS, TABLE).startswith("retry:")


def test_a_worker_that_lost_its_lock_keeps_its_claim_while_it_renews_it(side):
    _locked(side)
    side.catalog.begin_table_deletion(ORG, SUP, TABLE, "worker")
    side.client.delete(LOCK)
    held = side.catalog._storage_claims[(ORG, SUP, TABLE, "worker")]
    assert side.catalog._renew_storage_claim((ORG, SUP, TABLE, "worker"), held)
    assert LIFE_MS - 5_000 < _claim_ends_in(side) <= LIFE_MS

    other = RedisCatalog.__new__(RedisCatalog)
    other.__dict__.update(side.catalog.__dict__, _storage_claims={})
    _locked(side, token="retry")
    with pytest.raises(DeletionInProgressError) as refused:
        other.begin_table_deletion(ORG, SUP, TABLE, "retry")
    assert refused.value.storage_active
    assert side.client.get(INTENT) == "worker", "the first drop's intent is left as it was"


@pytest.mark.parametrize("value", ["worker", "worker:", "worker:0", "worker:not-a-time"])
def test_a_claim_without_an_end_or_past_it_does_not_stand(side, value):
    side.client.hset(CLAIMS, TABLE, value)
    _locked(side, token="retry")
    side.catalog.begin_table_deletion(ORG, SUP, TABLE, "retry")
    assert side.client.hget(CLAIMS, TABLE).startswith("retry:")
    assert 0 < side.client.pttl(CLAIMS) <= LIFE_MS, "the hash goes with its last claim"


def test_a_lake_drop_is_kept_out_by_a_standing_claim_and_not_by_a_dead_one(side):
    side.client.hset(CLAIMS, TABLE, "gone")
    side.client.hset(CLAIMS, "other", "gone:1")
    side.catalog.begin_namespace_deletion(ORG, SUP, "drop")
    assert list(side.client.hgetall(CLAIMS)) == ["*"], "dead claims are cleared away"
    side.catalog.release_storage_worker(ORG, SUP, None, "drop")

    # A worker that has the table's claim and not its lock is at work without its lease.
    side.client.hset(CLAIMS, TABLE, f"worker:{int(time.time() * 1000) + 60_000}")
    with pytest.raises(DeletionInProgressError) as refused:
        side.catalog.begin_namespace_deletion(ORG, SUP, "drop")
    assert refused.value.storage_active and refused.value.simple_name is None
    assert not side.client.exists(LOCK), "the table's lock was given back"


def test_a_renewal_after_the_end_is_refused_and_the_work_stops(side):
    _locked(side)
    with side.catalog.storage_claim(ORG, SUP, TABLE, "worker"):
        side.catalog.begin_table_deletion(ORG, SUP, TABLE, "worker")
        ask_before_change()
        # As after a stop for longer than the claim lasts: past its end in
        # Redis, and by the worker's clock not surely its own.
        side.client.hset(CLAIMS, TABLE, "worker:1")
        side.catalog._storage_claims[(ORG, SUP, TABLE, "worker")].sure_until = 0.0
        with pytest.raises(DeletionInProgressError, match="resume_delete"):
            ask_before_change()
        side.client.delete(INTENT)             # another worker has finished the drop
        with pytest.raises(LockLostError):
            ask_before_change()
    ask_before_change()                        # nothing is asked outside the work


def test_a_claim_sure_by_the_clock_is_asked_about_without_redis(side):
    _locked(side)
    with side.catalog.storage_claim(ORG, SUP, TABLE, "worker"):
        side.catalog.begin_table_deletion(ORG, SUP, TABLE, "worker")
        side.trips.clear()
        for _ in range(1000):
            ask_before_change()
        assert side.trips == []


def test_the_lock_is_released_and_the_claim_given_up_by_one_script(side):
    _locked(side)
    side.catalog.begin_table_deletion(ORG, SUP, TABLE, "worker")
    side.trips.clear()
    assert side.catalog.release_simple_lock(ORG, SUP, TABLE, "worker") is True
    assert side.trips == ["EVALSHA"] or side.trips == ["EVALSHA", "SCRIPT LOAD", "EVALSHA"]
    assert not side.client.exists(LOCK) and not side.client.exists(CLAIMS)
    assert side.catalog.release_storage_worker(ORG, SUP, TABLE, "worker") is False


def test_a_claim_taken_with_the_schema_is_given_up_with_the_lock(side):
    """A write claims with the schema where a mirror is on, the first write of a process to the lake too:
    it used to claim by itself there, a round trip more than a write before claims."""
    side.client.set(RK.meta_mirrors(ORG, SUP), '{"formats": ["DELTA"], "ts": 1}')
    redis_catalog._UNMIRRORED_LAKES.discard((ORG, SUP))
    for _ in range(2):
        _locked(side)
        assert side.catalog.store_schema_and_read_mirrors(ORG, SUP, TABLE, "{}", lock_token="worker") == ["DELTA"]
        assert side.client.hexists(CLAIMS, TABLE), "claimed in the schema's round trip"
        side.trips.clear()
        with side.catalog.mirror_storage_write(ORG, SUP, TABLE, "worker"):
            ask_before_change()
        assert side.trips == [], "nothing more to ask for"
        assert side.client.hget(CLAIMS, TABLE).startswith("worker:"), "held until the lock is released"
        side.catalog.release_simple_lock(ORG, SUP, TABLE, "worker")
        assert not side.client.exists(CLAIMS)
    side.client.set(RK.meta_mirrors(ORG, SUP), '{"formats": [], "ts": 2}')
    _locked(side)
    side.catalog.store_schema_and_read_mirrors(ORG, SUP, TABLE, "{}", lock_token="worker")
    assert not side.client.exists(CLAIMS), "nothing is claimed for a lake without mirrors"
    assert (ORG, SUP) in redis_catalog._UNMIRRORED_LAKES
    side.catalog.release_simple_lock(ORG, SUP, TABLE, "worker")
    # A mirror turned on by another process after this one learned that the lake had none: the write's
    # script is the one a write sent before, and the mirror step claims by itself, once.
    side.client.set(RK.meta_mirrors(ORG, SUP), '{"formats": ["DELTA"], "ts": 3}')
    _locked(side)
    assert side.catalog.store_schema_and_read_mirrors(ORG, SUP, TABLE, "{}", lock_token="worker") == ["DELTA"]
    assert not side.client.exists(CLAIMS)
    with side.catalog.mirror_storage_write(ORG, SUP, TABLE, "worker"):
        assert side.client.hget(CLAIMS, TABLE).startswith("worker:")
    side.catalog.release_simple_lock(ORG, SUP, TABLE, "worker")
    assert (ORG, SUP) not in redis_catalog._UNMIRRORED_LAKES


def test_delete_tree_asks_before_each_object_and_before_the_folder():
    store = FakeObjectStore().seed(*(f"org/sup/tables/t/data/part-{n}.parquet" for n in range(4)))
    asked = []

    def ask():
        asked.append(len(store.keys()))
        if len(asked) > 2:
            raise LockLostError("org", "sup", "t")

    token = before_change.set(ask)
    try:
        with pytest.raises(LockLostError):
            store.delete_tree("org/sup/tables/t")
    finally:
        before_change.reset(token)
    assert asked == [4, 3, 2], "asked before each object, and nothing removed once refused"
    assert len(store.keys()) == 2
    assert store.delete_tree("org/sup/tables/t") == 2, "a removal nobody asks about is as it was"


def test_the_last_step_of_a_folders_removal_on_a_disk_removes_no_file_by_itself(tmp_path):
    """LOCAL's last step of ``delete_tree`` was one ``shutil.rmtree`` of the folder, after its one ask.  A
    worker stopped there for longer than its claim, whose table was meanwhile dropped by another worker and
    written again, went on to remove the new table's files.  The step now removes only empty folders, and
    what came after the listing is removed file by file, each asked about first."""
    from supertable.storage.local_storage import LocalStorage

    last = 7  # one check before and one inside each of the three deletes
    storage = LocalStorage(root=str(tmp_path))
    for n in range(3):
        storage.write_bytes(f"org/sup/tables/t/data/part-{n}.parquet", b"old")
    asked = []

    def ask():
        asked.append(1)
        if len(asked) == last:        # the last step's own ask: it passes, and the name is written again
            storage.write_bytes("org/sup/tables/t/data/new.parquet", b"new")
        elif len(asked) > last:       # the claim has ended meanwhile
            raise LockLostError(ORG, SUP, TABLE)

    token = before_change.set(ask)
    try:
        with pytest.raises(LockLostError):
            storage.delete_tree("org/sup/tables/t")
    finally:
        before_change.reset(token)
    assert (tmp_path / "org/sup/tables/t/data/new.parquet").read_bytes() == b"new"
    assert not any(p.name.startswith("part-") for p in (tmp_path / "org/sup/tables/t/data").iterdir())
    # Asked nothing, it removes what came after the listing, as the one rmtree did.
    assert storage.delete_tree("org/sup/tables/t") == 1
    assert not (tmp_path / "org/sup/tables/t").exists()
    assert (tmp_path / "org/sup/tables").is_dir()


def test_a_folders_removal_on_a_disk_removes_a_link_and_never_follows_it(tmp_path):
    from supertable.storage.local_storage import LocalStorage

    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "keep.txt").write_text("x")
    storage = LocalStorage(root=str(tmp_path / "lake"))
    storage.write_bytes("org/sup/tables/t/data/part-0.parquet", b"old")
    os_link = tmp_path / "lake/org/sup/tables/t/link"
    os_link.symlink_to(outside, target_is_directory=True)
    assert storage.delete_tree("org/sup/tables/t") == 1
    assert not (tmp_path / "lake/org/sup/tables/t").exists()
    assert (outside / "keep.txt").read_text() == "x"


@pytest.mark.parametrize("write", ["write_bytes_atomic", "write_json"])
def test_a_file_put_on_a_disk_asks_again_just_before_it_takes_its_name(tmp_path, write):
    """A mirror's commit was asked about before the put, and the put then wrote and synced its bytes before
    it moved them into place: a worker stopped in between for longer than its claim put a commit of the
    dropped table into the folder of the new one.  It asks again just before the move."""
    from supertable.storage.local_storage import LocalStorage

    storage = LocalStorage(root=str(tmp_path))
    asked = []

    def ask():
        asked.append(1)
        raise LockLostError(ORG, SUP, TABLE)

    token = before_change.set(ask)
    try:
        with pytest.raises(LockLostError):
            if write == "write_json":
                storage.write_json("org/sup/delta/t/_mirror_state.json", {"v": 1})
            else:
                storage.write_bytes_atomic("org/sup/delta/t/_delta_log/00000000000000000000.json", b"{}")
    finally:
        before_change.reset(token)
    assert asked == [1]
    folder = tmp_path / "org/sup/delta/t" / ("" if write == "write_json" else "_delta_log")
    assert list(folder.iterdir()) == [], "nothing put in place, and nothing left beside it"


def test_a_claim_is_timed_by_a_clock_that_counts_a_suspended_host():
    """``time.monotonic`` stops while a Linux host is suspended: a host that slept for longer than its claim
    would have woken up sure of a claim that Redis had ended."""
    import sys
    if not sys.platform.startswith("linux"):
        pytest.skip("CLOCK_BOOTTIME is Linux's")
    assert redis_catalog._CLAIM_CLOCK == time.CLOCK_BOOTTIME
    assert abs(redis_catalog._claim_now() - time.clock_gettime(time.CLOCK_BOOTTIME)) < 5


def test_a_drop_that_waited_in_vain_can_tell_claimed_work_from_any_other(side):
    assert side.catalog.storage_claim_stands(ORG, SUP, TABLE) is False
    _locked(side)
    side.catalog.begin_table_deletion(ORG, SUP, TABLE, "worker")
    assert side.catalog.storage_claim_stands(ORG, SUP, TABLE) is True
    assert side.catalog.storage_claim_stands(ORG, SUP, "other") is False
    side.client.hset(CLAIMS, TABLE, "worker:1")                     # ended long ago
    assert side.catalog.storage_claim_stands(ORG, SUP, TABLE) is False

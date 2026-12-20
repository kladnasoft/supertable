"""
A snapshot is published in one round trip, and what became of it is known.

``DataWriter._publish_snapshot`` is where ``write()`` and ``compact()`` make a
new snapshot the table's current one.  It asks the catalog for the one-script
commit (``commit_leaf_and_bump_root``: lock check, the version of the entry the
snapshot was built from, leaf, root bump).

When that commit fails it is not followed by the three calls it replaced
(``verify_simple_lock``, ``set_leaf_payload_cas``, ``bump_root``).  It was, and
that was two ways to wrong data.  The lock was read and the leaf then set
whatever had become of the lock in between, so a writer that had lost it
overwrote the commit of the writer that had taken it.  And a root bump that
failed after the leaf was set raised from a write whose rows were already
there to be read, for the caller to write a second time.  Now a commit that
got no answer is sent again, by the same script and under the same checks, and
what became of it is read from the entry, which names the snapshot it holds.

The three calls are no longer a fallback: a missing script, a malformed
response, and a write without a lock token are all refused before publication.
The older expectations below now pin that refusal explicitly.

The catalog here is a double that records what it is asked, so that which way
was taken, in which order, and what a failure at each step leads to can be
read off exactly.  The real catalog is on the other side of this:
``test_a_commit_checks_the_lock_and_bumps_the_root_in_one_script.py``, and the
real writer in
``tests/characterization/test_a_commit_is_in_or_it_is_not_end_to_end.py``.
"""
from __future__ import annotations

import os
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
import redis

os.environ.setdefault("SUPERTABLE_ORGANIZATION", "test_org")
os.environ.setdefault("SUPERTABLE_SUPERUSER_TOKEN", "test_token")

from supertable.data_writer import DataWriter  # noqa: E402
from supertable.errors import (  # noqa: E402
    CommitOutcomeUnknownError, LockLostError, SnapshotSupersededError)
from supertable.redis_catalog import LeafPayloadNotStorable  # noqa: E402
from supertable.utils.profiler import Profiler  # noqa: E402

ORG, LAKE, TABLE = "org", "sup", "orders"
SNAPSHOT = {"resources": [{"file": "f1"}], "snapshot_version": 4}
PATH = "org/sup/tables/orders/snapshots/s4.json"
TOKEN = "tok"


class _InTurn:
    """Answers for one method, one for each time it is asked; the last stays."""

    def __init__(self, *answers):
        self.answers = list(answers)

    def next(self):
        return self.answers.pop(0) if len(self.answers) > 1 else self.answers[0]


OTHER = {"version": 9, "path": "org/sup/tables/orders/snapshots/another.json"}


class _Catalog:
    """Records every call; each method answers what the test set for it."""

    def __init__(self, one_script="absent", verify=True, payload=7, path_only=8, bump=3,
                 entry="absent", give_up="absent"):
        self.calls = []
        self._answers = {"commit_leaf_and_bump_root": one_script, "verify_simple_lock": verify,
                         "set_leaf_payload_cas": payload, "set_leaf_path_cas": path_only,
                         "bump_root": bump, "get_own_leaf": entry, "give_up_simple_lock": give_up}
        for name in [name for name, answer in self._answers.items()
                     if isinstance(answer, str) and answer == "absent"]:
            del self._answers[name]

    def __getattr__(self, name):
        answers = self.__dict__.get("_answers", {})
        if name not in answers:
            raise AttributeError(name)

        def method(*args, **options):
            self.calls.append((name, args, options))
            answer = answers[name]
            if isinstance(answer, _InTurn):
                answer = answer.next()
            if isinstance(answer, BaseException):
                raise answer
            return answer

        return method

    def names(self):
        return [name for name, _args, _options in self.calls]


def _writer(catalog) -> DataWriter:
    writer = DataWriter.__new__(DataWriter)
    writer.super_table = SimpleNamespace(organization=ORG, super_name=LAKE)
    writer.catalog = catalog
    return writer


def _publish(catalog, token=TOKEN, profiler=None, **options):
    return _writer(catalog)._publish_snapshot(
        TABLE, token, SNAPSHOT, PATH, lambda message: message, profiler=profiler, **options)


THREE_STEPS = ["verify_simple_lock", "set_leaf_payload_cas", "bump_root"]
COMMIT = "commit_leaf_and_bump_root"
OURS = {"version": 5, "path": PATH}
NO_ANSWER = redis.exceptions.TimeoutError("Timeout reading from socket")


@pytest.fixture(autouse=True)
def _no_waiting(monkeypatch):
    """The pauses between two sendings of a commit are not what is tested."""
    monkeypatch.setattr(DataWriter, "_COMMIT_PAUSES_S", (0, 0, 0))


# ---------------------------------------------------------------------------
# One round trip
# ---------------------------------------------------------------------------

def test_the_one_script_is_all_that_is_asked_when_it_answers():
    catalog = _Catalog(one_script=(5, 9))

    assert _publish(catalog) is None

    assert catalog.names() == ["commit_leaf_and_bump_root"]
    name, args, options = catalog.calls[0]
    assert args == (ORG, LAKE, TABLE, SNAPSHOT, PATH)
    assert options["lock_token"] == TOKEN
    assert isinstance(options["now_ms"], int) and options["now_ms"] > 1_700_000_000_000


def test_a_lost_lock_is_raised_and_nothing_else_is_tried():
    """Not followed by the three steps: the script has answered, and what it
    said is that this writer may not publish."""
    catalog = _Catalog(one_script=LockLostError(ORG, LAKE, TABLE))

    with pytest.raises(LockLostError):
        _publish(catalog)

    assert catalog.names() == ["commit_leaf_and_bump_root"]


def test_both_timings_are_still_reported():
    """A write's monitoring record names the leaf commit and the root bump;
    the root is bumped by the script that commits, and its timing stays."""
    profiler = Profiler()

    _publish(_Catalog(one_script=(5, 9)), profiler=profiler)

    assert set(profiler.timings) == {"redis.set_leaf", "redis.bump_root"}
    assert profiler.counts == {"redis.set_leaf.n": 1, "redis.bump_root.n": 1}


# ---------------------------------------------------------------------------
# Three, when the one is not to be had
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("answer", [
    None, MagicMock(), [5, 9], (5,), (5, 9, 1), 5, "OK", {"leaf": 5, "root": 9},
], ids=["nothing", "a mock", "a list", "one version", "three values", "a number", "text", "a dict"])
def test_an_answer_that_is_not_the_two_versions_is_followed_by_the_three_steps(answer):
    """What a test double answers.  The writer's tests that pin the three
    calls on a mocked catalog rest on this."""
    catalog = _Catalog(one_script=answer)

    with pytest.raises(RuntimeError, match="Atomic publication"):
        _publish(catalog)

    assert catalog.names() == ["commit_leaf_and_bump_root"]
    _never_the_three_steps(catalog)


def test_a_catalog_without_the_one_script_is_asked_the_three_steps():
    catalog = _Catalog()

    with pytest.raises(RuntimeError, match="Atomic publication"):
        _publish(catalog)

    assert catalog.names() == []


# ---------------------------------------------------------------------------
# A commit that fails is not followed by the three steps
# ---------------------------------------------------------------------------

def _never_the_three_steps(catalog):
    assert not set(catalog.names()) & {"verify_simple_lock", "set_leaf_payload_cas",
                                       "set_leaf_path_cas"}


def test_the_version_the_snapshot_was_built_from_goes_with_the_commit():
    catalog = _Catalog(one_script=(5, 9))

    _publish(catalog, base_version=4)

    assert catalog.calls[0][2]["expected_version"] == 4


@pytest.mark.parametrize("version", [None, "4", 4.0, True, MagicMock()],
                         ids=["none", "text", "a float", "a boolean", "a mock"])
def test_a_version_that_is_no_whole_number_is_not_sent(version):
    """What a table opened on a double hands over: nothing is compared then."""
    catalog = _Catalog(one_script=(5, 9))

    _publish(catalog, base_version=version)

    assert "expected_version" not in catalog.calls[0][2]


def test_a_commit_that_got_no_answer_is_sent_again():
    catalog = _Catalog(one_script=_InTurn(NO_ANSWER, (5, 9)))

    assert _publish(catalog, base_version=4) is None

    assert catalog.names() == [COMMIT, COMMIT]
    first, second = catalog.calls
    assert first[1:] == second[1:], "the same commit, under the same two checks"


def test_it_is_sent_four_times_and_then_the_lock_is_given_up_and_the_entry_read():
    """Nothing came of it: the entry names another snapshot.  The error of the
    last sending is raised, and it means that nothing was published."""
    catalog = _Catalog(one_script=NO_ANSWER, give_up=True, entry=OTHER)

    with pytest.raises(redis.exceptions.TimeoutError):
        _publish(catalog)

    assert catalog.names() == [COMMIT] * 4 + ["give_up_simple_lock", "get_own_leaf"]
    assert catalog.calls[4][1] == (ORG, LAKE, TABLE, TOKEN)
    assert catalog.calls[5][1] == (ORG, LAKE, TABLE)
    _never_the_three_steps(catalog)


def test_the_lock_is_given_up_before_the_entry_is_read():
    """A commit can still be on its way in a connection this side has closed.
    Once the lock is released it finds the lock gone, so the entry read after
    the release is the outcome; read before it, it would be a moment of it."""
    catalog = _Catalog(one_script=NO_ANSWER, give_up=False, entry=None)

    with pytest.raises(redis.exceptions.TimeoutError):
        _publish(catalog)

    names = catalog.names()
    assert names.index("give_up_simple_lock") < names.index("get_own_leaf")


def test_a_commit_that_was_in_without_its_answer_is_a_write_that_succeeded():
    """And the caller is told that the lock is not held any more: what it
    does after a commit under the lock, it leaves to the next write."""
    catalog = _Catalog(one_script=NO_ANSWER, give_up=True, entry=OURS)

    assert _publish(catalog) is DataWriter.PUBLISHED_WITHOUT_THE_LOCK

    assert catalog.names() == [COMMIT] * 4 + ["give_up_simple_lock", "get_own_leaf"]


def test_a_commit_that_is_answered_leaves_the_lock_with_the_writer():
    assert _publish(_Catalog(one_script=(5, 9))) is None
    assert _publish(_Catalog(one_script=_InTurn(NO_ANSWER, (5, 9)))) is None
    with pytest.raises(RuntimeError, match="Atomic publication"):
        _publish(_Catalog())


@pytest.mark.parametrize("give_up, entry", [
    (redis.exceptions.ConnectionError("gone"), OURS),
    ("absent", OURS),
    (True, redis.exceptions.ConnectionError("gone")),
    (True, "absent"),
    (True, "not a document"),
], ids=["the lock cannot be given up", "a catalog that cannot say it released",
        "the entry cannot be read", "a catalog without that read", "an entry that is no document"])
def test_when_redis_cannot_be_asked_the_write_says_that_nobody_knows(give_up, entry):
    catalog = _Catalog(one_script=NO_ANSWER, give_up=give_up, entry=entry)

    with pytest.raises(CommitOutcomeUnknownError) as raised:
        _publish(catalog)

    assert raised.value.snapshot_path == PATH
    assert (raised.value.organization, raised.value.super_name, raised.value.simple_name) == (
        ORG, LAKE, TABLE)
    assert raised.value.__cause__ is NO_ANSWER
    assert PATH in str(raised.value) and "before writing these rows again" in str(raised.value)
    _never_the_three_steps(catalog)
    assert "bump_root" not in catalog.names()


@pytest.mark.parametrize("kind", [
    redis.exceptions.TimeoutError, redis.exceptions.ConnectionError, ConnectionResetError,
    TimeoutError, BrokenPipeError, OSError,
])
def test_these_errors_are_no_answer(kind):
    catalog = _Catalog(one_script=_InTurn(kind("x"), (5, 9)))

    _publish(catalog)

    assert catalog.names() == [COMMIT, COMMIT]


# --- Redis answered: the snapshot was built from an entry that is not there any more

def test_a_superseded_commit_whose_entry_names_this_snapshot_was_this_commit():
    """Sent twice (by the loop here or by the client library), and the first
    went through: the second finds the entry one version on.  It names this
    snapshot, which nothing but this commit can have written there."""
    refused = SnapshotSupersededError(ORG, LAKE, TABLE, expected_version=4, found_version=5)
    catalog = _Catalog(one_script=refused, entry=OURS)

    assert _publish(catalog, base_version=4) is None

    assert catalog.names() == [COMMIT, "get_own_leaf"]


def test_a_superseded_commit_whose_entry_names_another_snapshot_is_refused():
    refused = SnapshotSupersededError(ORG, LAKE, TABLE, expected_version=4, found_version=5)
    catalog = _Catalog(one_script=refused, entry=OTHER)

    with pytest.raises(SnapshotSupersededError) as raised:
        _publish(catalog, base_version=4)

    assert raised.value is refused
    assert isinstance(raised.value, LockLostError), "answered as a lost lock is: write again"
    assert (raised.value.expected_version, raised.value.found_version) == (4, 5)
    assert catalog.names() == [COMMIT, "get_own_leaf"]
    _never_the_three_steps(catalog)


def test_a_superseded_commit_whose_entry_cannot_be_read_is_not_known():
    refused = SnapshotSupersededError(ORG, LAKE, TABLE, expected_version=4, found_version=5)
    catalog = _Catalog(one_script=refused, entry=redis.exceptions.ConnectionError("gone"))

    with pytest.raises(CommitOutcomeUnknownError) as raised:
        _publish(catalog, base_version=4)

    assert raised.value.__cause__ is refused


# --- Redis answered: the lock is not this writer's

def test_a_lock_lost_after_a_commit_without_answer_gives_up_the_lock_before_it_reads():
    """The first sending may have been in before the lock went, or may still
    be on its way: the lock key can hold this writer's token for as long as
    its time has not run out, though the heartbeat has recorded its loss.  So
    the lock is released before the entry is read, as when no sending is
    answered at all."""
    lost = LockLostError(ORG, LAKE, TABLE)

    published = _Catalog(one_script=_InTurn(NO_ANSWER, lost), give_up=False, entry=OURS)
    assert _publish(published) is DataWriter.PUBLISHED_WITHOUT_THE_LOCK
    assert published.names() == [COMMIT, COMMIT, "give_up_simple_lock", "get_own_leaf"]

    refused = _Catalog(one_script=_InTurn(NO_ANSWER, lost), give_up=False, entry=OTHER)
    with pytest.raises(LockLostError) as raised:
        _publish(refused)
    assert raised.value is lost
    assert refused.names() == [COMMIT, COMMIT, "give_up_simple_lock", "get_own_leaf"]
    _never_the_three_steps(refused)

    for give_up, entry in ((False, redis.exceptions.ConnectionError("gone")),
                           (redis.exceptions.ConnectionError("gone"), OURS)):
        unknown = _Catalog(one_script=_InTurn(NO_ANSWER, lost), give_up=give_up, entry=entry)
        with pytest.raises(CommitOutcomeUnknownError) as raised:
            _publish(unknown)
        assert raised.value.__cause__ is lost


def test_an_error_of_redis_after_a_commit_without_answer_does_the_same():
    failure = redis.ResponseError("READONLY You can't write against a read only replica.")
    catalog = _Catalog(one_script=_InTurn(NO_ANSWER, failure), give_up=True, entry=OTHER)

    with pytest.raises(redis.ResponseError) as raised:
        _publish(catalog)

    assert raised.value is failure
    assert catalog.names() == [COMMIT, COMMIT, "give_up_simple_lock", "get_own_leaf"]
    assert "bump_root" not in catalog.names()


def test_a_lost_lock_on_the_first_sending_is_raised_with_the_lock_left_alone():
    """Nothing went unanswered, so nothing is on its way."""
    catalog = _Catalog(one_script=LockLostError(ORG, LAKE, TABLE), give_up=True, entry=OURS)

    with pytest.raises(LockLostError):
        _publish(catalog)

    assert catalog.names() == [COMMIT]


# --- Was it published: the table's snapshot, or one the table's was built on

BASE = "org/sup/tables/orders/snapshots/s3.json"


class _Snapshots:
    """A storage of snapshot files, each naming the one it was built from."""

    def __init__(self, files):
        self.files, self.read = files, []

    def read_json(self, path):
        self.read.append(path)
        if path not in self.files:
            raise FileNotFoundError(path)
        return self.files[path]


def _was_published(entry, files=None, base=BASE):
    writer = _writer(_Catalog(entry=entry))
    writer.super_table.storage = _Snapshots(files or {})
    return writer._was_published(TABLE, PATH, base, lambda m: m), writer.super_table.storage.read


def test_the_entry_names_it():
    assert _was_published({"path": PATH}) == (True, [])


def test_the_entry_names_the_snapshot_it_was_built_from():
    """The table is where this write found it: the commit is not in."""
    assert _was_published({"path": BASE, "payload": {"previous_snapshot": "older"}}) == (False, [])


def test_the_table_s_snapshot_was_built_on_it():
    """The lock went to another writer after the commit was in, and that
    writer has published.  The entry names the other snapshot; this one was
    published all the same, and its rows are in the table."""
    entry = {"path": "s5.json", "payload": {"previous_snapshot": PATH, "resources": []}}

    assert _was_published(entry) == (True, [])


def test_several_commits_later():
    entry = {"path": "s7.json", "payload": {"previous_snapshot": "s6.json"}}
    files = {"s6.json": {"previous_snapshot": "s5.json"}, "s5.json": {"previous_snapshot": PATH}}

    assert _was_published(entry, files) == (True, ["s6.json", "s5.json"])


def test_the_table_moved_on_without_it():
    entry = {"path": "s7.json", "payload": {"previous_snapshot": "s6.json"}}
    files = {"s6.json": {"previous_snapshot": BASE}}

    assert _was_published(entry, files) == (False, ["s6.json"])


def test_an_entry_without_payload_is_followed_to_its_file():
    files = {"s5.json": {"previous_snapshot": PATH}}

    assert _was_published({"path": "s5.json"}, files) == (True, ["s5.json"])


@pytest.mark.parametrize("entry, files", [
    ({"path": "s7.json", "payload": {"previous_snapshot": "s6.json"}}, {}),      # a file that cannot be read
    ("not a document", {}),
    (redis.exceptions.ConnectionError("gone"), {}),
], ids=["a snapshot that cannot be read", "an entry that is no document", "redis out of reach"])
def test_what_cannot_be_read_is_not_known(entry, files):
    assert _was_published(entry, files)[0] is None


def test_a_table_that_is_gone_or_was_made_anew_did_not_publish_it():
    # The current table did not publish it. The lost reply concerned
    # the previous table, whose history is unavailable.
    assert _was_published(None)[0] is None
    assert _was_published({"path": "new.json", "payload": {"previous_snapshot": None}})[0] is None


def test_a_history_longer_than_is_followed_is_not_known():
    files = {f"s{n}.json": {"previous_snapshot": f"s{n - 1}.json"} for n in range(1, 400)}
    entry = {"path": "s399.json", "payload": files["s399.json"]}

    published, read = _was_published(entry, files)

    assert published is None and len(read) == DataWriter._PUBLISHED_CHAIN_STEPS - 1


def test_without_the_snapshot_it_was_built_from_only_the_entry_is_looked_at():
    entry = {"path": "s5.json", "payload": {"previous_snapshot": PATH}}

    assert _was_published(entry, base=None) == (False, [])
    assert _was_published({"path": PATH}, base=None) == (True, [])


def test_a_refused_commit_that_another_writer_built_on_is_a_write_that_succeeded():
    """Sent, in, its answer lost; the lock ran out and another writer
    published on top.  The sending after that is told the lock is not this
    writer's.  It used to raise that, which says nothing was published, with
    this write's rows in the table: written again, they were there twice."""
    lost = LockLostError(ORG, LAKE, TABLE)
    entry = {"version": 9, "path": "s5.json", "payload": {"previous_snapshot": PATH}}
    catalog = _Catalog(one_script=_InTurn(NO_ANSWER, lost), give_up=False, entry=entry)

    assert _publish(catalog, base_path=BASE) is DataWriter.PUBLISHED_WITHOUT_THE_LOCK


# --- A snapshot the entry cannot hold

def test_a_snapshot_the_entry_cannot_hold_is_committed_without_payload_by_the_same_script():
    """Refused before anything is sent.  It was then published in three steps,
    lock check apart from the leaf; now by the script, under its checks."""
    catalog = _Catalog(one_script=_InTurn(LeafPayloadNotStorable("not finite"), (5, 9)))

    assert _publish(catalog, base_version=4) is None

    assert catalog.names() == [COMMIT, COMMIT]
    first, second = catalog.calls
    assert "path_only" not in first[2]
    assert second[2] == dict(first[2], path_only=True)
    assert second[1] == first[1]


def test_a_lock_lost_by_the_time_of_that_commit_publishes_nothing():
    lost = LockLostError(ORG, LAKE, TABLE)
    catalog = _Catalog(one_script=_InTurn(LeafPayloadNotStorable("not finite"), lost))

    with pytest.raises(LockLostError):
        _publish(catalog)

    assert catalog.names() == [COMMIT, COMMIT]
    _never_the_three_steps(catalog)


def test_a_commit_refused_without_payload_too_raises():
    catalog = _Catalog(one_script=LeafPayloadNotStorable("not finite"))

    with pytest.raises(LeafPayloadNotStorable):
        _publish(catalog)

    assert catalog.names() == [COMMIT, COMMIT]
    _never_the_three_steps(catalog)


def test_a_refusal_before_sending_does_not_count_as_a_sending():
    """Four sendings are still to be had after it."""
    catalog = _Catalog(one_script=_InTurn(LeafPayloadNotStorable("not finite"), NO_ANSWER, NO_ANSWER,
                                          NO_ANSWER, (5, 9)))

    assert _publish(catalog) is None

    assert catalog.names() == [COMMIT] * 5


def test_the_waits_between_the_sendings_are_the_ones_set(monkeypatch):
    waited = []
    monkeypatch.setattr(DataWriter, "_COMMIT_PAUSES_S", (0.1, 0.4, 1.0))
    monkeypatch.setattr("supertable.data_writer.time.sleep", waited.append)
    catalog = _Catalog(one_script=NO_ANSWER, give_up=True, entry=OTHER)

    with pytest.raises(redis.exceptions.TimeoutError):
        _publish(catalog)

    assert waited == [0.1, 0.4, 1.0]
    assert DataWriter._COMMIT_ATTEMPTS == 4


# --- Redis answered with an error of its own, or the call failed on this side

@pytest.mark.parametrize("failure", [
    redis.ResponseError("READONLY You can't write against a read only replica."),
    redis.ResponseError("unexpected reply from the commit script: None"),
    AttributeError("_leaf_commit_fenced"),
    RuntimeError("anything"),
], ids=["an error of redis", "a reply that is not the script's", "a catalog half built",
        "anything else"])
def test_an_error_that_is_an_answer_is_raised_once_the_entry_is_read(failure):
    """Not sent again: Redis has said what it will say.  Not followed by the
    three steps either."""
    catalog = _Catalog(one_script=failure, entry=OTHER)

    with pytest.raises(type(failure)) as raised:
        _publish(catalog)

    assert raised.value is failure
    assert catalog.names() == [COMMIT, "get_own_leaf"]


def test_such_an_error_is_raised_as_it_is_when_the_entry_cannot_be_read():
    """Everything the script reads it reads before it writes, so an error it
    raised means that nothing was written."""
    failure = redis.ResponseError("OOM command not allowed when used memory > 'maxmemory'.")
    catalog = _Catalog(one_script=failure, entry=redis.exceptions.ConnectionError("gone"))

    with pytest.raises(redis.ResponseError) as raised:
        _publish(catalog)

    assert raised.value is failure


def test_such_an_error_after_a_commit_without_answer_is_not_known_when_the_entry_cannot_be_read():
    failure = redis.ResponseError("READONLY You can't write against a read only replica.")
    catalog = _Catalog(one_script=_InTurn(NO_ANSWER, failure),
                       entry=redis.exceptions.ConnectionError("gone"))

    with pytest.raises(CommitOutcomeUnknownError):
        _publish(catalog)


def test_a_commit_that_is_in_although_it_reported_an_error_gets_its_root_bumped():
    """The script sets the leaf and then the root.  Should it ever stop
    between the two, the snapshot is published: the write succeeded, and the
    root is bumped for it."""
    catalog = _Catalog(one_script=redis.ResponseError("stopped"), entry=OURS)

    assert _publish(catalog) is None

    assert catalog.names() == [COMMIT, "get_own_leaf", "bump_root"]
    assert catalog.calls[2][1] == (ORG, LAKE)


def test_a_root_that_cannot_be_bumped_then_does_not_fail_the_write():
    catalog = _Catalog(one_script=redis.ResponseError("stopped"), entry=OURS,
                       bump=redis.exceptions.ConnectionError("gone"))

    assert _publish(catalog) is None


def test_without_a_lock_token_the_three_steps_are_taken_and_nothing_is_checked():
    catalog = _Catalog(one_script=(5, 9))

    with pytest.raises(RuntimeError, match="Atomic publication"):
        _publish(catalog, token=None)

    assert catalog.names() == []


def test_the_three_steps_report_the_same_two_timings():
    profiler = Profiler()

    with pytest.raises(RuntimeError, match="Atomic publication"):
        _publish(_Catalog(), profiler=profiler)

    assert profiler.timings == {} and profiler.counts == {}


def test_a_compaction_has_no_profiler_and_publishes_all_the_same():
    catalog = _Catalog(one_script=(5, 9))

    _publish(catalog, profiler=None)

    assert catalog.names() == ["commit_leaf_and_bump_root"]


# ---------------------------------------------------------------------------
# The three steps are what they were
# ---------------------------------------------------------------------------

def test_a_lock_that_is_not_held_stops_them_before_anything_is_published():
    catalog = _Catalog(verify=False)

    with pytest.raises(LockLostError) as raised:
        _writer(catalog)._assert_lock_still_held(TABLE, TOKEN, lambda message: message)

    assert catalog.names() == ["verify_simple_lock"]
    assert str(raised.value) == str(LockLostError(ORG, LAKE, TABLE))


def test_a_lock_check_that_fails_to_run_does_not_stop_them():
    catalog = _Catalog(verify=RuntimeError("no answer"))

    with pytest.raises(RuntimeError, match="no answer"):
        _writer(catalog)._assert_lock_still_held(TABLE, TOKEN, lambda message: message)

    assert catalog.names() == ["verify_simple_lock"]


def test_a_leaf_that_cannot_hold_the_snapshot_is_stored_as_its_path():
    catalog = _Catalog(payload=redis.ResponseError("not finite"))

    with pytest.raises(RuntimeError, match="Atomic publication"):
        _publish(catalog)

    assert catalog.names() == []


def test_a_leaf_that_cannot_be_stored_either_way_raises_and_the_root_is_left():
    catalog = _Catalog(payload=redis.ResponseError("refused"),
                       path_only=redis.exceptions.ConnectionError("gone"))

    with pytest.raises(RuntimeError, match="Atomic publication"):
        _publish(catalog)

    assert catalog.names() == []


def test_a_root_that_cannot_be_bumped_raises():
    catalog = _Catalog(bump=redis.exceptions.ConnectionError("gone"))

    with pytest.raises(RuntimeError, match="Atomic publication"):
        _publish(catalog)

    assert catalog.names() == []


def test_a_mocked_catalog_is_published_to_in_three_steps():
    """The shape every mock-based test of the writer has."""
    catalog = MagicMock()
    catalog.verify_simple_lock.return_value = True

    with pytest.raises(RuntimeError, match="Atomic publication"):
        _publish(catalog)

    catalog.commit_leaf_and_bump_root.assert_called_once()
    catalog.verify_simple_lock.assert_not_called()
    catalog.set_leaf_payload_cas.assert_not_called()
    catalog.set_leaf_path_cas.assert_not_called()
    catalog.bump_root.assert_not_called()

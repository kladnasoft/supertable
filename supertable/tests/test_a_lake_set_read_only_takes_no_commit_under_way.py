"""A lake set read-only takes no commit of a write that was let in before.

A write is checked against the flag once, before it waits for the table's lock
(up to 60 s) and builds its files.  Its commit did not look at the flag: a lake
locked to be copied took rows after ``update_root_flags`` had returned.  The
commit script has the root in its hands anyway and refuses now, with nothing
written.  It reads the flag as the access check does, by Python's truth.
"""
from __future__ import annotations

import json

import pytest

from supertable.tests.test_a_commit_checks_the_lock_and_bumps_the_root_in_one_script import (  # noqa: F401
    LAKE, LEAVES, ORG, ROOTS, SNAPSHOT, _one_call, _run, side,
)

FLAGS = [True, 1, -1, 0.5, "yes", "false", "0", [0], {"since": 1}, False, None, 0, 0.0, "", [], {}]


@pytest.mark.parametrize("flag", FLAGS, ids=json.dumps)
@pytest.mark.parametrize("options", [{}, {"path_only": True}, {"over_nothing": True}],
                         ids=["a commit", "without payload", "a first write"])
def test_the_flag_is_read_as_the_access_check_reads_it(side, flag, options):
    leaf = None if options.get("over_nothing") else LEAVES["a leaf this release wrote"]
    side.put(leaf, json.dumps({"version": 7, "ts": 1, "read_only": flag}))
    before = side.state()

    outcome = _run(_one_call, side.catalog, SNAPSHOT, **options)

    if flag:
        assert outcome == ("raised", "PermissionError",
                           "This SuperTable was set read-only. Cannot publish this snapshot.")
        assert side.state() == before
    else:
        assert outcome[0] == "returned" and outcome[1][1] == 8
    assert len(side.trips) == 1, "still one round trip"


def test_a_live_replica_is_still_named_as_one(side):
    side.put(None, json.dumps({"version": 7, "ts": 1, "read_only": True, "clone_type": "replica",
                               "cloned_from": "source"}))
    assert _run(_one_call, side.catalog, SNAPSHOT)[2].startswith("This SuperTable is a live replica.")


def test_an_unlocked_lake_takes_commits_again(side):
    side.put(LEAVES["a leaf this release wrote"], ROOTS["a root with flags"])
    side.catalog.update_root_flags(ORG, LAKE, {"read_only": True})
    assert _run(_one_call, side.catalog, SNAPSHOT)[1] == "PermissionError"
    side.catalog.update_root_flags(ORG, LAKE, {"read_only": False})
    assert _run(_one_call, side.catalog, SNAPSHOT)[0] == "returned"

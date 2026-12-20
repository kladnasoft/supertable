"""S8: empty or malformed share policies never disable row security."""

from types import SimpleNamespace

import pytest

from supertable.data_reader import ShareFilterUnavailable, _apply_share_policy


TABLE = SimpleNamespace(alias="t", super_name="lake", simple_name="events")


@pytest.mark.parametrize("policy", ["", "  \t\n", "{}", "[]", {}, [], 0, False, {"not": "text"}])
def test_empty_and_malformed_filters_fail_closed(policy):
    with pytest.raises(ShareFilterUnavailable):
        _apply_share_policy({}, TABLE, {"_row_filter": policy}, [])


def test_absent_policy_and_explicit_unrestricted_sentinel_are_distinct():
    views = {}
    _apply_share_policy(views, TABLE, {}, [])
    assert views == {}
    _apply_share_policy(views, TABLE, {"_row_filter": None}, [])
    assert views == {}
    _apply_share_policy(views, TABLE, {"_row_filter": "TRUE"}, [])
    assert views == {}


def test_valid_filter_still_creates_the_rbac_view():
    views = {}
    _apply_share_policy(views, TABLE, {"_row_filter": "id >= 3"}, [])
    assert views["t"].where_clause == "id >= 3"


def test_empty_marker_beside_the_snapshot_is_not_missed():
    from supertable.engine.data_estimator import share_markers_a_read_does_not_take

    assert share_markers_a_read_does_not_take(
        {"_row_filter": "", "payload": {"resources": []}}, {"resources": []},
    ) == ["_row_filter on the catalog entry itself"]

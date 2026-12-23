"""Correctness-critical publication is atomic or refused."""

import pytest
import redis
from unittest.mock import MagicMock

from supertable.errors import LockLostError
from supertable.tests.test_a_snapshot_is_published_in_one_step_or_in_three import (
    TABLE, _Catalog, _publish,
)


COMMIT = "commit_leaf_and_bump_root"


@pytest.mark.parametrize("response", [None, MagicMock(), [5, 9], (5,), 5, "OK"])
def test_malformed_or_missing_atomic_proof_never_falls_back(response):
    catalog = _Catalog(one_script=response)
    with pytest.raises(redis.InvalidResponse, match="invalid reply"):
        _publish(catalog)
    assert catalog.names() == [COMMIT]
    assert not set(catalog.names()) & {"set_leaf_payload_cas", "set_leaf_path_cas", "bump_root"}


def test_absent_atomic_method_and_missing_lock_token_are_refused():
    catalog = _Catalog()
    with pytest.raises(RuntimeError, match="does not support atomic"):
        _publish(catalog)
    assert catalog.names() == []

    catalog = _Catalog(one_script=(5, 9))
    with pytest.raises(RuntimeError, match="requires a table lock token"):
        _publish(catalog, token=None)
    assert catalog.names() == []


def test_uncertain_atomic_lock_check_raises_instead_of_publishing():
    catalog = _Catalog(one_script=RuntimeError("no answer"))
    with pytest.raises(RuntimeError, match="no answer"):
        _publish(catalog)
    assert catalog.names() == [COMMIT]


def test_atomic_lock_loss_is_reported_without_legacy_publication():
    catalog = _Catalog(one_script=LockLostError("org", "sup", TABLE))
    with pytest.raises(LockLostError):
        _publish(catalog)
    assert catalog.names() == [COMMIT]

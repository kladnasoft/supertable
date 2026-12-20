"""M2/M6/KIMI-07: correctness-critical publication is atomic or refused."""

import pytest
from unittest.mock import MagicMock

from supertable.errors import LockLostError
from supertable.tests.test_a_snapshot_is_published_in_one_step_or_in_three import (
    TABLE, TOKEN, _Catalog, _publish, _writer,
)


@pytest.mark.parametrize("response", [None, MagicMock(), [5, 9], (5,), 5, "OK"])
def test_malformed_or_missing_atomic_proof_never_falls_back(response):
    catalog = _Catalog(one_script=response)
    with pytest.raises(RuntimeError, match="Atomic publication"):
        _publish(catalog)
    assert catalog.names() == ["commit_leaf_and_bump_root"]
    assert not set(catalog.names()) & {"set_leaf_payload_cas", "set_leaf_path_cas", "bump_root"}


def test_absent_atomic_method_and_missing_lock_token_are_refused():
    catalog = _Catalog()
    with pytest.raises(RuntimeError, match="Atomic publication"):
        _publish(catalog)
    assert catalog.names() == []

    catalog = _Catalog(one_script=(5, 9))
    with pytest.raises(RuntimeError, match="Atomic publication"):
        _publish(catalog, token=None)
    assert catalog.names() == []


def test_uncertain_lock_verification_raises_instead_of_publishing():
    catalog = _Catalog(verify=RuntimeError("no answer"))
    with pytest.raises(RuntimeError, match="no answer"):
        _writer(catalog)._assert_lock_still_held(TABLE, TOKEN, lambda text: text)
    assert catalog.names() == ["verify_simple_lock"]


def test_explicit_false_lock_verification_is_still_lock_loss():
    catalog = _Catalog(verify=False)
    with pytest.raises(LockLostError):
        _writer(catalog)._assert_lock_still_held(TABLE, TOKEN, lambda text: text)
    assert catalog.names() == ["verify_simple_lock"]

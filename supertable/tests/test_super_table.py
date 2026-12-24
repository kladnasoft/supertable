"""
Comprehensive test suite for supertable/super_table.py

Covers:
  1. SuperTable.__init__
     - Fast path: root exists in Redis → skip storage mkdirs, skip RBAC init
     - Slow path: root absent → makedirs, ensure_root, RBAC scaffolding
     - makedirs exception swallowed
     - Attributes wired correctly
  2. SuperTable.init_super_table
     - makedirs called with correct super_dir
     - makedirs exception swallowed gracefully
     - ensure_root called with org + super
  3. SuperTable.read_simple_table_snapshot
     - Happy path: file exists, size > 0 → returns parsed JSON
     - Empty path → FileNotFoundError
     - Path does not exist → FileNotFoundError
     - File exists but size == 0 → ValueError
     - storage.read_json exception propagates
  4. SuperTable.delete   (run against FakeObjectStore, not MagicMock — see
                          AUDIT_BUGS C2: MagicMock().exists() is truthy, so
                          these assertions were vacuous)
     - Happy path: every object under org/super removed + Redis keys deleted
     - Prefix already empty → still deletes Redis keys
     - A key deleted concurrently → still deletes Redis keys
     - Storage delete fails → propagates, Redis NOT deleted
"""

from __future__ import annotations

from unittest.mock import MagicMock, patch, call

import pytest

from supertable.storage.tests.fake_object_store import FakeObjectStore


# ---------------------------------------------------------------------------
# Patch targets
# ---------------------------------------------------------------------------
_MOD = "supertable.super_table"
_P_GET_STORAGE = f"{_MOD}.get_storage"
_P_REDIS_CAT = f"{_MOD}.RedisCatalog"
_P_ROLE_MGR = f"{_MOD}.RoleManager"
_P_USER_MGR = f"{_MOD}.UserManager"


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _make_super(
    super_name: str = "sup",
    organization: str = "org",
    root_exists: bool = True,
    storage: MagicMock | None = None,
    catalog: MagicMock | None = None,
):
    """Build a SuperTable via __new__ with mocked internals (skips __init__)."""
    from supertable.super_table import SuperTable

    st = SuperTable.__new__(SuperTable)
    st.identity = "super"
    st.super_name = super_name
    st.organization = organization
    st.storage = storage or MagicMock()
    st.catalog = catalog or MagicMock()
    st.super_dir = f"{organization}/{super_name}/super"
    return st


# ===========================================================================
# 1. SuperTable.__init__
# ===========================================================================

class TestSuperTableInit:

    @patch(_P_USER_MGR)
    @patch(_P_ROLE_MGR)
    @patch(_P_REDIS_CAT)
    @patch(_P_GET_STORAGE)
    def test_fast_path_root_exists_skips_init(
        self, mock_storage, MockCat, MockRole, MockUser,
    ):
        """When root exists in Redis, skip makedirs and RBAC init."""
        from supertable.super_table import SuperTable

        mock_stor = MagicMock()
        mock_storage.return_value = mock_stor
        mock_cat = MagicMock()
        mock_cat.root_exists.return_value = True
        MockCat.return_value = mock_cat

        st = SuperTable("my_super", "my_org")

        assert st.super_name == "my_super"
        assert st.organization == "my_org"
        assert st.storage is mock_stor
        assert st.catalog is mock_cat
        mock_cat.root_exists.assert_called_once_with("my_org", "my_super")
        # Should NOT call init_super_table or RBAC
        mock_stor.makedirs.assert_not_called()
        mock_cat.ensure_root.assert_not_called()
        MockRole.assert_not_called()
        MockUser.assert_not_called()

    @patch(_P_USER_MGR)
    @patch(_P_ROLE_MGR)
    @patch(_P_REDIS_CAT)
    @patch(_P_GET_STORAGE)
    def test_slow_path_root_absent_initializes(
        self, mock_storage, MockCat, MockRole, MockUser,
    ):
        """When root absent, calls makedirs, ensure_root, and RBAC scaffolding."""
        from supertable.super_table import SuperTable

        mock_stor = MagicMock()
        mock_storage.return_value = mock_stor
        mock_cat = MagicMock()
        mock_cat.root_exists.return_value = False
        MockCat.return_value = mock_cat

        st = SuperTable("sup", "org")

        mock_stor.makedirs.assert_called_once_with("org/sup/super")
        mock_cat.ensure_root.assert_called_once_with("org", "sup")
        MockRole.assert_called_once_with(super_name="sup", organization="org")
        MockUser.assert_called_once_with(super_name="sup", organization="org")

    @patch(_P_USER_MGR)
    @patch(_P_ROLE_MGR)
    @patch(_P_REDIS_CAT)
    @patch(_P_GET_STORAGE)
    def test_a_line_break_at_the_end_makes_no_new_lake(
        self, mock_storage, MockCat, MockRole, MockUser,
    ):
        from supertable.super_table import SuperTable

        MockCat.return_value.root_exists.return_value = False
        with pytest.raises(ValueError, match="line break"):
            SuperTable("sup\n", "org")
        MockCat.return_value.ensure_root.assert_not_called()
        mock_storage.return_value.makedirs.assert_not_called()

        # One an older release created under the name is opened as before.
        MockCat.return_value.root_exists.return_value = True
        assert SuperTable("sup\n", "org").super_name == "sup\n"

    @patch(_P_USER_MGR)
    @patch(_P_ROLE_MGR)
    @patch(_P_REDIS_CAT)
    @patch(_P_GET_STORAGE)
    def test_slow_path_makedirs_exception_swallowed(
        self, mock_storage, MockCat, MockRole, MockUser,
    ):
        """makedirs failure does not prevent rest of init."""
        from supertable.super_table import SuperTable

        mock_stor = MagicMock()
        mock_stor.makedirs.side_effect = OSError("no-op")
        mock_storage.return_value = mock_stor
        mock_cat = MagicMock()
        mock_cat.root_exists.return_value = False
        MockCat.return_value = mock_cat

        st = SuperTable("sup", "org")

        # ensure_root and RBAC should still be called
        mock_cat.ensure_root.assert_called_once()
        MockRole.assert_called_once()
        MockUser.assert_called_once()

    @patch(_P_USER_MGR)
    @patch(_P_ROLE_MGR)
    @patch(_P_REDIS_CAT)
    @patch(_P_GET_STORAGE)
    def test_super_dir_constructed_correctly(
        self, mock_storage, MockCat, MockRole, MockUser,
    ):
        from supertable.super_table import SuperTable

        mock_storage.return_value = MagicMock()
        mock_cat = MagicMock()
        mock_cat.root_exists.return_value = True
        MockCat.return_value = mock_cat

        st = SuperTable("my_super", "my_org")
        assert st.super_dir == "my_org/my_super/super"

    @patch(_P_USER_MGR)
    @patch(_P_ROLE_MGR)
    @patch(_P_REDIS_CAT)
    @patch(_P_GET_STORAGE)
    def test_identity_is_super(
        self, mock_storage, MockCat, MockRole, MockUser,
    ):
        from supertable.super_table import SuperTable

        mock_storage.return_value = MagicMock()
        MockCat.return_value = MagicMock(root_exists=MagicMock(return_value=True))

        st = SuperTable("s", "o")
        assert st.identity == "super"


# ===========================================================================
# 2. SuperTable.init_super_table
# ===========================================================================

class TestInitSuperTable:

    def test_calls_makedirs_and_ensure_root(self):
        st = _make_super("sup", "org")

        st.init_super_table()

        st.storage.makedirs.assert_called_once_with("org/sup/super")
        st.catalog.ensure_root.assert_called_once_with("org", "sup")

    def test_makedirs_exception_swallowed(self):
        st = _make_super()
        st.storage.makedirs.side_effect = OSError("object storage no-op")

        # Should not raise
        st.init_super_table()

        # ensure_root still called
        st.catalog.ensure_root.assert_called_once()

    def test_makedirs_any_exception_swallowed(self):
        st = _make_super()
        st.storage.makedirs.side_effect = RuntimeError("unexpected")

        st.init_super_table()
        st.catalog.ensure_root.assert_called_once()

    def test_ensure_root_exception_propagates(self):
        st = _make_super()
        st.catalog.ensure_root.side_effect = ConnectionError("redis down")

        with pytest.raises(ConnectionError, match="redis down"):
            st.init_super_table()


# ===========================================================================
# 3. SuperTable.read_simple_table_snapshot
# ===========================================================================

class TestReadSimpleTableSnapshot:

    def test_happy_path(self):
        st = _make_super()
        st.storage.exists.return_value = True
        st.storage.size.return_value = 1024
        expected = {"resources": [{"file": "f1"}], "schema": {"id": "int"}}
        st.storage.read_json.return_value = expected

        result = st.read_simple_table_snapshot("/path/to/snap.json")

        st.storage.exists.assert_called_once_with("/path/to/snap.json")
        st.storage.size.assert_called_once_with("/path/to/snap.json")
        st.storage.read_json.assert_called_once_with("/path/to/snap.json")
        assert result == expected

    def test_empty_path_raises_file_not_found(self):
        st = _make_super()

        with pytest.raises(FileNotFoundError, match="not found"):
            st.read_simple_table_snapshot("")

    def test_none_path_raises_file_not_found(self):
        st = _make_super()

        with pytest.raises(FileNotFoundError, match="not found"):
            st.read_simple_table_snapshot(None)

    def test_path_does_not_exist_raises_file_not_found(self):
        st = _make_super()
        st.storage.exists.return_value = False

        with pytest.raises(FileNotFoundError, match="not found"):
            st.read_simple_table_snapshot("/missing/snap.json")

    def test_size_zero_raises_value_error(self):
        st = _make_super()
        st.storage.exists.return_value = True
        st.storage.size.return_value = 0

        with pytest.raises(ValueError, match="empty"):
            st.read_simple_table_snapshot("/path/snap.json")

    def test_read_json_exception_propagates(self):
        st = _make_super()
        st.storage.exists.return_value = True
        st.storage.size.return_value = 100
        st.storage.read_json.side_effect = IOError("read failed")

        with pytest.raises(IOError, match="read failed"):
            st.read_simple_table_snapshot("/path/snap.json")

    def test_size_one_is_valid(self):
        st = _make_super()
        st.storage.exists.return_value = True
        st.storage.size.return_value = 1
        st.storage.read_json.return_value = {}

        result = st.read_simple_table_snapshot("/path/snap.json")
        assert result == {}

    def test_exists_not_called_when_path_empty(self):
        st = _make_super()
        with pytest.raises(FileNotFoundError):
            st.read_simple_table_snapshot("")
        st.storage.exists.assert_not_called()


# ===========================================================================
# 4. SuperTable.delete
# ===========================================================================

class TestDelete:
    """Storage here is a FakeObjectStore, not a MagicMock.

    A bucket answers ``exists("org/sup")`` with False no matter how much data
    is under that prefix, so the old assertions ("delete was called with the
    folder path") were satisfied by a mock while the real backend deleted
    nothing — AUDIT_BUGS C2.  These assert on bucket contents instead.
    """

    @pytest.fixture(autouse=True)
    def _allow_control(self, monkeypatch):
        """Stub the CONTROL gate; these tests are about storage, not authz.

        ``delete`` requires CONTROL, and the gate resolves the role through a
        real ``RoleManager`` against a real Redis — which these tests have no
        business standing up. Authorization is covered by
        :class:`TestDeleteAuthorization`, which asserts the gate is reached
        and that a denial actually stops the deletion.
        """
        monkeypatch.setattr("supertable.super_table.check_control_access",
                            lambda **kwargs: None)

    def _seeded(self, sup="sup", org="org"):
        store = FakeObjectStore().seed(
            f"{org}/{sup}/super/meta.json",
            f"{org}/{sup}/tables/events/snapshots/v0.json",
            f"{org}/{sup}/tables/events/data/part-0.parquet",
        )
        return _make_super(sup, org, storage=store), store

    def test_happy_path_deletes_storage_and_redis(self):
        st, store = self._seeded()

        st.delete(role_name="admin")

        assert store.keys() == [], "every object under org/sup must be gone"
        token = st.catalog.begin_namespace_deletion.call_args.args[2]
        st.catalog.delete_super_table.assert_called_once_with("org", "sup", deletion_token=token)

    def test_storage_not_exists_still_deletes_redis(self):
        st = _make_super("sup", "org", storage=FakeObjectStore())

        st.delete(role_name="admin")

        token = st.catalog.begin_namespace_deletion.call_args.args[2]
        st.catalog.delete_super_table.assert_called_once_with("org", "sup", deletion_token=token)

    def test_storage_delete_file_not_found_still_deletes_redis(self):
        """Losing a delete race still satisfies the post-condition."""
        st, store = self._seeded()
        real_delete = store.delete

        def racy(path):
            if path.endswith("meta.json"):
                raise FileNotFoundError("gone")
            real_delete(path)

        store.delete = racy

        st.delete(role_name="admin")

        token = st.catalog.begin_namespace_deletion.call_args.args[2]
        st.catalog.delete_super_table.assert_called_once_with("org", "sup", deletion_token=token)

    def test_storage_delete_other_exception_propagates(self):
        st, store = self._seeded()
        store.delete = MagicMock(side_effect=PermissionError("forbidden"))

        with pytest.raises(PermissionError, match="forbidden"):
            st.delete(role_name="admin")

        # Redis must NOT be deleted while the data is still there.
        st.catalog.delete_super_table.assert_not_called()

    def test_delete_uses_correct_base_dir(self):
        """base_dir = org/super_name (no /super suffix)."""
        st, store = self._seeded("my_sup", "my_org")
        store.seed("my_org/my_sup_archive/super/meta.json", "other_org/my_sup/super/meta.json")

        st.delete(role_name="admin")

        assert store.keys() == [
            "my_org/my_sup_archive/super/meta.json",
            "other_org/my_sup/super/meta.json",
        ], "the wipe must be bounded by org/super_name"

    def test_storage_listing_exception_propagates(self):
        st, store = self._seeded()
        store.get_directory_structure = MagicMock(
            side_effect=ConnectionError("storage down")
        )

        with pytest.raises(ConnectionError, match="storage down"):
            st.delete(role_name="admin")

        st.catalog.delete_super_table.assert_not_called()

    def test_redis_delete_exception_propagates(self):
        st = _make_super(storage=FakeObjectStore())
        st.catalog.delete_super_table.side_effect = ConnectionError("redis down")

        with pytest.raises(ConnectionError, match="redis down"):
            st.delete(role_name="admin")


class TestDeleteAuthorization:
    """``delete`` must require CONTROL, and a denial must stop it.

    This replaces a test called ``test_role_name_parameter_accepted``, whose
    docstring read "used by caller for RBAC, not enforced here" and which
    asserted that passing an arbitrary role name deleted the lake anyway. It
    was an accurate description of the behaviour and encoded the hole as
    intended: dropping a whole SuperTable was unauthenticated, while dropping
    one table inside it required WRITE.
    """

    def test_the_control_gate_is_reached_with_the_right_scope(self):
        st = _make_super("sup", "org", storage=FakeObjectStore())
        seen = {}

        with patch("supertable.super_table.check_control_access",
                   side_effect=lambda **kw: seen.update(kw)):
            st.delete(role_name="ops_admin")

        assert seen == {
            "super_name": "sup",
            "organization": "org",
            "role_name": "ops_admin",
            # "*" — this destroys every table at once, so a role granted
            # specific tables must not qualify.
            "table_name": "*",
        }

    def test_a_denial_deletes_nothing(self):
        """The gate has to run BEFORE the wipe, not alongside it."""
        store = FakeObjectStore().seed("org/sup/super/meta.json",
                                       "org/sup/tables/events/data/p0.parquet")
        st = _make_super("sup", "org", storage=store)

        with patch("supertable.super_table.check_control_access",
                   side_effect=PermissionError("nope")):
            with pytest.raises(PermissionError, match="nope"):
                st.delete(role_name="writer_bot")

        assert store.keys() == [
            "org/sup/super/meta.json",
            "org/sup/tables/events/data/p0.parquet",
        ], "a denied delete must leave every object in place"
        st.catalog.delete_super_table.assert_not_called()

    def test_control_is_not_held_by_writer_or_below(self):
        """The model half of the same guarantee, without Redis.

        Pins which role types can reach ``delete`` at all, so a future change
        to ROLE_PERMISSIONS that hands CONTROL to writers fails here as well
        as in the RBAC matrix test.
        """
        from supertable.rbac.permissions import (
            Permission, RoleType, has_permission,
        )

        for role_type in (RoleType.WRITER, RoleType.READER, RoleType.META):
            assert not has_permission(role_type, Permission.CONTROL), (
                f"{role_type.value} must not be able to drop a SuperTable"
            )
        for role_type in (RoleType.ADMIN, RoleType.SUPERADMIN):
            assert has_permission(role_type, Permission.CONTROL)

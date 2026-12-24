"""S3: direct storage calls must enforce their physical containment policy."""

import pytest
from types import SimpleNamespace
from unittest.mock import MagicMock

from supertable.storage.local_storage import LocalStorage
from supertable.storage.storage_interface import StorageInterface
from supertable.storage.tests.fake_object_store import FakeObjectStore
from supertable.storage.s3_storage import S3Storage
from supertable.storage.minio_storage import MinioStorage
from supertable.storage.azure_storage import AzureBlobStorage
from supertable.storage.gcp_storage import GCSStorage


@pytest.fixture(autouse=True)
def _no_global_allowed_roots(monkeypatch):
    monkeypatch.setattr(
        "supertable.storage.local_storage.settings",
        SimpleNamespace(SUPERTABLE_DUCKDB_FILE_ACCESS_DIRECTORIES=""),
    )


@pytest.mark.parametrize("key", [
    "../escape", "safe/../../escape", "..\\escape", "safe\\..\\..\\escape",
])
def test_local_parent_traversal_is_refused_before_io(tmp_path, key):
    storage = LocalStorage(tmp_path / "lake")
    with pytest.raises(ValueError, match="traversal"):
        storage.write_bytes(key, b"must-not-write")
    assert not (tmp_path / "escape").exists()


def test_local_absolute_paths_require_an_allowed_root(tmp_path):
    root = tmp_path / "lake"
    outside = tmp_path / "outside"
    outside.mkdir()
    external = outside / "data.bin"
    external.write_bytes(b"external")
    storage = LocalStorage(root)

    with pytest.raises(ValueError, match="outside"):
        storage.read_bytes(str(external))
    with pytest.raises(ValueError, match="outside"):
        storage.write_bytes(str(outside / "new.bin"), b"no")

    inside = root / "inside.bin"
    storage.write_bytes(str(inside), b"inside")
    assert storage.read_bytes(str(inside)) == b"inside"

    explicitly_allowed = LocalStorage(root, allowed_roots=[outside])
    assert explicitly_allowed.read_bytes(str(external)) == b"external"


def test_local_symlink_escape_is_refused(tmp_path):
    root = tmp_path / "lake"
    outside = tmp_path / "outside"
    root.mkdir()
    outside.mkdir()
    (outside / "secret.bin").write_bytes(b"not-readable")
    (root / "link").symlink_to(outside, target_is_directory=True)

    with pytest.raises(ValueError, match="outside"):
        LocalStorage(root).read_bytes("link/secret.bin")


def test_local_valid_partitioned_artifacts_keep_working(tmp_path):
    storage = LocalStorage(tmp_path)
    keys = [
        "tables/t/snapshots/1.json",
        "tables/t/data/year=2026/month=12/day=20/data.parquet",
        "tables/t/tombstone/year=2026/deleted.parquet",
        "tables/t/stats/year=2026/stats.parquet",
    ]
    for key in keys:
        storage.write_bytes(key, key.encode())
        assert storage.read_bytes(key) == key.encode()


@pytest.mark.parametrize("backend", [
    FakeObjectStore, S3Storage, MinioStorage, AzureBlobStorage, GCSStorage,
])
@pytest.mark.parametrize("key", [
    "/absolute", "../escape", "safe/../../escape", "..\\escape",
    "s3://bucket/key", "C:\\escape", "\\\\server\\share",
])
def test_every_object_backend_rejects_uncontained_raw_keys(backend, key):
    storage = object.__new__(backend)
    storage.base_prefix = "lake"
    with pytest.raises(ValueError):
        storage._with_base(key)


@pytest.mark.parametrize("prefix", ["../lake", "lake/../other", "/lake", "C:\\lake"])
def test_object_base_prefix_itself_is_validated_before_io(prefix):
    with pytest.raises(ValueError):
        FakeObjectStore(base_prefix=prefix)


def test_object_prefix_confusion_and_valid_logical_keys():
    storage = FakeObjectStore(base_prefix="lake")
    storage.write_bytes("tables/t/data.parquet", b"right")
    storage.write_bytes("lake-other/data.parquet", b"separate-but-contained")
    assert storage.read_bytes("tables/t/data.parquet") == b"right"
    assert storage.keys() == ["lake/lake-other/data.parquet", "lake/tables/t/data.parquet"]

    for key in ["/absolute", "../escape", "safe/../../escape", "s3://bucket/key"]:
        with pytest.raises(ValueError):
            storage.read_bytes(key)
        with pytest.raises(ValueError):
            storage.list_files(key)
    assert storage.keys() == ["lake/lake-other/data.parquet", "lake/tables/t/data.parquet"]


def _with_prefix(backend, prefix):
    if backend is AzureBlobStorage:
        return AzureBlobStorage("bucket", MagicMock(), base_prefix=prefix)
    if backend is MinioStorage:
        return MinioStorage("bucket", MagicMock(), base_prefix=prefix)
    client = MagicMock(meta=SimpleNamespace(endpoint_url="http://127.0.0.1:1"))
    return backend("bucket", client=client, base_prefix=prefix)


OBJECT_STORES = [S3Storage, MinioStorage, AzureBlobStorage, GCSStorage]


@pytest.mark.parametrize("backend", OBJECT_STORES)
@pytest.mark.parametrize("prefix, base", [
    ("/tenant9", "tenant9"), ("/tenant9/", "tenant9"), ("tenant9/", "tenant9"), ("tenant9", "tenant9"),
    ("/a/b/", "a/b"), ("/", ""), ("", ""), (None, ""),
])
def test_slashes_around_the_prefix_are_taken_off_as_they_always_were(backend, prefix, base):
    storage = _with_prefix(backend, prefix)
    assert storage.base_prefix == base
    assert storage._with_base("org/a") == (f"{base}/org/a" if base else "org/a")


@pytest.mark.parametrize("backend", OBJECT_STORES)
@pytest.mark.parametrize("prefix, normalized", [
    ("ten//ant", "ten/ant"), ("./tenant9", "tenant9"), ("/a/./b", "a/b"), ("tenant9/.", "tenant9"),
])
def test_a_prefix_that_would_come_to_name_another_place_is_refused(backend, prefix, normalized):
    """3.5.8 stored under these letter by letter: normalized without a word,
    the lake was looked for elsewhere and found empty."""
    with pytest.raises(ValueError, match="SUPERTABLE_PREFIX") as refused:
        _with_prefix(backend, prefix)
    assert repr(normalized) in str(refused.value) and repr(prefix) in str(refused.value)


@pytest.mark.parametrize("backend", OBJECT_STORES)
@pytest.mark.parametrize("prefix", ["../lake", "/lake/../other", "s3://bucket/lake", "C:\\lake"])
def test_a_prefix_outside_the_bucket_is_still_refused(backend, prefix):
    with pytest.raises(ValueError, match="SUPERTABLE_PREFIX"):
        _with_prefix(backend, prefix)


def test_storage_interface_exposes_one_shared_policy():
    assert StorageInterface._with_base is not None

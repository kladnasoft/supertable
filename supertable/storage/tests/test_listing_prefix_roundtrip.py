"""M4: listing returns logical paths accepted by every storage operation."""

from types import SimpleNamespace

import pytest

from supertable.storage.tests.fake_object_store import FakeObjectStore
from supertable.storage.s3_storage import S3Storage
from supertable.storage.minio_storage import MinioStorage
from supertable.storage.azure_storage import AzureBlobStorage
from supertable.storage.gcp_storage import GCSStorage


@pytest.mark.parametrize("backend,helper", [
    (S3Storage, "_list_common_prefixes_and_objects_one_level"),
    (MinioStorage, "_child_names_one_level"),
    (AzureBlobStorage, "_one_level_children"),
])
def test_cloud_listing_strips_exactly_one_base_prefix(backend, helper):
    storage = object.__new__(backend)
    storage.base_prefix = "lake"
    setattr(storage, helper, lambda _prefix: ["a.parquet"])
    if backend is S3Storage:
        storage._ensure_bucket_region = lambda: None

    listed = storage.list_files("tables/t/data")
    assert listed == ["tables/t/data/a.parquet"]
    assert storage._with_base(listed[0]) == "lake/tables/t/data/a.parquet"
    assert storage._with_base(listed[0]).count("lake/") == 1
    with pytest.raises(ValueError, match="outside"):
        storage._without_base("lake-other/a.parquet")


def test_gcs_listing_returns_a_logical_path():
    blob = SimpleNamespace(name="lake/tables/t/a.parquet")
    class Page:
        prefixes = []
        def __iter__(self):
            return iter([blob])

    listing = SimpleNamespace(pages=[Page()])
    storage = object.__new__(GCSStorage)
    storage.base_prefix = "lake"
    storage.bucket_name = "bucket"
    storage.client = SimpleNamespace(list_blobs=lambda *_args, **_kwargs: listing)

    assert storage.list_files("tables/t") == ["tables/t/a.parquet"]


def test_fake_store_list_read_delete_and_chained_listing_never_double_prefix():
    storage = FakeObjectStore(base_prefix="lake").seed(
        "tables/t/data/a.parquet", "tables/t/stats/s.parquet", payload=b"contents",
    )
    tables = storage.list_files("tables")
    assert tables == ["tables/t"]
    data = storage.list_files(tables[0])
    assert data == ["tables/t/data", "tables/t/stats"]
    files = storage.list_files(next(path for path in data if path.endswith("/data")))
    assert files == ["tables/t/data/a.parquet"]
    assert storage.exists(files[0])
    assert storage.read_bytes(files[0]) == b"contents"
    storage.delete(files[0])
    assert storage.keys() == ["lake/tables/t/stats/s.parquet"]

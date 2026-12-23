from __future__ import annotations

import importlib
import io
import types
from types import SimpleNamespace

import pytest

DATA = b"0123456789"


class _Response(io.BytesIO):
    def __init__(self, value):
        super().__init__(value)
        self.released = False

    def release_conn(self):
        self.released = True


def test_local_range(tmp_path):
    from supertable.storage.local_storage import LocalStorage

    storage = LocalStorage(root=str(tmp_path))
    storage.write_bytes("object.bin", DATA)
    assert storage.read_range("object.bin", 2, 4) == b"2345"
    with pytest.raises(ValueError):
        storage.read_range("object.bin", -1, 2)


def test_s3_range_uses_prefix_and_closes_the_body():
    from supertable.storage.s3_storage import S3Storage

    class Client:
        def get_object(self, **kwargs):
            self.kwargs = kwargs
            start, end = (int(part) for part in kwargs["Range"][6:].split("-"))
            self.body = _Response(DATA[start:end + 1])
            return {"Body": self.body}

    storage = S3Storage.__new__(S3Storage)
    storage.bucket_name = "bucket"
    storage.base_prefix = "base"
    storage.client = Client()
    storage._bucket_region_checked = True

    assert storage.read_range("object.bin", 2, 4) == b"2345"
    assert storage.client.kwargs == {
        "Bucket": "bucket", "Key": "base/object.bin", "Range": "bytes=2-5",
    }
    assert storage.client.body.closed


def test_minio_range_uses_prefix_and_releases_the_connection():
    from supertable.storage.minio_storage import MinioStorage

    class Client:
        def get_object(self, bucket, key, offset, length):
            self.args = bucket, key, offset, length
            self.response = _Response(DATA[offset:offset + length])
            return self.response

    storage = MinioStorage.__new__(MinioStorage)
    storage.bucket_name = "bucket"
    storage.base_prefix = "base"
    storage.client = Client()

    assert storage.read_range("object.bin", 2, 4) == b"2345"
    assert storage.client.args == ("bucket", "base/object.bin", 2, 4)
    assert storage.client.response.closed
    assert storage.client.response.released


def test_azure_range_uses_prefix_and_bounds():
    from supertable.storage.azure_storage import AzureBlobStorage

    class Blob:
        def download_blob(self, offset, length):
            self.bounds = offset, length
            return SimpleNamespace(readall=lambda: DATA[offset:offset + length])

    blob = Blob()
    storage = AzureBlobStorage.__new__(AzureBlobStorage)
    storage.base_prefix = "base"
    storage.container = SimpleNamespace()
    storage.container_name = "container"
    paths = []
    storage.container.get_blob_client = lambda path: paths.append(path) or blob

    assert storage.read_range("object.bin", 2, 4) == b"2345"
    assert paths == ["base/object.bin"]
    assert blob.bounds == (2, 4)


def test_gcs_range_uses_prefix_and_inclusive_end():
    from supertable.storage.gcp_storage import GCSStorage

    class Blob:
        def download_as_bytes(self, start, end):
            self.bounds = start, end
            return DATA[start:end + 1]

    class Bucket:
        def __init__(self):
            self.blob_instance = Blob()
            self.paths = []

        def blob(self, path):
            self.paths.append(path)
            return self.blob_instance

    storage = GCSStorage.__new__(GCSStorage)
    storage.base_prefix = "base"
    storage.bucket = Bucket()

    assert storage.read_range("object.bin", 2, 4) == b"2345"
    assert storage.bucket.paths == ["base/object.bin"]
    assert storage.bucket.blob_instance.bounds == (2, 5)


@pytest.mark.parametrize("module_name, class_name", [
    ("s3_storage", "S3Storage"),
    ("minio_storage", "MinioStorage"),
    ("azure_storage", "AzureBlobStorage"),
    ("gcp_storage", "GCSStorage"),
])
def test_ranged_parquet_projection_uses_the_logical_key(module_name, class_name):
    import pyarrow as pa
    import pyarrow.parquet as pq

    module = importlib.import_module(f"supertable.storage.{module_name}")
    cls = getattr(module, class_name)
    storage = cls.__new__(cls)
    storage.base_prefix = "base"
    if class_name == "S3Storage":
        storage._bucket_region_checked = True

    buffer = io.BytesIO()
    pq.write_table(pa.table({"id": [1, 2], "unused": ["x", "y"]}), buffer)
    raw = buffer.getvalue()
    seen = []

    def size(self, path):
        seen.append(("size", path))
        return len(raw)

    def read_range(self, path, offset, length):
        seen.append(("range", path))
        return raw[offset:offset + length]

    storage.size = types.MethodType(size, storage)
    storage.read_range = types.MethodType(read_range, storage)

    result = storage.read_parquet("object.parquet", columns=["id"])

    assert result.to_pylist() == [{"id": 1}, {"id": 2}]
    assert seen and all(path == "object.parquet" for _kind, path in seen)


def _parquet_bytes():
    import pyarrow as pa
    import pyarrow.parquet as pq
    buffer = io.BytesIO()
    pq.write_table(pa.table({"id": [1, 2, 3]}), buffer)
    return buffer.getvalue()


def test_shared_parquet_footer_reader_uses_bounded_ranges():
    from supertable.storage.storage_interface import StorageInterface
    raw = _parquet_bytes()
    ranges = []

    storage = SimpleNamespace(
        size=lambda path: len(raw),
        read_range=lambda path, offset, length: ranges.append((offset, length)) or raw[offset:offset + length],
        read_bytes=lambda path: (_ for _ in ()).throw(AssertionError("whole-file read")),
    )
    metadata = StorageInterface.read_parquet_metadata(storage, "rows.parquet")

    assert metadata.num_rows == 3
    assert metadata.schema.names == ["id"]
    assert ranges
    assert all(length <= len(raw) for _offset, length in ranges)


def test_shared_parquet_footer_reader_preserves_custom_backend_fallback():
    from supertable.storage.storage_interface import StorageInterface
    raw = _parquet_bytes()
    storage = SimpleNamespace(
        size=lambda path: len(raw),
        read_range=lambda *args: (_ for _ in ()).throw(NotImplementedError()),
        read_bytes=lambda path: raw,
    )

    assert StorageInterface.read_parquet_metadata(storage, "rows.parquet").num_rows == 3

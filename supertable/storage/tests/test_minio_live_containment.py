"""Explicit opt-in containment proof against a disposable MinIO bucket."""

import os
import uuid

import pytest


pytestmark = pytest.mark.skipif(
    os.environ.get("SUPERTABLE_RUN_MINIO_TESTS") != "1",
    reason="real MinIO tests require SUPERTABLE_RUN_MINIO_TESTS=1",
)


def test_real_minio_containment_and_valid_artifact_round_trips():
    from minio import Minio
    from supertable.storage.minio_storage import MinioStorage

    client = Minio(
        os.environ["SUPERTABLE_TEST_MINIO_ENDPOINT"],
        access_key=os.environ["SUPERTABLE_TEST_MINIO_ACCESS_KEY"],
        secret_key=os.environ["SUPERTABLE_TEST_MINIO_SECRET_KEY"],
        secure=False,
    )
    bucket = "st-containment-" + uuid.uuid4().hex[:12]
    client.make_bucket(bucket)
    try:
        storage = MinioStorage(bucket, client, base_prefix="lake")
        storage.write_bytes("tables/t/snapshots/1.json", b"one")
        storage.write_bytes("tables/t/data/year=2026/data.parquet", b"two")
        assert storage.read_bytes("tables/t/snapshots/1.json") == b"one"
        assert storage.exists("tables/t/data/year=2026/data.parquet")

        for key in ("../escape", "safe/../../escape", "/absolute", "s3://bucket/key"):
            with pytest.raises(ValueError):
                storage.read_bytes(key)
            with pytest.raises(ValueError):
                storage.delete(key)
        assert client.stat_object(bucket, "lake/tables/t/snapshots/1.json").size == 3

        storage.write_bytes("tables/t/list/child.parquet", b"round-trip")
        listed = storage.list_files("tables/t/list")
        assert listed == ["tables/t/list/child.parquet"]
        assert storage.read_bytes(listed[0]) == b"round-trip"
        storage.delete(listed[0])

        assert storage.delete_tree("tables/t") == 2
        assert list(client.list_objects(bucket, prefix="lake/", recursive=True)) == []
    finally:
        for item in client.list_objects(bucket, recursive=True):
            client.remove_object(bucket, item.object_name)
        client.remove_bucket(bucket)

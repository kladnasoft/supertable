from __future__ import annotations

import importlib
from unittest.mock import MagicMock

import pytest

from supertable.storage.minio_storage import MinioStorage


@pytest.mark.parametrize("module_name", ["mirror_delta", "mirror_parquet"])
def test_minio_mirror_copy_preserves_the_base_prefix(module_name, monkeypatch):
    import supertable.storage.minio_storage as minio_module

    monkeypatch.setattr(
        minio_module, "CopySource", lambda bucket, key: (bucket, key),
    )
    client = MagicMock()
    client.copy_object.return_value = None
    storage = MinioStorage(
        bucket_name="bucket", client=client, base_prefix="tenant-base",
    )
    module = importlib.import_module(f"supertable.mirroring.{module_name}")

    assert module._binary_copy_if_possible(
        storage,
        "org/lake/tables/t/data/a.parquet",
        "org/lake/delta/t/files/a.parquet",
    ) is True

    kwargs = client.copy_object.call_args.kwargs
    assert kwargs["bucket_name"] == "bucket"
    assert kwargs["object_name"] == "tenant-base/org/lake/delta/t/files/a.parquet"
    assert kwargs["source"] == (
        "bucket", "tenant-base/org/lake/tables/t/data/a.parquet",
    )
    client.copy_object.assert_called_once()

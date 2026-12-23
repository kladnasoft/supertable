from __future__ import annotations

import importlib
from unittest.mock import MagicMock

import pytest

from supertable.storage.minio_storage import MinioStorage


@pytest.mark.parametrize("module_name", ["mirror_delta", "mirror_parquet"])
def test_minio_mirror_copy_preserves_the_base_prefix(module_name):
    client = MagicMock()
    storage = MinioStorage(
        bucket_name="bucket", client=client, base_prefix="tenant-base",
    )
    storage.copy = MagicMock()
    module = importlib.import_module(f"supertable.mirroring.{module_name}")

    assert module._binary_copy_if_possible(
        storage,
        "org/lake/tables/t/data/a.parquet",
        "org/lake/delta/t/files/a.parquet",
    ) is True

    storage.copy.assert_called_once_with(
        "org/lake/tables/t/data/a.parquet",
        "org/lake/delta/t/files/a.parquet",
    )
    client.copy_object.assert_not_called()

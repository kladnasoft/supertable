"""A one-file small-file merge is a no-op; re-encode and deletion still write."""

from types import SimpleNamespace

import polars as pl
import pytest

from supertable.processing import compact_resources, write_parquet_and_collect_resources
from supertable.storage.local_storage import LocalStorage


@pytest.fixture(autouse=True)
def _allow_test_files(monkeypatch, tmp_path):
    monkeypatch.setattr(
        "supertable.storage.local_storage.settings",
        SimpleNamespace(SUPERTABLE_DUCKDB_FILE_ACCESS_DIRECTORIES=str(tmp_path)),
    )
    monkeypatch.setattr(
        "supertable.processing._get_storage", lambda: LocalStorage(root=str(tmp_path)),
    )


def _one_file(tmp_path):
    resources = []
    write_parquet_and_collect_resources(
        write_df=pl.DataFrame({"id": [1, 2], "__rowid__": [1, 2]}),
        overwrite_columns=[],
        data_dir=str(tmp_path / "data"),
        new_resources=resources,
        compression_level=1,
    )
    assert len(resources) == 1
    return {"resources": resources}


def test_unchanged_single_small_file_is_not_rewritten(tmp_path):
    snapshot = _one_file(tmp_path)

    result = compact_resources(
        snapshot=snapshot,
        data_dir=str(tmp_path / "data"),
        compression_level=1,
        small_only=True,
    )

    assert result == (0, 0, [], set())


def test_single_file_full_reencode_is_preserved(tmp_path):
    snapshot = _one_file(tmp_path)
    original = snapshot["resources"][0]["file"]

    considered, rows, new_resources, sunset = compact_resources(
        snapshot=snapshot,
        data_dir=str(tmp_path / "data"),
        compression_level=1,
        small_only=False,
    )

    assert considered == 1
    assert rows == 2
    assert len(new_resources) == 1
    assert sunset == {original}


def test_single_small_file_with_deleted_rows_is_rewritten(tmp_path):
    snapshot = _one_file(tmp_path)
    original = snapshot["resources"][0]["file"]

    considered, rows, new_resources, sunset = compact_resources(
        snapshot=snapshot,
        data_dir=str(tmp_path / "data"),
        compression_level=1,
        small_only=True,
        dead_rowids={1},
    )

    assert considered == 1
    assert rows == 1
    assert len(new_resources) == 1
    assert sunset == {original}

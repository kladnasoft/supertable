from __future__ import annotations

import pyarrow.parquet as pq

from supertable.mirroring.mirror_delta import (
    _checkpoint_path,
    _checkpoint_if_due,
    _write_checkpoint,
)
from supertable.storage.local_storage import LocalStorage


def test_delta_checkpoint_is_a_readable_parquet_action_log(tmp_path):
    storage = LocalStorage(root=str(tmp_path))
    base = "org/lake/delta/orders"
    log_dir = f"{base}/_delta_log"
    state = {
        "id": "checkpoint-table",
        "created": 1_700_000_000_000,
        "schema": '{"type":"struct","fields":[]}',
        "protocol": {"minReaderVersion": 1, "minWriterVersion": 4},
        "files": {"orders.parquet": [1234, 3]},
    }
    storage.makedirs(log_dir)

    _write_checkpoint(storage, base, state, 10)
    table = pq.read_table(storage.absolute_path(_checkpoint_path(log_dir, 10)))
    rows = table.to_pylist()

    assert set(table.schema.names) == {"add", "remove", "metaData", "protocol", "txn"}
    assert rows[0]["protocol"]["minReaderVersion"] == 1
    assert rows[1]["metaData"]["id"] == "checkpoint-table"
    assert rows[2]["add"]["path"] == "files/orders.parquet"
    assert rows[2]["add"]["size"] == 1234
    assert rows[2]["add"]["stats"] == '{"numRecords":3}'
    assert rows[2]["remove"] is None


def test_checkpoint_is_due_once_every_ten_versions_and_can_be_retried(tmp_path):
    storage = LocalStorage(root=str(tmp_path))
    base = "org/lake/delta/orders"
    state = {
        "id": "checkpoint-table",
        "created": 1,
        "schema": "{}",
        "protocol": {"minReaderVersion": 1, "minWriterVersion": 4},
        "files": {},
        "version": 10,
    }

    _checkpoint_if_due(storage, base, state)
    path = _checkpoint_path(f"{base}/_delta_log", 10)
    assert storage.exists(path)
    assert state["checkpoint_version"] == 10

    storage.delete(path)
    state.pop("checkpoint_version")
    _checkpoint_if_due(storage, base, state)
    assert storage.exists(path), "a missing due checkpoint is recreated on a no-change read"

"""
Writers at once on one table leave one row for a key.

Five writers upsert, delete and compact one table of twelve keys at the same
time, with thresholds low enough that the deletion vector is checkpointed and
drained and small files are merged while they run, and two readers read
beside them.  Every read is the table as one commit left it: the rows the
files of that commit's snapshot hold, less the ones its vector names, for a
commit that was the table's at some moment between the read's start and its
end (a reader sees a snapshot, never half a write, and never nothing in place
of rows).  No writer fails, and what is left at the end is consistent: the
vector's pairs name live files and rows that are in them, row ids are unique
and none is above the table's high-water mark, and the table reads as the
rows the files hold less the ones the vector names.

A read used to be checked for one thing only, that no key came twice, which
a read that returned nothing passed.

Each writer reserves its row ids before it has the table's lock, so writers
that commit in another order than they reserved in give their ids up and
reserve again above the mark (``DataWriter._reserve_rowids_above``): that
path is taken here many times a run.

The readers run once with a DuckDB database each and once on one database
for both, where each new version of the deletion vector is built from the
table of the version before while the other reader reads through that one.

One short run by default.  More, and longer:

    SUPERTABLE_WRITERS_AT_ONCE_SEEDS=10 SUPERTABLE_WRITERS_AT_ONCE_STEPS=20 pytest <this file>
"""
from __future__ import annotations

import io
import os
import random
import threading
import uuid

import dataclasses

import polars as pl
import pytest

import json

import supertable.processing as processing
from supertable import redis_keys as RK
from supertable.config.settings import settings as real_settings
from supertable.redis_catalog import RedisCatalog
from supertable.engine import duckdb as engine_duckdb
from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.simple_table import SimpleTable
from supertable.super_table import SuperTable

ORG = "kladna-soft"
ROLE = "superadmin"
T = "facts"
STEPS = int(os.environ.get("SUPERTABLE_WRITERS_AT_ONCE_STEPS", "8"))     # what each writer does


@pytest.mark.parametrize("readers_on", ["a database each", "one database"])
@pytest.mark.parametrize("seed", range(int(os.environ.get("SUPERTABLE_WRITERS_AT_ONCE_SEEDS", "1"))))
def test_writers_at_once_never_leave_two_rows_for_a_key(seed, readers_on, monkeypatch):
    monkeypatch.setattr(engine_duckdb, "settings", dataclasses.replace(
        real_settings, SUPERTABLE_DUCKDB_POOL_MAX=1 if readers_on == "one database" else 0))
    engine_duckdb.reset_shared_duckdb_state()
    sup = f"cc_{uuid.uuid4().hex[:10]}"
    SuperTable(sup, ORG)
    rng0 = random.Random(seed)

    # Every commit of the table, by the version it gave the catalog entry:
    # the snapshot it published.  Version 0 is the empty table a first write
    # creates.
    committed = {0: {"resources": [], "tombstone": None}}
    real_commit = RedisCatalog.commit_leaf_and_bump_root

    def recording_commit(catalog, org, lake, simple, payload, path, **options):
        versions = real_commit(catalog, org, lake, simple, payload, path, **options)
        if lake == sup and simple == T:
            committed[versions[0]] = json.loads(json.dumps(payload))
        return versions

    monkeypatch.setattr(RedisCatalog, "commit_leaf_and_bump_root", recording_commit)
    leaf_key = RK.meta_leaf(ORG, sup, T)
    client = RedisCatalog().r

    def entry_version() -> int:
        return int(json.loads(client.get(leaf_key))["version"])
    DataWriter(super_name=sup, organization=ORG).configure_table(
        role_name=ROLE, simple_name=T, max_memory_chunk_size=rng0.choice([1024, 65536]),
        max_overlapping_files=rng0.choice([3, 5, 100]), max_tombstone_rows=rng0.choice([2, 8, 1_000_000]))
    DataWriter(super_name=sup, organization=ORG).write(
        role_name=ROLE, simple_name=T, data=pl.DataFrame({"k": list(range(12)), "val": [f"seed{i}" for i in range(12)]}),
        overwrite_columns=["k"])
    errors, stop = [], threading.Event()
    written = {}                     # val -> key, for every row ever written
    lock = threading.Lock()

    def writer(n):
        rng = random.Random(seed * 100 + n)
        w = DataWriter(super_name=sup, organization=ORG)
        try:
            for step in range(STEPS):
                k = rng.randrange(12)
                roll = rng.random()
                if roll < 0.65:
                    val = f"w{n}s{step}"
                    with lock:
                        written[val] = k
                    w.write(role_name=ROLE, simple_name=T, data=pl.DataFrame({"k": [k], "val": [val]}),
                            overwrite_columns=["k"])
                elif roll < 0.9:
                    w.write(role_name=ROLE, simple_name=T, data=pl.DataFrame({"k": [k]}),
                            overwrite_columns=["k"], delete_only=True)
                else:
                    w.compact(role_name=ROLE, simple_name=T)
        except BaseException as e:       # noqa: BLE001
            errors.append(f"writer {n}: {e!r}")

    reads = []                       # (version before, version after, the rows read)

    def reader():
        try:
            while not stop.is_set():
                before = entry_version()
                frame, status, message = DataReader(
                    super_name=sup, organization=ORG, query=f"SELECT k, val FROM {T}",
                ).execute(role_name=ROLE, engine=engine.DUCKDB)
                after = entry_version()
                assert str(status).endswith("OK"), message
                keys = frame["k"].to_list()
                with lock:
                    reads.append((before, after, sorted(zip(keys, frame["val"].to_list()))))
                twice = sorted({k for k in keys if keys.count(k) > 1})
                if twice:
                    errors.append(f"a read saw keys twice: {twice} in {sorted(zip(keys, frame['val'].to_list()))}")
                    return
        except BaseException as e:       # noqa: BLE001
            errors.append(f"reader: {e!r}")

    threads = [threading.Thread(target=writer, args=(n,)) for n in range(5)]
    readers = [threading.Thread(target=reader) for _ in range(2)]
    for t in readers + threads:
        t.start()
    for t in threads:
        t.join(300)
    stop.set()
    for t in readers:
        t.join(60)
    assert errors == [], errors[:3]

    st = SimpleTable(SuperTable(sup, ORG), T)

    # Every read is the table of one commit it ran beside.
    of_commit = {}

    def rows_of(version):
        if version not in of_commit:
            snapshot = committed[version]
            gone = set()
            for part in processing.tombstone_parts(snapshot.get("tombstone")):
                gone |= set(pl.from_arrow(st.storage.read_parquet(part))["__rowid__"].to_list())
            rows = []
            for resource in snapshot.get("resources") or []:
                held = pl.from_arrow(st.storage.read_parquet(resource["file"]))
                rows.extend((k, v) for rid, k, v in zip(
                    held["__rowid__"].to_list(), held["k"].to_list(), held["val"].to_list())
                    if rid not in gone)
            of_commit[version] = sorted(rows)
        return of_commit[version]

    assert sorted(committed) == list(range(len(committed))), "every commit was seen"
    assert len(reads) >= 4, "the readers read"
    assert any(rows for _b, _a, rows in reads), "and not nothing every time"
    for before, after, rows in reads:
        assert any(rows == rows_of(version) for version in range(before, after + 1)), (
            f"a read between versions {before} and {after} returned {rows}, "
            f"which no commit of that time left: {[rows_of(v) for v in range(before, after + 1)]}")

    snap, _ = st.get_simple_table_snapshot()
    ids, rows = [], []
    physical = {}
    for r in snap.get("resources") or []:
        f = pl.from_arrow(st.storage.read_parquet(r["file"]))
        physical[r["file"]] = set(f["__rowid__"].to_list())
        assert int(r["rows"]) == f.height
        ids.extend(f["__rowid__"].to_list())
        rows.extend(zip(f["__rowid__"].to_list(), f["k"].to_list(), f["val"].to_list()))
    assert len(ids) == len(set(ids)), "a row id twice in the live files"
    assert max(ids, default=0) <= int(snap["rowid_high_watermark"]), "a row id above the high-water mark"
    dead = {}
    for part in processing.tombstone_parts(snap.get("tombstone")):
        f = pl.from_arrow(st.storage.read_parquet(part))
        for file, rid in zip(f["__file__"].to_list(), f["__rowid__"].to_list()):
            dead[rid] = file
    assert int(snap.get("tombstone_rows") or 0) == len(dead)
    for rid, file in dead.items():
        assert file in physical and rid in physical[file], f"the vector's pair ({file}, {rid}) is not in the files"
    live = [(k, v) for rid, k, v in rows if rid not in dead]
    keys = [k for k, _ in live]
    assert len(keys) == len(set(keys)), f"two live rows for a key at the end: {sorted(live)}"
    frame, status, message = DataReader(super_name=sup, organization=ORG, query=f"SELECT k, val FROM {T}").execute(
        role_name=ROLE, engine=engine.DUCKDB)
    assert sorted(zip(frame["k"].to_list(), frame["val"].to_list())) == sorted(live)

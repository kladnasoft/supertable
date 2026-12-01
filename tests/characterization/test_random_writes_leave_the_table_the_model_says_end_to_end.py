"""
Random writes against a model of the table, checked after every one.

A table is written by the real writer: appends, upserts, upserts that only
win when newer, deletes by key, a delete of everything, explicit compactions,
"restarts" that drop what the process remembers, and any of these while the
storage cannot read, or does not find, files the table's snapshot names.  The
thresholds are low enough that vector parts are checkpointed, dead files
reclaimed, the vector drained and small files merged every few writes.  A
plain list of rows is taken through the same operations.  After EVERY
operation:

* the table is read back (``SELECT *``, ``COUNT(*)``, a filtered read, and
  now and then the same without pruning and on an engine that has seen
  nothing) and has to be the model's rows, as a multiset;
* what the write reported (inserted, deleted) has to be what the model did;
* the snapshot has to be consistent with the files: every pair of the
  deletion vector names a live file and a row that is physically in it, row
  ids are unique over the live files, each resource's row count is its
  file's, ``tombstone_rows`` is the vector's, and physical rows minus vector
  rows is the number of live rows;
* a write the storage did not let through has raised, has committed nothing,
  and has left the table the model's.

The last three tests are the check of the check: a reader that leaves the
vector out, a drain that takes nothing out, and a read that takes a storage
fault for an empty file each have to be noticed within a few tables.

A few tables run by default.  More, and longer:

    SUPERTABLE_MODEL_TEST_SEEDS=0-199 SUPERTABLE_MODEL_TEST_STEPS=60 pytest <this file>
"""
from __future__ import annotations

import dataclasses
import math
import os
import random
import uuid

import polars as pl
import pytest

import supertable.processing as processing
from supertable.config.settings import settings as real_settings
from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter
from supertable.engine import duckdb as engine_duckdb
from supertable.engine import engine_common
from supertable.simple_table import SimpleTable
from supertable.super_table import SuperTable

ORG = "kladna-soft"
ROLE = "superadmin"
T = "facts"
COLUMNS = ["k", "g", "rev", "val", "amt"]
SCHEMA = {"k": pl.Int64, "g": pl.Utf8, "rev": pl.Int64, "val": pl.Utf8, "amt": pl.Float64}


def _seeds():
    out = []
    for part in os.environ.get("SUPERTABLE_MODEL_TEST_SEEDS", "0-5").split(","):
        if "-" in part:
            first, last = part.split("-")
            out.extend(range(int(first), int(last) + 1))
        else:
            out.append(int(part))
    return out


STEPS = int(os.environ.get("SUPERTABLE_MODEL_TEST_STEPS", "30"))


def _key(row, cols):
    return tuple(row[c] for c in cols)


def _norm(value):
    if value is None:
        return None
    if isinstance(value, float):
        return None if math.isnan(value) else float(value)
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        return float(value)
    return value


def _rows_of(frame: pl.DataFrame):
    return [{c: _norm(v) for c, v in row.items()} for row in frame.to_dicts()]


def full(path):
    return path if os.path.isabs(path) else os.path.join(os.getcwd(), path)


class Refused(RuntimeError):
    """What the storage raises for a file it does not let be read."""


class storage_that_fails:
    """For the length of a ``with``, *paths* cannot be read, or are not found."""

    def __init__(self, paths, not_found):
        self.paths, self.not_found, self.hit = set(paths), not_found, 0

    def __enter__(self):
        self.storage = storage = processing._get_storage()
        self.had = {name: name in storage.__dict__ for name in ("read_parquet", "exists")}
        real_read, real_exists = storage.read_parquet, storage.exists

        def read_parquet(path, columns=None):
            if path in self.paths:
                self.hit += 1
                raise Refused(f"503 slow down: {path}")
            return real_read(path, columns=columns) if columns else real_read(path)

        def exists(path):
            if self.not_found and path in self.paths:
                self.hit += 1
                return False
            return real_exists(path)

        self.real = {"read_parquet": real_read, "exists": real_exists}
        storage.read_parquet, storage.exists = read_parquet, exists
        return self

    def __exit__(self, *exc):
        for name, had in self.had.items():
            if had:
                setattr(self.storage, name, self.real[name])
            else:
                delattr(self.storage, name)
        return False


class Table:
    """One random table, its model, and the checks."""

    def __init__(self, seed, monkeypatch):
        self.seed = seed
        self.rng = r = random.Random(seed)
        self.keys = r.choice([["k"], ["k"], ["k", "g"]])
        self.null_keys = r.random() < 0.35
        self.key_span = r.choice([4, 8, 16, 40])
        self.max_files = r.choice([2, 3, 4, 6, 100])
        self.max_tomb = r.choice([1, 2, 5, 20, 1_000_000])
        self.max_chunk = r.choice([1024, 64 * 1024, 16 * 1024 * 1024])
        self.max_parts = r.choice([1, 2, 3, 100])
        self.dv_cache = r.choice([0, 8])
        self.view_cache = r.choice([0, 64])
        self.pool_max = r.choice([0, 1])
        self.write_probe = r.random() < 0.3
        self.read_ahead = r.choice([0, 1, 4])
        changed = dataclasses.replace(
            real_settings,
            SUPERTABLE_TOMBSTONE_MAX_PARTS=self.max_parts,
            SUPERTABLE_DUCKDB_TOMBSTONE_CACHE_MAX_PER_TABLE=self.dv_cache,
            SUPERTABLE_DUCKDB_VIEW_CACHE_MAX=self.view_cache,
            SUPERTABLE_DUCKDB_POOL_MAX=self.pool_max,
            SUPERTABLE_DUCKDB_WRITE_PROBE=self.write_probe,
            SUPERTABLE_WRITE_READ_AHEAD_THREADS=self.read_ahead,
        )
        monkeypatch.setattr(processing, "settings", changed)
        monkeypatch.setattr(engine_duckdb, "settings", changed)
        engine_duckdb.reset_shared_duckdb_state()
        self.sup = f"model_{uuid.uuid4().hex[:10]}"
        SuperTable(self.sup, ORG)
        self.writer = DataWriter(super_name=self.sup, organization=ORG)
        self.writer.configure_table(
            role_name=ROLE, simple_name=T, max_memory_chunk_size=self.max_chunk,
            max_overlapping_files=self.max_files, max_tombstone_rows=self.max_tomb)
        self.model = []
        self.counter = 0
        self.log = []
        self.refused = self.let_through = 0
        self.profile = (f"keys={self.keys} null_keys={self.null_keys} span={self.key_span} "
                        f"max_files={self.max_files} max_tomb={self.max_tomb} max_chunk={self.max_chunk} "
                        f"max_parts={self.max_parts} dv_cache={self.dv_cache} view_cache={self.view_cache} "
                        f"pool_max={self.pool_max} write_probe={self.write_probe} read_ahead={self.read_ahead}")

    # ------------------------------------------------------------ data
    def _k(self):
        if self.null_keys and self.rng.random() < 0.12:
            return None
        return self.rng.randrange(self.key_span)

    def _g(self):
        if self.null_keys and self.rng.random() < 0.15:
            return None
        return self.rng.choice(["a", "b", "c"])

    def _row(self):
        self.counter += 1
        return {
            "k": self._k(), "g": self._g(),
            "rev": None if self.rng.random() < 0.1 else self.rng.randrange(10),
            "val": f"v{self.counter}", "amt": float(self.rng.randrange(1000)) / 4.0,
        }

    def _frame(self, rows, columns=COLUMNS):
        return pl.DataFrame({c: [r[c] for r in rows] for c in columns},
                            schema={c: SCHEMA[c] for c in columns})

    def _existing_key_row(self):
        row = self._row()
        if self.model and self.rng.random() < 0.75:
            base = self.rng.choice(self.model)
            for c in self.keys:
                row[c] = base[c]
        return row

    # ------------------------------------------------------------ operations
    # Each returns (what it did, the writer's result or None, the (inserted, deleted) the model
    # expects or None).  The model is changed only once the writer has returned.
    def op_append(self):
        rows = [self._row() for _ in range(self.rng.randint(1, 6))]
        res = self.writer.write(role_name=ROLE, simple_name=T, data=self._frame(rows), overwrite_columns=[])
        self.model.extend(rows)
        return ("append", [r["val"] for r in rows]), res, (len(rows), 0)

    def op_upsert(self, cols=None):
        cols = cols or self.keys
        rows = [self._existing_key_row() for _ in range(self.rng.randint(1, 5))]
        res = self.writer.write(role_name=ROLE, simple_name=T, data=self._frame(rows), overwrite_columns=list(cols))
        hit = {_key(r, cols) for r in rows}
        before = len(self.model)
        self.model = [r for r in self.model if _key(r, cols) not in hit]
        deleted = before - len(self.model)
        self.model.extend(rows)
        return ("upsert", cols, [(_key(r, cols), r["val"]) for r in rows]), res, (len(rows), deleted)

    def op_upsert_other_key(self):
        return self.op_upsert(cols=["g"])

    def op_newer(self):
        cols = self.keys
        rows = [self._existing_key_row() for _ in range(self.rng.randint(1, 5))]
        res = self.writer.write(role_name=ROLE, simple_name=T, data=self._frame(rows),
                                overwrite_columns=list(cols), newer_than="rev")
        survivors = []
        for row in rows:
            seen = [m["rev"] for m in self.model if _key(m, cols) == _key(row, cols) and m["rev"] is not None]
            top = max(seen) if seen else None
            if top is None or (row["rev"] is not None and row["rev"] > top):
                survivors.append(row)
        hit = {_key(r, cols) for r in survivors}
        before = len(self.model)
        self.model = [r for r in self.model if _key(r, cols) not in hit]
        deleted = before - len(self.model)
        self.model.extend(survivors)
        return (("newer", [(_key(r, cols), r["rev"], r["val"]) for r in rows],
                 "survive", [r["val"] for r in survivors]), res, (len(survivors), deleted))

    def op_delete(self):
        cols = self.keys
        rows = [self._existing_key_row() for _ in range(self.rng.randint(1, 4))]
        frame = self._frame(rows, columns=cols if self.rng.random() < 0.5 else COLUMNS)
        res = self.writer.write(role_name=ROLE, simple_name=T, data=frame,
                                overwrite_columns=list(cols), delete_only=True)
        hit = {_key(r, cols) for r in rows}
        before = len(self.model)
        self.model = [r for r in self.model if _key(r, cols) not in hit]
        return ("delete", sorted(hit, key=repr)), res, (0, before - len(self.model))

    def op_delete_all(self):
        frame = self._frame([self._row()])
        res = self.writer.write(role_name=ROLE, simple_name=T, data=frame, overwrite_columns=[], delete_only=True)
        deleted = len(self.model)
        self.model = []
        return ("delete_all",), res, (0, deleted)

    def op_compact(self):
        small_only = self.rng.random() < 0.7
        self.writer.compact(role_name=ROLE, simple_name=T, small_only=small_only)
        return ("compact", small_only), None, None

    def op_restart(self):
        processing._STATS_CACHE.clear()
        processing._TOMBSTONE_CACHE.clear()
        processing._FILE_KEY_VALUES.clear()
        processing.forget_stats_derived()
        engine_duckdb.reset_shared_duckdb_state()
        self.writer = DataWriter(super_name=self.sup, organization=ORG)
        return ("restart",), None, None

    def op_while_the_storage_fails(self):
        """One of the operations while files of the snapshot cannot be read or are not found.
        It goes through (it needed none of them, or may pass one over) or it raises what the
        storage raised and commits nothing.  Either way the checks that follow hold."""
        op = self.rng.choice([self.op_upsert, self.op_upsert, self.op_newer, self.op_delete, self.op_delete,
                              self.op_delete_all, self.op_compact, self.op_append])
        _, snapshot, path_before = self._snapshot()
        data = [r["file"] for r in snapshot.get("resources") or []]
        vector = processing.tombstone_parts(snapshot.get("tombstone"))
        which = self.rng.choice(["one data file", "every data file", "the vector", "everything"])
        paths = {"one data file": [self.rng.choice(data)] if data else [], "every data file": data,
                 "the vector": vector, "everything": data + vector}[which]
        not_found = self.rng.random() < 0.4
        if self.rng.random() < 0.5:
            self.op_restart()                                # nothing the process remembers stands in for a read
        with storage_that_fails(paths, not_found) as fault:
            try:
                detail, result, expected = op()
            except (Refused, processing.SnapshotFileMissing) as error:
                assert fault.hit, f"{op.__name__} raised {error!r} and the storage had refused nothing"
                assert self._snapshot()[2] == path_before, f"{op.__name__} raised and had committed"
                self.refused += 1
                return ("refused", op.__name__, which, "not found" if not_found else "unreadable"), None, None
        self.let_through += 1
        return ("let through", fault.hit, which, detail), result, expected

    # ------------------------------------------------------------ checks
    def read(self, sql, fullscan=False):
        frame, status, message = DataReader(super_name=self.sup, organization=ORG, query=sql).execute(
            role_name=ROLE, engine=engine.DUCKDB, fullscan=fullscan)
        assert str(status).endswith("OK"), f"read failed: {message} :: {sql}"
        return frame if isinstance(frame, pl.DataFrame) else pl.from_pandas(frame)

    def expect_rows(self, got_frame, expected, what):
        # The columns come back as the types they were written as.  The
        # values are compared as numbers below, where 1 and 1.0 are the same:
        # a key read as a fraction was not noticed.
        for column in COLUMNS:
            if column in got_frame.columns:
                assert got_frame.schema[column] == SCHEMA[column], (
                    f"{what}: column {column} reads as {got_frame.schema[column]}, "
                    f"was written as {SCHEMA[column]}")
        got = _rows_of(got_frame)
        want = [{c: _norm(r[c]) for c in COLUMNS} for r in expected]
        got_vals, want_vals = sorted(r["val"] for r in got), sorted(r["val"] for r in want)
        if got_vals != want_vals:
            extra = sorted(set(got_vals) - set(want_vals))
            missing = sorted(set(want_vals) - set(got_vals))
            twice = sorted({v for v in got_vals if got_vals.count(v) > 1})
            raise AssertionError(f"{what}: rows that should be gone {extra}; rows that are missing {missing}; "
                                 f"rows read twice {twice}")
        by_val = lambda r: r["val"]                                       # noqa: E731
        for g, w in zip(sorted(got, key=by_val), sorted(want, key=by_val)):
            assert {c: g.get(c) for c in COLUMNS} == w, f"{what}: row {w['val']} reads {g}, should be {w}"

    def check_reads(self):
        self.expect_rows(self.read(f"SELECT * FROM {T}"), self.model, "SELECT *")
        n = self.read(f"SELECT COUNT(*) AS n FROM {T}")
        assert int(n["n"][0]) == len(self.model), f"COUNT(*) {int(n['n'][0])} != {len(self.model)}"
        roll = self.rng.random()
        if roll < 0.35:
            cut = self.rng.randrange(self.key_span)
            want = [r for r in self.model if r["k"] is not None and r["k"] >= cut]
            self.expect_rows(self.read(f"SELECT * FROM {T} WHERE k >= {cut}"), want, f"WHERE k >= {cut}")
            self.expect_rows(self.read(f"SELECT * FROM {T} WHERE k >= {cut}", fullscan=True), want,
                             f"WHERE k >= {cut} (fullscan)")
        if roll > 0.8:
            self.expect_rows(self.read(f"SELECT * FROM {T}", fullscan=True), self.model, "SELECT * (fullscan)")
        if 0.6 < roll < 0.7:
            engine_duckdb.reset_shared_duckdb_state()
            self.expect_rows(self.read(f"SELECT * FROM {T}"), self.model, "SELECT * (cold engine)")

    def _snapshot(self):
        table = SimpleTable(SuperTable(self.sup, ORG), T)
        snapshot, path = table.get_simple_table_snapshot()
        return table, snapshot, path

    def check_files(self):
        _, snapshot, _ = self._snapshot()
        resources = snapshot.get("resources") or []
        live_files = [r["file"] for r in resources]
        assert len(live_files) == len(set(live_files)), "a file is listed twice"
        physical = {}
        for r in resources:
            frame = pl.read_parquet(full(r["file"]))
            physical[r["file"]] = set(frame.get_column("__rowid__").to_list())
            assert int(r.get("rows") or 0) == frame.height, (
                f"resource says {r.get('rows')} rows, file {r['file']} has {frame.height}")
            assert frame.get_column("__rowid__").null_count() == 0
            assert len(physical[r["file"]]) == frame.height, f"a row id is in {r['file']} twice"
        all_ids = [i for ids in physical.values() for i in ids]
        assert len(all_ids) == len(set(all_ids)), "a row id is in two live files"
        pairs = []
        for part in processing.tombstone_parts(snapshot.get("tombstone")):
            frame = pl.read_parquet(full(part))
            pairs.extend(zip(frame.get_column("__file__").to_list(), frame.get_column("__rowid__").to_list()))
        dead_ids = {rid for _, rid in pairs}
        assert int(snapshot.get("tombstone_rows") or 0) == len(dead_ids), (
            f"tombstone_rows {snapshot.get('tombstone_rows')} but the vector holds {len(dead_ids)} row ids")
        named = {}
        for file, rid in pairs:
            named.setdefault(rid, set()).add(file)
        for rid, files in named.items():
            assert len(files) == 1, f"row id {rid} is in the vector under {len(files)} files"
            (file,) = files
            assert file in physical, f"the vector names {file}, which is not a live file (row id {rid})"
            assert rid in physical[file], f"the vector says row id {rid} is in {file}; it is not"
        live = sum(1 for i in all_ids if i not in dead_ids)
        assert live == len(self.model), (
            f"{len(all_ids)} physical rows - {len(dead_ids)} in the vector = {live}, "
            f"the table should hold {len(self.model)}")
        mark = snapshot.get("rowid_high_watermark")
        if all_ids:
            assert mark is not None, "the table has row ids and records no high-water mark"
            assert max(all_ids) <= int(mark), (
                f"row id {max(all_ids)} is above the table's high-water mark {mark}")

    # ------------------------------------------------------------ run
    def run(self, steps, faults=True):
        ops = [(self.op_append, 20), (self.op_upsert, 26), (self.op_newer, 14), (self.op_delete, 20),
               (self.op_delete_all, 2), (self.op_compact, 6), (self.op_restart, 6)]
        if faults:
            ops.append((self.op_while_the_storage_fails, 14))
        if "g" not in self.keys:
            ops.append((self.op_upsert_other_key, 4))
        funcs, weights = zip(*ops)
        for step in range(steps):
            op = self.rng.choices(funcs, weights)[0]
            if step == 0 or (not self.model and op is self.op_delete_all):
                op = self.op_append
            try:
                detail, result, expected = op()
            except AssertionError as error:
                raise AssertionError(self.failed(step, op.__name__, str(error))) from error
            except Exception as error:
                raise AssertionError(self.failed(step, op.__name__, f"raised {error!r}")) from error
            self.log.append((step, detail))
            try:
                if expected is not None:
                    assert (result[2], result[3]) == expected, (
                        f"the write reported inserted={result[2]} deleted={result[3]}, "
                        f"the model did inserted={expected[0]} deleted={expected[1]}")
                self.check_reads()
                self.check_files()
            except AssertionError as error:
                raise AssertionError(self.failed(step, op.__name__, str(error))) from error
        return self

    def failed(self, step, name, what):
        tail = "\n".join(f"    {s}: {d}" for s, d in self.log[-12:])
        return (f"seed {self.seed}, step {step} ({name}): {what}\n  profile: {self.profile}\n"
                f"  model holds {len(self.model)} rows\n  last operations:\n{tail}")


@pytest.mark.parametrize("seed", _seeds())
def test_random_writes_leave_the_table_the_model_says(seed, monkeypatch):
    Table(seed, monkeypatch).run(STEPS)


def test_the_storage_does_refuse_writes_and_does_let_some_through(monkeypatch):
    """What the test above runs through: both outcomes of a write under a storage that fails."""
    refused = let_through = 0
    for seed in range(100, 102):
        table = Table(seed, monkeypatch).run(40)
        refused, let_through = refused + table.refused, let_through + table.let_through
    assert refused >= 2 and let_through >= 2, (refused, let_through)


# --------------------------------------------------------------------------
# The check of the check
# --------------------------------------------------------------------------

def _noticed(monkeypatch, break_it, seeds=range(200, 212), steps=40, faults=False):
    """The first seed at which the model test fails with *break_it* applied, and what it said."""
    for seed in seeds:
        with monkeypatch.context() as patched:
            break_it(patched)
            try:
                Table(seed, patched).run(steps, faults=faults)
            except AssertionError as error:
                return seed, str(error)
    return None, None


def test_a_reader_that_leaves_the_vector_out_is_noticed(monkeypatch):
    real = engine_common.tombstone_select

    def break_it(patched):
        patched.setattr(engine_duckdb, "tombstone_select",
                        lambda source, source_name, dv_table=None, parts=None, expose_rowid=False:
                        real(source, source_name, expose_rowid=expose_rowid))
    seed, said = _noticed(monkeypatch, break_it)
    assert seed is not None and "rows that should be gone" in said


def test_a_drain_that_takes_nothing_out_is_noticed(monkeypatch):
    def break_it(patched):
        patched.setattr("supertable.data_writer.compact_tombstones", lambda **kwargs: (0, [], set()))
    seed, said = _noticed(monkeypatch, break_it)
    assert seed is not None and "rows that should be gone" in said


def test_a_storage_fault_taken_for_an_empty_file_is_noticed(monkeypatch):
    """``_read_parquet_safe`` as it was: a file that cannot be read, or is not found, is ``None``
    to the caller unless the caller asked otherwise, and no caller asked for a missing file."""
    real = processing._read_parquet_safe

    def as_it_was(path, profiler=None, file_size=0, columns=None, required=False, must_exist=False):
        try:
            return real(path, profiler=profiler, file_size=file_size, columns=columns, required=required)
        except Exception:
            if required:
                raise
            return None

    def break_it(patched):
        patched.setattr(processing, "_read_parquet_safe", as_it_was)
    seed, said = _noticed(monkeypatch, break_it, faults=True)
    assert seed is not None, "no table noticed a storage fault that was taken for an empty file"

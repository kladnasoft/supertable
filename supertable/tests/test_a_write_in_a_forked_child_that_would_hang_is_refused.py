# route: supertable.tests.test_a_write_in_a_forked_child_that_would_hang_is_refused
"""Polars' threads do not come along with a fork.  A child of a process that had
used Polars took the lock of the table it was to write, waited for ever in the
first call that needs those threads, and went on renewing the lock: every other
writer of the table was kept out until the child was killed.

Such a write is refused before it asks for the lock.  A child of a process that
had only imported the library starts a pool of its own, and writes, and what is
asked of the pool to tell the two apart is not asked in a process no fork made:
it would start the pool there.

A read in such a child waited just as long, wherever it needed those threads:
it is refused there, and only there.
"""

from __future__ import annotations

import os
import subprocess
import sys
import threading
from types import SimpleNamespace
from unittest.mock import MagicMock

import polars as pl
import pyarrow as pa
import pytest

from supertable import data_writer, processing
from supertable.data_writer import DataWriter
from supertable.engine.arrow_result import batches_to_polars
from supertable.engine.data_estimator import DataEstimator
from supertable.mirroring import mirror_formats
from supertable.utils import polars_after_fork

if not hasattr(os, "fork"):
    pytest.skip("no fork here", allow_module_level=True)

_SCRIPT = """
import os, signal, sys, time
import polars as pl, pyarrow as pa
from supertable.utils import polars_after_fork
from supertable.utils.polars_after_fork import refuse_a_pool_without_threads as check
polars_after_fork._ROUND_SEC = 0.05

def use():
    pl.DataFrame({"a": [1, 2]}).with_columns(pl.int_range(0, 2).alias("b"), (pl.col("a") + 1).alias("c"))

def ask(who):
    t0 = time.monotonic()
    try:
        check("A write to table 't'")
        use()
        print(who, "works", flush=True)
    except RuntimeError as e:
        assert "A write to table 't'" in str(e) and "spawn" in str(e), e
        print(who, "refused", flush=True)
    return time.monotonic() - t0

how = sys.argv[1]
if how == "used by the application":
    use()
elif how == "used by the library":
    ask("parent")
elif how == "only asked":
    check("A write that is then turned down")
elif how == "only read through Arrow":
    pl.from_arrow(pa.table({"a": [1, 2]}))
if os.fork() == 0:
    signal.alarm(60)                       # a child that hangs is a failure, not a stuck run
    ask("child")
    assert ask("child") < 1                # judged once
    os._exit(0)
pid, status = os.wait()
assert status == 0, status
ask("parent")                              # which is none the worse
"""


@pytest.mark.parametrize("threads", ["1", "4"])        # 1: what a container with one processor gets
@pytest.mark.parametrize("parent, child", [
    ("only imported", "works"),
    ("only asked", "works"),
    ("used by the application", "refused"),
    ("used by the library", "refused"),
])
def test_only_the_child_of_a_process_that_used_polars_is_refused(tmp_path, parent, child, threads):
    run = subprocess.run([sys.executable, "-c", _SCRIPT, parent], capture_output=True, text=True, timeout=120,
                         env=dict(os.environ, SUPERTABLE_HOME=str(tmp_path), POLARS_MAX_THREADS=threads))
    assert run.returncode == 0, run.stderr
    said = [line for line in run.stdout.splitlines() if line.startswith(("child ", "parent "))]
    before = ["parent works"] if parent == "used by the library" else []
    assert said == before + [f"child {child}"] * 2 + ["parent works"]


_IMPORTS_AFTER_THE_FORK = """
import os, signal, sys
import polars as pl
if sys.argv[1] == "used":
    pl.DataFrame({"a": [1, 2]}).with_columns(pl.int_range(0, 2).alias("b"))
if os.fork() == 0:
    signal.alarm(60)
    from supertable.utils import polars_after_fork
    polars_after_fork._ROUND_SEC = 0.05
    try:
        polars_after_fork.refuse_a_pool_without_threads("A write")
        print("works", flush=True)
    except RuntimeError:
        print("refused", flush=True)
    os._exit(0)
os.wait()
"""


@pytest.mark.parametrize("parent, child", [("used", "refused"), ("not used", "works")])
def test_a_child_that_imports_the_library_after_the_fork(tmp_path, parent, child):
    run = subprocess.run([sys.executable, "-c", _IMPORTS_AFTER_THE_FORK, parent], capture_output=True, text=True,
                         timeout=120, env=dict(os.environ, SUPERTABLE_HOME=str(tmp_path)))
    assert run.returncode == 0, run.stderr
    assert run.stdout.split() == [child]


def _in_a_child_of_this_process(monkeypatch, work):
    """The exit code of a forked child, 0 when *work* returned true."""
    pl.DataFrame({"a": [1, 2]}).with_columns(pl.int_range(0, 2).alias("b"))      # this process has used Polars
    monkeypatch.setattr(polars_after_fork, "_ROUND_SEC", 0.02)
    pid = os.fork()
    if pid == 0:
        import signal
        signal.alarm(60)
        try:
            code = 0 if work() else 1
        except BaseException:
            code = 2
        os._exit(code)
    _, status = os.waitpid(pid, 0)
    return os.waitstatus_to_exitcode(status)


def _writer(monkeypatch):
    monkeypatch.setattr(data_writer, "check_write_access", lambda **_: None)
    writer = DataWriter.__new__(DataWriter)
    writer.super_table = SimpleNamespace(super_name="lab", organization="org", storage=MagicMock())
    writer.catalog = MagicMock()
    return writer


@pytest.mark.parametrize("call", [
    lambda w: w.write("admin", "t", pl.DataFrame({"a": [1]}), []),
    lambda w: w.write("admin", "t", pl.DataFrame({"a": [1]}), ["a"], delete_only=True),
    lambda w: w.compact("admin", "t"),
], ids=["write", "delete", "compact"])
def test_the_refusal_comes_before_the_lock(monkeypatch, call):
    writer = _writer(monkeypatch)

    def work():
        with pytest.raises(RuntimeError, match="table 't' cannot run in this process"):
            call(writer)
        return not writer.catalog.acquire_simple_lock.called and not writer.catalog.reserve_rowids.called

    assert _in_a_child_of_this_process(monkeypatch, work) == 0


_STATS = {"file_path": ["f"], "column_name": ["a"], "compressed_bytes": [10], "row_group_id": [0]}


def _frame_of(*columns):
    return lambda: batches_to_polars([pa.record_batch({"c": column}) for column in columns])


@pytest.mark.parametrize("read, refused", [
    (lambda: processing._bounds_index(pl.DataFrame(_STATS), ["a"]), True),
    (lambda: DataEstimator._sum_projected_bytes(pl.DataFrame(_STATS), {"a"}), True),
    (_frame_of(pa.array(["x"])), True),
    (_frame_of(pa.array(["x"]).dictionary_encode()), True),
    (_frame_of(pa.array([1]), pa.array([2])), True),
    (_frame_of(pa.array([1])), False),
    (_frame_of(pa.array([], pa.string())), False),
], ids=["bounds", "sizes", "text", "dictionary", "two batches", "numbers", "no rows"])
def test_a_read_is_refused_where_it_needs_the_threads(monkeypatch, read, refused):
    def work():
        try:
            read()
        except RuntimeError as e:
            return refused and "A read" in str(e) and "cannot run in this process" in str(e)
        return not refused

    assert _in_a_child_of_this_process(monkeypatch, work) == 0


@pytest.mark.parametrize("vector, refused", [(["t/tombstone/1.parquet"], True), ([], False), (None, False)])
def test_a_mirror_refresh_is_refused_where_it_has_deleted_rows_to_take_out(monkeypatch, vector, refused):
    """Only that needs Polars: files without deleted rows are copied as they are."""
    monkeypatch.setattr("supertable.rbac.access_control.check_control_access", lambda **_: None)
    catalog, made = MagicMock(), []
    catalog.acquire_simple_lock.side_effect = lambda *_a, token, **_k: token
    table = SimpleNamespace(super_name="lab", organization="org", catalog=catalog,
                            read_simple_table_snapshot=lambda _path: {"resources": [], "tombstone": vector})
    monkeypatch.setattr(mirror_formats.MirrorFormats, "_catalog", staticmethod(lambda _table: catalog))
    monkeypatch.setattr(mirror_formats.MirrorFormats, "mirror_if_enabled", staticmethod(lambda *_a, **_k: made.append(1)))
    monkeypatch.setattr(mirror_formats.mirror_manifest, "resolve_manifest", lambda *_a: {})

    def work():
        try:
            mirror_formats.MirrorFormats.refresh_parquet_manifest(table, "t", "admin")
            said = ""
        except RuntimeError as e:
            said = str(e)
        return (("mirror of table 't' cannot run in this process" in said) is refused
                and bool(made) is not refused and catalog.release_simple_lock.called)

    assert _in_a_child_of_this_process(monkeypatch, work) == 0


# ---------------------------------------------------------------------------
# A process that is only slow is not refused
# ---------------------------------------------------------------------------

@pytest.fixture
def slow_pool(monkeypatch):
    """The trial's work comes back when the test says so."""
    let_go = threading.Event()
    monkeypatch.setattr(polars_after_fork, "_IMPORTED_AFTER_A_FORK", True)     # or there is no trial
    monkeypatch.setattr(polars_after_fork, "_trial", None)
    monkeypatch.setattr(polars_after_fork, "_without_pool", None)
    monkeypatch.setattr(polars_after_fork, "_ROUND_SEC", 0.01)
    monkeypatch.setattr(polars_after_fork, "_use_the_pool", lambda done: let_go.wait(30) and done.set())
    yield let_go
    let_go.set()


def test_a_busy_pool_is_not_taken_for_one_without_threads(slow_pool):
    pl.DataFrame({"a": [1, 2]}).with_columns(pl.int_range(0, 2).alias("b"))
    assert polars_after_fork._pool_has_threads(os.getpid())
    polars_after_fork.refuse_a_pool_without_threads("A write")


def test_work_that_comes_back_late_ends_the_refusal(slow_pool, monkeypatch):
    monkeypatch.setattr(polars_after_fork, "_pool_has_threads", lambda _pid: False)
    with pytest.raises(RuntimeError, match="cannot run in this process"):
        polars_after_fork.refuse_a_pool_without_threads("A write")
    done = polars_after_fork._trial[1]
    slow_pool.set()
    assert done.wait(10)
    polars_after_fork.refuse_a_pool_without_threads("A write")


def test_without_proc_only_a_forked_process_is_refused(monkeypatch):
    def no_proc(_path):
        raise FileNotFoundError
    monkeypatch.setattr(polars_after_fork.os, "listdir", no_proc)
    assert polars_after_fork._pool_has_threads(polars_after_fork._IMPORTED_BY)
    assert not polars_after_fork._pool_has_threads(polars_after_fork._IMPORTED_BY + 1)

"""
A new version of a table's deletion vector is built from the one before it.

A read anti-joins its table against the deletion vector, kept on the read
connection as a table of row ids for each version of the vector
(``TombstoneCache``).  A delete adds a part to the end of the vector's list
of parts, which makes a new version, and its table was built from nothing:
every part read again and every row id hashed again, at each delete.

The parts are immutable.  A table held for a version whose parts are the
first parts of the new one is the new vector short of the parts added since,
so the new table is that table's rows and the rows of those parts, and only
those parts are read.  This is a faster way to the same set of row ids and
never anything else:

  * only when the caller names the parts (``parts_key``) and the earlier
    list is, part for part and in order, the start of the new one;
  * a list that starts otherwise (a checkpoint, a reclaim, a drain), an
    older version read again, a key that does not line up with the paths:
    the table is built from its parts, as it was;
  * a part that cannot be read raises, and nothing is kept;
  * the earlier table is left as it is, for the readers that still use it.
"""
from __future__ import annotations

import os
import random

import duckdb
import polars as pl
import pytest

os.environ.setdefault("SUPERTABLE_ORGANIZATION", "test_org")
os.environ.setdefault("SUPERTABLE_SUPERUSER_TOKEN", "test_token")

from supertable.engine import engine_common  # noqa: E402
from supertable.engine.engine_common import (  # noqa: E402
    TombstoneCache,
    dv_table_name,
    tombstone_select,
)

ROWID = "__rowid__"


class Con:
    """A DuckDB connection that remembers what it was asked."""

    def __init__(self):
        self.con = duckdb.connect()
        self.asked = []

    def execute(self, sql, *args):
        self.asked.append(sql)
        return self.con.execute(sql, *args)

    def __getattr__(self, name):
        return getattr(self.con, name)

    def creates(self):
        return [sql for sql in self.asked if sql.startswith("CREATE TABLE")]

    def ids(self, table):
        return sorted(r[0] for r in self.con.execute(f'SELECT "{ROWID}" FROM {table}').fetchall())

    def tables(self):
        return sorted(r[0] for r in self.con.execute("SHOW TABLES").fetchall())


@pytest.fixture
def con():
    connection = Con()
    yield connection
    connection.con.close()


class Vector:
    """The parts of one table's deletion vector, written as files."""

    def __init__(self, directory):
        self.directory = directory
        os.makedirs(directory, exist_ok=True)
        self.count = 0

    def part(self, rowids, rowid_type=pl.Int64):
        self.count += 1
        path = os.path.join(self.directory, f"{self.count:04d}_deleted.parquet")
        pl.DataFrame({"__file__": ["data.parquet"] * len(rowids),
                      ROWID: pl.Series(ROWID, rowids, dtype=rowid_type)}).write_parquet(path)
        return path


@pytest.fixture
def vector(tmp_path):
    return Vector(str(tmp_path / "t" / "tombstone"))


def in_parts(parts):
    return sorted(set(pl.concat([pl.read_parquet(p) for p in parts])[ROWID].to_list()))


def acquire(cache, con, parts, named=True, **more):
    """As ``DataReader`` and ``DuckDBEngine`` ask: the key is the text of the list."""
    return cache.acquire(con, str(list(parts)), list(parts),
                         parts_key=tuple(parts) if named else None, **more)


def read_by(sql):
    """The files a statement reads."""
    start = sql.index("read_parquet([") + len("read_parquet([")
    return [piece.strip().strip("'") for piece in sql[start:sql.index("])", start)].split(",")]


# ---------------------------------------------------------------------------
# The same row ids, and only the new parts read
# ---------------------------------------------------------------------------

class TestBuiltFromTheOneBefore:

    def test_a_part_added_is_the_only_part_read(self, con, vector):
        cache = TombstoneCache(8, 300)
        p1, p2, p3 = vector.part([1, 2, 3]), vector.part([10, 11]), vector.part([20])
        first = acquire(cache, con, [p1, p2])
        con.asked.clear()
        second = acquire(cache, con, [p1, p2, p3])
        (create,) = con.creates()
        assert read_by(create) == [p3]                               # not p1, not p2
        assert f"FROM {first} UNION ALL" in create
        assert con.ids(second) == [1, 2, 3, 10, 11, 20] == in_parts([p1, p2, p3])
        assert con.ids(first) == [1, 2, 3, 10, 11]                   # the earlier table is as it was

    def test_several_parts_added_are_read_together(self, con, vector):
        cache = TombstoneCache(8, 300)
        parts = [vector.part([n, n + 100]) for n in range(6)]
        acquire(cache, con, parts[:2])
        con.asked.clear()
        table = acquire(cache, con, parts)
        (create,) = con.creates()
        assert read_by(create) == parts[2:]
        assert con.ids(table) == in_parts(parts)

    def test_a_vector_of_one_file_as_older_snapshots_name_it(self, con, vector):
        """The snapshot holds one path, not a list; the next delete makes it a list of two."""
        cache = TombstoneCache(8, 300)
        p1, p2 = vector.part([1, 2]), vector.part([3])
        first = cache.acquire(con, p1, [p1], parts_key=(p1,))
        con.asked.clear()
        second = acquire(cache, con, [p1, p2])
        (create,) = con.creates()
        assert read_by(create) == [p2] and f"FROM {first} " in create
        assert con.ids(second) == [1, 2, 3]

    def test_of_several_held_the_longest_is_built_upon(self, con, vector):
        cache = TombstoneCache(8, 300)
        parts = [vector.part([n]) for n in range(5)]
        acquire(cache, con, parts[:1])
        longest = acquire(cache, con, parts[:3])
        acquire(cache, con, parts[:2])
        con.asked.clear()
        table = acquire(cache, con, parts)
        (create,) = con.creates()
        assert f"FROM {longest} " in create and read_by(create) == parts[3:]
        assert con.ids(table) == [0, 1, 2, 3, 4]

    def test_version_after_version_each_reads_its_own_part(self, con, vector):
        cache = TombstoneCache(8, 300)
        parts = []
        for n in range(12):
            parts.append(vector.part([n * 10, n * 10 + 1]))
            con.asked.clear()
            table = acquire(cache, con, parts)
            (create,) = con.creates()
            assert read_by(create) == (parts if n == 0 else parts[-1:])
            assert con.ids(table) == in_parts(parts)

    def test_with_room_for_one_version_the_one_before_is_still_built_upon(self, con, vector):
        """The earlier table is dropped once the new one stands, not before."""
        cache = TombstoneCache(1, 300)
        parts = []
        for n in range(6):
            parts.append(vector.part([n]))
            con.asked.clear()
            table = acquire(cache, con, parts)
            assert read_by(con.creates()[0]) == (parts if n == 0 else parts[-1:])
            assert con.ids(table) == list(range(n + 1))
            cache.release(con, str(list(parts)))
            assert con.tables() == [table]                           # one version held

    def test_the_paths_read_may_be_other_than_the_names(self, con, vector, tmp_path):
        """On an object store the paths are URLs, presigned anew for every read; the parts are
        known by their bare keys.  Here the names are keys and the paths are where the files are."""
        cache = TombstoneCache(8, 300)
        p1, p2 = vector.part([1]), vector.part([2])
        keys = ("lake/t/tombstone/a.parquet", "lake/t/tombstone/b.parquet")
        first = cache.acquire(con, str(list(keys[:1])), [p1], parts_key=keys[:1])
        con.asked.clear()
        second = cache.acquire(con, str(list(keys)), [p1, p2], parts_key=keys)
        (create,) = con.creates()
        assert read_by(create) == [p2] and f"FROM {first} " in create
        assert con.ids(second) == [1, 2]

    def test_a_row_id_named_again_by_a_later_part_changes_no_read(self, con, vector):
        """The writer leaves out of a part what the vector already names.  Should a part name a
        row id again, the table has it twice, and the anti-join takes the row out once."""
        cache = TombstoneCache(8, 300)
        p1, p2 = vector.part([1, 2]), vector.part([2, 3])
        acquire(cache, con, [p1])
        table = acquire(cache, con, [p1, p2])
        assert con.ids(table) == [1, 2, 2, 3]
        con.con.execute(f'CREATE TABLE src AS SELECT range AS "{ROWID}", range * 10 AS v FROM range(6)')
        through_the_table = con.con.execute(
            tombstone_select("src", "src", dv_table=table) + " ORDER BY v").fetchall()
        through_the_parts = con.con.execute(
            tombstone_select("src", "src", parts=[p1, p2]) + " ORDER BY v").fetchall()
        assert through_the_table == through_the_parts == [(0,), (40,), (50,)]

    def test_row_ids_of_another_width_in_a_later_part(self, con, vector):
        cache = TombstoneCache(8, 300)
        p1, p2 = vector.part([1, 2]), vector.part([7], rowid_type=pl.Int32)
        acquire(cache, con, [p1])
        assert con.ids(acquire(cache, con, [p1, p2])) == [1, 2, 7]

    @pytest.mark.parametrize("seed", range(8))
    def test_any_history_of_a_vector_gives_the_tables_its_parts_give(self, con, vector, seed):
        """Deletes add parts; a checkpoint replaces the list by one file; an older version is read
        again; versions are let go.  Whatever was held, each table holds its parts' row ids."""
        rng = random.Random(seed)
        cache = TombstoneCache(rng.choice([1, 2, 8]), 300)
        next_id, parts, seen = 0, [], []
        for _ in range(24):
            roll = rng.random()
            if roll < 0.6 or not parts:                              # a delete
                n = rng.randint(1, 5)
                parts = parts + [vector.part(list(range(next_id, next_id + n)))]
                next_id += n
            elif roll < 0.75:                                        # a checkpoint
                parts = [vector.part(in_parts(parts))]
            elif roll < 0.85:                                        # a drain, and deletes after it
                parts = []
                continue
            seen.append(list(parts))
            asked = rng.choice(seen[-4:])                            # the current version or one a reader pinned
            table = acquire(cache, con, asked)
            assert sorted(set(con.ids(table))) == in_parts(asked), (seed, asked)
            assert len(con.ids(table)) == len(in_parts(asked))       # the writer's parts never overlap
            if rng.random() < 0.8:
                cache.release(con, str(asked))


# ---------------------------------------------------------------------------
# Built from its parts, as it was
# ---------------------------------------------------------------------------

class TestBuiltFromItsParts:

    def everything(self, create, parts):
        assert read_by(create) == list(parts) and "UNION ALL" not in create

    def test_the_first_version_met(self, con, vector):
        cache = TombstoneCache(8, 300)
        parts = [vector.part([1]), vector.part([2])]
        table = acquire(cache, con, parts)
        (create,) = con.creates()
        self.everything(create, parts)
        assert create.startswith(f"CREATE TABLE IF NOT EXISTS {table} AS SELECT DISTINCT ")
        assert con.ids(table) == [1, 2]

    def test_a_checkpoint_starts_with_a_new_file(self, con, vector):
        cache = TombstoneCache(8, 300)
        p1, p2 = vector.part([1]), vector.part([2])
        acquire(cache, con, [p1, p2])
        base, p3 = vector.part([1, 2]), vector.part([3])
        con.asked.clear()
        table = acquire(cache, con, [base, p3])
        self.everything(con.creates()[0], [base, p3])
        assert con.ids(table) == [1, 2, 3]

    def test_a_list_that_differs_in_one_part(self, con, vector):
        cache = TombstoneCache(8, 300)
        p1, p2, other, p3 = vector.part([1]), vector.part([2]), vector.part([5]), vector.part([3])
        acquire(cache, con, [p1, p2])
        con.asked.clear()
        table = acquire(cache, con, [p1, other, p3])
        self.everything(con.creates()[0], [p1, other, p3])
        assert con.ids(table) == [1, 3, 5]

    def test_the_same_parts_in_another_order(self, con, vector):
        cache = TombstoneCache(8, 300)
        p1, p2, p3 = vector.part([1]), vector.part([2]), vector.part([3])
        acquire(cache, con, [p1, p2])
        con.asked.clear()
        acquire(cache, con, [p2, p1, p3])
        self.everything(con.creates()[0], [p2, p1, p3])

    def test_an_older_version_read_again_is_not_cut_out_of_a_newer_one(self, con, vector):
        cache = TombstoneCache(8, 300)
        p1, p2, p3 = vector.part([1]), vector.part([2]), vector.part([3])
        acquire(cache, con, [p1, p2, p3])
        con.asked.clear()
        table = acquire(cache, con, [p1, p2])                        # a reader that pinned the snapshot before
        self.everything(con.creates()[0], [p1, p2])
        assert con.ids(table) == [1, 2]

    def test_another_tables_vector(self, con, vector, tmp_path):
        cache = TombstoneCache(8, 300)
        other = Vector(str(tmp_path / "u" / "tombstone"))
        acquire(cache, con, [vector.part([1])])
        mine = [other.part([7]), other.part([8])]
        con.asked.clear()
        assert con.ids(acquire(cache, con, mine)) == [7, 8]
        self.everything(con.creates()[0], mine)

    def test_a_caller_that_does_not_name_the_parts(self, con, vector):
        cache = TombstoneCache(8, 300)
        p1, p2 = vector.part([1]), vector.part([2])
        acquire(cache, con, [p1], named=False)
        con.asked.clear()
        table = acquire(cache, con, [p1, p2], named=False)
        self.everything(con.creates()[0], [p1, p2])
        assert con.ids(table) == [1, 2]

    def test_a_table_held_without_names_is_not_built_upon(self, con, vector):
        cache = TombstoneCache(8, 300)
        p1, p2 = vector.part([1]), vector.part([2])
        acquire(cache, con, [p1], named=False)
        con.asked.clear()
        acquire(cache, con, [p1, p2])
        self.everything(con.creates()[0], [p1, p2])

    @pytest.mark.parametrize("names", [
        lambda p: p[:1],                    # fewer names than paths
        lambda p: p + ["one-more"],         # more
        lambda p: "one string",             # not a list of names
        lambda p: [p[0], None],             # a part without a name
        lambda p: [p[0], ""],
        lambda p: 7,
    ])
    def test_names_that_do_not_line_up_with_the_paths_are_not_used(self, con, vector, names):
        cache = TombstoneCache(8, 300)
        p1, p2 = vector.part([1]), vector.part([2])
        acquire(cache, con, [p1])
        con.asked.clear()
        table = cache.acquire(con, str([p1, p2]), [p1, p2], parts_key=names([p1, p2]))
        self.everything(con.creates()[0], [p1, p2])
        assert con.ids(table) == [1, 2]
        # and what was built so is not built upon either
        p3 = vector.part([3])
        con.asked.clear()
        later = cache.acquire(con, str([p1, p2, p3]), [p1, p2, p3], parts_key=(p1, p2, p3))
        assert f"FROM {dv_table_name(str([p1]))} " in con.creates()[0]       # the one that was named
        assert read_by(con.creates()[0]) == [p2, p3] and con.ids(later) == [1, 2, 3]

    def test_switched_off(self, con, vector):
        cache = TombstoneCache(8, 300, incremental=False)
        parts = []
        for n in range(4):
            parts.append(vector.part([n]))
            con.asked.clear()
            table = acquire(cache, con, parts)
            self.everything(con.creates()[0], parts)
            assert con.ids(table) == list(range(n + 1))

    def test_a_version_that_is_held_reads_nothing(self, con, vector):
        cache = TombstoneCache(8, 300)
        parts = [vector.part([1]), vector.part([2])]
        table = acquire(cache, con, parts)
        con.asked.clear()
        assert acquire(cache, con, parts) == table and con.creates() == []

    def test_a_cache_that_is_off_holds_nothing(self, con, vector):
        cache = TombstoneCache(0, 300)
        assert acquire(cache, con, [vector.part([1])]) is None and con.asked == []


# ---------------------------------------------------------------------------
# What goes wrong
# ---------------------------------------------------------------------------

class TestWhatGoesWrong:

    def test_a_part_added_that_is_not_there_raises_and_nothing_is_kept(self, con, vector):
        cache = TombstoneCache(8, 300)
        p1 = vector.part([1, 2])
        first = acquire(cache, con, [p1])
        missing = os.path.join(vector.directory, "9999_deleted.parquet")
        with pytest.raises(duckdb.Error):
            acquire(cache, con, [p1, missing])
        assert con.tables() == [first]                               # no table without the part
        assert not cache.holds(str([p1, missing]))
        # written since, the same version is built, from the one before
        pl.DataFrame({"__file__": ["d"], ROWID: [9]}).write_parquet(missing)
        con.asked.clear()
        table = acquire(cache, con, [p1, missing])
        assert read_by(con.creates()[0]) == [missing] and con.ids(table) == [1, 2, 9]

    def test_a_part_added_that_is_no_parquet_file_raises(self, con, vector):
        cache = TombstoneCache(8, 300)
        p1 = vector.part([1])
        acquire(cache, con, [p1])
        broken = os.path.join(vector.directory, "broken.parquet")
        with open(broken, "wb") as f:
            f.write(b"PAR1 this is no parquet file PAR1")
        with pytest.raises(duckdb.Error):
            acquire(cache, con, [p1, broken])
        assert not cache.holds(str([p1, broken]))

    def test_an_earlier_table_that_is_gone_is_not_needed(self, con, vector, monkeypatch):
        """Dropped behind the cache's back: the table is built from its parts, the entry that
        named the missing table is forgotten, and it is said."""
        said = []
        monkeypatch.setattr(engine_common.logger, "warning", lambda message, *a, **k: said.append(message))
        cache = TombstoneCache(8, 300)
        p1, p2 = vector.part([1, 2]), vector.part([3])
        first = acquire(cache, con, [p1])
        con.con.execute(f"DROP TABLE {first}")
        con.asked.clear()
        table = acquire(cache, con, [p1, p2])
        creates = con.creates()
        assert len(creates) == 2 and f"FROM {first} " in creates[0]  # tried, then built from the parts
        assert read_by(creates[1]) == [p1, p2] and "UNION ALL" not in creates[1]
        assert con.ids(table) == [1, 2, 3]
        assert not cache.holds(str([p1])) and cache.holds(str([p1, p2]))
        assert len(said) == 1 and first in said[0] and "is gone" in said[0]
        # asked for again, the version that was lost is built anew
        assert con.ids(acquire(cache, con, [p1])) == [1, 2]

    def test_an_earlier_table_that_is_gone_is_not_taken_for_a_refusal_of_the_store(
            self, con, vector, monkeypatch):
        """DuckDB's own error quotes the statement, with table names and paths in which a 403 can
        be read; the parts are not signed and asked for again on its account."""
        signed = []
        monkeypatch.setattr(engine_common, "make_presigned_list",
                            lambda storage, paths: signed.append(list(paths)) or list(paths))
        monkeypatch.setattr(engine_common, "configure_httpfs_and_s3", lambda con, paths: None)
        cache = TombstoneCache(8, 300)
        directory = os.path.join(vector.directory, "403")
        os.makedirs(directory)
        p1, p2 = vector.part([1]), os.path.join(directory, "0002_deleted.parquet")
        pl.DataFrame({"__file__": ["d"], ROWID: [2]}).write_parquet(p2)
        first = acquire(cache, con, [p1], storage=object())
        con.con.execute(f"DROP TABLE {first}")
        assert con.ids(acquire(cache, con, [p1, p2], storage=object())) == [1, 2]
        assert signed == []

    def test_a_part_the_store_refuses_unsigned_is_asked_for_again_signed(self, con, vector, monkeypatch):
        """Only the part that was added: the earlier ones are in the table that is built upon."""
        refused = os.path.join(vector.directory, "refused-403", "0002_deleted.parquet")   # not there
        p1, p2 = vector.part([1, 2]), vector.part([3])
        signed_for, configured = [], []
        monkeypatch.setattr(engine_common, "make_presigned_list", lambda storage, paths: (
            signed_for.append(list(paths)) or [p2 if path == refused else path for path in paths]))
        monkeypatch.setattr(engine_common, "configure_httpfs_and_s3",
                            lambda con, paths: configured.append(list(paths)))
        cache = TombstoneCache(8, 300)
        keys = ("lake/t/tombstone/a.parquet", "lake/t/tombstone/b.parquet")
        first = cache.acquire(con, str(list(keys[:1])), [p1], storage=object(), parts_key=keys[:1])
        con.asked.clear()
        signed_for.clear()
        configured.clear()
        second = cache.acquire(con, str(list(keys)), [p1, refused], storage=object(), parts_key=keys)
        creates = con.creates()
        assert [read_by(sql) for sql in creates] == [[refused], [p2]]
        assert all(f"FROM {first} " in sql for sql in creates)
        assert signed_for == [[refused]] and configured == [[p2]]
        assert con.ids(second) == [1, 2, 3]

    def test_when_the_querys_files_already_needed_signing_the_part_is_signed_at_once(
            self, con, vector, monkeypatch):
        unsigned = os.path.join(vector.directory, "bucket-key", "0002_deleted.parquet")           # not there
        p1, p2 = vector.part([1, 2]), vector.part([3])
        monkeypatch.setattr(engine_common, "make_presigned_list",
                            lambda storage, paths: [p2 if path == unsigned else path for path in paths])
        monkeypatch.setattr(engine_common, "configure_httpfs_and_s3", lambda con, paths: None)
        cache = TombstoneCache(8, 300)
        keys = ("lake/t/tombstone/a.parquet", "lake/t/tombstone/b.parquet")
        cache.acquire(con, str(list(keys[:1])), [p1], storage=object(), parts_key=keys[:1])
        con.asked.clear()
        second = cache.acquire(con, str(list(keys)), [p1, unsigned], storage=object(), presigned=True,
                               parts_key=keys)
        (create,) = con.creates()
        assert read_by(create) == [p2] and con.ids(second) == [1, 2, 3]

    def test_the_earlier_version_keeps_its_readers(self, con, vector):
        cache = TombstoneCache(1, 300)
        p1, p2 = vector.part([1]), vector.part([2])
        first = acquire(cache, con, [p1])                            # a read is open on it
        second = acquire(cache, con, [p1, p2])
        assert con.tables() == sorted([first, second])               # not dropped under its reader
        assert con.ids(first) == [1]
        cache.release(con, str([p1]))
        assert con.tables() == [second]

    def test_what_is_held_is_told_with_its_parts(self, con, vector):
        cache = TombstoneCache(8, 300)
        p1, p2 = vector.part([1]), vector.part([2])
        acquire(cache, con, [p1, p2])
        (entry,) = cache._registry.values()
        assert entry.parts == (p1, p2) and entry.ref_count == 1

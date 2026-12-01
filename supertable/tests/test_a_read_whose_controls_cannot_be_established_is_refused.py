"""Nothing in the step that establishes a read's controls is optional.

``DataReader.execute`` attaches two controls to a read before the engine runs
it: the deletion vector of each table and a share's row filter.  The two
lookups have a handler each that refuses the read (``DeletionVectorUnavailable``,
``ShareFilterUnavailable``).  Around both stood a third handler that logged
"config lookup failed, skipping dedup" and let the read go on.  It was written
for the lookup of a table's dedup-on-read setting, which a read could do
without; that lookup left the block and the handler stayed.

One statement was left for it to catch: ``catalog = RedisCatalog()``, at the top
of the block and outside both handlers.  A catalog that could not be built
there ended the block before any table was looked at, and the read ran with no
deletion vector and no share filter: every deleted row came back, and a share
served the rows outside its filter, under ``Status.OK``.

Two things are pinned here, with the estimator, the catalog and the engine
mocked and the real ``execute``:

  * the catalog is built only for an alias the estimator kept no snapshot for,
    and inside the handler that refuses the read, so a read whose snapshots are
    kept does not need it and a read that needs it is refused without it;
  * whatever else fails in the block refuses the read as well.

``tests/characterization/test_a_read_that_cannot_establish_its_controls_returns_no_rows_end_to_end.py``
shows the rows, with the real writer and reader.
"""

from __future__ import annotations

from unittest.mock import PropertyMock, patch

import polars as pl
import pytest

from supertable.data_classes import RbacViewDef, Reflection, SuperSnapshot
from supertable.data_reader import (
    DataReader,
    DeletionVectorUnavailable,
    ReadAccessUnavailable,
    ShareFilterUnavailable,
    Status,
)

_MOD = "supertable.data_reader"

#: The snapshot the estimator listed the table's files from.
KEPT = {
    "resources": [{"file": "data/a.parquet", "file_size": 1}],
    "tombstone": ["tomb/dv-0.parquet", "tomb/dv-1.parquet"],
    "_row_filter": "region = 'eu'",
}
#: What the catalog answers for a table the estimator kept nothing for.
IN_THE_CATALOG = {
    "payload": {"resources": [{"file": "data/a.parquet", "file_size": 1}],
                "tombstone": ["tomb/dv-cat.parquet"]},
    "path": "snap.json",
}


class _Ran:
    """What one run of ``execute`` left behind."""

    def __init__(self, status, message, frame, reflection, catalog_class, catalog, executor):
        self.status = status
        self.message = message
        self.frame = frame
        self.reflection = reflection
        self.catalog_class = catalog_class
        self.catalog = catalog
        self.executor = executor

    @property
    def engine_ran(self) -> bool:
        return self.executor.execute.called


def _supers(*names):
    return [SuperSnapshot(super_name="s1", simple_name=name, simple_version=1,
                          files=[f"data/{name}.parquet"], columns={"id"}) for name in names]


def _run(kept, *, the_catalog_cannot_be_built=False, leaf=IN_THE_CATALOG, rbac=None,
         query="SELECT id FROM tbl", tables=("tbl",), the_kept_snapshots_raise=None):
    """Run the real ``DataReader.execute`` with the estimator, the catalog and
    the engine mocked.

    *the_catalog_cannot_be_built*: the catalog the existence check builds first
    is the working stand-in; every catalog asked for after it cannot be built.
    That is the statement this file is about: the one inside ``execute``.
    """
    reflection = Reflection(
        storage_type="LocalStorage", reflection_bytes=1, total_reflections=1,
        supers=_supers(*tables))
    with patch(f"{_MOD}.get_storage"), \
         patch(f"{_MOD}.QueryPlanManager"), \
         patch(f"{_MOD}.extend_execution_plan"), \
         patch(f"{_MOD}.restrict_read_access", return_value=dict(rbac or {})), \
         patch(f"{_MOD}.RedisCatalog") as catalog_class, \
         patch(f"{_MOD}.DataEstimator") as estimator_class, \
         patch(f"{_MOD}.Executor") as executor_class:
        catalog = catalog_class.return_value
        if isinstance(leaf, Exception):
            catalog.get_leaf.side_effect = leaf
        else:
            catalog.get_leaf.return_value = leaf
        if the_catalog_cannot_be_built:
            built = []

            def build(*_args, **_kwargs):
                built.append(1)
                if len(built) > 1:
                    raise ConnectionError("no catalog can be built")
                return catalog

            catalog_class.side_effect = build
        estimator = estimator_class.return_value
        estimator.estimate.return_value = reflection
        estimator._to_duckdb_path.side_effect = lambda key: f"resolved/{key}"
        if the_kept_snapshots_raise is not None:
            type(estimator).resolved_snapshots = PropertyMock(side_effect=the_kept_snapshots_raise)
        else:
            estimator.resolved_snapshots = kept
        executor = executor_class.return_value
        executor.execute.return_value = (pl.DataFrame({"id": [1]}), "duckdb")
        frame, status, message = DataReader(
            super_name="s1", organization="org", query=query,
        ).execute(role_name="reader")
        return _Ran(status, message, frame, reflection, catalog_class, catalog, executor)


# ---------------------------------------------------------------------------
# The harness itself
# ---------------------------------------------------------------------------

class TestTheStandIn:

    def test_a_read_with_everything_whole_gets_both_controls(self):
        ran = _run({("s1", "tbl"): KEPT})
        assert ran.status is Status.OK, ran.message
        assert ran.reflection.tombstone_views["tbl"].tombstone_path == [
            "resolved/tomb/dv-0.parquet", "resolved/tomb/dv-1.parquet"]
        assert ran.reflection.rbac_views["tbl"].where_clause == "region = 'eu'"
        assert ran.engine_ran

    def test_the_existence_check_builds_the_first_catalog(self):
        """So the second one asked for is the one inside ``execute``."""
        ran = _run({("s1", "tbl"): KEPT}, the_catalog_cannot_be_built=True)
        assert ran.catalog_class.call_count == 1
        assert ran.catalog.root_exists.called and ran.catalog.leaf_exists.called


# ---------------------------------------------------------------------------
# A catalog that cannot be built
# ---------------------------------------------------------------------------

class TestACatalogThatCannotBeBuilt:

    def test_takes_no_control_from_a_read_whose_snapshot_is_kept(self):
        """The controls come with the snapshot the files were listed from.
        No catalog is asked, so none is built, and none can fail."""
        ran = _run({("s1", "tbl"): KEPT}, the_catalog_cannot_be_built=True)

        assert ran.status is Status.OK, ran.message
        assert ran.reflection.tombstone_views["tbl"].tombstone_path == [
            "resolved/tomb/dv-0.parquet", "resolved/tomb/dv-1.parquet"], \
            "the read went on without its deletion vector"
        assert ran.reflection.rbac_views["tbl"].where_clause == "region = 'eu'", \
            "the read went on without the share's row filter"
        assert ran.engine_ran

    def test_takes_no_control_from_any_alias_of_such_a_table(self):
        ran = _run({("s1", "tbl"): KEPT}, the_catalog_cannot_be_built=True,
                   query="SELECT a.id FROM tbl a JOIN tbl b ON a.id = b.id")

        assert ran.status is Status.OK, ran.message
        assert set(ran.reflection.tombstone_views) == {"a", "b"}
        assert {view.where_clause for view in ran.reflection.rbac_views.values()} == {"region = 'eu'"}

    def test_a_role_filter_is_still_joined_with_the_share_filter(self):
        ran = _run({("s1", "tbl"): KEPT}, the_catalog_cannot_be_built=True,
                   rbac={"tbl": RbacViewDef(allowed_columns=["*"], where_clause="amount > 10")})

        assert ran.status is Status.OK, ran.message
        assert ran.reflection.rbac_views["tbl"].where_clause == "(amount > 10) AND (region = 'eu')"

    def test_refuses_the_read_that_has_to_ask_it(self):
        """Nothing kept for the table: the catalog is the only place its
        deletion vector can come from, and there is no catalog."""
        ran = _run({}, the_catalog_cannot_be_built=True)

        assert ran.status is Status.ERROR, "a read without its controls returned OK"
        assert "cannot establish the deletion vector for s1.tbl" in ran.message
        assert "no catalog can be built" in ran.message
        assert len(ran.frame) == 0
        assert not ran.engine_ran, "the engine was run without the controls"

    def test_refuses_the_read_as_a_deletion_vector_it_cannot_know(self):
        """The refusal is the one a caller already tells apart from a share
        filter's: ``DeletionVectorUnavailable``."""
        raised = []
        real = DeletionVectorUnavailable.__init__

        def remember(self, *args):
            raised.append(type(self))
            real(self, *args)

        with patch.object(DeletionVectorUnavailable, "__init__", remember):
            ran = _run({}, the_catalog_cannot_be_built=True)

        assert ran.status is Status.ERROR
        assert raised == [DeletionVectorUnavailable]

    def test_refuses_a_read_of_two_tables_when_only_the_second_has_to_ask(self):
        """The first table's controls are attached by then.  The read is
        refused whole: one table read without its vector is a wrong answer."""
        ran = _run({("s1", "kept"): KEPT}, the_catalog_cannot_be_built=True,
                   query="SELECT k.id FROM kept k JOIN asked a ON k.id = a.id",
                   tables=("kept", "asked"))

        assert ran.status is Status.ERROR
        assert "cannot establish the deletion vector for s1.asked" in ran.message
        assert not ran.engine_ran


# ---------------------------------------------------------------------------
# The catalog that can be built
# ---------------------------------------------------------------------------

class TestTheCatalogIsBuiltWhenAnAliasNeedsIt:

    def test_not_at_all_for_a_read_whose_snapshots_are_kept(self):
        ran = _run({("s1", "tbl"): KEPT})
        assert ran.status is Status.OK, ran.message
        assert ran.catalog_class.call_count == 1, "the existence check's, and no other"
        ran.catalog.get_leaf.assert_not_called()

    def test_once_for_all_the_aliases_that_need_it(self):
        ran = _run({}, query="SELECT a.id FROM one a JOIN two b ON a.id = b.id",
                   tables=("one", "two"))
        assert ran.status is Status.OK, ran.message
        assert ran.catalog_class.call_count == 2, "the existence check's and one for both tables"
        assert [call.args for call in ran.catalog.get_leaf.call_args_list] == [
            ("org", "s1", "one"), ("org", "s1", "two")]
        assert set(ran.reflection.tombstone_views) == {"a", "b"}

    def test_and_asked_as_it_was(self):
        ran = _run({})
        assert ran.status is Status.OK, ran.message
        assert ran.reflection.tombstone_views["tbl"].tombstone_path == [
            "resolved/tomb/dv-cat.parquet"]
        ran.catalog.get_leaf.assert_called_once_with("org", "s1", "tbl")


# ---------------------------------------------------------------------------
# Whatever else fails in the block
# ---------------------------------------------------------------------------

class _ClearRaises(dict):
    """Kept snapshots that give what they hold and cannot be let go."""

    def clear(self):
        raise RuntimeError("the snapshots cannot be let go")


class TestWhateverElseFailsRefusesTheRead:

    def test_before_any_table_is_looked_at(self):
        """This is the shape of the defect: a failure ahead of the loop left
        every table of the read without its controls."""
        ran = _run(None, the_kept_snapshots_raise=RuntimeError("the kept snapshots cannot be had"))

        assert ran.status is Status.ERROR, "a read without its controls returned OK"
        assert "cannot establish the deletion vector and the share row filter" in ran.message
        assert "the kept snapshots cannot be had" in ran.message
        assert ran.reflection.tombstone_views == {}
        assert len(ran.frame) == 0
        assert not ran.engine_ran, "the engine was run without the controls"

    def test_after_the_last_table(self):
        """Nothing in the block is told apart as harmless: a step that fails
        with the controls already attached refuses the read as well."""
        ran = _run(_ClearRaises({("s1", "tbl"): KEPT}))

        assert ran.status is Status.ERROR
        assert "cannot establish the deletion vector and the share row filter" in ran.message
        assert not ran.engine_ran

    def test_as_a_control_that_could_not_be_established(self):
        """``ReadAccessUnavailable``, which a caller that tells the refusals
        apart already knows; neither of the two controls is named, since it
        is not known which was left out."""
        raised = []
        real = ReadAccessUnavailable.__init__

        def remember(self, *args):
            raised.append(type(self))
            real(self, *args)

        with patch.object(ReadAccessUnavailable, "__init__", remember):
            ran = _run(None, the_kept_snapshots_raise=RuntimeError("no"))

        assert ran.status is Status.ERROR
        assert raised == [ReadAccessUnavailable]
        assert not issubclass(ReadAccessUnavailable, (DeletionVectorUnavailable, ShareFilterUnavailable))

    def test_the_refusals_of_the_two_controls_are_what_they_were(self):
        """The handler that refuses for everything else does not rename them."""
        vector = _run({}, leaf=ConnectionError("redis is down"))
        assert vector.status is Status.ERROR
        assert vector.message.startswith("cannot establish the deletion vector for s1.tbl")
        assert not vector.engine_ran

        share = _run({("s1", "tbl"): dict(KEPT, _row_filter={"not": "text"})})
        assert share.status is Status.ERROR
        assert share.message.startswith("cannot establish the share row filter for s1.tbl")
        assert not share.engine_ran


# ---------------------------------------------------------------------------
# The stream
# ---------------------------------------------------------------------------

def test_a_stream_is_refused_as_the_read_is():
    """``stream`` goes through ``execute`` and raises for any status but OK."""
    reflection = Reflection(storage_type="LocalStorage", reflection_bytes=1,
                            total_reflections=1, supers=_supers("tbl"))
    with patch(f"{_MOD}.get_storage"), \
         patch(f"{_MOD}.QueryPlanManager"), \
         patch(f"{_MOD}.extend_execution_plan"), \
         patch(f"{_MOD}.restrict_read_access", return_value={}), \
         patch(f"{_MOD}.RedisCatalog") as catalog_class, \
         patch(f"{_MOD}.DataEstimator") as estimator_class, \
         patch(f"{_MOD}.Executor") as executor_class:
        working = catalog_class.return_value
        built = []

        def build(*_args, **_kwargs):
            built.append(1)
            if len(built) > 1:
                raise ConnectionError("no catalog can be built")
            return working

        catalog_class.side_effect = build
        estimator = estimator_class.return_value
        estimator.estimate.return_value = reflection
        estimator.resolved_snapshots = {}
        with pytest.raises(RuntimeError, match="cannot establish the deletion vector for s1.tbl"):
            DataReader(super_name="s1", organization="org",
                       query="SELECT id FROM tbl").stream(role_name="reader")
        executor_class.return_value.stream.assert_not_called()

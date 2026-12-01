"""
A frame two of whose columns are one column to a read is refused.

A table's files are read by column name, and the engine compares names
without the case of the letters A to Z (``helper.fold_column_name``).  A
frame with ``ID`` and ``id`` was written as it is:

    the file holds                 ID, id
    SELECT * shows                 ID, id_1
    SELECT id ...                  the values of ID
    a keyed write on "id"          the file's "id"
    a merge                        leaves the file as it is, for good

so no treatment of such a file agrees with a read's.  The same for a column
that is ``__rowid__`` or ``__timestamp__`` in another case, beside the two
columns the writer adds: a read took the caller's ``__ROWID__`` for the
system column, hid by its values the rows a delete had named by their row
ids, and showed the system column as ``__rowid___1``.

``DataWriter.validation`` refuses such a frame.  Through the writer, with
what it leaves untouched and with what is *not* refused (a column spelled in
another case than the table's files have it), in
``tests/characterization/test_a_frame_with_two_spellings_of_a_column_is_refused_end_to_end.py``.
"""
from __future__ import annotations

from unittest.mock import MagicMock

import polars as pl
import pytest

from supertable.data_writer import DataWriter
from supertable.utils.helper import columns_read_as_one, fold_column_name


# ---------------------------------------------------------------------------
# Which names a read takes for one
# ---------------------------------------------------------------------------

class TestColumnsReadAsOne:

    def test_names_that_are_each_a_column(self):
        assert columns_read_as_one(["k", "v", "created_at", "K2"]) == []
        assert columns_read_as_one([]) == []

    def test_two_spellings_of_one_name(self):
        assert columns_read_as_one(["ID", "v", "id"]) == [["ID", "id"]]

    def test_every_spelling_in_the_order_given(self):
        assert columns_read_as_one(["id", "v", "Id", "ID", "iD"]) == [["id", "Id", "ID", "iD"]]

    def test_each_name_that_is_spelled_twice(self):
        assert columns_read_as_one(["a", "B", "A", "c", "b"]) == [["a", "A"], ["B", "b"]]

    def test_only_the_letters_a_to_z_are_compared_without_case(self):
        """As the engine does: another letter in another case is another column."""
        assert columns_read_as_one(["Été", "été", "STRASSE", "straße", "İD", "id"]) == []
        assert columns_read_as_one(["éTé", "été"]) == [["éTé", "été"]]

    def test_it_is_the_rule_the_write_path_binds_columns_by(self):
        for group in columns_read_as_one(["Total_EUR", "total_eur", "x", "TOTAL_eur"]):
            assert len({fold_column_name(name) for name in group}) == 1

    def test_names_with_spaces_dots_and_digits(self):
        assert columns_read_as_one(["a b", "A B", "s.a", "S.A", "x1", "X1", "x2"]) == [
            ["a b", "A B"], ["s.a", "S.A"], ["x1", "X1"]]


# ---------------------------------------------------------------------------
# What the writer refuses
# ---------------------------------------------------------------------------

def _writer() -> DataWriter:
    writer = DataWriter.__new__(DataWriter)
    writer.super_table = MagicMock()
    writer.super_table.super_name = "lake"
    writer.catalog = MagicMock()
    writer._table_config_cache = {}
    return writer


def _frame(*names) -> pl.DataFrame:
    return pl.DataFrame({name: [1] for name in names})


def _validate(frame, keys=(), newer_than=None, delete_only=False):
    return _writer().validation(frame, "facts", list(keys), newer_than, delete_only)


class TestTwoSpellingsOfAColumn:

    def test_a_frame_with_two_spellings_is_refused_and_both_are_named(self):
        with pytest.raises(ValueError) as refusal:
            _validate(_frame("ID", "v", "id"))
        text = str(refusal.value)
        assert "'ID' and 'id'" in text
        assert "differ only in the case" in text and "one column" in text

    def test_every_clash_is_named_at_once(self):
        with pytest.raises(ValueError) as refusal:
            _validate(_frame("a", "B", "A", "b", "Ab", "aB", "AB"))
        text = str(refusal.value)
        assert "'a' and 'A'" in text and "'B' and 'b'" in text and "'Ab' and 'aB' and 'AB'" in text

    @pytest.mark.parametrize("delete_only", [False, True])
    def test_whatever_the_write_is(self, delete_only):
        """A delete names rows by the columns of its frame: which of two
        spellings is the column is as open there."""
        frame = _frame("k", "K")
        for keys, newer_than in (((), None), (("k",), None), (("K",), None), (("k", "K"), None)):
            with pytest.raises(ValueError, match="differ only in the case"):
                _validate(frame, keys, newer_than, delete_only)
        with pytest.raises(ValueError, match="differ only in the case"):
            _validate(_frame("k", "rev", "REV"), ("k",), "rev", False)

    def test_it_is_said_before_a_key_is_missed(self):
        """A key that is neither spelling: the frame is what is wrong."""
        with pytest.raises(ValueError, match="differ only in the case"):
            _validate(_frame("ID", "id"), ("Id",))

    def test_a_frame_of_columns_that_are_each_one_is_not_refused(self):
        _validate(_frame("k", "v", "K2", "created_at", "CreatedBy"))
        _validate(_frame("k", "v"), ("k",))
        _validate(_frame("k", "rev"), ("k",), "rev")
        _validate(_frame("k"), ("k",), None, True)
        _validate(pl.DataFrame({"k": []}))

    def test_other_letters_in_another_case_are_two_columns_to_the_engine(self):
        _validate(_frame("Été", "été"))

    def test_a_bad_table_name_is_still_said_first(self):
        with pytest.raises(ValueError, match="Invalid table name"):
            _writer().validation(_frame("ID", "id"), "bad-name", [], None, False)
        with pytest.raises(ValueError, match="overwrite columns must be list"):
            _writer().validation(_frame("ID", "id"), "facts", "id", None, False)


class TestASystemColumnInAnotherCase:

    @pytest.mark.parametrize("name, system", [
        ("__ROWID__", "__rowid__"), ("__RowId__", "__rowid__"), ("__Rowid__", "__rowid__"),
        ("__TIMESTAMP__", "__timestamp__"), ("__Timestamp__", "__timestamp__"),
    ])
    @pytest.mark.parametrize("delete_only", [False, True])
    def test_it_is_refused_and_both_are_named(self, name, system, delete_only):
        with pytest.raises(ValueError) as refusal:
            _validate(_frame("k", name), ("k",), None, delete_only)
        text = str(refusal.value)
        assert f"'{name}'" in text and f"system column '{system}'" in text

    def test_beside_the_system_column_itself_they_are_two_spellings(self):
        with pytest.raises(ValueError, match="'__rowid__' and '__ROWID__'"):
            _validate(_frame("k", "__rowid__", "__ROWID__"))

    def test_a_column_named_exactly_as_a_system_column_is_not_refused(self):
        """Its values are replaced by the writer's, as they always were."""
        _validate(_frame("k", "__rowid__", "__timestamp__"))

    def test_names_that_only_look_like_them_are_columns(self):
        _validate(_frame("k", "ROWID", "_rowid_", "__ROWID", "Timestamp", "__TIMESTAMP", "__file__", "__FILE"))


def test_the_check_is_there_for_every_frame_the_writer_validates():
    """``validation`` is what ``write`` calls before it reserves a row id:
    the refusal is in it, not beside it."""
    import inspect

    assert "_refuse_columns_a_read_takes_for_one" in inspect.getsource(DataWriter.validation)

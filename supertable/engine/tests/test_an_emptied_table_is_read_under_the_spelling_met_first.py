"""
A table without files whose schema spells a column two ways is read as one
column where the declarations agree about it.

``compact()`` can leave a file spelled ``k1`` beside files it merged spelled
``K1``, and the snapshot's schema then lists both.  A read of the files shows
one column, ``k1``.  Once every row is deleted there is no file left, and
``_empty_relation_select`` refused the read of any such table, ``count(*)``
included, until a write brought rows.  Spellings of one type are now one
column, shown as the schema spells it first; of two types, which one a read
would give is not known, and the read is still refused.

The schema also lists the writer's ``__rowid__`` and ``__timestamp__``.
Beside one of them, another spelling of the name is a legacy user column
(``__ROWID__``), which only a file shows, under a suffix.

``tests/characterization/test_an_emptied_table_whose_schema_spells_a_column_two_ways_is_read_end_to_end.py``
empties such tables through the writer.
"""
from __future__ import annotations

import pytest

from supertable.engine.engine_common import _empty_relation_select


def test_spellings_of_one_type_are_one_column():
    declared = {"k1": "Int64", "v": "Int64", "K1": "Int64"}
    assert _empty_relation_select([], declared) == 'CAST(NULL AS BIGINT) AS "k1", CAST(NULL AS BIGINT) AS "v"'
    assert _empty_relation_select(["v", "K1"], declared) == 'CAST(NULL AS BIGINT) AS "v", CAST(NULL AS BIGINT) AS "k1"'
    # The type the engine reads is what has to agree, not how it was recorded.
    declared = {"at": "Datetime(time_unit='us', time_zone=None)", "AT": "Datetime(time_unit='ms', time_zone=None)"}
    assert _empty_relation_select([], declared) == 'CAST(NULL AS TIMESTAMP) AS "at"'


def test_spellings_of_two_types_are_refused_unless_nothing_names_them():
    declared = {"k1": "Int64", "v": "Int64", "K1": "String"}
    for columns in ([], ["k1"], ["K1", "v"]):
        with pytest.raises(ValueError, match="column 'k1' has ambiguous spellings in the empty table schema"):
            _empty_relation_select(columns, declared)
    assert _empty_relation_select(["v"], declared) == 'CAST(NULL AS BIGINT) AS "v"'


@pytest.mark.parametrize("legacy", ["Int64", "String", "Struct({'t': Datetime(time_unit='us', time_zone='UTC')})"])
def test_a_legacy_spelling_of_a_system_column_is_not_shown_without_its_files(legacy):
    declared = {"k": "Int64", "__ROWID__": legacy, "__RowId__": "Int64", "__rowid__": "Int64",
                "__timestamp__": "Datetime(time_unit='us', time_zone='UTC')"}
    assert _empty_relation_select([], declared) == (
        'CAST(NULL AS BIGINT) AS "k", CAST(NULL AS BIGINT) AS "__rowid__", '
        'CAST(NULL AS TIMESTAMPTZ) AS "__timestamp__"')
    assert _empty_relation_select(["k"], declared) == 'CAST(NULL AS BIGINT) AS "k"'

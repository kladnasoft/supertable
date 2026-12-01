"""
A file that was written from files of the table stands, in the table's list
of files, where the first of them stood.

The order of that list is the order a read takes the files in, and two things
a read gives are decided by it: the order of the columns of ``SELECT *`` (each
where it first appears), and the type of a column that is of three or more
kinds in the table's files (the engine widens the type kind by kind, in the
order it meets them).  A merge and a drain of the deletion vector rewrite rows
and change none; what they wrote was put at the end of the list, so that a
file that had not been touched came to stand before rows it had followed.

``SimpleTable.update`` is told what each new file was written from (*placed*)
and puts it in the place of the first of those files
(``_in_the_places_of``).  End to end, through the writer, in
``tests/characterization/test_a_merge_changes_no_value_end_to_end.py``.
"""
from __future__ import annotations

from supertable.simple_table import _in_the_places_of


def _files(*names) -> list:
    return [{"file": name} for name in names]


def _names(resources) -> list:
    return [resource["file"] for resource in resources]


def _placed(current, sunset, new, placed) -> list:
    return _names(_in_the_places_of(_files(*current), set(sunset), _files(*new), placed))


def test_without_sources_a_new_file_goes_to_the_end_as_it_always_did():
    assert _placed("abc", "b", ["n"], None) == ["a", "c", "n"]
    assert _placed("abc", "b", ["n"], {}) == ["a", "c", "n"]
    assert _placed("abc", "", ["n"], {"other": ["a"]}) == ["a", "b", "c", "n"]
    assert _placed("abc", "ac", [], {"n": ["a"]}) == ["b"]


def test_a_merged_file_stands_where_the_first_of_its_sources_stood():
    assert _placed("abcde", "bd", ["m"], {"m": ["b", "d"]}) == ["a", "m", "c", "e"]
    assert _placed("abcde", "bd", ["m"], {"m": ["d", "b"]}) == ["a", "m", "c", "e"], "the first in the list"
    assert _placed("abc", "a", ["s"], {"s": ["a"]}) == ["s", "b", "c"], "the survivors of a drained file"


def test_several_new_files_and_one_without_sources():
    placed = {"m1": ["a", "c"], "m2": ["b", "e"]}

    assert _placed("abcdef", "abce", ["incoming", "m1", "m2"], placed) == ["m1", "m2", "d", "f", "incoming"]


def test_two_files_written_from_the_same_sources_keep_their_order():
    """A chunk that was closed and another after it."""
    assert _placed("abcd", "abc", ["m1", "m2"], {"m1": ["a", "b"], "m2": ["a", "c"]}) == ["m1", "m2", "d"]


def test_a_source_that_is_itself_new_is_followed_to_the_file_it_was_written_from():
    """A file is drained, and what was written is merged in the same write."""
    placed = {"drained": ["c"], "merged": ["incoming", "drained"]}

    assert _placed("abcd", "c", ["merged"], placed) == ["a", "b", "merged", "d"]
    assert _placed("abcd", "bc", ["merged"], {"drained": ["c"], "merged": ["b", "drained"]}) == ["a", "merged", "d"]


def test_a_source_that_stays_in_the_table_gives_no_place():
    """Only a file that leaves makes room; otherwise the end, as before."""
    assert _placed("abc", "", ["n"], {"n": ["b"]}) == ["a", "b", "c", "n"]
    assert _placed("abc", "c", ["n"], {"n": ["a", "c"]}) == ["a", "b", "n"]


def test_sources_that_name_each_other_end_at_the_end():
    assert _placed("ab", "a", ["n"], {"n": ["x"], "x": ["n"]}) == ["b", "n"]
    assert _placed("ab", "a", ["n"], {"n": ["n"]}) == ["b", "n"]


def test_the_resources_themselves_are_handed_back():
    current, new = _files("a", "b"), _files("m")

    out = _in_the_places_of(current, {"a"}, new, {"m": ["a"]})

    assert out[0] is new[0] and out[1] is current[1]

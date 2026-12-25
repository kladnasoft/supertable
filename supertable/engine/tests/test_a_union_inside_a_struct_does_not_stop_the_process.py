"""
A union that is a field of a struct is walked into, and does not stop the
process.

A result is asked for numbers of more than 38 digits, for times of day past
the day and for dates without an end wherever they lie, so its columns are
taken apart: a list into what it holds, a struct into its fields.  Arrow's
``flatten`` marks the values under a struct that is NULL as NULL in every
field, and a union has no place for such a mark.  Arrow does not raise there,
it stops the process::

    SELECT {'a': union_value(n := id::HUGEINT)} AS v FROM orders

ended the service that asked it, with every read other callers had running in
it.  So did an Arrow table with a time of day in such a column when it was
written.  Up to 3.5.8 no result was taken apart: a stream answered the
statement, and ``execute`` raised.

What can stop the process runs in a process of its own here: a change that
brings it back is a failed test, not a test run that is gone.
"""
from __future__ import annotations

import json
import subprocess
import sys
from decimal import Decimal

import duckdb
import pyarrow as pa
import pytest

from supertable.utils.schema import struct_fields

UNION = "union_value(n := i::HUGEINT)"
#: These take the type of what they make from a text.
FROM_A_TEXT = ("from_json", "from_json_strict", "json_transform", "json_transform_strict")
#: Every place a struct with a union stands in; the first value is read back.
SHAPES = {
    "a union of a whole number": f"SELECT {{'a': {UNION}}} AS v FROM range(3) t(i)",
    "a struct that is NULL": f"SELECT CASE WHEN i = 1 THEN NULL ELSE {{'a': {UNION}, 'b': i}} END AS v FROM range(3) t(i)",
    "a number beside the union": "SELECT {'a': union_value(n := i), 'b': i::HUGEINT} AS v FROM range(3) t(i)",
    "a list of such structs": f"SELECT [{{'a': {UNION}}}, NULL] AS v FROM range(3) t(i)",
    "a struct in a struct": f"SELECT {{'o': {{'a': {UNION}}}}} AS v FROM range(3) t(i)",
    "the value of a map": f"SELECT MAP {{'k': {{'a': {UNION}}}}} AS v FROM range(3) t(i)",
    "a map of unions": f"SELECT MAP {{'k': {UNION}}} AS v FROM range(3) t(i)",
    "a struct in a union": f"SELECT union_value(s := {{'a': {UNION}}}) AS v FROM range(3) t(i)",
    "a time of day": "SELECT {'a': union_value(n := TIME '10:00:00')} AS v FROM range(3) t(i)",
    "a moment": "SELECT {'a': union_value(n := TIMESTAMP '2024-01-01 10:00:00')} AS v FROM range(3) t(i)",
    "a moment in a list": "SELECT {'a': union_value(n := [TIMESTAMP '2024-01-01 10:00:00'])} AS v FROM range(3) t(i)",
    "no row": f"SELECT {{'a': {UNION}}} AS v FROM range(0) t(i)",
    "row(...)": f"SELECT row({UNION}) AS v FROM range(3) t(i)",
    "struct_pack(...)": f"SELECT struct_pack(a := {UNION}, b := i) AS v FROM range(3) t(i)",
    **{call: f"""SELECT {call}('{{"a": {{"n": 1}}}}', '{{"a": "UNION(n HUGEINT)"}}') AS v""" for call in FROM_A_TEXT},
    "a type put together": """SELECT from_json('{"a": {"n": 1}}', '{"a": "UN' || 'ION(n HUGEINT)"}') AS v""",
    "a type with an escape": """SELECT from_json('{"a": {"n": 1}}', '{"a": "\\u0055NION(n HUGEINT)"}') AS v""",
}
#: The same places with a value no result can hold.
HELD_BY_NO_RESULT = {
    "39 digits": ("SELECT {'a': union_value(n := 170141183460469231731687303715884105727::HUGEINT)} AS v",
                  "more than 38 digits"),
    "the end of the day": ("SELECT {'a': union_value(n := TIME '24:00:00')} AS v", "24:00:00"),
    "a date without an end": ("SELECT {'a': union_value(n := 'infinity'::DATE)} AS v", "infinity"),
}

ASK = """
import json, sys
import duckdb, pyarrow as pa
from supertable.engine import arrow_result

def ask(sql):
    table = duckdb.connect().execute(sql).to_arrow_table()
    try:
        arrow_result._refuse_a_time_past_the_day(table)
        arrow_result._refuse_unrepresentable_temporal_values(table)
        arrow_result.refuse_wide_numbers_inside(table)
    except ValueError as error:
        return "refused: " + str(error)
    return "held"

print(json.dumps({name: ask(sql) for name, sql in json.loads(sys.argv[1]).items()}))
"""

WRITE = """
import json, sys
import pyarrow as pa
from supertable.data_writer import _as_a_frame

codes = pa.array([0, 1, 0], pa.int8())
times, words = pa.array([1, 2, 3], pa.time64("us")), pa.array(["a", "b", "c"])
unions = {
    "sparse": pa.UnionArray.from_sparse(codes, [times, words]),
    "dense": pa.UnionArray.from_dense(codes, pa.array([0, 0, 1], pa.int32()), [times, words]),
}
unions["of an opaque type"] = pa.ExtensionArray.from_storage(
    pa.opaque(unions["sparse"].type, "union", "somewhere"), unions["sparse"])
said = {}
for name, union in unions.items():
    struct = pa.StructArray.from_arrays([union, times], ["u", "at"], mask=pa.array([False, True, False]))
    try:
        said[name] = str(_as_a_frame(pa.table({"id": [1, 2, 3], "s": struct})))
    except ValueError as error:
        said[name] = "refused: " + str(error)
print(json.dumps(said))
"""


def _in_a_process_of_its_own(program, *arguments) -> dict:
    done = subprocess.run([sys.executable, "-c", program, *arguments], capture_output=True, text=True, timeout=300)

    assert done.returncode == 0, f"the process ended with {done.returncode}: {done.stderr[-400:]}"
    return json.loads(done.stdout.splitlines()[-1])


def test_a_result_with_a_union_in_a_struct_is_held():
    said = _in_a_process_of_its_own(ASK, json.dumps(SHAPES))

    assert said == dict.fromkeys(SHAPES, "held")


def test_a_value_no_result_holds_is_found_in_a_union_in_a_struct():
    said = _in_a_process_of_its_own(ASK, json.dumps({name: sql for name, (sql, _) in HELD_BY_NO_RESULT.items()}))

    for name, (_sql, words) in HELD_BY_NO_RESULT.items():
        assert said[name].startswith("refused: ") and words in said[name], (name, said[name])


def test_an_arrow_table_with_such_a_column_is_refused_and_does_not_stop_the_writer():
    said = _in_a_process_of_its_own(WRITE)

    assert sorted(said) == ["dense", "of an opaque type", "sparse"]
    for name, words in said.items():
        assert words.startswith("refused: "), (name, words)


def _struct(sql):
    return duckdb.connect().execute(sql).to_arrow_table().column(0).chunk(0)


MIXED = ("SELECT CASE WHEN i % 3 = 1 THEN NULL ELSE "
         f"{{'a': {UNION}, 'b': i::HUGEINT, 'c': [i::HUGEINT, NULL]}} END AS v FROM range(9) t(i)")


@pytest.mark.parametrize("start, length", [(0, 9), (2, 5), (1, 1), (3, 0)])
def test_the_fields_beside_a_union_are_those_of_the_structs_that_are_there(start, length):
    # Counted here: pyarrow's own to_pylist() of a slice of such a column says None for a union that has a value.
    there = [Decimal(i) for i in range(start, start + length) if i % 3 != 1]

    union, number, numbers = struct_fields(_struct(MIXED).slice(start, length))

    assert union.to_pylist() == number.to_pylist() == there
    assert numbers.to_pylist() == [[value, None] for value in there]
    for field in (union, number, numbers):
        field.validate(full=True)


@pytest.mark.parametrize("start, length", [(0, 9), (2, 5), (3, 0)])
def test_a_struct_without_a_union_is_flattened_as_before(start, length):
    array = _struct("SELECT CASE WHEN i % 3 = 1 THEN NULL ELSE {'a': i, 'b': [i, NULL]} END AS v "
                    "FROM range(9) t(i)").slice(start, length)

    fields = struct_fields(array)

    assert len(fields) == 2
    for field, flat in zip(fields, array.flatten()):
        assert field.equals(flat) and len(field) == length

"""
A mirror says what the table's columns are, in its format's own types.

A Delta or an Iceberg table states its columns once, for all its files.  The
mirrors took them from the snapshot's ``schema``, which is the frame of the
last write in the type names of polars: ``float64``, ``int16``,
``decimal(precision=12, scale=2)``, ``list(int64)`` went into a Delta
``schemaString`` as they were (delta-rs: "data did not match any variant of
untagged enum DataType"), and the Iceberg schema had no fields at all, because
it was made from a list and a snapshot's schema is a dict.

``mirror_schema`` makes the schema from what the files hold, by their own
footers.  Tested here: what a file's columns are taken to be, what each format
calls them, what becomes of columns the files do not agree on, and the numbers
the fields of an Iceberg schema keep.  The mirrors themselves, read by
delta-rs and pyiceberg, are in
``tests/characterization/test_the_mirrors_are_read_by_delta_and_iceberg_readers_end_to_end.py``.
"""
from __future__ import annotations

import datetime as dt
import decimal
import io
import json

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from supertable.mirroring import mirror_schema
from supertable.mirroring.mirror_schema import DELTA, ICEBERG, described
from supertable.storage.local_storage import LocalStorage

UTC = dt.timezone.utc


def _footer(frame: pl.DataFrame):
    buffer = io.BytesIO()
    frame.write_parquet(buffer)
    return pq.read_metadata(io.BytesIO(buffer.getvalue()))


def _columns(frame: pl.DataFrame) -> dict:
    return {name: what for name, what in mirror_schema.columns_of(_footer(frame))}


def _delta(*shapes, first=()) -> dict:
    """``name -> Delta type`` of the columns a table of files with *shapes* has."""
    return {f["name"]: f["type"] for f in mirror_schema.delta_schema(described(DELTA, shapes, first))["fields"]}


def _iceberg(*shapes, before=None, last_id=0, first=()):
    fields, last = mirror_schema.iceberg_schema(described(ICEBERG, shapes, first), before, last_id)
    return fields, last


def _iceberg_types(*shapes) -> dict:
    return {f["name"]: f["type"] for f in _iceberg(*shapes)[0]}


# ---------------------------------------------------------------------------
# What a file holds
# ---------------------------------------------------------------------------

EVERY_KIND = pl.DataFrame({
    "flag": pl.Series([True], dtype=pl.Boolean),
    "i8": pl.Series([1], dtype=pl.Int8), "i16": pl.Series([1], dtype=pl.Int16),
    "i32": pl.Series([1], dtype=pl.Int32), "i64": pl.Series([1], dtype=pl.Int64),
    "u8": pl.Series([1], dtype=pl.UInt8), "u16": pl.Series([1], dtype=pl.UInt16),
    "u32": pl.Series([1], dtype=pl.UInt32), "u64": pl.Series([1], dtype=pl.UInt64),
    "f32": pl.Series([1.5], dtype=pl.Float32), "f64": pl.Series([1.5], dtype=pl.Float64),
    "dec": pl.Series([decimal.Decimal("1.50")], dtype=pl.Decimal(12, 2)),
    "dec_wide": pl.Series([decimal.Decimal("1.5")], dtype=pl.Decimal(38, 10)),
    "s": pl.Series(["x"], dtype=pl.Utf8), "cat": pl.Series(["x"], dtype=pl.Categorical),
    "b": pl.Series([b"x"], dtype=pl.Binary), "d": pl.Series([dt.date(2024, 1, 2)], dtype=pl.Date),
    "ts": pl.Series([dt.datetime(2024, 1, 2)], dtype=pl.Datetime("us")),
    "ts_utc": pl.Series([dt.datetime(2024, 1, 2, tzinfo=UTC)], dtype=pl.Datetime("us", "UTC")),
    "ts_ms": pl.Series([dt.datetime(2024, 1, 2)], dtype=pl.Datetime("ms")),
    "ts_ns": pl.Series([dt.datetime(2024, 1, 2)], dtype=pl.Datetime("ns")),
    "ts_ns_utc": pl.Series([dt.datetime(2024, 1, 2, tzinfo=UTC)], dtype=pl.Datetime("ns", "UTC")),
    "time": pl.Series([dt.time(12, 30)], dtype=pl.Time),
    "took": pl.Series([dt.timedelta(seconds=90)], dtype=pl.Duration("us")),
    "nothing": pl.Series([None], dtype=pl.Null),
    "tags": pl.Series([[1, 2]], dtype=pl.List(pl.Int64)),
    "pair": pl.Series([[1, 2]], dtype=pl.Array(pl.Int64, 2)),
    "st": pl.Series([{"a": 1, "t": "q"}], dtype=pl.Struct({"a": pl.Int64, "t": pl.Utf8})),
    "deep": pl.Series([[{"xs": [1.5]}]], dtype=pl.List(pl.Struct({"xs": pl.List(pl.Float32)}))),
})


def test_the_columns_of_a_file_are_named_by_what_it_stores():
    """Whichever way Arrow writes the type down: a string is a string whether
    it is large, a view or a dictionary of strings; a list of a fixed size is
    a list."""
    assert _columns(EVERY_KIND) == {
        "flag": "bool",
        "i8": "int8", "i16": "int16", "i32": "int32", "i64": "int64",
        "u8": "uint8", "u16": "uint16", "u32": "uint32", "u64": "uint64",
        "f32": "float32", "f64": "float64",
        "dec": "decimal(12,2)", "dec_wide": "decimal(38,10)",
        "s": "string", "cat": "string", "b": "binary", "d": "date",
        "ts": "timestamp(us)", "ts_utc": "timestamptz(us)", "ts_ms": "timestamp(ms)",
        "ts_ns": "timestamp(ns)", "ts_ns_utc": "timestamptz(ns)",
        "time": "?time64[ns]", "took": "?duration[us]", "nothing": "null",
        "tags": ["list", "int64"], "pair": ["list", "int64"],
        "st": ["struct", [["a", "int64"], ["t", "string"]]],
        "deep": ["list", ["struct", [["xs", ["list", "float32"]]]]],
    }


def test_a_timestamp_in_any_zone_is_one_with_a_zone():
    """The file stores the instant; the zone is how it was shown."""
    berlin = pl.Series([dt.datetime(2024, 1, 2, tzinfo=UTC)], dtype=pl.Datetime("us", "UTC")).dt.convert_time_zone(
        "Europe/Berlin")
    assert _columns(pl.DataFrame({"t": berlin})) == {"t": "timestamptz(us)"}


def test_what_arrow_itself_can_write_is_named_too():
    schema = pa.schema([
        ("m", pa.map_(pa.string(), pa.int32())), ("fixed", pa.binary(16)), ("small", pa.string()),
        ("seconds", pa.timestamp("s")), ("day_ms", pa.date64()), ("half", pa.float16()),
    ])
    assert dict(mirror_schema.columns_of(schema)) == {
        "m": ["map", "string", "int32"], "fixed": "fixed(16)", "small": "string",
        "seconds": "timestamp(s)", "day_ms": "date", "half": "?halffloat",
    }


def test_the_columns_are_read_from_the_end_of_a_file_where_the_storage_can(tmp_path, monkeypatch):
    path = str(tmp_path / "a.parquet")
    pl.DataFrame({"k": [1], "v": ["x"]}).write_parquet(path)
    storage = LocalStorage()
    whole = []
    monkeypatch.setattr(storage, "read_bytes", lambda p: whole.append(p))

    assert mirror_schema.read_columns(storage, path) == [["k", "int64"], ["v", "string"]]
    assert whole == [], "the footer alone"


def test_a_storage_that_cannot_hands_over_the_file(tmp_path):
    path = tmp_path / "a.parquet"
    pl.DataFrame({"k": [1]}).write_parquet(path)

    class Whole:
        def read_bytes(self, p):
            return path.read_bytes()

    assert mirror_schema.read_columns(Whole(), str(path)) == [["k", "int64"]]


def test_a_file_that_is_not_there_is_not_guessed_at(tmp_path):
    with pytest.raises(FileNotFoundError):
        mirror_schema.read_columns(LocalStorage(), str(tmp_path / "gone.parquet"))


# ---------------------------------------------------------------------------
# What each format calls it
# ---------------------------------------------------------------------------

SHAPE = mirror_schema.columns_of(_footer(EVERY_KIND))


def test_the_delta_types_of_every_kind():
    assert _delta(SHAPE) == {
        "flag": "boolean",
        "i8": "byte", "i16": "short", "i32": "integer", "i64": "long",
        # stored in the bits of the signed type, read as the next wider one
        "u8": "short", "u16": "integer", "u32": "long", "u64": "decimal(20,0)",
        "f32": "float", "f64": "double",
        "dec": "decimal(12,2)", "dec_wide": "decimal(38,10)",
        "s": "string", "cat": "string", "b": "binary", "d": "date",
        "ts": "timestamp_ntz", "ts_utc": "timestamp", "ts_ms": "timestamp_ntz",
        "tags": {"type": "array", "elementType": "long", "containsNull": True},
        "pair": {"type": "array", "elementType": "long", "containsNull": True},
        "st": {"type": "struct", "fields": [
            {"name": "a", "type": "long", "nullable": True, "metadata": {}},
            {"name": "t", "type": "string", "nullable": True, "metadata": {}}]},
        "deep": {"type": "array", "containsNull": True, "elementType": {"type": "struct", "fields": [
            {"name": "xs", "nullable": True, "metadata": {},
             "type": {"type": "array", "elementType": "float", "containsNull": True}}]}},
    }


def test_the_iceberg_types_of_every_kind():
    types = _iceberg_types(SHAPE)
    plain = {name: kind for name, kind in types.items() if not isinstance(kind, dict)}
    assert plain == {
        "flag": "boolean",
        "i8": "int", "i16": "int", "i32": "int", "i64": "long", "u8": "int", "u16": "int",
        "f32": "float", "f64": "double",
        "dec": "decimal(12,2)", "dec_wide": "decimal(38,10)",
        "s": "string", "cat": "string", "b": "binary", "d": "date",
        "ts": "timestamp", "ts_utc": "timestamptz", "ts_ms": "timestamp",
    }
    assert types["tags"]["type"] == "list" and types["tags"]["element"] == "long"
    assert types["tags"]["element-required"] is False
    assert [(f["name"], f["type"], f["required"]) for f in types["st"]["fields"]] == [
        ("a", "long", False), ("t", "string", False)]
    assert types["deep"]["element"]["fields"][0]["type"]["element"] == "float"


def test_what_a_format_has_no_type_for_is_left_out_and_said():
    """Left out, not approximated: a reader of a mirror converts a value that
    does not fit in its own way, one failing and another cutting it short."""
    delta = mirror_schema.left_out(described(DELTA, [SHAPE]))
    iceberg = mirror_schema.left_out(described(ICEBERG, [SHAPE]))

    assert sorted(delta) == ["nothing", "time", "took", "ts_ns", "ts_ns_utc"]
    assert sorted(iceberg) == ["nothing", "time", "took", "ts_ns", "ts_ns_utc", "u32", "u64"]
    assert "nanoseconds" in delta["ts_ns"] and "nanoseconds" in iceberg["ts_ns_utc"]
    assert "duration" in delta["took"] and "time64" in delta["time"]
    assert "only NULL" in delta["nothing"]
    assert "without a sign" in iceberg["u32"] and "without a sign" in iceberg["u64"]
    assert not set(delta) & set(_delta(SHAPE)) and not set(iceberg) & set(_iceberg_types(SHAPE))


def test_a_fixed_number_of_bytes_and_a_map():
    shape = [["id", "fixed(16)"], ["m", ["map", "string", "int32"]]]
    assert _delta(shape) == {"id": "binary", "m": {
        "type": "map", "keyType": "string", "valueType": "integer", "valueContainsNull": True}}
    types = _iceberg_types(shape)
    assert types["id"] == "fixed[16]"
    assert (types["m"]["type"], types["m"]["key"], types["m"]["value"]) == ("map", "string", "int")


def test_a_decimal_wider_than_the_formats_hold_is_left_out():
    columns = described(DELTA, [[["k", "int64"], ["huge", "decimal(60,2)"]]])
    assert _delta([["k", "int64"], ["huge", "decimal(60,2)"]]) == {"k": "long"}
    assert "38 digits" in mirror_schema.left_out(columns)["huge"]


def test_a_delta_table_says_when_it_has_a_timestamp_without_a_zone():
    """``timestamp_ntz`` is a type a table may hold only when its protocol
    names the feature."""
    def ntz(*shape):
        return mirror_schema.has_timestamp_without_zone(described(DELTA, [list(shape)]))

    assert ntz(["t", "timestamp(us)"])
    assert ntz(["s", ["struct", [["at", "timestamp(ms)"]]]]) and ntz(["l", ["list", "timestamp(us)"]])
    assert not ntz(["t", "timestamptz(us)"], ["d", "date"])
    assert not ntz(["t", "timestamp(ns)"]), "left out: the table has none"


# ---------------------------------------------------------------------------
# Files that do not agree
# ---------------------------------------------------------------------------

def test_a_column_some_files_lack_is_a_column_of_the_table():
    """As for a read: NULL in the files that lack it."""
    assert _delta([["k", "int64"], ["v", "string"]], [["k", "int64"], ["w", "float64"]]) == {
        "k": "long", "v": "string", "w": "double"}


def test_the_columns_stand_where_a_read_first_meets_them():
    assert list(_delta([["k", "int64"], ["b", "string"]], [["a", "string"], ["k", "int64"], ["b", "string"]])) == [
        "k", "b", "a"]


def test_the_columns_the_mirror_has_keep_their_order():
    """A file leaving the table does not move the columns of the ones that stay."""
    shapes = [[["a", "string"], ["k", "int64"]], [["k", "int64"], ["b", "string"], ["c", "date"]]]
    assert list(_delta(*shapes, first=["k", "b", "gone", "a"])) == ["k", "b", "a", "c"]


@pytest.mark.parametrize("one, other, delta, iceberg", [
    ("int8", "int16", "short", "int"),
    ("int16", "int64", "long", "long"),
    ("int32", "int64", "long", "long"),
    ("uint8", "int8", "short", "int"),
    ("float32", "float64", "double", "double"),
    ("decimal(5,1)", "decimal(12,1)", "decimal(12,1)", "decimal(12,1)"),
    ("null", "int32", "integer", "int"),
    ("null", "string", "string", "string"),
    ("timestamp(ms)", "timestamp(us)", "timestamp_ntz", "timestamp"),
    ("string", "string", "string", "string"),
])
def test_two_files_that_differ_are_read_as_the_wider(one, other, delta, iceberg):
    for shapes in ([[["v", one]], [["v", other]]], [[["v", other]], [["v", one]]]):
        assert _delta(*shapes) == {"v": delta}
        assert _iceberg_types(*shapes) == {"v": iceberg}


@pytest.mark.parametrize("one, other", [
    ("int64", "float64"),               # a double does not hold every whole number of 64 bits
    ("int32", "float64"),
    ("int64", "string"),
    ("decimal(12,2)", "decimal(12,3)"),  # another scale
    ("decimal(12,2)", "int64"),
    ("date", "timestamp(us)"),
    ("timestamp(us)", "timestamptz(us)"),
    ("timestamp(us)", "timestamp(ns)"),  # one of the two cannot be held at all
    ("string", "binary"),
    ("bool", "int8"),
    ("int64", ["list", "int64"]),
    (["list", "int64"], ["struct", [["a", "int64"]]]),
])
def test_two_files_that_differ_otherwise_leave_the_column_out(one, other):
    """No reader is left to turn one into the other: the column is not in
    the schema, the others are, and the reason is said."""
    for shapes in ([[["k", "int64"], ["v", one]], [["k", "int64"], ["v", other]]],
                   [[["k", "int64"], ["v", other]], [["k", "int64"], ["v", one]]]):
        for fmt in (DELTA, ICEBERG):
            columns = described(fmt, shapes)
            assert list(mirror_schema.left_out(columns)) == ["v"]
            assert [f["name"] for f in mirror_schema.delta_schema(columns)["fields"]] == ["k"]


def test_the_reason_names_both_kinds():
    columns = described(DELTA, [[["v", "int64"]], [["v", "string"]]])
    assert mirror_schema.left_out(columns) == {"v": "long in one file and string in another"}


def test_a_third_file_does_not_bring_a_column_back():
    shapes = [[["v", "int64"]], [["v", "string"]], [["v", "int64"]]]
    assert _delta(*shapes) == {} and _iceberg_types(*shapes) == {}


def test_a_column_spelled_in_two_ways_is_left_out():
    """A read takes ``ID`` and ``id`` for one column.  A reader of a mirror
    that tells them apart would find it in some files and NULL in the rest."""
    columns = described(DELTA, [[["ID", "int64"], ["v", "string"]], [["id", "int64"], ["v", "string"]]])
    assert [f["name"] for f in mirror_schema.delta_schema(columns)["fields"]] == ["v"]
    assert mirror_schema.left_out(columns) == {"ID": "spelled 'ID' in one file and 'id' in another"}

    twice_in_one = described(ICEBERG, [[["Id", "int64"], ["iD", "int64"], ["v", "string"]]])
    assert list(mirror_schema.left_out(twice_in_one)) == ["Id"]


def test_the_fields_of_a_struct_are_put_together_like_columns():
    one = [["st", ["struct", [["a", "int32"], ["t", "string"]]]]]
    other = [["st", ["struct", [["a", "int64"], ["extra", "date"], ["t", "int64"]]]]]
    columns = described(DELTA, [one, other])

    assert _delta(one, other) == {"st": {"type": "struct", "fields": [
        {"name": "a", "type": "long", "nullable": True, "metadata": {}},
        {"name": "extra", "type": "date", "nullable": True, "metadata": {}}]}}
    assert mirror_schema.left_out(columns) == {"st.t": "string in one file and long in another"}


def test_a_struct_with_no_field_left_and_a_list_of_what_has_no_type():
    shape = [["k", "int64"], ["st", ["struct", [["took", "?duration[us]"]]]], ["times", ["list", "timestamp(ns)"]],
             ["nested", ["list", ["struct", [["ok", "int8"], ["no", "?time64[ns]"]]]]]]
    columns = described(DELTA, [shape])

    assert list(_delta(shape)) == ["k", "nested"]
    assert _delta(shape)["nested"]["elementType"]["fields"] == [
        {"name": "ok", "type": "byte", "nullable": True, "metadata": {}}]
    left = mirror_schema.left_out(columns)
    assert sorted(left) == ["nested[].no", "st", "times"]
    assert "its elements" in left["times"] and "none of its fields" in left["st"]


def test_the_elements_of_a_list_widen_like_a_column():
    assert _delta([["l", ["list", "int32"]]], [["l", ["list", "int64"]]]) == {
        "l": {"type": "array", "elementType": "long", "containsNull": True}}
    assert _delta([["l", ["list", "int32"]]], [["l", ["list", "string"]]]) == {}


# ---------------------------------------------------------------------------
# The numbers of an Iceberg schema's fields
# ---------------------------------------------------------------------------

TABLE = [["k", "int64"], ["tags", ["list", "int64"]], ["st", ["struct", [["a", "int32"], ["t", "string"]]]],
         ["m", ["map", "string", "float32"]], ["v", "string"]]


def _numbers(fields) -> dict:
    """``path -> number`` of every field of a schema."""
    out = {}

    def walk(kind, path):
        if isinstance(kind, dict):
            if kind["type"] == "struct":
                for field in kind["fields"]:
                    out[f"{path}{field['name']}"] = field["id"]
                    walk(field["type"], f"{path}{field['name']}.")
            elif kind["type"] == "list":
                out[f"{path}element"] = kind["element-id"]
                walk(kind["element"], f"{path}element.")
            elif kind["type"] == "map":
                out[f"{path}key"], out[f"{path}value"] = kind["key-id"], kind["value-id"]
                walk(kind["value"], f"{path}value.")

    walk({"type": "struct", "fields": fields}, "")
    return out


def test_every_field_of_an_iceberg_schema_has_a_number_of_its_own():
    fields, last = _iceberg(TABLE)

    numbers = _numbers(fields)
    assert numbers == {"k": 1, "tags": 2, "tags.element": 3, "st": 4, "st.a": 5, "st.t": 6,
                       "m": 7, "m.key": 8, "m.value": 9, "v": 10}
    assert last == 10 and sorted(numbers.values()) == list(range(1, 11))
    assert all(field["required"] is False for field in fields)


def test_a_column_keeps_its_number_from_one_version_to_the_next():
    fields, last = _iceberg(TABLE)
    before = {"type": "struct", "schema-id": 0, "fields": fields}
    fewer = [["v", "string"], ["st", ["struct", [["t", "string"], ["a", "int32"]]]], ["k", "int64"]]

    again, last_again = _iceberg(fewer, before=before, last_id=last)

    assert _numbers(again) == {"v": 10, "st": 4, "st.t": 6, "st.a": 5, "k": 1}
    assert last_again == last, "no number is given for a column the table had"


def test_a_new_column_is_given_a_number_never_used_before():
    fields, last = _iceberg(TABLE)
    before = {"type": "struct", "schema-id": 0, "fields": fields[:2]}       # a version that had lost columns

    again, last_again = _iceberg([["k", "int64"], ["new", "date"], ["st", ["struct", [["z", "bool"]]]]],
                                 before=before, last_id=last)

    numbers = _numbers(again)
    assert numbers["k"] == 1
    assert sorted(n for path, n in numbers.items() if path != "k") == [11, 12, 13] and last_again == 13, (
        "above the highest the table ever gave, not the highest it has now")


def test_what_iceberg_lets_a_column_become_keeps_its_number():
    before = {"type": "struct", "schema-id": 0, "fields": [
        {"id": 1, "name": "n", "required": False, "type": "int"},
        {"id": 2, "name": "x", "required": False, "type": "float"},
        {"id": 3, "name": "d", "required": False, "type": "decimal(5,1)"},
        {"id": 4, "name": "l", "required": False,
         "type": {"type": "list", "element-id": 5, "element": "int", "element-required": False}}]}

    fields, last = _iceberg([["n", "int64"], ["x", "float64"], ["d", "decimal(12,1)"], ["l", ["list", "int64"]]],
                            before=before, last_id=5)

    assert _numbers(fields) == {"n": 1, "x": 2, "d": 3, "l": 4, "l.element": 5} and last == 5
    assert [f["type"] for f in fields[:3]] == ["long", "double", "decimal(12,1)"]


@pytest.mark.parametrize("now", ["string", "int32", "decimal(12,2)", ["list", "int64"], ["struct", [["a", "int64"]]]])
def test_a_column_that_comes_back_as_something_else_is_another_column(now):
    """A reader that knew the table takes field 1 for what it was."""
    before = {"type": "struct", "schema-id": 0, "fields": [
        {"id": 1, "name": "v", "required": False, "type": "long"},
        {"id": 2, "name": "k", "required": False, "type": "long"}]}

    fields, last = _iceberg([["v", now], ["k", "int64"]], before=before, last_id=2)

    numbers = _numbers(fields)
    assert numbers["k"] == 2 and numbers["v"] == 3 and last >= 3


def test_what_changes_inside_a_column_changes_inside_it():
    fields, last = _iceberg([["st", ["struct", [["a", "int64"], ["t", "string"]]]], ["l", ["list", "string"]]])
    before = {"type": "struct", "schema-id": 0, "fields": fields}

    again, last_again = _iceberg(
        [["st", ["struct", [["a", "string"], ["t", "string"]]]], ["l", ["list", "int64"]]], before=before, last_id=last)

    was, now = _numbers(fields), _numbers(again)
    assert (now["st"], now["st.t"], now["l"]) == (was["st"], was["st.t"], was["l"])
    assert now["st.a"] > last and now["l.element"] > last and now["st.a"] != now["l.element"]


# ---------------------------------------------------------------------------
# The names a reader finds the fields under
# ---------------------------------------------------------------------------

def _mapped(mapping, under="") -> dict:
    out = {}
    for entry in mapping:
        (name,) = entry["names"]
        out[f"{under}{name}"] = entry["field-id"]
        out.update(_mapped(entry.get("fields") or [], f"{under}{name}."))
    return out


def test_the_mapping_names_every_field_by_its_number():
    fields, last = _iceberg(TABLE)

    mapping, last_after = mirror_schema.iceberg_name_mapping(fields, [TABLE], None, last)

    assert _mapped(mapping) == _numbers(fields) and last_after == last
    json.dumps(mapping)


def test_the_mapping_names_what_the_schema_leaves_out_under_numbers_of_its_own():
    """Iceberg lets a mapping pass over a column the schema does not have;
    pyiceberg refuses a file with a column its mapping does not name."""
    shapes = [[["k", "int64"], ["u", "uint32"], ["v", "string"], ["st", ["struct", [["a", "int64"], ["n", "uint64"]]]]],
              [["k", "int64"], ["v", ["list", "timestamp(ns)"]]]]
    fields, last = _iceberg(*shapes)
    assert _numbers(fields) == {"k": 1, "st": 2, "st.a": 3}

    mapping, last_after = mirror_schema.iceberg_name_mapping(fields, shapes, None, last)

    mapped = _mapped(mapping)
    assert {path: mapped[path] for path in ("k", "st", "st.a")} == {"k": 1, "st": 2, "st.a": 3}
    spare = {path: number for path, number in mapped.items() if path not in ("k", "st", "st.a")}
    assert sorted(spare) == ["st.n", "u", "v", "v.element"]
    assert sorted(spare.values()) == [4, 5, 6, 7] and last_after == 7, "no number of the schema, and counted"


def test_the_names_the_schema_leaves_out_keep_their_numbers_too():
    shapes = [[["k", "int64"], ["u", "uint32"]]]
    fields, last = _iceberg(*shapes)
    mapping, last = mirror_schema.iceberg_name_mapping(fields, shapes, None, last)
    assert _mapped(mapping) == {"k": 1, "u": 2}

    more = [[["k", "int64"], ["u", "uint32"], ["w", "string"]]]
    fields_again, last_again = _iceberg(*more, before={"type": "struct", "fields": fields}, last_id=last)
    mapping_again, last_again = mirror_schema.iceberg_name_mapping(fields_again, more, mapping, last_again)

    assert _mapped(mapping_again) == {"k": 1, "u": 2, "w": 3} and last_again == 3


def test_a_number_the_schema_has_taken_is_not_given_to_another_name():
    """A mapping of a version before may name a column by a number the schema
    has since given to another."""
    fields = [{"id": 2, "name": "k", "required": False, "type": "long"}]
    stale = [{"field-id": 2, "names": ["u"]}, {"field-id": 9, "names": ["k"]}]

    mapping, last = mirror_schema.iceberg_name_mapping(fields, [[["k", "int64"], ["u", "uint32"]]], stale, 9)

    assert _mapped(mapping) == {"k": 2, "u": 10} and last == 10

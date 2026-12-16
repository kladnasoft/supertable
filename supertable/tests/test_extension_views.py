"""Arrow views store long values outside the inline record."""
import pyarrow as pa
import pytest

from supertable.data_writer import _as_a_frame

pytestmark = pytest.mark.skipif(not hasattr(pa, "opaque") or not hasattr(pa, "string_view"),
                                reason="Arrow view and opaque types required")


def wrap(a):
    return pa.ExtensionArray.from_storage(pa.opaque(a.type, "view", "tests"), a)


@pytest.mark.parametrize("binary", [False, True])
@pytest.mark.parametrize("kind", ["top", "dictionary", "struct", "list", "map"])
def test_long_view_storage(binary, kind):
    text = ["discard", "more than twelve characters", None, "π" * 50]
    if binary:
        text = [x.encode() if x else None for x in text]
    plain = pa.array(text, pa.binary_view() if binary else pa.string_view())
    wrapped = wrap(plain)
    want = text[1:]
    if kind == "dictionary":
        wrapped = pa.DictionaryArray.from_arrays(pa.array([0, 1, None, 3], pa.int8()), wrapped)
    elif kind == "struct":
        wrapped = pa.StructArray.from_arrays([wrapped], names=["s"])
        want = [{"s": x} for x in want]
    elif kind == "list":
        wrapped = pa.ListArray.from_arrays([0, 1, 2, 3, 4], wrapped)
        want = [[x] for x in want]
    elif kind == "map":
        wrapped = pa.MapArray.from_arrays([0, 1, 2, 3, 4], ["k"] * 4, wrapped)
        want = [[{"key": "k", "value": x}] for x in want]
    table = pa.table({"c": pa.chunked_array([wrapped.slice(1, 2), wrapped.slice(3)])})
    assert _as_a_frame(table)["c"].to_list() == want


def test_list_view_of_extension_map_refuses_before_arrow_cast():
    values = wrap(pa.array([None], pa.map_(pa.string(), pa.int64())))
    array = pa.ListViewArray.from_arrays([0], [1], values)
    with pytest.raises(ValueError, match="Unsupported Arrow container"):
        _as_a_frame(pa.table({"c": array}))

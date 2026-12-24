"""The kinds of leaves a table's statistics have are counted in Python for a
small frame and by polars for a large one.  Both are the same count: a write
is taken or refused by it."""
import random

import polars
import pytest

from supertable import column_types
from supertable.processing import STATS_SCHEMA


def _statistics(seed: int, rows: int, without: tuple = ()) -> polars.DataFrame:
    pick = random.Random(seed)
    columns = {
        "file_path": [f"data_{pick.randrange(1 + rows // 3)}.parquet" for _ in range(rows)],
        "column_name": [pick.choice(["a", "A", "s.a", "", "ä", "b b"]) for _ in range(rows)],
        "physical_type": [pick.choice(["INT64", "BYTE_ARRAY", "", None]) for _ in range(rows)],
        "logical_type": [pick.choice(["String", "", None]) for _ in range(rows)],
        "exact_type": [pick.choice(["int64", 'int64 in ["s","a"]', "", None]) for _ in range(rows)],
        "min_bigint": [pick.choice([None, None, 0, -5, 2 ** 62]) for _ in range(rows)],
    }
    return polars.DataFrame(
        {name: values for name, values in columns.items() if name not in without},
        schema={name: STATS_SCHEMA[name] for name in columns if name not in without})


@pytest.mark.parametrize("without", [(), ("exact_type",), ("min_bigint",), ("exact_type", "min_bigint", "logical_type")],
                         ids=["all columns", "no exact type", "no whole bounds", "an old artifact"])
@pytest.mark.parametrize("rows", [0, 1, 7, 400])
def test_both_ways_count_the_same(monkeypatch, rows, without):
    for seed in range(5):
        frame = _statistics(seed, rows, without)
        assert frame.height <= column_types._KINDS_COUNTED_HERE
        files, here = column_types._Held._kinds_recorded(frame)
        with monkeypatch.context() as patched:
            patched.setattr(column_types, "_KINDS_COUNTED_HERE", -1)
            files_by_polars, by_polars = column_types._Held._kinds_recorded(frame)
        assert files == files_by_polars == len(set(frame["file_path"].to_list()))
        assert len(here) == len(by_polars) == len(set(here))
        assert set(here) == set(by_polars)
        assert all(type(value) in (str, bool, type(None)) for leaf in here for value in leaf)


def test_a_small_frame_is_not_handed_to_polars(monkeypatch):
    def lazy(self):
        raise AssertionError("a small frame was handed to polars")

    monkeypatch.setattr(polars.DataFrame, "lazy", lazy)
    files, kinds = column_types._Held._kinds_recorded(_statistics(1, 50))
    assert files and kinds

"""Regression cases for the writer and file-pruning correctness audit."""

from __future__ import annotations

import dataclasses
from decimal import Decimal
import io
import math
import uuid

import duckdb
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from supertable import data_writer, processing
from supertable.data_reader import DataReader, engine
from supertable.data_writer import DataWriter, _as_a_frame
from supertable.rbac.role_manager import RoleManager
from supertable.processing import VersionNotComparable
from supertable.simple_table import SimpleTable
from supertable.super_table import SuperTable


ORG = "kladna-soft"
ROLE = "superadmin"
TABLE = "facts"


@pytest.fixture
def lake():
    name = f"write_audit_{uuid.uuid4().hex[:8]}"
    supertable = SuperTable(name, ORG)
    return supertable, DataWriter(super_name=name, organization=ORG)


def _write(lake, frame, keys=(), **kwargs):
    return lake[1].write(
        role_name=ROLE, simple_name=TABLE, data=frame, overwrite_columns=list(keys), **kwargs,
    )


def _read(lake, query, **kwargs):
    frame, status, message = DataReader(
        super_name=lake[0].super_name, organization=ORG, query=query,
    ).execute(role_name=ROLE, engine=engine.DUCKDB, **kwargs)
    assert str(status).split(".")[-1] == "OK", message
    return frame


@pytest.mark.parametrize("as_input", [
    lambda table: table.to_batches(),
    lambda table: iter(table.to_batches()),
    lambda table: [table],
    lambda table: table.to_reader(),
    lambda table: duckdb.connect(config={"threads": 2}).from_arrow(table),
])
def test_b11_null_arrow_map_survives_each_input_shape(as_input):
    table = pa.table({"m": pa.array([[("x", 1)], [], None], pa.map_(pa.string(), pa.int64()))})
    assert _as_a_frame(as_input(table)).get_column("m").is_null().to_list() == [False, False, True]


def test_b11_dictionary_encoded_null_map_remains_null():
    maps = pa.array([[("x", 1)], None, []], pa.map_(pa.string(), pa.int64()))
    column = pa.DictionaryArray.from_arrays(pa.array([0, 1, 2]), maps)
    assert _as_a_frame(pa.table({"m": column})).get_column("m").is_null().to_list() == [False, True, False]


def test_b11_an_empty_arrow_table_must_match_the_other_input_schemas(lake):
    rows = pa.table({"k": [1]})
    empty_with_other_columns = pa.table({"other": pa.array([], type=pa.int64())})

    with pytest.raises(ValueError, match="share one schema"):
        _write(lake, [rows, empty_with_other_columns])
    assert not lake[1].catalog.leaf_exists(ORG, lake[0].super_name, TABLE)

    _write(lake, [rows.slice(0, 0), rows, rows.slice(0, 0)])
    assert _read(lake, "SELECT k FROM facts").rows() == [(1,)]


def test_b12_objects_are_refused_before_arrow_export():
    column = pl.Series("payload", [uuid.UUID(int=1)], dtype=pl.Object)
    with pytest.raises(ValueError, match="payload"):
        _as_a_frame(column.to_frame())


@pytest.mark.parametrize("kind,value", [
    (pa.timestamp("s"), (2**63 - 1) // 1_000 + 1),
    (pa.duration("s"), -((2**63 - 1) // 1_000) - 1),
    (pa.time64("us"), 86_400_000_000),
    (pa.time32("ms"), -1),
])
def test_b31_b35_arrow_conversion_refuses_out_of_range_values(kind, value):
    table = pa.table({"payload": pa.array([value], kind)})
    with pytest.raises(ValueError, match="payload"):
        _as_a_frame(table.to_reader())


def test_b35_arrow_time_under_a_null_list_has_no_value_to_validate():
    values = pa.array([-1, 1], pa.time32("ms"))
    times = pa.ListArray.from_arrays(
        pa.array([0, 1, 2]), values, mask=pa.array([True, False]),
    )
    frame = _as_a_frame(pa.table({"t": times}))
    assert frame["t"].is_null().to_list() == [True, False]


@pytest.mark.parametrize("column", [
    pl.Series("payload", [1], dtype=pl.Int64).cast(pl.Datetime("ns", "UTC")),
    pl.Series("payload", [2**63 - 1], dtype=pl.Int64).cast(pl.Datetime("us")),
    pl.Series("payload", [2**63 - 2], dtype=pl.Int64).cast(pl.Datetime("ms")),
    pl.Series("payload", [-2**63, 1 - 2**63], dtype=pl.Int64).cast(pl.Datetime("us")),
])
def test_b05_b37_storing_a_changed_instant_is_refused(lake, column):
    with pytest.raises(ValueError, match="payload"):
        _write(lake, column.to_frame())
    assert not lake[1].catalog.leaf_exists(ORG, lake[0].super_name, TABLE)


def test_b13_conflicting_struct_fields_are_refused(lake):
    kind = pa.list_(pa.struct([("id", pa.int64()), ("ID", pa.int64())]))
    frame = pa.table({"payload": pa.array([[{"id": 1, "ID": 3}]], kind)})
    with pytest.raises(ValueError, match="payload"):
        _write(lake, frame)


def test_b32_stored_column_names_are_distinct(lake):
    _write(lake, pl.DataFrame({"k": [1], " tricky ": [12], "tricky": [4]}))
    result = _read(lake, 'SELECT " tricky ", tricky FROM facts')
    assert result.rows() == [(12, 4)]
    assert _read(lake, "SELECT * FROM facts").columns == ["k", " tricky ", "tricky"]


def test_b34_unicode_lookalike_is_distinct_from_the_system_column(lake):
    _write(lake, pl.DataFrame({"k": [1], "__rowİd__": [9]}))
    assert _read(lake, 'SELECT "__rowİd__" FROM facts').rows() == [(9,)]
    assert _read(lake, "SELECT * FROM facts").columns == ["k", "__rowİd__"]


@pytest.mark.parametrize("frame", [
    pl.DataFrame({"__rowid__": [1, 2]}),
    pl.Series("__timestamp__", [1], dtype=pl.Int64).cast(pl.Time).to_frame(),
])
def test_b33_system_columns_only_are_an_empty_write(lake, frame):
    assert _write(lake, frame) == (0, 0, 0, 0)
    assert not lake[1].catalog.leaf_exists(ORG, lake[0].super_name, TABLE)


def test_b36_pattern_columns_align_literally():
    frame = pl.DataFrame({"value": [1], "^value$": [75], "*": [13]})
    target = {"^value$": pl.Int64, "value": pl.Int64, "*": pl.Int64}
    assert processing._align_to_schema(frame, target).rows() == [(75, 1, 13)]


@pytest.mark.parametrize("use_probe", [False, True])
def test_b36_pattern_keys_and_versions_are_literal(lake, monkeypatch, use_probe):
    monkeypatch.setattr(processing, "settings", dataclasses.replace(
        processing.settings, SUPERTABLE_DUCKDB_WRITE_PROBE=use_probe,
    ))
    _write(lake, pl.DataFrame({"*": [1, 2], "^value$": [10, 20], "value": [900, 901],
                              "__st_literal__": [7, 8]}))
    stale = pl.DataFrame({"*": [1], "^value$": [9], "value": [999], "__st_literal__": [12]})
    assert _write(lake, stale, ["*"], newer_than="^value$") == (4, 0, 0, 0)
    newer = stale.with_columns(pl.lit(11, dtype=pl.Int64).alias("^value$"))
    assert _write(lake, newer, ["*"], newer_than="^value$") == (4, 1, 1, 1)
    assert _read(lake, 'SELECT "^value$", value, __st_literal__ FROM facts WHERE "*" = 1').rows() == [
        (11, 999, 12)
    ]
    assert _write(lake, pl.DataFrame({"^value$": [11]}), ["^value$"], delete_only=True) == (1, 0, 0, 1)
    assert _read(lake, 'SELECT "*" FROM facts').rows() == [(2,)]


@pytest.mark.parametrize("incoming_kind", [pl.String, pl.Categorical])
def test_b04_enum_versions_follow_the_table_order_for_text_input(lake, incoming_kind):
    _write(lake, pl.DataFrame({"k": [1, 1], "v": pl.Series(["b", "a"], dtype=pl.Enum(["b", "a"]))}))
    incoming = pl.DataFrame({"k": [1], "v": pl.Series(["b"], dtype=incoming_kind)})
    assert _write(lake, incoming, ["k"], newer_than="v") == (2, 0, 0, 0)
    assert _read(lake, "SELECT v FROM facts ORDER BY v").get_column("v").to_list() == ["a", "b"]


@pytest.mark.parametrize("probe", [False, True])
@pytest.mark.parametrize("kind", [pl.String, pl.Enum(["b", "a"])])
def test_n02_version_order_survives_alternating_writers(lake, monkeypatch, probe, kind):
    monkeypatch.setattr(processing, "settings", dataclasses.replace(
        processing.settings, SUPERTABLE_DUCKDB_WRITE_PROBE=probe,
    ))
    enum = pl.Enum(["b", "a"])
    if kind == enum:
        old, fresh = "b", "a"
        alternate = pl.String
    else:
        old, fresh = "a", "b"
        alternate = enum
    _write(lake, pl.DataFrame({"k": [1], "v": pl.Series([old], dtype=kind)}))
    incoming = pl.DataFrame({"k": [1], "v": pl.Series([fresh], dtype=alternate)})
    assert _write(lake, incoming, ["k"], newer_than="v") == (2, 1, 1, 1)
    # A new writer and a differently cased column name still see the order
    # of the commit, even though its stored version has the other type.
    writer = DataWriter(lake[0].super_name, ORG)
    stale = pl.DataFrame({"k": [1], "V": pl.Series([old], dtype=kind)})
    assert _write((lake[0], writer), stale, ["k"], newer_than="V") == (2, 0, 0, 0)
    assert _read(lake, "SELECT v FROM facts").rows() == [(fresh,)]


def test_n02_values_without_an_enum_rank_are_refused(lake):
    enum = pl.Enum(["b", "a"])
    _write(lake, pl.DataFrame({"k": [1], "v": pl.Series(["b"], dtype=enum)}))
    with pytest.raises(VersionNotComparable, match="category") as raised:
        _write(lake, pl.DataFrame({"k": [1], "v": ["legacy"]}), ["k"], newer_than="v")
    assert "legacy" not in str(raised.value)


@pytest.mark.parametrize("probe", [False, True])
@pytest.mark.parametrize("compact", [False, True])
@pytest.mark.parametrize("original", [pl.String, pl.Categorical, pl.Enum(["b", "a"])])
def test_plain_appends_preserve_version_order_before_the_first_update(lake, monkeypatch, probe, compact, original):
    monkeypatch.setattr(processing, "settings", dataclasses.replace(
        processing.settings, SUPERTABLE_DUCKDB_WRITE_PROBE=probe,
    ))
    if isinstance(original, pl.Enum):
        live, older, alternate = "a", "b", pl.String
    else:
        live, older, alternate = "b", "a", pl.Enum(["b", "a"])
    _write(lake, pl.DataFrame({"k": [1], "v": pl.Series([live], dtype=original)}))
    stale = pl.DataFrame({"k": [1], "v": pl.Series([older], dtype=original)})
    assert _write(lake, stale, ["k"], newer_than="v") == (2, 0, 0, 0)
    _write(lake, pl.DataFrame({"k": [2], "v": pl.Series([live], dtype=alternate)}))
    if compact:
        lake[1].compact(ROLE, TABLE, small_only=False)
    assert _write(lake, stale, ["k"], newer_than="v") == (2, 0, 0, 0)
    assert _read(lake, "SELECT k, v FROM facts ORDER BY k").rows() == [(1, live), (2, live)]


def test_compaction_keeps_the_order_of_an_older_enum_schema(lake):
    enum = pl.Enum(["b", "a"])
    for key in (1, 2):
        _write(lake, pl.DataFrame({"k": [key], "v": pl.Series(["a"], dtype=enum)}))
    catalog = lake[1].catalog
    name = lake[0].super_name
    leaf = catalog.get_leaf(ORG, name, TABLE)
    legacy = dict(leaf["payload"])
    legacy.pop("version_orders", None)
    catalog.set_leaf_payload_cas(ORG, name, TABLE, legacy, leaf["path"])

    lake[1].compact(ROLE, TABLE, small_only=False)

    # The order is the Enum's, recorded or said by the schema: a text "b" is older than the live "a".
    payload = catalog.get_leaf(ORG, name, TABLE)["payload"]
    assert (payload.get("version_orders") or {}).get("v", ["b", "a"]) == ["b", "a"]
    assert _write(lake, pl.DataFrame({"k": [1], "v": ["b"]}), ["k"], newer_than="v") == (2, 0, 0, 0)


def test_categorical_versions_compare_as_text(lake):
    _write(lake, pl.DataFrame({"k": [1, 1], "v": pl.Series(["v20", "v100"], dtype=pl.Categorical)}))
    older = pl.DataFrame({"k": [1], "v": pl.Series(["v100"], dtype=pl.Categorical)})
    assert _write(lake, older, ["k"], newer_than="v") == (2, 0, 0, 0)


def test_enum_versions_can_add_categories_and_keep_existing_order(lake):
    def frame(key, value, categories):
        return pl.DataFrame({"k": [key], "v": pl.Series([value], dtype=pl.Enum(categories))})

    _write(lake, frame(1, "b", ["b", "a"]))
    assert _write(lake, frame(1, "c", ["b", "c", "a"]), ["k"], newer_than="v")[2:] == (1, 1)
    assert _write(lake, pl.DataFrame({"k": [2], "v": ["c"]}), ["k"], newer_than="v")[2:] == (1, 0)
    with pytest.raises(VersionNotComparable, match="incompatible Enum category order"):
        _write(lake, frame(1, "b", ["a", "c", "b"]), ["k"], newer_than="v")
    assert _read(lake, "SELECT k, v FROM facts ORDER BY k").rows() == [(1, "c"), (2, "c")]


def test_b17_float16_nan_is_the_greatest_version(lake):
    _write(lake, pl.DataFrame({"k": [1, 1], "v": pl.Series([0.0, float("nan")], dtype=pl.Float16)}))
    incoming = pl.DataFrame({"k": [1], "v": pl.Series([1.0], dtype=pl.Float16)})
    assert _write(lake, incoming, ["k"], newer_than="v") == (2, 0, 0, 0)


@pytest.mark.parametrize("kind", [pl.Time, pl.Datetime("ns", "UTC")])
def test_b05_b15_displayed_time_key_names_all_legacy_rows(lake, monkeypatch, kind):
    with monkeypatch.context() as legacy:
        legacy.setattr(data_writer, "_refuse_instants_no_read_returns", lambda _frame: None, raising=False)
        legacy.setattr(data_writer, "_refuse_times_finer_than_a_microsecond", lambda _frame: None)
        _write(lake, pl.DataFrame({
            "t": pl.Series([0, 1, 999, 1_000], dtype=pl.Int64).cast(kind),
            "k": [0, 1, 2, 3],
        }))
    exact = pl.Series("t", [1], dtype=pl.Int64).cast(kind).to_frame()
    shown = pl.Series("t", [0], dtype=pl.Int64).cast(kind).to_frame()
    assert _write(lake, exact, ["t"], delete_only=True) == (1, 0, 0, 1)
    assert _write(lake, shown, ["t"], delete_only=True) == (1, 0, 0, 2)
    assert _read(lake, "SELECT k FROM facts").rows() == [(3,)]


@pytest.mark.parametrize("use_probe", [False, True])
def test_b15_mixed_precision_is_chosen_for_each_key_column(lake, monkeypatch, use_probe):
    monkeypatch.setattr(processing, "settings", dataclasses.replace(
        processing.settings, SUPERTABLE_DUCKDB_WRITE_PROBE=use_probe,
    ))
    with monkeypatch.context() as legacy:
        legacy.setattr(data_writer, "_refuse_times_finer_than_a_microsecond", lambda _frame: None)
        _write(lake, pl.DataFrame({"a": [1, 0, 3], "b": [7, 7, 8], "p": [1, 2, 3]}).with_columns(
            pl.col("a", "b").cast(pl.Time)))
    keys = pl.DataFrame({"a": [0], "b": [7]}).cast(pl.Time)
    assert _write(lake, keys, ["a", "b"], delete_only=True) == (2, 0, 0, 2)
    assert _read(lake, "SELECT p FROM facts").rows() == [(3,)]


def test_b05_nested_keys_compare_the_legacy_instant_as_read(lake, monkeypatch):
    physical = pl.List(pl.Struct({"^stamp$": pl.Int64}))
    logical = pl.List(pl.Struct({"^stamp$": pl.Datetime("ns", "UTC")}))

    def keys(*values):
        return pl.Series("t", [[{"^stamp$": value}] for value in values], dtype=physical).cast(logical)

    with monkeypatch.context() as legacy:
        legacy.setattr(data_writer, "_refuse_instants_no_read_returns", lambda _frame: None, raising=False)
        _write(lake, pl.DataFrame({"t": keys(-1, -999, -1_000), "v": [2, 10, 11]}))
    incoming = pl.DataFrame({"t": keys(0), "v": [9]})
    assert _write(lake, incoming, ["t"], newer_than="v") == (2, 0, 0, 0)
    assert _write(lake, keys(0).to_frame(), ["t"], delete_only=True) == (1, 0, 0, 2)
    assert _read(lake, "SELECT v FROM facts").rows() == [(11,)]


def test_b05_learning_the_timestamp_type_keeps_a_legacy_upper_bound_safe(lake, monkeypatch):
    kind = pl.Datetime("ns", "UTC")
    frame = pl.DataFrame({"t": pl.Series([-2001, -1000], dtype=pl.Int64).cast(kind), "k": [1, 2]})
    actual_bounds = processing._nanosecond_bounds

    def old_bounds(stat):
        bounds = actual_bounds(stat)
        if bounds is None or bounds[-1]:
            return bounds
        low, high, low_exact, high_exact = bounds
        return low, high - processing._TIMESTAMP_BOUND_SLACK, low_exact, high_exact

    # A legacy sidecar kept floored bounds even after a later write filled
    # in the physical type from a scan.
    with monkeypatch.context() as legacy:
        legacy.setattr(processing, "_nanosecond_bounds", old_bounds)
        legacy.setattr(data_writer, "_refuse_instants_no_read_returns", lambda _: None)
        _write(lake, frame.head(1))
        _write(lake, frame.tail(1))

    first = frame.tail(1).select("t")
    second = pl.Series("t", [-2000], dtype=pl.Int64).cast(kind).to_frame()
    assert _write(lake, first, ["t"], delete_only=True)[-1] == 1
    assert _read(lake, "SELECT k FROM facts").rows() == [(1,)]
    assert _write(lake, second, ["t"], delete_only=True)[-1] == 1
    assert _read(lake, "SELECT k FROM facts").is_empty()


def test_b26_nan_input_has_no_finite_key_range():
    assert processing.probe_ranges_from_df(pl.DataFrame({"k": [1.0, float("nan")]}), ["k"]) == {"k": None}


def _replace_statistics(lake, snapshot, stats):
    buf = io.BytesIO()
    stats.write_parquet(buf)
    lake[0].storage.write_bytes(snapshot["stats_file"], buf.getvalue())
    processing._STATS_CACHE.clear()
    processing.forget_stats_derived()


@pytest.mark.parametrize("column", ["plain", "payload.key", "payload"])
def test_n12_n13_an_append_preserves_legacy_pruning(lake, monkeypatch, column):
    from supertable.engine import data_estimator

    def frame(key):
        payload = [{"key": 10}] if column == "payload" else [10]
        return pl.DataFrame({"k": [key], column: payload})

    for key in range(5):
        _write(lake, frame(key))
    snapshot, path = SimpleTable(lake[0], TABLE).get_simple_table_snapshot()
    for field in ("column_names_checked_at", "files_with_unchecked_column_names"):
        snapshot.pop(field, None)
    stats = processing.load_stats(snapshot["stats_file"], allow_cache=False)
    _replace_statistics(lake, snapshot, stats.drop("exact_type"))
    lake[1].catalog.set_leaf_payload_cas(ORG, lake[0].super_name, TABLE, snapshot, path)

    kept = []
    real_prune = data_estimator.prune_files_by_predicates

    def record(*args, **kwargs):
        survivors = real_prune(*args, **kwargs)
        kept.append(len(survivors))
        return survivors

    monkeypatch.setattr(data_estimator, "prune_files_by_predicates", record)
    assert _read(lake, "SELECT k FROM facts WHERE k = 1").rows() == [(1,)]
    _write(lake, frame(5))
    assert _read(lake, "SELECT k FROM facts WHERE k = 1").rows() == [(1,)]
    # One current file still contributes its known physical layout when the
    # old sidecar cannot distinguish a dotted column from a nested leaf.
    assert kept == [1, 1 if column == "plain" else 2]


@pytest.mark.parametrize("use_probe", [False, True], ids=["join", "probe"])
@pytest.mark.parametrize("damage", ["intact", "group_missing", "key_missing", "conflicting_counts"])
def test_b41_keyed_writes_keep_files_with_incomplete_group_coverage(lake, monkeypatch, use_probe, damage):
    monkeypatch.setattr(processing, "settings", dataclasses.replace(
        processing.settings, SUPERTABLE_DUCKDB_WRITE_PROBE=use_probe,
    ))
    rows = 130_000
    keys = pl.Series(range(rows), dtype=pl.Int64)
    _write(lake, pl.DataFrame({"k": keys, "p": keys}))
    _write(lake, pl.DataFrame({"k": [-5], "p": [-5]}))
    snapshot, _ = SimpleTable(lake[0], TABLE).get_simple_table_snapshot()
    target_file = next(r["file"] for r in snapshot["resources"] if r["rows"] == rows)
    stored = processing.load_stats(snapshot["stats_file"], allow_cache=False)
    target = pl.col("file_path") == target_file
    group = pl.col("row_group_id")
    key = pl.col("column_name") == "k"
    groups = stored.filter(target & key).sort("row_group_id")
    assert groups.select("row_group_id", "row_group_rows").rows() == [(0, 122_880), (1, 7_120)]

    if damage == "group_missing":
        stored = stored.filter(~(target & (group == 1)))
    elif damage in {"key_missing", "conflicting_counts"}:
        stored = stored.filter(~(target & (group == 1) & key))
    if damage == "conflicting_counts":
        # The surviving key count adds up to the file total by itself. The
        # payload column still describes both real groups.
        stored = stored.with_columns(
            pl.when(target & (group == 0) & key).then(rows).otherwise(pl.col("row_group_rows"))
            .alias("row_group_rows")
        )
    if damage != "intact":
        _replace_statistics(lake, snapshot, stored)

    prune = data_writer.prune_overlapping_files_by_stats
    candidates = []

    def record_candidates(files, *args, **kwargs):
        kept = prune(files, *args, **kwargs)
        candidates.append({file for file, overlaps, _ in kept if overlaps})
        return kept

    monkeypatch.setattr(data_writer, "prune_overlapping_files_by_stats", record_candidates)
    assert _write(lake, pl.DataFrame({"k": [129_999]}), ["k"], delete_only=True) == (1, 0, 0, 1)
    assert _write(lake, pl.DataFrame({"k": [129_998], "p": [-1]}), ["k"]) == (2, 1, 1, 1)
    assert candidates == [{target_file}, {target_file}]
    assert _read(lake, "SELECT k, p FROM facts WHERE k >= 129998", fullscan=True).rows() == [(129_998, -1)]


@pytest.mark.parametrize("use_probe", [False, True], ids=["join", "probe"])
def test_b41_partial_group_statistics_preserve_composite_key_versions(lake, monkeypatch, use_probe):
    monkeypatch.setattr(processing, "settings", dataclasses.replace(
        processing.settings, SUPERTABLE_DUCKDB_WRITE_PROBE=use_probe,
    ))
    rows = 130_000
    _write(lake, pl.DataFrame({"k": range(rows), "bucket": 3, "v": 10}))
    _write(lake, pl.DataFrame({"k": [129_999], "bucket": [7], "v": [20]}))
    snapshot, _ = SimpleTable(lake[0], TABLE).get_simple_table_snapshot()
    stored = processing.load_stats(snapshot["stats_file"], allow_cache=False)
    keys = ["k", "bucket"]
    missing = (pl.col("row_group_id") == 1) & pl.col("column_name").is_in(keys)
    _replace_statistics(lake, snapshot, stored.filter(~missing))

    query = "SELECT bucket, v FROM facts WHERE k = 129999 ORDER BY bucket"
    stale = pl.DataFrame({"k": [129_999], "bucket": [3], "v": [9]})
    assert _write(lake, stale, keys, newer_than="v") == (3, 0, 0, 0)
    assert _read(lake, query, fullscan=True).rows() == [(3, 10), (7, 20)]
    newer = stale.with_columns(v=pl.lit(11, dtype=pl.Int64))
    assert _write(lake, newer, keys, newer_than="v") == (3, 1, 1, 1)
    assert _read(lake, query, fullscan=True).rows() == [(3, 11), (7, 20)]


def test_b43_partly_described_file_is_retained(lake):
    rows = 130_000
    _write(lake, pl.DataFrame({"k": pl.Series(range(rows), dtype=pl.Int64)}))
    _write(lake, pl.DataFrame({"k": [129_998, 200_000]}))
    snapshot, _ = SimpleTable(lake[0], TABLE).get_simple_table_snapshot()
    stored = processing.load_stats(snapshot["stats_file"], allow_cache=False)
    assert stored.get_column("row_group_id").max() == 1
    _replace_statistics(lake, snapshot, stored.filter(pl.col("row_group_id") == 0))
    assert _read(lake, "SELECT count(*) FROM facts WHERE k = 129998").item() == 2


@pytest.mark.parametrize("damage", ["conflicting_counts", "gapped_groups", "duplicate_bounds", "invalid_count"])
def test_b43_inconsistent_coverage_cannot_hide_a_matching_group(lake, damage):
    rows = 130_000
    keys = pl.Series(range(rows), dtype=pl.Int64)
    _write(lake, pl.DataFrame({"k": keys, "p": keys}))
    _write(lake, pl.DataFrame({"k": [129_998, 200_000], "p": [2, 3]}))
    snapshot, _ = SimpleTable(lake[0], TABLE).get_simple_table_snapshot()
    target_file = next(r["file"] for r in snapshot["resources"] if r["rows"] == rows)
    stored = processing.load_stats(snapshot["stats_file"], allow_cache=False)
    key = (pl.col("file_path") == target_file) & (pl.col("column_name") == "k")
    second = pl.col("row_group_id") == 1
    if damage == "conflicting_counts":
        damaged = stored.filter(~(key & second)).with_columns(
            pl.when(key).then(rows).otherwise(pl.col("row_group_rows")).alias("row_group_rows")
        )
    elif damage == "gapped_groups":
        damaged = stored.with_columns(pl.when((pl.col("file_path") == target_file) & second)
                                     .then(2).otherwise(pl.col("row_group_id")).alias("row_group_id"))
    elif damage == "duplicate_bounds":
        damaged = pl.concat([stored, stored.filter(key & second)])
    else:
        damaged = stored.with_columns(pl.when(key & second).then(None)
                                     .otherwise(pl.col("row_group_rows")).alias("row_group_rows"))
    _replace_statistics(lake, snapshot, damaged)
    query = "SELECT p FROM facts WHERE k = 129998 ORDER BY p"
    assert _read(lake, query).rows() == _read(lake, query, fullscan=True).rows() == [(2,), (129_998,)]


def test_b49_probe_does_not_accept_fractional_row_id_type(lake, monkeypatch):
    monkeypatch.setattr(processing, "settings", dataclasses.replace(
        processing.settings, SUPERTABLE_DUCKDB_WRITE_PROBE=True,
    ))
    _write(lake, pl.DataFrame({"k": [1, 2]}))
    with pytest.raises(ValueError, match="cannot be matched as a key"):
        _write(lake, pl.DataFrame({"__rowid__": [1.0]}), ["__rowid__"], delete_only=True)
    assert _read(lake, "SELECT k FROM facts ORDER BY k").rows() == [(1,), (2,)]


def _write_legacy_nan_file(lake, monkeypatch, frame=None):
    real_storage = processing._get_storage

    class LegacyEncoder:
        def __getattr__(self, attr):
            if attr == "write_bytes":
                raise AttributeError(attr)
            return getattr(real_storage(), attr)

    with monkeypatch.context() as legacy:
        legacy.setattr(processing, "_get_storage", LegacyEncoder)
        if frame is None:
            frame = pl.DataFrame({"k": [1, 2, 3], "value": [1.0, float("nan"), 5.0]})
        _write(lake, frame)


@pytest.mark.parametrize("use_probe", [False, True])
def test_b26_keyed_write_matches_nan_in_an_old_file(lake, monkeypatch, use_probe):
    _write_legacy_nan_file(lake, monkeypatch)
    monkeypatch.setattr(processing, "settings", dataclasses.replace(
        processing.settings, SUPERTABLE_DUCKDB_WRITE_PROBE=use_probe,
    ))
    incoming = pl.DataFrame({"k": [10, 11], "value": [-5.0, float("nan")]})
    assert _write(lake, incoming, ["value"]) == (2, 2, 2, 1)
    assert _read(lake, "SELECT k FROM facts WHERE isnan(value)").rows() == [(11,)]


def test_b26_reencoding_an_old_file_repairs_its_nan_filter(lake, monkeypatch):
    _write_legacy_nan_file(lake, monkeypatch)
    before, _ = SimpleTable(lake[0], TABLE).get_simple_table_snapshot()
    assert before["resources"][0].get("float_statistics") is None
    predicates = ("value > 5.0", "value = 'NaN'::DOUBLE")
    for predicate in predicates:
        query = f"SELECT k FROM facts WHERE {predicate}"
        assert _read(lake, query, fullscan=True).rows() == [(2,)]
        assert _read(lake, query).rows() == [(2,)]

    lake[1].compact(role_name=ROLE, simple_name=TABLE, small_only=False)

    after, _ = SimpleTable(lake[0], TABLE).get_simple_table_snapshot()
    assert before["resources"][0]["file"] != after["resources"][0]["file"]
    assert after["resources"][0].get("float_statistics") == processing.SAFE_FLOAT_STATISTICS
    assert _read(lake, "SELECT k FROM facts WHERE value > 5.0").rows() == [(2,)]


def test_nan_statistics_preserve_other_bounds_and_polars_can_read_categories():
    frame = pl.DataFrame({
        "bad": [1.0, float("nan"), 3.0],
        "good": [10.0, 20.0, 30.0],
        "literal.dot": [1, 2, 3],
        "labels": pl.Series([["first"], None, ["second"]], dtype=pl.List(pl.Categorical)),
        "label": pl.Series(["second", None, "first"], dtype=pl.Categorical),
    }).with_columns(pl.struct(pl.col("bad").alias("bad"), pl.col("good").alias("good")).alias("payload"))
    output = io.BytesIO()
    processing.write_parquet_with_safe_statistics(frame, output, 1, statistics_safe=False)
    raw = output.getvalue()
    assert pl.read_parquet(io.BytesIO(raw)).equals(frame)
    group = pq.read_metadata(io.BytesIO(raw)).row_group(0)
    bounds = {}
    for i in range(group.num_columns):
        column = group.column(i)
        stats = column.statistics
        bounds[column.path_in_schema] = (stats.min, stats.max) if stats and stats.has_min_max else None
    assert bounds["bad"] is None
    assert bounds["payload.bad"] is None
    assert bounds["good"] == bounds["payload.good"] == (10.0, 30.0)
    assert bounds["literal.dot"] == (1, 3)


def test_legacy_decimal_footers_are_needed_for_decimal_values_but_not_for_count(lake, monkeypatch):
    from supertable.engine import data_estimator, decimal_scan

    lake[1].configure_table(ROLE, TABLE, max_memory_chunk_size=1)
    for value in (Decimal("1.25"), Decimal("2.00")):
        _write(lake, pl.DataFrame({"amount": pl.Series([value], dtype=pl.Decimal(10, 2))}))
    load = data_estimator.load_stats
    projections = decimal_scan.decimal_projections
    planned = []

    def legacy_stats(*args, **kwargs):
        return load(*args, **kwargs).drop("exact_type")

    def observe(*args, **kwargs):
        planned.append(True)
        return projections(*args, **kwargs)

    monkeypatch.setattr(data_estimator, "load_stats", legacy_stats)
    monkeypatch.setattr(decimal_scan, "decimal_projections", observe)
    assert _read(lake, "SELECT count(*) FROM facts").rows() == [(2,)]
    assert not planned
    assert _read(lake, "SELECT * FROM facts ORDER BY amount").rows() == [(Decimal("1.25"),), (Decimal("2.00"),)]
    assert planned
    planned.clear()
    name = lake[0].super_name
    RoleManager(name, ORG, actor_role_name=ROLE).create_role({
        "role": "reader", "role_name": "limited", "tables": {
            TABLE: {"filters": [{"amount": {"operation": "<=", "type": "value", "value": 1.25}}]},
        },
    })
    frame, status, message = DataReader(name, ORG, "SELECT count(*) FROM facts").execute(
        "limited", engine=engine.DUCKDB,
    )
    assert str(status).split(".")[-1] == "OK", message
    assert frame.rows() == [(1,)] and planned


@pytest.mark.parametrize("legacy", [False, True])
def test_a_narrowed_read_preserves_decimal_values_across_scales(lake, monkeypatch, legacy):
    from supertable.engine import data_estimator, decimal_scan

    lake[1].configure_table(ROLE, TABLE, max_memory_chunk_size=1)
    values = (Decimal("1.10"), Decimal("1.1049"))
    for key, value in enumerate(values):
        scale = -value.as_tuple().exponent
        _write(lake, pl.DataFrame({"k": [key], "amount": pl.Series([value], dtype=pl.Decimal(38, scale))}))
    if legacy:
        load_stats = data_estimator.load_stats
        monkeypatch.setattr(data_estimator, "load_stats", lambda *a, **k: load_stats(*a, **k).drop("exact_type"))
    with monkeypatch.context() as no_footer:
        def unexpected(*args, **kwargs):
            pytest.fail("a read of the integer key should not describe the decimal column")
        no_footer.setattr(decimal_scan, "_describe", unexpected)
        assert _read(lake, "SELECT k FROM facts ORDER BY k").rows() == [(0,), (1,)]
    assert _read(lake, "SELECT k, amount FROM facts WHERE amount = 1.1049").rows() == [(1, values[1])]
    assert _read(lake, "SELECT sum(amount) FROM facts").rows() == [(sum(values),)]


def test_a_keyed_write_certifies_nan_free_columns_in_older_files(lake, monkeypatch):
    lake[1].configure_table(ROLE, TABLE, max_memory_chunk_size=1)
    with monkeypatch.context() as before:
        before.setattr(processing, "SAFE_FLOAT_STATISTICS", "nan_safe_v1")
        for i in range(5):
            _write(lake, pl.DataFrame({"key": [float(i * 10 + k) for k in range(3)]}))
    before_write, _ = SimpleTable(lake[0], TABLE).get_simple_table_snapshot()
    original = {entry["file"] for entry in before_write["resources"]}
    assert len(original) == 5
    monkeypatch.setattr(processing, "settings", dataclasses.replace(
        processing.settings, SUPERTABLE_KEY_VALUES_CACHE_MAX_BYTES=0,
        SUPERTABLE_DUCKDB_WRITE_PROBE=False,
    ))
    assert _write(lake, pl.DataFrame({"key": [1.0]}), ["key"]) == (1, 1, 1, 1)
    snapshot, _ = SimpleTable(lake[0], TABLE).get_simple_table_snapshot()
    assert all(r[processing.VERIFIED_FLOAT_KEY_COLUMNS] == ["key"]
               for r in snapshot["resources"] if r["file"] in original)

    reads = []
    read_parquet = processing._read_parquet_safe

    def tracked(path, *args, **kwargs):
        if path in original:
            reads.append(path)
        return read_parquet(path, *args, **kwargs)

    monkeypatch.setattr(processing, "_read_parquet_safe", tracked)
    assert _write(lake, pl.DataFrame({"key": [21.0]}), ["key"]) == (1, 1, 1, 1)
    assert len(reads) == 1


@pytest.mark.parametrize("old_marker", [None, "nan_safe_v1"])
def test_n01_a_nan_in_one_page_cannot_hide_finite_rows_of_its_group(lake, monkeypatch, old_marker):
    rows = 150_000
    values = pl.Series("value", range(rows), dtype=pl.Float64).scatter(3, float("nan"))
    frame = pl.DataFrame({"k": range(rows), "value": values}).with_columns(
        pl.struct(pl.col("value").alias("x")).alias("payload")
    )
    with monkeypatch.context() as legacy:
        if old_marker:
            legacy.setattr(processing, "SAFE_FLOAT_STATISTICS", old_marker)
            legacy.setattr(processing, "parquet_statistics_are_safe", lambda _: True, raising=False)
        _write(lake, frame)
    queries = [f"SELECT k FROM facts WHERE {column} < 10 ORDER BY k" for column in ("value", "payload.x")]
    expected = [0, 1, 2, 4, 5, 6, 7, 8, 9]
    for query in queries:
        assert _read(lake, query)["k"].to_list() == expected
    if old_marker:
        lake[1].compact(role_name=ROLE, simple_name=TABLE, small_only=False)
    snapshot, _ = SimpleTable(lake[0], TABLE).get_simple_table_snapshot()

    for query in queries:
        for fullscan in (False, True):
            assert _read(lake, query, fullscan=fullscan)["k"].to_list() == expected
    for resource in snapshot["resources"]:
        assert resource["float_statistics"] == processing.SAFE_FLOAT_STATISTICS
        footer = pq.read_metadata(io.BytesIO(processing._get_storage().read_bytes(resource["file"])))
        group = footer.row_group(0)
        columns = {group.column(i).path_in_schema: group.column(i).statistics for i in range(footer.num_columns)}
        assert columns["value"] is None and columns["payload.x"] is None
        assert columns["k"] is not None


@pytest.mark.parametrize("use_probe", [False, True])
def test_n01_a_finite_delete_matches_rows_in_an_old_multi_page_float_file(lake, monkeypatch, use_probe):
    rows = 150_000
    with monkeypatch.context() as legacy:
        legacy.setattr(processing, "SAFE_FLOAT_STATISTICS", "nan_safe_v1")
        legacy.setattr(processing, "parquet_statistics_are_safe", lambda _: True, raising=False)
        values = pl.Series("value", range(rows), dtype=pl.Float64).scatter(3, float("nan"))
        _write(lake, pl.DataFrame({"value": values, "k": range(rows)}))
    monkeypatch.setattr(processing, "settings", dataclasses.replace(
        processing.settings, SUPERTABLE_DUCKDB_WRITE_PROBE=use_probe,
    ))
    assert _write(lake, pl.DataFrame({"value": [1.0]}), ["value"], delete_only=True)[-1] == 1
    assert _read(lake, "SELECT k FROM facts WHERE k = 1").is_empty()


def test_n06_arrow_delete_accepts_unused_case_variant_struct_fields(lake):
    _write(lake, pl.DataFrame({"k": [1, 2]}))
    payload = pa.StructArray.from_arrays([pa.array([7]), pa.array([8])], names=["a", "A"])
    incoming = pa.table({"k": [1], "payload": payload})
    assert _write(lake, incoming, ["k"], delete_only=True)[-1] == 1
    assert _read(lake, "SELECT k FROM facts").rows() == [(2,)]

    duplicate = pa.StructArray.from_arrays([pa.array([7]), pa.array([8])], names=["a", "a"])
    with pytest.raises(ValueError, match="conflicting Struct fields"):
        _write(lake, pa.table({"k": [2], "payload": duplicate}), ["k"], delete_only=True)


def test_n03_a_write_and_buffered_read_preserve_finite_temporal_minimums(lake):
    day = -(2 ** 31)
    instant = -(2 ** 63)
    _write(lake, pl.DataFrame({"day": [day], "instant": [instant]}).cast({
        "day": pl.Date,
        "instant": pl.Datetime("ns"),
    }))
    frame = _read(lake, "SELECT day, instant FROM facts")
    assert frame.cast({"day": pl.Int32, "instant": pl.Int64}).rows() == [(day, instant)]


@pytest.mark.parametrize("kind", [pl.Float32, pl.Float64])
def test_b26_stream_decodes_float_and_struct_leaves_before_filtering(lake, monkeypatch, kind):
    values = pl.Series("value", [1.0, float("nan"), 5.0], dtype=kind)
    frame = pl.DataFrame({"k": [1, 2, 3], "value": values}).with_columns(pl.struct("value").alias("payload"))
    _write_legacy_nan_file(lake, monkeypatch, frame)
    _write(lake, frame.with_columns(k=pl.col("k") + 10, value=pl.col("value").fill_nan(0.0))
           .with_columns(pl.struct("value").alias("payload")))
    queries = [
        "SELECT k FROM facts WHERE value IN (5.0, 'NaN'::DOUBLE) ORDER BY k",
        "SELECT k FROM facts WHERE payload.value > 5.0 ORDER BY k",
        "SELECT a.k FROM facts a JOIN facts b ON a.k = b.k WHERE a.value > 5.0 ORDER BY a.k",
    ]
    for query, expected in zip(queries, ([2, 3, 13], [2], [2])):
        for fullscan in (False, True):
            assert _read(lake, query, fullscan=fullscan)["k"].to_list() == expected
            reader = DataReader(lake[0].super_name, ORG, query)
            with reader.stream(ROLE, engine=engine.DUCKDB, fullscan=fullscan, batch_rows=1) as stream:
                assert [row["k"] for batch in stream.batches() for row in batch.to_pylist()] == expected


def test_b26_no_read_copies_a_table_for_the_bounds_of_its_old_floats(lake, monkeypatch):
    """M-02: each such read copied the table into a database of its own."""
    from supertable.engine import engine_common

    def materialized(*_args, **_kwargs):
        pytest.fail("the table was copied")

    monkeypatch.setattr(engine_common, "create_reflection_table", materialized)
    _write_legacy_nan_file(lake, monkeypatch)
    RoleManager(lake[0].super_name, ORG, actor_role_name=ROLE).create_role({
        "role": "reader", "role_name": "limited",
        "tables": {"facts": {"filters": [{"value": {"operation": ">", "type": "value", "value": "5.0"}}]}},
    })
    reader = DataReader(lake[0].super_name, ORG, "SELECT k FROM facts")
    with reader.stream("limited", engine=engine.DUCKDB, batch_rows=1) as stream:
        assert [row["k"] for batch in stream.batches() for row in batch.to_pylist()] == [2]

    assert math.isnan(_read(lake, "SELECT SUM(value) FROM facts WHERE k >= 2").item())
    assert _read(lake, "SELECT k FROM facts WHERE NOT value <= 5.0").rows() == [(2,)]
    assert _read(lake, "SELECT k FROM facts ORDER BY value DESC LIMIT 1").rows() == [(2,)]
    assert math.isnan(_read(lake, "SELECT max(value) FROM facts").item())


def test_b36_compaction_and_export_keep_literal_column_names(lake):
    frame = pl.DataFrame({"*": [1, 2], "^field.*$": [4, 5], "field_data": [41, 52]})
    _write(lake, frame, ["*", "^field.*$"])
    newer = pl.DataFrame({"*": [1], "^field.*$": [4], "field_data": [410]})
    _write(lake, newer, ["*", "^field.*$"])
    lake[1].compact(ROLE, TABLE, small_only=False)
    simple = SimpleTable(lake[0], TABLE)
    export = simple.export_to(simple.simple_dir + "/exports/literal_keys")
    values = [
        (row["*"], row["^field.*$"], row["field_data"])
        for path in export["files"]
        for row in lake[0].storage.read_parquet(path).to_pylist()
    ]
    assert sorted(values) == [(1, 4, 410), (2, 5, 52)]
    assert _read(lake, 'SELECT "*", "^field.*$", field_data FROM facts ORDER BY "*"').rows() == sorted(values)

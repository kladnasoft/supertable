"""Regression cases for the writer and file-pruning correctness audit."""

from __future__ import annotations

import dataclasses
import io
import math
import uuid

import duckdb
import polars as pl
import pyarrow as pa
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
def test_b04_enum_versions_use_lexical_maximum_for_text_input(lake, incoming_kind):
    _write(lake, pl.DataFrame({"k": [1, 1], "v": pl.Series(["b", "a"], dtype=pl.Enum(["b", "a"]))}))
    incoming = pl.DataFrame({"k": [1], "v": pl.Series(["ab"], dtype=incoming_kind)})
    assert _write(lake, incoming, ["k"], newer_than="v") == (2, 0, 0, 0)
    assert _read(lake, "SELECT v FROM facts ORDER BY v").get_column("v").to_list() == ["a", "b"]


def test_b10_enum_input_uses_declared_order_over_text_files(lake):
    _write(lake, pl.DataFrame({"k": [1, 2], "v": ["a", "legacy"]}))
    enum = pl.Enum(["b", "a"])
    stale = pl.DataFrame({"k": [1], "v": pl.Series(["b"], dtype=enum)})
    assert _write(lake, stale, ["k"], newer_than="v") == (2, 0, 0, 0)
    with pytest.raises(VersionNotComparable, match="category") as raised:
        _write(lake, stale.with_columns(pl.lit(2, dtype=pl.Int64).alias("k")), ["k"], newer_than="v")
    assert "legacy" not in str(raised.value)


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


def test_b26_nan_input_has_no_finite_key_range():
    assert processing.probe_ranges_from_df(pl.DataFrame({"k": [1.0, float("nan")]}), ["k"]) == {"k": None}


def _replace_statistics(lake, snapshot, stats):
    buf = io.BytesIO()
    stats.write_parquet(buf)
    lake[0].storage.write_bytes(snapshot["stats_file"], buf.getvalue())
    processing._STATS_CACHE.clear()
    processing.forget_stats_derived()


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
    with pytest.raises(pl.exceptions.SchemaError):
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


def test_b26_guard_is_used_for_role_predicates_and_skipped_for_ordinary_aggregates(lake, monkeypatch):
    from supertable.engine import duckdb as duck

    _write_legacy_nan_file(lake, monkeypatch)
    RoleManager(lake[0].super_name, ORG, actor_role_name=ROLE).create_role({
        "role": "reader", "role_name": "limited",
        "tables": {"facts": {"filters": [{"value": {"operation": ">", "type": "value", "value": "5.0"}}]}},
    })
    reader = DataReader(lake[0].super_name, ORG, "SELECT k FROM facts")
    with reader.stream("limited", engine=engine.DUCKDB, batch_rows=1) as stream:
        assert [row["k"] for batch in stream.batches() for row in batch.to_pylist()] == [2]

    def materialized(*_args, **_kwargs):
        pytest.fail("A plain SUM with an integer filter needs only the ordinary scan")

    monkeypatch.setattr(duck, "create_reflection_table_with_presign_retry", materialized)
    assert math.isnan(_read(lake, "SELECT SUM(value) FROM facts WHERE k >= 2").item())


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

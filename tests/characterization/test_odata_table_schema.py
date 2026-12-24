"""``MetaReader.get_odata_table_schema``: the keyed schema Core's OData serves.

dataisland-core's OData service lists a table in ``$metadata``, and serves its
pages, only through this method, and keys every entity on ``__rowid__``. So it
answers two questions at once: can this snapshot's rowids be trusted as keys
(``verify_stable_identity``), and which columns may this role see, the
``__rowid__`` the service selects among them.

These run the real writer, the catalog's Lua on fakeredis, LOCAL storage and
the real RBAC. The fixture's table has a deletion vector: four rowids issued,
three rows live.
"""

from __future__ import annotations

import dataclasses
import json
import os

import polars as pl
import pyarrow.parquet as pq
import pytest

from supertable import meta_reader as meta_reader_module
from supertable.data_reader import DataReader, Status
from supertable.data_writer import DataWriter
from supertable.engine import duckdb as engine_duckdb
from supertable.engine import engine_common
from supertable.engine.engine_enum import Engine
from supertable.meta_reader import MetaReader
from supertable.odata import row_identity
from supertable.odata.row_identity import count_rows_without_id, verify_stable_identity
from supertable.odata.stream import query_odata_sql_stream
from supertable.rbac.role_manager import RoleManager
from supertable.redis_catalog import RedisCatalog
from supertable.redis_keys import meta_leaf, rbac_role_doc
from supertable.storage.local_storage import LocalStorage
from supertable.super_table import SuperTable

ORG = "kladna-soft"
SUPER = "odata"
ROLE = "superadmin"

ROLES = {
    "narrow": {"orders": {"columns": ["__rowid__", "id", "name"]}},
    "masked": {"orders": {"columns": ["*"], "exclude_columns": ["secret"]}},
    "no_rowid": {"orders": {"columns": ["id", "name"]}},
    "rowid_excluded": {"orders": {"columns": ["*"], "exclude_columns": ["__rowid__"]}},
    "denied": {"*": {"columns": ["*"]}, "orders": {"access": "deny"}},
    # RoleManager stores these as given.
    "null_columns": {"orders": {"columns": None}},
    "null_exclusions": {"orders": {"columns": ["*"], "exclude_columns": None}},
    "string_exclusion": {"orders": {"columns": ["*"], "exclude_columns": "secret"}},
}


@pytest.fixture
def reader(hermetic_fakeredis):
    SuperTable(SUPER, ORG)  # bootstrap super table + default superadmin role/user
    dw = DataWriter(super_name=SUPER, organization=ORG)
    dw.write(role_name=ROLE, simple_name="orders", overwrite_columns=[],
             data=pl.DataFrame({"id": [1, 2, 3], "name": ["a", "b", "c"],
                                "secret": [7, 8, 9]}))
    dw.write(role_name=ROLE, simple_name="orders", overwrite_columns=["id"],
             data=pl.DataFrame({"id": [2], "name": ["b2"], "secret": [6]}))
    roles = RoleManager(super_name=SUPER, organization=ORG, actor_role_name=ROLE)
    for role_name, tables in ROLES.items():
        if role_name == "string_exclusion":
            role_id = roles.create_role({"role": "reader", "role_name": role_name, "tables": {"orders": {}}})
            hermetic_fakeredis.hset(rbac_role_doc(ORG, SUPER, role_id), "tables", json.dumps(tables))
        else:
            roles.create_role({"role": "reader", "role_name": role_name, "tables": tables})
    return MetaReader(SUPER, ORG)


def _leaf():
    return RedisCatalog().get_leaf(ORG, SUPER, "orders")


def _republish(**changes):
    """Publish the current snapshot again with *changes*; None drops a key."""
    leaf = _leaf()
    payload = dict(leaf["payload"])
    for key, value in changes.items():
        if value is None:
            payload.pop(key, None)
        else:
            payload[key] = value
    RedisCatalog().set_leaf_payload_cas(ORG, SUPER, "orders", payload, leaf["path"])


def test_the_fixture_is_a_proven_table_with_a_deletion_vector(reader):
    payload = _leaf()["payload"]
    assert payload["rowid_high_watermark"] == 4
    assert payload["tombstone_rows"] == 1
    assert {"__rowid__", "__timestamp__"} <= set(payload["schema"])


def test_a_proven_table_lists_every_column_but_the_system_ones(reader):
    assert reader.get_odata_table_schema("orders", ROLE) == [
        {"id": "Int64", "name": "String", "secret": "Int64"}]


def test_a_path_only_leaf_reads_the_snapshot_from_storage(reader):
    RedisCatalog().set_leaf_path_cas(ORG, SUPER, "orders", _leaf()["path"])
    assert "payload" not in _leaf()
    assert reader.get_odata_table_schema("orders", ROLE) == [
        {"id": "Int64", "name": "String", "secret": "Int64"}]


def test_a_leaf_whose_snapshot_file_is_gone_is_not_keyed(reader):
    RedisCatalog().set_leaf_path_cas(
        ORG, SUPER, "orders", _leaf()["path"] + ".missing")
    assert reader.get_odata_table_schema("orders", ROLE) is None


def test_a_column_scoped_role_sees_only_its_columns(reader):
    expected = [{"id": "Int64", "name": "String"}]
    assert reader.get_odata_table_schema("orders", "narrow") == expected
    assert reader.get_odata_table_schema("orders", "masked") == expected


def test_a_null_column_list_is_read_as_the_read_path_reads_it(reader):
    """columns None is every column, as the SQL read path takes it, and
    exclude_columns None excludes none. Both were iterated as stored, and the
    TypeError failed the role's whole $metadata in Core's OData service."""
    every_column = [{"id": "Int64", "name": "String", "secret": "Int64"}]
    assert reader.get_odata_table_schema("orders", "null_columns") == every_column
    assert reader.get_odata_table_schema("orders", "null_exclusions") == every_column
    _, status, _ = DataReader(
        super_name=SUPER, organization=ORG, query="SELECT secret FROM orders",
    ).execute(role_name="null_columns")
    assert status == Status.OK


def test_an_exclusion_that_is_not_a_list_leaves_the_table_out(reader):
    """A string was read letter by letter: "secret" excluded s, e, c, r and t,
    and the column it named was listed."""
    assert "orders" in reader.get_tables("string_exclusion")
    assert reader.get_odata_table_schema("orders", "string_exclusion") is None


def test_a_column_list_the_read_path_refuses_leaves_the_table_out(
        reader, hermetic_fakeredis):
    """RoleManager cannot store ``columns: 5``, but a role document can hold
    it; normalize_allowed_columns refuses it, and iterating it raised."""
    role_id = RoleManager(super_name=SUPER, organization=ORG).get_role_by_name(
        "narrow")["role_id"]
    hermetic_fakeredis.hset(rbac_role_doc(ORG, SUPER, role_id), "tables",
                            json.dumps({"orders": {"columns": 5}}))
    assert reader.get_odata_table_schema("orders", "narrow") is None


def test_a_role_that_cannot_read_rowid_gets_no_keyed_schema(reader):
    """The service selects __rowid__ with every page, so a role whose policy
    does not grant it cannot be served keyed pages of the table at all."""
    assert reader.get_odata_table_schema("orders", "no_rowid") is None
    assert reader.get_odata_table_schema("orders", "rowid_excluded") is None
    # Plain metadata is not column-scoped and still lists the table.
    assert reader.get_table_schema("orders", "no_rowid")[0]


def test_the_aggregate_is_never_keyed(reader):
    """Each table counts its own rowids, so the lake has no key namespace."""
    assert reader.get_odata_table_schema(SUPER, ROLE) is None


def test_a_snapshot_written_before_the_watermark_is_not_keyed(reader):
    _republish(rowid_high_watermark=None)
    assert reader.get_odata_table_schema("orders", ROLE) is None


def test_more_live_rows_than_reserved_ids_is_not_keyed(reader):
    _republish(rowid_high_watermark=2)  # 3 live rows
    assert reader.get_odata_table_schema("orders", ROLE) is None
    _republish(rowid_high_watermark=3)
    assert reader.get_odata_table_schema("orders", ROLE)


def test_a_schema_without_the_rowid_column_is_not_keyed(reader):
    """An empty first write declares its columns but writes no __rowid__."""
    DataWriter(super_name=SUPER, organization=ORG).write(
        role_name=ROLE, simple_name="empty", overwrite_columns=[],
        data=pl.DataFrame({"id": pl.Series([], dtype=pl.Int64)}))
    payload = RedisCatalog().get_leaf(ORG, SUPER, "empty")["payload"]
    assert payload["rowid_high_watermark"] == 0
    assert "__rowid__" not in payload["schema"]
    assert reader.get_odata_table_schema("empty", ROLE) is None


@pytest.mark.parametrize(
    "marker", ["_linked_share", "_provider_org", "_row_filter", "_allowed_columns"])
def test_a_linked_share_payload_is_not_keyed(reader, marker):
    _republish(**{marker: "provider"})
    assert reader.get_odata_table_schema("orders", ROLE) is None


def test_a_linked_share_marker_on_the_leaf_itself_is_not_keyed(reader, hermetic_fakeredis):
    leaf = _leaf()
    leaf["_linked_share"] = "link-1"
    hermetic_fakeredis.set(meta_leaf(ORG, SUPER, "orders"), json.dumps(leaf))
    assert reader.get_odata_table_schema("orders", ROLE) is None


def test_a_denied_table_is_left_out_of_metadata(reader):
    assert "orders" not in reader.get_tables("denied")
    assert reader.get_odata_table_schema("orders", "denied") is None


def test_a_missing_table_is_not_keyed(reader):
    assert reader.get_odata_table_schema("nosuch", ROLE) is None


def test_an_unknown_role_raises(reader):
    with pytest.raises(PermissionError):
        reader.get_odata_table_schema("orders", "nosuchrole")


def test_a_case_colliding_schema_is_left_out_rather_than_denied(reader):
    schema = dict(_leaf()["payload"]["schema"])
    schema["NAME"] = "String"
    _republish(schema=schema)
    assert reader.get_odata_table_schema("orders", ROLE) is None


def test_the_role_is_resolved_once_per_reader(reader, monkeypatch):
    DataWriter(super_name=SUPER, organization=ORG).write(
        role_name=ROLE, simple_name="lines", overwrite_columns=[],
        data=pl.DataFrame({"id": [1]}))
    calls = []
    real = meta_reader_module.resolve_role_access_context

    def counting(*args, **kwargs):
        calls.append(args)
        return real(*args, **kwargs)

    monkeypatch.setattr(meta_reader_module, "resolve_role_access_context", counting)
    assert reader.get_odata_table_schema("orders", ROLE)
    assert reader.get_odata_table_schema("lines", ROLE)
    assert len(calls) == 1
    assert MetaReader(SUPER, ORG).get_odata_table_schema("lines", ROLE)
    assert len(calls) == 2


# ---------------------------------------------------------------------------
# Rows without a row id
# ---------------------------------------------------------------------------

def _append(*ids):
    DataWriter(super_name=SUPER, organization=ORG).write(
        role_name=ROLE, simple_name="orders", overwrite_columns=[],
        data=pl.DataFrame({"id": list(ids), "name": ["n"] * len(ids), "secret": list(ids)}))


def _say_nothing_of_ids():
    """The entries as an older release wrote them."""
    _republish(resources=[{key: value for key, value in resource.items() if key != "without_row_id"}
                          for resource in _leaf()["payload"]["resources"]])


def _take_the_ids_out_of(path):
    pq.write_table(pq.ParquetFile(path).read().drop_columns(["__rowid__"]), path)


@pytest.fixture
def before_row_ids(reader):
    """The table with one file of three rows, as a release before 2.3.0 left
    it: no row id, no watermark."""
    writer = DataWriter(super_name=SUPER, organization=ORG)
    writer.write(role_name=ROLE, simple_name="orders", overwrite_columns=[], delete_only=True,
                 data=pl.DataFrame({"id": [0]}))
    _append(1, 2, 3)
    resource, = _leaf()["payload"]["resources"]
    _take_the_ids_out_of(resource["file"])
    resource["file_size"] = os.path.getsize(resource["file"])
    schema = {name: kind for name, kind in _leaf()["payload"]["schema"].items() if name != "__rowid__"}
    _republish(resources=[resource], schema=schema, rowid_high_watermark=None)
    _say_nothing_of_ids()
    return reader


@pytest.fixture
def footers(monkeypatch):
    """The data files whose footer was asked for."""
    monkeypatch.setattr(row_identity, "_COUNTED", type(row_identity._COUNTED)())
    asked, read = [], LocalStorage.read_parquet_metadata
    monkeypatch.setattr(LocalStorage, "read_parquet_metadata",
                        lambda self, path: (asked.append(path), read(self, path))[1])
    return asked


@pytest.mark.parametrize("by", ["this release", "an older release"])
def test_a_table_with_rows_from_before_row_ids_is_not_keyed(before_row_ids, by):
    """An append records a watermark that is no lower than the live rows, and
    the three older rows then passed for rows with a key. A client that pages
    by the key never got them."""
    _append(4, 5)
    if by == "an older release":
        _say_nothing_of_ids()
    payload = _leaf()["payload"]
    assert payload["rowid_high_watermark"] >= 5 and "__rowid__" in payload["schema"]

    assert before_row_ids.get_odata_table_schema("orders", ROLE) is None
    verdict = verify_stable_identity(payload, count_rows_without_id(payload, LocalStorage()))
    assert not verdict and "3 rows have no row id" in verdict.reason


def test_a_setting_keys_such_a_table_as_before(before_row_ids, footers, monkeypatch):
    _append(4, 5)
    _say_nothing_of_ids()
    monkeypatch.setattr(row_identity, "settings", dataclasses.replace(
        row_identity.settings, SUPERTABLE_ODATA_ALLOW_ROWS_WITHOUT_ID=True))
    assert before_row_ids.get_odata_table_schema("orders", ROLE)
    assert footers == []


def _odata(sql, **page):
    return [tuple(row.values()) for batch in query_odata_sql_stream(ORG, SUPER, sql, ROLE, engine=Engine.DUCKDB, **page)
            for row in batch.to_pylist()]


@pytest.fixture(params=["kept views", "a table made for the query"])
def with_and_without_ids(before_row_ids, monkeypatch, request):
    """Rows 1 to 3 have no id, 4 to 7 have one; served all the same."""
    monkeypatch.setattr(row_identity, "settings", dataclasses.replace(
        row_identity.settings, SUPERTABLE_ODATA_ALLOW_ROWS_WITHOUT_ID=True))
    if request.param != "kept views":
        monkeypatch.setattr(engine_common, "settings", dataclasses.replace(
            engine_common.settings, SUPERTABLE_DUCKDB_MATERIALIZE="table"))
    _append(4, 5, 6, 7)
    assert before_row_ids.get_odata_table_schema("orders", ROLE)


@pytest.mark.parametrize("by", ["this release", "an older release"])
@pytest.mark.parametrize("direction, expected", [
    (None, [[4, 5], [6, 7]]), ("asc", [[4, 5], [6, 7]]), ("desc", [[7, 6], [5, 4]])])
def test_no_page_of_a_feed_holds_a_row_without_an_id(with_and_without_ids, by, direction, expected):
    """The first page had them, and of a feed sorted by a column every one:
    only the row id a page is resumed after was compared with theirs."""
    if by == "an older release":
        _say_nothing_of_ids()
    pages, boundary = [], None
    while page := _odata(f"SELECT id, __rowid__ FROM orders ORDER BY {f'id {direction}, ' if direction else ''}__rowid__",
                         max_total_rows=2, continuation_boundary=boundary):
        assert all(rowid is not None for _, rowid in page), page
        pages.append([row_id for row_id, _ in page])
        boundary = {"row_identity": page[-1][1], "order": [
            {"column": "id", "direction": direction, "value": page[-1][0]}] if direction else []}
    assert pages == expected


def test_no_bound_count_or_sum_of_a_feed_includes_a_row_without_an_id(with_and_without_ids):
    # The three come first, and took the places of the first three.
    assert [row_id for row_id, _ in _odata("SELECT id, __rowid__ FROM orders ORDER BY id LIMIT 3")] == [4, 5, 6]
    assert _odata("SELECT count(*), sum(id) FROM orders") == [(4, 22)]
    assert _odata("SELECT count(*) FROM orders a JOIN orders b ON a.name = b.name") == [(16,)]
    # The one file this reads has no row ids at all, which was an error.
    assert _odata("SELECT id, __rowid__ FROM orders WHERE id < 3 ORDER BY __rowid__", max_total_rows=5) == []
    assert _odata("SELECT count(*) FROM orders WHERE id < 3") == [(0,)]

    DataWriter(super_name=SUPER, organization=ORG).write(
        role_name=ROLE, simple_name="orders", overwrite_columns=["id"], delete_only=True, data=pl.DataFrame({"id": [5]}))
    assert _odata("SELECT count(*), sum(id) FROM orders") == [(3, 17)]
    assert _odata("SELECT id, __rowid__ FROM orders WHERE id < 3 ORDER BY __rowid__") == []

    # Every other read has the rows.
    frame, _, message = DataReader(SUPER, ORG, "SELECT id FROM orders ORDER BY id").execute(role_name=ROLE)
    assert frame["id"].to_list() == [1, 2, 3, 4, 6, 7], message
    with DataReader(SUPER, ORG, "SELECT id, __rowid__ FROM orders").stream(
            ROLE, engine=Engine.DUCKDB, expose_rowid=True) as handle:
        assert sum(batch.num_rows for batch in handle.batches()) == 6


@pytest.mark.parametrize("exposed", [True, False])
@pytest.mark.parametrize("where", ["", " WHERE id < 3"])
def test_the_row_id_is_shown_only_to_the_reader_who_asks_for_it(with_and_without_ids, where, exposed):
    """Also where the files read have no row ids, and no row is left."""
    with DataReader(SUPER, ORG, f"SELECT * FROM orders{where}").stream(
            ROLE, engine=Engine.DUCKDB, expose_rowid=exposed, with_id_only=True) as handle:
        assert sum(batch.num_rows for batch in handle.batches()) == (0 if where else 4)
        assert ("__rowid__" in handle.schema.names) is exposed


@pytest.mark.parametrize("by", ["this release", "an older release"])
def test_a_query_of_another_service_has_the_rows_without_an_id(with_and_without_ids, by):
    """dataisland-core's MCP server reads its queries and exports through the
    same function, with a source of its own, and keys no row."""
    if by == "an older release":
        _say_nothing_of_ids()
    assert _odata('SELECT count(*), sum(id) FROM "orders"', source="mcp") == [(7, 28)]
    assert [row[0] for row in _odata("SELECT id FROM orders ORDER BY id LIMIT 3", source="mcp")] == [1, 2, 3]
    assert sorted(row[0] for row in _odata('SELECT id, name FROM "orders"', source="mcp", max_total_rows=100)) == list(range(1, 8))
    assert _odata("SELECT count(*) FROM orders WHERE id < 3", source="mcp") == [(2,)]
    assert _odata('SELECT count(*) FROM "orders"', source="odata") == [(4,)]


def test_a_table_whose_rows_all_have_ids_is_read_as_before(reader, footers, monkeypatch):
    asked = []
    real = engine_duckdb.tombstone_select
    monkeypatch.setattr(engine_duckdb, "tombstone_select",
                        lambda *args, **kwargs: (asked.append(kwargs), real(*args, **kwargs))[1])
    page = "SELECT id, __rowid__ FROM orders ORDER BY __rowid__"
    rows = _odata(page)
    assert rows and all("with_id_only" not in kwargs for kwargs in asked)
    # Entries that say nothing: the condition is there, and nothing more is
    # read, until the process has counted the rows of the files.
    _say_nothing_of_ids()
    assert _odata(page) == rows and asked[-1]["with_id_only"] is True and footers == []
    assert reader.get_odata_table_schema("orders", ROLE)
    assert _odata(page) == rows and "with_id_only" not in asked[-1]


def test_a_compaction_gives_no_row_an_id(before_row_ids):
    _append(4, 5)
    DataWriter(super_name=SUPER, organization=ORG).compact(role_name=ROLE, simple_name="orders")
    payload = _leaf()["payload"]
    assert [resource["without_row_id"] for resource in payload["resources"]] == [3]
    assert before_row_ids.get_odata_table_schema("orders", ROLE) is None
    assert "3 rows have no row id" in verify_stable_identity(payload).reason


def test_the_table_is_keyed_once_it_is_written_again(before_row_ids):
    """What the verdict and ``RowsWithoutRowIdError`` advise."""
    rows, _, _ = DataReader(SUPER, ORG, "SELECT id, name, secret FROM orders").execute(role_name=ROLE)
    writer = DataWriter(super_name=SUPER, organization=ORG)
    writer.write(role_name=ROLE, simple_name="orders", overwrite_columns=[], delete_only=True,
                 data=pl.DataFrame({"id": [0]}))
    writer.write(role_name=ROLE, simple_name="orders", overwrite_columns=[], data=pl.DataFrame(rows))
    assert before_row_ids.get_odata_table_schema("orders", ROLE) == [
        {"id": "Int64", "name": "String", "secret": "Int64"}]


def test_a_table_of_this_release_is_keyed_without_a_look_into_its_files(reader, footers):
    assert {resource["without_row_id"] for resource in _leaf()["payload"]["resources"]} == {0}
    assert reader.get_odata_table_schema("orders", ROLE)
    assert footers == []


def test_the_files_of_an_older_release_are_asked_once(reader, footers):
    _say_nothing_of_ids()
    older = [resource["file"] for resource in _leaf()["payload"]["resources"]]
    assert not verify_stable_identity(_leaf()["payload"]), "the entries prove nothing"
    for _ in range(2):
        assert MetaReader(SUPER, ORG).get_odata_table_schema("orders", ROLE)
    assert sorted(footers) == sorted(older)

    _append(9)
    assert reader.get_odata_table_schema("orders", ROLE)
    assert sorted(footers) == sorted(older)


def test_a_file_that_cannot_be_asked_leaves_the_table_out_until_it_can(reader, footers, caplog):
    _say_nothing_of_ids()
    path = _leaf()["payload"]["resources"][0]["file"]
    os.rename(path, path + ".away")
    assert reader.get_odata_table_schema("orders", ROLE) is None
    assert path in caplog.text
    os.rename(path + ".away", path)
    assert reader.get_odata_table_schema("orders", ROLE)


@pytest.mark.parametrize("without", [0, 2])
def test_a_footer_without_statistics_is_not_taken_for_an_answer(reader, footers, without):
    resource = _leaf()["payload"]["resources"][0]
    table = pq.ParquetFile(resource["file"]).read()
    ids = [None] * without + table["__rowid__"].to_pylist()[without:]
    position = table.schema.get_field_index("__rowid__")
    pq.write_table(table.set_column(position, table.schema.field(position), [ids]),
                   resource["file"], write_statistics=False)
    _say_nothing_of_ids()
    assert bool(reader.get_odata_table_schema("orders", ROLE)) is (without == 0)

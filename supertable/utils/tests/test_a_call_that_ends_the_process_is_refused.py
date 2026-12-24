"""
A call DuckDB crashes on is refused before it is run (``utils.engine_hazards``).

DuckDB runs inside the reader's process, so each of these ended the process,
and every query of everybody else in it, for a role that may only read:

    lead(id, -9223372036854775808) OVER ()                          SIGSEGV
    ntile(2 ORDER BY d) OVER (... 1 FOLLOWING AND 2 FOLLOWING)      SIGFPE
    json_structure(repeat('[', 200000) || repeat(']', 200000))      SIGSEGV

Nothing here runs one of them: what is asked is whether the statement is
admitted.
"""
from __future__ import annotations

import dataclasses

import pytest

from supertable.system_query import admit_row_predicate
from supertable.utils import engine_reading as reading

LEAST = "-9223372036854775808"
DEEP = "repeat('[', 200000) || repeat(']', 200000)"

DEADLY = [
    # An offset DuckDB knows before the query runs, however it is spelled.
    f"SELECT lead(id, {LEAST}) OVER () FROM t",
    f"SELECT lag(id, {LEAST}) OVER () FROM t",
    "SELECT lead(id, (-9223372036854775807 - 1)) OVER () FROM t",
    f"SELECT lead(id, '{LEAST}'::BIGINT) OVER () FROM t",
    f"SELECT lead(id, '{LEAST}') OVER () FROM t",
    f"SELECT lead(id, {LEAST}::HUGEINT) OVER () FROM t",
    "SELECT lead(id, -2147483648 * 2147483648 * 2) OVER () FROM t",
    "SELECT lead(id, -pow(2, 63)::BIGINT) OVER () FROM t",
    f"SELECT lead(id, CASE WHEN id >= 0 THEN {LEAST} ELSE 1 END) OVER () FROM t",
    f"SELECT lead(id, nullif({LEAST}, id)) OVER () FROM t",
    f"SELECT lead(id, coalesce({LEAST}, id)) OVER () FROM t",
    f"SELECT lead(id, [{LEAST}][1]) OVER () FROM t",
    f"SELECT {LEAST} AS o, lead(id, o) OVER () FROM t",
    f"SELECT {LEAST} AS o, o AS q, lead(id, q) OVER () FROM t",
    f"SELECT id FROM t QUALIFY lead(id, {LEAST}) OVER () IS NULL",
    f"SELECT id FROM t ORDER BY lead(id, {LEAST}) OVER ()",
    f"SELECT lead(id, {LEAST}) OVER w FROM t WINDOW w AS ()",
    # A frame that can be empty, under an ORDER BY of the function's own.
    "SELECT ntile(2 ORDER BY d) OVER (ORDER BY id ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING) FROM t",
    "SELECT ntile(2 ORDER BY d) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) FROM t",
    "SELECT ntile(2 ORDER BY d) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND -1 FOLLOWING) FROM t",
    "SELECT ntile(2 ORDER BY d) OVER w FROM t WINDOW w AS (ORDER BY id GROUPS BETWEEN 1 FOLLOWING AND 2 FOLLOWING)",
    "SELECT percent_rank(ORDER BY d) OVER (ROWS BETWEEN 1 FOLLOWING AND 1 FOLLOWING) FROM t",
    "SELECT lead(d, 1 ORDER BY d) OVER (ORDER BY id ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING) FROM t",
    "SELECT lag(d ORDER BY d) OVER (ORDER BY id ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING) FROM t",
    "SELECT reservoir_quantile(d, 'nan'::DOUBLE) FROM t",
    "SELECT reservoir_quantile(d, [0.5, 'nan'::DOUBLE]) FROM t",
    "SELECT reservoir_quantile(d, 'nan'::DOUBLE) OVER () FROM t",
    "SELECT reservoir_quantile(d, []) FROM t",
    "SELECT reservoir_quantile(d, 0.5, 2147483647) FROM t",
    # A document the query itself makes, whatever name it goes by.
    f"SELECT json_structure({DEEP}) FROM t",
    f"SELECT json_group_structure({DEEP}) FROM t",
    f"SELECT json_contains({DEEP}, '1') FROM t",
    f"SELECT json_contains(payload, {DEEP}) FROM t",
    f"SELECT json_merge_patch('{{}}', {DEEP}) FROM t",
    f"SELECT json_transform('{{}}', {DEEP}) FROM t",
    f"SELECT json_transform_strict('{{}}', {DEEP}) FROM t",
    f"SELECT from_json(payload, {DEEP}) FROM t",
    f"SELECT from_json_strict(payload, {DEEP}) FROM t",
    f"SELECT json_transform('{{}}', '{'[' * 300}') FROM t",
    "SELECT json_deserialize_sql(payload) FROM t",
    f"SELECT ({DEEP})::JSON::VARIANT FROM t",
    f"SELECT TRY_CAST(({DEEP})::JSON AS STRUCT(a VARIANT)) FROM t",
    f"SELECT cast_to_type(({DEEP})::JSON, NULL::VARIANT[]) FROM t",
    f"SELECT max(j.id) FROM t, LATERAL json_tree({DEEP}) j",
    f"SELECT max(j.id) FROM (SELECT {DEEP} o FROM t) q, LATERAL json_tree(o) j",
    f"SELECT json_structure(x) FROM (SELECT {DEEP} x FROM t) q",
    f"SELECT json_structure(t.x) FROM (SELECT {DEEP} x FROM t) t",
    f"WITH a AS (SELECT {DEEP} x FROM t) SELECT json_structure(x) FROM a",
    f"WITH t AS (SELECT {DEEP} x FROM t) SELECT json_structure(t.x) FROM t",
    f"SELECT {DEEP} AS x, json_structure(x) FROM t",
    f"SELECT {DEEP} AS x, (SELECT json_structure(x) FROM t u LIMIT 1) FROM t",
    f"SELECT (SELECT json_structure(y) FROM t LIMIT 1) FROM (SELECT {DEEP} y FROM t) q",
    f"SELECT json_structure(v.y) FROM t, (VALUES ({DEEP})) v(y)",
    f"SELECT x.s FROM (SELECT {DEEP} y FROM t) q, (SELECT json_structure(y) s FROM t) x",
    f"SELECT list_transform([{DEEP}], payload -> json_structure(payload)) FROM t",
    f"SELECT list_transform([{DEEP}], (t, i) -> json_structure(t)) FROM t",
    "SELECT json_structure(t.b) FROM t AS t(a, b)",
    f"SELECT (SELECT json_structure(t.y) FROM t LIMIT 1) FROM (SELECT {DEEP} y FROM t) t",
    f"SELECT json_structure(t.y) FROM t, (SELECT {{'y': {DEEP}}} t FROM t) q",
    f"SELECT {{'y': {DEEP}}} AS o, json_structure(o.y) FROM t",
    f"SELECT id FROM t WHERE json_contains({DEEP}, '1')",
    f"SELECT id FROM t UNION ALL SELECT length(json_structure({DEEP})) FROM t",
    # A VARIANT: DuckDB casts to it by itself whatever stands beside one.
    "SELECT payload::JSON::VARIANT FROM t",
    f"SELECT lead(1::VARIANT, 1, ({DEEP})::JSON) OVER () FROM t",
    f"SELECT coalesce(NULL::VARIANT, [({DEEP})::JSON]) FROM t",
    f"SELECT list_resize([1::VARIANT], 2, ({DEEP})::JSON) FROM t",
    f"WITH RECURSIVE r AS (SELECT 1::VARIANT v UNION ALL SELECT ({DEEP})::JSON FROM r) SELECT v FROM r LIMIT 2",
    f"SELECT coalesce(variant_extract(NULL, 'a'), [({DEEP})::JSON]) FROM t",
    f"SELECT coalesce(from_json('1', '\"VARIANT\"'), [({DEEP})::JSON]) FROM t",
    f"SELECT '\"VARIANT\"' AS s, coalesce(from_json('1', s), [({DEEP})::JSON]) FROM t",
    """SELECT from_json(payload, '{"a": ["variant[]"]}') FROM t""",
    """SELECT from_json(payload, '{"a": "VARIANT", "a": "INTEGER"}') FROM t""",
    r"""SELECT from_json(payload, '{"a": "\u0056ARIANT",}') FROM t""",
    r"""SELECT json_transform(payload, '"\u0056ARIANT"') FROM t""",
    """SELECT json_transform(payload, to_json('VARIANT')) FROM t""",
    """SELECT from_json(payload, upper('"var\u0131ant"')) FROM t""",
    r"""SELECT from_json(payload, '"\x56ARIANT"'::BLOB::VARCHAR) FROM t""",
    # reservoir_quantile, called by its name.
    "SELECT list_aggregate([d], 'reservoir_quantile', []::DOUBLE[]) FROM t",
    "SELECT list_aggr([d], 'Reservoir_Quantile', 0.5, 2147483647) FROM t",
    "SELECT list_aggregate([d], concat('reservoir_', 'quantile'), []::DOUBLE[]) FROM t",
    # A name DuckDB takes apart one part after the other.
    pytest.param("SELECT payload" + ".a" * 1_000 + " FROM t", id="a name of 1,001 parts"),
]

HARMLESS = [
    "SELECT lead(id) OVER (ORDER BY id) FROM t",
    "SELECT lag(id, 1) OVER (ORDER BY id), lag(id, 2, -1) OVER (ORDER BY id), lead(id, -3) OVER (ORDER BY id) FROM t",
    "SELECT lead(id, n) OVER (ORDER BY id), lead(id, t.n::INT) OVER (ORDER BY id) FROM t",
    "SELECT lead(id, n + 1) OVER (ORDER BY id), lag(id, (n % 7) * 2) OVER (ORDER BY id) FROM t",
    "SELECT n + 1 AS o, lag(id, o) OVER (ORDER BY id) FROM t",
    "SELECT lag(id, coalesce(n, 1)) OVER (ORDER BY id), lag(id, CASE WHEN n > 3 THEN 1 ELSE 2 END) OVER () FROM t",
    "SELECT lag(id, day(ts)) OVER (ORDER BY id), lag(id, date_part('day', ts)) OVER (ORDER BY id) FROM t",
    "SELECT lag(id, (SELECT max(n) FROM t)) OVER (ORDER BY id) FROM t",
    "SELECT ntile(4) OVER (ORDER BY d ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING), percent_rank() OVER (ORDER BY d) FROM t",
    "SELECT ntile(4 ORDER BY d) OVER (PARTITION BY n) FROM t",
    "SELECT ntile(4 ORDER BY d) OVER (ORDER BY id ROWS BETWEEN 3 PRECEDING AND 3 FOLLOWING) FROM t",
    "SELECT percent_rank(ORDER BY d) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM t",
    "SELECT lead(d, 1 ORDER BY d) OVER (ORDER BY id), lag(d ORDER BY d DESC) OVER (PARTITION BY n) FROM t",
    "SELECT reservoir_quantile(d, 0.5), reservoir_quantile(d, [0.1, 0.9]), reservoir_quantile(d, 0.5, 100) FROM t",
    "SELECT reservoir_quantile(d, 0.5::FLOAT), reservoir_quantile(d, [0.1, 0.9]::DOUBLE[]) FROM t",
    "SELECT json_structure(payload), json_structure(t.payload), json_structure(payload::JSON) FROM t",
    "SELECT json_group_structure(payload), json_structure(max(payload)) FROM t",
    """SELECT json_contains(payload, '"a"'), json_contains(payload->'$.tags', '{"a": [1]}') FROM t""",
    "SELECT id FROM t WHERE json_contains(json_extract(payload, '$.tags'), to_json(id))",
    """SELECT json_merge_patch(payload, json_object('id', id + 1)), json_merge_patch(payload, '{"a": null}') FROM t""",
    """SELECT from_json(payload, '{"a": "INTEGER", "b": ["VARCHAR"]}'), json_transform(payload, '{"a": "INTEGER"}') FROM t""",
    f"SELECT from_json(q.x, '[\"JSON\"]') FROM (SELECT {DEEP} x FROM t) q",
    "WITH a AS (SELECT id, json_structure(payload) s FROM t) SELECT s, count(*) FROM a GROUP BY s",
    "SELECT r.s FROM (SELECT 1 a FROM t) q, (SELECT json_structure(p.payload) s FROM t p) r",
    "SELECT t.payload->'$.a' AS payload, json_structure(payload) FROM t",
    "SELECT json_structure(t.payload) FROM t, UNNEST([1, 2]) u(x)",
    "SELECT max(j.id) FROM t, LATERAL json_tree(payload) j",
    "SELECT max(j.id) FROM t, LATERAL json_tree(t.payload->'$.tags') j",
    "SELECT max(j.id) FROM (SELECT 1 a FROM t) q, t p, LATERAL json_tree(p.payload) j",
    "WITH a AS (SELECT id FROM t) SELECT json_structure(p.payload) FROM t p JOIN a ON a.id = p.id",
    "SELECT json_structure(t.payload) FROM t WHERE t.id IN (SELECT t.id FROM t)",
    "SELECT (SELECT json_structure(t.payload)) FROM t",
    """SELECT from_json(payload, '{"variant": "VARCHAR", "caf\\u00e9": "JSON"}') FROM t""",
    "SELECT from_json(payload, json_object('a', 'INTEGER')), from_json(payload, {'a': 'INTEGER'}::JSON) FROM t",
    "SELECT list_aggregate([d, 1], 'sum'), list_aggregate([d, 1], 'reservoir_quantile', 0.5), list_aggr([d], 'max') FROM t",
    pytest.param("SELECT payload" + ".a" * 900 + " FROM t", id="a name of 901 parts"),
    """SELECT json_structure('[1, {"a": "[[[["}]') FROM t""",
    "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM t u WHERE json_contains(u.payload, '1') AND u.id = t.id)",
]


@pytest.mark.parametrize("sql", DEADLY)
def test_a_call_duckdb_can_crash_on_is_refused(sql):
    with pytest.raises(ValueError, match="which ends the server process") as refusal:
        reading.engine_reading(sql)
    assert "SUPERTABLE_DUCKDB_ALLOW_CRASHING_CALLS" in str(refusal.value)


@pytest.mark.parametrize("sql", HARMLESS)
def test_the_same_function_is_admitted_where_it_cannot(sql):
    assert reading.engine_reading(sql).template


def test_a_chain_of_names_is_followed_once_each():
    names = ", ".join(f"o{i - 1} + o{i - 1} AS o{i}" for i in range(1, 70))
    with pytest.raises(ValueError, match="which ends the server process"):
        reading.engine_reading(f"SELECT 1 AS o0, {names}, lead(id, o69) OVER () FROM t")
    names = ", ".join(f"json_array(p{i - 1}, p{i - 1}) AS p{i}" for i in range(1, 60))
    assert reading.engine_reading(f"SELECT payload AS p0, {names}, json_structure(p59) FROM t").template


def test_the_refusal_says_what_to_write_instead():
    with pytest.raises(ValueError, match=r"^lead\(\) with this offset .* write the offset as a whole number"):
        reading.engine_reading(f"SELECT lead(id, {LEAST}) OVER () FROM t")
    with pytest.raises(ValueError, match=r"^json_structure\(\) on a document the query puts together .* column, in the SELECT"):
        reading.engine_reading("WITH a AS (SELECT payload p FROM t) SELECT json_structure(p) FROM a")


@pytest.mark.parametrize("predicate", [
    f"json_contains({DEEP}, '1')",
    f"json_structure({DEEP}) IS NULL",
    f"len(list_filter([{DEEP}], payload -> json_contains(payload, '1'))) = 0",
    f"'x' IN (SELECT json_structure(y) FROM (VALUES ({DEEP})) v(y))",
    "json_deserialize_sql(payload) IS NULL",
    f"coalesce(NULL::VARIANT, [({DEEP})::JSON]) IS NULL",
])
def test_a_row_filter_that_comes_with_a_share_is_held_to_the_same(predicate):
    with pytest.raises(ValueError):
        admit_row_predicate(predicate)


@pytest.mark.parametrize("predicate", [
    "json_contains(payload, '1')", "json_contains(payload->'$.tags', '1')", "id > 1",
])
def test_a_row_filter_over_the_row_itself_is_admitted(predicate):
    assert admit_row_predicate(predicate) == predicate


def test_the_setting_admits_them_again(monkeypatch):
    from supertable.utils import engine_hazards

    monkeypatch.setattr(engine_hazards, "settings", dataclasses.replace(
        engine_hazards.settings, SUPERTABLE_DUCKDB_ALLOW_CRASHING_CALLS=True))
    reading.reset_engine_reading()
    try:
        for sql in DEADLY[:-1]:
            assert reading.engine_reading(sql).template
    finally:
        reading.reset_engine_reading()

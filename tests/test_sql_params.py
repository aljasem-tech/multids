"""Named placeholders, call forms and counts that make the SQL connectors interchangeable."""

from __future__ import annotations

import json
from datetime import datetime
from decimal import Decimal
from typing import Any
from unittest.mock import MagicMock, patch

import pytest

from multids.contracts import ConflictResolution, SchemaDescription, SchemaField, check_conflict_resolution
from multids.schema import coerce_record, dump_document, split_bulk_insert_args
from multids.sql_params import FORMAT, NUMERIC, QMARK, bind_params, escape_colons

QUERY = "SELECT * FROM t WHERE a = :a AND b > :b_2 AND c <> :a"


def test_every_style_from_the_same_query():
    named = {"a": 1, "b_2": 2, "unused": 3}
    assert bind_params(QUERY, None, named, NUMERIC) == (
        "SELECT * FROM t WHERE a = $1 AND b > $2 AND c <> $1",
        [1, 2],
    )
    assert bind_params(QUERY, None, named, FORMAT) == (
        "SELECT * FROM t WHERE a = %(a)s AND b > %(b_2)s AND c <> %(a)s",
        {"a": 1, "b_2": 2},
    )
    assert bind_params(QUERY, None, named, QMARK) == (
        "SELECT * FROM t WHERE a = ? AND b > ? AND c <> ?",
        [1, 2, 1],
    )
    assert bind_params(QUERY, named, {}, QMARK) == bind_params(QUERY, None, named, QMARK)


@pytest.mark.parametrize(
    "untouched",
    [
        "':a'",
        "'it''s :a'",
        r"E'\' :a'",
        '":a"',
        '"x"":a"',
        "x::a",
        "x[1:a]",
        "-- :a\n",
        "/* :a\n :a */",
        "$$ :a $$",
        "$tag$ :a $$ :a $tag$",
        "12:a",
    ],
)
@pytest.mark.parametrize("style", [NUMERIC, FORMAT, QMARK])
def test_text_that_only_looks_like_a_placeholder(untouched: str, style: str):
    marker = {NUMERIC: "$1", FORMAT: "%(a)s", QMARK: "?"}[style]
    query, values = bind_params(f"SELECT {untouched} , :a", None, {"a": 5}, style)
    assert query == f"SELECT {untouched} , {marker}"
    assert values == ({"a": 5} if style == FORMAT else [5])


def test_brackets_quote_names_only_in_sql_server():
    query = "SELECT ARRAY[:a], [:a]"
    assert bind_params(query, None, {"a": 1}, NUMERIC)[0] == "SELECT ARRAY[$1], [$1]"
    assert bind_params("SELECT [:a], :a", None, {"a": 1}, QMARK) == ("SELECT [:a], ?", [1])


def test_percent_signs_are_kept_for_psycopg2():
    query, values = bind_params("SELECT 5 % 2, 'a%' WHERE x LIKE :a", None, {"a": "b%"}, FORMAT)
    assert query % {"a": "V"} == "SELECT 5 % 2, 'a%' WHERE x LIKE V"
    assert values == {"a": "b%"}


def test_driver_styles_still_work():
    assert bind_params("a = $1 AND b = $2", None, {"x": 1, "y": 2}, NUMERIC) == ("a = $1 AND b = $2", [1, 2])
    assert bind_params("a = %s", (1,), {}, FORMAT) == ("a = %s", (1,))
    assert bind_params("a = %(x)s", {"x": 1}, {}, FORMAT) == ("a = %(x)s", {"x": 1})
    assert bind_params("LIKE 'a%'", None, {}, FORMAT) == ("LIKE 'a%'", None)
    assert bind_params("a = ?", [1], {}, QMARK) == ("a = ?", [1])
    assert bind_params("SELECT 1", None, {}, QMARK) == ("SELECT 1", [])


def test_wrong_parameters_are_reported():
    with pytest.raises(ValueError, match="missing value for parameter b_2"):
        bind_params(QUERY, None, {"a": 1}, NUMERIC)
    with pytest.raises(ValueError, match="not both"):
        bind_params(QUERY, [1], {"a": 1, "b_2": 2}, QMARK)
    with pytest.raises(ValueError, match="no :name placeholder for a"):
        bind_params("a = ?", None, {"a": 1}, QMARK)


def test_both_sql_server_bulk_insert_forms():
    mappings = [{"id": 1}]
    assert split_bulk_insert_args(mappings, (), {}, 1000) == (None, mappings, 1000)
    assert split_bulk_insert_args(mappings, (50,), {}, 1000) == (None, mappings, 50)
    assert split_bulk_insert_args(mappings, (), {"batch_size": 50}, 1000) == (None, mappings, 50)
    assert split_bulk_insert_args(["id"], ([[1]],), {}, 1000) == (["id"], [[1]], 1000)
    assert split_bulk_insert_args(["id"], ([[1]], 5), {}, 1000) == (["id"], [[1]], 5)
    assert split_bulk_insert_args(["id"], ([[1]],), {"batch_size": 5}, 1000) == (["id"], [[1]], 5)
    assert split_bulk_insert_args([[1]], (), {"columns": ("id",)}, 1000) == (["id"], [[1]], 1000)
    with pytest.raises(TypeError, match="unexpected kwargs"):
        split_bulk_insert_args(mappings, (), {"size": 1}, 1000)


@patch("multids.connectors.sync.mssql.pyodbc")
def test_sql_server_counts_rows_and_quotes_columns(mock_pyodbc: Any):
    from multids.connectors.sync.mssql import SyncMSSQLConnector

    cursor = mock_pyodbc.connect.return_value.cursor.return_value
    connector = SyncMSSQLConnector(dsn="x")

    cursor.rowcount = 0
    assert connector.delete("t", "7").items_written == 0
    cursor.execute.assert_called_with("DELETE FROM t WHERE id = ?", ["7"])
    cursor.rowcount = -1
    assert connector.execute("CREATE TABLE x (id INT)").items_written == 1

    connector.bulk_insert("t", [{"order": 1, "[kept]": 2, "a]b": 3}])
    assert cursor.executemany.call_args[0][0] == "INSERT INTO t ([order],[kept],[a]]b]) VALUES (?,?,?)"


def test_custom_conflict_resolution_explains_what_to_do():
    with pytest.raises(ValueError, match="deprecated and not supported"):
        check_conflict_resolution(ConflictResolution.CUSTOM)
    with pytest.raises(ValueError, match="invalid conflict_resolution"):
        check_conflict_resolution("other")
    check_conflict_resolution("skip")


def test_documents_accept_values_from_sql_drivers():
    document = {"d": Decimal("2"), "x": Decimal("2.5"), "t": datetime(2024, 1, 2), "b": b"\x00", "n": [Decimal("1")]}
    assert json.loads(dump_document(document)) == {
        "d": 2,
        "x": 2.5,
        "t": "2024-01-02T00:00:00",
        "b": "AA==",
        "n": [1],
    }


@pytest.mark.parametrize("mode, calls", [("insert_or_update", [1000, 1000, 500]), ("ignore", None)])
def test_mysql_upserts_send_many_rows_per_statement(mode: str, calls: list[int] | None):
    from multids.connectors.sync.sql import SyncMySQLConnector

    connector = SyncMySQLConnector("mysql+pymysql://u:p@localhost/db")
    connector._engine = MagicMock()
    execute = connector._engine.begin.return_value.__enter__.return_value.execute
    execute.return_value.rowcount = 1

    result = connector.upsert("t", [{"id": i, "n": i} for i in range(2500)], conflict_columns=["id"], upsert_mode=mode)

    assert result.items_written == 2500
    if calls:
        assert [len(call[0][1]) for call in execute.call_args_list] == calls
    else:
        assert execute.call_count == 2500


def _opensearch(backend: str, monkeypatch: Any) -> tuple[Any, list[list[dict]]]:
    """Return an OpenSearch connector and the bulk requests it sends."""
    from multids.connectors.opensearch import OpenSearchConnector
    from multids.connectors.sync.opensearch import SyncOpenSearchConnector

    requests: list[list[dict]] = []
    response = MagicMock(status_code=200)
    response.json.return_value = {"errors": False}

    def record(content: str) -> Any:
        requests.append([json.loads(line) for line in content.splitlines()])
        return response

    async def send_async(method: str, path: str, **kwargs: Any) -> Any:
        return record(kwargs["content"])

    connector: Any = (OpenSearchConnector if backend == "async" else SyncOpenSearchConnector)("http://localhost:9200")
    send = send_async if backend == "async" else lambda method, path, **kwargs: record(kwargs["content"])
    monkeypatch.setattr(connector, "_request", send)
    return connector, requests


async def _resolve(value: Any) -> Any:
    return await value if hasattr(value, "__await__") else value


@pytest.mark.parametrize("backend", ["async", "sync"])
@pytest.mark.asyncio
async def test_opensearch_upsert_sends_document_ids(backend: str, monkeypatch: Any):
    connector, requests = _opensearch(backend, monkeypatch)

    result = await _resolve(connector.upsert("i", [{"id": 7, "a": 1}, {"_id": "x", "id": 8}]))
    await _resolve(connector.upsert("i", [{"a": 1, "b": "é"}], conflict_columns=["a", "b"]))

    assert result.items_written == 2
    assert requests == [
        [
            {"index": {"_index": "i", "_id": "7"}},
            {"id": 7, "a": 1},
            {"index": {"_index": "i", "_id": "x"}},
            {"id": 8},
        ],
        [{"index": {"_index": "i", "_id": '[1, "é"]'}}, {"a": 1, "b": "é"}],
    ]
    with pytest.raises(ValueError, match="needs a value for id in every record"):
        await _resolve(connector.upsert("i", [{"a": 1}]))


@pytest.mark.parametrize("backend", ["async", "sync"])
@pytest.mark.asyncio
async def test_opensearch_bulk_writes_are_safe_to_retry_and_counted(backend: str, monkeypatch: Any):
    connector, requests = _opensearch(backend, monkeypatch)

    result = await _resolve(connector.bulk_write("i", [{"id": 1}, {"id": 1}, {"id": 1}]))

    assert result.items_written == 3
    ids = [line["index"]["_id"] for line in requests[0][::2]]
    assert len(set(ids)) == 3


@pytest.mark.parametrize("backend", ["async", "sync"])
@pytest.mark.asyncio
async def test_opensearch_schema_is_read_from_the_mapping(backend: str, monkeypatch: Any):
    connector, _ = _opensearch(backend, monkeypatch)
    response = MagicMock(status_code=200)
    response.json.return_value = {
        "real-index": {"mappings": {"properties": {"ok": {"type": "boolean"}, "o": {"properties": {}}}}}
    }

    async def send_async(*args: Any, **kwargs: Any) -> Any:
        return response

    monkeypatch.setattr(connector, "_request", send_async if backend == "async" else lambda *a, **k: response)

    schema = await _resolve(connector.discover_schema("alias"))
    response.status_code = 404
    missing = await _resolve(connector.discover_schema("missing"))

    assert {field.name: field.multids_type for field in schema.fields} == {"ok": "boolean", "o": "json"}
    assert missing.fields == ()


def test_opensearch_values_are_converted_only_where_needed():
    fields = (
        SchemaField(name="ok", type="boolean", multids_type="boolean"),
        SchemaField(name="tags", type="keyword", multids_type="string"),
        SchemaField(name="data", type="object", multids_type="json"),
    )
    schema = SchemaDescription(target="i", backend="opensearch", fields=fields)

    record = coerce_record(schema, {"ok": 1, "tags": ["a", "b"], "data": '{"a": 1}'})

    assert record == {"ok": True, "tags": ["a", "b"], "data": {"a": 1}}


@pytest.mark.parametrize(
    "query, expected",
    [
        ("SELECT 'x :name', :name", "SELECT 'x \\:name', :name"),
        ("SELECT '50%:00', \"a :b\"", "SELECT '50%\\:00', \"a \\:b\""),
        ("SELECT '12:00:00' AS t", "SELECT '12:00:00' AS t"),
        (r"SELECT 'it\'s :a', :b", r"SELECT 'it\'s \:a', :b"),
        ("SELECT 'it''s :a', :b", "SELECT 'it''s \\:a', :b"),
        ("SELECT `a :b`, 1 # :c\n, :d", "SELECT `a \\:b`, 1 # \\:c\n, :d"),
        ("SELECT 1 -- :a\n, :b /* :c */", "SELECT 1 -- \\:a\n, :b /* \\:c */"),
        ("SELECT 5--:a", "SELECT 5--:a"),
        ("SELECT /*! :a */ 1", "SELECT /*! :a */ 1"),
        (r"SELECT '\:already escaped'", r"SELECT '\:already escaped'"),
    ],
)
def test_colons_in_mysql_literals_are_no_placeholders(query: str, expected: str):
    assert escape_colons(query, mysql=True) == expected


def test_other_databases_do_not_escape_with_backslashes():
    query = r"SELECT 'c:\', :a, 'x :b'"
    assert escape_colons(query, mysql=False) == r"SELECT 'c:\', :a, 'x \:b'"

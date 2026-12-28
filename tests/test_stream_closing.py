"""Closing a stream early also closes the streams below it, which return the connection."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

from multids.connectors.mssql import MSSQLConnector
from multids.connectors.opensearch import OpenSearchConnector
from multids.connectors.postgres import PostgreSQLConnector
from multids.connectors.sql import MySQLConnector
from multids.jsonlines import read_json_lines

pytestmark = pytest.mark.asyncio


class Stream:
    """Stands in for a method that streams ``items``, and records that its stream was closed."""

    def __init__(self, *items: Any) -> None:
        self.items = items
        self.closed = False

    async def __call__(self, *args: Any, **kwargs: Any) -> Any:
        try:
            for item in self.items:
                yield item
        finally:
            self.closed = True


@pytest.mark.parametrize(
    ("connector", "method"),
    [
        (MySQLConnector, "stream_records"),
        (PostgreSQLConnector, "stream_records"),
        (MSSQLConnector, "stream_records"),
        (OpenSearchConnector, "scroll"),
    ],
)
async def test_read_closes_the_stream_below(connector: Any, method: str):
    stream = Stream({"id": 1}, {"id": 2})
    instance = connector.__new__(connector)
    setattr(instance, method, stream)
    records = instance.read("anything")
    assert await anext(records) == {"id": 1}
    await records.aclose()
    assert stream.closed


async def test_json_lines_close_the_object():
    stream = Stream(b'{"id": 1}\n{"id": 2}\n', b'{"id": 3}\n')
    records = read_json_lines(SimpleNamespace(read_stream=stream), "bucket", "key")  # type: ignore[arg-type]
    assert await anext(records) == {"id": 1}
    await records.aclose()
    assert stream.closed


@pytest.mark.parametrize(
    ("dialect", "all_rows", "dropped"), [("mysql", False, True), ("mysql", True, False), ("sqlite", False, False)]
)
async def test_only_an_unfinished_mysql_stream_gives_up_its_connection(dialect: str, all_rows: bool, dropped: bool):
    connection = AsyncMock()
    connection.stream.return_value = MagicMock(mappings=Stream({"id": 1}, {"id": 2}))
    opening = MagicMock(__aenter__=AsyncMock(return_value=connection))
    connector = MySQLConnector("mysql+asyncmy://user@localhost/shop")
    connector._text = lambda query: query  # type: ignore[method-assign, assignment]
    connector._engine = MagicMock(  # type: ignore[assignment]
        dialect=SimpleNamespace(name=dialect), connect=MagicMock(return_value=opening), dispose=AsyncMock()
    )
    rows = connector.fetch_rows("SELECT id FROM t")
    assert await anext(rows) == {"id": 1}
    if all_rows:
        assert [row async for row in rows] == [{"id": 2}]
    await rows.aclose()
    assert connection.invalidate.await_count == int(dropped)
    connection.close.assert_awaited_once()

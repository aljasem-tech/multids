"""Value conversion, batching, timeouts and checkpoint safety, without a database."""

from __future__ import annotations

import asyncio
import base64
import json
import uuid
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from enum import Enum
from typing import Any
from unittest.mock import MagicMock

import pytest

from multids.connectors.sync._pool import SyncPool
from multids.connectors.sync.postgres import SyncPostgreSQLConnector, _copy_buffer
from multids.contracts import BulkWriteResult, Capabilities, PoolConfig, SchemaDescription, SchemaField
from multids.error_mapping import map_sqlalchemy_error
from multids.errors import ConnectorConnectionError, ConnectorDataError
from multids.reliability import BatchReader, BatchTimeout
from multids.schema import coerce_record, map_sql_type, to_mssql_param, to_sql_param
from multids.workflows import FileCheckpointStore, RecordCopyResult, TransferCursor, stream_transfer, transfer


class Color(Enum):
    RED = "red"


def coerce(native_type: str, value: Any, backend: str = "postgres", multids_type: str | None = None) -> Any:
    field = SchemaField(name="v", type=native_type, multids_type=multids_type or map_sql_type(native_type))
    return coerce_record(SchemaDescription(target="t", backend=backend, fields=(field,)), {"v": value})["v"]


NOON = datetime(2024, 7, 1, 12, 0)
BERLIN_NOON = datetime(2024, 7, 1, 12, 0, tzinfo=timezone(timedelta(hours=2)))


@pytest.mark.parametrize(
    "native_type, value, expected",
    [
        ("integer", Decimal("5"), 5),
        ("integer", Decimal("5.5"), Decimal("5.5")),
        ("integer", float("nan"), None),
        ("integer", "x", "x"),
        ("numeric", "12345678901234567890.123456789", Decimal("12345678901234567890.123456789")),
        ("numeric", 2**70, 2**70),
        ("numeric", "n/a", "n/a"),
        ("double precision", Decimal("0.5"), 0.5),
        ("double precision", "1.5", 1.5),
        ("boolean", "no", False),
        ("boolean", "maybe", "maybe"),
        ("boolean", 5, 5),
        ("boolean", b"\x01", True),
        ("text", b"caf\xc3\xa9", "café"),
        ("text", b"\xff", b"\xff"),
        ("text", {"a": 1}, '{"a": 1}'),
        ("text", Color.RED, "red"),
        ("ARRAY", ["a"], ["a"]),
        ("interval", timedelta(1), timedelta(1)),
        ("timestamp without time zone", NOON, NOON),
        ("timestamp without time zone", "2024-07-01 12:00:00", NOON),
        ("timestamp without time zone", "2024-07-01T12:00:00Z", NOON),
        ("timestamp without time zone", BERLIN_NOON, datetime(2024, 7, 1, 10, 0)),
        ("timestamp without time zone", date(2024, 7, 1), datetime(2024, 7, 1)),
        ("timestamp without time zone", "soon", "soon"),
        ("timestamp with time zone", NOON, NOON.replace(tzinfo=timezone.utc)),
        ("timestamp with time zone", BERLIN_NOON, BERLIN_NOON),
        ("date", "2024-07-01", date(2024, 7, 1)),
        ("date", datetime(2024, 7, 1), date(2024, 7, 1)),
        ("date", NOON, NOON),
        ("time without time zone", timedelta(hours=1, microseconds=5), time(1, 0, 0, 5)),
        ("time without time zone", timedelta(hours=30), timedelta(hours=30)),
        ("time without time zone", "01:02:03", time(1, 2, 3)),
        ("year", 2024, 2024),
        ("bytea", memoryview(b"\x00\x01"), b"\x00\x01"),
        ("jsonb", '{"a": 1}', '{"a": 1}'),
        ("jsonb", {"a": 1}, {"a": 1}),
    ],
)
def test_coercion_for_sql_keeps_the_value(native_type: str, value: Any, expected: Any):
    result = coerce(native_type, value)
    if expected is None:
        assert result is value  # NaN is not equal to itself.
    else:
        assert result == expected
        assert type(result) is type(expected)


@pytest.mark.parametrize(
    "native_type, multids_type, value, expected",
    [
        ("date", "datetime", NOON, "2024-07-01T12:00:00"),
        ("double", "decimal", Decimal("1.5"), 1.5),
        ("binary", "bytes", b"\x00\xff", base64.b64encode(b"\x00\xff").decode()),
        ("binary", "bytes", "AP8=", "AP8="),
        ("object", "json", '{"a": 1}', {"a": 1}),
        ("object", "json", "not json", "not json"),
    ],
)
def test_coercion_for_opensearch_is_json_serializable(native_type, multids_type, value, expected):
    result = coerce(native_type, value, "opensearch", multids_type)
    assert result == expected
    json.dumps(result)


def test_sql_params_convert_only_what_drivers_reject():
    identifier = uuid.uuid4()
    assert to_sql_param({"é": [Decimal("1.10"), NOON, identifier, Color.RED]}) == (
        f'{{"é": ["1.10", "2024-07-01T12:00:00", "{identifier}", "red"]}}'
    )
    assert to_sql_param([1, None]) == "[1, null]"
    assert to_sql_param(identifier) == str(identifier)
    assert to_sql_param(Color.RED) == "red"
    for value in (None, True, 1, 1.5, "x", b"x", Decimal("1.1"), NOON):
        assert to_sql_param(value) is value
    with pytest.raises(TypeError, match="not JSON serializable"):
        to_sql_param({"x": object()})


def test_sql_server_gets_times_as_text():
    assert to_mssql_param(time(1, 2, 3, 456)) == "01:02:03.000456"
    assert to_mssql_param([1]) == "[1]"
    assert to_mssql_param(NOON) is NOON


@pytest.mark.parametrize(
    "value, is_json, expected",
    [
        (b"\x00\n\\", False, "\\\\x000a5c"),
        (memoryview(b"\x01"), False, "\\\\x01"),
        ({"a": 'q"\n'}, False, '{"a": "q\\\\"\\\\n"}'),
        ([1, "a"], True, '[1, "a"]'),
        (["a", None, 'q"', "b\\"], False, '{"a",NULL,"q\\\\"","b\\\\\\\\"}'),
        ([[1, 2], [3, 4]], False, '{{"1","2"},{"3","4"}}'),
        (timedelta(days=-1, seconds=5, microseconds=7), False, "-1 days 5.000007 seconds"),
        (Color.RED, False, "red"),
        ("\\N", False, "\\\\N"),
        (None, False, "\\N"),
    ],
)
def test_copy_text_format(value: Any, is_json: bool, expected: str):
    assert _copy_buffer(["v"], [{"v": value}], {"v"} if is_json else ()).read() == expected + "\n"


def test_sync_postgres_reads_the_table_only_when_a_list_needs_it():
    """An insert-only database role cannot SELECT."""
    connector = SyncPostgreSQLConnector("postgresql://localhost/db")
    connection = MagicMock(closed=0)
    connector._pool = SyncPool(lambda: connection, PoolConfig())
    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.description = [("v", 3802)]

    connector.write_records("t", [{"v": {"a": 1}}])
    cursor.execute.assert_not_called()

    connector.write_records("t", [{"v": [1]}])
    cursor.execute.assert_called_once_with('SELECT "v" FROM t LIMIT 0')


def _driver_error(module: str, *args: Any) -> Exception:
    error_type = type("OperationalError", (Exception,), {"__module__": module})
    wrapper = type("OperationalError", (Exception,), {})("wrapped")
    wrapper.orig = error_type(*args)
    return wrapper


@pytest.mark.parametrize("module", ["pymysql.err", "asyncmy.errors"])
def test_mysql_rejections_are_not_connection_errors(module: str):
    for code in (3140, 1366):
        assert isinstance(map_sqlalchemy_error(_driver_error(module, code, "x"), operation="o"), ConnectorDataError)
    for args in ((2013, "lost"), (1045, "denied"), (1213, "deadlock"), ()):
        error = map_sqlalchemy_error(_driver_error(module, *args), operation="o")
        assert isinstance(error, ConnectorConnectionError)


# -- batches and timeouts ------------------------------------------------------------------------------------------


async def _consume(records: Any, timeout: float | None, write_seconds: float = 0.0) -> list[list[int]]:
    batches = []
    async with BatchTimeout(timeout, "test.write") as limit:
        async for batch in limit.batches(records, 2):
            await asyncio.sleep(write_seconds)
            batches.append(batch)
    return batches


@pytest.mark.asyncio
async def test_batches_from_sync_and_async_sources():
    async def source():
        for i in range(5):
            yield i

    assert await _consume(range(5), None) == [[0, 1], [2, 3], [4]]
    assert await _consume(source(), 5) == [[0, 1], [2, 3], [4]]
    assert await _consume([], 5) == []
    assert list(BatchReader().batches(range(5), 2)) == [[0, 1], [2, 3], [4]]


@pytest.mark.asyncio
async def test_timeout_limits_each_batch_not_the_whole_write():
    async def slow_source():
        for i in range(4):
            await asyncio.sleep(0.6)  # Together, these are longer than the timeout.
            yield i

    assert await _consume(slow_source(), 2.0, write_seconds=0.01) == [[0, 1], [2, 3]]

    with pytest.raises(ConnectorConnectionError, match="test.write timed out after 0.05s"):
        await _consume(range(4), 0.05, write_seconds=5)


@pytest.mark.asyncio
async def test_batch_timeout_does_not_swallow_cancellation():
    task = asyncio.create_task(_consume(range(4), 30, write_seconds=30))
    await asyncio.sleep(0.01)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


# -- checkpoints ---------------------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "content", ["", '{"records_copied": 1', "[]", '{"records_copied": "x", "batches_written": 1}']
)
def test_damaged_checkpoint_is_reported_instead_of_starting_again(tmp_path, content: str):
    path = tmp_path / "c.json"
    path.write_text(content, encoding="utf-8")
    with pytest.raises(ValueError, match="is damaged"):
        FileCheckpointStore(str(path)).load()


def test_interrupted_save_keeps_the_previous_checkpoint(tmp_path, monkeypatch):
    store = FileCheckpointStore(str(tmp_path / "c.json"))
    store.save(RecordCopyResult(10, 1, records_read=10))

    def interrupted(*args, **kwargs):
        raise KeyboardInterrupt

    monkeypatch.setattr("multids.workflows.os.fsync", interrupted)
    with pytest.raises(KeyboardInterrupt):
        store.save(RecordCopyResult(20, 2, records_read=20))

    assert store.load() == RecordCopyResult(10, 1, records_read=10)


def test_save_retries_while_another_program_holds_the_file(tmp_path, monkeypatch):
    import os

    replace, calls = os.replace, []

    def busy_twice(source, target):
        calls.append(target)
        if len(calls) < 3:
            raise PermissionError
        replace(source, target)

    monkeypatch.setattr("multids.workflows.os.replace", busy_twice)
    store = FileCheckpointStore(str(tmp_path / "c.json"))
    store.save_cursor(TransferCursor("x", 1, 1))
    assert store.load_cursor() == TransferCursor("x", 1, 1)
    assert store.load() is None

    monkeypatch.setattr("multids.workflows.os.replace", MagicMock(side_effect=PermissionError))
    with pytest.raises(PermissionError):
        store.save(RecordCopyResult(1, 1))


# -- transfers -----------------------------------------------------------------------------------------------------


class Source:
    def __init__(self, count: int):
        self.count = count
        self.closed = False

    async def read(self, target: Any, **kwargs: Any):
        try:
            for i in range(self.count):
                yield {"id": i}
        finally:
            self.closed = True


class Destination:
    capabilities = Capabilities(upsert=True)

    def __init__(self) -> None:
        self.inserted: list[int] = []
        self.rows: dict[int, dict] = {}
        self.upsert_options: dict = {}
        self.fail_on: int | None = None
        self.running = 0

    async def bulk_write(self, target: str, records: list[dict], **kwargs: Any) -> BulkWriteResult:
        self.running += 1
        try:
            first = records[0]["id"]
            await asyncio.sleep(0.05 if first else 0)
            if first == self.fail_on:
                raise RuntimeError("write failed")
            self.inserted += [record["id"] for record in records]
        finally:
            self.running -= 1
        return BulkWriteResult(len(records))

    async def upsert(self, target: str, records: list[dict], **kwargs: Any) -> BulkWriteResult:
        self.upsert_options = kwargs
        self.rows.update({record["id"]: record for record in records})
        return BulkWriteResult(len(records))


OPTIONS: dict[str, Any] = {"destination_target": "t", "batch_size": 2}


@pytest.mark.asyncio
async def test_upsert_mode_passes_options_on():
    destination = Destination()
    options = {"conflict_columns": ["id"]}

    result = await transfer(Source(5), destination, write_mode="upsert", destination_kwargs=options, **OPTIONS)

    assert result.records_copied == 5
    assert (sorted(destination.rows), destination.inserted) == ([0, 1, 2, 3, 4], [])
    assert destination.upsert_options == options


@pytest.mark.asyncio
async def test_invalid_write_mode_is_rejected_before_reading():
    destination = Destination()
    with pytest.raises(ValueError, match="invalid write_mode"):
        await transfer(Source(1), destination, write_mode="merge", **OPTIONS)
    destination.capabilities = Capabilities()
    with pytest.raises(ValueError, match="not supported by Destination"):
        await transfer(Source(1), destination, write_mode="upsert", **OPTIONS)


@pytest.mark.asyncio
async def test_failed_concurrent_transfer_leaves_nothing_running(tmp_path):
    source, destination = Source(20), Destination()
    destination.fail_on = 4
    path = tmp_path / "c.json"

    with pytest.raises(RuntimeError, match="write failed"):
        await transfer(source, destination, concurrency=3, checkpoint_path=str(path), **OPTIONS)

    assert destination.running == 0
    assert source.closed
    written = list(destination.inserted)
    await asyncio.sleep(0.1)
    assert destination.inserted == written
    assert json.loads(path.read_text())["records_read"] == 4


@pytest.mark.asyncio
async def test_stopping_a_stream_early_closes_the_source():
    source, destination = Source(20), Destination()
    stream = stream_transfer(source, destination, **OPTIONS)
    async for _ in stream:
        break
    await stream.aclose()
    assert source.closed
    assert destination.inserted == [0, 1]


@pytest.mark.asyncio
async def test_new_run_ignores_and_removes_an_old_checkpoint(tmp_path):
    path = tmp_path / "c.json"
    options = {**OPTIONS, "checkpoint_path": str(path)}
    await transfer(Source(10), Destination(), **options)

    # A new run that dies before its first batch must not leave the old position behind.
    failing = Destination()
    failing.fail_on = 0
    with pytest.raises(RuntimeError):
        await transfer(Source(10), failing, **options)
    assert not path.exists()

    destination = Destination()
    await transfer(Source(10), destination, resume=True, **options)
    assert destination.inserted == list(range(10))


@pytest.mark.asyncio
async def test_cursor_is_saved_with_every_batch_and_kept_when_nothing_is_new(tmp_path):
    options = {**OPTIONS, "checkpoint_path": str(tmp_path / "c.json"), "cursor_field": "id"}
    failing = Destination()
    failing.fail_on = 4
    with pytest.raises(RuntimeError):
        await transfer(Source(6), failing, **options)
    assert FileCheckpointStore(options["checkpoint_path"]).load_cursor() == TransferCursor(3, 4, 2, 4)

    assert (await transfer(Source(6), Destination(), resume=True, **options)).cursor == 5
    again = await transfer(Source(6), Destination(), resume=True, **options)
    assert (again.records_copied, again.cursor) == (0, 5)

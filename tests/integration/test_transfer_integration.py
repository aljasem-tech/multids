"""Transfers between real databases, including interrupted ones.

A pair of databases runs when both connection variables are set. See ``sql_backends.py``.
"""

from __future__ import annotations

import json
import subprocess
import sys
import time
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, AsyncIterator

import pytest
import pytest_asyncio
from sql_backends import ASYNC_BACKENDS, BACKENDS, resolve
from test_sql_data_safety import RECORDS, Database, normalize

from multids.workflows import transfer

pytestmark = [pytest.mark.real_integration, pytest.mark.asyncio]

PAIRS = [(source, destination) for source in BACKENDS for destination in ASYNC_BACKENDS]
CROSS_PAIRS = [("mysql-async", "postgres-async"), ("postgres-async", "mysql-async"), ("postgres-async", "mssql-async")]
ROWS = 3_000


class Pair:
    def __init__(self, source: str, destination: str):
        self.names = (source, destination)
        self.source = Database(source)
        self.destination = Database(destination)

    async def close(self) -> None:
        await self.source.close()
        await self.destination.close()


@pytest_asyncio.fixture
async def pair(request: pytest.FixtureRequest) -> AsyncIterator[Pair]:
    databases = Pair(*request.param)
    try:
        yield databases
    finally:
        await databases.close()


def pairs(values: list[tuple[str, str]]) -> Any:
    return pytest.mark.parametrize("pair", values, indirect=True, ids=["->".join(value) for value in values])


@pairs(PAIRS)
@pytest.mark.parametrize("write_mode", ["insert", "upsert"])
async def test_every_value_survives_a_transfer(pair: Pair, write_mode: str):
    source, destination = await pair.source.table(), await pair.destination.table()
    await resolve(pair.source.connector.write_records(source, RECORDS))

    result = await transfer(
        pair.source.connector,
        pair.destination.connector,
        source_target=f"SELECT * FROM {source} ORDER BY id",
        destination_target=destination,
        batch_size=2,
        write_mode=write_mode,
    )

    assert result.records_copied == len(RECORDS)
    assert [normalize(row) for row in await pair.destination.rows(destination)] == RECORDS


async def _numbers(database: Database, rows: int = ROWS) -> str:
    table = await database.table("id INT PRIMARY KEY, name VARCHAR(40)")
    await resolve(database.connector.write_records(table, ({"id": i, "name": f"row {i}"} for i in range(rows))))
    return table


def _start_worker(pair: Pair, source: str, destination: str, checkpoint: Path, crash_after: int) -> subprocess.Popen:
    worker = Path(__file__).with_name("transfer_worker.py")
    return subprocess.Popen(
        [sys.executable, str(worker), *pair.names, source, destination, str(checkpoint), str(crash_after)]
    )


def _checkpoint_position(checkpoint: Path) -> int:
    try:
        return json.loads(checkpoint.read_text(encoding="utf-8"))["records_read"]
    except (FileNotFoundError, PermissionError):
        return 0


def _final_position(checkpoint: Path) -> int:
    """Read the checkpoint of a killed process. Windows can deny access for a moment."""
    deadline = time.monotonic() + 10
    while True:
        try:
            return json.loads(checkpoint.read_text(encoding="utf-8"))["records_read"]
        except PermissionError:
            if time.monotonic() > deadline:
                raise
            time.sleep(0.01)


async def _assert_complete(pair: Pair, destination: str) -> None:
    rows = await pair.destination.rows(destination, "id, name")
    assert rows == [{"id": i, "name": f"row {i}"} for i in range(ROWS)]


@pairs(CROSS_PAIRS)
async def test_crash_between_commit_and_checkpoint_loses_and_duplicates_nothing(pair: Pair, tmp_path: Path):
    source, destination = await _numbers(pair.source), await pair.destination.table(
        "id INT PRIMARY KEY, name VARCHAR(40)"
    )
    checkpoint = tmp_path / "checkpoint.json"

    assert _start_worker(pair, source, destination, checkpoint, crash_after=7).wait(timeout=60) == 9

    # The seventh batch is in the database, but the checkpoint does not know about it.
    assert len(await pair.destination.rows(destination)) == 350
    assert _checkpoint_position(checkpoint) == 300

    assert _start_worker(pair, source, destination, checkpoint, crash_after=-1).wait(timeout=60) == 0
    await _assert_complete(pair, destination)


@pairs(CROSS_PAIRS)
async def test_killed_transfer_resumes_without_loss_or_duplicates(pair: Pair, tmp_path: Path):
    source, destination = await _numbers(pair.source), await pair.destination.table(
        "id INT PRIMARY KEY, name VARCHAR(40)"
    )
    checkpoint = tmp_path / "checkpoint.json"

    kills = 0
    for target in (200, 900):
        process = _start_worker(pair, source, destination, checkpoint, crash_after=-1)
        deadline = time.monotonic() + 60
        while _checkpoint_position(checkpoint) < target and process.poll() is None and time.monotonic() < deadline:
            time.sleep(0.002)
        process.kill()
        kills += process.wait(timeout=30) != 0
    assert kills == 2
    assert 900 <= _final_position(checkpoint) < ROWS

    assert _start_worker(pair, source, destination, checkpoint, crash_after=-1).wait(timeout=60) == 0
    await _assert_complete(pair, destination)


@pairs(CROSS_PAIRS)
async def test_concurrent_transfer_copies_everything_once(pair: Pair, tmp_path: Path):
    source, destination = await _numbers(pair.source), await pair.destination.table(
        "id INT PRIMARY KEY, name VARCHAR(40)"
    )

    result = await transfer(
        pair.source.connector,
        pair.destination.connector,
        source_target=f"SELECT * FROM {source} ORDER BY id",
        destination_target=destination,
        batch_size=100,
        concurrency=4,
        checkpoint_path=str(tmp_path / "checkpoint.json"),
    )

    assert (result.records_copied, result.batches_written) == (ROWS, 30)
    await _assert_complete(pair, destination)


@pairs([("mysql-async", "postgres-async"), ("postgres-sync", "postgres-async")])
async def test_times_are_utc_when_only_one_side_has_an_offset(pair: Pair):
    source = await pair.source.table("id INT PRIMARY KEY, a TIMESTAMP NULL, d DATE")
    destination = await pair.destination.table("id INT PRIMARY KEY, a TIMESTAMPTZ, d TIMESTAMP")
    moment = datetime(2024, 7, 1, 12, 30)
    await resolve(pair.source.connector.write_records(source, [{"id": 1, "a": moment, "d": date(2024, 7, 1)}]))

    await transfer(
        pair.source.connector,
        pair.destination.connector,
        source_target=f"SELECT * FROM {source}",
        destination_target=destination,
    )

    [row] = await pair.destination.rows(destination)
    assert row["a"] == moment.replace(tzinfo=timezone.utc)
    assert row["d"] == datetime(2024, 7, 1)

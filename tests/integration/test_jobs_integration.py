"""``multids run`` and ``multids check`` in their own process, against real databases."""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import time
from pathlib import Path
from typing import Any, AsyncIterator

import pytest
import pytest_asyncio
from sql_backends import VARIABLES, connect, table_name

pytestmark = [pytest.mark.real_integration, pytest.mark.asyncio]

DATABASES = ("postgres", "mysql", "mssql")
SETTING = {"postgres": "dsn", "mysql": "url", "mssql": "dsn"}


def multids(*args: str) -> subprocess.CompletedProcess:
    command = [sys.executable, "-m", "multids.cli", *args]
    environment = {**os.environ, "PYTHONIOENCODING": "utf-8"}
    return subprocess.run(command, capture_output=True, text=True, timeout=90, encoding="utf-8", env=environment)


class Shop:
    """A source table with orders in one database, and a file with jobs that copy them to another one."""

    def __init__(self, source: str, destination: str, directory: Path):
        self.source, self.destination = connect(f"{source}-async"), connect(f"{destination}-async")
        self.table, self.copy = table_name(), table_name()
        self.file = directory / "jobs.yaml"
        (directory / "secret").write_text(os.environ[VARIABLES[destination]], encoding="utf-8")
        common = f"source: from, destination: to, source_target: {self.table}, destination_target: {self.copy}"
        self.file.write_text(
            f"""
connectors:
  from:
    type: {source}
    settings: {{{SETTING[source]}: "${{{VARIABLES[source]}}}"}}
  to:
    type: {destination}
    settings:
      {SETTING[destination]}: {{secret: file, path: '{(directory / "secret").as_posix()}'}}
jobs:
  changes: {{type: sync_changes, {common}, cursor_field: version, create_table: true, batch_size: 100,
    state_path: '{(directory / "state.json").as_posix()}'}}
  deletions: {{type: sync_deletions, {common}, max_share: 0.5}}
""",
            encoding="utf-8",
        )

    async def rows(self) -> list[dict[str, Any]]:
        return [row async for row in self.destination.fetch_rows(f"SELECT * FROM {self.copy} ORDER BY id")]

    async def add(self, numbers: range) -> None:
        await self.source.write_records(self.table, [{"id": i, "name": f"ü {i}", "version": i} for i in numbers])


@pytest_asyncio.fixture
async def shop(request: pytest.FixtureRequest, tmp_path: Path) -> AsyncIterator[Shop]:
    source, destination = request.param
    shop = Shop(source, destination, tmp_path)
    try:
        await shop.source.execute(f"CREATE TABLE {shop.table} (id INT PRIMARY KEY, name VARCHAR(20), version BIGINT)")
        yield shop
    finally:
        await shop.source.execute(f"DROP TABLE IF EXISTS {shop.table}")
        await shop.destination.execute(f"DROP TABLE IF EXISTS {shop.copy}")
        await shop.source.close()
        await shop.destination.close()


PAIRS = [(a, b) for a in DATABASES for b in DATABASES if a != b]


@pytest.mark.parametrize("shop", PAIRS, indirect=True, ids="-".join)
async def test_a_schedule_of_runs(shop: Shop):
    file = str(shop.file)
    await shop.add(range(1, 4))

    checked = multids("check", file)
    # Only the deletions need the table, which the first job creates.
    assert (checked.returncode, checked.stdout.splitlines()[:3]) == (
        1,
        ["connector from: ok", "connector to: ok", "job changes: ok"],
    )
    preview = multids("run", file, "changes", "--dry-run")
    assert preview.returncode == 0, preview.stderr
    assert "changes: would copy 3 records" in preview.stdout and "CREATE TABLE" in preview.stdout
    assert (await shop.destination.discover_schema(shop.copy)).fields == ()

    first = multids("run", file)
    assert first.returncode == 0, first.stderr
    assert "changes: copied 3 records" in first.stdout and "deletions: deleted 0 records of 3" in first.stdout
    assert multids("check", file).returncode == 0

    await shop.source.execute(f"DELETE FROM {shop.table} WHERE id = 1")
    await shop.source.execute(f"UPDATE {shop.table} SET name = 'new', version = 9 WHERE id = 2")
    preview = multids("run", file, "--dry-run")
    assert "changes: would copy 2 records" in preview.stdout and "would delete 1 record of 3" in preview.stdout
    assert len(await shop.rows()) == 3
    second = multids("run", file)
    assert second.returncode == 0, second.stderr
    assert await shop.rows() == [
        {"id": 2, "name": "new", "version": 9},
        {"id": 3, "name": "ü 3", "version": 3},
    ]


@pytest.mark.parametrize("database", DATABASES)
async def test_check_explains_problems(database: str, tmp_path: Path):
    address = os.environ.get(VARIABLES[database])
    if not address:
        pytest.skip(f"{VARIABLES[database]} is not set")
    addresses = {
        "postgres": "postgresql://nobody:hidden@127.0.0.1:{port}/x",
        "mysql": "mysql+asyncmy://nobody:hidden@127.0.0.1:{port}/x",
        "mssql": "DRIVER={{ODBC Driver 18 for SQL Server}};SERVER=127.0.0.1,{port};UID=nobody;PWD=hidden;"
        "TrustServerCertificate=yes;Connect Timeout=5",
    }
    file = tmp_path / "jobs.yaml"
    file.write_text(
        f"""
connectors:
  closed:
    type: {database}
    settings: {{max_retries: 0, {SETTING[database]}: "{addresses[database].format(port=1)}"}}
  good:
    type: {database}
    settings: {{{SETTING[database]}: "${{{VARIABLES[database]}}}"}}
jobs:
  copy: {{type: transfer, source: good, destination: good, source_target: not_there, destination_target: neither}}
""",
        encoding="utf-8",
    )
    result = multids("check", str(file))
    assert result.returncode == 1, result.stderr
    lines = result.stdout.splitlines()
    assert lines[0].startswith("connector closed: ") and len(lines[0]) > 40
    assert "hidden" not in result.stdout + result.stderr
    assert lines[1:] == [
        "connector good: ok",
        "job copy: the source table 'not_there' does not exist, or the user has no access to it",
        "job copy: the destination table 'neither' does not exist; create it, or set create_table: true",
    ]


@pytest.mark.skipif(sys.platform == "win32", reason="Windows has no SIGTERM")
@pytest.mark.parametrize("shop", [("mysql", "postgres")], indirect=True, ids="-".join)
async def test_a_stopped_job_continues(shop: Shop, tmp_path: Path):
    await shop.add(range(20_000))
    process = subprocess.Popen(
        [sys.executable, "-m", "multids.cli", "run", str(shop.file), "changes"], stderr=subprocess.PIPE, text=True
    )
    deadline = time.monotonic() + 60
    while not (tmp_path / "state.json").exists() and time.monotonic() < deadline:
        time.sleep(0.005)
    process.send_signal(signal.SIGTERM)
    _, errors = process.communicate(timeout=30)
    assert (process.returncode, errors) == (143, "changes: stopped\n")
    copied = len(await shop.rows())
    assert 0 < copied < 20_000

    result = multids("run", str(shop.file), "changes")
    assert result.returncode == 0, result.stderr
    assert [row["id"] for row in await shop.rows()] == list(range(20_000))

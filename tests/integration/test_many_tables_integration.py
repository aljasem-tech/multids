"""Jobs that copy many tables, for every pair of databases."""

from __future__ import annotations

import json
import subprocess
import sys
import time
import uuid
from pathlib import Path
from typing import Any, AsyncIterator

import pytest
import pytest_asyncio
from sql_backends import VARIABLES, connect
from test_jobs_integration import DATABASES, PAIRS, SETTING, multids

pytestmark = [pytest.mark.real_integration, pytest.mark.asyncio]
#: Names that must be quoted: a reserved word, capital letters, spaces and other characters.
DIFFICULT = ("order", "Größe 1")


class Shop:
    """Many tables with the same prefix in one database, and a file with jobs for all of them."""

    def __init__(self, source: str, destination: str, directory: Path):
        self.kinds = source, destination
        self.source, self.destination = connect(f"{source}-async"), connect(f"{destination}-async")
        self.prefix = f"mt{uuid.uuid4().hex[:8]}_"
        self.names: list[str] = []
        self.directory = directory
        self.file = directory / "jobs.yaml"

    def write(self, options: str = "") -> str:
        source, destination = self.kinds
        state = (self.directory / "{table}.json").as_posix()
        self.file.write_text(
            f"""
connectors:
  from: {{type: {source}, settings: {{{SETTING[source]}: "${{{VARIABLES[source]}}}"}}}}
  to: {{type: {destination}, settings: {{{SETTING[destination]}: "${{{VARIABLES[destination]}}}"}}}}
jobs:
  shop: {{type: sync_changes, source: from, destination: to, tables: ["{self.prefix}*"], exclude: ["*_secret"],
    destination_target: "copy_{{table}}", cursor_field: version, state_path: "{state}", create_table: true{options}}}
  gone: {{type: sync_deletions, source: from, destination: to, tables: ["{self.prefix}*"], exclude: ["*_secret"],
    destination_target: "copy_{{table}}", max_share: 1}}
""",
            encoding="utf-8",
        )
        return str(self.file)

    async def add(self, name: str, rows: int, key: str = "PRIMARY KEY") -> None:
        name = self.prefix + name
        quoted = self.source._quote_identifier(name)
        await self.source.execute(f"CREATE TABLE {quoted} (id INT {key}, name VARCHAR(20), version INT)")
        self.names.append(name)
        await self.source.write_records(quoted, [{"id": i, "name": f"ü {i}", "version": i} for i in range(rows)])

    async def close(self) -> None:
        for name in self.names:
            await self.source.execute(f"DROP TABLE {self.source._quote_identifier(name)}")
            for copy in {f"copy_{name}", f"copy_{name}".lower()}:
                await self.destination.execute(f"DROP TABLE IF EXISTS {self.destination._quote_identifier(copy)}")
        await self.source.close()
        await self.destination.close()


@pytest_asyncio.fixture
async def shop(request: pytest.FixtureRequest, tmp_path: Path) -> AsyncIterator[Shop]:
    source, destination = request.param
    shop = Shop(source, destination, tmp_path)
    try:
        yield shop
    finally:
        await shop.close()


def _results(process: subprocess.CompletedProcess) -> dict[str, dict[str, Any]]:
    return {result.get("table", ""): result for result in map(json.loads, process.stdout.splitlines())}


@pytest.mark.parametrize("shop", [*PAIRS, *((name, name) for name in DATABASES)], indirect=True, ids="-".join)
async def test_every_table(shop: Shop):
    for name in ("a", "b", "secret", *DIFFICULT):
        await shop.add(name, 5)
    await shop.add("keyless", 5, key="")
    file, tables = shop.write(), {shop.prefix + name for name in ("a", "b", *DIFFICULT)}

    checked = multids("check", file)
    assert checked.returncode == 1 and f"job shop/{shop.prefix}keyless: " in checked.stdout, checked.stderr
    assert "has no primary key" in checked.stdout and "secret" not in checked.stdout
    assert multids("run", file, "shop", "--dry-run").stdout.count("would copy 5 records") == len(tables)

    result = multids("run", file, "shop", "--parallel", "3", "--output", "json")
    assert result.returncode == 1, result.stderr
    results = _results(result)
    # MySQL on Windows stores the names in lower case.
    failed = results.pop(f"{shop.prefix}keyless")
    assert failed["status"] == "failed" and "has no primary key" in failed["error"]
    assert {name.lower(): (entry["job"], entry["records"]) for name, entry in results.items()} == {
        name.lower(): ("shop", 5) for name in tables
    }

    await shop.source.execute(f"DROP TABLE {shop.source._quote_identifier(shop.prefix + 'keyless')}")
    shop.names.remove(f"{shop.prefix}keyless")
    quoted = shop.source._quote_identifier(shop.prefix + "order")
    await shop.source.execute(f"DELETE FROM {quoted} WHERE id = 1")
    await shop.source.write_records(quoted, [{"id": 9, "name": "new", "version": 9}])
    assert multids("compare", file, f"shop/{shop.prefix}order").returncode == 1
    result = multids("run", file, "--parallel", "2")
    assert result.returncode == 0, result.stderr
    assert f"gone/{shop.prefix}order: deleted 1 record" in result.stdout
    compared = multids("compare", file)
    assert compared.returncode == 0 and compared.stdout.count(": equal, ") == len(tables), compared.stdout

    one = multids("run", file, f"shop/{shop.prefix}a")
    assert one.returncode == 0 and len(one.stdout.splitlines()) == 1


@pytest.mark.parametrize("shop", [("mysql", "postgres"), ("postgres", "mssql")], indirect=True, ids="-".join)
async def test_thirty_tables_that_are_killed(shop: Shop, tmp_path: Path):
    for number in range(30):
        await shop.add(f"t{number:02}", 400)
    file = shop.write(", batch_size: 20")
    command = [sys.executable, "-m", "multids.cli", "run", file, "shop", "--parallel", "4"]
    first = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    deadline = time.monotonic() + 60
    while len(list(tmp_path.glob("*.json"))) < 8 and time.monotonic() < deadline and first.poll() is None:
        time.sleep(0.005)
    first.kill()
    first.communicate()
    copied = len(list(tmp_path.glob("*.json")))
    assert 0 < copied < 30, "the first run was too fast or too slow for this test"

    result = multids("run", file, "shop", "--parallel", "4")
    assert result.returncode == 0 and len(result.stdout.splitlines()) == 30, result.stderr
    compared = multids("compare", file)
    assert compared.returncode == 0 and compared.stdout.count("equal, compared 400 records") == 30, compared.stdout

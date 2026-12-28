"""Jobs that are started twice, killed or stopped, comparisons, and files, against real services."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
import uuid
from pathlib import Path
from typing import Any

import pytest
from sql_backends import VARIABLES, resolve
from test_create_table_integration import COMMON, SOURCES, Tables, tables  # noqa: F401
from test_jobs_integration import DATABASES, PAIRS, SETTING, Shop, multids, shop  # noqa: F401

from multids import compare, create_table

pytestmark = [pytest.mark.real_integration, pytest.mark.asyncio]
ROWS = 20_000


def _results(process: subprocess.CompletedProcess) -> dict[str, dict[str, Any]]:
    return {result["job"]: result for result in map(json.loads, process.stdout.splitlines())}


@pytest.mark.parametrize("shop", PAIRS, indirect=True, ids="-".join)
async def test_compare_a_job(shop: Shop):  # noqa: F811
    file = str(shop.file)
    await shop.add(range(1, 200))
    assert multids("run", file, "changes").returncode == 0
    equal = multids("compare", file)
    assert equal.returncode == 0, equal.stdout + equal.stderr
    assert equal.stdout.startswith("changes: equal, compared 199 records in ")

    await shop.destination.execute(f"DELETE FROM {shop.copy} WHERE id = 5")
    await shop.destination.execute(f"UPDATE {shop.copy} SET name = 'hidden' WHERE id = 7")
    await shop.source.execute(f"DELETE FROM {shop.table} WHERE id = 9")
    different = multids("compare", file, "changes", "--output", "json")
    assert different.returncode == 1 and "hidden" not in different.stdout
    result = _results(different)["changes"]
    assert (result["missing_keys"], result["extra_keys"]) == ([{"id": 5}], [{"id": 9}])
    assert result["differences"] == [{"key": {"id": 7}, "fields": ["name"]}]
    assert "stored 'hidden'" in multids("compare", file, "--show-values").stdout


@pytest.mark.parametrize("shop", [("mysql", "postgres"), ("postgres", "mssql")], indirect=True, ids="-".join)
async def test_a_job_that_is_started_twice_and_killed(shop: Shop, tmp_path: Path):  # noqa: F811
    text = shop.file.read_text(encoding="utf-8").replace("batch_size: 100", "batch_size: 5")
    shop.file.write_text(text, encoding="utf-8")
    await shop.add(range(ROWS))
    command = [sys.executable, "-m", "multids.cli", "run", str(shop.file), "changes"]
    first = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    try:
        deadline = time.monotonic() + 60
        while not (tmp_path / "state.json").exists() and time.monotonic() < deadline:
            time.sleep(0.005)
        assert first.poll() is None
        if sys.platform != "win32":
            first.send_signal(19)  # SIGSTOP: it holds the lock for as long as the second run needs.
        second = multids("run", str(shop.file), "changes")
        assert second.returncode == 1, second.stdout
        assert "another run of this job is still active (process " in second.stderr
        assert first.poll() is None, "the first run was too fast for this test"
    finally:
        first.kill()
        first.communicate()
    assert len(await shop.rows()) < ROWS

    third = multids("run", str(shop.file), "changes")
    assert third.returncode == 0, third.stderr
    assert multids("compare", str(shop.file)).stdout.startswith(f"changes: equal, compared {ROWS:,} records")


@pytest.mark.parametrize("shop", [("mysql", "postgres"), ("postgres", "mssql")], indirect=True, ids="-".join)
async def test_a_job_that_times_out(shop: Shop, tmp_path: Path):  # noqa: F811
    text = shop.file.read_text(encoding="utf-8").replace("batch_size: 100", "batch_size: 5, timeout: 1s")
    shop.file.write_text(text, encoding="utf-8")
    await shop.add(range(6_000))
    timeouts = 0
    for _ in range(60):
        result = multids("run", str(shop.file), "changes", "--output", "json")
        if result.returncode == 0:
            break
        assert _results(result)["changes"]["error"] == "stopped after the timeout of 1 s"
        timeouts += 1
    assert result.returncode == 0 and timeouts > 0
    assert multids("compare", str(shop.file)).stdout.startswith("changes: equal, compared 6,000 records")


@pytest.mark.parametrize("destination", DATABASES)
@pytest.mark.parametrize("source", DATABASES)
async def test_a_file_between_two_databases(
    tables: Tables, source: str, destination: str, tmp_path: Path  # noqa: F811
):
    bucket = os.environ.get("MULTIDS_S3_TEST_BUCKET")
    if not bucket:
        pytest.skip("MULTIDS_S3_TEST_BUCKET is not set")
    connectors = tables.connect(f"{source}-async"), tables.connect(f"{destination}-async")
    columns, special = SOURCES[source]
    table, copy = await tables.make(f"{source}-async", columns), tables.name(f"{destination}-async")
    full = {**COMMON, **special}
    empty = {name: None for name in full} | {"flag": False}
    await resolve(connectors[0].write_records(table, [{"code": "a", **full}, {"code": "A", **empty}]))
    key = f"multids-jobs/{uuid.uuid4().hex}.parquet"
    file = tmp_path / "jobs.yaml"
    file.write_text(
        f"""
connectors:
  from: {{type: {source}, settings: {{{SETTING[source]}: "${{{VARIABLES[source]}}}"}}}}
  to: {{type: {destination}, settings: {{{SETTING[destination]}: "${{{VARIABLES[destination]}}}"}}}}
  storage: {{type: s3}}
jobs:
  export: {{type: transfer, source: from, destination: storage, source_target: {table},
    destination_target: {bucket}/{key}}}
  import: {{type: transfer, source: storage, destination: to, source_target: {bucket}/{key},
    destination_target: {copy}, create_table: {{primary_key: [code]}}}}
""",
        encoding="utf-8",
    )
    from multids.connectors.s3 import S3Connector

    storage = S3Connector()
    try:
        missing = multids("check", str(file))
        assert f"job import: the source file '{bucket}/{key}' does not exist" in missing.stdout, missing.stdout
        preview = multids("run", str(file), "export", "--dry-run")
        assert preview.stdout.startswith("export: would copy 2 records"), preview.stderr
        assert [name async for name in storage.list_keys(bucket, prefix=key)] == []

        result = multids("run", str(file))
        assert result.returncode == 0, result.stderr
        assert multids("check", str(file)).returncode == 0
        checked = multids("compare", str(file))
        assert checked.returncode == 0, checked.stdout
        whole = await compare(*connectors, source_target=table, destination_target=copy)
        assert whole.equal, [difference.values for difference in whole.differences]
        assert set(whole.compared) == {"code", *full}
    finally:
        await storage.delete_object(bucket, key)
        await storage.close()


@pytest.mark.parametrize("destination", DATABASES)
@pytest.mark.parametrize("source", DATABASES)
async def test_json_lines_between_two_databases(
    tables: Tables, source: str, destination: str, tmp_path: Path  # noqa: F811
):
    bucket = os.environ.get("MULTIDS_S3_TEST_BUCKET")
    if not bucket:
        pytest.skip("MULTIDS_S3_TEST_BUCKET is not set")
    connectors = tables.connect(f"{source}-async"), tables.connect(f"{destination}-async")
    columns, special = SOURCES[source]
    table, copy = await tables.make(f"{source}-async", columns), tables.name(f"{destination}-async")
    full = {name: value for name, value in {**COMMON, **special}.items() if name not in ("raw", "bin")}
    empty = {name: None for name in full} | {"flag": False}
    await resolve(connectors[0].write_records(table, [{"code": "a", "raw": b"\x00", **full}, {"code": "A", **empty}]))
    await create_table(*connectors, source_target=table, destination_target=copy)
    key = f"multids-jobs/{uuid.uuid4().hex}.jsonl"
    quoted = ", ".join(connectors[0]._quote_identifier(name) for name in ("code", *full))
    # The driver returns BIT as bytes, and a query does not tell the type.
    types = "{bit1: boolean}" if source == "mysql" else "{}"
    file = tmp_path / "jobs.yaml"
    file.write_text(
        f"""
connectors:
  from: {{type: {source}, settings: {{{SETTING[source]}: "${{{VARIABLES[source]}}}"}}}}
  to: {{type: {destination}, settings: {{{SETTING[destination]}: "${{{VARIABLES[destination]}}}"}}}}
  storage: {{type: s3}}
jobs:
  binary: {{type: transfer, source: from, destination: storage, source_target: {table},
    destination_target: {bucket}/{key}}}
  export:
    type: transfer
    source: from
    destination: storage
    source_target: >-
      SELECT {quoted} FROM {table}
    field_types: {types}
    destination_target: {bucket}/{key}
  import: {{type: transfer, source: storage, destination: to, source_target: {bucket}/{key},
    destination_target: {copy}}}
""",
        encoding="utf-8",
    )
    from multids.connectors.s3 import S3Connector

    storage = S3Connector()
    try:
        failed = multids("run", str(file), "binary")
        assert failed.returncode == 1 and "holds binary data" in failed.stderr, failed.stderr
        assert [name async for name in storage.list_keys(bucket, prefix=key)] == []

        for job in ("export", "import"):
            result = multids("run", str(file), job)
            assert result.returncode == 0 and "copied 2 records" in result.stdout, result.stderr
        assert multids("compare", str(file), "import").returncode == 0
        whole = await compare(*connectors, source_target=table, destination_target=copy, fields=list(full))
        assert whole.equal, [difference.values for difference in whole.differences]
    finally:
        await storage.delete_object(bucket, key)
        await storage.close()

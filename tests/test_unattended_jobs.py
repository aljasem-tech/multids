"""Locks, timeouts, retries, JSON output, comparisons and files in jobs, without a database."""

from __future__ import annotations

import asyncio
import json
import os
import re
import subprocess
import sys
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from test_jobs import CONNECTORS, TRANSFER, Table, tables, write  # noqa: F401

from multids import _locks, jobs
from multids._locks import JobIsRunningError, job_lock, lock_path
from multids.cli import main
from multids.connectors.local import LocalConnector
from multids.errors import ConnectorConnectionError, ConnectorDependencyError
from multids.parquet import read_parquet

SYNC = (
    "  copy: {{type: sync_changes, source: shop, destination: warehouse, source_target: t, destination_target: n,"
    " cursor_field: id, state_path: '{state}'"
)


@pytest.fixture(autouse=True)
def fast(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(jobs, "_FIRST_PAUSE", 0.01)


def _lines(capsys: Any) -> list[dict[str, Any]]:
    return [json.loads(line) for line in capsys.readouterr().out.splitlines()]


class Failing(Table):
    """A table whose first reads fail, or never end."""

    def __init__(self, *failures: Any):
        super().__init__([{"id": 1, "name": "a"}, {"id": 2, "name": "b"}])
        self.failures = list(failures)

    async def read(self, query: str, /, **params: Any) -> Any:
        yield self.rows[0]
        if self.failures:
            failure = self.failures.pop(0)
            if failure is None:
                await asyncio.sleep(60)
            raise failure
        yield self.rows[1]


# ---------------------------------------------------------------------------
# Retries and timeouts
# ---------------------------------------------------------------------------


def test_a_job_is_tried_again(tables: Any, write: Any, capsys: Any, tmp_path: Path):  # noqa: F811
    tables["shop"] = Failing(ConnectorConnectionError("password s3cret, lost"), None)
    file = write(TRANSFER + ", write_mode: upsert, retries: 2, timeout: 1}")
    assert main(["run", file, "--output", "json"]) == 0
    out, err = capsys.readouterr()
    result = json.loads(out)
    assert (result["status"], result["attempts"], result["records"]) == ("ok", 3, 2)
    first, second = err.splitlines()
    assert first.startswith("copy: attempt 1 failed: ") and "trying again in 0.01 s" in first
    assert "stopped after the timeout of 1 s" in second and "trying again in 0.02 s" in second


def test_the_last_attempt_fails(tables: Any, write: Any, capsys: Any):  # noqa: F811
    tables["shop"] = Failing(*[ConnectorConnectionError("lost")] * 3)
    assert main(["run", write(TRANSFER + ", write_mode: upsert, retries: 1}"), "--output", "json"]) == 1
    result = _lines(capsys)[0]
    assert (result["status"], result["attempts"], result["error"]) == ("failed", 2, "lost")


@pytest.mark.parametrize("error", [ValueError("wrong"), ConnectorDependencyError("no driver")])
def test_lasting_errors_are_not_tried_again(tables: Any, write: Any, capsys: Any, error: Exception):  # noqa: F811
    tables["shop"] = Failing(error)
    assert main(["run", write(TRANSFER + ", write_mode: upsert, retries: 5}")]) == 1
    assert capsys.readouterr().err == f"copy: failed: {error}\n"


def test_a_timeout_stops_a_job_and_not_the_others(tables: Any, write: Any, capsys: Any):  # noqa: F811
    tables["shop"] = Failing(None)
    second = TRANSFER.replace("copy", "second")
    assert main(["run", write(TRANSFER + ", timeout: 1s}\n" + second + "}")]) == 1
    out, err = capsys.readouterr()
    assert err == "copy: failed: stopped after the timeout of 1 s\n"
    assert out.startswith("second: copied 2 records")


@pytest.mark.parametrize(
    "options,message",
    [
        ("retries: 1", "retries need write_mode: upsert"),
        ("retries: 1, checkpoint_path: x", "retries need write_mode: upsert"),
        ("retries: -1", "retries: Input should be greater than or equal to 0"),
        ("timeout: 0", "timeout: "),
        ("timeout: soon", "timeout: use a number, or a time such as 30s"),
        ("compare: {field: [a]}", "compare.field: Extra inputs"),
    ],
)
def test_wrong_options(write: Any, capsys: Any, options: str, message: str):  # noqa: F811
    assert main(["run", write(f"{TRANSFER}, {options}}}")]) == 2
    assert message in capsys.readouterr().err


# ---------------------------------------------------------------------------
# Locks
# ---------------------------------------------------------------------------


def test_a_second_run_does_nothing(tables: Any, write: Any, capsys: Any, tmp_path: Path):  # noqa: F811
    state = tmp_path / "state.json"
    file = write(SYNC.format(state=state.as_posix()) + "}\n" + TRANSFER.replace("copy", "other") + "}")
    program = f"""
import os, pathlib, time
from multids._locks import job_lock
with job_lock(pathlib.Path({str(state) + '.lock'!r})):
    print(os.getpid(), flush=True)
    time.sleep(60)
"""
    holder = subprocess.Popen([sys.executable, "-c", program], stdout=subprocess.PIPE, text=True)
    try:
        assert holder.stdout is not None
        process = holder.stdout.readline().strip()  # The Python of a virtual environment starts another one.
        assert process.isdigit()
        assert main(["run", file, "copy", "--dry-run"]) == 0  # It changes nothing, so it may run.
        capsys.readouterr()
        assert main(["run", file, "--output", "json"]) == 1
        first, other = _lines(capsys)
        assert (first["status"], first["attempts"], other["status"]) == ("failed", 0, "ok")
        assert first["error"].startswith(f"another run of this job is still active (process {process}, since 20")
        assert not state.exists()
    finally:
        holder.kill()
        holder.communicate()
    # The system released the lock of the killed process.
    assert main(["run", file]) == 0
    assert state.exists()


def test_locks_of_different_jobs(tmp_path: Path):
    paths = {lock_path(None, "/a.yaml\none"), lock_path(None, "/a.yaml\ntwo"), lock_path(None, "/b.yaml\none")}
    assert len(paths) == 3
    assert lock_path(str(tmp_path / "s.json"), "x") == tmp_path / "s.json.lock"
    with job_lock(tmp_path / "deep" / "a.lock"), job_lock(tmp_path / "b.lock"):
        with pytest.raises(JobIsRunningError, match="still active .process"):
            with job_lock(tmp_path / "b.lock"):
                pass
    with job_lock(tmp_path / "b.lock"):
        pass


def test_a_system_without_locks(tables: Any, write: Any, capsys: Any, monkeypatch: Any):  # noqa: F811
    def unsupported(file: int) -> None:
        raise OSError(95, "not supported")

    monkeypatch.setattr(_locks, "_acquire", unsupported)
    assert main(["run", write(TRANSFER + "}")]) == 0
    out, err = capsys.readouterr()
    assert out.startswith("copy: copied 2 records")
    assert err.startswith("copy: no protection against a second run at the same time: ")


# ---------------------------------------------------------------------------
# JSON
# ---------------------------------------------------------------------------


def test_json_output(tables: Any, write: Any, capsys: Any):  # noqa: F811
    tables["warehouse"].columns = {}
    file = write(TRANSFER + ", create_table: true}")
    assert main(["run", file, "--dry-run", "--output", "json"]) == 0
    result = _lines(capsys)[0]
    assert result.pop("duration_seconds") >= 0
    assert datetime.fromisoformat(result.pop("finished_at")).tzinfo == timezone.utc
    assert result.pop("statements")[0].startswith("CREATE TABLE")
    assert result == {
        "job": "copy",
        "type": "transfer",
        "status": "ok",
        "dry_run": True,
        "attempts": 1,
        "records": 2,
    }


def test_json_output_of_deletions(tables: Any, write: Any, capsys: Any):  # noqa: F811
    tables["warehouse"].rows = [{"id": 1}, {"id": 2}, {"id": 3}]
    job = TRANSFER.replace("transfer", "sync_deletions") + ", max_share: 0.5}"
    assert main(["run", write(job), "--dry-run", "--output", "json"]) == 0
    result = _lines(capsys)[0]
    assert (result["records"], result["checked"], result["examples"]) == (1, 3, [{"id": 3}])


# ---------------------------------------------------------------------------
# Comparisons
# ---------------------------------------------------------------------------


def test_compare(tables: Any, write: Any, capsys: Any):  # noqa: F811
    file = write(TRANSFER + "}\n" + TRANSFER.replace("copy", "gone").replace("transfer", "sync_deletions") + "}")
    tables["warehouse"].rows = list(tables["shop"].rows)
    assert main(["compare", file]) == 0
    out, err = capsys.readouterr()
    assert out.startswith("copy: equal, compared 2 records in ") and err == ""

    tables["warehouse"].rows = [{"id": 2, "name": "secret"}, {"id": 3, "name": "c"}, {"id": 3, "name": "c"}]
    assert main(["compare", file, "copy"]) == 1
    out = capsys.readouterr().out
    assert out.splitlines()[0].startswith(
        "copy: 1 missing, 1 extra, 1 different, 1 stored more than once; "
        "the source has 2 records and the destination 3, compared in "
    )
    assert out.splitlines()[1:] == [
        "  different fields: name (1)",
        "  missing: {'id': 1}",
        "  extra: {'id': 3}",
        "  duplicate: {'id': 3}",
        "  different: {'id': 2}: name",
    ]
    assert main(["compare", file, "--show-values"]) == 1
    assert "    name: expected 'b', stored 'secret'" in capsys.readouterr().out.splitlines()

    assert main(["compare", file, "--output", "json"]) == 1
    result = _lines(capsys)[0]
    assert (result["status"], result["missing"], result["missing_keys"]) == ("different", 1, [{"id": 1}])
    assert result["differences"] == [{"key": {"id": 2}, "fields": ["name"]}]
    assert "dry_run" not in result and "attempts" not in result
    assert main(["compare", file, "--output", "json", "--show-values"]) == 1
    values = _lines(capsys)[0]["differences"][0]["values"]
    assert values == {"name": {"expected": "b", "stored": "secret"}}
    assert tables["warehouse"].written == tables["warehouse"].statements == []

    assert main(["compare", file, "gone"]) == 2
    assert "only jobs of the type transfer and sync_changes" in capsys.readouterr().err


def test_output_with_characters_that_the_console_does_not_know(tmp_path: Path):
    file = tmp_path / "jobs.yaml"
    file.write_text("connectors: {🎉: {type: nope}}\njobs: {}\n", encoding="utf-8")
    command = [sys.executable, "-m", "multids.cli", "check", str(file)]
    environment = {**os.environ, "PYTHONIOENCODING": "cp1252"}
    result = subprocess.run(command, capture_output=True, text=True, env=environment)
    assert result.returncode == 2
    assert result.stderr.startswith("multids check: connector '\\U0001f389' has the unknown type 'nope'")


def test_compare_uses_the_options_of_the_job(tables: Any, write: Any, capsys: Any):  # noqa: F811
    tables["warehouse"].rows = [{"no": 1, "name": "a", "more": 1}, {"no": 2, "name": "x", "more": 1}]
    tables["warehouse"].columns = {"no": "int", "name": "text", "more": "int"}
    options = ", schema_mapping: {id: 'no'}, destination_kwargs: {conflict_columns: ['no']}, write_mode: upsert"
    assert main(["compare", write(f"{TRANSFER}{options}}}")]) == 1
    assert "  not compared: more" in capsys.readouterr().out
    assert main(["compare", write(f"{TRANSFER}{options}, compare: {{fields: ['no'], key_fields: ['no']}}}}")]) == 0

    # The query of an incremental sync is compared from its first value on.
    query = SYNC.format(state="s").replace("source_target: t", "source_target: 'SELECT * FROM t WHERE id > :since'")
    assert main(
        ["compare", write(f"{query}, initial: 0, schema_mapping: {{id: 'no'}}, compare: {{key_fields: ['no']}}}}")]
    )
    assert "id > :since" in tables["shop"].queries[-1]


def test_a_failed_comparison(tables: Any, write: Any, capsys: Any):  # noqa: F811
    tables["warehouse"].columns = {}
    assert main(["compare", write(TRANSFER + "}"), "--output", "json"]) == 1
    result = _lines(capsys)[0]
    assert (result["status"], "'n' does not exist in the destination" in result["error"]) == ("failed", True)


# ---------------------------------------------------------------------------
# Files
# ---------------------------------------------------------------------------

pyarrow = pytest.importorskip("pyarrow")
EXPORT = "  out: {type: transfer, source: shop, destination: disk, source_target: t, destination_target: a/t.parquet"
IMPORT = (
    "  back: {type: transfer, source: disk, destination: warehouse, source_target: a/t.parquet, destination_target: n"
)


@pytest.fixture
def disk(tables: Any, tmp_path: Path) -> LocalConnector:  # noqa: F811
    tables["disk"] = LocalConnector(str(tmp_path))
    return tables["disk"]


@pytest.fixture
def jobfile(write: Any, tmp_path: Path) -> Any:  # noqa: F811
    connectors = CONNECTORS.replace(
        "jobs:", f"  disk: {{type: local, settings: {{base_path: '{tmp_path.as_posix()}'}}}}\njobs:"
    )
    return lambda content: write(content, connectors)


def _file(disk: LocalConnector, name: str = "a/t.parquet") -> list[dict[str, Any]]:
    async def read() -> list[dict[str, Any]]:
        return [row async for row in read_parquet(disk, name)]

    return asyncio.run(read())


def test_export_and_import(tables: Any, disk: Any, jobfile: Any, capsys: Any, tmp_path: Path):  # noqa: F811
    shop = tables["shop"]
    shop.columns = {
        "id": "bigint",
        "name": "varchar",
        "price": "decimal",
        "flag": "tinyint(1)",
        "day": "date",
        "at": "datetime",
        "doc": "json",
        "empty": "datetime",
    }
    row = {
        "id": 1,
        "name": "ü",
        "price": Decimal("1.50"),
        "flag": 1,
        "day": date(2024, 2, 29),
        "at": datetime(2024, 2, 29, 1, 2, 3, 4),
        "doc": '{"a": 1}',
        "empty": None,
    }
    shop.rows = [row, {**row, "id": 2, "flag": 0}]
    tables["warehouse"].columns = {}
    file = jobfile(f"{EXPORT}}}\n{IMPORT}, create_table: {{primary_key: [id]}}}}")

    assert main(["run", file, "out", "--dry-run"]) == 0
    assert capsys.readouterr().out.startswith("out: would copy 2 records in ")
    assert not (tmp_path / "a").exists()
    assert main(["check", file]) == 1
    assert "job back: the source file 'a/t.parquet' does not exist" in capsys.readouterr().out

    assert main(["run", file]) == 0, capsys.readouterr().err
    assert [path.name for path in (tmp_path / "a").iterdir()] == ["t.parquet"]
    expected = [{**row, "flag": True}, {**row, "id": 2, "flag": False}]
    assert _file(disk) == tables["warehouse"].written == expected
    statement = tables["warehouse"].statements[0]
    assert '"' not in statement and "id BIGINT NOT NULL" in statement and "PRIMARY KEY (id)" in statement
    assert "empty TIMESTAMP NULL" in statement
    assert main(["check", file]) in (0, 1)
    assert "job out: ok" in capsys.readouterr().out


def test_an_interrupted_export_keeps_the_old_file(tables: Any, disk: Any, jobfile: Any, tmp_path: Path):  # noqa: F811
    file = jobfile(EXPORT + ", retries: 1}")
    assert main(["run", file]) == 0
    before = (tmp_path / "a/t.parquet").read_bytes()
    tables["shop"] = Failing(*[ConnectorConnectionError("lost")] * 2)
    assert main(["run", file]) == 1
    assert (tmp_path / "a/t.parquet").read_bytes() == before
    tables["shop"] = Failing(ConnectorConnectionError("lost"))
    assert main(["run", file]) == 0

    async def broken(stream: Any, path: str) -> None:
        (tmp_path / path).write_bytes(b"half")
        raise OSError("disk full")

    disk.write_stream = broken
    assert main(["run", file]) == 1
    assert (tmp_path / "a/t.parquet").read_bytes() == before
    assert len(list((tmp_path / "a").iterdir())) == 1


def test_empty_tables_and_columns(tables: Any, disk: Any, jobfile: Any, capsys: Any):  # noqa: F811
    tables["shop"].rows = []
    tables["warehouse"].columns = {}
    assert main(["run", jobfile(f"{EXPORT}}}\n{IMPORT}, create_table: true}}")]) == 0
    assert "id BIGINT" in tables["warehouse"].statements[0]

    # The columns of a query are only known from its first records.
    query = EXPORT.replace("source_target: t", "source_target: 'SELECT 1'") + ", batch_size: 1"
    tables["shop"].rows = [{"id": 1, "at": None}, {"id": 2, "at": datetime(2024, 1, 1)}]
    assert main(["run", jobfile(query + "}")]) == 1
    assert "set its type with field_types" in capsys.readouterr().err
    assert main(["run", jobfile(query + ", field_types: {at: datetime}}")]) == 0
    assert _file(disk) == tables["shop"].rows


@pytest.mark.parametrize(
    "job,message",
    [
        (EXPORT + ", write_mode: upsert}", "write_mode is not for a file as destination"),
        (EXPORT + ", create_table: true}", "create_table is not for a file"),
        (EXPORT.replace(".parquet", ".csv") + "}", "'a/t.csv' must be the name of a file that ends with .parquet"),
        (EXPORT.replace("disk", "files").replace("a/t", "t") + "}", "must begin with the name of the bucket"),
        (IMPORT.replace("transfer", "sync_deletions") + "}", "files are only for jobs of the type transfer"),
        (
            IMPORT.replace("disk", "search").replace("a/t.parquet", "t") + ", create_table: true}",
            "create_table needs a",
        ),
    ],
)
def test_wrong_file_jobs(jobfile: Any, capsys: Any, job: str, message: str):
    assert main(["run", jobfile(job)]) == 2
    assert message in capsys.readouterr().err


def test_the_examples_of_the_documentation(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    for name in ("SHOP_PASSWORD", "WAREHOUSE_PASSWORD", "WAREHOUSE"):
        monkeypatch.setenv(name, "x")
    text = (Path(__file__).parent.parent / "docs" / "jobs.md").read_text(encoding="utf-8")
    examples = re.findall(r"```yaml\n(.*?)```", text, re.DOTALL)
    complete = [example for example in examples if example.startswith("connectors:")]
    assert len(complete) == 2
    path = tmp_path / "jobs.yaml"
    for example in complete:
        path.write_text(example, encoding="utf-8")
        assert jobs.load_jobs(path).jobs
    # The others are options of the first job.
    options = [example for example in examples if example.startswith("    ")]
    assert len(options) == 2
    for option in options:
        path.write_text(complete[0].replace("    create_table: true\n", option), encoding="utf-8")
        jobs.load_jobs(path)

"""Files with jobs, without a database."""

from __future__ import annotations

import json
from datetime import datetime, timedelta
from typing import Any

import pytest

from multids import jobs
from multids.cli import main
from multids.config import connector_from_config_section
from multids.contracts import BulkWriteResult, SchemaDescription, SchemaField, WriteResult
from multids.errors import ConnectorConnectionError
from multids.schema import map_sql_type
from multids.secret_providers import FileSecret

CONNECTORS = """
connectors:
  shop:
    type: mysql
    settings: {url: "mysql+asyncmy://sync:s3cret@db/shop"}
  warehouse:
    type: postgres
    settings: {dsn: "postgresql://sync:s3cret@db/shop"}
  search:
    type: opensearch
    settings: {base_url: "http://search:9200"}
  files:
    type: s3
jobs:
"""
TRANSFER = "  copy: {type: transfer, source: shop, destination: warehouse, source_target: t, destination_target: n"


class Table:
    """A connector with one table, whose rows and failures the test sets."""

    _quote_char = "`"

    def __init__(self, rows: list[dict[str, Any]], columns: dict[str, str] | None = None, backend: str = "sql"):
        self.rows = rows
        self.columns = columns if columns is not None else {"id": "int", "name": "text"}
        self.backend = backend
        self.written: list[dict[str, Any]] = []
        self.statements: list[str] = []
        self.queries: list[str] = []
        self.error: Exception | None = None
        self.closed = False

    def _quote_identifier(self, name: str) -> str:
        return name

    async def discover_schema(self, target: str, /) -> SchemaDescription:
        fields = tuple(SchemaField(n, t, map_sql_type(t), primary_key=n == "id") for n, t in self.columns.items())
        return SchemaDescription(target, self.backend, fields, ("id",) if fields else ())

    async def read(self, query: str, /, **params: Any) -> Any:
        self.queries.append(query)
        if self.error is not None:
            raise self.error
        for row in self.rows:
            yield row

    async def bulk_write(self, target: str, records: Any, /, **options: Any) -> BulkWriteResult:
        self.written += records
        return BulkWriteResult(items_written=len(records))

    upsert = bulk_write

    async def execute(self, statement: str, /, **params: Any) -> WriteResult:
        self.statements.append(statement)
        return WriteResult(items_written=1)

    async def close(self) -> None:
        self.closed = True


@pytest.fixture
def tables(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    connectors: dict[str, Any] = {
        "shop": Table([{"id": 1, "name": "a"}, {"id": 2, "name": "b"}]),
        "warehouse": Table([], backend="postgres"),
    }
    monkeypatch.setattr(jobs.JobFile, "connect", lambda self, name: connectors[name])
    return connectors


@pytest.fixture
def write(tmp_path: Any) -> Any:
    def write_file(content: str, connectors: str = CONNECTORS) -> str:
        path = tmp_path / "jobs.yaml"
        path.write_text(connectors + content, encoding="utf-8")
        return str(path)

    return write_file


def test_transfer(tables: Any, write: Any, capsys: Any):
    assert main(["run", write(TRANSFER + "}")]) == 0
    assert tables["warehouse"].written == tables["shop"].rows
    assert tables["shop"].closed and tables["warehouse"].closed
    out, err = capsys.readouterr()
    assert out.startswith("copy: copied 2 records in ") and err == ""


def test_dry_run_changes_nothing(tables: Any, write: Any, tmp_path: Any, capsys: Any):
    tables["warehouse"].columns = {}
    state, checkpoint = tmp_path / "state.json", tmp_path / "checkpoint.json"
    file = write(
        TRANSFER + f", create_table: true, checkpoint_path: '{checkpoint.as_posix()}'}}\n"
        "  changes: {type: sync_changes, source: shop, destination: warehouse, source_target: t, create_table: true,"
        f" destination_target: n, cursor_field: id, state_path: '{state.as_posix()}'}}\n"
    )
    assert main(["run", file, "--dry-run"]) == 0
    assert tables["warehouse"].written == tables["warehouse"].statements == []
    assert not state.exists() and not checkpoint.exists()
    out = capsys.readouterr().out
    assert "copy: would copy 2 records" in out and "changes: would copy 2 records" in out
    assert out.count("CREATE TABLE IF NOT EXISTS n (") == 2

    assert main(["run", file, "changes"]) == 0
    saved = state.read_text()
    tables["shop"].rows.append({"id": 3, "name": "c"})
    assert main(["run", file, "changes", "--dry-run"]) == 0
    assert "WHERE id >= :since" in tables["shop"].queries[-1]
    assert state.read_text() == saved


def test_dry_run_finds_missing_columns(tables: Any, write: Any, capsys: Any):
    tables["warehouse"].columns = {"id": "int"}
    assert main(["run", write(TRANSFER + "}"), "--dry-run"]) == 1
    assert "copy: failed: the destination table 'n' has no column 'name'" in capsys.readouterr().err


def test_an_interrupted_transfer_continues_and_a_complete_one_starts_again(tables: Any, write: Any, tmp_path: Any):
    checkpoint = tmp_path / "checkpoint.json"
    file = write(TRANSFER + f", batch_size: 1, checkpoint_path: '{checkpoint.as_posix()}'}}")
    warehouse, original = tables["warehouse"], tables["warehouse"].bulk_write

    async def fail_on_second(target: str, records: Any, /, **options: Any) -> BulkWriteResult:
        if records[0]["id"] == 2:
            raise ConnectorConnectionError("lost")
        return await original(target, records)

    warehouse.bulk_write = fail_on_second
    assert main(["run", file]) == 1
    assert checkpoint.exists()
    warehouse.bulk_write = original
    assert main(["run", file]) == 0
    assert [row["id"] for row in warehouse.written] == [1, 2]
    assert not checkpoint.exists()
    assert main(["run", file]) == 0
    assert [row["id"] for row in warehouse.written] == [1, 2, 1, 2]


def test_a_failed_job_does_not_stop_the_others(tables: Any, write: Any, capsys: Any):
    broken = Table([])
    broken.error = ConnectorConnectionError("cannot connect")
    broken.error.__cause__ = OSError("refused by postgresql://sync:p@ss@db/shop\nmore")
    tables["search"] = broken
    file = write(TRANSFER.replace("copy", "first").replace("shop", "search") + "}\n" + TRANSFER + "}")
    assert main(["run", file]) == 1
    out, err = capsys.readouterr()
    assert "copy: copied 2 records" in out
    assert err.startswith("first: failed: cannot connect: refused by postgresql://sync:***@db/shop (nothing listens")


def test_errors_are_explained():
    error = ConnectorConnectionError("cannot connect")
    error.__cause__ = error  # Must not loop.
    assert jobs._explain(error, []) == "cannot connect"
    error.__cause__ = OSError("Access denied for DRIVER=x;PWD=hidden;UID=u, key abc")
    text = jobs._explain(error, ["abc", ""])
    assert (
        text == "cannot connect: Access denied for DRIVER=x;PWD=***;UID=u, key *** (check the user and the password)"
    )


def test_deletions(tables: Any, write: Any, capsys: Any):
    tables["warehouse"].rows = [{"id": 1}, {"id": 2}, {"id": 9}]
    job = (
        "  clean: {type: sync_deletions, source: shop, destination: warehouse, source_target: t, destination_target: n"
    )
    assert main(["run", write(job + ", max_share: 0.5}"), "--dry-run"]) == 0
    assert "would delete 1 record of 3" in (out := capsys.readouterr().out) and "{'id': 9}" in out
    assert tables["warehouse"].statements == []
    assert main(["run", write(job + "}")]) == 1  # More than 10%.
    assert "max_share" in capsys.readouterr().err
    assert main(["run", write(job + ", max_share: 0.5}")]) == 0
    assert "clean: deleted 1 record of 3" in capsys.readouterr().out


def test_opensearch_documents_are_records(tables: Any, write: Any):
    search = Table([{"_id": "7", "_index": "i", "_source": {"name": "x"}}])
    search.search_after = None  # type: ignore[attr-defined]
    tables["search"] = search
    assert main(["run", write(TRANSFER.replace("shop", "search") + ", schema_mapping: {_id: id}}")]) == 0
    assert tables["warehouse"].written == [{"id": 7, "name": "x"}]


JOB = TRANSFER + "}\n"


@pytest.mark.parametrize(
    "content, message",
    [
        ("", "section 'jobs'"),
        ("  copy: {type: move}", "job 'copy' needs a type: transfer, sync_changes, sync_deletions"),
        (JOB.replace("source: shop", "source: shpo"), "there is no connector 'shpo'; use one of shop, warehouse"),
        (JOB.replace("source: shop", "source: files"), "must be the name of a file that ends with .parquet"),
        (JOB.replace("}", ", batchsize: 5}"), "batchsize: Extra inputs are not permitted"),
        (JOB.replace("}", ", batch_size: 0}"), "batch_size: Input should be greater than 0"),
        (JOB.replace(", source_target: t", ""), "source_target: Field required"),
        (JOB.replace("}", ", create_table: {key: [id]}}"), "create_table"),
        (JOB.replace("source_target: t", "source_target: SELECT 1").replace("}", ", create_table: true}"), "a query"),
        (JOB.replace("shop", "search").replace("}", ", create_table: true}"), "create_table needs a table"),
        (JOB.replace("target: t", "target: '${NOT_SET_1}'"), "job 'copy': the environment variable NOT_SET_1 is not"),
        (JOB + "other: {}", "unknown section 'other'"),
        (JOB + "\t- x", "is not valid YAML"),
    ],
)
def test_wrong_jobs(write: Any, capsys: Any, content: str, message: str):
    for command in ("run", "check"):
        assert main([command, write(content)]) == 2
        assert message in capsys.readouterr().err


@pytest.mark.parametrize(
    "old, new, message",
    [
        ("type: mysql", "type: oracle", "unknown type 'oracle'; use one of athena, "),
        ("url:", "ulr:", "connector 'shop' has no setting 'ulr'; use one of url, "),
        ("    settings: {url", "    setting: {url", "unknown entry 'setting'"),
        ("s3cret@db/shop", "${NOT_SET_1}@db/shop", "the environment variable NOT_SET_1 is not set"),
        ('url: "mysql+asyncmy://sync:s3cret@db/shop"', "max_retries: s3cret", "connector 'shop': url: Field required"),
        ('{url: "mysql+asyncmy://sync:s3cret@db/shop"}', "{url: {secret: safe}}", "unknown secret provider 'safe'"),
    ],
)
def test_wrong_connectors(write: Any, capsys: Any, old: str, new: str, message: str):
    assert old in CONNECTORS
    assert main(["run", write(JOB, CONNECTORS.replace(old, new, 1))]) == 2
    err = capsys.readouterr().err
    assert message in err and "s3cret" not in err


def test_wrong_file_and_job(write: Any, tables: Any, tmp_path: Any, capsys: Any):
    assert main(["run", str(tmp_path / "missing.yaml")]) == 2
    assert main(["run", write(JOB), "missing"]) == 2
    assert "there is no job 'missing'; use one of copy" in capsys.readouterr().err


def test_unused_connectors_need_no_variables(write: Any, tables: Any):
    assert main(["run", write(JOB, CONNECTORS.replace("search:9200", "${NOT_SET_1}"))]) == 0


def test_options_with_types(write: Any, tmp_path: Any):
    changes = (
        "  c: {type: sync_changes, source: shop, destination: warehouse, source_target: t, destination_target: n,"
        " cursor_field: at, state_path: s, initial: 2024-01-02 03:04:05, overlap: %s}"
    )
    for text, expected in (("10m", timedelta(minutes=10)), ("5", 5), ("1.5", 1.5), ("2 d", timedelta(days=2))):
        job = jobs.load_jobs(write(changes % text)).jobs["c"]
        assert job.options()["overlap"] == expected
        assert job.options()["initial"] == datetime(2024, 1, 2, 3, 4, 5)
        assert "batch_size" not in job.options()
    with pytest.raises(ValueError, match="overlap.*use a number, or a time such as 30s"):
        jobs.load_jobs(write(changes % "soon"))


def test_json_file(tables: Any, tmp_path: Any):
    job = {"type": "transfer", "source": "a", "destination": "b", "source_target": "t", "destination_target": "n"}
    connectors = {name: {"type": "mysql", "settings": {"url": "mysql+asyncmy://x/y"}} for name in "ab"}
    tables |= {"a": tables["shop"], "b": tables["warehouse"]}
    path = tmp_path / "jobs.json"
    path.write_text(json.dumps({"connectors": connectors, "jobs": {"copy": job}}))
    assert main(["run", str(path)]) == 0


CHANGES = (
    "  changes: {type: sync_changes, source: shop, destination: warehouse, source_target: t, destination_target: n,"
    " cursor_field: changed_at, state_path: s}\n"
)


def test_check(tables: Any, write: Any, capsys: Any):
    connectors = CONNECTORS[: CONNECTORS.index("  search:")] + "jobs:\n"
    assert main(["check", write(JOB, connectors)]) == 0
    assert capsys.readouterr().out == "connector shop: ok\nconnector warehouse: ok\njob copy: ok\n"

    tables["warehouse"].columns = {}
    assert main(["check", write(JOB + CHANGES, connectors)]) == 1
    out = capsys.readouterr().out
    assert "job copy: the destination table 'n' does not exist; create it, or set create_table: true" in out
    assert "job changes: the source table has no column 'changed_at' (cursor_field)" in out
    assert tables["warehouse"].statements == []

    tables["shop"].error = ConnectorConnectionError("postgres is not reachable")
    assert main(["check", write(JOB, connectors)]) == 1
    out = capsys.readouterr().out
    assert "connector shop: postgres is not reachable" in out and "connector warehouse: ok" in out
    assert "job copy: not checked, because the connector shop does not work" in out


@pytest.mark.parametrize("prefix", ["", "sync."])
def test_new_connector_types(prefix: str, tmp_path: Any):
    pytest.importorskip("pyodbc")
    pytest.importorskip("aioboto3")
    mysql = connector_from_config_section(f"{prefix}mysql", {"url": "mysql://x/y", "pool_max_size": 3})
    assert (mysql._url, mysql._pool_config.max_size) == ("mysql://x/y", 3)
    secret = {"secret": "file", "path": str(tmp_path / "x"), "template": "mysql://u:{value}@h/d"}
    assert isinstance(connector_from_config_section(f"{prefix}mysql", {"url": secret})._secret._value, FileSecret)
    mssql = connector_from_config_section(f"{prefix}mssql", {"host": "h", "port": "1433", "user": "u"})
    assert (mssql._host, mssql._port, mssql._user) == ("h", 1433, "u")
    athena = connector_from_config_section(f"{prefix}athena", {"region_name": "eu-west-1", "database": "d"})
    assert (athena.region_name, athena.database) == ("eu-west-1", "d")
    with pytest.raises(ValueError, match="'password' does not accept a secret provider; use it for dsn"):
        connector_from_config_section(f"{prefix}mssql", {"password": secret})

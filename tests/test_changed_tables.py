"""Columns that only one side has, without a database."""

from __future__ import annotations

import contextlib
import json
from typing import Any

import pytest
from test_jobs import TRANSFER, tables, write  # noqa: F401
from test_tables import DIALECTS, Database, column

from multids import add_columns, sync_changes, transfer
from multids.cli import main
from multids.connectors.postgres import _stream
from multids.jobs import load_jobs

NAMES: dict[str, Any] = {"source_target": "t", "destination_target": "n"}


def _pair(to: str = "postgres", *new: Any) -> tuple[Database, Database]:
    key = column("int", "id", primary_key=True, nullable=False)
    source = Database("mysql", t=[key, *new])
    source.records = [{"id": 1, **{field.name: "x" for field in new}}]
    return source, Database(to, n=[key])


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "to, statement",
    [
        (
            "postgres",
            "ALTER TABLE n ADD COLUMN IF NOT EXISTS <a> VARCHAR(5) NULL, ADD COLUMN IF NOT EXISTS <b> INT NULL",
        ),
        ("mysql", "ALTER TABLE n ADD COLUMN <a> VARCHAR(5) NULL, ADD COLUMN <b> INT NULL"),
        ("mssql", "ALTER TABLE n ADD <a> NVARCHAR(10) NULL, <b> INT NULL"),
    ],
)
async def test_the_statement(to: str, statement: str):
    source, destination = _pair(to, column("varchar", "a", length=5, nullable=False), column("int", "b"))
    preview = await add_columns(source, destination, **NAMES, dry_run=True)
    assert (preview.sql, preview.missing, preview.added) == (statement, ("a", "b"), False)
    assert destination.statements == []
    assert (await add_columns(source, destination, **NAMES)).added
    assert destination.statements == [statement]


@pytest.mark.asyncio
async def test_options_of_add_columns():
    source, destination = _pair("postgres", column("point", "a"))
    with pytest.raises(ValueError, match="no type was chosen for the column 'a'"):
        await add_columns(source, destination, **NAMES)
    result = await add_columns(source, destination, **NAMES, column_types={"b": "POINT"}, schema_mapping={"a": "b"})
    assert result.sql == "ALTER TABLE n ADD COLUMN IF NOT EXISTS <b> POINT NULL"
    with pytest.raises(ValueError, match="the table has no column 'c'"):
        await add_columns(source, destination, **NAMES, column_types={"c": "INT"})
    with pytest.raises(ValueError, match="the destination table 'x' does not exist"):
        await add_columns(source, destination, source_target="t", destination_target="x")
    with pytest.raises(ValueError, match="the source table 'x' does not exist"):
        await add_columns(source, destination, source_target="x", destination_target="n")


@pytest.mark.asyncio
@pytest.mark.parametrize("to, missing", [("postgres", ("Name",)), ("mysql", ()), ("mssql", ())])
async def test_only_postgres_distinguishes_the_case_of_names(to: str, missing: tuple[str, ...]):
    source, destination = Database("mysql", t=[column("int", "Name")]), Database(to, n=[column("int", "name")])
    assert (await add_columns(source, destination, **NAMES, dry_run=True)).missing == missing


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "new, old, reason",
    [
        (column("bigint"), column("int"), "its largest value is 2147483647"),
        (column("int", unsigned=True), column("int"), "but that of the source 4294967295"),
        (column("int", unsigned=True), column("bigint"), None),
        (column("text"), column("int"), "holds text"),
        (column("text"), column("varchar", length=20), "has no limit"),
        (column("varchar", length=21), column("varchar", length=20), "it holds 20 characters"),
        (column("varchar", length=20), column("varchar", length=20), None),
        (column("varchar", length=20), column("text"), None),
        (column("double"), column("int"), "decimal places"),
        (column("decimal", precision=10, scale=2), column("bigint"), "decimal places"),
        (column("decimal", precision=30, scale=0), column("bigint"), "30 digits"),
        (column("decimal", precision=10, scale=2), column("decimal", precision=12, scale=1), "11 digits and 1"),
        (column("decimal", precision=10, scale=2), column("decimal", precision=10, scale=2), None),
        (column("bigint"), column("decimal", precision=10, scale=0), "but the column of the source 19 and 0"),
        (column("tinyint"), column("boolean"), None),
        (column("int"), column("int", nullable=False), "it cannot be empty"),
        (column("text"), column("varchar", length=255, primary_key=True, nullable=False), None),
    ],
)
async def test_unsuitable_columns(new: Any, old: Any, reason: str | None):
    for to in DIALECTS[:2]:
        result = await add_columns(Database("mysql", t=[new]), Database(to, n=[old]), **NAMES)
        assert result.sql is None
        assert (reason is None and result.unsuitable == {}) or reason in result.unsuitable["c"]


@pytest.mark.asyncio
async def test_tinyint_of_sql_server_has_no_sign():
    pair = Database("mysql", t=[column("tinyint")]), Database("mssql", n=[column("tinyint")])
    assert (await add_columns(*pair, **NAMES)).unsuitable == {}
    pair = Database("mssql", t=[column("tinyint")]), Database("mysql", n=[column("tinyint")])
    assert "255" in (await add_columns(*pair, **NAMES)).unsuitable["c"]


class Recorder(Database):
    async def bulk_write(self, target: str, records: Any, /, **kwargs: Any) -> None:
        self.records += records


@pytest.mark.asyncio
async def test_transfer_with_a_new_column():
    source, old = _pair("postgres", column("text", "a"))
    destination = Recorder("postgres", **old.tables)
    await transfer(source, destination, **NAMES)
    assert destination.records == [{"id": 1, "a": "x"}]  # The database decides.

    destination.records = []
    with pytest.raises(ValueError, match="the destination table 'n' has no column 'a'"):
        await transfer(source, destination, **NAMES, on_new_column="error")
    assert destination.records == []

    result = await transfer(source, destination, **NAMES, on_new_column="ignore", auto_convert=False)
    assert (destination.records, result.ignored_columns) == ([{"id": 1}], ("a",))

    result = await transfer(source, destination, **NAMES, on_new_column="add")
    assert result.added_columns == ("a",) and destination.statements[0].startswith("ALTER TABLE n ADD")


@pytest.mark.asyncio
async def test_a_transform_decides_which_fields_are_new():
    source, old = _pair("postgres", column("text", "a"))
    destination = Recorder("postgres", **old.tables)
    options: dict[str, Any] = {**NAMES, "transform": lambda record: {"id": record["id"]}}
    await transfer(source, destination, **options, on_new_column="error")
    assert destination.records == [{"id": 1}]
    with pytest.raises(ValueError, match="transform changes the fields"):
        await transfer(source, destination, **options, on_new_column="add")
    with pytest.raises(ValueError, match="invalid on_new_column: 'drop'"):
        await transfer(source, destination, **NAMES, on_new_column="drop")


@pytest.mark.asyncio
async def test_sync_changes_with_a_new_column(tmp_path: Any):
    source, old = _pair("postgres", column("text", "a"))
    destination = Recorder("postgres", **old.tables)
    result = await sync_changes(
        source,
        destination,
        **NAMES,
        cursor_field="id",
        state_path=str(tmp_path / "state"),
        write_mode="insert",
        on_new_column="ignore",
    )
    assert (destination.records, result.ignored_columns, result.cursor) == ([{"id": 1}], ("a",), 1)


def test_jobs(tables: Any, write: Any, capsys: Any):  # noqa: F811
    tables["warehouse"].columns = {"id": "int", "extra": "text"}
    plain, add = write(TRANSFER + "}"), TRANSFER + ", on_new_column: add}"
    assert main(["check", plain]) == 1
    out = capsys.readouterr().out
    assert "job copy: the destination table has no column 'name'; add it, or set on_new_column to add or ignore" in out
    assert "job copy: note: only the destination has 'extra'" in out

    main(["check", write(add)])
    assert "job copy: ok\njob copy: note: the next run adds 'name': ALTER TABLE n ADD" in capsys.readouterr().out
    assert main(["run", write(add), "--dry-run", "--output", "json"]) == 0
    result = json.loads(capsys.readouterr().out)
    assert result["added_columns"] == ["name"] and result["statements"][0].startswith("ALTER TABLE n ADD")
    assert tables["warehouse"].statements == tables["warehouse"].written == []

    assert main(["run", write(TRANSFER + ", on_new_column: ignore}")]) == 0
    assert "no such column: name" in capsys.readouterr().out
    assert tables["warehouse"].written == [{"id": 1}, {"id": 2}]


@pytest.mark.parametrize(
    "job, message",
    [
        (
            TRANSFER.replace("destination: warehouse", "destination: search") + ", on_new_column: ignore}",
            "only for a table",
        ),
        (TRANSFER.replace("source_target: t", "source_target: SELECT 1") + ", on_new_column: add}", "not a query"),
        (TRANSFER + ", on_new_column: drop}", "on_new_column"),
    ],
)
def test_wrong_jobs(write: Any, job: str, message: str):  # noqa: F811
    with pytest.raises(ValueError, match=message):
        load_jobs(write(job))


class InvalidCachedStatementError(Exception):
    pass


class Connection:
    """The parts of an asyncpg connection that a cursor needs."""

    def __init__(self, rows_before_the_error: int):
        self.rows = rows_before_the_error
        self.prepared: list[str] = []

    def transaction(self) -> Any:
        return _transaction()

    async def cursor(self, query: str, *values: Any, prefetch: int) -> Any:
        for number in range(self.rows):
            yield number
        raise InvalidCachedStatementError

    async def prepare(self, query: str) -> Any:
        self.prepared.append(query)
        return Statement()


class Statement:
    async def cursor(self, *values: Any, prefetch: int) -> Any:
        yield values


@contextlib.asynccontextmanager
async def _transaction() -> Any:
    yield


@pytest.mark.asyncio
async def test_postgres_reads_a_table_that_was_changed():
    connection = Connection(0)
    assert [row async for row in _stream(connection, "SELECT", [7])] == [(7,)]
    assert connection.prepared == ["SELECT"]
    with pytest.raises(InvalidCachedStatementError):  # Rows would be returned twice.
        assert [row async for row in _stream(Connection(1), "SELECT", [7])]

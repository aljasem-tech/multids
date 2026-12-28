"""Source tables that get, lose or change a column between two runs, for every pair of databases."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
from sql_backends import ASYNC_BACKENDS, SYNC_BACKENDS, collect, resolve
from test_create_table_integration import Tables, tables  # noqa: F401
from test_jobs_integration import PAIRS, Shop, multids, shop  # noqa: F401

from multids import add_columns, compare, sync_changes, transfer
from multids.errors import ConnectorError

pytestmark = [pytest.mark.real_integration, pytest.mark.asyncio]
COLUMNS = "id INT PRIMARY KEY, name VARCHAR(20), version BIGINT"
QUOTED = {"postgres": '"Größe 1"', "mysql": "`Größe 1`", "mssql": "[Größe 1]"}


class Pair:
    """A table and its copy, with one record in both."""

    def __init__(self, tables: Tables, source: str, destination: str):  # noqa: F811
        self.tables = tables
        self.kinds = source.partition("-")[0], destination.partition("-")[0]
        self.source, self.destination = tables.connect(source), tables.connect(destination)
        self.backends = source, destination
        self.table = self.copy = ""

    async def start(self) -> None:
        self.table = await self.tables.make(self.backends[0], COLUMNS)
        self.copy = self.tables.name(self.backends[1])
        await self.write({"id": 1, "name": "old", "version": 1})
        await self.sync()

    async def write(self, record: dict[str, Any]) -> None:
        await resolve(self.source.write_records(self.table, [record]))

    async def alter(self, change: str) -> None:
        await resolve(self.source.execute(f"ALTER TABLE {self.table} {change}"))

    @property
    def names(self) -> dict[str, Any]:
        return {"source_target": self.table, "destination_target": self.copy}

    async def sync(self, **options: Any) -> Any:
        return await transfer(
            self.source, self.destination, **self.names, write_mode="upsert", create_table=True, **options
        )

    async def rows(self) -> list[dict[str, Any]]:
        return await collect(self.destination.fetch_rows(f"SELECT * FROM {self.copy} ORDER BY id"))


ASYNC_PAIRS = [(source, destination) for source in ASYNC_BACKENDS for destination in ASYNC_BACKENDS]
ALL_PAIRS = ASYNC_PAIRS + [(name, name) for name in SYNC_BACKENDS]


@pytest_asyncio.fixture
async def pair(request: pytest.FixtureRequest, tables: Tables) -> Pair:  # noqa: F811
    pair = Pair(tables, *request.param)
    await pair.start()
    return pair


@pytest.mark.parametrize("pair", ALL_PAIRS, indirect=True, ids="-".join)
async def test_without_the_option_the_database_decides(pair: Pair):
    """What always happened, and still happens unless the user chooses something else."""
    await pair.alter("ADD note VARCHAR(30)")
    await pair.write({"id": 2, "name": "new", "version": 2, "note": "n"})
    with pytest.raises(ConnectorError):
        await pair.sync()
    assert [row["id"] for row in await pair.rows()] == [1]

    await pair.alter("DROP COLUMN note")
    await pair.alter("DROP COLUMN name")
    await pair.sync()  # A lost column stays in the copy, with its last value.
    assert [(row["id"], row["name"]) for row in await pair.rows()] == [(1, "old"), (2, None)]


@pytest.mark.parametrize("pair", ALL_PAIRS, indirect=True, ids="-".join)
async def test_a_new_column_is_added(pair: Pair):
    source, _ = pair.kinds
    await pair.sync()  # Connections remember the table as it was.
    await pair.alter("ADD note VARCHAR(30)")
    await pair.alter(f"ADD {QUOTED[source]} DECIMAL(12, 3)")
    await pair.write({"id": 2, "name": "new", "version": 2, "note": "🎉 ü", "Größe 1": "1.125"})

    preview = await add_columns(pair.source, pair.destination, **pair.names, dry_run=True)
    assert preview.missing == ("note", "Größe 1") and not preview.added
    assert all(name in preview.sql for name in preview.missing)
    assert "note" not in (await pair.rows())[0]

    result = await pair.sync(on_new_column="add")
    assert result.added_columns == ("note", "Größe 1")
    comparison = await compare(pair.source, pair.destination, **pair.names)
    assert comparison.equal and {"note", "Größe 1"} <= set(comparison.compared), comparison
    assert (await pair.sync(on_new_column="add")).added_columns == ()
    assert (await add_columns(pair.source, pair.destination, **pair.names)).sql is None


@pytest.mark.parametrize("pair", ALL_PAIRS, indirect=True, ids="-".join)
async def test_a_new_column_is_ignored_or_an_error(pair: Pair):
    await pair.alter("ADD note VARCHAR(30)")
    await pair.write({"id": 2, "name": "new", "version": 2, "note": "n"})
    with pytest.raises(ValueError, match="has no column 'note'; add it, or set on_new_column"):
        await pair.sync(on_new_column="error")
    assert len(await pair.rows()) == 1

    result = await pair.sync(on_new_column="ignore")
    assert result.ignored_columns == ("note",)
    assert [row["name"] for row in await pair.rows()] == ["old", "new"]
    with pytest.raises(ValueError, match="no column 'note'"):
        await compare(pair.source, pair.destination, **pair.names)
    assert (await compare(pair.source, pair.destination, **pair.names, fields=["name", "version"])).equal


@pytest.mark.parametrize("pair", ASYNC_PAIRS, indirect=True, ids="-".join)
async def test_columns_that_do_not_fit_are_reported(pair: Pair):
    """A new type of the source changes nothing in the destination, but is named."""
    source, destination = pair.kinds
    kind = {"postgres": "ALTER COLUMN {} TYPE {}", "mysql": "MODIFY {} {}", "mssql": "ALTER COLUMN {} {}"}[source]
    unchanged = await add_columns(pair.source, pair.destination, **pair.names)
    assert dict(unchanged.unsuitable) == {}
    await pair.alter(kind.format("name", "VARCHAR(300)"))
    await pair.alter(kind.format("version", "DECIMAL(30, 2)"))
    changes = await add_columns(pair.source, pair.destination, **pair.names)
    assert set(changes.unsuitable) == {"name", "version"} and changes.sql is None
    await pair.alter("DROP COLUMN name")
    assert (await add_columns(pair.source, pair.destination, **pair.names)).unused == ("name",)


@pytest.mark.parametrize("pair", ASYNC_PAIRS, indirect=True, ids="-".join)
async def test_sync_changes_adds_a_column_and_a_full_copy_fills_it(pair: Pair, tmp_path: Path):
    state = tmp_path / "state.json"

    async def sync() -> Any:
        return await sync_changes(
            pair.source,
            pair.destination,
            **pair.names,
            cursor_field="version",
            state_path=str(state),
            on_new_column="add",
        )

    await pair.write({"id": 2, "name": "second", "version": 2})
    await sync()
    await pair.alter("ADD note VARCHAR(10) DEFAULT 'x' NOT NULL")
    await pair.write({"id": 3, "name": "third", "version": 3, "note": "n"})
    assert (await sync()).added_columns == ("note",)
    # The first record has not changed, so its new value is not known in the copy.
    assert [row["note"] for row in await pair.rows()] == [None, "x", "n"]
    assert (await compare(pair.source, pair.destination, **pair.names)).fields == {"note": 1}

    state.unlink()  # As the documentation advises.
    await sync()
    assert (await compare(pair.source, pair.destination, **pair.names)).equal


@pytest.mark.parametrize("shop", PAIRS, indirect=True, ids="-".join)
async def test_a_job_with_a_new_column(shop: Shop):  # noqa: F811
    file = str(shop.file)
    await shop.add(range(3))
    assert multids("run", file, "changes").returncode == 0
    await shop.source.execute(f"ALTER TABLE {shop.table} ADD note VARCHAR(9)")
    checked = multids("check", file)
    assert checked.returncode == 1
    assert "job changes: the destination table has no column 'note'; add it, or set on_new_column" in checked.stdout

    text = shop.file.read_text(encoding="utf-8")
    shop.file.write_text(text.replace("batch_size: 100", "on_new_column: add"), encoding="utf-8")
    checked = multids("check", file)
    assert checked.returncode == 0, checked.stdout
    assert "job changes: note: the next run adds 'note': ALTER TABLE" in checked.stdout
    preview = multids("run", file, "changes", "--dry-run")
    assert preview.returncode == 0 and "ALTER TABLE" in preview.stdout, preview.stderr
    assert "note" not in (await shop.rows())[0]

    shop.file.write_text(text.replace("batch_size: 100", "on_new_column: ignore"), encoding="utf-8")
    assert "so it is not copied" in multids("check", file).stdout
    result = multids("run", file, "changes")
    assert result.returncode == 0 and "has no such column: note" in result.stdout, result.stderr
    compared = multids("compare", file)
    assert compared.returncode == 0 and "not compared: note" in compared.stdout, compared.stdout

    shop.file.write_text(text.replace("batch_size: 100", "on_new_column: add"), encoding="utf-8")
    result = multids("run", file, "changes")
    assert result.returncode == 0 and "added columns: note" in result.stdout, result.stderr
    assert multids("compare", file).returncode == 0

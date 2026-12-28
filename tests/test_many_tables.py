"""Jobs with many tables and with JSON Lines files, without a database."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import pytest
from test_jobs import TRANSFER, Table, tables, write  # noqa: F401

from multids import jobs
from multids.cli import main
from multids.connectors.local import LocalConnector
from multids.contracts import PoolConfig
from multids.jobs import load_jobs, run
from multids.schema import is_query, split_table_name

SHOP = "  shop: {type: transfer, source: shop, destination: warehouse, write_mode: upsert, "
FILES = """
connectors:
  shop: {type: mysql, settings: {url: x}}
  disk: {type: local}
jobs:
"""


class Database(Table):
    """A source whose catalog has some tables, and that remembers how many are read at the same time."""

    def __init__(self, *names: tuple[str, str, int, int]):
        super().__init__([{"id": 1, "name": "a"}])
        self.names = names
        self.active = self.most = 0
        self.broken = ""

    def _quote_identifier(self, name: str) -> str:
        return f"`{name}`"

    async def read(self, query: str, /, **params: Any) -> Any:
        if "is_default" in query:
            for schema, name, default, view in self.names:
                yield {"table_schema": schema, "table_name": name, "is_default": default, "is_view": view}
            return
        if self.broken and self.broken in query:
            raise ValueError("broken")
        self.active += 1
        self.most = max(self.most, self.active)
        try:
            await asyncio.sleep(0.01)
            async for row in super().read(query, **params):
                yield row
        finally:
            self.active -= 1


@pytest.fixture
def shop(tables: Any) -> Database:  # noqa: F811
    names = [("db", name, 1, 0) for name in ("orders", "order", "Items", "secret")]
    tables["shop"] = Database(*names, ("db", "orders_view", 1, 1), ("other", "orders", 0, 0))
    return tables["shop"]


@pytest.mark.parametrize(
    "target, parts, query",
    [
        ("orders", (None, "orders"), False),
        ("sales.orders", ("sales", "orders"), False),
        ('"Sales"."Order ""1"""', ("Sales", 'Order "1"'), False),
        ("`my db`.`a.b`", ("my db", "a.b"), False),
        ("[dbo].[a]]b c]", ("dbo", "a]b c"), False),
        ("db.dbo.orders", ("db.dbo", "orders"), False),
        ("SELECT * FROM `a b`", None, True),
        ('SELECT "a" FROM t', None, True),
        ("  orders ", None, False),
    ],
)
def test_quoted_names(target: str, parts: Any, query: bool):
    assert is_query(target) is query
    if parts is not None:
        assert split_table_name(target) == parts


@pytest.mark.parametrize(
    "options, expected",
    [
        ("tables: ['*'], exclude: [secret]", ["Items", "order", "orders"]),
        ("tables: ['order?', items]", ["Items", "orders"]),
        ("tables: [orders_view]", ["orders_view"]),
        ("tables: ['*.orders']", ["orders", "other.orders"]),
        ("tables: ['*'], exclude: ['order*']", ["Items", "secret"]),
    ],
)
def test_patterns(shop: Database, write: Any, capsys: Any, options: str, expected: list[str]):  # noqa: F811
    destination = ", destination_target: 'copy_{table}'"
    code = main(["run", write(SHOP + options + destination + "}"), "--output", "json"])
    results = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    if "other.orders" in expected:
        assert code == 1 and "orders and other.orders would use the same destination_target" in results[0]["error"]
        return
    assert code == 0
    assert [(result["job"], result["table"], result["records"]) for result in results] == [
        ("shop", name, 1) for name in expected
    ]


def test_names_and_paths(shop: Database, write: Any, tmp_path: Path, tables: Any):  # noqa: F811
    state = (tmp_path / "{table}.json").as_posix()
    file = write(
        "  shop: {type: sync_changes, source: shop, destination: warehouse, tables: [Items], cursor_field: id,"
        f" destination_target: 'staging.x_{{table}}', state_path: '{state}'}}"
    )
    assert main(["run", file]) == 0
    assert shop.queries == ["SELECT * FROM `db`.`Items` ORDER BY `id`"]
    assert (tmp_path / "Items.json").exists()
    job = load_jobs(file).jobs["shop"]
    table = jobs._Table("db", "Ab: 1/2", True)
    single = jobs._for_table(job, table, load_jobs(file), shop, shop)
    assert (single.destination_target, single.source_target) == ("staging.`x_ab: 1/2`", "`db`.`Ab: 1/2`")
    assert single.state_path.endswith("/Ab%3A 1%2F2.json")  # type: ignore[union-attr]


def test_a_table_that_fails_does_not_stop_the_others(shop: Database, write: Any, capsys: Any):  # noqa: F811
    shop.broken = "`order`"
    file = write(SHOP + "tables: ['*']}")
    assert main(["run", file]) == 1
    out, err = capsys.readouterr()
    assert [line.partition(":")[0] for line in out.splitlines()] == ["shop/Items", "shop/orders", "shop/secret"]
    assert err == "shop/order: failed: broken\n"
    assert main(["run", file, "shop/orders"]) == 0
    assert capsys.readouterr().out.startswith("shop/orders: copied 1 record in")
    assert main(["run", file, "shop/nothing"]) == 1
    assert "the job has no table 'nothing'; use one of Items, order" in capsys.readouterr().err
    assert main(["run", file, "nothing/orders"]) == 2


def test_a_pattern_without_a_table(shop: Database, write: Any, capsys: Any):  # noqa: F811
    for tables_, message in (
        ("['x*']", "the source has no table 'x*', or you have no access to it"),
        ("[secret], exclude: ['*']", "exclude leaves no table"),
        ("['orders_v*']", "the source has no table 'orders_v*'"),
    ):
        file = write(SHOP + f"tables: {tables_}}}")
        for command in ("run", "compare"):
            assert main([command, file]) == 1
            assert f"shop: failed: {message}" in capsys.readouterr().err
        main(["check", file])
        assert message in capsys.readouterr().out


@pytest.mark.parametrize(
    "wanted, size, same, most", [(1, 10, False, 1), (3, 10, False, 3), (4, 2, False, 2), (4, 5, True, 2)]
)
def test_parallel(  # noqa: F811
    shop: Database, tables: Any, write: Any, capsys: Any, wanted: int, size: int, same: bool, most: int  # noqa: F811
):
    shop._pool_config = PoolConfig(max_size=size)  # type: ignore[attr-defined]
    options = SHOP.replace("warehouse", "shop") if same else SHOP
    file = write(options + "tables: ['*'], destination_target: 'copy_{table}'}")
    assert main(["run", file, "--parallel", str(wanted)]) == 0
    assert shop.most == most
    assert (f"shop: only {most} at once" in capsys.readouterr().err) == (most < wanted)


def test_parallel_must_be_positive(shop: Database, write: Any, capsys: Any):  # noqa: F811
    assert main(["run", write(SHOP + "tables: ['*']}"), "--parallel", "0"]) == 2
    assert "parallel must be at least 1" in capsys.readouterr().err


def test_a_stopped_run_reports_the_tables_that_were_running(shop: Database, write: Any, capsys: Any):  # noqa: F811
    file = load_jobs(write(SHOP + "tables: ['*']}"))

    async def stop() -> None:
        task = asyncio.create_task(run(file, output="json", parallel=2))
        while shop.active < 2:
            await asyncio.sleep(0)
        task.cancel()
        await task

    with pytest.raises(asyncio.CancelledError):
        asyncio.run(stop())
    results = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert [result["status"] for result in results] == ["stopped", "stopped"]
    assert shop.closed


@pytest.mark.parametrize(
    "job, message",
    [
        (TRANSFER + ", tables: [a]}", "either tables or source_target"),
        (TRANSFER + ", exclude: [a]}", "exclude needs tables"),
        (SHOP + "tables: []}", "tables"),
        (SHOP + "tables: [a], destination_target: copy}", "destination_target must contain {table}"),
        (SHOP + "tables: [a], checkpoint_path: x}", "checkpoint_path must contain {table}"),
        (SHOP.replace("source: shop", "source: search") + "tables: [a]}", "tables needs a database as source"),
    ],
)
def test_wrong_jobs(write: Any, job: str, message: str):  # noqa: F811
    with pytest.raises(ValueError, match=message):
        load_jobs(write(job))


# ---------------------------------------------------------------------------
# JSON Lines
# ---------------------------------------------------------------------------


@pytest.fixture
def disk(tables: Any, tmp_path: Path) -> Path:  # noqa: F811
    pytest.importorskip("aiofiles")
    tables["disk"] = LocalConnector(str(tmp_path / "disk"))
    (tmp_path / "disk").mkdir()
    return tmp_path / "disk"


def _file_job(source: str, destination: str, **options: Any) -> str:
    targets = {"shop": "t", "disk": "t.jsonl"}
    job = {
        "type": "transfer",
        "source": source,
        "destination": destination,
        "source_target": targets[source],
        "destination_target": targets[destination],
        **options,
    }
    return f"  copy: {json.dumps(job)}\n"


def test_export_and_import_json_lines(tables: Any, write: Any, disk: Path, capsys: Any):  # noqa: F811
    shop = tables["shop"]
    shop.columns = {"id": "int", "flag": "boolean", "doc": "json"}
    shop.rows = [{"id": 1, "flag": 1, "doc": '{"a": ["ü"]}'}, {"id": 2, "flag": None, "doc": None}]
    file = write(_file_job("shop", "disk"), FILES)
    assert main(["run", file, "--dry-run"]) == 0 and list(disk.iterdir()) == []
    assert main(["run", file]) == 0
    assert (disk / "t.jsonl").read_text(encoding="utf-8").splitlines() == [
        '{"id": 1, "flag": true, "doc": {"a": ["ü"]}}',
        '{"id": 2, "flag": null, "doc": null}',
    ]
    capsys.readouterr()
    assert main(["run", write(_file_job("disk", "shop"), FILES)]) == 0
    assert capsys.readouterr().out.startswith("copy: copied 2 records")
    assert [row["id"] for row in shop.written] == [1, 2]


def test_a_failed_export_keeps_the_old_file(tables: Any, write: Any, disk: Path, capsys: Any):  # noqa: F811
    (disk / "t.jsonl").write_text("old")
    tables["shop"].rows = [{"id": 1, "name": b"\xff"}]
    assert main(["run", write(_file_job("shop", "disk"), FILES)]) == 1
    assert "the column 'name' holds binary data" in capsys.readouterr().err
    assert [path.name for path in disk.iterdir()] == ["t.jsonl"] and (disk / "t.jsonl").read_text() == "old"


@pytest.mark.parametrize(
    "line, message", [("[1]", "record 1 of 't.jsonl' is not a JSON object"), ("{", "line 1 is not")]
)
def test_wrong_lines(tables: Any, write: Any, disk: Path, capsys: Any, line: str, message: str):  # noqa: F811
    (disk / "t.jsonl").write_text(line)
    assert main(["run", write(_file_job("disk", "shop"), FILES)]) == 1
    assert message in capsys.readouterr().err


@pytest.mark.parametrize("options", [{"create_table": True}, {"on_new_column": "add"}])
def test_json_lines_have_no_types(write: Any, options: dict[str, Any]):  # noqa: F811
    with pytest.raises(ValueError, match="is not possible for a JSON Lines file, because it has no types"):
        load_jobs(write(_file_job("disk", "shop", **options), FILES))

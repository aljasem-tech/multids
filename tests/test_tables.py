"""The statements of create_table, without a database."""

from __future__ import annotations

from typing import Any

import pytest

from multids import create_table, transfer
from multids.contracts import SchemaDescription, SchemaField
from multids.schema import describe_column, map_sql_type

DIALECTS = ("postgres", "mysql", "mssql")


class Database:
    """A connector that knows the schema of some tables and records what it executes."""

    def __init__(self, dialect: str, **tables: list[SchemaField]):
        self._quote_char = "`" if dialect == "mysql" else '"'
        self.backend = "sql" if dialect in ("mysql", "sqlite") else dialect
        self.tables = tables
        self.statements: list[str] = []
        self.records: list[dict[str, Any]] = []

    def _quote_identifier(self, name: str) -> str:
        return f"<{name}>"

    async def discover_schema(self, target: str, /) -> SchemaDescription:
        fields = tuple(self.tables.get(target, ()))
        key = tuple(field.name for field in fields if field.primary_key)
        return SchemaDescription(target=target, backend=self.backend, fields=fields, primary_key=key)

    async def execute(self, statement: str) -> None:
        self.statements.append(statement)

    async def read(self, target: str, /) -> Any:
        self.statements.append(target)
        for record in self.records:
            yield record

    async def bulk_write(self, target: str, records: Any, /, **kwargs: Any) -> None: ...

    async def upsert(self, target: str, records: Any, /, **kwargs: Any) -> None: ...


def column(native: str, name: str = "c", **options: Any) -> SchemaField:
    return SchemaField(name=name, type=native, multids_type=map_sql_type(native), **options)


async def type_of(field: SchemaField, source: str, to: str) -> str:
    result = await create_table(
        Database(source, t=[field]), Database(to), source_target="t", destination_target="n", dry_run=True
    )
    line = result.sql.splitlines()[-2 if not field.primary_key else -3].strip().rstrip(",")
    return line.removeprefix("<c> ").removesuffix(" NOT NULL").removesuffix(" NULL")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "source, field, expected",
    [
        ("mssql", column("tinyint"), ("SMALLINT", "SMALLINT", "SMALLINT")),
        ("mysql", column("int", unsigned=True), ("BIGINT", "BIGINT", "BIGINT")),
        ("mysql", column("bigint", unsigned=True), ("NUMERIC(20, 0)", "DECIMAL(20, 0)", "DECIMAL(20, 0)")),
        ("mysql", column("mediumint", unsigned=True), ("INT", "INT", "INT")),
        ("mysql", column("year"), ("SMALLINT", "SMALLINT", "SMALLINT")),
        ("postgres", column("numeric", precision=5, scale=-2), ("NUMERIC(7, 0)", "DECIMAL(7, 0)", "DECIMAL(7, 0)")),
        ("postgres", column("numeric", precision=2, scale=4), ("NUMERIC(4, 4)", "DECIMAL(4, 4)", "DECIMAL(4, 4)")),
        ("mssql", column("money"), ("NUMERIC(19, 4)", "DECIMAL(19, 4)", "DECIMAL(19, 4)")),
        ("postgres", column("real"), ("REAL", "DOUBLE", "FLOAT")),
        ("mysql", column("float"), ("DOUBLE PRECISION", "FLOAT", "FLOAT")),
        ("mysql", column("varchar", length=300), ("VARCHAR(300)", "VARCHAR(300)", "NVARCHAR(600)")),
        ("mysql", column("varchar", length=3000), ("VARCHAR(3000)", "LONGTEXT", "NVARCHAR(MAX)")),
        ("mssql", column("nvarchar", length=4000), ("VARCHAR(4000)", "LONGTEXT", "NVARCHAR(4000)")),
        ("mysql", column("text", length=65535), ("TEXT", "LONGTEXT", "NVARCHAR(MAX)")),
        ("mssql", column("varbinary", length=8000), ("BYTEA", "LONGBLOB", "VARBINARY(8000)")),
        ("mssql", column("timestamp"), ("BYTEA", "VARBINARY(8)", "VARBINARY(8)")),
        ("mysql", column("bit", precision=1), ("BOOLEAN", "BIT(1)", "BIT")),
        ("mysql", column("bit", precision=12), ("BYTEA", "BIT(12)", "VARBINARY(2)")),
        ("mssql", column("bit"), ("BOOLEAN", "TINYINT(1)", "BIT")),
        (
            "postgres",
            column("timestamp with time zone"),
            ("TIMESTAMP WITH TIME ZONE", "DATETIME(6)", "DATETIMEOFFSET(6)"),
        ),
        ("postgres", column("json"), ("JSON", "JSON", "NVARCHAR(MAX)")),
        ("mysql", column("json"), ("JSONB", "JSON", "NVARCHAR(MAX)")),
        (
            "postgres",
            column("text", primary_key=True, nullable=False),
            (
                "TEXT",
                "VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin",
                "NVARCHAR(450) COLLATE Latin1_General_100_BIN2",
            ),
        ),
        (
            "postgres",
            column("bytea", primary_key=True, nullable=False),
            ("BYTEA", "VARBINARY(255)", "VARBINARY(450)"),
        ),
    ],
    ids=lambda value: value.type if isinstance(value, SchemaField) else None,
)
async def test_types(source: str, field: SchemaField, expected: tuple[str, ...]):
    assert tuple([await type_of(field, source, to) for to in DIALECTS]) == expected


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "source, to, field, reason",
    [
        ("postgres", "mysql", column("numeric"), "no precision"),
        ("postgres", "mssql", column("numeric", precision=50, scale=2), "at most 38 digits"),
        ("postgres", "mysql", column("numeric", precision=50, scale=31), "at most 65 digits, 30"),
        ("postgres", "postgres", column("money"), "formatted text"),
        ("postgres", "postgres", column("bit", precision=4), "bit strings"),
        ("postgres", "mysql", column("ARRAY"), "no known equivalent in MySQL"),
        ("postgres", "postgres", column("USER-DEFINED"), "no known equivalent in PostgreSQL"),
        ("mssql", "postgres", column("geography"), "no known equivalent"),
    ],
)
async def test_uncertain_types_are_refused(source: str, to: str, field: SchemaField, reason: str):
    databases = Database(source, t=[field]), Database(to)
    targets: dict[str, Any] = {"source_target": "t", "destination_target": "n"}
    with pytest.raises(ValueError, match=f"'c'.*{reason}.*column_types"):
        await create_table(*databases, **targets)
    assert databases[1].statements == []
    result = await create_table(*databases, **targets, column_types={"c": "SPECIAL(1)"})
    assert "<c> SPECIAL(1) NULL" in result.sql and result.created


ID = column("int", "id", nullable=False, primary_key=True)
NAME = column("varchar", "name", length=10)


@pytest.mark.asyncio
async def test_the_whole_statement():
    source = Database("postgres", t=[ID, NAME])
    options: dict[str, Any] = {"source_target": "t", "schema_mapping": {"id": "key"}, "primary_key": ["key", "name"]}
    body = "(\n    <key> INT NOT NULL,\n    <name> VARCHAR(10) NOT NULL,\n    PRIMARY KEY (<key>, <name>)\n)"
    destination = Database("postgres")
    result = await create_table(source, destination, destination_target="s.n", **options)
    assert destination.statements == [result.sql] == [f"CREATE TABLE IF NOT EXISTS s.n {body}"]
    assert result.primary_key == ("key", "name")
    result = await create_table(source, Database("mysql"), destination_target="n", **options)
    assert result.sql.endswith("\n) DEFAULT CHARACTER SET utf8mb4")
    result = await create_table(source, Database("mssql"), destination_target="n", **options)
    assert result.sql.startswith("IF OBJECT_ID(N'n') IS NULL\nCREATE TABLE n (")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "source_backend, backend, options, message",
    [
        ("postgres", "sqlite", {}, "does not support Database as destination"),
        ("opensearch", "postgres", {}, "does not support Database as source"),
        ("postgres", "postgres", {"source_target": "SELECT 1"}, "not a query"),
        ("postgres", "postgres", {"source_target": "missing"}, "does not exist"),
        ("postgres", "postgres", {"destination_target": "Orders"}, "lower-case"),
        ("postgres", "postgres", {"primary_key": "id"}, "must be a list"),
        ("postgres", "postgres", {"primary_key": ["nope"]}, "no column 'nope'"),
        ("postgres", "postgres", {"column_types": {"nope": "INT"}}, "no column 'nope'; its columns are id, name"),
    ],
)
async def test_wrong_options(source_backend: str, backend: str, options: dict[str, Any], message: str):
    source, destination = Database(source_backend, t=[ID, NAME]), Database(backend)
    with pytest.raises(ValueError, match=message):
        await create_table(source, destination, **{"source_target": "t", "destination_target": "n", **options})
    assert destination.statements == []


@pytest.mark.asyncio
async def test_transfer_creates_the_table_only_when_asked():
    source, destination = Database("postgres", t=[NAME]), Database("postgres", old=[NAME])
    tables: dict[str, Any] = {"source_target": "t", "destination_target": "n"}
    await transfer(source, destination, **tables)
    assert destination.statements == []
    with pytest.raises(ValueError, match="no primary key"):
        await transfer(source, destination, **tables, create_table=True, write_mode="upsert")
    with pytest.raises(ValueError, match="no option 'key'"):
        await transfer(source, destination, **tables, create_table={"key": ["name"]})
    with pytest.raises(ValueError, match="not a query"):
        await transfer(source, destination, **{**tables, "source_target": "SELECT 1"}, create_table=True)
    assert destination.statements == []
    await transfer(source, destination, source_target="t", destination_target="old", create_table=True)
    assert destination.statements == []
    keyed: dict[str, Any] = {"destination_kwargs": {"conflict_columns": ["name"]}, "write_mode": "upsert"}
    await transfer(source, destination, **tables, create_table=True, **keyed)
    assert "PRIMARY KEY (<name>)" in destination.statements[0]


def test_describe_column():
    row: dict[str, Any] = {
        "column_name": "a",
        "data_type": "decimal",
        "is_nullable": "NO",
        "numeric_precision": 9,
        "numeric_scale": 0,
    }
    field = describe_column({**row, "column_type": "decimal(9,0) unsigned"}, primary_key=True)
    assert field == SchemaField("a", "decimal", "decimal", False, True, None, 9, 0, True)
    # The database reports bits for integers and floats, and -1 for an unlimited length.
    field = describe_column({**row, "data_type": "float", "character_maximum_length": -1}, primary_key=False)
    assert (field.length, field.precision, field.scale) == (None, None, None)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "target, query",
    [("t", "SELECT * FROM t"), ("SELECT 1", "SELECT 1"), ("some_procedure", "some_procedure")],
)
async def test_transfer_reads_a_table_by_its_name(target: str, query: str):
    source = Database("mssql", t=[NAME])
    await transfer(source, Database("mssql"), source_target=target, destination_target="n")
    assert source.statements == [query]

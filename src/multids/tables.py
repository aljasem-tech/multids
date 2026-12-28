"""Create a table in one database from the description of a table in another.

:func:`create_table` works for PostgreSQL, MySQL and SQL Server, in every direction. It copies the columns, their
types, which of them can be empty, and the primary key.
It does not copy indexes, foreign keys, defaults or generated values.
"""

from __future__ import annotations

import inspect
from dataclasses import dataclass
from typing import Any, Mapping, Optional, Sequence

from .contracts import SchemaDescription, SchemaField

__all__ = ["TableCreation", "create_table"]

POSTGRES = "postgres"
MYSQL = "mysql"
MSSQL = "mssql"
PARQUET = "parquet"
_NAMES = {POSTGRES: "PostgreSQL", MYSQL: "MySQL", MSSQL: "SQL Server"}

#: Integer types with the range they need. "tinyint" is unsigned in SQL Server, so it needs more than 8 bits.
_INTEGERS = {
    **dict.fromkeys(("tinyint", "smallint", "int2", "year"), "SMALLINT"),
    **dict.fromkeys(("mediumint", "int", "integer", "int4"), "INT"),
    **dict.fromkeys(("bigint", "int8"), "BIGINT"),
}
#: The next larger type, for unsigned integers of MySQL.
_UNSIGNED = {"tinyint": "SMALLINT", "smallint": "INT", "mediumint": "INT", "int": "BIGINT", "integer": "BIGINT"}
_FLOATS = frozenset({"float", "double", "real", "double precision", "float4", "float8"})
_MONEY = {"money": (19, 4), "smallmoney": (10, 4)}

#: Text and binary types that have a maximum length, and those that do not.
_SHORT_TEXT = frozenset({"char", "varchar", "nchar", "nvarchar", "character", "character varying", "enum", "set"})
_LONG_TEXT = frozenset({"text", "tinytext", "mediumtext", "longtext", "ntext", "name", "xml"})
_SHORT_BYTES = frozenset({"binary", "varbinary"})
_LONG_BYTES = frozenset({"bytea", "blob", "tinyblob", "mediumblob", "longblob", "image"})

#: Types with one equivalent in each database.
_EQUIVALENTS: dict[str, dict[str, str]] = {
    "float": {POSTGRES: "DOUBLE PRECISION", MYSQL: "DOUBLE", MSSQL: "FLOAT"},
    "boolean": {POSTGRES: "BOOLEAN", MYSQL: "TINYINT(1)", MSSQL: "BIT"},
    "json": {POSTGRES: "JSONB", MYSQL: "JSON", MSSQL: "NVARCHAR(MAX)"},
    "uuid": {POSTGRES: "UUID", MYSQL: "CHAR(36)", MSSQL: "UNIQUEIDENTIFIER"},
    "date": {POSTGRES: "DATE", MYSQL: "DATE", MSSQL: "DATE"},
    # Python keeps six digits of a second.
    "time": {POSTGRES: "TIME", MYSQL: "TIME(6)", MSSQL: "TIME(6)"},
    "datetime": {POSTGRES: "TIMESTAMP", MYSQL: "DATETIME(6)", MSSQL: "DATETIME2(6)"},
    "instant": {POSTGRES: "TIMESTAMP WITH TIME ZONE", MYSQL: "DATETIME(6)", MSSQL: "DATETIMEOFFSET(6)"},
}
_KINDS = {
    **dict.fromkeys(_FLOATS, "float"),
    **dict.fromkeys(("boolean", "bool"), "boolean"),
    **dict.fromkeys(("json", "jsonb"), "json"),
    **dict.fromkeys(("uuid", "uniqueidentifier"), "uuid"),
    "date": "date",
    **dict.fromkeys(("time", "time without time zone"), "time"),
    **dict.fromkeys(
        ("datetime", "datetime2", "smalldatetime", "timestamp", "timestamp without time zone"), "datetime"
    ),
    **dict.fromkeys(("timestamp with time zone", "timestamptz", "datetimeoffset"), "instant"),
}

#: The largest precision and scale of exact numbers.
_DECIMAL_LIMITS = {POSTGRES: (1000, 1000), MYSQL: (65, 30), MSSQL: (38, 38)}
#: MySQL allows 65,535 bytes for all columns of a row together, without the types for long values.
_MYSQL_SHORT = 1_000
#: Text columns of a key have a limited length in MySQL and SQL Server.
_KEY_TEXT = {MYSQL: 768, MSSQL: 450}
_KEY_BYTES = {MYSQL: 3_072, MSSQL: 900}
_KEY_DEFAULT = {MYSQL: 255, MSSQL: 450}
#: Values that differ in the source must also differ in the key. The usual collations ignore case and accents,
#: so an upsert would merge such records.
_EXACT = {MYSQL: " CHARACTER SET utf8mb4 COLLATE utf8mb4_bin", MSSQL: " COLLATE Latin1_General_100_BIN2"}


@dataclass(frozen=True)
class TableCreation:
    """What :func:`create_table` did."""

    #: The statement that creates the table.
    sql: str
    #: Whether the table was there before. It is never changed.
    existed: bool
    #: Whether the table was created by this call. False for a dry run.
    created: bool
    #: The primary key in ``sql``. Empty if there is none.
    primary_key: tuple[str, ...] = ()


def _unknown(field: SchemaField, reason: str) -> ValueError:
    return ValueError(
        f"no type was chosen for the column {field.name!r} of type {field.type!r}: {reason}. "
        f"Set it with column_types, for example {{{field.name!r}: 'VARCHAR(100)'}}"
    )


def _decimal_type(field: SchemaField, source: str, to: str) -> str:
    native = field.type.lower()
    if native in _MONEY:
        if source == POSTGRES:
            raise _unknown(field, "its values are formatted text")
        precision, scale = _MONEY[native]
    elif field.precision is None:
        if to == POSTGRES:
            return "NUMERIC"
        raise _unknown(field, f"it has no precision, and {_NAMES[to]} would round the values")
    else:
        precision, scale = field.precision, field.scale or 0
    if scale < 0:
        precision, scale = precision - scale, 0
    precision = max(precision, scale)
    limits = _DECIMAL_LIMITS[to]
    if precision > limits[0] or scale > limits[1]:
        raise _unknown(field, f"{_NAMES[to]} supports at most {limits[0]} digits, {limits[1]} of them decimals")
    return f"{'NUMERIC' if to == POSTGRES else 'DECIMAL'}({precision}, {scale})"


def _text_type(field: SchemaField, source: str, to: str, in_key: bool) -> str:
    length = field.length if field.type.lower() in _SHORT_TEXT else None
    if to == POSTGRES:
        return f"VARCHAR({length})" if length else "TEXT"
    if to == MSSQL and length and source != MSSQL:
        length *= 2  # SQL Server counts characters outside the basic plane, such as emojis, twice.
    if in_key:
        length = min(length or _KEY_DEFAULT[to], _KEY_TEXT[to])
        return f"{'VARCHAR' if to == MYSQL else 'NVARCHAR'}({length}){_EXACT[to]}"
    if to == MYSQL:
        return f"VARCHAR({length})" if length and length <= _MYSQL_SHORT else "LONGTEXT"
    return f"NVARCHAR({length})" if length and length <= 4_000 else "NVARCHAR(MAX)"


def _bytes_type(length: Optional[int], to: str, in_key: bool) -> str:
    if to == POSTGRES:
        return "BYTEA"
    if in_key:
        return f"VARBINARY({min(length or _KEY_DEFAULT[to], _KEY_BYTES[to])})"
    if to == MYSQL:
        return f"VARBINARY({length})" if length and length <= _MYSQL_SHORT else "LONGBLOB"
    return f"VARBINARY({length})" if length and length <= 8_000 else "VARBINARY(MAX)"


def _bit_type(field: SchemaField, source: str, to: str) -> str:
    if source == POSTGRES:
        raise _unknown(field, "bit strings have no equivalent")
    if source == MYSQL and to == MYSQL:
        return f"BIT({field.precision or 1})"
    if source == MYSQL and (field.precision or 1) > 1:
        return _bytes_type(((field.precision or 1) + 7) // 8, to, False)  # The drivers return these as bytes.
    return _EQUIVALENTS["boolean"][to]


def _column_type(field: SchemaField, source: str, to: str, in_key: bool) -> str:
    """Return a type for ``field`` in the database ``to`` that can hold all of its values."""
    native = field.type.lower()
    if native in _INTEGERS:
        if not field.unsigned:
            return _INTEGERS[native]
        # The largest unsigned values do not fit into BIGINT.
        return _UNSIGNED.get(native) or f"{'NUMERIC' if to == POSTGRES else 'DECIMAL'}(20, 0)"
    if native in ("decimal", "numeric") or native in _MONEY:
        return _decimal_type(field, source, to)
    if native in _SHORT_TEXT or native in _LONG_TEXT:
        return _text_type(field, source, to, in_key)
    if source == MSSQL and native in ("timestamp", "rowversion"):
        return _bytes_type(8, to, in_key)  # A version number, not a time.
    if native in _SHORT_BYTES or native in _LONG_BYTES:
        return _bytes_type(field.length if native in _SHORT_BYTES else None, to, in_key)
    if native == "bit":
        return _bit_type(field, source, to)
    if source == to and (native in _FLOATS or native == "json"):
        return native.upper()
    if native not in _KINDS:
        raise _unknown(field, f"it has no known equivalent in {_NAMES[to]}")
    return _EQUIVALENTS[_KINDS[native]][to]


def _dialect(connector: Any, schema: Optional[SchemaDescription], role: str) -> str:
    backend = schema.backend if schema is not None else ""
    if backend in (POSTGRES, MSSQL):
        return backend
    if backend == "sql" and getattr(connector, "_quote_char", None) == "`":
        return MYSQL
    if backend == PARQUET and role == "source":
        return PARQUET
    raise ValueError(
        f"create_table does not support {type(connector).__name__} as {role}; use PostgreSQL, MySQL or SQL Server"
    )


async def _describe(connector: Any, target: str, role: str) -> tuple[str, SchemaDescription]:
    if role == "source" and hasattr(connector, "describe_file"):  # ParquetSource
        return PARQUET, await connector.describe_file(target)
    if any(char.isspace() for char in target.strip()):
        raise ValueError(f"create_table needs the name of a table as {role}_target, not a query")
    discover = getattr(connector, "discover_schema", None)
    schema = discover(target) if discover is not None else None
    if inspect.isawaitable(schema):
        schema = await schema
    return _dialect(connector, schema, role), schema


def _statement(target: str, to: str, columns: Sequence[str], key: Sequence[str]) -> str:
    lines = [*columns, *([f"PRIMARY KEY ({', '.join(key)})"] if key else [])]
    body = "(\n    " + ",\n    ".join(lines) + "\n)"
    if to == MSSQL:
        name = target.replace("'", "''")
        return f"IF OBJECT_ID(N'{name}') IS NULL\nCREATE TABLE {target} {body}"
    return f"CREATE TABLE IF NOT EXISTS {target} {body}{' DEFAULT CHARACTER SET utf8mb4' if to == MYSQL else ''}"


async def create_table(
    source: Any,
    destination: Any,
    *,
    source_target: str,
    destination_target: str,
    primary_key: Optional[Sequence[str]] = None,
    column_types: Optional[Mapping[str, str]] = None,
    schema_mapping: Optional[Mapping[str, str]] = None,
    dry_run: bool = False,
) -> TableCreation:
    """Create ``destination_target`` with the columns and the primary key of ``source_target``.

    A table that exists already is never changed or dropped. Both connectors
    can be async or sync, and must be PostgreSQL, MySQL or SQL Server. The
    source can also be a :class:`multids.parquet.ParquetSource`.

    Each column gets a type that can hold all values of the source. If there is
    none, or if it is not certain, ``ValueError`` names the column, and you
    choose the type with ``column_types``. Indexes, foreign keys, defaults and
    generated values are not copied.

    Parameters
    ----------
    primary_key:
        The columns of the primary key, as they are named in the destination.
        The default is the primary key of the source. Without one, the table
        gets no key and cannot be used with ``write_mode="upsert"``.
    column_types:
        Types for some of the columns, by their name in the destination:
        ``{"amount": "DECIMAL(20, 4)"}``. They are put into the statement
        unchanged, so never take them from untrusted input.
    schema_mapping:
        New names for columns, as in :func:`multids.transfer`.
    dry_run:
        Return the statement in ``result.sql`` without running it.
    """
    to, existing = await _describe(destination, destination_target, "destination")
    if to == POSTGRES and '"' not in destination_target and destination_target != destination_target.lower():
        raise ValueError(f"use a lower-case name for a PostgreSQL table, not {destination_target!r}")
    origin, schema = await _describe(source, source_target, "source")
    if not schema.fields:
        raise ValueError(f"the source table {source_target!r} does not exist, or you have no access to it")

    renamed = dict(schema_mapping or {})
    names = [renamed.get(field.name, field.name) for field in schema.fields]
    if isinstance(primary_key, str):
        raise ValueError("primary_key must be a list of columns")
    key = [renamed.get(name, name) for name in schema.primary_key] if primary_key is None else list(primary_key)
    types = dict(column_types or {})
    unknown = [name for name in (*key, *types) if name not in names]
    if unknown:
        raise ValueError(f"the table has no column {unknown[0]!r}; its columns are {', '.join(names)}")

    quote = destination._quote_identifier
    columns = []
    for name, field in zip(names, schema.fields):
        kind = types.get(name) or _column_type(field, origin, to, name in key)
        columns.append(f"{quote(name)} {kind} {'NULL' if field.nullable and name not in key else 'NOT NULL'}")
    sql = _statement(destination_target, to, columns, [quote(name) for name in key])

    existed = bool(existing.fields)
    if not existed and not dry_run:
        result = destination.execute(sql)
        if inspect.isawaitable(result):
            await result
    return TableCreation(sql, existed=existed, created=not existed and not dry_run, primary_key=tuple(key))

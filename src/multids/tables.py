"""Create a table in one database from the description of a table in another, and add columns to it later.

:func:`create_table` works for PostgreSQL, MySQL and SQL Server, in every direction. It copies the columns, their
types, which of them can be empty, and the primary key.
It does not copy indexes, foreign keys, defaults or generated values.
"""

from __future__ import annotations

import dataclasses
import inspect
from dataclasses import dataclass, replace
from fnmatch import fnmatchcase
from typing import Any, Callable, Mapping, Optional, Sequence

from .contracts import SchemaDescription, SchemaField
from .schema import is_query, split_table_name

__all__ = ["ColumnChanges", "TableCreation", "add_columns", "create_table"]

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


@dataclass(frozen=True)
class ColumnChanges:
    """What :func:`add_columns` found and did. All names are those of the destination."""

    #: The statement that adds the missing columns, or ``None`` if there are none.
    sql: Optional[str]
    #: The columns of the source that the destination did not have.
    missing: tuple[str, ...]
    #: Whether they were added by this call. False for a dry run.
    added: bool
    #: The columns that only the destination has.
    unused: tuple[str, ...] = ()
    #: Columns that cannot hold every value of the source, with the reason. They are never changed.
    unsuitable: Mapping[str, str] = dataclasses.field(default_factory=dict)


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
    if is_query(target):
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


#: The size of each integer type.
_BITS = {
    "tinyint": 8,
    **dict.fromkeys(("smallint", "int2"), 16),
    "mediumint": 24,
    **dict.fromkeys(("int", "integer", "int4"), 32),
    **dict.fromkeys(("bigint", "int8"), 64),
}


def _largest(column: SchemaField, dialect: str) -> Optional[int]:
    """Return the largest value of an integer column, or ``None`` for other types."""
    bits = _BITS.get(column.type.lower())
    if bits is None:
        return None
    unsigned = column.unsigned or (dialect == MSSQL and bits == 8)
    return int(2 ** (bits if unsigned else bits - 1) - 1)


def _digits(column: SchemaField) -> Optional[tuple[int, int]]:
    """Return the digits before and after the decimal point of an exact number."""
    if column.type.lower() not in ("decimal", "numeric") or column.precision is None:
        return None
    scale = column.scale or 0
    return column.precision - scale, scale


def _unsuitable(column: SchemaField, origin: str, stored: SchemaField, to: str) -> Optional[str]:  # noqa: C901
    """Return why ``stored`` cannot hold every value of ``column``, or ``None``. Only certain cases are reported."""
    if column.nullable and not stored.nullable and not stored.primary_key:
        return "it cannot be empty, but the column of the source can"
    if "boolean" in (column.multids_type, stored.multids_type) or stored.primary_key:
        return None  # create_table limits the length of text in a key on purpose.
    native, kept = column.type.lower(), stored.type.lower()
    if native in _SHORT_TEXT or native in _LONG_TEXT:
        if stored.multids_type != "string":
            return f"it is {stored.type}, but the column of the source holds text"
        length = column.length if native in _SHORT_TEXT else None
        if kept in _SHORT_TEXT and stored.length and (length is None or length > stored.length):
            return f"it holds {stored.length} characters, but the column of the source {length or 'has no limit'}"
        return None
    largest, limit = _largest(column, origin), _largest(stored, to)
    digits, places = _digits(column), _digits(stored)
    if limit is not None:
        if largest is not None and largest > limit:
            return f"its largest value is {limit}, but that of the source {largest}"
        if native in _FLOATS or (digits is not None and digits[1] > 0):
            return f"it is {stored.type}, but the column of the source has decimal places"
        if digits is not None and 10 ** digits[0] - 1 > limit:
            return f"its largest value is {limit}, but numbers of the source have {digits[0]} digits"
    if places is not None:
        needed = (len(str(largest)), 0) if largest is not None else digits
        if needed is not None and (needed[0] > places[0] or needed[1] > places[1]):
            return (
                f"it holds {places[0]} digits and {places[1]} decimal places, "
                f"but the column of the source {needed[0]} and {needed[1]}"
            )
    return None


#: Return the schema and the name of every table, whether it can be used without its schema, and whether it is a view.
_TABLES = {
    POSTGRES: """
        SELECT n.nspname AS table_schema, c.relname AS table_name,
            CASE WHEN n.nspname = current_schema() THEN 1 ELSE 0 END AS is_default,
            CASE WHEN c.relkind IN ('r', 'p') THEN 0 ELSE 1 END AS is_view
        FROM pg_catalog.pg_class c
        JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
        WHERE c.relkind IN ('r', 'p', 'v', 'm', 'f') AND NOT c.relispartition
            AND n.nspname <> 'information_schema' AND n.nspname !~ '^pg_'
    """,
    MYSQL: """
        SELECT table_schema AS table_schema, table_name AS table_name,
            CASE WHEN table_schema = DATABASE() THEN 1 ELSE 0 END AS is_default,
            CASE WHEN table_type = 'BASE TABLE' THEN 0 ELSE 1 END AS is_view
        FROM information_schema.tables
        WHERE table_schema NOT IN ('information_schema', 'mysql', 'performance_schema', 'sys')
    """,
    MSSQL: """
        SELECT s.name AS table_schema, o.name AS table_name,
            CASE WHEN s.name = SCHEMA_NAME() THEN 1 ELSE 0 END AS is_default,
            CASE WHEN o.type = 'U' THEN 0 ELSE 1 END AS is_view
        FROM sys.objects o
        JOIN sys.schemas s ON s.schema_id = o.schema_id
        WHERE o.type IN ('U', 'V') AND o.is_ms_shipped = 0
    """,
}


@dataclass(frozen=True)
class _Table:
    """A table of a database that a pattern matched."""

    schema: str
    name: str
    default: bool

    @property
    def label(self) -> str:
        return self.name if self.default else f"{self.schema}.{self.name}"

    def quoted(self, connector: Any) -> str:
        return ".".join(map(connector._quote_identifier, (self.schema, self.name)))


async def _find_tables(connector: Any, dialect: str, patterns: Sequence[str], exclude: Sequence[str]) -> list[_Table]:
    """Return the tables that match one of ``patterns`` and none of ``exclude``, sorted by name.

    ``*`` stands for any characters and ``?`` for one. A pattern without a schema means the default one. Views are
    only found by their full name. Raises ``ValueError`` if a pattern matches nothing.
    """
    found = [
        (_Table(str(row["table_schema"]), str(row["table_name"]), bool(row["is_default"])), bool(row["is_view"]))
        async for row in connector.read(_TABLES[dialect])
    ]

    def matches(table: _Table, pattern: str) -> bool:
        schema, name = split_table_name(pattern)
        if not (table.default if schema is None else fnmatchcase(table.schema.casefold(), schema.casefold())):
            return False
        return fnmatchcase(table.name.casefold(), name.casefold())

    selected: set[_Table] = set()
    for pattern in patterns:
        wildcard = any(char in pattern for char in "*?")
        matched = {table for table, view in found if matches(table, pattern) and not (view and wildcard)}
        if not matched:
            raise ValueError(f"the source has no table {pattern!r}, or you have no access to it")
        selected |= matched
    remaining = [table for table in selected if not any(matches(table, pattern) for pattern in exclude)]
    if not remaining:
        raise ValueError("exclude leaves no table")
    return sorted(remaining, key=lambda table: (table.schema, table.name))


def _add_statement(target: str, to: str, columns: Sequence[str]) -> str:
    if to == MSSQL:
        return f"ALTER TABLE {target} ADD {', '.join(columns)}"
    word = "ADD COLUMN IF NOT EXISTS" if to == POSTGRES else "ADD COLUMN"
    return f"ALTER TABLE {target} {', '.join(f'{word} {column}' for column in columns)}"


def _comparable_name(name: str, dialect: str) -> str:
    """Return a column name as the database compares it. Only quoted names of PostgreSQL depend on the case."""
    return name if dialect == POSTGRES else name.casefold()


async def _column_changes(
    source: Any,
    destination: Any,
    source_target: str,
    destination_target: str,
    column_types: Optional[Mapping[str, str]],
    schema_mapping: Optional[Mapping[str, str]],
) -> tuple[ColumnChanges, Callable[[], str]]:
    """Compare the columns. The second value creates the statement, and raises an error if a type is not certain."""
    to, stored = await _describe(destination, destination_target, "destination")
    if not stored.fields:
        raise ValueError(f"the destination table {destination_target!r} does not exist, or you have no access to it")
    origin, schema = await _describe(source, source_target, "source")
    if not schema.fields:
        raise ValueError(f"the source table {source_target!r} does not exist, or you have no access to it")
    renamed = dict(schema_mapping or {})
    wanted = {renamed.get(column.name, column.name): column for column in schema.fields}
    types = dict(column_types or {})
    for name in types:
        if name not in wanted:
            raise ValueError(f"the table has no column {name!r}; its columns are {', '.join(wanted)}")
    existing = {_comparable_name(column.name, to): column for column in stored.fields}
    missing = [name for name in wanted if _comparable_name(name, to) not in existing]
    used = {_comparable_name(name, to) for name in wanted}
    unsuitable = {}
    for name, column in wanted.items():
        kept = existing.get(_comparable_name(name, to))
        reason = _unsuitable(column, origin, kept, to) if kept is not None and name not in types else None
        if reason is not None:
            unsuitable[name] = reason

    def statement() -> str:
        quote = destination._quote_identifier
        return _add_statement(
            destination_target,
            to,
            [
                f"{quote(name)} {types.get(name) or _column_type(wanted[name], origin, to, False)} NULL"
                for name in missing
            ],
        )

    unused = tuple(column.name for key, column in existing.items() if key not in used)
    return ColumnChanges(None, tuple(missing), False, unused, unsuitable), statement


async def add_columns(
    source: Any,
    destination: Any,
    *,
    source_target: str,
    destination_target: str,
    column_types: Optional[Mapping[str, str]] = None,
    schema_mapping: Optional[Mapping[str, str]] = None,
    dry_run: bool = False,
) -> ColumnChanges:
    """Add the columns of ``source_target`` that the existing table ``destination_target`` does not have.

    The connectors are those of :func:`create_table`, and so are the types. New
    columns can always be empty, because the records that are there have no
    value for them. Copy these records again to fill the columns.

    Nothing else is changed: no column is dropped, and none gets another type.
    ``result.unused`` names the columns that only the destination has, and
    ``result.unsuitable`` those that cannot hold every value of the source.

    Parameters
    ----------
    column_types:
        Types for some of the columns, by their name in the destination. They
        are put into the statement unchanged, so never take them from untrusted
        input.
    schema_mapping:
        New names for columns, as in :func:`multids.transfer`.
    dry_run:
        Return the statement in ``result.sql`` without running it.
    """
    changes, statement = await _column_changes(
        source, destination, source_target, destination_target, column_types, schema_mapping
    )
    if not changes.missing:
        return changes
    sql = statement()
    if not dry_run:
        result = destination.execute(sql)
        if inspect.isawaitable(result):
            await result
    return replace(changes, sql=sql, added=not dry_run)

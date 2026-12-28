"""Backend-agnostic schema type mapping and record coercion.

Provides canonical functions for mapping backend-native data types to
normalized multids types, plus helpers to validate and coerce records
against a discovered :class:`~multids.contracts.SchemaDescription`.

All connectors delegate to these functions so type mapping stays consistent
across backends instead of being re-implemented per connector.
"""

from __future__ import annotations

import base64
import json
import math
import re
import uuid
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal, InvalidOperation
from enum import Enum
from typing import Any, Callable, Iterable, Mapping

from .contracts import SchemaDescription, SchemaField
from .errors import ConnectorOperationError

# ---------------------------------------------------------------------------
# Canonical multids type names
# ---------------------------------------------------------------------------

VALID_MULTIDS_TYPES = frozenset({"integer", "decimal", "string", "datetime", "boolean", "json", "bytes"})

#: Set of native SQL type names that normalize to ``integer``.
_SQL_INTEGER_TYPES = frozenset(
    {
        "int",
        "integer",
        "bigint",
        "smallint",
        "tinyint",
        "mediumint",
        "int2",
        "int4",
        "int8",
    }
)

#: Set of native SQL type names that normalize to ``decimal``.
_SQL_DECIMAL_TYPES = frozenset(
    {
        "decimal",
        "numeric",
        "float",
        "double",
        "real",
        "double precision",
        "float4",
        "float8",
        "money",
        "smallmoney",
    }
)

#: Set of native SQL type names that normalize to ``string``.
_SQL_STRING_TYPES = frozenset(
    {
        "char",
        "varchar",
        "text",
        "longtext",
        "mediumtext",
        "tinytext",
        "nvarchar",
        "nchar",
        "character",
        "character varying",
        "name",
        "ntext",
    }
)

#: Set of native SQL type names that normalize to ``datetime``.
_SQL_DATETIME_TYPES = frozenset(
    {
        "datetime",
        "datetime2",
        "timestamp",
        "timestamp without time zone",
        "timestamp with time zone",
        "timestamptz",
        "datetimeoffset",
        "date",
        "time",
        "time without time zone",
        "time with time zone",
        "year",
        "smalldatetime",
    }
)

#: Set of native SQL type names that normalize to ``boolean``.
_SQL_BOOLEAN_TYPES = frozenset(
    {
        "tinyint(1)",
        "boolean",
        "bool",
        "bit",
    }
)

#: Set of native SQL type names that normalize to ``json``.
_SQL_JSON_TYPES = frozenset({"json", "jsonb"})

#: Set of native SQL type names that normalize to ``bytes``.
_SQL_BYTES_TYPES = frozenset(
    {
        "blob",
        "longblob",
        "mediumblob",
        "tinyblob",
        "binary",
        "varbinary",
        "bytea",
        "image",
    }
)

#: Set of native OpenSearch type names that normalize to ``integer``.
_OPENSEARCH_INTEGER_TYPES = frozenset({"integer", "long", "short", "byte"})

#: Set of native OpenSearch type names that normalize to ``decimal``.
_OPENSEARCH_DECIMAL_TYPES = frozenset({"float", "double", "half_float", "scaled_float"})

#: Set of native OpenSearch type names that normalize to ``string``.
_OPENSEARCH_STRING_TYPES = frozenset({"keyword", "text", "string"})

#: Set of native OpenSearch type names that normalize to ``datetime``.
_OPENSEARCH_DATETIME_TYPES = frozenset({"date", "date_nanos"})

#: Set of native OpenSearch type names that normalize to ``boolean``.
_OPENSEARCH_BOOLEAN_TYPES = frozenset({"boolean"})

#: Set of native OpenSearch type names that normalize to ``json``.
_OPENSEARCH_JSON_TYPES = frozenset({"object", "nested"})

#: Set of native OpenSearch type names that normalize to ``bytes``.
_OPENSEARCH_BYTES_TYPES = frozenset({"binary"})


#: Ordered lookup of (native type set, multids type) for SQL backends.
_SQL_TYPE_LOOKUP: tuple[tuple[frozenset[str], str], ...] = (
    (_SQL_INTEGER_TYPES, "integer"),
    (_SQL_DECIMAL_TYPES, "decimal"),
    (_SQL_STRING_TYPES, "string"),
    (_SQL_DATETIME_TYPES, "datetime"),
    (_SQL_BOOLEAN_TYPES, "boolean"),
    (_SQL_JSON_TYPES, "json"),
    (_SQL_BYTES_TYPES, "bytes"),
)

#: Reverse mapping from canonical multids type to recommended native SQL type
#: per backend dialect. Used when writing records to a destination backend.
_SQL_REVERSE_TYPE_MAP: dict[str, dict[str, str]] = {
    "postgres": {
        "integer": "INTEGER",
        "decimal": "NUMERIC",
        "string": "TEXT",
        "datetime": "TIMESTAMP",
        "boolean": "BOOLEAN",
        "json": "JSONB",
        "bytes": "BYTEA",
    },
    "mssql": {
        "integer": "INT",
        "decimal": "DECIMAL",
        "string": "NVARCHAR(MAX)",
        "datetime": "DATETIME2",
        "boolean": "BIT",
        "json": "NVARCHAR(MAX)",
        "bytes": "VARBINARY(MAX)",
    },
    "mysql": {
        "integer": "INT",
        "decimal": "DECIMAL",
        "string": "TEXT",
        "datetime": "DATETIME",
        "boolean": "TINYINT(1)",
        "json": "JSON",
        "bytes": "BLOB",
    },
    "sqlite": {
        "integer": "INTEGER",
        "decimal": "REAL",
        "string": "TEXT",
        "datetime": "TEXT",
        "boolean": "INTEGER",
        "json": "TEXT",
        "bytes": "BLOB",
    },
}

#: Reverse mapping from canonical multids type to OpenSearch native type.
_OPENSEARCH_REVERSE_TYPE_MAP: dict[str, str] = {
    "integer": "long",
    "decimal": "double",
    "string": "text",
    "datetime": "date",
    "boolean": "boolean",
    "json": "object",
    "bytes": "binary",
}


def group_by_columns(records: Iterable[Mapping[str, Any]]) -> list[tuple[list[str], list[Mapping[str, Any]]]]:
    """Group consecutive records that have the same fields, keeping their order.

    Returns ``(columns, records)`` pairs, so each record can be written with
    exactly the columns it contains.
    """
    groups: list[tuple[list[str], list[Mapping[str, Any]]]] = []
    for record in records:
        if groups and record.keys() == set(groups[-1][0]):
            groups[-1][1].append(record)
        else:
            groups.append((list(record), [record]))
    return groups


def rows_by_columns(records: Iterable[Mapping[str, Any]]) -> list[tuple[list[str], list[tuple[Any, ...]]]]:
    """Like :func:`group_by_columns`, but return each record as a tuple of values in column order."""
    return [
        (columns, [tuple(record[column] for column in columns) for record in group])
        for columns, group in group_by_columns(records)
    ]


def split_bulk_insert_args(
    rows: Any, args: tuple[Any, ...], kwargs: dict[str, Any], chunk_size: int
) -> tuple[list[str] | None, Any, int]:
    """Read both call forms of the SQL Server ``bulk_insert``.

    Returns ``(columns, rows, batch size)``. ``columns`` is None for mapping rows.
    """
    options = dict(kwargs)
    columns = options.pop("columns", None)
    size = options.pop("batch_size", chunk_size)
    if options:
        raise TypeError(f"unexpected kwargs: {list(options)}")
    if columns is not None:
        return list(columns), rows, args[0] if args else size
    if args and not isinstance(args[0], int):
        return list(rows), args[0], args[1] if len(args) > 1 else size
    return None, rows, args[0] if args else size


def split_table_name(target: str, default_schema: str | None = None) -> tuple[str | None, str]:
    """Split ``schema.table`` into its parts, using ``default_schema`` when unqualified.

    A part can be quoted as in SQL: ``"Order"``, `` `Order` `` or ``[Order]``. The quotes are removed.
    """
    parts = _NAME_PART.findall(target)
    if ".".join(parts) != target:
        schema, _, table = target.rpartition(".")
        return (schema or default_schema), table
    *schemas, table = map(_unquote, parts)
    return (".".join(schemas) or default_schema), table


def is_query(target: str) -> bool:
    """Return whether ``target`` is a query, not the name of a table. Only a quoted name can contain spaces."""
    unquoted = _NAME_PART.sub(lambda part: "" if part[0][0] in '"`[' else part[0], target.strip())
    return any(map(str.isspace, unquoted))


_NAME_PART = re.compile(r'"(?:[^"]|"")*"|`(?:[^`]|``)*`|\[(?:[^\]]|\]\])*\]|[^."`\[\]]+')


def _unquote(part: str) -> str:
    if part[0] not in '"`[':
        return part
    return part[1:-1].replace(part[-1] * 2, part[-1])


def map_sql_type(data_type: str | None) -> str:
    """Map a database-native data type to a normalized multids type.

    Handles types from SQL Server, PostgreSQL, and MySQL-compatible
    backends. Returns ``"string"`` for unknown or empty types.

    Args:
        data_type: Backend-native type name (e.g. ``VARCHAR(255)``, ``int4``).

    Returns:
        Normalized multids type: one of ``integer``, ``decimal``, ``string``,
        ``datetime``, ``boolean``, ``json``, ``bytes``.
    """
    if not data_type:
        return "string"
    dt = data_type.strip().lower()
    # tinyint(1) is a boolean flag in MySQL; handle before stripping params.
    if dt == "tinyint(1)":
        return "boolean"
    # Strip parameterized suffixes like varchar(255), decimal(10,2).
    if "(" in dt:
        dt = dt[: dt.index("(")].strip()
    for typeset, result in _SQL_TYPE_LOOKUP:
        if dt in typeset:
            return result
    return "string"


def describe_column(row: Mapping[str, Any], *, primary_key: bool) -> SchemaField:
    """Return the field for a row of ``information_schema.columns``."""
    native = str(row["data_type"])
    kind = map_sql_type(native)
    exact = kind == "decimal" and native.lower() not in _FLOAT_TYPES
    precision = row.get("numeric_precision") if exact or native.lower() == "bit" else None
    length = row.get("character_maximum_length")
    if kind == "datetime":
        precision = row.get("datetime_precision")
    return SchemaField(
        name=str(row["column_name"]),
        type=native,
        multids_type=kind,
        nullable=str(row.get("is_nullable", "YES")).upper() == "YES",
        primary_key=primary_key,
        length=int(length) if length is not None and int(length) > 0 else None,
        precision=int(precision) if precision is not None else None,
        scale=int(row["numeric_scale"]) if exact and row.get("numeric_scale") is not None else None,
        unsigned="unsigned" in str(row.get("column_type") or "").lower(),
    )


def map_opensearch_type(os_type: str | None) -> str:
    """Map an OpenSearch field type to a normalized multids type.

    Args:
        os_type: OpenSearch mapping type (e.g. ``keyword``, ``scaled_float``).

    Returns:
        Normalized multids type: one of ``integer``, ``decimal``, ``string``,
        ``datetime``, ``boolean``, ``json``, ``bytes``.
    """
    if not os_type:
        return "string"
    dt = os_type.strip().lower()
    if dt in _OPENSEARCH_INTEGER_TYPES:
        return "integer"
    if dt in _OPENSEARCH_DECIMAL_TYPES:
        return "decimal"
    if dt in _OPENSEARCH_STRING_TYPES:
        return "string"
    if dt in _OPENSEARCH_DATETIME_TYPES:
        return "datetime"
    if dt in _OPENSEARCH_BOOLEAN_TYPES:
        return "boolean"
    if dt in _OPENSEARCH_JSON_TYPES:
        return "json"
    if dt in _OPENSEARCH_BYTES_TYPES:
        return "bytes"
    return "string"


# ---------------------------------------------------------------------------
# TypeConverter: bidirectional type mapping for cross-backend transfers
# ---------------------------------------------------------------------------


class TypeConverter:
    """Bidirectional type converter between backend-native types and canonical
    multids types.

    Supports forward mapping (native → multids) and reverse mapping
    (multids → native) for PostgreSQL, SQL Server, MySQL, SQLite, and
    OpenSearch. Enables cross-backend transfers such as
    MySQL ``DATETIME`` → PostgreSQL ``TIMESTAMP``.
    """

    def __init__(self, backend: str):
        """Create a converter for ``backend``.

        Args:
            backend: Backend identifier. One of ``postgres``, ``mssql``,
                ``mysql``, ``sqlite``, or ``opensearch``.
        """
        self.backend = backend.lower()

    def to_multids(self, native_type: str | None) -> str:
        """Map a backend-native type to a canonical multids type.

        Args:
            native_type: Backend-native type name.

        Returns:
            Canonical multids type.
        """
        if self.backend == "opensearch":
            return map_opensearch_type(native_type)
        return map_sql_type(native_type)

    def to_native(self, multids_type: str) -> str:
        """Map a canonical multids type to the recommended native type for
        this backend.

        Args:
            multids_type: Canonical multids type (one of
                ``integer``, ``decimal``, ``string``, ``datetime``,
                ``boolean``, ``json``, ``bytes``).

        Returns:
            Backend-native type name (e.g. ``TIMESTAMP`` for PostgreSQL,
            ``DATETIME`` for MySQL).

        Raises:
            ValueError: If ``multids_type`` is not a valid canonical type or
                the backend is unsupported.
        """
        if multids_type not in VALID_MULTIDS_TYPES:
            raise ValueError(f"unknown multids type: {multids_type!r}")

        if self.backend == "opensearch":
            return _OPENSEARCH_REVERSE_TYPE_MAP[multids_type]

        reverse_map = _SQL_REVERSE_TYPE_MAP.get(self.backend)
        if reverse_map is None:
            raise ValueError(f"unsupported backend for reverse type mapping: {self.backend!r}")
        return reverse_map[multids_type]


def convert_type(native_type: str | None, source_backend: str, dest_backend: str) -> str:
    """Convert a native type from one backend to the equivalent native type
    in another backend, via the canonical multids type.

    Example::

        convert_type("DATETIME", "mysql", "postgres")  # -> "TIMESTAMP"

    Args:
        native_type: Source backend-native type name.
        source_backend: Source backend identifier.
        dest_backend: Destination backend identifier.

    Returns:
        Destination backend-native type name.
    """
    converter = TypeConverter(source_backend)
    multids_type = converter.to_multids(native_type)
    dest_converter = TypeConverter(dest_backend)
    return dest_converter.to_native(multids_type)


# ---------------------------------------------------------------------------
# Validation
# ---------------------------------------------------------------------------


ValidationMode = str
#: Validation mode: raise on first validation error.
STRICT = "strict"
#: Validation mode: collect errors but continue (caller decides how to handle).
PERMISSIVE = "permissive"


@dataclass(frozen=True)
class ValidationResult:
    """Result of validating records against a schema.

    Attributes
    ----------
    valid:
        Whether all records passed validation.
    errors:
        List of validation error messages.
    records_validated:
        Number of records validated.
    """

    valid: bool
    errors: list[str]
    records_validated: int


def validate_record(
    schema: SchemaDescription,
    record: Mapping[str, Any],
) -> list[str]:
    """Validate ``record`` against ``schema``.

    Returns a list of human-readable error messages. An empty list means the
    record is valid. Checks:

    * Required (non-nullable, non-primary-key) fields are present.
    * No unknown fields (fields not in the schema) unless the schema is empty
      (schemaless backends).

    Type coercion is *not* enforced here; use :func:`coerce_record` to
    transform values.
    """
    errors_list: list[str] = []
    schema_fields = {f.name: f for f in schema.fields}

    # Empty schema = schemaless backend; skip validation.
    if not schema.fields:
        return errors_list

    present_keys = set(record.keys())
    schema_keys = set(schema_fields.keys())

    # Check missing required fields.
    for field in schema.fields:
        if not field.nullable and not field.primary_key and field.name not in present_keys:
            errors_list.append(f"missing required field '{field.name}' (type={field.multids_type})")

    # Check for unknown fields.
    unknown = present_keys - schema_keys
    for name in sorted(unknown):
        errors_list.append(f"unknown field '{name}' not in schema")

    return errors_list


def validate_records(
    schema: SchemaDescription,
    records: Iterable[Mapping[str, Any]],
    *,
    mode: ValidationMode = PERMISSIVE,
) -> ValidationResult:
    """Validate multiple records against a schema.

    Args:
        schema: Schema to validate against.
        records: Record mappings to validate.
        mode: ``STRICT`` raises on the first error; ``PERMISSIVE`` collects
            all errors and continues.

    Returns:
        A :class:`ValidationResult` with validity, errors, and count.
    """
    errors: list[str] = []
    count = 0

    for record in records:
        count += 1
        record_errors = validate_record(schema, record)
        if record_errors:
            errors.extend(record_errors)
            if mode == STRICT:
                return ValidationResult(valid=False, errors=errors, records_validated=count)

    return ValidationResult(valid=len(errors) == 0, errors=errors, records_validated=count)


# ---------------------------------------------------------------------------
# Driver parameters
# ---------------------------------------------------------------------------


def _json_default(value: Any) -> Any:
    if isinstance(value, (datetime, date, time)):
        return value.isoformat()
    if isinstance(value, (Decimal, uuid.UUID)):
        return str(value)
    if isinstance(value, Enum):
        return value.value
    raise TypeError(f"{type(value).__name__} is not JSON serializable")


def dump_json(value: Any) -> str:
    """Serialize a value for a JSON column. Dates become ISO strings; decimals and UUIDs become strings."""
    return json.dumps(value, ensure_ascii=False, default=_json_default)


def duration_text(value: timedelta) -> str:
    """Return a duration as text. MySQL returns ``TIME`` values as durations, which can be negative or above a day."""
    seconds, fraction = divmod(abs(value) // timedelta(microseconds=1), 1_000_000)
    text = f"{seconds // 3600:02}:{seconds // 60 % 60:02}:{seconds % 60:02}"
    return f"{'-' if value < timedelta(0) else ''}{text}{f'.{fraction:06}' if fraction else ''}"


def _document_default(value: Any) -> Any:
    if isinstance(value, timedelta):
        return duration_text(value)
    if isinstance(value, Decimal):
        return int(value) if value.is_finite() and value == value.to_integral_value() else float(value)
    if isinstance(value, (bytes, bytearray, memoryview)):
        return base64.b64encode(bytes(value)).decode("ascii")
    return _json_default(value)


def dump_document(value: Any) -> str:
    """Serialize a document for OpenSearch, including the value types SQL drivers return."""
    return json.dumps(value, ensure_ascii=False, default=_document_default)


def split_document_id(record: Mapping[str, Any], columns: Iterable[str] | None = None) -> tuple[str, dict[str, Any]]:
    """Return the OpenSearch ``_id`` of a record and the document to store.

    The id comes from ``columns``, or else from the record's ``_id`` or ``id``.
    ``_id`` is metadata and is not part of the stored document.
    """
    document = dict(record)
    if columns:
        names = list(columns)
    else:
        names = ["_id"] if document.get("_id") is not None else ["id"]
    values = [document.get(name) for name in names]
    if any(value is None for value in values):
        raise ValueError(f"an OpenSearch upsert needs a value for {', '.join(names)} in every record")
    document.pop("_id", None)
    return str(values[0]) if len(values) == 1 else dump_json(values), document


def bulk_index_lines(
    document: Mapping[str, Any],
    index: str,
    id_field: str | None = None,
    routing_field: str | None = None,
    split_id: Callable[[Mapping[str, Any]], tuple[str, dict[str, Any]]] | None = None,
) -> tuple[str, str]:
    """Return the action line and the document line of one document in a bulk request."""
    action: dict[str, Any] = {"_index": index}
    if split_id is not None:
        action["_id"], document = split_id(document)
    if id_field and id_field in document:
        action["_id"] = document[id_field]
    if routing_field and routing_field in document:
        action["routing"] = document[routing_field]
    return json.dumps({"index": action}, ensure_ascii=False), dump_document(document)


def bulk_index_error(response: Mapping[str, Any]) -> str:
    """Describe the first document that OpenSearch rejected, without its values."""
    failed = [action for item in response.get("items", []) for action in item.values() if action.get("error")]
    if not failed:
        return "OpenSearch rejected one or more bulk documents"
    error = failed[0]["error"]
    reason = error.get("reason", "") if isinstance(error, Mapping) else str(error)
    cause = error.get("caused_by") if isinstance(error, Mapping) else None
    if isinstance(cause, Mapping) and cause.get("type"):
        reason = f"{reason} ({cause['type']})"
    # OpenSearch quotes the value after the name of the field.
    reason = re.sub(r"\. Preview of field's value: '.*'", "", reason, flags=re.DOTALL)
    return f"OpenSearch rejected {len(failed)} bulk document{'' if len(failed) == 1 else 's'}: {reason}"


def read_bulk_delete(response: Mapping[str, Any]) -> tuple[int, list[dict[str, Any]]]:
    """Return the number of deleted documents and the failures of one bulk request.

    A document that did not exist is neither deleted nor a failure.
    """
    deleted = 0
    failures: list[dict[str, Any]] = []
    for item in response.get("items", []):
        outcome = item["delete"]
        if outcome.get("error"):
            failures.append({"id": outcome.get("_id"), "status": outcome.get("status"), "error": outcome["error"]})
        elif outcome.get("result") == "deleted":
            deleted += 1
    return deleted, failures


def search_hits(response: Mapping[str, Any]) -> list[dict[str, Any]]:
    """Return the hits of a search page, or raise when OpenSearch could not search every shard.

    OpenSearch reports success with the hits of the other shards, so records would be missing without a notice.
    """
    failed = response.get("_shards", {}).get("failed", 0)
    if failed or response.get("timed_out"):
        reason = f"{failed} shards failed" if failed else "it timed out"
        raise ConnectorOperationError(f"opensearch search returned only a part of the hits, because {reason}")
    return response.get("hits", {}).get("hits", [])


def check_unique_sort(hits: list[dict[str, Any]], page_size: int) -> None:
    """Raise when the next page would skip hits with the same sort values as the last hit of this page.

    ``hits`` holds one hit more than ``page_size`` unless it is the last page.
    """
    if len(hits) > page_size and hits[page_size]["sort"] == hits[page_size - 1]["sort"]:
        raise ValueError(
            "search_after needs a sort that is unique for every document, but several have "
            f"{hits[page_size]['sort']!r}; add a unique field to the sort"
        )


def object_from_record(prefix: str, record: Mapping[str, Any]) -> tuple[str, bytes]:
    """Return the key and the content of the object that stores a record.

    ``{"key": ..., "data": ...}`` stores ``data`` itself; every other record is stored as JSON.
    """
    name = record.get("key", record.get("id"))
    if name is None or name == "":
        raise ValueError("each record needs a 'key' or 'id' to name its object")
    data: Any = record["data"] if "data" in record and set(record) <= {"key", "id", "data"} else dict(record)
    if isinstance(data, str):
        data = data.encode("utf-8")
    elif not isinstance(data, bytes):
        data = dump_document(data).encode("utf-8")
    return (prefix.rstrip("/") + "/" if prefix else "") + str(name), data


def random_document_id(document: Mapping[str, Any]) -> tuple[str, dict[str, Any]]:
    """Return a new random ``_id`` and the document, so that a retried request does not add the document twice."""
    return uuid.uuid4().hex, dict(document)


#: Types that every SQL driver accepts. Checking them first keeps large writes fast.
_PLAIN_TYPES = frozenset({type(None), bool, int, float, str, bytes, Decimal, date, datetime})


def to_sql_param(value: Any) -> Any:
    """Convert a value that SQL drivers do not accept; return every other value unchanged.

    Mappings and lists become JSON text, enums their value, and UUIDs text.
    """
    if type(value) in _PLAIN_TYPES:
        return value
    if isinstance(value, Enum):
        value = value.value
    if isinstance(value, (Mapping, list, tuple)):
        return dump_json(dict(value) if isinstance(value, Mapping) else value)
    if isinstance(value, uuid.UUID):
        return str(value)
    return value


def to_sql_params(record: Mapping[str, Any]) -> Mapping[str, Any]:
    """Apply :func:`to_sql_param` to every value of a record."""
    if _PLAIN_TYPES.issuperset(map(type, record.values())):
        return record
    return {name: to_sql_param(value) for name, value in record.items()}


def to_mssql_value(value: Any) -> Any:
    """Like :func:`to_sql_param`, for SQL Server.

    pyodbc drops the offset of times such as ``10:30+02:00``, which would then
    mean another moment. They are therefore sent in UTC.
    """
    if isinstance(value, datetime) and value.tzinfo is not None:
        return value.astimezone(timezone.utc).replace(tzinfo=None)
    return to_sql_param(value)


def to_mssql_param(value: Any) -> Any:
    """Like :func:`to_mssql_value`, for statements that are not sent in blocks.

    pyodbc then drops the fractional seconds of ``time`` parameters, so they are
    sent as text. SQL Server converts the text exactly.
    """
    return value.isoformat() if isinstance(value, time) else to_mssql_value(value)


# ---------------------------------------------------------------------------
# Coercion
# ---------------------------------------------------------------------------

_TRUE_WORDS = frozenset({"true", "t", "1", "yes", "y", "on"})
_FALSE_WORDS = frozenset({"false", "f", "0", "no", "n", "off", ""})

#: Native types that store binary floating point rather than exact decimals.
_FLOAT_TYPES = (
    frozenset({"float", "double", "real", "double precision", "float4", "float8"}) | _OPENSEARCH_DECIMAL_TYPES
)

#: Native types that store an instant together with its UTC offset.
_TIMEZONE_TYPES = frozenset({"timestamp with time zone", "timestamptz", "datetimeoffset"})
_TIME_TYPES = frozenset({"time", "time without time zone", "time with time zone"})


def _native_name(native_type: str | None) -> str:
    return (native_type or "").partition("(")[0].strip().lower()


def _coerce_to_integer(value: Any, native: str, backend: str) -> Any:
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, (float, Decimal)):
        # Never drop a fraction silently; the destination reports the mismatch.
        return int(value) if math.isfinite(value) and value == int(value) else value
    if isinstance(value, str):
        try:
            return int(value.strip())
        except ValueError:
            return value
    return value


def _coerce_to_decimal(value: Any, native: str, backend: str) -> Any:
    try:
        if native in _FLOAT_TYPES or backend == "opensearch":
            return float(value) if isinstance(value, (bool, int, float, Decimal, str)) else value
        if isinstance(value, bool):
            return int(value)
        # Exact types: go through Decimal, because float would lose digits.
        return Decimal(value.strip()) if isinstance(value, str) else value
    except (ValueError, OverflowError, InvalidOperation):
        return value


def _coerce_to_boolean(value: Any, native: str, backend: str) -> Any:
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float, Decimal)):
        return bool(value) if value in (0, 1) else value
    if isinstance(value, str):
        word = value.strip().lower()
        return True if word in _TRUE_WORDS else False if word in _FALSE_WORDS else value
    if value in (b"\x00", b"\x01"):  # MySQL returns BIT(1) as bytes.
        return value == b"\x01"
    return value


def _coerce_to_string(value: Any, native: str, backend: str) -> Any:
    if isinstance(value, Enum):
        value = value.value
    if isinstance(value, str):
        return value
    if native and native not in _SQL_STRING_TYPES and native not in _OPENSEARCH_STRING_TYPES:
        # "string" is also the fallback for types multids does not know, such as
        # arrays, intervals and UUIDs. The driver handles those values better.
        return value
    if isinstance(value, (bytes, bytearray, memoryview)):
        try:
            return bytes(value).decode("utf-8")
        except UnicodeDecodeError:
            return value
    if isinstance(value, (dict, list)):
        return dump_json(value)
    return str(value)


def _parse_temporal(value: str, native: str) -> Any:
    try:
        if native in _TIME_TYPES:
            return time.fromisoformat(value.strip())
        return datetime.fromisoformat(value.strip())
    except ValueError:
        return value


def _coerce_to_datetime(value: Any, native: str, backend: str) -> Any:  # noqa: C901
    if backend == "opensearch":
        return value.isoformat() if isinstance(value, (date, time)) else value
    if native == "year":
        return value
    if isinstance(value, str):
        value = _parse_temporal(value, native)
    if native in _TIME_TYPES:
        if isinstance(value, timedelta) and timedelta(0) <= value < timedelta(days=1):
            return (datetime.min + value).time()  # MySQL returns TIME as timedelta.
        return value
    if native == "date":
        return value.date() if isinstance(value, datetime) and value.time() == time(0) else value
    if isinstance(value, date) and not isinstance(value, datetime):
        value = datetime(value.year, value.month, value.day)
    if isinstance(value, datetime) and native:
        # Values without an offset are taken as UTC, so the result does not depend on the local time zone.
        if native in _TIMEZONE_TYPES:
            return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc).replace(tzinfo=None) if value.tzinfo else value
    return value


def _coerce_to_json(value: Any, native: str, backend: str) -> Any:
    if isinstance(value, str) and backend == "opensearch":
        # SQL drivers return JSON columns as text; OpenSearch needs the object.
        try:
            return json.loads(value)
        except ValueError:
            return value
    return value


def _coerce_to_bytes(value: Any, native: str, backend: str) -> Any:
    data = bytes(value) if isinstance(value, (bytes, bytearray, memoryview)) else str(value).encode("utf-8")
    if backend == "opensearch":
        # A string is expected to be Base64 already.
        return value if isinstance(value, str) else base64.b64encode(data).decode("ascii")
    return data


_COERCERS: dict[str, Callable[[Any, str, str], Any]] = {
    "integer": _coerce_to_integer,
    "decimal": _coerce_to_decimal,
    "boolean": _coerce_to_boolean,
    "string": _coerce_to_string,
    "datetime": _coerce_to_datetime,
    "json": _coerce_to_json,
    "bytes": _coerce_to_bytes,
}


def _coerce_value(multids_type: str, value: Any, *, native_type: str | None = None, backend: str = "") -> Any:
    """Coerce a single value to the given multids type.

    ``native_type`` and ``backend`` describe the destination column more exactly.
    Returns the value unchanged if it already matches or cannot be converted
    without losing data. Never raises.
    """
    if value is None:
        return None
    if backend == "opensearch" and multids_type == "string":
        # Text fields accept numbers and lists; a list must not become one text.
        return value
    coercer = _COERCERS.get(multids_type)
    if coercer is None:
        return value
    return coercer(value, _native_name(native_type), backend)


def coerce_record(
    schema: SchemaDescription,
    record: Mapping[str, Any],
) -> dict[str, Any]:
    """Coerce ``record`` values to match ``schema`` field types.

    Returns a new dict with coerced values. Fields not in the schema are
    passed through unchanged. Coercion never raises; values that cannot be
    coerced are returned as-is.

    Args:
        schema: Discovered schema describing target field types.
        record: Record mapping to coerce.

    Returns:
        A new dict with coerced values.
    """
    if not schema.fields:
        return dict(record)

    coerced: dict[str, Any] = {}
    fields = {f.name: f for f in schema.fields}
    for key, value in record.items():
        field = fields.get(key)
        if field is not None:
            value = _coerce_value(field.multids_type, value, native_type=field.type, backend=schema.backend)
        coerced[key] = value
    return coerced


# ---------------------------------------------------------------------------
# Convenience: discover + coerce in one step
# ---------------------------------------------------------------------------


def coerce_record_for_target(
    schema: SchemaDescription,
    record: Mapping[str, Any],
    *,
    validate: bool = False,
) -> dict[str, Any]:
    """Coerce ``record`` for ``schema``, optionally validating first.

    If ``validate`` is true and validation fails, raises ``ValueError`` with
    the collected error messages. Otherwise returns the coerced record.
    """
    if validate:
        errors = validate_record(schema, record)
        if errors:
            raise ValueError("; ".join(errors))
    return coerce_record(schema, record)

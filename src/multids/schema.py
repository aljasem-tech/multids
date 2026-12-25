"""Backend-agnostic schema type mapping and record coercion.

Provides canonical functions for mapping backend-native data types to
normalized multids types, plus helpers to validate and coerce records
against a discovered :class:`~multids.contracts.SchemaDescription`.

All connectors delegate to these functions so type mapping stays consistent
across backends instead of being re-implemented per connector.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable, Iterable, Mapping

from .contracts import SchemaDescription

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
        "date",
        "time",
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


def split_table_name(target: str, default_schema: str | None = None) -> tuple[str | None, str]:
    """Split ``schema.table`` into its parts, using ``default_schema`` when unqualified."""
    schema, _, table = target.rpartition(".")
    return (schema or default_schema), table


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
# Coercion
# ---------------------------------------------------------------------------


def _coerce_to_integer(value: Any) -> Any:
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value)
    if isinstance(value, str):
        try:
            return int(value.strip())
        except (ValueError, TypeError):
            return value
    return value


def _coerce_to_decimal(value: Any) -> Any:
    if isinstance(value, bool):
        return float(value)
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        try:
            return float(value.strip())
        except (ValueError, TypeError):
            return value
    return value


def _coerce_to_boolean(value: Any) -> Any:
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(value)
    if isinstance(value, str):
        return value.strip().lower() in ("true", "1", "yes", "on")
    return value


def _coerce_to_string(value: Any) -> Any:
    if isinstance(value, str):
        return value
    return str(value)


def _coerce_to_datetime(value: Any) -> Any:
    if isinstance(value, str):
        return value
    return str(value)


def _coerce_to_json(value: Any) -> Any:
    if isinstance(value, (dict, list, str, int, float, bool)) or value is None:
        return value
    return str(value)


def _coerce_to_bytes(value: Any) -> Any:
    if isinstance(value, (bytes, bytearray)):
        return bytes(value)
    if isinstance(value, str):
        return value.encode("utf-8")
    return bytes(str(value), "utf-8")


_COERCERS: dict[str, Callable[[Any], Any]] = {
    "integer": _coerce_to_integer,
    "decimal": _coerce_to_decimal,
    "boolean": _coerce_to_boolean,
    "string": _coerce_to_string,
    "datetime": _coerce_to_datetime,
    "json": _coerce_to_json,
    "bytes": _coerce_to_bytes,
}


def _coerce_value(multids_type: str, value: Any) -> Any:
    """Coerce a single value to the given multids type.

    Returns the value unchanged if it already matches or cannot be coerced.
    Never raises; coercion failures fall back to the original value.
    """
    if value is None:
        return None
    coercer = _COERCERS.get(multids_type)
    if coercer is None:
        return value
    return coercer(value)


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
    type_by_field = {f.name: f.multids_type for f in schema.fields}
    for key, value in record.items():
        multids_type = type_by_field.get(key)
        if multids_type is not None:
            coerced[key] = _coerce_value(multids_type, value)
        else:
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

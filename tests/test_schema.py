"""Tests for the shared schema type mapping and coercion module."""

from __future__ import annotations

from decimal import Decimal
from typing import Any

import pytest

from multids.contracts import BulkWriteResult, SchemaDescription, SchemaField
from multids.schema import (
    PERMISSIVE,
    STRICT,
    TypeConverter,
    coerce_record,
    coerce_record_for_target,
    convert_type,
    map_opensearch_type,
    map_sql_type,
    validate_record,
    validate_records,
)
from multids.workflows import transfer

# ---------------------------------------------------------------------------
# map_sql_type
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "native,expected",
    [
        # integer
        ("int", "integer"),
        ("integer", "integer"),
        ("bigint", "integer"),
        ("smallint", "integer"),
        ("tinyint", "integer"),
        ("mediumint", "integer"),
        ("int2", "integer"),
        ("int4", "integer"),
        ("int8", "integer"),
        # decimal
        ("decimal", "decimal"),
        ("numeric", "decimal"),
        ("float", "decimal"),
        ("double", "decimal"),
        ("real", "decimal"),
        ("double precision", "decimal"),
        ("float4", "decimal"),
        ("float8", "decimal"),
        ("money", "decimal"),
        ("smallmoney", "decimal"),
        # string
        ("char", "string"),
        ("varchar", "string"),
        ("text", "string"),
        ("longtext", "string"),
        ("nvarchar", "string"),
        ("nchar", "string"),
        ("character", "string"),
        ("character varying", "string"),
        ("name", "string"),
        ("ntext", "string"),
        # datetime
        ("datetime", "datetime"),
        ("datetime2", "datetime"),
        ("timestamp", "datetime"),
        ("date", "datetime"),
        ("time", "datetime"),
        ("year", "datetime"),
        ("timestamp without time zone", "datetime"),
        ("timestamp with time zone", "datetime"),
        ("smalldatetime", "datetime"),
        # boolean
        ("boolean", "boolean"),
        ("bool", "boolean"),
        ("bit", "boolean"),
        ("tinyint(1)", "boolean"),
        # json
        ("json", "json"),
        ("jsonb", "json"),
        # bytes
        ("blob", "bytes"),
        ("bytea", "bytes"),
        ("binary", "bytes"),
        ("varbinary", "bytes"),
        ("image", "bytes"),
        # parameterized types
        ("varchar(255)", "string"),
        ("decimal(10,2)", "decimal"),
        # unknown / empty
        (None, "string"),
        ("", "string"),
        ("unknown_type", "string"),
        ("uuid", "string"),
    ],
)
def test_map_sql_type(native, expected):
    assert map_sql_type(native) == expected


# ---------------------------------------------------------------------------
# map_opensearch_type
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "native,expected",
    [
        # integer
        ("integer", "integer"),
        ("long", "integer"),
        ("short", "integer"),
        ("byte", "integer"),
        # decimal
        ("float", "decimal"),
        ("double", "decimal"),
        ("half_float", "decimal"),
        ("scaled_float", "decimal"),
        # string
        ("keyword", "string"),
        ("text", "string"),
        ("string", "string"),
        # datetime
        ("date", "datetime"),
        ("date_nanos", "datetime"),
        # boolean
        ("boolean", "boolean"),
        # json
        ("object", "json"),
        ("nested", "json"),
        # bytes
        ("binary", "bytes"),
        # unknown / empty
        (None, "string"),
        ("", "string"),
        ("ip", "string"),
        ("geo_point", "string"),
    ],
)
def test_map_opensearch_type(native, expected):
    assert map_opensearch_type(native) == expected


# ---------------------------------------------------------------------------
# SchemaDescription / SchemaField round-trip
# ---------------------------------------------------------------------------


def test_schema_field_and_description_immutable():
    field = SchemaField(name="id", type="integer", multids_type="integer", nullable=False, primary_key=True)
    with pytest.raises(AttributeError):
        field.name = "other"  # type: ignore[misc]

    schema = SchemaDescription(target="users", backend="postgres", fields=(field,))
    with pytest.raises(AttributeError):
        schema.target = "other"  # type: ignore[misc]


# ---------------------------------------------------------------------------
# validate_record
# ---------------------------------------------------------------------------


def test_validate_record_empty_schema_passes():
    schema = SchemaDescription(target="t", backend="local", fields=())
    assert validate_record(schema, {"anything": 1}) == []


def test_validate_record_missing_required_field():
    schema = SchemaDescription(
        target="t",
        backend="postgres",
        fields=(
            SchemaField(name="id", type="integer", multids_type="integer", nullable=False),
            SchemaField(name="name", type="varchar", multids_type="string", nullable=True),
        ),
    )
    errors = validate_record(schema, {"name": "a"})
    assert any("missing required field 'id'" in e for e in errors)


def test_validate_record_present_required_passes():
    schema = SchemaDescription(
        target="t",
        backend="postgres",
        fields=(
            SchemaField(name="id", type="integer", multids_type="integer", nullable=False),
            SchemaField(name="name", type="varchar", multids_type="string", nullable=True),
        ),
    )
    assert validate_record(schema, {"id": 1, "name": "a"}) == []


def test_validate_record_unknown_field():
    schema = SchemaDescription(
        target="t",
        backend="postgres",
        fields=(SchemaField(name="id", type="integer", multids_type="integer", nullable=False),),
    )
    errors = validate_record(schema, {"id": 1, "extra": "x"})
    assert any("unknown field 'extra'" in e for e in errors)


def test_validate_record_nullable_missing_ok():
    schema = SchemaDescription(
        target="t",
        backend="postgres",
        fields=(
            SchemaField(name="id", type="integer", multids_type="integer", nullable=False),
            SchemaField(name="nick", type="varchar", multids_type="string", nullable=True),
        ),
    )
    assert validate_record(schema, {"id": 1}) == []


# ---------------------------------------------------------------------------
# coerce_record
# ---------------------------------------------------------------------------


def test_coerce_record_empty_schema_passthrough():
    schema = SchemaDescription(target="t", backend="local", fields=())
    record = {"anything": 1, "extra": "x"}
    assert coerce_record(schema, record) == record


def test_coerce_record_integer():
    schema = SchemaDescription(
        target="t",
        backend="postgres",
        fields=(SchemaField(name="n", type="int", multids_type="integer", nullable=True),),
    )
    assert coerce_record(schema, {"n": "42"}) == {"n": 42}
    assert coerce_record(schema, {"n": 3.0}) == {"n": 3}
    # A fraction is never dropped silently.
    assert coerce_record(schema, {"n": 3.7}) == {"n": 3.7}
    assert coerce_record(schema, {"n": True}) == {"n": 1}


def test_coerce_record_decimal():
    schema = SchemaDescription(
        target="t",
        backend="postgres",
        fields=(SchemaField(name="d", type="numeric", multids_type="decimal", nullable=True),),
    )
    assert coerce_record(schema, {"d": "3.14"}) == {"d": Decimal("3.14")}
    assert coerce_record(schema, {"d": 7}) == {"d": 7.0}


def test_coerce_record_boolean():
    schema = SchemaDescription(
        target="t",
        backend="postgres",
        fields=(SchemaField(name="b", type="bool", multids_type="boolean", nullable=True),),
    )
    assert coerce_record(schema, {"b": "true"}) == {"b": True}
    assert coerce_record(schema, {"b": 1}) == {"b": True}


def test_coerce_record_string():
    schema = SchemaDescription(
        target="t",
        backend="postgres",
        fields=(SchemaField(name="s", type="varchar", multids_type="string", nullable=True),),
    )
    assert coerce_record(schema, {"s": 123}) == {"s": "123"}
    assert coerce_record(schema, {"s": "hello"}) == {"s": "hello"}


def test_coerce_record_passthrough_unknown_field():
    schema = SchemaDescription(
        target="t",
        backend="postgres",
        fields=(SchemaField(name="id", type="integer", multids_type="integer", nullable=True),),
    )
    assert coerce_record(schema, {"id": 1, "extra": "keep"}) == {"id": 1, "extra": "keep"}


def test_coerce_record_none_value():
    schema = SchemaDescription(
        target="t",
        backend="postgres",
        fields=(SchemaField(name="n", type="int", multids_type="integer", nullable=True),),
    )
    assert coerce_record(schema, {"n": None}) == {"n": None}


# ---------------------------------------------------------------------------
# coerce_record_for_target
# ---------------------------------------------------------------------------


def test_coerce_record_for_target_without_validate():
    schema = SchemaDescription(
        target="t",
        backend="postgres",
        fields=(SchemaField(name="id", type="int", multids_type="integer", nullable=True),),
    )
    assert coerce_record_for_target(schema, {"id": "7"}) == {"id": 7}


def test_coerce_record_for_target_with_validate_passes():
    schema = SchemaDescription(
        target="t",
        backend="postgres",
        fields=(SchemaField(name="id", type="int", multids_type="integer", nullable=False),),
    )
    assert coerce_record_for_target(schema, {"id": "7"}, validate=True) == {"id": 7}


def test_coerce_record_for_target_with_validate_fails():
    schema = SchemaDescription(
        target="t",
        backend="postgres",
        fields=(SchemaField(name="id", type="int", multids_type="integer", nullable=False),),
    )
    with pytest.raises(ValueError, match="missing required field"):
        coerce_record_for_target(schema, {}, validate=True)


# ---------------------------------------------------------------------------
# TypeConverter
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "backend,multids_type,expected_native",
    [
        # PostgreSQL
        ("postgres", "integer", "INTEGER"),
        ("postgres", "decimal", "NUMERIC"),
        ("postgres", "string", "TEXT"),
        ("postgres", "datetime", "TIMESTAMP"),
        ("postgres", "boolean", "BOOLEAN"),
        ("postgres", "json", "JSONB"),
        ("postgres", "bytes", "BYTEA"),
        # MySQL
        ("mysql", "integer", "INT"),
        ("mysql", "decimal", "DECIMAL"),
        ("mysql", "string", "TEXT"),
        ("mysql", "datetime", "DATETIME"),
        ("mysql", "boolean", "TINYINT(1)"),
        ("mysql", "json", "JSON"),
        ("mysql", "bytes", "BLOB"),
        # SQL Server
        ("mssql", "integer", "INT"),
        ("mssql", "decimal", "DECIMAL"),
        ("mssql", "string", "NVARCHAR(MAX)"),
        ("mssql", "datetime", "DATETIME2"),
        ("mssql", "boolean", "BIT"),
        ("mssql", "json", "NVARCHAR(MAX)"),
        ("mssql", "bytes", "VARBINARY(MAX)"),
        # SQLite
        ("sqlite", "integer", "INTEGER"),
        ("sqlite", "decimal", "REAL"),
        ("sqlite", "string", "TEXT"),
        ("sqlite", "datetime", "TEXT"),
        ("sqlite", "boolean", "INTEGER"),
        ("sqlite", "json", "TEXT"),
        ("sqlite", "bytes", "BLOB"),
        # OpenSearch
        ("opensearch", "integer", "long"),
        ("opensearch", "decimal", "double"),
        ("opensearch", "string", "text"),
        ("opensearch", "datetime", "date"),
        ("opensearch", "boolean", "boolean"),
        ("opensearch", "json", "object"),
        ("opensearch", "bytes", "binary"),
    ],
)
def test_type_converter_to_native(backend, multids_type, expected_native):
    converter = TypeConverter(backend)
    assert converter.to_native(multids_type) == expected_native


def test_type_converter_invalid_multids_type():
    converter = TypeConverter("postgres")
    with pytest.raises(ValueError, match="unknown multids type"):
        converter.to_native("invalid_type")


def test_type_converter_unsupported_backend():
    converter = TypeConverter("unknown_backend")
    with pytest.raises(ValueError, match="unsupported backend"):
        converter.to_native("integer")


@pytest.mark.parametrize(
    "backend,native,expected_multids",
    [
        # PostgreSQL native → multids
        ("postgres", "int4", "integer"),
        ("postgres", "int8", "integer"),
        ("postgres", "numeric", "decimal"),
        ("postgres", "text", "string"),
        ("postgres", "timestamp", "datetime"),
        ("postgres", "bool", "boolean"),
        ("postgres", "jsonb", "json"),
        ("postgres", "bytea", "bytes"),
        # MySQL native → multids
        ("mysql", "int", "integer"),
        ("mysql", "decimal(10,2)", "decimal"),
        ("mysql", "varchar(255)", "string"),
        ("mysql", "datetime", "datetime"),
        ("mysql", "tinyint(1)", "boolean"),
        ("mysql", "json", "json"),
        ("mysql", "blob", "bytes"),
        # OpenSearch native → multids
        ("opensearch", "long", "integer"),
        ("opensearch", "double", "decimal"),
        ("opensearch", "keyword", "string"),
        ("opensearch", "date", "datetime"),
        ("opensearch", "boolean", "boolean"),
        ("opensearch", "object", "json"),
        ("opensearch", "binary", "bytes"),
    ],
)
def test_type_converter_to_multids(backend, native, expected_multids):
    converter = TypeConverter(backend)
    assert converter.to_multids(native) == expected_multids


def test_type_converter_empty_type_defaults_to_string():
    converter = TypeConverter("postgres")
    assert converter.to_multids(None) == "string"
    assert converter.to_multids("") == "string"


# ---------------------------------------------------------------------------
# convert_type (cross-backend)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "source_type,source_backend,dest_backend,expected",
    [
        # MySQL DATETIME → PostgreSQL TIMESTAMP
        ("DATETIME", "mysql", "postgres", "TIMESTAMP"),
        # PostgreSQL TIMESTAMP → MySQL DATETIME
        ("TIMESTAMP", "postgres", "mysql", "DATETIME"),
        # MySQL INT → PostgreSQL INTEGER
        ("INT", "mysql", "postgres", "INTEGER"),
        # PostgreSQL TEXT → OpenSearch text
        ("TEXT", "postgres", "opensearch", "text"),
        # OpenSearch long → MySQL INT
        ("long", "opensearch", "mysql", "INT"),
        # Unknown type defaults to string → backend string type
        ("unknown_type", "mysql", "postgres", "TEXT"),
    ],
)
def test_convert_type(source_type, source_backend, dest_backend, expected):
    assert convert_type(source_type, source_backend, dest_backend) == expected


# ---------------------------------------------------------------------------
# validate_record / validate_records
# ---------------------------------------------------------------------------


def test_validate_record_missing_required():
    schema = SchemaDescription(
        target="t",
        backend="postgres",
        fields=(
            SchemaField(name="id", type="int", multids_type="integer", nullable=False),
            SchemaField(name="name", type="varchar", multids_type="string", nullable=True),
        ),
    )
    errors = validate_record(schema, {"name": "a"})
    assert any("missing required field 'id'" in e for e in errors)


def test_validate_record_valid():
    schema = SchemaDescription(
        target="t",
        backend="postgres",
        fields=(
            SchemaField(name="id", type="int", multids_type="integer", nullable=False),
            SchemaField(name="name", type="varchar", multids_type="string", nullable=True),
        ),
    )
    assert validate_record(schema, {"id": 1, "name": "a"}) == []


def test_validate_records_permissive_collects_errors():
    schema = SchemaDescription(
        target="t",
        backend="postgres",
        fields=(SchemaField(name="id", type="int", multids_type="integer", nullable=False),),
    )
    records: list[dict[str, Any]] = [{"id": 1}, {}, {}]
    result = validate_records(schema, records, mode=PERMISSIVE)
    assert result.valid is False
    assert result.records_validated == 3
    assert len(result.errors) == 2  # two records missing 'id'


def test_validate_records_strict_stops_on_first_error():
    schema = SchemaDescription(
        target="t",
        backend="postgres",
        fields=(SchemaField(name="id", type="int", multids_type="integer", nullable=False),),
    )
    records: list[dict[str, Any]] = [{}, {}, {"id": 3}]
    result = validate_records(schema, records, mode=STRICT)
    assert result.valid is False
    assert result.records_validated == 1  # stops at first error
    assert len(result.errors) == 1


def test_validate_records_all_valid():
    schema = SchemaDescription(
        target="t",
        backend="postgres",
        fields=(SchemaField(name="id", type="int", multids_type="integer", nullable=False),),
    )
    records = [{"id": 1}, {"id": 2}]
    result = validate_records(schema, records, mode=STRICT)
    assert result.valid is True
    assert result.errors == []
    assert result.records_validated == 2


# ---------------------------------------------------------------------------
# transfer() with field_types and validation_mode
# ---------------------------------------------------------------------------


class SchemaSource:
    """Source connector with discover_schema support."""

    def __init__(self, records):
        self.records = records

    async def read(self, target=None, **kwargs):
        for record in self.records:
            yield record

    async def discover_schema(self, target, **params):
        return SchemaDescription(
            target=target,
            backend="test",
            fields=(
                SchemaField(name="src_id", type="int", multids_type="integer", nullable=False),
                SchemaField(name="src_name", type="varchar", multids_type="string", nullable=True),
                SchemaField(name="src_score", type="float", multids_type="decimal", nullable=True),
            ),
        )


class SchemaDestination:
    """Destination connector with discover_schema and bulk_write support."""

    def __init__(self):
        self.written = []
        self.targets = []

    async def bulk_write(self, target, records, **kwargs):
        self.targets.append(target)
        self.written.extend(records)
        return BulkWriteResult(items_written=len(records))

    async def discover_schema(self, target, **params):
        return SchemaDescription(
            target=target,
            backend="test",
            fields=(
                SchemaField(name="dst_id", type="int", multids_type="integer", nullable=False),
                SchemaField(name="dst_name", type="varchar", multids_type="string", nullable=True),
                SchemaField(name="dst_score", type="float", multids_type="decimal", nullable=True),
            ),
        )


@pytest.mark.asyncio
async def test_transfer_field_types_override():
    """field_types overrides auto-discovered types for specific fields."""
    source = SchemaSource([{"src_id": "42", "src_name": "a"}])
    destination = SchemaDestination()

    result = await transfer(
        source,
        destination,
        source_target="src",
        destination_target="dst",
        schema_mapping={"src_id": "dst_id", "src_name": "dst_name"},
        field_types={"dst_id": "integer", "dst_name": "string"},
        auto_convert=True,
        batch_size=1,
    )

    assert result.records_copied == 1
    assert destination.written == [{"dst_id": 42, "dst_name": "a"}]


@pytest.mark.asyncio
async def test_transfer_field_types_with_auto_convert():
    """field_types works together with auto_convert for coercion."""
    source = SchemaSource([{"dst_id": "7", "dst_score": "3.14"}])
    destination = SchemaDestination()

    result = await transfer(
        source,
        destination,
        source_target="src",
        destination_target="dst",
        field_types={"dst_score": "decimal"},
        auto_convert=True,
        batch_size=1,
    )

    assert result.records_copied == 1
    written = destination.written[0]
    assert written["dst_id"] == 7
    assert written["dst_score"] == 3.14


@pytest.mark.asyncio
async def test_transfer_validation_mode_strict_raises():
    """strict validation_mode raises ValueError on missing required field."""
    source = SchemaSource([{"src_id": 1}])  # src_id maps to dst_name, leaving required dst_id missing
    destination = SchemaDestination()

    with pytest.raises(ValueError, match="missing required field"):
        await transfer(
            source,
            destination,
            source_target="src",
            destination_target="dst",
            validation_mode="strict",
            schema_mapping={"src_id": "dst_name"},  # dst_id is required but not mapped
            auto_convert=True,
            batch_size=1,
        )


@pytest.mark.asyncio
async def test_transfer_validation_mode_permissive_continues():
    """permissive validation_mode (default) does not raise on validation errors."""
    source = SchemaSource([{"src_id": 1}, {"src_id": 2}])
    destination = SchemaDestination()

    result = await transfer(
        source,
        destination,
        source_target="src",
        destination_target="dst",
        validation_mode="permissive",
        schema_mapping={"src_id": "dst_name"},  # dst_id is required but missing
        auto_convert=False,
        batch_size=1,
    )

    # Records are still written (permissive mode doesn't block)
    assert result.records_copied == 2


@pytest.mark.asyncio
async def test_transfer_invalid_validation_mode():
    """Invalid validation_mode raises ValueError."""
    source = SchemaSource([{"src_id": 1}])
    destination = SchemaDestination()

    with pytest.raises(ValueError, match="invalid validation_mode"):
        await transfer(
            source,
            destination,
            source_target="src",
            destination_target="dst",
            validation_mode="invalid",
            auto_convert=False,
            batch_size=1,
        )


# ---------------------------------------------------------------------------
# convert_type import check
# ---------------------------------------------------------------------------


def test_convert_type_is_callable():
    from multids.schema import convert_type

    assert callable(convert_type)

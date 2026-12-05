"""Tests for the shared schema type mapping and coercion module."""

from __future__ import annotations

import pytest

from multids.contracts import SchemaDescription, SchemaField
from multids.schema import (
    coerce_record,
    coerce_record_for_target,
    map_opensearch_type,
    map_sql_type,
    validate_record,
)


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
        field.name = "other"

    schema = SchemaDescription(target="users", backend="postgres", fields=(field,))
    with pytest.raises(AttributeError):
        schema.target = "other"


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
        fields=(
            SchemaField(name="id", type="integer", multids_type="integer", nullable=False),
        ),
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
    assert coerce_record(schema, {"n": 3.7}) == {"n": 3}
    assert coerce_record(schema, {"n": True}) == {"n": 1}


def test_coerce_record_decimal():
    schema = SchemaDescription(
        target="t",
        backend="postgres",
        fields=(SchemaField(name="d", type="numeric", multids_type="decimal", nullable=True),),
    )
    assert coerce_record(schema, {"d": "3.14"}) == {"d": 3.14}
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

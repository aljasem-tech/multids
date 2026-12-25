"""Contract-conformance tests for every built-in connector (Phase 1).

These tests verify that each connector exposes the capability protocols it is
expected to satisfy. They use ``issubclass`` against the runtime-checkable
protocols, so they do not require live services or optional drivers.
"""

import inspect

import pytest

from multids.connectors.athena import AthenaConnector
from multids.connectors.azure_blob import AzureBlobConnector
from multids.connectors.gcs import GCSConnector
from multids.connectors.local import LocalConnector
from multids.connectors.mssql import MSSQLConnector
from multids.connectors.opensearch import OpenSearchConnector
from multids.connectors.postgres import PostgreSQLConnector
from multids.connectors.redis import RedisConnector
from multids.connectors.s3 import S3Connector
from multids.connectors.sql import MySQLConnector, SQLConnectorBase
from multids.connectors.sync.athena import SyncAthenaConnector
from multids.connectors.sync.azure_blob import SyncAzureBlobConnector
from multids.connectors.sync.gcs import SyncGCSConnector
from multids.connectors.sync.local import SyncLocalConnector
from multids.connectors.sync.mssql import SyncMSSQLConnector
from multids.connectors.sync.opensearch import SyncOpenSearchConnector
from multids.connectors.sync.postgres import SyncPostgreSQLConnector
from multids.connectors.sync.redis import SyncRedisConnector
from multids.connectors.sync.s3 import SyncS3Connector
from multids.connectors.sync.sql import SyncMySQLConnector, SyncSQLConnectorBase
from multids.contracts import (
    AsyncObjectStorage,
    AsyncRecordReader,
    AsyncRecordWriter,
    BulkWriteResult,
    Capabilities,
    ObjectRef,
    PoolConfig,
    PoolStats,
    SchemaDescription,
    SchemaField,
    SyncObjectStorage,
    SyncRecordReader,
    SyncRecordWriter,
    WriteResult,
)
from multids.errors import ConnectorDependencyError

ASYNC_OBJECT_STORAGE = [LocalConnector, S3Connector, AzureBlobConnector, GCSConnector, RedisConnector]
SYNC_OBJECT_STORAGE = [
    SyncLocalConnector,
    SyncS3Connector,
    SyncAzureBlobConnector,
    SyncGCSConnector,
    SyncRedisConnector,
]

ASYNC_RECORD_READERS = [AthenaConnector, MSSQLConnector, OpenSearchConnector, SQLConnectorBase, MySQLConnector]
ASYNC_RECORD_WRITERS = [MSSQLConnector, OpenSearchConnector, SQLConnectorBase, MySQLConnector]

SYNC_RECORD_READERS = [
    SyncAthenaConnector,
    SyncMSSQLConnector,
    SyncMySQLConnector,
    SyncSQLConnectorBase,
]
SYNC_RECORD_WRITERS = [SyncMSSQLConnector, SyncMySQLConnector, SyncSQLConnectorBase]


@pytest.mark.parametrize("connector_cls", ASYNC_OBJECT_STORAGE)
def test_async_object_storage_conformance(connector_cls):
    assert issubclass(connector_cls, AsyncObjectStorage)


@pytest.mark.parametrize("connector_cls", SYNC_OBJECT_STORAGE)
def test_sync_object_storage_conformance(connector_cls):
    assert issubclass(connector_cls, SyncObjectStorage)


@pytest.mark.parametrize("connector_cls", ASYNC_RECORD_READERS)
def test_async_record_reader_conformance(connector_cls):
    assert issubclass(connector_cls, AsyncRecordReader)


@pytest.mark.parametrize("connector_cls", ASYNC_RECORD_WRITERS)
def test_async_record_writer_conformance(connector_cls):
    assert issubclass(connector_cls, AsyncRecordWriter)


@pytest.mark.parametrize("connector_cls", SYNC_RECORD_READERS)
def test_sync_record_reader_conformance(connector_cls):
    assert issubclass(connector_cls, SyncRecordReader)


@pytest.mark.parametrize("connector_cls", SYNC_RECORD_WRITERS)
def test_sync_record_writer_conformance(connector_cls):
    assert issubclass(connector_cls, SyncRecordWriter)


@pytest.mark.asyncio
async def test_local_object_storage_roundtrip(tmp_path):
    """Exercise the full AsyncObjectStorage contract end-to-end on local files."""
    connector = LocalConnector(str(tmp_path))

    write = await connector.write_object(ObjectRef("a.txt"), b"hi")
    assert write.bytes_written == 2

    page = await connector.list_object_page(page_size=10)
    assert [item.key for item in page.items] == ["a.txt"]

    assert await connector.read_object(ObjectRef("a.txt")) == b"hi"

    deleted = await connector.delete_object_ref(ObjectRef("a.txt"))
    assert deleted.items_written == 1


def test_sync_local_object_storage_roundtrip(tmp_path):
    """Exercise the full SyncObjectStorage contract end-to-end on local files."""
    connector = SyncLocalConnector(str(tmp_path))

    write = connector.write_object(ObjectRef("a.txt"), b"hi")
    assert write.bytes_written == 2

    page = connector.list_object_page(page_size=10)
    assert [item.key for item in page.items] == ["a.txt"]

    assert connector.read_object(ObjectRef("a.txt")) == b"hi"

    deleted = connector.delete_object_ref(ObjectRef("a.txt"))
    assert deleted.items_written == 1


@pytest.mark.asyncio
async def test_async_close_is_idempotent():
    connector = LocalConnector()
    await connector.close()
    await connector.close()


def test_sync_close_is_idempotent():
    connector = SyncLocalConnector()
    connector.close()
    connector.close()


@pytest.mark.asyncio
async def test_opensearch_close_is_idempotent():
    from unittest.mock import AsyncMock

    connector = OpenSearchConnector("http://localhost:9200")
    connector._client = AsyncMock()
    await connector.close()
    await connector.close()
    assert connector._client is None


# Capability detection tests

EXPECTED_CAPABILITIES = {
    LocalConnector: Capabilities(
        read=True, write=True, streaming=True, bulk_write=False, transactions=False, upsert=False
    ),
    SyncLocalConnector: Capabilities(
        read=True, write=True, streaming=True, bulk_write=False, transactions=False, upsert=False
    ),
    S3Connector: Capabilities(
        read=True, write=True, streaming=True, bulk_write=False, transactions=False, upsert=False
    ),
    SyncS3Connector: Capabilities(
        read=True, write=True, streaming=True, bulk_write=False, transactions=False, upsert=False
    ),
    AthenaConnector: Capabilities(
        read=True, write=False, streaming=True, bulk_write=False, transactions=False, upsert=False
    ),
    SyncAthenaConnector: Capabilities(
        read=True, write=False, streaming=True, bulk_write=False, transactions=False, upsert=False
    ),
    OpenSearchConnector: Capabilities(
        read=True, write=True, streaming=True, bulk_write=True, transactions=False, upsert=True
    ),
    SyncOpenSearchConnector: Capabilities(
        read=True, write=True, streaming=True, bulk_write=True, transactions=False, upsert=True
    ),
    SQLConnectorBase: Capabilities(
        read=True, write=True, streaming=True, bulk_write=True, transactions=True, upsert=True
    ),
    MySQLConnector: Capabilities(
        read=True, write=True, streaming=True, bulk_write=True, transactions=True, upsert=True
    ),
    SyncSQLConnectorBase: Capabilities(
        read=True, write=True, streaming=True, bulk_write=True, transactions=True, upsert=True
    ),
    SyncMySQLConnector: Capabilities(
        read=True, write=True, streaming=True, bulk_write=True, transactions=True, upsert=True
    ),
    PostgreSQLConnector: Capabilities(
        read=True, write=True, streaming=True, bulk_write=True, transactions=True, upsert=True
    ),
    SyncPostgreSQLConnector: Capabilities(
        read=True, write=True, streaming=True, bulk_write=True, transactions=True, upsert=True
    ),
    MSSQLConnector: Capabilities(
        read=True, write=True, streaming=True, bulk_write=True, transactions=True, upsert=True
    ),
    SyncMSSQLConnector: Capabilities(
        read=True, write=True, streaming=True, bulk_write=True, transactions=True, upsert=True
    ),
}


def test_capabilities_is_frozen_dataclass():
    """Capabilities should be immutable (frozen dataclass)."""
    caps = Capabilities(read=True, write=False)
    assert caps.read is True
    assert caps.write is False
    assert caps.streaming is False
    assert caps.bulk_write is False
    assert caps.transactions is False
    assert caps.upsert is False
    with pytest.raises(AttributeError):
        caps.read = False  # type: ignore[misc]


def _construct_connector(connector_cls):
    """Construct a connector instance without requiring live services or optional drivers."""
    if connector_cls in (LocalConnector, SyncLocalConnector):
        return connector_cls()
    if connector_cls in (S3Connector, SyncS3Connector):
        return connector_cls()
    if connector_cls in (AthenaConnector, SyncAthenaConnector):
        return connector_cls(region_name="us-east-1")
    if connector_cls in (OpenSearchConnector, SyncOpenSearchConnector):
        return connector_cls("http://localhost:9200")
    if connector_cls in (SQLConnectorBase, SyncSQLConnectorBase, MySQLConnector, SyncMySQLConnector):
        return connector_cls("sqlite:///:memory:")
    if connector_cls in (PostgreSQLConnector, SyncPostgreSQLConnector):
        return connector_cls("postgresql://localhost:5432/db")
    if connector_cls in (MSSQLConnector, SyncMSSQLConnector):
        try:
            return connector_cls()
        except ConnectorDependencyError:
            pytest.skip(f"{connector_cls.__name__} requires optional driver not installed")
    raise AssertionError(f"unexpected connector class: {connector_cls}")


@pytest.mark.parametrize("connector_cls, expected", EXPECTED_CAPABILITIES.items())
def test_connector_capabilities_match_expected(connector_cls, expected):
    """Every connector reports the expected capabilities."""
    connector = _construct_connector(connector_cls)
    assert connector.capabilities == expected


def test_capabilities_are_accessible_without_network():
    """capabilities should be a static property, not require a live connection."""
    connector = LocalConnector()
    caps = connector.capabilities
    assert isinstance(caps, Capabilities)
    assert caps.read is True

    sync_connector = SyncLocalConnector()
    sync_caps = sync_connector.capabilities
    assert isinstance(sync_caps, Capabilities)
    assert sync_caps.read is True


# Schema discovery tests


def test_schema_description_and_field_are_frozen():
    """SchemaDescription and SchemaField are immutable frozen dataclasses."""
    field = SchemaField(name="id", type="integer", multids_type="integer", nullable=False, primary_key=True)
    assert field.name == "id"
    with pytest.raises(AttributeError):
        field.name = "other"  # type: ignore[misc]

    schema = SchemaDescription(target="users", backend="postgres", fields=(field,))
    assert schema.target == "users"
    assert schema.backend == "postgres"
    assert len(schema.fields) == 1
    assert schema.fields[0].multids_type == "integer"
    assert schema.primary_key == ()
    with pytest.raises(AttributeError):
        schema.target = "other"  # type: ignore[misc]


@pytest.mark.asyncio
async def test_local_connector_discover_schema_returns_empty():
    """LocalConnector (object storage) returns an empty schema description."""
    connector = LocalConnector()
    schema = await connector.discover_schema("some_dir")
    assert isinstance(schema, SchemaDescription)
    assert schema.target == "some_dir"
    assert schema.backend == "local"
    assert schema.fields == ()
    assert schema.primary_key == ()


def test_sync_local_connector_discover_schema_returns_empty():
    """SyncLocalConnector (object storage) returns an empty schema description."""
    connector = SyncLocalConnector()
    schema = connector.discover_schema("some_dir")
    assert isinstance(schema, SchemaDescription)
    assert schema.target == "some_dir"
    assert schema.backend == "local"
    assert schema.fields == ()
    assert schema.primary_key == ()


def test_s3_connector_discover_schema_returns_empty():
    """S3Connector (object storage) returns an empty schema description."""
    connector = S3Connector()
    import asyncio

    schema = asyncio.run(connector.discover_schema("some_prefix"))
    assert isinstance(schema, SchemaDescription)
    assert schema.target == "some_prefix"
    assert schema.backend == "s3"
    assert schema.fields == ()


def test_sync_s3_connector_discover_schema_returns_empty():
    """SyncS3Connector (object storage) returns an empty schema description."""
    try:
        connector = SyncS3Connector()
    except ConnectorDependencyError:
        pytest.skip("boto3 not installed")
    schema = connector.discover_schema("some_prefix")
    assert isinstance(schema, SchemaDescription)
    assert schema.target == "some_prefix"
    assert schema.backend == "s3"
    assert schema.fields == ()


def test_athena_connector_discover_schema_returns_empty():
    """AthenaConnector returns an empty schema description (schema is query-dependent)."""
    connector = AthenaConnector(region_name="us-east-1")
    import asyncio

    schema = asyncio.run(connector.discover_schema("some_table"))
    assert isinstance(schema, SchemaDescription)
    assert schema.target == "some_table"
    assert schema.backend == "athena"
    assert schema.fields == ()


# Unified read/write API tests


@pytest.mark.asyncio
async def test_local_connector_unified_api(tmp_path):
    """LocalConnector supports the unified read/write/bulk_write/delete/upsert API."""
    connector = LocalConnector(str(tmp_path))

    # write bytes
    result = await connector.write("hello.txt", b"hello world")
    assert isinstance(result, WriteResult)
    assert result.bytes_written == len(b"hello world")

    # read bytes
    data = await connector.read("hello.txt")
    assert data == b"hello world"

    # write str
    result = await connector.write("greeting.txt", "hello there")
    assert isinstance(result, WriteResult)

    # read str-encoded bytes back
    data = await connector.read("greeting.txt")
    assert data == b"hello there"

    # bulk_write
    records = [
        {"key": "a.txt", "data": b"aaaa"},
        {"key": "b.txt", "data": "bbbb"},
        {"key": "c.txt", "data": {"json": "object"}},
    ]
    result = await connector.bulk_write("dir", records)  # type: ignore[arg-type]
    assert isinstance(result, BulkWriteResult)
    assert result.items_written == 3

    # upsert (overwrites existing file)
    result = await connector.upsert("dir", [{"key": "a.txt", "data": b"overwritten"}])
    assert isinstance(result, BulkWriteResult)

    # delete
    result = await connector.delete("dir", "a.txt")
    assert isinstance(result, WriteResult)
    assert result.items_written == 1


def test_sync_local_connector_unified_api(tmp_path):
    """SyncLocalConnector supports the unified read/write/bulk_write/delete/upsert API."""
    connector = SyncLocalConnector(str(tmp_path))

    # write bytes
    result = connector.write("hello.txt", b"hello world")
    assert isinstance(result, WriteResult)

    # read bytes
    data = connector.read("hello.txt")
    assert data == b"hello world"

    # bulk_write
    records = [
        {"key": "a.txt", "data": b"aaaa"},
        {"key": "b.txt", "data": "bbbb"},
    ]
    result = connector.bulk_write("dir", records)  # type: ignore[arg-type]
    assert isinstance(result, BulkWriteResult)
    assert result.items_written == 2

    # upsert (overwrites existing file)
    result = connector.upsert("dir", [{"key": "a.txt", "data": b"overwritten"}])
    assert isinstance(result, BulkWriteResult)

    # delete
    result = connector.delete("dir", "a.txt")
    assert isinstance(result, WriteResult)
    assert result.items_written == 1


def test_s3_connector_requires_bucket():
    """S3Connector unified API requires a bucket parameter."""
    connector = S3Connector()

    with pytest.raises(ValueError, match="bucket is required"):
        import asyncio

        asyncio.run(connector.read("key.txt"))

    with pytest.raises(ValueError, match="bucket is required"):
        import asyncio

        asyncio.run(connector.write("key.txt", b"data"))

    with pytest.raises(ValueError, match="bucket is required"):
        import asyncio

        asyncio.run(connector.bulk_write("dir", [{"key": "a.txt", "data": b"x"}]))


def test_sync_s3_connector_requires_bucket():
    """SyncS3Connector unified API requires a bucket parameter."""
    try:
        connector = SyncS3Connector()
    except ConnectorDependencyError:
        pytest.skip("boto3 not installed")

    with pytest.raises(ValueError, match="bucket is required"):
        connector.read("key.txt")

    with pytest.raises(ValueError, match="bucket is required"):
        connector.write("key.txt", b"data")

    with pytest.raises(ValueError, match="bucket is required"):
        connector.bulk_write("dir", [{"key": "a.txt", "data": b"x"}])


def test_athena_connector_read_only():
    """AthenaConnector is read-only: write/bulk_write/delete/upsert raise NotImplementedError."""
    connector = AthenaConnector(region_name="us-east-1")

    with pytest.raises(NotImplementedError, match="does not support writes"):
        import asyncio

        asyncio.run(connector.write("table", {"x": 1}))

    with pytest.raises(NotImplementedError, match="does not support bulk writes"):
        import asyncio

        asyncio.run(connector.bulk_write("table", [{"x": 1}]))

    with pytest.raises(NotImplementedError, match="does not support deletes"):
        import asyncio

        asyncio.run(connector.delete("table", "1"))

    with pytest.raises(NotImplementedError, match="does not support upserts"):
        import asyncio

        asyncio.run(connector.upsert("table", [{"x": 1}]))


# Pooling tests


def test_sql_connector_pool_stats_default():
    """SQLConnectorBase pool_stats reports defaults before engine creation."""
    from multids.connectors.sql import SQLConnectorBase

    connector = SQLConnectorBase("sqlite:///:memory:")
    stats = connector.pool_stats
    assert isinstance(stats, PoolStats)
    assert stats.backend == "sql"
    assert stats.active == 0
    assert stats.idle == 0
    assert stats.max_size == 10


def test_sync_sql_connector_pool_stats_default():
    """SyncSQLConnectorBase pool_stats reports defaults before engine creation."""
    from multids.connectors.sync.sql import SyncSQLConnectorBase

    connector = SyncSQLConnectorBase("sqlite:///:memory:")
    stats = connector.pool_stats
    assert isinstance(stats, PoolStats)
    assert stats.backend == "sql"
    assert stats.active == 0
    assert stats.idle == 0
    assert stats.max_size == 10


def test_sql_connector_pool_config_custom():
    """SQLConnectorBase accepts custom PoolConfig."""
    from multids.connectors.sql import SQLConnectorBase

    connector = SQLConnectorBase("sqlite:///:memory:", pool_config=PoolConfig(max_size=25, min_size=5))
    assert connector._pool_config.max_size == 25
    assert connector._pool_config.min_size == 5


def test_sync_sql_connector_pool_config_custom():
    """SyncSQLConnectorBase accepts custom PoolConfig."""
    from multids.connectors.sync.sql import SyncSQLConnectorBase

    connector = SyncSQLConnectorBase("sqlite:///:memory:", pool_config=PoolConfig(max_size=25, min_size=5))
    assert connector._pool_config.max_size == 25
    assert connector._pool_config.min_size == 5


def test_opensearch_connector_pool_stats():
    """OpenSearchConnector pool_stats reports httpx keepalive settings."""
    connector = OpenSearchConnector("http://localhost:9200", pool_config=PoolConfig(max_keepalive=20))
    stats = connector.pool_stats
    assert isinstance(stats, PoolStats)
    assert stats.backend == "opensearch"
    assert stats.max_size == 20


def test_sync_opensearch_connector_pool_stats():
    """SyncOpenSearchConnector pool_stats reports httpx keepalive settings."""
    connector = SyncOpenSearchConnector("http://localhost:9200", pool_config=PoolConfig(max_keepalive=20))
    stats = connector.pool_stats
    assert isinstance(stats, PoolStats)
    assert stats.backend == "opensearch"
    assert stats.max_size == 20


@pytest.mark.parametrize(
    "async_cls,sync_cls",
    [
        (AzureBlobConnector, SyncAzureBlobConnector),
        (GCSConnector, SyncGCSConnector),
        (RedisConnector, SyncRedisConnector),
    ],
)
def test_async_and_sync_connectors_have_the_same_methods(async_cls, sync_cls):
    def signatures(cls):
        public = {name for name in dir(cls) if not name.startswith("_") and callable(getattr(cls, name))}
        return {name: list(inspect.signature(getattr(cls, name)).parameters) for name in public}

    assert signatures(async_cls) == signatures(sync_cls)
    assert list(inspect.signature(async_cls).parameters) == list(inspect.signature(sync_cls).parameters)


@pytest.mark.parametrize("new,s3", [(AzureBlobConnector, S3Connector), (SyncGCSConnector, SyncS3Connector)])
def test_object_stores_have_the_methods_of_s3(new, s3):
    names = {name for name in dir(s3) if not name.startswith("_") and callable(getattr(s3, name))}
    assert names <= set(dir(new))

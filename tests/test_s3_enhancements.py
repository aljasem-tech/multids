"""Tests for S3Connector enhancements: list_buckets and generate_presigned_url."""

from __future__ import annotations

import pytest

from multids.connectors.s3 import S3Connector
from multids.connectors.sync.s3 import SyncS3Connector


# ---------------------------------------------------------------------------
# Async: list_buckets
# ---------------------------------------------------------------------------


class _BucketClient:
    def __init__(self, buckets):
        self._buckets = buckets

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    async def list_buckets(self):
        return {"Buckets": [{"Name": b} for b in self._buckets]}


class _BucketSession:
    def __init__(self, client):
        self._client = client

    def client(self, *args, **kwargs):
        return self._client


@pytest.mark.asyncio
async def test_list_buckets_async():
    conn = S3Connector()
    conn._session = _BucketSession(_BucketClient(["bucket-a", "bucket-b", "bucket-c"]))
    buckets = await conn.list_buckets()
    assert buckets == ["bucket-a", "bucket-b", "bucket-c"]


@pytest.mark.asyncio
async def test_list_buckets_empty_async():
    conn = S3Connector()
    conn._session = _BucketSession(_BucketClient([]))
    buckets = await conn.list_buckets()
    assert buckets == []


# ---------------------------------------------------------------------------
# Async: generate_presigned_url
# ---------------------------------------------------------------------------


class _PresignedClient:
    def __init__(self):
        self.calls = []

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    def generate_presigned_url(self, ClientMethod, Params, ExpiresIn):  # noqa: N803
        self.calls.append((ClientMethod, Params, ExpiresIn))
        return f"https://presigned/{Params['Bucket']}/{Params['Key']}?exp={ExpiresIn}"


class _PresignedSession:
    def __init__(self, client):
        self._client = client

    def client(self, *args, **kwargs):
        return self._client


@pytest.mark.asyncio
async def test_generate_presigned_url_async_get():
    conn = S3Connector()
    client = _PresignedClient()
    conn._session = _PresignedSession(client)
    url = await conn.generate_presigned_url("my-bucket", "my-key", expiration=300, method="GET")
    assert url == "https://presigned/my-bucket/my-key?exp=300"
    assert client.calls[0][0] == "get_object"
    assert client.calls[0][1] == {"Bucket": "my-bucket", "Key": "my-key"}
    assert client.calls[0][2] == 300


@pytest.mark.asyncio
async def test_generate_presigned_url_async_put():
    conn = S3Connector()
    client = _PresignedClient()
    conn._session = _PresignedSession(client)
    url = await conn.generate_presigned_url("my-bucket", "my-key", method="PUT")
    assert client.calls[0][0] == "put_object"


@pytest.mark.asyncio
async def test_generate_presigned_url_async_missing_bucket():
    conn = S3Connector()
    with pytest.raises(ValueError, match="bucket and key are required"):
        await conn.generate_presigned_url("", "my-key")


@pytest.mark.asyncio
async def test_generate_presigned_url_async_missing_key():
    conn = S3Connector()
    with pytest.raises(ValueError, match="bucket and key are required"):
        await conn.generate_presigned_url("my-bucket", "")


# ---------------------------------------------------------------------------
# Sync: list_buckets
# ---------------------------------------------------------------------------


class _SyncBucketClient:
    def __init__(self, buckets):
        self._buckets = buckets

    def list_buckets(self):
        return {"Buckets": [{"Name": b} for b in self._buckets]}


def test_list_buckets_sync():
    conn = SyncS3Connector()
    conn._client = _SyncBucketClient(["bucket-a", "bucket-b"])
    buckets = conn.list_buckets()
    assert buckets == ["bucket-a", "bucket-b"]


def test_list_buckets_sync_empty():
    conn = SyncS3Connector()
    conn._client = _SyncBucketClient([])
    buckets = conn.list_buckets()
    assert buckets == []


# ---------------------------------------------------------------------------
# Sync: generate_presigned_url
# ---------------------------------------------------------------------------


class _SyncPresignedClient:
    def __init__(self):
        self.calls = []

    def generate_presigned_url(self, ClientMethod, Params, ExpiresIn):  # noqa: N803
        self.calls.append((ClientMethod, Params, ExpiresIn))
        return f"https://presigned/{Params['Bucket']}/{Params['Key']}?exp={ExpiresIn}"


def test_generate_presigned_url_sync_get():
    conn = SyncS3Connector()
    client = _SyncPresignedClient()
    conn._client = client
    url = conn.generate_presigned_url("my-bucket", "my-key", expiration=300, method="GET")
    assert url == "https://presigned/my-bucket/my-key?exp=300"
    assert client.calls[0][0] == "get_object"
    assert client.calls[0][1] == {"Bucket": "my-bucket", "Key": "my-key"}
    assert client.calls[0][2] == 300


def test_generate_presigned_url_sync_put():
    conn = SyncS3Connector()
    client = _SyncPresignedClient()
    conn._client = client
    conn.generate_presigned_url("my-bucket", "my-key", method="PUT")
    assert client.calls[0][0] == "put_object"


def test_generate_presigned_url_sync_missing_bucket():
    conn = SyncS3Connector()
    with pytest.raises(ValueError, match="bucket and key are required"):
        conn.generate_presigned_url("", "my-key")


def test_generate_presigned_url_sync_missing_key():
    conn = SyncS3Connector()
    with pytest.raises(ValueError, match="bucket and key are required"):
        conn.generate_presigned_url("my-bucket", "")

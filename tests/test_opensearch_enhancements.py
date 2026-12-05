"""Tests for OpenSearchConnector enhancements: query DSL helpers and index management."""

from __future__ import annotations

import pytest

from multids.connectors.opensearch import OpenSearchConnector
from multids.connectors.sync.opensearch import SyncOpenSearchConnector


# ---------------------------------------------------------------------------
# Query DSL helpers (async)
# ---------------------------------------------------------------------------


def test_build_match_all_async():
    assert OpenSearchConnector.build_match_all() == {"query": {"match_all": {}}}


def test_build_term_query_async():
    assert OpenSearchConnector.build_term_query("user_id", 42) == {"query": {"term": {"user_id": 42}}}
    assert OpenSearchConnector.build_term_query("status", "active") == {
        "query": {"term": {"status": "active"}}
    }


def test_build_match_query_async():
    assert OpenSearchConnector.build_match_query("name", "john") == {
        "query": {"match": {"name": "john"}}
    }


def test_build_range_query_async():
    assert OpenSearchConnector.build_range_query("age", gte=18, lte=65) == {
        "query": {"range": {"age": {"gte": 18, "lte": 65}}}
    }
    assert OpenSearchConnector.build_range_query("created_at", gt="2024-01-01") == {
        "query": {"range": {"created_at": {"gt": "2024-01-01"}}}
    }
    # Partial range
    assert OpenSearchConnector.build_range_query("score", gte=0) == {
        "query": {"range": {"score": {"gte": 0}}}
    }


def test_build_bool_query_async():
    must = [OpenSearchConnector.build_term_query("status", "active")]
    should = [OpenSearchConnector.build_match_query("name", "john")]
    must_not = [OpenSearchConnector.build_term_query("deleted", True)]
    filter_ = [OpenSearchConnector.build_range_query("age", gte=18)]
    result = OpenSearchConnector.build_bool_query(must=must, should=should, must_not=must_not, filter=filter_)
    assert result == {
        "query": {
            "bool": {
                "must": [{"query": {"term": {"status": "active"}}}],
                "should": [{"query": {"match": {"name": "john"}}}],
                "must_not": [{"query": {"term": {"deleted": True}}}],
                "filter": [{"query": {"range": {"age": {"gte": 18}}}}],
            }
        }
    }
    # Empty bool
    assert OpenSearchConnector.build_bool_query() == {"query": {"bool": {}}}


# ---------------------------------------------------------------------------
# Index management (async)
# ---------------------------------------------------------------------------


class _AsyncDummyResponse:
    def __init__(self, status_code=200, payload=None):
        self.status_code = status_code
        self._payload = payload or {}

    def raise_for_status(self):
        if 400 <= self.status_code:
            raise Exception(f"HTTP {self.status_code}")

    def json(self):
        return self._payload


class _AsyncDummyClient:
    def __init__(self):
        self.calls = []

    async def request(self, method, path, **kwargs):
        self.calls.append((method, path, kwargs))
        return _AsyncDummyResponse(200, {"acknowledged": True})

    async def get(self, path, **kwargs):
        return await self.request("GET", path, **kwargs)

    async def post(self, path, **kwargs):
        return await self.request("POST", path, **kwargs)

    async def put(self, path, **kwargs):
        return await self.request("PUT", path, **kwargs)

    async def delete(self, path, **kwargs):
        return await self.request("DELETE", path, **kwargs)

    async def aclose(self):
        return


@pytest.mark.asyncio
async def test_create_index_async():
    oc = OpenSearchConnector("http://localhost:9200")
    oc._client = _AsyncDummyClient()
    res = await oc.create_index("my-index", settings={"number_of_shards": 1}, mappings={"properties": {}})
    assert res == {"acknowledged": True}
    method, path, kwargs = oc._client.calls[0]
    assert method == "PUT"
    assert path == "/my-index"
    assert kwargs["json"] == {"settings": {"number_of_shards": 1}, "mappings": {"properties": {}}}


@pytest.mark.asyncio
async def test_delete_index_async():
    oc = OpenSearchConnector("http://localhost:9200")
    oc._client = _AsyncDummyClient()
    res = await oc.delete_index("my-index")
    assert res == {"acknowledged": True}
    method, path, _ = oc._client.calls[0]
    assert method == "DELETE"
    assert path == "/my-index"


@pytest.mark.asyncio
async def test_update_settings_async():
    oc = OpenSearchConnector("http://localhost:9200")
    oc._client = _AsyncDummyClient()
    res = await oc.update_settings("my-index", {"number_of_replicas": 1})
    assert res == {"acknowledged": True}
    method, path, kwargs = oc._client.calls[0]
    assert method == "PUT"
    assert path == "/my-index/_settings"
    assert kwargs["json"] == {"number_of_replicas": 1}


@pytest.mark.asyncio
async def test_create_alias_async():
    oc = OpenSearchConnector("http://localhost:9200")
    oc._client = _AsyncDummyClient()
    res = await oc.create_alias("my-index", "my-alias")
    assert res == {"acknowledged": True}
    method, path, kwargs = oc._client.calls[0]
    assert method == "POST"
    assert path == "/_aliases"
    assert kwargs["json"] == {"actions": [{"add": {"index": "my-index", "alias": "my-alias"}}]}


@pytest.mark.asyncio
async def test_delete_alias_async():
    oc = OpenSearchConnector("http://localhost:9200")
    oc._client = _AsyncDummyClient()
    res = await oc.delete_alias("my-index", "my-alias")
    assert res == {"acknowledged": True}
    method, path, kwargs = oc._client.calls[0]
    assert method == "POST"
    assert path == "/_aliases"
    assert kwargs["json"] == {"actions": [{"remove": {"index": "my-index", "alias": "my-alias"}}]}


# ---------------------------------------------------------------------------
# Query DSL helpers (sync)
# ---------------------------------------------------------------------------


def test_build_match_all_sync():
    assert SyncOpenSearchConnector.build_match_all() == {"query": {"match_all": {}}}


def test_build_term_query_sync():
    assert SyncOpenSearchConnector.build_term_query("user_id", 42) == {"query": {"term": {"user_id": 42}}}


def test_build_match_query_sync():
    assert SyncOpenSearchConnector.build_match_query("name", "john") == {
        "query": {"match": {"name": "john"}}
    }


def test_build_range_query_sync():
    assert SyncOpenSearchConnector.build_range_query("age", gte=18, lte=65) == {
        "query": {"range": {"age": {"gte": 18, "lte": 65}}}
    }


def test_build_bool_query_sync():
    must = [SyncOpenSearchConnector.build_term_query("status", "active")]
    result = SyncOpenSearchConnector.build_bool_query(must=must)
    assert result == {
        "query": {"bool": {"must": [{"query": {"term": {"status": "active"}}}]}},
    }


# ---------------------------------------------------------------------------
# Index management (sync)
# ---------------------------------------------------------------------------


class _SyncDummyResponse:
    def __init__(self, status_code=200, payload=None):
        self.status_code = status_code
        self._payload = payload or {}

    def raise_for_status(self):
        if 400 <= self.status_code:
            raise Exception(f"HTTP {self.status_code}")

    def json(self):
        return self._payload


class _SyncDummyClient:
    def __init__(self):
        self.calls = []

    def request(self, method, path, **kwargs):
        self.calls.append((method, path, kwargs))
        return _SyncDummyResponse(200, {"acknowledged": True})

    def get(self, path, **kwargs):
        return self.request("GET", path, **kwargs)

    def post(self, path, **kwargs):
        return self.request("POST", path, **kwargs)

    def put(self, path, **kwargs):
        return self.request("PUT", path, **kwargs)

    def delete(self, path, **kwargs):
        return self.request("DELETE", path, **kwargs)

    def aclose(self):
        return


def test_create_index_sync():
    oc = SyncOpenSearchConnector("http://localhost:9200")
    oc._client = _SyncDummyClient()
    res = oc.create_index("my-index", settings={"number_of_shards": 1})
    assert res == {"acknowledged": True}
    method, path, kwargs = oc._client.calls[0]
    assert method == "PUT"
    assert path == "/my-index"
    assert kwargs["json"] == {"settings": {"number_of_shards": 1}}


def test_delete_index_sync():
    oc = SyncOpenSearchConnector("http://localhost:9200")
    oc._client = _SyncDummyClient()
    res = oc.delete_index("my-index")
    assert res == {"acknowledged": True}
    method, path, _ = oc._client.calls[0]
    assert method == "DELETE"
    assert path == "/my-index"


def test_update_settings_sync():
    oc = SyncOpenSearchConnector("http://localhost:9200")
    oc._client = _SyncDummyClient()
    res = oc.update_settings("my-index", {"number_of_replicas": 1})
    assert res == {"acknowledged": True}
    method, path, kwargs = oc._client.calls[0]
    assert method == "PUT"
    assert path == "/my-index/_settings"


def test_create_alias_sync():
    oc = SyncOpenSearchConnector("http://localhost:9200")
    oc._client = _SyncDummyClient()
    res = oc.create_alias("my-index", "my-alias")
    assert res == {"acknowledged": True}
    method, path, kwargs = oc._client.calls[0]
    assert method == "POST"
    assert path == "/_aliases"
    assert kwargs["json"] == {"actions": [{"add": {"index": "my-index", "alias": "my-alias"}}]}


def test_delete_alias_sync():
    oc = SyncOpenSearchConnector("http://localhost:9200")
    oc._client = _SyncDummyClient()
    res = oc.delete_alias("my-index", "my-alias")
    assert res == {"acknowledged": True}
    method, path, kwargs = oc._client.calls[0]
    assert method == "POST"
    assert path == "/_aliases"
    assert kwargs["json"] == {"actions": [{"remove": {"index": "my-index", "alias": "my-alias"}}]}

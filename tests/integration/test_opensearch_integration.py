import os
import uuid

import pytest

from multids.connectors.sync.opensearch import SyncOpenSearchConnector

try:
    import httpx
except Exception:
    httpx = None  # type: ignore[assignment]


@pytest.mark.asyncio
@pytest.mark.integration
async def test_basic_index_search():
    url = os.environ.get("OPENSEARCH_URL")
    if not url:
        pytest.skip("OPENSEARCH_URL not set; skipping integration test")
    if httpx is None:
        pytest.skip("httpx not installed; install extras to run integration tests")

    async with httpx.AsyncClient(base_url=url, timeout=30.0) as client:
        # create index
        r = await client.put("/test-integ", json={"settings": {"number_of_shards": 1}})
        r.raise_for_status()

        # index a document
        r = await client.post("/test-integ/_doc/1", json={"name": "alice"})
        r.raise_for_status()

        # refresh
        r = await client.post("/test-integ/_refresh")
        r.raise_for_status()

        # search
        r = await client.post("/test-integ/_search", json={"query": {"match_all": {}}})
        r.raise_for_status()
        data = r.json()
        hits = data.get("hits", {}).get("hits", [])
        assert any(h.get("_source", {}).get("name") == "alice" for h in hits)

        # cleanup
        await client.delete("/test-integ")


@pytest.mark.integration
def test_sync_bulk_index_and_search():
    url = os.environ.get("OPENSEARCH_URL")
    if not url:
        pytest.skip("OPENSEARCH_URL not set; skipping integration test")
    if httpx is None:
        pytest.skip("httpx not installed; install extras to run integration tests")

    index = "sync-test-integ"
    connector = SyncOpenSearchConnector(url, timeout=30.0)
    try:
        # create index via raw httpx
        with httpx.Client(base_url=url, timeout=30.0) as client:
            client.put(f"/{index}", json={"settings": {"number_of_shards": 1}})

        docs = [{"id": i, "name": f"name-{i}"} for i in range(100)]
        result = connector.bulk_index(index, docs, chunk_size=50, refresh=True)
        assert isinstance(result, list)

        # search
        resp = connector.search(index, {"query": {"match_all": {}}}, size=100)
        hits = resp.get("hits", {}).get("hits", [])
        assert len(hits) == 100

        # write_records contract
        write_result = connector.write_records(index, [{"id": 1000, "name": "extra"}], batch_size=10)
        assert write_result.items_written == 1
    finally:
        connector.close()
        with httpx.Client(base_url=url, timeout=30.0) as client:
            client.delete(f"/{index}")


@pytest.mark.real_integration
@pytest.mark.asyncio
async def test_repeated_upsert_does_not_duplicate_documents():
    from decimal import Decimal

    from multids.connectors.opensearch import OpenSearchConnector

    url = os.environ.get("OPENSEARCH_URL")
    if not url:
        pytest.skip("OPENSEARCH_URL not set")
    connector = OpenSearchConnector(url)
    index = f"multids-it-{uuid.uuid4().hex[:12]}"
    documents = [{"id": i, "price": Decimal("1.5"), "version": 1} for i in range(20)]
    try:
        await connector.upsert(index, documents)
        await connector.upsert(index, [{**document, "version": 2} for document in documents])
        await connector._request("POST", f"/{index}/_refresh")

        hits = (await connector.search(index, {"query": {"match_all": {}}}, size=100))["hits"]["hits"]
        assert sorted(hit["_source"]["id"] for hit in hits) == list(range(20))
        types = {field.name: field.multids_type for field in (await connector.discover_schema(index)).fields}
        assert types == {"id": "integer", "price": "decimal", "version": "integer"}
        assert {(hit["_source"]["version"], hit["_source"]["price"]) for hit in hits} == {(2, 1.5)}
    finally:
        await connector._request("DELETE", f"/{index}")
        await connector.close()


@pytest.mark.real_integration
@pytest.mark.parametrize("is_async", [True, False], ids=["async", "sync"])
@pytest.mark.asyncio
async def test_bulk_delete_index_exists_and_search_after(is_async: bool):
    import inspect

    from multids.connectors.opensearch import OpenSearchConnector

    url = os.environ.get("OPENSEARCH_URL")
    if not url:
        pytest.skip("OPENSEARCH_URL not set")

    async def get(value):
        if inspect.isasyncgen(value):
            return [item async for item in value]
        if inspect.isgenerator(value):
            return list(value)
        return await value if inspect.isawaitable(value) else value

    connector = (OpenSearchConnector if is_async else SyncOpenSearchConnector)(url)
    index = f"multids-it-{uuid.uuid4().hex[:12]}"
    query: dict = {"query": {"match_all": {}}}
    try:
        assert await get(connector.index_exists(index)) is False
        missing = await get(connector.bulk_delete(index, ["1"]))
        assert missing.items_written == 0

        await get(connector.create_index(index))
        assert await get(connector.index_exists(index)) is True
        await get(connector.upsert(index, [{"id": i, "group": i % 2} for i in range(25)]))
        await get(connector.index_doc(index, {"id": 99, "group": 0}, id="a/b ü"))
        await get(connector._request("POST", f"/{index}/_refresh"))

        for size in (1, 5, 13, 26, 100):
            hits = await get(connector.search_after(index, query, ["id"], page_size=size))
            assert [hit["_source"]["id"] for hit in hits] == [*range(25), 99]
        rest = await get(connector.search_after(index, query, [{"group": "desc"}, "id"], after=[1, 21], page_size=4))
        assert [hit["_source"]["id"] for hit in rest] == [23, *range(0, 25, 2), 99]
        with pytest.raises(ValueError, match="unique"):
            await get(connector.search_after(index, query, ["group"], page_size=5))

        assert (await get(connector.delete(index, "a/b ü"))).items_written == 1
        assert (await get(connector.delete(index, "a/b ü"))).items_written == 0
        ids = [str(i) for i in range(20)] + ["unknown"]
        result = await get(connector.bulk_delete(index, ids, chunk_size=7, refresh=True))
        assert (result.items_written, result.failed_items) == (20, ())
        hits = await get(connector.search_after(index, query, ["id"]))
        assert [hit["_source"]["id"] for hit in hits] == [20, 21, 22, 23, 24]
    finally:
        await get(connector._request("DELETE", f"/{index}"))
        await get(connector.close())

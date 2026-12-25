"""Live tests for Redis, async and sync. They need ``MULTIDS_REDIS_URL``."""

from __future__ import annotations

import asyncio
import inspect
import os
import threading
import uuid
from decimal import Decimal
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import pytest

from multids.connectors.redis import RedisConnector
from multids.connectors.sync.redis import SyncRedisConnector
from multids.contracts import ObjectRef
from multids.errors import ConnectorConnectionError, ConnectorOperationError

URL = os.environ.get("MULTIDS_REDIS_URL", "")

pytestmark = [
    pytest.mark.real_integration,
    pytest.mark.asyncio,
    pytest.mark.skipif(not URL, reason="Redis is not configured"),
]

both = pytest.mark.parametrize("cls", [RedisConnector, SyncRedisConnector], ids=["async", "sync"])


async def _get(value: Any) -> Any:
    if inspect.isasyncgen(value):
        return [item async for item in value]
    if inspect.isgenerator(value):
        return list(value)
    return await value if inspect.isawaitable(value) else value


@pytest.fixture
def prefix():
    name = f"it-{uuid.uuid4()}:"
    yield name
    with SyncRedisConnector(URL) as redis:
        redis.delete_keys(list(redis.list_keys(name)))


class Proxy:
    """Forwards connections to Redis until :meth:`cut` closes them."""

    async def __aenter__(self) -> "Proxy":
        self._writers: list[asyncio.StreamWriter] = []
        self.accepted = 0
        self._server = await asyncio.start_server(self._accept, "127.0.0.1", 0)
        port = self._server.sockets[0].getsockname()[1]
        parts = urlsplit(URL)
        login = f"{parts.netloc.rpartition('@')[0]}@" if "@" in parts.netloc else ""
        self.url = urlunsplit(parts._replace(netloc=f"{login}127.0.0.1:{port}"))
        return self

    async def _accept(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self.accepted += 1
        parts = urlsplit(URL)
        server_reader, server_writer = await asyncio.open_connection(parts.hostname, parts.port or 6379)
        self._writers += [writer, server_writer]
        await asyncio.gather(self._pump(reader, server_writer), self._pump(server_reader, writer))

    @staticmethod
    async def _pump(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            while data := await reader.read(65_536):
                writer.write(data)
                await writer.drain()
        except OSError:
            pass
        finally:
            writer.close()

    def cut(self) -> None:
        for writer in self._writers:
            writer.transport.abort()
        self._writers.clear()

    async def __aexit__(self, *exc_info: Any) -> None:
        self.cut()
        self._server.close()


@both
async def test_values_and_expiry(cls: Any, prefix: str):
    redis = cls(URL)
    try:
        assert await _get(redis.ping()) is True
        assert await _get(redis.get(prefix + "missing")) is None
        for value in (b"", bytes(range(256)), os.urandom(300_000)):
            await _get(redis.set(prefix + "ünï 世界", value))
            assert await _get(redis.get(prefix + "ünï 世界")) == value
        await _get(redis.set(prefix + "text", "héllo"))
        assert await _get(redis.get(prefix + "text")) == "héllo".encode()

        await _get(redis.set(prefix + "short", b"x", ttl=0.3))
        await _get(redis.set_many({prefix + "short2": b"y"}, ttl=0.3))
        assert await _get(redis.get(prefix + "short")) == b"x"
        await asyncio.sleep(0.6)
        assert await _get(redis.get_many([prefix + "short", prefix + "short2"])) == {}
        # A later write without a time to live removes the old one.
        await _get(redis.set(prefix + "kept", b"1", ttl=0.3))
        await _get(redis.set(prefix + "kept", b"2"))
        await asyncio.sleep(0.6)
        assert await _get(redis.get(prefix + "kept")) == b"2"
        with pytest.raises(ValueError):
            await _get(redis.set(prefix + "bad", b"x", ttl=0))
    finally:
        await _get(redis.close())


@both
async def test_many_keys_and_listing(cls: Any, prefix: str):
    redis = cls(URL)
    try:
        values = {f"{prefix}n:{i}": str(i).encode() for i in range(2_500)}
        assert await _get(redis.set_many(values, batch_size=999)) == 2_500
        assert await _get(redis.get_many([*values, prefix + "missing"], batch_size=700)) == values
        assert set(await _get(redis.list_keys(prefix + "n:", page_size=100))) == set(values)

        # Characters with a meaning in Redis patterns are taken literally.
        odd = [f"{prefix}[a]*?\\x", f"{prefix}[a]*?\\y"]
        await _get(redis.set_many({**{key: b"1" for key in odd}, f"{prefix}a-other": b"1"}))
        assert sorted(await _get(redis.list_keys(f"{prefix}[a]*?\\"))) == odd

        assert await _get(redis.delete_keys([*values, prefix + "missing"], batch_size=600)) == 2_500
        assert await _get(redis.list_keys(prefix + "n:")) == []
        assert await _get(redis.get_many([])) == {} and await _get(redis.set_many({})) == 0
    finally:
        await _get(redis.close())


@both
async def test_shared_contract(cls: Any, prefix: str):
    redis = cls(URL)
    ref = ObjectRef(prefix + "object")
    try:
        assert (await _get(redis.write_object(ref, b"data"))).bytes_written == 4
        assert await _get(redis.read_object(ref)) == b"data"
        await _get(redis.write(prefix + "json", {"price": Decimal("1.10")}, ttl=60))
        assert await _get(redis.read(prefix + "json")) == b'{"price": "1.10"}'
        assert (await _get(redis.delete_object_ref(ref))).items_written == 1
        with pytest.raises(ConnectorOperationError):
            await _get(redis.read_object(ref))
        await _get(redis.write(prefix + "users:7", b"x"))
        assert (await _get(redis.delete(prefix + "users", "7"))).items_written == 1
    finally:
        await _get(redis.close())


@both
async def test_cached_lookups(cls: Any, prefix: str):
    redis = cls(URL)
    calls = []

    def load() -> Any:
        calls.append(1)
        return {"price": Decimal("1.10"), "name": "Zoë"}

    try:
        first = await _get(redis.cached(prefix + "a", load, ttl=60))
        assert first == await _get(redis.cached(prefix + "a", load, ttl=60)) == {"price": "1.10", "name": "Zoë"}
        assert len(calls) == 1

        def load_none() -> None:
            calls.append(1)

        assert await _get(redis.cached(prefix + "none", load_none)) is None
        assert await _get(redis.cached(prefix + "none", load_none)) is None
        assert len(calls) == 2

        def fail() -> Any:
            raise LookupError("no such row")

        with pytest.raises(LookupError):
            await _get(redis.cached(prefix + "failed", fail))
        assert await _get(redis.cached(prefix + "failed", lambda: 5)) == 5
    finally:
        await _get(redis.close())


async def test_cached_with_an_async_loader(prefix: str):
    async def load() -> int:
        return 7

    async with RedisConnector(URL) as redis:
        assert [await redis.cached(prefix + "a", load) for _ in range(2)] == [7, 7]


async def test_publish_and_subscribe(prefix: str):
    async with RedisConnector(URL) as redis:
        assert await redis.publish(prefix + "nobody", "lost") == 0
        async with redis.subscribe(prefix + "a", prefix + "b") as messages:
            # The subscription is active here, so nothing is missed.
            assert await redis.publish(prefix + "a", "first") == 1
            assert await redis.publish(prefix + "b", b"\x00\xff") == 1
            assert await redis.publish(prefix + "a", "third") == 1
            received = []
            async for message in messages:
                received.append((message.channel, message.data))
                if len(received) == 3:
                    break
            assert received == [(prefix + "a", b"first"), (prefix + "b", b"\x00\xff"), (prefix + "a", b"third")]
        assert await redis.publish(prefix + "a", "after") == 0


async def test_a_quiet_subscription_stays_open_and_can_be_cancelled(prefix: str):
    received: list[bytes] = []

    async def listen() -> None:
        async for message in redis.subscribe(prefix + "quiet"):
            received.append(message.data)

    # The subscription has to outlive the timeout of a single operation.
    async with RedisConnector(URL, timeout=0.5) as redis:
        task = asyncio.create_task(listen())
        while await redis.publish(prefix + "quiet", "x") == 0:
            await asyncio.sleep(0.05)
        await asyncio.sleep(2.5)
        assert not task.done()
        await redis.publish(prefix + "quiet", "late")
        await asyncio.sleep(0.3)
        assert received == [b"x", b"late"]
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 5)
        await asyncio.sleep(0.2)
        assert await redis.publish(prefix + "quiet", "x") == 0


async def test_sync_publish_and_subscribe(prefix: str):
    def run() -> list[bytes]:
        received = []
        with SyncRedisConnector(URL, timeout=0.5) as redis:
            timer = threading.Timer(2.0, lambda: redis.publish(prefix + "s", "late"))
            with redis.subscribe(prefix + "s") as messages:
                assert redis.publish(prefix + "s", "first") == 1
                timer.start()
                for message in messages:
                    received.append(message.data)
                    if len(received) == 2:
                        break
            timer.join()
        return received

    assert await asyncio.wait_for(asyncio.to_thread(run), 20) == [b"first", b"late"]


@both
async def test_a_dropped_connection_is_replaced(cls: Any, prefix: str):
    async with Proxy() as proxy:
        redis = cls(proxy.url, backoff_factor=0.01)

        async def call(method: Any, *args: Any) -> Any:
            # The sync connector must not block the event loop that runs the proxy.
            return await (method(*args) if cls is RedisConnector else asyncio.to_thread(method, *args))

        try:
            await call(redis.set, prefix + "a", b"1")
            proxy.cut()
            await asyncio.sleep(0.1)
            assert await call(redis.get, prefix + "a") == b"1"
            assert proxy.accepted == 2
        finally:
            await call(redis.close)


async def test_a_lost_subscription_raises(prefix: str):
    async with Proxy() as proxy, RedisConnector(proxy.url) as redis:
        async with redis.subscribe(prefix + "a") as messages:
            proxy.cut()
            with pytest.raises(ConnectorConnectionError):
                await asyncio.wait_for(anext(aiter(messages)), 5)


async def test_a_lost_sync_subscription_raises(prefix: str):
    async with Proxy() as proxy:
        ready = threading.Event()

        def run() -> None:
            with SyncRedisConnector(proxy.url) as redis, redis.subscribe(prefix + "a") as messages:
                ready.set()
                next(iter(messages))

        task = asyncio.create_task(asyncio.to_thread(run))
        await asyncio.to_thread(ready.wait, 5)
        proxy.cut()
        with pytest.raises(ConnectorConnectionError):
            await asyncio.wait_for(task, 5)


@both
async def test_errors(cls: Any, prefix: str):
    offline = cls("redis://127.0.0.1:1/0", max_retries=1, backoff_factor=0.01, timeout=3)
    assert await _get(offline.ping()) is False
    with pytest.raises(ConnectorConnectionError):
        await _get(offline.get("a"))
    with pytest.raises(ConnectorConnectionError):
        await _get(offline.publish("a", "b"))
    await _get(offline.close())

    redis = cls(URL)
    try:
        await _get(redis._get_client().rpush(prefix + "list", "x"))
        with pytest.raises(ConnectorOperationError):
            await _get(redis.get(prefix + "list"))
        with pytest.raises(ValueError):
            redis.subscribe()
    finally:
        await _get(redis.close())


async def test_many_operations_at_the_same_time(prefix: str):
    async with RedisConnector(URL) as redis:
        await asyncio.gather(*(redis.set(f"{prefix}{i}", str(i)) for i in range(100)))
        values = await asyncio.gather(*(redis.get(f"{prefix}{i}") for i in range(100)))
        assert values == [str(i).encode() for i in range(100)]

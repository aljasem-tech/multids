"""Unit tests for the Redis connectors, with an in-memory client."""

from __future__ import annotations

import fnmatch
import inspect
import sys
from collections import deque
from typing import Any

import pytest

pytest.importorskip("redis")

from redis import exceptions as redis_errors  # noqa: E402

from multids.connectors.redis import RedisConnector, match_prefix, ttl_milliseconds  # noqa: E402
from multids.connectors.sync.redis import SyncRedisConnector  # noqa: E402
from multids.contracts import ObjectRef, RedisMessage  # noqa: E402
from multids.errors import ConnectorConnectionError, ConnectorDependencyError, ConnectorOperationError  # noqa: E402

pytestmark = pytest.mark.asyncio


class FakeRedis:
    def __init__(self) -> None:
        self.data: dict[str, tuple[bytes, Any]] = {}
        self.faults: list[Exception] = []
        self.calls: list[str] = []
        self.queues: list[FakePubSub] = []

    def _enter(self, name: str) -> None:
        self.calls.append(name)
        if self.faults:
            raise self.faults.pop(0)

    def get(self, key: str) -> Any:
        self._enter("get")
        return self.data.get(key, (None,))[0]

    def set(self, key: str, value: Any, px: Any = None) -> None:
        self._enter("set")
        self.data[key] = (value.encode() if isinstance(value, str) else value, px)

    def mget(self, keys: list[str]) -> list[Any]:
        self._enter("mget")
        return [self.data.get(key, (None,))[0] for key in keys]

    def delete(self, *keys: str) -> int:
        self._enter("delete")
        return sum(self.data.pop(key, None) is not None for key in keys)

    def scan(self, cursor: int, match: str, count: int) -> Any:
        self._enter("scan")
        keys = sorted(self.data)
        found = [key.encode() for key in keys[cursor : cursor + count] if fnmatch.fnmatch(key, match)]
        return (cursor + count if cursor + count < len(keys) else 0), found

    def pipeline(self, transaction: bool) -> Any:
        return FakePipeline(self)

    def publish(self, channel: str, message: Any) -> int:
        self._enter("publish")
        listeners = [queue for queue in self.queues if channel in queue.channels]
        for queue in listeners:
            queue.messages.append({"type": "message", "channel": channel.encode(), "data": message})
        return len(listeners)

    def pubsub(self) -> Any:
        return FakePubSub(self)

    def ping(self) -> bool:
        self._enter("ping")
        return True

    def close(self) -> None:
        self.calls.append("close")


class FakePipeline:
    def __init__(self, redis: FakeRedis):
        self.redis = redis
        self.values: dict[str, Any] = {}

    def set(self, key: str, value: Any, px: Any) -> None:
        self.values[key] = (value, px)

    def execute(self) -> None:
        self.redis._enter("pipeline")
        self.redis.data.update(self.values)


class FakePubSub:
    def __init__(self, redis: FakeRedis):
        self.redis = redis
        self.channels: tuple[str, ...] = ()
        self.messages: deque[Any] = deque()

    def subscribe(self, *channels: str) -> None:
        self.redis._enter("subscribe")
        self.channels = channels
        self.redis.queues.append(self)
        self.messages.extend({"type": "subscribe", "channel": channel.encode(), "data": 1} for channel in channels)

    def get_message(self, ignore_subscribe_messages: bool, timeout: float) -> Any:
        if not self.messages:
            raise redis_errors.ConnectionError("connection lost")
        return self.messages.popleft()

    def close(self) -> None:
        self.redis.calls.append("pubsub.close")
        if self in self.redis.queues:
            self.redis.queues.remove(self)


class Async:
    """Turns the fake into an async client."""

    def __init__(self, target: Any):
        self._target = target

    def __getattr__(self, name: str) -> Any:
        value = getattr(self._target, "close" if name == "aclose" else name)
        if name in ("pipeline", "pubsub"):
            return lambda **kwargs: Async(value(**kwargs))
        if name == "set" and isinstance(self._target, FakePipeline):
            return value

        async def call(*args: Any, **kwargs: Any) -> Any:
            return value(*args, **kwargs)

        return call

    async def __aenter__(self) -> Any:
        return self

    async def __aexit__(self, *exc_info: Any) -> None:
        pass


FakePipeline.__enter__ = lambda self: self  # type: ignore[attr-defined]
FakePipeline.__exit__ = lambda self, *exc_info: None  # type: ignore[attr-defined]


@pytest.fixture(params=[RedisConnector, SyncRedisConnector], ids=["async", "sync"])
def setup(request: Any) -> tuple[Any, FakeRedis]:
    connector = request.param(max_retries=2, backoff_factor=0.001)
    fake = FakeRedis()
    connector._client = Async(fake) if request.param is RedisConnector else fake
    return connector, fake


async def _get(value: Any) -> Any:
    if inspect.isasyncgen(value):
        return [item async for item in value]
    if inspect.isgenerator(value):
        return list(value)
    return await value if inspect.isawaitable(value) else value


async def test_values(setup: Any):
    redis, fake = setup
    await _get(redis.set("a", "ü", ttl=1.5))
    assert fake.data["a"] == ("ü".encode(), 1500)
    assert await _get(redis.get("a")) == "ü".encode() and await _get(redis.get("b")) is None
    await _get(redis.set_json("j", {"a": [1]}))
    assert await _get(redis.get_json("j")) == {"a": [1]} and await _get(redis.get_json("b")) is None

    values = {f"n:{i}": b"x" for i in range(5)}
    assert await _get(redis.set_many(values, ttl=2, batch_size=2)) == 5
    assert fake.calls.count("pipeline") == 3 and fake.data["n:4"] == (b"x", 2000)
    assert await _get(redis.get_many([*values, "b"], batch_size=4)) == values
    assert await _get(redis.list_keys("n:", page_size=2)) == sorted(values)
    assert await _get(redis.delete_keys([*values, "b"], batch_size=4)) == 5
    assert connector_flags(redis) == (True, True, True, False, False)


def connector_flags(redis: Any) -> tuple[bool, ...]:
    flags = redis.capabilities
    return flags.read, flags.write, flags.streaming, flags.transactions, flags.bulk_write


async def test_contract_methods(setup: Any):
    redis, fake = setup
    ref = ObjectRef("k")
    assert (await _get(redis.write_object(ref, b"abc"))).bytes_written == 3
    assert await _get(redis.read_object(ref)) == b"abc"
    assert (await _get(redis.delete_object_ref(ref))).items_written == 1
    with pytest.raises(ConnectorOperationError):
        await _get(redis.read_object(ref))
    for value, stored in ((b"\x00", b"\x00"), ("é", "é".encode()), ({"a": 1}, b'{"a": 1}')):
        await _get(redis.write("t:1", value))
        assert await _get(redis.read("t:1")) == stored
    assert (await _get(redis.delete("t", "1"))).items_written == 1
    assert (await _get(redis.discover_schema("t"))).fields == ()
    with pytest.raises(ValueError):
        await _get(redis.list_object_page(page_size=0))
    for write in (redis.bulk_write, redis.upsert):
        with pytest.raises(NotImplementedError, match="set_many"):
            await _get(write("t", [{"id": 1}]))
    assert await _get(redis.ping()) is True
    fake.faults = [redis_errors.ConnectionError()]
    assert await _get(redis.ping()) is False
    await _get(redis.close())
    await _get(redis.close())
    assert fake.calls.count("close") == 1


async def test_cached(setup: Any):
    redis, fake = setup
    calls: list[int] = []

    def load() -> None:
        calls.append(1)

    assert [await _get(redis.cached("a", load, ttl=1)) for _ in range(3)] == [None] * 3
    assert len(calls) == 1 and fake.data["a"] == (b"null", 1000)


async def test_only_connection_errors_are_retried(setup: Any):
    redis, fake = setup
    fake.data["a"] = (b"1", None)
    fake.faults = [redis_errors.ConnectionError(), redis_errors.BusyLoadingError()]
    assert await _get(redis.get("a")) == b"1" and fake.calls == ["get"] * 3
    for error in (redis_errors.ResponseError("WRONGTYPE"), redis_errors.AuthenticationError("invalid password")):
        fake.calls.clear()
        fake.faults = [error]
        with pytest.raises(ConnectorOperationError):
            await _get(redis.get("a"))
        assert fake.calls == ["get"]


async def test_a_message_is_never_sent_twice(setup: Any):
    redis, fake = setup
    fake.faults = [redis_errors.TimeoutError()]
    with pytest.raises(ConnectorConnectionError):
        await _get(redis.publish("c", "x"))
    assert fake.calls == ["publish"]


async def test_subscribe(setup: Any):
    redis, fake = setup
    is_async = isinstance(redis, RedisConnector)
    with pytest.raises(ValueError):
        redis.subscribe()
    fake.faults = [redis_errors.ConnectionError()]
    subscription = redis.subscribe("a", "b")
    messages = await subscription.__aenter__() if is_async else subscription.__enter__()
    assert fake.calls.count("subscribe") == 2
    assert await _get(redis.publish("b", b"1")) == 1
    iterator = aiter(messages) if is_async else iter(messages)
    assert await _get(anext(iterator) if is_async else next(iterator)) == RedisMessage("b", b"1")
    # A lost connection must not look like the end of the messages.
    with pytest.raises(ConnectorConnectionError):
        await _get(anext(iterator) if is_async else next(iterator))
    await _get(messages.close())
    assert fake.queues == []


async def test_iterating_subscribes_and_unsubscribes(setup: Any):
    redis, fake = setup
    with pytest.raises(ConnectorConnectionError):
        await _get(
            redis.subscribe("a").__aiter__() if isinstance(redis, RedisConnector) else iter(redis.subscribe("a"))
        )
    assert fake.calls.count("subscribe") == 1 and fake.queues == []


async def test_helpers():
    assert match_prefix("a*[b]?\\") == "a\\*\\[b\\]\\?\\\\*"
    assert ttl_milliseconds(None) is None and ttl_milliseconds(0.0015) == 2
    for ttl in (0, -1, 0.0001):
        with pytest.raises(ValueError):
            ttl_milliseconds(ttl)


@pytest.mark.parametrize(
    "cls,module", [(RedisConnector, "redis.asyncio"), (SyncRedisConnector, "redis")], ids=["async", "sync"]
)
async def test_a_missing_library_is_reported(cls: Any, module: str, monkeypatch: Any):
    monkeypatch.setitem(sys.modules, module, None)
    with pytest.raises(ConnectorDependencyError, match=r"multids\[redis\]"):
        await _get(cls().get("a"))

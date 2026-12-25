"""Async Redis connector for caching, lookups and publish/subscribe."""

from __future__ import annotations

import asyncio
import json
from functools import partial
from typing import Any, AsyncIterable, AsyncIterator, Awaitable, Callable, Iterable, Mapping, Optional, TypeVar
from urllib.parse import unquote, urlsplit, urlunsplit

from ..batches import aiter_batches
from ..contracts import (
    BulkWriteResult,
    Capabilities,
    ObjectInfo,
    ObjectPage,
    ObjectRef,
    PoolConfig,
    RedisMessage,
    SchemaDescription,
    WriteResult,
)
from ..error_mapping import map_redis_error
from ..errors import ConnectorDependencyError, ConnectorError, ConnectorOperationError
from ..interfaces import AsyncConnectorContext, Connector
from ..reliability import RetryConfig, is_connection_failure, run_operation
from ..schema import dump_json
from ..telemetry import Telemetry
from ._secret import Secret

_BACKEND = "redis"
_INSTALL_HINT = "redis is required; install it with `pip install multids[redis]`"

T = TypeVar("T")


def ttl_milliseconds(ttl: float | None) -> Optional[int]:
    """Convert a time to live in seconds to the value for Redis."""
    if ttl is None:
        return None
    milliseconds = round(ttl * 1000)
    if milliseconds <= 0:
        raise ValueError("ttl must be greater than zero")
    return milliseconds


def match_prefix(prefix: str) -> str:
    """Return the Redis pattern for all keys with this prefix."""
    return "".join(f"\\{char}" if char in "*?[]\\" else char for char in prefix) + "*"


def to_message(raw: Mapping[str, Any]) -> RedisMessage:
    channel, data = raw["channel"], raw["data"]
    return RedisMessage(channel=channel.decode("utf-8") if isinstance(channel, bytes) else channel, data=data)


def use_password(url: str, password: Secret) -> tuple[str, Any]:
    """Return the URL without its user, and the object that gives redis-py the user and the current password."""
    from redis.credentials import CredentialProvider

    parts = urlsplit(url)
    user = unquote(parts.username or "")

    class Password(CredentialProvider):
        def _pair(self, value: Any) -> Any:
            password.used = value
            return (user, value) if user else (value,)

        def get_credentials(self) -> Any:
            return self._pair(password.get())

        async def get_credentials_async(self) -> Any:
            return self._pair(await password.aget())

    return urlunsplit(parts._replace(netloc=parts.netloc.rpartition("@")[2])), Password()


class RedisSubscription:
    """Messages of one or more channels, from :meth:`RedisConnector.subscribe`.

    Iterate over it with ``async for``. With ``async with``, the subscription is
    active as soon as the block starts, so no later message is missed.
    """

    def __init__(self, connector: "RedisConnector", channels: tuple[str, ...]):
        if not channels:
            raise ValueError("at least one channel is required")
        self._connector = connector
        self._channels = channels
        self._pubsub: Any = None

    async def _read(self, ignore: bool) -> Any:
        try:
            return await self._pubsub.get_message(ignore_subscribe_messages=ignore, timeout=1.0)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            # Messages sent in the meantime are lost, so the caller has to know.
            raise map_redis_error(exc, operation="redis.subscribe") from exc

    async def __aenter__(self) -> "RedisSubscription":
        async def subscribe() -> None:
            await self.close()
            self._pubsub = self._connector._get_client().pubsub()
            await self._pubsub.subscribe(*self._channels)
            confirmed = 0
            while confirmed < len(set(self._channels)):
                message = await self._read(ignore=False)
                confirmed += message is not None and message["type"] == "subscribe"

        try:
            await self._connector._call("subscribe", subscribe)
        except BaseException:
            await self.close()
            raise
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, traceback: Any) -> None:
        await self.close()

    async def __aiter__(self) -> AsyncIterator[RedisMessage]:
        started_here = self._pubsub is None
        if started_here:
            await self.__aenter__()
        try:
            while self._pubsub is not None:
                message = await self._read(ignore=True)
                if message is not None:
                    yield to_message(message)
        finally:
            if started_here:
                await self.close()

    async def close(self) -> None:
        """End the subscription."""
        pubsub, self._pubsub = self._pubsub, None
        if pubsub is not None:
            await pubsub.aclose()


class RedisConnector(AsyncConnectorContext, Connector):
    """Async Redis connector.

    Keys are text and values are bytes. Use it next to a transfer: to cache
    lookups with :meth:`cached`, or to announce finished work with
    :meth:`publish`. It is not meant as the source or destination of a bulk
    transfer.
    """

    def __init__(
        self,
        url: str = "redis://localhost:6379/0",
        *,
        password: str | Callable[[], Any] | None = None,
        max_retries: int = 3,
        backoff_factor: float = 0.5,
        max_backoff: float = 30.0,
        timeout: float | None = 30.0,
        telemetry: Telemetry | None = None,
        pool_config: PoolConfig | None = None,
    ):
        self._url = url
        self._password = None if password is None else Secret(password)
        self.retry_config = RetryConfig(max_retries, backoff_factor, max_backoff, timeout)
        self.telemetry = telemetry or Telemetry()
        self._pool_config = pool_config
        self._client: Any = None

    @property
    def capabilities(self) -> Capabilities:
        return Capabilities(read=True, write=True, streaming=True)

    def _get_client(self) -> Any:
        if self._client is None:
            try:
                from redis.asyncio import BlockingConnectionPool, Redis
                from redis.asyncio.retry import Retry
                from redis.backoff import NoBackoff
            except ImportError as exc:
                raise ConnectorDependencyError(_INSTALL_HINT) from exc
            timeout = self.retry_config.timeout
            # This library retries, so that a message is never published twice.
            options: dict[str, Any] = {
                "socket_timeout": timeout,
                "socket_connect_timeout": timeout,
                "retry": Retry(NoBackoff(), 0),
            }
            url = self._url
            if self._password is not None:
                url, options["credential_provider"] = use_password(url, self._password)
            if self._pool_config is None:
                self._client = Redis.from_url(url, **options)
            else:
                pool = BlockingConnectionPool.from_url(
                    url,
                    max_connections=self._pool_config.max_size,
                    timeout=self._pool_config.pool_timeout,
                    **options,
                )
                self._client = Redis.from_pool(pool)
        return self._client

    async def _renew_password(self) -> bool:
        secret = self._password
        return secret is not None and await secret.arenew(secret.used) is not None

    async def _call(self, name: str, operation: Callable[[], Awaitable[T]], *, retry: bool = True) -> T:
        operation_name = f"{_BACKEND}.{name}"

        async def run() -> T:
            try:
                try:
                    return await operation()
                except Exception as exc:
                    # Redis did not run the command yet when it rejects the password.
                    if type(exc).__name__ != "AuthenticationError" or not await self._renew_password():
                        raise
                    return await operation()
            except (ConnectorError, asyncio.CancelledError):
                raise
            except Exception as exc:
                raise map_redis_error(exc, operation=operation_name) from exc

        return await run_operation(
            run,
            config=self.retry_config,
            backend=_BACKEND,
            operation_name=operation_name,
            telemetry=self.telemetry,
            retry=retry,
            retry_if=is_connection_failure,
        )

    # ------------------------------------------------------------------
    # Keys and values
    # ------------------------------------------------------------------

    async def _read_batch(self, keys: list[str]) -> list[Optional[bytes]]:
        return await self._get_client().mget(keys)

    async def _delete_batch(self, keys: list[str]) -> int:
        return await self._get_client().delete(*keys)

    async def get(self, key: str) -> Optional[bytes]:
        """Return the value of a key, or ``None`` when it does not exist."""
        return await self._call("get", lambda: self._get_client().get(key))

    async def set(self, key: str, value: bytes | str, ttl: float | None = None) -> None:
        """Store a value. It expires after ``ttl`` seconds, or never."""
        expiry = ttl_milliseconds(ttl)
        await self._call("set", lambda: self._get_client().set(key, value, px=expiry))

    async def get_json(self, key: str) -> Any:
        """Return the JSON value of a key, or ``None`` when it does not exist."""
        data = await self.get(key)
        return None if data is None else json.loads(data)

    async def set_json(self, key: str, value: Any, ttl: float | None = None) -> None:
        """Store a value as JSON. Decimals become text and dates ISO 8601 text."""
        await self.set(key, dump_json(value), ttl)

    async def get_many(self, keys: Iterable[str] | AsyncIterable[str], batch_size: int = 1_000) -> dict[str, bytes]:
        """Return the values of all keys that exist."""
        found: dict[str, bytes] = {}
        async for batch in aiter_batches(keys, batch_size):
            values = await self._call("get_many", partial(self._read_batch, batch))
            found.update({key: value for key, value in zip(batch, values) if value is not None})
        return found

    async def set_many(
        self, values: Mapping[str, bytes | str], ttl: float | None = None, batch_size: int = 1_000
    ) -> int:
        """Store many values with few requests, and return their number."""
        expiry = ttl_milliseconds(ttl)
        async for batch in aiter_batches(values, batch_size):

            async def write(batch: list[str] = batch) -> None:
                async with self._get_client().pipeline(transaction=False) as pipeline:
                    for key in batch:
                        pipeline.set(key, values[key], px=expiry)
                    await pipeline.execute()

            await self._call("set_many", write)
        return len(values)

    async def delete_keys(self, keys: Iterable[str] | AsyncIterable[str], batch_size: int = 1_000) -> int:
        """Delete keys and return how many of them existed."""
        deleted = 0
        async for batch in aiter_batches(keys, batch_size):
            deleted += await self._call("delete", partial(self._delete_batch, batch))
        return deleted

    async def list_keys(self, prefix: str = "", page_size: int = 1_000) -> AsyncIterator[str]:
        """Yield all keys with this prefix. Redis can return a key twice when keys change in the meantime."""
        cursor: Optional[str] = None
        while True:
            page = await self.list_object_page(ObjectRef(prefix), cursor=cursor, page_size=page_size)
            for item in page.items:
                yield item.key
            cursor = page.next_cursor
            if cursor is None:
                return

    async def cached(self, key: str, load: Callable[[], Any], ttl: float | None = None) -> Any:
        """Return the JSON value of a key. When it is missing, call ``load``, store its result and return it.

        ``load`` can be a normal or an async function. The result is always in
        its JSON form, so it does not depend on whether it came from the cache:
        a decimal, for example, is text both times. ``None`` is cached as well.
        """
        data = await self.get(key)
        if data is None:
            value = load()
            if hasattr(value, "__await__"):
                value = await value
            data = dump_json(value).encode("utf-8")
            await self.set(key, data, ttl)
        return json.loads(data)

    # ------------------------------------------------------------------
    # Publish and subscribe
    # ------------------------------------------------------------------

    async def publish(self, channel: str, message: bytes | str) -> int:
        """Send a message and return the number of subscribers that received it.

        Redis does not store messages: a subscriber that is not connected
        misses them. After a connection error, the message may or may not have
        been sent; it is not sent again automatically.
        """
        return await self._call("publish", lambda: self._get_client().publish(channel, message), retry=False)

    def subscribe(self, *channels: str) -> RedisSubscription:
        """Return the messages of the channels, for use with ``async for``.

        A lost connection raises ``ConnectorConnectionError``, because messages
        may have been missed.
        """
        return RedisSubscription(self, channels)

    # ------------------------------------------------------------------
    # Shared contracts
    # ------------------------------------------------------------------

    async def read_object(self, ref: ObjectRef) -> bytes:
        data = await self.get(ref.key)
        if data is None:
            raise ConnectorOperationError("the Redis key does not exist")
        return data

    async def write_object(self, ref: ObjectRef, data: bytes) -> WriteResult:
        await self.set(ref.key, data)
        return WriteResult(bytes_written=len(data))

    async def list_object_page(
        self, prefix: ObjectRef = ObjectRef(""), *, cursor: Optional[str] = None, page_size: int = 1_000
    ) -> ObjectPage:
        """Return some keys. ``page_size`` is only a hint for Redis, and a page can be empty before the last one."""
        if page_size <= 0:
            raise ValueError("page_size must be greater than zero")
        position, keys = await self._call(
            "scan",
            lambda: self._get_client().scan(int(cursor or 0), match=match_prefix(prefix.key), count=page_size),
        )
        items = tuple(ObjectInfo(key.decode("utf-8")) for key in keys)
        return ObjectPage(items=items, next_cursor=str(position) if int(position) else None)

    async def delete_object_ref(self, ref: ObjectRef) -> WriteResult:
        return WriteResult(items_written=await self.delete_keys([ref.key]))

    async def read(self, target: str, /, **params: Any) -> Any:
        """Return the bytes of the key ``target``, or ``None``."""
        return await self.get(target)

    async def write(self, target: str, data: Any, /, **kwargs: Any) -> WriteResult:
        """Store bytes, text or a JSON value under the key ``target``. ``ttl`` is optional."""
        content = data if isinstance(data, bytes) else (data if isinstance(data, str) else dump_json(data)).encode()
        await self.set(target, content, **kwargs)
        return WriteResult(bytes_written=len(content))

    async def bulk_write(self, target: str, records: Iterable[Mapping[str, Any]], /, **kwargs: Any) -> BulkWriteResult:
        """Not supported: Redis is not a destination for records. Use :meth:`set_many` for many values."""
        raise NotImplementedError("RedisConnector does not support bulk writes; use set_many")

    async def upsert(self, target: str, records: Iterable[Mapping[str, Any]], /, **kwargs: Any) -> BulkWriteResult:
        """Not supported; see :meth:`bulk_write`."""
        raise NotImplementedError("RedisConnector does not support upserts; use set_many")

    async def delete(self, target: str, id: str = "", /, **kwargs: Any) -> WriteResult:
        """Delete the key ``target``, or ``target:id`` when ``id`` is given."""
        return WriteResult(items_written=await self.delete_keys([f"{target}:{id}" if id else target]))

    async def discover_schema(self, target: str, /, **params: Any) -> SchemaDescription:
        """Redis values have no schema; return an empty description."""
        return SchemaDescription(target=target, backend=_BACKEND, fields=())

    async def ping(self) -> bool:
        try:
            return bool(await self._get_client().ping())
        except Exception:
            return False

    async def close(self) -> None:
        client, self._client = self._client, None
        if client is not None:
            await client.aclose()

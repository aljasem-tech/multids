"""Connection strings and passwords that may come from a provider. See :mod:`multids.secret_providers`."""

from __future__ import annotations

import asyncio
import inspect
from typing import Any, Awaitable, Callable, Mapping, TypeVar

T = TypeVar("T")


class Secret:
    """A fixed value, or a function that returns the current value."""

    def __init__(self, value: Any):
        self._value = value
        #: Whether the value can change.
        self.dynamic = callable(value)
        #: The value that was sent last, for a caller that keeps track of it.
        self.used: Any = None

    def get(self) -> Any:
        return self._checked(self._value()) if self.dynamic else self._value

    def renew(self, used: Any) -> Any:
        """Read the value again after ``used`` did not work. Return ``None`` when that gives no other value."""
        if not self.dynamic:
            return None
        try:
            renew = getattr(self._value, "renew", None)
            value = self.get() if renew is None else renew(used)
        except Exception:  # The caller reports the first error, which is the useful one.
            return None
        return None if value == used else value

    def connect(self, open_connection: Callable[[Any], T]) -> T:
        """Call ``open_connection`` with the value, and once more if it fails and the value has changed."""
        value = self.get()
        try:
            return open_connection(value)
        except Exception:
            value = self.renew(value)
            if value is None:
                raise
        return open_connection(value)

    @staticmethod
    def _checked(value: Any) -> Any:
        if inspect.isawaitable(value):
            if inspect.iscoroutine(value):
                value.close()
            raise TypeError("sync connectors need a provider that is not async")
        return value

    async def aget(self) -> Any:
        if not self.dynamic:
            return self._value
        cached = getattr(self._value, "cached", None)
        value = None if cached is None else cached()
        return await self._acall(self._value) if value is None else value

    async def arenew(self, used: Any) -> Any:
        """Like :meth:`renew`."""
        if not self.dynamic:
            return None
        try:
            renew = getattr(self._value, "renew", None)
            value = await (self._acall(self._value) if renew is None else self._acall(renew, used))
        except Exception:
            return None
        return None if value == used else value

    async def aconnect(self, open_connection: Callable[[Any], Awaitable[T]]) -> T:
        """Like :meth:`connect`."""
        value = await self.aget()
        try:
            return await open_connection(value)
        except Exception:
            value = await self.arenew(value)
            if value is None:
                raise
        return await open_connection(value)

    @staticmethod
    async def _acall(function: Callable[..., Any], *args: Any) -> Any:
        """Call a provider. One that is not async may wait for the network, so it runs in a thread."""
        if inspect.iscoroutinefunction(function) or inspect.iscoroutinefunction(getattr(function, "__call__", None)):
            return await function(*args)
        value = await asyncio.to_thread(function, *args)
        return await value if inspect.isawaitable(value) else value


def with_api_key(options: Mapping[str, Any], value: str) -> dict[str, Any]:
    """Add an API key to the options of an HTTP request."""
    return {**options, "headers": {**(options.get("headers") or {}), "Authorization": f"ApiKey {value}"}}


def with_basic_auth(options: Mapping[str, Any], value: Any) -> dict[str, Any]:
    """Add a user name and password, given as ``"name:password"`` or as a pair, to the options of an HTTP request."""
    if isinstance(value, str):
        name, _, password = value.partition(":")
        value = (name, password)
    return {**options, "auth": tuple(value)}

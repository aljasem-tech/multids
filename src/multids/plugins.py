"""Pluggable connector architecture for third-party connectors.

Third-party connectors can plug into multids without forking the core library
by registering themselves under the ``multids.connectors`` entry-point group.

Example third-party package (``pyproject.toml``)::

    [project.entry-points."multids.connectors"]
    redis = "myredis_connector:RedisConnector"
    gcs = "mygcs_connector:GCSConnector"

Then in user code::

    from multids.plugins import get_connector, list_connectors

    RedisConnector = get_connector("redis")
    connector = RedisConnector(host="localhost", port=6379)

Built-in connectors are pre-registered under their canonical names.
"""

from __future__ import annotations

from dataclasses import dataclass
from importlib.metadata import entry_points
from typing import Any, Optional

from .contracts import Capabilities

__all__ = [
    "ConnectorPlugin",
    "PluginRegistry",
    "registry",
    "register_connector",
    "get_connector",
    "get_sync_connector",
    "list_connectors",
    "discover_connectors",
    "create_connector",
    "create_sync_connector",
]


@dataclass(frozen=True)
class ConnectorPlugin:
    """Metadata for a registered connector plugin.

    Attributes
    ----------
    name:
        Canonical plugin name (entry-point name or registration key).
    cls:
        The connector class (subclass of :class:`Connector` or
        :class:`SyncConnector`).
    backend:
        Backend family identifier (e.g. ``"redis"``, ``"gcs"``, ``"opensearch"``).
    capabilities:
        Optional :class:`Capabilities` describing supported operations.
    """

    name: str
    cls: type
    backend: str
    capabilities: Optional[Capabilities] = None


class PluginRegistry:
    """Registry of connector plugins, keyed by plugin name.

    Built-in connectors are pre-registered. Third-party connectors can be added
    via :meth:`register` or discovered from ``multids.connectors`` entry points
    via :meth:`discover_entry_points`.
    """

    def __init__(self) -> None:
        self._plugins: dict[str, ConnectorPlugin] = {}

    def register(self, plugin: ConnectorPlugin) -> None:
        """Register a :class:`ConnectorPlugin`."""
        self._plugins[plugin.name] = plugin

    def register_class(
        self,
        name: str,
        cls: type,
        *,
        backend: str,
        capabilities: Optional[Capabilities] = None,
    ) -> None:
        """Register a connector class directly."""
        self.register(ConnectorPlugin(name=name, cls=cls, backend=backend, capabilities=capabilities))

    def get(self, name: str) -> ConnectorPlugin:
        """Return the registered plugin for ``name``, raising KeyError if missing."""
        if name not in self._plugins:
            raise KeyError(f"connector plugin not registered: {name!r}")
        return self._plugins[name]

    def list(self) -> dict[str, ConnectorPlugin]:
        """Return all registered plugins."""
        return dict(self._plugins)

    def discover_entry_points(self, group: str = "multids.connectors") -> int:
        """Discover and register plugins from installed entry points.

        Returns the number of newly registered plugins.
        """
        count = 0
        try:
            discovered = entry_points(group=group)
        except Exception:
            discovered = []
        for ep in discovered:
            if ep.name in self._plugins:
                continue
            try:
                cls = ep.load()
            except Exception:
                continue
            backend = getattr(cls, "_BACKEND", ep.name)
            capabilities = getattr(cls, "capabilities", None)
            if capabilities is not None and not isinstance(capabilities, Capabilities):
                capabilities = None
            self.register(
                ConnectorPlugin(
                    name=ep.name,
                    cls=cls,
                    backend=backend,
                    capabilities=capabilities,
                )
            )
            count += 1
        return count


#: Global plugin registry. Built-in connectors are pre-registered on import.
registry: PluginRegistry = PluginRegistry()


def register_connector(
    name: str,
    *,
    backend: str,
    capabilities: Optional[Capabilities] = None,
):
    """Decorator to register a connector class in the global registry.

    Usage::

        from multids.plugins import register_connector
        from multids.contracts import Capabilities

        @register_connector("redis", backend="redis",
                            capabilities=Capabilities(read=True, write=True))
        class RedisConnector:
            ...
    """

    def decorator(cls: type) -> type:
        registry.register_class(name, cls, backend=backend, capabilities=capabilities)
        return cls

    return decorator


def get_connector(name: str) -> type:
    """Return the registered async connector class for ``name``.

    Raises :exc:`KeyError` if no plugin is registered under ``name``.
    """
    plugin = registry.get(name)
    return plugin.cls


def get_sync_connector(name: str) -> type:
    """Return the registered sync connector class for ``name``.

    Raises :exc:`KeyError` if no plugin is registered under ``name``.
    """
    plugin = registry.get(name)
    return plugin.cls


def list_connectors() -> dict[str, ConnectorPlugin]:
    """Return all registered connector plugins."""
    return registry.list()


def discover_connectors(group: str = "multids.connectors") -> int:
    """Discover and register third-party connectors from entry points.

    Returns the number of newly registered plugins.
    """
    return registry.discover_entry_points(group=group)


def create_connector(name: str, *args: Any, **kwargs: Any) -> Any:
    """Instantiate the registered connector class for ``name``.

    Parameters are forwarded to the connector constructor.
    """
    cls = get_connector(name)
    return cls(*args, **kwargs)


def create_sync_connector(name: str, *args: Any, **kwargs: Any) -> Any:
    """Instantiate the registered sync connector class for ``name``.

    Parameters are forwarded to the connector constructor.
    """
    cls = get_sync_connector(name)
    return cls(*args, **kwargs)


# Pre-register built-in connectors so they are available via the plugin API.
from .connectors.athena import AthenaConnector  # noqa: E402
from .connectors.azure_blob import AzureBlobConnector  # noqa: E402
from .connectors.gcs import GCSConnector  # noqa: E402
from .connectors.local import LocalConnector  # noqa: E402
from .connectors.mssql import MSSQLConnector  # noqa: E402
from .connectors.opensearch import OpenSearchConnector  # noqa: E402
from .connectors.postgres import PostgreSQLConnector  # noqa: E402
from .connectors.redis import RedisConnector  # noqa: E402
from .connectors.s3 import S3Connector  # noqa: E402
from .connectors.sql import MySQLConnector, SQLConnectorBase  # noqa: E402
from .connectors.sync.athena import SyncAthenaConnector  # noqa: E402
from .connectors.sync.azure_blob import SyncAzureBlobConnector  # noqa: E402
from .connectors.sync.gcs import SyncGCSConnector  # noqa: E402
from .connectors.sync.local import SyncLocalConnector  # noqa: E402
from .connectors.sync.mssql import SyncMSSQLConnector  # noqa: E402
from .connectors.sync.opensearch import SyncOpenSearchConnector  # noqa: E402
from .connectors.sync.postgres import SyncPostgreSQLConnector  # noqa: E402
from .connectors.sync.redis import SyncRedisConnector  # noqa: E402
from .connectors.sync.s3 import SyncS3Connector  # noqa: E402
from .connectors.sync.sql import SyncMySQLConnector, SyncSQLConnectorBase  # noqa: E402

# Backend identifiers for built-in connectors.
_BACKEND_MAP: dict[type, str] = {
    LocalConnector: "local",
    SyncLocalConnector: "local",
    S3Connector: "s3",
    SyncS3Connector: "s3",
    AthenaConnector: "athena",
    SyncAthenaConnector: "athena",
    OpenSearchConnector: "opensearch",
    SyncOpenSearchConnector: "opensearch",
    SQLConnectorBase: "sql",
    MySQLConnector: "mysql",
    SyncSQLConnectorBase: "sql",
    SyncMySQLConnector: "mysql",
    PostgreSQLConnector: "postgres",
    SyncPostgreSQLConnector: "postgres",
    MSSQLConnector: "mssql",
    SyncMSSQLConnector: "mssql",
    AzureBlobConnector: "azure",
    SyncAzureBlobConnector: "azure",
    GCSConnector: "gcs",
    SyncGCSConnector: "gcs",
    RedisConnector: "redis",
    SyncRedisConnector: "redis",
}

for _name, _cls, _is_sync in [
    ("local", LocalConnector, False),
    ("sync_local", SyncLocalConnector, True),
    ("s3", S3Connector, False),
    ("sync_s3", SyncS3Connector, True),
    ("athena", AthenaConnector, False),
    ("sync_athena", SyncAthenaConnector, True),
    ("opensearch", OpenSearchConnector, False),
    ("sync_opensearch", SyncOpenSearchConnector, True),
    ("sql", SQLConnectorBase, False),
    ("mysql", MySQLConnector, False),
    ("sync_sql", SyncSQLConnectorBase, True),
    ("sync_mysql", SyncMySQLConnector, True),
    ("postgres", PostgreSQLConnector, False),
    ("sync_postgres", SyncPostgreSQLConnector, True),
    ("mssql", MSSQLConnector, False),
    ("sync_mssql", SyncMSSQLConnector, True),
    ("azure_blob", AzureBlobConnector, False),
    ("sync_azure_blob", SyncAzureBlobConnector, True),
    ("gcs", GCSConnector, False),
    ("sync_gcs", SyncGCSConnector, True),
    ("redis", RedisConnector, False),
    ("sync_redis", SyncRedisConnector, True),
]:
    _capabilities = getattr(_cls, "capabilities", None)
    if _capabilities is not None and not isinstance(_capabilities, Capabilities):
        _capabilities = None
    registry.register_class(
        _name,
        _cls,
        backend=_BACKEND_MAP[_cls],
        capabilities=_capabilities,
    )

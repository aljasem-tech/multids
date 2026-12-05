import pytest

from multids.contracts import Capabilities
from multids.plugins import (
    ConnectorPlugin,
    PluginRegistry,
    create_connector,
    create_sync_connector,
    discover_connectors,
    get_connector,
    get_sync_connector,
    list_connectors,
    register_connector,
)


class FakeAsyncConnector:
    _BACKEND = "fake"

    capabilities = Capabilities(read=True, write=True, streaming=False)

    def __init__(self, host: str = "localhost"):
        self.host = host


class FakeSyncConnector:
    _BACKEND = "fake_sync"

    capabilities = Capabilities(read=True, write=False, streaming=True)

    def __init__(self, path: str = "/tmp"):
        self.path = path


def test_connector_plugin_is_frozen():
    plugin = ConnectorPlugin(
        name="fake",
        cls=FakeAsyncConnector,
        backend="fake",
        capabilities=Capabilities(read=True, write=True, streaming=False),
    )
    assert plugin.name == "fake"
    assert plugin.cls is FakeAsyncConnector
    assert plugin.backend == "fake"
    assert plugin.capabilities.read is True
    with pytest.raises(AttributeError):
        plugin.name = "changed"


def test_plugin_registry_register_and_get():
    reg = PluginRegistry()
    reg.register_class("fake_async", FakeAsyncConnector, backend="fake")
    plugin = reg.get("fake_async")
    assert plugin.cls is FakeAsyncConnector
    assert plugin.backend == "fake"

    with pytest.raises(KeyError, match="not registered"):
        reg.get("nonexistent")


def test_plugin_registry_list():
    reg = PluginRegistry()
    reg.register_class("a", FakeAsyncConnector, backend="fake")
    reg.register_class("b", FakeSyncConnector, backend="fake_sync")
    names = set(reg.list().keys())
    assert names == {"a", "b"}


def test_register_connector_decorator():
    # Use a fresh registry to avoid polluting the global one
    from multids.plugins import registry as _reg

    original = dict(_reg.list())

    try:

        @register_connector("test_plugin", backend="test", capabilities=Capabilities(read=True))
        class TestPluginConnector:
            _BACKEND = "test"

        assert _reg.get("test_plugin").cls is TestPluginConnector
        assert _reg.get("test_plugin").backend == "test"
        assert _reg.get("test_plugin").capabilities.read is True
    finally:
        _reg._plugins.clear()
        _reg._plugins.update(original)


def test_global_registry_has_builtins():
    names = set(list_connectors().keys())
    expected = {
        "local",
        "sync_local",
        "s3",
        "sync_s3",
        "athena",
        "sync_athena",
        "opensearch",
        "sync_opensearch",
        "sql",
        "mysql",
        "sync_sql",
        "sync_mysql",
        "postgres",
        "sync_postgres",
        "mssql",
        "sync_mssql",
    }
    assert expected.issubset(names)


def test_get_connector_returns_builtin_class():
    cls = get_connector("local")
    from multids.connectors.local import LocalConnector

    assert cls is LocalConnector


def test_get_sync_connector_returns_builtin_class():
    cls = get_sync_connector("sync_local")
    from multids.connectors.sync.local import SyncLocalConnector

    assert cls is SyncLocalConnector


def test_create_connector_instantiates():
    connector = create_connector("local")
    from multids.connectors.local import LocalConnector

    assert isinstance(connector, LocalConnector)


def test_create_sync_connector_instantiates():
    connector = create_sync_connector("sync_local")
    from multids.connectors.sync.local import SyncLocalConnector

    assert isinstance(connector, SyncLocalConnector)


def test_discover_connectors_returns_count():
    count = discover_connectors()
    assert isinstance(count, int)
    assert count >= 0

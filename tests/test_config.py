"""Tests for multids YAML/JSON configuration loading (Phase 4)."""

from __future__ import annotations

import json

import pytest
import yaml

from multids.config import (
    ConnectorConfig,
    MultidsConfig,
    OpenSearchConnectorSettings,
    PostgreSQLConnectorSettings,
    S3ConnectorSettings,
    SyncOpenSearchConnectorSettings,
    SyncPostgreSQLConnectorSettings,
    SyncS3ConnectorSettings,
    connector_from_config,
    connector_from_config_section,
    load_config,
    save_config,
)

# ---------------------------------------------------------------------------
# Settings models
# ---------------------------------------------------------------------------


def test_s3_settings_defaults():
    s = S3ConnectorSettings()
    assert s.region_name is None
    assert s.part_size == 8 * 1024 * 1024
    assert s.max_concurrency == 4


def test_s3_settings_from_dict():
    s = S3ConnectorSettings(region_name="us-west-2", max_retries=5)
    assert s.region_name == "us-west-2"
    assert s.max_retries == 5


def test_opensearch_settings_basic_auth():
    s = OpenSearchConnectorSettings(
        base_url="https://os.example.com",
        basic_auth_username="user",
        basic_auth_password="pass",
    )
    assert s.basic_auth == ("user", "pass")


def test_sync_opensearch_settings_basic_auth():
    s = SyncOpenSearchConnectorSettings(
        base_url="https://os.example.com",
        basic_auth_username="user",
        basic_auth_password="pass",
    )
    assert s.basic_auth == ("user", "pass")


def test_postgres_settings():
    s = PostgreSQLConnectorSettings(dsn="postgresql://localhost:5432/db", max_retries=5)
    assert s.dsn == "postgresql://localhost:5432/db"
    assert s.max_retries == 5


def test_sync_postgres_settings():
    s = SyncPostgreSQLConnectorSettings(dsn="postgresql://localhost:5432/db")
    assert s.dsn == "postgresql://localhost:5432/db"


def test_sync_s3_settings():
    s = SyncS3ConnectorSettings(region_name="eu-west-1", max_retries=5)
    assert s.region_name == "eu-west-1"
    assert s.max_retries == 5


# ---------------------------------------------------------------------------
# MultidsConfig / ConnectorConfig
# ---------------------------------------------------------------------------


def test_multids_config_empty():
    cfg = MultidsConfig()
    assert cfg.connectors == {}


def test_multids_config_with_connectors():
    cfg = MultidsConfig(
        connectors={
            "s3_main": ConnectorConfig(type="s3", settings={"region_name": "us-east-1"}),
            "os_main": ConnectorConfig(type="opensearch", settings={"base_url": "https://os.example.com"}),
        }
    )
    assert set(cfg.connectors.keys()) == {"s3_main", "os_main"}
    assert cfg.connectors["s3_main"].type == "s3"
    assert cfg.connectors["os_main"].settings["base_url"] == "https://os.example.com"


# ---------------------------------------------------------------------------
# load_config: YAML
# ---------------------------------------------------------------------------


def test_load_config_yaml(tmp_path):
    cfg_path = tmp_path / "config.yaml"
    cfg_path.write_text(
        """
connectors:
  s3_main:
    type: s3
    settings:
      region_name: us-east-1
      max_retries: 5
  os_main:
    type: opensearch
    settings:
      base_url: https://os.example.com:9200
      api_key: secret-key
""",
        encoding="utf-8",
    )
    cfg = load_config(cfg_path)
    assert set(cfg.connectors.keys()) == {"s3_main", "os_main"}
    assert cfg.connectors["s3_main"].type == "s3"
    assert cfg.connectors["s3_main"].settings["region_name"] == "us-east-1"
    assert cfg.connectors["s3_main"].settings["max_retries"] == 5
    assert cfg.connectors["os_main"].settings["base_url"] == "https://os.example.com:9200"
    assert cfg.connectors["os_main"].settings["api_key"] == "secret-key"


def test_load_config_json(tmp_path):
    cfg_path = tmp_path / "config.json"
    cfg_path.write_text(
        json.dumps(
            {
                "connectors": {
                    "s3_main": {
                        "type": "s3",
                        "settings": {"region_name": "us-east-1"},
                    }
                }
            }
        ),
        encoding="utf-8",
    )
    cfg = load_config(cfg_path)
    assert cfg.connectors["s3_main"].type == "s3"
    assert cfg.connectors["s3_main"].settings["region_name"] == "us-east-1"


def test_load_config_file_not_found():
    with pytest.raises(FileNotFoundError):
        load_config("/nonexistent/path/config.yaml")


def test_load_config_unsupported_format(tmp_path):
    cfg_path = tmp_path / "config.toml"
    cfg_path.write_text("foo = 1", encoding="utf-8")
    with pytest.raises(ValueError, match="unsupported config file format"):
        load_config(cfg_path)


def test_load_config_empty_file(tmp_path):
    cfg_path = tmp_path / "empty.yaml"
    cfg_path.write_text("", encoding="utf-8")
    cfg = load_config(cfg_path)
    assert cfg.connectors == {}


# ---------------------------------------------------------------------------
# Env var substitution
# ---------------------------------------------------------------------------


def test_env_substitution_yaml(tmp_path, monkeypatch):
    monkeypatch.setenv("OS_BASE_URL", "https://os.example.com")
    monkeypatch.setenv("OS_API_KEY", "my-secret-key")
    cfg_path = tmp_path / "config.yaml"
    cfg_path.write_text(
        """
connectors:
  os_main:
    type: opensearch
    settings:
      base_url: ${OS_BASE_URL}
      api_key: ${OS_API_KEY}
""",
        encoding="utf-8",
    )
    cfg = load_config(cfg_path)
    assert cfg.connectors["os_main"].settings["base_url"] == "https://os.example.com"
    assert cfg.connectors["os_main"].settings["api_key"] == "my-secret-key"


def test_env_substitution_with_default(tmp_path, monkeypatch):
    # VAR not set, should use default
    monkeypatch.delenv("MISSING_VAR", raising=False)
    cfg_path = tmp_path / "config.yaml"
    cfg_path.write_text(
        """
connectors:
  s3_main:
    type: s3
    settings:
      region_name: ${MISSING_VAR:us-west-2}
""",
        encoding="utf-8",
    )
    cfg = load_config(cfg_path)
    assert cfg.connectors["s3_main"].settings["region_name"] == "us-west-2"


def test_env_substitution_no_default_missing(tmp_path, monkeypatch):
    monkeypatch.delenv("MISSING_VAR", raising=False)
    cfg_path = tmp_path / "config.yaml"
    cfg_path.write_text(
        """
connectors:
  s3_main:
    type: s3
    settings:
      region_name: ${MISSING_VAR}
""",
        encoding="utf-8",
    )
    cfg = load_config(cfg_path)
    assert cfg.connectors["s3_main"].settings["region_name"] == ""


# ---------------------------------------------------------------------------
# save_config
# ---------------------------------------------------------------------------


def test_save_config_yaml(tmp_path):
    cfg = MultidsConfig(
        connectors={
            "s3_main": ConnectorConfig(type="s3", settings={"region_name": "us-east-1"}),
        }
    )
    out_path = tmp_path / "out.yaml"
    save_config(cfg, out_path, format="yaml")
    data = yaml.safe_load(out_path.read_text(encoding="utf-8"))
    assert data["connectors"]["s3_main"]["type"] == "s3"
    assert data["connectors"]["s3_main"]["settings"]["region_name"] == "us-east-1"


def test_save_config_json(tmp_path):
    cfg = MultidsConfig(
        connectors={
            "s3_main": ConnectorConfig(type="s3", settings={"region_name": "us-east-1"}),
        }
    )
    out_path = tmp_path / "out.json"
    save_config(cfg, out_path, format="json")
    data = json.loads(out_path.read_text(encoding="utf-8"))
    assert data["connectors"]["s3_main"]["type"] == "s3"
    assert data["connectors"]["s3_main"]["settings"]["region_name"] == "us-east-1"


def test_save_config_unsupported_format(tmp_path):
    cfg = MultidsConfig()
    with pytest.raises(ValueError, match="unsupported format"):
        save_config(cfg, tmp_path / "out.toml", format="toml")


# ---------------------------------------------------------------------------
# connector_from_config / connector_from_config_section
# ---------------------------------------------------------------------------


def test_connector_from_config_section_s3():
    conn = connector_from_config_section("s3", {"region_name": "us-west-2"})
    s3_mod = __import__("multids.connectors.s3", fromlist=["S3Connector"])
    assert isinstance(conn, s3_mod.S3Connector)
    assert conn._region == "us-west-2"


def test_connector_from_config_section_opensearch():
    conn = connector_from_config_section("opensearch", {"base_url": "https://os.example.com"})
    os_mod = __import__("multids.connectors.opensearch", fromlist=["OpenSearchConnector"])
    assert isinstance(conn, os_mod.OpenSearchConnector)
    assert conn._base == "https://os.example.com"


def test_connector_from_config_section_postgres():
    conn = connector_from_config_section("postgres", {"dsn": "postgresql://localhost:5432/db"})
    pg_mod = __import__("multids.connectors.postgres", fromlist=["PostgreSQLConnector"])
    assert isinstance(conn, pg_mod.PostgreSQLConnector)
    assert conn._dsn == "postgresql://localhost:5432/db"


def test_connector_from_config_section_local():
    conn = connector_from_config_section("local", {"base_path": "/tmp/data"})
    local_mod = __import__("multids.connectors.local", fromlist=["LocalConnector"])
    assert isinstance(conn, local_mod.LocalConnector)


def test_connector_from_config_section_sync_s3():
    conn = connector_from_config_section("sync.s3", {"region_name": "eu-west-1"})
    assert isinstance(conn, __import__("multids.connectors.sync.s3", fromlist=["SyncS3Connector"]).SyncS3Connector)


def test_connector_from_config_section_sync_opensearch():
    conn = connector_from_config_section("sync.opensearch", {"base_url": "https://os.example.com"})
    assert isinstance(
        conn,
        __import__("multids.connectors.sync.opensearch", fromlist=["SyncOpenSearchConnector"]).SyncOpenSearchConnector,
    )


def test_connector_from_config_section_sync_postgres():
    conn = connector_from_config_section("sync.postgres", {"dsn": "postgresql://localhost:5432/db"})
    assert isinstance(
        conn,
        __import__("multids.connectors.sync.postgres", fromlist=["SyncPostgreSQLConnector"]).SyncPostgreSQLConnector,
    )


def test_connector_from_config_section_sync_local():
    conn = connector_from_config_section("sync.local", {"base_path": "/tmp/data"})
    assert isinstance(
        conn,
        __import__("multids.connectors.sync.local", fromlist=["SyncLocalConnector"]).SyncLocalConnector,
    )


def test_connector_from_config_section_unknown_type():
    with pytest.raises(ValueError, match="unknown connector type"):
        connector_from_config_section("nonexistent", {})


def test_connector_from_config_section_invalid_settings():
    with pytest.raises(ValueError):
        connector_from_config_section("s3", {"part_size": "not-an-int"})


def test_connector_from_config_named_section(tmp_path):
    cfg_path = tmp_path / "config.yaml"
    cfg_path.write_text(
        """
connectors:
  my_s3:
    type: s3
    settings:
      region_name: us-east-1
""",
        encoding="utf-8",
    )
    cfg = load_config(cfg_path)
    conn = connector_from_config(cfg, "my_s3")
    assert isinstance(conn, __import__("multids.connectors.s3", fromlist=["S3Connector"]).S3Connector)
    assert conn._region == "us-east-1"


def test_connector_from_config_missing_section():
    cfg = MultidsConfig()
    with pytest.raises(KeyError, match="connector 'missing' not found"):
        connector_from_config(cfg, "missing")


# ---------------------------------------------------------------------------
# Round-trip: save then load
# ---------------------------------------------------------------------------


def test_round_trip_yaml(tmp_path):
    original = MultidsConfig(
        connectors={
            "s3_main": ConnectorConfig(type="s3", settings={"region_name": "us-east-1", "max_retries": 5}),
            "os_main": ConnectorConfig(type="opensearch", settings={"base_url": "https://os.example.com"}),
        }
    )
    out_path = tmp_path / "roundtrip.yaml"
    save_config(original, out_path, format="yaml")
    loaded = load_config(out_path)
    assert set(loaded.connectors.keys()) == {"s3_main", "os_main"}
    assert loaded.connectors["s3_main"].type == "s3"
    assert loaded.connectors["s3_main"].settings["region_name"] == "us-east-1"
    assert loaded.connectors["s3_main"].settings["max_retries"] == 5
    assert loaded.connectors["os_main"].settings["base_url"] == "https://os.example.com"


def test_round_trip_json(tmp_path):
    original = MultidsConfig(
        connectors={
            "sync_s3": ConnectorConfig(type="sync.s3", settings={"region_name": "eu-west-1"}),
        }
    )
    out_path = tmp_path / "roundtrip.json"
    save_config(original, out_path, format="json")
    loaded = load_config(out_path)
    assert loaded.connectors["sync_s3"].type == "sync.s3"
    assert loaded.connectors["sync_s3"].settings["region_name"] == "eu-west-1"


@pytest.mark.parametrize(
    "kind,settings,expected",
    [
        ("azure_blob", {"account_url": "https://a.invalid", "part_size": 1024}, {"part_size": 1024}),
        ("gcs", {"project": "p", "max_concurrency": 2}, {"max_concurrency": 2, "part_size": 8 * 1024 * 1024}),
        ("redis", {"url": "redis://cache:6379/1"}, {"_url": "redis://cache:6379/1"}),
    ],
)
@pytest.mark.parametrize("prefix", ["", "sync."])
def test_cloud_and_cache_connectors(prefix, kind, settings, expected):
    connector = connector_from_config_section(prefix + kind, settings)
    assert type(connector).__name__.startswith("Sync") == bool(prefix)
    assert {name: getattr(connector, name) for name in expected} == expected

    from multids.plugins import get_connector

    assert get_connector(prefix.replace(".", "_") + kind) is type(connector)

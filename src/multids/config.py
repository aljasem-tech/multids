"""Configuration loading for multids connectors from YAML/JSON files and environment.

Provides pydantic-based settings models for each connector backend, a unified
config container, and helpers to load/save configuration and instantiate
connectors from config sections.

Environment variable substitution is supported in any string config value using
the ``${VAR_NAME}`` syntax (optional ``${VAR_NAME:default}`` form).
"""

from __future__ import annotations

import json
import os
import re
from pathlib import Path
from typing import Any, Callable, Optional

import yaml
from pydantic import BaseModel, Field, model_validator

from .connectors.athena import AthenaConnector
from .connectors.azure_blob import AzureBlobConnector
from .connectors.gcs import GCSConnector
from .connectors.local import LocalConnector
from .connectors.mssql import MSSQLConnector
from .connectors.opensearch import OpenSearchConnector
from .connectors.postgres import PostgreSQLConnector
from .connectors.redis import RedisConnector
from .connectors.s3 import S3Connector
from .connectors.sql import MySQLConnector
from .connectors.sync.athena import SyncAthenaConnector
from .connectors.sync.azure_blob import SyncAzureBlobConnector
from .connectors.sync.gcs import SyncGCSConnector
from .connectors.sync.local import SyncLocalConnector
from .connectors.sync.mssql import SyncMSSQLConnector
from .connectors.sync.opensearch import SyncOpenSearchConnector
from .connectors.sync.postgres import SyncPostgreSQLConnector
from .connectors.sync.redis import SyncRedisConnector
from .connectors.sync.s3 import SyncS3Connector
from .connectors.sync.sql import SyncMySQLConnector
from .contracts import PoolConfig
from .secret_providers import AWSSecret, EnvironmentSecret, FileSecret, SecretProvider, VaultSecret

_ENV_SUB = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?::([^}]*))?\}")


def _substitute_env(value: str) -> str:
    """Replace ``${VAR}`` or ``${VAR:default}`` references in a string."""

    def repl(match: re.Match[str]) -> str:
        name = match.group(1)
        default = match.group(2)
        return os.environ.get(name, default if default is not None else "")

    return _ENV_SUB.sub(repl, value)


def _substitute_in_dict(data: Any) -> Any:
    """Recursively substitute env vars in all string values of a mapping."""
    if isinstance(data, dict):
        return {k: _substitute_in_dict(v) for k, v in data.items()}
    if isinstance(data, list):
        return [_substitute_in_dict(v) for v in data]
    if isinstance(data, str):
        return _substitute_env(data)
    return data


# ---------------------------------------------------------------------------
# Connector settings models
# ---------------------------------------------------------------------------


class S3ConnectorSettings(BaseModel):
    """Settings for :class:`~multids.connectors.s3.S3Connector`."""

    region_name: Optional[str] = None
    endpoint_url: Optional[str] = None
    part_size: int = 8 * 1024 * 1024
    max_concurrency: int = 4
    spill_to_disk_threshold: int = 32 * 1024 * 1024
    enforce_min_part_size: bool = False
    min_multipart_upload_size: int = 5 * 1024 * 1024
    max_retries: int = 3
    backoff_factor: float = 0.5
    max_backoff: float = 30.0
    timeout: Optional[float] = 300.0
    pool_max_size: Optional[int] = None


class SyncS3ConnectorSettings(BaseModel):
    """Settings for :class:`~multids.connectors.sync.s3.SyncS3Connector`."""

    region_name: str = "eu-central-1"
    aws_access_key_id: Optional[str] = None
    aws_secret_access_key: Optional[str] = None
    session_token: Optional[str] = None
    profile_name: Optional[str] = None
    endpoint_url: Optional[str] = None
    part_size: int = 8 * 1024 * 1024
    max_retries: int = 3
    backoff_factor: float = 0.5
    max_backoff: float = 30.0
    pool_max_size: Optional[int] = None


class OpenSearchConnectorSettings(BaseModel):
    """Settings for :class:`~multids.connectors.opensearch.OpenSearchConnector`."""

    base_url: str
    api_key: Optional[str] = None
    basic_auth_username: Optional[str] = None
    basic_auth_password: Optional[str] = None
    basic_auth: Optional[tuple[str, str]] = None
    timeout: float = 30.0
    max_retries: int = 3
    backoff_factor: float = 0.5
    max_backoff: float = 30.0
    pool_max_keepalive: int = 5
    pool_keepalive_expiry: float = 30.0

    @model_validator(mode="after")
    def _build_basic_auth(self) -> "OpenSearchConnectorSettings":
        if self.basic_auth is not None:
            return self
        if self.basic_auth_username and self.basic_auth_password:
            object.__setattr__(self, "basic_auth", (self.basic_auth_username, self.basic_auth_password))
        return self


class SyncOpenSearchConnectorSettings(BaseModel):
    """Settings for :class:`~multids.connectors.sync.opensearch.SyncOpenSearchConnector`."""

    base_url: str
    api_key: Optional[str] = None
    basic_auth_username: Optional[str] = None
    basic_auth_password: Optional[str] = None
    basic_auth: Optional[tuple[str, str]] = None
    timeout: float = 30.0
    max_retries: int = 3
    backoff_factor: float = 0.5
    max_backoff: float = 30.0
    pool_max_keepalive: int = 5
    pool_keepalive_expiry: float = 30.0

    @model_validator(mode="after")
    def _build_basic_auth(self) -> "SyncOpenSearchConnectorSettings":
        if self.basic_auth is not None:
            return self
        if self.basic_auth_username and self.basic_auth_password:
            object.__setattr__(self, "basic_auth", (self.basic_auth_username, self.basic_auth_password))
        return self


class PostgreSQLConnectorSettings(BaseModel):
    """Settings for :class:`~multids.connectors.postgres.PostgreSQLConnector`."""

    dsn: str
    max_retries: int = 3
    backoff_factor: float = 0.5
    max_backoff: float = 30.0
    timeout: Optional[float] = 30.0
    pool_max_size: Optional[int] = None
    pool_min_size: Optional[int] = None
    pool_timeout: Optional[float] = None


class SyncPostgreSQLConnectorSettings(BaseModel):
    """Settings for :class:`~multids.connectors.sync.postgres.SyncPostgreSQLConnector`."""

    dsn: str
    max_retries: int = 3
    backoff_factor: float = 0.5
    max_backoff: float = 30.0
    pool_max_size: Optional[int] = None
    pool_min_size: Optional[int] = None
    pool_timeout: Optional[float] = None
    pool_max_lifetime: Optional[float] = None


class MySQLConnectorSettings(BaseModel):
    """Settings for :class:`~multids.connectors.sql.MySQLConnector`."""

    url: str
    max_retries: int = 3
    backoff_factor: float = 0.5
    max_backoff: float = 30.0
    timeout: Optional[float] = 30.0
    pool_max_size: Optional[int] = None
    pool_min_size: Optional[int] = None
    pool_timeout: Optional[float] = None
    pool_max_overflow: Optional[int] = None
    pool_max_lifetime: Optional[float] = None


class SyncMySQLConnectorSettings(BaseModel):
    """Settings for :class:`~multids.connectors.sync.sql.SyncMySQLConnector`."""

    url: str
    max_retries: int = 3
    backoff_factor: float = 0.5
    max_backoff: float = 30.0
    pool_max_size: Optional[int] = None
    pool_min_size: Optional[int] = None
    pool_timeout: Optional[float] = None
    pool_max_overflow: Optional[int] = None
    pool_max_lifetime: Optional[float] = None


class MSSQLConnectorSettings(BaseModel):
    """Settings for :class:`~multids.connectors.mssql.MSSQLConnector`."""

    dsn: Optional[str] = None
    user: Optional[str] = None
    password: Optional[str] = None
    host: Optional[str] = None
    port: Optional[int] = None
    database: Optional[str] = None
    max_retries: int = 3
    backoff_factor: float = 0.5
    max_backoff: float = 30.0
    timeout: Optional[float] = 30.0
    pool_max_size: Optional[int] = None
    pool_min_size: Optional[int] = None
    pool_timeout: Optional[float] = None


class SyncMSSQLConnectorSettings(BaseModel):
    """Settings for :class:`~multids.connectors.sync.mssql.SyncMSSQLConnector`."""

    dsn: Optional[str] = None
    user: Optional[str] = None
    password: Optional[str] = None
    host: Optional[str] = None
    port: Optional[int] = None
    database: Optional[str] = None
    max_retries: int = 3
    backoff_factor: float = 0.5
    max_backoff: float = 30.0
    pool_max_size: Optional[int] = None
    pool_min_size: Optional[int] = None
    pool_timeout: Optional[float] = None


class AthenaConnectorSettings(BaseModel):
    """Settings for :class:`~multids.connectors.athena.AthenaConnector`."""

    region_name: Optional[str] = None
    workgroup: Optional[str] = None
    database: Optional[str] = None
    output_location: Optional[str] = None
    poll_interval: float = 1.0
    max_wait: float = 300.0
    max_retries: int = 3
    backoff_factor: float = 0.5
    max_backoff: float = 30.0
    timeout: Optional[float] = 60.0


class SyncAthenaConnectorSettings(BaseModel):
    """Settings for :class:`~multids.connectors.sync.athena.SyncAthenaConnector`."""

    region_name: Optional[str] = None
    workgroup: Optional[str] = None
    database: Optional[str] = None
    output_location: Optional[str] = None
    poll_interval: float = 1.0
    max_wait: float = 300.0
    max_retries: int = 3
    backoff_factor: float = 0.5
    max_backoff: float = 30.0


class LocalConnectorSettings(BaseModel):
    """Settings for :class:`~multids.connectors.local.LocalConnector`."""

    base_path: Optional[str] = None


class SyncLocalConnectorSettings(BaseModel):
    """Settings for :class:`~multids.connectors.sync.local.LocalConnector`."""

    base_path: Optional[str] = None


class AzureBlobConnectorSettings(BaseModel):
    """Settings for :class:`~multids.connectors.azure_blob.AzureBlobConnector`."""

    connection_string: Optional[str] = None
    account_url: Optional[str] = None
    credential: Optional[str] = None
    part_size: int = 8 * 1024 * 1024
    max_concurrency: int = 4
    max_retries: int = 3
    backoff_factor: float = 0.5
    max_backoff: float = 30.0
    timeout: Optional[float] = 300.0


class SyncAzureBlobConnectorSettings(BaseModel):
    """Settings for :class:`~multids.connectors.sync.azure_blob.SyncAzureBlobConnector`."""

    connection_string: Optional[str] = None
    account_url: Optional[str] = None
    credential: Optional[str] = None
    part_size: int = 8 * 1024 * 1024
    max_concurrency: int = 4
    max_retries: int = 3
    backoff_factor: float = 0.5
    max_backoff: float = 30.0
    timeout: Optional[float] = 300.0


class GCSConnectorSettings(BaseModel):
    """Settings for :class:`~multids.connectors.gcs.GCSConnector`."""

    project: Optional[str] = None
    credentials_path: Optional[str] = None
    endpoint_url: Optional[str] = None
    part_size: int = 8 * 1024 * 1024
    max_concurrency: int = 4
    max_retries: int = 3
    backoff_factor: float = 0.5
    max_backoff: float = 30.0
    timeout: Optional[float] = 300.0


class SyncGCSConnectorSettings(BaseModel):
    """Settings for :class:`~multids.connectors.sync.gcs.SyncGCSConnector`."""

    project: Optional[str] = None
    credentials_path: Optional[str] = None
    endpoint_url: Optional[str] = None
    part_size: int = 8 * 1024 * 1024
    max_concurrency: int = 4
    max_retries: int = 3
    backoff_factor: float = 0.5
    max_backoff: float = 30.0
    timeout: Optional[float] = 300.0


class RedisConnectorSettings(BaseModel):
    """Settings for :class:`~multids.connectors.redis.RedisConnector`."""

    url: str = "redis://localhost:6379/0"
    password: Optional[str] = None
    max_retries: int = 3
    backoff_factor: float = 0.5
    max_backoff: float = 30.0
    timeout: Optional[float] = 30.0
    pool_max_size: Optional[int] = None
    pool_timeout: Optional[float] = None


class SyncRedisConnectorSettings(BaseModel):
    """Settings for :class:`~multids.connectors.sync.redis.SyncRedisConnector`."""

    url: str = "redis://localhost:6379/0"
    password: Optional[str] = None
    max_retries: int = 3
    backoff_factor: float = 0.5
    max_backoff: float = 30.0
    timeout: Optional[float] = 30.0
    pool_max_size: Optional[int] = None
    pool_timeout: Optional[float] = None


# ---------------------------------------------------------------------------
# Connector registry
# ---------------------------------------------------------------------------


ConnectorFactory = Callable[[dict[str, Any]], Any]


class ConnectorConfig(BaseModel):
    """A single connector configuration section.

    Attributes
    ----------
    type:
        Connector backend identifier (e.g. ``s3``, ``opensearch``, ``postgres``,
        ``mysql``, ``mssql``, ``athena``, ``local``, ``azure_blob``, ``gcs``, ``redis``). Each has a
        synchronous version, such as ``sync.postgres``.
    settings:
        Backend-specific settings passed to the connector constructor.
    """

    type: str
    settings: dict[str, Any] = Field(default_factory=dict)


class MultidsConfig(BaseModel):
    """Top-level multids configuration.

    Attributes
    ----------
    connectors:
        Named connector configurations keyed by connector name.
    """

    connectors: dict[str, ConnectorConfig] = Field(default_factory=dict)


#: Mapping from connector ``type`` to (async connector class, settings class).
_ASYNC_CONNECTOR_REGISTRY: dict[str, tuple[type, type[BaseModel]]] = {
    "s3": (S3Connector, S3ConnectorSettings),
    "opensearch": (OpenSearchConnector, OpenSearchConnectorSettings),
    "postgres": (PostgreSQLConnector, PostgreSQLConnectorSettings),
    "local": (LocalConnector, LocalConnectorSettings),
    "azure_blob": (AzureBlobConnector, AzureBlobConnectorSettings),
    "gcs": (GCSConnector, GCSConnectorSettings),
    "redis": (RedisConnector, RedisConnectorSettings),
    "mysql": (MySQLConnector, MySQLConnectorSettings),
    "mssql": (MSSQLConnector, MSSQLConnectorSettings),
    "athena": (AthenaConnector, AthenaConnectorSettings),
}

#: Mapping from connector ``type`` to (sync connector class, settings class).
_SYNC_CONNECTOR_REGISTRY: dict[str, tuple[type, type[BaseModel]]] = {
    "sync.s3": (SyncS3Connector, SyncS3ConnectorSettings),
    "sync.opensearch": (SyncOpenSearchConnector, SyncOpenSearchConnectorSettings),
    "sync.postgres": (SyncPostgreSQLConnector, SyncPostgreSQLConnectorSettings),
    "sync.local": (SyncLocalConnector, SyncLocalConnectorSettings),
    "sync.azure_blob": (SyncAzureBlobConnector, SyncAzureBlobConnectorSettings),
    "sync.gcs": (SyncGCSConnector, SyncGCSConnectorSettings),
    "sync.redis": (SyncRedisConnector, SyncRedisConnectorSettings),
    "sync.mysql": (SyncMySQLConnector, SyncMySQLConnectorSettings),
    "sync.mssql": (SyncMSSQLConnector, SyncMSSQLConnectorSettings),
    "sync.athena": (SyncAthenaConnector, SyncAthenaConnectorSettings),
}


def _normalize_settings(
    connector_type: str,
    settings: dict[str, Any],
) -> dict[str, Any]:
    """Validate and normalize settings using the registered settings model."""
    registry = {**_ASYNC_CONNECTOR_REGISTRY, **_SYNC_CONNECTOR_REGISTRY}
    entry = registry.get(connector_type)
    if entry is None:
        raise ValueError(f"unknown connector type: {connector_type!r}")
    _connector_cls, settings_cls = entry
    for name, value in settings.items():
        accepted = _SECRET_SETTINGS_BY_TYPE.get(connector_type.removeprefix("sync."), _SECRET_SETTINGS)
        if _is_secret(value) and name not in accepted:
            raise ValueError(f"{name!r} does not accept a secret provider; use it for {', '.join(accepted)}")
    # Validate the other settings with a placeholder, because a provider reads its value later.
    providers = {name: _secret_provider(value) for name, value in settings.items() if _is_secret(value)}
    placeholders = {name: ("", "") if name == "basic_auth" else "" for name in providers}
    validated = settings_cls(**{**settings, **placeholders})
    return {**validated.model_dump(), **providers}


_SECRET_PROVIDERS: dict[str, tuple[Callable[..., SecretProvider], str]] = {
    "environment": (EnvironmentSecret, "name"),
    "file": (FileSecret, "path"),
    "aws": (AWSSecret, "secret_id"),
    "vault": (VaultSecret, "path"),
}

#: The settings that accept a provider.
_SECRET_SETTINGS = ("dsn", "password", "api_key", "basic_auth")
#: Exceptions for some connectors.
_SECRET_SETTINGS_BY_TYPE = {"mysql": ("url",), "mssql": ("dsn",)}


def _is_secret(value: Any) -> bool:
    return isinstance(value, dict) and "secret" in value


def _secret_provider(value: dict[str, Any]) -> SecretProvider:
    """Create a provider from a setting such as ``{secret: vault, path: prod/db, template: ...}``."""
    options = dict(value)
    kind = options.pop("secret")
    if kind not in _SECRET_PROVIDERS:
        raise ValueError(f"unknown secret provider {kind!r}; use one of {', '.join(_SECRET_PROVIDERS)}")
    cls, name = _SECRET_PROVIDERS[kind]
    if name not in options:
        raise ValueError(f"the secret provider {kind!r} needs {name!r}")
    try:
        return cls(options.pop(name), **options)
    except TypeError as exc:
        raise ValueError(f"invalid option for the secret provider {kind!r}: {exc}") from exc


def _instantiate_connector(connector_type: str, settings: dict[str, Any]) -> Any:
    """Create a connector instance from a type and validated settings dict."""
    registry = {**_ASYNC_CONNECTOR_REGISTRY, **_SYNC_CONNECTOR_REGISTRY}
    entry = registry.get(connector_type)
    if entry is None:
        raise ValueError(f"unknown connector type: {connector_type!r}")
    connector_cls, _settings_cls = entry
    # OpenSearch connectors accept ``basic_auth`` (a tuple), not the split
    # ``basic_auth_username``/``basic_auth_password`` config fields.
    settings.pop("basic_auth_username", None)
    settings.pop("basic_auth_password", None)
    # Connectors accept ``pool_config`` (a PoolConfig), not the individual ``pool_*`` fields.
    pool = {name: settings.pop(name) for name in list(settings) if name.startswith("pool_")}
    pool = {name: value for name, value in pool.items() if value is not None}
    if pool:
        settings["pool_config"] = PoolConfig(
            **{name if name == "pool_timeout" else name.removeprefix("pool_"): value for name, value in pool.items()}
        )
    return connector_cls(**settings)


# ---------------------------------------------------------------------------
# Load / save
# ---------------------------------------------------------------------------


def load_config(path: str | Path) -> MultidsConfig:
    """Load a multids configuration from a YAML or JSON file.

    Environment variable references (``${VAR}`` / ``${VAR:default}``) in string
    values are substituted from ``os.environ``.

    Args:
        path: Path to a ``.yaml``, ``.yml``, or ``.json`` config file.

    Returns:
        A validated :class:`MultidsConfig`.

    Raises:
        FileNotFoundError: If the file does not exist.
        ValueError: If the file format is unsupported or config is invalid.
    """
    return MultidsConfig(**_substitute_in_dict(_read_file(path)))


def _read_file(path: str | Path) -> dict[str, Any]:
    """Return the content of a YAML or JSON file, without replacing environment variables."""
    config_path = Path(path)
    if not config_path.exists():
        raise FileNotFoundError(f"config file not found: {config_path}")

    suffix = config_path.suffix.lower()
    if suffix in (".yaml", ".yml"):
        with open(config_path, "r", encoding="utf-8") as f:
            raw = yaml.safe_load(f) or {}
    elif suffix == ".json":
        with open(config_path, "r", encoding="utf-8") as f:
            raw = json.load(f)
    else:
        raise ValueError(f"unsupported config file format: {suffix} (use .yaml, .yml, or .json)")
    return raw


def save_config(config: MultidsConfig, path: str | Path, *, format: str = "yaml") -> None:
    """Save a :class:`MultidsConfig` to a YAML or JSON file.

    Args:
        config: The configuration to save.
        path: Output file path.
        format: ``"yaml"`` or ``"json"`` (default ``"yaml"``).
    """
    config_path = Path(path)
    data = config.model_dump(mode="json", exclude_none=True)
    if format == "yaml":
        with open(config_path, "w", encoding="utf-8") as f:
            yaml.safe_dump(data, f, sort_keys=False, default_flow_style=False)
    elif format == "json":
        with open(config_path, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2)
    else:
        raise ValueError(f"unsupported format: {format} (use 'yaml' or 'json')")


# ---------------------------------------------------------------------------
# Connector instantiation
# ---------------------------------------------------------------------------


def connector_from_config(config: MultidsConfig, name: str) -> Any:
    """Instantiate a connector from a named config section.

    Args:
        config: A loaded :class:`MultidsConfig`.
        name: Name of the connector section to instantiate.

    Returns:
        A connector instance.

    Raises:
        KeyError: If ``name`` is not present in the config.
        ValueError: If the connector type is unknown or settings are invalid.
    """
    section = config.connectors.get(name)
    if section is None:
        raise KeyError(f"connector '{name}' not found in config")
    normalized = _normalize_settings(section.type, section.settings)
    return _instantiate_connector(section.type, normalized)


def connector_from_config_section(
    connector_type: str,
    settings: Optional[dict[str, Any]] = None,
) -> Any:
    """Instantiate a connector directly from a type and settings dict.

    Args:
        connector_type: Connector backend identifier.
        settings: Backend-specific constructor kwargs.

    Returns:
        A connector instance.
    """
    normalized = _normalize_settings(connector_type, settings or {})
    return _instantiate_connector(connector_type, normalized)


__all__ = [
    "S3ConnectorSettings",
    "SyncS3ConnectorSettings",
    "OpenSearchConnectorSettings",
    "SyncOpenSearchConnectorSettings",
    "PostgreSQLConnectorSettings",
    "SyncPostgreSQLConnectorSettings",
    "MySQLConnectorSettings",
    "SyncMySQLConnectorSettings",
    "MSSQLConnectorSettings",
    "SyncMSSQLConnectorSettings",
    "AthenaConnectorSettings",
    "SyncAthenaConnectorSettings",
    "LocalConnectorSettings",
    "SyncLocalConnectorSettings",
    "AzureBlobConnectorSettings",
    "SyncAzureBlobConnectorSettings",
    "GCSConnectorSettings",
    "SyncGCSConnectorSettings",
    "RedisConnectorSettings",
    "SyncRedisConnectorSettings",
    "ConnectorConfig",
    "MultidsConfig",
    "load_config",
    "save_config",
    "connector_from_config",
    "connector_from_config_section",
]

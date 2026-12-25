"""
Connector subpackage exports.

Avoid importing heavy optional dependencies at package import time. Import
individual connector modules directly (e.g. `from multids.connectors.opensearch import OpenSearchConnector`) or
access them via importlib when needed.
"""

from .athena import AthenaConnector
from .azure_blob import AzureBlobConnector
from .gcs import GCSConnector
from .local import LocalConnector
from .mssql import MSSQLConnector
from .opensearch import OpenSearchConnector
from .postgres import PostgreSQLConnector
from .redis import RedisConnector
from .s3 import S3Connector
from .sql import MySQLConnector, SQLConnectorBase

__all__ = [
    "S3Connector",
    "AzureBlobConnector",
    "GCSConnector",
    "RedisConnector",
    "LocalConnector",
    "SQLConnectorBase",
    "MySQLConnector",
    "PostgreSQLConnector",
    "OpenSearchConnector",
    "AthenaConnector",
    "MSSQLConnector",
]

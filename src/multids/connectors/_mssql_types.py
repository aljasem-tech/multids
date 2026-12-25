"""Types of SQL Server that pyodbc cannot read without help."""

from __future__ import annotations

import struct
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

#: The ODBC number of DATETIMEOFFSET.
_DATETIMEOFFSET = -155


def read_datetimeoffset(data: Optional[bytes]) -> Optional[datetime]:
    """Decode a SQL_SS_TIMESTAMPOFFSET_STRUCT. Python keeps six of the seven digits of a second."""
    if data is None:
        return None
    year, month, day, hour, minute, second, nanoseconds, hours, minutes = struct.unpack("<6hI2h", data)
    zone = timezone(timedelta(hours=hours, minutes=minutes))
    return datetime(year, month, day, hour, minute, second, nanoseconds // 1000, zone)


def prepare_connection(connection: Any) -> Any:
    """Let a pyodbc connection read DATETIMEOFFSET."""
    connection.add_output_converter(_DATETIMEOFFSET, read_datetimeoffset)
    return connection


async def after_created(connection: Any) -> None:
    """The same for aioodbc, which passes the pyodbc connection to this function."""
    prepare_connection(connection)

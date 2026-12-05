"""multids package"""

__all__ = [
    "connectors",
    "config",
    "contracts",
    "error_mapping",
    "errors",
    "health",
    "interfaces",
    "plugins",
    "reliability",
    "schema",
    "telemetry",
    "workflows",
    "transfer",
    "TransferResult",
    "TransferCursor",
    "stream_transfer",
]
__version__ = "1.2.0"

from . import interfaces  # re-exported for convenience
from .workflows import TransferCursor, TransferResult, stream_transfer, transfer

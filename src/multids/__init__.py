"""multids package"""

__all__ = [
    "connectors",
    "contracts",
    "error_mapping",
    "errors",
    "interfaces",
    "plugins",
    "reliability",
    "schema",
    "telemetry",
    "workflows",
    "transfer",
    "TransferResult",
]
__version__ = "1.2.0"

from . import interfaces  # re-exported for convenience
from .workflows import TransferResult, transfer

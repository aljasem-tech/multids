"""multids package"""

__all__ = [
    "connectors",
    "config",
    "contracts",
    "error_mapping",
    "errors",
    "health",
    "interfaces",
    "jsonlines",
    "models",
    "plugins",
    "reliability",
    "schema",
    "telemetry",
    "workflows",
    "transfer",
    "TransferResult",
    "TransferCursor",
    "stream_transfer",
    "to_dict",
    "from_dict",
    "validate_record",
    "is_model_type",
    "TypedRecordReader",
    "TypedRecordWriter",
    "BaseModel",
    "ValidationError",
]
__version__ = "1.5.0"

from . import interfaces  # re-exported for convenience
from .models import (  # noqa: F401
    BaseModel,
    TypedRecordReader,
    TypedRecordWriter,
    ValidationError,
    from_dict,
    is_model_type,
    to_dict,
    validate_record,
)
from .workflows import TransferCursor, TransferResult, stream_transfer, transfer

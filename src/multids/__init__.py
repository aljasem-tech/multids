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
    "parquet",
    "plugins",
    "reliability",
    "schema",
    "secret_providers",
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
    "sync_changes",
    "BaseModel",
    "ValidationError",
]
__version__ = "1.6.0"

from . import interfaces  # re-exported for convenience
from .incremental import sync_changes  # noqa: F401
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

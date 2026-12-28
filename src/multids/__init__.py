"""multids package"""

__all__ = [
    "comparison",
    "connectors",
    "config",
    "contracts",
    "deletions",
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
    "tables",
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
    "sync_deletions",
    "compare",
    "create_table",
    "BaseModel",
    "ValidationError",
]
__version__ = "1.11.0"

from . import interfaces  # re-exported for convenience
from .comparison import compare  # noqa: F401
from .deletions import sync_deletions  # noqa: F401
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
from .tables import add_columns, create_table  # noqa: F401
from .workflows import TransferCursor, TransferResult, stream_transfer, transfer

"""Arrow-native ingestion primitives."""

from .connectors import ParquetConnector, RestConnector
from .core import Connector, MergeConfiguration, MergeStrategy, SCD2Configuration, Target
from .cursor import Cursor
from .runner import LoadResult, run_pipeline
from .targets import DuckDBTarget, ParquetTarget

__all__ = [
    "Connector",
    "Cursor",
    "MergeConfiguration",
    "DuckDBTarget",
    "LoadResult",
    "MergeStrategy",
    "ParquetConnector",
    "ParquetTarget",
    "RestConnector",
    "SCD2Configuration",
    "Target",
    "run_pipeline",
]

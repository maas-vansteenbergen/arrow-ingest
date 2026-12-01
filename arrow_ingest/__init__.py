"""Arrow-native ingestion primitives."""

from .connectors import ParquetConnector, RestConnector
from .core import Connector, Target
from .cursor import Cursor
from .runner import LoadResult, run_pipeline
from .targets import DuckDBTarget, ParquetTarget

__all__ = [
    "Connector",
    "Cursor",
    "DuckDBTarget",
    "LoadResult",
    "ParquetConnector",
    "ParquetTarget",
    "RestConnector",
    "Target",
    "run_pipeline",
]

"""Target implementations."""

from .cursor import CursorTarget
from .duckdb import DuckDBTarget
from .merge.config import MergeConfiguration, MergeStrategy, SCD2Configuration
from .parquet import ParquetTarget

__all__ = [
    "CursorTarget",
    "DuckDBTarget",
    "MergeConfiguration",
    "MergeStrategy",
    "ParquetTarget",
    "SCD2Configuration",
]

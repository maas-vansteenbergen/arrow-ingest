"""Target implementations."""

from .cursor import CursorTarget
from .duckdb import DuckDBTarget
from .parquet import ParquetTarget
from .shared.merge import MergeConfiguration, MergeStrategy, SCD2Configuration

__all__ = [
    "CursorTarget",
    "DuckDBTarget",
    "MergeConfiguration",
    "MergeStrategy",
    "ParquetTarget",
    "SCD2Configuration",
]

"""Target implementations."""

from .cursor import CursorTarget
from .duckdb import DuckDBTarget
from .parquet import ParquetTarget

__all__ = ["CursorTarget", "DuckDBTarget", "ParquetTarget"]

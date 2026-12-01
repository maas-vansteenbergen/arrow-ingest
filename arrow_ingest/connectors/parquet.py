"""Parquet connector implementation."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

ROWS_PER_BATCH: int = 1_000


class ParquetConnector:
    """Read a local Parquet file as an Arrow stream.

    Args:
        connector: Connector configuration containing a non-empty ``path``.
    """

    def __init__(self, connector: Mapping[str, Any]) -> None:
        self._connector = connector
        if self._connector.get("cursor") is not None:
            raise ValueError("ParquetConnector does not support connector.cursor.")

    def read(self) -> pa.RecordBatchReader:
        """Open the configured Parquet file as an Arrow stream.

        Returns:
            A reader over the file's record batches.

        Raises:
            ValueError: If the path is invalid.
        """
        path = self._connector.get("path")
        if not isinstance(path, str) or not path:
            raise ValueError("connector.path must be a non-empty string.")

        parquet_file = pq.ParquetFile(path)
        return pa.RecordBatchReader.from_batches(
            parquet_file.schema_arrow,
            parquet_file.iter_batches(batch_size=ROWS_PER_BATCH),
        )

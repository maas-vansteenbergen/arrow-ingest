"""Parquet connector implementation."""

from __future__ import annotations

import pyarrow as pa
import pyarrow.parquet as pq

from .config import ParquetConnectorConfig


class ParquetConnector:
    """Read a local Parquet file as an Arrow stream.

    Args:
        config: Validated Parquet connector configuration.
    """

    def __init__(self, config: ParquetConnectorConfig) -> None:
        self._config = config

    def read(self) -> pa.RecordBatchReader:
        """Open the configured Parquet file as an Arrow stream.

        Returns:
            A reader over the file's record batches.

        Raises:
            OSError: If the configured file cannot be read.
        """
        parquet_file = pq.ParquetFile(self._config.path)
        return pa.RecordBatchReader.from_batches(
            parquet_file.schema_arrow,
            parquet_file.iter_batches(batch_size=self._config.batch_size),
        )

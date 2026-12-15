"""Core Arrow ingestion contracts."""

from __future__ import annotations

from typing import Protocol

import pyarrow as pa

from .targets.shared.merge.config import MergeConfiguration as _MergeConfiguration


class Connector(Protocol):
    """An external system that emits an Arrow stream."""

    def read(self) -> pa.RecordBatchReader:
        """Return the connector's records as an Arrow stream.

        Returns:
            A reader that yields the connector's Arrow record batches.
        """


class Transformer(Protocol):
    """A transformation that preserves the Arrow stream boundary."""

    def transform(self, stream: pa.RecordBatchReader) -> pa.RecordBatchReader:
        """Transform records and return them as an Arrow stream.

        Args:
            stream: The incoming Arrow record batches.

        Returns:
            The transformed records as an Arrow stream.
        """


class Target(Protocol):
    """A destination that consumes an Arrow stream."""

    @property
    def merge(self) -> _MergeConfiguration:
        """Return the merge configuration owned by this target."""

    def load(self, stream: pa.RecordBatchReader) -> int:
        """Load an Arrow stream and return the number of written rows.

        Args:
            stream: The incoming Arrow record batches.

        Returns:
            The number of rows written from the incoming stream.
        """

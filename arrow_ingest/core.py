"""Core Arrow ingestion contracts."""

from __future__ import annotations

from typing import Protocol

import pyarrow as pa

from .targets.merge import MergeConfiguration as _MergeConfiguration


class Connector(Protocol):
    """An external system that emits an Arrow stream."""

    def read(self) -> pa.RecordBatchReader:
        """Return the connector's records as an Arrow stream.

        Returns:
            A reader that yields the connector's Arrow record batches.
        """


class Target(Protocol):
    """A destination that consumes an Arrow stream."""

    def load(self, stream: pa.RecordBatchReader, merge: _MergeConfiguration) -> int:
        """Load an Arrow stream and return the number of written rows.

        Args:
            stream: The incoming Arrow record batches.
            merge: The strategy and settings for incorporating the batches.

        Returns:
            The number of rows written from the incoming stream.
        """

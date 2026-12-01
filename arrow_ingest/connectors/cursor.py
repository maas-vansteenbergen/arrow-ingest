"""Optional destination-derived cursor capability for connectors."""

from __future__ import annotations

from typing import Protocol, runtime_checkable

import pyarrow as pa

from ..cursor import Cursor


@runtime_checkable
class CursorConnector(Protocol):
    """A connector that can consume a destination-derived cursor."""

    def destination_cursor_field(self) -> str | None:
        """Return the destination field used to derive this connector's cursor."""

    def read_from_cursor(self, cursor: Cursor | None) -> pa.RecordBatchReader:
        """Read an Arrow stream starting at ``cursor`` when provided."""

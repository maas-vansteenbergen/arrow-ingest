"""Optional cursor lookup capability for targets."""

from __future__ import annotations

from typing import Protocol, runtime_checkable

from ..cursor import Cursor


@runtime_checkable
class CursorTarget(Protocol):
    """A target that can provide persisted cursor positions."""

    def read_cursor(self, field: str) -> Cursor | None:
        """Return the persisted high-watermark cursor, or ``None`` if unavailable."""

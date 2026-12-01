"""Shared cursor value used by optional connector and target capabilities."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Cursor:
    """Represent a destination-derived position for incremental connector reads.

    Attributes:
        field: The source field used to order records.
        value: The last loaded value for the field.
    """

    field: str
    value: int

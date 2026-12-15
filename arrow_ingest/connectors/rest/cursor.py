"""High-watermark cursor configuration for the REST connector."""

from __future__ import annotations

from dataclasses import dataclass

from ...cursor import Cursor


@dataclass(frozen=True)
class HighWatermarkCursorConfiguration:
    field: str
    request_param: str


def validate_cursor(
    cursor: Cursor | None,
    configuration: HighWatermarkCursorConfiguration | None,
) -> None:
    if cursor is None:
        return
    if configuration is None:
        raise ValueError("RestConnector received a cursor but connector.cursor is not configured.")
    if cursor.field != configuration.field:
        raise ValueError(
            f"Cursor field {cursor.field!r} does not match configured field {configuration.field!r}."
        )


def cursor_request_parameters(
    configuration: HighWatermarkCursorConfiguration | None,
    cursor: Cursor | None,
) -> dict[str, str]:
    if configuration is None or cursor is None:
        return {}
    return {configuration.request_param: str(cursor.value)}

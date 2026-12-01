"""High-watermark cursor configuration for the REST connector."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

import pyarrow as pa

from ..cursor import Cursor


@dataclass(frozen=True)
class HighWatermarkCursorConfiguration:
    field: str
    request_param: str


def high_watermark_cursor(
    configured_cursor: Any,
    schema: pa.Schema,
) -> HighWatermarkCursorConfiguration | None:
    if configured_cursor is None:
        return None
    if not isinstance(configured_cursor, Mapping):
        raise ValueError("connector.cursor must be a mapping.")
    if configured_cursor.get("type") != "high_watermark":
        raise ValueError("connector.cursor.type must be 'high_watermark'.")

    field = configured_cursor.get("field")
    request_param = configured_cursor.get("request_param")
    if not isinstance(field, str) or not field:
        raise ValueError("connector.cursor.field must be a non-empty string.")
    if not isinstance(request_param, str) or not request_param:
        raise ValueError("connector.cursor.request_param must be a non-empty string.")

    field_index = schema.get_field_index(field)
    if field_index == -1:
        raise ValueError(f"connector.cursor.field {field!r} must be declared in connector.schema.")
    if schema.field(field_index).type != pa.int64():
        raise ValueError("connector.cursor.field must have declared type 'int64'.")
    return HighWatermarkCursorConfiguration(field=field, request_param=request_param)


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

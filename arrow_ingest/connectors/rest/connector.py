"""REST connector implementation."""

from __future__ import annotations

import gzip
import json
import math
import os
import zlib
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from time import sleep
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit
from urllib.request import Request, urlopen

import pyarrow as pa

from ...cursor import Cursor
from .config import RestAuthConfig, RestConnectorConfig, RestCursorConfig, RestRequestConfig
from .cursor import (
    HighWatermarkCursorConfiguration,
    cursor_request_parameters,
    validate_cursor,
)

ARROW_TYPES: dict[str, pa.DataType] = {
    "int64": pa.int64(),
    "float64": pa.float64(),
    "string": pa.string(),
    "bool": pa.bool_(),
}
ROWS_PER_BATCH: int = 1_000


def _cursor_configuration(
    configured: RestCursorConfig | None,
) -> HighWatermarkCursorConfiguration | None:
    if configured is None:
        return None
    return HighWatermarkCursorConfiguration(
        field=configured.field,
        request_param=configured.request_param,
    )


@dataclass(frozen=True)
class _RequestConfiguration:
    url: str
    headers: Mapping[str, str]
    controls: _RequestControls


@dataclass(frozen=True)
class _RequestControls:
    timeout_seconds: float | None
    retries: int
    backoff_seconds: float
    response_backoff_field: str | None


class RestConnector:
    """Fetch a JSON collection from a configured REST endpoint.

    Args:
        connector: REST connector configuration, including the endpoint, record
            path, and Arrow schema.
    """

    def __init__(self, config: RestConnectorConfig) -> None:
        self._config = config

    def destination_cursor_field(self) -> str | None:
        """Return the configured destination-derived cursor field.

        Returns:
            The high-watermark field, or ``None`` when no cursor is configured.

        Raises:
            ValueError: If the configured schema or cursor is invalid.
        """
        cursor = _cursor_configuration(self._config.cursor)
        return cursor.field if cursor is not None else None

    def read(self) -> pa.RecordBatchReader:
        """Fetch all records and expose them as an Arrow stream."""
        return self._read(None)

    def read_from_cursor(self, cursor: Cursor | None) -> pa.RecordBatchReader:
        """Fetch records and expose them as an Arrow stream.

        Args:
            cursor: The destination-derived high-watermark position, when
                configured.

        Returns:
            A reader over validated Arrow record batches.

        Raises:
            ValueError: If connector configuration, cursor data, payload data,
                or pagination data is invalid.
            HTTPError: If a non-retryable HTTP response is received.
            URLError: If a request fails after the configured retries.
        """
        return self._read(cursor)

    def _read(self, cursor: Cursor | None) -> pa.RecordBatchReader:
        schema = _schema(self._config.schema_)
        cursor_configuration = _cursor_configuration(self._config.cursor)
        validate_cursor(cursor, cursor_configuration)
        request = _request_configuration(
            self._config,
            cursor_configuration,
            cursor,
        )
        schema_policy = self._config.schema_policy
        records_path = self._config.records_path
        pagination = self._config.pagination
        if pagination is None:
            payload = _fetch_payload(request)
            batches = _record_batches(
                _records(payload, records_path, schema, schema_policy),
                schema,
            )
        else:
            batches = _offset_batches(
                schema,
                request,
                records_path,
                schema_policy,
                offset_param=pagination.offset_param,
                limit_param=pagination.limit_param,
                page_size=pagination.page_size,
                total_path=pagination.total_path,
            )
        return pa.RecordBatchReader.from_batches(schema, batches)


def _request_configuration(
    connector: RestConnectorConfig,
    cursor_configuration: HighWatermarkCursorConfiguration | None,
    cursor: Cursor | None,
) -> _RequestConfiguration:
    parameters = dict(connector.params)
    parameters.update(cursor_request_parameters(cursor_configuration, cursor))

    return _RequestConfiguration(
        url=_with_query_parameters(
            connector.url,
            parameters,
        ),
        headers=_request_headers(
            connector.headers,
            connector.auth,
        ),
        controls=_request_controls(connector.request),
    )


def _schema(schema: Mapping[str, str]) -> pa.Schema:
    return pa.schema([pa.field(name, _arrow_type(type_name)) for name, type_name in schema.items()])


def _fetch_payload(request_configuration: _RequestConfiguration) -> dict[str, Any]:
    controls = request_configuration.controls
    for attempt in range(controls.retries + 1):
        request = Request(
            request_configuration.url,
            headers=request_configuration.headers,
        )
        try:
            if controls.timeout_seconds is None:
                response = urlopen(request)  # noqa: S310 - the connector URL is explicit user config.
            else:
                response = urlopen(  # noqa: S310 - the connector URL is explicit user config.
                    request,
                    timeout=controls.timeout_seconds,
                )
            payload = _read_json_response(response)
            _wait_for_response_backoff(payload, controls.response_backoff_field)
            return payload
        except HTTPError as error:
            if controls.response_backoff_field is not None and error.fp is not None:
                try:
                    payload = _read_json_response(error)
                except (ValueError, OSError, EOFError, zlib.error) as response_error:
                    raise ValueError(
                        f"Cannot inspect response backoff in HTTP {error.code} response: "
                        f"{response_error}"
                    ) from error
                _wait_for_response_backoff(payload, controls.response_backoff_field)
            if error.code != 429 and not 500 <= error.code < 600:
                raise
            if attempt == controls.retries:
                raise
        except (TimeoutError, URLError):
            if attempt == controls.retries:
                raise

        delay = controls.backoff_seconds * (2**attempt)
        if delay:
            sleep(delay)

    raise AssertionError("Request retry loop exhausted unexpectedly.")


def _read_json_response(response: Any) -> dict[str, Any]:
    with response:
        body = response.read()
        headers = getattr(response, "headers", None) or {}
        encoding = headers.get("Content-Encoding", "").strip().casefold()
    if not encoding and body.startswith(b"\x1f\x8b"):
        encoding = "gzip"
    if encoding == "gzip":
        body = gzip.decompress(body)
    elif encoding == "deflate":
        body = zlib.decompress(body)
    elif encoding not in ("", "identity"):
        raise ValueError(f"Unsupported HTTP Content-Encoding: {encoding!r}.")
    payload = json.loads(body)
    if not isinstance(payload, dict):
        raise ValueError("REST response must be a JSON object.")
    return payload


def _wait_for_response_backoff(payload: dict[str, Any], field: str | None) -> None:
    if field is None or field not in payload:
        return
    delay = payload[field]
    if (
        not isinstance(delay, (int, float))
        or isinstance(delay, bool)
        or delay < 0
        or (isinstance(delay, float) and not math.isfinite(delay))
    ):
        raise ValueError(f"Response backoff field {field!r} must be a non-negative finite number.")
    if delay:
        sleep(delay)


def _records(
    payload: dict[str, Any],
    records_path: str,
    schema: pa.Schema,
    schema_policy: str,
) -> list[dict[str, Any]]:
    records = _get_path(payload, records_path)
    if not isinstance(records, list) or not all(isinstance(record, dict) for record in records):
        raise ValueError("connector.records_path must resolve to a list of JSON objects.")
    if schema_policy == "strict":
        _validate_strict_records(records, schema)
    return records


def _record_batches(
    records: list[dict[str, Any]],
    schema: pa.Schema,
) -> Iterator[pa.RecordBatch]:
    yield from (
        pa.RecordBatch.from_pylist(records[start : start + ROWS_PER_BATCH], schema=schema)
        for start in range(0, len(records), ROWS_PER_BATCH)
    )


def _offset_batches(
    schema: pa.Schema,
    request: _RequestConfiguration,
    records_path: str,
    schema_policy: str,
    *,
    offset_param: str,
    limit_param: str,
    page_size: int,
    total_path: str,
) -> Iterator[pa.RecordBatch]:
    offset = 0
    while True:
        payload = _fetch_payload(
            _RequestConfiguration(
                url=_with_query_parameters(
                    request.url,
                    {offset_param: offset, limit_param: page_size},
                ),
                headers=request.headers,
                controls=request.controls,
            )
        )
        total = _get_path(payload, total_path)
        if not isinstance(total, int) or isinstance(total, bool) or total < 0:
            raise ValueError(
                "connector.pagination.total_path must resolve to a non-negative integer."
            )
        if offset >= total:
            return

        records = _records(payload, records_path, schema, schema_policy)
        if not records:
            raise ValueError("connector pagination returned no records before reaching the total.")

        yield from _record_batches(records, schema)
        offset += len(records)
        if offset >= total:
            return


def _arrow_type(type_name: str) -> pa.DataType:
    try:
        return ARROW_TYPES[type_name]
    except KeyError as error:
        supported = ", ".join(ARROW_TYPES)
        raise ValueError(
            f"Unsupported Arrow type {type_name!r}. Supported types: {supported}."
        ) from error


def _validate_strict_records(records: list[dict[str, Any]], schema: pa.Schema) -> None:
    expected_fields = set(schema.names)
    for record_index, record in enumerate(records):
        missing_fields = expected_fields.difference(record)
        if missing_fields:
            fields = ", ".join(sorted(missing_fields))
            raise ValueError(f"Record {record_index} is missing declared fields: {fields}.")

        for field in schema:
            _validate_strict_value(record_index, field, record[field.name])


def _validate_strict_value(record_index: int, field: pa.Field, value: Any) -> None:
    if value is None:
        if field.nullable:
            return
        raise ValueError(f"Record {record_index} field {field.name!r} cannot be null.")

    valid_type = (
        (field.type == pa.int64() and type(value) is int)
        or (field.type == pa.float64() and type(value) is float)
        or (field.type == pa.string() and type(value) is str)
        or (field.type == pa.bool_() and type(value) is bool)
    )
    if valid_type:
        return
    raise ValueError(
        f"Record {record_index} field {field.name!r} must be {field.type}, "
        f"got {type(value).__name__}."
    )


def _get_path(payload: dict[str, Any], path: str) -> Any:
    value: Any = payload
    for segment in path.split("."):
        if not isinstance(value, dict) or segment not in value:
            raise ValueError(f"Could not resolve records_path {path!r}.")
        value = value[segment]
    return value


def _request_headers(
    configured_headers: Mapping[str, str],
    auth: RestAuthConfig | None,
) -> dict[str, str]:
    headers = {"User-Agent": "arrow-ingest/0.1"}
    headers.update(configured_headers)

    if auth is None:
        return headers
    token = os.environ.get(auth.token_env, "").strip()
    if not token:
        raise ValueError(
            f"Environment variable {auth.token_env!r} "
            "for connector bearer authentication is not set."
        )

    headers["Authorization"] = f"Bearer {token}"
    return headers


def _request_controls(request: RestRequestConfig | None) -> _RequestControls:
    if request is None:
        return _RequestControls(
            timeout_seconds=None,
            retries=0,
            backoff_seconds=0,
            response_backoff_field=None,
        )
    return _RequestControls(
        timeout_seconds=request.timeout_seconds,
        retries=request.retries,
        backoff_seconds=request.backoff_seconds,
        response_backoff_field=request.response_backoff_field,
    )


def _with_query_parameters(url: str, parameters: Mapping[str, str | int]) -> str:
    parts = urlsplit(url)
    query = dict(parse_qsl(parts.query, keep_blank_values=True))
    query.update({name: str(value) for name, value in parameters.items()})
    return urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(query), parts.fragment))

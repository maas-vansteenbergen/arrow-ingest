from __future__ import annotations

import gzip
import json
import zlib
from collections.abc import Callable
from io import BytesIO
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlsplit

import pyarrow as pa
import pytest
from pydantic import ValidationError

from arrow_ingest.connectors import RestConnector
from arrow_ingest.connectors.rest import connector as rest
from arrow_ingest.connectors.rest.config import RestConnectorConfig
from arrow_ingest.cursor import Cursor


def _json_response(payload: dict[str, Any]) -> BytesIO:
    return BytesIO(json.dumps(payload).encode())


@pytest.fixture
def rest_config() -> Callable[..., RestConnectorConfig]:
    def build(**overrides: Any) -> RestConnectorConfig:
        config = {
            "type": "rest",
            "url": "https://example.test/items",
            "records_path": "items",
            "schema": {"id": "int64", "title": "string"},
        }
        config.update(overrides)
        return RestConnectorConfig.model_validate(config)

    return build


@pytest.fixture
def mock_json_response(
    monkeypatch: pytest.MonkeyPatch,
) -> Callable[[dict[str, Any]], None]:
    def set_response(payload: dict[str, Any]) -> None:
        monkeypatch.setattr(
            rest,
            "urlopen",
            lambda request: _json_response(payload),
        )

    return set_response


def test_selects_records_and_applies_declared_schema(
    rest_config: Callable[..., dict[str, Any]],
    mock_json_response: Callable[[dict[str, Any]], None],
) -> None:
    mock_json_response(
        {
            "response": {
                "items": [
                    {"id": 1, "title": "first"},
                    {"id": 2, "title": "second"},
                ]
            }
        }
    )

    table = RestConnector(rest_config(records_path="response.items")).read().read_all()

    assert table.schema == pa.schema([pa.field("id", pa.int64()), pa.field("title", pa.string())])
    assert table.to_pylist() == [{"id": 1, "title": "first"}, {"id": 2, "title": "second"}]


def test_sends_destination_derived_high_watermark(
    monkeypatch: pytest.MonkeyPatch,
    rest_config: Callable[..., dict[str, Any]],
) -> None:
    requests: list[dict[str, list[str]]] = []

    def urlopen(request: Any) -> BytesIO:
        requests.append(parse_qs(urlsplit(request.full_url).query))
        return _json_response({"items": [{"id": 3, "title": "new"}]})

    monkeypatch.setattr(rest, "urlopen", urlopen)
    connector = RestConnector(
        rest_config(
            cursor={
                "type": "high_watermark",
                "field": "id",
                "request_param": "after_id",
            }
        )
    )

    reader = connector.read_from_cursor(Cursor(field="id", value=2))

    assert reader.read_all().to_pylist() == [{"id": 3, "title": "new"}]
    assert requests == [{"after_id": ["2"]}]


@pytest.mark.parametrize(
    ("cursor", "location", "error_type", "message"),
    [
        (
            [],
            ("cursor",),
            "model_type",
            None,
        ),
        (
            {},
            ("cursor", "type"),
            "missing",
            None,
        ),
        (
            {"type": "offset"},
            ("cursor", "type"),
            "literal_error",
            None,
        ),
        (
            {
                "type": "high_watermark",
                "field": "missing",
                "request_param": "after_id",
            },
            (),
            "value_error",
            "must be declared in connector.schema",
        ),
        (
            {
                "type": "high_watermark",
                "field": "title",
                "request_param": "after_title",
            },
            (),
            "value_error",
            "must have declared type 'int64'",
        ),
        (
            {
                "type": "high_watermark",
                "field": "id",
                "request_param": "",
            },
            ("cursor", "request_param"),
            "string_too_short",
            None,
        ),
    ],
)
def test_rejects_invalid_high_watermark_cursor_configuration(
    rest_config: Callable[..., RestConnectorConfig],
    cursor: object,
    location: tuple[str, ...],
    error_type: str,
    message: str | None,
) -> None:
    with pytest.raises(ValidationError) as caught:
        rest_config(cursor=cursor)

    errors = caught.value.errors(include_input=False)
    assert any(
        issue["loc"] == location
        and issue["type"] == error_type
        and (message is None or message in issue["msg"])
        for issue in errors
    )


def test_strict_schema_policy_allows_null_for_nullable_fields(
    rest_config: Callable[..., dict[str, Any]],
    mock_json_response: Callable[[dict[str, Any]], None],
) -> None:
    mock_json_response({"items": [{"id": 1, "title": None}]})

    table = RestConnector(rest_config(schema_policy="strict")).read().read_all()

    assert table.to_pylist() == [{"id": 1, "title": None}]


def test_strict_schema_policy_rejects_missing_declared_fields(
    rest_config: Callable[..., dict[str, Any]],
    mock_json_response: Callable[[dict[str, Any]], None],
) -> None:
    mock_json_response({"items": [{"id": 1}]})

    with pytest.raises(ValueError, match=r"Record 0 is missing declared fields: title."):
        RestConnector(rest_config(schema_policy="strict")).read()


def test_strict_schema_policy_ignores_undeclared_source_fields(
    rest_config: Callable[..., dict[str, Any]],
    mock_json_response: Callable[[dict[str, Any]], None],
) -> None:
    mock_json_response({"items": [{"id": 1, "title": "first", "unexpected": "value"}]})

    table = RestConnector(rest_config(schema_policy="strict")).read().read_all()

    assert table.to_pylist() == [{"id": 1, "title": "first"}]


def test_strict_schema_policy_rejects_type_mismatches(
    rest_config: Callable[..., dict[str, Any]],
    mock_json_response: Callable[[dict[str, Any]], None],
) -> None:
    mock_json_response({"items": [{"id": "1", "title": "first"}]})

    with pytest.raises(
        ValueError,
        match=r"Record 0 field 'id' must be int64, got str.",
    ):
        RestConnector(rest_config(schema_policy="strict")).read()


@pytest.mark.parametrize(
    ("type_name", "value", "expected_type"),
    [
        ("int64", 1, pa.int64()),
        ("float64", 1.5, pa.float64()),
        ("string", "first", pa.string()),
        ("bool", True, pa.bool_()),
    ],
)
def test_accepts_supported_declared_schema_types(
    rest_config: Callable[..., dict[str, Any]],
    mock_json_response: Callable[[dict[str, Any]], None],
    type_name: str,
    value: object,
    expected_type: pa.DataType,
) -> None:
    mock_json_response({"items": [{"value": value}]})

    table = RestConnector(rest_config(schema={"value": type_name})).read().read_all()

    assert table.schema == pa.schema([pa.field("value", expected_type)])
    assert table.to_pylist() == [{"value": value}]


@pytest.mark.parametrize(
    ("overrides", "expected_errors"),
    [
        (
            {"schema_policy": "cast"},
            {(("schema_policy",), "literal_error")},
        ),
        (
            {"params": {"page": 1}},
            {(("params", "page"), "string_type")},
        ),
        (
            {"headers": {"Accept": 1}},
            {(("headers", "Accept"), "string_type")},
        ),
        (
            {"auth": {"type": "basic"}},
            {(("auth", "type"), "literal_error"), (("auth", "token_env"), "missing")},
        ),
        (
            {"pagination": {"type": "cursor"}},
            {(("pagination", "type"), "literal_error")},
        ),
        (
            {"pagination": {"type": "offset"}},
            {
                (("pagination", "offset_param"), "missing"),
                (("pagination", "limit_param"), "missing"),
                (("pagination", "page_size"), "missing"),
                (("pagination", "total_path"), "missing"),
            },
        ),
        (
            {
                "pagination": {
                    "type": "offset",
                    "offset_param": "offset",
                    "limit_param": "limit",
                    "page_size": True,
                    "total_path": "total",
                }
            },
            {(("pagination", "page_size"), "int_type")},
        ),
        (
            {"request": {"timeout_seconds": 0}},
            {(("request", "timeout_seconds"), "greater_than")},
        ),
        (
            {"request": {"retries": -1}},
            {(("request", "retries"), "greater_than_equal")},
        ),
        (
            {"request": {"backoff_seconds": -1}},
            {(("request", "backoff_seconds"), "greater_than_equal")},
        ),
        (
            {"request": {"response_backoff_field": ""}},
            {(("request", "response_backoff_field"), "string_too_short")},
        ),
    ],
)
def test_rejects_invalid_rest_configuration_values(
    rest_config: Callable[..., RestConnectorConfig],
    overrides: dict[str, Any],
    expected_errors: set[tuple[tuple[str, ...], str]],
) -> None:
    with pytest.raises(ValidationError) as caught:
        rest_config(**overrides)

    errors = {(issue["loc"], issue["type"]) for issue in caught.value.errors(include_input=False)}
    assert expected_errors <= errors


def test_sends_bearer_token_from_environment(
    monkeypatch: pytest.MonkeyPatch,
    rest_config: Callable[..., dict[str, Any]],
) -> None:
    monkeypatch.setenv("PRODUCTS_API_TOKEN", "test-token")
    authorization_headers: list[str | None] = []
    monkeypatch.setattr(
        rest,
        "urlopen",
        lambda request: (
            authorization_headers.append(request.get_header("Authorization"))
            or _json_response({"items": [{"id": 1}]})
        ),
    )

    reader = RestConnector(
        rest_config(
            schema={"id": "int64"},
            auth={"type": "bearer", "token_env": "PRODUCTS_API_TOKEN"},
        )
    ).read()

    assert [batch.column("id").to_pylist() for batch in reader] == [[1]]
    assert authorization_headers == ["Bearer test-token"]


def test_rejects_missing_bearer_token_before_request(
    monkeypatch: pytest.MonkeyPatch,
    rest_config: Callable[..., dict[str, Any]],
) -> None:
    monkeypatch.delenv("MISSING_API_TOKEN", raising=False)
    monkeypatch.setattr(
        rest,
        "urlopen",
        lambda request: pytest.fail("request should not be sent without a bearer token"),
    )

    with pytest.raises(
        ValueError,
        match=r"Environment variable 'MISSING_API_TOKEN' for connector bearer authentication is not set.",
    ):
        RestConnector(
            rest_config(
                schema={"id": "int64"},
                auth={"type": "bearer", "token_env": "MISSING_API_TOKEN"},
            )
        ).read()


def test_uses_configured_offset_pagination(
    monkeypatch: pytest.MonkeyPatch,
    rest_config: Callable[..., dict[str, Any]],
) -> None:
    payloads = {
        0: {"products": [{"id": 1}, {"id": 2}], "total": 5},
        2: {"products": [{"id": 3}, {"id": 4}], "total": 5},
        4: {"products": [{"id": 5}], "total": 5},
    }
    requests: list[dict[str, list[str]]] = []
    authorization_headers: list[str | None] = []
    accept_headers: list[str | None] = []
    monkeypatch.setenv("PRODUCTS_API_TOKEN", "test-token")

    def urlopen(request: Any) -> BytesIO:
        query = parse_qs(urlsplit(request.full_url).query)
        requests.append(query)
        authorization_headers.append(request.get_header("Authorization"))
        accept_headers.append(request.get_header("Accept"))
        return _json_response(payloads[int(query["skip"][0])])

    monkeypatch.setattr(rest, "urlopen", urlopen)

    reader = RestConnector(
        rest_config(
            url="https://example.test/products",
            records_path="products",
            schema={"id": "int64"},
            auth={"type": "bearer", "token_env": "PRODUCTS_API_TOKEN"},
            headers={"Accept": "application/json"},
            params={"locale": "en-US"},
            pagination={
                "type": "offset",
                "offset_param": "skip",
                "limit_param": "limit",
                "page_size": 2,
                "total_path": "total",
            },
        )
    ).read()

    assert [batch.column("id").to_pylist() for batch in reader] == [[1, 2], [3, 4], [5]]
    assert requests == [
        {"locale": ["en-US"], "skip": ["0"], "limit": ["2"]},
        {"locale": ["en-US"], "skip": ["2"], "limit": ["2"]},
        {"locale": ["en-US"], "skip": ["4"], "limit": ["2"]},
    ]
    assert authorization_headers == ["Bearer test-token"] * 3
    assert accept_headers == ["application/json"] * 3


def test_rejects_authorization_header_with_bearer_auth(
    monkeypatch: pytest.MonkeyPatch,
    rest_config: Callable[..., dict[str, Any]],
) -> None:
    monkeypatch.setenv("PRODUCTS_API_TOKEN", "test-token")

    with pytest.raises(
        ValueError,
        match=r"connector.headers cannot define Authorization when connector.auth is configured.",
    ):
        RestConnector(
            rest_config(
                auth={"type": "bearer", "token_env": "PRODUCTS_API_TOKEN"},
                headers={"Authorization": "Bearer another-token"},
            )
        ).read()


def test_retries_retryable_http_failures_with_exponential_backoff(
    monkeypatch: pytest.MonkeyPatch,
    rest_config: Callable[..., dict[str, Any]],
) -> None:
    timeouts: list[float] = []
    delays: list[float] = []

    def urlopen(request: Any, timeout: float) -> BytesIO:
        timeouts.append(timeout)
        if len(timeouts) < 3:
            raise HTTPError(request.full_url, 503, "service unavailable", hdrs=None, fp=None)
        return _json_response({"items": [{"id": 1}]})

    monkeypatch.setattr(rest, "urlopen", urlopen)
    monkeypatch.setattr(rest, "sleep", delays.append)

    reader = RestConnector(
        rest_config(
            schema={"id": "int64"},
            request={"timeout_seconds": 2.5, "retries": 2, "backoff_seconds": 1},
        )
    ).read()

    assert [batch.column("id").to_pylist() for batch in reader] == [[1]]
    assert timeouts == [2.5, 2.5, 2.5]
    assert delays == [1, 2]


@pytest.mark.parametrize("encoding", ["gzip", "deflate", "gzip-without-header"])
def test_decodes_compressed_json_responses(
    monkeypatch: pytest.MonkeyPatch,
    rest_config: Callable[..., dict[str, Any]],
    encoding: str,
) -> None:
    raw = json.dumps({"items": [{"id": 1}]}).encode()
    body = zlib.compress(raw) if encoding == "deflate" else gzip.compress(raw)

    class Response(BytesIO):
        headers = {} if encoding == "gzip-without-header" else {"Content-Encoding": encoding}

    monkeypatch.setattr(rest, "urlopen", lambda request: Response(body))
    result = RestConnector(rest_config(schema={"id": "int64"})).read().read_all()

    assert result.to_pylist() == [{"id": 1}]


def test_rejects_unsupported_response_encoding(
    monkeypatch: pytest.MonkeyPatch,
    rest_config: Callable[..., dict[str, Any]],
) -> None:
    class Response(BytesIO):
        headers = {"Content-Encoding": "br"}

    monkeypatch.setattr(rest, "urlopen", lambda request: Response(b"not-json"))
    with pytest.raises(ValueError, match="Unsupported HTTP Content-Encoding: 'br'"):
        RestConnector(rest_config()).read()


def test_waits_for_configured_response_backoff_before_next_request(
    monkeypatch: pytest.MonkeyPatch,
    rest_config: Callable[..., dict[str, Any]],
) -> None:
    events: list[tuple[str, float | int]] = []

    def urlopen(request: Any) -> BytesIO:
        offset = int(parse_qs(urlsplit(request.full_url).query)["offset"][0])
        events.append(("request", offset))
        return _json_response({"items": [{"id": offset}], "total": 2, "delay": 2.5})

    monkeypatch.setattr(rest, "urlopen", urlopen)
    monkeypatch.setattr(rest, "sleep", lambda delay: events.append(("sleep", delay)))
    result = (
        RestConnector(
            rest_config(
                schema={"id": "int64"},
                request={"response_backoff_field": "delay"},
                pagination={
                    "type": "offset",
                    "offset_param": "offset",
                    "limit_param": "limit",
                    "page_size": 1,
                    "total_path": "total",
                },
            )
        )
        .read()
        .read_all()
    )

    assert result.to_pylist() == [{"id": 0}, {"id": 1}]
    assert events == [("request", 0), ("sleep", 2.5), ("request", 1), ("sleep", 2.5)]


def test_waits_for_response_backoff_on_http_errors_before_retry(
    monkeypatch: pytest.MonkeyPatch,
    rest_config: Callable[..., dict[str, Any]],
) -> None:
    events: list[tuple[str, int | float]] = []

    def urlopen(request: Any) -> BytesIO:
        events.append(("request", 1))
        if len(events) == 1:
            body = gzip.compress(json.dumps({"delay": 3}).encode())
            raise HTTPError(
                request.full_url, 503, "unavailable", {"Content-Encoding": "gzip"}, BytesIO(body)
            )
        return _json_response({"items": [{"id": 1}]})

    monkeypatch.setattr(rest, "urlopen", urlopen)
    monkeypatch.setattr(rest, "sleep", lambda delay: events.append(("sleep", delay)))
    result = (
        RestConnector(
            rest_config(
                schema={"id": "int64"},
                request={"response_backoff_field": "delay", "retries": 1, "backoff_seconds": 1},
            )
        )
        .read()
        .read_all()
    )

    assert result.to_pylist() == [{"id": 1}]
    assert events == [("request", 1), ("sleep", 3), ("sleep", 1), ("request", 1)]


def test_rejects_uninspectable_http_error_backoff_without_retrying(
    monkeypatch: pytest.MonkeyPatch,
    rest_config: Callable[..., dict[str, Any]],
) -> None:
    attempts: list[int] = []

    def urlopen(request: Any) -> BytesIO:
        attempts.append(1)
        raise HTTPError(request.full_url, 503, "unavailable", {}, BytesIO(b"not-json"))

    monkeypatch.setattr(rest, "urlopen", urlopen)
    with pytest.raises(ValueError, match="Cannot inspect response backoff in HTTP 503 response"):
        RestConnector(rest_config(request={"response_backoff_field": "delay", "retries": 1})).read()
    assert attempts == [1]


def test_waits_for_response_backoff_before_reporting_http_error(
    monkeypatch: pytest.MonkeyPatch,
    rest_config: Callable[..., dict[str, Any]],
) -> None:
    delays: list[float] = []

    def urlopen(request: Any) -> BytesIO:
        raise HTTPError(request.full_url, 400, "bad request", {}, _json_response({"delay": 4}))

    monkeypatch.setattr(rest, "urlopen", urlopen)
    monkeypatch.setattr(rest, "sleep", delays.append)
    with pytest.raises(HTTPError, match="HTTP Error 400"):
        RestConnector(rest_config(request={"response_backoff_field": "delay"})).read()
    assert delays == [4]


@pytest.mark.parametrize("value", [None, True, -1, "2", float("inf"), float("nan")])
def test_rejects_invalid_response_backoff(
    rest_config: Callable[..., dict[str, Any]],
    mock_json_response: Callable[[dict[str, Any]], None],
    value: Any,
) -> None:
    mock_json_response({"items": [{"id": 1}], "delay": value})
    with pytest.raises(ValueError, match="Response backoff field 'delay' must be"):
        RestConnector(
            rest_config(schema={"id": "int64"}, request={"response_backoff_field": "delay"})
        ).read()


def test_response_backoff_is_optional_and_opt_in(
    monkeypatch: pytest.MonkeyPatch,
    rest_config: Callable[..., dict[str, Any]],
    mock_json_response: Callable[[dict[str, Any]], None],
) -> None:
    delays: list[float] = []
    monkeypatch.setattr(rest, "sleep", delays.append)
    mock_json_response({"items": [{"id": 1}]})
    RestConnector(
        rest_config(schema={"id": "int64"}, request={"response_backoff_field": "delay"})
    ).read()
    mock_json_response({"items": [{"id": 1}], "delay": "ignored"})
    RestConnector(rest_config(schema={"id": "int64"})).read()

    assert delays == []


def test_retries_transport_failures(
    monkeypatch: pytest.MonkeyPatch,
    rest_config: Callable[..., dict[str, Any]],
) -> None:
    attempts = 0
    delays: list[float] = []

    def urlopen(request: Any, timeout: float) -> BytesIO:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise URLError("temporary network failure")
        return _json_response({"items": [{"id": 1}]})

    monkeypatch.setattr(rest, "urlopen", urlopen)
    monkeypatch.setattr(rest, "sleep", delays.append)

    reader = RestConnector(
        rest_config(
            schema={"id": "int64"},
            request={"timeout_seconds": 2, "retries": 1, "backoff_seconds": 0.5},
        )
    ).read()

    assert [batch.column("id").to_pylist() for batch in reader] == [[1]]
    assert attempts == 2
    assert delays == [0.5]


def test_does_not_retry_non_retryable_http_errors(
    monkeypatch: pytest.MonkeyPatch,
    rest_config: Callable[..., dict[str, Any]],
) -> None:
    attempts = 0
    delays: list[float] = []

    def urlopen(request: Any, timeout: float) -> BytesIO:
        nonlocal attempts
        attempts += 1
        raise HTTPError(request.full_url, 401, "unauthorized", hdrs=None, fp=None)

    monkeypatch.setattr(rest, "urlopen", urlopen)
    monkeypatch.setattr(rest, "sleep", delays.append)

    with pytest.raises(HTTPError, match="HTTP Error 401: unauthorized"):
        RestConnector(
            rest_config(
                schema={"id": "int64"},
                request={"timeout_seconds": 2, "retries": 3, "backoff_seconds": 1},
            )
        ).read()

    assert attempts == 1
    assert delays == []

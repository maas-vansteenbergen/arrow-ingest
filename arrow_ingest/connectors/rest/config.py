"""REST connector configuration."""

from __future__ import annotations

from typing import Annotated, Literal

from pydantic import AliasChoices, BaseModel, ConfigDict, Field, model_validator

NonEmptyString = Annotated[str, Field(min_length=1)]
ArrowType = Literal["int64", "float64", "string", "bool"]


class RestAuthConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    type: Literal["bearer"]
    token_env: NonEmptyString


class RestCursorConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    type: Literal["high_watermark"]
    field: NonEmptyString
    request_param: NonEmptyString


class RestPaginationConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    type: Literal["offset"]
    offset_param: NonEmptyString
    limit_param: NonEmptyString
    page_size: Annotated[int, Field(gt=0)]
    total_path: NonEmptyString


class RestRequestConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    timeout_seconds: Annotated[float, Field(gt=0)] | None = None
    retries: Annotated[int, Field(ge=0)] = 0
    backoff_seconds: Annotated[float, Field(ge=0)] = 0
    response_backoff_field: NonEmptyString | None = None


class RestConnectorConfig(BaseModel):
    model_config = ConfigDict(
        extra="forbid",
        strict=True,
        frozen=True,
        hide_input_in_errors=True,
    )

    type: Literal["rest"]
    url: NonEmptyString
    records_path: NonEmptyString
    schema_: dict[NonEmptyString, ArrowType] = Field(validation_alias=AliasChoices("schema"))
    schema_policy: Literal["strict"] = "strict"
    params: dict[NonEmptyString, str] = {}
    headers: dict[NonEmptyString, str] = {}
    auth: RestAuthConfig | None = None
    cursor: RestCursorConfig | None = None
    pagination: RestPaginationConfig | None = None
    request: RestRequestConfig | None = None

    @model_validator(mode="after")
    def validate_composed_configuration(self) -> "RestConnectorConfig":
        if self.auth is not None and "authorization" in {
            name.casefold() for name in self.headers
        }:
            raise ValueError(
                "connector.headers cannot define Authorization when connector.auth is configured."
            )
        if self.cursor is not None:
            declared_type = self.schema_.get(self.cursor.field)
            if declared_type is None:
                raise ValueError(
                    f"connector.cursor.field {self.cursor.field!r} must be declared "
                    "in connector.schema."
                )
            if declared_type != "int64":
                raise ValueError("connector.cursor.field must have declared type 'int64'.")
        return self

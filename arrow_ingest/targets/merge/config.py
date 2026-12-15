"""Shared merge configuration models and validation."""

from __future__ import annotations

from collections.abc import Mapping
from enum import StrEnum
from typing import Annotated, Any

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    TypeAdapter,
    ValidationError,
    ValidationInfo,
    field_validator,
    model_validator,
)

from ...configuration.errors import ConfigurationError, format_validation_error

NonEmptyString = Annotated[str, Field(strict=True, min_length=1)]
FieldNames = Annotated[tuple[NonEmptyString, ...], Field(min_length=1)]
_SCD2_FIELDS = ("tracked_fields", "effective_at", "valid_from", "valid_to", "is_current")


class MergeStrategy(StrEnum):
    """Select how a target incorporates an incoming Arrow stream."""

    APPEND = "append"
    REPLACE = "replace"
    SCD2 = "scd2"
    UPSERT = "upsert"


class SCD2Configuration(BaseModel):
    """Define the source fields and output columns for SCD2 history."""

    model_config = ConfigDict(
        extra="forbid",
        strict=True,
        frozen=True,
        hide_input_in_errors=True,
    )

    tracked_fields: FieldNames
    effective_at: NonEmptyString
    valid_from: NonEmptyString
    valid_to: NonEmptyString
    is_current: NonEmptyString

    @field_validator("tracked_fields", mode="before")
    @classmethod
    def normalize_tracked_fields(cls, value: Any) -> Any:
        return tuple(value) if isinstance(value, list) else value

    @model_validator(mode="after")
    def validate_distinct_fields(self) -> SCD2Configuration:
        fields = (self.effective_at, self.valid_from, self.valid_to, self.is_current)
        if len(set(self.tracked_fields)) != len(self.tracked_fields):
            raise ValueError("SCD2 tracked fields must not contain duplicates.")
        if len(set(fields)) != len(fields):
            raise ValueError("SCD2 effective and metadata field names must be distinct.")
        return self


class MergeConfiguration(BaseModel):
    """Define the strategy and fields that control a target load."""

    model_config = ConfigDict(
        extra="forbid",
        strict=True,
        frozen=True,
        hide_input_in_errors=True,
        validate_default=True,
    )

    strategy: Annotated[MergeStrategy, Field(strict=False)]
    keys: tuple[NonEmptyString, ...] = ()
    tracked_fields: FieldNames | None = None
    effective_at: NonEmptyString | None = None
    valid_from: NonEmptyString | None = None
    valid_to: NonEmptyString | None = None
    is_current: NonEmptyString | None = None

    @model_validator(mode="before")
    @classmethod
    def normalize_yaml_configuration(cls, value: Any) -> Any:
        if isinstance(value, str):
            return {"strategy": value}
        if not isinstance(value, Mapping):
            return value

        configuration = dict(value)
        for field in ("keys", "tracked_fields"):
            if field not in configuration:
                continue
            field_value = configuration[field]
            if field == "keys" and field_value is None:
                configuration[field] = ()
            elif isinstance(field_value, list):
                configuration[field] = tuple(field_value)
        return configuration

    @field_validator("keys")
    @classmethod
    def validate_keys(cls, value: tuple[str, ...], info: ValidationInfo) -> tuple[str, ...]:
        if len(set(value)) != len(value):
            raise ValueError("merge keys must not contain duplicates.")
        strategy = info.data.get("strategy")
        if strategy is None:
            return value
        if strategy in (MergeStrategy.UPSERT, MergeStrategy.SCD2) and not value:
            label = "SCD2" if strategy is MergeStrategy.SCD2 else "Upsert"
            raise ValueError(f"{label} merge configurations must define one or more keys.")
        if strategy not in (MergeStrategy.UPSERT, MergeStrategy.SCD2) and value:
            raise ValueError(f"Merge strategy {strategy.value!r} does not accept keys.")
        return value

    @field_validator(*_SCD2_FIELDS)
    @classmethod
    def validate_scd2_fields(cls, value: Any, info: ValidationInfo) -> Any:
        strategy = info.data.get("strategy")
        field = info.field_name
        if strategy is None:
            return value
        if strategy is MergeStrategy.SCD2 and value is None:
            raise ValueError(f"merge.{field} must be defined for SCD2.")
        if strategy is not MergeStrategy.SCD2 and value is not None:
            raise ValueError(f"Merge strategy {strategy.value!r} does not accept SCD2 settings.")
        if value is None:
            return value
        if field == "tracked_fields":
            keys = info.data.get("keys", ())
            if len(set(value)) != len(value):
                raise ValueError("SCD2 tracked fields must not contain duplicates.")
            if set(keys).intersection(value):
                raise ValueError("SCD2 tracked fields must not include key fields.")
            return value

        previous_fields = {
            "valid_from": ("effective_at",),
            "valid_to": ("effective_at", "valid_from"),
            "is_current": ("effective_at", "valid_from", "valid_to"),
        }.get(field, ())
        if value in (info.data.get(name) for name in previous_fields):
            raise ValueError("SCD2 effective and metadata field names must be distinct.")
        return value

    @model_validator(mode="after")
    def reject_unspecified_scd2_fields(self) -> MergeConfiguration:
        supplied_scd2_fields = self.model_fields_set.intersection(_SCD2_FIELDS)
        if self.strategy is not MergeStrategy.SCD2 and supplied_scd2_fields:
            raise ValueError(
                f"Merge strategy {self.strategy.value!r} does not accept SCD2 settings."
            )
        return self

    @property
    def scd2(self) -> SCD2Configuration | None:
        if self.strategy is not MergeStrategy.SCD2:
            return None
        if (
            self.tracked_fields is None
            or self.effective_at is None
            or self.valid_from is None
            or self.valid_to is None
            or self.is_current is None
        ):
            raise AssertionError("Validated SCD2 configuration is missing required fields.")
        return SCD2Configuration(
            tracked_fields=self.tracked_fields,
            effective_at=self.effective_at,
            valid_from=self.valid_from,
            valid_to=self.valid_to,
            is_current=self.is_current,
        )


def parse_merge_strategy(value: str) -> MergeStrategy:
    """Parse a configured merge strategy."""
    return TypeAdapter(MergeStrategy).validate_python(value)


def parse_merge_configuration(value: Any) -> MergeConfiguration:
    """Validate a merge strategy string or YAML-compatible mapping."""
    return MergeConfiguration.model_validate(value)


def parse_target_merge_configuration(target: Mapping[str, Any]) -> MergeConfiguration:
    """Validate the merge configuration nested in a target configuration."""
    try:
        value = target["merge"]
    except KeyError as error:
        raise ConfigurationError("target.merge must be defined.") from error
    try:
        return parse_merge_configuration(value)
    except ValidationError as error:
        raise ConfigurationError(format_validation_error(error, "target.merge")) from None


__all__ = [
    "MergeConfiguration",
    "MergeStrategy",
    "SCD2Configuration",
    "parse_merge_configuration",
    "parse_merge_strategy",
    "parse_target_merge_configuration",
]

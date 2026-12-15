"""Shared merge configuration models and validation."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import Annotated, Any, Literal, cast

from pydantic import (
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    PrivateAttr,
    TypeAdapter,
    ValidationError,
    ValidationInfo,
    field_validator,
    model_validator,
)

from ....configuration.errors import ConfigurationError, format_validation_error

NonEmptyString = Annotated[str, Field(strict=True, min_length=1)]
FieldNames = Annotated[tuple[NonEmptyString, ...], Field(min_length=1)]


class MergeStrategy(StrEnum):
    """Select how a target incorporates an incoming Arrow stream."""

    APPEND = "append"
    REPLACE = "replace"
    SCD2 = "scd2"
    UPSERT = "upsert"


@dataclass(frozen=True)
class SCD2Configuration:
    """Define the source fields and output columns for SCD2 history."""

    tracked_fields: tuple[str, ...]
    effective_at: str
    valid_from: str
    valid_to: str
    is_current: str


class _StrategyInput(BaseModel):
    model_config = ConfigDict(
        extra="forbid",
        strict=True,
        frozen=True,
        hide_input_in_errors=True,
    )

    strategy: Annotated[MergeStrategy, Field(strict=False)]


class _MergeConfigurationBase[StrategyT](BaseModel):
    model_config = ConfigDict(
        extra="forbid",
        strict=True,
        frozen=True,
        hide_input_in_errors=True,
    )

    strategy: StrategyT
    keys: tuple[NonEmptyString, ...] = ()

    @field_validator("keys")
    @classmethod
    def validate_keys(cls, value: tuple[str, ...], info: ValidationInfo) -> tuple[str, ...]:
        if len(set(value)) != len(value):
            raise ValueError("merge keys must not contain duplicates.")
        strategy = info.data.get("strategy")
        if strategy in (MergeStrategy.APPEND, MergeStrategy.REPLACE) and value:
            raise ValueError(f"Merge strategy {strategy.value!r} does not accept keys.")
        return value

    @property
    def scd2(self) -> SCD2Configuration | None:
        return None


class _AppendMergeConfiguration(
    _MergeConfigurationBase[Literal[MergeStrategy.APPEND]],
):
    pass


class _ReplaceMergeConfiguration(
    _MergeConfigurationBase[Literal[MergeStrategy.REPLACE]],
):
    pass


class _UpsertMergeConfiguration(
    _MergeConfigurationBase[Literal[MergeStrategy.UPSERT]],
):
    keys: FieldNames


class _SCD2MergeConfiguration(
    _MergeConfigurationBase[Literal[MergeStrategy.SCD2]],
):
    keys: FieldNames
    tracked_fields: FieldNames
    effective_at: NonEmptyString
    valid_from: NonEmptyString
    valid_to: NonEmptyString
    is_current: NonEmptyString
    _scd2: SCD2Configuration = PrivateAttr()

    @field_validator("tracked_fields")
    @classmethod
    def validate_tracked_fields(
        cls,
        value: tuple[str, ...],
        info: ValidationInfo,
    ) -> tuple[str, ...]:
        if len(set(value)) != len(value):
            raise ValueError("SCD2 tracked fields must not contain duplicates.")
        keys = info.data.get("keys", ())
        if set(keys).intersection(value):
            raise ValueError("SCD2 tracked fields must not include key fields.")
        return value

    @model_validator(mode="after")
    def validate_distinct_metadata_fields(self) -> _SCD2MergeConfiguration:
        fields = (self.effective_at, self.valid_from, self.valid_to, self.is_current)
        if len(set(fields)) != len(fields):
            raise ValueError("SCD2 effective and metadata field names must be distinct.")
        return self

    def model_post_init(self, __context: Any) -> None:
        self._scd2 = SCD2Configuration(
            tracked_fields=self.tracked_fields,
            effective_at=self.effective_at,
            valid_from=self.valid_from,
            valid_to=self.valid_to,
            is_current=self.is_current,
        )

    @property
    def scd2(self) -> SCD2Configuration:
        return self._scd2


type MergeConfiguration = Annotated[
    _AppendMergeConfiguration
    | _ReplaceMergeConfiguration
    | _UpsertMergeConfiguration
    | _SCD2MergeConfiguration,
    Field(discriminator="strategy"),
]


def _normalize_yaml_configuration(value: Any) -> Any:
    if isinstance(value, str):
        value = {"strategy": value}
    if not isinstance(value, Mapping):
        return value

    configuration = cast(dict[str, Any], dict(value))
    strategy_input = {"strategy": configuration["strategy"]} if "strategy" in configuration else {}
    configuration["strategy"] = _StrategyInput.model_validate(strategy_input).strategy

    if "keys" in configuration:
        keys = configuration["keys"]
        if keys is None:
            configuration["keys"] = ()
        elif isinstance(keys, list):
            configuration["keys"] = tuple(keys)
    if configuration["strategy"] is MergeStrategy.SCD2:
        tracked_fields = configuration.get("tracked_fields")
        if isinstance(tracked_fields, list):
            configuration["tracked_fields"] = tuple(tracked_fields)
    return configuration


type _MergeConfigurationInput = Annotated[
    MergeConfiguration,
    BeforeValidator(_normalize_yaml_configuration),
]
_MERGE_CONFIGURATION_ADAPTER: TypeAdapter[MergeConfiguration] = TypeAdapter(
    _MergeConfigurationInput
)


def parse_merge_strategy(value: str) -> MergeStrategy:
    """Parse a configured merge strategy."""
    return TypeAdapter(MergeStrategy).validate_python(value)


def parse_merge_configuration(value: Any) -> MergeConfiguration:
    """Validate a merge strategy string or YAML-compatible mapping."""
    return _MERGE_CONFIGURATION_ADAPTER.validate_python(value)


def parse_target_merge_configuration(target: Mapping[str, Any]) -> MergeConfiguration:
    """Validate the merge configuration nested in a target configuration."""
    try:
        value = target["merge"]
    except KeyError as error:
        raise ConfigurationError("target.merge must be defined.") from error
    try:
        return parse_merge_configuration(value)
    except ValidationError as error:
        strategy = value if isinstance(value, str) else None
        if isinstance(value, Mapping):
            strategy = value.get("strategy")
        strategy_label = strategy.value if isinstance(strategy, MergeStrategy) else strategy
        strip_location_prefix = (
            (strategy_label,)
            if isinstance(strategy_label, str)
            and any(strategy_label == option.value for option in MergeStrategy)
            else ()
        )
        raise ConfigurationError(
            format_validation_error(
                error,
                "target.merge",
                strip_location_prefix=strip_location_prefix,
            )
        ) from None


__all__ = [
    "MergeConfiguration",
    "MergeStrategy",
    "SCD2Configuration",
    "parse_merge_configuration",
    "parse_merge_strategy",
    "parse_target_merge_configuration",
]

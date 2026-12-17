"""Merge configuration parsing and public exports."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Annotated, Any

from pydantic import BaseModel, ConfigDict, Field, TypeAdapter, ValidationError

from ....configuration.errors import ConfigurationError, format_validation_error
from .scd2.config import SCD2Configuration, SCD2MergeConfiguration
from .strategies.append import AppendMergeConfiguration
from .strategies.base import MergeConfigurationBase, MergeStrategy
from .strategies.replace import ReplaceMergeConfiguration
from .upsert.config import UpsertMergeConfiguration

type MergeConfiguration = (
    AppendMergeConfiguration
    | ReplaceMergeConfiguration
    | UpsertMergeConfiguration
    | SCD2MergeConfiguration
)


class _StrategyInput(BaseModel):
    model_config = ConfigDict(
        extra="forbid",
        strict=True,
        frozen=True,
        hide_input_in_errors=True,
    )

    strategy: Annotated[MergeStrategy, Field(strict=False)]


_MAPPING_ADAPTER: TypeAdapter[Mapping[str, Any]] = TypeAdapter(Mapping[str, Any])


def parse_merge_strategy(value: str) -> MergeStrategy:
    """Parse a configured merge strategy."""
    return _StrategyInput.model_validate({"strategy": value}).strategy


def parse_merge_configuration(value: Any) -> MergeConfiguration:
    """Validate a merge strategy string or YAML-compatible mapping."""
    if isinstance(value, str):
        configuration: dict[str, Any] = {"strategy": value}
    else:
        configuration = dict(_MAPPING_ADAPTER.validate_python(value, strict=True))

    strategy_input = {"strategy": configuration["strategy"]} if "strategy" in configuration else {}
    strategy = _StrategyInput.model_validate(strategy_input).strategy
    configuration["strategy"] = strategy

    for field in ("keys", "tracked_fields"):
        if field not in configuration:
            continue
        field_value = configuration[field]
        if field == "keys" and field_value is None:
            configuration[field] = ()
        elif isinstance(field_value, list):
            configuration[field] = tuple(field_value)

    match strategy:
        case MergeStrategy.APPEND:
            return AppendMergeConfiguration.model_validate(configuration)
        case MergeStrategy.REPLACE:
            return ReplaceMergeConfiguration.model_validate(configuration)
        case MergeStrategy.UPSERT:
            return UpsertMergeConfiguration.model_validate(configuration)
        case MergeStrategy.SCD2:
            return SCD2MergeConfiguration.model_validate(configuration)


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
    "AppendMergeConfiguration",
    "MergeConfiguration",
    "MergeConfigurationBase",
    "MergeStrategy",
    "ReplaceMergeConfiguration",
    "SCD2MergeConfiguration",
    "SCD2Configuration",
    "UpsertMergeConfiguration",
    "parse_merge_configuration",
    "parse_merge_strategy",
    "parse_target_merge_configuration",
]

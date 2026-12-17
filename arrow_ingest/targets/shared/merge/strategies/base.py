"""Shared types and fields for merge strategy configurations."""

from __future__ import annotations

from enum import StrEnum
from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, field_validator

NonEmptyString = Annotated[str, Field(strict=True, min_length=1)]
FieldNames = Annotated[tuple[NonEmptyString, ...], Field(min_length=1)]


class MergeStrategy(StrEnum):
    """Select how a target incorporates an incoming Arrow stream."""

    APPEND = "append"
    REPLACE = "replace"
    SCD2 = "scd2"
    UPSERT = "upsert"


class MergeConfigurationBase(BaseModel):
    model_config = ConfigDict(
        extra="forbid",
        strict=True,
        frozen=True,
        hide_input_in_errors=True,
    )

    keys: tuple[NonEmptyString, ...] = ()

    @field_validator("keys")
    @classmethod
    def validate_unique_keys(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        if len(set(value)) != len(value):
            raise ValueError("merge keys must not contain duplicates.")
        return value


def _reject_strategy_keys(value: tuple[str, ...], strategy: MergeStrategy) -> tuple[str, ...]:
    if value:
        raise ValueError(f"Merge strategy {strategy.value!r} does not accept keys.")
    return value

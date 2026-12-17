"""SCD2 merge configuration."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Literal

from pydantic import PrivateAttr, ValidationInfo, field_validator, model_validator

from ..strategies.base import (
    FieldNames,
    MergeConfigurationBase,
    MergeStrategy,
    NonEmptyString,
)


@dataclass(frozen=True)
class SCD2Configuration:
    """Define the source fields and output columns for SCD2 history."""

    tracked_fields: tuple[str, ...]
    effective_at: str
    valid_from: str
    valid_to: str
    is_current: str


class SCD2MergeConfiguration(MergeConfigurationBase):
    strategy: Literal[MergeStrategy.SCD2]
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
        if set(info.data.get("keys", ())).intersection(value):
            raise ValueError("SCD2 tracked fields must not include key fields.")
        return value

    @model_validator(mode="after")
    def validate_distinct_metadata_fields(self) -> SCD2MergeConfiguration:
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

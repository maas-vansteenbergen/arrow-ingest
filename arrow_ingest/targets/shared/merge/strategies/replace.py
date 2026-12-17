"""Replace merge configuration."""

from __future__ import annotations

from typing import Literal

from pydantic import field_validator

from .base import MergeStrategy, MergeConfigurationBase, _reject_strategy_keys


class ReplaceMergeConfiguration(MergeConfigurationBase):
    strategy: Literal[MergeStrategy.REPLACE]

    @field_validator("keys")
    @classmethod
    def reject_keys(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        return _reject_strategy_keys(value, MergeStrategy.REPLACE)

    @property
    def scd2(self) -> None:
        return None

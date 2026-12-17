"""Upsert merge configuration."""

from __future__ import annotations

from typing import Literal

from ..strategies.base import FieldNames, MergeStrategy, MergeConfigurationBase


class UpsertMergeConfiguration(MergeConfigurationBase):
    strategy: Literal[MergeStrategy.UPSERT]
    keys: FieldNames

    @property
    def scd2(self) -> None:
        return None

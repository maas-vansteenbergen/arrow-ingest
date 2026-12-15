"""Shared merge operations and backwards-compatible configuration exports."""

from ...merge.config import (
    MergeConfiguration,
    MergeStrategy,
    SCD2Configuration,
    parse_merge_configuration,
    parse_merge_strategy,
    parse_target_merge_configuration,
)

__all__ = [
    "MergeConfiguration",
    "MergeStrategy",
    "SCD2Configuration",
    "parse_merge_configuration",
    "parse_merge_strategy",
    "parse_target_merge_configuration",
]

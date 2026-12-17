"""Shared merge operations and configuration."""

from .config import (
    AppendMergeConfiguration,
    MergeConfiguration,
    MergeConfigurationBase,
    MergeStrategy,
    ReplaceMergeConfiguration,
    SCD2Configuration,
    SCD2MergeConfiguration,
    UpsertMergeConfiguration,
    parse_merge_configuration,
    parse_merge_strategy,
    parse_target_merge_configuration,
)

__all__ = [
    "AppendMergeConfiguration",
    "MergeConfiguration",
    "MergeConfigurationBase",
    "MergeStrategy",
    "ReplaceMergeConfiguration",
    "SCD2Configuration",
    "SCD2MergeConfiguration",
    "UpsertMergeConfiguration",
    "parse_merge_configuration",
    "parse_merge_strategy",
    "parse_target_merge_configuration",
]

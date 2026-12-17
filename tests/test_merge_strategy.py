from __future__ import annotations

import pytest
from pydantic import ValidationError

from arrow_ingest.targets.shared.merge.config import (
    MergeStrategy,
    SCD2Configuration,
    parse_merge_configuration,
    parse_merge_strategy,
)


@pytest.mark.parametrize(
    ("configuration", "strategy"),
    [
        ("replace", MergeStrategy.REPLACE),
        ({"strategy": "replace"}, MergeStrategy.REPLACE),
        ("append", MergeStrategy.APPEND),
        ({"strategy": "append"}, MergeStrategy.APPEND),
    ],
)
def test_parses_supported_strategy(configuration: object, strategy: MergeStrategy) -> None:
    assert parse_merge_strategy(strategy.value) is strategy
    merge = parse_merge_configuration(configuration)

    assert merge.strategy is strategy
    assert merge.keys == ()
    assert merge.scd2 is None


def test_parses_upsert_configuration() -> None:
    merge = parse_merge_configuration({"strategy": "upsert", "keys": ["id", "version"]})

    assert merge.strategy is MergeStrategy.UPSERT
    assert merge.keys == ("id", "version")


def test_rejects_scalar_upsert_without_keys() -> None:
    with pytest.raises(ValidationError):
        parse_merge_configuration("upsert")


def test_parses_scd2_configuration() -> None:
    merge = parse_merge_configuration(
        {
            "strategy": "scd2",
            "keys": ["id"],
            "tracked_fields": ["title"],
            "effective_at": "version",
            "valid_from": "valid_from",
            "valid_to": "valid_to",
            "is_current": "is_current",
        }
    )

    assert merge.strategy is MergeStrategy.SCD2
    assert merge.keys == ("id",)
    assert merge.scd2 == SCD2Configuration(
        tracked_fields=("title",),
        effective_at="version",
        valid_from="valid_from",
        valid_to="valid_to",
        is_current="is_current",
    )


@pytest.mark.parametrize(
    "configuration",
    [
        None,
        {},
        "upsert",
        "scd2",
        {"strategy": "append", "keys": ["id"]},
        {"strategy": "append", "effective_at": None},
        {"strategy": "upsert"},
        {"strategy": "upsert", "keys": "id"},
        {"strategy": "upsert", "keys": [""]},
        {"strategy": "upsert", "keys": ["id", "id"]},
        {"strategy": "upsert", "keys": ["id"], "effective_at": "version"},
        {
            "strategy": "scd2",
            "keys": ["id"],
            "tracked_fields": ["title", "title"],
            "effective_at": "version",
            "valid_from": "valid_from",
            "valid_to": "valid_to",
            "is_current": "is_current",
        },
        {
            "strategy": "scd2",
            "keys": ["id"],
            "tracked_fields": [],
            "effective_at": "version",
            "valid_from": "valid_from",
            "valid_to": "valid_to",
            "is_current": "is_current",
        },
        {
            "strategy": "scd2",
            "keys": ["id"],
            "tracked_fields": ["id"],
            "effective_at": "version",
            "valid_from": "valid_from",
            "valid_to": "valid_to",
            "is_current": "is_current",
        },
        {
            "strategy": "scd2",
            "keys": ["id"],
            "tracked_fields": ["title"],
            "effective_at": "version",
            "valid_from": "valid_from",
            "valid_to": "valid_from",
            "is_current": "is_current",
        },
    ],
)
def test_rejects_invalid_merge_configuration(configuration: object) -> None:
    with pytest.raises(ValidationError):
        parse_merge_configuration(configuration)


def test_rejects_unsupported_strategy() -> None:
    with pytest.raises(ValidationError):
        parse_merge_strategy("merge")

from __future__ import annotations

import pytest
from pydantic import BaseModel, ValidationError

from arrow_ingest import run_pipeline
from arrow_ingest.configuration.errors import ConfigurationError, format_validation_error
from arrow_ingest.connectors.parquet.config import ParquetConnectorConfig
from arrow_ingest.targets.shared.merge.config import (
    MergeStrategy,
    parse_target_merge_configuration,
)


def test_formats_invalid_merge_strategy_at_yaml_path(tmp_path) -> None:
    configuration = tmp_path / "pipeline.yaml"
    configuration.write_text(
        """
connector:
  type: parquet
  path: missing.parquet
target:
  type: parquet
  path: output.parquet
  merge: scp2
""".lstrip(),
        encoding="utf-8",
    )

    with pytest.raises(ConfigurationError) as caught:
        run_pipeline(configuration)

    message = str(caught.value)
    assert "target.merge.strategy:" in message
    assert all(f"'{strategy.value}'" in message for strategy in MergeStrategy)
    assert "scp2" not in message


def test_formats_missing_scd2_field_at_flat_yaml_path() -> None:
    with pytest.raises(ConfigurationError) as caught:
        parse_target_merge_configuration(
            {
                "merge": {
                    "strategy": "scd2",
                    "keys": ["id"],
                    "tracked_fields": ["name"],
                    "effective_at": "version",
                    "valid_from": "valid_from",
                    "valid_to": "valid_to",
                }
            }
        )

    assert "target.merge.is_current:" in str(caught.value)


def test_shows_literal_choices_without_supplied_value() -> None:
    with pytest.raises(ValidationError) as caught:
        ParquetConnectorConfig.model_validate({"type": "parqet", "path": "input.parquet"})

    message = format_validation_error(caught.value, "connector")

    assert "connector.type:" in message
    assert "'parquet'" in message
    assert "parqet" not in message


def test_shows_enum_choices_without_supplied_value() -> None:
    class Settings(BaseModel):
        strategy: MergeStrategy

    with pytest.raises(ValidationError) as caught:
        Settings.model_validate({"strategy": "scp2"})

    message = format_validation_error(caught.value, "target.merge")

    assert "target.merge.strategy:" in message
    assert all(f"'{strategy.value}'" in message for strategy in MergeStrategy)
    assert "scp2" not in message

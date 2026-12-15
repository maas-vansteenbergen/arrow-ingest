from __future__ import annotations

import pytest
from pydantic import BaseModel, ValidationError

from arrow_ingest.configuration.errors import format_validation_error
from arrow_ingest.connectors.parquet.config import ParquetConnectorConfig
from arrow_ingest.targets.shared.merge import MergeStrategy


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

from __future__ import annotations

import gzip
import json
from io import BytesIO

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from arrow_ingest import runner
from arrow_ingest.configuration.errors import ConfigurationError
from arrow_ingest.connectors import ParquetConnector, RestConnector
from arrow_ingest.connectors.rest import connector as rest
from arrow_ingest.connectors.rest.config import RestConnectorConfig
from arrow_ingest.cursor import Cursor
from arrow_ingest.runner import (
    _connector_from_config,
    _read_connector,
    _target_from_config,
)
from arrow_ingest.targets import DuckDBTarget, ParquetTarget
from arrow_ingest.targets.shared.merge.config import MergeStrategy, parse_merge_configuration


@pytest.fixture
def high_watermark_connector() -> RestConnector:
    return RestConnector(
        RestConnectorConfig.model_validate(
            {
                "type": "rest",
                "url": "https://example.test/items",
                "records_path": "items",
                "schema": {"id": "int64"},
                "cursor": {
                    "type": "high_watermark",
                    "field": "id",
                    "request_param": "after_id",
                },
            }
        )
    )


@pytest.mark.parametrize(
    ("config", "expected_type"),
    [
        (
            {
                "type": "rest",
                "url": "https://example.test/items",
                "records_path": "items",
                "schema": {"id": "int64"},
            },
            RestConnector,
        ),
        ({"type": "parquet", "path": "input.parquet"}, ParquetConnector),
    ],
)
def test_selects_configured_connector(config, expected_type) -> None:
    assert isinstance(_connector_from_config(config), expected_type)


@pytest.mark.parametrize(
    ("config", "expected_type"),
    [
        (
            {"type": "parquet", "path": "output.parquet", "merge": "replace"},
            ParquetTarget,
        ),
        (
            {
                "type": "duckdb",
                "path": "warehouse.duckdb",
                "table": "products",
                "merge": "replace",
            },
            DuckDBTarget,
        ),
    ],
)
def test_selects_configured_target(config, expected_type) -> None:
    assert isinstance(_target_from_config(config), expected_type)


def test_rejects_unknown_connector_type() -> None:
    with pytest.raises(ValueError, match=r"connector.type must be 'rest' or 'parquet'."):
        _connector_from_config({"type": "csv"})


def test_rejects_unknown_target_type() -> None:
    with pytest.raises(ValueError, match=r"target.type must be 'parquet' or 'duckdb'."):
        _target_from_config({"type": "sqlite"})


@pytest.mark.parametrize(
    ("fields", "error_field"),
    [
        ("", "connector.path"),
        ("  path: ''\n", "connector.path"),
        (
            "  path: input.parquet\n  cursor: null\n",
            "connector.cursor",
        ),
        (
            "  path: input.parquet\n  batch_size: 0\n",
            "connector.batch_size",
        ),
        (
            "  path: input.parquet\n  batch_size: '400'\n",
            "connector.batch_size",
        ),
    ],
)
def test_rejects_invalid_parquet_configuration_before_reading(
    tmp_path, monkeypatch: pytest.MonkeyPatch, fields: str, error_field: str
) -> None:
    configuration = tmp_path / "pipeline.yaml"
    configuration.write_text(
        f"connector:\n  type: parquet\n{fields}"
        "target:\n  type: parquet\n  path: output.parquet\n  merge: replace\n",
        encoding="utf-8",
    )

    def unexpected_read(self: ParquetConnector) -> pa.RecordBatchReader:
        pytest.fail("Invalid configuration must fail before reading source data.")

    monkeypatch.setattr(ParquetConnector, "read", unexpected_read)

    with pytest.raises(ConfigurationError) as caught:
        runner.run_pipeline(configuration)

    assert str(configuration) in str(caught.value)
    assert error_field in str(caught.value)
    assert not (tmp_path / "output.parquet").exists()


@pytest.mark.parametrize(
    "strategy",
    [MergeStrategy.APPEND, MergeStrategy.UPSERT, MergeStrategy.SCD2],
)
def test_reads_from_destination_cursor_for_incremental_merges(
    tmp_path,
    monkeypatch: pytest.MonkeyPatch,
    high_watermark_connector: RestConnector,
    strategy: MergeStrategy,
) -> None:
    destination_path = tmp_path / "items.parquet"
    pq.write_table(pa.table({"id": [4]}), destination_path)
    destination = ParquetTarget(
        {"path": str(destination_path), "merge": _merge_configuration(strategy)}
    )
    received_cursors: list[Cursor | None] = []

    def fake_read(cursor: Cursor | None = None) -> pa.RecordBatchReader:
        received_cursors.append(cursor)
        return pa.RecordBatchReader.from_batches(pa.schema([pa.field("id", pa.int64())]), [])

    monkeypatch.setattr(high_watermark_connector, "read_from_cursor", fake_read)

    stream = _read_connector(high_watermark_connector, destination)

    assert received_cursors == [Cursor(field="id", value=4)]
    assert stream.schema == pa.schema([pa.field("id", pa.int64())])


def test_rejects_destination_cursor_without_incremental_merge(
    high_watermark_connector: RestConnector,
) -> None:
    destination = DuckDBTarget({"path": ":memory:", "table": "items", "merge": "replace"})

    with pytest.raises(
        ValueError,
        match="A destination-derived cursor requires merge strategy 'append', 'upsert', or 'scd2'.",
    ):
        _read_connector(high_watermark_connector, destination)


def test_rejects_target_without_cursor_capability(
    high_watermark_connector: RestConnector,
) -> None:
    class TargetWithoutCursor:
        merge = parse_merge_configuration("append")

        def load(self, stream: pa.RecordBatchReader) -> int:
            return 0

    with pytest.raises(
        ValueError,
        match="The configured target does not support destination-derived cursors.",
    ):
        _read_connector(
            high_watermark_connector,
            TargetWithoutCursor(),
        )


def test_runs_pipeline_with_paths_relative_to_configuration(tmp_path) -> None:
    project_directory = tmp_path / "project"
    input_directory = project_directory / "data"
    pipeline_directory = project_directory / "pipelines"
    input_directory.mkdir(parents=True)
    pipeline_directory.mkdir()
    pq.write_table(
        pa.table({"id": [1, 2], "title": ["first", "second"]}),
        input_directory / "products.parquet",
    )
    configuration_path = pipeline_directory / "products.yaml"
    configuration_path.write_text(
        """
connector:
  type: parquet
  path: ../data/products.parquet
  batch_size: 1
target:
  type: parquet
  path: ../output/products.parquet
  merge: replace
""".lstrip(),
        encoding="utf-8",
    )

    from arrow_ingest import run_pipeline

    result = run_pipeline(configuration_path)

    destination = project_directory / "output" / "products.parquet"
    assert result.rows_written == 2
    assert result.column_count == 2
    assert result.destination == str(destination)
    assert pq.read_table(destination).to_pylist() == [
        {"id": 1, "title": "first"},
        {"id": 2, "title": "second"},
    ]


def test_rejects_malformed_yaml_configuration(tmp_path) -> None:
    configuration = tmp_path / "pipeline.yaml"
    configuration.write_text("connector: [", encoding="utf-8")

    from arrow_ingest import run_pipeline

    with pytest.raises(ValueError, match="Pipeline configuration is not valid YAML."):
        run_pipeline(configuration)


def _merge_configuration(strategy: MergeStrategy) -> str | dict[str, object]:
    if strategy is MergeStrategy.REPLACE or strategy is MergeStrategy.APPEND:
        return strategy.value
    if strategy is MergeStrategy.UPSERT:
        return {"strategy": strategy.value, "keys": ["id"]}
    return {
        "strategy": strategy.value,
        "keys": ["id"],
        "tracked_fields": ["title"],
        "effective_at": "version",
        "valid_from": "valid_from",
        "valid_to": "valid_to",
        "is_current": "is_current",
    }


def test_runs_rest_yaml_with_compression_and_response_backoff(
    tmp_path, monkeypatch: pytest.MonkeyPatch
) -> None:
    configuration = tmp_path / "pipeline.yaml"
    configuration.write_text(
        """
connector:
  type: rest
  url: https://example.test/items
  records_path: items
  schema:
    id: int64
  headers:
    Accept-Encoding: gzip
  request:
    timeout_seconds: 1
    response_backoff_field: delay
target:
  type: parquet
  path: output.parquet
  merge: append
""".lstrip(),
        encoding="utf-8",
    )
    delays: list[float] = []

    class Response(BytesIO):
        headers = {"Content-Encoding": "gzip"}

    def fake_urlopen(request, timeout: float) -> Response:
        assert timeout == 1
        assert request.get_header("Accept-encoding") == "gzip"
        return Response(gzip.compress(json.dumps({"items": [{"id": 1}], "delay": 2}).encode()))

    monkeypatch.setattr(rest, "urlopen", fake_urlopen)
    monkeypatch.setattr(rest, "sleep", delays.append)

    from arrow_ingest import run_pipeline

    result = run_pipeline(configuration)

    assert delays == [2]
    assert result.rows_written == 1
    assert pq.read_table(tmp_path / "output.parquet").to_pylist() == [{"id": 1}]


def test_requires_merge_configuration_on_target(tmp_path) -> None:
    configuration = tmp_path / "pipeline.yaml"
    configuration.write_text(
        """
connector:
  type: parquet
  path: input.parquet
merge: replace
target:
  type: parquet
  path: output.parquet
""".lstrip(),
        encoding="utf-8",
    )

    from arrow_ingest import run_pipeline

    with pytest.raises(ValueError, match="target.merge must be defined."):
        run_pipeline(configuration)

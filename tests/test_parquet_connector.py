from __future__ import annotations

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from arrow_ingest import ParquetConnector as PublicParquetConnector
from arrow_ingest.connectors import ParquetConnector
from arrow_ingest.connectors.parquet import ParquetConnector as PackageParquetConnector
from arrow_ingest.connectors.parquet.config import ParquetConnectorConfig
from arrow_ingest.connectors.parquet.connector import (
    ParquetConnector as ImplementationParquetConnector,
)


@pytest.mark.parametrize(
    "connector_type",
    [
        PublicParquetConnector,
        ParquetConnector,
        PackageParquetConnector,
        ImplementationParquetConnector,
    ],
)
def test_emits_native_arrow_batches(tmp_path, connector_type: type[ParquetConnector]) -> None:
    schema = pa.schema([pa.field("id", pa.int64()), pa.field("title", pa.string())])
    source = tmp_path / "products.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [{"id": 1, "title": "first"}, {"id": 2, "title": "second"}],
            schema=schema,
        ),
        source,
    )

    configuration = ParquetConnectorConfig(type="parquet", path=str(source))
    reader = connector_type(configuration).read()

    assert reader.schema == schema
    assert reader.read_all().to_pylist() == [
        {"id": 1, "title": "first"},
        {"id": 2, "title": "second"},
    ]


def test_missing_file_is_checked_when_reading(tmp_path) -> None:
    connector = ParquetConnector(
        ParquetConnectorConfig(type="parquet", path=str(tmp_path / "missing.parquet"))
    )

    with pytest.raises(FileNotFoundError):
        connector.read()


@pytest.mark.parametrize(
    ("overrides", "expected_sizes"),
    [
        ({}, [1_000, 1]),
        ({"batch_size": 400}, [400, 400, 201]),
    ],
)
def test_batch_size_controls_emitted_batches(
    tmp_path, overrides: dict[str, int], expected_sizes: list[int]
) -> None:
    source = tmp_path / "input.parquet"
    table = pa.table({"id": range(1_001)})
    pq.write_table(table, source)
    configuration = ParquetConnectorConfig.model_validate(
        {"type": "parquet", "path": str(source), **overrides}
    )

    batches = list(ParquetConnector(configuration).read())

    assert [batch.num_rows for batch in batches] == expected_sizes
    assert pa.Table.from_batches(batches).equals(table)

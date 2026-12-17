from __future__ import annotations

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from arrow_ingest.cursor import Cursor
from arrow_ingest.targets import ParquetTarget
from arrow_ingest.targets.shared.merge.config import (
    MergeConfiguration,
    MergeStrategy,
    parse_merge_configuration,
)


@pytest.mark.parametrize("config", [{}, {"path": None}, {"path": ""}])
def test_rejects_missing_or_empty_configured_path(config: dict[str, object]) -> None:
    with pytest.raises(ValueError, match="target.path must be a non-empty string."):
        ParquetTarget(config)


def test_persists_multiple_arrow_batches(tmp_path) -> None:
    schema = pa.schema([pa.field("id", pa.int64())])
    reader = pa.RecordBatchReader.from_batches(
        schema,
        [
            pa.RecordBatch.from_pydict({"id": [1, 2]}, schema=schema),
            pa.RecordBatch.from_pydict({"id": [3]}, schema=schema),
        ],
    )
    destination = tmp_path / "nested" / "rows.parquet"

    row_count = _target(destination).load(reader)

    assert row_count == 3
    assert pq.read_table(destination).column("id").to_pylist() == [1, 2, 3]


def test_appends_arrow_batches_to_existing_output(tmp_path) -> None:
    schema = pa.schema([pa.field("id", pa.int64())])
    destination = tmp_path / "rows.parquet"
    pq.write_table(pa.table({"id": [1]}, schema=schema), destination)
    reader = pa.RecordBatchReader.from_batches(
        schema,
        [pa.RecordBatch.from_pydict({"id": [2, 3]}, schema=schema)],
    )

    row_count = _target(destination, _merge(MergeStrategy.APPEND)).load(reader)

    assert row_count == 2
    assert pq.read_table(destination).column("id").to_pylist() == [1, 2, 3]


def test_rejects_append_with_a_different_schema(tmp_path) -> None:
    destination = tmp_path / "rows.parquet"
    pq.write_table(pa.table({"id": [1]}), destination)
    reader = pa.RecordBatchReader.from_batches(
        pa.schema([pa.field("title", pa.string())]),
        [pa.RecordBatch.from_pydict({"title": ["new"]})],
    )

    with pytest.raises(
        ValueError,
        match="Cannot append an Arrow stream with a different schema to Parquet output.",
    ):
        _target(destination, _merge(MergeStrategy.APPEND)).load(reader)


def test_reads_high_watermark_cursor_from_existing_output(tmp_path) -> None:
    destination = tmp_path / "rows.parquet"
    pq.write_table(pa.table({"id": [2, 4, 3]}), destination)

    cursor = _target(destination).read_cursor("id")

    assert cursor == Cursor(field="id", value=4)


def test_upserts_arrow_batches_by_key(tmp_path) -> None:
    schema = pa.schema([pa.field("id", pa.int64()), pa.field("title", pa.string())])
    destination = tmp_path / "rows.parquet"
    pq.write_table(
        pa.table({"id": [1, 2], "title": ["one", "two"]}, schema=schema),
        destination,
    )
    reader = pa.RecordBatchReader.from_batches(
        schema,
        [pa.RecordBatch.from_pydict({"id": [2, 3], "title": ["updated", "three"]})],
    )

    row_count = _target(destination, _merge(MergeStrategy.UPSERT, ("id",))).load(reader)

    assert row_count == 2
    assert pq.read_table(destination).to_pylist() == [
        {"id": 1, "title": "one"},
        {"id": 2, "title": "updated"},
        {"id": 3, "title": "three"},
    ]


def test_rejects_upsert_with_duplicate_keys(tmp_path) -> None:
    schema = pa.schema([pa.field("id", pa.int64())])
    destination = tmp_path / "rows.parquet"
    pq.write_table(pa.table({"id": [2]}), destination)
    reader = pa.RecordBatchReader.from_batches(
        schema,
        [pa.RecordBatch.from_pydict({"id": [1, 1]}, schema=schema)],
    )

    with pytest.raises(ValueError, match="Incoming upsert keys must be unique within a load."):
        _target(destination, _merge(MergeStrategy.UPSERT, ("id",))).load(reader)

    assert pq.read_table(destination).column("id").to_pylist() == [2]


def test_rejects_upsert_with_a_different_schema(tmp_path) -> None:
    destination = tmp_path / "rows.parquet"
    pq.write_table(pa.table({"id": [1]}), destination)
    schema = pa.schema([pa.field("id", pa.int64()), pa.field("title", pa.string())])
    reader = pa.RecordBatchReader.from_batches(
        schema,
        [pa.RecordBatch.from_pydict({"id": [1], "title": ["updated"]}, schema=schema)],
    )

    with pytest.raises(
        ValueError,
        match="Cannot upsert an Arrow stream with a different schema to Parquet output.",
    ):
        _target(destination, _merge(MergeStrategy.UPSERT, ("id",))).load(reader)


def test_tracks_scd2_history(tmp_path) -> None:
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("title", pa.string()),
            pa.field("version", pa.int64()),
        ]
    )
    destination = tmp_path / "rows.parquet"
    target = _target(destination, _scd2_merge())

    target.load(
        pa.RecordBatchReader.from_batches(
            schema,
            [
                pa.RecordBatch.from_pydict(
                    {"id": [1, 2], "title": ["one", "two"], "version": [10, 10]},
                    schema=schema,
                )
            ],
        )
    )
    target.load(
        pa.RecordBatchReader.from_batches(
            schema,
            [
                pa.RecordBatch.from_pydict(
                    {"id": [1, 2], "title": ["updated", "two"], "version": [20, 20]},
                    schema=schema,
                )
            ],
        )
    )

    assert pq.read_table(destination).to_pylist() == [
        {
            "id": 1,
            "title": "one",
            "version": 10,
            "valid_from": 10,
            "valid_to": 20,
            "is_current": False,
        },
        {
            "id": 2,
            "title": "two",
            "version": 10,
            "valid_from": 10,
            "valid_to": None,
            "is_current": True,
        },
        {
            "id": 1,
            "title": "updated",
            "version": 20,
            "valid_from": 20,
            "valid_to": None,
            "is_current": True,
        },
    ]


def _scd2_merge() -> MergeConfiguration:
    return parse_merge_configuration(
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


def _target(
    destination: str | Path,
    merge: MergeConfiguration | None = None,
) -> ParquetTarget:
    if merge is None:
        merge = _merge(MergeStrategy.REPLACE)
    merge_configuration: dict[str, object] = {
        "strategy": merge.strategy.value,
        "keys": list(merge.keys),
    }
    if merge.scd2 is not None:
        merge_configuration.update(
            {
                "tracked_fields": list(merge.scd2.tracked_fields),
                "effective_at": merge.scd2.effective_at,
                "valid_from": merge.scd2.valid_from,
                "valid_to": merge.scd2.valid_to,
                "is_current": merge.scd2.is_current,
            }
        )
    elif merge.strategy in (MergeStrategy.REPLACE, MergeStrategy.APPEND):
        merge_configuration = {"strategy": merge.strategy.value}
    return ParquetTarget({"path": str(destination), "merge": merge_configuration})


def _merge(strategy: MergeStrategy, keys: tuple[str, ...] = ()) -> MergeConfiguration:
    if keys:
        return parse_merge_configuration({"strategy": strategy.value, "keys": list(keys)})
    return parse_merge_configuration(strategy.value)

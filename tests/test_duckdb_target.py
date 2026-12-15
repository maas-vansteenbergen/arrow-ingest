from __future__ import annotations

from pathlib import Path
from unittest.mock import create_autospec

import duckdb
import pyarrow as pa
import pytest

from arrow_ingest.cursor import Cursor
from arrow_ingest.targets import DuckDBTarget
from arrow_ingest.targets import duckdb as duckdb_target
from arrow_ingest.targets._duckdb_relations import row_count, table_exists
from arrow_ingest.targets.shared.merge.config import (
    MergeConfiguration,
    MergeStrategy,
    parse_merge_configuration,
)


@pytest.mark.parametrize(
    ("config", "error"),
    [
        (
            {"path": "", "table": "products"},
            "target.path must be a non-empty string.",
        ),
        (
            {"path": ":memory:", "table": ""},
            "target.table must be a non-empty string.",
        ),
        (
            {"path": ":memory:", "table": "catalog.products"},
            "target.table must be an unqualified SQL identifier.",
        ),
    ],
)
def test_rejects_invalid_target_configuration(
    config: dict[str, object],
    error: str,
) -> None:
    with pytest.raises(ValueError, match=error):
        DuckDBTarget(config)


def test_persists_multiple_arrow_batches(tmp_path) -> None:
    schema = pa.schema([pa.field("id", pa.int64())])
    reader = pa.RecordBatchReader.from_batches(
        schema,
        [
            pa.RecordBatch.from_pydict({"id": [1, 2]}, schema=schema),
            pa.RecordBatch.from_pydict({"id": [3]}, schema=schema),
        ],
    )
    database = tmp_path / "warehouse.duckdb"

    row_count = _target(database).load(reader)

    with duckdb.connect(str(database)) as connection:
        rows = connection.execute("SELECT id FROM products ORDER BY id").fetchall()

    assert row_count == 3
    assert rows == [(1,), (2,), (3,)]


def test_creates_missing_database_parent_directory(tmp_path) -> None:
    schema = pa.schema([pa.field("id", pa.int64())])
    reader = pa.RecordBatchReader.from_batches(
        schema,
        [pa.RecordBatch.from_pydict({"id": [1]}, schema=schema)],
    )
    database = tmp_path / "output" / "warehouse.duckdb"

    _target(database).load(reader)

    assert database.is_file()


def test_appends_arrow_batches_to_existing_table(tmp_path) -> None:
    schema = pa.schema([pa.field("id", pa.int64())])
    database = tmp_path / "warehouse.duckdb"
    with duckdb.connect(str(database)) as connection:
        connection.execute("CREATE TABLE products (id BIGINT)")
        connection.execute("INSERT INTO products VALUES (1)")
    reader = pa.RecordBatchReader.from_batches(
        schema,
        [pa.RecordBatch.from_pydict({"id": [2, 3]}, schema=schema)],
    )

    row_count = _target(database, _merge(MergeStrategy.APPEND)).load(reader)

    with duckdb.connect(str(database)) as connection:
        rows = connection.execute("SELECT id FROM products ORDER BY id").fetchall()

    assert row_count == 2
    assert rows == [(1,), (2,), (3,)]


def test_reads_high_watermark_cursor_from_existing_table(tmp_path) -> None:
    database = tmp_path / "warehouse.duckdb"
    with duckdb.connect(str(database)) as connection:
        connection.execute("CREATE TABLE products (id BIGINT)")
        connection.execute("INSERT INTO products VALUES (2), (4), (3)")

    cursor = _target(database).read_cursor("id")

    assert cursor == Cursor(field="id", value=4)


@pytest.mark.parametrize(
    ("query", "message"),
    [
        (table_exists, "DuckDB table existence query returned no row."),
        (row_count, "DuckDB row count query returned no row."),
    ],
)
def test_rejects_missing_duckdb_query_row(query, message: str) -> None:
    connection = create_autospec(duckdb.DuckDBPyConnection, instance=True)
    connection.execute.return_value.fetchone.return_value = None

    with pytest.raises(RuntimeError, match=message):
        query(connection, "products")


def test_rejects_missing_duckdb_cursor_query_row(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    connection = create_autospec(duckdb.DuckDBPyConnection, instance=True)
    connection.execute.return_value.fetchone.return_value = None
    monkeypatch.setattr(duckdb_target, "_connect", lambda _: connection)
    monkeypatch.setattr(duckdb_target, "table_exists", lambda *_: True)

    with pytest.raises(RuntimeError, match="DuckDB cursor query returned no row."):
        _target(tmp_path / "warehouse.duckdb").read_cursor("id")

    connection.close.assert_called_once()


def test_upserts_arrow_batches_by_key(tmp_path) -> None:
    schema = pa.schema([pa.field("id", pa.int64()), pa.field("title", pa.string())])
    database = tmp_path / "warehouse.duckdb"
    with duckdb.connect(str(database)) as connection:
        connection.execute("CREATE TABLE products (id BIGINT, title VARCHAR)")
        connection.execute("INSERT INTO products VALUES (1, 'one'), (2, 'two')")
    reader = pa.RecordBatchReader.from_batches(
        schema,
        [pa.RecordBatch.from_pydict({"id": [2, 3], "title": ["updated", "three"]})],
    )

    row_count = _target(database, _merge(MergeStrategy.UPSERT, ("id",))).load(reader)

    with duckdb.connect(str(database)) as connection:
        rows = connection.execute("SELECT id, title FROM products ORDER BY id").fetchall()

    assert row_count == 2
    assert rows == [(1, "one"), (2, "updated"), (3, "three")]


def test_rejects_upsert_with_null_keys(tmp_path) -> None:
    schema = pa.schema([pa.field("id", pa.int64())])
    reader = pa.RecordBatchReader.from_batches(
        schema,
        [pa.RecordBatch.from_pydict({"id": [None]}, schema=schema)],
    )

    with pytest.raises(ValueError, match="Incoming upsert keys must not be null."):
        _target(
            tmp_path / "warehouse.duckdb",
            _merge(MergeStrategy.UPSERT, ("id",)),
        ).load(reader)


def test_upserts_by_composite_key(tmp_path) -> None:
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("version", pa.int64()),
            pa.field("title", pa.string()),
        ]
    )
    database = tmp_path / "warehouse.duckdb"
    with duckdb.connect(str(database)) as connection:
        connection.execute("CREATE TABLE products (id BIGINT, version BIGINT, title VARCHAR)")
        connection.execute("INSERT INTO products VALUES (1, 1, 'old'), (1, 2, 'current')")
    reader = pa.RecordBatchReader.from_batches(
        schema,
        [
            pa.RecordBatch.from_pydict(
                {"id": [1, 2], "version": [2, 1], "title": ["updated", "new"]},
                schema=schema,
            )
        ],
    )

    _target(database, _merge(MergeStrategy.UPSERT, ("id", "version"))).load(reader)

    with duckdb.connect(str(database)) as connection:
        rows = connection.execute(
            "SELECT id, version, title FROM products ORDER BY id, version"
        ).fetchall()

    assert rows == [(1, 1, "old"), (1, 2, "updated"), (2, 1, "new")]


def test_rejects_upsert_with_a_different_schema(tmp_path) -> None:
    database = tmp_path / "warehouse.duckdb"
    with duckdb.connect(str(database)) as connection:
        connection.execute("CREATE TABLE products (id BIGINT)")
        connection.execute("INSERT INTO products VALUES (1)")
    schema = pa.schema([pa.field("id", pa.int64()), pa.field("title", pa.string())])
    reader = pa.RecordBatchReader.from_batches(
        schema,
        [pa.RecordBatch.from_pydict({"id": [1], "title": ["updated"]}, schema=schema)],
    )

    with pytest.raises(
        ValueError,
        match="Cannot upsert an Arrow stream with a different schema to DuckDB output.",
    ):
        _target(database, _merge(MergeStrategy.UPSERT, ("id",))).load(reader)


def test_rolls_back_failed_upsert(tmp_path) -> None:
    database = tmp_path / "warehouse.duckdb"
    with duckdb.connect(str(database)) as connection:
        connection.execute("CREATE TABLE products (id BIGINT, title VARCHAR NOT NULL)")
        connection.execute("INSERT INTO products VALUES (1, 'old')")
    schema = pa.schema([pa.field("id", pa.int64()), pa.field("title", pa.string())])
    reader = pa.RecordBatchReader.from_batches(
        schema,
        [pa.RecordBatch.from_pydict({"id": [1], "title": [None]}, schema=schema)],
    )

    with pytest.raises(duckdb.ConstraintException):
        _target(database, _merge(MergeStrategy.UPSERT, ("id",))).load(reader)

    with duckdb.connect(str(database)) as connection:
        rows = connection.execute("SELECT id, title FROM products").fetchall()

    assert rows == [(1, "old")]


def test_tracks_scd2_history(tmp_path) -> None:
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("title", pa.string()),
            pa.field("version", pa.int64()),
        ]
    )
    database = tmp_path / "warehouse.duckdb"
    target = _target(database, _scd2_merge())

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
    row_count = target.load(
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

    with duckdb.connect(str(database)) as connection:
        rows = connection.execute(
            "SELECT id, title, version, valid_from, valid_to, is_current "
            "FROM products ORDER BY id, valid_from"
        ).fetchall()

    assert row_count == 2
    assert rows == [
        (1, "one", 10, 10, 20, False),
        (1, "updated", 20, 20, None, True),
        (2, "two", 10, 10, None, True),
    ]


def test_rejects_out_of_order_scd2_versions(tmp_path) -> None:
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("title", pa.string()),
            pa.field("version", pa.int64()),
        ]
    )
    database = tmp_path / "warehouse.duckdb"
    target = _target(database, _scd2_merge())
    target.load(
        pa.RecordBatchReader.from_batches(
            schema,
            [
                pa.RecordBatch.from_pydict(
                    {"id": [1], "title": ["one"], "version": [10]},
                    schema=schema,
                )
            ],
        )
    )

    with pytest.raises(
        ValueError,
        match="Incoming SCD2 effective_at values must be greater than current versions.",
    ):
        target.load(
            pa.RecordBatchReader.from_batches(
                schema,
                [
                    pa.RecordBatch.from_pydict(
                        {"id": [1], "title": ["updated"], "version": [10]},
                        schema=schema,
                    )
                ],
            )
        )

    with duckdb.connect(str(database)) as connection:
        rows = connection.execute("SELECT id, title, version FROM products").fetchall()

    assert rows == [(1, "one", 10)]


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
    database: str | Path,
    merge: MergeConfiguration | None = None,
) -> DuckDBTarget:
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
    return DuckDBTarget(
        {
            "path": str(database),
            "table": "products",
            "merge": merge_configuration,
        }
    )


def _merge(strategy: MergeStrategy, keys: tuple[str, ...] = ()) -> MergeConfiguration:
    if keys:
        return parse_merge_configuration({"strategy": strategy.value, "keys": list(keys)})
    return parse_merge_configuration(strategy.value)

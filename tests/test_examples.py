from __future__ import annotations

import gzip
import json
import shutil
from collections.abc import Callable
from io import BytesIO
from pathlib import Path
from urllib.parse import parse_qs, urlsplit
from urllib.request import Request

import duckdb
import pyarrow.parquet as pq
import pytest

from arrow_ingest import run_pipeline
from arrow_ingest.connectors.rest import connector as rest

EXAMPLES_DIRECTORY = Path(__file__).parents[1] / "examples"


def check_rest_to_parquet_example(
    pipelines: tuple[Path, ...],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    (pipeline,) = pipelines
    project_directory = pipeline.parent
    requests: list[dict[str, list[str]]] = []

    def fake_urlopen(request: Request, timeout: float) -> BytesIO:
        assert timeout == 30
        parameters = parse_qs(urlsplit(request.full_url).query)
        requests.append(parameters)
        offset = int(parameters["skip"][0])
        records = [
            {
                "id": identifier,
                "title": f"Product {identifier}",
                "price": float(identifier),
                "category": "examples",
                "stock": identifier,
            }
            for identifier in range(offset + 1, min(offset + 10, 11) + 1)
        ]
        return BytesIO(json.dumps({"products": records, "total": 11}).encode())

    monkeypatch.setattr(rest, "urlopen", fake_urlopen)

    result = run_pipeline(pipeline)

    products = pq.read_table(project_directory / "output" / "products.parquet")

    assert result.rows_written == 11
    assert requests == [
        {"skip": ["0"], "limit": ["10"]},
        {"skip": ["10"], "limit": ["10"]},
    ]
    assert products.column("id").to_pylist() == list(range(1, 12))


def check_rest_example(
    pipelines: tuple[Path, ...],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    (pipeline,) = pipelines
    monkeypatch.setattr(
        rest,
        "urlopen",
        lambda request: BytesIO(
            json.dumps(
                {
                    "products": [
                        {
                            "id": 1,
                            "title": "Widget",
                            "price": 10.0,
                            "category": "tools",
                            "stock": 5,
                        }
                    ]
                }
            ).encode()
        ),
    )

    result = run_pipeline(pipeline)

    with duckdb.connect(result.destination) as connection:
        rows = connection.execute(
            "SELECT id, title, price, category, stock FROM products"
        ).fetchall()

    assert result.rows_written == 1
    assert rows == [(1, "Widget", 10.0, "tools", 5)]


def check_append_example(
    pipelines: tuple[Path, ...],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    (pipeline,) = pipelines
    project_directory = pipeline.parent.parent

    first_result = run_pipeline(pipeline)
    second_result = run_pipeline(pipeline)

    products = pq.read_table(project_directory / "output" / "products-append.parquet")

    assert first_result.rows_written == 2
    assert second_result.rows_written == 2
    assert products.column("id").to_pylist() == [1, 2, 1, 2]


def check_stackoverflow_example(
    pipelines: tuple[Path, ...],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    (pipeline,) = pipelines
    requests: list[dict[str, list[str]]] = []
    delays: list[float] = []
    records = [
        {"question_id": 1, "creation_date": 100, "link": "https://stackoverflow.com/questions/1"},
        {"question_id": 2, "creation_date": 200, "link": "https://stackoverflow.com/questions/2"},
    ]

    class Response(BytesIO):
        headers = {"Content-Encoding": "gzip"}

    def fake_urlopen(request: Request, timeout: float) -> Response:
        assert timeout == 30
        assert request.get_header("Accept-encoding") == "gzip"
        parameters = parse_qs(urlsplit(request.full_url).query)
        requests.append(parameters)
        items = records[:1] if len(requests) == 1 else records
        return Response(gzip.compress(json.dumps({"items": items, "backoff": 2}).encode()))

    monkeypatch.setattr(rest, "urlopen", fake_urlopen)
    monkeypatch.setattr(rest, "sleep", delays.append)
    first = run_pipeline(pipeline)
    second = run_pipeline(pipeline)

    assert first.rows_written == 1
    assert second.rows_written == 2
    assert requests == [
        {"site": ["stackoverflow"], "sort": ["creation"], "order": ["asc"], "pagesize": ["30"]},
        {
            "site": ["stackoverflow"],
            "sort": ["creation"],
            "order": ["asc"],
            "pagesize": ["30"],
            "min": ["100"],
        },
    ]
    assert delays == [2, 2]
    with duckdb.connect(second.destination) as connection:
        rows = connection.execute(
            "SELECT question_id, creation_date, link FROM questions ORDER BY question_id"
        ).fetchall()
    assert rows == [(row["question_id"], row["creation_date"], row["link"]) for row in records]


def check_scd2_example(
    pipelines: tuple[Path, ...],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    initial_pipeline, update_pipeline = pipelines
    project_directory = initial_pipeline.parent.parent

    first_result = run_pipeline(initial_pipeline)
    second_result = run_pipeline(update_pipeline)

    history = pq.read_table(project_directory / "output" / "products-history.parquet")

    assert first_result.rows_written == 2
    assert second_result.rows_written == 2
    assert history.to_pylist() == [
        {
            "id": 1,
            "title": "Widget",
            "price": 10.0,
            "effective_at": 1,
            "valid_from": 1,
            "valid_to": 2,
            "is_current": False,
        },
        {
            "id": 2,
            "title": "Gadget",
            "price": 20.0,
            "effective_at": 1,
            "valid_from": 1,
            "valid_to": None,
            "is_current": True,
        },
        {
            "id": 1,
            "title": "Widget Plus",
            "price": 12.0,
            "effective_at": 2,
            "valid_from": 2,
            "valid_to": None,
            "is_current": True,
        },
    ]


EXAMPLE_CASES: list[
    tuple[tuple[str, ...], Callable[[tuple[Path, ...], pytest.MonkeyPatch], None]]
] = [
    (("rest-to-parquet/pipeline.yaml",), check_rest_to_parquet_example),
    (("product-ingestion/pipelines/products.yaml",), check_rest_example),
    (("product-ingestion/pipelines/products-append.yaml",), check_append_example),
    (("stackoverflow/pipelines/questions.yaml",), check_stackoverflow_example),
    (
        (
            "product-ingestion/pipelines/products-scd2-initial.yaml",
            "product-ingestion/pipelines/products-scd2-update.yaml",
        ),
        check_scd2_example,
    ),
]


def test_all_published_pipelines_have_example_cases() -> None:
    discovered = {
        path.relative_to(EXAMPLES_DIRECTORY).as_posix()
        for path in EXAMPLES_DIRECTORY.rglob("*")
        if path.is_file() and path.suffix in {".yaml", ".yml"}
    }
    covered = {path for paths, _ in EXAMPLE_CASES for path in paths}
    assert discovered == covered


@pytest.mark.parametrize(
    ("paths", "check_example"),
    EXAMPLE_CASES,
    ids=[check.__name__ for _, check in EXAMPLE_CASES],
)
def test_published_pipeline_example(
    paths: tuple[str, ...],
    check_example: Callable[[tuple[Path, ...], pytest.MonkeyPatch], None],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    examples_copy = tmp_path / "examples"
    shutil.copytree(EXAMPLES_DIRECTORY, examples_copy, ignore=shutil.ignore_patterns("output"))
    check_example(tuple(examples_copy / path for path in paths), monkeypatch)

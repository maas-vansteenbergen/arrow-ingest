# arrow-ingest

[![CI](https://github.com/maas-vansteenbergen/arrow-ingest/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/maas-vansteenbergen/arrow-ingest/actions/workflows/ci.yml)

`arrow-ingest` is a small declarative ingestion library for moving data between systems.

Pipelines define what to load and where to write it. Connectors produce Apache Arrow
streams, targets consume them, and merge strategies control how data is applied.

It currently supports:

- REST JSON APIs and local Parquet files as sources.
- Local Parquet files and DuckDB tables as targets.
- Replace, append, upsert, and SCD2 merge strategies.

## Why this exists

Ingesting data from a source to a destination is often a much smaller
problem than the tooling around it.

Many ingestion frameworks introduce their own runtime, state management,
metadata storage, scheduling, or internal data model. These abstractions can be
useful, but they also add complexity to simple ingestion workloads.

`arrow-ingest` takes a different approach. Connectors produce
`pyarrow.RecordBatchReader` streams, merge strategies define how data is
applied, and targets consume the stream.

Arrow provides a common streaming interface between connectors and targets, allowing data to be processed in batches rather than always loading the entire dataset into memory. Some connectors and merge strategies still buffer or stage data.

## Architecture

```mermaid
flowchart LR
    Connector["Connector<br/>Reads from an external system"]
    Stream["Arrow stream"]
    Target["Target<br/>Writes to a destination using a merge strategy"]

    Connector --> Stream
    Stream --> Target
```

## Install

Install Python 3.12 or later, then synchronize the development dependencies:

```console
uv sync --dev
```

## Run a sample pipeline

Run the REST-to-Parquet example:

```console
cd examples/rest-to-parquet
uv run arrow-ingest run pipeline.yaml
```

The [REST-to-Parquet pipeline](./examples/rest-to-parquet/pipeline.yaml)
reads a paginated product API and writes `output/products.parquet`. It requires
an internet connection. If the configuration fails, see
[Resolve configuration errors](./docs/configuration-reference.md#resolve-configuration-errors).

After your first load, [create your own project](./docs/project-structure.md)
and use the [configuration reference](./docs/configuration-reference.md) to
choose its source and configure its target behavior.

## Configure a pipeline

Each pipeline file has a source connector and a target. The target's `merge`
setting controls how it incorporates incoming records:

```yaml
connector:
  type: rest
  url: https://api.example.com/products
  records_path: products
  schema:
    id: int64
    title: string
target:
  type: parquet
  path: ./output/products.parquet
  merge: replace
```

For a complete runnable REST-to-Parquet example, see
[the REST-to-Parquet pipeline](./examples/rest-to-parquet/pipeline.yaml).

Use the REST connector for JSON APIs and the Parquet connector for local
Parquet files. Use the Parquet target for one output file or the DuckDB target
for one table.

Parquet connector settings are validated before source or target construction.
Missing, invalid, and unknown settings produce errors with YAML field paths.
Set `connector.batch_size` to tune Parquet read batches; it defaults to 1,000 rows.

Choose a merge strategy that matches the load:

- Use `replace` for a first or full refresh.
- Use `append` to retain existing rows.
- Use `upsert` to replace rows with matching keys.
- Use `scd2` to retain a history of changes.

You can add bearer authentication, offset pagination, request retries, and a
destination-derived high-watermark cursor to a REST connector. See the
[YAML configuration reference](./docs/configuration-reference.md) for all
supported fields, defaults, validation rules, and complete examples.

Run a YAML configuration from Python when you integrate it into an
orchestration task:

```python
from arrow_ingest import run_pipeline

result = run_pipeline("pipelines/products.yaml")
print(result.rows_written)
```

For paths, results, and errors, see
[Run a configuration from Python](./docs/run-from-python.md).

## Organize a project

Keep pipeline YAML files, local input data, and generated output in separate
directories. See [Organize an ingestion project](./docs/project-structure.md)
for the recommended layout and
[product ingestion example](./examples/product-ingestion/) for a small
starting point.

The same [product ingestion example](./examples/product-ingestion/) also
includes static Parquet snapshots and SCD2 history loading. For a cursor
example, see [Stack Overflow ingestion](./examples/stackoverflow/).

## Project status

The project is in the `0.x` alpha series. Its Python APIs and declarative YAML
configuration are experimental and may change. The supported Python API
surface has not yet been fully defined; an exported symbol alone doesn't
establish a separate stability guarantee.

Within a stable `0.MINOR` release line, patch releases preserve documented
behavior, including documented YAML and Python behavior, except when a security
fix requires a change. A new `0.MINOR.0` release may introduce incompatible
changes.

Before upgrading, review [CHANGELOG.md](./CHANGELOG.md) for release notes,
breaking changes, migration guidance, and known limitations. Update affected
YAML configurations or Python integrations as needed and rerun their tests.
See [RELEASING.md](./RELEASING.md#version-policy) for the version policy and
[ROADMAP.md](./ROADMAP.md) for planned work and open decisions.

## Contributing

Read [CONTRIBUTING.md](./CONTRIBUTING.md) for the development workflow,
required checks, design guidelines, documentation standards, and release
process. Supported YAML behavior must be established by
[configuration-behavior tests](./CONTRIBUTING.md#yaml-configuration-changes)
before user-facing documentation is updated.

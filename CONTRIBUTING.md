# Contributing to arrow-ingest

Thank you for contributing to `arrow-ingest`.

## Getting started

This project requires Python 3.12 or later and uses
[uv](https://docs.astral.sh/uv/) for dependency management.

```console
uv sync --dev
```

Run the sample ingestion pipeline with:

```console
cd examples/rest-to-parquet
uv run arrow-ingest run pipeline.yaml
```

## Development workflow

1. Create a focused branch from `main`.
2. Keep changes small and include tests for changed behavior.
3. Install [just](https://just.systems/) and run the required checks before
   opening a pull request:

   ```console
   just check
   ```

4. Describe the behavior change, tests run, and any documentation updates in
   the pull request.

Run `just coverage` to generate branch coverage reports. Run
`just release-check` to run the required checks and build the source
distribution and wheel. Read [RELEASING.md](./RELEASING.md) for the release
process.

### YAML configuration changes

Follow the [YAML configuration design specification](./docs/yaml-spec.md)
when changing configuration validation or user-facing error messages.

Before updating user-facing documentation for supported YAML behavior, add or
update configuration-behavior tests that establish the contract. Cover affected
fields, defaults, accepted values, and validation as applicable. Once the tests
establish the behavior, update the configuration reference and any other
affected user-facing documentation.

### Add tests for published pipeline examples

Every YAML pipeline file in `examples/` must have a corresponding test case
to prevent examples from drifting out of sync with the supported configuration
contract. When you add a pipeline:

1. Write a check function in `tests/test_examples.py` that runs the pipeline
   with appropriate fixtures or mocked responses.
2. Register the function in the `EXAMPLE_CASES` list with the pipeline's
   relative path.

The test `test_all_published_pipelines_have_example_cases` enforces that every
published example is registered. If you add a pipeline file without a test, CI
fails.

## Design guidelines

Follow the architectural principles and boundaries in the
[design plan](./DESIGN_PLAN.md).

Update the README when changing supported configuration, public APIs, or merge
behavior.

## Documentation style

Use the [Microsoft Writing Style Guide](https://learn.microsoft.com/style-guide/welcome/)
as the default when you write or update documentation. Adapt it when the
project's audience, Markdown format, or established repository conventions
provide a clearer approach.

- Use sentence-style headings, active voice, and direct language.
- Write task-oriented guidance that tells readers what to do and why.
- Keep the README concise; put detailed field-by-field behavior in focused
  reference pages.
- Keep examples complete, accurate, and aligned with tested behavior.

## Security

Do not disclose suspected vulnerabilities in a public issue. Contact the
repository owner privately through GitHub with reproduction steps, affected
versions, and potential impact.

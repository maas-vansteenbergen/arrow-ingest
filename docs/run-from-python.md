# Run a configuration from Python

Use `run_pipeline` to run a YAML configuration from Python, such as in an
orchestration task. For the project layout used in this example, see
[Organize an ingestion project](./project-structure.md).

```python
from arrow_ingest import run_pipeline

result = run_pipeline("pipelines/products.yaml")
print(result.rows_written)
```

Pass the YAML file's path as a string or `pathlib.Path`. A relative configuration
path is resolved from the current working directory. Local source and target
paths in the YAML are resolved relative to the YAML file.

On success, the function returns a `LoadResult` with `rows_written`,
`column_count`, and `destination`. The row count represents incoming rows
processed; for SCD2, it includes unchanged rows that don't create a new
version. The column count is for the incoming schema, and the destination is
the resolved target path (or `:memory:` for an in-memory DuckDB target).

Failures propagate as exceptions rather than returning a result. For example,
invalid configuration can raise `ValueError`, and file access can raise
`OSError`. Source and target operations can raise other exceptions; handle them
in the calling application or orchestration system.

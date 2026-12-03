from __future__ import annotations

import pytest

from arrow_ingest import LoadResult, cli


def test_runs_configured_pipeline_and_reports_result(
    monkeypatch,
    capsys,
) -> None:
    monkeypatch.setattr(
        cli,
        "run_pipeline",
        lambda config_path: LoadResult(
            rows_written=2,
            column_count=3,
            destination=f"resolved/{config_path}",
        ),
    )

    cli.main(["run", "pipelines/products.yaml"])

    assert capsys.readouterr().out == (
        "Wrote 2 rows with 3 columns to resolved/pipelines/products.yaml\n"
    )


def test_reports_parquet_configuration_errors_without_exposing_values(tmp_path, capsys) -> None:
    configuration = tmp_path / "pipeline.yaml"
    configuration.write_text(
        """
connector:
  type: parquet
  path:
    token: do-not-disclose
  access_token: do-not-disclose
target:
  type: parquet
  path: output.parquet
  merge: replace
""".lstrip(),
        encoding="utf-8",
    )

    with pytest.raises(SystemExit) as caught:
        cli.main(["run", str(configuration)])

    assert caught.value.code == 2
    output = capsys.readouterr()
    assert output.out == ""
    assert str(configuration) in output.err
    assert "connector.path: Enter a string." in output.err
    assert "connector.access_token: Remove this unknown setting." in output.err
    assert "do-not-disclose" not in output.err
    assert "ValidationError" not in output.err
    assert "Traceback" not in output.err
    assert not (tmp_path / "output.parquet").exists()

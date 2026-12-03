"""Parquet connector configuration."""

from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field


class ParquetConnectorConfig(BaseModel):
    """Require an explicit Parquet type and a non-empty local file path."""

    model_config = ConfigDict(
        extra="forbid",
        strict=True,
        frozen=True,
        hide_input_in_errors=True,
    )

    type: Literal["parquet"]
    path: Annotated[str, Field(min_length=1)]
    batch_size: Annotated[
        int, Field(gt=0, description="Maximum number of rows per emitted Arrow record batch.")
    ] = 1_000

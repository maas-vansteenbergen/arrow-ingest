from __future__ import annotations

from typing import get_type_hints

import pyarrow as pa

from arrow_ingest.core import Transformer


def test_transformer_preserves_arrow_stream_boundary() -> None:
    hints = get_type_hints(Transformer.transform)

    assert hints["stream"] is pa.RecordBatchReader
    assert hints["return"] is pa.RecordBatchReader

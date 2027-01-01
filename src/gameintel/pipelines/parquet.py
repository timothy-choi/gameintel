from __future__ import annotations

from pathlib import Path

import polars as pl

from gameintel.pipelines.acquire_errors import AcquisitionError


def inspect_parquet(path: Path) -> int:
    try:
        frame = pl.read_parquet(path)
    except Exception as exc:
        raise AcquisitionError(f"unreadable parquet file: {path}") from exc
    return frame.height

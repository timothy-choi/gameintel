from __future__ import annotations

from pathlib import Path

import polars as pl

from gameintel.pipelines.acquire_errors import AcquisitionError


def inspect_parquet(path: Path) -> int:
    try:
        row_count = pl.scan_parquet(path).select(pl.len()).collect().item()
    except Exception as exc:
        raise AcquisitionError(f"unreadable parquet file: {path}") from exc
    if not isinstance(row_count, int):
        raise AcquisitionError(f"unreadable parquet file: {path}")
    return row_count

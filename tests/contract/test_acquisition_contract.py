from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

import httpx
import polars as pl

from gameintel.domain import SourceManifest
from gameintel.pipelines import acquire_nflverse_pbp

RECEIVED = datetime(2026, 12, 31, tzinfo=UTC)


def test_published_manifest_validates_against_source_manifest(
    tmp_path: Path,
) -> None:
    source = tmp_path / "source.parquet"
    pl.DataFrame({"game_id": ["SYN1"], "play_id": [1]}).write_parquet(source)
    payload = source.read_bytes()

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=payload, request=request)

    result = acquire_nflverse_pbp(
        season=2024,
        data_dir=tmp_path / "data",
        client=httpx.Client(transport=httpx.MockTransport(handler)),
        retrieved_at_utc=RECEIVED,
        sleeper=lambda _: None,
    )
    current = json.loads(
        (tmp_path / "data" / "manifests" / "nflverse_pbp_2024.json").read_text()
    )
    manifest = SourceManifest.model_validate(current)
    snapshot_manifest = (
        tmp_path / "data" / "manifests" / f"nflverse_pbp_2024_{manifest.sha256}.json"
    )
    published = Path(manifest.local_path)
    assert snapshot_manifest.is_file()
    assert published.is_file()
    assert published.read_bytes() == payload
    assert manifest.sha256 == result.manifest.sha256
    assert manifest.byte_size == published.stat().st_size
    assert manifest.row_count == 1
    assert manifest.license == "CC BY 4.0"
    assert "nflverse" in manifest.attribution

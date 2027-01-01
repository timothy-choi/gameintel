from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

import polars as pl

from gameintel.domain import CanonicalEvent, QuarantineRecord, SourceManifest
from gameintel.pipelines import (
    ingest_nfl_snapshot,
    load_current_nfl_snapshot,
    register_local_pbp,
    register_local_schedules,
)

RECEIVED = datetime(2026, 12, 31, tzinfo=UTC)


def _rows() -> list[dict[str, object]]:
    return [
        {
            "game_id": "SYN_2024_01_AWY_HME",
            "play_id": "1",
            "home_team": "HME",
            "away_team": "AWY",
            "qtr": "1",
            "time": None,
            "play_type": "kickoff",
            "posteam": "AWY",
            "defteam": "HME",
            "down": None,
            "ydstogo": "0",
            "yardline_100": "65",
            "yards_gained": "0",
            "desc": "kickoff",
            "order_sequence": "1",
            "play_deleted": "0",
            "total_home_score": "0",
            "total_away_score": "0",
        },
        {
            "game_id": "SYN_2024_01_AWY_HME",
            "play_id": "250",
            "home_team": "HME",
            "away_team": "AWY",
            "qtr": "4",
            "time": "00:00",
            "play_type": None,
            "posteam": None,
            "defteam": None,
            "down": None,
            "ydstogo": "0",
            "yardline_100": None,
            "yards_gained": None,
            "desc": "END GAME",
            "order_sequence": "10",
            "play_deleted": "0",
            "total_home_score": "7",
            "total_away_score": "3",
        },
    ]


def test_published_snapshot_round_trips_canonical_models(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    pbp_source = tmp_path / "pbp.parquet"
    schedules_source = tmp_path / "schedules.parquet"
    pl.DataFrame(_rows()).write_parquet(pbp_source)
    pl.DataFrame(
        [
            {
                "game_id": "SYN_2024_01_AWY_HME",
                "home_score": 7,
                "away_score": 3,
                "status": "final",
                "season": 2024,
            }
        ]
    ).write_parquet(schedules_source)
    pbp = register_local_pbp(
        pbp_source, season=2024, data_dir=data_dir, retrieved_at_utc=RECEIVED
    )
    expected = register_local_schedules(
        schedules_source, data_dir=data_dir, retrieved_at_utc=RECEIVED
    )
    result = ingest_nfl_snapshot(
        pbp_manifest=pbp.manifest,
        expected_manifest=expected.manifest,
        data_dir=data_dir,
        season=2024,
        ingestion_run_id="run-contract",
        received_at_utc=RECEIVED,
    )
    published = load_current_nfl_snapshot(data_dir=data_dir, season=2024)
    current = json.loads(
        (data_dir / "curated" / "nfl" / "season=2024" / "CURRENT.json").read_text()
    )
    manifest = json.loads(
        (published.snapshot_path / "output_manifest.json").read_text()
    )

    SourceManifest.model_validate(pbp.manifest.model_dump())
    assert current["ingestion_id"] == result.ingestion_id
    assert manifest["pbp_sha256"] == pbp.manifest.sha256
    assert manifest["expected_sha256"] == expected.manifest.sha256
    assert manifest["schema_version"] == "canonical.v0"
    assert manifest["transform_version"] == "gi001.v0"
    assert published.accepted_events[0].clock is None
    assert published.accepted_events[0].received_at_utc.tzinfo is not None
    for event in published.accepted_events:
        CanonicalEvent.model_validate(event.model_dump())
    for record in published.quarantine_records:
        QuarantineRecord.model_validate(record.model_dump())
    frame = pl.read_parquet(published.snapshot_path / "events.parquet")
    assert frame.height == len(published.accepted_events)
    assert "extension" in frame.columns

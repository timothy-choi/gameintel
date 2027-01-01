from __future__ import annotations

import csv
import json
from datetime import UTC, datetime
from pathlib import Path

from gameintel.adapters.nfl import MappingError, map_play_row
from gameintel.domain import CanonicalEvent

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"
RECEIVED = datetime(2026, 12, 31, tzinfo=UTC)


def _play_rows() -> list[dict[str, str]]:
    with (FIXTURES / "nfl" / "sample_plays.csv").open(newline="") as handle:
        return list(csv.DictReader(handle))


def test_play_fixture_includes_realistic_score_columns() -> None:
    rows = _play_rows()
    required = {
        "total_home_score",
        "total_away_score",
        "home_score",
        "away_score",
    }
    assert required.issubset(rows[0])
    timeout = next(row for row in rows if row["play_id"] == "210")
    assert timeout["posteam"] == ""
    assert timeout["total_home_score"] == "7"
    assert timeout["total_away_score"] == "3"
    first = next(
        row
        for row in rows
        if row["game_id"] == "SYN_2024_01_AWY_HME" and row["play_id"] == "1"
    )
    assert first["home_score"] == "7"
    assert first["total_home_score"] == "0"


def test_adapter_maps_synthetic_fixture_without_using_expected_results() -> None:
    expected_results = json.loads(
        (FIXTURES / "nfl" / "expected_results.json").read_text()
    )
    mapped_events: list[CanonicalEvent] = []
    errors: list[MappingError] = []
    for row in _play_rows():
        result = map_play_row(row, source="synthetic_nfl", received_at_utc=RECEIVED)
        if isinstance(result, MappingError):
            errors.append(result)
        else:
            mapped_events.append(result)
            CanonicalEvent.model_validate(result.model_dump())

    assert any(error.reason_code == "missing_identity" for error in errors)
    timeout = next(event for event in mapped_events if event.external_event_id == "210")
    scoring = next(event for event in mapped_events if event.external_event_id == "81")
    marker = next(event for event in mapped_events if event.external_event_id == "250")
    deleted = next(event for event in mapped_events if event.external_event_id == "270")
    kickoff = next(
        event
        for event in mapped_events
        if event.external_game_id == "SYN_2024_01_AWY_HME"
        and event.external_event_id == "1"
    )

    assert timeout.score_home_after == 7
    assert timeout.score_away_after == 3
    assert timeout.team_id is None
    assert scoring.score_home_after == 6
    assert scoring.score_away_after == 0
    assert marker.event_type == "period_marker"
    assert marker.score_home_after == 7
    assert deleted.extension is not None
    assert deleted.extension["play_deleted"] is True
    assert kickoff.score_home_after == 0
    assert kickoff.extension is not None
    assert kickoff.extension["yards_gained"] == 0
    labeled = {item["external_game_id"]: item for item in expected_results["games"]}
    assert labeled["SYN_2024_01_AWY_HME"]["home_score"] == 7
    assert kickoff.score_home_after != labeled["SYN_2024_01_AWY_HME"]["home_score"]


def test_identical_duplicate_fixture_rows_hash_equally() -> None:
    rows = [
        row
        for row in _play_rows()
        if row["game_id"] == "SYN_2024_01_AWY_HME" and row["play_id"] == "36"
    ]
    first = map_play_row(rows[0], source="synthetic_nfl", received_at_utc=RECEIVED)
    duplicate = map_play_row(rows[1], source="synthetic_nfl", received_at_utc=RECEIVED)
    conflict = map_play_row(rows[2], source="synthetic_nfl", received_at_utc=RECEIVED)
    assert not isinstance(first, MappingError)
    assert not isinstance(duplicate, MappingError)
    assert not isinstance(conflict, MappingError)
    assert first.raw_record_hash == duplicate.raw_record_hash
    assert first.raw_record_hash != conflict.raw_record_hash

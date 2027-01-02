from __future__ import annotations

import csv
import json
from datetime import UTC, datetime
from pathlib import Path

from gameintel.adapters.mlb import MappingError, map_play_row
from gameintel.domain import BaseballEventExtension, CanonicalEvent

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"
RECEIVED = datetime(2026, 12, 31, tzinfo=UTC)


def _play_rows() -> list[dict[str, str]]:
    with (FIXTURES / "mlb" / "sample_plays.csv").open(newline="") as handle:
        return list(csv.DictReader(handle))


def test_play_fixture_covers_required_gi002a_cases() -> None:
    rows = _play_rows()
    game_ids = {row["gid"] for row in rows if row["gid"]}
    assert game_ids == {
        "SYN20240401A0",
        "SYN20240402B0",
        "SYN20240403C0",
        "SYN20240404D0",
        "SYN20240704E1",
        "SYN20240704E2",
        "SYN20240405F0",
    }
    assert any(row["top_bot"] == "0" for row in rows)
    assert any(row["top_bot"] == "1" for row in rows)
    assert any(row["runs"] not in {"", "0"} for row in rows)
    assert any(row["runs"] == "0" for row in rows)
    assert any(row["count"] == "??" for row in rows)
    assert any(row["count"] == "00" for row in rows)
    assert any(row["count"] == "12" for row in rows)
    assert not any(row["count"] in {"0-0", "1-2"} for row in rows)
    assert any(row["pa"] == "0" for row in rows)
    stolen_base_row = next(
        row for row in rows if row["gid"] == "SYN20240401A0" and row["pn"] == "2"
    )
    assert stolen_base_row["batter"] != stolen_base_row["br1_pre"]
    walk_off = next(
        row for row in rows if row["gid"] == "SYN20240402B0" and row["pn"] == "2"
    )
    assert walk_off["top_bot"] == "1"
    assert walk_off["hr"] == "1"
    extras = next(row for row in rows if row["gid"] == "SYN20240403C0")
    assert extras["inning"] == "10"
    no_bottom = [row for row in rows if row["gid"] == "SYN20240404D0"]
    assert no_bottom
    assert all(row["top_bot"] == "0" for row in no_bottom)
    htbf = next(
        row for row in rows if row["gid"] == "SYN20240405F0" and row["pn"] == "1"
    )
    assert htbf["top_bot"] == "0"
    assert htbf["vis_home"] == "1"
    duplicates = [
        row for row in rows if row["gid"] == "SYN20240401A0" and row["pn"] == "3"
    ]
    assert len(duplicates) == 3
    assert duplicates[0] == duplicates[1]
    assert duplicates[0] != duplicates[2]
    assert any(row["gid"] == "" for row in rows)
    assert any(row["pn"] == "1.5" for row in rows)
    assert any(row["balls"] == "abc" for row in rows)


def test_expected_results_are_stored_separately_from_plays() -> None:
    expected = json.loads((FIXTURES / "mlb" / "expected_results.json").read_text())
    assert expected["source"] == "synthetic_retrosheet_gamelogs"
    labeled = {item["external_game_id"]: item for item in expected["games"]}
    assert labeled["SYN20240401A0"]["away_score"] == 2
    first_play = next(
        row
        for row in _play_rows()
        if row["gid"] == "SYN20240401A0" and row["pn"] == "1"
    )
    assert first_play["score_v"] != str(labeled["SYN20240401A0"]["away_score"])


def test_adapter_maps_synthetic_fixture_without_using_expected_results() -> None:
    expected_results = json.loads(
        (FIXTURES / "mlb" / "expected_results.json").read_text()
    )
    mapped_events: list[CanonicalEvent] = []
    errors: list[MappingError] = []
    for row in _play_rows():
        result = map_play_row(row, source="retrosheet", received_at_utc=RECEIVED)
        if isinstance(result, MappingError):
            errors.append(result)
        else:
            mapped_events.append(result)
            CanonicalEvent.model_validate(result.model_dump())
            assert result.extension is not None
            BaseballEventExtension.model_validate(result.extension)
            assert result.clock is None
            assert result.event_time_utc is None
            assert result.sport_id == "baseball"
            assert result.league_id == "mlb"

    assert any(error.reason_code == "missing_identity" for error in errors)
    assert any(error.reason_code == "invalid_identity" for error in errors)
    assert any(error.reason_code == "invalid_numeric" for error in errors)
    stolen_base = next(
        event
        for event in mapped_events
        if event.external_game_id == "SYN20240401A0" and event.external_event_id == "2"
    )
    scoring = next(
        event
        for event in mapped_events
        if event.external_game_id == "SYN20240401A0" and event.external_event_id == "3"
    )
    unknown = next(
        event
        for event in mapped_events
        if event.external_game_id == "SYN20240401A0" and event.external_event_id == "4"
    )
    walk_off = next(
        event
        for event in mapped_events
        if event.external_game_id == "SYN20240402B0" and event.external_event_id == "2"
    )
    htbf = next(
        event
        for event in mapped_events
        if event.external_game_id == "SYN20240405F0" and event.external_event_id == "2"
    )
    no_bottom = next(
        event for event in mapped_events if event.external_game_id == "SYN20240404D0"
    )
    first = next(
        event
        for event in mapped_events
        if event.external_game_id == "SYN20240401A0" and event.external_event_id == "1"
    )

    assert stolen_base.event_type == "stolen_base_2"
    assert stolen_base.actor_id == "awy099"
    assert stolen_base.actor_id != "awy001"
    assert first.actor_id == "awy001"
    assert scoring.score_away_after == 1
    assert scoring.score_home_after == 0
    assert unknown.extension is not None
    assert unknown.extension["balls"] is None
    assert unknown.extension["count_raw"] == "??"
    assert walk_off.score_home_after == 4
    assert walk_off.score_away_after == 3
    assert htbf.extension is not None
    assert htbf.extension["inning_half"] == "top"
    assert htbf.extension["batting_side"] == "home"
    assert htbf.score_home_after == 2
    assert no_bottom.period == 9
    assert no_bottom.score_home_after == 5
    labeled = {item["external_game_id"]: item for item in expected_results["games"]}
    assert first.score_away_after != labeled["SYN20240401A0"]["away_score"]
    assert first.extension is not None
    assert first.extension["count_raw"] == "00"


def test_identical_duplicate_fixture_rows_hash_equally() -> None:
    rows = [
        row
        for row in _play_rows()
        if row["gid"] == "SYN20240401A0" and row["pn"] == "3"
    ]
    first = map_play_row(rows[0], source="retrosheet", received_at_utc=RECEIVED)
    duplicate = map_play_row(rows[1], source="retrosheet", received_at_utc=RECEIVED)
    conflict = map_play_row(rows[2], source="retrosheet", received_at_utc=RECEIVED)
    assert not isinstance(first, MappingError)
    assert not isinstance(duplicate, MappingError)
    assert not isinstance(conflict, MappingError)
    assert first.raw_record_hash == duplicate.raw_record_hash
    assert first.raw_record_hash != conflict.raw_record_hash


def test_baseball_event_fixture_validates_typed_extension() -> None:
    payload = json.loads((FIXTURES / "mlb" / "sample_event.json").read_text())
    event = CanonicalEvent.model_validate(payload)
    assert event.clock is None
    assert event.extension is not None
    extension = BaseballEventExtension.model_validate(event.extension)
    assert extension.runs_scored == 0
    assert extension.on_1b_pre is False
    assert extension.on_1b_post is True

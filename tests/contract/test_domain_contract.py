from __future__ import annotations

import ast
import csv
import json
from pathlib import Path

from gameintel.domain import CanonicalEvent, Game, NflEventExtension

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"
DOMAIN_DIR = Path(__file__).resolve().parents[2] / "src" / "gameintel" / "domain"


def test_nfl_event_fixture_validates_and_keeps_null_clock() -> None:
    events = json.loads((FIXTURES / "nfl" / "sample_events.json").read_text())
    parsed = [CanonicalEvent.model_validate(item) for item in events]
    timeout = next(item for item in parsed if item.external_event_id == "210")
    scoring = next(item for item in parsed if item.external_event_id == "81")
    assert timeout.clock is None
    assert timeout.extension is not None
    nfl_extension = NflEventExtension.model_validate(timeout.extension)
    assert nfl_extension.down is None
    assert scoring.score_home_after == 6
    assert scoring.sport_id == "american_football"
    assert scoring.league_id == "nfl"


def test_labeled_game_fixtures_match_independent_expected_results() -> None:
    games = [
        Game.model_validate(item)
        for item in json.loads((FIXTURES / "nfl" / "sample_games.json").read_text())
    ]
    expected = json.loads((FIXTURES / "nfl" / "expected_results.json").read_text())
    assert expected["source"] == "synthetic_independent_results"
    by_id = {item["external_game_id"]: item for item in expected["games"]}
    assert len(games) == 2
    for game in games:
        labeled = by_id[game.external_game_id]
        assert game.home_score == labeled["home_score"]
        assert game.away_score == labeled["away_score"]
        assert game.status == "final"


def _play_rows() -> list[dict[str, str]]:
    with (FIXTURES / "nfl" / "sample_plays.csv").open(newline="") as handle:
        return list(csv.DictReader(handle))


def test_play_fixture_covers_two_games_and_edge_rows() -> None:
    rows = _play_rows()
    game_ids = {row["game_id"] for row in rows}
    assert game_ids == {"SYN_2024_01_AWY_HME", "SYN_2024_02_CCC_DDD"}
    assert 15 <= len(rows) <= 25
    assert any(row["play_deleted"] == "1" for row in rows)
    timeout = next(row for row in rows if row["play_id"] == "210")
    assert timeout["time"] == ""
    assert timeout["play_type"] == "no_play"
    period_marker = next(row for row in rows if row["play_id"] == "250")
    assert period_marker["play_type"] == ""
    play_36 = [
        row
        for row in rows
        if row["game_id"] == "SYN_2024_01_AWY_HME" and row["play_id"] == "36"
    ]
    assert len(play_36) == 3
    assert play_36[0] == play_36[1]
    assert play_36[0] != play_36[2]
    assert any(
        row["game_id"] == "SYN_2024_01_AWY_HME" and row["play_id"] == "" for row in rows
    )


def test_non_nfl_event_uses_shared_envelope_without_nfl_fields() -> None:
    payload = json.loads((FIXTURES / "soccer" / "sample_event.json").read_text())
    event = CanonicalEvent.model_validate(payload)
    assert event.sport_id == "association_football"
    assert event.league_id == "synthetic_open"
    assert event.extension is not None
    assert "down" not in event.extension
    assert "posteam" not in event.extension
    assert event.received_at_utc.tzinfo is not None
    assert event.received_at_utc.utcoffset() is not None


def test_domain_modules_do_not_import_adapters_or_pipelines() -> None:
    forbidden = ("gameintel.adapters", "gameintel.pipelines", "httpx", "polars")
    for path in DOMAIN_DIR.glob("*.py"):
        tree = ast.parse(path.read_text())
        imported: set[str] = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imported.update(alias.name for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                imported.add(node.module)
        for name in imported:
            assert not any(
                name == item or name.startswith(f"{item}.") for item in forbidden
            )

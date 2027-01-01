from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import polars as pl
import pytest

from gameintel.adapters.nfl import REQUIRED_COLUMNS
from gameintel.pipelines import (
    ProcessingError,
    load_expected_results,
    process_nfl_plays,
    reconcile_final_scores,
)

RECEIVED = datetime(2026, 12, 31, tzinfo=UTC)
RUN_ID = "run-gi001d-recon"


def _row(**overrides: object) -> dict[str, object]:
    row: dict[str, object] = {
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
        "home_score": "99",
        "away_score": "99",
    }
    row.update(overrides)
    return row


def _process(rows: list[dict[str, object]]):
    return process_nfl_plays(
        rows,
        columns=list(REQUIRED_COLUMNS),
        source="nflverse",
        ingestion_run_id=RUN_ID,
        received_at_utc=RECEIVED,
    )


def _expected(**overrides: object) -> dict[str, object]:
    payload: dict[str, object] = {
        "external_game_id": "SYN_2024_01_AWY_HME",
        "home_score": 7,
        "away_score": 3,
        "status": "final",
        "season": 2024,
    }
    payload.update(overrides)
    return payload


def test_matching_final_scores_pass() -> None:
    processed = _process([_row()])
    result = reconcile_final_scores(
        processed,
        [_expected()],
        coverage="full_season",
        season=2024,
    )
    assert result.status == "passed"
    assert result.matched_game_count == 1
    assert result.games[0].outcome == "matched"


def test_score_mismatch_fails_and_ignores_pbp_final_columns() -> None:
    processed = _process([_row(total_home_score="6", total_away_score="3")])
    result = reconcile_final_scores(
        processed,
        [_expected()],
        coverage="full_season",
        season=2024,
    )
    assert result.status == "failed"
    assert result.games[0].outcome == "score_mismatch"
    assert result.matched_game_count == 0


def test_missing_expected_results_fail() -> None:
    processed = _process([_row()])
    result = reconcile_final_scores(
        processed,
        [],
        coverage="full_season",
        season=2024,
    )
    assert result.status == "failed"
    assert any(game.outcome == "unexpected_processed_game" for game in result.games)


def test_missing_running_scores_fail() -> None:
    processed = _process([_row(total_home_score=None, total_away_score="3")])
    result = reconcile_final_scores(
        processed,
        [_expected()],
        coverage="full_season",
        season=2024,
    )
    assert result.status == "failed"
    assert result.games[0].outcome == "missing_running_scores"


def test_observed_game_with_no_accepted_events_fails() -> None:
    processed = _process([_row(play_deleted="1")])
    result = reconcile_final_scores(
        processed,
        [_expected()],
        coverage="full_season",
        season=2024,
    )
    assert processed.observed_game_ids == ("SYN_2024_01_AWY_HME",)
    assert processed.games_with_accepted_events == ()
    assert result.status == "failed"
    assert result.games[0].outcome == "no_accepted_events"


def test_full_season_missing_completed_expected_game_fails() -> None:
    processed = _process([_row()])
    result = reconcile_final_scores(
        processed,
        [
            _expected(),
            _expected(
                external_game_id="SYN_2024_02_CCC_DDD", home_score=3, away_score=0
            ),
        ],
        coverage="full_season",
        season=2024,
    )
    assert result.status == "failed"
    assert any(game.outcome == "missing_processed_game" for game in result.games)


def test_partial_coverage_reports_out_of_scope_expected_games() -> None:
    processed = _process([_row()])
    result = reconcile_final_scores(
        processed,
        [
            _expected(),
            _expected(
                external_game_id="SYN_2024_02_CCC_DDD", home_score=3, away_score=0
            ),
        ],
        coverage="partial",
        season=2024,
        scoped_game_ids=("SYN_2024_01_AWY_HME",),
    )
    assert result.status == "passed"
    assert result.matched_game_count == 1
    assert any(game.outcome == "out_of_scope" for game in result.games)


def test_partial_coverage_does_not_hide_rejected_observed_games() -> None:
    processed = _process(
        [
            _row(),
            _row(game_id="SYN_2024_02_CCC_DDD", play_id="1", play_deleted="1"),
        ]
    )
    result = reconcile_final_scores(
        processed,
        [
            _expected(),
            _expected(
                external_game_id="SYN_2024_02_CCC_DDD", home_score=3, away_score=0
            ),
        ],
        coverage="partial",
        season=2024,
        scoped_game_ids=("SYN_2024_01_AWY_HME", "SYN_2024_02_CCC_DDD"),
    )
    assert result.status == "failed"
    assert any(game.outcome == "no_accepted_events" for game in result.games)


def test_unfinished_games_are_skipped_and_not_counted_as_matched() -> None:
    processed = _process([_row()])
    result = reconcile_final_scores(
        processed,
        [_expected(home_score=None, away_score=None, status="in_progress")],
        coverage="full_season",
        season=2024,
    )
    assert result.status == "not_verified"
    assert result.matched_game_count == 0
    assert result.skipped_unfinished_count == 1
    assert result.games[0].outcome == "skipped_unfinished"


def test_zero_completed_games_are_not_verified() -> None:
    processed = _process([])
    result = reconcile_final_scores(
        processed,
        [],
        coverage="full_season",
        season=2024,
    )
    assert result.status == "not_verified"
    assert result.matched_game_count == 0


def test_conflicting_expected_results_fail() -> None:
    processed = _process([_row()])
    result = reconcile_final_scores(
        processed,
        [_expected(), _expected(home_score=8, away_score=3)],
        coverage="full_season",
        season=2024,
    )
    assert result.status == "failed"
    assert any(game.outcome == "conflicting_expected_results" for game in result.games)


def test_invalid_expected_scores_fail_before_comparison() -> None:
    processed = _process([_row()])
    result = reconcile_final_scores(
        processed,
        [_expected(home_score=-1)],
        coverage="full_season",
        season=2024,
    )
    assert result.status == "failed"
    assert any(game.outcome == "invalid_expected_result" for game in result.games)


def test_deleted_final_event_uses_last_accepted_scores() -> None:
    processed = _process(
        [
            _row(
                play_id="188",
                order_sequence="8",
                total_home_score="7",
                total_away_score="3",
            ),
            _row(
                play_id="270",
                order_sequence="11",
                play_deleted="1",
                total_home_score="14",
                total_away_score="3",
            ),
        ]
    )
    result = reconcile_final_scores(
        processed,
        [_expected()],
        coverage="full_season",
        season=2024,
    )
    assert processed.deleted_event_count == 1
    assert result.status == "passed"
    assert result.games[0].derived_home_score == 7
    assert result.games[0].derived_away_score == 3


def test_ambiguous_sequence_fails() -> None:
    processed = _process(
        [
            _row(play_id="10", order_sequence="5", total_home_score="7"),
            _row(play_id="11", order_sequence="5", total_home_score="7"),
        ]
    )
    result = reconcile_final_scores(
        processed,
        [_expected()],
        coverage="full_season",
        season=2024,
    )
    assert result.status == "failed"
    assert result.games[0].outcome == "ambiguous_sequence"


def _write_expected(path: Path, rows: list[dict[str, object]]) -> None:
    pl.DataFrame(rows).write_parquet(path)


def test_negative_expected_scores_loaded_from_parquet_fail(
    tmp_path: Path,
) -> None:
    path = tmp_path / "expected.parquet"
    _write_expected(
        path,
        [
            {
                "game_id": "SYN_2024_01_AWY_HME",
                "home_score": -1,
                "away_score": 3,
                "season": 2024,
            }
        ],
    )
    processed = _process([_row()])
    with pytest.raises(ProcessingError, match="score"):
        loaded = load_expected_results(path, season=2024)
        reconcile_final_scores(processed, loaded, coverage="full_season", season=2024)


def test_fractional_expected_scores_loaded_from_parquet_fail(
    tmp_path: Path,
) -> None:
    path = tmp_path / "expected.parquet"
    _write_expected(
        path,
        [
            {
                "game_id": "SYN_2024_01_AWY_HME",
                "home_score": 7.5,
                "away_score": 3.0,
                "season": 2024,
            }
        ],
    )
    with pytest.raises(ProcessingError, match="score"):
        load_expected_results(path, season=2024)


def test_malformed_expected_scores_loaded_from_parquet_fail(
    tmp_path: Path,
) -> None:
    path = tmp_path / "expected.parquet"
    _write_expected(
        path,
        [
            {
                "game_id": "SYN_2024_01_AWY_HME",
                "home_score": "nope",
                "away_score": "3",
                "season": 2024,
            }
        ],
    )
    with pytest.raises(ProcessingError, match="score"):
        load_expected_results(path, season=2024)


def test_mixed_valid_and_invalid_expected_games_cannot_pass(
    tmp_path: Path,
) -> None:
    path = tmp_path / "expected.parquet"
    _write_expected(
        path,
        [
            {
                "game_id": "SYN_2024_01_AWY_HME",
                "home_score": 7,
                "away_score": 3,
                "season": 2024,
            },
            {
                "game_id": "SYN_2024_02_CCC_DDD",
                "home_score": -4,
                "away_score": 0,
                "season": 2024,
            },
        ],
    )
    processed = _process(
        [
            _row(),
            _row(game_id="SYN_2024_02_CCC_DDD", play_id="1"),
        ]
    )
    with pytest.raises(ProcessingError, match="score"):
        loaded = load_expected_results(path, season=2024)
        result = reconcile_final_scores(
            processed, loaded, coverage="full_season", season=2024
        )
        assert result.status != "passed"

    memory = reconcile_final_scores(
        processed,
        [
            _expected(),
            _expected(
                external_game_id="SYN_2024_02_CCC_DDD",
                home_score=-4,
                away_score=0,
            ),
        ],
        coverage="full_season",
        season=2024,
    )
    assert memory.status == "failed"
    assert any(game.outcome == "invalid_expected_result" for game in memory.games)


def test_long_unexpected_game_identities_are_reconciled() -> None:
    game_id = "G" * 200
    processed = _process([_row(game_id=game_id)])
    result = reconcile_final_scores(
        processed,
        [_expected()],
        coverage="full_season",
        season=2024,
    )
    assert game_id in processed.observed_game_ids
    assert result.status == "failed"
    assert any(
        game.external_game_id == game_id and game.outcome == "unexpected_processed_game"
        for game in result.games
    )


def test_unfinished_games_with_non_null_scores_are_not_matched() -> None:
    processed = _process([_row()])
    result = reconcile_final_scores(
        processed,
        [_expected(status="in_progress")],
        coverage="full_season",
        season=2024,
    )
    assert result.status == "not_verified"
    assert result.matched_game_count == 0
    assert result.games[0].outcome == "skipped_unfinished"


def test_loaded_expected_results_preserve_status(tmp_path: Path) -> None:
    path = tmp_path / "expected.parquet"
    _write_expected(
        path,
        [
            {
                "game_id": "SYN_2024_01_AWY_HME",
                "home_score": 7,
                "away_score": 3,
                "status": "in_progress",
                "season": 2024,
            }
        ],
    )
    loaded = load_expected_results(path, season=2024)
    assert loaded[0].status == "in_progress"
    processed = _process([_row()])
    result = reconcile_final_scores(
        processed, loaded, coverage="full_season", season=2024
    )
    assert result.status == "not_verified"
    assert result.matched_game_count == 0
    assert result.games[0].outcome == "skipped_unfinished"


def test_conflicting_completion_statuses_fail() -> None:
    processed = _process([_row()])
    result = reconcile_final_scores(
        processed,
        [
            _expected(status="final"),
            _expected(status="in_progress"),
        ],
        coverage="full_season",
        season=2024,
    )
    assert result.status == "failed"
    assert any(game.outcome == "conflicting_expected_results" for game in result.games)


def test_partial_coverage_requires_explicit_scope() -> None:
    processed = _process([_row()])
    with pytest.raises(ProcessingError, match="scoped_game_ids"):
        reconcile_final_scores(
            processed,
            [_expected()],
            coverage="partial",
            season=2024,
        )


def test_partial_coverage_requires_requested_games_to_be_accounted_for() -> None:
    processed = _process([_row()])
    result = reconcile_final_scores(
        processed,
        [
            _expected(),
            _expected(
                external_game_id="SYN_2024_02_CCC_DDD", home_score=3, away_score=0
            ),
        ],
        coverage="partial",
        season=2024,
        scoped_game_ids=("SYN_2024_01_AWY_HME", "SYN_2024_02_CCC_DDD"),
    )
    assert result.status == "failed"
    assert any(game.outcome == "missing_processed_game" for game in result.games)


def test_invalid_season_column_types_raise_processing_error(
    tmp_path: Path,
) -> None:
    path = tmp_path / "expected.parquet"
    _write_expected(
        path,
        [
            {
                "game_id": "SYN_2024_01_AWY_HME",
                "home_score": 7,
                "away_score": 3,
                "season": "not-a-season",
            }
        ],
    )
    with pytest.raises(ProcessingError, match="season"):
        load_expected_results(path, season=2024)


def test_non_string_expected_game_identities_are_rejected(
    tmp_path: Path,
) -> None:
    path = tmp_path / "expected.parquet"
    _write_expected(
        path,
        [
            {
                "game_id": 202401,
                "home_score": 7,
                "away_score": 3,
                "season": 2024,
            }
        ],
    )
    with pytest.raises(ProcessingError, match="identity"):
        load_expected_results(path, season=2024)

    processed = _process([_row()])
    result = reconcile_final_scores(
        processed,
        [_expected(external_game_id=202401)],
        coverage="full_season",
        season=2024,
    )
    assert result.status == "failed"
    assert any(game.outcome == "invalid_expected_result" for game in result.games)


def test_partial_scope_reports_requested_game_missing_from_events_and_expected() -> (
    None
):
    processed = _process(
        [
            _row(),
            _row(game_id="SYN_2024_02_CCC_DDD", play_id="190", order_sequence="8"),
        ]
    )
    result = reconcile_final_scores(
        processed,
        [
            _expected(),
            _expected(
                external_game_id="SYN_2024_02_CCC_DDD", home_score=7, away_score=3
            ),
        ],
        coverage="partial",
        season=2024,
        scoped_game_ids=(
            "SYN_2024_01_AWY_HME",
            "SYN_2024_02_CCC_DDD",
            "SYN_2024_03_MISSING",
        ),
    )
    assert result.status == "failed"
    assert result.matched_game_count == 2
    assert any(
        game.external_game_id == "SYN_2024_03_MISSING"
        and game.outcome in {"missing_requested_game", "missing_processed_game"}
        for game in result.games
    )


def test_completed_status_with_null_scores_fails_validation() -> None:
    processed = _process([_row()])
    result = reconcile_final_scores(
        processed,
        [_expected(home_score=None, away_score=None, status="final")],
        coverage="full_season",
        season=2024,
    )
    assert result.status == "failed"
    assert result.matched_game_count == 0
    assert any(game.outcome == "invalid_expected_result" for game in result.games)


def test_padded_unfinished_status_is_recognized() -> None:
    processed = _process([_row()])
    result = reconcile_final_scores(
        processed,
        [_expected(status=" in_progress ")],
        coverage="full_season",
        season=2024,
    )
    assert result.status == "not_verified"
    assert result.matched_game_count == 0
    assert result.games[0].outcome == "skipped_unfinished"


def test_unsupported_status_does_not_match() -> None:
    processed = _process([_row()])
    result = reconcile_final_scores(
        processed,
        [_expected(status="unknown")],
        coverage="full_season",
        season=2024,
    )
    assert result.status == "failed"
    assert result.matched_game_count == 0
    assert all(game.outcome != "matched" for game in result.games)
    assert any(game.outcome == "invalid_expected_result" for game in result.games)


def test_loaded_status_validation_matches_in_memory_rules(tmp_path: Path) -> None:
    path = tmp_path / "expected.parquet"
    _write_expected(
        path,
        [
            {
                "game_id": "SYN_2024_01_AWY_HME",
                "home_score": 7,
                "away_score": 3,
                "status": "unknown",
                "season": 2024,
            }
        ],
    )
    with pytest.raises(ProcessingError, match="status"):
        load_expected_results(path, season=2024)

    padded = tmp_path / "padded.parquet"
    _write_expected(
        padded,
        [
            {
                "game_id": "SYN_2024_01_AWY_HME",
                "home_score": 7,
                "away_score": 3,
                "status": " in_progress ",
                "season": 2024,
            }
        ],
    )
    loaded = load_expected_results(padded, season=2024)
    processed = _process([_row()])
    result = reconcile_final_scores(
        processed, loaded, coverage="full_season", season=2024
    )
    assert result.status == "not_verified"
    assert result.games[0].outcome == "skipped_unfinished"


def test_absent_status_keeps_nflverse_completion_rules(tmp_path: Path) -> None:
    path = tmp_path / "expected.parquet"
    _write_expected(
        path,
        [
            {
                "game_id": "SYN_2024_01_AWY_HME",
                "home_score": 7,
                "away_score": 3,
                "season": 2024,
            }
        ],
    )
    loaded = load_expected_results(path, season=2024)
    assert loaded[0].status is None
    processed = _process([_row()])
    result = reconcile_final_scores(
        processed, loaded, coverage="full_season", season=2024
    )
    assert result.status == "passed"
    assert result.matched_game_count == 1

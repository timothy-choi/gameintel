from __future__ import annotations

from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

import polars as pl

from gameintel.domain import CanonicalEvent
from gameintel.domain.keys import normalize_required_identity
from gameintel.pipelines.process import ProcessingResult
from gameintel.pipelines.process_errors import ProcessingError

CoverageMode = Literal["full_season", "partial"]
ReconciliationStatus = Literal["passed", "failed", "not_verified"]
FAILING_OUTCOMES = frozenset(
    {
        "score_mismatch",
        "missing_running_scores",
        "no_accepted_events",
        "missing_processed_game",
        "unexpected_processed_game",
        "conflicting_expected_results",
        "invalid_expected_result",
        "ambiguous_sequence",
        "missing_expected_result",
        "missing_requested_game",
    }
)
COMPLETED_STATUSES = frozenset({"final", "completed", "complete"})
UNFINISHED_STATUSES = frozenset({"in_progress", "scheduled", "unfinished"})


@dataclass(frozen=True)
class ExpectedGameResult:
    external_game_id: str
    home_score: int | None
    away_score: int | None
    status: str | None = None
    season: int | None = None


@dataclass(frozen=True)
class GameReconciliation:
    external_game_id: str
    outcome: str
    derived_home_score: int | None = None
    derived_away_score: int | None = None
    expected_home_score: int | None = None
    expected_away_score: int | None = None


@dataclass(frozen=True)
class ReconciliationResult:
    status: ReconciliationStatus
    matched_game_count: int
    skipped_unfinished_count: int
    games: tuple[GameReconciliation, ...]


def reconcile_final_scores(
    processed: ProcessingResult,
    expected_results: Sequence[ExpectedGameResult | Mapping[str, object]],
    *,
    coverage: CoverageMode = "full_season",
    season: int | None = None,
    scoped_game_ids: Collection[str] | None = None,
) -> ReconciliationResult:
    if coverage == "partial" and scoped_game_ids is None:
        raise ProcessingError("partial coverage requires scoped_game_ids")
    parsed, invalid = _parse_expected_results(expected_results, season=season)
    games: list[GameReconciliation] = list(invalid)
    expected_by_id, conflicts = _index_expected(parsed)
    games.extend(conflicts)

    observed = set(processed.observed_game_ids) | set(
        processed.games_with_accepted_events
    )
    accepted_games = set(processed.games_with_accepted_events)
    scope = (
        {_normalize_scope_id(game_id) for game_id in scoped_game_ids}
        if scoped_game_ids is not None
        else set()
    )
    events_by_game = _events_by_game(processed.accepted_events)

    for game_id in sorted(observed):
        expected = expected_by_id.get(game_id)
        if expected is None:
            games.append(
                GameReconciliation(
                    external_game_id=game_id,
                    outcome="unexpected_processed_game",
                )
            )
            continue
        if _is_unfinished(expected):
            games.append(
                GameReconciliation(
                    external_game_id=game_id,
                    outcome="skipped_unfinished",
                    expected_home_score=expected.home_score,
                    expected_away_score=expected.away_score,
                )
            )
            continue
        if game_id not in accepted_games:
            games.append(
                GameReconciliation(
                    external_game_id=game_id,
                    outcome="no_accepted_events",
                    expected_home_score=expected.home_score,
                    expected_away_score=expected.away_score,
                )
            )
            continue
        games.append(_compare_game(game_id, events_by_game.get(game_id, ()), expected))

    for game_id, expected in sorted(expected_by_id.items()):
        if game_id in observed:
            continue
        if coverage == "partial" and game_id not in scope:
            games.append(
                GameReconciliation(
                    external_game_id=game_id,
                    outcome="out_of_scope",
                    expected_home_score=expected.home_score,
                    expected_away_score=expected.away_score,
                )
            )
            continue
        if _is_unfinished(expected):
            games.append(
                GameReconciliation(
                    external_game_id=game_id,
                    outcome="skipped_unfinished",
                    expected_home_score=expected.home_score,
                    expected_away_score=expected.away_score,
                )
            )
            continue
        games.append(
            GameReconciliation(
                external_game_id=game_id,
                outcome="missing_processed_game",
                expected_home_score=expected.home_score,
                expected_away_score=expected.away_score,
            )
        )

    if coverage == "partial":
        reported = {game.external_game_id for game in games}
        for game_id in sorted(scope):
            if game_id not in reported:
                games.append(
                    GameReconciliation(
                        external_game_id=game_id,
                        outcome="missing_requested_game",
                    )
                )

    matched = sum(1 for game in games if game.outcome == "matched")
    skipped = sum(1 for game in games if game.outcome == "skipped_unfinished")
    if any(game.outcome in FAILING_OUTCOMES for game in games):
        status: ReconciliationStatus = "failed"
    elif matched == 0:
        status = "not_verified"
    else:
        status = "passed"
    return ReconciliationResult(
        status=status,
        matched_game_count=matched,
        skipped_unfinished_count=skipped,
        games=tuple(games),
    )


def load_expected_results(
    path: Path, *, season: int | None = None
) -> tuple[ExpectedGameResult, ...]:
    source = Path(path)
    try:
        frame = pl.read_parquet(source)
    except Exception as exc:
        raise ProcessingError(f"unreadable expected-results dataset: {source}") from exc
    if season is not None:
        if "season" not in frame.columns:
            raise ProcessingError("expected-results dataset is missing season")
        try:
            frame = frame.filter(pl.col("season") == season)
        except Exception as exc:
            raise ProcessingError("expected-results season filter failed") from exc
    required = {"game_id", "home_score", "away_score"}
    missing = required.difference(frame.columns)
    if missing:
        raise ProcessingError(
            "expected-results dataset is missing columns: " + ", ".join(sorted(missing))
        )
    results: list[ExpectedGameResult] = []
    for row in frame.to_dicts():
        try:
            results.append(_expected_from_mapping(row))
        except (TypeError, ValueError) as exc:
            raise ProcessingError(str(exc)) from exc
    return tuple(results)


def _parse_expected_results(
    expected_results: Sequence[ExpectedGameResult | Mapping[str, object]],
    *,
    season: int | None,
) -> tuple[list[ExpectedGameResult], list[GameReconciliation]]:
    parsed: list[ExpectedGameResult] = []
    invalid: list[GameReconciliation] = []
    for item in expected_results:
        try:
            expected = (
                _expected_from_result(item)
                if isinstance(item, ExpectedGameResult)
                else _expected_from_mapping(item)
            )
        except (TypeError, ValueError):
            game_id = "invalid"
            if isinstance(item, Mapping):
                game_id = str(
                    item.get("external_game_id") or item.get("game_id") or "invalid"
                )
            invalid.append(
                GameReconciliation(
                    external_game_id=game_id,
                    outcome="invalid_expected_result",
                )
            )
            continue
        if (
            season is not None
            and expected.season is not None
            and expected.season != season
        ):
            continue
        parsed.append(expected)
    return parsed, invalid


def _expected_from_result(item: ExpectedGameResult) -> ExpectedGameResult:
    return _expected_from_mapping(
        {
            "external_game_id": item.external_game_id,
            "home_score": item.home_score,
            "away_score": item.away_score,
            "status": item.status,
            "season": item.season,
        }
    )


def _expected_from_mapping(item: Mapping[str, object]) -> ExpectedGameResult:
    raw_id = item.get("external_game_id", item.get("game_id"))
    if not isinstance(raw_id, str):
        raise ValueError("expected result identity must be a string")
    try:
        game_id = normalize_required_identity(raw_id)
    except ValueError as exc:
        raise ValueError("expected result identity is required") from exc
    home = _validated_score(item.get("home_score"))
    away = _validated_score(item.get("away_score"))
    if (home is None) != (away is None):
        raise ValueError("expected scores must be a complete pair")
    status = _normalize_status(item.get("status"), home=home, away=away)
    season = item.get("season")
    return ExpectedGameResult(
        external_game_id=game_id,
        home_score=home,
        away_score=away,
        status=status,
        season=_optional_season(season),
    )


def _index_expected(
    expected_results: Sequence[ExpectedGameResult],
) -> tuple[dict[str, ExpectedGameResult], list[GameReconciliation]]:
    indexed: dict[str, ExpectedGameResult] = {}
    conflicts: list[GameReconciliation] = []
    conflicted: set[str] = set()
    for expected in expected_results:
        current = indexed.get(expected.external_game_id)
        if current is None:
            indexed[expected.external_game_id] = expected
            continue
        if (
            current.home_score != expected.home_score
            or current.away_score != expected.away_score
            or _is_unfinished(current) != _is_unfinished(expected)
        ):
            conflicted.add(expected.external_game_id)
    for game_id in sorted(conflicted):
        indexed.pop(game_id, None)
        conflicts.append(
            GameReconciliation(
                external_game_id=game_id,
                outcome="conflicting_expected_results",
            )
        )
    return indexed, conflicts


def _compare_game(
    game_id: str,
    events: Sequence[CanonicalEvent],
    expected: ExpectedGameResult,
) -> GameReconciliation:
    sequences = [event.sequence for event in events]
    if len(sequences) != len(set(sequences)):
        return GameReconciliation(
            external_game_id=game_id,
            outcome="ambiguous_sequence",
            expected_home_score=expected.home_score,
            expected_away_score=expected.away_score,
        )
    ordered = sorted(
        events, key=lambda event: (event.sequence, event.external_event_id)
    )
    last = ordered[-1]
    if last.score_home_after is None or last.score_away_after is None:
        return GameReconciliation(
            external_game_id=game_id,
            outcome="missing_running_scores",
            derived_home_score=last.score_home_after,
            derived_away_score=last.score_away_after,
            expected_home_score=expected.home_score,
            expected_away_score=expected.away_score,
        )
    matched = (
        last.score_home_after == expected.home_score
        and last.score_away_after == expected.away_score
    )
    return GameReconciliation(
        external_game_id=game_id,
        outcome="matched" if matched else "score_mismatch",
        derived_home_score=last.score_home_after,
        derived_away_score=last.score_away_after,
        expected_home_score=expected.home_score,
        expected_away_score=expected.away_score,
    )


def _events_by_game(
    events: Sequence[CanonicalEvent],
) -> dict[str, tuple[CanonicalEvent, ...]]:
    grouped: dict[str, list[CanonicalEvent]] = {}
    for event in events:
        grouped.setdefault(event.external_game_id, []).append(event)
    return {game_id: tuple(items) for game_id, items in grouped.items()}


def _is_unfinished(expected: ExpectedGameResult) -> bool:
    if expected.status is not None:
        return expected.status in UNFINISHED_STATUSES
    return expected.home_score is None and expected.away_score is None


def _normalize_status(
    value: object, *, home: int | None, away: int | None
) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError("expected result status must be a string")
    status = value.strip().casefold()
    if not status:
        raise ValueError("expected result status must be a supported value")
    if status in UNFINISHED_STATUSES:
        return status
    if status in COMPLETED_STATUSES:
        if home is None or away is None:
            raise ValueError("completed status requires a complete score pair")
        return status
    raise ValueError("expected result status must be a supported value")


def _validated_score(value: object) -> int | None:
    if value is None or value == "":
        return None
    if isinstance(value, bool):
        raise ValueError("expected score must be a nonnegative integer")
    if isinstance(value, int):
        score = value
    elif isinstance(value, float):
        if not value.is_integer():
            raise ValueError("expected score must be a nonnegative integer")
        score = int(value)
    elif isinstance(value, str) and value.strip().isdigit():
        score = int(value.strip())
    else:
        raise ValueError("expected score must be a nonnegative integer")
    if score < 0:
        raise ValueError("expected score must be a nonnegative integer")
    return score


def _optional_season(value: object) -> int | None:
    if value is None or value == "":
        return None
    if isinstance(value, bool):
        raise ValueError("season must be an integer")
    if isinstance(value, int):
        return value
    if isinstance(value, float) and value.is_integer():
        return int(value)
    if isinstance(value, str) and value.strip().isdigit():
        return int(value.strip())
    raise ValueError("season must be an integer")


def _normalize_scope_id(game_id: object) -> str:
    if not isinstance(game_id, str):
        raise ProcessingError("scoped_game_ids must contain string identities")
    try:
        return normalize_required_identity(game_id)
    except ValueError as exc:
        raise ProcessingError("scoped_game_ids must contain string identities") from exc

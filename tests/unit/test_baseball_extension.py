from __future__ import annotations

from datetime import UTC, datetime

import pytest
from pydantic import ValidationError

from gameintel.domain import (
    MLB_TRANSFORM_VERSION,
    TRANSFORM_VERSION,
    BaseballEventExtension,
    CanonicalEvent,
)

RECEIVED = datetime(2026, 12, 31, tzinfo=UTC)
VALID_HASH = "a" * 64


def _event_payload(**overrides: object) -> dict[str, object]:
    payload: dict[str, object] = {
        "event_id": "evt_mlb_syn_001",
        "source": "retrosheet",
        "external_game_id": "SYN20240401A0",
        "external_event_id": "1",
        "revision": 1,
        "sport_id": "baseball",
        "league_id": "mlb",
        "sequence": 1,
        "period": 1,
        "clock": None,
        "event_time_utc": None,
        "event_type": "single",
        "actor_id": "awy001",
        "team_id": "AWY",
        "score_home_after": 0,
        "score_away_after": 0,
        "received_at_utc": RECEIVED,
        "raw_record_hash": VALID_HASH,
        "extension": None,
    }
    payload.update(overrides)
    return payload


def test_mlb_transform_version_is_distinct_from_nfl() -> None:
    assert TRANSFORM_VERSION == "gi001.v0"
    assert MLB_TRANSFORM_VERSION == "gi002.v0"


def test_baseball_extension_keeps_null_and_zero_distinct() -> None:
    unknown = BaseballEventExtension(balls=None, strikes=None, runs_scored=None)
    zero = BaseballEventExtension(balls=0, strikes=0, runs_scored=0, outs_pre=0)
    assert unknown.balls is None
    assert unknown.runs_scored is None
    assert zero.balls == 0
    assert zero.runs_scored == 0
    assert zero.outs_pre == 0


def test_baseball_extension_rejects_invalid_counts_and_halves() -> None:
    with pytest.raises(ValidationError):
        BaseballEventExtension.model_validate({"balls": 4})
    with pytest.raises(ValidationError):
        BaseballEventExtension.model_validate({"strikes": 3})
    with pytest.raises(ValidationError):
        BaseballEventExtension.model_validate({"outs_pre": 3})
    with pytest.raises(ValidationError):
        BaseballEventExtension.model_validate({"inning_half": "middle"})
    with pytest.raises(ValidationError):
        BaseballEventExtension.model_validate({"batting_side": "visitor"})


def test_baseball_extension_rejects_integer_coercion() -> None:
    with pytest.raises(ValidationError):
        BaseballEventExtension.model_validate({"balls": "1"})
    with pytest.raises(ValidationError):
        BaseballEventExtension.model_validate({"pa": 1})


def test_generic_baseball_extension_remains_valid_on_canonical_event() -> None:
    event = CanonicalEvent.model_validate(
        _event_payload(
            league_id="synthetic_open",
            extension={
                "inning_half": "top",
                "balls": 1,
                "strikes": 2,
                "desc": "Called strike three",
            },
        )
    )
    assert event.extension is not None
    assert event.extension["desc"] == "Called strike three"
    assert event.clock is None


def test_typed_baseball_extension_can_be_stored_on_canonical_event() -> None:
    extension = BaseballEventExtension(
        inning_half="top",
        batting_side="visiting",
        outs_pre=0,
        outs_post=0,
        balls=0,
        strikes=0,
        runs_scored=0,
        on_1b_pre=False,
        pa=True,
        event_raw="S7",
    )
    event = CanonicalEvent.model_validate(
        _event_payload(extension=extension.model_dump())
    )
    assert event.extension is not None
    parsed = BaseballEventExtension.model_validate(event.extension)
    assert parsed.runs_scored == 0
    assert parsed.on_1b_pre is False


def test_baseball_event_still_rejects_american_football_keys() -> None:
    with pytest.raises(ValidationError):
        CanonicalEvent.model_validate(
            _event_payload(extension={"down": 1, "ydstogo": 10})
        )

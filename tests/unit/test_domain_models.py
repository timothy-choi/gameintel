from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone

import pytest
from pydantic import ValidationError

from gameintel.domain import (
    CanonicalEvent,
    Game,
    NflEventExtension,
    QuarantineRecord,
    SourceManifest,
    canonical_event_key,
    stable_id,
)

RECEIVED = datetime(2026, 12, 31, tzinfo=UTC)
PACIFIC = timezone(timedelta(hours=-8))
VALID_HASH = "a" * 64


def _event_payload(**overrides: object) -> dict[str, object]:
    payload: dict[str, object] = {
        "event_id": "evt_syn_001_36",
        "source": "synthetic_nfl",
        "external_game_id": "SYN_2024_01_AWY_HME",
        "external_event_id": "36",
        "revision": 1,
        "sport_id": "american_football",
        "league_id": "nfl",
        "sequence": 2,
        "period": 1,
        "clock": "14:52",
        "event_time_utc": None,
        "event_type": "run",
        "actor_id": None,
        "team_id": "HME",
        "score_home_after": 0,
        "score_away_after": 0,
        "received_at_utc": RECEIVED,
        "raw_record_hash": VALID_HASH,
        "extension": None,
    }
    payload.update(overrides)
    return payload


def test_canonical_event_key_includes_revision() -> None:
    assert canonical_event_key("synthetic_nfl", "SYN_2024_01_AWY_HME", "36", 1) == (
        "synthetic_nfl",
        "SYN_2024_01_AWY_HME",
        "36",
        1,
    )


def test_sport_and_league_are_distinct_fields() -> None:
    event = CanonicalEvent.model_validate(_event_payload())
    assert event.sport_id == "american_football"
    assert event.league_id == "nfl"
    assert event.sport_id != event.league_id


def test_missing_optional_values_stay_null() -> None:
    event = CanonicalEvent.model_validate(
        _event_payload(clock=None, period=None, score_home_after=None)
    )
    extension = NflEventExtension(down=None, ydstogo=None, yards_gained=0)
    assert event.clock is None
    assert event.period is None
    assert event.score_home_after is None
    assert extension.down is None
    assert extension.ydstogo is None
    assert extension.yards_gained == 0


def test_required_identity_fields_reject_blank_values() -> None:
    with pytest.raises(ValidationError):
        CanonicalEvent.model_validate(_event_payload(external_event_id=""))
    with pytest.raises(ValidationError):
        CanonicalEvent.model_validate(_event_payload(source=" "))


def test_revision_must_be_positive() -> None:
    with pytest.raises(ValidationError):
        CanonicalEvent.model_validate(_event_payload(revision=0))


def test_game_keeps_unplayed_scores_null() -> None:
    game = Game(
        game_id="game_syn_003",
        source="synthetic_nfl",
        external_game_id="SYN_2024_03_EEE_FFF",
        sport_id="american_football",
        league_id="nfl",
        season_id="2024",
        home_team_source_id="FFF",
        away_team_source_id="EEE",
        scheduled_start_utc=None,
        status=None,
        home_score=None,
        away_score=None,
        source_version="fixture.v0",
    )
    assert game.home_score is None
    assert game.away_score is None


def test_source_manifest_requires_provenance_fields() -> None:
    manifest = SourceManifest(
        source="synthetic_nfl",
        dataset="sample_plays",
        season=2024,
        source_url="tests/fixtures/nfl/sample_plays.csv",
        retrieved_at_utc=RECEIVED,
        sha256="a" * 64,
        byte_size=128,
        row_count=22,
        license="synthetic",
        attribution="Synthetic GameIntel fixture",
        schema_version="canonical.v0",
        local_path="tests/fixtures/nfl/sample_plays.csv",
    )
    assert manifest.sha256 == "a" * 64
    with pytest.raises(ValidationError):
        SourceManifest.model_validate({**manifest.model_dump(), "sha256": "short"})


def test_quarantine_record_requires_reason_code() -> None:
    record = QuarantineRecord(
        source="synthetic_nfl",
        external_game_id="SYN_2024_01_AWY_HME",
        external_event_id=None,
        reason_code="missing_identity",
        reason_detail="Missing required field play_id",
        raw_payload_excerpt={"game_id": "SYN_2024_01_AWY_HME"},
        ingestion_run_id="run_syn_001",
    )
    assert record.reason_code == "missing_identity"
    with pytest.raises(ValidationError):
        QuarantineRecord.model_validate({**record.model_dump(), "reason_code": ""})


def _game_payload(**overrides: object) -> dict[str, object]:
    payload: dict[str, object] = {
        "game_id": "game_syn_001",
        "source": "synthetic_nfl",
        "external_game_id": "SYN_2024_01_AWY_HME",
        "sport_id": "american_football",
        "league_id": "nfl",
        "season_id": "2024",
        "home_team_source_id": "HME",
        "away_team_source_id": "AWY",
        "scheduled_start_utc": RECEIVED,
        "status": "final",
        "home_score": 7,
        "away_score": 3,
        "source_version": "fixture.v0",
    }
    payload.update(overrides)
    return payload


def _manifest_payload(**overrides: object) -> dict[str, object]:
    payload: dict[str, object] = {
        "source": "synthetic_nfl",
        "dataset": "sample_plays",
        "season": 2024,
        "source_url": "tests/fixtures/nfl/sample_plays.csv",
        "retrieved_at_utc": RECEIVED,
        "sha256": VALID_HASH,
        "byte_size": 128,
        "row_count": 22,
        "license": "synthetic",
        "attribution": "Synthetic GameIntel fixture",
        "schema_version": "canonical.v0",
        "local_path": "tests/fixtures/nfl/sample_plays.csv",
    }
    payload.update(overrides)
    return payload


@pytest.mark.parametrize(
    ("factory", "field"),
    [
        (_event_payload, "received_at_utc"),
        (_event_payload, "event_time_utc"),
        (_game_payload, "scheduled_start_utc"),
        (_manifest_payload, "retrieved_at_utc"),
    ],
)
def test_utc_fields_reject_naive_timestamps(factory: object, field: str) -> None:
    naive = datetime(2026, 12, 31)
    with pytest.raises(ValidationError):
        if factory is _event_payload:
            CanonicalEvent.model_validate(_event_payload(**{field: naive}))
        elif factory is _game_payload:
            Game.model_validate(_game_payload(**{field: naive}))
        else:
            SourceManifest.model_validate(_manifest_payload(**{field: naive}))


@pytest.mark.parametrize(
    ("factory", "field"),
    [
        (_event_payload, "received_at_utc"),
        (_event_payload, "event_time_utc"),
        (_game_payload, "scheduled_start_utc"),
        (_manifest_payload, "retrieved_at_utc"),
    ],
)
def test_utc_fields_normalize_offset_timestamps_to_utc(
    factory: object, field: str
) -> None:
    offset_value = datetime(2026, 12, 30, 16, 0, tzinfo=PACIFIC)
    if factory is _event_payload:
        model = CanonicalEvent.model_validate(_event_payload(**{field: offset_value}))
    elif factory is _game_payload:
        model = Game.model_validate(_game_payload(**{field: offset_value}))
    else:
        model = SourceManifest.model_validate(
            _manifest_payload(**{field: offset_value})
        )
    normalized = getattr(model, field)
    assert normalized == datetime(2026, 12, 31, 0, 0, tzinfo=UTC)
    assert normalized.utcoffset() == timedelta(0)


def test_utc_fields_accept_zulu_strings_and_store_utc() -> None:
    event = CanonicalEvent.model_validate(
        _event_payload(
            received_at_utc="2026-12-31T00:00:00Z",
            event_time_utc="2026-12-30T16:00:00-08:00",
        )
    )
    assert event.received_at_utc == datetime(2026, 12, 31, 0, 0, tzinfo=UTC)
    assert event.event_time_utc == datetime(2026, 12, 31, 0, 0, tzinfo=UTC)


def test_nfl_event_rejects_invalid_and_foreign_extensions() -> None:
    with pytest.raises(ValidationError):
        CanonicalEvent.model_validate(_event_payload(extension={"down": "first"}))
    with pytest.raises(ValidationError):
        CanonicalEvent.model_validate(_event_payload(extension={"down": 1, "epa": 0.4}))
    with pytest.raises(ValidationError):
        CanonicalEvent.model_validate(
            _event_payload(
                extension={
                    "location_x": 42.0,
                    "location_y": 18.5,
                    "under_pressure": False,
                }
            )
        )


def test_nfl_event_accepts_valid_nfl_extension() -> None:
    event = CanonicalEvent.model_validate(
        _event_payload(extension={"down": 1, "ydstogo": 10, "yards_gained": 4})
    )
    assert event.extension is not None
    assert event.extension["down"] == 1
    assert event.extension["yards_gained"] == 4


def test_non_nfl_event_rejects_nfl_extension_keys() -> None:
    with pytest.raises(ValidationError):
        CanonicalEvent.model_validate(
            _event_payload(
                sport_id="association_football",
                league_id="synthetic_open",
                extension={"down": 1, "posteam": "HOME"},
            )
        )
    with pytest.raises(ValidationError):
        CanonicalEvent.model_validate(
            _event_payload(
                sport_id="baseball",
                league_id="mlb",
                extension={"ydstogo": 10, "yardline_100": 40},
            )
        )


@pytest.mark.parametrize(
    ("sport_id", "league_id", "extension"),
    [
        (
            "association_football",
            "synthetic_open",
            {
                "location_x": 42.0,
                "location_y": 18.5,
                "under_pressure": False,
                "desc": "Home pass into the channel",
            },
        ),
        (
            "baseball",
            "synthetic_open",
            {
                "inning_half": "top",
                "balls": 1,
                "strikes": 2,
                "desc": "Called strike three",
            },
        ),
    ],
)
def test_non_nfl_event_allows_generic_extension_desc(
    sport_id: str, league_id: str, extension: dict[str, object]
) -> None:
    event = CanonicalEvent.model_validate(
        _event_payload(
            sport_id=sport_id,
            league_id=league_id,
            extension=extension,
        )
    )
    assert event.extension is not None
    assert event.extension["desc"] == extension["desc"]
    assert "down" not in event.extension


def test_stable_id_is_deterministic_and_collision_resistant() -> None:
    assert stable_id("game", "SYN_2024_01_AWY_HME") == stable_id(
        "game", "SYN_2024_01_AWY_HME"
    )
    assert stable_id(None) != stable_id("")
    assert stable_id("a|b", "c") != stable_id("a", "b|c")
    assert stable_id(36) != stable_id("36")
    digest = stable_id("event", "SYN_2024_01_AWY_HME", "36", 1)
    assert len(digest) == 64
    assert all(char in "0123456789abcdef" for char in digest)


def test_sport_id_rejects_known_league_tokens() -> None:
    with pytest.raises(ValidationError):
        CanonicalEvent.model_validate(_event_payload(sport_id="nfl"))
    with pytest.raises(ValidationError):
        Game.model_validate(_game_payload(sport_id="nfl"))
    with pytest.raises(ValidationError):
        CanonicalEvent.model_validate(
            _event_payload(sport_id="american_football", league_id="american_football")
        )


def test_identity_helpers_and_models_normalize_whitespace() -> None:
    event = CanonicalEvent.model_validate(
        _event_payload(source=" synthetic_nfl ", actor_id="  ", team_id="")
    )
    assert event.source == "synthetic_nfl"
    assert event.actor_id is None
    assert event.team_id is None
    assert canonical_event_key(
        " synthetic_nfl ", " SYN_2024_01_AWY_HME ", " 36 ", 1
    ) == (
        "synthetic_nfl",
        "SYN_2024_01_AWY_HME",
        "36",
        1,
    )
    with pytest.raises(ValueError):
        canonical_event_key("", "SYN_2024_01_AWY_HME", "36", 1)
    record = QuarantineRecord(
        source="synthetic_nfl",
        external_game_id=" SYN_2024_01_AWY_HME ",
        external_event_id=" ",
        reason_code="missing_identity",
        reason_detail="Missing required field play_id",
        raw_payload_excerpt={"game_id": "SYN_2024_01_AWY_HME"},
        ingestion_run_id="run_syn_001",
    )
    assert record.external_game_id == "SYN_2024_01_AWY_HME"
    assert record.external_event_id is None


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("revision", True),
        ("sequence", True),
        ("sequence", "2"),
        ("score_home_after", "0"),
        ("period", "1"),
    ],
)
def test_canonical_integer_fields_reject_coercion(field: str, value: object) -> None:
    with pytest.raises(ValidationError):
        CanonicalEvent.model_validate(_event_payload(**{field: value}))


def test_nfl_boolean_fields_reject_coercion() -> None:
    with pytest.raises(ValidationError):
        NflEventExtension.model_validate({"play_deleted": 1})
    with pytest.raises(ValidationError):
        CanonicalEvent.model_validate(_event_payload(extension={"play_deleted": 1}))


@pytest.mark.parametrize(
    ("factory", "field", "value"),
    [
        (_event_payload, "score_home_after", -1),
        (_event_payload, "score_away_after", -1),
        (_event_payload, "sequence", -1),
        (_event_payload, "period", -1),
        (_game_payload, "home_score", -3),
        (_game_payload, "away_score", -1),
    ],
)
def test_numeric_fields_reject_impossible_values(
    factory: object, field: str, value: int
) -> None:
    with pytest.raises(ValidationError):
        if factory is _event_payload:
            CanonicalEvent.model_validate(_event_payload(**{field: value}))
        else:
            Game.model_validate(_game_payload(**{field: value}))


@pytest.mark.parametrize("down", [0, 5])
def test_nfl_down_must_be_one_through_four_or_null(down: int) -> None:
    with pytest.raises(ValidationError):
        NflEventExtension.model_validate({"down": down})


@pytest.mark.parametrize("yardline", [-1, 150])
def test_nfl_yardline_must_be_within_field(yardline: int) -> None:
    with pytest.raises(ValidationError):
        NflEventExtension.model_validate({"yardline_100": yardline})


def test_raw_record_hash_must_be_sha256_digest() -> None:
    with pytest.raises(ValidationError):
        CanonicalEvent.model_validate(_event_payload(raw_record_hash="not-a-hash"))
    event = CanonicalEvent.model_validate(_event_payload(raw_record_hash="A" * 64))
    assert event.raw_record_hash == "a" * 64


@pytest.mark.parametrize("clock", ["", "  "])
def test_blank_clocks_normalize_to_null(clock: str) -> None:
    event = CanonicalEvent.model_validate(_event_payload(clock=clock))
    assert event.clock is None


def test_canonical_event_rejects_extra_envelope_fields() -> None:
    with pytest.raises(ValidationError):
        CanonicalEvent.model_validate(_event_payload(epa=0.4))

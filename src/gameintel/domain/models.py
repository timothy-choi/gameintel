from __future__ import annotations

from datetime import UTC, datetime
from typing import Any, Self

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    StrictBool,
    StrictInt,
    field_validator,
    model_validator,
)

from gameintel.domain.keys import (
    normalize_optional_identity,
    normalize_required_identity,
)

SCHEMA_VERSION = "canonical.v0"
TRANSFORM_VERSION = "gi001.v0"
MLB_TRANSFORM_VERSION = "gi002.v0"
KNOWN_LEAGUE_IDS = frozenset(
    {"nfl", "mlb", "nba", "nhl", "mls", "wnba", "ncaa", "ncaaf", "ncaab"}
)
AMERICAN_FOOTBALL_EXTENSION_KEYS = frozenset(
    {
        "down",
        "ydstogo",
        "yardline_100",
        "posteam",
        "defteam",
        "yards_gained",
    }
)


class DomainModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


def _require_non_blank(value: str) -> str:
    return normalize_required_identity(value)


def _normalize_optional_text(value: str | None) -> str | None:
    return normalize_optional_identity(value)


def _validate_sha256(value: str) -> str:
    digest = value.strip().lower()
    if len(digest) != 64 or any(char not in "0123456789abcdef" for char in digest):
        raise ValueError("hash must be a 64-character hexadecimal SHA-256 digest")
    return digest


def _normalize_utc(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    if value.tzinfo is None or value.tzinfo.utcoffset(value) is None:
        raise ValueError("timestamp must be timezone-aware")
    return value.astimezone(UTC)


def _validate_sport_league(sport_id: str, league_id: str) -> None:
    if sport_id.casefold() in KNOWN_LEAGUE_IDS:
        raise ValueError("sport_id must not be a league identifier")
    if sport_id.casefold() == league_id.casefold():
        raise ValueError("sport_id and league_id must be distinct")


class SourceManifest(DomainModel):
    source: str
    dataset: str
    season: StrictInt | None = None
    source_url: str
    retrieved_at_utc: datetime
    sha256: str
    byte_size: StrictInt = Field(ge=0)
    row_count: StrictInt | None = Field(default=None, ge=0)
    license: str
    attribution: str
    schema_version: str = SCHEMA_VERSION
    local_path: str

    @field_validator(
        "source",
        "dataset",
        "source_url",
        "license",
        "attribution",
        "schema_version",
        "local_path",
    )
    @classmethod
    def validate_non_blank(cls, value: str) -> str:
        return _require_non_blank(value)

    @field_validator("sha256")
    @classmethod
    def validate_sha256(cls, value: str) -> str:
        return _validate_sha256(value)

    @field_validator("retrieved_at_utc")
    @classmethod
    def validate_retrieved_at_utc(cls, value: datetime) -> datetime:
        normalized = _normalize_utc(value)
        assert normalized is not None
        return normalized


class Game(DomainModel):
    game_id: str
    source: str
    external_game_id: str
    sport_id: str
    league_id: str
    season_id: str
    home_team_source_id: str
    away_team_source_id: str
    scheduled_start_utc: datetime | None = None
    status: str | None = None
    home_score: StrictInt | None = Field(default=None, ge=0)
    away_score: StrictInt | None = Field(default=None, ge=0)
    source_version: str

    @field_validator(
        "game_id",
        "source",
        "external_game_id",
        "sport_id",
        "league_id",
        "season_id",
        "home_team_source_id",
        "away_team_source_id",
        "source_version",
    )
    @classmethod
    def validate_non_blank(cls, value: str) -> str:
        return _require_non_blank(value)

    @field_validator("status")
    @classmethod
    def validate_status(cls, value: str | None) -> str | None:
        return _normalize_optional_text(value)

    @field_validator("scheduled_start_utc")
    @classmethod
    def validate_scheduled_start_utc(cls, value: datetime | None) -> datetime | None:
        return _normalize_utc(value)

    @model_validator(mode="after")
    def validate_sport_and_league(self) -> Self:
        _validate_sport_league(self.sport_id, self.league_id)
        return self


class NflEventExtension(DomainModel):
    down: StrictInt | None = Field(default=None, ge=1, le=4)
    ydstogo: StrictInt | None = Field(default=None, ge=0)
    yardline_100: StrictInt | None = Field(default=None, ge=0, le=100)
    posteam: str | None = None
    defteam: str | None = None
    play_type_raw: str | None = None
    play_deleted: StrictBool | None = None
    yards_gained: StrictInt | None = None
    desc: str | None = None

    @field_validator("posteam", "defteam", "play_type_raw", "desc")
    @classmethod
    def validate_optional_text(cls, value: str | None) -> str | None:
        return _normalize_optional_text(value)


class BaseballEventExtension(DomainModel):
    inning_half: str | None = None
    batting_side: str | None = None
    outs_pre: StrictInt | None = Field(default=None, ge=0, le=2)
    outs_post: StrictInt | None = Field(default=None, ge=0, le=3)
    balls: StrictInt | None = Field(default=None, ge=0, le=3)
    strikes: StrictInt | None = Field(default=None, ge=0, le=2)
    count_raw: str | None = None
    on_1b_pre: StrictBool | None = None
    on_2b_pre: StrictBool | None = None
    on_3b_pre: StrictBool | None = None
    on_1b_post: StrictBool | None = None
    on_2b_post: StrictBool | None = None
    on_3b_post: StrictBool | None = None
    runner_1b_pre: str | None = None
    runner_2b_pre: str | None = None
    runner_3b_pre: str | None = None
    runner_1b_post: str | None = None
    runner_2b_post: str | None = None
    runner_3b_post: str | None = None
    runs_scored: StrictInt | None = Field(default=None, ge=0)
    batteam: str | None = None
    pitteam: str | None = None
    batter: str | None = None
    pitcher: str | None = None
    pa: StrictBool | None = None
    event_raw: str | None = None

    @field_validator(
        "count_raw",
        "runner_1b_pre",
        "runner_2b_pre",
        "runner_3b_pre",
        "runner_1b_post",
        "runner_2b_post",
        "runner_3b_post",
        "batteam",
        "pitteam",
        "batter",
        "pitcher",
        "event_raw",
    )
    @classmethod
    def validate_optional_text(cls, value: str | None) -> str | None:
        return _normalize_optional_text(value)

    @field_validator("inning_half")
    @classmethod
    def validate_inning_half(cls, value: str | None) -> str | None:
        normalized = _normalize_optional_text(value)
        if normalized is None:
            return None
        if normalized not in {"top", "bottom"}:
            raise ValueError("inning_half must be top, bottom, or null")
        return normalized

    @field_validator("batting_side")
    @classmethod
    def validate_batting_side(cls, value: str | None) -> str | None:
        normalized = _normalize_optional_text(value)
        if normalized is None:
            return None
        if normalized not in {"visiting", "home"}:
            raise ValueError("batting_side must be visiting, home, or null")
        return normalized


class CanonicalEvent(DomainModel):
    event_id: str
    source: str
    external_game_id: str
    external_event_id: str
    revision: StrictInt = Field(default=1, ge=1)
    sport_id: str
    league_id: str
    sequence: StrictInt = Field(ge=0)
    period: StrictInt | None = Field(default=None, ge=0)
    clock: str | None = None
    event_time_utc: datetime | None = None
    event_type: str
    actor_id: str | None = None
    team_id: str | None = None
    score_home_after: StrictInt | None = Field(default=None, ge=0)
    score_away_after: StrictInt | None = Field(default=None, ge=0)
    received_at_utc: datetime
    raw_record_hash: str
    extension: dict[str, Any] | None = None

    @field_validator(
        "event_id",
        "source",
        "external_game_id",
        "external_event_id",
        "sport_id",
        "league_id",
        "event_type",
    )
    @classmethod
    def validate_non_blank(cls, value: str) -> str:
        return _require_non_blank(value)

    @field_validator("actor_id", "team_id", "clock")
    @classmethod
    def validate_optional_text(cls, value: str | None) -> str | None:
        return _normalize_optional_text(value)

    @field_validator("raw_record_hash")
    @classmethod
    def validate_raw_record_hash(cls, value: str) -> str:
        return _validate_sha256(value)

    @field_validator("event_time_utc", "received_at_utc")
    @classmethod
    def validate_utc_fields(cls, value: datetime | None) -> datetime | None:
        return _normalize_utc(value)

    @model_validator(mode="after")
    def validate_sport_and_extension(self) -> Self:
        _validate_sport_league(self.sport_id, self.league_id)
        if self.extension is None:
            return self
        if self.sport_id == "american_football":
            parsed = NflEventExtension.model_validate(self.extension)
            self.extension = parsed.model_dump()
            return self
        present = sorted(AMERICAN_FOOTBALL_EXTENSION_KEYS.intersection(self.extension))
        if present:
            raise ValueError(
                "non-NFL extension cannot include American-football fields: "
                + ", ".join(present)
            )
        return self


class QuarantineRecord(DomainModel):
    source: str
    external_game_id: str | None = None
    external_event_id: str | None = None
    reason_code: str
    reason_detail: str
    raw_payload_excerpt: dict[str, Any] = Field(default_factory=dict)
    ingestion_run_id: str

    @field_validator("source", "reason_code", "reason_detail", "ingestion_run_id")
    @classmethod
    def validate_non_blank(cls, value: str) -> str:
        return _require_non_blank(value)

    @field_validator("external_game_id", "external_event_id")
    @classmethod
    def validate_optional_identity(cls, value: str | None) -> str | None:
        return _normalize_optional_text(value)

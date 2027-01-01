from __future__ import annotations

import hashlib
import json
import math
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal, InvalidOperation
from typing import Any

from gameintel.domain import CanonicalEvent, NflEventExtension, stable_id
from gameintel.domain.keys import (
    normalize_optional_identity,
    normalize_required_identity,
)

REQUIRED_COLUMNS = (
    "game_id",
    "play_id",
    "home_team",
    "away_team",
    "qtr",
    "time",
    "play_type",
    "posteam",
    "defteam",
    "down",
    "ydstogo",
    "yardline_100",
    "yards_gained",
    "desc",
    "play_deleted",
    "total_home_score",
    "total_away_score",
)
NUMERIC_COLUMNS = frozenset(
    {
        "play_id",
        "order_sequence",
        "qtr",
        "down",
        "ydstogo",
        "yardline_100",
        "yards_gained",
        "play_deleted",
        "total_home_score",
        "total_away_score",
        "season",
        "week",
        "home_score",
        "away_score",
    }
)
IDENTITY_STRING_COLUMNS = frozenset(
    {"game_id", "home_team", "away_team", "posteam", "defteam"}
)
SPORT_ID = "american_football"
LEAGUE_ID = "nfl"
DEFAULT_SOURCE = "nflverse"
REVISION = 1


class MissingColumnsError(ValueError):
    def __init__(self, missing: tuple[str, ...]) -> None:
        self.missing = missing
        super().__init__("missing required source columns: " + ", ".join(missing))


@dataclass(frozen=True)
class MappingError:
    source: str
    external_game_id: str | None
    external_event_id: str | None
    reason_code: str
    reason_detail: str
    raw_payload_excerpt: dict[str, object]


class _ConversionError(ValueError):
    def __init__(self, reason_code: str, detail: str) -> None:
        self.reason_code = reason_code
        super().__init__(detail)


def validate_required_columns(columns: Iterable[str]) -> None:
    present = set(columns)
    missing = tuple(column for column in REQUIRED_COLUMNS if column not in present)
    if missing:
        raise MissingColumnsError(missing)


def raw_record_hash(row: Mapping[str, object]) -> str:
    normalized = {
        str(key): _normalize_hash_value(str(key), value) for key, value in row.items()
    }
    payload = json.dumps(
        normalized, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def map_play_row(
    row: Mapping[str, object],
    *,
    source: str = DEFAULT_SOURCE,
    received_at_utc: datetime,
) -> CanonicalEvent | MappingError:
    source_id = source
    try:
        source_id = normalize_required_identity(source)
        missing = tuple(column for column in REQUIRED_COLUMNS if column not in row)
        if missing:
            raise _ConversionError(
                "missing_column",
                "missing required source columns: " + ", ".join(missing),
            )
        game_id = _require_identity(row.get("game_id"), "game_id")
        _require_identity(row.get("home_team"), "home_team")
        _require_identity(row.get("away_team"), "away_team")
        play_id = _parse_play_id(row.get("play_id"))
        sequence = _parse_sequence(row, play_id)
        period = _parse_required_int(row.get("qtr"), "qtr", "invalid_numeric")
        clock = _optional_text(row.get("time"))
        play_type_raw = _optional_text(row.get("play_type"))
        event_type = play_type_raw or "period_marker"
        posteam = _optional_identity(row.get("posteam"))
        defteam = _optional_identity(row.get("defteam"))
        down = _parse_optional_int(row.get("down"), "down")
        ydstogo = _parse_optional_int(row.get("ydstogo"), "ydstogo")
        if down is None and ydstogo == 0:
            ydstogo = None
        yardline_100 = _parse_optional_int(row.get("yardline_100"), "yardline_100")
        yards_gained = _parse_optional_int(row.get("yards_gained"), "yards_gained")
        play_deleted = _parse_optional_flag(row.get("play_deleted"))
        desc = _optional_text(row.get("desc"))
        score_home_after = _parse_optional_int(
            row.get("total_home_score"), "total_home_score"
        )
        score_away_after = _parse_optional_int(
            row.get("total_away_score"), "total_away_score"
        )
        extension = NflEventExtension(
            down=down,
            ydstogo=ydstogo,
            yardline_100=yardline_100,
            posteam=posteam,
            defteam=defteam,
            play_type_raw=play_type_raw,
            play_deleted=play_deleted,
            yards_gained=yards_gained,
            desc=desc,
        )
        return CanonicalEvent(
            event_id=stable_id(source_id, game_id, play_id, REVISION),
            source=source_id,
            external_game_id=game_id,
            external_event_id=play_id,
            revision=REVISION,
            sport_id=SPORT_ID,
            league_id=LEAGUE_ID,
            sequence=sequence,
            period=period,
            clock=clock,
            event_time_utc=None,
            event_type=event_type,
            actor_id=None,
            team_id=posteam,
            score_home_after=score_home_after,
            score_away_after=score_away_after,
            received_at_utc=received_at_utc,
            raw_record_hash=raw_record_hash(row),
            extension=extension.model_dump(),
        )
    except _ConversionError as exc:
        return _mapping_error(source_id, row, exc.reason_code, str(exc))
    except ValueError as exc:
        return _mapping_error(source_id, row, "invalid_record", str(exc))


def _mapping_error(
    source: str,
    row: Mapping[str, object],
    reason_code: str,
    detail: str,
) -> MappingError:
    game_id = _safe_optional_identity(row.get("game_id"))
    play_id = _safe_play_id(row.get("play_id"))
    excerpt = {
        "game_id": row.get("game_id"),
        "play_id": row.get("play_id"),
        "order_sequence": row.get("order_sequence"),
    }
    return MappingError(
        source=source,
        external_game_id=game_id,
        external_event_id=play_id,
        reason_code=reason_code,
        reason_detail=detail,
        raw_payload_excerpt=excerpt,
    )


def _is_missing(value: object) -> bool:
    if value is None:
        return True
    if isinstance(value, str) and not value.strip():
        return True
    return False


def _optional_text(value: object) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise _ConversionError("invalid_record", "text fields must be strings")
    return normalize_optional_identity(value)


def _optional_identity(value: object) -> str | None:
    if _is_missing(value):
        return None
    if not isinstance(value, str):
        raise _ConversionError("invalid_identity", "identity fields must be strings")
    return normalize_optional_identity(value)


def _require_identity(value: object, field: str) -> str:
    if _is_missing(value):
        raise _ConversionError("missing_identity", f"missing required field {field}")
    if not isinstance(value, str):
        raise _ConversionError("invalid_identity", f"{field} must be a string")
    try:
        return normalize_required_identity(value)
    except ValueError as exc:
        raise _ConversionError(
            "missing_identity", f"missing required field {field}"
        ) from exc


def _parse_play_id(value: object) -> str:
    if _is_missing(value):
        raise _ConversionError("missing_identity", "missing required field play_id")
    try:
        number = _coerce_integral_number(value, "play_id")
    except _ConversionError as exc:
        raise _ConversionError("invalid_identity", str(exc)) from exc
    if number is None:
        raise _ConversionError("missing_identity", "missing required field play_id")
    return str(number)


def _parse_sequence(row: Mapping[str, object], play_id: str) -> int:
    if "order_sequence" not in row or _is_missing(row.get("order_sequence")):
        return int(play_id)
    try:
        sequence = _parse_required_int(
            row.get("order_sequence"), "order_sequence", "invalid_sequence"
        )
    except _ConversionError as exc:
        raise _ConversionError("invalid_sequence", str(exc)) from exc
    if sequence < 0:
        raise _ConversionError("invalid_sequence", "order_sequence must be nonnegative")
    return sequence


def _parse_required_int(value: object, field: str, reason_code: str) -> int:
    if _is_missing(value):
        raise _ConversionError(reason_code, f"missing required field {field}")
    number = _coerce_integral_number(value, field)
    if number is None:
        raise _ConversionError(reason_code, f"missing required field {field}")
    return number


def _parse_optional_int(value: object, field: str) -> int | None:
    if _is_missing(value):
        return None
    return _coerce_integral_number(value, field)


def _parse_optional_flag(value: object) -> bool | None:
    if _is_missing(value):
        return None
    if isinstance(value, bool):
        return value
    if value in (0, 1, 0.0, 1.0, "0", "1"):
        return bool(int(value))
    raise _ConversionError("invalid_flag", "play_deleted must be 0 or 1")


def _coerce_integral_number(value: object, field: str) -> int | None:
    if isinstance(value, bool):
        raise _ConversionError("invalid_numeric", f"{field} must be an integer")
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if math.isnan(value) or math.isinf(value):
            raise _ConversionError(
                "invalid_numeric", f"{field} must be a finite integer"
            )
        if not value.is_integer():
            raise _ConversionError("invalid_numeric", f"{field} must be an integer")
        return int(value)
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            parsed = Decimal(text)
        except InvalidOperation as exc:
            raise _ConversionError(
                "invalid_numeric", f"{field} must be an integer"
            ) from exc
        if not parsed.is_finite() or parsed != parsed.to_integral_value():
            raise _ConversionError("invalid_numeric", f"{field} must be an integer")
        return int(parsed)
    raise _ConversionError("invalid_numeric", f"{field} must be an integer")


def _normalize_hash_value(key: str, value: object) -> Any:
    if _is_missing(value):
        return None
    if isinstance(value, float) and (math.isnan(value) or math.isinf(value)):
        if math.isnan(value):
            return {"nan": True}
        return {"infinity": 1 if value > 0 else -1}
    if key == "play_deleted":
        try:
            return _parse_optional_flag(value)
        except _ConversionError:
            return _preserve_unparsed_hash_value(value)
    if key in NUMERIC_COLUMNS:
        if isinstance(value, bool):
            return value
        try:
            number = _coerce_integral_number(value, key)
        except _ConversionError:
            return _preserve_unparsed_hash_value(value)
        return number
    if key in IDENTITY_STRING_COLUMNS and isinstance(value, str):
        return value.strip()
    if isinstance(value, str):
        return value
    if isinstance(value, (int, float, bool)) or value is None:
        return value
    return str(value)


def _preserve_unparsed_hash_value(value: object) -> Any:
    if isinstance(value, str):
        return value.strip()
    if isinstance(value, (int, float, bool)) or value is None:
        return value
    return str(value)


def _safe_optional_identity(value: object) -> str | None:
    try:
        return _optional_identity(value)
    except (TypeError, ValueError):
        return None


def _safe_play_id(value: object) -> str | None:
    try:
        if _is_missing(value):
            return None
        return _parse_play_id(value)
    except _ConversionError:
        return None

from __future__ import annotations

import hashlib
import json
import math
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal, InvalidOperation
from typing import Any

from gameintel.domain import BaseballEventExtension, CanonicalEvent, stable_id
from gameintel.domain.keys import (
    normalize_optional_identity,
    normalize_required_identity,
)

PA_EVENT_TYPES = (
    ("single", "single"),
    ("double", "double"),
    ("triple", "triple"),
    ("hr", "home_run"),
    ("sh", "sacrifice_bunt"),
    ("sf", "sacrifice_fly"),
    ("hbp", "hit_by_pitch"),
    ("walk", "walk"),
    ("k", "strikeout"),
    ("xi", "interference"),
    ("roe", "reached_on_error"),
    ("fc", "fielders_choice"),
    ("othout", "other_out"),
    ("noout", "other_no_out"),
)
NON_PA_EVENT_TYPES = (
    ("fle", "foul_error"),
    ("wp", "wild_pitch"),
    ("pb", "passed_ball"),
    ("bk", "balk"),
    ("oa", "other_advance"),
    ("di", "defensive_indifference"),
    ("sb2", "stolen_base_2"),
    ("sb3", "stolen_base_3"),
    ("sbh", "stolen_base_home"),
    ("cs2", "caught_stealing_2"),
    ("cs3", "caught_stealing_3"),
    ("csh", "caught_stealing_home"),
    ("pko1", "pickoff_1"),
    ("pko2", "pickoff_2"),
    ("pko3", "pickoff_3"),
)
PA_FLAG_COLUMNS = tuple(column for column, _ in PA_EVENT_TYPES)
NON_PA_FLAG_COLUMNS = tuple(column for column, _ in NON_PA_EVENT_TYPES)
FLAG_COLUMNS = frozenset({"pa", "k_safe", *PA_FLAG_COLUMNS, *NON_PA_FLAG_COLUMNS})
REQUIRED_COLUMNS = (
    "gid",
    "event",
    "inning",
    "top_bot",
    "vis_home",
    "batteam",
    "pitteam",
    "score_v",
    "score_h",
    "batter",
    "pitcher",
    "balls",
    "strikes",
    "count",
    "pa",
    *PA_FLAG_COLUMNS,
    *NON_PA_FLAG_COLUMNS,
    "outs_pre",
    "outs_post",
    "br1_pre",
    "br2_pre",
    "br3_pre",
    "br1_post",
    "br2_post",
    "br3_post",
    "runs",
    "pn",
)
NUMERIC_COLUMNS = frozenset(
    {
        "inning",
        "top_bot",
        "vis_home",
        "score_v",
        "score_h",
        "balls",
        "strikes",
        "outs_pre",
        "outs_post",
        "runs",
        "pn",
        *FLAG_COLUMNS,
    }
)
IDENTITY_STRING_COLUMNS = frozenset(
    {
        "gid",
        "batteam",
        "pitteam",
        "batter",
        "pitcher",
        "br1_pre",
        "br2_pre",
        "br3_pre",
        "br1_post",
        "br2_post",
        "br3_post",
    }
)
SPORT_ID = "baseball"
LEAGUE_ID = "mlb"
DEFAULT_SOURCE = "retrosheet"
REVISION = 1
INNING_HALF = {0: "top", 1: "bottom"}
BATTING_SIDE = {0: "visiting", 1: "home"}
BASERUNNING_ACTOR_FIELDS = {
    "stolen_base_2": "runner_1b_pre",
    "stolen_base_3": "runner_2b_pre",
    "stolen_base_home": "runner_3b_pre",
    "caught_stealing_2": "runner_1b_pre",
    "caught_stealing_3": "runner_2b_pre",
    "caught_stealing_home": "runner_3b_pre",
    "pickoff_1": "runner_1b_pre",
    "pickoff_2": "runner_2b_pre",
    "pickoff_3": "runner_3b_pre",
}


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
        game_id = _require_identity(row.get("gid"), "gid")
        play_id = _parse_play_id(row.get("pn"))
        period = _parse_required_int(row.get("inning"), "inning", "invalid_numeric")
        if period < 1:
            raise _ConversionError("invalid_numeric", "inning must be positive")
        top_bot = _parse_optional_int(row.get("top_bot"), "top_bot")
        vis_home = _parse_optional_int(row.get("vis_home"), "vis_home")
        inning_half = _map_coded_value(top_bot, INNING_HALF, "top_bot")
        batting_side = _map_coded_value(vis_home, BATTING_SIDE, "vis_home")
        batteam = _optional_identity(row.get("batteam"))
        pitteam = _optional_identity(row.get("pitteam"))
        batter = _optional_identity(row.get("batter"))
        pitcher = _optional_identity(row.get("pitcher"))
        balls = _parse_optional_int(row.get("balls"), "balls")
        strikes = _parse_optional_int(row.get("strikes"), "strikes")
        count_raw = _optional_text(row.get("count"))
        outs_pre = _parse_optional_int(row.get("outs_pre"), "outs_pre")
        outs_post = _parse_optional_int(row.get("outs_post"), "outs_post")
        runs_scored = _parse_optional_int(row.get("runs"), "runs")
        score_v = _parse_optional_int(row.get("score_v"), "score_v")
        score_h = _parse_optional_int(row.get("score_h"), "score_h")
        score_home_after, score_away_after = _post_play_scores(
            score_h, score_v, runs_scored, vis_home
        )
        pa = _parse_optional_flag(row.get("pa"), "pa")
        event_type = _map_event_type(row, pa)
        runners = {
            "runner_1b_pre": _optional_identity(row.get("br1_pre")),
            "runner_2b_pre": _optional_identity(row.get("br2_pre")),
            "runner_3b_pre": _optional_identity(row.get("br3_pre")),
            "runner_1b_post": _optional_identity(row.get("br1_post")),
            "runner_2b_post": _optional_identity(row.get("br2_post")),
            "runner_3b_post": _optional_identity(row.get("br3_post")),
        }
        event_raw = _optional_text(row.get("event"))
        actor_id = _map_actor_id(pa, batter, event_type, runners)
        extension = BaseballEventExtension(
            inning_half=inning_half,
            batting_side=batting_side,
            outs_pre=outs_pre,
            outs_post=outs_post,
            balls=balls,
            strikes=strikes,
            count_raw=count_raw,
            on_1b_pre=_occupied(runners["runner_1b_pre"]),
            on_2b_pre=_occupied(runners["runner_2b_pre"]),
            on_3b_pre=_occupied(runners["runner_3b_pre"]),
            on_1b_post=_occupied(runners["runner_1b_post"]),
            on_2b_post=_occupied(runners["runner_2b_post"]),
            on_3b_post=_occupied(runners["runner_3b_post"]),
            runs_scored=runs_scored,
            batteam=batteam,
            pitteam=pitteam,
            batter=batter,
            pitcher=pitcher,
            pa=pa,
            event_raw=event_raw,
            **runners,
        )
        return CanonicalEvent(
            event_id=stable_id(source_id, game_id, play_id, REVISION),
            source=source_id,
            external_game_id=game_id,
            external_event_id=play_id,
            revision=REVISION,
            sport_id=SPORT_ID,
            league_id=LEAGUE_ID,
            sequence=int(play_id),
            period=period,
            clock=None,
            event_time_utc=None,
            event_type=event_type,
            actor_id=actor_id,
            team_id=batteam,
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
    excerpt = {
        "gid": row.get("gid"),
        "pn": row.get("pn"),
        "inning": row.get("inning"),
    }
    return MappingError(
        source=source,
        external_game_id=_safe_optional_identity(row.get("gid")),
        external_event_id=_safe_play_id(row.get("pn")),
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
        raise _ConversionError("missing_identity", "missing required field pn")
    try:
        number = _coerce_integral_number(value, "pn")
    except _ConversionError as exc:
        raise _ConversionError("invalid_identity", str(exc)) from exc
    if number is None:
        raise _ConversionError("missing_identity", "missing required field pn")
    if number < 0:
        raise _ConversionError("invalid_identity", "pn must be nonnegative")
    return str(number)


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


def _parse_optional_flag(value: object, field: str) -> bool | None:
    if _is_missing(value):
        return None
    if isinstance(value, bool):
        return value
    if value in (0, 1, 0.0, 1.0, "0", "1"):
        return bool(int(value))
    raise _ConversionError("invalid_flag", f"{field} must be 0 or 1")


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


def _map_coded_value(
    value: int | None, mapping: dict[int, str], field: str
) -> str | None:
    if value is None:
        return None
    if value not in mapping:
        raise _ConversionError("invalid_record", f"{field} must be 0 or 1")
    return mapping[value]


def _post_play_scores(
    score_h: int | None,
    score_v: int | None,
    runs_scored: int | None,
    vis_home: int | None,
) -> tuple[int | None, int | None]:
    if score_h is None or score_v is None or runs_scored is None or vis_home is None:
        return None, None
    if vis_home == 1:
        return score_h + runs_scored, score_v
    if vis_home == 0:
        return score_h, score_v + runs_scored
    raise _ConversionError("invalid_record", "vis_home must be 0 or 1")


def _occupied(runner_id: str | None) -> bool:
    return runner_id is not None


def _map_actor_id(
    pa: bool | None,
    batter: str | None,
    event_type: str,
    runners: dict[str, str | None],
) -> str | None:
    if pa:
        return batter
    field = BASERUNNING_ACTOR_FIELDS.get(event_type)
    if field is None:
        return None
    return runners[field]


def _map_event_type(row: Mapping[str, object], pa: bool | None) -> str:
    if pa is None:
        raise _ConversionError("invalid_record", "missing required field pa")
    if pa:
        matched = [
            event_type
            for column, event_type in PA_EVENT_TYPES
            if _parse_optional_flag(row.get(column), column) is True
        ]
        if len(matched) != 1:
            raise _ConversionError(
                "invalid_record",
                "plate appearance must have exactly one outcome flag",
            )
        return matched[0]
    matched = [
        event_type
        for column, event_type in NON_PA_EVENT_TYPES
        if _parse_optional_flag(row.get(column), column) is True
    ]
    if len(matched) > 1:
        return "compound_non_pa"
    if len(matched) == 1:
        return matched[0]
    return "non_pa"


def _normalize_hash_value(key: str, value: object) -> Any:
    if _is_missing(value):
        return None
    if isinstance(value, float) and (math.isnan(value) or math.isinf(value)):
        if math.isnan(value):
            return {"nan": True}
        return {"infinity": 1 if value > 0 else -1}
    if key in FLAG_COLUMNS:
        try:
            return _parse_optional_flag(value, key)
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

from __future__ import annotations

import math
from collections.abc import Mapping

from gameintel.adapters.nfl import MappingError
from gameintel.domain import CanonicalEvent, QuarantineRecord
from gameintel.domain.keys import normalize_optional_identity

EXCERPT_FIELDS = ("game_id", "play_id", "order_sequence")
MAX_EXCERPT_STRING = 128
MAX_REASON_DETAIL = 256
SAFE_REASON_FALLBACK = "unspecified processing error"


def sanitize_reason_detail(value: object) -> str:
    text = " ".join(str(value).replace("\x00", "").split())
    if not text:
        return SAFE_REASON_FALLBACK
    if len(text) > MAX_REASON_DETAIL:
        return text[: MAX_REASON_DETAIL - 3] + "..."
    return text


def sanitize_optional_identity(value: object) -> str | None:
    if not isinstance(value, str):
        return None
    try:
        normalized = normalize_optional_identity(value)
    except ValueError:
        return None
    if normalized is None:
        return None
    if len(normalized) > MAX_EXCERPT_STRING:
        return None
    return normalized


def sanitize_excerpt_value(value: object) -> object:
    if value is None or isinstance(value, bool):
        return value
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if math.isnan(value):
            return "nan"
        if math.isinf(value):
            return "inf" if value > 0 else "-inf"
        return value
    if isinstance(value, str):
        return value[:MAX_EXCERPT_STRING]
    return sanitize_reason_detail(value)[:MAX_EXCERPT_STRING]


def bounded_excerpt(row: Mapping[str, object]) -> dict[str, object]:
    return {field: sanitize_excerpt_value(row.get(field)) for field in EXCERPT_FIELDS}


def quarantine_mapping_error(
    error: MappingError,
    row: Mapping[str, object],
    *,
    ingestion_run_id: str,
) -> QuarantineRecord:
    return QuarantineRecord(
        source=error.source,
        external_game_id=sanitize_optional_identity(error.external_game_id),
        external_event_id=sanitize_optional_identity(error.external_event_id),
        reason_code=error.reason_code,
        reason_detail=sanitize_reason_detail(error.reason_detail),
        raw_payload_excerpt=bounded_excerpt(row),
        ingestion_run_id=ingestion_run_id,
    )


def quarantine_event(
    event: CanonicalEvent,
    row: Mapping[str, object],
    *,
    reason_code: str,
    reason_detail: str,
    ingestion_run_id: str,
) -> QuarantineRecord:
    return QuarantineRecord(
        source=event.source,
        external_game_id=sanitize_optional_identity(event.external_game_id),
        external_event_id=sanitize_optional_identity(event.external_event_id),
        reason_code=reason_code,
        reason_detail=sanitize_reason_detail(reason_detail),
        raw_payload_excerpt=bounded_excerpt(row),
        ingestion_run_id=ingestion_run_id,
    )

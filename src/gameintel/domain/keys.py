from __future__ import annotations

import hashlib
import json


def normalize_required_identity(value: str) -> str:
    stripped = value.strip()
    if not stripped:
        raise ValueError("identity value must not be blank")
    return stripped


def normalize_optional_identity(value: str | None) -> str | None:
    if value is None:
        return None
    stripped = value.strip()
    return stripped or None


def canonical_event_key(
    source: str,
    external_game_id: str,
    external_event_id: str,
    revision: int,
) -> tuple[str, str, str, int]:
    if isinstance(revision, bool) or not isinstance(revision, int) or revision < 1:
        raise ValueError("revision must be a positive integer")
    return (
        normalize_required_identity(source),
        normalize_required_identity(external_game_id),
        normalize_required_identity(external_event_id),
        revision,
    )


def stable_id(*parts: object) -> str:
    payload = json.dumps(parts, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()

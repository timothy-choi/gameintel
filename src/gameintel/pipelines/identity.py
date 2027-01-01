from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Collection

from gameintel.domain.keys import normalize_required_identity
from gameintel.pipelines.ingest_errors import IngestionError
from gameintel.pipelines.reconcile import CoverageMode

RUN_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")


def normalize_ingestion_run_id(ingestion_run_id: object) -> str:
    if not isinstance(ingestion_run_id, str):
        raise IngestionError("ingestion_run_id must be a safe directory name")
    if ingestion_run_id != ingestion_run_id.strip():
        raise IngestionError("ingestion_run_id must be a safe directory name")
    if ingestion_run_id in {".", ".."} or not RUN_ID_PATTERN.fullmatch(
        ingestion_run_id
    ):
        raise IngestionError("ingestion_run_id must be a safe directory name")
    return ingestion_run_id


def normalize_coverage_config(
    coverage: str,
    scoped_game_ids: Collection[str] | None,
) -> tuple[CoverageMode, tuple[str, ...] | None]:
    if coverage not in {"full_season", "partial"}:
        raise IngestionError("coverage must be full_season or partial")
    mode: CoverageMode = "partial" if coverage == "partial" else "full_season"
    if mode == "full_season":
        return mode, None
    if scoped_game_ids is None:
        raise IngestionError("partial coverage requires scoped_game_ids")
    normalized: set[str] = set()
    for game_id in scoped_game_ids:
        if not isinstance(game_id, str):
            raise IngestionError("scoped_game_ids must contain string identities")
        try:
            normalized.add(normalize_required_identity(game_id))
        except ValueError as exc:
            raise IngestionError(
                "scoped_game_ids must contain string identities"
            ) from exc
    if not normalized:
        raise IngestionError("partial coverage requires scoped_game_ids")
    return mode, tuple(sorted(normalized))


def ingestion_identity(
    *,
    pbp_sha256: str,
    expected_sha256: str,
    schema_version: str,
    transform_version: str,
    source: str,
    season: int,
    coverage: CoverageMode,
    scoped_game_ids: tuple[str, ...] | None,
) -> str:
    payload = {
        "coverage": coverage,
        "expected_sha256": expected_sha256,
        "pbp_sha256": pbp_sha256,
        "schema_version": schema_version,
        "scoped_game_ids": (
            list(scoped_game_ids) if scoped_game_ids is not None else None
        ),
        "season": season,
        "source": source,
        "transform_version": transform_version,
    }
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()

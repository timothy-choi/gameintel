from __future__ import annotations

import csv
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

import polars as pl

from gameintel.adapters.nfl import (
    MappingError,
    MissingColumnsError,
    map_play_row,
    validate_required_columns,
)
from gameintel.domain import CanonicalEvent, QuarantineRecord, canonical_event_key
from gameintel.domain.keys import (
    normalize_optional_identity,
    normalize_required_identity,
)
from gameintel.pipelines.process_errors import ProcessingError
from gameintel.pipelines.quarantine import quarantine_event, quarantine_mapping_error

DEFAULT_SOURCE = "nflverse"


@dataclass(frozen=True)
class ProcessingResult:
    accepted_events: tuple[CanonicalEvent, ...]
    quarantine_records: tuple[QuarantineRecord, ...]
    observed_game_ids: tuple[str, ...]
    games_with_accepted_events: tuple[str, ...]
    input_row_count: int
    accepted_event_count: int
    identical_duplicate_count: int
    conflicting_duplicate_count: int
    deleted_event_count: int
    malformed_row_count: int
    quarantine_record_count: int
    error_breakdown: dict[str, int]


@dataclass(frozen=True)
class PlayDataset:
    columns: tuple[str, ...]
    rows: tuple[dict[str, object], ...]


def process_nfl_plays(
    rows: Sequence[Mapping[str, object]],
    *,
    columns: Sequence[str] | None = None,
    source: str = DEFAULT_SOURCE,
    ingestion_run_id: str,
    received_at_utc: datetime,
) -> ProcessingResult:
    run_id = _normalize_run_id(ingestion_run_id)
    schema = _dataset_columns(rows, columns)
    try:
        validate_required_columns(schema)
    except MissingColumnsError as exc:
        raise ProcessingError(str(exc)) from exc

    accepted: list[CanonicalEvent] = []
    accepted_by_key: dict[tuple[str, str, str, int], CanonicalEvent] = {}
    quarantine: list[QuarantineRecord] = []
    observed: set[str] = set()
    identical = 0
    conflicting = 0
    deleted = 0
    malformed = 0
    breakdown: dict[str, int] = {}

    for row in rows:
        game_id = _canonical_optional_game_id(row.get("game_id"))
        if game_id is not None:
            observed.add(game_id)
        mapped = map_play_row(row, source=source, received_at_utc=received_at_utc)
        if isinstance(mapped, MappingError):
            malformed += 1
            record = quarantine_mapping_error(mapped, row, ingestion_run_id=run_id)
            quarantine.append(record)
            _increment(breakdown, record.reason_code)
            continue
        if _is_deleted(mapped):
            deleted += 1
            record = quarantine_event(
                mapped,
                row,
                reason_code="deleted_event",
                reason_detail="source marked the event deleted",
                ingestion_run_id=run_id,
            )
            quarantine.append(record)
            _increment(breakdown, record.reason_code)
            continue
        key = canonical_event_key(
            mapped.source,
            mapped.external_game_id,
            mapped.external_event_id,
            mapped.revision,
        )
        previous = accepted_by_key.get(key)
        if previous is None:
            accepted.append(mapped)
            accepted_by_key[key] = mapped
            continue
        if previous.raw_record_hash == mapped.raw_record_hash:
            identical += 1
            continue
        conflicting += 1
        record = quarantine_event(
            mapped,
            row,
            reason_code="conflicting_duplicate",
            reason_detail="same identity with a different payload hash",
            ingestion_run_id=run_id,
        )
        quarantine.append(record)
        _increment(breakdown, record.reason_code)

    observed.update(event.external_game_id for event in accepted)
    accepted_games = tuple(sorted({event.external_game_id for event in accepted}))
    return ProcessingResult(
        accepted_events=tuple(accepted),
        quarantine_records=tuple(quarantine),
        observed_game_ids=tuple(sorted(observed)),
        games_with_accepted_events=accepted_games,
        input_row_count=len(rows),
        accepted_event_count=len(accepted),
        identical_duplicate_count=identical,
        conflicting_duplicate_count=conflicting,
        deleted_event_count=deleted,
        malformed_row_count=malformed,
        quarantine_record_count=len(quarantine),
        error_breakdown=dict(sorted(breakdown.items())),
    )


def load_play_dataset(path: Path) -> PlayDataset:
    source = Path(path)
    if source.suffix == ".parquet":
        try:
            frame = pl.read_parquet(source)
        except Exception as exc:
            raise ProcessingError(f"unreadable play dataset: {source}") from exc
        rows = tuple(dict(row) for row in frame.to_dicts())
        return PlayDataset(columns=tuple(frame.columns), rows=rows)
    if source.suffix == ".csv":
        with source.open(newline="") as handle:
            reader = csv.DictReader(handle)
            columns = tuple(reader.fieldnames or ())
            rows = tuple(dict(row) for row in reader)
        if not columns:
            raise ProcessingError("dataset schema is required when no rows are present")
        return PlayDataset(columns=columns, rows=rows)
    raise ProcessingError(f"unsupported play dataset: {source}")


def _dataset_columns(
    rows: Sequence[Mapping[str, object]], columns: Sequence[str] | None
) -> tuple[str, ...]:
    if columns is not None:
        return tuple(columns)
    if not rows:
        raise ProcessingError("dataset schema is required when no rows are present")
    discovered: set[str] = set()
    for row in rows:
        discovered.update(str(key) for key in row)
    return tuple(sorted(discovered))


def _is_deleted(event: CanonicalEvent) -> bool:
    return event.extension is not None and event.extension.get("play_deleted") is True


def _increment(breakdown: dict[str, int], reason_code: str) -> None:
    breakdown[reason_code] = breakdown.get(reason_code, 0) + 1


def _normalize_run_id(ingestion_run_id: object) -> str:
    if not isinstance(ingestion_run_id, str):
        raise ProcessingError("ingestion_run_id must be a non-blank string")
    try:
        return normalize_required_identity(ingestion_run_id)
    except ValueError as exc:
        raise ProcessingError("ingestion_run_id must be a non-blank string") from exc


def _canonical_optional_game_id(value: object) -> str | None:
    if not isinstance(value, str):
        return None
    return normalize_optional_identity(value)

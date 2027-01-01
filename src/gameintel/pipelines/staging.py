from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from datetime import datetime
from pathlib import Path
from typing import Any

import polars as pl
from pydantic import ValidationError

from gameintel.domain import CanonicalEvent, QuarantineRecord, canonical_event_key
from gameintel.pipelines.acquire_errors import AcquisitionError
from gameintel.pipelines.hashing import sha256_file
from gameintel.pipelines.ingest_errors import IngestionError
from gameintel.pipelines.paths import (
    prepare_writable_file,
    require_within_data_root,
    require_writable_destination,
)
from gameintel.pipelines.process import ProcessingResult
from gameintel.pipelines.reconcile import ReconciliationResult

EVENT_COLUMNS = (
    "event_id",
    "source",
    "external_game_id",
    "external_event_id",
    "revision",
    "sport_id",
    "league_id",
    "sequence",
    "period",
    "clock",
    "event_time_utc",
    "event_type",
    "actor_id",
    "team_id",
    "score_home_after",
    "score_away_after",
    "received_at_utc",
    "raw_record_hash",
    "extension",
)
EVENT_SCHEMA: dict[str, Any] = {
    "event_id": pl.Utf8,
    "source": pl.Utf8,
    "external_game_id": pl.Utf8,
    "external_event_id": pl.Utf8,
    "revision": pl.Int64,
    "sport_id": pl.Utf8,
    "league_id": pl.Utf8,
    "sequence": pl.Int64,
    "period": pl.Int64,
    "clock": pl.Utf8,
    "event_time_utc": pl.Datetime(time_unit="us", time_zone="UTC"),
    "event_type": pl.Utf8,
    "actor_id": pl.Utf8,
    "team_id": pl.Utf8,
    "score_home_after": pl.Int64,
    "score_away_after": pl.Int64,
    "received_at_utc": pl.Datetime(time_unit="us", time_zone="UTC"),
    "raw_record_hash": pl.Utf8,
    "extension": pl.Utf8,
}
CONTENT_FILES = (
    "events.parquet",
    "quarantine.jsonl",
    "quality.json",
    "reconciliation.json",
)
STAGED_FILES = CONTENT_FILES + ("output_manifest.json",)


def wrap_path_error(exc: AcquisitionError) -> IngestionError:
    return IngestionError(str(exc).replace("acquisition path", "ingestion path"))


def require_ingest_writable(path: Path, data_dir: Path) -> None:
    try:
        require_writable_destination(path, data_dir)
    except AcquisitionError as exc:
        raise wrap_path_error(exc) from exc


def require_ingest_within_root(path: Path, data_dir: Path) -> Path:
    try:
        return require_within_data_root(path, data_dir)
    except AcquisitionError as exc:
        raise wrap_path_error(exc) from exc


def prepare_ingest_file(path: Path, data_dir: Path) -> None:
    try:
        prepare_writable_file(path, data_dir)
    except AcquisitionError as exc:
        raise wrap_path_error(exc) from exc


def staging_root(data_dir: Path) -> Path:
    return data_dir / "staging"


def staging_dir(data_dir: Path, ingestion_run_id: str) -> Path:
    return staging_root(data_dir) / ingestion_run_id


def season_root(data_dir: Path, season: int) -> Path:
    return data_dir / "curated" / "nfl" / f"season={season}"


def snapshots_dir(data_dir: Path, season: int) -> Path:
    return season_root(data_dir, season) / "snapshots"


def snapshot_dir(data_dir: Path, season: int, ingestion_id: str) -> Path:
    return snapshots_dir(data_dir, season) / ingestion_id


def current_pointer_path(data_dir: Path, season: int) -> Path:
    return season_root(data_dir, season) / "CURRENT.json"


def run_report_path(data_dir: Path, ingestion_run_id: str) -> Path:
    return data_dir / "manifests" / "runs" / f"{ingestion_run_id}.json"


def protected_roots(data_dir: Path) -> tuple[Path, ...]:
    return (
        data_dir / "raw",
        data_dir / "curated",
        data_dir / "manifests",
        data_dir / "quarantine",
    )


def ensure_safe_staging_directory(data_dir: Path, ingestion_run_id: str) -> Path:
    root = staging_root(data_dir)
    destination = staging_dir(data_dir, ingestion_run_id)
    require_ingest_writable(destination / "events.parquet", data_dir)
    _reject_protected_alias(root, data_dir)
    if destination.exists() or destination.is_symlink():
        raise IngestionError(
            f"staging collision: ingestion_run_id already exists: {ingestion_run_id}"
        )
    try:
        destination.mkdir(parents=True, exist_ok=False)
    except OSError as exc:
        raise IngestionError("staging directory could not be created") from exc
    resolved = require_ingest_within_root(destination, data_dir)
    _reject_protected_alias(resolved, data_dir)
    expected = require_ingest_within_root(root, data_dir) / ingestion_run_id
    if resolved != expected.resolve():
        raise IngestionError("staging path aliases a protected directory")
    return destination


def _reject_protected_alias(path: Path, data_dir: Path) -> None:
    try:
        resolved = path.resolve()
        root = data_dir.resolve()
    except OSError as exc:
        raise IngestionError(f"ingestion path is not usable: {path}") from exc
    if not resolved.is_relative_to(root):
        raise IngestionError(f"ingestion path escapes the data root: {path}")
    for protected in protected_roots(data_dir):
        try:
            protected_resolved = protected.resolve()
        except OSError:
            continue
        if resolved == protected_resolved or resolved.is_relative_to(
            protected_resolved
        ):
            raise IngestionError("staging path aliases a protected directory")


def write_events(
    path: Path, events: Sequence[CanonicalEvent], *, data_dir: Path
) -> None:
    prepare_ingest_file(path, data_dir)
    rows = [_event_row(event) for event in events]
    frame = (
        pl.DataFrame(rows, schema=EVENT_SCHEMA)
        if rows
        else pl.DataFrame(schema=EVENT_SCHEMA)
    )
    try:
        frame.write_parquet(path)
    except Exception as exc:
        raise IngestionError("failed to write staged events") from exc


def write_quarantine(
    path: Path, records: Sequence[QuarantineRecord], *, data_dir: Path
) -> None:
    prepare_ingest_file(path, data_dir)
    try:
        with path.open("w", encoding="utf-8") as handle:
            for record in records:
                handle.write(record.model_dump_json() + "\n")
    except OSError as exc:
        raise IngestionError("failed to write staged quarantine records") from exc


def write_json(path: Path, payload: Mapping[str, Any], *, data_dir: Path) -> None:
    prepare_ingest_file(path, data_dir)
    try:
        path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n")
    except OSError as exc:
        raise IngestionError(f"failed to write {path.name}") from exc


def write_output_manifest(
    path: Path, payload: Mapping[str, Any], *, data_dir: Path
) -> None:
    write_json(path, payload, data_dir=data_dir)


def write_staged_outputs(
    directory: Path,
    *,
    processed: ProcessingResult,
    reconciliation: ReconciliationResult,
    manifest: Mapping[str, Any],
    data_dir: Path,
) -> dict[str, Any]:
    write_events(
        directory / "events.parquet", processed.accepted_events, data_dir=data_dir
    )
    write_quarantine(
        directory / "quarantine.jsonl",
        processed.quarantine_records,
        data_dir=data_dir,
    )
    quality = quality_payload(processed)
    write_json(directory / "quality.json", quality, data_dir=data_dir)
    write_json(
        directory / "reconciliation.json",
        reconciliation_payload(reconciliation),
        data_dir=data_dir,
    )
    files = {name: file_integrity(directory / name) for name in CONTENT_FILES}
    complete_manifest = dict(manifest)
    complete_manifest["files"] = files
    complete_manifest["accepted_event_count"] = processed.accepted_event_count
    complete_manifest["quarantine_record_count"] = processed.quarantine_record_count
    write_output_manifest(
        directory / "output_manifest.json", complete_manifest, data_dir=data_dir
    )
    return complete_manifest


def quality_payload(processed: ProcessingResult) -> dict[str, Any]:
    return {
        "accepted_event_count": processed.accepted_event_count,
        "conflicting_duplicate_count": processed.conflicting_duplicate_count,
        "deleted_event_count": processed.deleted_event_count,
        "error_breakdown": dict(processed.error_breakdown),
        "games_with_accepted_events": list(processed.games_with_accepted_events),
        "identical_duplicate_count": processed.identical_duplicate_count,
        "input_row_count": processed.input_row_count,
        "malformed_row_count": processed.malformed_row_count,
        "observed_game_ids": list(processed.observed_game_ids),
        "quarantine_record_count": processed.quarantine_record_count,
    }


def reconciliation_payload(result: ReconciliationResult) -> dict[str, Any]:
    return {
        "games": [
            {
                "derived_away_score": game.derived_away_score,
                "derived_home_score": game.derived_home_score,
                "expected_away_score": game.expected_away_score,
                "expected_home_score": game.expected_home_score,
                "external_game_id": game.external_game_id,
                "outcome": game.outcome,
            }
            for game in result.games
        ],
        "matched_game_count": result.matched_game_count,
        "skipped_unfinished_count": result.skipped_unfinished_count,
        "status": result.status,
    }


def file_integrity(path: Path) -> dict[str, Any]:
    try:
        digest, byte_size = sha256_file(path)
    except OSError as exc:
        raise IngestionError(f"staged file is unreadable: {path.name}") from exc
    payload: dict[str, Any] = {"byte_size": byte_size, "sha256": digest}
    if path.suffix == ".parquet":
        payload["row_count"] = read_events(path).__len__()
    elif path.suffix == ".jsonl":
        payload["row_count"] = len(read_quarantine(path))
    return payload


def read_events(path: Path) -> tuple[CanonicalEvent, ...]:
    try:
        frame = pl.read_parquet(path)
    except Exception as exc:
        raise IngestionError(f"unreadable parquet file: {path}") from exc
    missing = [column for column in EVENT_COLUMNS if column not in frame.columns]
    if missing:
        raise IngestionError(
            "canonical parquet schema is missing columns: " + ", ".join(missing)
        )
    events: list[CanonicalEvent] = []
    for row in frame.select(list(EVENT_COLUMNS)).to_dicts():
        payload = dict(row)
        extension = payload.get("extension")
        if isinstance(extension, str):
            try:
                payload["extension"] = json.loads(extension)
            except json.JSONDecodeError as exc:
                raise IngestionError("canonical extension is not valid JSON") from exc
        try:
            events.append(CanonicalEvent.model_validate(payload))
        except ValidationError as exc:
            raise IngestionError(
                "canonical parquet row failed domain validation"
            ) from exc
    return tuple(events)


def read_quarantine(path: Path) -> tuple[QuarantineRecord, ...]:
    if not path.is_file():
        raise IngestionError("quarantine output is missing")
    try:
        text = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise IngestionError("quarantine output is unreadable") from exc
    if text == "":
        return ()
    records: list[QuarantineRecord] = []
    for line in text.splitlines():
        if not line.strip():
            raise IngestionError("quarantine output contains a blank record")
        try:
            records.append(QuarantineRecord.model_validate_json(line))
        except ValidationError as exc:
            raise IngestionError("quarantine record failed domain validation") from exc
    return tuple(records)


def read_json(path: Path) -> dict[str, Any]:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise IngestionError(f"unreadable JSON output: {path.name}") from exc
    if not isinstance(payload, dict):
        raise IngestionError(f"JSON output must be an object: {path.name}")
    return payload


def validate_accounting(quality: Mapping[str, Any]) -> None:
    try:
        input_rows = int(quality["input_row_count"])
        accepted = int(quality["accepted_event_count"])
        identical = int(quality["identical_duplicate_count"])
        conflicting = int(quality["conflicting_duplicate_count"])
        deleted = int(quality["deleted_event_count"])
        malformed = int(quality["malformed_row_count"])
        quarantined = int(quality["quarantine_record_count"])
    except (KeyError, TypeError, ValueError) as exc:
        raise IngestionError("quality statistics are incomplete") from exc
    if input_rows != accepted + identical + conflicting + deleted + malformed:
        raise IngestionError("accounting invariant failed for input rows")
    if quarantined != conflicting + deleted + malformed:
        raise IngestionError("accounting invariant failed for quarantine records")


def validate_staged_outputs(
    directory: Path,
    *,
    processed: ProcessingResult | None,
    ingestion_id: str,
    pbp_sha256: str,
    expected_sha256: str,
    schema_version: str,
    transform_version: str,
    season: int,
    coverage: str,
    scoped_game_ids: tuple[str, ...] | None,
) -> dict[str, Any]:
    for name in STAGED_FILES:
        path = directory / name
        if not path.is_file() or path.is_symlink():
            raise IngestionError(f"staged output is missing: {name}")
    events = read_events(directory / "events.parquet")
    quarantine = read_quarantine(directory / "quarantine.jsonl")
    quality = read_json(directory / "quality.json")
    reconciliation = read_json(directory / "reconciliation.json")
    manifest = read_json(directory / "output_manifest.json")
    validate_accounting(quality)
    identities = [
        canonical_event_key(
            event.source,
            event.external_game_id,
            event.external_event_id,
            event.revision,
        )
        for event in events
    ]
    if len(identities) != len(set(identities)):
        raise IngestionError("canonical event identities are not unique")
    if quality["accepted_event_count"] != len(events):
        raise IngestionError("accepted event count does not match parquet rows")
    if quality["quarantine_record_count"] != len(quarantine):
        raise IngestionError("quarantine count does not match durable records")
    if processed is not None:
        if len(events) != processed.accepted_event_count:
            raise IngestionError("staged events do not match processing results")
        if len(quarantine) != processed.quarantine_record_count:
            raise IngestionError("staged quarantine does not match processing results")
        if [event.model_dump() for event in events] != [
            event.model_dump() for event in processed.accepted_events
        ]:
            raise IngestionError("canonical parquet round-trip changed event values")
    if reconciliation.get("status") != "passed":
        raise IngestionError("reconciliation status is not passed")
    expected_scope = list(scoped_game_ids) if scoped_game_ids is not None else None
    checks = {
        "ingestion_id": ingestion_id,
        "pbp_sha256": pbp_sha256,
        "expected_sha256": expected_sha256,
        "schema_version": schema_version,
        "transform_version": transform_version,
        "season": season,
        "coverage": coverage,
        "scoped_game_ids": expected_scope,
        "accepted_event_count": len(events),
        "quarantine_record_count": len(quarantine),
        "reconciliation_status": "passed",
    }
    for key, value in checks.items():
        if manifest.get(key) != value:
            raise IngestionError(f"output manifest is inconsistent: {key}")
    files = manifest.get("files")
    if not isinstance(files, dict):
        raise IngestionError("output manifest is missing file integrity metadata")
    for name in CONTENT_FILES:
        recorded = files.get(name)
        if not isinstance(recorded, dict):
            raise IngestionError(f"output manifest is missing checksum for {name}")
        actual = file_integrity(directory / name)
        if recorded.get("sha256") != actual["sha256"]:
            raise IngestionError(f"staged checksum mismatch: {name}")
        if recorded.get("byte_size") != actual["byte_size"]:
            raise IngestionError(f"staged byte size mismatch: {name}")
        if name in {"events.parquet", "quarantine.jsonl"}:
            if "row_count" not in recorded:
                raise IngestionError(f"output manifest is missing row count for {name}")
            if recorded.get("row_count") != actual.get("row_count"):
                raise IngestionError(f"staged row count mismatch: {name}")
    file_integrity(directory / "output_manifest.json")
    return manifest


def _event_row(event: CanonicalEvent) -> dict[str, Any]:
    payload = event.model_dump()
    extension = payload.get("extension")
    payload["extension"] = (
        json.dumps(extension, sort_keys=True, separators=(",", ":"))
        if extension is not None
        else None
    )
    payload["event_time_utc"] = _as_utc(payload.get("event_time_utc"))
    payload["received_at_utc"] = _as_utc(payload.get("received_at_utc"))
    return payload


def _as_utc(value: object) -> datetime | None:
    if value is None:
        return None
    if not isinstance(value, datetime):
        raise IngestionError("canonical timestamp must be a datetime")
    return value

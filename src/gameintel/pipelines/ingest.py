from __future__ import annotations

import shutil
from collections.abc import Collection
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

from gameintel.domain import (
    SCHEMA_VERSION,
    TRANSFORM_VERSION,
    CanonicalEvent,
    QuarantineRecord,
    SourceManifest,
)
from gameintel.domain.keys import normalize_required_identity
from gameintel.pipelines import publish, staging
from gameintel.pipelines.acquire_errors import AcquisitionError
from gameintel.pipelines.hashing import sha256_file
from gameintel.pipelines.identity import (
    ingestion_identity,
    normalize_coverage_config,
    normalize_ingestion_run_id,
)
from gameintel.pipelines.ingest_errors import IngestionError
from gameintel.pipelines.parquet import inspect_parquet
from gameintel.pipelines.paths import (
    current_manifest_path,
    pbp_filename,
    pbp_logical_dir,
    resolve_data_dir,
    schedules_logical_dir,
    snapshot_path,
)
from gameintel.pipelines.process import load_play_dataset, process_nfl_plays
from gameintel.pipelines.process_errors import ProcessingError
from gameintel.pipelines.reconcile import load_expected_results, reconcile_final_scores

NFLVERSE_SOURCE = "nflverse"


@dataclass(frozen=True)
class IngestionResult:
    ingestion_id: str
    ingestion_run_id: str
    season: int
    snapshot_path: Path
    current_pointer_path: Path
    reused_snapshot: bool
    accepted_event_count: int
    quarantine_record_count: int
    reconciliation_status: str


@dataclass(frozen=True)
class PublishedSnapshot:
    ingestion_id: str
    season: int
    snapshot_path: Path
    accepted_events: tuple[CanonicalEvent, ...]
    quarantine_records: tuple[QuarantineRecord, ...]
    quality: dict[str, Any]
    reconciliation: dict[str, Any]
    output_manifest: dict[str, Any]
    current_pointer: dict[str, Any]


def load_current_source_manifest(
    *,
    data_dir: Path | None = None,
    source: str = NFLVERSE_SOURCE,
    dataset: str,
    season: int | None = None,
) -> SourceManifest:
    root = resolve_data_dir(data_dir)
    if source != NFLVERSE_SOURCE:
        raise IngestionError("source must be nflverse")
    if dataset not in {"pbp", "schedules"}:
        raise IngestionError("dataset must be pbp or schedules")
    if dataset == "pbp":
        if season is None:
            raise IngestionError("play-by-play season is required")
        requested_season: int | None = _normalize_season(season)
    else:
        if season is not None:
            raise IngestionError("schedules manifests are not season-scoped")
        requested_season = None
    path = current_manifest_path(root, dataset, requested_season)
    if path.is_symlink() or not path.is_file():
        raise IngestionError(f"current {dataset} source manifest is missing")
    try:
        manifest = SourceManifest.model_validate_json(path.read_text())
    except (OSError, UnicodeDecodeError, ValueError) as exc:
        raise IngestionError(f"current {dataset} source manifest is malformed") from exc
    _verify_input_manifest(
        manifest,
        data_dir=root,
        dataset=dataset,
        season=requested_season,
    )
    return manifest


def ingest_nfl_snapshot(
    *,
    pbp_manifest: SourceManifest,
    expected_manifest: SourceManifest,
    data_dir: Path | None = None,
    season: int = 2024,
    coverage: str = "full_season",
    scoped_game_ids: Collection[str] | None = None,
    ingestion_run_id: str,
    received_at_utc: datetime,
    transform_version: str = TRANSFORM_VERSION,
) -> IngestionResult:
    root = resolve_data_dir(data_dir)
    run_id = normalize_ingestion_run_id(ingestion_run_id)
    requested_season = _normalize_season(season)
    version = _normalize_transform_version(transform_version)
    mode, scope = normalize_coverage_config(coverage, scoped_game_ids)
    _require_aware_timestamp(received_at_utc)

    pbp_path = _verify_input_manifest(
        pbp_manifest,
        data_dir=root,
        dataset="pbp",
        season=requested_season,
    )
    expected_path = _verify_input_manifest(
        expected_manifest,
        data_dir=root,
        dataset="schedules",
        season=None,
    )
    ingestion_id = ingestion_identity(
        pbp_sha256=pbp_manifest.sha256,
        expected_sha256=expected_manifest.sha256,
        schema_version=SCHEMA_VERSION,
        transform_version=version,
        source=NFLVERSE_SOURCE,
        season=requested_season,
        coverage=mode,
        scoped_game_ids=scope,
    )
    pointer_path = staging.current_pointer_path(root, requested_season)
    current = publish.load_current_pointer(root, requested_season)
    if current is not None and current.get("ingestion_id") == ingestion_id:
        verified = _load_verified_current_snapshot(root, requested_season)
        _require_pointer_matches_request(
            verified.current_pointer,
            ingestion_id=ingestion_id,
            season=requested_season,
            pbp_sha256=pbp_manifest.sha256,
            expected_sha256=expected_manifest.sha256,
            schema_version=SCHEMA_VERSION,
            transform_version=version,
            coverage=mode,
            scoped_game_ids=scope,
        )
        return _result_from_snapshot(
            verified.snapshot_path,
            ingestion_id=ingestion_id,
            ingestion_run_id=run_id,
            season=requested_season,
            pointer_path=pointer_path,
            reused=True,
        )

    existing = publish.existing_snapshot_state(root, requested_season, ingestion_id)
    if existing is not None:
        published = current is not None and current.get("ingestion_id") == ingestion_id
        snapshot_manifest = publish.verify_snapshot_directory(
            existing,
            data_dir=root,
            ingestion_id=ingestion_id,
            pbp_sha256=pbp_manifest.sha256,
            expected_sha256=expected_manifest.sha256,
            schema_version=SCHEMA_VERSION,
            transform_version=version,
            season=requested_season,
            coverage=mode,
            scoped_game_ids=scope,
            published=published,
        )
        publish.replace_current_pointer(
            pointer_path,
            publish.pointer_payload(
                ingestion_id=ingestion_id,
                season=requested_season,
                snapshot_relative=publish.relative_snapshot_path(
                    requested_season, ingestion_id
                ),
                schema_version=SCHEMA_VERSION,
                transform_version=version,
                pbp_sha256=pbp_manifest.sha256,
                expected_sha256=expected_manifest.sha256,
                coverage=mode,
                scoped_game_ids=scope,
            ),
            data_dir=root,
        )
        try:
            _write_run_report(
                root,
                run_id,
                {
                    "ingestion_id": ingestion_id,
                    "ingestion_run_id": run_id,
                    "published": True,
                    "reused_snapshot": True,
                    "season": requested_season,
                    "status": "success",
                },
            )
        except Exception:
            pass
        return IngestionResult(
            ingestion_id=ingestion_id,
            ingestion_run_id=run_id,
            season=requested_season,
            snapshot_path=existing,
            current_pointer_path=pointer_path,
            reused_snapshot=True,
            accepted_event_count=int(snapshot_manifest["accepted_event_count"]),
            quarantine_record_count=int(snapshot_manifest["quarantine_record_count"]),
            reconciliation_status="passed",
        )

    staging_directory: Path | None = None
    committed = False
    try:
        dataset = load_play_dataset(pbp_path)
        processed = process_nfl_plays(
            dataset.rows,
            columns=dataset.columns,
            source=pbp_manifest.source,
            ingestion_run_id=run_id,
            received_at_utc=received_at_utc,
        )
        expected_results = load_expected_results(expected_path, season=requested_season)
        reconciliation = reconcile_final_scores(
            processed,
            expected_results,
            coverage=mode,
            season=requested_season,
            scoped_game_ids=scope,
        )
        if reconciliation.status != "passed":
            raise IngestionError(
                f"reconciliation status is {reconciliation.status}; "
                "failed or unverified runs are not published"
            )

        staging_directory = staging.ensure_safe_staging_directory(root, run_id)
        manifest_seed = {
            "coverage": mode,
            "expected_local_path": str(expected_path),
            "expected_sha256": expected_manifest.sha256,
            "ingestion_id": ingestion_id,
            "ingestion_run_id": run_id,
            "pbp_local_path": str(pbp_path),
            "pbp_sha256": pbp_manifest.sha256,
            "processing_configuration": {
                "coverage": mode,
                "scoped_game_ids": list(scope) if scope is not None else None,
                "season": requested_season,
                "source": NFLVERSE_SOURCE,
            },
            "received_at_utc": received_at_utc.isoformat(),
            "reconciliation_status": reconciliation.status,
            "schema_version": SCHEMA_VERSION,
            "scoped_game_ids": list(scope) if scope is not None else None,
            "season": requested_season,
            "source": NFLVERSE_SOURCE,
            "transform_version": version,
        }
        staging.write_staged_outputs(
            staging_directory,
            processed=processed,
            reconciliation=reconciliation,
            manifest=manifest_seed,
            data_dir=root,
        )
        staging.validate_staged_outputs(
            staging_directory,
            processed=processed,
            ingestion_id=ingestion_id,
            pbp_sha256=pbp_manifest.sha256,
            expected_sha256=expected_manifest.sha256,
            schema_version=SCHEMA_VERSION,
            transform_version=version,
            season=requested_season,
            coverage=mode,
            scoped_game_ids=scope,
        )
        destination = staging.snapshot_dir(root, requested_season, ingestion_id)
        publish.publish_snapshot_directory(
            staging_directory,
            destination,
            data_dir=root,
            ingestion_run_id=run_id,
        )
        publish.verify_snapshot_directory(
            destination,
            data_dir=root,
            ingestion_id=ingestion_id,
            pbp_sha256=pbp_manifest.sha256,
            expected_sha256=expected_manifest.sha256,
            schema_version=SCHEMA_VERSION,
            transform_version=version,
            season=requested_season,
            coverage=mode,
            scoped_game_ids=scope,
            published=False,
        )
        publish.replace_current_pointer(
            pointer_path,
            publish.pointer_payload(
                ingestion_id=ingestion_id,
                season=requested_season,
                snapshot_relative=publish.relative_snapshot_path(
                    requested_season, ingestion_id
                ),
                schema_version=SCHEMA_VERSION,
                transform_version=version,
                pbp_sha256=pbp_manifest.sha256,
                expected_sha256=expected_manifest.sha256,
                coverage=mode,
                scoped_game_ids=scope,
            ),
            data_dir=root,
        )
        committed = True
        try:
            cleanup_after_publication(staging_directory, data_dir=root)
            _write_run_report(
                root,
                run_id,
                {
                    "accepted_event_count": processed.accepted_event_count,
                    "ingestion_id": ingestion_id,
                    "ingestion_run_id": run_id,
                    "published": True,
                    "quarantine_record_count": processed.quarantine_record_count,
                    "reconciliation_status": reconciliation.status,
                    "reused_snapshot": False,
                    "season": requested_season,
                    "status": "success",
                },
            )
        except Exception:
            pass
        return IngestionResult(
            ingestion_id=ingestion_id,
            ingestion_run_id=run_id,
            season=requested_season,
            snapshot_path=destination,
            current_pointer_path=pointer_path,
            reused_snapshot=False,
            accepted_event_count=processed.accepted_event_count,
            quarantine_record_count=processed.quarantine_record_count,
            reconciliation_status=reconciliation.status,
        )
    except IngestionError as exc:
        if not committed:
            _write_failed_report(root, run_id, requested_season, str(exc))
        raise
    except (ProcessingError, AcquisitionError, OSError) as exc:
        error = IngestionError(str(exc))
        if not committed:
            _write_failed_report(root, run_id, requested_season, str(error))
        raise error from exc


def load_current_nfl_snapshot(
    *, data_dir: Path | None = None, season: int = 2024
) -> PublishedSnapshot:
    root = resolve_data_dir(data_dir)
    requested_season = _normalize_season(season)
    return _load_verified_current_snapshot(root, requested_season)


def cleanup_after_publication(staging_directory: Path, *, data_dir: Path) -> None:
    staging.require_ingest_writable(staging_directory / "events.parquet", data_dir)
    resolved = staging.require_ingest_within_root(staging_directory, data_dir)
    staging_root = staging.require_ingest_within_root(
        staging.staging_root(data_dir), data_dir
    )
    if not resolved.is_relative_to(staging_root):
        raise IngestionError("refusing to clean a staging path outside staging")
    if resolved.exists() and resolved.is_dir() and not resolved.is_symlink():
        shutil.rmtree(resolved)


def _load_verified_current_snapshot(data_dir: Path, season: int) -> PublishedSnapshot:
    current = publish.load_current_pointer(data_dir, season)
    if current is None:
        raise IngestionError("no published snapshot is available for this season")
    pointer = _require_pointer_metadata(current, season=season)
    snapshot = _resolve_pointer_snapshot(data_dir, pointer)
    try:
        manifest = publish.verify_snapshot_directory(
            snapshot,
            data_dir=data_dir,
            ingestion_id=pointer["ingestion_id"],
            pbp_sha256=pointer["pbp_sha256"],
            expected_sha256=pointer["expected_sha256"],
            schema_version=pointer["schema_version"],
            transform_version=pointer["transform_version"],
            season=pointer["season"],
            coverage=pointer["coverage"],
            scoped_game_ids=pointer["scoped_game_ids"],
            published=True,
        )
    except IngestionError as exc:
        raise IngestionError(
            f"current snapshot pointer is inconsistent: {exc}"
        ) from exc
    _require_pointer_matches_manifest(pointer, manifest)
    return PublishedSnapshot(
        ingestion_id=pointer["ingestion_id"],
        season=season,
        snapshot_path=snapshot,
        accepted_events=staging.read_events(snapshot / "events.parquet"),
        quarantine_records=staging.read_quarantine(snapshot / "quarantine.jsonl"),
        quality=staging.read_json(snapshot / "quality.json"),
        reconciliation=staging.read_json(snapshot / "reconciliation.json"),
        output_manifest=manifest,
        current_pointer=current,
    )


def _require_pointer_metadata(
    current: dict[str, Any], *, season: int
) -> dict[str, Any]:
    ingestion_id = current.get("ingestion_id")
    snapshot_path = current.get("snapshot_path")
    pbp_sha256 = current.get("pbp_sha256")
    expected_sha256 = current.get("expected_sha256")
    schema_version = current.get("schema_version")
    transform_version = current.get("transform_version")
    coverage = current.get("coverage")
    pointer_season = current.get("season")
    scoped = current.get("scoped_game_ids")
    if not isinstance(ingestion_id, str) or not ingestion_id:
        raise IngestionError("current snapshot pointer is missing ingestion_id")
    if not isinstance(snapshot_path, str) or not snapshot_path:
        raise IngestionError("current snapshot pointer is missing snapshot_path")
    if not isinstance(pbp_sha256, str) or not pbp_sha256:
        raise IngestionError("current snapshot pointer is missing pbp_sha256")
    if not isinstance(expected_sha256, str) or not expected_sha256:
        raise IngestionError("current snapshot pointer is missing expected_sha256")
    if not isinstance(schema_version, str) or not schema_version:
        raise IngestionError("current snapshot pointer is missing schema_version")
    if not isinstance(transform_version, str) or not transform_version:
        raise IngestionError("current snapshot pointer is missing transform_version")
    if coverage not in {"full_season", "partial"}:
        raise IngestionError("current snapshot pointer has invalid coverage")
    if pointer_season != season:
        raise IngestionError("current snapshot pointer season does not match")
    if scoped is None:
        scoped_ids = None
    elif isinstance(scoped, list) and all(isinstance(item, str) for item in scoped):
        scoped_ids = tuple(scoped)
    else:
        raise IngestionError("current snapshot pointer has invalid scoped_game_ids")
    return {
        "coverage": coverage,
        "expected_sha256": expected_sha256,
        "ingestion_id": ingestion_id,
        "pbp_sha256": pbp_sha256,
        "schema_version": schema_version,
        "scoped_game_ids": scoped_ids,
        "season": pointer_season,
        "snapshot_path": snapshot_path,
        "transform_version": transform_version,
    }


def _resolve_pointer_snapshot(data_dir: Path, pointer: dict[str, Any]) -> Path:
    snapshot = staging.require_ingest_within_root(
        data_dir / pointer["snapshot_path"], data_dir
    )
    expected = staging.snapshot_dir(
        data_dir, pointer["season"], pointer["ingestion_id"]
    )
    if snapshot != expected.resolve():
        raise IngestionError(
            "current snapshot pointer does not match the season snapshot"
        )
    expected_relative = publish.relative_snapshot_path(
        pointer["season"], pointer["ingestion_id"]
    )
    if pointer["snapshot_path"] != expected_relative:
        raise IngestionError(
            "current snapshot pointer does not match the season snapshot"
        )
    return snapshot


def _require_pointer_matches_manifest(
    pointer: dict[str, Any], manifest: dict[str, Any]
) -> None:
    expected_scope = (
        list(pointer["scoped_game_ids"])
        if pointer["scoped_game_ids"] is not None
        else None
    )
    checks = {
        "ingestion_id": pointer["ingestion_id"],
        "season": pointer["season"],
        "pbp_sha256": pointer["pbp_sha256"],
        "expected_sha256": pointer["expected_sha256"],
        "schema_version": pointer["schema_version"],
        "transform_version": pointer["transform_version"],
        "coverage": pointer["coverage"],
        "scoped_game_ids": expected_scope,
    }
    for key, value in checks.items():
        if manifest.get(key) != value:
            raise IngestionError(
                "current snapshot pointer is inconsistent with the "
                f"output manifest: {key}"
            )


def _require_pointer_matches_request(
    current: dict[str, Any],
    *,
    ingestion_id: str,
    season: int,
    pbp_sha256: str,
    expected_sha256: str,
    schema_version: str,
    transform_version: str,
    coverage: str,
    scoped_game_ids: tuple[str, ...] | None,
) -> None:
    pointer = _require_pointer_metadata(current, season=season)
    expected_scope = list(scoped_game_ids) if scoped_game_ids is not None else None
    actual_scope = (
        list(pointer["scoped_game_ids"])
        if pointer["scoped_game_ids"] is not None
        else None
    )
    checks = {
        "ingestion_id": ingestion_id,
        "season": season,
        "pbp_sha256": pbp_sha256,
        "expected_sha256": expected_sha256,
        "schema_version": schema_version,
        "transform_version": transform_version,
        "coverage": coverage,
        "scoped_game_ids": expected_scope,
        "snapshot_path": publish.relative_snapshot_path(season, ingestion_id),
    }
    actual = {
        "ingestion_id": pointer["ingestion_id"],
        "season": pointer["season"],
        "pbp_sha256": pointer["pbp_sha256"],
        "expected_sha256": pointer["expected_sha256"],
        "schema_version": pointer["schema_version"],
        "transform_version": pointer["transform_version"],
        "coverage": pointer["coverage"],
        "scoped_game_ids": actual_scope,
        "snapshot_path": pointer["snapshot_path"],
    }
    for key, value in checks.items():
        if actual[key] != value:
            raise IngestionError(
                "current snapshot pointer is inconsistent with the requested "
                f"ingestion configuration: {key}"
            )


def _result_from_snapshot(
    snapshot: Path,
    *,
    ingestion_id: str,
    ingestion_run_id: str,
    season: int,
    pointer_path: Path,
    reused: bool,
) -> IngestionResult:
    quality = staging.read_json(snapshot / "quality.json")
    reconciliation = staging.read_json(snapshot / "reconciliation.json")
    return IngestionResult(
        ingestion_id=ingestion_id,
        ingestion_run_id=ingestion_run_id,
        season=season,
        snapshot_path=snapshot,
        current_pointer_path=pointer_path,
        reused_snapshot=reused,
        accepted_event_count=int(quality["accepted_event_count"]),
        quarantine_record_count=int(quality["quarantine_record_count"]),
        reconciliation_status=str(reconciliation["status"]),
    )


def _verify_input_manifest(
    manifest: SourceManifest,
    *,
    data_dir: Path,
    dataset: str,
    season: int | None,
) -> Path:
    if not isinstance(manifest, SourceManifest):
        raise IngestionError("input provenance must be a SourceManifest")
    if manifest.source != NFLVERSE_SOURCE:
        raise IngestionError(f"{dataset} source must be nflverse")
    if manifest.dataset != dataset:
        raise IngestionError(f"expected dataset {dataset}, received {manifest.dataset}")
    if manifest.season != season:
        raise IngestionError(f"{dataset} season does not match the requested input")
    if manifest.schema_version != SCHEMA_VERSION:
        raise IngestionError(f"{dataset} schema version is not {SCHEMA_VERSION}")
    if dataset == "pbp":
        if season is None:
            raise IngestionError("play-by-play season is required")
        expected = snapshot_path(
            pbp_logical_dir(data_dir, season),
            manifest.sha256,
            pbp_filename(season),
        )
    else:
        expected = snapshot_path(
            schedules_logical_dir(data_dir),
            manifest.sha256,
            "games.parquet",
        )
    recorded = Path(manifest.local_path)
    _require_regular_snapshot_file(recorded, dataset=dataset, label="recorded")
    _require_regular_snapshot_file(expected, dataset=dataset, label="expected")
    try:
        resolved = recorded.resolve()
        expected_resolved = expected.resolve()
    except OSError as exc:
        raise IngestionError(f"{dataset} snapshot path is not usable") from exc
    staging.require_ingest_within_root(resolved, data_dir)
    staging.require_ingest_within_root(expected_resolved, data_dir)
    if resolved != expected_resolved:
        raise IngestionError(
            f"{dataset} snapshot path does not match the expected checksum path"
        )
    if not resolved.is_file() or resolved.is_symlink():
        raise IngestionError(f"{dataset} snapshot must be a regular file")
    try:
        digest, byte_size = sha256_file(resolved)
        row_count = inspect_parquet(resolved)
    except (OSError, AcquisitionError) as exc:
        raise IngestionError(f"{dataset} snapshot integrity check failed") from exc
    if digest != manifest.sha256:
        raise IngestionError(f"{dataset} checksum does not match the source manifest")
    if byte_size != manifest.byte_size:
        raise IngestionError(f"{dataset} byte size does not match the source manifest")
    if manifest.row_count is None:
        raise IngestionError(f"{dataset} row count is required")
    if row_count != manifest.row_count:
        raise IngestionError(f"{dataset} row count does not match the source manifest")
    return resolved


def _write_run_report(data_dir: Path, run_id: str, payload: dict[str, Any]) -> None:
    path = staging.run_report_path(data_dir, run_id)
    staging.write_json(path, payload, data_dir=data_dir)


def _write_failed_report(data_dir: Path, run_id: str, season: int, detail: str) -> None:
    try:
        _write_run_report(
            data_dir,
            run_id,
            {
                "detail": detail,
                "ingestion_run_id": run_id,
                "published": False,
                "season": season,
                "status": "failed",
            },
        )
    except Exception:
        return


def _require_regular_snapshot_file(path: Path, *, dataset: str, label: str) -> None:
    if path.is_symlink():
        raise IngestionError(
            f"{dataset} {label} snapshot path must be a regular file, not a symlink"
        )
    if not path.is_file():
        raise IngestionError(f"{dataset} {label} snapshot must be a regular file")


def _normalize_season(season: object) -> int:
    if isinstance(season, bool) or not isinstance(season, int) or season < 1:
        raise IngestionError("season must be a positive integer")
    return season


def _normalize_transform_version(transform_version: object) -> str:
    if not isinstance(transform_version, str):
        raise IngestionError("transform_version must be a non-blank string")
    try:
        return normalize_required_identity(transform_version)
    except ValueError as exc:
        raise IngestionError("transform_version must be a non-blank string") from exc


def _require_aware_timestamp(value: datetime) -> None:
    if value.tzinfo is None or value.tzinfo.utcoffset(value) is None:
        raise IngestionError("received_at_utc must be timezone-aware")

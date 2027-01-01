from __future__ import annotations

import json
import os
import shutil
from pathlib import Path
from typing import Any

from gameintel.pipelines.ingest_errors import IngestionError
from gameintel.pipelines.staging import (
    STAGED_FILES,
    current_pointer_path,
    prepare_ingest_file,
    read_json,
    require_ingest_within_root,
    require_ingest_writable,
    season_root,
    snapshot_dir,
    validate_staged_outputs,
)


def same_filesystem(left: Path, right: Path) -> bool:
    try:
        return left.stat().st_dev == right.stat().st_dev
    except OSError as exc:
        raise IngestionError("publication paths are not usable") from exc


def publish_snapshot_directory(
    staging: Path,
    destination: Path,
    *,
    data_dir: Path,
    ingestion_run_id: str,
) -> None:
    require_ingest_writable(destination / "events.parquet", data_dir)
    parent = destination.parent
    require_ingest_writable(parent / "CURRENT.placeholder", data_dir)
    try:
        parent.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        raise IngestionError("snapshot directory could not be created") from exc
    require_ingest_within_root(parent, data_dir)
    if destination.exists() or destination.is_symlink():
        raise IngestionError("refusing to overwrite an existing snapshot directory")
    temporary = parent / f".tmp-{ingestion_run_id}"
    if temporary.exists() or temporary.is_symlink():
        raise IngestionError("snapshot publication temporary path already exists")
    if not same_filesystem(staging, parent):
        raise IngestionError(
            "staging and curated publication must be on the same filesystem"
        )
    try:
        temporary.mkdir(parents=False, exist_ok=False)
        require_ingest_within_root(temporary, data_dir)
        for name in STAGED_FILES:
            source = staging / name
            target = temporary / name
            prepare_ingest_file(target, data_dir)
            shutil.copyfile(source, target)
        os.rename(temporary, destination)
    except IngestionError:
        _cleanup_temporary_snapshot(temporary, data_dir)
        raise
    except OSError as exc:
        _cleanup_temporary_snapshot(temporary, data_dir)
        raise IngestionError("atomic snapshot publication failed") from exc
    require_ingest_within_root(destination, data_dir)


def replace_current_pointer(
    path: Path, payload: dict[str, Any], *, data_dir: Path
) -> None:
    temporary = path.with_name(path.name + ".tmp")
    prepare_ingest_file(temporary, data_dir)
    require_ingest_writable(path, data_dir)
    try:
        temporary.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n")
        os.replace(temporary, path)
    except OSError as exc:
        if temporary.exists() or temporary.is_symlink():
            require_ingest_writable(temporary, data_dir)
            temporary.unlink()
        raise IngestionError("current snapshot pointer replacement failed") from exc


def load_current_pointer(data_dir: Path, season: int) -> dict[str, Any] | None:
    path = current_pointer_path(data_dir, season)
    require_ingest_writable(path, data_dir)
    if path.is_symlink():
        raise IngestionError(
            "current snapshot pointer must be a regular file, not a symlink"
        )
    if not path.exists():
        return None
    if not path.is_file() or path.is_symlink():
        raise IngestionError("current snapshot pointer must be a regular file")
    resolved = require_ingest_within_root(path, data_dir)
    expected_dir = require_ingest_within_root(season_root(data_dir, season), data_dir)
    if resolved.parent != expected_dir or resolved.name != "CURRENT.json":
        raise IngestionError(
            "current snapshot pointer is outside its expected season directory"
        )
    try:
        return read_json(path)
    except IngestionError as exc:
        raise IngestionError("current snapshot pointer is unreadable") from exc


def pointer_payload(
    *,
    ingestion_id: str,
    season: int,
    snapshot_relative: str,
    schema_version: str,
    transform_version: str,
    pbp_sha256: str,
    expected_sha256: str,
    coverage: str,
    scoped_game_ids: tuple[str, ...] | None,
) -> dict[str, Any]:
    return {
        "coverage": coverage,
        "expected_sha256": expected_sha256,
        "ingestion_id": ingestion_id,
        "pbp_sha256": pbp_sha256,
        "schema_version": schema_version,
        "scoped_game_ids": (
            list(scoped_game_ids) if scoped_game_ids is not None else None
        ),
        "season": season,
        "snapshot_path": snapshot_relative,
        "transform_version": transform_version,
    }


def verify_snapshot_directory(
    directory: Path,
    *,
    data_dir: Path,
    ingestion_id: str,
    pbp_sha256: str,
    expected_sha256: str,
    schema_version: str,
    transform_version: str,
    season: int,
    coverage: str,
    scoped_game_ids: tuple[str, ...] | None,
    published: bool,
) -> dict[str, Any]:
    resolved = require_ingest_within_root(directory, data_dir)
    expected = snapshot_dir(data_dir, season, ingestion_id).resolve()
    if resolved != expected:
        raise IngestionError("snapshot path does not match the ingestion identity")
    if not directory.is_dir() or directory.is_symlink():
        raise IngestionError("published snapshot directory is missing or unsafe")
    try:
        return validate_staged_outputs(
            directory,
            processed=None,
            ingestion_id=ingestion_id,
            pbp_sha256=pbp_sha256,
            expected_sha256=expected_sha256,
            schema_version=schema_version,
            transform_version=transform_version,
            season=season,
            coverage=coverage,
            scoped_game_ids=scoped_game_ids,
        )
    except IngestionError as exc:
        kind = "published" if published else "unpublished"
        raise IngestionError(f"corrupt {kind} snapshot: {exc}") from exc


def existing_snapshot_state(
    data_dir: Path, season: int, ingestion_id: str
) -> Path | None:
    directory = snapshot_dir(data_dir, season, ingestion_id)
    require_ingest_writable(directory / "events.parquet", data_dir)
    if not directory.exists() and not directory.is_symlink():
        return None
    return directory


def relative_snapshot_path(season: int, ingestion_id: str) -> str:
    return f"curated/nfl/season={season}/snapshots/{ingestion_id}"


def _cleanup_temporary_snapshot(temporary: Path, data_dir: Path) -> None:
    try:
        require_ingest_writable(temporary / "events.parquet", data_dir)
    except IngestionError:
        return
    if temporary.exists() and temporary.is_dir() and not temporary.is_symlink():
        shutil.rmtree(temporary)

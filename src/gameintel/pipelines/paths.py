from __future__ import annotations

import os
from pathlib import Path

PBP_URL = (
    "https://github.com/nflverse/nflverse-data/releases/download/"
    "pbp/play_by_play_{season}.parquet"
)
SCHEDULES_URL = (
    "https://github.com/nflverse/nflverse-data/releases/download/"
    "schedules/games.parquet"
)


def resolve_data_dir(data_dir: Path | None) -> Path:
    if data_dir is not None:
        return Path(data_dir)
    return Path(os.environ.get("GAMEINTEL_DATA_DIR", "data"))


def pbp_filename(season: int) -> str:
    return f"play_by_play_{season}.parquet"


def pbp_logical_dir(data_dir: Path, season: int) -> Path:
    return data_dir / "raw" / "nflverse" / "pbp" / f"season={season}"


def schedules_logical_dir(data_dir: Path) -> Path:
    return data_dir / "raw" / "nflverse" / "schedules"


def snapshot_path(logical_dir: Path, digest: str, filename: str) -> Path:
    return logical_dir / f"sha256={digest}" / filename


def temp_download_path(logical_dir: Path, filename: str) -> Path:
    return logical_dir / f".{filename}.tmp"


def manifests_dir(data_dir: Path) -> Path:
    return data_dir / "manifests"


def current_manifest_path(data_dir: Path, dataset: str, season: int | None) -> Path:
    if dataset == "pbp":
        return manifests_dir(data_dir) / f"nflverse_pbp_{season}.json"
    return manifests_dir(data_dir) / "nflverse_schedules.json"


def snapshot_manifest_path(
    data_dir: Path, dataset: str, season: int | None, digest: str
) -> Path:
    if dataset == "pbp":
        return manifests_dir(data_dir) / f"nflverse_pbp_{season}_{digest}.json"
    return manifests_dir(data_dir) / f"nflverse_schedules_{digest}.json"

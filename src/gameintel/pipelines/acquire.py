from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal

import httpx

from gameintel.domain import SCHEMA_VERSION, SourceManifest
from gameintel.pipelines.acquire_errors import AcquisitionError
from gameintel.pipelines.download import build_client, download_with_retries
from gameintel.pipelines.hashing import copy_and_hash, sha256_file
from gameintel.pipelines.manifests import load_manifest, publish_manifest
from gameintel.pipelines.parquet import inspect_parquet
from gameintel.pipelines.paths import (
    PBP_URL,
    SCHEDULES_URL,
    current_manifest_path,
    pbp_filename,
    pbp_logical_dir,
    require_writable_destination,
    resolve_data_dir,
    schedules_logical_dir,
    snapshot_manifest_path,
    snapshot_path,
    temp_download_path,
)

PBP_ATTRIBUTION = (
    "Play-by-play data from nflverse "
    "(https://github.com/nflverse/nflverse-data), built with nflfastR, "
    "licensed under CC BY 4.0 (https://creativecommons.org/licenses/by/4.0/). "
    "GameIntel transformed the source files into a canonical event model. "
    "nflverse does not endorse this project."
)
SCHEDULES_ATTRIBUTION = (
    PBP_ATTRIBUTION
    + " Schedule data maintained in Lee Sharpe's nfldata and published by nflverse."
)
LICENSE = "CC BY 4.0"
ChecksumVerification = Literal["computed", "matched_expected"]


@dataclass(frozen=True)
class AcquisitionResult:
    manifest: SourceManifest
    checksum_verification: ChecksumVerification
    reused_snapshot: bool
    content_changed: bool | None


def acquire_nflverse_pbp(
    *,
    season: int = 2024,
    data_dir: Path | None = None,
    client: httpx.Client | None = None,
    retrieved_at_utc: datetime | None = None,
    expected_sha256: str | None = None,
    refresh: bool = False,
    sleeper: Callable[[float], None] = time.sleep,
    max_retry_after_seconds: float = 30.0,
) -> AcquisitionResult:
    return _acquire_remote(
        dataset="pbp",
        season=season,
        url=PBP_URL.format(season=season),
        filename=pbp_filename(season),
        logical_dir=pbp_logical_dir(resolve_data_dir(data_dir), season),
        attribution=PBP_ATTRIBUTION,
        data_dir=resolve_data_dir(data_dir),
        client=client,
        retrieved_at_utc=retrieved_at_utc,
        expected_sha256=expected_sha256,
        refresh=refresh,
        sleeper=sleeper,
        max_retry_after_seconds=max_retry_after_seconds,
    )


def acquire_nflverse_schedules(
    *,
    data_dir: Path | None = None,
    client: httpx.Client | None = None,
    retrieved_at_utc: datetime | None = None,
    expected_sha256: str | None = None,
    refresh: bool = False,
    sleeper: Callable[[float], None] = time.sleep,
    max_retry_after_seconds: float = 30.0,
) -> AcquisitionResult:
    root = resolve_data_dir(data_dir)
    return _acquire_remote(
        dataset="schedules",
        season=None,
        url=SCHEDULES_URL,
        filename="games.parquet",
        logical_dir=schedules_logical_dir(root),
        attribution=SCHEDULES_ATTRIBUTION,
        data_dir=root,
        client=client,
        retrieved_at_utc=retrieved_at_utc,
        expected_sha256=expected_sha256,
        refresh=refresh,
        sleeper=sleeper,
        max_retry_after_seconds=max_retry_after_seconds,
    )


def register_local_pbp(
    local_path: Path,
    *,
    season: int = 2024,
    data_dir: Path | None = None,
    retrieved_at_utc: datetime | None = None,
    expected_sha256: str | None = None,
) -> AcquisitionResult:
    root = resolve_data_dir(data_dir)
    return _register_local(
        dataset="pbp",
        season=season,
        local_path=Path(local_path),
        filename=pbp_filename(season),
        logical_dir=pbp_logical_dir(root, season),
        attribution=PBP_ATTRIBUTION,
        data_dir=root,
        retrieved_at_utc=retrieved_at_utc,
        expected_sha256=expected_sha256,
    )


def register_local_schedules(
    local_path: Path,
    *,
    data_dir: Path | None = None,
    retrieved_at_utc: datetime | None = None,
    expected_sha256: str | None = None,
) -> AcquisitionResult:
    root = resolve_data_dir(data_dir)
    return _register_local(
        dataset="schedules",
        season=None,
        local_path=Path(local_path),
        filename="games.parquet",
        logical_dir=schedules_logical_dir(root),
        attribution=SCHEDULES_ATTRIBUTION,
        data_dir=root,
        retrieved_at_utc=retrieved_at_utc,
        expected_sha256=expected_sha256,
    )


def _acquire_remote(
    *,
    dataset: str,
    season: int | None,
    url: str,
    filename: str,
    logical_dir: Path,
    attribution: str,
    data_dir: Path,
    client: httpx.Client | None,
    retrieved_at_utc: datetime | None,
    expected_sha256: str | None,
    refresh: bool,
    sleeper: Callable[[float], None],
    max_retry_after_seconds: float,
) -> AcquisitionResult:
    expected = _normalize_expected(expected_sha256)
    current_path = current_manifest_path(data_dir, dataset, season)
    require_writable_destination(current_path, data_dir)
    current = load_manifest(current_path, data_dir=data_dir)
    if not refresh:
        reused = _reuse_if_verified(
            current,
            expected,
            dataset=dataset,
            season=season,
            filename=filename,
            logical_dir=logical_dir,
            data_dir=data_dir,
        )
        if reused is not None:
            return reused

    owns_client = client is None
    http_client = client or build_client()
    temporary = temp_download_path(logical_dir, filename)
    require_writable_destination(temporary, data_dir)
    try:
        digest, byte_size = download_with_retries(
            url,
            temporary,
            client=http_client,
            data_dir=data_dir,
            sleeper=sleeper,
            max_retry_after_seconds=max_retry_after_seconds,
        )
        return _publish_acquired_file(
            dataset=dataset,
            season=season,
            source_url=url,
            filename=filename,
            logical_dir=logical_dir,
            attribution=attribution,
            data_dir=data_dir,
            temporary=temporary,
            digest=digest,
            byte_size=byte_size,
            retrieved_at_utc=retrieved_at_utc,
            expected_sha256=expected,
            previous=current,
            refresh=refresh,
        )
    finally:
        _cleanup_temporary(temporary, data_dir)
        if owns_client:
            http_client.close()


def _register_local(
    *,
    dataset: str,
    season: int | None,
    local_path: Path,
    filename: str,
    logical_dir: Path,
    attribution: str,
    data_dir: Path,
    retrieved_at_utc: datetime | None,
    expected_sha256: str | None,
) -> AcquisitionResult:
    if not local_path.is_file():
        raise AcquisitionError(f"local source file is missing: {local_path}")
    expected = _normalize_expected(expected_sha256)
    current_path = current_manifest_path(data_dir, dataset, season)
    require_writable_destination(current_path, data_dir)
    current = load_manifest(current_path, data_dir=data_dir)
    temporary = temp_download_path(logical_dir, filename)
    require_writable_destination(temporary, data_dir)
    try:
        try:
            digest, byte_size = copy_and_hash(local_path, temporary, data_dir=data_dir)
        except OSError as exc:
            raise AcquisitionError(
                f"local source file is unreadable: {local_path}"
            ) from exc
        return _publish_acquired_file(
            dataset=dataset,
            season=season,
            source_url=_resolved_local_source(local_path),
            filename=filename,
            logical_dir=logical_dir,
            attribution=attribution,
            data_dir=data_dir,
            temporary=temporary,
            digest=digest,
            byte_size=byte_size,
            retrieved_at_utc=retrieved_at_utc,
            expected_sha256=expected,
            previous=current,
            refresh=False,
        )
    finally:
        _cleanup_temporary(temporary, data_dir)


def _publish_acquired_file(
    *,
    dataset: str,
    season: int | None,
    source_url: str,
    filename: str,
    logical_dir: Path,
    attribution: str,
    data_dir: Path,
    temporary: Path,
    digest: str,
    byte_size: int,
    retrieved_at_utc: datetime | None,
    expected_sha256: str | None,
    previous: SourceManifest | None,
    refresh: bool,
) -> AcquisitionResult:
    if expected_sha256 is not None and digest != expected_sha256:
        raise AcquisitionError("checksum mismatch against expected SHA-256")
    row_count = inspect_parquet(temporary)
    published_digest, published_size = sha256_file(temporary)
    if published_digest != digest or published_size != byte_size:
        raise AcquisitionError("published bytes changed before snapshot publication")

    snapshot = snapshot_path(logical_dir, digest, filename)
    require_writable_destination(snapshot, data_dir)
    require_writable_destination(temporary, data_dir)
    reused = False
    if _is_safe_snapshot_path(snapshot, snapshot, data_dir) and _snapshot_matches(
        snapshot, digest, byte_size, row_count
    ):
        reused = True
    else:
        try:
            snapshot.parent.mkdir(parents=True, exist_ok=True)
            require_writable_destination(snapshot, data_dir)
            temporary.replace(snapshot)
        except OSError as exc:
            raise AcquisitionError("snapshot publication failed") from exc

    if not _is_safe_snapshot_path(snapshot, snapshot, data_dir):
        raise AcquisitionError("published snapshot path is outside the data root")
    try:
        verified_digest, verified_size = sha256_file(snapshot)
        verified_rows = inspect_parquet(snapshot)
    except OSError as exc:
        raise AcquisitionError("published snapshot is unreadable") from exc
    if verified_digest != digest or verified_size != byte_size:
        raise AcquisitionError("published snapshot does not match acquired bytes")
    if verified_rows != row_count:
        raise AcquisitionError("published snapshot row count changed")

    retrieved = retrieved_at_utc or datetime.now(UTC)
    manifest = SourceManifest(
        source="nflverse",
        dataset=dataset,
        season=season,
        source_url=source_url,
        retrieved_at_utc=retrieved,
        sha256=verified_digest,
        byte_size=verified_size,
        row_count=verified_rows,
        license=LICENSE,
        attribution=attribution,
        schema_version=SCHEMA_VERSION,
        local_path=str(snapshot.resolve()),
    )
    try:
        snapshot_manifest = snapshot_manifest_path(data_dir, dataset, season, digest)
        current_manifest = current_manifest_path(data_dir, dataset, season)
        require_writable_destination(snapshot_manifest, data_dir)
        require_writable_destination(current_manifest, data_dir)
        publish_manifest(snapshot_manifest, manifest, data_dir=data_dir)
        publish_manifest(current_manifest, manifest, data_dir=data_dir)
    except AcquisitionError:
        raise
    except OSError as exc:
        raise AcquisitionError("manifest publication failed") from exc
    verification: ChecksumVerification = (
        "matched_expected" if expected_sha256 is not None else "computed"
    )
    content_changed = (
        None if not refresh else previous is None or previous.sha256 != digest
    )
    return AcquisitionResult(
        manifest=manifest,
        checksum_verification=verification,
        reused_snapshot=reused,
        content_changed=content_changed,
    )


def _reuse_if_verified(
    current: SourceManifest | None,
    expected_sha256: str | None,
    *,
    dataset: str,
    season: int | None,
    filename: str,
    logical_dir: Path,
    data_dir: Path,
) -> AcquisitionResult | None:
    if current is None:
        return None
    if current.source != "nflverse":
        return None
    if current.dataset != dataset or current.season != season:
        return None
    if expected_sha256 is not None and current.sha256 != expected_sha256:
        return None
    expected_snapshot = snapshot_path(logical_dir, current.sha256, filename)
    snapshot = Path(current.local_path)
    if not _is_safe_snapshot_path(snapshot, expected_snapshot, data_dir):
        return None
    if not _snapshot_matches(
        snapshot, current.sha256, current.byte_size, current.row_count
    ):
        return None
    verification: ChecksumVerification = (
        "matched_expected" if expected_sha256 is not None else "computed"
    )
    return AcquisitionResult(
        manifest=current,
        checksum_verification=verification,
        reused_snapshot=True,
        content_changed=None,
    )


def _is_safe_snapshot_path(path: Path, expected: Path, data_dir: Path) -> bool:
    try:
        resolved = path.resolve()
        expected_resolved = expected.resolve()
        root = data_dir.resolve()
    except OSError:
        return False
    if resolved != expected_resolved:
        return False
    return resolved.is_relative_to(root)


def _snapshot_matches(
    path: Path, digest: str, byte_size: int, row_count: int | None
) -> bool:
    if not path.is_file():
        return False
    try:
        actual_digest, actual_size = sha256_file(path)
        actual_rows = inspect_parquet(path)
    except (AcquisitionError, OSError):
        return False
    if actual_digest != digest or actual_size != byte_size:
        return False
    if row_count is not None and actual_rows != row_count:
        return False
    return True


def _resolved_local_source(local_path: Path) -> str:
    try:
        return str(local_path.resolve())
    except OSError as exc:
        raise AcquisitionError(
            f"local source file is unreadable: {local_path}"
        ) from exc


def _cleanup_temporary(temporary: Path, data_dir: Path) -> None:
    try:
        require_writable_destination(temporary, data_dir)
    except AcquisitionError:
        return
    if temporary.exists() or temporary.is_symlink():
        temporary.unlink()


def _normalize_expected(expected_sha256: str | None) -> str | None:
    if expected_sha256 is None:
        return None
    digest = expected_sha256.strip().lower()
    if len(digest) != 64 or any(char not in "0123456789abcdef" for char in digest):
        raise AcquisitionError("expected checksum must be a SHA-256 hex digest")
    return digest

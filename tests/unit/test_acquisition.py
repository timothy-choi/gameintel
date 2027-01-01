from __future__ import annotations

import hashlib
import json
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path

import httpx
import polars as pl
import pytest

from gameintel.pipelines import (
    AcquisitionError,
    acquire_nflverse_pbp,
    acquire_nflverse_schedules,
    register_local_pbp,
)

RECEIVED = datetime(2026, 12, 31, tzinfo=UTC)
PBP_URL = (
    "https://github.com/nflverse/nflverse-data/releases/download/"
    "pbp/play_by_play_2024.parquet"
)


def _parquet_bytes(path: Path, rows: int = 2, marker: str = "A") -> bytes:
    frame = pl.DataFrame(
        {
            "game_id": [f"{marker}{index}" for index in range(rows)],
            "play_id": list(range(rows)),
        }
    )
    frame.write_parquet(path)
    return path.read_bytes()


def _sha256(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def _client(handler: Callable[[httpx.Request], httpx.Response]) -> httpx.Client:
    return httpx.Client(
        transport=httpx.MockTransport(handler),
        follow_redirects=True,
        max_redirects=3,
    )


def _ok_handler(payload: bytes) -> Callable[[httpx.Request], httpx.Response]:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=payload, request=request)

    return handler


def test_successful_download_publishes_snapshot_and_manifest(tmp_path: Path) -> None:
    payload = _parquet_bytes(tmp_path / "source.parquet")
    result = acquire_nflverse_pbp(
        season=2024,
        data_dir=tmp_path / "data",
        client=_client(_ok_handler(payload)),
        retrieved_at_utc=RECEIVED,
        sleeper=lambda _: None,
    )
    digest = _sha256(payload)
    snapshot = (
        tmp_path
        / "data"
        / "raw"
        / "nflverse"
        / "pbp"
        / "season=2024"
        / f"sha256={digest}"
        / "play_by_play_2024.parquet"
    )
    current = tmp_path / "data" / "manifests" / "nflverse_pbp_2024.json"
    snapshot_manifest = (
        tmp_path / "data" / "manifests" / f"nflverse_pbp_2024_{digest}.json"
    )
    assert snapshot.read_bytes() == payload
    assert result.manifest.sha256 == digest
    assert result.manifest.byte_size == len(payload)
    assert result.manifest.row_count == 2
    assert result.manifest.source_url == PBP_URL
    assert result.checksum_verification == "computed"
    assert result.reused_snapshot is False
    assert current.is_file()
    assert snapshot_manifest.is_file()
    assert digest in snapshot_manifest.name


def test_local_registration_copies_hashes_and_records_local_provenance(
    tmp_path: Path,
) -> None:
    source = tmp_path / "local.parquet"
    payload = _parquet_bytes(source, rows=3)
    result = register_local_pbp(
        source,
        season=2024,
        data_dir=tmp_path / "data",
        retrieved_at_utc=RECEIVED,
    )
    digest = _sha256(payload)
    snapshot = Path(result.manifest.local_path)
    assert snapshot.read_bytes() == payload
    assert source.read_bytes() == payload
    assert result.manifest.sha256 == digest
    assert result.manifest.row_count == 3
    assert result.manifest.source_url == str(source.resolve())
    assert result.checksum_verification == "computed"
    assert result.manifest.local_path != str(source.resolve())


def test_timeout_is_retried_then_succeeds(tmp_path: Path) -> None:
    payload = _parquet_bytes(tmp_path / "source.parquet")
    attempts = {"count": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        attempts["count"] += 1
        if attempts["count"] == 1:
            raise httpx.ReadTimeout("timed out", request=request)
        return httpx.Response(200, content=payload, request=request)

    result = acquire_nflverse_pbp(
        season=2024,
        data_dir=tmp_path / "data",
        client=_client(handler),
        retrieved_at_utc=RECEIVED,
        sleeper=lambda _: None,
    )
    assert attempts["count"] == 2
    assert result.manifest.sha256 == _sha256(payload)


def test_retry_exhaustion_leaves_no_success_manifest(tmp_path: Path) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectTimeout("timed out", request=request)

    with pytest.raises(AcquisitionError, match="retry"):
        acquire_nflverse_pbp(
            season=2024,
            data_dir=tmp_path / "data",
            client=_client(handler),
            retrieved_at_utc=RECEIVED,
            sleeper=lambda _: None,
        )
    manifests = tmp_path / "data" / "manifests"
    assert not (manifests / "nflverse_pbp_2024.json").exists()


def test_permanent_http_error_fails_without_retry(tmp_path: Path) -> None:
    attempts = {"count": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        attempts["count"] += 1
        return httpx.Response(404, request=request)

    with pytest.raises(AcquisitionError, match="404"):
        acquire_nflverse_pbp(
            season=2024,
            data_dir=tmp_path / "data",
            client=_client(handler),
            retrieved_at_utc=RECEIVED,
            sleeper=lambda _: None,
        )
    assert attempts["count"] == 1
    assert not (tmp_path / "data" / "manifests" / "nflverse_pbp_2024.json").exists()


def test_interrupted_stream_cleans_temp_file_and_retries(tmp_path: Path) -> None:
    payload = _parquet_bytes(tmp_path / "source.parquet")
    attempts = {"count": 0}

    class BrokenStream(httpx.SyncByteStream):
        def __iter__(self) -> object:
            yield payload[:8]
            raise httpx.ReadTimeout("stream interrupted")

    def handler(request: httpx.Request) -> httpx.Response:
        attempts["count"] += 1
        if attempts["count"] == 1:
            return httpx.Response(200, stream=BrokenStream(), request=request)
        return httpx.Response(200, content=payload, request=request)

    result = acquire_nflverse_pbp(
        season=2024,
        data_dir=tmp_path / "data",
        client=_client(handler),
        retrieved_at_utc=RECEIVED,
        sleeper=lambda _: None,
    )
    raw_root = tmp_path / "data" / "raw" / "nflverse" / "pbp" / "season=2024"
    leftovers = list(raw_root.glob("*.tmp")) + list(raw_root.glob("**/*.tmp"))
    assert attempts["count"] == 2
    assert result.manifest.sha256 == _sha256(payload)
    assert leftovers == []


def test_corrupt_parquet_is_rejected(tmp_path: Path) -> None:
    corrupt = b"PAR1this-is-not-a-readable-parquet-file"

    with pytest.raises(AcquisitionError, match="[Pp]arquet"):
        acquire_nflverse_pbp(
            season=2024,
            data_dir=tmp_path / "data",
            client=_client(_ok_handler(corrupt)),
            retrieved_at_utc=RECEIVED,
            sleeper=lambda _: None,
        )
    assert not (tmp_path / "data" / "manifests" / "nflverse_pbp_2024.json").exists()


def test_checksum_mismatch_fails_immediately(tmp_path: Path) -> None:
    payload = _parquet_bytes(tmp_path / "source.parquet")
    with pytest.raises(AcquisitionError, match="checksum"):
        acquire_nflverse_pbp(
            season=2024,
            data_dir=tmp_path / "data",
            client=_client(_ok_handler(payload)),
            retrieved_at_utc=RECEIVED,
            expected_sha256="a" * 64,
            sleeper=lambda _: None,
        )
    assert not (tmp_path / "data" / "manifests" / "nflverse_pbp_2024.json").exists()


def test_repeated_acquisition_reuses_verified_snapshot(tmp_path: Path) -> None:
    payload = _parquet_bytes(tmp_path / "source.parquet")
    attempts = {"count": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        attempts["count"] += 1
        return httpx.Response(200, content=payload, request=request)

    first = acquire_nflverse_pbp(
        season=2024,
        data_dir=tmp_path / "data",
        client=_client(handler),
        retrieved_at_utc=RECEIVED,
        sleeper=lambda _: None,
    )
    second = acquire_nflverse_pbp(
        season=2024,
        data_dir=tmp_path / "data",
        client=_client(handler),
        retrieved_at_utc=RECEIVED,
        sleeper=lambda _: None,
    )
    assert attempts["count"] == 1
    assert second.reused_snapshot is True
    assert second.manifest.sha256 == first.manifest.sha256


def test_refresh_downloads_again_and_detects_unchanged_content(
    tmp_path: Path,
) -> None:
    payload = _parquet_bytes(tmp_path / "source.parquet")
    attempts = {"count": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        attempts["count"] += 1
        return httpx.Response(200, content=payload, request=request)

    acquire_nflverse_pbp(
        season=2024,
        data_dir=tmp_path / "data",
        client=_client(handler),
        retrieved_at_utc=RECEIVED,
        sleeper=lambda _: None,
    )
    refreshed = acquire_nflverse_pbp(
        season=2024,
        data_dir=tmp_path / "data",
        client=_client(handler),
        retrieved_at_utc=RECEIVED,
        refresh=True,
        sleeper=lambda _: None,
    )
    assert attempts["count"] == 2
    assert refreshed.content_changed is False
    assert refreshed.reused_snapshot is True


def test_changed_source_content_creates_new_snapshot(tmp_path: Path) -> None:
    first_payload = _parquet_bytes(tmp_path / "first.parquet", marker="A")
    second_payload = _parquet_bytes(tmp_path / "second.parquet", marker="B")
    payloads = {"current": first_payload}

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=payloads["current"], request=request)

    first = acquire_nflverse_pbp(
        season=2024,
        data_dir=tmp_path / "data",
        client=_client(handler),
        retrieved_at_utc=RECEIVED,
        sleeper=lambda _: None,
    )
    payloads["current"] = second_payload
    refreshed = acquire_nflverse_pbp(
        season=2024,
        data_dir=tmp_path / "data",
        client=_client(handler),
        retrieved_at_utc=RECEIVED,
        refresh=True,
        sleeper=lambda _: None,
    )
    first_snapshot = Path(first.manifest.local_path)
    second_snapshot = Path(refreshed.manifest.local_path)
    assert refreshed.content_changed is True
    assert first.manifest.sha256 != refreshed.manifest.sha256
    assert first_snapshot.is_file()
    assert second_snapshot.is_file()
    current = tmp_path / "data" / "manifests" / "nflverse_pbp_2024.json"
    assert refreshed.manifest.sha256 in current.read_text()


def test_expected_checksum_reuse_requires_verified_match(tmp_path: Path) -> None:
    payload = _parquet_bytes(tmp_path / "source.parquet")
    digest = _sha256(payload)
    acquire_nflverse_pbp(
        season=2024,
        data_dir=tmp_path / "data",
        client=_client(_ok_handler(payload)),
        retrieved_at_utc=RECEIVED,
        sleeper=lambda _: None,
    )
    reused = acquire_nflverse_pbp(
        season=2024,
        data_dir=tmp_path / "data",
        client=_client(_ok_handler(payload)),
        retrieved_at_utc=RECEIVED,
        expected_sha256=digest,
        sleeper=lambda _: None,
    )
    assert reused.reused_snapshot is True
    assert reused.checksum_verification == "matched_expected"
    with pytest.raises(AcquisitionError, match="checksum"):
        acquire_nflverse_pbp(
            season=2024,
            data_dir=tmp_path / "data",
            client=_client(_ok_handler(payload)),
            retrieved_at_utc=RECEIVED,
            expected_sha256="b" * 64,
            sleeper=lambda _: None,
        )


def test_corrupt_existing_snapshot_is_not_reused(tmp_path: Path) -> None:
    payload = _parquet_bytes(tmp_path / "source.parquet")
    first = acquire_nflverse_pbp(
        season=2024,
        data_dir=tmp_path / "data",
        client=_client(_ok_handler(payload)),
        retrieved_at_utc=RECEIVED,
        sleeper=lambda _: None,
    )
    Path(first.manifest.local_path).write_bytes(b"PAR1corrupt")
    attempts = {"count": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        attempts["count"] += 1
        return httpx.Response(200, content=payload, request=request)

    repaired = acquire_nflverse_pbp(
        season=2024,
        data_dir=tmp_path / "data",
        client=_client(handler),
        retrieved_at_utc=RECEIVED,
        sleeper=lambda _: None,
    )
    assert attempts["count"] == 1
    assert repaired.reused_snapshot is False
    assert Path(repaired.manifest.local_path).read_bytes() == payload


def test_failed_first_acquisition_leaves_no_current_manifest(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    payload = _parquet_bytes(tmp_path / "source.parquet")

    def boom(*_args: object, **_kwargs: object) -> None:
        raise OSError("manifest publish failed")

    monkeypatch.setattr(
        "gameintel.pipelines.acquire.publish_manifest",
        boom,
    )
    with pytest.raises(AcquisitionError, match="manifest"):
        acquire_nflverse_pbp(
            season=2024,
            data_dir=tmp_path / "data",
            client=_client(_ok_handler(payload)),
            retrieved_at_utc=RECEIVED,
            sleeper=lambda _: None,
        )
    assert not (tmp_path / "data" / "manifests" / "nflverse_pbp_2024.json").exists()


def test_failed_refresh_preserves_previous_current_manifest(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    first_payload = _parquet_bytes(tmp_path / "first.parquet", marker="A")
    second_payload = _parquet_bytes(tmp_path / "second.parquet", marker="B")
    first = acquire_nflverse_pbp(
        season=2024,
        data_dir=tmp_path / "data",
        client=_client(_ok_handler(first_payload)),
        retrieved_at_utc=RECEIVED,
        sleeper=lambda _: None,
    )
    current = tmp_path / "data" / "manifests" / "nflverse_pbp_2024.json"
    previous = current.read_text()

    def boom(*_args: object, **_kwargs: object) -> None:
        raise OSError("manifest publish failed")

    monkeypatch.setattr("gameintel.pipelines.acquire.publish_manifest", boom)
    with pytest.raises(AcquisitionError, match="manifest"):
        acquire_nflverse_pbp(
            season=2024,
            data_dir=tmp_path / "data",
            client=_client(_ok_handler(second_payload)),
            retrieved_at_utc=RECEIVED,
            refresh=True,
            sleeper=lambda _: None,
        )
    assert current.read_text() == previous
    assert first.manifest.sha256 in previous


def test_redirects_are_followed_within_bound(tmp_path: Path) -> None:
    payload = _parquet_bytes(tmp_path / "source.parquet")

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.host == "github.com":
            return httpx.Response(
                302,
                headers={"Location": "https://objects.example/pbp.parquet"},
                request=request,
            )
        return httpx.Response(200, content=payload, request=request)

    result = acquire_nflverse_pbp(
        season=2024,
        data_dir=tmp_path / "data",
        client=_client(handler),
        retrieved_at_utc=RECEIVED,
        sleeper=lambda _: None,
    )
    assert result.manifest.sha256 == _sha256(payload)


def test_retry_after_is_honored_and_bounded(tmp_path: Path) -> None:
    payload = _parquet_bytes(tmp_path / "source.parquet")
    sleeps: list[float] = []
    attempts = {"count": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        attempts["count"] += 1
        if attempts["count"] == 1:
            return httpx.Response(429, headers={"Retry-After": "120"}, request=request)
        return httpx.Response(200, content=payload, request=request)

    acquire_nflverse_pbp(
        season=2024,
        data_dir=tmp_path / "data",
        client=_client(handler),
        retrieved_at_utc=RECEIVED,
        sleeper=sleeps.append,
        max_retry_after_seconds=5,
    )
    assert sleeps
    assert max(sleeps) <= 5


def test_schedules_download_uses_independent_dataset_paths(tmp_path: Path) -> None:
    payload = _parquet_bytes(tmp_path / "games.parquet", rows=4)
    result = acquire_nflverse_schedules(
        data_dir=tmp_path / "data",
        client=_client(_ok_handler(payload)),
        retrieved_at_utc=RECEIVED,
        sleeper=lambda _: None,
    )
    assert result.manifest.dataset == "schedules"
    assert result.manifest.season is None
    assert "schedules" in result.manifest.local_path
    assert (tmp_path / "data" / "manifests" / "nflverse_schedules.json").is_file()


def _current_manifest_path(tmp_path: Path) -> Path:
    return tmp_path / "data" / "manifests" / "nflverse_pbp_2024.json"


def _load_current(tmp_path: Path) -> dict[str, object]:
    return json.loads(_current_manifest_path(tmp_path).read_text())


def _write_current(tmp_path: Path, payload: dict[str, object] | str) -> None:
    path = _current_manifest_path(tmp_path)
    if isinstance(payload, str):
        path.write_text(payload)
        return
    path.write_text(json.dumps(payload, indent=2) + "\n")


def _acquire_once(tmp_path: Path, payload: bytes) -> None:
    acquire_nflverse_pbp(
        season=2024,
        data_dir=tmp_path / "data",
        client=_client(_ok_handler(payload)),
        retrieved_at_utc=RECEIVED,
        sleeper=lambda _: None,
    )


def _counting_handler(
    payload: bytes, attempts: dict[str, int]
) -> Callable[[httpx.Request], httpx.Response]:
    def handler(request: httpx.Request) -> httpx.Response:
        attempts["count"] += 1
        return httpx.Response(200, content=payload, request=request)

    return handler


def _assert_cache_miss_reacquires(tmp_path: Path, payload: bytes) -> None:
    attempts = {"count": 0}
    result = acquire_nflverse_pbp(
        season=2024,
        data_dir=tmp_path / "data",
        client=_client(_counting_handler(payload, attempts)),
        retrieved_at_utc=RECEIVED,
        sleeper=lambda _: None,
    )
    snapshot = Path(result.manifest.local_path)
    data_root = (tmp_path / "data").resolve()
    expected = (
        tmp_path
        / "data"
        / "raw"
        / "nflverse"
        / "pbp"
        / "season=2024"
        / f"sha256={_sha256(payload)}"
        / "play_by_play_2024.parquet"
    )
    assert attempts["count"] == 1
    assert result.manifest.source == "nflverse"
    assert result.manifest.dataset == "pbp"
    assert result.manifest.season == 2024
    assert snapshot.resolve() == expected.resolve()
    assert snapshot.resolve().is_relative_to(data_root)
    assert snapshot.read_bytes() == payload


def test_mismatched_cached_source_is_treated_as_cache_miss(tmp_path: Path) -> None:
    payload = _parquet_bytes(tmp_path / "source.parquet")
    _acquire_once(tmp_path, payload)
    current = _load_current(tmp_path)
    current["source"] = "other-source"
    _write_current(tmp_path, current)
    _assert_cache_miss_reacquires(tmp_path, payload)


def test_mismatched_cached_dataset_is_treated_as_cache_miss(tmp_path: Path) -> None:
    payload = _parquet_bytes(tmp_path / "source.parquet")
    _acquire_once(tmp_path, payload)
    current = _load_current(tmp_path)
    current["dataset"] = "schedules"
    _write_current(tmp_path, current)
    _assert_cache_miss_reacquires(tmp_path, payload)


def test_mismatched_cached_season_is_treated_as_cache_miss(tmp_path: Path) -> None:
    payload = _parquet_bytes(tmp_path / "source.parquet")
    _acquire_once(tmp_path, payload)
    current = _load_current(tmp_path)
    current["season"] = 2023
    _write_current(tmp_path, current)
    _assert_cache_miss_reacquires(tmp_path, payload)


def test_snapshot_path_outside_data_root_is_not_reused(tmp_path: Path) -> None:
    payload = _parquet_bytes(tmp_path / "source.parquet")
    _acquire_once(tmp_path, payload)
    current = _load_current(tmp_path)
    outside = tmp_path / "outside.parquet"
    outside.write_bytes(Path(str(current["local_path"])).read_bytes())
    current["local_path"] = str(outside.resolve())
    _write_current(tmp_path, current)
    _assert_cache_miss_reacquires(tmp_path, payload)


def test_incorrect_snapshot_path_within_data_root_is_not_reused(
    tmp_path: Path,
) -> None:
    payload = _parquet_bytes(tmp_path / "source.parquet")
    _acquire_once(tmp_path, payload)
    current = _load_current(tmp_path)
    wrong = (
        tmp_path
        / "data"
        / "raw"
        / "nflverse"
        / "pbp"
        / "season=2024"
        / "play_by_play_2024.parquet"
    )
    wrong.write_bytes(Path(str(current["local_path"])).read_bytes())
    current["local_path"] = str(wrong.resolve())
    _write_current(tmp_path, current)
    _assert_cache_miss_reacquires(tmp_path, payload)


def test_symlink_snapshot_escape_is_not_reused(tmp_path: Path) -> None:
    payload = _parquet_bytes(tmp_path / "source.parquet")
    _acquire_once(tmp_path, payload)
    current = _load_current(tmp_path)
    snapshot = Path(str(current["local_path"]))
    outside = tmp_path / "escaped.parquet"
    outside.write_bytes(snapshot.read_bytes())
    snapshot.unlink()
    snapshot.symlink_to(outside)
    _assert_cache_miss_reacquires(tmp_path, payload)


def test_expected_checksum_reuse_rejects_mismatched_cached_source(
    tmp_path: Path,
) -> None:
    payload = _parquet_bytes(tmp_path / "source.parquet")
    digest = _sha256(payload)
    _acquire_once(tmp_path, payload)
    current = _load_current(tmp_path)
    current["source"] = "other-source"
    _write_current(tmp_path, current)
    attempts = {"count": 0}
    result = acquire_nflverse_pbp(
        season=2024,
        data_dir=tmp_path / "data",
        client=_client(_counting_handler(payload, attempts)),
        retrieved_at_utc=RECEIVED,
        expected_sha256=digest,
        sleeper=lambda _: None,
    )
    assert attempts["count"] == 1
    assert result.manifest.source == "nflverse"
    assert result.checksum_verification == "matched_expected"


def test_invalid_cached_manifest_json_is_reacquired(tmp_path: Path) -> None:
    payload = _parquet_bytes(tmp_path / "source.parquet")
    _acquire_once(tmp_path, payload)
    _write_current(tmp_path, "{not-json")
    _assert_cache_miss_reacquires(tmp_path, payload)


def test_invalid_cached_manifest_schema_is_reacquired(tmp_path: Path) -> None:
    payload = _parquet_bytes(tmp_path / "source.parquet")
    _acquire_once(tmp_path, payload)
    _write_current(tmp_path, {"source": "nflverse", "dataset": "pbp"})
    _assert_cache_miss_reacquires(tmp_path, payload)


def test_invalid_cache_recovery_failure_raises_acquisition_error(
    tmp_path: Path,
) -> None:
    payload = _parquet_bytes(tmp_path / "source.parquet")
    _acquire_once(tmp_path, payload)
    snapshot = Path(str(_load_current(tmp_path)["local_path"]))
    original = snapshot.read_bytes()
    current = _load_current(tmp_path)
    current["source"] = "other-source"
    _write_current(tmp_path, current)

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(404, request=request)

    with pytest.raises(AcquisitionError, match="404"):
        acquire_nflverse_pbp(
            season=2024,
            data_dir=tmp_path / "data",
            client=_client(handler),
            retrieved_at_utc=RECEIVED,
            sleeper=lambda _: None,
        )
    assert snapshot.read_bytes() == original


def test_failed_cache_recovery_preserves_valid_previous_snapshot(
    tmp_path: Path,
) -> None:
    payload = _parquet_bytes(tmp_path / "source.parquet")
    first = acquire_nflverse_pbp(
        season=2024,
        data_dir=tmp_path / "data",
        client=_client(_ok_handler(payload)),
        retrieved_at_utc=RECEIVED,
        sleeper=lambda _: None,
    )
    snapshot = Path(first.manifest.local_path)
    original = snapshot.read_bytes()
    current_text = _current_manifest_path(tmp_path).read_text()
    _write_current(tmp_path, "{broken")

    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectTimeout("timed out", request=request)

    with pytest.raises(AcquisitionError):
        acquire_nflverse_pbp(
            season=2024,
            data_dir=tmp_path / "data",
            client=_client(handler),
            retrieved_at_utc=RECEIVED,
            sleeper=lambda _: None,
        )
    assert snapshot.read_bytes() == original
    assert first.manifest.sha256 in current_text


def test_redirect_exhaustion_raises_acquisition_error(tmp_path: Path) -> None:
    attempts = {"count": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        attempts["count"] += 1
        return httpx.Response(
            302,
            headers={"Location": "https://github.com/nflverse/loop"},
            request=request,
        )

    client = httpx.Client(
        transport=httpx.MockTransport(handler),
        follow_redirects=True,
        max_redirects=2,
    )
    with pytest.raises(AcquisitionError, match="redirect"):
        acquire_nflverse_pbp(
            season=2024,
            data_dir=tmp_path / "data",
            client=client,
            retrieved_at_utc=RECEIVED,
            sleeper=lambda _: None,
        )
    assert attempts["count"] <= 3
    assert not _current_manifest_path(tmp_path).exists()


def test_invalid_response_encoding_raises_acquisition_error(tmp_path: Path) -> None:
    attempts = {"count": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        attempts["count"] += 1
        return httpx.Response(
            200,
            headers={"Content-Encoding": "gzip"},
            content=b"not-a-gzip-payload",
            request=request,
        )

    with pytest.raises(AcquisitionError, match="encod"):
        acquire_nflverse_pbp(
            season=2024,
            data_dir=tmp_path / "data",
            client=_client(handler),
            retrieved_at_utc=RECEIVED,
            sleeper=lambda _: None,
        )
    assert attempts["count"] == 1
    assert not _current_manifest_path(tmp_path).exists()


def test_unreadable_local_source_raises_acquisition_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = tmp_path / "local.parquet"
    _parquet_bytes(source)

    def boom(*_args: object, **_kwargs: object) -> tuple[str, int]:
        raise OSError("simulated unreadable local source")

    monkeypatch.setattr("gameintel.pipelines.acquire.copy_and_hash", boom)
    with pytest.raises(AcquisitionError, match="local"):
        register_local_pbp(
            source,
            season=2024,
            data_dir=tmp_path / "data",
            retrieved_at_utc=RECEIVED,
        )
    assert not _current_manifest_path(tmp_path).exists()


def _tree_bytes(root: Path) -> dict[str, bytes]:
    if not root.exists():
        return {}
    files: dict[str, bytes] = {}
    for item in sorted(root.rglob("*")):
        if item.is_file() and not item.is_symlink():
            files[str(item.relative_to(root))] = item.read_bytes()
        elif item.is_symlink():
            files[str(item.relative_to(root))] = f"symlink:{item.readlink()}".encode()
    return files


def _prepare_outside(tmp_path: Path, name: str) -> tuple[Path, dict[str, bytes]]:
    outside = tmp_path / name
    outside.mkdir()
    (outside / "sentinel.txt").write_text("keep-outside")
    return outside, _tree_bytes(outside)


def test_snapshot_directory_symlink_cannot_write_outside_data_root(
    tmp_path: Path,
) -> None:
    payload = _parquet_bytes(tmp_path / "source.parquet")
    digest = _sha256(payload)
    data_dir = tmp_path / "data"
    logical = data_dir / "raw" / "nflverse" / "pbp" / "season=2024"
    logical.mkdir(parents=True)
    outside, before = _prepare_outside(tmp_path, "outside-snapshot")
    (logical / f"sha256={digest}").symlink_to(outside)

    with pytest.raises(AcquisitionError):
        acquire_nflverse_pbp(
            season=2024,
            data_dir=data_dir,
            client=_client(_ok_handler(payload)),
            retrieved_at_utc=RECEIVED,
            sleeper=lambda _: None,
        )
    assert _tree_bytes(outside) == before
    assert not (data_dir / "manifests" / "nflverse_pbp_2024.json").exists()


def test_logical_dataset_directory_symlink_cannot_write_outside_data_root(
    tmp_path: Path,
) -> None:
    payload = _parquet_bytes(tmp_path / "source.parquet")
    data_dir = tmp_path / "data"
    logical_parent = data_dir / "raw" / "nflverse" / "pbp"
    logical_parent.mkdir(parents=True)
    outside, before = _prepare_outside(tmp_path, "outside-logical")
    (logical_parent / "season=2024").symlink_to(outside)

    with pytest.raises(AcquisitionError):
        acquire_nflverse_pbp(
            season=2024,
            data_dir=data_dir,
            client=_client(_ok_handler(payload)),
            retrieved_at_utc=RECEIVED,
            sleeper=lambda _: None,
        )
    assert _tree_bytes(outside) == before
    assert not (data_dir / "manifests" / "nflverse_pbp_2024.json").exists()


def test_manifests_directory_symlink_cannot_write_outside_data_root(
    tmp_path: Path,
) -> None:
    payload = _parquet_bytes(tmp_path / "source.parquet")
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    outside, before = _prepare_outside(tmp_path, "outside-manifests")
    (data_dir / "manifests").symlink_to(outside)

    with pytest.raises(AcquisitionError):
        acquire_nflverse_pbp(
            season=2024,
            data_dir=data_dir,
            client=_client(_ok_handler(payload)),
            retrieved_at_utc=RECEIVED,
            sleeper=lambda _: None,
        )
    assert _tree_bytes(outside) == before
    assert not any(outside.glob("*.json"))


def _corrupt_parquet_data_pages(path: Path) -> None:
    payload = bytearray(path.read_bytes())
    assert payload[:4] == b"PAR1"
    assert payload[-4:] == b"PAR1"
    footer_len = int.from_bytes(payload[-8:-4], "little")
    footer_start = len(payload) - 8 - footer_len
    assert footer_start > 4
    for index in range(4, footer_start):
        payload[index] ^= 0xFF
    path.write_bytes(payload)


def test_parquet_data_page_corruption_is_rejected(tmp_path: Path) -> None:
    source = tmp_path / "source.parquet"
    _parquet_bytes(source, rows=8)
    _corrupt_parquet_data_pages(source)
    payload = source.read_bytes()
    assert payload[:4] == b"PAR1"
    assert payload[-4:] == b"PAR1"

    with pytest.raises(AcquisitionError, match="[Pp]arquet"):
        acquire_nflverse_pbp(
            season=2024,
            data_dir=tmp_path / "data",
            client=_client(_ok_handler(payload)),
            retrieved_at_utc=RECEIVED,
            sleeper=lambda _: None,
        )
    assert not (tmp_path / "data" / "manifests" / "nflverse_pbp_2024.json").exists()

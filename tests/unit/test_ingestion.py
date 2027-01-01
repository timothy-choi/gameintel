from __future__ import annotations

import csv
import json
from datetime import UTC, datetime
from pathlib import Path

import polars as pl
import pytest

from gameintel.domain import CanonicalEvent, QuarantineRecord, canonical_event_key
from gameintel.pipelines import (
    IngestionError,
    ingest_nfl_snapshot,
    load_current_nfl_snapshot,
    process_nfl_plays,
    register_local_pbp,
    register_local_schedules,
)

RECEIVED = datetime(2026, 12, 31, 15, 4, 5, tzinfo=UTC)
FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "nfl"
RUN_ID = "run-gi001e-001"


def _play_row(**overrides: object) -> dict[str, object]:
    row: dict[str, object] = {
        "game_id": "SYN_2024_01_AWY_HME",
        "play_id": "250",
        "home_team": "HME",
        "away_team": "AWY",
        "season": "2024",
        "week": "1",
        "season_type": "REG",
        "qtr": "4",
        "time": "00:00",
        "play_type": None,
        "posteam": None,
        "defteam": None,
        "down": None,
        "ydstogo": "0",
        "yardline_100": None,
        "yards_gained": None,
        "desc": "END GAME",
        "order_sequence": "10",
        "play_deleted": "0",
        "total_home_score": "7",
        "total_away_score": "3",
        "home_score": "99",
        "away_score": "99",
    }
    row.update(overrides)
    return row


def _clean_play_rows(season: int = 2024) -> list[dict[str, object]]:
    year = str(season)
    return [
        _play_row(
            game_id=f"SYN_{season}_01_AWY_HME",
            season=year,
            play_id="1",
            order_sequence="1",
            play_type="kickoff",
            posteam="AWY",
            defteam="HME",
            down=None,
            ydstogo="0",
            yardline_100="65",
            yards_gained="0",
            desc="kickoff",
            time="15:00",
            qtr="1",
            total_home_score="0",
            total_away_score="0",
        ),
        _play_row(
            game_id=f"SYN_{season}_01_AWY_HME",
            season=year,
            play_id="250",
            order_sequence="10",
            total_home_score="7",
            total_away_score="3",
        ),
        _play_row(
            game_id=f"SYN_{season}_02_CCC_DDD",
            home_team="DDD",
            away_team="CCC",
            season=year,
            play_id="190",
            order_sequence="8",
            total_home_score="3",
            total_away_score="0",
            desc="END GAME",
        ),
    ]


def _expected_rows(
    season: int = 2024, *, mismatch: bool = False, unfinished: bool = False
) -> list[dict[str, object]]:
    if unfinished:
        return [
            {
                "game_id": f"SYN_{season}_01_AWY_HME",
                "home_score": None,
                "away_score": None,
                "status": "in_progress",
                "season": season,
            },
            {
                "game_id": f"SYN_{season}_02_CCC_DDD",
                "home_score": None,
                "away_score": None,
                "status": "scheduled",
                "season": season,
            },
        ]
    home_one = 8 if mismatch else 7
    return [
        {
            "game_id": f"SYN_{season}_01_AWY_HME",
            "home_score": home_one,
            "away_score": 3,
            "status": "final",
            "season": season,
        },
        {
            "game_id": f"SYN_{season}_02_CCC_DDD",
            "home_score": 3,
            "away_score": 0,
            "status": "final",
            "season": season,
        },
    ]


def _write_parquet(path: Path, rows: list[dict[str, object]]) -> Path:
    pl.DataFrame(rows).write_parquet(path)
    return path


def _fixture_play_rows() -> list[dict[str, object]]:
    with (FIXTURES / "sample_plays.csv").open(newline="") as handle:
        return list(csv.DictReader(handle))


def _prepare_inputs(
    tmp_path: Path,
    *,
    season: int = 2024,
    play_rows: list[dict[str, object]] | None = None,
    expected_rows: list[dict[str, object]] | None = None,
    data_dir: Path | None = None,
) -> tuple[Path, object, object]:
    root = data_dir if data_dir is not None else tmp_path / "data"
    plays = play_rows if play_rows is not None else _clean_play_rows(season)
    expected = expected_rows if expected_rows is not None else _expected_rows(season)
    pbp_source = tmp_path / f"pbp_{season}.parquet"
    schedules_source = tmp_path / f"schedules_{season}.parquet"
    _write_parquet(pbp_source, plays)
    _write_parquet(schedules_source, expected)
    pbp = register_local_pbp(
        pbp_source,
        season=season,
        data_dir=root,
        retrieved_at_utc=RECEIVED,
    )
    schedules = register_local_schedules(
        schedules_source,
        data_dir=root,
        retrieved_at_utc=RECEIVED,
    )
    return root, pbp.manifest, schedules.manifest


def _ingest(
    data_dir: Path,
    pbp_manifest: object,
    expected_manifest: object,
    *,
    season: int = 2024,
    coverage: str = "full_season",
    scoped_game_ids: list[str] | None = None,
    ingestion_run_id: str = RUN_ID,
    transform_version: str | None = None,
    received_at_utc: datetime = RECEIVED,
):
    kwargs: dict[str, object] = {
        "pbp_manifest": pbp_manifest,
        "expected_manifest": expected_manifest,
        "data_dir": data_dir,
        "season": season,
        "coverage": coverage,
        "scoped_game_ids": scoped_game_ids,
        "ingestion_run_id": ingestion_run_id,
        "received_at_utc": received_at_utc,
    }
    if transform_version is not None:
        kwargs["transform_version"] = transform_version
    return ingest_nfl_snapshot(**kwargs)


def _current_path(data_dir: Path, season: int = 2024) -> Path:
    return data_dir / "curated" / "nfl" / f"season={season}" / "CURRENT.json"


def _snapshot_dir(data_dir: Path, ingestion_id: str, season: int = 2024) -> Path:
    return (
        data_dir / "curated" / "nfl" / f"season={season}" / "snapshots" / ingestion_id
    )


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


def _assert_accounting(quality: dict[str, object]) -> None:
    assert quality["input_row_count"] == (
        quality["accepted_event_count"]
        + quality["identical_duplicate_count"]
        + quality["conflicting_duplicate_count"]
        + quality["deleted_event_count"]
        + quality["malformed_row_count"]
    )
    assert quality["quarantine_record_count"] == (
        quality["conflicting_duplicate_count"]
        + quality["deleted_event_count"]
        + quality["malformed_row_count"]
    )


def test_successful_ingestion_publishes_complete_snapshot(tmp_path: Path) -> None:
    data_dir, pbp, expected = _prepare_inputs(tmp_path)
    raw_before = _tree_bytes(data_dir / "raw")
    manifests_before = {
        path.name: path.read_bytes()
        for path in (data_dir / "manifests").glob("nflverse_*.json")
    }

    result = _ingest(data_dir, pbp, expected)

    current = json.loads(_current_path(data_dir).read_text())
    snapshot = _snapshot_dir(data_dir, result.ingestion_id)
    published = load_current_nfl_snapshot(data_dir=data_dir, season=2024)
    assert result.reused_snapshot is False
    assert result.reconciliation_status == "passed"
    assert current["ingestion_id"] == result.ingestion_id
    assert snapshot.is_dir()
    assert (snapshot / "events.parquet").is_file()
    assert (snapshot / "quarantine.jsonl").is_file()
    assert (snapshot / "quality.json").is_file()
    assert (snapshot / "reconciliation.json").is_file()
    assert (snapshot / "output_manifest.json").is_file()
    assert published.ingestion_id == result.ingestion_id
    assert len(published.accepted_events) == result.accepted_event_count
    assert _tree_bytes(data_dir / "raw") == raw_before
    assert {
        path.name: path.read_bytes()
        for path in (data_dir / "manifests").glob("nflverse_*.json")
    } == manifests_before
    _assert_accounting(published.quality)
    identities = [
        canonical_event_key(
            event.source,
            event.external_game_id,
            event.external_event_id,
            event.revision,
        )
        for event in published.accepted_events
    ]
    assert len(identities) == len(set(identities))


def test_canonical_parquet_round_trip_preserves_domain_values(tmp_path: Path) -> None:
    rows = _clean_play_rows()
    rows[0]["time"] = None
    rows[0]["down"] = None
    data_dir, pbp, expected = _prepare_inputs(tmp_path, play_rows=rows)
    processed = process_nfl_plays(
        rows,
        columns=list(rows[0].keys()),
        source="nflverse",
        ingestion_run_id=RUN_ID,
        received_at_utc=RECEIVED,
    )
    result = _ingest(data_dir, pbp, expected)
    published = load_current_nfl_snapshot(data_dir=data_dir, season=2024)

    assert result.accepted_event_count == processed.accepted_event_count
    assert [event.model_dump() for event in published.accepted_events] == [
        event.model_dump() for event in processed.accepted_events
    ]
    first = published.accepted_events[0]
    assert first.clock is None
    assert first.extension is not None
    assert first.extension["down"] is None
    assert first.received_at_utc.tzinfo is not None
    assert first.received_at_utc == RECEIVED
    CanonicalEvent.model_validate(first.model_dump())


def test_empty_quarantine_is_stored_as_empty_jsonl(tmp_path: Path) -> None:
    data_dir, pbp, expected = _prepare_inputs(tmp_path)
    result = _ingest(data_dir, pbp, expected)
    snapshot = _snapshot_dir(data_dir, result.ingestion_id)
    quarantine_path = snapshot / "quarantine.jsonl"
    published = load_current_nfl_snapshot(data_dir=data_dir, season=2024)

    assert result.quarantine_record_count == 0
    assert quarantine_path.is_file()
    assert quarantine_path.read_text() == ""
    assert published.quarantine_records == ()
    assert published.quality["quarantine_record_count"] == 0


def test_nonempty_quarantine_preserves_reason_codes_and_run_id(
    tmp_path: Path,
) -> None:
    expected_rows = json.loads((FIXTURES / "expected_results.json").read_text())[
        "games"
    ]
    for row in expected_rows:
        row["season"] = 2024
        row["game_id"] = row.pop("external_game_id")
    data_dir, pbp, expected = _prepare_inputs(
        tmp_path,
        play_rows=_fixture_play_rows(),
        expected_rows=expected_rows,
    )
    result = _ingest(data_dir, pbp, expected)
    published = load_current_nfl_snapshot(data_dir=data_dir, season=2024)
    reasons = {record.reason_code for record in published.quarantine_records}

    assert result.quarantine_record_count == 3
    assert reasons == {
        "deleted_event",
        "conflicting_duplicate",
        "missing_identity",
    }
    for record in published.quarantine_records:
        QuarantineRecord.model_validate(record.model_dump())
        assert record.ingestion_run_id == RUN_ID
        assert "epa" not in record.raw_payload_excerpt
    _assert_accounting(published.quality)


def test_repeated_equivalent_ingestion_reuses_snapshot(tmp_path: Path) -> None:
    data_dir, pbp, expected = _prepare_inputs(tmp_path)
    first = _ingest(data_dir, pbp, expected, ingestion_run_id="run-first")
    snapshot = _snapshot_dir(data_dir, first.ingestion_id)
    original_manifest = (snapshot / "output_manifest.json").read_text()
    original_events = (snapshot / "events.parquet").read_bytes()
    original_current = _current_path(data_dir).read_text()

    second = _ingest(
        data_dir,
        pbp,
        expected,
        ingestion_run_id="run-second",
        received_at_utc=datetime(2027, 1, 1, tzinfo=UTC),
    )
    published = load_current_nfl_snapshot(data_dir=data_dir, season=2024)

    assert second.reused_snapshot is True
    assert second.ingestion_id == first.ingestion_id
    assert (snapshot / "output_manifest.json").read_text() == original_manifest
    assert (snapshot / "events.parquet").read_bytes() == original_events
    assert _current_path(data_dir).read_text() == original_current
    assert json.loads(original_manifest)["ingestion_run_id"] == "run-first"
    assert len(published.accepted_events) == first.accepted_event_count
    identities = [
        canonical_event_key(
            event.source,
            event.external_game_id,
            event.external_event_id,
            event.revision,
        )
        for event in published.accepted_events
    ]
    assert len(identities) == len(set(identities))


def test_changed_checksum_or_transform_version_is_distinct(tmp_path: Path) -> None:
    data_dir, pbp, expected = _prepare_inputs(tmp_path)
    first = _ingest(data_dir, pbp, expected, ingestion_run_id="run-base")

    changed_rows = _clean_play_rows()
    changed_rows[1]["desc"] = "changed final description"
    changed_source = tmp_path / "pbp_changed.parquet"
    _write_parquet(changed_source, changed_rows)
    changed_pbp = register_local_pbp(
        changed_source,
        season=2024,
        data_dir=data_dir,
        retrieved_at_utc=RECEIVED,
    )
    changed = _ingest(
        data_dir,
        changed_pbp.manifest,
        expected,
        ingestion_run_id="run-changed-input",
    )
    transformed = _ingest(
        data_dir,
        pbp,
        expected,
        ingestion_run_id="run-changed-transform",
        transform_version="gi001.v1",
    )

    assert changed.ingestion_id != first.ingestion_id
    assert transformed.ingestion_id != first.ingestion_id
    assert transformed.ingestion_id != changed.ingestion_id
    current = json.loads(_current_path(data_dir).read_text())
    assert current["ingestion_id"] == transformed.ingestion_id
    assert _snapshot_dir(data_dir, first.ingestion_id).is_dir()
    assert _snapshot_dir(data_dir, changed.ingestion_id).is_dir()


def test_equivalent_normalized_coverage_reuses_identity(tmp_path: Path) -> None:
    data_dir, pbp, expected = _prepare_inputs(tmp_path)
    first = _ingest(
        data_dir,
        pbp,
        expected,
        coverage="partial",
        scoped_game_ids=[" SYN_2024_02_CCC_DDD ", "SYN_2024_01_AWY_HME"],
        ingestion_run_id="run-scope-a",
    )
    second = _ingest(
        data_dir,
        pbp,
        expected,
        coverage="partial",
        scoped_game_ids=["SYN_2024_01_AWY_HME", "SYN_2024_02_CCC_DDD"],
        ingestion_run_id="run-scope-b",
    )
    assert first.ingestion_id == second.ingestion_id
    assert second.reused_snapshot is True


def test_failed_reconciliation_does_not_publish(tmp_path: Path) -> None:
    data_dir, pbp, expected = _prepare_inputs(
        tmp_path, expected_rows=_expected_rows(mismatch=True)
    )
    with pytest.raises(IngestionError, match="reconciliation"):
        _ingest(data_dir, pbp, expected)
    assert not _current_path(data_dir).exists()
    snapshots = data_dir / "curated" / "nfl" / "season=2024" / "snapshots"
    assert not snapshots.exists() or not any(snapshots.iterdir())


def test_not_verified_reconciliation_does_not_publish(tmp_path: Path) -> None:
    data_dir, pbp, expected = _prepare_inputs(
        tmp_path, expected_rows=_expected_rows(unfinished=True)
    )
    with pytest.raises(IngestionError, match="reconciliation"):
        _ingest(data_dir, pbp, expected)
    assert not _current_path(data_dir).exists()


def test_failed_run_preserves_previous_successful_snapshot(tmp_path: Path) -> None:
    data_dir, pbp, expected = _prepare_inputs(tmp_path)
    first = _ingest(data_dir, pbp, expected, ingestion_run_id="run-success")
    current_before = _current_path(data_dir).read_text()
    snapshot_before = _tree_bytes(_snapshot_dir(data_dir, first.ingestion_id))

    bad_expected = tmp_path / "schedules_bad.parquet"
    _write_parquet(bad_expected, _expected_rows(mismatch=True))
    bad_manifest = register_local_schedules(
        bad_expected,
        data_dir=data_dir,
        retrieved_at_utc=RECEIVED,
    )
    with pytest.raises(IngestionError, match="reconciliation"):
        _ingest(
            data_dir,
            pbp,
            bad_manifest.manifest,
            ingestion_run_id="run-failed",
        )

    assert _current_path(data_dir).read_text() == current_before
    assert _tree_bytes(_snapshot_dir(data_dir, first.ingestion_id)) == snapshot_before
    published = load_current_nfl_snapshot(data_dir=data_dir, season=2024)
    assert published.ingestion_id == first.ingestion_id


def test_wrong_source_or_dataset_manifest_is_rejected(tmp_path: Path) -> None:
    data_dir, pbp, expected = _prepare_inputs(tmp_path)
    swapped = pbp.model_copy(update={"dataset": "schedules"})
    with pytest.raises(IngestionError, match="dataset"):
        _ingest(data_dir, swapped, expected, ingestion_run_id="run-wrong-dataset")

    wrong_source = expected.model_copy(update={"source": "other"})
    with pytest.raises(IngestionError, match="source"):
        _ingest(data_dir, pbp, wrong_source, ingestion_run_id="run-wrong-source")

    with pytest.raises(IngestionError):
        _ingest(data_dir, expected, pbp, ingestion_run_id="run-swapped-inputs")
    assert not _current_path(data_dir).exists()


def test_incorrect_requested_season_is_rejected(tmp_path: Path) -> None:
    data_dir, pbp, expected = _prepare_inputs(tmp_path, season=2024)
    with pytest.raises(IngestionError, match="season"):
        _ingest(data_dir, pbp, expected, season=2025, ingestion_run_id="run-season")
    assert not _current_path(data_dir, season=2025).exists()
    assert not _current_path(data_dir, season=2024).exists()


def test_unsafe_and_colliding_ingestion_run_ids_are_rejected(tmp_path: Path) -> None:
    data_dir, pbp, expected = _prepare_inputs(tmp_path)
    for unsafe in ("", "  ", ".", "..", "../escape", "run/id", "run\\id", "run id"):
        with pytest.raises(IngestionError, match="ingestion_run_id"):
            _ingest(data_dir, pbp, expected, ingestion_run_id=unsafe)

    staging = data_dir / "staging" / "run-collision"
    staging.mkdir(parents=True)
    (staging / "sentinel.txt").write_text("keep")
    with pytest.raises(IngestionError, match="collision"):
        _ingest(data_dir, pbp, expected, ingestion_run_id="run-collision")
    assert (staging / "sentinel.txt").read_text() == "keep"
    assert not _current_path(data_dir).exists()


def test_staging_path_alias_into_protected_directories_is_rejected(
    tmp_path: Path,
) -> None:
    data_dir, pbp, expected = _prepare_inputs(tmp_path)
    raw_before = _tree_bytes(data_dir / "raw")
    staging_root = data_dir / "staging"
    if staging_root.exists():
        staging_root.rmdir()
    staging_root.symlink_to(data_dir / "raw")

    with pytest.raises(IngestionError):
        _ingest(data_dir, pbp, expected, ingestion_run_id="run-alias")
    assert _tree_bytes(data_dir / "raw") == raw_before
    assert not _current_path(data_dir).exists()


def test_staging_symlink_cannot_write_outside_data_root(tmp_path: Path) -> None:
    data_dir, pbp, expected = _prepare_inputs(tmp_path)
    outside = tmp_path / "outside-staging"
    outside.mkdir()
    (outside / "sentinel.txt").write_text("keep-outside")
    staging_root = data_dir / "staging"
    if staging_root.exists():
        staging_root.rmdir()
    staging_root.symlink_to(outside)

    with pytest.raises(IngestionError):
        _ingest(data_dir, pbp, expected, ingestion_run_id="run-escape")
    assert (outside / "sentinel.txt").read_text() == "keep-outside"
    assert list(outside.iterdir()) == [outside / "sentinel.txt"]
    assert not _current_path(data_dir).exists()


def test_failure_during_event_writing_preserves_previous_snapshot(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    data_dir, pbp, expected = _prepare_inputs(tmp_path)
    first = _ingest(data_dir, pbp, expected, ingestion_run_id="run-before-write")
    current_before = _current_path(data_dir).read_text()

    def boom(*_args: object, **_kwargs: object) -> None:
        raise OSError("simulated event write failure")

    monkeypatch.setattr("gameintel.pipelines.staging.write_events", boom)
    with pytest.raises(IngestionError):
        _ingest(
            data_dir,
            pbp,
            expected,
            ingestion_run_id="run-event-fail",
            transform_version="gi001.v1",
        )
    assert _current_path(data_dir).read_text() == current_before
    assert load_current_nfl_snapshot(data_dir=data_dir, season=2024).ingestion_id == (
        first.ingestion_id
    )


def test_failure_during_quarantine_writing_does_not_publish(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    data_dir, pbp, expected = _prepare_inputs(tmp_path)

    def boom(*_args: object, **_kwargs: object) -> None:
        raise OSError("simulated quarantine write failure")

    monkeypatch.setattr("gameintel.pipelines.staging.write_quarantine", boom)
    with pytest.raises(IngestionError):
        _ingest(data_dir, pbp, expected, ingestion_run_id="run-quarantine-fail")
    assert not _current_path(data_dir).exists()


def test_failure_during_manifest_writing_does_not_publish(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    data_dir, pbp, expected = _prepare_inputs(tmp_path)

    def boom(*_args: object, **_kwargs: object) -> None:
        raise OSError("simulated manifest write failure")

    monkeypatch.setattr("gameintel.pipelines.staging.write_output_manifest", boom)
    with pytest.raises(IngestionError):
        _ingest(data_dir, pbp, expected, ingestion_run_id="run-manifest-fail")
    assert not _current_path(data_dir).exists()


def test_failure_immediately_before_atomic_publication(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    data_dir, pbp, expected = _prepare_inputs(tmp_path)
    first = _ingest(data_dir, pbp, expected, ingestion_run_id="run-published")
    current_before = _current_path(data_dir).read_text()

    def boom(*_args: object, **_kwargs: object) -> None:
        raise OSError("simulated pre-publication failure")

    monkeypatch.setattr("gameintel.pipelines.publish.publish_snapshot_directory", boom)
    with pytest.raises(IngestionError):
        _ingest(
            data_dir,
            pbp,
            expected,
            ingestion_run_id="run-pre-publish",
            transform_version="gi001.v1",
        )
    assert _current_path(data_dir).read_text() == current_before
    assert load_current_nfl_snapshot(data_dir=data_dir, season=2024).ingestion_id == (
        first.ingestion_id
    )


def test_failure_during_current_pointer_replacement(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    data_dir, pbp, expected = _prepare_inputs(tmp_path)
    first = _ingest(data_dir, pbp, expected, ingestion_run_id="run-old-pointer")
    current_before = _current_path(data_dir).read_text()
    snapshot_before = _tree_bytes(_snapshot_dir(data_dir, first.ingestion_id))

    def boom(*_args: object, **_kwargs: object) -> None:
        raise OSError("simulated pointer replacement failure")

    monkeypatch.setattr("gameintel.pipelines.publish.replace_current_pointer", boom)
    with pytest.raises(IngestionError):
        _ingest(
            data_dir,
            pbp,
            expected,
            ingestion_run_id="run-pointer-fail",
            transform_version="gi001.v1",
        )
    assert _current_path(data_dir).read_text() == current_before
    assert _tree_bytes(_snapshot_dir(data_dir, first.ingestion_id)) == snapshot_before
    published = load_current_nfl_snapshot(data_dir=data_dir, season=2024)
    assert published.ingestion_id == first.ingestion_id


def test_failure_immediately_after_pointer_publication_still_reports_success(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    data_dir, pbp, expected = _prepare_inputs(tmp_path)

    def boom(*_args: object, **_kwargs: object) -> None:
        raise OSError("simulated post-publication cleanup failure")

    monkeypatch.setattr("gameintel.pipelines.ingest.cleanup_after_publication", boom)
    result = _ingest(data_dir, pbp, expected, ingestion_run_id="run-post-commit")
    published = load_current_nfl_snapshot(data_dir=data_dir, season=2024)
    current = json.loads(_current_path(data_dir).read_text())

    assert result.ingestion_id == published.ingestion_id
    assert current["ingestion_id"] == result.ingestion_id
    assert published.reconciliation["status"] == "passed"


def test_interrupted_run_followed_by_retry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    data_dir, pbp, expected = _prepare_inputs(tmp_path)

    def boom(*_args: object, **_kwargs: object) -> None:
        raise OSError("simulated interruption")

    monkeypatch.setattr("gameintel.pipelines.publish.publish_snapshot_directory", boom)
    with pytest.raises(IngestionError):
        _ingest(data_dir, pbp, expected, ingestion_run_id="run-interrupted")
    assert not _current_path(data_dir).exists()
    monkeypatch.undo()

    result = _ingest(data_dir, pbp, expected, ingestion_run_id="run-retry")
    published = load_current_nfl_snapshot(data_dir=data_dir, season=2024)
    assert result.reused_snapshot is False
    assert published.ingestion_id == result.ingestion_id
    assert published.reconciliation["status"] == "passed"


def test_complete_unpublished_snapshot_is_reused_after_verification(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    data_dir, pbp, expected = _prepare_inputs(tmp_path)

    def boom(*_args: object, **_kwargs: object) -> None:
        raise OSError("simulated pointer failure after snapshot publish")

    monkeypatch.setattr("gameintel.pipelines.publish.replace_current_pointer", boom)
    with pytest.raises(IngestionError):
        _ingest(data_dir, pbp, expected, ingestion_run_id="run-unpublished")
    assert not _current_path(data_dir).exists()
    snapshots = list(
        (data_dir / "curated" / "nfl" / "season=2024" / "snapshots").glob("*")
    )
    assert len(snapshots) == 1
    unpublished = snapshots[0]
    original_manifest = (unpublished / "output_manifest.json").read_text()
    monkeypatch.undo()

    result = _ingest(data_dir, pbp, expected, ingestion_run_id="run-recover")
    published = load_current_nfl_snapshot(data_dir=data_dir, season=2024)
    assert result.reused_snapshot is True
    assert published.snapshot_path == unpublished
    assert (unpublished / "output_manifest.json").read_text() == original_manifest


def test_corrupted_published_snapshot_is_not_overwritten(tmp_path: Path) -> None:
    data_dir, pbp, expected = _prepare_inputs(tmp_path)
    first = _ingest(data_dir, pbp, expected, ingestion_run_id="run-good")
    snapshot = _snapshot_dir(data_dir, first.ingestion_id)
    events = snapshot / "events.parquet"
    events.write_bytes(b"not-a-parquet-file")
    current_before = _current_path(data_dir).read_text()

    with pytest.raises(IngestionError, match="corrupt"):
        _ingest(data_dir, pbp, expected, ingestion_run_id="run-corrupt-retry")
    assert events.read_bytes() == b"not-a-parquet-file"
    assert _current_path(data_dir).read_text() == current_before


def test_corrupt_staged_files_are_not_published(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    data_dir, pbp, expected = _prepare_inputs(tmp_path)
    original = __import__(
        "gameintel.pipelines.staging", fromlist=["write_events"]
    ).write_events

    def corrupt(path: Path, events: object, *, data_dir: Path) -> None:
        original(path, events, data_dir=data_dir)
        path.write_bytes(b"truncated")

    monkeypatch.setattr("gameintel.pipelines.staging.write_events", corrupt)
    with pytest.raises(IngestionError):
        _ingest(data_dir, pbp, expected, ingestion_run_id="run-corrupt-stage")
    assert not _current_path(data_dir).exists()


def test_independent_publication_of_two_seasons(tmp_path: Path) -> None:
    data_dir, pbp_2024, expected_2024 = _prepare_inputs(tmp_path, season=2024)
    first = _ingest(
        data_dir, pbp_2024, expected_2024, season=2024, ingestion_run_id="run-2024"
    )
    current_2024 = _current_path(data_dir, 2024).read_text()

    pbp_2025_source = tmp_path / "pbp_2025.parquet"
    _write_parquet(pbp_2025_source, _clean_play_rows(2025))
    pbp_2025 = register_local_pbp(
        pbp_2025_source,
        season=2025,
        data_dir=data_dir,
        retrieved_at_utc=RECEIVED,
    )
    schedules_source = tmp_path / "schedules_both.parquet"
    _write_parquet(schedules_source, _expected_rows(2024) + _expected_rows(2025))
    expected_both = register_local_schedules(
        schedules_source,
        data_dir=data_dir,
        retrieved_at_utc=RECEIVED,
    )
    second = _ingest(
        data_dir,
        pbp_2025.manifest,
        expected_both.manifest,
        season=2025,
        ingestion_run_id="run-2025",
    )

    assert _current_path(data_dir, 2024).read_text() == current_2024
    assert json.loads(_current_path(data_dir, 2024).read_text())["ingestion_id"] == (
        first.ingestion_id
    )
    assert json.loads(_current_path(data_dir, 2025).read_text())["ingestion_id"] == (
        second.ingestion_id
    )
    assert load_current_nfl_snapshot(data_dir=data_dir, season=2024).ingestion_id == (
        first.ingestion_id
    )
    assert load_current_nfl_snapshot(data_dir=data_dir, season=2025).ingestion_id == (
        second.ingestion_id
    )


def test_accounting_invariants_hold_after_persistence(tmp_path: Path) -> None:
    expected_rows = json.loads((FIXTURES / "expected_results.json").read_text())[
        "games"
    ]
    for row in expected_rows:
        row["season"] = 2024
        row["game_id"] = row.pop("external_game_id")
    data_dir, pbp, expected = _prepare_inputs(
        tmp_path,
        play_rows=_fixture_play_rows(),
        expected_rows=expected_rows,
    )
    _ingest(data_dir, pbp, expected)
    published = load_current_nfl_snapshot(data_dir=data_dir, season=2024)
    quality = published.quality
    _assert_accounting(quality)
    assert quality["accepted_event_count"] == len(published.accepted_events)
    assert quality["quarantine_record_count"] == len(published.quarantine_records)
    assert published.output_manifest["accepted_event_count"] == len(
        published.accepted_events
    )
    assert published.reconciliation["status"] == "passed"


def test_checksum_mismatch_against_manifest_is_rejected(tmp_path: Path) -> None:
    data_dir, pbp, expected = _prepare_inputs(tmp_path)
    snapshot = Path(pbp.local_path)
    snapshot.write_bytes(snapshot.read_bytes() + b"x")
    with pytest.raises(IngestionError, match="checksum|integrity"):
        _ingest(data_dir, pbp, expected, ingestion_run_id="run-bad-checksum")
    assert not _current_path(data_dir).exists()


def test_failed_run_diagnostics_are_not_advertised_as_curated(
    tmp_path: Path,
) -> None:
    data_dir, pbp, expected = _prepare_inputs(
        tmp_path, expected_rows=_expected_rows(mismatch=True)
    )
    with pytest.raises(IngestionError):
        _ingest(data_dir, pbp, expected, ingestion_run_id="run-diagnostics")
    report = data_dir / "manifests" / "runs" / "run-diagnostics.json"
    assert report.is_file()
    payload = json.loads(report.read_text())
    assert payload["status"] == "failed"
    assert payload["published"] is False
    assert not _current_path(data_dir).exists()
    with pytest.raises(IngestionError):
        load_current_nfl_snapshot(data_dir=data_dir, season=2024)


def test_recovery_publication_succeeds_when_run_report_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    data_dir, pbp, expected = _prepare_inputs(tmp_path)

    def fail_pointer(*_args: object, **_kwargs: object) -> None:
        raise OSError("simulated initial pointer replacement failure")

    monkeypatch.setattr(
        "gameintel.pipelines.publish.replace_current_pointer", fail_pointer
    )
    with pytest.raises(IngestionError):
        _ingest(data_dir, pbp, expected, ingestion_run_id="run-unpublished")
    assert not _current_path(data_dir).exists()
    snapshots = list(
        (data_dir / "curated" / "nfl" / "season=2024" / "snapshots").glob("*")
    )
    assert len(snapshots) == 1
    unpublished = snapshots[0]
    monkeypatch.undo()

    def fail_report(*_args: object, **_kwargs: object) -> None:
        raise OSError("simulated run-report write failure")

    monkeypatch.setattr("gameintel.pipelines.ingest._write_run_report", fail_report)
    result = _ingest(data_dir, pbp, expected, ingestion_run_id="run-recover-report")
    published = load_current_nfl_snapshot(data_dir=data_dir, season=2024)
    current = json.loads(_current_path(data_dir).read_text())

    assert result.reused_snapshot is True
    assert result.ingestion_id == published.ingestion_id
    assert current["ingestion_id"] == result.ingestion_id
    assert published.snapshot_path == unpublished
    assert published.reconciliation["status"] == "passed"
    assert published.accepted_events


def test_in_root_raw_snapshot_symlink_is_rejected(tmp_path: Path) -> None:
    data_dir, pbp, expected = _prepare_inputs(tmp_path)
    snapshot = Path(pbp.local_path)
    alias = data_dir / "raw" / "pbp-alias.parquet"
    alias.symlink_to(snapshot)
    aliased = pbp.model_copy(update={"local_path": str(alias)})

    with pytest.raises(IngestionError, match="symlink|regular"):
        _ingest(data_dir, aliased, expected, ingestion_run_id="run-inroot-alias")
    assert not _current_path(data_dir).exists()
    assert snapshot.is_file()
    assert not snapshot.is_symlink()


def test_outside_root_raw_snapshot_symlink_is_rejected(tmp_path: Path) -> None:
    data_dir, pbp, expected = _prepare_inputs(tmp_path)
    snapshot = Path(pbp.local_path)
    outside = tmp_path / "outside-pbp.parquet"
    outside.write_bytes(snapshot.read_bytes())
    snapshot.unlink()
    snapshot.symlink_to(outside)

    with pytest.raises(IngestionError, match="symlink|regular|escapes"):
        _ingest(data_dir, pbp, expected, ingestion_run_id="run-outside-alias")
    assert not _current_path(data_dir).exists()
    assert outside.is_file()
    assert snapshot.is_symlink()


def test_expected_raw_snapshot_symlink_substitution_is_rejected(
    tmp_path: Path,
) -> None:
    data_dir, pbp, expected = _prepare_inputs(tmp_path)
    snapshot = Path(pbp.local_path)
    substitute = snapshot.parent / "substitute.parquet"
    substitute.write_bytes(snapshot.read_bytes())
    snapshot.unlink()
    snapshot.symlink_to(substitute)

    with pytest.raises(IngestionError, match="symlink|regular"):
        _ingest(data_dir, pbp, expected, ingestion_run_id="run-expected-symlink")
    assert not _current_path(data_dir).exists()
    assert snapshot.is_symlink()


def test_missing_input_manifest_row_count_is_rejected(tmp_path: Path) -> None:
    data_dir, pbp, expected = _prepare_inputs(tmp_path)
    missing = pbp.model_copy(update={"row_count": None})
    with pytest.raises(IngestionError, match="row count"):
        _ingest(data_dir, missing, expected, ingestion_run_id="run-missing-rows")
    assert not _current_path(data_dir).exists()


def test_incorrect_input_manifest_row_count_is_rejected(tmp_path: Path) -> None:
    data_dir, pbp, expected = _prepare_inputs(tmp_path)
    wrong = expected.model_copy(update={"row_count": pbp.row_count + 10})
    with pytest.raises(IngestionError, match="row count"):
        _ingest(data_dir, pbp, wrong, ingestion_run_id="run-wrong-rows")
    assert not _current_path(data_dir).exists()


def test_symlink_current_pointer_is_rejected(tmp_path: Path) -> None:
    data_dir, pbp, expected = _prepare_inputs(tmp_path)
    first = _ingest(data_dir, pbp, expected, ingestion_run_id="run-pointer-real")
    current = _current_path(data_dir)
    alias_target = data_dir / "curated" / "nfl" / "season=2024" / "CURRENT.real.json"
    current.replace(alias_target)
    current.symlink_to(alias_target)

    with pytest.raises(IngestionError, match="symlink|regular|pointer"):
        load_current_nfl_snapshot(data_dir=data_dir, season=2024)
    with pytest.raises(IngestionError, match="symlink|regular|pointer"):
        _ingest(data_dir, pbp, expected, ingestion_run_id="run-pointer-symlink")
    assert current.is_symlink()
    assert json.loads(alias_target.read_text())["ingestion_id"] == first.ingestion_id


def test_outside_root_current_pointer_symlink_is_rejected(tmp_path: Path) -> None:
    data_dir, pbp, expected = _prepare_inputs(tmp_path)
    _ingest(data_dir, pbp, expected, ingestion_run_id="run-pointer-outside")
    current = _current_path(data_dir)
    outside = tmp_path / "outside-CURRENT.json"
    outside.write_text(current.read_text())
    current.unlink()
    current.symlink_to(outside)

    with pytest.raises(IngestionError, match="symlink|regular|pointer|escapes"):
        load_current_nfl_snapshot(data_dir=data_dir, season=2024)
    with pytest.raises(IngestionError, match="symlink|regular|pointer|escapes"):
        _ingest(data_dir, pbp, expected, ingestion_run_id="run-pointer-escape")
    assert current.is_symlink()
    assert outside.is_file()


def test_output_manifest_row_counts_must_match_decoded_records(
    tmp_path: Path,
) -> None:
    data_dir, pbp, expected = _prepare_inputs(tmp_path)
    result = _ingest(data_dir, pbp, expected, ingestion_run_id="run-row-counts")
    snapshot = _snapshot_dir(data_dir, result.ingestion_id)
    manifest_path = snapshot / "output_manifest.json"
    manifest = json.loads(manifest_path.read_text())
    manifest["files"]["events.parquet"]["row_count"] = (
        manifest["files"]["events.parquet"]["row_count"] + 1
    )
    manifest_path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")

    with pytest.raises(IngestionError, match="row count|corrupt"):
        load_current_nfl_snapshot(data_dir=data_dir, season=2024)
    with pytest.raises(IngestionError, match="row count|corrupt"):
        _ingest(data_dir, pbp, expected, ingestion_run_id="run-row-count-retry")
    published_pointer = json.loads(_current_path(data_dir).read_text())
    assert published_pointer["ingestion_id"] == result.ingestion_id
    assert snapshot.joinpath("events.parquet").is_file()


def test_missing_output_manifest_row_count_is_rejected(tmp_path: Path) -> None:
    data_dir, pbp, expected = _prepare_inputs(tmp_path)
    result = _ingest(data_dir, pbp, expected, ingestion_run_id="run-missing-out-rows")
    snapshot = _snapshot_dir(data_dir, result.ingestion_id)
    manifest_path = snapshot / "output_manifest.json"
    manifest = json.loads(manifest_path.read_text())
    del manifest["files"]["quarantine.jsonl"]["row_count"]
    manifest_path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")

    with pytest.raises(IngestionError, match="row count|corrupt"):
        load_current_nfl_snapshot(data_dir=data_dir, season=2024)


def _tamper_current_pointer(data_dir: Path, **updates: object) -> dict[str, object]:
    path = _current_path(data_dir)
    payload = json.loads(path.read_text())
    payload.update(updates)
    path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n")
    return payload


def test_reuse_rejects_inconsistent_current_expected_checksum(
    tmp_path: Path,
) -> None:
    data_dir, pbp, expected = _prepare_inputs(tmp_path)
    first = _ingest(data_dir, pbp, expected, ingestion_run_id="run-pointer-checksum")
    tampered = _tamper_current_pointer(data_dir, expected_sha256="0" * 64)

    with pytest.raises(IngestionError, match="pointer|inconsistent|checkpoint"):
        _ingest(data_dir, pbp, expected, ingestion_run_id="run-reuse-checksum")
    with pytest.raises(IngestionError, match="pointer|inconsistent|checkpoint|corrupt"):
        load_current_nfl_snapshot(data_dir=data_dir, season=2024)
    current = json.loads(_current_path(data_dir).read_text())
    assert current["expected_sha256"] == tampered["expected_sha256"]
    assert current["ingestion_id"] == first.ingestion_id
    assert _snapshot_dir(data_dir, first.ingestion_id).is_dir()


def test_reuse_rejects_inconsistent_current_transform_version(
    tmp_path: Path,
) -> None:
    data_dir, pbp, expected = _prepare_inputs(tmp_path)
    first = _ingest(data_dir, pbp, expected, ingestion_run_id="run-pointer-transform")
    tampered = _tamper_current_pointer(data_dir, transform_version="gi001.tampered")

    with pytest.raises(IngestionError, match="pointer|inconsistent|checkpoint"):
        _ingest(data_dir, pbp, expected, ingestion_run_id="run-reuse-transform")
    with pytest.raises(IngestionError, match="pointer|inconsistent|checkpoint|corrupt"):
        load_current_nfl_snapshot(data_dir=data_dir, season=2024)
    current = json.loads(_current_path(data_dir).read_text())
    assert current["transform_version"] == tampered["transform_version"]
    assert current["ingestion_id"] == first.ingestion_id
    assert _snapshot_dir(data_dir, first.ingestion_id).is_dir()

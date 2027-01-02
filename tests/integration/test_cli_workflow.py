from __future__ import annotations

import json
from io import StringIO
from pathlib import Path

import polars as pl

from gameintel.cli import main

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "nfl"


def _run(argv: list[str]) -> tuple[int, str, str]:
    stdout = StringIO()
    stderr = StringIO()
    code = main(argv, stdout=stdout, stderr=stderr)
    return code, stdout.getvalue(), stderr.getvalue()


def _fixture_parquets(tmp_path: Path, *, mismatch: bool = False) -> tuple[Path, Path]:
    tmp_path.mkdir(parents=True, exist_ok=True)
    plays = pl.read_csv(FIXTURES / "sample_plays.csv")
    expected = json.loads((FIXTURES / "expected_results.json").read_text())["games"]
    rows = []
    for game in expected:
        rows.append(
            {
                "game_id": game["external_game_id"],
                "home_score": 99 if mismatch else game["home_score"],
                "away_score": game["away_score"],
                "status": game["status"],
                "season": 2024,
            }
        )
    pbp = tmp_path / "fixture_pbp.parquet"
    schedules = tmp_path / "fixture_schedules.parquet"
    plays.write_parquet(pbp)
    pl.DataFrame(rows).write_parquet(schedules)
    return pbp, schedules


def _register_and_ingest(
    data_dir: Path, pbp: Path, schedules: Path
) -> tuple[int, str, str]:
    assert (
        _run(
            [
                "--data-dir",
                str(data_dir),
                "register",
                "--source",
                "nflverse",
                "--dataset",
                "pbp",
                "--season",
                "2024",
                "--path",
                str(pbp),
            ]
        )[0]
        == 0
    )
    assert (
        _run(
            [
                "--data-dir",
                str(data_dir),
                "register",
                "--source",
                "nflverse",
                "--dataset",
                "schedules",
                "--path",
                str(schedules),
            ]
        )[0]
        == 0
    )
    return _run(
        [
            "--data-dir",
            str(data_dir),
            "ingest",
            "--sport",
            "american_football",
            "--league",
            "nfl",
            "--season",
            "2024",
        ]
    )


def test_synthetic_fixture_workflow_is_idempotent(tmp_path: Path) -> None:
    pbp, schedules = _fixture_parquets(tmp_path)
    data_dir = tmp_path / "data"
    first = _register_and_ingest(data_dir, pbp, schedules)
    inspect = _run(
        [
            "--data-dir",
            str(data_dir),
            "inspect",
            "--sport",
            "american_football",
            "--league",
            "nfl",
            "--season",
            "2024",
        ]
    )
    verify = _run(
        [
            "--json",
            "--data-dir",
            str(data_dir),
            "verify",
            "--sport",
            "american_football",
            "--league",
            "nfl",
            "--season",
            "2024",
        ]
    )
    second = _run(
        [
            "--json",
            "--data-dir",
            str(data_dir),
            "ingest",
            "--sport",
            "american_football",
            "--league",
            "nfl",
            "--season",
            "2024",
        ]
    )
    current = data_dir / "curated" / "nfl" / "season=2024" / "CURRENT.json"
    first_pointer = current.read_text()
    payload = json.loads(second[1])
    verify_payload = json.loads(verify[1])

    assert first[0] == 0
    assert "accepted" in first[1].lower()
    assert inspect[0] == 0
    assert verify[0] == 0
    assert verify_payload["ok"] is True
    assert second[0] == 0
    assert payload["reused_snapshot"] is True
    assert current.read_text() == first_pointer


def test_score_mismatch_preserves_previous_checkpoint(tmp_path: Path) -> None:
    pbp, schedules = _fixture_parquets(tmp_path)
    data_dir = tmp_path / "data"
    first = _register_and_ingest(data_dir, pbp, schedules)
    current = data_dir / "curated" / "nfl" / "season=2024" / "CURRENT.json"
    before = current.read_text()
    bad_pbp, bad_schedules = _fixture_parquets(tmp_path / "bad", mismatch=True)
    (tmp_path / "bad").mkdir(exist_ok=True)
    _run(
        [
            "--data-dir",
            str(data_dir),
            "register",
            "--source",
            "nflverse",
            "--dataset",
            "schedules",
            "--path",
            str(bad_schedules),
        ]
    )
    failed = _run(
        [
            "--data-dir",
            str(data_dir),
            "ingest",
            "--sport",
            "american_football",
            "--league",
            "nfl",
            "--season",
            "2024",
        ]
    )
    inspect = _run(
        [
            "--data-dir",
            str(data_dir),
            "inspect",
            "--sport",
            "american_football",
            "--league",
            "nfl",
            "--season",
            "2024",
        ]
    )

    assert first[0] == 0
    assert failed[0] == 1
    assert "reconciliation" in failed[2].lower()
    assert current.read_text() == before
    assert inspect[0] == 0
    assert bad_pbp.is_file()


def test_corrupted_source_snapshot_fails_ingest(tmp_path: Path) -> None:
    pbp, schedules = _fixture_parquets(tmp_path)
    data_dir = tmp_path / "data"
    _register_and_ingest(data_dir, pbp, schedules)
    current = data_dir / "curated" / "nfl" / "season=2024" / "CURRENT.json"
    before = current.read_text()
    manifest = json.loads(
        (data_dir / "manifests" / "nflverse_pbp_2024.json").read_text()
    )
    Path(manifest["local_path"]).write_bytes(b"not-a-parquet-file")
    failed = _run(
        [
            "--data-dir",
            str(data_dir),
            "ingest",
            "--sport",
            "american_football",
            "--league",
            "nfl",
            "--season",
            "2024",
        ]
    )
    verify = _run(
        [
            "--data-dir",
            str(data_dir),
            "verify",
            "--sport",
            "american_football",
            "--league",
            "nfl",
            "--season",
            "2024",
        ]
    )

    assert failed[0] == 1
    assert current.read_text() == before
    assert verify[0] == 0


def test_fixture_flag_registers_parquet_then_ingests(tmp_path: Path) -> None:
    pbp, schedules = _fixture_parquets(tmp_path)
    data_dir = tmp_path / "data"
    assert (
        _run(
            [
                "--data-dir",
                str(data_dir),
                "register",
                "--source",
                "nflverse",
                "--dataset",
                "schedules",
                "--path",
                str(schedules),
            ]
        )[0]
        == 0
    )
    ingested = _run(
        [
            "--data-dir",
            str(data_dir),
            "ingest",
            "--sport",
            "american_football",
            "--league",
            "nfl",
            "--season",
            "2024",
            "--fixture",
            str(pbp),
        ]
    )
    assert ingested[0] == 0
    assert (
        _run(
            [
                "--data-dir",
                str(data_dir),
                "verify",
                "--sport",
                "american_football",
                "--league",
                "nfl",
                "--season",
                "2024",
            ]
        )[0]
        == 0
    )

from __future__ import annotations

import json
import subprocess
import sys
from datetime import UTC, datetime
from io import StringIO
from pathlib import Path

import polars as pl
import pytest

from gameintel.cli import main
from gameintel.pipelines import (
    acquire_nflverse_pbp,
    load_current_source_manifest,
    register_local_pbp,
    register_local_schedules,
)

RECEIVED = datetime(2026, 12, 31, tzinfo=UTC)
FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "nfl"


def _play_rows() -> list[dict[str, object]]:
    return [
        {
            "game_id": "SYN_2024_01_AWY_HME",
            "play_id": "1",
            "home_team": "HME",
            "away_team": "AWY",
            "qtr": "1",
            "time": None,
            "play_type": "kickoff",
            "posteam": "AWY",
            "defteam": "HME",
            "down": None,
            "ydstogo": "0",
            "yardline_100": "65",
            "yards_gained": "0",
            "desc": "kickoff",
            "order_sequence": "1",
            "play_deleted": "0",
            "total_home_score": "0",
            "total_away_score": "0",
        },
        {
            "game_id": "SYN_2024_01_AWY_HME",
            "play_id": "250",
            "home_team": "HME",
            "away_team": "AWY",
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
        },
    ]


def _schedule_rows(*, mismatch: bool = False) -> list[dict[str, object]]:
    return [
        {
            "game_id": "SYN_2024_01_AWY_HME",
            "home_score": 8 if mismatch else 7,
            "away_score": 3,
            "status": "final",
            "season": 2024,
        }
    ]


def _write_sources(tmp_path: Path, *, mismatch: bool = False) -> tuple[Path, Path]:
    pbp = tmp_path / "pbp.parquet"
    schedules = tmp_path / "schedules.parquet"
    pl.DataFrame(_play_rows()).write_parquet(pbp)
    pl.DataFrame(_schedule_rows(mismatch=mismatch)).write_parquet(schedules)
    return pbp, schedules


def _run(argv: list[str]) -> tuple[int, str, str]:
    stdout = StringIO()
    stderr = StringIO()
    code = main(argv, stdout=stdout, stderr=stderr)
    return code, stdout.getvalue(), stderr.getvalue()


def test_help_exits_zero_and_lists_commands() -> None:
    code, stdout, stderr = _run(["--help"])
    assert code == 0
    assert "download" in stdout
    assert "register" in stdout
    assert "ingest" in stdout
    assert "inspect" in stdout
    assert "verify" in stdout
    assert stderr == ""


def test_invalid_arguments_exit_two_before_writes(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    code, stdout, stderr = _run(
        ["--data-dir", str(data_dir), "download", "--source", "nflverse"]
    )
    assert code == 2
    assert stdout == ""
    assert "dataset" in stderr
    assert not data_dir.exists()


def test_pbp_download_requires_season_before_network(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    code, _stdout, stderr = _run(
        [
            "--data-dir",
            str(data_dir),
            "download",
            "--source",
            "nflverse",
            "--dataset",
            "pbp",
        ]
    )
    assert code == 2
    assert "season" in stderr
    assert not data_dir.exists()


def test_json_errors_go_to_stderr(tmp_path: Path) -> None:
    code, stdout, stderr = _run(
        [
            "--json",
            "--data-dir",
            str(tmp_path / "data"),
            "ingest",
            "--sport",
            "american_football",
            "--league",
            "nfl",
            "--season",
            "2024",
        ]
    )
    assert code == 1
    assert stdout == ""
    payload = json.loads(stderr)
    assert payload["ok"] is False
    assert "manifest" in payload["error"]


def test_register_ingest_inspect_verify_and_json_output(tmp_path: Path) -> None:
    pbp, schedules = _write_sources(tmp_path)
    data_dir = tmp_path / "data"
    register_pbp = _run(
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
    )
    register_schedules = _run(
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
    )
    ingest = _run(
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
    inspect = _run(
        [
            "--json",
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

    assert register_pbp[0] == 0
    assert register_schedules[0] == 0
    assert ingest[0] == 0
    ingest_payload = json.loads(ingest[1])
    assert ingest[2] == ""
    assert ingest_payload["ok"] is True
    assert ingest_payload["accepted_event_count"] == 2
    assert ingest_payload["quarantine_record_count"] == 0
    assert ingest_payload["reconciliation_status"] == "passed"
    assert ingest_payload["reused_snapshot"] is False
    inspect_payload = json.loads(inspect[1])
    assert inspect[0] == 0
    assert inspect_payload["ingestion_id"] == ingest_payload["ingestion_id"]
    assert verify[0] == 0
    assert "verified" in verify[1].lower()


def test_csv_registration_is_rejected(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    code, stdout, stderr = _run(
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
            str(FIXTURES / "sample_plays.csv"),
        ]
    )
    assert code == 2
    assert stdout == ""
    assert "parquet" in stderr.lower()
    assert not (data_dir / "manifests" / "nflverse_pbp_2024.json").exists()


def test_missing_manifest_does_not_download(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    called = {"download": False}

    def boom(*_args: object, **_kwargs: object) -> None:
        called["download"] = True
        raise AssertionError("ingest must not download replacement datasets")

    monkeypatch.setattr("gameintel.cli.acquire_nflverse_pbp", boom)
    monkeypatch.setattr("gameintel.cli.acquire_nflverse_schedules", boom)
    code, _stdout, stderr = _run(
        [
            "--data-dir",
            str(tmp_path / "data"),
            "ingest",
            "--sport",
            "american_football",
            "--league",
            "nfl",
            "--season",
            "2024",
        ]
    )
    assert code == 1
    assert called["download"] is False
    assert "manifest" in stderr.lower()


def test_malformed_manifest_is_rejected(tmp_path: Path) -> None:
    pbp, schedules = _write_sources(tmp_path)
    data_dir = tmp_path / "data"
    register_local_pbp(pbp, season=2024, data_dir=data_dir, retrieved_at_utc=RECEIVED)
    register_local_schedules(schedules, data_dir=data_dir, retrieved_at_utc=RECEIVED)
    (data_dir / "manifests" / "nflverse_pbp_2024.json").write_text("{broken")
    with pytest.raises(Exception, match="manifest"):
        load_current_source_manifest(
            data_dir=data_dir, source="nflverse", dataset="pbp", season=2024
        )
    code, _stdout, stderr = _run(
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
    assert code == 1
    assert "manifest" in stderr.lower()


def test_inconsistent_manifest_dataset_is_rejected(tmp_path: Path) -> None:
    pbp, schedules = _write_sources(tmp_path)
    data_dir = tmp_path / "data"
    registered = register_local_pbp(
        pbp, season=2024, data_dir=data_dir, retrieved_at_utc=RECEIVED
    )
    register_local_schedules(schedules, data_dir=data_dir, retrieved_at_utc=RECEIVED)
    path = data_dir / "manifests" / "nflverse_pbp_2024.json"
    payload = json.loads(path.read_text())
    payload["dataset"] = "schedules"
    path.write_text(json.dumps(payload))
    with pytest.raises(Exception, match="dataset"):
        load_current_source_manifest(
            data_dir=data_dir, source="nflverse", dataset="pbp", season=2024
        )
    assert registered.manifest.dataset == "pbp"


def test_download_uses_mocked_http(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pbp, _schedules = _write_sources(tmp_path)
    payload = pbp.read_bytes()

    def fake_acquire(**kwargs: object):
        kwargs = dict(kwargs)
        kwargs["client"] = __import__("httpx").Client(
            transport=__import__("httpx").MockTransport(
                lambda request: __import__("httpx").Response(
                    200, content=payload, request=request
                )
            )
        )
        kwargs["sleeper"] = lambda _seconds: None
        return acquire_nflverse_pbp(**kwargs)

    monkeypatch.setattr("gameintel.cli.acquire_nflverse_pbp", fake_acquire)
    data_dir = tmp_path / "data"
    code, stdout, stderr = _run(
        [
            "--json",
            "--data-dir",
            str(data_dir),
            "download",
            "--source",
            "nflverse",
            "--dataset",
            "pbp",
            "--season",
            "2024",
        ]
    )
    result = json.loads(stdout)
    assert code == 0
    assert stderr == ""
    assert result["ok"] is True
    assert result["dataset"] == "pbp"
    assert result["row_count"] == 2
    assert (data_dir / "manifests" / "nflverse_pbp_2024.json").is_file()


def test_failed_refresh_preserves_previous_manifest(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pbp, _schedules = _write_sources(tmp_path)
    data_dir = tmp_path / "data"
    register_local_pbp(pbp, season=2024, data_dir=data_dir, retrieved_at_utc=RECEIVED)
    before = (data_dir / "manifests" / "nflverse_pbp_2024.json").read_text()

    def fail_refresh(**_kwargs: object) -> None:
        raise __import__(
            "gameintel.pipelines", fromlist=["AcquisitionError"]
        ).AcquisitionError("simulated refresh failure")

    monkeypatch.setattr("gameintel.cli.acquire_nflverse_pbp", fail_refresh)
    code, stdout, stderr = _run(
        [
            "--data-dir",
            str(data_dir),
            "download",
            "--source",
            "nflverse",
            "--dataset",
            "pbp",
            "--season",
            "2024",
            "--refresh",
        ]
    )
    assert code == 1
    assert stdout == ""
    assert "refresh" in stderr.lower() or "simulated" in stderr.lower()
    assert (data_dir / "manifests" / "nflverse_pbp_2024.json").read_text() == before


def test_console_entry_point_help() -> None:
    completed = subprocess.run(
        [sys.executable, "-m", "gameintel.cli", "--help"],
        check=False,
        capture_output=True,
        text=True,
    )
    assert completed.returncode == 0
    assert "download" in completed.stdout


def _forbid_acquisition(monkeypatch: pytest.MonkeyPatch) -> dict[str, bool]:
    called = {"network": False}

    def boom(*_args: object, **_kwargs: object) -> None:
        called["network"] = True
        raise AssertionError("acquisition must not run for invalid seasons")

    monkeypatch.setattr("gameintel.cli.acquire_nflverse_pbp", boom)
    monkeypatch.setattr("gameintel.cli.acquire_nflverse_schedules", boom)
    monkeypatch.setattr("gameintel.cli.register_local_pbp", boom)
    monkeypatch.setattr("gameintel.cli.register_local_schedules", boom)
    return called


@pytest.mark.parametrize("season", ["0", "-1"])
@pytest.mark.parametrize("command", ["download", "register"])
def test_non_positive_pbp_season_is_rejected_before_side_effects(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    command: str,
    season: str,
) -> None:
    called = _forbid_acquisition(monkeypatch)
    data_dir = tmp_path / "data"
    argv = [
        "--data-dir",
        str(data_dir),
        command,
        "--source",
        "nflverse",
        "--dataset",
        "pbp",
        "--season",
        season,
    ]
    if command == "register":
        source = tmp_path / "pbp.parquet"
        pl.DataFrame(_play_rows()).write_parquet(source)
        argv.extend(["--path", str(source)])
    code, stdout, stderr = _run(argv)
    assert code == 2
    assert stdout == ""
    assert "season" in stderr.lower()
    assert called["network"] is False
    assert not data_dir.exists()
    assert list(tmp_path.glob("data/**/*")) == []


def test_installed_console_script_help() -> None:
    script = Path(sys.executable).parent / "gameintel"
    completed = subprocess.run(
        [str(script), "--help"],
        check=False,
        capture_output=True,
        text=True,
    )
    assert script.is_file()
    assert completed.returncode == 0
    assert "download" in completed.stdout
    assert "ingest" in completed.stdout
    assert completed.stderr == ""


def test_json_argparse_failures_write_json_to_stderr(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    code, stdout, stderr = _run(
        ["--json", "--data-dir", str(data_dir), "download", "--source", "nflverse"]
    )
    assert code == 2
    assert stdout == ""
    payload = json.loads(stderr)
    assert payload["ok"] is False
    assert payload["error"]
    assert not data_dir.exists()


def test_human_argparse_failures_remain_human_readable(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    code, stdout, stderr = _run(
        ["--data-dir", str(data_dir), "download", "--source", "nflverse"]
    )
    assert code == 2
    assert stdout == ""
    assert stderr
    with pytest.raises(json.JSONDecodeError):
        json.loads(stderr)
    assert not data_dir.exists()

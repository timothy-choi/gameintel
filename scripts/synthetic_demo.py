"""Run the synthetic GameIntel CLI workflow without real sports data."""

from __future__ import annotations

import argparse
import subprocess
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from generate_synthetic_fixtures import generate


def _run(args: list[str]) -> None:
    completed = subprocess.run(args, check=False)
    if completed.returncode != 0:
        raise SystemExit(completed.returncode)


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Run a deterministic synthetic GameIntel CLI demonstration."
    )
    parser.add_argument("--season", type=int, default=2024)
    args = parser.parse_args()
    repo = Path(__file__).resolve().parents[1]
    with tempfile.TemporaryDirectory(prefix="gameintel-demo-") as tmp:
        root = Path(tmp)
        fixtures = root / "fixtures"
        data_dir = root / "data"
        pbp_path, schedules_path = generate(fixtures, season=args.season)
        base = ["uv", "run", "gameintel", "--data-dir", str(data_dir)]
        _run(
            [
                *base,
                "register",
                "--source",
                "nflverse",
                "--dataset",
                "pbp",
                "--season",
                str(args.season),
                "--path",
                str(pbp_path),
            ]
        )
        _run(
            [
                *base,
                "register",
                "--source",
                "nflverse",
                "--dataset",
                "schedules",
                "--path",
                str(schedules_path),
            ]
        )
        _run(
            [
                *base,
                "ingest",
                "--sport",
                "american_football",
                "--league",
                "nfl",
                "--season",
                str(args.season),
            ]
        )
        _run(
            [
                *base,
                "inspect",
                "--sport",
                "american_football",
                "--league",
                "nfl",
                "--season",
                str(args.season),
            ]
        )
        _run(
            [
                *base,
                "verify",
                "--sport",
                "american_football",
                "--league",
                "nfl",
                "--season",
                str(args.season),
            ]
        )
        _run(
            [
                *base,
                "ingest",
                "--sport",
                "american_football",
                "--league",
                "nfl",
                "--season",
                str(args.season),
            ]
        )
    print(f"synthetic demo completed from {repo}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

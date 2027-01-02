"""Generate Parquet files from committed synthetic CSV fixtures."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import polars as pl

FIXTURES = Path(__file__).resolve().parents[1] / "tests" / "fixtures" / "nfl"


def generate(output_dir: Path, *, season: int = 2024) -> tuple[Path, Path]:
    output_dir.mkdir(parents=True, exist_ok=True)
    plays = pl.read_csv(FIXTURES / "sample_plays.csv")
    expected = json.loads((FIXTURES / "expected_results.json").read_text())["games"]
    schedules = pl.DataFrame(
        [
            {
                "game_id": game["external_game_id"],
                "home_score": game["home_score"],
                "away_score": game["away_score"],
                "status": game["status"],
                "season": season,
            }
            for game in expected
        ]
    )
    pbp_path = output_dir / f"synthetic_pbp_{season}.parquet"
    schedules_path = output_dir / "synthetic_schedules.parquet"
    plays.write_parquet(pbp_path)
    schedules.write_parquet(schedules_path)
    return pbp_path, schedules_path


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Generate synthetic Parquet fixtures for the GameIntel demo."
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path("tmp/synthetic-fixtures"),
        help="Directory for generated Parquet files.",
    )
    parser.add_argument("--season", type=int, default=2024)
    args = parser.parse_args()
    pbp_path, schedules_path = generate(args.output_dir, season=args.season)
    print(pbp_path)
    print(schedules_path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

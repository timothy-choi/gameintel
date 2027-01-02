# GameIntel

GameIntel is a multi-sport research laboratory that turns authorized historical game events into reproducible analyses, replays, simulations, and later evidence-backed AI reports. It is a learning and portfolio project, not a sports news site or scoreboard clone.

## Current status

GI-001F is complete. GI-002A adds baseball extension validation and Retrosheet play mapping. MLB acquisition, publication, and CLI support are not implemented yet.

Present now:

- Modular monolith package layout
- Canonical Pydantic models for games, events, manifests, NFL extensions, baseball extensions, and quarantine records
- NFL adapter that maps source rows onto canonical events
- Retrosheet adapter that maps synthetic MLB play rows onto canonical events
- Raw nflverse download, local Parquet registration, immutable snapshots, and source manifests
- In-memory row processing, duplicate classification, quarantine records, quality counts, and score reconciliation
- Staged curated outputs, atomic snapshot publication, and season-specific current pointers
- CLI commands for download, registration, ingestion, inspection, and verification
- Synthetic NFL, MLB, and non-NFL fixtures
- Unit, contract, and CLI integration tests
- GitHub Actions CI
- Architecture notes, data-source assessment, ADRs, and the GI-001 and GI-002 specifications

Not implemented yet:

- MLB ZIP acquisition, processing, reconciliation, publication, and CLI
- PostgreSQL / FastAPI
- Metrics, replay, simulation, ML, RAG, or agents
- Live data, cloud deployment, or a web UI

## Architecture

GameIntel is a modular monolith. Domain models stay independent of I/O. Sport adapters map source rows onto those models. Pipelines acquire, process, reconcile, and publish local files. The CLI calls those public pipeline APIs.

```text
src/gameintel/
  domain/          canonical contracts; no I/O
  adapters/nfl/    nflverse mapping onto canonical events
  adapters/mlb/    Retrosheet mapping onto canonical events
  pipelines/       acquisition, processing, reconciliation, and publication
  cli.py           command-line interface
```

See [docs/architecture.md](docs/architecture.md).

## Setup

Python 3.12+ is required. [uv](https://docs.astral.sh/uv/) is the recommended package manager.

```bash
uv sync --extra dev
uv run ruff check .
uv run ruff format --check .
uv run mypy src
uv run pytest
```

Fallback without uv:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
ruff check .
mypy src
pytest
```

Copy `.env.example` to `.env` only if you want local path overrides. Do not put credentials in git.

## CLI

The installed console script is `gameintel`. Local registration and fixture ingestion accept Parquet files only.

```bash
uv run gameintel --help
uv run gameintel download --source nflverse --dataset pbp --season 2024
uv run gameintel download --source nflverse --dataset schedules
uv run gameintel download --source nflverse --dataset pbp --season 2024 --refresh
uv run gameintel register --source nflverse --dataset pbp --season 2024 --path path/to/play_by_play_2024.parquet
uv run gameintel register --source nflverse --dataset schedules --path path/to/games.parquet
uv run gameintel ingest --sport american_football --league nfl --season 2024
uv run gameintel inspect --sport american_football --league nfl --season 2024
uv run gameintel verify --sport american_football --league nfl --season 2024
```

`--data-dir` overrides `GAMEINTEL_DATA_DIR` and the default `data` directory. `--json` writes JSON to stdout and errors to stderr.

Successful ingest output reports ingestion identity, accepted and quarantine counts, reconciliation status, reuse, and publication path. A failed acquisition, reconciliation, publication, or verification exits nonzero and does not report success.

## Synthetic demonstration

A fresh checkout can run the full workflow without real sports data:

```bash
uv run python scripts/synthetic_demo.py
```

That script generates Parquet files from `tests/fixtures/nfl/sample_plays.csv` and `tests/fixtures/nfl/expected_results.json`, then registers, ingests, inspects, verifies, and re-ingests in a temporary data directory.

Equivalent manual steps, using an isolated temporary directory:

```bash
DEMO_DIR="$(mktemp -d)"
uv run python scripts/generate_synthetic_fixtures.py --output-dir "$DEMO_DIR/fixtures"
uv run gameintel --data-dir "$DEMO_DIR/data" register --source nflverse --dataset pbp --season 2024 --path "$DEMO_DIR/fixtures/synthetic_pbp_2024.parquet"
uv run gameintel --data-dir "$DEMO_DIR/data" register --source nflverse --dataset schedules --path "$DEMO_DIR/fixtures/synthetic_schedules.parquet"
uv run gameintel --data-dir "$DEMO_DIR/data" ingest --sport american_football --league nfl --season 2024
uv run gameintel --data-dir "$DEMO_DIR/data" inspect --sport american_football --league nfl --season 2024
uv run gameintel --data-dir "$DEMO_DIR/data" verify --sport american_football --league nfl --season 2024
```

Example ingest summary:

```text
ingest passed: accepted=18 quarantine=3 id=<ingestion_id> reused=False path=<data-dir>/curated/nfl/season=2024/snapshots/<ingestion_id>
```

`accepted=18` and `quarantine=3` are the synthetic fixture counts: identical duplicates are counted but not quarantined, while deleted, conflicting, and malformed rows are quarantined. `reused=False` means a new snapshot was published. A repeated equivalent ingest reports `reused=True`.

## Authorized 2024 local workflow

Real nflverse files stay in gitignored local storage. After the files are available:

```bash
uv run gameintel register --source nflverse --dataset pbp --season 2024 --path data/raw/nflverse/pbp/season=2024/play_by_play_2024.parquet
uv run gameintel register --source nflverse --dataset schedules --path data/raw/nflverse/schedules/games.parquet
uv run gameintel ingest --sport american_football --league nfl --season 2024
uv run gameintel verify --sport american_football --league nfl --season 2024
```

Download can replace registration when network access is available:

```bash
uv run gameintel download --source nflverse --dataset pbp --season 2024
uv run gameintel download --source nflverse --dataset schedules
```

## Storage layout

```text
data/raw/nflverse/pbp/season=<season>/sha256=<digest>/play_by_play_<season>.parquet
data/raw/nflverse/schedules/sha256=<digest>/games.parquet
data/manifests/nflverse_pbp_<season>.json
data/manifests/nflverse_schedules.json
data/manifests/runs/<run_id>.json
data/staging/<run_id>/
data/curated/nfl/season=<season>/snapshots/<ingestion_id>/
data/curated/nfl/season=<season>/CURRENT.json
```

Readers follow `CURRENT.json`. Failed runs do not advance that pointer.

## Known limitations

- NFL ingestion is implemented end to end; GI-002A maps MLB rows only
- Local registration accepts Parquet, not CSV
- Ingest uses already verified snapshots and does not download replacements
- Publication assumes a single writer
- Atomic rename provides visibility atomicity, not power-loss `fsync` durability
- Full revision history is deferred
- Coverage claims are limited to loaded records
- Residual nflverse upstream rights remain documented in [docs/data_sources.md](docs/data_sources.md)

## Data attribution

Play-by-play data from nflverse (https://github.com/nflverse/nflverse-data), built with nflfastR, licensed under CC BY 4.0 (https://creativecommons.org/licenses/by/4.0/). GameIntel transformed the source files into a canonical event model. nflverse does not endorse this project.

Schedule data, when used for independent final-score labels, are maintained in Lee Sharpe's nfldata and published through nflverse.

Raw source files stay in local `data/` directories and are not committed. See [docs/data_sources.md](docs/data_sources.md).

Retrosheet mapping in GI-002A uses synthetic fixtures only. When Retrosheet data are used, the required notice is:

> The information used here was obtained free of charge from and is copyrighted by Retrosheet. Interested parties may contact Retrosheet at "www.retrosheet.org".

## Documentation

- [docs/architecture.md](docs/architecture.md)
- [docs/data_sources.md](docs/data_sources.md)
- [docs/adr/](docs/adr/)
- [specs/GI-001.md](specs/GI-001.md)
- [specs/GI-002.md](specs/GI-002.md)
- [AGENTS.md](AGENTS.md)

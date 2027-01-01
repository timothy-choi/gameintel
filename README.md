# GameIntel

GameIntel is a multi-sport research laboratory that turns authorized historical game events into reproducible analyses, replays, simulations, and later evidence-backed AI reports. It is a learning and portfolio project, not a sports news site or scoreboard clone.

## Current status

GI-001E: canonical models, NFL adapter mapping, raw data acquisition, in-memory processing, and atomic curated publication.

Present now:

- Modular monolith package layout
- Canonical Pydantic models for games, events, manifests, NFL extensions, and quarantine records
- NFL adapter that maps source rows onto canonical events
- Raw nflverse download, local registration, immutable snapshots, and source manifests
- In-memory row processing, duplicate classification, quarantine records, quality counts, and score reconciliation
- Staged curated outputs, atomic snapshot publication, and season-specific current pointers
- Synthetic NFL and non-NFL fixtures
- Unit and contract tests for the domain models, NFL adapter, acquisition, processing, reconciliation, and publication
- Architecture notes, data-source assessment, ADRs, and the GI-001 specification

Not implemented yet:

- CLI commands
- Second sport adapter
- PostgreSQL / FastAPI
- Metrics, replay, simulation, ML, RAG, or agents
- Live data, cloud deployment, or a web UI

## Learning goals

This repository is meant to build practical experience in:

- Data engineering: provenance, validation, deduplication, and replayable transforms
- Applied AI and machine learning, after the data contract is stable
- Production-ready software engineering
- Specification-driven, AI-assisted development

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

## Planned GI-001 commands

These commands are specified for later GI-001 slices. They are not available after GI-001E:

```bash
uv run gameintel download --source nflverse --dataset pbp --season 2024
uv run gameintel download --source nflverse --dataset schedules
uv run gameintel ingest --sport american_football --league nfl --fixture <path>
uv run gameintel ingest --sport american_football --league nfl --source nflverse --season 2024
```

The console script `gameintel` will be added only when GI-001 implements `gameintel.cli:main`. Until then, do not expect those commands to run.

## Data attribution

Play-by-play data from nflverse (https://github.com/nflverse/nflverse-data), built with nflfastR, licensed under CC BY 4.0 (https://creativecommons.org/licenses/by/4.0/). GameIntel will transform the source files into a canonical event model. nflverse does not endorse this project.

Schedule data, when used for independent final-score labels, are maintained in Lee Sharpe's nfldata and published through nflverse.

Raw source files stay in local `data/` directories and are not committed. See [docs/data_sources.md](docs/data_sources.md).

## Documentation

- [docs/architecture.md](docs/architecture.md)
- [docs/data_sources.md](docs/data_sources.md)
- [docs/adr/](docs/adr/)
- [specs/GI-001.md](specs/GI-001.md)
- [AGENTS.md](AGENTS.md)

# GameIntel agent instructions

GameIntel is a modular monolith for multi-sport historical analytics. The blueprint is the product requirements source. Work from specs, keep changes bounded, and do not implement later-phase systems early.

## Current scope

GI-001D is approved: in-memory row processing, duplicate classification, quarantine records, quality counts, and independent score reconciliation on top of the GI-001A/B/C contracts.

Allowed now:

- `src/gameintel/domain/` Pydantic models and identity helpers
- `src/gameintel/adapters/nfl/` source mapping
- `src/gameintel/pipelines/` download, hashing, raw snapshots, manifests, processing, quarantine records, and reconciliation
- Synthetic fixtures under `tests/fixtures/`
- Unit and contract tests for domain models, the NFL adapter, acquisition, processing, and reconciliation

Do not implement durable curated publication, success-checkpoint persistence, database persistence, CLI functionality, or later GI-001 tasks until those slices are approved.

Do not add Kafka, Airflow, Redis, LangGraph, cloud infrastructure, FastAPI, PostgreSQL, dbt, live feeds, or a second sport adapter unless a new spec is approved.

## Architecture boundaries

- `src/gameintel/domain/`: canonical models and keys. No I/O, adapters, or pipelines.
- `src/gameintel/adapters/`: source mapping only. May import domain models.
- `src/gameintel/pipelines/`: download, hashing, manifests, ingest, quarantine.
- `src/gameintel/cli.py`: command-line entry points, added only with GI-001.
- Domain must not import adapters or pipelines.
- Tests import public package APIs and use synthetic fixtures.

Ask before changing the shared canonical schema.

Canonical identity uses distinct sport and league fields, for example `sport_id=american_football` and `league_id=nfl`.

## Data and security

- Never commit credentials, API keys, `.env`, or raw/restricted datasets.
- Keep source files in gitignored `data/` paths.
- Tests must not make network calls.
- Do not log secrets or full raw payloads.
- Do not use FTN charting data.
- Do not claim coverage beyond loaded records.
- Reconcile final scores against independently sourced expected results, not against the same event file being ingested.

## Spec-first workflow

1. Read the relevant spec in `specs/`.
2. Propose a plan and wait for approval before implementation.
3. Implement only the approved scope.
4. Run checks and report actual results. Never claim tests passed unless they were executed.
5. Update docs when behavior or decisions change.

## Checks

```bash
uv run ruff check .
uv run ruff format --check .
uv run mypy src
uv run pytest
```

## Definition of done

- Spec acceptance criteria are met or explicitly deferred
- Tests, lint, and type checks were actually run
- No secrets or raw source files were added to git
- README, architecture, data-source notes, and the spec still match the code
- Known limits and unverified data-rights items remain documented
- Documented CLI commands exist only after they are implemented

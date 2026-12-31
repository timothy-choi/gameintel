# ADR 0001: Modular monolith

## Status

Accepted for Phase 0.

## Context

The blueprint requires a modular monolith first. Early work is repository setup, contracts, and later historical ingestion, not distributed processing.

## Decision

Implement GameIntel as one Python package under `src/gameintel/` with domain, adapter, and pipeline modules. Document later product areas instead of scaffolding empty services. CLI code is added with GI-001, not during setup.

## Alternatives

- Blueprint root folders (`app/`, `adapters/`, `pipelines/`): closer to the original sketch, weaker packaging and import isolation.
- Microservices or a broker: premature for historical file ingestion.

## Consequences

Imports stay explicit, tests can target one package, and later modules can be added without splitting deployables.

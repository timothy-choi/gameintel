# ADR 0003: Canonical event envelope

## Status

Accepted as `canonical.v0` for GI-001. Schema changes require approval. Models are specified, not implemented, in Phase 0.

## Context

The blueprint asks for a shared game/event envelope with typed sport-specific attributes. NFL downs and soccer events should not be forced into one misleading unit. Sport and league are different concepts.

## Decision

Use a shared `CanonicalEvent` plus an `extension` payload. Distinguish:

- `sport_id=american_football`
- `league_id=nfl`

Unique key:

`(source, external_game_id, external_event_id, revision)`

Duplicate handling:

- Identical payload for the same external identity is an identical duplicate.
- Different payload for the same external identity is a conflicting duplicate and must be quarantined.

GI-001 persists `revision=1` for the first accepted payload. Full correction history across later snapshots is deferred to a follow-up task.

## Alternatives

- One wide universal event table: simpler joins, misleading sport semantics.
- Treating `nfl` as both sport and league: blocks later NCAA or other American-football competitions.
- Sport-specific event tables only: easier adapters, weaker multi-sport contract.

## Consequences

A second sport can reuse identity, sequence, score, and provenance fields. GI-001 must not add a second adapter yet, but the envelope must not require American-football fields.

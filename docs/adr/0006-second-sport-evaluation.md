# ADR 0006: Second-sport evaluation without implementation

## Status

Accepted for Phase 0. GI-002 later selected Retrosheet; see `specs/GI-002.md`.

## Context

The blueprint recommends soccer next, with MLB as an alternative. Phase 0 must evaluate authorized sources before any second adapter is built.

## Decision

Evaluate both StatsBomb Open Data and Retrosheet during Phase 0. Do not download restricted files into git, and do not implement either adapter yet.

Current reading:

- StatsBomb has a useful soccer event model, but the user agreement restricts redistribution and commercial exploitation and requires logo attribution.
- Retrosheet allows broad use with a prominent required notice, and is the stronger candidate if public-demo rights dominate.

The product preference for soccer remains open until those rights constraints are accepted or rejected.

## Consequences

GI-001 stays NFL-only. A later spec will choose the second source after this evaluation is reviewed.

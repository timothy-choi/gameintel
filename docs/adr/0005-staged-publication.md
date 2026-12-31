# ADR 0005: Staged curated publication

## Status

Accepted for GI-001. Implementation is deferred until GI-001 is approved.

## Context

A failed or interrupted ingest must not leave readers with a mix of old and new curated files, or with a truncated Parquet write presented as success.

## Decision

GI-001 will write candidate curated outputs and quarantine files to a run-specific staging directory. Only after validation, independent score reconciliation, and a successful durable write will the run publish those files to the curated paths and advance the success checkpoint.

If the run fails or is interrupted before publication:

- previously published curated outputs remain the last successful snapshot
- staging files may remain for diagnosis
- the success checkpoint is not advanced

## Alternatives

- Write directly to curated paths: simpler, but an interrupted write can publish a partial file.
- Database transactions: stronger later, out of scope while GI-001 uses local files.

## Consequences

Idempotent re-runs replace a published snapshot only after a complete successful run. Tests must include a simulated interruption before publication.

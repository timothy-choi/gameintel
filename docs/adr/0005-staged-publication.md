# ADR 0005: Staged curated publication

## Status

Accepted for GI-001. Implemented in GI-001E.

## Context

A failed or interrupted ingest must not leave readers with a mix of old and new curated files, or with a truncated Parquet write presented as success.

## Decision

GI-001 writes candidate curated outputs and quarantine files to a run-specific staging directory. Only after validation, passed independent score reconciliation, and a successful durable write does the run publish an immutable season snapshot directory and atomically replace `data/curated/nfl/season=<season>/CURRENT.json`.

That pointer replacement is the publication commit point on every path, including recovery of a complete unpublished snapshot, and the only success checkpoint. Readers follow `CURRENT.json` and must not assemble a snapshot from independently replaced files. `CURRENT.json` must be a regular file in its season directory. GI-001 assumes a single ingestion writer.

Atomic directory rename and pointer replacement make a complete snapshot visible or leave the previous pointer unchanged. They do not by themselves guarantee power-loss durability without `fsync`.

If the run fails or is interrupted before publication:

- previously published curated outputs remain the last successful snapshot
- staging files and failed-run reports may remain for diagnosis
- unpublished complete snapshots may be reused only after verification
- corrupted published snapshots are not silently overwritten
- the success checkpoint is not advanced

Post-publication cleanup or diagnostic failures must not report a committed snapshot as unpublished. This includes recovery publication of a previously unpublished complete snapshot.

## Alternatives

- Write directly to curated paths: simpler, but an interrupted write can publish a partial file.
- Database transactions: stronger later, out of scope while GI-001 uses local files.

## Consequences

Idempotent re-runs replace a published snapshot only after a complete successful run. Tests must include a simulated interruption before publication.

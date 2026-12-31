# ADR 0004: Polars without PyArrow

## Status

Accepted for Phase 0 and GI-001.

## Context

The original setup plan listed both Polars and PyArrow. Polars documents native Parquet read and write, with PyArrow used only when `use_pyarrow=True` or for optional interop.

## Decision

Depend on Polars for tabular and Parquet I/O. Do not add PyArrow as a project dependency.

## Verification

On 2026-12-31:

- Polars 2.2.0 docs show native `read_parquet` and `write_parquet`, with `use_pyarrow` defaulting to false.
- An isolated environment containing Polars 2.2.0 and no PyArrow wrote and read a Parquet file.
- The same environment read three rows from the local nflverse `play_by_play_2024.parquet` file.

## Consequences

The dependency set stays smaller. If a later task needs a PyArrow-only feature, that need must be measured and approved first.

# ADR 0002: Direct nflverse Parquet download

## Status

Accepted for GI-001. GI-001C implements direct download, local registration, checksum snapshots, and source manifests.

## Context

nflverse publishes play-by-play files as GitHub release assets. `nflreadpy` can load them, but it hides URL and checksum control.

## Decision

When GI-001 is implemented, download Parquet files directly from:

`https://github.com/nflverse/nflverse-data/releases/download/pbp/play_by_play_{season}.parquet`

Record source URL, retrieval time, byte size, and SHA-256 in a local manifest. Keep files gitignored. Use Polars native Parquet I/O. Do not add PyArrow unless a later measured need appears.

## Alternatives

- `nflreadpy.load_pbp()`: convenient, less explicit provenance, extra dependency.
- Adding PyArrow beside Polars: unnecessary for native `read_parquet` / `write_parquet`. An isolated Polars 2.2.0 environment without PyArrow successfully wrote a Parquet file and read the local 2024 nflverse file.
- Committing a raw extract: unnecessary for CI and weaker data-hygiene practice.

## Consequences

GI-001 can teach provenance with fewer dependencies. Tests stay offline by using synthetic fixtures.

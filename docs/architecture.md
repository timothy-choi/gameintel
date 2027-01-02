# GameIntel architecture

GameIntel starts as a modular monolith: one Python package, local files for GI-001, and later one API plus one database. Services, brokers, and cloud infrastructure are deferred until a working system justifies them.

Phase 0 created the layout and contracts. GI-001A implements the canonical domain models. GI-001B implements NFL adapter mapping. GI-001C implements raw acquisition and source manifests. GI-001D implements in-memory processing, quarantine records, and score reconciliation. GI-001E implements staged publication, immutable season snapshots, and success checkpointing. GI-001F implements the CLI, synthetic end-to-end tests, and CI. GI-002A adds `BaseballEventExtension` and Retrosheet mapping.

## Current modules

```text
src/gameintel/
  domain/          canonical contracts; no I/O
  adapters/nfl/    nflverse mapping onto canonical events
  adapters/mlb/    Retrosheet mapping onto canonical events
  pipelines/       acquisition, processing, quarantine records, reconciliation, and publication
  cli.py           command-line interface over the public pipeline APIs
```

Later modules, added only when their specs are approved: API, analytics, replay, simulation, applied ML, RAG/agents, dbt transforms, web UI, and infrastructure.

## Allowed dependencies

```mermaid
flowchart TD
  cli[cli] --> pipelines[pipelines]
  pipelines --> adapters[adapters]
  pipelines --> domain[domain]
  adapters --> domain
  tests[tests] --> cli
  tests --> pipelines
  tests --> adapters
  tests --> domain
```

Rules:

- `domain` imports neither adapters, pipelines, nor I/O libraries beyond typing needs.
- `adapters` map source rows onto domain models and do not download files or write manifests.
- `pipelines` orchestrate I/O, hashing, validation, quarantine, and durable writes.
- Tests use synthetic fixtures and public package APIs.

## GI-001 data flow

```mermaid
flowchart LR
  source[LocalFileOrDownload] --> raw[ImmutableRawObject]
  raw --> manifest[SourceManifest]
  raw --> adapter[NflverseAdapter]
  adapter --> classify[ClassifyDuplicatesAndDeletes]
  classify --> validate[ValidateAndQuarantine]
  validate --> staging[StagingOutputs]
  staging --> publish[AtomicPublish]
  publish --> curated[CuratedFiles]
  validate --> quarantine[QuarantineRecords]
```

Layers:

- Raw: original authorized files plus SHA-256 and retrieval metadata
- Staging: complete candidate outputs written away from published curated paths
- Clean: published canonical events after a successful run; malformed or conflicting rows quarantined with a reason
- Serving: deferred; GI-001 writes local curated files only

Interrupted ingestion must not replace published curated outputs with a partial run. See [docs/adr/0005-staged-publication.md](adr/0005-staged-publication.md).

## Curated publication

GI-001E writes complete candidate outputs to `data/staging/<run_id>/`, validates them, then publishes an immutable directory at `data/curated/nfl/season=<season>/snapshots/<ingestion_id>/`. Readers follow `data/curated/nfl/season=<season>/CURRENT.json`. Successful atomic replacement of that pointer is the publication commit point on every path, including recovery of a complete unpublished snapshot. After that commit, diagnostic-report or cleanup failures do not turn the run into a failure. `CURRENT.json` must be a regular file in its season directory, and reuse or loading succeeds only when that pointer matches the verified output manifest and requested ingestion configuration. Input manifests must record row counts, and raw snapshot paths must be regular files rather than symlinks. Output manifests record decoded Parquet and JSONL row counts. Failed or interrupted runs leave the previous pointer and snapshot unchanged. Equivalent re-runs reuse a verified snapshot. GI-001E assumes a single ingestion writer. Atomic rename and pointer replacement provide visibility atomicity; they are not a power-loss `fsync` durability guarantee.

## Canonical schema

Schema version: `canonical.v0`.

Sport and league are distinct:

- `sport_id`: rules family, for example `american_football`, `association_football`, `baseball`
- `league_id`: competition organizer, for example `nfl`, `mlb`

A later soccer adapter would use `sport_id=association_football` and a competition-specific `league_id`. NFL is a league, not a sport.

### Game

- `game_id` internal
- `source`, `external_game_id`
- `sport_id`, `league_id`, `season_id`
- `home_team_source_id`, `away_team_source_id`
- `scheduled_start_utc` nullable
- `status`, `home_score`, `away_score` nullable until complete
- `source_version`

### CanonicalEvent

Shared identity key:

`(source, external_game_id, external_event_id, revision)`

Fields:

- `event_id`, `source`, `external_game_id`, `external_event_id`, `revision`
- `sport_id`, `league_id`
- `sequence`, `period`, `clock`, `event_time_utc`
- `event_type`, `actor_id`, `team_id`
- `score_home_after`, `score_away_after`
- `received_at_utc`, `raw_record_hash`
- `extension`: typed sport payload stored as a dictionary

NFL / American football extension fields: `down`, `ydstogo`, `yardline_100`, `posteam`, `defteam`, `play_type_raw`, `play_deleted`, `yards_gained`, `desc`.

Baseball extension fields used by the Retrosheet adapter: `inning_half`, `batting_side`, `outs_pre`, `outs_post`, `balls`, `strikes`, `count_raw`, pre/post base occupancy and runner IDs, `runs_scored`, `batteam`, `pitteam`, `batter`, `pitcher`, `pa`, `event_raw`.

American-football-specific keys rejected on other sports: `down`, `ydstogo`, `yardline_100`, `posteam`, `defteam`, `yards_gained`. Generic attributes such as `desc` may appear in any sport extension. Later sports should get their own extension schemas rather than a growing forbidden-key list. GI-002A validates `BaseballEventExtension` at the Retrosheet adapter boundary so previously valid generic baseball extensions remain valid on `CanonicalEvent`.

Contract rules:

- Missing values stay null, not zero. Blank clocks and blank optional identifiers normalize to null.
- UTC fields must be timezone-aware. Offset-aware values are stored as UTC. Naive timestamps are rejected.
- Integer and boolean canonical fields reject type coercion. Adapters convert source flags before model construction.
- Scores and sequence are nonnegative. NFL `down` is 1-4 or null. NFL `yardline_100` is 0-100 or null. `yards_gained` may be negative.
- `raw_record_hash` and manifest `sha256` are 64-character SHA-256 hex digests.
- `sport_id` and `league_id` are distinct. Known league tokens such as `nfl` are rejected as `sport_id`. Sport vocabulary otherwise stays open.
- `CanonicalEvent.extension` is validated by `sport_id`. American-football events use `NflEventExtension`. Other sports keep a dictionary, may include generic attributes such as `desc`, and may not include American-football-specific keys. The Retrosheet adapter validates mapped baseball payloads with `BaseballEventExtension` before storing the dictionary.
- MLB transform version is `gi002.v0`. NFL transform version remains `gi001.v0`.
- Retrosheet plate appearances use the batter as `actor_id`. Unambiguous stolen-base, caught-stealing, and pickoff events use the origin-base runner. Other non-PA actors stay null.
- Ingestion time is not game time.
- Raw clock and period are preserved.
- nflfastR model outputs such as EPA and win probability stay in raw storage.
- A later sport can reuse the envelope with a different extension and without American-football fields.
- `stable_id` hashes a JSON array of identity parts and returns the full SHA-256 hex digest.
- NFL `score_*_after` uses `total_home_score` and `total_away_score` even when possession is unknown. Game-final `home_score` and `away_score` are not post-play scores.
- NFL `raw_record_hash` is SHA-256 of UTF-8 JSON with sorted keys. Known numeric columns parse numeric strings exactly and coerce integral floats to integers. Null and empty strings become null. NaN and infinity stay distinct from null. Supported `play_deleted` flags such as `False`, `0`, and `"0"` hash identically. Unknown extra columns keep type distinctions among integers, floats, and numeric strings. Column order does not affect the hash. Equivalence is promised only for semantically equivalent normalized payloads.

## Duplicate, revision, and deletion rules for GI-001

GI-001D classifies duplicates and deletions in input order. Complex multi-snapshot revision management is deferred to a follow-up task.

- Identical duplicate: same external identity and same `raw_record_hash`. Keep the first accepted record, count the later row as an identical duplicate, and do not create a new revision.
- Conflicting duplicate: same external identity and different payload. Quarantine the conflicting row with `conflicting_duplicate`. Do not silently overwrite the first accepted record.
- Deleted source event: if the source marks a play deleted, quarantine or record it as `deleted_event` and exclude it from the current accepted event set. Do not treat deletion as a missing identity.
- Revision persistence in GI-001: first accepted payload uses `revision=1`. GI-001 does not implement a full correction history across later snapshots. A follow-up task will persist prior revisions and publish a latest-accepted view.
- Processing order is the supplied row order. Classification precedence is malformed, then deleted, then identical duplicate, then conflicting duplicate, then accepted. A deleted row does not reserve identity.

## Independent final-score reconciliation

GI-001 must compare derived or labeled game finals against an independently sourced expected-result file. For the 2024 NFL sample, that label source is the nflverse schedules file maintained in Lee Sharpe's nfldata, not the play-by-play file's own score columns. Synthetic tests must use a separate expected-results fixture.

GI-001D derives each observed game's final from the last accepted event after sorting by `(sequence, external_event_id)`. Observed games with no accepted events fail reconciliation. Full-season processing requires every completed expected game to be present. Partial processing requires explicit `scoped_game_ids` and may report expected games outside that scope without failing. Expected scores are validated consistently for loaded and in-memory results; malformed scores are not treated as missing. When a status column is present, status strings are normalized and must be a supported completed or unfinished value. Unfinished games are skipped even if running scores exist. Partial processing accounts for every requested `scoped_game_id`, including games absent from both processed events and expected results. Reconciliation status is `passed`, `failed`, or `not_verified`. Zero reconciled completed games are never reported as successful score verification.

## Raw acquisition

GI-001C stores immutable raw snapshots under checksum directories and publishes `SourceManifest` files only after the snapshot bytes are verified. Normal acquisition may reuse a verified successful snapshot only after the cached manifest matches the requested source, dataset, and season, the recorded SHA-256 matches the snapshot bytes, and the resolved snapshot path is the expected checksum path inside the configured data root. Invalid or inconsistent cached manifests are treated as cache misses and reacquired. Explicit refresh always retrieves remote content. A failed refresh leaves the previous current manifest unchanged. Acquisition-owned temporary, snapshot, and manifest destinations are checked for data-root containment, including symlink resolution, before directories are created or files are written, replaced, or deleted. Parquet validation decodes the file contents rather than reading row counts from metadata alone. Public acquisition APIs raise `AcquisitionError` for download, validation, and local I/O failures. GI-001C assumes a single acquisition writer; distributed coordination is out of scope.

## Deferred components

PostgreSQL, FastAPI, dbt, replay workers, simulation, LLM tools, and deployment remain out of scope. GI-002B and GI-002C still need to add Retrosheet ZIP acquisition, MLB processing, league-scoped publication, and CLI support.

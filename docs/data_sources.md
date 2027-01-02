# Data sources

Phase 0 recorded candidate sources, license notes, and unverified items. GI-001C can download or register nflverse play-by-play and schedules into gitignored local storage. GI-002A maps synthetic Retrosheet-shaped MLB rows and does not download real Retrosheet archives. Automated tests still use synthetic data and mocked HTTP only. No live feed is authorized.

Research date for the notes below: 2026-12-31, with Retrosheet field documentation rechecked on 2027-01-01. Recheck terms before any public demo.

## NFL: nflverse play-by-play

Approved first source.

Official documentation:

- Catalog and licensing: https://nflverse.com/data.html
- Dictionary: https://nflverse.com/dictionary/
- Release repository: https://github.com/nflverse/nflverse-data
- Play-by-play release: https://github.com/nflverse/nflverse-data/releases/tag/pbp
- Schedules release: https://github.com/nflverse/nflverse-data/releases/tag/schedules
- R loader: https://nflreadr.nflverse.com/reference/load_pbp.html
- Python loader: https://nflreadpy.nflverse.com/
- License text: https://raw.githubusercontent.com/nflverse/nflverse-data/main/LICENSE.md
- CC BY 4.0: https://creativecommons.org/licenses/by/4.0/
- nflfastR: https://nflfastr.com/

Planned download URLs for GI-001:

- Play-by-play: `https://github.com/nflverse/nflverse-data/releases/download/pbp/play_by_play_{season}.parquet`
- Schedules, used as independent final-score labels: `https://github.com/nflverse/nflverse-data/releases/download/schedules/games.parquet`

Coverage notes from nflverse:

- Play-by-play is published for 1999+
- Seasons before 2001 are unsupported and have known bugs
- Dictionary: one row per play, keyed by `game_id` + `play_id`, 2001 onwards
- Files include regular season and postseason

### License and attribution

Verified nflverse statements:

- Most nflverse-data releases, except FTN data as of October 2026, are licensed CC BY 4.0
- FTN charting is CC BY-SA 4.0 and is out of scope for GI-001
- nflverse says CC BY 4.0 permits commercial and non-commercial use with attribution to nflverse and, if applicable, the upstream provider
- nflverse provides no warranty

Attribution to use when GI-001 lands:

> Play-by-play data from nflverse (https://github.com/nflverse/nflverse-data), built with nflfastR, licensed under CC BY 4.0 (https://creativecommons.org/licenses/by/4.0/). GameIntel transformed the source files into a canonical event model. nflverse does not endorse this project.

If schedules are used, also credit Lee Sharpe / nfldata, because the schedules release says it is maintained there.

CC BY 4.0, when sharing licensed or adapted material, requires creator attribution, a license notice, a warranty disclaimer, a link to the material if practicable, and an indication of modifications.

### Local sample plan

- Season: 2024, completed, modern schema, `order_sequence` documented as available from 2011
- Files stay in gitignored `data/raw/`
- Automated tests will use synthetic fixtures only
- Do not use 1999-2000, FTN, or in-progress 2026 as the historical baseline
- Final-score reconciliation must use schedules or another independent result source, not the play-by-play file's own score columns

### Unverified nflverse items

- Upstream NFL or other provider rights. The nflverse R package page says NFL data belong to their respective owners. nflverse CC BY does not by itself prove those upstream rights.
- Public demo or portfolio display rights for play descriptions, team names, and derived stats
- Whether the play-by-play release page marks a dataset-specific license beyond the repository CC BY 4.0 statement
- Official dictionary prose descriptions: the fetched dictionary listed names and types; some field meanings used during design came from third-party SportsDataverse docs
- Citation page `https://nflverse.github.io/citation.html` returned 404 when fetched; authors were confirmed on nflverse package pages
- Issue https://github.com/nflverse/nflverse-data/issues/103 asked about commercial use and upstream rights and was closed without a visible answer in the fetched timeline

Practical stance: treat nflverse play-by-play as the best currently documented candidate, download only to local storage, do not commit raw files, attribute nflverse/nflfastR, and do not claim unrestricted public redistribution until residual rights risk is accepted.

A local 2024 file was downloaded during earlier exploratory work and remains gitignored. Phase 0 setup does not treat that exploratory ingest as an accepted GI-001 implementation.

## Second-sport evaluation

Blueprint Phase 0 wants two authorized paths. GI-002 selected Retrosheet for MLB. StatsBomb remains unimplemented. Both sources were reviewed from official pages on 2026-12-31. Retrosheet field documentation was rechecked on 2027-01-01.

### StatsBomb Open Data

- Repository: https://github.com/statsbomb/open-data
- README: selected competitions, matches, events, and lineups as JSON
- User agreement: https://raw.githubusercontent.com/statsbomb/open-data/master/LICENSE.pdf
- Agreement last updated: 8 September 2023
- Docs directory exists at `doc/`, but a usable event-field catalog was not fully extracted in this review

Verified agreement terms:

- Data are provided for analysis, research, and shared understanding of football
- Users may not distribute, reproduce, sell, or otherwise provide the data to a third party
- Users may not commercially exploit the data or any analysis derived from the service
- Publication of analysis must be accredited with the StatsBomb brand logo
- StatsBomb asks users to register name and email at https://www.statsbomb.com/resource-centre
- StatsBomb warrants that it has the necessary rights to license receipt and use of the data
- The service is provided as-is and may be withheld without prior warning

Fit for GameIntel:

- Strong event model for `sport_id=association_football`
- Weak fit for a public portfolio repository because redistribution and commercial-exploitation limits are explicit
- Logo attribution is required for published analysis
- Do not download or commit StatsBomb files until the agreement is accepted for the intended demo use

Unverified StatsBomb items:

- Exact competition/season coverage was not inventoried from `competitions.json`
- Whether a private local research demo with no public data display would satisfy the agreement
- Current Media Pack logo requirements after the Hudl/StatsBomb branding change

### Retrosheet

- Event files: https://www.retrosheet.org/game.htm
- CSV downloads: https://www.retrosheet.org/downloads/csvdownloads.html
- CSV overview: https://www.retrosheet.org/downloads/csvoverview.html
- CSV contents: https://www.retrosheet.org/downloads/csvcontents.html
- Parsed plays: https://www.retrosheet.org/downloads/plays.html
- Game-log fields: https://www.retrosheet.org/gamelogs/glfields.txt
- Event-file tools and field notes: https://www.retrosheet.org/datause.html
- Required notice: https://www.retrosheet.org/notice.txt

Verified terms:

- Recipients may make any desired use of the information, including selling it, giving it away, or producing a commercial product
- One requirement: a prescribed statement must appear prominently
- `notice.txt` asks for contact at `www.retrosheet.org`
- Several site pages use a mailing-address variant: `20 Sunset Rd., Newark, DE 19711`
- Retrosheet makes no accuracy guarantee
- Site copyright notice: 1996-2026

Coverage notes from Retrosheet pages:

- Regular-season event files are listed through 2026
- Event files for most seasons prior to 1969 are each missing a few games
- Pre-parsed CSV play files are also offered
- Game IDs described in the BEVENT notes use the form `{home}{YYYY}{MM}{DD}{G}`

Fit for GameIntel:

- Clearer public-use terms than StatsBomb
- Maps to `sport_id=baseball`, `league_id=mlb` for AL/NL files, with separate handling if Negro League or other competitions are included
- Parsed CSV play files are the approved GI-002 source
- GI-002 follows the `notice.txt` wording

Approved GI-002 sources, not downloaded in GI-002A:

- Play-by-play: `https://www.retrosheet.org/downloads/plays/2024plays.zip`
- Expected results: `https://www.retrosheet.org/gamelogs/gl2024.zip`

Verified parsed-play fields used by GI-002A, from `plays.html` and `csvcontents.html`:

- `gid` Game ID; `plays.html` lists it, while the `csvcontents.html` plays section starts at `event`
- `pn` play number within a game
- `inning`, `top_bot` (`0` top, `1` bottom), `vis_home` (`0` visiting batting, `1` home batting)
- `batteam`, `pitteam`, `batter`, `pitcher`
- `score_v` and `score_h` are scores at the start of the play
- `runs` is total runs scored on the play
- `balls`, `strikes`, and `count` (`??` if unknown) do not include the final pitch. Known counts are two-character strings such as `00` and `12`
- `outs_pre` / `outs_post` and `br1_pre`/`br2_pre`/`br3_pre` plus post-play runner IDs
- Plate-appearance outcome flags and non-PA flags such as `sb2`, `wp`, and `bk`
- `event` is the raw event-file representation

Game-log identity and scores, from `glfields.txt`, are reserved for GI-002B:

- Field 1 date `yyyymmdd`
- Field 2 game number: `0` single game, `1`/`2`/`3` for doubleheaders or tripleheaders
- Fields 7 and 10-11 home team and visiting/home scores
- Game IDs described in Retrosheet notes use `{home}{YYYY}{MM}{DD}{G}`

Game logs and parsed plays share Retrosheet provenance. They are separate products, not independent data providers.

Attribution to use:

> The information used here was obtained free of charge from and is copyrighted by Retrosheet. Interested parties may contact Retrosheet at "www.retrosheet.org".

Unverified Retrosheet items:

- Completeness of 2024 regular-season coverage without downloading the season files
- Whether the real 2024 plays ZIP member includes `gid`
- Upstream MLB rights beyond the Retrosheet notice
- Public demo display of player names and event text

### Phase 0 recommendation

Keep both candidates documented. GI-002 implements Retrosheet mapping only in GI-002A. StatsBomb still needs an explicit agreement review before any download.

## Local inspection log

GI-001B inspected the gitignored local 2024 play-by-play file. No raw rows were committed.

Confirmed observations:

- 49,492 rows, 372 columns, 285 games
- `play_id`, `order_sequence`, `qtr`, `down`, `ydstogo`, `yardline_100`, and `yards_gained` are Float64 but integer-valued when present
- `play_deleted` is Float64 and was `0.0` on every inspected 2024 row
- `play_type` is null on period-marker rows; `time` can also be null on those rows
- `ydstogo` is `0.0` whenever `down` is null
- `posteam` is null on timeouts, `GAME_START`, and some `END_QUARTER` rows
- `total_home_score` and `total_away_score` are post-play running scores
- pbp `home_score` and `away_score` are game finals repeated on every row of a game
- `order_sequence` is unique within a game and is not always equal to `play_id`

These notes describe source schema. GI-001E can publish curated snapshots from verified local files.

## GI-001D local processing observation

The following results were independently reproduced on 2027-01-01 by reading the gitignored local files. They are observations from that run, not a coverage guarantee for other seasons or later source revisions.

Local files:

- Play-by-play: `data/raw/nflverse/pbp/season=2024/play_by_play_2024.parquet`
- Schedules: `data/raw/nflverse/schedules/games.parquet`

Observed checksums:

- Play-by-play SHA-256: `21965d501d33380e2f20a0b3330be18317c0111eb22e0b58e06f58c8dbc628d9`
- Schedules SHA-256: `b31c36d5f0eb1528de8b76636a9eab08e3ed22ffbf2dc11e0f8f96f87cd1eae0`

Observed GI-001D full-season processing of those files:

- Input rows: 49,492
- Accepted rows: 49,492
- Identical duplicates: 0
- Conflicting duplicates: 0
- Deleted events: 0
- Malformed rows: 0
- Quarantine records: 0
- Observed games: 285
- Games with accepted events: 285
- Expected completed 2024 games: 285
- Matched games: 285
- Missing or mismatched games: 0
- Reconciliation status: `passed`

These counts describe the local files that were processed. They do not claim that every nflverse season has been loaded or reconciled.

## GI-001E local publication observation

The following results were independently reproduced on 2027-01-01 by registering the same gitignored local files into an isolated temporary data directory and publishing through `ingest_nfl_snapshot`. They are observations from that run, not a coverage guarantee for other seasons or later source revisions.

Observed checksums matched the GI-001D local files:

- Play-by-play SHA-256: `21965d501d33380e2f20a0b3330be18317c0111eb22e0b58e06f58c8dbc628d9`
- Schedules SHA-256: `b31c36d5f0eb1528de8b76636a9eab08e3ed22ffbf2dc11e0f8f96f87cd1eae0`

Observed GI-001E full-season publication of those files:

- Input rows: 49,492
- Accepted events published: 49,492
- Quarantine records: 0
- Matched games: 285
- Reconciliation status: `passed`
- Published snapshot: `curated/nfl/season=2024/snapshots/e530f870719ba6d8c5e25d805927aadec65c829653abc9b2c9cb591c1553fa69`
- Repeated equivalent ingestion reused the same snapshot and preserved original run provenance

These counts describe the local files that were published. They do not claim that every nflverse season has been loaded, reconciled, or published.

## GI-001F local CLI observation

The following results were independently reproduced on 2027-01-01 by registering the same gitignored local files into an isolated temporary data directory and running the GI-001F CLI. They are observed local results, not universal performance guarantees.

Environment:

- Hardware: Apple M1, 8 cores, 8 GB memory
- OS: macOS 14.5 arm64
- Python: 3.13.5
- Command runner: `uv run gameintel`

Input files:

- Play-by-play: 22,221,637 bytes, 49,492 rows
- Schedules: 524,962 bytes, 7,548 rows

Observed CLI timings, including `uv run` startup:

- Play-by-play registration: 0.984 s
- Schedules registration: 0.232 s
- First ingest: 26.614 s
- Inspect: 3.038 s
- Verify: 2.657 s
- Repeated equivalent ingest: 3.003 s
- Total workflow: 36.529 s

The CLI reports ingest as one command, so processing, reconciliation, and publication durations were not separately observable.

Observed publication result:

- Accepted events: 49,492
- Quarantine records: 0
- Reconciliation status: `passed`
- Repeated ingest reused snapshot `e530f870719ba6d8c5e25d805927aadec65c829653abc9b2c9cb591c1553fa69`

Observed output sizes from that local run. These byte counts are observed local measurements and may vary between runs:

- `events.parquet`: 5,401,670 bytes
- `quarantine.jsonl`: 0 bytes
- `quality.json`: 13,138 bytes
- `reconciliation.json`: 61,152 bytes
- `output_manifest.json`: 1,873 bytes

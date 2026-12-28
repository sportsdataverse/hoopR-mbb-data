# CLAUDE.md — hoopR-mbb-data Development Guide

## Repo Overview

`hoopR-mbb-data` is the R-side parser for ESPN men's college basketball
play-by-play and box-score data. It reads the raw per-game JSON committed
by [`hoopR-mbb-raw`](https://github.com/sportsdataverse/hoopR-mbb-raw),
compiles per-season parquet/RDS frames under `mbb/{pbp,team_box,player_box,schedules}/`,
commits the compiled frames back to this repo, and uploads them as release
assets to [`sportsdataverse/sportsdataverse-data`](https://github.com/sportsdataverse/sportsdataverse-data)
via `piggyback`. Downstream, the `hoopR` R package's
`load_mbb_*()` / `update_mbb_db()` helpers read those release assets.

- **Package name** (DESCRIPTION): `hoopR.mbb` (not exported to CRAN; release-asset producer)
- **License**: CC BY 4.0
- **Coverage**: ESPN men's college basketball, 2003 – present
- **R Requirement**: R >= 4.0.0

## Pipeline Position

```
ESPN APIs --[python scrape]--> hoopR-mbb-raw
                                    | (raw per-game JSON on main)
                                    v
                               hoopR-mbb-data  [HERE]
                                    | (compile + commit mbb/*; piggyback upload)
                                    v
                          sportsdataverse-data (release tags)
                                    | piggyback download
                                    v
                              hoopR R package (load_mbb_*, update_mbb_db)
```

The R creation scripts read the per-season raw payload directly from
`https://raw.githubusercontent.com/sportsdataverse/hoopR-mbb-raw/main/mbb/...`,
so changes to the raw repo's tree must be coordinated against the
`R/espn_mbb_0[1-3]_*.R` scripts here.

## Build & Development Commands

The repo is driven by the single entrypoint
`scripts/daily_mbb_data_processor.sh`, which iterates a year range, builds
each season, commits + pushes, and finally runs the language-appropriate run
summary for the whole range. `-l python` (the default) builds the 12
raw-derived datasets with `mbb_data_build`; `-l R` is the retained rollback
path over `espn_mbb_01`…`10`. All three crosswalks (`mbb_11` team, `mbb_12`
schedule, `mbb_13` player) build in Python — `mbb_11` was the last holdout,
unblocked once sdv-py bundled KenPom's public team **directory** (the join
needs school + conference per season, not the paid ratings feed). `-l R` still
runs all three `.R` scripts unchanged as the rollback. Crosswalks are best-effort in
both modes (they read live external sources — a crosswalk failure warns but
does not fail the run). All seasons are integer years (end year of the NCAA season — e.g.
`2025` means 2024-25).

Three **derived** datasets (17-19) come last, from sportsdataverse-py's
`analytics` functions: `rolling_windows` (each shooter's last 50 / 200 attempts,
from the tree's shots of every season since 2006 + schedules), `metric_curves`
(FG% by shot distance, from the `ncaa_mbb_shots` release, 2019 on) and
`percentiles` (99-rung ladders of team-game rates, from team_box + schedules,
2005 on). The daily workflow builds and publishes them, unless the repo variable
`SDV_PUBLISH_DERIVED` is `0`; one whose inputs were not rebuilt that run is skipped.
A local run needs `SDV_PUBLISH_DERIVED=1`, and `-l R` never builds them; a failure there warns and never fails the run. A
backfill is `-l derived`, or the workflow's `derived_only` input.
Their ids are text. `id_source` names the player ids: "espn" on rolling_windows,
"ncaa" (a new player id every season) on metric_curves, where team ids are still ESPN's.

```sh
# Full daily flow for one or more seasons (CI entry point)
bash scripts/daily_mbb_data_processor.sh -s 2025 -e 2025          # python (default)
bash scripts/daily_mbb_data_processor.sh -s 2025 -e 2025 -l R     # R rollback
bash scripts/daily_mbb_data_processor.sh -s 2006 -e 2026 -l derived  # build + PUBLISH only the three derived datasets

# Or call each creation script directly when iterating
Rscript R/espn_mbb_01_pbp_creation.R          -s 2025 -e 2025
Rscript R/espn_mbb_02_team_box_creation.R     -s 2025 -e 2025
Rscript R/espn_mbb_03_player_box_creation.R   -s 2025 -e 2025
# … 04 rosters, 05 player_season_stats, 06 team_season_stats,
#    07 standings, 09 game_rosters, 10 officials,
#    mbb_11/12/13 team/schedule/player crosswalk

# Helpers
Rscript R/run_summary.R -s 2025 -e 2025        # per-run cli + $GITHUB_STEP_SUMMARY report
Rscript R/rebuild_mbb_master_schedule.R        # rebuilds mbb_schedule_master.csv (interactive)
Rscript R/minify_json_folders.R                # one-off raw-JSON minifier
Rscript ops/init/0000_create_hoopR_releases_init.R    # one-off: create release tags
Rscript ops/init/0001_push_existing_release_data.R    # one-off: backfill release assets
```

`scripts/daily_mbb_data_processor.sh` accepts `-s`, `-e` and `-l` (no `-r`).
Each `Rscript` runs under `||` so one failing script doesn't abort the
season; the worst exit code is captured (`RSCRIPT_RC`) and re-surfaced as a
workflow `::error::` after all requested seasons finish. Whatever datasets
succeeded are committed regardless (per-dataset `tryCatch` keeps partial
output usable).

A failed download never drops a game silently: the stages read the raw repo only through `R/raw_download_helper.R`
(the same file in hoopR-mbb-data, hoopR-nba-data, wehoop-wbb-data and wehoop-wnba-data: change all four),
which retries a 429, a 5xx, a rate-limit 403 or a
broken transfer like the Python build does. A file that still cannot be downloaded stops that season's dataset
before it is built, names the ids and ends the script with an error. For 01 to 03 a listed game with no file (404),
or one that is not JSON, does the same. A game that downloads and cannot be parsed is left out and named in the log.
When 01 or 02 fails, `-l R` skips the later ones of 01 to 03, which read its schedule, and puts back that season's
earlier schedule. `wp_enrich` is skipped as well.

## Python build (`python/mbb_data_build/`)

The polars implementation of the same compile (sdv-py #256 producers). It drives the
daily build: `scripts/daily_mbb_data_processor.sh` runs it by default, and `-l R` runs
the R scripts above as the fallback. Full-frame parity-tested against the committed R oracle parquets. See
`python/README.md` for the CLI (`uv run python -m mbb_data_build --dataset <k> -s
<yr> -e <yr> [--publish|--dry-run]`) and `uv run pytest`. Release tags are the
real `espn_mens_college_basketball_*` strings (NOT `espn_mbb_*`). Any ESPN parsing
change belongs upstream in `sportsdataverse.mbb`, not here.

### Comparing R and Python output (`ops/output_parity.sh`)

`bash ops/output_parity.sh -d <team_box|player_box|pbp> -s <season>` builds one season with both languages in temporary
folders and compares the values. Run it before merging a change to either side's box score or play-by-play code;
`tests/test_r_python_parity.py` only checks that both declare the same datasets. It never publishes and isn't in CI.

- **Needs:** R with hoopR and sportsdataversedata, and `SDV_PY_DIR` at a sportsdataverse-py checkout of the commit
  `uv.lock` pins (the comparison tool is not in its wheel).
- **Time:** about half an hour for `player_box` of a full season (2,757 games) on 4 cores, most of it the R chain
  (`team_box` and `player_box` run stage 01 first, because they read the schedule it writes).
- **Exit 1** means the two differ, not which one is right: decide that, then fix the other. Exit 2 means the check
  could not run. `PARITY_KEEP=<folder>` keeps both files.
- **Whole games missing on the R side** are a real difference: an R stage whose downloads fail stops with an error (exit
  2 here) and names the games. Look for them in the R log, which names every game it left out because it could not be
  parsed. Nine games of 2026-27 have no plays at ESPN, on both sides.
- **An R stage publishes when it runs directly**, with no dry-run option.
  To look at one stage's output, copy `R/` and `ops/` to an empty folder and run it from there behind the wrapper, which
  replaces the publisher first and stops if it can't:
  `mkdir mbb; SDV_PARITY_STAGE=R/<stage>.R Rscript ops/_r_no_publish.R -s <yr> -e <yr>`.
  Before 02 or 03, run 01 there: it writes the schedule they read.
- **Columns it doesn't compare:** `play_id` (R only), the second-chance and play-label columns, `athlete_name_1` to
  `athlete_name_3` and `shot_value` (Python only) and `id`, which is text in R. They are listed in
  `ops/parity_known_differences.json`; any other column on one side or of another type fails the check. Update the list
  when a column is added on purpose.
- It keeps ESPN's play order on both sides (`SDV_PBP_EVENT_ORDER=0`), so the pbp it builds isn't the published one.

## Repo Layout

```
R/
  espn_mbb_01_pbp_creation.R          # Reads raw JSON -> mbb/pbp/{rds,parquet}/play_by_play_{year}.{ext}
                                       # + mbb/schedules/{rds,parquet}/mbb_schedule_{year}.{ext}
                                       # Uploads to release tag: espn_mens_college_basketball_pbp
  espn_mbb_02_team_box_creation.R     # -> mbb/team_box/{rds,parquet}/team_box_{year}.{ext}
                                       # Uploads to: espn_mens_college_basketball_team_boxscores
  espn_mbb_03_player_box_creation.R   # -> mbb/player_box/{rds,parquet}/player_box_{year}.{ext}
                                       # Uploads to: espn_mens_college_basketball_player_boxscores
                                       # Also uploads schedules to: espn_mens_college_basketball_schedules
  espn_mbb_04…10_*.R                  # rosters, player/team season stats, standings, game_rosters, officials
  mbb_11_team_crosswalk_creation.R    # Cross-source team crosswalk
  mbb_12_schedule_crosswalk_creation.R# Cross-source schedule crosswalk
  mbb_13_player_crosswalk_creation.R  # Cross-source player crosswalk
  run_summary.R                       # Post-run cli summary -> Action log + $GITHUB_STEP_SUMMARY
  manifest_upload_helper.R            # Shared release-upload helper sourced by creation scripts
  raw_download_helper.R               # Shared raw-file reader (retry, report, stop) sourced by creation scripts
  rebuild_mbb_master_schedule.R       # Aggregates all per-season schedules into mbb_schedule_master.csv
  minify_json_folders.R               # JSON whitespace minifier (one-off cleanup)

ops/init/
  0000_create_hoopR_releases_init.R   # One-off: create all release tags on sportsdataverse-data
  0001_push_existing_release_data.R   # One-off: backfill release assets after init

scripts/
  daily_mbb_data_processor.sh         # CI entry point — per-year loop (-l python|R) + commit/push
  daily_mbb_python_processor.sh       # deprecated shim -> daily_mbb_data_processor.sh -l python
  daily_mbb_R_processor.sh            # deprecated shim -> daily_mbb_data_processor.sh -l R

mbb/
  pbp/{rds,parquet}/                  # play_by_play_{year}.{rds,parquet}
  team_box/{rds,parquet}/             # team_box_{year}.{rds,parquet}
  player_box/{rds,parquet}/           # player_box_{year}.{rds,parquet}
  schedules/{rds,parquet}/            # mbb_schedule_{year}.{rds,parquet}
  {rosters,player_season_stats,team_season_stats,standings,game_rosters,officials,crosswalk}/
  {rolling_windows,metric_curves,percentiles}/   # derived datasets
logs/                                 # Per-season run logs (committed)
.github/workflows/
  daily_mbb.yml                       # Daily cron + repository_dispatch + workflow_dispatch
  pbp_rescore.yml                     # By hand: rescore + republish finished pbp seasons from the release
  rebuild_dataset.yml                 # By hand: rebuild + republish team_box, player_box or rosters for past seasons
  complete_season_lines.yml           # By hand: complete past player_season_stats from the box scores + republish
```

`mbb/mbb_games_in_data_repo.csv` and `mbb_schedule_master.csv` (at the repo
root) are rebuilt by `rebuild_mbb_master_schedule.R`.

## Release Tags

Each `espn_mbb_*` creation script `piggyback::pb_upload()`s to a fixed
release tag on `sportsdataverse/sportsdataverse-data` (the crosswalk
scripts 11/12/13 publish their own crosswalk tags):

| Script | Release tag | Asset shape |
|--------|-------------|-------------|
| `espn_mbb_01_pbp_creation.R` | `espn_mens_college_basketball_pbp` | `play_by_play_{year}.rds`, `play_by_play_{year}.parquet` |
| `espn_mbb_02_team_box_creation.R` | `espn_mens_college_basketball_team_boxscores` | `team_box_{year}.rds`, `team_box_{year}.parquet` |
| `espn_mbb_03_player_box_creation.R` | `espn_mens_college_basketball_player_boxscores` | `player_box_{year}.rds`, `player_box_{year}.parquet` |
| `espn_mbb_03_player_box_creation.R` (also) | `espn_mens_college_basketball_schedules` | `mbb_schedule_{year}.rds`, `mbb_schedule_{year}.parquet` |
| `espn_mbb_01_pbp_creation.R` (shots subset) | `espn_mens_college_basketball_shots` | `play_by_play_{year}.*` filtered to `shooting_play` |
| `espn_mbb_04_rosters_creation.R` | `espn_mens_college_basketball_rosters` | `rosters_{year}.*` |
| `espn_mbb_05_player_season_stats_creation.R` | `espn_mens_college_basketball_player_season_stats` | `player_season_stats_{year}.*` (long format) |
| `espn_mbb_06_team_season_stats_creation.R` | `espn_mens_college_basketball_team_season_stats` | `team_season_stats_{year}.*` (long format) |
| `espn_mbb_07_standings_creation.R` | `espn_mens_college_basketball_standings` | `standings_{year}.*` |
| `espn_mbb_09_game_rosters_creation.R` | `espn_mens_college_basketball_game_rosters` | `game_rosters_{year}.*` |
| `espn_mbb_10_officials_creation.R` | `espn_mens_college_basketball_officials` | `officials_{year}.*` |
| `python/espn_mbb_17_rolling_windows_creation.py` | `espn_mens_college_basketball_rolling_windows` | `rolling_windows_{year}.*` |
| `python/espn_mbb_18_metric_curves_creation.py` | `ncaa_mbb_metric_curves` | `metric_curves_{year}.*` |
| `python/espn_mbb_19_percentiles_creation.py` | `espn_mens_college_basketball_percentiles` | `percentiles_{year}.*` |

Loaders: `hoopR::load_mbb_{rosters,player_stats,team_stats,standings,game_rosters,officials}()`.
Ported 1:1 from the `hoopR-nba-data` espn_nba_04…10 scripts
(league = `mens-college-basketball`); season stats slice ESPN's
`categories[].statistics[]`; `officials` reuses the `game_rosters`
summary JSON's `gameInfo.officials`. There is no MBB draft (college).

Renaming a release tag here means renaming the corresponding
`load_mbb_*()` URL in the downstream `hoopR` package — the tag strings are
load-bearing.

## Daily Workflow

`.github/workflows/daily_mbb.yml` is the in-repo cron entry point.

- **Triggers**: `schedule` (four `0 7 UTC` crons gated to the MBB season:
  `0 7 18-31 10 *` Oct 18-31, `0 7 * 11-12 *` Nov-Dec, `0 7 * 1-3 *`
  Jan-Mar, `0 7 1-30 4 *` all of April), `repository_dispatch` event-type
  `daily_mbb_data` (fired from `hoopR-mbb-raw`'s push trigger), and
  `workflow_dispatch` with optional `start_year` / `end_year` inputs.
- **Runner**: `windows-latest` with `r-lib/actions/setup-r@v2` (release
  R). The Windows-pinned runner is intentional — historical pipeline
  ran against the maintainer's Windows R library layout.
- **Year resolution**: client_payload commit message (when dispatched
  from raw) carries the year range embedded as digits; fallback uses
  `hoopR::most_recent_mbb_season()`.
- **Entry command**:
  `bash scripts/daily_mbb_data_processor.sh -s $START -e $END -l python`
  (`-l R` when `use_python_build=false`).
- **Secrets used**:
  - `SDV_GH_TOKEN` for cross-repo `piggyback::pb_upload()` to
    `sportsdataverse-data`.
  - `GITHUB_TOKEN` for in-repo commit/push.

- **KenPom ids (droplet)**: GitHub runners have no private hoopR-kp-data checkout, so
  `kenpom.py` carries the last published `kp_game_id` / `kp_player_id` forward on the
  stable keys (`espn_game_id`; `espn_team_id` + `espn_athlete_id`). The droplet cron
  `scripts/cron_kp_fill.sh` (11:30 ET, Nov-Apr, after both daily_mbb runs and the
  hoopR-kp-data capture `scripts/cron_capture_current.sh` at 09:00 ET) runs
  `python -m mbb_data_build.kp_fill -s <END year> --publish`, which re-joins the ids into
  the published schedule + player crosswalks and commits + publishes only when an id
  changed. `bin/crosswalk_freshness.py` alerts when the season's played games are mostly
  missing `kp_game_id`.

The script's per-year commit pattern (`MBB Data Update (Start: $i End: $i)`)
is load-bearing — the raw repo's `daily_mbb_data` dispatch grep-extracts
the start/end year digits from the commit message.

### Publish guard (`python/mbb_data_build/publish_guard.py`)

Before any upload, `publish_dataset` downloads the published parquet and refuses (`PublishGuardError`; the
release keeps its file, the dataset is marked failed) when the new one lost data: rows or distinct ids down
more than 1% (roster rows 20%), a published column gone or now all null, a key id newly null on over 5% of
rows, more than 1% (and more than five) of the schedule's finals missing from a box score file, or under 95%
of the players with minutes in the season stats. A failed download also refuses. The module docstring has
the evidence for each number.

- **The loss is intended:** run `daily_mbb.yml` by hand with `skip_publish_guard` ticked, or set
  `SDV_SKIP_PUBLISH_GUARD=1` for a local or droplet run. The findings are then logged instead.
- **A refused file doesn't stay in the tree**: the season's files and its manifest row go back to the last
  commit, so later steps and the commit use the last good version. The log names the temporary directory
  that holds the refused files.
- The R rollback path (`-l R`) doesn't go through it, except its pbp, which `wp_enrich` publishes.
- The module, its test and its fixtures are the same in hoopR-mbb-data, hoopR-nba-data, wehoop-wbb-data and
  wehoop-wnba-data: change all four together.

### Past-season rosters

ESPN's roster endpoint only answers with today's roster, so a capture can hold a later season's players (the 2025
one does; the payload's `season.year` says so). When most of a season's captures are from a later one,
`rosters_builder` ignores them all and builds the season from the built `game_rosters`, `player_core` and `player_box` under `mbb/`. Any season from 2003 builds (2003 with almost
no bio or team colors), from `python/` as the daily script does:
`uv run python -m mbb_data_build --dataset rosters -s 2003 -e 2025 --base ../mbb --raw-root <raw checkout or URL>`.

- A season with only later captures fails (exit 1) when one of those three files is missing, so the daily order
  builds `rosters` after `game_rosters`.
- `age`, `experience_*` and the `status_*` columns are null in a season built this way. The published 2025 file has
  them (2026 values), so the publish guard refuses its first rebuild without `skip_publish_guard` /
  `SDV_SKIP_PUBLISH_GUARD=1`.
- If ESPN moves its roster year on while a season is still being scraped, that season's captures count as later ones
  too: the build switches to the game rosters and the publish guard refuses it, so the run goes red and the last good
  file stays published. Stop building rosters for that season; there is nothing newer to publish.
- With no captures at all (a failed GitHub listing looks the same) the season is built from the games too. For a season
  published from captures the guard then refuses it, because the `status_*` columns would become null.
- ESPN files another school's squad, or a women's team, under a team in a few single games (401719238 in 2025).
  `_drop_misfiled` leaves out three or more players a team lists only in the same one game without a minute played.
- When only a few teams' captures are from a later season, those teams and any without a capture come from the game rosters, the rest from
  their captures. The build fails (exit 1) when the three files are missing or `game_rosters` is older than `player_box`.
- The R script (`espn_mbb_04`) can't build from the game rosters. With even one such capture it publishes no rosters,
  uploads the manifest unchanged and exits 0.

## Rebuilding one box score dataset

`.github/workflows/rebuild_dataset.yml` (`workflow_dispatch`: `dataset`, `seasons`, `dry_run`, default true) rebuilds
`team_box` or `player_box` from raw, or `rosters` from the game rosters, for the seasons given and publishes and commits
only that dataset, with the publish guard on. Use it for a past season instead of `daily_mbb.yml`, which rebuilds every
dataset of the season. `skip_publish_guard` takes one season and is for a file that holds the wrong data.

ESPN's player season lines are completed from the box scores (`season_lines.py`). `complete_season_lines.yml` does that
for past seasons from the committed files, without a rebuild from raw; a season that already has `stat_source` is skipped.

ESPN's summaries have team totals for 1 game in 2003 and 12 in 2004, so `team_box` holds 2 and 24 rows there. That is
not a gap a rebuild can fill.

## Rescoring finished pbp seasons

`.github/workflows/pbp_rescore.yml` (`workflow_dispatch`: `seasons`, `dry_run`, default true) reruns
`mbb_model_03_wp_enrich.py --from-release` on published seasons, no rebuild from raw. Use it after pinning a
sportsdataverse-py commit that changes win probability. It reads the plays, schedule and team box from the release, since a
correction uploaded there may not be in the tree, and refuses a season where anything but `RESCORED_COLS` would change. It
publishes one season at a time and commits that season's parquet to `main`, so keep it clear of the daily build (same
concurrency group). There is no 2004 or 2005 play-by-play.

`pregame_home_prob` is sportsdataverse-py's prior-blended projection, the number the game page prints. It reads last
season's schedule and box scores from the release, so a failed read there leaves the season's play-by-play unpublished.

## Conventions

- **R style**: tidyverse (`snake_case`, 2-space indent, `%>%` pipe).
  The creation scripts use a procedural top-level style — `purrr::map_dfr`
  + `furrr::future_map_dfr` for per-game compile, `data.table` for I/O
  speed, `arrow::write_parquet`/`saveRDS` for output.
- **Parallelism**: `future::plan("multisession")` before the
  `furrr::future_map_dfr` calls; the CI runner has plenty of headroom.
- **HTTP**: This repo does NOT scrape ESPN — it reads `raw.githubusercontent.com`
  URLs of `hoopR-mbb-raw`. Any ESPN parsing bug belongs in the raw repo's
  Python scrapers (or upstream in `sportsdataverse-py`), not here.
- **`hoopR` dependency**: the creation scripts call internal helpers like
  `hoopR:::most_recent_mbb_season()`, `hoopR:::rds_from_url()`, and
  `hoopR:::espn_mbb_pbp()`. If those internals change in `hoopR`,
  re-pin or update the call sites here.
- **`piggyback` dependency**: pinned to `ropensci/piggyback` (DESCRIPTION
  `Remotes:`). `pb_upload(tag=, repo="sportsdataverse/sportsdataverse-data")`
  needs `SDV_GH_TOKEN` with `repo` scope on that org.
- **No package build expected**: although DESCRIPTION declares
  `Package: hoopR.mbb`, this repo is not installed as an R package
  anywhere — it's a release-asset producer. The DESCRIPTION exists so
  `devtools::install_deps()` can resolve `Imports:` for the CI runner.
  `R/` therefore holds numbered pipeline stage scripts, not package
  functions — a known, deliberate quirk. Do not restructure this repo
  into an installable package.

## Project-Specific Gotchas

- **Stage numbering has a hole at 08 — that's intentional.** Stage
  numbers are stable identifiers aligned across the sibling data repos
  (`hoopR-nba-data` holds `espn_nba_08_draft_creation.R`; the draft is
  an NBA-only dataset with no MBB counterpart, so `espn_mbb_08` is
  vacant here). Numbers are never reused or shifted to close a hole —
  a vacant number is expected, not a missing script. Don't renumber.
- The Windows runner means filesystem case sensitivity and path
  separators are best avoided in new scripts. Stick to `file.path()`
  and lowercase paths.
- The downstream consumer is `hoopR::load_mbb_*()`. If a column rename
  reaches the parquet/RDS shapes here, the corresponding `hoopR`
  loader's column expectations need to be updated in lockstep.
- `R/rebuild_mbb_master_schedule.R` has `.libPaths()` hardcoded to the
  maintainer's Windows path at the top of the file. Don't run it in CI;
  it's an interactive helper.
- The 2003-2008 ESPN payloads are sparser than the modern era — the
  pbp compile silently empties the per-game frame when ESPN's response
  has no actions. Don't refactor that path to error on empty.

## Cross-Repo References

- Upstream raw scraper: <https://github.com/sportsdataverse/hoopR-mbb-raw>
- Release-asset host: <https://github.com/sportsdataverse/sportsdataverse-data>
- Downstream R package: <https://github.com/sportsdataverse/hoopR>
- Sister repos (same shape, different sport/league):
  - <https://github.com/sportsdataverse/hoopR-nba-data>
  - <https://github.com/sportsdataverse/wehoop-wnba-data>
  - <https://github.com/sportsdataverse/wehoop-wbb-data>

## Commit Convention

Use [Conventional Commits](https://www.conventionalcommits.org/) for
human-authored development work:

```
feat(pbp): emit shot_distance column in play_by_play_{year}.parquet
fix(team_box): coerce empty home.id to NA_integer_ in 2004 frames
chore(deps): bump hoopR pin in DESCRIPTION
ci: align daily_mbb.yml cron with hoopR-mbb-raw schedule
```

The daily data-update commits made by `scripts/daily_mbb_data_processor.sh`
follow a load-bearing format that downstream automation parses:

```
MBB Data Update (Start: 2025 End: 2025)
```

Do not change this format casually — the downstream `daily_mbb_data`
dispatch payload extracts the start/end years from the commit message
via `grep -o -E '[0-9]+' | head/tail -1`.

**Important: Never include AI agents or assistants (e.g., Claude, Copilot, Cursor, GPT, Gemini) as co-authors on commits.** Omit all `Co-Authored-By` trailers referencing AI tools. This applies whether the change was generated, refactored, or reviewed with AI assistance — the human author is the sole attributable contributor.

## Datasets

<!-- BEGIN GENERATED: datasets -->
| Script | Dataset | Release tag | Last published |
|---|---|---|---|
| [`python/espn_mbb_01_pbp_creation.py`](python/espn_mbb_01_pbp_creation.py) | [`pbp`](docs/datasets/pbp.md) | [`espn_mens_college_basketball_pbp`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_pbp) | 2026-11-13 |
| [`python/espn_mbb_02_team_box_creation.py`](python/espn_mbb_02_team_box_creation.py) | [`team_box`](docs/datasets/team_box.md) | [`espn_mens_college_basketball_team_boxscores`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_team_boxscores) | 2026-11-13 |
| [`python/espn_mbb_03_player_box_creation.py`](python/espn_mbb_03_player_box_creation.py) | [`player_box`](docs/datasets/player_box.md) | [`espn_mens_college_basketball_player_boxscores`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_player_boxscores) | 2026-11-13 |
| [`python/espn_mbb_04_rosters_creation.py`](python/espn_mbb_04_rosters_creation.py) | [`rosters`](docs/datasets/rosters.md) | [`espn_mens_college_basketball_rosters`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_rosters) | 2026-11-13 |
| [`python/espn_mbb_05_player_season_stats_creation.py`](python/espn_mbb_05_player_season_stats_creation.py) | [`player_season_stats`](docs/datasets/player_season_stats.md) | [`espn_mens_college_basketball_player_season_stats`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_player_season_stats) | 2026-11-13 |
| [`python/espn_mbb_06_team_season_stats_creation.py`](python/espn_mbb_06_team_season_stats_creation.py) | [`team_season_stats`](docs/datasets/team_season_stats.md) | [`espn_mens_college_basketball_team_season_stats`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_team_season_stats) | 2026-11-13 |
| [`python/espn_mbb_07_standings_creation.py`](python/espn_mbb_07_standings_creation.py) | [`standings`](docs/datasets/standings.md) | [`espn_mens_college_basketball_standings`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_standings) | 2026-11-13 |
| [`python/espn_mbb_09_game_rosters_creation.py`](python/espn_mbb_09_game_rosters_creation.py) | [`game_rosters`](docs/datasets/game_rosters.md) | [`espn_mens_college_basketball_game_rosters`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_game_rosters) | 2026-11-13 |
| [`python/espn_mbb_10_officials_creation.py`](python/espn_mbb_10_officials_creation.py) | [`officials`](docs/datasets/officials.md) | [`espn_mens_college_basketball_officials`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_officials) | 2026-11-13 |
| [`python/espn_mbb_11_team_crosswalk_creation.py`](python/espn_mbb_11_team_crosswalk_creation.py) | [`team_crosswalk`](docs/datasets/team_crosswalk.md) | [`mbb_crosswalk`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mbb_crosswalk) | 2026-11-13 |
| [`python/espn_mbb_12_schedule_crosswalk_creation.py`](python/espn_mbb_12_schedule_crosswalk_creation.py) | [`schedule_crosswalk`](docs/datasets/schedule_crosswalk.md) | [`mbb_crosswalk`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mbb_crosswalk) | 2026-11-13 |
| [`python/espn_mbb_13_player_crosswalk_creation.py`](python/espn_mbb_13_player_crosswalk_creation.py) | [`player_crosswalk`](docs/datasets/player_crosswalk.md) | [`mbb_crosswalk`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mbb_crosswalk) | 2026-11-13 |
| [`python/espn_mbb_14_schedules_creation.py`](python/espn_mbb_14_schedules_creation.py) | [`schedules`](docs/datasets/schedules.md) | [`espn_mens_college_basketball_schedules`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_schedules) | 2026-11-13 |
| [`python/espn_mbb_15_shots_creation.py`](python/espn_mbb_15_shots_creation.py) | [`shots`](docs/datasets/shots.md) | [`espn_mens_college_basketball_shots`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_shots) | 2026-11-13 |
| [`python/espn_mbb_16_player_core_creation.py`](python/espn_mbb_16_player_core_creation.py) | [`player_core`](docs/datasets/player_core.md) | [`espn_mens_college_basketball_player_core`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_player_core) | 2026-11-13 |
| [`python/espn_mbb_17_rolling_windows_creation.py`](python/espn_mbb_17_rolling_windows_creation.py) | [`rolling_windows`](docs/datasets/rolling_windows.md) | [`espn_mens_college_basketball_rolling_windows`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_rolling_windows) | — |
| [`python/espn_mbb_18_metric_curves_creation.py`](python/espn_mbb_18_metric_curves_creation.py) | [`metric_curves`](docs/datasets/metric_curves.md) | [`ncaa_mbb_metric_curves`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_mbb_metric_curves) | — |
| [`python/espn_mbb_19_percentiles_creation.py`](python/espn_mbb_19_percentiles_creation.py) | [`percentiles`](docs/datasets/percentiles.md) | [`espn_mens_college_basketball_percentiles`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_percentiles) | — |
<!-- END GENERATED: datasets -->

## Alt-source crosswalk fill (droplet cron)

`bash scripts/cron_alt_fill.sh -s YYYY [-e YYYY] [-n]` runs on the droplet, not in a workflow:
`/mnt/sdv_repos/bin/alt_daily.sh` (12:45 ET) calls it after parsing the season's CBS / Fox / Yahoo
box scores into `hoopR-mbb-alt-data`. It fills Fox / Yahoo ids into the committed MBB schedule + player crosswalks from the parsed box-score history (Yahoo's only roster endpoint is today's roster, so `yahoo_player_id` can come from nowhere else), commits and publishes only when ids changed. `-n` is a dry run into a temp tree; no commit, no publish.

# **hoopR-mbb-data** <a href='https://hoopR.sportsdataverse.org/'><img alt="hoopR hex logo" src='https://raw.githubusercontent.com/sportsdataverse/hoopR/main/logo.png' align="right" width="20%" min-width="100px"/></a>

**Season-level ESPN men's college basketball data (schedules, play-by-play, shots, box scores, rosters and more), rebuilt daily in season and read by the `hoopR` R package and `sportsdataverse` for Python.**

<!-- badges: start -->

[![daily build](https://img.shields.io/github/actions/workflow/status/sportsdataverse/hoopR-mbb-data/daily_mbb.yml?branch=main&label=daily%20build&logo=github&style=for-the-badge)](https://github.com/sportsdataverse/hoopR-mbb-data/actions/workflows/daily_mbb.yml?query=branch%3Amain)
[![ratings](https://img.shields.io/github/actions/workflow/status/sportsdataverse/hoopR-mbb-data/mbb_models_cron.yml?branch=main&label=ratings&logo=github&style=for-the-badge)](https://github.com/sportsdataverse/hoopR-mbb-data/actions/workflows/mbb_models_cron.yml?query=branch%3Amain)
[![tests](https://img.shields.io/github/actions/workflow/status/sportsdataverse/hoopR-mbb-data/tests.yml?branch=main&label=tests&logo=github&style=for-the-badge)](https://github.com/sportsdataverse/hoopR-mbb-data/actions/workflows/tests.yml?query=branch%3Amain)
[![orphan scripts](https://img.shields.io/github/actions/workflow/status/sportsdataverse/hoopR-mbb-data/orphan_scripts.yml?branch=main&label=orphan%20scripts&logo=github&style=for-the-badge)](https://github.com/sportsdataverse/hoopR-mbb-data/actions/workflows/orphan_scripts.yml?query=branch%3Amain)
[![License: CC BY 4.0](https://img.shields.io/badge/License-CC%20BY%204.0-blue.svg?style=for-the-badge)](https://github.com/sportsdataverse/hoopR-mbb-data/blob/main/LICENSE)
[![Contributors](https://img.shields.io/github/contributors/sportsdataverse/hoopR-mbb-data?style=for-the-badge)](https://github.com/sportsdataverse/hoopR-mbb-data/graphs/contributors)
[![GitHub stars](https://img.shields.io/github/stars/sportsdataverse/hoopR-mbb-data?logo=github&style=for-the-badge)](https://github.com/sportsdataverse/hoopR-mbb-data)
[![X Follow](https://img.shields.io/twitter/follow/SportsDataverse?color=blue&label=%40SportsDataverse&logo=x&style=for-the-badge)](https://x.com/SportsDataverse)

<!-- badges: end -->

## **hoopR ESPN MBB workflow diagram**

[`hoopR-mbb-raw`](https://github.com/sportsdataverse/hoopR-mbb-raw) scrapes ESPN and stores one JSON file per game. This repository compiles
those files into one table per season and publishes them as GitHub releases on
[`sportsdataverse-data`](https://github.com/sportsdataverse/sportsdataverse-data/releases).

```mermaid
  graph LR;
    A[hoopR-mbb-raw]-->B[hoopR-mbb-data];
    B[hoopR-mbb-data]-->C1[espn_mens_college_basketball_schedules];
    B[hoopR-mbb-data]-->C2[espn_mens_college_basketball_pbp];
    B[hoopR-mbb-data]-->C3[espn_mens_college_basketball_team_boxscores];
    B[hoopR-mbb-data]-->C4[espn_mens_college_basketball_player_boxscores];
    B[hoopR-mbb-data]-->C5[espn_mens_college_basketball_rosters];
    B[hoopR-mbb-data]-->C6[espn_mens_college_basketball_game_rosters];
    B[hoopR-mbb-data]-->C7[espn_mens_college_basketball_player_core];
    B[hoopR-mbb-data]-->C8[espn_mens_college_basketball_player_season_stats];
    B[hoopR-mbb-data]-->C9[espn_mens_college_basketball_team_season_stats];
    B[hoopR-mbb-data]-->C10[espn_mens_college_basketball_standings];
    B[hoopR-mbb-data]-->C11[espn_mens_college_basketball_officials];
    B[hoopR-mbb-data]-->C12[espn_mens_college_basketball_shots];
    B[hoopR-mbb-data]-->C13[mbb_crosswalk];
    B[hoopR-mbb-data]-->C14[espn_mens_college_basketball_rolling_windows];
    B[hoopR-mbb-data]-->C15[ncaa_mbb_metric_curves];
    B[hoopR-mbb-data]-->C16[espn_mens_college_basketball_percentiles];
    B[hoopR-mbb-data]-->C17[mbb_ratings];
    B[hoopR-mbb-data]-->C18[mbb_player_value];
    B[hoopR-mbb-data]-->C19[mbb_team_adjustment_ledger];
```

```mermaid
flowchart TB;
    subgraph A[hoopR-mbb-raw];
        direction TB;
        A0[scripts/daily_mbb_scraper.sh]-->A1[python/espn_mbb_01_schedules_scrape.py];
        A1[python/espn_mbb_01_schedules_scrape.py]-->A2[python/espn_mbb_02_pbp_scrape.py];
        A2[python/espn_mbb_02_pbp_scrape.py]-->A3[python/espn_mbb_03_standings_scrape.py];
        A3[python/espn_mbb_03_standings_scrape.py]-->A4[python/espn_mbb_04_game_rosters_scrape.py];
        A4[python/espn_mbb_04_game_rosters_scrape.py]-->A5[python/espn_mbb_06_player_stats_scrape.py];
        A5[python/espn_mbb_06_player_stats_scrape.py]-->A6[python/espn_mbb_07_team_stats_scrape.py];
        A6[python/espn_mbb_07_team_stats_scrape.py]-->A7[python/espn_mbb_08_team_rosters_scrape.py];
        A7[python/espn_mbb_08_team_rosters_scrape.py]-->A8[python/espn_mbb_09_player_core_scrape.py];
    end;

    subgraph B[hoopR-mbb-data];
        direction TB;
        B0[scripts/daily_mbb_data_processor.sh]-->B1[python/espn_mbb_01_pbp_creation.py];
        B1[python/espn_mbb_01_pbp_creation.py]-->B2[python/espn_mbb_02_team_box_creation.py];
        B2[python/espn_mbb_02_team_box_creation.py]-->B3[python/espn_mbb_03_player_box_creation.py];
        B3[python/espn_mbb_03_player_box_creation.py]-->B4[python/espn_mbb_04_rosters_creation.py];
        B4[python/espn_mbb_04_rosters_creation.py]-->B5[python/espn_mbb_05_player_season_stats_creation.py];
        B5[python/espn_mbb_05_player_season_stats_creation.py]-->B6[python/espn_mbb_06_team_season_stats_creation.py];
        B6[python/espn_mbb_06_team_season_stats_creation.py]-->B7[python/espn_mbb_07_standings_creation.py];
        B7[python/espn_mbb_07_standings_creation.py]-->B8[python/espn_mbb_09_game_rosters_creation.py];
        B8[python/espn_mbb_09_game_rosters_creation.py]-->B9[python/espn_mbb_10_officials_creation.py];
        B9[python/espn_mbb_10_officials_creation.py]-->B10[python/espn_mbb_11_team_crosswalk_creation.py];
        B10[python/espn_mbb_11_team_crosswalk_creation.py]-->B11[python/espn_mbb_12_schedule_crosswalk_creation.py];
        B11[python/espn_mbb_12_schedule_crosswalk_creation.py]-->B12[python/espn_mbb_13_player_crosswalk_creation.py];
        B12[python/espn_mbb_13_player_crosswalk_creation.py]-->B13[python/espn_mbb_14_schedules_creation.py];
        B13[python/espn_mbb_14_schedules_creation.py]-->B14[python/espn_mbb_15_shots_creation.py];
        B14[python/espn_mbb_15_shots_creation.py]-->B15[python/espn_mbb_16_player_core_creation.py];
        B15[python/espn_mbb_16_player_core_creation.py]-->B16[python/espn_mbb_17_rolling_windows_creation.py];
        B16[python/espn_mbb_17_rolling_windows_creation.py]-->B17[python/espn_mbb_18_metric_curves_creation.py];
        B17[python/espn_mbb_18_metric_curves_creation.py]-->B18[python/espn_mbb_19_percentiles_creation.py];
    end;

    subgraph C[sportsdataverse-data Releases];
        direction TB;
        C1[espn_mens_college_basketball_schedules];
        C2[espn_mens_college_basketball_pbp];
        C3[espn_mens_college_basketball_team_boxscores];
        C4[espn_mens_college_basketball_player_boxscores];
        C5[espn_mens_college_basketball_rosters];
        C6[espn_mens_college_basketball_game_rosters];
        C7[espn_mens_college_basketball_player_core];
        C8[espn_mens_college_basketball_player_season_stats];
        C9[espn_mens_college_basketball_team_season_stats];
        C10[espn_mens_college_basketball_standings];
        C11[espn_mens_college_basketball_officials];
        C12[espn_mens_college_basketball_shots];
        C13[mbb_crosswalk];
        C14[espn_mens_college_basketball_rolling_windows];
        C15[ncaa_mbb_metric_curves];
        C16[espn_mens_college_basketball_percentiles];
        C17[mbb_ratings];
        C18[mbb_player_value];
        C19[mbb_team_adjustment_ledger];
    end;

    A-->B;
    B-->C;
```

`scripts/daily_mbb_scraper.sh` and `scripts/daily_mbb_data_processor.sh` are the
daily drivers (the `00` role); stage numbers are intended build order, not run order.

Stage numbers are stable cross-repo identifiers, so holes are expected:
on the raw side `05` (draft) is NBA-only, and in this repository `08` is.

## **What it produces**

Each release holds one file per season, as `parquet`, `csv` and `rds`; the ratings, player value and adjustment ledger releases are `parquet` only. A season is the year it ends in: 2027 is 2026-27.

| Release tag | What it holds | Seasons | R | Python |
|---|---|---|---|---|
| [`espn_mens_college_basketball_schedules`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_schedules) | One row per game: date, teams, venue, score and status | 2002 to current | `load_mbb_schedule()` | `load_mbb_schedule()` |
| [`espn_mens_college_basketball_pbp`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_pbp) | Every play, with score, clock and win probability | 2003, then 2006 to current | `load_mbb_pbp()` | `load_mbb_pbp()` |
| [`espn_mens_college_basketball_team_boxscores`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_team_boxscores) | One row per team per game | 2003 to current | `load_mbb_team_box()` | `load_mbb_team_boxscore()` |
| [`espn_mens_college_basketball_player_boxscores`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_player_boxscores) | One row per player per game | 2003 to current | `load_mbb_player_box()` | `load_mbb_player_boxscore()` |
| [`espn_mens_college_basketball_rosters`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_rosters) | Team rosters | 2025 to current | `load_mbb_rosters()` | `load_mbb_rosters()` |
| [`espn_mens_college_basketball_game_rosters`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_game_rosters) | Who was on each team's roster for each game | 2002 to current | `load_mbb_game_rosters()` | `load_mbb_game_rosters()` |
| [`espn_mens_college_basketball_officials`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_officials) | The officials who worked each game | 2003 to current, without 2010 | `load_mbb_officials()` | `load_mbb_officials()` |
| [`espn_mens_college_basketball_player_core`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_player_core) | One row per player: name, position, height, weight, birth date | 2003 to current | `load_mbb_player_core()` | `load_mbb_player_core()` |
| [`espn_mens_college_basketball_player_season_stats`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_player_season_stats) | Season statistics by player | 2003 to current | `load_mbb_player_stats()` | `load_mbb_player_season_stats()` |
| [`espn_mens_college_basketball_team_season_stats`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_team_season_stats) | Season statistics by team | 2003 to current | `load_mbb_team_stats()` | `load_mbb_team_season_stats()` |
| [`espn_mens_college_basketball_standings`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_standings) | Season standings | 2003 to current | `load_mbb_standings()` | `load_mbb_standings()` |
| [`espn_mens_college_basketball_shots`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_shots) | Every shot, with its location | 2003, then 2006 to current | `load_mbb_shots()` | `load_mbb_shots()` |
| [`espn_mens_college_basketball_percentiles`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_percentiles) | The 1st to 99th percentile of team-game rates in each season, for example turnover rate | 2005 to current | `load_mbb_percentiles()` | `load_mbb_percentiles()` |
| [`espn_mens_college_basketball_rolling_windows`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_rolling_windows) | Each shooter's last 50 and 200 attempts against the ones before | 2006 to current | `load_mbb_rolling_windows()` | `load_mbb_rolling_windows()` |
| [`mbb_crosswalk`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mbb_crosswalk) | Links between ESPN, Fox Sports, Yahoo Sports, Bart Torvik, KenPom and stats.ncaa.org ids for teams (2002 on), players (2004 on) and games (2008 on) | 2002 to current | `load_mbb_team_crosswalk()`, `load_mbb_schedule_crosswalk()`, `load_mbb_player_crosswalk()` | `load_mbb_team_crosswalk()`, `load_mbb_schedule_crosswalk()`, `load_mbb_player_crosswalk()` |
| [`ncaa_mbb_metric_curves`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_mbb_metric_curves) | Field-goal percentage by shot distance, from stats.ncaa.org shots | 2019 to current | `load_ncaa_mbb_metric_curves()` | `load_ncaa_mbb_metric_curves()` |
| [`mbb_ratings`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mbb_ratings) | Opponent-adjusted offense, defense and tempo by team | 2006 to current | `load_mbb_ratings()` | `load_mbb_ratings()` |
| [`mbb_player_value`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mbb_player_value) | Box plus/minus by player | 2006 to current | `load_mbb_player_value()` | `load_mbb_player_value()` |
| [`mbb_team_adjustment_ledger`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mbb_team_adjustment_ledger) | What each game added to a team's adjusted rating | 2005 to current | `load_mbb_team_adjustment_ledger()` | `load_mbb_team_adjustment_ledger()` |

- **ESPN has no play-by-play for 2004 and 2005**, and team totals for only 1 game of 2003 and 12 of 2004.
- **The 2025-26 play-by-play is `csv.gz`**, not `csv`: the plain file passed GitHub's 2 GiB limit.
- Some loaders are in the GitHub versions of the packages and reach CRAN and PyPI with the next releases.

### **Dataset inventory**

The build scripts, their data dictionaries and when each dataset was last published:

<!-- BEGIN GENERATED: datasets -->
| Script | Dataset | Release tag | Last published |
|---|---|---|---|
| [`python/espn_mbb_01_pbp_creation.py`](python/espn_mbb_01_pbp_creation.py) | [`pbp`](docs/datasets/pbp.md) | [`espn_mens_college_basketball_pbp`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_pbp) | 2026-12-29 |
| [`python/espn_mbb_02_team_box_creation.py`](python/espn_mbb_02_team_box_creation.py) | [`team_box`](docs/datasets/team_box.md) | [`espn_mens_college_basketball_team_boxscores`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_team_boxscores) | 2026-12-29 |
| [`python/espn_mbb_03_player_box_creation.py`](python/espn_mbb_03_player_box_creation.py) | [`player_box`](docs/datasets/player_box.md) | [`espn_mens_college_basketball_player_boxscores`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_player_boxscores) | 2026-12-29 |
| [`python/espn_mbb_04_rosters_creation.py`](python/espn_mbb_04_rosters_creation.py) | [`rosters`](docs/datasets/rosters.md) | [`espn_mens_college_basketball_rosters`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_rosters) | 2026-12-29 |
| [`python/espn_mbb_05_player_season_stats_creation.py`](python/espn_mbb_05_player_season_stats_creation.py) | [`player_season_stats`](docs/datasets/player_season_stats.md) | [`espn_mens_college_basketball_player_season_stats`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_player_season_stats) | 2026-12-29 |
| [`python/espn_mbb_06_team_season_stats_creation.py`](python/espn_mbb_06_team_season_stats_creation.py) | [`team_season_stats`](docs/datasets/team_season_stats.md) | [`espn_mens_college_basketball_team_season_stats`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_team_season_stats) | 2026-12-29 |
| [`python/espn_mbb_07_standings_creation.py`](python/espn_mbb_07_standings_creation.py) | [`standings`](docs/datasets/standings.md) | [`espn_mens_college_basketball_standings`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_standings) | 2026-12-29 |
| [`python/espn_mbb_09_game_rosters_creation.py`](python/espn_mbb_09_game_rosters_creation.py) | [`game_rosters`](docs/datasets/game_rosters.md) | [`espn_mens_college_basketball_game_rosters`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_game_rosters) | 2026-12-29 |
| [`python/espn_mbb_10_officials_creation.py`](python/espn_mbb_10_officials_creation.py) | [`officials`](docs/datasets/officials.md) | [`espn_mens_college_basketball_officials`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_officials) | 2026-12-29 |
| [`python/espn_mbb_11_team_crosswalk_creation.py`](python/espn_mbb_11_team_crosswalk_creation.py) | [`team_crosswalk`](docs/datasets/team_crosswalk.md) | [`mbb_crosswalk`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mbb_crosswalk) | 2026-12-29 |
| [`python/espn_mbb_12_schedule_crosswalk_creation.py`](python/espn_mbb_12_schedule_crosswalk_creation.py) | [`schedule_crosswalk`](docs/datasets/schedule_crosswalk.md) | [`mbb_crosswalk`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mbb_crosswalk) | 2026-12-29 |
| [`python/espn_mbb_13_player_crosswalk_creation.py`](python/espn_mbb_13_player_crosswalk_creation.py) | [`player_crosswalk`](docs/datasets/player_crosswalk.md) | [`mbb_crosswalk`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mbb_crosswalk) | 2026-12-29 |
| [`python/espn_mbb_14_schedules_creation.py`](python/espn_mbb_14_schedules_creation.py) | [`schedules`](docs/datasets/schedules.md) | [`espn_mens_college_basketball_schedules`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_schedules) | 2026-12-29 |
| [`python/espn_mbb_15_shots_creation.py`](python/espn_mbb_15_shots_creation.py) | [`shots`](docs/datasets/shots.md) | [`espn_mens_college_basketball_shots`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_shots) | 2026-12-29 |
| [`python/espn_mbb_16_player_core_creation.py`](python/espn_mbb_16_player_core_creation.py) | [`player_core`](docs/datasets/player_core.md) | [`espn_mens_college_basketball_player_core`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_player_core) | 2026-12-29 |
| [`python/espn_mbb_17_rolling_windows_creation.py`](python/espn_mbb_17_rolling_windows_creation.py) | [`rolling_windows`](docs/datasets/rolling_windows.md) | [`espn_mens_college_basketball_rolling_windows`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_rolling_windows) | 2026-12-29 |
| [`python/espn_mbb_18_metric_curves_creation.py`](python/espn_mbb_18_metric_curves_creation.py) | [`metric_curves`](docs/datasets/metric_curves.md) | [`ncaa_mbb_metric_curves`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_mbb_metric_curves) | 2026-12-29 |
| [`python/espn_mbb_19_percentiles_creation.py`](python/espn_mbb_19_percentiles_creation.py) | [`percentiles`](docs/datasets/percentiles.md) | [`espn_mens_college_basketball_percentiles`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_percentiles) | 2026-12-29 |
<!-- END GENERATED: datasets -->

## **Usage**

### **Load the data**

In R:

```r
library(hoopR)

pbp <- load_mbb_pbp(seasons = 2027)
player_box <- load_mbb_player_box(seasons = 2025:2027)
```

In Python:

```python
from sportsdataverse.mbb import load_mbb_pbp

pbp = load_mbb_pbp(seasons=[2027])
```

### **Rebuild it**

| Command | What it does |
|---|---|
| `SDV_PUBLISH_DERIVED=1 bash scripts/daily_mbb_data_processor.sh -s 2027 -e 2027` | Builds every daily dataset for the season range, **publishes the releases** and commits and pushes the files |
| `bash scripts/daily_mbb_data_processor.sh -s 2027 -e 2027 -l derived` | Builds, **publishes** and commits only the rolling windows, shooting curves and percentiles |
| `uv run python -m mbb_data_build --dataset officials -s 2027 -e 2027 --base ../mbb --raw-root <raw>` (from `python/`) | Builds one dataset locally. It uploads only with `--publish`; `--dry-run` prints what would be uploaded |
| `MBB_MODELS_ARGS="--seasons 2027 --dry-run" bash scripts/mbb_models.sh 01` | Builds the team ratings and prints the upload plan. Without `--dry-run` it publishes. Stages 02 (player value) and 04 (adjustment ledger) take the same options |
| `SDV_PY_DIR=<sportsdataverse-py> bash ops/output_parity.sh -d player_box -s 2026` | Builds one season with both R and Python in temporary folders and compares the values. It never publishes |

Past seasons have their own jobs, started by hand from the Actions tab. All three only check unless `dry_run` is turned off:

| Workflow | What it does |
|---|---|
| `rebuild_dataset.yml` | Rebuilds `team_box`, `player_box` or `rosters` for the seasons you name, and nothing else |
| `pbp_rescore.yml` | Scores win probability again on published play-by-play, without rebuilding the plays |
| `complete_season_lines.yml` | Completes ESPN's player season statistics from the box scores |

- **`<raw>`** is a checkout of `hoopR-mbb-raw` or `https://raw.githubusercontent.com/sportsdataverse/hoopR-mbb-raw/main`.
- **Without `SDV_PUBLISH_DERIVED=1`** the processor skips the rolling windows, shooting curves and percentiles. The scheduled run sets it.
- **Reprocess or recreate:** the processor rebuilds a season from the stored JSON in `hoopR-mbb-raw`. To fetch a game again, run the scraper there. Only the crosswalks read live sites (ESPN, Fox Sports and Yahoo Sports); Bart Torvik's team lists and schedules are committed under `torvik/`, because that site refuses cloud servers.
- **`pbp` takes two steps:** `--dataset pbp` builds the plays, then `uv run python -m mbb_model_03_wp_enrich -s 2027 -e 2027 --base ../mbb` adds win probability and publishes (`--dry-run` doesn't publish). It reads the season's `schedules` and `team_box` too. `pbp` with `--publish` is refused without those columns.
- **`team_box` and `player_box` need the season's play-by-play first:** build `pbp` before them.
- **Python builds the data.** `-l R` runs the older R stages as a fallback.
- **An R stage publishes when it runs**, with no dry-run option. To look at one's output safely, run it behind `ops/_r_no_publish.R` in an empty folder; [CLAUDE.md](CLAUDE.md) has the steps.
- **A dataset publish is refused when the rebuilt file lost more than a small share of its data**, for example over 1% of its rows, a column or finished games. If the loss is intended, set `SDV_SKIP_PUBLISH_GUARD=1`. The ratings, player value and adjustment ledger have checks of their own and are not compared with the published file.
- **The ratings run on their own schedule**, daily at 13:00 UTC from November through April (`mbb_models_cron.yml`).

## **Repository layout**

<!-- BEGIN GENERATED: layout -->

```
hoopR-mbb-data/
├── R/   # R pipeline stages and publish toolchain
│   ├── espn_mbb_01_pbp_creation.R
│   ├── espn_mbb_02_team_box_creation.R
│   ├── espn_mbb_03_player_box_creation.R
│   ├── espn_mbb_04_rosters_creation.R
│   ├── espn_mbb_05_player_season_stats_creation.R
│   ├── espn_mbb_06_team_season_stats_creation.R
│   ├── espn_mbb_07_standings_creation.R
│   ├── espn_mbb_09_game_rosters_creation.R
│   ├── espn_mbb_10_officials_creation.R
│   ├── espn_mbb_16_player_core_creation.R
│   ├── manifest_upload_helper.R
│   ├── mbb_11_team_crosswalk_creation.R
│   ├── mbb_12_schedule_crosswalk_creation.R
│   ├── mbb_13_player_crosswalk_creation.R
│   ├── minify_json_folders.R
│   ├── raw_download_helper.R
│   └── … 2 more
├── docs/   # explainers, model reports and dataset docs
│   ├── datasets/
│   └── models/
├── logs/   # per-run logs (gitignored where large)
├── mbb/
│   ├── crosswalk/
│   ├── game_rosters/
│   ├── metric_curves/
│   ├── officials/
│   ├── pbp/
│   ├── percentiles/
│   ├── player_box/
│   ├── player_core/
│   └── … 8 more
├── models/   # model artifacts, cards and the registry
├── ops/   # cron definitions and runbooks
│   ├── init/
│   ├── oneoff/
│   ├── _keyed_rows.py
│   ├── _parity_verdict.py
│   ├── _r_no_publish.R
│   └── output_parity.sh
├── python/   # Python pipeline stages, numbered in build order
│   ├── mbb_data_build/
│   ├── mbb_model_publish/
│   ├── espn_mbb_01_pbp_creation.py
│   ├── espn_mbb_02_team_box_creation.py
│   ├── espn_mbb_03_player_box_creation.py
│   ├── espn_mbb_04_rosters_creation.py
│   ├── espn_mbb_05_player_season_stats_creation.py
│   ├── espn_mbb_06_team_season_stats_creation.py
│   ├── espn_mbb_07_standings_creation.py
│   ├── espn_mbb_09_game_rosters_creation.py
│   ├── espn_mbb_10_officials_creation.py
│   ├── espn_mbb_11_team_crosswalk_creation.py
│   ├── espn_mbb_12_schedule_crosswalk_creation.py
│   ├── espn_mbb_13_player_crosswalk_creation.py
│   ├── espn_mbb_14_schedules_creation.py
│   ├── espn_mbb_15_shots_creation.py
│   └── … 8 more
├── scripts/   # bash drivers (the daily/weekly entry points)
│   ├── cron_alt_fill.sh
│   ├── cron_kp_fill.sh
│   ├── daily_mbb_R_processor.sh
│   ├── daily_mbb_data_processor.sh
│   ├── daily_mbb_python_processor.sh
│   ├── mbb_models.sh
│   └── render_model_docs.sh
├── tests/   # test suite
│   ├── fixtures/
│   ├── mbb_data_build/
│   ├── __init__.py
│   ├── test_builder_scripts.py
│   ├── test_commit_push.py
│   ├── test_daily_dependency_skip.py
│   ├── test_daily_processor_r_chain.py
│   ├── test_model_manifest.py
│   ├── test_model_publish.py
│   ├── test_model_publish_sidecars.py
│   ├── test_model_registry.py
│   ├── test_output_parity_harness.py
│   ├── test_r_python_parity.py
│   ├── test_raw_download_helper_r.py
│   └── test_split_made_attempted_r.py
├── themes/   # plot themes
└── torvik/
```

<!-- END GENERATED: layout -->

## **Reports & explainers**

<!-- BEGIN GENERATED: reports -->

| Report | What it is | Last updated |
|---|---|---|
| [Model registry](models/REGISTRY.md) | model, artifact, gates and retrain date, one row per published model | 2026-12-29 |
| [Model reports & cards](docs/models/) | 4 files, one per item | 2026-12-29 |
| [Dataset docs (column-level, generated)](docs/datasets/) | 18 files, one per item | 2026-12-29 |

<!-- END GENERATED: reports -->

## **Automation & status**

<!-- BEGIN GENERATED: status -->

| workflow | schedule | last run |
|---|---|---|
| [![complete_season_lines.yml](https://github.com/sportsdataverse/hoopR-mbb-data/actions/workflows/complete_season_lines.yml/badge.svg)](https://github.com/sportsdataverse/hoopR-mbb-data/actions/workflows/complete_season_lines.yml) | on dispatch | 2026-12-25 |
| [![daily_mbb.yml](https://github.com/sportsdataverse/hoopR-mbb-data/actions/workflows/daily_mbb.yml/badge.svg)](https://github.com/sportsdataverse/hoopR-mbb-data/actions/workflows/daily_mbb.yml) | days 18-31 07:00 UTC in Oct; daily 07:00 UTC in Nov-Dec; daily 07:00 UTC in Jan-Mar; days 1-30 07:00 UTC in Apr | 2026-12-29 |
| [![mbb_models_cron.yml](https://github.com/sportsdataverse/hoopR-mbb-data/actions/workflows/mbb_models_cron.yml/badge.svg)](https://github.com/sportsdataverse/hoopR-mbb-data/actions/workflows/mbb_models_cron.yml) | daily 13:00 UTC in Nov-Dec; daily 13:00 UTC in Jan-Apr | 2026-12-29 |
| [![orphan_scripts.yml](https://github.com/sportsdataverse/hoopR-mbb-data/actions/workflows/orphan_scripts.yml/badge.svg)](https://github.com/sportsdataverse/hoopR-mbb-data/actions/workflows/orphan_scripts.yml) | on push / PR / dispatch | 2026-12-28 |
| [![pbp_rescore.yml](https://github.com/sportsdataverse/hoopR-mbb-data/actions/workflows/pbp_rescore.yml/badge.svg)](https://github.com/sportsdataverse/hoopR-mbb-data/actions/workflows/pbp_rescore.yml) | on dispatch | 2026-12-28 |
| [![rebuild_dataset.yml](https://github.com/sportsdataverse/hoopR-mbb-data/actions/workflows/rebuild_dataset.yml/badge.svg)](https://github.com/sportsdataverse/hoopR-mbb-data/actions/workflows/rebuild_dataset.yml) | on dispatch | 2026-12-25 |
| [![tests.yml](https://github.com/sportsdataverse/hoopR-mbb-data/actions/workflows/tests.yml/badge.svg)](https://github.com/sportsdataverse/hoopR-mbb-data/actions/workflows/tests.yml) | on push / PR / dispatch | 2026-12-29 |

| release tag | assets | size | last publish |
|---|---:|---:|---|
| [`espn_mens_college_basketball_schedules`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_schedules) | 88 | 227.8 MB | 2026-12-29 |
| [`espn_mens_college_basketball_pbp`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_pbp) | 73 | 27,230.7 MB | 2026-12-29 |
| [`espn_mens_college_basketball_team_boxscores`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_team_boxscores) | 79 | 176.8 MB | 2026-12-29 |
| [`espn_mens_college_basketball_player_boxscores`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_player_boxscores) | 79 | 2,003.7 MB | 2026-12-29 |
| [`espn_mens_college_basketball_rosters`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_rosters) | 14 | 21.6 MB | 2026-12-29 |
| [`espn_mens_college_basketball_game_rosters`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_game_rosters) | 83 | 1,085.8 MB | 2026-12-29 |
| [`espn_mens_college_basketball_officials`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_officials) | 77 | 23.8 MB | 2026-12-29 |
| [`espn_mens_college_basketball_player_core`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_player_core) | 79 | 87.0 MB | 2026-12-29 |
| [`espn_mens_college_basketball_player_season_stats`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_player_season_stats) | 80 | 1,653.1 MB | 2026-12-29 |
| [`espn_mens_college_basketball_team_season_stats`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_team_season_stats) | 80 | 149.3 MB | 2026-12-29 |
| [`espn_mens_college_basketball_standings`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_standings) | 80 | 175.2 MB | 2026-12-29 |
| [`espn_mens_college_basketball_shots`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_shots) | 74 | 1,900.7 MB | 2026-12-29 |
| [`espn_mens_college_basketball_percentiles`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_percentiles) | 73 | 1.4 MB | 2026-12-29 |
| [`espn_mens_college_basketball_rolling_windows`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_rolling_windows) | 70 | 55.1 MB | 2026-12-29 |
| [`mbb_crosswalk`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mbb_crosswalk) | 223 | 47.4 MB | 2026-12-29 |
| [`ncaa_mbb_metric_curves`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_mbb_metric_curves) | 31 | 81.9 MB | 2026-12-29 |
| [`mbb_ratings`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mbb_ratings) | 27 | 1.2 MB | 2026-12-29 |
| [`mbb_player_value`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mbb_player_value) | 28 | 6.0 MB | 2026-12-29 |
| [`mbb_team_adjustment_ledger`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mbb_team_adjustment_ledger) | 28 | 20.9 MB | 2026-12-29 |

<!-- END GENERATED: status -->

## **Consumers**

The packages that read what this repo produces:

- **R:** [hoopR](https://hoopR.sportsdataverse.org): docs at <https://hoopR.sportsdataverse.org>
- **Python:** [`sportsdataverse.mbb`](https://github.com/sportsdataverse/sportsdataverse-py): docs at <https://py.sportsdataverse.org>

Related repositories:

- [hoopR-mbb-raw repository (source: ESPN)](https://github.com/sportsdataverse/hoopR-mbb-raw)
- [hoopR-nba-raw repository (source: ESPN)](https://github.com/sportsdataverse/hoopR-nba-raw)
- [hoopR-nba-data repository (source: ESPN)](https://github.com/sportsdataverse/hoopR-nba-data)
- [hoopR-nba-stats-raw repository (source: NBA Stats)](https://github.com/sportsdataverse/hoopR-nba-stats-raw)
- [hoopR-nba-stats-data repository (source: NBA Stats)](https://github.com/sportsdataverse/hoopR-nba-stats-data)
- [ncaa-mbb-hoops-raw repository (source: stats.ncaa.org)](https://github.com/sportsdataverse/ncaa-mbb-hoops-raw)
- [ncaa-mbb-hoops-data repository (source: stats.ncaa.org)](https://github.com/sportsdataverse/ncaa-mbb-hoops-data)
- [wehoop-wbb-data repository (sibling league: women's college basketball, source: ESPN)](https://github.com/sportsdataverse/wehoop-wbb-data)

## **Stage inventory**

Every numbered pipeline stage in `python/` (auto-listed; run subsets with the `scripts/*.sh` drivers by number or name):

- `python/espn_mbb_01_pbp_creation.py`
- `python/espn_mbb_02_team_box_creation.py`
- `python/espn_mbb_03_player_box_creation.py`
- `python/espn_mbb_04_rosters_creation.py`
- `python/espn_mbb_05_player_season_stats_creation.py`
- `python/espn_mbb_06_team_season_stats_creation.py`
- `python/espn_mbb_07_standings_creation.py`
- `python/espn_mbb_09_game_rosters_creation.py`
- `python/espn_mbb_10_officials_creation.py`
- `python/espn_mbb_11_team_crosswalk_creation.py`
- `python/espn_mbb_12_schedule_crosswalk_creation.py`
- `python/espn_mbb_13_player_crosswalk_creation.py`
- `python/espn_mbb_14_schedules_creation.py`
- `python/espn_mbb_15_shots_creation.py`
- `python/espn_mbb_16_player_core_creation.py`
- `python/espn_mbb_17_rolling_windows_creation.py`
- `python/espn_mbb_18_metric_curves_creation.py`
- `python/espn_mbb_19_percentiles_creation.py`
- `python/mbb_model_01_ratings.py`
- `python/mbb_model_02_player_value.py`
- `python/mbb_model_03_wp_enrich.py`
- `python/mbb_model_04_adjustment_ledger.py`

Model release tags published from here: `espn_mens_college_basketball_pbp`, `mbb_player_value`, `mbb_ratings`, `mbb_team_adjustment_ledger`

Stage numbers are stable identifiers shared with `hoopR-nba-data`, so holes are expected: `08` is
the draft, which only the NBA has. Never renumber a stage to close a hole.

## **Maintainer setup**

- **Python 3 with [uv](https://docs.astral.sh/uv/).** These are the checks `tests.yml` runs:

  ```sh
  uv sync --frozen --dev
  uv run --no-sync pytest -q
  uv run --no-sync ruff check python tests
  (for f in scripts/*.sh ops/*.sh; do bash -n "$f" || exit 1; done)
  ```

- **Secrets (names only):** `SDV_GH_TOKEN` uploads to `sportsdataverse-data`; the built-in `GITHUB_TOKEN` commits to this repository.
- **The dataset inventory above is generated** by `uv run python -m mbb_data_build.docs` (run it from `python/`). Don't edit it by hand.
- **Two jobs run on a server, not in a workflow:** `scripts/cron_kp_fill.sh` adds KenPom ids to the crosswalks and `scripts/cron_alt_fill.sh` adds Fox and Yahoo ids. `-n` is a dry run of either; without it they commit and publish.
- **`scripts/render_model_docs.sh`** renders the model reports in `docs/models/` (it needs Quarto and `uv sync --group docs`, and it is written for Windows: it sets `QUARTO_PYTHON` to `.venv/Scripts/python.exe`).
- Contributions are welcome. [CONTRIBUTING.md](CONTRIBUTING.md) has the commit and pull request rules; run the checks above instead of its R package steps.

## **The SportsDataverse**

`hoopR-mbb-data` is part of the [SportsDataverse](https://sportsdataverse.org/), a set of
open-source packages for sports data. It builds the men's college basketball data that `hoopR` and the Python package load.

| Package | Sport / Scope |
|---|---|
| [**cfbfastR**](https://cfbfastR.sportsdataverse.org/) | College football |
| [**hoopR**](https://hoopR.sportsdataverse.org/) | Men's basketball (NBA and NCAA) |
| [**wehoop**](https://wehoop.sportsdataverse.org/) | Women's basketball (WNBA and NCAA) |
| [**fastRhockey**](https://fastRhockey.sportsdataverse.org/) | Hockey (NHL and PWHL) |
| [**baseballr**](https://billpetti.github.io/baseballr/) | Baseball (MLB, MiLB, NCAA) |
| [**softballR**](https://github.com/sportsdataverse/softballR) | College softball |
| [**oddsapiR**](https://oddsapiR.sportsdataverse.org/) | Sports betting odds |
| [**recruitR**](https://recruitR.sportsdataverse.org/) | College football recruiting |
| [**usfootballR**](https://usfootballR.sportsdataverse.org/) | US soccer |
| [**cfbseedR**](https://cfbseedR.sportsdataverse.org/) · [**cfb4th**](https://cfb4th.sportsdataverse.org/) | CFB playoff simulation · fourth-down decisions |
| [**cfbplotR**](https://cfbplotR.sportsdataverse.org/) · [**sdvplotR**](https://sdvplotR.sportsdataverse.org/) · [**sportyR**](https://sportyR.sportsdataverse.org/) | Logos, colors, tables · playing surfaces |
| [**sportsdataverse-R**](https://r.sportsdataverse.org/) | Umbrella R metapackage |
| [**sportsdataverse-py**](https://py.sportsdataverse.org/) · [**sportsdataverse.js**](https://js.sportsdataverse.org/) | Python and Node.js |

See the full ecosystem at [sportsdataverse.org](https://sportsdataverse.org/).

## **Follow the [SportsDataverse](https://x.com/SportsDataverse) on X and star this repo**

[![X Follow](https://img.shields.io/twitter/follow/SportsDataverse?color=blue&label=%40SportsDataverse&logo=x&style=for-the-badge)](https://x.com/SportsDataverse)

[![GitHub stars](https://img.shields.io/github/stars/sportsdataverse/hoopR-mbb-data.svg?color=eee&logo=github&style=for-the-badge&label=Star%20hoopR--mbb--data&maxAge=2592000)](https://github.com/sportsdataverse/hoopR-mbb-data)

## **Our Authors**

- [Saiem Gilani](https://x.com/saiemgilani)
  <a href="https://x.com/saiemgilani" target="blank"><img src="https://img.shields.io/twitter/follow/saiemgilani?color=blue&label=%40saiemgilani&logo=x&style=for-the-badge" alt="@saiemgilani" /></a>
  <a href="https://github.com/saiemgilani" target="blank"><img src="https://img.shields.io/github/followers/saiemgilani?color=eee&logo=Github&style=for-the-badge" alt="@saiemgilani" /></a>

Contributors: Jason Lee, Billy Fryer and Ross Drucker.

## **Code of Conduct**

This project has a [Code of Conduct](CODE_OF_CONDUCT.md). By contributing, you agree to follow it.

## **Citations**

To cite this data in publications, please use:

```bibtex
@misc{hoopR_mbb_data,
  author = {Gilani, Saiem},
  title = {hoopR-mbb-data: ESPN men's college basketball data for the SportsDataverse},
  url = {https://github.com/sportsdataverse/hoopR-mbb-data},
  year = {2023}
}
```

## **License**

The data in this repository and its releases is licensed under the [Creative Commons Attribution 4.0 International license (CC BY 4.0)](https://creativecommons.org/licenses/by/4.0/); see [LICENSE](LICENSE). You may share and adapt SportsDataverse's part of it for any purpose, including commercially, as long as you give credit. Suggested credit: "Data: SportsDataverse (sportsdataverse.org), CC BY 4.0."

The license covers SportsDataverse's rights in the data: how it was collected, cleaned, joined and modeled. It doesn't grant rights a source holds itself, such as league or team names and logos or a provider's own terms, and it doesn't cover betting lines or odds that appear in the data.

How this applies to private research, commercial use and upstream providers' terms: see [DATA-USE.md](https://github.com/sportsdataverse/sportsdataverse-data/blob/main/DATA-USE.md).

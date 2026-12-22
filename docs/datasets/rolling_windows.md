# `rolling_windows`

Shooting form: each player's field-goal percentage (all attempts, and threes) over the last 50 and 200 attempts, next to the 50 or 200 before them, the form at the start of the season and the player's career. Seasons from 2006; attempts from earlier seasons count toward the windows and the career. Division I shooters only.

`rolling_windows` reshaper -- release tag [`espn_mens_college_basketball_rolling_windows`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_rolling_windows).

| | |
|---|---|
| **Builder** | [`python/espn_mbb_17_rolling_windows_creation.py`](../../python/espn_mbb_17_rolling_windows_creation.py) |
| **Release tag** | [`espn_mens_college_basketball_rolling_windows`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_rolling_windows) |
| **File stem** | `rolling_windows_{season}.{parquet,csv,rds}` |
| **Manifested** | no (no load_mbb_*_manifest() loader yet) |
| **Last published** | — (newest release asset) |
| **Tag created** | — |
| **Release assets** | — |

## Load it

| | |
|---|---|
| **R** | `hoopR::load_mbb_rolling_windows()` |
| **Python** | `sportsdataverse.mbb.load_mbb_rolling_windows()` |

These loaders are in the GitHub versions of hoopR and sportsdataverse; they reach CRAN and PyPI with the next releases.

## Join keys

| column | joins to |
|---|---|
| `entity_id` | ESPN athlete id as text; cast it to an integer to join `athlete_id`. |
| `team_id` | ESPN team id as text; cast it to an integer to join `team_id`. |

## Automation

`.github/workflows/daily_mbb.yml` -- the daily `-l python` run builds and publishes this dataset, unless the repository variable `SDV_PUBLISH_DERIVED` is `0`. `scripts/daily_mbb_data_processor.sh -l derived` (the workflow's `derived_only` input) builds and publishes past seasons. There is no R version.

## Columns

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season the windows run through, as the year it ends in (2026 = 2025-26). |
| `entity_type` | String | Always "player". |
| `entity_id` | String | ESPN athlete id of the shooter, as text. It follows the player across seasons and schools. |
| `entity_name` | String | Shooter's name from the play-by-play; null on the few rows where ESPN left it out (under 2% of shots a season). |
| `team_id` | String | ESPN team id of the shooter's latest counted attempt through the season, as text. |
| `metric` | String | What the row measures: "fg_pct" or "fg3_pct". |
| `window_unit` | String | What the window counts: "fga" (every field-goal attempt) or "fg3a" (three-point attempts), regular season and postseason. |
| `window_n` | Int64 | Window size in attempts (50 or 200), not games. |
| `cur` | Float64 | Make rate over the player's last n attempts through the season (the current window). |
| `prev` | Float64 | Make rate over the window_n attempts just before the current window; null unless that whole window exists. |
| `season_start` | Float64 | Make rate over the last window_n attempts before the season began; null unless the player had taken that many by then. |
| `career_baseline` | Float64 | Make rate over every recorded attempt (2005-06 on) before the current window; null unless there are at least window_n of them. |
| `delta_prev` | Float64 | cur - prev; null when either side is null. |
| `delta_season` | Float64 | cur - season_start; null when either side is null. |
| `delta_career` | Float64 | cur - career_baseline; null when either side is null. |
| `delta_prev_rank` | Int64 | Rank of delta_prev among the season's qualified rows of the same window, 1 = biggest riser; ties share the lowest rank. |
| `n` | Int64 | Attempts the current window holds -- window_n, or fewer for a player who has not taken that many. |
| `qualified` | Boolean | True when n equals window_n. Filter on it before ranking players. |
| `last_event_date` | Date | Date of the player's latest counted attempt through the season. |
| `as_of_date` | Date | Date of the latest counted attempt in the league that season, the date the windows are current through. |
| `id_source` | String | Whose player ids `entity_id` holds: always "espn". |

## Coverage

_Coverage is tracked per release asset on [`espn_mens_college_basketball_rolling_windows`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_rolling_windows)._

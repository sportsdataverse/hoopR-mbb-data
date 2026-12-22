# `rosters`

ESPN's roster endpoint only answers with today's roster. A season captured while it was current holds that roster. An earlier season is built from its game rosters: one row per team and player listed for at least one game, so a player listed by two schools has a row for each (11 players in 2025), and a player who was never on a game roster may have none. Left out: players ESPN lists without an id, and three or more players a team lists in the same single game and who never play for it, which is how ESPN files another team's squad by mistake (32 rows in 2025). In such a season `age`, `experience_years`, `experience_display_value` (the class year) and the `status_*` columns are null, because ESPN only knows today's values. Birth dates are missing for most players since 2019 (97% in 2025), heights and team logos for many at smaller schools, and nearly all of 2003 has no bio or team colors.

`rosters` reshaper -- release tag [`espn_mens_college_basketball_rosters`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_rosters).

| | |
|---|---|
| **Builder** | [`python/espn_mbb_04_rosters_creation.py`](../../python/espn_mbb_04_rosters_creation.py) |
| **Release tag** | [`espn_mens_college_basketball_rosters`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_rosters) |
| **File stem** | `rosters_{season}.{parquet,csv,rds}` |
| **Manifested** | yes |
| **Last published** | 2026-11-13 (newest release asset) |
| **Tag created** | 2026-05-30 |
| **Release assets** | 14 |

## Load it

| | |
|---|---|
| **R** | `hoopR::load_mbb_rosters()` |
| **Python** | `sportsdataverse.mbb.load_mbb_rosters()` |

## Join keys

| column | joins to |
|---|---|
| `team_id` | ESPN team id. Shared by every ESPN dataset here; `team_crosswalk.espn_team_id` maps it to Fox / Yahoo team ids. |
| `athlete_id` | ESPN athlete id. `player_core` holds identity + bio; `player_box`, `rosters`, `player_season_stats` and `game_rosters` key on it. `player_crosswalk.espn_athlete_id` maps it to KenPom / Fox / Yahoo player ids. |

## Automation

`.github/workflows/daily_mbb.yml` -- daily cron, running `scripts/daily_mbb_data_processor.sh` (the single entrypoint). `-l python` is the default and builds via `mbb_data_build`; `-l R` is the retained rollback path over the R creation scripts.

## Columns

| col_name | type | description |
|---|---|---|
| `season` | Int32 | |
| `team_id` | Int32 | |
| `team_slug` | String | |
| `team_abbreviation` | String | |
| `team_display_name` | String | |
| `team_short_display_name` | String | |
| `team_color` | String | |
| `team_alternate_color` | String | |
| `team_logo` | String | |
| `athlete_id` | Int32 | |
| `uid` | String | |
| `guid` | String | |
| `full_name` | String | |
| `display_name` | String | |
| `short_name` | String | |
| `first_name` | String | |
| `last_name` | String | |
| `jersey` | String | |
| `position_abbreviation` | String | |
| `position_name` | String | |
| `position_id` | String | |
| `height` | String | |
| `weight` | String | |
| `age` | String | |
| `date_of_birth` | String | |
| `birth_place_city` | String | |
| `birth_place_state` | String | |
| `birth_place_country` | String | |
| `experience_years` | String | |
| `experience_display_value` | String | |
| `headshot_href` | String | |
| `headshot_alt` | String | |
| `link_web` | String | |
| `status_id` | String | |
| `status_name` | String | |
| `status_type` | String | |

## Coverage

| season | rows |
|---:|---:|
| 2025 | 13,056 |
| 2026 | 12,438 |
| 2027 | 12,617 |

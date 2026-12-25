# `pbp`

`pbp` reshaper -- release tag [`espn_mens_college_basketball_pbp`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_pbp).

| | |
|---|---|
| **Builder** | [`python/espn_mbb_01_pbp_creation.py`](../../python/espn_mbb_01_pbp_creation.py) |
| **Release tag** | [`espn_mens_college_basketball_pbp`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_pbp) |
| **File stem** | `play_by_play_{season}.{parquet,csv,rds}` |
| **Manifested** | no (no load_mbb_*_manifest() loader yet) |
| **Last published** | 2026-11-13 (newest release asset) |
| **Tag created** | 2023-03-29 |
| **Release assets** | 73 |

## Load it

| | |
|---|---|
| **R** | `hoopR::load_mbb_pbp()` |
| **Python** | `sportsdataverse.mbb.load_mbb_pbp()` |

## Join keys

| column | joins to |
|---|---|
| `team_id` | ESPN team id. Shared by every ESPN dataset here; `team_crosswalk.espn_team_id` maps it to Fox / Yahoo team ids. |
| `game_id` | ESPN game id. `schedules` has one row per game; `pbp`, `shots`, `team_box`, `player_box`, `game_rosters` and `officials` key on it. `schedule_crosswalk.espn_game_id` maps it to KenPom / Fox / Yahoo game ids. |
| `home_team_id` | ESPN team id; the same id in every ESPN dataset here (joins `team_id`). |
| `away_team_id` | ESPN team id; the same id in every ESPN dataset here (joins `team_id`). |

## Automation

`.github/workflows/daily_mbb.yml` -- daily cron, running `scripts/daily_mbb_data_processor.sh` (the single entrypoint). `-l python` is the default and builds via `mbb_data_build`; `-l R` is the retained rollback path over the R creation scripts.

## Columns

| col_name | type | description |
|---|---|---|
| `game_play_number` | Int32 | |
| `id` | Int64 | |
| `sequence_number` | Int32 | |
| `type_id` | Int32 | |
| `type_text` | String | |
| `text` | String | |
| `away_score` | Int32 | Away team's score after this play (score_source says where it comes from). |
| `home_score` | Int32 | Home team's score after this play (score_source says where it comes from). |
| `period_number` | Int32 | |
| `period_display_value` | String | |
| `clock_display_value` | String | |
| `scoring_play` | Boolean | |
| `score_value` | Int32 | |
| `wallclock` | String | |
| `shooting_play` | Boolean | |
| `coordinate_x_raw` | Float64 | |
| `coordinate_y_raw` | Float64 | |
| `points_attempted` | Int32 | |
| `short_description` | String | |
| `team_id` | Int32 | |
| `athlete_id_1` | Int32 | |
| `athlete_id_2` | Int32 | |
| `game_id` | Int32 | |
| `season` | Int32 | |
| `season_type` | Int32 | |
| `home_team_id` | Int32 | |
| `home_team_name` | String | |
| `home_team_mascot` | String | |
| `home_team_abbrev` | String | |
| `home_team_name_alt` | String | |
| `away_team_id` | Int32 | |
| `away_team_name` | String | |
| `away_team_mascot` | String | |
| `away_team_abbrev` | String | |
| `away_team_name_alt` | String | |
| `game_spread` | Float64 | |
| `home_favorite` | Boolean | |
| `game_spread_available` | Boolean | |
| `home_team_spread` | Float64 | |
| `half` | Int32 | |
| `time` | String | |
| `clock_minutes` | Int32 | |
| `clock_seconds` | Int32 | |
| `home_timeout_called` | Boolean | |
| `away_timeout_called` | Boolean | |
| `lag_period` | Int32 | |
| `lead_period` | Int32 | |
| `lag_half` | Int32 | |
| `lead_half` | Int32 | |
| `start_period_seconds_remaining` | Int32 | |
| `start_game_seconds_remaining` | Int32 | |
| `end_period_seconds_remaining` | Int32 | |
| `end_game_seconds_remaining` | Int32 | |
| `coordinate_x` | Float64 | |
| `coordinate_y` | Float64 | |
| `game_date` | Date | |
| `game_date_time` | Datetime(time_unit='us', time_zone='America/New_York') | |
| `score_source` | String | Where this game's home_score and away_score come from: 'rebuilt' (added up by sportsdataverse from the scoring plays, and equal to the official final) or 'espn' (ESPN's own running score, kept as it is, falling values included). Seasons built with a newer sportsdataverse-py also carry 'patched' (scoring plays are missing from the feed: the same sum plus the missing points, placed where ESPN's scores show them, so it never falls). One value per game. |
| `order_index` | Int64 | |
| `order_repair` | String | |
| `order_source` | String | |
| `athlete_name_1` | String | |
| `athlete_name_2` | String | |
| `athlete_name_3` | String | |
| `shooter_player_id` | Int32 | |
| `shooter_player_name` | String | |
| `assist_player_id` | Int32 | |
| `assist_player_name` | String | |
| `block_player_id` | Int32 | |
| `block_player_name` | String | |
| `steal_player_id` | Int32 | |
| `steal_player_name` | String | |
| `turnover_player_id` | Int32 | |
| `turnover_player_name` | String | |
| `foul_player_id` | Int32 | |
| `foul_player_name` | String | |
| `rebound_player_id` | Int32 | |
| `rebound_player_name` | String | |
| `sub_in_player_id` | Int32 | |
| `sub_in_player_name` | String | |
| `sub_out_player_id` | Int32 | |
| `sub_out_player_name` | String | |
| `jump_ball_winner_player_id` | Int32 | |
| `jump_ball_winner_player_name` | String | |
| `jump_ball_loser_player_id` | Int32 | |
| `jump_ball_loser_player_name` | String | |
| `jump_ball_recoverer_player_id` | Int32 | |
| `jump_ball_recoverer_player_name` | String | |
| `shot_distance` | Float64 | |
| `is_field_goal` | Boolean | |
| `is_made_shot` | Boolean | |
| `is_missed_shot` | Boolean | |
| `is_free_throw` | Boolean | |
| `is_rebound` | Boolean | |
| `is_turnover` | Boolean | |
| `is_foul` | Boolean | |
| `is_substitution` | Boolean | |
| `is_jump_ball` | Boolean | |
| `is_timeout` | Boolean | |
| `is_steal` | Boolean | |
| `is_block` | Boolean | |
| `shot_family` | String | |
| `is_driving` | Boolean | |
| `is_pullup` | Boolean | |
| `is_step_back` | Boolean | |
| `is_floater` | Boolean | |
| `is_turnaround` | Boolean | |
| `is_fadeaway` | Boolean | |
| `is_running` | Boolean | |
| `is_cutting` | Boolean | |
| `is_alley_oop` | Boolean | |
| `is_putback_type` | Boolean | |
| `is_tip` | Boolean | |
| `is_bank` | Boolean | |
| `is_reverse` | Boolean | |
| `is_finger_roll` | Boolean | |
| `is_assisted` | Boolean | |
| `is_blocked` | Boolean | |
| `ft_number` | Int32 | |
| `ft_attempts` | Int32 | |
| `ft_kind` | String | |
| `foul_class` | String | |
| `is_shooting_foul` | Boolean | |
| `is_offensive_foul` | Boolean | |
| `is_flagrant` | Boolean | |
| `is_technical` | Boolean | |
| `is_take_foul` | Boolean | |
| `is_looseball_foul` | Boolean | |
| `turnover_type_std` | String | |
| `is_live_ball_turnover` | Boolean | |
| `is_team_turnover` | Boolean | |
| `violation_type` | String | |
| `timeout_type` | String | |
| `challenge_outcome` | String | |
| `is_ref_review` | Boolean | |
| `challenge_timeout_retained` | Boolean | |
| `is_offensive_rebound` | Boolean | |
| `is_deadball_rebound` | Boolean | |
| `is_team_play` | Boolean | |
| `shot_value` | Int32 | |
| `possession_start_type` | String | |
| `is_ato` | Boolean | |
| `seconds_into_possession` | Float64 | |
| `is_putback` | Boolean | |
| `is_and_one` | Boolean | |
| `ft_trip_id` | Int32 | |
| `ft_trip_kind` | String | |
| `is_end_period_heave` | Boolean | |
| `is_clutch` | Boolean | |
| `team_fouls_period` | Int32 | |
| `in_penalty` | Boolean | |
| `is_foul_to_give` | Boolean | |
| `is_intentional_foul` | Boolean | |
| `two_for_one` | String | |
| `is_transition` | Boolean | |
| `is_garbage_time` | Boolean | |
| `possession_number` | Int64 | |
| `offense_team_id` | Int32 | |
| `chance_number` | Int64 | |
| `is_second_chance_possession` | Boolean | |
| `is_second_chance_play` | Boolean | |
| `sc_play_pts` | Int64 | |
| `pregame_home_prob` | Float64 | |
| `home_win_prob` | Float64 | |
| `wp_pace_prior` | Boolean | |

## Coverage

| season | rows |
|---:|---:|
| 2003 | 5,182 |
| 2006 | 314,119 |
| 2007 | 457,893 |
| 2008 | 798,658 |
| 2009 | 1,141,127 |
| 2010 | 1,271,470 |
| 2011 | 1,131,683 |
| 2012 | 1,118,161 |
| 2013 | 1,257,727 |
| 2014 | 1,670,308 |
| 2015 | 1,737,302 |
| 2016 | 1,803,531 |
| 2017 | 1,818,853 |
| 2018 | 1,827,395 |
| 2019 | 1,787,332 |
| 2020 | 1,746,980 |
| 2021 | 1,296,252 |
| 2022 | 1,860,561 |
| 2023 | 1,957,375 |
| 2024 | 2,004,997 |
| 2025 | 2,190,101 |
| 2026 | 2,915,731 |
| 2027 | 327,354 |

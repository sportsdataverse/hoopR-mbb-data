# Past-season rosters

Row filters on released files (no column or value changes), downloaded from the `sportsdataverse-data` releases on
2026-12-22 and written to the same `<dataset>/parquet/` layout as `mbb/`, so the directory works as `base`.
Read by `tests/mbb_data_build/test_season_rosters.py`. Tags start with `espn_mens_college_basketball_`.

| File | Tag | Rows x cols | Filter |
|---|---|---|---|
| `game_rosters_2025.parquet` | `..._game_rosters` | 2876 x 22 | teams 96 (Kentucky), 150 (Duke), 190 (Defiance), 325 (Cleveland State), 2427 (UNC Asheville), 2546 (Southeast Missouri State), 2749 (WPI), 130174 (Texas A&M-San Antonio) |
| `player_box_2025.parquet` | `..._player_boxscores` | 2834 x 66 | same teams |
| `player_core_2025.parquet` | `..._player_core` | 168 x 36 | those teams' players |
| `game_rosters_2026.parquet` | `..._game_rosters` | 1076 x 22 | teams 96, 150 |
| `player_box_2026.parquet` | `..._player_boxscores` | 1076 x 66 | teams 96, 150 |
| `player_core_2026.parquet` | `..._player_core` | 30 x 36 | those teams' players |
| `rosters_2026.parquet` | `..._rosters` | 30 x 36 | teams 96, 150 |

`raw/mbb/team_rosters/json/2025/{96,150}.json` are copied unchanged from hoopR-mbb-raw `main`
(2026-12-22). They are ESPN's team rosters of June 2026, filed under 2025: `season.year` in each says 2026.

UNC Asheville and Southeast Missouri State are there for game 401719238, where ESPN lists other schools' players under
both; WPI for its stand-in "Team" entry.

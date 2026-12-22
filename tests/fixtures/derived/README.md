# Derived-dataset fixtures

Real released files, laid out as this repo's tree, for `tests/mbb_data_build/test_derived_datasets.py`.
All downloaded 2026-12-22 from `sportsdataverse/sportsdataverse-data`.

| Files | Release | Rows | Selection |
|---|---|---|---|
| `shots/parquet/shots_{2015,2016}` | `espn_mens_college_basketball_shots` | 4,688 / 5,194 | every shot of Akron's (ESPN team 2006) games; the columns `COLLEGE_SHOT_COLUMNS` |
| `schedules/parquet/mbb_schedule_{2015,2016}` | `espn_mens_college_basketball_schedules` | 35 / 35 | Akron's games |
| `team_box/parquet/team_box_2005`, `schedules/parquet/mbb_schedule_2005` | `..._team_boxscores`, `..._schedules` | 8,732 / 5,048 | the whole 2004-05 season, the columns `basketball_team_games()` reads |
| `ncaa_mbb_shots_2026_slice` | `ncaa_mbb_shots` | 272 | contests 6388905 and 6398358 |

Checks made when the slices were cut:

- Akron's 52 `rolling_windows` rows for 2016 are the same from the slice as from the two full seasons
  (`delta_prev_rank`, which ranks the whole league, aside).
- Akron's attempts match ESPN's box score in every game of both seasons. In four 2014-15 games (400587366,
  400587529, 400587544, 400587572) they do so only once the attempts ESPN logged twice are dropped.
- The 2005 percentiles are the same from the trimmed columns as from the released files.
- ESPN's box scores of the shot-chart contests: Northern Colorado (2458) 30-62, Pepperdine (2492) 28-73,
  Stony Brook (2619) 23-67. All three match. Stony Brook's opponent is not in Division I.

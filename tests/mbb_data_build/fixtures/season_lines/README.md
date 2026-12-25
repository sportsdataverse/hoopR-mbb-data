# season_lines fixtures

Real rows of the published files, cut on 2026-12-25 from the release tags
`espn_mens_college_basketball_player_season_stats` (`lines_*`) and
`espn_mens_college_basketball_player_boxscores` (`box_*`). Nothing is edited; `box_*` keeps only the
columns `season_lines.py` reads.

| season | players | why these |
|---|---|---|
| 2024 | 40, drawn with seed 2024 from those whose box scores hold every game ESPN counts | ESPN's lines are right, so the box scores must reproduce them |
| 2026 | the five with the most double-doubles in the box scores, Hannes Steinbach (5281370) among them | ESPN's double-double count is 0 or 1 for most |
| 2019 | 4278449, 4278306, 4398170 | ESPN has no line for them (404) |
| 2019 | 3161806, 3920221, 3948801 | ESPN has averages without totals, and the box scores hold every game |
| 2019 | 3163295, 4278361 | the same, but the box scores are short of games, so nothing may be added |
| 2019 | 21725 | an ordinary line |

# output_parity fixture

`player_box_401823389.parquet`: every row of ESPN game 401823389 in the published `player_box_2026.parquet`
(release `espn_mens_college_basketball_player_boxscores`, read 2026-12-27), six columns kept.
33 rows; ESPN gave 2 of them, all of one team, no `athlete_id`. Used by
`tests/test_output_parity_harness.py`.

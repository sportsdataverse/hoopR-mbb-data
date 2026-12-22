# `metric_curves`

Field-goal percentage by shot distance, in feet, for the league, each Division I team and each player. Built from the stats.ncaa.org shot charts (`ncaa_mbb_shots`), seasons from 2019.

`metric_curves` reshaper -- release tag [`ncaa_mbb_metric_curves`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_mbb_metric_curves).

| | |
|---|---|
| **Builder** | [`python/espn_mbb_18_metric_curves_creation.py`](../../python/espn_mbb_18_metric_curves_creation.py) |
| **Release tag** | [`ncaa_mbb_metric_curves`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_mbb_metric_curves) |
| **File stem** | `metric_curves_{season}.{parquet,csv,rds}` |
| **Manifested** | no (no load_mbb_*_manifest() loader yet) |
| **Last published** | — (newest release asset) |
| **Tag created** | — |
| **Release assets** | — |

## Load it

| | |
|---|---|
| **R** | `hoopR::load_ncaa_mbb_metric_curves()` |
| **Python** | `sportsdataverse.mbb.load_ncaa_mbb_metric_curves()` |

These loaders are in the GitHub versions of hoopR and sportsdataverse; they reach CRAN and PyPI with the next releases.

## Join keys

| column | joins to |
|---|---|
| `entity_id` | ESPN team id as text on a team row. On a player row, the stats.ncaa.org player id: it is new every season, and `player_crosswalk.ncaa_player_id` maps it to ESPN. |
| `team_id` | ESPN team id as text; cast it to an integer to join `team_id`. |

## Automation

`.github/workflows/daily_mbb.yml` -- the daily `-l python` run builds and publishes this dataset, unless the repository variable `SDV_PUBLISH_DERIVED` is `0`. `scripts/daily_mbb_data_processor.sh -l derived` (the workflow's `derived_only` input) builds and publishes past seasons. There is no R version.

## Columns

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season of the shot charts, as the year it ends in (2026 = 2025-26). |
| `entity_type` | String | Which aggregate the row is: "league", "team" or "player". |
| `entity_id` | String | ESPN team id on a team row, the stats.ncaa.org player id on a player row (a new one every season), both as text; null on the league row. |
| `entity_name` | String | NCAA team name on a team row, the shooter's name on a player row, null on the league row. |
| `team_id` | String | ESPN team id of the player's team, as text; null on league and team rows (a team row's id is `entity_id`). |
| `id_source` | String | Whose player ids `entity_id` holds: always "ncaa" (stats.ncaa.org). |
| `metric` | String | Always "fg_pct_by_shot_distance". |
| `down` | Int64 | Null on every row; only the football curves of the shared contract use it. |
| `x_lo` | Float64 | Lower edge of the shot-distance bucket in feet, inclusive. |
| `x_hi` | Float64 | Upper edge of the shot-distance bucket in feet, exclusive. |
| `attempts` | Int64 | Field-goal attempts in the bucket. An empty bucket has no row. |
| `successes` | Int64 | Made field goals in the bucket. |
| `rate` | Float64 | Field-goal percentage in the bucket as a fraction, successes / attempts, with no smoothing. |
| `epa_per_att` | Float64 | Null on every row; only the football curves of the shared contract use it. |

## Coverage

_Coverage is tracked per release asset on [`ncaa_mbb_metric_curves`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_mbb_metric_curves)._

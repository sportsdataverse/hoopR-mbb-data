# mbb_data_build — Python season-assembly build

A polars port of the `R/espn_mbb_*_creation.R` compile. It reshapes the sibling
[`hoopR-mbb-raw`](https://github.com/sportsdataverse/hoopR-mbb-raw) per-game JSON
into season-level parquet/csv + a manifest and (optionally) uploads them to the
`espn_mens_college_basketball_*` release tags on
[`sportsdataverse-data`](https://github.com/sportsdataverse/sportsdataverse-data).

**Every reshape delegates to a `sportsdataverse.mbb` release producer** — this
package is the season-assembly loop + I/O + publish glue, not the parsing. The R
scripts remain the byte-parity oracle.

```
hoopR-mbb-raw ──(per-game JSON)──▶ mbb_data_build ──(release upload)──▶ sportsdataverse-data ──▶ hoopR::load_mbb_*()
```

This is a **parallel implementation** — the R pipeline (`scripts/daily_mbb_data_processor.sh -l R`)
still drives daily CI. Wiring this package into CI is a separate cutover.

## Run

```sh
# from python/ ; needs uv (https://docs.astral.sh/uv/)
uv sync
uv run python -m mbb_data_build --dataset pbp -s 2025 -e 2025            # build one dataset locally
uv run python -m mbb_data_build --dataset officials -s 2025 -e 2025 --dry-run   # build + show what would publish
uv run python -m mbb_data_build --dataset officials -s 2025 -e 2025 --publish   # build + upload release assets
uv run pytest -q                                                        # full-frame parity vs the committed R oracles
```

- `--dataset` — one of the registry keys (`pbp`, `team_box`, `player_box`,
  `schedules`, `shots`, `rosters`, `player_season_stats`, `team_season_stats`,
  `standings`, `game_rosters`, `officials`, `rolling_windows`, `metric_curves`,
  `percentiles`; **no draft** — MBB has none).
- Build `shots`, `schedules` and `team_box` before the derived datasets:
  `rolling_windows` reads the shots and schedules of every season from 2006 through
  the one being built (a missing file stops it), `percentiles` one season's
  team_box and schedules (2005 on). `metric_curves` reads the `ncaa_mbb_shots`
  release, 2019 on.
- `-s`/`-e` — inclusive season range (end year: `2025` = the 2024-25 season).
- `--raw-root` — sibling `hoopR-mbb-raw` checkout, or an HTTP base URL
  (`HOOPR_MBB_RAW_ROOT` env is the default; a base URL reads over HTTP).
- `--publish` uploads per-file with `--clobber` (never delete-then-recreate,
  which would open a 404 window for live loaders). `--dry-run` builds without
  uploading.
- `pbp` is the exception: `--publish` (and `--dry-run`) on `--dataset pbp` is
  REFUSED unless the tree parquet already carries `pregame_home_prob` +
  `home_win_prob` (`publish.assert_wp_enriched`). The pbp release asset is
  published only by `python -m mbb_model_03_wp_enrich`, which reads the tree
  pbp/schedules/team_box, appends the WP columns and uploads all three formats.

## Dependency

`sportsdataverse` is pinned to git `main` in `pyproject.toml` (`[tool.uv.sources]`)
— the `helper_mbb_*` producers merged there in sdv-py #256.

## Parity

`test_parity_pbp.py` builds four real 2025 games from the raw payloads committed in
`tests/fixtures/pbp_r_oracle/` and asserts full-frame equality against a frozen,
R-built oracle in that folder (provenance in its README). It runs in CI.

The other `tests/mbb_data_build/test_parity_*.py` build each dataset for a real
season into a temp dir and compare against the committed parquet under
`mbb/<dataset>/parquet/`. They skip without a sibling `hoopR-mbb-raw` checkout.
The Python producer now runs the daily build, so any committed season it has
rewritten is Python-built. Against those files these tests catch regressions but
do not prove R parity. The build never writes into the committed `mbb/` tree during tests.

Notes on two deliberate divergences the tests document:
- `player_season_stats` iterates the identity-lookup athlete ids (R's
  `names(identity_lookup)`), and excludes two athlete ids whose *oracle* identity
  disagrees with its own source payload (guarded so the set can't silently grow).
- `officials` and `game_rosters` fall back to `json/final` when the recent-only
  `game_rosters/json` sidecar is absent, recovering pre-scrape seasons with zero
  HTTP. `officials`' `gameInfo.officials` block is byte-identical there;
  `game_rosters`' boxscore roster is structurally identical, diverging only on
  occasional display-name formatting ("L.J. Cryer" vs "LJ Cryer"), and historical
  seasons have no `game_rosters/json` oracle so `json/final` is authoritative.
  The fallback is purely additive — current seasons keep using `game_rosters/json`.

# ops/init

One-time bootstrap scripts (release-tag creation, historical backfill) — not pipeline stages; run from the repo root.
Git history is the archive.

`Rscript ops/init/0001_push_existing_release_data.R` skips the play-by-play outputs under `mbb/pbp/rds/` unless `SDV_R_UPLOAD_PBP=1` is set (`SDV_R_UPLOAD_PBP=1 Rscript ops/init/0001_push_existing_release_data.R`); the Python WP stage (`mbb_model_03_wp_enrich`) is the pbp release's only writer otherwise.

**Warning:** with `SDV_R_UPLOAD_PBP=1` the script uploads every file in `mbb/pbp/rds/` to `espn_mens_college_basketball_pbp` without checking for win-probability columns or event order. Tree files that lack them replace the enriched release assets and remove the win-probability data from the release. To restore it, re-run the Python WP stage, `mbb_model_03_wp_enrich`, for the affected seasons.

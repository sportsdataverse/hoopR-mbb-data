"""Complete the season lines already published for past seasons (:mod:`mbb_data_build.season_lines`).

A rebuild of a past season would read today's raw captures, which can differ from the ones the published
file came from. This reads the committed ``player_season_stats`` file instead (the same bytes as the
release's), adds what the committed ``player_box`` holds, and publishes through the same guard, so the
correction is the only thing that changes.
"""

from __future__ import annotations

import argparse
from pathlib import Path

import polars as pl

from mbb_data_build import io, publish
from mbb_data_build._logging import get_logger
from mbb_data_build.config import REGISTRY
from mbb_data_build.season_lines import SOURCE_COL, complete_from_box

log = get_logger()
DATASET = "player_season_stats"


def complete_season(
    season: int, *, base: str | Path = "mbb", publish_release: bool = False
) -> pl.DataFrame | None:
    """Complete one committed season file, write it, and publish it or dry-run the publish.

    Args:
        season: Season (end year); its season lines and box scores must both be committed.
        base: Root directory of the committed datasets.
        publish_release: Upload the result. The default only prints what would be uploaded.

    Returns:
        The completed season, or ``None`` when the file already has ``stat_source``. Completing it
        again would label the values added the first time as ESPN's.

    Example:
        Quick start::

            from mbb_data_build.complete_season_lines import complete_season
            complete_season(2024)
    """
    spec, box_spec = REGISTRY[DATASET], REGISTRY["player_box"]
    root = Path(base)

    def committed(s) -> pl.DataFrame:
        return pl.read_parquet(io.dataset_dir(s, root) / "parquet" / f"{s.stem}_{season}.parquet")

    lines = committed(spec)
    if SOURCE_COL in lines.columns:
        log.info("%s %s: already completed; left alone", DATASET, season)
        return None
    out = complete_from_box(lines, committed(box_spec))
    io.write_dataset(out, spec, season, base=base)
    publish.publish_dataset(spec, season, base=base, dry_run=not publish_release)
    log.info(
        "%s %s: %d rows added, %d values from the box scores",
        DATASET,
        season,
        out.height - lines.height,
        out.filter(pl.col(SOURCE_COL) == "player_box").height,
    )
    return out


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser("mbb_data_build.complete_season_lines")
    p.add_argument("season", type=int)
    p.add_argument("--base", default="mbb")
    p.add_argument("--publish", action="store_true")
    a = p.parse_args(argv)
    complete_season(a.season, base=a.base, publish_release=a.publish)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

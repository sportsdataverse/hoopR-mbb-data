"""CLI -- mirrors the R processor's per-dataset invocation."""

from __future__ import annotations

import argparse

from mbb_data_build import publish
from mbb_data_build._logging import get_logger
from mbb_data_build.build import SeasonBuildError, build_season
from mbb_data_build.config import REGISTRY

log = get_logger()


# Exit code for a failed release check after a successful build + publish. The
# daily processor keys on it: the season still fails, but its tree files are
# fresh, so wp_enrich may read them.
GAP_RC = 3
# Exit code for a season build that failed loudly (a failed game, or nothing built):
# nothing was written or published for that season.
BUILD_FAILED_RC = 1


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="mbb_data_build")
    p.add_argument("--dataset", required=True, choices=sorted(REGISTRY))
    p.add_argument("-s", "--start", type=int, required=True)
    p.add_argument("-e", "--end", type=int, required=True)
    p.add_argument("--base", default="mbb")
    p.add_argument("--raw-root", default=None)
    g = p.add_mutually_exclusive_group()
    g.add_argument("--publish", action="store_true")
    g.add_argument("--dry-run", action="store_true")
    p.add_argument(
        "--allow-gaps",
        action="store_true",
        help="skip the release season-contiguity check after --publish (a backfill filling a hole season by season)",
    )
    p.add_argument(
        "--allow-empty",
        action="store_true",
        help=(
            "a season whose schedule lists no games (an off-season date) is not an error; "
            "a failed game or a season whose listed games reshape to nothing always is"
        ),
    )
    a = p.parse_args(argv)
    failed: list[int] = []
    for season in range(a.start, a.end + 1):
        try:
            df = build_season(
                a.dataset,
                season,
                base=a.base,
                raw_root=a.raw_root,
                publish_release=a.publish,
                dry_run=a.dry_run,
                allow_empty=a.allow_empty,
            )
        except SeasonBuildError as exc:
            log.error("%s", exc)
            failed.append(season)
            continue
        log.info("%s %s: season complete -- %d rows", a.dataset, season, df.height)
    if failed:
        log.error("%s: season(s) %s FAILED; nothing written for them", a.dataset, failed)
        return BUILD_FAILED_RC
    if a.publish and not a.allow_gaps:
        try:
            publish.check_release_contiguous(REGISTRY[a.dataset])
        except publish.SeasonGapError as exc:
            log.error("%s", exc)
            return GAP_RC
    return 0

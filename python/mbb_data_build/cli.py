"""CLI -- mirrors the R processor's per-dataset invocation."""

from __future__ import annotations

import argparse
import os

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
# Exit code for a per-game range whose every season's schedule LOADED and lists no game_json game
# (--allow-empty, and no game scheduled more than 36 h ago is missing its payload): nothing was
# written, so the tree still holds the previous run's file. The daily processor skips whatever
# reads that file instead of republishing it as fresh. Not a failure. A season-level builder with
# 0 rows, an unreadable schedule and a stale-scraper schedule are failures (rc 1), never rc 4.
NOTHING_BUILT_RC = 4


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(
        prog="mbb_data_build",
        description=(
            "Build (and optionally publish) one dataset for a season range. Every season in the range "
            "runs: a failed season does not stop the others, which are written and, with --publish, "
            "published. The exit code is non-zero if any season failed, and the release "
            "season-contiguity check still runs after --publish."
        ),
    )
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
        "--allow-blank-second-chance",
        action="store_true",
        help="team_box / player_box: build without the season's built pbp under --base, second-chance columns "
        "blank, instead of failing. For a comparison: not with --publish",
    )
    p.add_argument(
        "--allow-empty",
        action="store_true",
        help=(
            "a season whose schedule lists no games (an off-season date) is not an error; "
            "a failed game or a season whose listed games reshape to nothing always is"
        ),
    )
    p.add_argument(
        "--skip-games",
        default=os.environ.get("HOOPR_MBB_SKIP_GAMES", ""),
        help=(
            "comma-separated game ids to let through when their payload is absent, unreadable or fails "
            "to reshape (default: none, env HOOPR_MBB_SKIP_GAMES); each one is logged"
        ),
    )
    a = p.parse_args(argv)
    if a.allow_blank_second_chance and a.publish:
        p.error("--allow-blank-second-chance builds boxes to compare, not to --publish")
    skip = frozenset(int(x) for x in a.skip_games.replace(" ", "").split(",") if x)
    failed: list[int] = []
    built_any = False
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
                allow_blank_second_chance=a.allow_blank_second_chance,
                **({"skip_games": skip} if skip else {}),
            )
        except SeasonBuildError as exc:
            log.error("%s", exc)
            failed.append(season)
            continue
        except Exception:  # noqa: BLE001 - a write/publish error fails this season, not the range
            log.exception("%s %s: build failed", a.dataset, season)
            failed.append(season)
            continue
        built_any = built_any or df.height > 0
        log.info("%s %s: season complete -- %d rows", a.dataset, season, df.height)
    gap = False
    if a.publish and not a.allow_gaps:
        # Checked even when a season failed: the seasons around it are already published, and
        # a hole they leave in the release must be reported, not hidden behind the build error.
        try:
            publish.check_release_contiguous(REGISTRY[a.dataset])
        except publish.SeasonGapError as exc:
            log.error("%s", exc)
            gap = True
    if failed:
        log.error("%s: season(s) %s FAILED; see the errors above", a.dataset, failed)
        return BUILD_FAILED_RC
    if gap and not built_any:
        # A hole in the release and nothing fresh in the tree: a plain failure.
        return BUILD_FAILED_RC
    if gap:
        return GAP_RC
    if not built_any:
        log.warning(
            "%s: NOTHING_BUILT rc=4 for season(s) %s-%s: the schedule loaded and lists no game_json game; "
            "the tree keeps its previous files",
            a.dataset,
            a.start,
            a.end,
        )
        return NOTHING_BUILT_RC
    return 0

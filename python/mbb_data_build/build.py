"""Per-season build driver -- polars port of the R ``mbb_<dataset>_games(y)`` loop.

Enumerate season game-ids -> read each final.json -> reshape (delegating to
the sdv-py producer) -> drift-safe union -> write -> (opt) publish.

Fail loudly: a game whose reshape raises, or whose listed payload cannot be read, fails the whole season
(:class:`SeasonBuildError`, before anything is written or published), and so
does a season whose games all reshape to nothing. The R tryCatch parity used to
log the failure and drop the game, so a season shipped with games missing and a
keyword the locked sdv-py did not know (``TypeError`` on every game) ran green
as "0 games reshaped; nothing written". A schedule that lists no games at all
(an off-season date) is an error too unless the caller passes ``allow_empty``; a
schedule that cannot be read at all is always an error.

Build-order note (MBB delta): ``player_season_stats`` reads player_box's
already-built parquet to backfill athlete identity, so build ``player_box``
before ``player_season_stats`` for a season (see ``reshapers.player_season_stats_builder``).
"""

from __future__ import annotations

import time
from pathlib import Path

import polars as pl

from mbb_data_build import ingest, io, publish, reshapers
from mbb_data_build._logging import get_logger
from mbb_data_build.config import REGISTRY

log = get_logger()

# Non-TTY runs (CI) get a heartbeat line every N games instead of a tqdm bar.
_PROGRESS_EVERY = 250

#: How many failed game ids the error message names before it summarises.
_SHOW_FAILED = 10


class SeasonBuildError(RuntimeError):
    """A per-game season build that must not be written: a game failed, or nothing was built."""


def build_season(
    dataset: str,
    season: int,
    *,
    base: str | Path = "mbb",
    raw_root: str | Path | None = None,
    publish_release: bool = False,
    dry_run: bool = False,
    allow_empty: bool = False,
) -> pl.DataFrame:
    """Build one dataset/season from the raw checkout: reshape, union, write, (opt) publish.

    Args:
        dataset: Key into ``config.REGISTRY`` (e.g. ``"team_box"``).
        season: Season year to build.
        base: Output root directory for ``io.write_dataset``.
        raw_root: Sibling ``hoopR-mbb-raw`` checkout root (arg > ``HOOPR_MBB_RAW_ROOT`` env).
        publish_release: If True, upload the written files via ``publish.publish_dataset``.
        dry_run: If True, run the publish step in dry-run mode (no ``gh`` calls).
        allow_empty: If True, a per-game dataset whose season schedule lists no
            games (an off-season date) returns an empty frame instead of raising.
            It never excuses a failed game or a season whose listed games all
            reshape to nothing.

    Returns:
        pl.DataFrame: The built season frame, or an empty frame (season-level
        builders with no rows; a per-game dataset with no listed games under
        ``allow_empty``).

    Raises:
        SeasonBuildError: The season schedule could not be read (whatever
            ``allow_empty`` says); a per-game dataset had a listed game whose
            payload was absent or unreadable, or whose reshape raised; it listed
            games but reshaped none of them; or (without ``allow_empty``) the
            schedule loaded and listed no games. Nothing is written or published.

    Example:
        Quick start::

            from mbb_data_build.build import build_season
            df = build_season("team_box", 2025)
            print(df.shape)
    """
    spec = REGISTRY[dataset]
    if dataset not in reshapers.SEASON_BUILDERS and spec.reshaper not in reshapers.RESHAPERS:
        # Every dataset in REGISTRY now has a Python builder, so this is a
        # guard against a registry entry added without one -- not a standing
        # R carve-out. The .R creation scripts remain as the `-l R` rollback.
        raise NotImplementedError(
            f"{dataset}: no Python builder registered; see reshapers.SEASON_BUILDERS"
        )
    # All three crosswalks read LIVE ESPN/Fox/Torvik (+ sdv-py's bundled KenPom
    # directory), never the raw repo -- resolving the raw root for them would
    # make the build fail on a machine with no hoopR-mbb-raw checkout, for an
    # input they never open.
    root = None if dataset in reshapers.NO_RAW_INPUT else ingest.raw_root(raw_root)
    started = time.monotonic()
    mode = "http" if isinstance(root, str) else "disk"
    if dataset in reshapers.SEASON_BUILDERS:
        # Season-level datasets (schedules/shots/...) build from the raw season
        # tree and/or already-built parquets -- no per-game loop.
        log.info(
            "%s %s: season-level build starting (raw=%s via %s)",
            dataset,
            season,
            root,
            mode,
        )
        out = reshapers.SEASON_BUILDERS[dataset](season, raw_root=root, base=Path(base))
        if out.height == 0:
            log.warning(
                "%s %s: season-level build produced 0 rows; nothing written",
                dataset,
                season,
            )
            return out
        io.write_dataset(out, spec, season, base=base)
        if publish_release or dry_run:
            publish.publish_dataset(spec, season, base=base, dry_run=dry_run)
        # NB: unlike NBA, MBB does NOT rebuild a master schedule / games-in-
        # data-repo extra here -- ``R/rebuild_mbb_master_schedule.R`` is a
        # maintainer-only interactive util, not part of the daily flow.
        log.info(
            "%s %s: done -- %d rows in %.1fs",
            dataset,
            season,
            out.height,
            time.monotonic() - started,
        )
        return out
    game_ids = ingest.listed_game_ids(season, raw_root=root)
    if game_ids is None:
        # Absent or unreadable (a 429/5xx past the retries) is not an off-season date:
        # allow_empty never excuses it, or the daily would run green on yesterday's tree.
        raise SeasonBuildError(
            f"{dataset} {season}: the season schedule could not be read from {root}; nothing built"
        )
    if not game_ids:
        if not allow_empty:
            raise SeasonBuildError(
                f"{dataset} {season}: no game_json games in the season schedule; nothing built "
                "(pass --allow-empty for an off-season date)"
            )
        log.warning(
            "%s %s: no game_json games in the season schedule; nothing built",
            dataset,
            season,
        )
        return pl.DataFrame()
    log.info(
        "%s %s: per-game build starting -- %d games (raw=%s via %s)",
        dataset,
        season,
        len(game_ids),
        root,
        mode,
    )
    reshape = reshapers.RESHAPERS[spec.reshaper]
    frames: list[pl.DataFrame] = []
    missing: list[int] = []
    failed: list[tuple[int, str]] = []

    def _read_reshape(gid: int):
        final = ingest.read_final(gid, raw_root=root)
        if final is None:
            return ("missing", None, gid, None)
        try:
            frame = reshape(final, season=season, game_id=gid)
        except Exception as e:  # noqa: BLE001 - collected, then the season fails below
            log.error("%s %s: reshape failed for game %s: %r", dataset, season, gid, e)
            return ("failed", None, gid, repr(e))
        return ("ok", frame if (frame is not None and frame.height) else None, gid, None)

    # Fan the per-game reads+reshapes out over a thread pool -- the reads are
    # I/O-bound (HTTP in CI), so this is the difference between a minutes-long
    # and a tens-of-minutes-long season. Results come back in game_ids order,
    # so the concat + stable sort below stay byte-identical to the serial build.
    for n, (status, frame, gid, err) in enumerate(
        ingest.parallel_map(_read_reshape, game_ids), start=1
    ):
        if status == "missing":
            missing.append(gid)
        elif status == "failed":
            failed.append((gid, err))
        elif frame is not None:
            frames.append(frame)
        if n % _PROGRESS_EVERY == 0:
            log.info("%s %s: %d/%d games collected", dataset, season, n, len(game_ids))
    if missing:
        # A game the schedule lists (game_json) whose payload is absent, truncated or
        # past the HTTP retries: the season would ship without it, so it fails too.
        shown = ", ".join(str(g) for g in missing[:_SHOW_FAILED])
        more = f" and {len(missing) - _SHOW_FAILED} more" if len(missing) > _SHOW_FAILED else ""
        failed.extend((g, "payload absent or unreadable") for g in missing)
        log.error(
            "%s %s: %d/%d listed games had no readable payload: %s%s",
            dataset,
            season,
            len(missing),
            len(game_ids),
            shown,
            more,
        )
    if failed:
        shown = ", ".join(f"{g} ({e})" for g, e in failed[:_SHOW_FAILED])
        more = f" and {len(failed) - _SHOW_FAILED} more" if len(failed) > _SHOW_FAILED else ""
        raise SeasonBuildError(
            f"{dataset} {season}: {len(failed)}/{len(game_ids)} games failed (reshape error or unreadable payload); "
            f"nothing written: {shown}{more}"
        )
    if not frames:
        raise SeasonBuildError(
            f"{dataset} {season}: 0 of {len(game_ids)} listed games reshaped to any rows; "
            "nothing written"
        )
    out = pl.concat(frames, how="diagonal_relaxed")
    # R: every per-game season compile is arrange(desc(game_date)) before
    # write/publish (stable, NA last).
    if "game_date" in out.columns:
        out = out.sort("game_date", descending=True, nulls_last=True, maintain_order=True)
    # MBB season-level passes (player_box dedupe; the second-chance columns,
    # which read the season's already-built pbp under ``base``).
    if spec.reshaper in reshapers.SEASON_POSTPROCESS:
        out = reshapers.SEASON_POSTPROCESS[spec.reshaper](out, base=base)
    io.write_dataset(out, spec, season, base=base)
    if publish_release or dry_run:
        publish.publish_dataset(spec, season, base=base, dry_run=dry_run)
    log.info(
        "%s %s: done -- %d rows from %d/%d games in %.1fs",
        dataset,
        season,
        out.height,
        len(frames),
        len(game_ids),
        time.monotonic() - started,
    )
    return out

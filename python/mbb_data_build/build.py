"""Per-season build driver -- polars port of the R ``mbb_<dataset>_games(y)`` loop.

Enumerate season game-ids -> read each final.json -> reshape (delegating to
the sdv-py producer) -> drift-safe union -> write -> (opt) publish. Per-game
failures are swallowed (R tryCatch parity) so one bad payload can't sink the
season.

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


def build_season(
    dataset: str,
    season: int,
    *,
    base: str | Path = "mbb",
    raw_root: str | Path | None = None,
    publish_release: bool = False,
    dry_run: bool = False,
) -> pl.DataFrame:
    """Build one dataset/season from the raw checkout: reshape, union, write, (opt) publish.

    Args:
        dataset: Key into ``config.REGISTRY`` (e.g. ``"team_box"``).
        season: Season year to build.
        base: Output root directory for ``io.write_dataset``.
        raw_root: Sibling ``hoopR-mbb-raw`` checkout root (arg > ``HOOPR_MBB_RAW_ROOT`` env).
        publish_release: If True, upload the written files via ``publish.publish_dataset``.
        dry_run: If True, run the publish step in dry-run mode (no ``gh`` calls).

    Returns:
        pl.DataFrame: The built season frame, or an empty frame if no games qualified.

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
    game_ids = ingest.season_game_ids(season, raw_root=root)
    if not game_ids:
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
    missing = 0
    failed = 0

    def _read_reshape(gid: int):
        final = ingest.read_final(gid, raw_root=root)
        if final is None:
            return ("missing", None)
        try:
            frame = reshape(final, season=season, game_id=gid)
        except Exception as e:  # R tryCatch(...) -> NULL parity
            log.warning("%s %s: reshape failed for game %s: %s", dataset, season, gid, e)
            return ("failed", None)
        return ("ok", frame if (frame is not None and frame.height) else None)

    # Fan the per-game reads+reshapes out over a thread pool -- the reads are
    # I/O-bound (HTTP in CI), so this is the difference between a minutes-long
    # and a tens-of-minutes-long season. Results come back in game_ids order,
    # so the concat + stable sort below stay byte-identical to the serial build.
    for n, (status, frame) in enumerate(ingest.parallel_map(_read_reshape, game_ids), start=1):
        if status == "missing":
            missing += 1
        elif status == "failed":
            failed += 1
        elif frame is not None:
            frames.append(frame)
        if n % _PROGRESS_EVERY == 0:
            log.info("%s %s: %d/%d games collected", dataset, season, n, len(game_ids))
    if missing:
        log.warning(
            "%s %s: %d/%d games had no readable payload",
            dataset,
            season,
            missing,
            len(game_ids),
        )
    if failed:
        log.warning(
            "%s %s: %d/%d games failed to reshape",
            dataset,
            season,
            failed,
            len(game_ids),
        )
    if not frames:
        log.warning("%s %s: 0 games reshaped; nothing written", dataset, season)
        return pl.DataFrame()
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

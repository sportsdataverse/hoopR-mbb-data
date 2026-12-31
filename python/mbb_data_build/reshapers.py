"""Per-dataset reshapers -- each takes one game's final.json + returns a frame.

Every reshaper delegates the actual reshape to a ``sportsdataverse.mbb``
producer (thin league shims over the shared WBB/NBA basketball
implementations); this module is just the registry + per-game glue.
Signature contract: ``(final, *, season, game_id) -> pl.DataFrame``.

Deltas vs the hoopR-nba-data/nba_data_build template (one step removed from
the wehoop-wnba-data original):

* **No draft.** MBB (college) has no draft dataset -- there is no
  ``draft_builder`` / ``draft`` entry in ``RESHAPERS``/``SEASON_BUILDERS``.
* ``officials_builder`` reads the ``game_rosters/json`` sidecar (NOT its own
  ``officials/json`` raw dir -- MBB doesn't have one) via
  ``helper_mbb_officials`` (re-exported from ``sportsdataverse.nba``, same
  as NBA -- officials is a league-neutral dataset).
* ``player_season_stats_builder`` builds its identity lookup from the
  season's already-compiled ``player_box`` parquet
  (``build_mbb_player_identity_lookup``, re-exported from
  ``sportsdataverse.nba.build_nba_player_identity_lookup``), not from team
  rosters -- ESPN's player_season_stats payload is flat/full-career and
  carries no reliable season-scoped identity of its own. This means
  pbp -> team_box -> player_box -> player_season_stats is a real build-order
  dependency for MBB (same NBA delta; WBB/WNBA have no such ordering
  constraint).
* **Season-level postprocess: the second-chance columns (pbp / team_box /
  player_box, sportsdataverse-py #1412, counted from the season's built pbp),
  the player_box dual-team dedupe, and one column backfill.** ``team_box``
  gets an all-null ``largest_lead`` when no game of the season carries one
  (2003 and 2004, NM-0392), as NBA does. The MBB pbp oracle carries no
  ``type_abbreviation`` column at all, so pbp needs none.
  ``player_box`` does need a season-level pass:
  ``dedupe_player_box_dual_team`` (hoopR#23) drops ESPN's dupe-athlete
  double-counts, which needs the whole season frame for its modal-team
  fallback.
  ``media_id`` is likewise NOT a postprocess concern: it is a real (mostly
  null) per-play field the raw payload carries (``plays[].mediaId``), and
  the payload-first-seen column union in ``helper_mbb_play_by_play``
  surfaces it automatically -- no backfill required.
"""

from __future__ import annotations

import os
from pathlib import Path

import polars as pl
from sportsdataverse._espn_basketball_pbp import enrich_release_pbp
from sportsdataverse.mbb import (
    helper_mbb_play_by_play,
    helper_mbb_player_box,
    helper_mbb_schedule,
    helper_mbb_team_box,
)
from sportsdataverse.nba.nba_second_chance import (
    player_second_chance_box,
    second_chance_plays,
    team_second_chance_box,
)

from mbb_data_build._logging import get_logger

log = get_logger()


def team_box_reshaper(final: dict, *, season: int, game_id: int) -> pl.DataFrame:
    return helper_mbb_team_box(final)


#: Environment switch for the basketball pbp event order: sdv-py's ESPN order repairs at the pbp call
#: site. On by default (unset or empty), so the scheduled daily build and a full rebuild write the same
#: order; ``SDV_PBP_EVENT_ORDER=0`` (or ``false`` / ``no`` / ``off``) keeps ESPN's array order.
EVENT_ORDER_ENV = "SDV_PBP_EVENT_ORDER"
#: The values (stripped, lower-cased) that turn it off; anything else, unset or empty included, is on.
EVENT_ORDER_OFF_VALUES = frozenset({"0", "false", "no", "off"})


def event_order_enabled() -> bool:
    """False only when ``SDV_PBP_EVENT_ORDER`` is ``0`` / ``false`` / ``no`` / ``off`` (any case).

    Unset or empty is on. Read at call time, so a test can set it.
    """
    return os.environ.get(EVENT_ORDER_ENV, "").strip().lower() not in EVENT_ORDER_OFF_VALUES


def pbp_reshaper(final: dict, *, season: int, game_id: int) -> pl.DataFrame:
    # order_repairs (sdv-py #1482), on unless SDV_PBP_EVENT_ORDER=0: R1/R2 event-order repairs on
    # rebuilt-score games, plus the order_index / order_source / order_repair columns. The rows come
    # back in the repaired order; game_play_number stays ESPN's array position. wp_enrich publishes
    # this order (sdv-py #1493). With SDV_PBP_EVENT_ORDER=0 the call is the pre-switch one.
    if event_order_enabled():
        pbp = helper_mbb_play_by_play(final, order_repairs=True)
    else:
        pbp = helper_mbb_play_by_play(final)
    if pbp.is_empty():
        return pbp
    # names, labeled actor roles, shot_distance and the play-text descriptor flags (sdv-py #1524)
    return enrich_release_pbp(pbp, final)


def player_box_reshaper(final: dict, *, season: int, game_id: int) -> pl.DataFrame:
    """helper_mbb_player_box() emits the MBB release column order natively.

    The released MBB player_box orders ``active`` LAST, which sdv-py now handles
    in ``mbb_player_box._MBB_FINAL_ORDER`` (on the pinned main), so no local
    reordering is needed here.
    """
    return helper_mbb_player_box(final)


RESHAPERS: dict = {
    "team_box": team_box_reshaper,
    "pbp": pbp_reshaper,
    "player_box": player_box_reshaper,
}

# --- season-level builders (no per-game loop) --------------------------------
# Signature contract: (season, *, raw_root, base) -> pl.DataFrame. Each reads
# the raw season tree and/or the already-built parquets under ``base``.

_SHOTS_COLS = (
    "game_id",
    "season",
    "period_number",
    "clock_display_value",
    "team_id",
    "athlete_id_1",
    "athlete_id_2",
    "type_id",
    "type_text",
    "scoring_play",
    "score_value",
    "coordinate_x",
    "coordinate_y",
    "coordinate_x_raw",
    "coordinate_y_raw",
    # additive name/team columns (2026-07: usable without a second lookup)
    "athlete_name_1",
    "athlete_name_2",
    "team_name",
    "team_mascot",
    "team_abbrev",
)


def shots_from_pbp(pbp: pl.DataFrame) -> pl.DataFrame:
    """R espn_mbb_01 shots block: filter shooting plays, project the shot cols."""
    if pbp.is_empty():
        return pl.DataFrame()
    out = pbp.filter(pl.col("shooting_play") == True)  # noqa: E712
    # shooter's team name/mascot/abbrev from the play's own home/away columns
    team_cols = {
        "team_name": ("home_team_name", "away_team_name"),
        "team_mascot": ("home_team_mascot", "away_team_mascot"),
        "team_abbrev": ("home_team_abbrev", "away_team_abbrev"),
    }
    if "home_team_id" in out.columns:
        out = out.with_columns(
            pl.when(pl.col("team_id") == pl.col("home_team_id"))
            .then(pl.col(home))
            .otherwise(pl.col(away))
            .alias(name)
            for name, (home, away) in team_cols.items()
            if home in out.columns and away in out.columns
        )
    return out.select([c for c in _SHOTS_COLS if c in out.columns])


def _built_game_ids(base: Path, dataset: str, stem: str, season: int) -> list[int]:
    p = base / dataset / "parquet" / f"{stem}_{season}.parquet"
    if not p.exists():
        # Fails open (every flag -> False), like R's empty-espn_df branch. Say so
        # loudly: if this is a pipeline-order violation (or a failed upstream
        # build) rather than a genuinely unbuilt season, the schedule would ship
        # PBP=FALSE for every game.
        log.warning(
            "%s %s: no built parquet at %s -- schedule flags for it will all be False",
            dataset,
            season,
            p,
        )
        return []
    return (
        pl.read_parquet(p, columns=["game_id"])
        .get_column("game_id")
        .cast(pl.Int64)
        .unique()
        .to_list()
    )


def schedules_builder(season: int, *, raw_root: Path | str, base: Path) -> pl.DataFrame:
    """Released schedule = raw schedule + casts/dates + PBP/team_box/player_box flags."""
    from mbb_data_build import ingest

    # raw_root may be a local Path or an HTTP base URL (ingest.raw_root -> Path | str);
    # use the dual-mode reader instead of ``raw_root / ...`` which TypeErrors on a str.
    raw = ingest._read_season_schedule(season, raw_root)
    if raw is None:
        return pl.DataFrame()
    return helper_mbb_schedule(
        raw,
        pbp_game_ids=_built_game_ids(base, "pbp", "play_by_play", season),
        team_box_game_ids=_built_game_ids(base, "team_box", "team_box", season),
        player_box_game_ids=_built_game_ids(base, "player_box", "player_box", season),
    )


def shots_builder(season: int, *, raw_root: Path, base: Path) -> pl.DataFrame:
    """Shots derive from the already-built play_by_play parquet (no extra I/O in R)."""
    p = base / "pbp" / "parquet" / f"play_by_play_{season}.parquet"
    if not p.exists():
        return pl.DataFrame()
    return shots_from_pbp(pl.read_parquet(p))


def _sidecar_builder(subdir: str, helper, *, fallback_subdir: str | None = None) -> object:
    """Per-game sidecar loop (R scripts 09/10): completed games, tryCatch skips.

    ``fallback_subdir`` recovers a game from a second raw location when the
    primary sidecar is absent. Used by officials: its ``gameInfo.officials``
    block is byte-identical in the processed ``json/final`` summary (present for
    ~10x more historical games than the ``game_rosters/json`` scrape: 137k vs
    13k), so pre-scrape seasons compile officials with zero HTTP. Purely additive
    -- for a game whose primary sidecar exists the fallback never fires, so
    current-season output is unchanged.
    """

    def _build(season: int, *, raw_root: Path, base: Path) -> pl.DataFrame:
        from mbb_data_build import ingest

        def _one(gid: int) -> pl.DataFrame | None:
            payload = ingest.read_final(gid, raw_root=raw_root, subdir=subdir)
            if payload is None and fallback_subdir is not None:
                payload = ingest.read_final(gid, raw_root=raw_root, subdir=fallback_subdir)
            if payload is None:
                return None
            try:
                frame = helper(payload, season=season, game_id=gid)
            except Exception as e:  # R tryCatch(...) -> NULL parity
                log.warning("%s: parse failed for game %s: %s", subdir, gid, e)
                return None
            return frame if frame.height else None

        # Thread-pooled reads (I/O-bound HTTP in CI); input-order results keep
        # the concat byte-identical to the serial build.
        gids = ingest.season_completed_game_ids(season, raw_root=raw_root)
        frames = [f for f in ingest.parallel_map(_one, gids) if f is not None]
        if not frames:
            return pl.DataFrame()
        return pl.concat(frames, how="diagonal_relaxed")

    return _build


def _game_rosters_builder() -> object:
    from sportsdataverse.mbb import helper_mbb_game_rosters

    # Same zero-HTTP backfill as officials: fall back to json/final when the
    # recent-only game_rosters/json scrape is absent. The boxscore roster is
    # structurally identical there; the only observed divergence is occasional
    # display-name formatting ("L.J. Cryer" vs "LJ Cryer", 1/31 on the checked
    # game), and historical seasons have no game_rosters/json oracle, so
    # json/final is the authoritative source for them.
    return _sidecar_builder(
        "game_rosters/json", helper_mbb_game_rosters, fallback_subdir="json/final"
    )


def _officials_builder() -> object:
    # MBB has no mbb/officials/ raw dir -- officials are projected from the
    # SAME game_rosters sidecar that backs helper_mbb_game_rosters.
    from sportsdataverse.mbb import helper_mbb_officials

    # Officials' gameInfo.officials block is identical in json/final (verified),
    # so fall back there to recover pre-scrape seasons (game_rosters/json is
    # recent-only) -- same json/final fallback as game_rosters above.
    return _sidecar_builder("game_rosters/json", helper_mbb_officials, fallback_subdir="json/final")


def _per_entity_frames(
    subdir: str,
    season: int,
    raw_root: Path,
    helper,
    id_kw: str,
    payloads: dict[int, dict] | None = None,
) -> list[pl.DataFrame]:
    """R scripts 04/06/07: loop the season's per-entity JSONs, tryCatch skips.

    ``payloads`` (entity id -> JSON) reshapes payloads already read instead of reading them again.
    """
    from mbb_data_build import ingest

    def _one(eid: int) -> pl.DataFrame | None:
        payload = (
            ingest.read_final(eid, raw_root=raw_root, subdir=f"{subdir}/json/{season}")
            if payloads is None
            else payloads[eid]
        )
        if payload is None:
            return None
        try:
            frame = helper(payload, **{"season": season, id_kw: eid})
        except Exception as e:  # R tryCatch(...) -> NULL parity
            log.warning("%s: parse failed for entity %s: %s", subdir, eid, e)
            return None
        return frame if frame.height else None

    # Thread-pooled reads; input-order results keep _season_concat deterministic.
    eids = (
        ingest.season_dir_ids(subdir, season, raw_root=raw_root)
        if payloads is None
        else list(payloads)
    )
    return [f for f in ingest.parallel_map(_one, eids) if f is not None]


def _season_concat(frames: list[pl.DataFrame]) -> pl.DataFrame:
    if not frames:
        return pl.DataFrame()
    # R: season-level distinct().
    return pl.concat(frames, how="diagonal_relaxed").unique(maintain_order=True, keep="first")


def _captured_after(payload: dict | None, season: int) -> bool:
    """Whether a team-roster payload describes a later season than the one it is filed under.

    ESPN's roster endpoint takes no season: it answers with today's roster, and only the payload's own
    ``season.year`` says which one that is. The 2025 captures were taken in June 2026.
    """
    year = ((payload or {}).get("season") or {}).get("year")
    return year is not None and int(year) > season


class MissingInputError(RuntimeError):
    """A season cannot be built because a dataset it is built from is not under ``base``."""


class StaleInputError(MissingInputError):
    """That dataset is under ``base``, but from an earlier build that lacks games the season has now."""


_ROSTER_COLUMNS = (
    "season", "team_id", "team_slug", "team_abbreviation", "team_display_name",
    "team_short_display_name", "team_color", "team_alternate_color", "team_logo", "athlete_id",
    "uid", "guid", "full_name", "display_name", "short_name", "first_name", "last_name", "jersey",
    "position_abbreviation", "position_name", "position_id", "height", "weight", "age",
    "date_of_birth", "birth_place_city", "birth_place_state", "birth_place_country",
    "experience_years", "experience_display_value", "headshot_href", "headshot_alt", "link_web",
    "status_id", "status_name", "status_type",
)  # fmt: skip


def _read_rosters(season: int, raw_root: Path) -> dict[int, dict]:
    """team_id -> the roster payload filed under the season, whichever season it describes."""
    from mbb_data_build import ingest

    subdir = f"team_rosters/json/{season}"
    team_ids = ingest.season_dir_ids("team_rosters", season, raw_root=raw_root)
    payloads = ingest.parallel_map(
        lambda tid: ingest.read_final(tid, raw_root=raw_root, subdir=subdir), team_ids
    )
    return {tid: p for tid, p in zip(team_ids, payloads, strict=True) if p}


def _own_rosters(rosters: dict[int, dict], season: int) -> dict[int, dict]:
    """The payloads that describe the season itself, or none when most were captured in a later one.

    ESPN does not move every team on at once (17 of the 699 men's college pages filed under 2025 still
    say 2025, the rest 2026). A page that moved early is left out: its players are next season's.
    """
    late = sorted(tid for tid, page in rosters.items() if _captured_after(page, season))
    if len(late) * 2 > len(rosters):
        log.info("team_rosters %s: captured in a later season, not used", season)
        return {}
    if late:
        log.warning("team_rosters %s: teams %s show a later season, left out", season, late)
    return {tid: page for tid, page in rosters.items() if tid not in late}


def _season_parquet(base: Path, dataset: str, stem: str, season: int) -> pl.DataFrame:
    """A season file already built under ``base``; empty when absent."""
    path = base / dataset / "parquet" / f"{stem}_{season}.parquet"
    return pl.read_parquet(path) if path.exists() else pl.DataFrame()


#: Players a team lists in one game only, without a minute for it, before that listing counts as wrong.
_MISFILED_PLAYERS = 3
#: A team with fewer games than this lists real players once too: 17 of the 21 Mid-Atlantic Christian players
#: listed in one of its six 2026 games are on its team page.
_MISFILED_TEAM_GAMES = 7


def _drop_misfiled(games: pl.DataFrame, box: pl.DataFrame) -> pl.DataFrame:
    """``games`` without the players ESPN filed under the wrong team, or the wrong year, for one game.

    In game 401719238 (2025) it lists 12 Central Arkansas players under Southeast Missouri State; other
    games carry the women's team (401084708, 2019) or a squad from years before (401602123, 2024). Such a
    group shows up for the team in that game only and never plays for it. One or two such players are
    kept: real bench players look the same.
    """
    keys = [pl.col(c).cast(pl.Int64) for c in ("team_id", "athlete_id")]
    played = box.filter(pl.col("minutes").cast(pl.Float64, strict=False) > 0).select(keys).unique()
    big = games.group_by("team_id").agg(pl.col("game_id").n_unique().alias("n"))
    once = (
        games.group_by("team_id", "athlete_id")
        .agg(pl.col("game_id").n_unique().alias("listed"), pl.col("game_id").first())
        .filter(pl.col("listed") == 1)
        .join(big.filter(pl.col("n") >= _MISFILED_TEAM_GAMES), on="team_id", how="semi")
        .join(played, on=["team_id", "athlete_id"], how="anti")
        .filter(pl.len().over("team_id", "game_id") >= _MISFILED_PLAYERS)
    )
    return games.join(once, on=["team_id", "athlete_id"], how="anti", maintain_order="left")


def _dated_games(games: pl.DataFrame, box: pl.DataFrame, season: int) -> pl.DataFrame:
    """One row per ``game_rosters`` game with its date from the box scores, ordered by id.

    A game without a box score takes the date of the id before it: they are nearly all from before 2014,
    when ESPN's ids mostly ran in date order. The two files list the same games in every published season
    (at most one box score has no roster page), so more than that is a file left from an earlier build.
    """
    dates = box.select(pl.col("game_id").cast(pl.Int64), "game_date").unique("game_id")
    ids = games.select(pl.col("game_id").cast(pl.Int64)).unique()
    absent = dates.join(ids, on="game_id", how="anti").height
    if absent > max(1, 0.01 * dates.height):
        raise StaleInputError(
            f"rosters {season}: game_rosters lacks {absent} of the {dates.height} games in player_box; "
            "rebuild game_rosters first"
        )
    return (
        ids.join(dates, on="game_id", how="left")
        .sort("game_id")
        .with_columns(pl.col("game_date").forward_fill().backward_fill())
    )


def _rosters_from_games(season: int, base: Path) -> pl.DataFrame:
    """A past season's rosters: every player listed on a team's game rosters that season.

    One row per team and player, so a player listed by two schools has a row for each. Jersey, position and
    headshot come from the player's latest game for that team, bio from ``player_core`` and the team's
    colors and logo from ``player_box``. ``age``, ``experience_*`` and the
    ``status_*`` columns stay null: ESPN only knows today's values.
    """
    games = _season_parquet(base, "game_rosters", "game_rosters", season)
    core = _season_parquet(base, "player_core", "player_core", season)
    box = _season_parquet(base, "player_box", "player_box", season)
    if games.is_empty() or core.is_empty() or box.is_empty():
        raise MissingInputError(
            f"rosters {season}: no team_rosters captures of that season, and its game_rosters, "
            f"player_core and player_box are not all built under {base}"
        )

    dates = _dated_games(games, box, season)
    listed = games.filter(
        pl.col("athlete_id").is_not_null(),
        # a few team pages carry a stand-in entry with an id of its own
        ~pl.col("athlete_display_name").str.strip_chars().is_in(["Team", "Unknown Team"]),
    ).with_columns(pl.col("game_id", "team_id", "athlete_id").cast(pl.Int64))
    latest = (
        _drop_misfiled(listed, box)
        .join(dates, on="game_id", how="left")
        .sort("game_date", "game_id", maintain_order=True)
        .unique(["team_id", "athlete_id"], keep="last", maintain_order=True)
    )
    team = (
        box.sort("game_date", maintain_order=True)
        .unique("team_id", keep="last")
        .select(
            pl.col("team_id").cast(pl.Int64),
            "team_short_display_name",
            "team_color",
            "team_alternate_color",
            "team_logo",
        )
    )
    positions = (
        core.select("position_abbreviation", "position_name", "position_id")
        .drop_nulls()
        .unique("position_abbreviation", keep="first", maintain_order=True)
    )
    bio = core.select(
        pl.col("athlete_id").cast(pl.Int64),
        "slug",
        "full_name",
        "first_name",
        "last_name",
        pl.col("display_height").alias("height"),
        pl.col("display_weight").alias("weight"),
        "date_of_birth",
        pl.col("birth_city").alias("birth_place_city"),
        pl.col("birth_state").alias("birth_place_state"),
        pl.col("birth_country").alias("birth_place_country"),
    ).unique("athlete_id", keep="first")
    out = (
        latest.select(
            pl.lit(season).alias("season"),
            pl.col("team_id").cast(pl.Int64),
            "team_slug",
            "team_abbreviation",
            "team_display_name",
            "athlete_id",
            pl.col("athlete_uid").alias("uid"),
            pl.col("athlete_guid").alias("guid"),
            pl.col("athlete_display_name").alias("display_name"),
            pl.col("athlete_short_name").alias("short_name"),
            pl.col("athlete_jersey").alias("jersey"),
            pl.col("athlete_position").alias("position_abbreviation"),
            pl.col("athlete_headshot").alias("headshot_href"),
        )
        .join(team, on="team_id", how="left")
        .join(positions, on="position_abbreviation", how="left")
        .join(bio, on="athlete_id", how="left")
        .with_columns(
            pl.col("full_name").fill_null(pl.col("display_name")),
            pl.when(pl.col("headshot_href").is_not_null())
            .then(pl.col("display_name"))
            .alias("headshot_alt"),
            pl.format(
                "https://www.espn.com/mens-college-basketball/player/_/id/{}/{}",
                "athlete_id",
                "slug",
            ).alias("link_web"),
        )
        .sort("team_id", "display_name", "athlete_id")
    )
    # the captured rosters' types, so the seasons still concatenate
    schema = {c: pl.Int32 if c in ("season", "team_id") else pl.String for c in _ROSTER_COLUMNS}
    return out.select(
        (pl.col(c) if c in out.columns else pl.lit(None)).cast(t).alias(c)
        for c, t in schema.items()
    )


def rosters_builder(season: int, *, raw_root: Path, base: Path) -> pl.DataFrame:
    """The season's rosters: the captured team pages, and the game rosters for what those lack.

    The game rosters stand in for a whole season captured later, or for the few teams ESPN had already
    moved on to the next season when the rest were captured.
    """
    from sportsdataverse.mbb import helper_mbb_rosters

    captured = _read_rosters(season, raw_root)
    own = _own_rosters(captured, season)
    frame = pl.DataFrame()
    if own:
        frame = _season_concat(
            _per_entity_frames("team_rosters", season, raw_root, helper_mbb_rosters, "team_id", own)
        )
        if len(own) == len(captured):
            return frame
    try:
        games = _rosters_from_games(season, base)
    except MissingInputError as exc:
        if captured or isinstance(exc, StaleInputError):
            raise  # the season has rosters to publish, and they would be another season's or cut short
        log.warning("%s", exc)
        return pl.DataFrame()
    if frame.is_empty():
        return games
    lacking = games.filter(~pl.col("team_id").is_in(frame["team_id"].unique().to_list()))
    return pl.concat([frame, lacking], how="diagonal_relaxed")


def rosters_source(rosters: pl.DataFrame) -> str | None:
    """The manifest's ``source_endpoint`` for a built rosters season; None = the registry's own.

    A captured roster always carries ESPN's status of the player; one built from the games never does.
    """
    from mbb_data_build.config import REGISTRY

    from_games = rosters.height > 0 and rosters["status_id"].null_count() == rosters.height
    return REGISTRY["game_rosters"].manifest_endpoint if from_games else None


def team_season_stats_builder(season: int, *, raw_root: Path, base: Path) -> pl.DataFrame:
    from sportsdataverse.mbb import helper_mbb_team_season_stats

    return _season_concat(
        _per_entity_frames("team_stats", season, raw_root, helper_mbb_team_season_stats, "team_id")
    )


def player_season_stats_builder(season: int, *, raw_root: Path, base: Path) -> pl.DataFrame:
    """MBB delta (same as NBA): identity comes from the season's already-built
    player_box parquet (``build_mbb_player_identity_lookup``), not team
    rosters -- ESPN's player_season_stats payload is flat/full-career and
    cannot answer "who played in season Y" on its own. Requires player_box to
    have been built first under ``base``.
    """
    from sportsdataverse.mbb import (
        build_mbb_player_identity_lookup,
        helper_mbb_player_season_stats,
    )

    from mbb_data_build import ingest
    from mbb_data_build.season_lines import complete_from_box

    pb: pl.DataFrame | None = None
    pb_path = base / "player_box" / "parquet" / f"player_box_{season}.parquet"
    if pb_path.exists():
        # The lookup keeps each athlete's LAST row; player_box is written newest
        # game first, so sort oldest first to keep the latest team / jersey.
        pb = pl.read_parquet(pb_path)
        if "game_date" in pb.columns:
            pb = pb.sort("game_date", nulls_last=False, maintain_order=True)
        lookup = build_mbb_player_identity_lookup(pb)
    else:
        log.warning(
            "player_season_stats %s: no built player_box parquet at %s -- "
            "identity columns will be blank (build player_box first)",
            season,
            pb_path,
        )
        lookup = {}

    def _helper(payload: dict, *, season: int, athlete_id: int) -> pl.DataFrame:
        return helper_mbb_player_season_stats(
            payload, season=season, athlete_id=athlete_id, identity_lookup=lookup
        )

    # R's build_season_player_stats() iterates ONLY the identity lookup's
    # athlete ids (i.e. athletes who actually appear in the season's built
    # player_box) -- NOT every athlete json ever scraped into the flat
    # player_season_stats/ raw tree. Iterating the whole flat directory
    # instead would emit extra rows (with blank identity) for athletes whose
    # career-stats file happens to carry a season==Y statistics entry despite
    # never appearing in that season's player_box (confirmed against the
    # 2025 oracle: 2 such athletes, 77 extra rows).
    athlete_ids = sorted({int(k) for k in lookup})

    def _one(aid: int) -> pl.DataFrame | None:
        payload = ingest.read_final(aid, raw_root=raw_root, subdir="player_season_stats/json")
        if payload is None:
            return None
        try:
            frame = _helper(payload, season=season, athlete_id=aid)
        except Exception as e:  # R tryCatch(...) -> NULL parity
            log.warning("player_season_stats: parse failed for athlete %s: %s", aid, e)
            return None
        return frame if frame.height else None

    # Thread-pooled athlete reads (thousands per season over HTTP in CI);
    # input-order results keep _season_concat deterministic.
    frames = [f for f in ingest.parallel_map(_one, athlete_ids) if f is not None]
    # ESPN undercounts double-doubles in some seasons and has dropped some players: season_lines.py.
    return complete_from_box(_season_concat(frames), pb)


def player_core_builder(season: int, *, raw_root: Path, base: Path) -> pl.DataFrame:
    """Athlete identity + bio for the athletes who appeared in ``season``.

    The raw tree is flat (``player_core/json/<athlete_id>.json``, one record per
    athlete -- the core-v2 athlete resource takes no season param), so "who
    played in season Y" comes from the season's already-built player_box.
    Requires player_box to have been built first under ``base``.

    What the season partition MEANS here: "the athletes who appeared in season
    Y, with their CURRENT bio". The season dimension is participation -- it is
    NOT the bio's vintage. ESPN overwrites height/weight/jersey in place, so
    era-correct bio is not obtainable from any ESPN endpoint, and
    ``current_team_id`` is the athlete's team TODAY, not their season team
    (that lives in player_box / player_season_stats). See
    ``sportsdataverse.nba.nba_player_core``.
    """
    from sportsdataverse.mbb import helper_mbb_player_core

    from mbb_data_build import ingest

    pb_path = base / "player_box" / "parquet" / f"player_box_{season}.parquet"
    if not pb_path.exists():
        log.warning(
            "player_core %s: no built player_box parquet at %s -- cannot resolve "
            "which athletes played this season (build player_box first)",
            season,
            pb_path,
        )
        return pl.DataFrame()
    # Only the ID SET is needed, not identity columns -- player_core *is* the
    # identity source. So this reads athlete_id straight off player_box rather
    # than going through an identity lookup (those exist to graft identity onto
    # the identity-less player_season_stats payload). It also keeps this builder
    # identical across all four leagues: wnba/wbb have no player_box-based
    # lookup, only a team_rosters-based one -- and team_rosters is exactly the
    # source ESPN cannot serve historically.
    athlete_ids = sorted(
        {
            int(a)
            for a in pl.read_parquet(pb_path, columns=["athlete_id"])["athlete_id"]
            .drop_nulls()
            .unique()
        }
    )

    def _one(aid: int) -> pl.DataFrame | None:
        payload = ingest.read_final(aid, raw_root=raw_root, subdir="player_core/json")
        if payload is None:
            return None
        try:
            frame = helper_mbb_player_core(payload, athlete_id=aid)
        except Exception as e:  # tryCatch(...) -> NULL parity with the sibling builders
            log.warning("player_core: parse failed for athlete %s: %s", aid, e)
            return None
        return frame if frame.height else None

    # Thread-pooled athlete reads (tens of thousands per season over HTTP in CI);
    # input-order results keep _season_concat deterministic.
    frames = [f for f in ingest.parallel_map(_one, athlete_ids) if f is not None]
    out = _season_concat(frames)
    if out.is_empty():
        return out
    # The helper is a pure athlete projection (it deliberately takes no season --
    # a core record is not season data). The season column belongs to the
    # PARTITION, so the builder stamps it, keeping the released frame
    # self-describing when seasons are concatenated.
    return out.select(pl.lit(season, dtype=pl.Int32).alias("season"), pl.all())


def standings_builder(season: int, *, raw_root: Path, base: Path) -> pl.DataFrame:
    from sportsdataverse.mbb import helper_mbb_standings

    from mbb_data_build import ingest

    payload = ingest.read_final(season, raw_root=raw_root, subdir="standings/json")
    if payload is None:
        return pl.DataFrame()
    out = helper_mbb_standings(payload, season=season)
    # espn_mbb_07:190-ish ends in dplyr::distinct(). A team nested under both a
    # conference and a league group would double up without this.
    return out.unique(maintain_order=True)


def player_crosswalk_builder(season: int, *, raw_root: Path, base: Path) -> pl.DataFrame:
    """Season builder for the player crosswalk -- ``sportsdataverse.mbb.mbb_player_crosswalk``.

    Reads LIVE ESPN + Fox, not the raw repo, so ``raw_root`` is accepted and
    ignored (the ``SEASON_BUILDERS`` signature); ``base`` locates the season's
    team crosswalk for the KenPom player-id leg (``kenpom.add_kp_player_id``,
    read from the private hoopR-kp-data checkout, skipped when absent);
    ``ncaa.add_ncaa_player_id`` adds the stats.ncaa.org id last. The sdv-py
    function raises when a source returns nothing, so a silently-empty
    crosswalk cannot reach the tree -- the error propagates and
    ``build_season`` fails the stage loudly.
    """
    from sportsdataverse.mbb import mbb_player_crosswalk

    from mbb_data_build.alt_fill import carry_forward
    from mbb_data_build.kenpom import add_kp_player_id
    from mbb_data_build.ncaa import add_ncaa_player_id

    # alt_fill (droplet) filled Fox / Yahoo ids from the box-score history; keep them.
    df = add_kp_player_id(mbb_player_crosswalk(season=season), season, base)
    df = carry_forward(df, "player_crosswalk", season, base)
    return add_ncaa_player_id(df, season)  # stats.ncaa.org ids from the mbb_groups aliases


def team_crosswalk_builder(season: int, *, raw_root: Path, base: Path) -> pl.DataFrame:
    """Season builder for the team crosswalk -- ``sportsdataverse.mbb.mbb_team_crosswalk``.

    Reads LIVE ESPN + Fox + Torvik plus sdv-py's BUNDLED KenPom team directory
    (``sportsdataverse/mbb/data/kp_team_info.csv``, hoopR's ``teams_links``),
    not the raw repo, so ``raw_root``/``base`` are accepted and ignored (the
    ``SEASON_BUILDERS`` signature).

    This was the last dataset on R. It was held back on the belief that the
    KenPom join needed the paid feed; it needs KenPom's public team DIRECTORY
    (school + conference per season), not ratings, and sdv-py 0.0.76 bundles
    it. No KenPom credential or request is involved.

    Two documented divergences from the frozen 2026 golden, both benign:
    ``bart_*`` is POPULATED here (359/362) where the golden published it
    all-null -- the R builder wraps ``torvik_ratings()`` in
    ``tryCatch(..., error = NULL)`` and it returned nothing the day the golden
    froze -- so ``match_method`` reads ``fox+bart+kp`` where the golden reads
    ``fox+kp``. hoopR's own documented vocabulary lists ``fox+bart+kp`` first.
    See ``config.REGISTRY`` and the flip commit.

    Torvik comes from the committed ``torvik/`` snapshot, not barttorvik.com,
    which 403s every datacenter IP (see ``torvik_snapshot``).
    """
    from sportsdataverse.mbb import mbb_team_crosswalk

    from mbb_data_build.torvik_snapshot import bart_teams

    return mbb_team_crosswalk(season=season, bart=bart_teams(season), yahoo=True)


def schedule_crosswalk_builder(season: int, *, raw_root: Path, base: Path) -> pl.DataFrame:
    """Season builder for the schedule crosswalk -- ``sportsdataverse.mbb.mbb_schedule_crosswalk``.

    Reads LIVE ESPN, not the raw repo, so ``raw_root`` is accepted and ignored
    (the ``SEASON_BUILDERS`` signature). Torvik's team list and game spine come
    from the committed ``torvik/`` snapshot when the season has one
    (``torvik_snapshot.schedule_inputs``): barttorvik.com 403s every datacenter
    IP, so without it the CI build fails the step every day. sdv-py leaves ``kp_game_id``
    null; ``kenpom.add_kp_game_id`` fills it from the private hoopR-kp-data
    checkout (skipped when absent), finding the team crosswalk under ``base``;
    ``ncaa.add_ncaa_contest_id`` adds the stats.ncaa.org contest id last. Like the player
    crosswalk, sdv-py raises when a source returns nothing, so a silently-empty
    crosswalk cannot reach the tree.

    The Python build carries NO duplicate ``espn_game_id`` rows; the frozen R
    golden carries 67 (byte-identical pairs). That is a defect in the R output,
    not a contract -- see ``config.REGISTRY`` and the flip commit.
    """
    from sportsdataverse.mbb import mbb_schedule_crosswalk

    from mbb_data_build.alt_fill import carry_forward
    from mbb_data_build.kenpom import add_kp_game_id
    from mbb_data_build.ncaa import add_ncaa_contest_id
    from mbb_data_build.torvik_snapshot import fill_bart_winner, schedule_inputs

    xwalk = mbb_schedule_crosswalk(season=season, fox=True, yahoo=True, **schedule_inputs(season))
    xwalk = fill_bart_winner(xwalk, season, base)  # games finished since the Torvik snapshot
    df = add_kp_game_id(xwalk, season, base)
    df = carry_forward(df, "schedule_crosswalk", season, base)  # alt_fill's Fox / Yahoo ids
    path = Path(base) / "schedules" / "parquet" / f"mbb_schedule_{season}.parquet"
    if not path.exists():
        log.warning("No ESPN schedule for %s, score reconciliation unavailable", season)
        return add_ncaa_contest_id(df, season)
    return add_ncaa_contest_id(df, season, espn=pl.read_parquet(path))


def _tree_season(
    base: Path, dataset: str, season: int, columns: list[str] | None = None
) -> pl.DataFrame:
    """One built season out of the tree; a missing file raises, it is never a shorter history."""
    from mbb_data_build.config import REGISTRY

    spec = REGISTRY[dataset]
    path = Path(base) / dataset / "parquet" / f"{spec.stem}_{season}.parquet"
    if not path.exists():
        raise MissingInputError(f"{dataset} {season}: {path} is not built")
    return pl.read_parquet(path, columns=columns)


def rolling_windows_builder(season: int, *, raw_root: Path, base: Path) -> pl.DataFrame:
    """Each shooter's last-50 / last-200 attempt form through ``season``.

    sdv-py's ``college_shot_events`` + ``rolling_windows`` over the tree's ESPN shots, this season
    and every one back to the 2006 floor, dated by the tree's schedules. ESPN's athlete ids follow a
    player across seasons and schools, so ``career_baseline`` covers a transfer's whole career.

    Events are made one FULL season at a time and only then cut to this season's shooters:
    ``college_shot_events`` finds games ESPN logged twice by the share of repeated plays in the whole
    game, which a player filter would distort. Keeping only this season's shooters changes no row,
    since the windows are written, and ranked, for players with an attempt in ``season``.
    """
    from sportsdataverse.analytics.rolling_windows import (
        COLLEGE_SHOT_COLUMNS,
        college_shot_events,
        rolling_windows,
    )

    from mbb_data_build.config import FIRST_SEASON

    def _events(y: int) -> pl.DataFrame:
        shots = _tree_season(base, "shots", y, list(COLLEGE_SHOT_COLUMNS))
        return college_shot_events(shots, _tree_season(base, "schedules", y))

    current = _events(season)
    if current.is_empty():
        return pl.DataFrame()
    shooters = current["entity_id"].unique().implode()
    history = [
        _events(y).filter(pl.col("entity_id").is_in(shooters))
        for y in range(FIRST_SEASON["rolling_windows"], season)
    ]
    events = pl.concat([*history, current], how="vertical")
    return rolling_windows(events, season).with_columns(id_source=pl.lit("espn"))


def metric_curves_builder(season: int, *, raw_root: Path, base: Path) -> pl.DataFrame:
    """FG% by shot distance for the league, each Division I team and each player.

    Reads the ``ncaa_mbb_shots`` release (stats.ncaa.org shot charts, 2019 on, refreshed daily),
    not the tree. ``team_id`` is ESPN's; a player's ``entity_id`` is the NCAA id, which is new every
    season. A season with no file yet gives no rows; a failed download raises.
    """
    from sportsdataverse.analytics.metric_curves import (
        COLLEGE_SHOT_ATTEMPT_COLUMNS,
        college_shot_attempts,
        metric_curves,
    )
    from sportsdataverse.mbb import load_ncaa_mbb_shots

    shots = load_ncaa_mbb_shots(seasons=[season])
    if shots.is_empty():
        return pl.DataFrame()
    shots = shots.select(COLLEGE_SHOT_ATTEMPT_COLUMNS)
    return metric_curves(college_shot_attempts(shots, "mbb"), "mbb")


def percentiles_builder(season: int, *, raw_root: Path, base: Path) -> pl.DataFrame:
    """The season's 99-rung ladder of team-game rates, from the tree's team_box + schedules."""
    from sportsdataverse.analytics.basketball_percentiles import (
        basketball_percentiles,
        basketball_team_games,
    )

    games = basketball_team_games(
        _tree_season(base, "team_box", season), _tree_season(base, "schedules", season), "mbb"
    )
    return basketball_percentiles(games)


SEASON_BUILDERS: dict = {
    "schedules": schedules_builder,
    "shots": shots_builder,
    "game_rosters": _game_rosters_builder(),
    "officials": _officials_builder(),
    "rosters": rosters_builder,
    "team_season_stats": team_season_stats_builder,
    "player_season_stats": player_season_stats_builder,
    "player_core": player_core_builder,
    "standings": standings_builder,
    "player_crosswalk": player_crosswalk_builder,
    "schedule_crosswalk": schedule_crosswalk_builder,
    "team_crosswalk": team_crosswalk_builder,
    "rolling_windows": rolling_windows_builder,
    "metric_curves": metric_curves_builder,
    "percentiles": percentiles_builder,
}

#: Datasets whose builder never opens the raw repo (live-source crosswalks, and the
#: derived datasets, which read this tree or a release).
#: ``build_season`` skips the raw-root resolution for these.
NO_RAW_INPUT: frozenset = frozenset(
    {
        "player_crosswalk",
        "schedule_crosswalk",
        "team_crosswalk",
        "rolling_windows",
        "metric_curves",
        "percentiles",
    }
)


# --- season-level post-processing (after the per-game concat) -----------------


def dedupe_player_box_dual_team(df: pl.DataFrame) -> pl.DataFrame:
    """Drop ESPN dupe-athlete double-counts (hoopR#23).

    ESPN's boxscore payload sometimes lists the same athlete inside BOTH
    teams' ``boxscore.players[].statistics[].athletes`` arrays with an
    identical stat line (e.g. game 401253901: five Oklahoma State players
    also appear in the Texas Tech block; in some games each block carries the
    full union of both rosters). One of the two rows carries the wrong
    ``team_id``. Keep the copy on the athlete's true team, resolved by:

    1. the row ESPN marks ``starter = True`` (the foreign copy never is), else
    2. the athlete's modal ``team_id`` across the season's non-duplicated
       rows (strict majority).

    A pair neither signal resolves is kept as-is (no data loss); ``athlete_id``
    nulls are never treated as duplicates of each other.
    """
    if df.height == 0 or not {"game_id", "athlete_id", "team_id"}.issubset(df.columns):
        return df
    key = ["game_id", "athlete_id"]
    df = df.with_columns(
        (pl.col("athlete_id").is_not_null() & (pl.col("team_id").n_unique().over(key) > 1)).alias(
            "_dupe"
        )
    )
    if not df.get_column("_dupe").any():
        return df.drop("_dupe")
    modal = (
        df.filter(pl.col("_dupe") == False)  # noqa: E712
        .group_by(["athlete_id", "team_id"])
        .agg(pl.len().alias("_n"))
        .group_by("athlete_id")
        .agg(pl.col("team_id").filter(pl.col("_n") == pl.col("_n").max()).alias("_modal"))
        .filter(pl.col("_modal").list.len() == 1)
        .with_columns(pl.col("_modal").list.first())
    )
    starter = pl.col("starter").fill_null(False) if "starter" in df.columns else pl.lit(False)
    df = (
        df.join(modal, on="athlete_id", how="left")
        .with_columns(
            starter.alias("_is_starter"),
            (pl.col("team_id") == pl.col("_modal")).fill_null(False).alias("_is_modal"),
        )
        .with_columns(
            (pl.col("_is_starter") & pl.col("_dupe")).sum().over(key).alias("_n_starter"),
            (pl.col("_is_modal") & pl.col("_dupe")).sum().over(key).alias("_n_modal"),
        )
    )
    keep = (pl.col("_dupe") == False) | (  # noqa: E712
        pl.when(pl.col("_n_starter") == 1)
        .then(pl.col("_is_starter"))
        .when(pl.col("_n_modal") == 1)
        .then(pl.col("_is_modal"))
        .otherwise(pl.lit(True))
    )
    before = df.height
    df = df.filter(keep).drop(
        ["_dupe", "_modal", "_is_starter", "_is_modal", "_n_starter", "_n_modal"]
    )
    if before != df.height:
        log.info("player_box: dropped %d dual-team duplicate rows (hoopR#23)", before - df.height)
    return df


# --- second-chance columns (sportsdataverse-py #1412) -------------------------

#: The league the second-chance count reads the plays as (``sportsdataverse.nba.nba_second_chance``).
SC_LEAGUE = "mbb"

#: The play columns ``sportsdataverse.nba.nba_second_chance`` documents as its input. Used only to read
#: each second-chance function's output schema from a zero-row frame, so a season with no plays still
#: ships the columns (typed, all null).
_SC_INPUT_SCHEMA: dict[str, pl.DataType] = {
    "game_id": pl.Int32,
    "game_play_number": pl.Int32,
    "period_number": pl.Int32,
    "start_period_seconds_remaining": pl.Float64,
    "team_id": pl.Int32,
    "type_text": pl.Utf8,
    "text": pl.Utf8,
    "shooting_play": pl.Boolean,
    "scoring_play": pl.Boolean,
    "home_score": pl.Int32,
    "away_score": pl.Int32,
    "home_team_id": pl.Int32,
    "away_team_id": pl.Int32,
    "athlete_id_1": pl.Int32,
    "athlete_id_2": pl.Int32,
}
_SC_BOX_KEYS = ("game_id", "team_id")
_SC_PLAYER_KEYS = ("game_id", "team_id", "athlete_id")


def _season_pbp(out: pl.DataFrame, base: str | Path) -> pl.DataFrame | None:
    """The already-built season pbp parquet under ``base`` for ``out``'s season, or None.

    The daily build runs pbp before team_box / player_box, so the plays the box
    columns count are the plays of the same run (the tree parquet ``wp_enrich``
    later publishes, before its WP columns).
    """
    if "season" not in out.columns:
        return None
    seasons = out.get_column("season").drop_nulls().unique().to_list()
    if len(seasons) != 1:
        return None
    path = Path(base) / "pbp" / "parquet" / f"play_by_play_{int(seasons[0])}.parquet"
    if not path.is_file():
        # a standalone box build into a fresh base: say so, rather than ship silent nulls
        log.warning(
            "no built pbp at %s: the second-chance columns ship null (build pbp first)", path
        )
        return None
    return pl.read_parquet(path)


def _warn_uncovered(out: pl.DataFrame, pbp: pl.DataFrame | None, dataset: str) -> None:
    """Log the box games the built pbp does not carry (their second-chance columns are null).

    A game ESPN logged without plays is expected; a large count means the pbp parquet is stale
    for this build (rebuild pbp first).
    """
    if pbp is None or "game_id" not in pbp.columns or "game_id" not in out.columns:
        return
    have = pbp.get_column("game_id").unique().implode()
    missing = out.filter(pl.col("game_id").is_in(have) == False)["game_id"].n_unique()  # noqa: E712
    if missing:
        log.warning(
            "%s: %d game(s) not in the built pbp; their second-chance columns are null",
            dataset,
            missing,
        )


def _join_second_chance(out: pl.DataFrame, sc: pl.DataFrame, keys: tuple[str, ...]) -> pl.DataFrame:
    """``out`` with ``sc``'s columns left-joined on ``keys`` (null where a game has no plays)."""
    new = [c for c in sc.columns if c not in keys]
    out = out.drop(new, strict=False)  # a rebuilt frame is counted afresh
    for k in keys:
        if out.schema[k] != sc.schema[k]:
            raise TypeError(
                f"second-chance join key {k}: box {out.schema[k]} != count {sc.schema[k]}"
            )
    # m:1 -- one count row per key, so the box keeps its rows
    return out.join(sc, on=list(keys), how="left", validate="m:1", maintain_order="left")


#: a scratch column (a name no pbp carries) holding ESPN's game_play_number while the count runs
_SC_GPN = "__sc_game_play_number"
#: Where a leftover ``order_index`` waits while sdv-py counts in array order (see :func:`_hide_order_index`).
_SC_HIDDEN_ORDER = "__sc_hidden_order_index"


def _hide_order_index(pbp: pl.DataFrame) -> pl.DataFrame:
    """``pbp`` with ``order_index`` renamed out of sdv-py's sight, in place.

    sdv-py's second-chance functions follow a usable ``order_index`` on their own (sportsdataverse-py
    #1553), so a switch-off count must not hand them a leftover one: the published counts follow the
    switch. ``pbp_with_second_chance`` renames it back after the count.
    """
    return pbp.rename({"order_index": _SC_HIDDEN_ORDER}) if "order_index" in pbp.columns else pbp


def _counts_in_event_order(pbp: pl.DataFrame | None) -> bool:
    """True when the second-chance count should follow ``order_index``: the switch is on and the plays carry it.

    Both, not either: with ``SDV_PBP_EVENT_ORDER`` off a pbp that still carries ``order_index`` (a tree
    file left by an earlier switch-on run) is counted in today's array order, so the published counts
    always follow the switch.
    """
    return pbp is not None and "order_index" in pbp.columns and event_order_enabled()


def _plays_in_event_order(pbp: pl.DataFrame) -> pl.DataFrame:
    """``pbp`` with ``game_play_number`` replaced by its event order, for the second-chance count only.

    sdv-py's second-chance functions read each game in ``game_play_number`` order (ESPN's array
    position). A pbp built with ``SDV_PBP_EVENT_ORDER`` carries ``order_index`` (the repaired event
    order, sdv-py #1482: an and-one free throw after its basket, a putback rebound before it), so the
    count must follow that instead, or a putback is read after its own shot. The rule is sdv-py's
    ``_sort_in_play_order`` (#1493), per game: a game whose every row carries a distinct
    ``order_index`` is counted in that order, any other game (a partial or duplicated index) keeps
    ``game_play_number``. Unless :func:`_counts_in_event_order`, returned with any leftover ``order_index``
    hidden (:func:`_hide_order_index`), so the count stays in array order.
    """
    if not _counts_in_event_order(pbp):
        return _hide_order_index(pbp)
    raw_idx = pl.col("order_index")
    if pbp.schema["order_index"] in (pl.Categorical, pl.String) or isinstance(
        pbp.schema["order_index"], pl.Enum
    ):
        # a Categorical/Enum index casts by its category code, not its text: go through String first
        raw_idx = raw_idx.cast(pl.String)
    idx = raw_idx.cast(pl.Int64, strict=False)
    usable = ((idx.null_count() == 0) & (idx.n_unique() == pl.len())).over("game_id")
    return pbp.with_columns(
        pl.when(usable)
        .then(idx)
        .otherwise(pl.col("game_play_number").cast(pl.Int64))
        .cast(pbp.schema["game_play_number"])
        .alias("game_play_number")
    )


def pbp_with_second_chance(out: pl.DataFrame) -> pl.DataFrame:
    """The season pbp plus sdv-py's second-chance play flags (sportsdataverse-py #1412).

    ``possession_number``, ``offense_team_id``, ``chance_number``, ``is_second_chance_possession``,
    ``is_second_chance_play`` and ``sc_play_pts``, appended after every existing column; rows and their
    order are unchanged (``wp_enrich`` keeps them and appends the WP columns after).
    """
    if out.width <= 1:
        return out
    if _counts_in_event_order(out):
        # count in the event order, then put ESPN's game_play_number back (it is not rewritten)
        keep = out.with_columns(pl.col("game_play_number").alias(_SC_GPN))
        flagged = second_chance_plays(_plays_in_event_order(keep), league=SC_LEAGUE)
        flagged = flagged.with_columns(pl.col(_SC_GPN).alias("game_play_number")).drop(_SC_GPN)
    else:
        flagged = second_chance_plays(_hide_order_index(out), league=SC_LEAGUE)
        if _SC_HIDDEN_ORDER in flagged.columns:
            flagged = flagged.rename({_SC_HIDDEN_ORDER: "order_index"})
    # one dtype per id within the file: the offense id follows the frame's team_id (lossless)
    return flagged.with_columns(pl.col("offense_team_id").cast(out.schema["team_id"]))


def team_box_with_second_chance(out: pl.DataFrame, pbp: pl.DataFrame | None) -> pl.DataFrame:
    """The season team box plus sdv-py's second-chance team columns, counted from ``pbp``.

    ``sc_poss`` ... ``sc_ppp`` and the ``opp_sc_*`` columns of ``team_second_chance_box``
    (its ``opp_team_id`` is left out: the box carries the opponent already). Null on a game the plays
    do not cover; rows and their order are unchanged.
    """
    if out.width <= 1 or not set(_SC_BOX_KEYS) <= set(out.columns):
        return out
    src = _plays_in_event_order(pbp) if pbp is not None else pl.DataFrame(schema=_SC_INPUT_SCHEMA)
    sc = team_second_chance_box(src, league=SC_LEAGUE).drop("opp_team_id")
    return _join_second_chance(out, sc, _SC_BOX_KEYS)


def player_box_with_second_chance(out: pl.DataFrame, pbp: pl.DataFrame | None) -> pl.DataFrame:
    """The season player box plus sdv-py's second-chance player columns, counted from ``pbp``.

    ``sc_fga`` ... ``sc_fg_pct`` of ``player_second_chance_box`` (the shooter gets the field goals and
    free throws, the passer the assist). Zero for a boxed player with none in a counted game; null on a
    game the plays do not cover and on a box row without an athlete id. Rows and their order are unchanged.
    """
    if out.width <= 1 or not set(_SC_PLAYER_KEYS) <= set(out.columns):
        return out
    if pbp is not None and not {"athlete_id_1", "athlete_id_2"} <= set(pbp.columns):
        # a season whose plays name no shooter / passer (2003): no player counts (null, not zero)
        log.warning(
            "the built pbp has no athlete_id_1 / athlete_id_2: player second-chance columns ship null"
        )
        pbp = None
    src = _plays_in_event_order(pbp) if pbp is not None else pl.DataFrame(schema=_SC_INPUT_SCHEMA)
    sc = player_second_chance_box(src, out, league=SC_LEAGUE)
    return _join_second_chance(out, sc, _SC_PLAYER_KEYS)


def second_chance_columns() -> dict[str, tuple[str, ...]]:
    """The columns each release gains, read from the sdv-py functions' own (empty) output.

    ``{"pbp": ..., "team_box": ..., "player_box": ...}``, in the order they are appended.
    """
    empty = pl.DataFrame(schema=_SC_INPUT_SCHEMA)
    plays = [
        c for c in second_chance_plays(empty, league=SC_LEAGUE).columns if c not in _SC_INPUT_SCHEMA
    ]
    team = team_second_chance_box(empty, league=SC_LEAGUE).drop("opp_team_id").columns
    player = player_second_chance_box(empty, league=SC_LEAGUE).columns
    return {
        "pbp": tuple(plays),
        "team_box": tuple(c for c in team if c not in _SC_BOX_KEYS),
        "player_box": tuple(c for c in player if c not in _SC_PLAYER_KEYS),
    }


def pbp_season_postprocess(out: pl.DataFrame, *, base: str | Path = "mbb") -> pl.DataFrame:
    """The second-chance play flags (no column backfill: see the module docstring)."""
    return pbp_with_second_chance(out)


def team_box_season_postprocess(out: pl.DataFrame, *, base: str | Path = "mbb") -> pl.DataFrame:
    """An all-null ``largest_lead`` where no game carries one, then the second-chance team columns.

    ESPN's 2003 and 2004 summaries have no largest lead, so those two seasons came out a column
    short of every other one (the R stage, ``espn_mbb_02``, adds it the same way). The second-chance
    columns are counted from the season's built pbp.
    """
    if "largest_lead" not in out.columns and out.width > 1:
        out = out.with_columns(pl.lit(None, dtype=pl.Utf8).alias("largest_lead"))
    pbp = _season_pbp(out, base)
    _warn_uncovered(out, pbp, "team_box")
    return team_box_with_second_chance(out, pbp)


def player_box_season_postprocess(out: pl.DataFrame, *, base: str | Path = "mbb") -> pl.DataFrame:
    """The hoopR#23 dual-team dedupe, then the second-chance player columns.

    Counted from the season's built pbp after the dedupe, so a dropped foreign copy gets no row.
    """
    deduped = dedupe_player_box_dual_team(out)
    pbp = _season_pbp(deduped, base)
    _warn_uncovered(deduped, pbp, "player_box")
    return player_box_with_second_chance(deduped, pbp)


# The MBB season-level passes: the player_box dual-team dedupe above, and the
# second-chance columns on pbp / team_box / player_box, and team_box's null
# ``largest_lead`` (see module docstring). Each pass takes ``(out, *, base)``.
SEASON_POSTPROCESS: dict = {
    "pbp": pbp_season_postprocess,
    "team_box": team_box_season_postprocess,
    "player_box": player_box_season_postprocess,
}

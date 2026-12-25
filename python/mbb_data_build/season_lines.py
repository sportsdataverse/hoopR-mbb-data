"""Complete ESPN's player season lines from the season's own box scores.

ESPN's college athlete-stats endpoint is wrong in two ways that a new capture does not fix
(checked against the live endpoint 2026-12-25):

- **Double-doubles.** It counts too few, or none: 278 for the men in 2025-26 where the box scores
  hold 3,685 (Hannes Steinbach: ESPN 0, box scores 22), and 0 for every woman in 2017-18 and
  2019-20. In the seasons it gets right the two agree player by player (2021-22 men: 8,267 of 8,267).
- **Players.** It answers 404 for players it once had (105 men with ten or more games in 2018-19), and
  gives others averages without totals, so their teams' season points fall short of the box scores.

:func:`complete_from_box` repairs both from ``player_box`` and says so in ``stat_source``: ``espn`` for
ESPN's own value, ``player_box`` for one counted here. Nothing ESPN got right is replaced:

- a double-double or triple-double count becomes the box score count only where that is higher (a box
  score that is missing can only make our count too low);
- a stat ESPN leaves out is added only when the box scores hold every game ESPN says was played.

Disqualifications, technical fouls and the like are not in the box scores and are never added.

This file is the same in hoopR-mbb-data and wehoop-wbb-data; change both together.
"""

from __future__ import annotations

import struct
from decimal import ROUND_HALF_UP, Decimal
from typing import Any

import polars as pl

SOURCE_COL = "stat_source"
_COUNTS = ("doubleDouble", "tripleDouble")
_TEN = ("points", "rebounds", "assists", "steals", "blocks")
_TEXT = ("stat_label", "stat_display_name", "stat_description")
_KEY = ("category", "stat_name")

#: ESPN's stat name -> the ``player_box`` column it adds up; the average is ``avg`` + the capitalised name.
_SUMS = {
    "offensiveRebounds": "offensive_rebounds",
    "defensiveRebounds": "defensive_rebounds",
    "totalRebounds": "rebounds",
    "assists": "assists",
    "blocks": "blocks",
    "steals": "steals",
    "fouls": "fouls",
    "turnovers": "turnovers",
    "points": "points",
}
_SHOTS = {
    "fieldGoal": ("field_goals_made", "field_goals_attempted"),
    "threePointFieldGoal": (
        "three_point_field_goals_made",
        "three_point_field_goals_attempted",
    ),
    "freeThrow": ("free_throws_made", "free_throws_attempted"),
}


def _round(x: Decimal, places: int) -> str:
    return str(x.quantize(Decimal(1).scaleb(-places), ROUND_HALF_UP))


def _text(num: float, den: float, places: int = 1) -> str:
    """``num / den`` as ESPN prints it (half up); a zero denominator prints as zero."""
    return _round(Decimal(num) / Decimal(den) if den else Decimal(0), places)


def _per_turnover(num: int, turnovers: int) -> str:
    """A ratio to turnovers; ESPN prints ``INF`` for a player with some of the stat and no turnover."""
    return "INF" if num and not turnovers else _text(num, turnovers)


def _pct(made: int, attempted: int) -> str:
    """A shooting percentage as ESPN prints it, half up from a single-precision share.

    The precision shows on ties: 5 of 16 (0.3125, exact) is 31.3, 33 of 80 (just under 0.4125) is 41.2.
    """
    share = struct.unpack("f", struct.pack("f", made / attempted))[0] if attempted else 0.0
    return _round(Decimal(share) * 100, 1)


def played(box: pl.DataFrame) -> pl.DataFrame:
    """One box row per player and game, for players who got into the game."""
    out = box.filter(pl.col("athlete_id").is_not_null() & pl.col("points").is_not_null())
    if "did_not_play" in out.columns:
        out = out.filter(~pl.col("did_not_play").fill_null(False))
    # ESPN lists a few players under both teams of one game (women's 401583922): count the game once.
    return out.unique(["athlete_id", "game_id"], keep="first", maintain_order=True)


def _season_totals(box: pl.DataFrame) -> pl.DataFrame:
    """One row per athlete: games, starts, sums and double-digit games."""
    cols = {*_SUMS.values(), *(c for pair in _SHOTS.values() for c in pair)}
    tens = sum((pl.col(c).cast(pl.Int64) >= 10).fill_null(False).cast(pl.Int32) for c in _TEN)
    return (
        played(box)
        .with_columns(pl.col("athlete_id").cast(pl.Int64), _tens=tens)
        .group_by("athlete_id")
        .agg(
            pl.col("game_id").n_unique().alias("games"),
            pl.col("starter").cast(pl.Boolean).sum().alias("starts"),
            pl.col("minutes").cast(pl.Float64).sum().alias("minutes"),
            pl.col("minutes").is_not_null().all().alias("has_minutes"),
            *(pl.col(c).cast(pl.Int64).sum() for c in sorted(cols)),
            (pl.col("_tens") >= 2).sum().alias("doubleDouble"),
            (pl.col("_tens") >= 3).sum().alias("tripleDouble"),
        )
        .sort("athlete_id")
    )


def _line(t: dict[str, Any]) -> dict[tuple[str, str], str]:
    """An athlete's season line: ``(category, stat_name) -> display_value``."""
    g = t["games"]
    out = {
        ("averages", "gamesPlayed"): str(g),
        ("averages", "gamesStarted"): str(t["starts"]),
        ("miscellaneous", "doubleDouble"): str(t["doubleDouble"]),
        ("miscellaneous", "tripleDouble"): str(t["tripleDouble"]),
        ("miscellaneous", "assistTurnoverRatio"): _per_turnover(t["assists"], t["turnovers"]),
        ("miscellaneous", "stealTurnoverRatio"): _per_turnover(t["steals"], t["turnovers"]),
        ("miscellaneous", "scoringEfficiency"): _text(t["points"], t["field_goals_attempted"], 3),
        ("miscellaneous", "shootingEfficiency"): _text(
            t["field_goals_made"] + 0.5 * t["three_point_field_goals_made"],
            t["field_goals_attempted"],
            2,
        ),
    }
    if t["has_minutes"]:
        out["averages", "avgMinutes"] = _text(t["minutes"], g)
    for name, col in _SUMS.items():
        avg = "avgRebounds" if name == "totalRebounds" else f"avg{name[0].upper()}{name[1:]}"
        out["totals", name] = str(t[col])
        out["averages", avg] = _text(t[col], g)
    for name, (made, att) in _SHOTS.items():
        big = f"avg{name[0].upper()}{name[1:]}"
        out["totals", f"{name}sMade-{name}sAttempted"] = f"{t[made]}-{t[att]}"
        out["averages", f"{big}sMade-{big}sAttempted"] = f"{_text(t[made], g)}-{_text(t[att], g)}"
        for category in ("averages", "totals"):
            out[category, f"{name}Pct"] = _pct(t[made], t[att])
    return out


def _value(display: str) -> float | None:
    return None if display.count("-") == 1 else float(display)


def complete_from_box(lines: pl.DataFrame, box: pl.DataFrame | None) -> pl.DataFrame:
    """``lines`` with ESPN's low double-double counts raised and its missing stats added.

    Args:
        lines: The season's player season stats as built from ESPN's captures.
        box: The season's ``player_box``; ``None`` or empty leaves the values alone. It also names the
            players ESPN has no line for, with the team and jersey of their latest game.

    Returns:
        The same columns plus ``stat_source``, sorted as ``lines`` with the added athletes last.
    """
    from sportsdataverse.wbb.wbb_season_producers import _split_made_attempted

    if lines.is_empty():
        return lines
    lines = lines.with_columns(pl.lit("espn").alias(SOURCE_COL))
    if box is None or box.is_empty():
        return lines
    schema = lines.schema
    totals = _season_totals(box)

    counts = (
        totals.unpivot(_COUNTS, index="athlete_id", variable_name="stat_name", value_name="_box")
        .with_columns(
            pl.col("athlete_id").cast(schema["athlete_id"]),
            pl.col("_box").cast(pl.Float64),
            category=pl.lit("miscellaneous"),
        )
        .select("athlete_id", *_KEY, "_box")
    )
    low = pl.col("_box") > pl.col("value").fill_null(0)
    lines = (
        lines.join(counts, on=["athlete_id", *_KEY], how="left", maintain_order="left")
        .with_columns(
            pl.when(low).then(pl.col("_box")).otherwise(pl.col("value")).alias("value"),
            pl.when(low)
            .then(pl.col("_box").cast(pl.Int64).cast(pl.String))
            .otherwise(pl.col("display_value"))
            .alias("display_value"),
            pl.when(low).then(pl.lit("player_box")).otherwise(pl.col(SOURCE_COL)).alias(SOURCE_COL),
        )
        .drop("_box")
    )

    # ESPN's own labels, in ESPN's order; the made/attempted halves are split off again below.
    names = set(lines["stat_name"].drop_nulls())
    halves = {n for s in names if s.count("-") == 1 for n in s.split("-")}
    template = [
        r
        for r in lines.select(*_KEY, *_TEXT)
        .unique(_KEY, keep="first", maintain_order=True)
        .to_dicts()
        if r["stat_name"] not in halves
    ]
    stat_cols = {*_KEY, *_TEXT, "display_value", "value", SOURCE_COL}
    who_cols = [c for c in lines.columns if c not in stat_cols]
    have: dict[int, set[tuple[str, str]]] = {}
    for aid, category, name in lines.select("athlete_id", *_KEY).iter_rows():
        have.setdefault(aid, set()).add((category, name))
    games = dict(
        lines.filter(pl.col("stat_name") == "gamesPlayed").select("athlete_id", "value").iter_rows()
    )
    who = {
        r["athlete_id"]: r
        for r in lines.select(who_cols).unique("athlete_id", keep="first").to_dicts()
    }
    latest = box.sort("game_date", nulls_last=False, maintain_order=True)
    identity = {
        r["athlete_id"]: r
        for r in latest.select(c for c in who_cols if c in box.columns)
        .unique("athlete_id", keep="last")
        .to_dicts()
    }

    added: list[dict[str, Any]] = []
    for t in totals.iter_rows(named=True):
        aid = t["athlete_id"]
        if aid in have:
            if t["games"] < (games.get(aid) or float("inf")):
                continue
            ident = who[aid]
        else:
            ident = identity[aid]
        line, known = _line(t), have.get(aid, set())
        rows = [
            {**r, "display_value": line[key], "value": _value(line[key])}
            for r in template
            if (key := (r["category"], r["stat_name"])) in line and key not in known
        ]
        added += [
            {**{c: ident.get(c) for c in who_cols}, **r, SOURCE_COL: "player_box"}
            for r in _split_made_attempted(rows)
        ]
    if not added:
        return lines
    extra = pl.DataFrame(added, schema=lines.schema)
    if not halves & names:  # a season built before the halves existed
        extra = extra.filter(~pl.col("stat_name").is_in(sorted(halves)))
    return pl.concat([lines, extra])

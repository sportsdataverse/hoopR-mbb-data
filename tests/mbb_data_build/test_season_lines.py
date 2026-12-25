"""season_lines: ESPN's player season lines, completed from the season's own box scores.

Every frame is a real extract of published files (fixtures/season_lines/README.md).
"""

from pathlib import Path

import polars as pl
import pytest
from mbb_data_build import complete_season_lines, publish
from mbb_data_build.season_lines import SOURCE_COL, complete_from_box

FX = Path(__file__).parent / "fixtures" / "season_lines"
KEY = ["athlete_id", "category", "stat_name"]


def _read(kind: str, season: int) -> pl.DataFrame:
    return pl.read_parquet(FX / f"{kind}_{season}.parquet")


def _completed(season: int) -> pl.DataFrame:
    return complete_from_box(_read("lines", season), _read("box", season))


def _values(df: pl.DataFrame, athlete: int) -> dict[tuple[str, str], str]:
    rows = df.filter(pl.col("athlete_id") == athlete)
    return {
        (c, n): v for c, n, v in rows.select("category", "stat_name", "display_value").iter_rows()
    }


def test_box_scores_reproduce_espns_own_lines():
    """Drop every ESPN stat but games played for 40 players of 2024 and rebuild them from the box."""
    espn = _read("lines", 2024)
    template = espn.filter(pl.col("athlete_id") == espn["athlete_id"][0])
    stripped = pl.concat([template, espn.filter(pl.col("stat_name") == "gamesPlayed")]).unique(
        KEY, keep="first", maintain_order=True
    )
    rebuilt = complete_from_box(stripped, _read("box", 2024)).filter(
        pl.col(SOURCE_COL) == "player_box"
    )
    both = rebuilt.join(espn, on=KEY, how="inner", suffix="_espn")

    assert rebuilt["athlete_id"].n_unique() == 39
    assert both.height == rebuilt.height, "a rebuilt stat has a name ESPN does not use"
    differ = both.filter(
        pl.col("display_value").ne_missing(pl.col("display_value_espn"))
        | pl.col("value").ne_missing(pl.col("value_espn"))
    )
    # One of 1,482: ESPN's box scores mark this player a starter in 11 games, its season line says 13.
    assert differ.select(*KEY, "display_value", "display_value_espn").rows() == [
        (4396640, "averages", "gamesStarted", "11", "13")
    ]


def test_undercounted_double_doubles_are_raised_and_marked():
    """2025-26: ESPN gives Hannes Steinbach (5281370) no double-double; the box scores hold 22."""
    before, after = _read("lines", 2026), _completed(2026)
    key = ("miscellaneous", "doubleDouble")
    assert _values(before, 5281370)[key] == "0"
    assert _values(after, 5281370)[key] == "22"
    raised = after.filter((pl.col("stat_name") == "doubleDouble") & (pl.col("value") == 22))
    assert raised.filter(pl.col("athlete_id") == 5281370)[SOURCE_COL].to_list() == ["player_box"]


@pytest.mark.parametrize("season", [2019, 2024, 2026])
def test_espns_other_values_never_change(season):
    before, after = _read("lines", season), _completed(season)
    head = after.head(before.height)
    assert head.select(KEY).equals(before.select(KEY)), "existing rows moved"
    changed = head.filter(pl.col(SOURCE_COL) == "player_box")
    assert set(changed["stat_name"]) <= {"doubleDouble", "tripleDouble"}
    kept = head[SOURCE_COL] == "espn"
    assert head.filter(kept).drop(SOURCE_COL).equals(before.filter(kept))
    old = before.filter(~kept)["value"].fill_null(0)
    assert (changed["value"] > old).all(), "a count may only go up"
    assert after.select(KEY).is_duplicated().sum() == 0


@pytest.mark.parametrize("athlete", [4278449, 4278306, 4398170])
def test_a_player_espn_has_no_line_for_gets_one(athlete):
    assert _read("lines", 2019).filter(pl.col("athlete_id") == athlete).is_empty()
    line = _completed(2019).filter(pl.col("athlete_id") == athlete)
    box = _read("box", 2019).filter((pl.col("athlete_id") == athlete) & ~pl.col("did_not_play"))
    got = _values(line, athlete)
    assert got["averages", "gamesPlayed"] == str(box["game_id"].n_unique())
    assert got["totals", "points"] == str(box["points"].sum())
    assert set(line[SOURCE_COL]) == {"player_box"}
    latest = box.sort("game_date").row(-1, named=True)
    for col in ("athlete_display_name", "team_id", "team_display_name"):
        assert line[col].unique().to_list() == [latest[col]]


def test_missing_totals_are_added_only_when_the_box_has_every_game():
    before, after = _read("lines", 2019), _completed(2019)
    for athlete in (3161806, 3920221, 3948801):  # averages only, and the box holds every game
        assert ("totals", "points") not in _values(before, athlete)
        assert ("totals", "points") in _values(after, athlete)
    for athlete in (3163295, 4278361):  # averages only, but the box is short of games
        assert set(_values(after, athlete)) == set(_values(before, athlete))


@pytest.mark.parametrize("box", [None, "empty"])
def test_without_a_box_only_the_source_column_is_added(box):
    lines = _read("lines", 2024)
    frame = _read("box", 2024).clear() if box else None
    out = complete_from_box(lines, frame)
    assert out.drop(SOURCE_COL).equals(lines)
    assert set(out[SOURCE_COL]) == {"espn"}


def test_the_made_attempted_halves_follow_their_parent():
    added = _completed(2019).filter(pl.col("athlete_id") == 4278449)
    pairs = added.filter(pl.col("stat_name").str.count_matches("-", literal=True) == 1)
    assert pairs.height > 0
    names = set(_read("lines", 2019)["stat_name"])
    split = {p for n in pairs["stat_name"] for p in n.split("-")}
    got = _values(added, 4278449)
    if split & names:
        for cat, name, shown in pairs.select("category", "stat_name", "display_value").iter_rows():
            assert [got[cat, p] for p in name.split("-")] == shown.split("-")
    else:  # published before the halves existed
        assert not split & set(added["stat_name"])


def test_a_published_season_is_completed_once(tmp_path, monkeypatch):
    """The by-hand tool starts from the committed file, publishes through the guard, and never runs twice."""
    for kind, folder in (("lines", "player_season_stats"), ("box", "player_box")):
        out = tmp_path / folder / "parquet"
        out.mkdir(parents=True)
        _read(kind, 2026).write_parquet(out / f"{folder}_2026.parquet")
    runs = []
    monkeypatch.setattr(
        publish,
        "publish_dataset",
        lambda spec, season, **kw: runs.append((spec.dataset, season, kw)),
    )

    assert complete_season_lines.main(["2026", "--base", str(tmp_path)]) == 0
    done = pl.read_parquet(
        tmp_path / "player_season_stats/parquet/player_season_stats_2026.parquet"
    )
    want = _completed(2026)
    assert done.select(want.columns).equals(want)
    assert runs == [("player_season_stats", 2026, {"base": str(tmp_path), "dry_run": True})]

    assert complete_season_lines.main(["2026", "--base", str(tmp_path), "--publish"]) == 0
    assert len(runs) == 1, "a completed season was published again"

"""The second-chance columns the pbp / team_box / player_box releases carry (sportsdataverse-py #1412).

Fixture: one real released game, 401721104 (2024-25, team 2130 vs team 2115), sliced from the committed
``mbb/{pbp,team_box,player_box}/parquet/*_2025.parquet`` (the pbp without its two WP columns, as the
build tree holds it before ``wp_enrich``). Its expected values are the hand counts in
sportsdataverse-py ``tests/fixtures/second_chance/hand_counts.yaml`` (counted play by play from the
text, independently of the code), so these tests check the producer wiring against a count, not
against the function's own output.
"""

from pathlib import Path

import polars as pl
import pytest
from mbb_data_build import wp_enrich
from mbb_data_build.reshapers import (
    _SC_INPUT_SCHEMA,
    SEASON_POSTPROCESS,
    dedupe_player_box_dual_team,
    pbp_season_postprocess,
    pbp_with_second_chance,
    player_box_season_postprocess,
    player_box_with_second_chance,
    second_chance_columns,
    team_box_season_postprocess,
    team_box_with_second_chance,
)

FIXTURES = Path(__file__).parent / "fixtures"
GAME = 401721104

PLAY_COLUMNS = {
    "possession_number": pl.Int64,
    "offense_team_id": pl.Int32,
    "chance_number": pl.Int64,
    "is_second_chance_possession": pl.Boolean,
    "is_second_chance_play": pl.Boolean,
    "sc_play_pts": pl.Int64,
}

#: sportsdataverse-py tests/fixtures/second_chance/hand_counts.yaml, mbb_401721104 teams
HAND_TEAMS = {
    2130: {"sc_fga": 14, "sc_fgm": 6, "sc_fg3a": 4, "sc_fg3m": 1, "sc_fta": 4, "sc_ftm": 3,
           "sc_fg_pts": 13, "sc_ft_pts": 3, "sc_ast": 3, "sc_pts": 16, "sc_poss": 11},
    2115: {"sc_fga": 4, "sc_fgm": 3, "sc_fg3a": 0, "sc_fg3m": 0, "sc_fta": 0, "sc_ftm": 0,
           "sc_fg_pts": 6, "sc_ft_pts": 0, "sc_ast": 2, "sc_pts": 6, "sc_poss": 4},
}  # fmt: skip
#: the same file's players (team, athlete); a stat it leaves out is 0
HAND_PLAYERS = {
    (2130, 5241708): {"sc_fga": 5, "sc_fgm": 3, "sc_fg3a": 1, "sc_fta": 3, "sc_ftm": 2, "sc_fg_pts": 6,
                      "sc_ft_pts": 2, "sc_ast": 1},
    (2130, 4433257): {"sc_fga": 5, "sc_fgm": 2, "sc_fg3a": 1, "sc_fg3m": 1, "sc_fg_pts": 5},
    (2130, 5108787): {"sc_ast": 2},
    (2115, 4896534): {"sc_fga": 2, "sc_fgm": 2, "sc_fg_pts": 4},
    (2115, 5177229): {"sc_ast": 1},
}  # fmt: skip
COUNTS = (
    "sc_fga",
    "sc_fgm",
    "sc_fg3a",
    "sc_fg3m",
    "sc_fta",
    "sc_ftm",
    "sc_fg_pts",
    "sc_ft_pts",
    "sc_ast",
)


def _fixture(ds: str) -> pl.DataFrame:
    return pl.read_parquet(FIXTURES / f"second_chance_{GAME}_{ds}.parquet")


@pytest.fixture
def base(tmp_path) -> Path:
    """A build tree holding the game's pbp the way the pbp build writes it (flags included)."""
    pbp = pbp_with_second_chance(_fixture("pbp"))
    (tmp_path / "pbp" / "parquet").mkdir(parents=True)
    pbp.write_parquet(tmp_path / "pbp" / "parquet" / "play_by_play_2025.parquet")
    return tmp_path


def test_every_season_pass_takes_the_build_base():
    assert set(SEASON_POSTPROCESS) == {"pbp", "team_box", "player_box"}
    assert SEASON_POSTPROCESS["pbp"] is pbp_season_postprocess
    assert SEASON_POSTPROCESS["team_box"] is team_box_season_postprocess
    assert SEASON_POSTPROCESS["player_box"] is player_box_season_postprocess


def test_pbp_gains_the_play_flags_after_every_column_and_keeps_its_rows():
    pbp = _fixture("pbp")
    out = pbp_season_postprocess(pbp, base="nonexistent-base")
    assert out.columns == [*pbp.columns, *PLAY_COLUMNS]
    assert {c: out.schema[c] for c in PLAY_COLUMNS} == PLAY_COLUMNS
    assert out.select(pbp.columns).equals(pbp)
    counted = (
        out.filter(pl.col("is_second_chance_play") == True)  # noqa: E712
        .group_by("offense_team_id")
        .agg(pl.col("sc_play_pts").sum())
    )
    assert dict(counted.iter_rows()) == {t: v["sc_pts"] for t, v in HAND_TEAMS.items()}


def test_the_wp_compile_keeps_the_flags(base):
    """``wp_enrich`` refuses to publish a pbp whose input columns its compile dropped or retyped."""
    pbp = pl.read_parquet(base / "pbp" / "parquet" / "play_by_play_2025.parquet")

    def fake_compile(p, schedule, team_box):
        return p.with_columns(pl.lit(0.5).alias(c) for c in wp_enrich.WP_COLS)

    for ds in ("schedules", "team_box"):
        (base / ds / "parquet").mkdir(parents=True)
    pl.DataFrame({"game_id": [GAME]}).write_parquet(
        base / "schedules" / "parquet" / "mbb_schedule_2025.parquet"
    )
    _fixture("team_box").write_parquet(base / "team_box" / "parquet" / "team_box_2025.parquet")
    assert wp_enrich.enrich_and_publish(2025, base=base, dry_run=True, compile=fake_compile)
    assert set(PLAY_COLUMNS) <= set(pbp.columns)


def test_team_box_matches_the_hand_count(base):
    box = _fixture("team_box")
    out = team_box_season_postprocess(box, base=base)
    assert out.height == box.height
    assert out.select(box.columns).equals(box)
    assert out.columns == [*box.columns, *second_chance_columns()["team_box"]]
    for team, want in HAND_TEAMS.items():
        row = out.filter(pl.col("team_id") == team).row(0, named=True)
        assert {k: row[k] for k in want} == want, team
        other = HAND_TEAMS[next(t for t in HAND_TEAMS if t != team)]
        assert row["opp_sc_pts"] == other["sc_pts"]
        assert row["sc_pts_unattributed"] == 0


def test_player_box_matches_the_hand_count_after_the_dedupe(base):
    box = _fixture("player_box")
    out = player_box_season_postprocess(box, base=base)
    assert out.height == dedupe_player_box_dual_team(box).height == box.height
    assert out.select(box.columns).equals(box)
    for (team, athlete), want in HAND_PLAYERS.items():
        row = out.filter((pl.col("team_id") == team) & (pl.col("athlete_id") == athlete)).row(
            0, named=True
        )
        assert {k: row[k] for k in COUNTS} == {k: want.get(k, 0) for k in COUNTS}, (team, athlete)
    sums = out.group_by("team_id").agg(pl.col("sc_pts").sum())
    assert dict(sums.iter_rows()) == {t: v["sc_pts"] for t, v in HAND_TEAMS.items()}


def test_a_season_without_built_plays_ships_the_columns_null():
    box = _fixture("team_box")
    out = team_box_season_postprocess(box, base="nonexistent-base")
    assert out.height == box.height
    assert "sc_pts" in out.columns and out["sc_pts"].null_count() == box.height
    players = player_box_with_second_chance(_fixture("player_box"), None)
    assert players["sc_pts"].null_count() == players.height


def test_the_empty_input_schema_is_one_the_count_accepts():
    empty = pl.DataFrame(schema=_SC_INPUT_SCHEMA)
    assert team_box_with_second_chance(_fixture("team_box"), empty)["sc_pts"].null_count() == 2


def test_a_join_key_dtype_mismatch_raises_instead_of_casting(base):
    box = _fixture("team_box").with_columns(pl.col("team_id").cast(pl.Int64))
    with pytest.raises(TypeError, match="team_id"):
        team_box_season_postprocess(box, base=base)


def test_a_rebuilt_box_is_counted_afresh(base):
    once = team_box_season_postprocess(_fixture("team_box"), base=base)
    twice = team_box_season_postprocess(once, base=base)
    assert twice.columns == once.columns and twice.equals(once)


def test_a_game_the_plays_do_not_cover_is_null_and_a_covered_one_is_not(base):
    box = _fixture("team_box")
    other = box.with_columns(pl.lit(1, dtype=pl.Int32).alias("game_id"))  # a game with no plays
    out = team_box_season_postprocess(pl.concat([box, other]), base=base)
    assert out.height == 2 * box.height
    assert out.filter(pl.col("game_id") == GAME)["sc_pts"].null_count() == 0
    assert out.filter(pl.col("game_id") == 1)["sc_pts"].null_count() == box.height


def test_a_rebuilt_player_box_is_counted_afresh(base):
    once = player_box_season_postprocess(_fixture("player_box"), base=base)
    twice = player_box_season_postprocess(once, base=base)
    assert twice.columns == once.columns and twice.equals(once)


def test_plays_without_a_passer_column_ship_null_player_columns():
    """2003's plays carry no athlete_id_2: the player columns ship null, not a crash or zeros."""
    pbp = _fixture("pbp").drop("athlete_id_2")
    out = player_box_with_second_chance(_fixture("player_box"), pbp)
    assert out.height == _fixture("player_box").height
    assert out["sc_ast"].null_count() == out.height and out["sc_pts"].null_count() == out.height
    # the team box still counts (an assist read from the text alone)
    team = team_box_with_second_chance(_fixture("team_box"), pbp)
    assert team["sc_pts"].to_list() == [HAND_TEAMS[t]["sc_pts"] for t in team["team_id"]]


def test_the_offense_id_follows_the_frame_team_id_dtype():
    pbp = _fixture("pbp").with_columns(pl.col("team_id").cast(pl.Int64))
    assert pbp_with_second_chance(pbp).schema["offense_team_id"] == pl.Int64


def test_a_season_without_largest_lead_still_ships_the_column():
    """2003 and 2004 summaries carry none (NM-0392); every other season has it, as String."""
    box = _fixture("team_box")
    assert box.schema["largest_lead"] == pl.Utf8
    out = team_box_season_postprocess(box.drop("largest_lead"), base="nonexistent-base")
    assert out.schema["largest_lead"] == pl.Utf8
    assert out["largest_lead"].null_count() == out.height
    kept = team_box_season_postprocess(box, base="nonexistent-base")
    assert kept["largest_lead"].equals(box["largest_lead"])

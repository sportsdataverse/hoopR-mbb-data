"""Captured NCAA rematches and 2027 ESPN/provider collisions."""

from pathlib import Path

import polars as pl
from mbb_data_build import alt_fill, ncaa


def read(name):
    return pl.read_parquet(Path(__file__).parent / "fixtures/reconciliation" / (name + ".parquet"))


def test_final_scores_resolve_back_to_back_games():
    before = read("before")
    out = ncaa.reconcile_scores(before, read("contests"), read("teams"), 2021, read("espn"))
    assert dict(out.select("espn_game_id", "ncaa_contest_id").iter_rows()) == {
        "401252714": "1984292",
        "401252719": "1984339",
    }
    assert out.drop("ncaa_contest_id").equals(before.drop("ncaa_contest_id"))


def test_archive_and_subsequent_live_build_preserve_owners(tmp_path):
    before = read("collision")
    evidence = read("archive").rename(
        {
            "game_id": "yahoo_game_id",
            **({"player_name": "fox_player"} if "player_name" in read("archive") else {}),
        }
    )
    dataset = "schedule_crosswalk"
    out = alt_fill._repair(dataset, before, evidence)
    assert dict(out.select("espn_game_id", "yahoo_game_id").iter_rows()) == {
        "401921672": "ncaab.g.202611250545",
        "401909763": "ncaab.g.202611240125",
    }
    path = alt_fill._tree(dataset, 2027, tmp_path)
    path.parent.mkdir(parents=True)
    out.write_parquet(path)
    expected = alt_fill.reconcile_fox_history(out, 2027)
    assert alt_fill.carry_forward(before, dataset, 2027, tmp_path).equals(expected)


def test_reviewed_namesakes_are_idempotent():
    evidence = pl.read_csv(
        Path(alt_fill.__file__).parent / "data/fox_identity_history.csv", infer_schema_length=0
    )
    for (year,), rows in evidence.partition_by("season", as_dict=True).items():
        observed = rows.select(
            "espn_team_id",
            "espn_athlete_id",
            "espn_full_name",
            pl.col("wrong_id").alias("fox_athlete_id"),
            pl.col("other_name").alias("fox_player"),
        )
        fixed = alt_fill.reconcile_fox_history(observed, int(year))
        assert fixed["fox_athlete_id"].equals(rows["fox_athlete_id"])
        assert fixed["espn_full_name"].equals(fixed["fox_player"])
        assert fixed.equals(alt_fill.reconcile_fox_history(fixed, int(year)))

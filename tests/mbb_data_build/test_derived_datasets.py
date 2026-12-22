"""rolling_windows, metric_curves and percentiles, built from real files (fixtures/derived).

The definitions are sdv-py's and tested there. What this repo owns is tested here: which files each
builder reads, that a hole in the history stops the build, the id namespace, and what reaches the
release files. Expected numbers are counted from the raw rows in the test, not read off the builder.
"""

from __future__ import annotations

import shutil
from pathlib import Path

import polars as pl
import pytest
from mbb_data_build import publish, reshapers
from mbb_data_build.build import SeasonBuildError, build_season
from mbb_data_build.config import FIRST_SEASON, REGISTRY
from polars.testing import assert_frame_equal
from sportsdataverse.analytics import basketball_percentiles as pct
from sportsdataverse.analytics import metric_curves as curves
from sportsdataverse.analytics import rolling_windows as rolling

FX = Path(__file__).parent.parent / "fixtures" / "derived"
DERIVED = ("rolling_windows", "metric_curves", "percentiles")
#: Games with field goals ESPN logged twice (Akron, 2014-15): the repeats are one attempt each.
LOGGED_TWICE = [400587366, 400587529, 400587544, 400587572]
#: What each dataset promises (sdv-py's contract, plus the id namespace this repo adds).
SCHEMAS = {
    "rolling_windows": pl.Schema({**rolling.OUTPUT_SCHEMA, "id_source": pl.Utf8}),
    "metric_curves": pl.Schema(curves.OUTPUT_SCHEMA),
    "percentiles": pl.Schema(pct.PERCENTILES_SCHEMA),
}


@pytest.fixture
def tree(tmp_path, monkeypatch):
    """A tree holding Akron's 2014-15 and 2015-16 games, with the history starting there."""
    shutil.copytree(FX, tmp_path / "mbb")
    monkeypatch.setitem(FIRST_SEASON, "rolling_windows", 2015)
    return tmp_path / "mbb"


@pytest.fixture
def shot_release(monkeypatch):
    """The ncaa_mbb_shots loader, serving the real slice and recording what it was asked for."""
    from sportsdataverse import mbb

    asked = []

    def _load(seasons):
        asked.append(seasons)
        return pl.read_parquet(FX / "ncaa_mbb_shots_2026_slice.parquet")

    monkeypatch.setattr(mbb, "load_ncaa_mbb_shots", _load)
    return asked


def _attempts(athlete: int) -> pl.DataFrame:
    """One player's field-goal attempts in order, straight from the raw rows, repeats dropped."""
    frames = []
    for y in (2015, 2016):
        games = pl.read_parquet(FX / f"schedules/parquet/mbb_schedule_{y}.parquet").select(
            pl.col("game_id").cast(pl.Int32), pl.col("game_date").cast(pl.Utf8)
        )
        shots = pl.read_parquet(FX / f"shots/parquet/shots_{y}.parquet").with_row_index("_i")
        frames.append(shots.join(games, on="game_id").sort("game_date", "_i"))
    s = pl.concat(frames).filter(pl.col("athlete_id_1") == athlete)
    first = pl.struct(pl.exclude("_i")).is_first_distinct()
    s = s.filter(first | ~pl.col("game_id").is_in(LOGGED_TWICE))
    return s.filter(~pl.col("type_text").str.contains("(?i)free ?throw"))


@pytest.mark.parametrize("athlete", [67028, 3136896])  # Kwan Cheatham Jr., Antino Jackson
def test_rolling_windows_are_the_players_last_attempts_across_seasons(tree, athlete):
    df = build_season("rolling_windows", 2016, base=tree)
    row = df.filter(
        pl.col("entity_id") == str(athlete),
        pl.col("window_unit") == "fga",
        pl.col("window_n") == 50,
    ).to_dicts()[0]
    shots = _attempts(athlete)
    made = shots["scoring_play"].cast(pl.Float64)
    before = shots.filter(pl.col("season") == 2015)["scoring_play"].cast(pl.Float64)
    assert before.len() >= 50  # last season's file is what fills season_start
    assert row["cur"] == pytest.approx(made.tail(50).mean())
    assert row["prev"] == pytest.approx(made.head(-50).tail(50).mean())
    assert row["season_start"] == pytest.approx(before.tail(50).mean())
    assert row["career_baseline"] == pytest.approx(made.head(-50).mean())
    assert row["qualified"] is True and row["n"] == 50


def test_rolling_windows_schema_ids_and_players(tree):
    df = build_season("rolling_windows", 2016, base=tree)
    assert df.schema == SCHEMAS["rolling_windows"]
    assert df["id_source"].unique().to_list() == ["espn"]
    # only players with an attempt this season, though the history holds more
    now = pl.read_parquet(FX / "shots/parquet/shots_2016.parquet")["athlete_id_1"].drop_nulls()
    assert set(df["entity_id"]) <= {str(i) for i in now.unique()}
    assert df.select("entity_id", "metric", "window_n").is_duplicated().sum() == 0


def test_rolling_windows_reads_whole_games(tree, monkeypatch):
    """The repeated-game rule needs every play of a game, so the player filter must come after it."""
    seen = []
    real = rolling.college_shot_events

    def _spy(shots, schedule):
        seen.append(shots.height)
        return real(shots, schedule)

    monkeypatch.setattr(rolling, "college_shot_events", _spy)
    build_season("rolling_windows", 2016, base=tree)
    sizes = [pl.read_parquet(FX / f"shots/parquet/shots_{y}.parquet").height for y in (2015, 2016)]
    assert sorted(seen) == sorted(sizes)


@pytest.mark.parametrize(
    "gone", ["shots/parquet/shots_2015", "schedules/parquet/mbb_schedule_2015"]
)
def test_a_hole_in_the_history_stops_the_build(tree, gone):
    (tree / f"{gone}.parquet").unlink()
    with pytest.raises(SeasonBuildError, match="2015"):
        build_season("rolling_windows", 2016, base=tree)
    assert not (tree / "rolling_windows").exists()


def test_the_history_starts_at_the_2006_floor(tree, monkeypatch):
    monkeypatch.setitem(FIRST_SEASON, "rolling_windows", 2006)
    with pytest.raises(SeasonBuildError, match="shots 2006"):
        build_season("rolling_windows", 2016, base=tree)


def test_metric_curves_from_the_shot_chart_release(tree, shot_release):
    df = build_season("metric_curves", 2026, base=tree)
    assert shot_release == [[2026]]
    assert df.schema == SCHEMAS["metric_curves"]
    assert df["id_source"].unique().to_list() == ["ncaa"]
    # ESPN's box scores of these games (fixture README): Northern Colorado 30-62, Pepperdine 28-73, Stony Brook 23-67.
    teams = df.filter(pl.col("entity_type") == "team").group_by("entity_id")
    totals = {t: (m, a) for t, m, a in teams.agg(pl.sum("successes"), pl.sum("attempts")).rows()}
    assert totals == {"2458": (30, 62), "2492": (28, 73), "2619": (23, 67)}
    raw = pl.read_parquet(FX / "ncaa_mbb_shots_2026_slice.parquet")
    d1 = raw.filter(pl.col("espn_team_id").is_not_null())
    league = df.filter(pl.col("entity_type") == "league")
    assert league["attempts"].sum() == d1.height < raw.height


def test_metric_curves_with_no_file_yet_stop_the_build(tree, monkeypatch):
    from sportsdataverse import mbb

    empty = pl.read_parquet(FX / "ncaa_mbb_shots_2026_slice.parquet").head(0)
    monkeypatch.setattr(mbb, "load_ncaa_mbb_shots", lambda seasons: empty)
    with pytest.raises(SeasonBuildError, match="2027"):
        build_season("metric_curves", 2027, base=tree)
    assert not (tree / "metric_curves").exists()


def test_percentiles_from_team_box_and_schedules(tree):
    df = build_season("percentiles", 2005, base=tree)
    assert df.schema == SCHEMAS["percentiles"]
    assert df["pctile"].to_list() == pytest.approx([i / 100 for i in range(1, 100)])
    box = pl.read_parquet(FX / "team_box/parquet/team_box_2005.parquet")
    assert 0 < df["team_games"][0] <= box.height
    assert df["pts"].is_sorted() and df["efg_pct"].is_sorted()
    # counted here from the raw rows: completed games between two teams with a conference
    schedule = pl.read_parquet(FX / "schedules/parquet/mbb_schedule_2005.parquet")
    conference = pl.concat(
        schedule.select(team=pl.col(f"{s}_id"), conf=pl.col(f"{s}_conference_id").cast(pl.Utf8))
        for s in ("home", "away")
    )
    # ESPN gives Birmingham-Southern (3) its conference only as the group id of its league games
    d1 = pl.concat(
        [conference.drop_nulls()["team"].unique(), pl.Series([3], dtype=schedule["home_id"].dtype)]
    ).implode()
    counted = schedule.filter(
        pl.col("status_type_completed") == True,
        pl.col("season_type").is_in([2, 3]),
        pl.col("home_id").is_in(d1) & pl.col("away_id").is_in(d1),
    )["game_id"].implode()
    rows = box.filter(
        pl.col("game_id").is_in(counted),
        (pl.col("field_goals_attempted") > 0).all().over("game_id"),
        pl.len().over("game_id") == 2,
    )
    assert df["team_games"].unique().to_list() == [rows.height]
    efg = pl.col("field_goals_made") + 0.5 * pl.col("three_point_field_goals_made")
    for col, raw in (
        ("pts", rows["team_score"]),
        ("efg_pct", rows.select(efg / pl.col("field_goals_attempted")).to_series()),
    ):
        expected = [raw.quantile(p, interpolation="linear") for p in (0.1, 0.5, 0.9)]
        assert df[col].gather([9, 49, 89]).to_list() == pytest.approx(expected)
    # the 2005 floor holds because ESPN's box is complete from there: nothing is left unranked
    assert sum(df.null_count().row(0)) == 0
    (tree / "team_box/parquet/team_box_2005.parquet").unlink()
    with pytest.raises(SeasonBuildError, match="team_box 2005"):
        build_season("percentiles", 2005, base=tree)


@pytest.mark.parametrize(
    "dataset,season", [("rolling_windows", 2016), ("metric_curves", 2026), ("percentiles", 2005)]
)
def test_the_release_files_say_the_same(tree, shot_release, dataset, season):
    df = build_season(dataset, season, base=tree)
    spec = REGISTRY[dataset]
    calls = []
    out = publish.publish_dataset(
        spec, season, base=tree, runner=calls.append, exists_check=lambda tag, repo: True
    )
    assert {Path(f).suffix for f in out["files"]} == {".parquet", ".rds", ".csv"}
    assert all(c[2] == spec.tag for c in calls if c[1] == "upload")
    files = {Path(f).suffix: Path(f) for f in out["files"]}
    assert_frame_equal(pl.read_parquet(files[".parquet"]), df)
    assert_frame_equal(pl.read_csv(files[".csv"], schema_overrides=df.schema), df)


def test_the_derived_datasets_never_open_the_raw_repo():
    assert set(DERIVED) <= reshapers.NO_RAW_INPUT
    assert all(d in FIRST_SEASON for d in DERIVED)
    for dataset in DERIVED:
        with pytest.raises(SeasonBuildError, match="floor"):
            build_season(dataset, FIRST_SEASON[dataset] - 1, base="unused")

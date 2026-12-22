"""Past-season rosters come from the season's game rosters, not from today's team pages.

ESPN's roster endpoint ignores the season, so the captures filed under 2025 (June 2026) list 2026 players.
Fixtures: slices of the published 2025 and 2026 files, and two of those raw captures.
"""

import json
import shutil
from pathlib import Path

import polars as pl
import pytest
from mbb_data_build import build, io, reshapers
from mbb_data_build.config import REGISTRY

BASE = Path(__file__).parent.parent / "fixtures/season_rosters"
RAW = BASE / "raw"
CAPTURES = "mbb/team_rosters/json"
KEYS = ["team_id", "athlete_id"]
KENTUCKY, DUKE, DEFIANCE, CLEVELAND_STATE = 96, 150, 190, 325
TEXAS_AM_SAN_ANTONIO = 130174
SOUTHEAST_MISSOURI, UNC_ASHEVILLE, WPI = 2546, 2427, 2749
FLAGG, CAMERON_BOOZER, OWEH, DEBRICK = 5041939, 5041935, 5106270, 5177701
#: What ESPN only knows as of today, so a past season has none.
TODAY_ONLY = [
    "age",
    "experience_years",
    "experience_display_value",
    "status_id",
    "status_name",
    "status_type",
]


def _pairs(frame: pl.DataFrame) -> set[tuple[int, int]]:
    return set(frame.select(pl.col(KEYS).cast(pl.Int64)).unique().rows())


@pytest.fixture(scope="module")
def built_2025() -> pl.DataFrame:
    return reshapers.rosters_builder(2025, raw_root=RAW, base=BASE)


@pytest.fixture
def raw_2026(tmp_path) -> Path:
    """The same two captures, filed under the season they describe."""
    root = tmp_path / "raw"
    shutil.copytree(RAW / CAPTURES / "2025", root / CAPTURES / "2026")
    return root


def test_captures_from_a_later_season_are_not_used(built_2025):
    """Cooper Flagg played 2025 for Duke. The captured page has Cameron Boozer, who came a season later."""
    games = pl.read_parquet(BASE / "game_rosters/parquet/game_rosters_2025.parquet")
    right = games.filter(~pl.col("team_id").is_in([SOUTHEAST_MISSOURI, UNC_ASHEVILLE, WPI]))
    rest = built_2025.filter(~pl.col("team_id").is_in([SOUTHEAST_MISSOURI, UNC_ASHEVILLE, WPI]))
    assert _pairs(rest) == _pairs(right.drop_nulls("athlete_id"))
    assert built_2025.select(KEYS).is_duplicated().sum() == 0
    captured = {
        int(a["id"]) for a in json.loads((RAW / CAPTURES / "2025/150.json").read_text())["athletes"]
    }
    assert CAMERON_BOOZER in captured and FLAGG not in captured
    assert (DUKE, FLAGG) in _pairs(built_2025)
    assert (DUKE, CAMERON_BOOZER) not in _pairs(built_2025)


def test_a_player_listed_by_two_teams_has_a_row_for_each(built_2025):
    """KJ Debrick is on Cleveland State's game rosters and on four of Defiance's."""
    assert {(DEFIANCE, DEBRICK), (CLEVELAND_STATE, DEBRICK)} <= _pairs(built_2025)


def test_the_latest_game_decides_the_jersey(built_2025):
    """ESPN listed Otega Oweh of Kentucky at 0 through January 4, 2025, then at 00."""
    games = pl.read_parquet(BASE / "game_rosters/parquet/game_rosters_2025.parquet")
    listed = games.filter(pl.col("athlete_id") == OWEH, pl.col("team_id") == KENTUCKY)
    assert set(listed["athlete_jersey"]) == {"0", "00"}
    row = built_2025.filter(pl.col("athlete_id") == str(OWEH), pl.col("team_id") == KENTUCKY)
    assert row["jersey"].to_list() == ["00"]


def test_rows_without_an_athlete_id_are_left_out(built_2025):
    """ESPN lists 32 of this team's 43 rows without a player id, so nothing can join to them."""
    games = pl.read_parquet(BASE / "game_rosters/parquet/game_rosters_2025.parquet")
    team = games.filter(pl.col("team_id") == TEXAS_AM_SAN_ANTONIO)
    assert (team.height, team["athlete_id"].null_count()) == (43, 32)
    assert built_2025["athlete_id"].null_count() == 0
    kept = built_2025.filter(pl.col("team_id") == TEXAS_AM_SAN_ANTONIO)
    assert _pairs(kept) == _pairs(team.drop_nulls("athlete_id"))


def test_another_teams_squad_in_one_game_is_left_out(built_2025):
    """ESPN's 401719238 (Southeast Missouri State at UNC Asheville) also lists players of other schools."""
    games = pl.read_parquet(BASE / "game_rosters/parquet/game_rosters_2025.parquet")
    teams = [SOUTHEAST_MISSOURI, UNC_ASHEVILLE]
    listed = games.filter(pl.col("team_id").is_in(teams)).drop_nulls("athlete_id")
    wrong = _pairs(listed) - _pairs(built_2025)
    assert {t: sum(team == t for team, _ in wrong) for t in teams} == {
        SOUTHEAST_MISSOURI: 12,
        UNC_ASHEVILLE: 10,
    }
    of_wrong = listed.filter(
        pl.struct(pl.col(KEYS).cast(pl.Int64)).map_elements(
            lambda k: (k["team_id"], k["athlete_id"]) in wrong, return_dtype=pl.Boolean
        )
    )
    assert set(of_wrong["game_id"].cast(pl.Int64)) == {401719238}
    box = pl.read_parquet(BASE / "player_box/parquet/player_box_2025.parquet")
    played = box.filter(pl.col("minutes").cast(pl.Float64, strict=False) > 0)
    assert not _pairs(played) & wrong


#: Redhawks regulars, and four of the 12 players 401719238 files under them.
SEMO = pl.col("team_id") == SOUTHEAST_MISSOURI
MISFILED_GAME = 401719238


def _semo_2025(tmp_path, change) -> set[int]:
    """Southeast Missouri State's 2025 roster after ``change`` has edited the season's real files.

    ``change`` gets the game rosters, the box scores, and the team's 12 misfiled and its other players.
    """
    shutil.copytree(BASE, tmp_path / "mbb", ignore=shutil.ignore_patterns("raw"))
    paths = [
        tmp_path / f"mbb/{name}/parquet/{name}_2025.parquet"
        for name in ("game_rosters", "player_box")
    ]
    games, box = (pl.read_parquet(path) for path in paths)
    times = (
        games.filter(SEMO)
        .drop_nulls("athlete_id")
        .group_by("athlete_id")
        .agg(pl.col("game_id").n_unique().alias("n"))
        .sort("n", "athlete_id")
    )
    misfiled = times.filter(pl.col("n") == 1)["athlete_id"].to_list()
    regulars = times.filter(pl.col("n") > 1)["athlete_id"].to_list()
    assert len(misfiled) == 12
    for path, frame in zip(paths, change(games, box, misfiled, regulars), strict=True):
        frame.write_parquet(path)
    built = reshapers._rosters_from_games(2025, tmp_path / "mbb").filter(SEMO)
    return set(built["athlete_id"].cast(pl.Int64))


def _without(games: pl.DataFrame, players: list[int]) -> pl.DataFrame:
    return games.filter(~(SEMO & pl.col("athlete_id").is_in(players).fill_null(False)))


def test_one_or_two_players_listed_once_are_kept(tmp_path):
    """A team also dresses a walk-on or two for a single game; only a group of three or more is a wrong squad."""
    two = []

    def change(games, box, misfiled, regulars):
        two.extend(misfiled[:2])
        return _without(games, misfiled[2:]), box

    built = _semo_2025(tmp_path, change)
    assert set(two) <= built


def test_three_players_listed_once_are_a_wrong_squad(tmp_path):
    three = []

    def change(games, box, misfiled, regulars):
        three.extend(misfiled[:3])
        return _without(games, misfiled[3:]), box

    built = _semo_2025(tmp_path, change)
    assert built
    assert not built & set(three)


def test_players_listed_once_in_different_games_are_kept(tmp_path):
    """Each of the three is moved to a game of their own, as three walk-ons on three nights would be."""
    three = []

    def change(games, box, misfiled, regulars):
        three.extend(misfiled[:3])
        others = games.filter(SEMO, pl.col("game_id") != MISFILED_GAME)["game_id"].unique().sort()
        to = dict(zip(three, others.head(3).to_list(), strict=True))
        own = pl.col("athlete_id").replace_strict(to, default=None, return_dtype=pl.Int32)
        moved = pl.when(SEMO).then(own).fill_null(pl.col("game_id"))
        return _without(games, misfiled[3:]).with_columns(moved.alias("game_id")), box

    built = _semo_2025(tmp_path, change)
    assert set(three) <= built


def test_a_wrong_squad_is_not_told_apart_in_a_short_season(tmp_path):
    """In a team's first six games, players it lists once are as likely its own."""
    wrong = []

    def change(games, box, misfiled, regulars):
        wrong.extend(misfiled)
        others = games.filter(SEMO, pl.col("game_id") != MISFILED_GAME)["game_id"].unique().sort()
        first = [MISFILED_GAME, *others.head(5).to_list()]
        keep = ~SEMO | pl.col("game_id").is_in(first)
        return games.filter(keep), box.filter(keep)

    built = _semo_2025(tmp_path, change)
    assert set(wrong) <= built


def test_regulars_without_a_minute_are_kept(tmp_path):
    """Being on the bench all season is not a wrong squad: they are listed game after game."""
    bench = []

    def change(games, box, misfiled, regulars):
        bench.extend(regulars[-3:])
        sat = SEMO & pl.col("athlete_id").is_in(bench)
        return games, box.with_columns(
            pl.when(sat).then(None).otherwise("minutes").alias("minutes")
        )

    built = _semo_2025(tmp_path, change)
    assert set(bench) <= built


def test_players_listed_once_who_played_are_kept(tmp_path):
    """The three with the most games played, cut down to one game they all played in."""
    starters = []

    def change(games, box, misfiled, regulars):
        played = box.filter(SEMO, pl.col("minutes") > 0)
        most = played.group_by("athlete_id").len().sort(["len", "athlete_id"])["athlete_id"]
        starters.extend(most.tail(3).to_list())
        together = played.filter(pl.col("athlete_id").is_in(starters)).group_by("game_id").len()
        game = together.filter(pl.col("len") == 3)["game_id"].min()
        cut = (SEMO & pl.col("athlete_id").is_in(starters)).fill_null(False)
        return games.filter(~(cut & (pl.col("game_id") != game))), box

    built = _semo_2025(tmp_path, change)
    assert set(starters) <= built


def test_a_game_without_a_box_score_keeps_its_place_in_the_season(tmp_path):
    """The box scores stop on January 4, the game rosters don't: Oweh's later number still wins."""
    shutil.copytree(BASE, tmp_path / "mbb", ignore=shutil.ignore_patterns("raw"))
    box = tmp_path / "mbb/player_box/parquet/player_box_2025.parquet"
    pl.read_parquet(box).filter(pl.col("game_date") <= pl.date(2025, 1, 4)).write_parquet(box)
    row = reshapers._rosters_from_games(2025, tmp_path / "mbb").filter(
        pl.col("athlete_id") == str(OWEH), pl.col("team_id") == KENTUCKY
    )
    assert row["jersey"].to_list() == ["00"]


def test_game_rosters_left_from_an_earlier_build_are_refused(tmp_path):
    shutil.copytree(BASE, tmp_path / "mbb", ignore=shutil.ignore_patterns("raw"))
    path = tmp_path / "mbb/game_rosters/parquet/game_rosters_2025.parquet"
    games = pl.read_parquet(path)
    ids = games["game_id"].unique().sort()
    games.filter(pl.col("game_id").is_in(ids.head(ids.len() // 2).implode())).write_parquet(path)
    (tmp_path / "no_captures/mbb").mkdir(parents=True)
    # refused with or without captures: the season would lack its later signings
    for raw_root in (RAW, tmp_path / "no_captures"):
        with pytest.raises(build.SeasonBuildError, match="rebuild game_rosters first"):
            build.build_season("rosters", 2025, base=tmp_path / "mbb", raw_root=raw_root)


def test_stand_in_entries_are_not_players(built_2025):
    """WPI's only listed game carries an entry named "Team" with an athlete id."""
    games = pl.read_parquet(BASE / "game_rosters/parquet/game_rosters_2025.parquet")
    names = games.filter(pl.col("team_id") == WPI)["athlete_display_name"].str.strip_chars()
    assert names.to_list().count("Team") == 1
    kept = built_2025.filter(pl.col("team_id") == WPI)["display_name"].str.strip_chars()
    assert sorted(kept) == sorted(n for n in names if n != "Team")


def test_today_only_columns_are_null(built_2025):
    assert built_2025.select(TODAY_ONLY).null_count().row(0) == (built_2025.height,) * 6


def test_team_names_are_filled(built_2025):
    teams = built_2025.select("team_id", "team_slug", "team_short_display_name").unique()
    assert set(teams.rows()) >= {
        (KENTUCKY, "kentucky-wildcats", "Kentucky"),
        (DUKE, "duke-blue-devils", "Duke"),
    }


def test_same_columns_and_values_as_the_captured_rosters():
    """2026 has both sources: the published captures and its game rosters."""
    published = pl.read_parquet(BASE / "rosters/parquet/rosters_2026.parquet")
    built = reshapers._rosters_from_games(2026, BASE)
    assert built.schema == published.schema
    assert _pairs(published) == _pairs(built)
    # ESPN's team pages leave these two out, so every published file has them null; the games have them.
    games_only = ["team_slug", "team_short_display_name"]
    assert published.select(games_only).null_count().row(0) == (published.height,) * 2
    assert built.select(games_only).null_count().row(0) == (0, 0)
    cols = [c for c in published.columns if c not in [*TODAY_ONLY, *games_only]]
    differ = {
        c for c in cols if not built.sort(KEYS)[c].equals(published.sort(KEYS)[c], null_equal=True)
    }
    # The games' short names tell teammates apart, and the bio and colors come from other ESPN pages.
    assert differ == {
        "short_name", "height", "weight", "date_of_birth", "team_alternate_color"
    }  # fmt: skip
    for c in ("date_of_birth", "team_alternate_color"):  # only where the captured page has none
        both = published.select(*KEYS, c).join(built.select(*KEYS, c), on=KEYS)
        assert (
            both.filter(pl.col(c).is_not_null(), pl.col(c).ne_missing(pl.col(f"{c}_right"))).height
            == 0
        )


def test_captures_of_the_season_itself_are_still_used(raw_2026):
    """The published 2026 file came from the same endpoint; the build from captures reproduces it."""
    built = reshapers.rosters_builder(2026, raw_root=raw_2026, base=BASE)
    published = pl.read_parquet(BASE / "rosters/parquet/rosters_2026.parquet")
    assert built["status_id"].null_count() == 0
    assert _pairs(built) == _pairs(published)
    cols = [c for c in published.columns if c in built.columns]
    assert set(TODAY_ONLY) <= set(cols)
    left = built.sort(KEYS).select(pl.col(cols).cast(pl.String))
    assert left.equals(published.sort(KEYS).select(pl.col(cols).cast(pl.String)))


def _captures(root: Path, years: dict[int, int]) -> Path:
    """The two real captures filed under 2026, each saying the year given for its team."""
    folder = root / CAPTURES / "2026"
    folder.mkdir(parents=True)
    for team_id, year in years.items():
        payload = json.loads((RAW / CAPTURES / f"2025/{team_id}.json").read_text())
        payload["season"]["year"] = year
        (folder / f"{team_id}.json").write_text(json.dumps(payload))
    return root


def test_a_team_that_moved_on_early_comes_from_the_games(tmp_path):
    """17 of the 699 pages filed under 2025 kept the old year after ESPN had moved the rest on."""
    raw = _captures(tmp_path / "one", {KENTUCKY: 2026, DUKE: 2027})
    built = reshapers.rosters_builder(2026, raw_root=raw, base=BASE)
    raw = _captures(tmp_path / "all", {KENTUCKY: 2026, DUKE: 2026})
    captured = reshapers.rosters_builder(2026, raw_root=raw, base=BASE)
    games = reshapers._rosters_from_games(2026, BASE)
    stayed, moved = pl.col("team_id") == KENTUCKY, pl.col("team_id") == DUKE
    assert built.schema == captured.schema
    assert built.filter(stayed).equals(captured.filter(stayed))
    assert built.filter(moved).equals(games.filter(moved))
    assert built.height == captured.filter(stayed).height + games.filter(moved).height


def test_a_team_without_a_page_comes_from_the_games(tmp_path):
    """Duke played but its page is missing, and the page of another team (2) has moved on."""
    raw = _captures(tmp_path, {KENTUCKY: 2026, DUKE: 2027})
    (raw / CAPTURES / f"2026/{DUKE}.json").rename(raw / CAPTURES / "2026/2.json")
    built = reshapers.rosters_builder(2026, raw_root=raw, base=BASE)
    games = reshapers._rosters_from_games(2026, BASE)
    moved = pl.col("team_id") == DUKE
    assert built["team_id"].unique().sort().to_list() == sorted([KENTUCKY, DUKE])
    assert built.filter(moved).equals(games.filter(moved))


def test_a_team_that_moved_on_early_fails_without_the_games(tmp_path):
    """Leaving the published file up is better than publishing the season without the team."""
    raw = _captures(tmp_path, {KENTUCKY: 2026, DUKE: 2027})
    with pytest.raises(reshapers.MissingInputError, match="rosters 2026"):
        reshapers.rosters_builder(2026, raw_root=raw, base=tmp_path)


def test_no_page_is_used_when_most_moved_on():
    kept, moved = {"season": {"year": 2026}}, {"season": {"year": 2027}}
    assert reshapers._own_rosters({1: kept, 2: moved, 3: moved}, 2026) == {}
    assert reshapers._own_rosters({1: kept, 2: moved}, 2026) == {1: kept}
    assert reshapers._own_rosters({1: kept, 2: kept}, 2026) == {1: kept, 2: kept}


def test_later_captures_without_the_season_files_fail_the_build(tmp_path):
    """The season has rosters published; an empty build would leave the wrong ones up and exit 0."""
    with pytest.raises(reshapers.MissingInputError, match="rosters 2025"):
        reshapers.rosters_builder(2025, raw_root=RAW, base=tmp_path)
    with pytest.raises(build.SeasonBuildError, match="rosters 2025"):
        build.build_season("rosters", 2025, base=tmp_path, raw_root=RAW)


def test_no_captures_and_no_season_files_is_an_empty_season(tmp_path):
    """No raw rosters and nothing built: a season with no data yet, not a failure."""
    (tmp_path / "raw/mbb").mkdir(parents=True)
    built = reshapers.rosters_builder(2026, raw_root=tmp_path / "raw", base=tmp_path)
    assert built.is_empty()


def test_the_manifest_names_the_source_used(raw_2026, tmp_path):
    """2025 is built from the game rosters, 2026 from its captures."""
    base = tmp_path / "mbb"
    shutil.copytree(BASE, base, ignore=shutil.ignore_patterns("raw"))
    shutil.copytree(RAW / CAPTURES / "2025", raw_2026 / CAPTURES / "2025")
    for season in (2025, 2026):
        build.build_season("rosters", season, base=base, raw_root=raw_2026)
    manifest = pl.read_csv(io.manifest_path(REGISTRY["rosters"], base))
    sources = dict(manifest.select("season", "source_endpoint").rows())
    assert sources[2025] == REGISTRY["game_rosters"].manifest_endpoint.format(season=2025)
    assert sources[2026] == REGISTRY["rosters"].manifest_endpoint.format(season=2026)


def test_the_daily_run_builds_game_rosters_first():
    """A past season's rosters read them, so a rebuild in one run needs this order."""
    script = (Path(__file__).parents[2] / "scripts/daily_mbb_data_processor.sh").read_text()
    order = script.split("PY_DATASETS=(")[1].split(")")[0].split()
    for needed in ("game_rosters", "player_core", "player_box"):
        assert order.index(needed) < order.index("rosters")

"""build_season fails loudly: a failed game, or a season with nothing built, writes nothing.

The per-game tests read the real raw payload ``fixtures/order_repair_401581763.json.gz`` (see
``test_event_order``) laid out as a one-game raw tree; the failures are injected at the reshaper.
"""

import gzip
import shutil
from pathlib import Path

import polars as pl
import pytest
from mbb_data_build import cli, reshapers
from mbb_data_build.build import SeasonBuildError, build_season

FIXTURE = Path(__file__).parent / "fixtures" / "order_repair_401581763.json.gz"
GAME = 401581763
SEASON = 2024


def _schedule(root: Path, rows: dict) -> None:
    sched = root / "mbb" / "schedules" / "parquet"
    sched.mkdir(parents=True)
    pl.DataFrame(rows).write_parquet(sched / f"mbb_schedule_{SEASON}.parquet")


@pytest.fixture
def raw(tmp_path) -> Path:
    """A raw tree whose schedule lists the fixture game twice over (the real game + a copy id)."""
    root = tmp_path / "raw"
    _schedule(root, {"game_id": [GAME, GAME + 1], "game_json": [True, True]})
    final = root / "mbb" / "json" / "final"
    final.mkdir(parents=True)
    for gid in (GAME, GAME + 1):
        with gzip.open(FIXTURE, "rb") as src, open(final / f"{gid}.json", "wb") as dst:
            shutil.copyfileobj(src, dst)
    return root


def test_no_listed_games_raises_without_allow_empty(tmp_path):
    _schedule(tmp_path, {"game_id": [1, 2], "game_json": [False, False]})
    with pytest.raises(SeasonBuildError, match="no game_json games"):
        build_season("team_box", SEASON, base=tmp_path / "out", raw_root=tmp_path)
    assert not (tmp_path / "out").exists()


def test_no_listed_games_is_empty_with_allow_empty(tmp_path):
    # schedule with no game_json==True rows -> season_game_ids empty -> early return
    _schedule(tmp_path, {"game_id": [1, 2], "game_json": [False, False]})
    out = build_season(
        "team_box", SEASON, base=tmp_path / "out", raw_root=tmp_path, allow_empty=True
    )
    assert out.height == 0
    assert not (tmp_path / "out").exists()  # nothing written on empty season


def test_the_real_games_build(raw, tmp_path):
    out = build_season("pbp", SEASON, base=tmp_path / "out", raw_root=raw)
    assert out["game_id"].unique().sort().to_list() == [GAME]  # the copy keeps its payload's id
    assert (tmp_path / "out" / "pbp" / "parquet" / f"play_by_play_{SEASON}.parquet").exists()


def test_one_failed_game_fails_the_season_and_writes_nothing(raw, tmp_path, monkeypatch):
    real = reshapers.RESHAPERS["pbp"]

    def flaky(final, *, season, game_id):
        if game_id == GAME + 1:
            raise RuntimeError("boom")
        return real(final, season=season, game_id=game_id)

    monkeypatch.setitem(reshapers.RESHAPERS, "pbp", flaky)
    with pytest.raises(SeasonBuildError, match=r"1/2 games failed.*401581764"):
        build_season("pbp", SEASON, base=tmp_path / "out", raw_root=raw, allow_empty=True)
    assert not (tmp_path / "out").exists()


def test_a_keyword_the_locked_sdv_py_lacks_fails_the_season(raw, tmp_path, monkeypatch):
    """The stale-lock failure: every game raises TypeError, which used to log and ship nothing green."""
    monkeypatch.setenv(reshapers.EVENT_ORDER_ENV, "1")

    def old_helper(final):  # an sdv-py before #1482: no order_repairs keyword
        raise AssertionError("not reached")

    monkeypatch.setattr(reshapers, "helper_mbb_play_by_play", old_helper)
    with pytest.raises(SeasonBuildError, match=r"2/2 games failed.*TypeError"):
        build_season("pbp", SEASON, base=tmp_path / "out", raw_root=raw)
    assert not (tmp_path / "out").exists()


def test_listed_games_that_reshape_to_nothing_fail_the_season(raw, tmp_path, monkeypatch):
    monkeypatch.setitem(
        reshapers.RESHAPERS, "pbp", lambda final, *, season, game_id: pl.DataFrame()
    )
    with pytest.raises(SeasonBuildError, match="0 of 2 listed games"):
        build_season("pbp", SEASON, base=tmp_path / "out", raw_root=raw, allow_empty=True)
    assert not (tmp_path / "out").exists()


def test_cli_exits_non_zero_on_a_failed_season(raw, tmp_path, monkeypatch):
    def broken(final, *, season, game_id):
        raise ValueError("bad payload")

    monkeypatch.setitem(reshapers.RESHAPERS, "pbp", broken)
    rc = cli.main(
        ["--dataset", "pbp", "-s", str(SEASON), "-e", str(SEASON), "--base", str(tmp_path / "out"),
         "--raw-root", str(raw), "--allow-empty"]
    )  # fmt: skip
    assert rc == cli.BUILD_FAILED_RC != 0


def test_cli_allow_empty_reaches_the_build(tmp_path, monkeypatch):
    seen = {}

    def fake(dataset, season, **kw):
        seen.update(kw)
        return pl.DataFrame()

    monkeypatch.setattr(cli, "build_season", fake)
    assert cli.main(["--dataset", "pbp", "-s", "2024", "-e", "2024", "--allow-empty"]) == 0
    assert seen["allow_empty"] is True
    assert cli.main(["--dataset", "pbp", "-s", "2024", "-e", "2024"]) == 0
    assert seen["allow_empty"] is False


def test_the_daily_processor_passes_allow_empty():
    script = (
        Path(__file__).resolve().parents[2] / "scripts" / "daily_mbb_data_processor.sh"
    ).read_text()
    assert '--raw-root "$RAW_ROOT" --allow-empty $pub' in script

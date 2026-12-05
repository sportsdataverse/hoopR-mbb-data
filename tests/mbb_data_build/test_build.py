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


def _unplayed(start: str = "2099-01-01T00:00Z", **extra) -> dict:
    """A schedule listing two games that have not started, with no payload."""
    return {"game_id": [1, 2], "game_json": [False, False], "start_date": [start, start], **extra}


def test_no_listed_games_raises_without_allow_empty(tmp_path):
    _schedule(tmp_path, {"game_id": [1, 2], "game_json": [False, False]})
    with pytest.raises(SeasonBuildError, match="no game_json games"):
        build_season("team_box", SEASON, base=tmp_path / "out", raw_root=tmp_path)
    assert not (tmp_path / "out").exists()


def test_no_listed_games_is_empty_with_allow_empty(tmp_path):
    # schedule with no game_json==True rows -> season_game_ids empty -> early return
    _schedule(tmp_path, _unplayed())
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
        return pl.DataFrame({"x": [1]})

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


def test_an_absent_schedule_fails_even_with_allow_empty(tmp_path):
    (tmp_path / "mbb").mkdir()  # a raw root with no schedule for the season
    with pytest.raises(SeasonBuildError, match="schedule could not be read"):
        build_season("pbp", SEASON, base=tmp_path / "out", raw_root=tmp_path, allow_empty=True)
    assert not (tmp_path / "out").exists()


def test_an_unreadable_http_schedule_fails_even_with_allow_empty(tmp_path, monkeypatch):
    """A 429/5xx past the retries is not an off-season date."""
    from mbb_data_build import ingest

    monkeypatch.setattr(ingest, "_http_get_bytes", lambda url: None)
    with pytest.raises(SeasonBuildError, match="schedule could not be read"):
        build_season(
            "pbp",
            SEASON,
            base=tmp_path / "out",
            raw_root="https://example.invalid",
            allow_empty=True,
        )
    assert not (tmp_path / "out").exists()


def test_a_listed_game_without_a_readable_payload_fails_the_season(raw, tmp_path):
    final = raw / "mbb" / "json" / "final" / f"{GAME + 1}.json"
    final.write_text('{"truncated": ', encoding="utf-8")  # a cut-off download
    with pytest.raises(
        SeasonBuildError, match=r"1/2 games failed.*401581764 \(payload absent or unreadable\)"
    ):
        build_season("pbp", SEASON, base=tmp_path / "out", raw_root=raw, allow_empty=True)
    assert not (tmp_path / "out").exists()


def test_cli_range_runs_on_past_any_failure_and_still_checks_the_release(monkeypatch):
    """A write/publish error fails its season only; the release check runs; the exit is the failure."""
    built, checked = [], []

    def fake(dataset, season, **kw):
        built.append(season)
        if season == 2024:
            raise OSError("disk full")
        if season == 2025:
            raise SeasonBuildError("1/2 games failed")
        return pl.DataFrame({"x": [1]})

    def gap(spec):
        checked.append(spec)
        raise cli.publish.SeasonGapError("release has a hole at 2024")

    monkeypatch.setattr(cli, "build_season", fake)
    monkeypatch.setattr(cli.publish, "check_release_contiguous", gap)
    rc = cli.main(["--dataset", "pbp", "-s", "2023", "-e", "2026", "--publish"])
    assert built == [2023, 2024, 2025, 2026]
    assert len(checked) == 1
    assert rc == cli.BUILD_FAILED_RC


def test_cli_gap_alone_is_gap_rc(monkeypatch):
    def gap(spec):
        raise cli.publish.SeasonGapError("hole")

    monkeypatch.setattr(cli, "build_season", lambda dataset, season, **kw: pl.DataFrame({"x": [1]}))
    monkeypatch.setattr(cli.publish, "check_release_contiguous", gap)
    assert cli.main(["--dataset", "pbp", "-s", "2025", "-e", "2025", "--publish"]) == cli.GAP_RC


def test_cli_a_range_that_built_nothing_is_nothing_built_rc(monkeypatch):
    """An allowed-empty season wrote nothing: the tree keeps the previous run's file, so the
    daily must be told (rc 4) and keep wp_enrich / shots off it, without going red."""
    monkeypatch.setattr(cli, "build_season", lambda dataset, season, **kw: pl.DataFrame())
    assert (
        cli.main(["--dataset", "pbp", "-s", "2025", "-e", "2025", "--allow-empty"])
        == cli.NOTHING_BUILT_RC
        == 4
    )


def test_cli_one_built_season_is_success(monkeypatch):
    frames = {2024: pl.DataFrame(), 2025: pl.DataFrame({"x": [1]})}
    monkeypatch.setattr(cli, "build_season", lambda dataset, season, **kw: frames[season])
    assert cli.main(["--dataset", "pbp", "-s", "2024", "-e", "2025", "--allow-empty"]) == 0


def test_cli_a_gap_with_nothing_built_fails(monkeypatch):
    def gap(spec):
        raise cli.publish.SeasonGapError("hole")

    monkeypatch.setattr(cli, "build_season", lambda dataset, season, **kw: pl.DataFrame())
    monkeypatch.setattr(cli.publish, "check_release_contiguous", gap)
    rc = cli.main(["--dataset", "shots", "-s", "2025", "-e", "2025", "--publish", "--allow-empty"])
    assert rc == cli.BUILD_FAILED_RC


def test_a_mid_season_schedule_with_no_payloads_is_not_an_off_season_day(tmp_path):
    """Games that started days ago and have no game_json mean the raw scraper is behind: a failure."""
    _schedule(tmp_path, _unplayed("2020-01-01T00:00Z"))
    with pytest.raises(SeasonBuildError, match="scraper looks behind"):
        build_season("pbp", SEASON, base=tmp_path / "out", raw_root=tmp_path, allow_empty=True)


def test_a_null_start_counts_as_started(tmp_path):
    _schedule(tmp_path, {"game_id": [1], "game_json": [False], "start_date": [None]})
    with pytest.raises(SeasonBuildError, match="scraper looks behind"):
        build_season("pbp", SEASON, base=tmp_path / "out", raw_root=tmp_path, allow_empty=True)


def test_postponed_and_canceled_games_do_not_count_as_started(tmp_path):
    _schedule(
        tmp_path,
        _unplayed("2020-01-01T00:00Z", status_type_name=["STATUS_POSTPONED", "STATUS_CANCELED"]),
    )
    out = build_season("pbp", SEASON, base=tmp_path / "out", raw_root=tmp_path, allow_empty=True)
    assert out.height == 0


def test_a_game_that_started_just_now_is_within_the_grace(tmp_path):
    from datetime import datetime, timedelta, timezone

    recent = (datetime.now(timezone.utc) - timedelta(hours=2)).strftime("%Y-%m-%dT%H:%MZ")
    _schedule(tmp_path, _unplayed(recent))
    assert build_season("pbp", SEASON, base=tmp_path / "out", raw_root=tmp_path, allow_empty=True).height == 0


def test_a_season_level_build_with_zero_rows_fails(tmp_path, monkeypatch):
    """Not an off-season day: a season-level builder cannot tell a failed raw read from an empty tree."""
    monkeypatch.setitem(reshapers.SEASON_BUILDERS, "schedules", lambda season, **kw: pl.DataFrame())
    with pytest.raises(SeasonBuildError, match="season-level build produced 0 rows"):
        build_season("schedules", SEASON, base=tmp_path / "out", raw_root=tmp_path, allow_empty=True)


def test_skip_games_lets_a_named_bad_game_through_and_logs_it(raw, tmp_path, caplog):
    (raw / "mbb" / "json" / "final" / f"{GAME + 1}.json").write_text('{"truncated": ', encoding="utf-8")
    with pytest.raises(SeasonBuildError):  # the default stays: fail
        build_season("pbp", SEASON, base=tmp_path / "out", raw_root=raw)
    out = build_season("pbp", SEASON, base=tmp_path / "out", raw_root=raw, skip_games={GAME + 1})
    assert out["game_id"].unique().to_list() == [GAME]
    assert f"SKIPPING game {GAME + 1} by opt-in" in caplog.text


def test_skip_games_does_not_excuse_other_games(raw, tmp_path):
    (raw / "mbb" / "json" / "final" / f"{GAME + 1}.json").write_text('{"truncated": ', encoding="utf-8")
    with pytest.raises(SeasonBuildError, match=str(GAME + 1)):
        build_season("pbp", SEASON, base=tmp_path / "out", raw_root=raw, skip_games={999})


def test_cli_passes_skip_games_from_flag_and_env(monkeypatch):
    seen = {}
    monkeypatch.setattr(
        cli, "build_season", lambda dataset, season, **kw: seen.update(kw) or pl.DataFrame({"x": [1]})
    )
    assert cli.main(["--dataset", "pbp", "-s", "2024", "-e", "2024", "--skip-games", "5, 6"]) == 0
    assert seen["skip_games"] == frozenset({5, 6})
    seen.clear()
    monkeypatch.setenv("HOOPR_MBB_SKIP_GAMES", "7")
    cli.main(["--dataset", "pbp", "-s", "2024", "-e", "2024"])
    assert seen["skip_games"] == frozenset({7})


def test_nothing_built_logs_a_distinct_sentinel(monkeypatch, caplog):
    monkeypatch.setattr(cli, "build_season", lambda dataset, season, **kw: pl.DataFrame())
    assert cli.main(["--dataset", "pbp", "-s", "2025", "-e", "2025", "--allow-empty"]) == 4
    assert "NOTHING_BUILT rc=4" in caplog.text


def test_a_read_failure_of_a_listed_game_fails_the_season(raw, tmp_path, monkeypatch):
    from mbb_data_build import ingest

    def boom(game_id, **kw):
        raise ingest.RawFetchError("HTTP 503 after 5 attempts")

    monkeypatch.setattr(ingest, "read_final", boom)
    with pytest.raises(SeasonBuildError, match="read failed: HTTP 503"):
        build_season("pbp", SEASON, base=tmp_path / "out", raw_root=raw)


def test_a_failed_http_schedule_read_raises_the_documented_error(tmp_path, monkeypatch):
    """A plain 403 on the schedule raises RawFetchError in ingest; the build keeps SeasonBuildError."""
    from mbb_data_build import ingest

    def forbidden(url):
        raise ingest.RawFetchError("HTTP 403 (not retried)")

    monkeypatch.setattr(ingest, "_http_get_bytes", forbidden)
    with pytest.raises(SeasonBuildError, match=r"schedule could not be read.*HTTP 403") as exc:
        build_season("pbp", SEASON, base=tmp_path / "out", raw_root="https://example.invalid")
    assert isinstance(exc.value.__cause__, ingest.RawFetchError)


def test_a_failed_started_games_read_raises_the_documented_error(tmp_path, monkeypatch):
    from mbb_data_build import ingest

    _schedule(tmp_path, _unplayed("2020-01-01T00:00Z"))

    def boom(season, **kw):
        raise ingest.RawFetchError("HTTP 403 (not retried)")

    monkeypatch.setattr(ingest, "started_unlisted_games", boom)
    with pytest.raises(SeasonBuildError, match=r"schedule could not be read.*HTTP 403"):
        build_season("pbp", SEASON, base=tmp_path / "out", raw_root=tmp_path, allow_empty=True)


def test_a_payload_that_is_not_utf8_fails_unless_skipped(raw, tmp_path, caplog):
    """A byte string cut inside a UTF-8 character raises UnicodeDecodeError, not a JSON error."""
    (raw / "mbb" / "json" / "final" / f"{GAME + 1}.json").write_bytes('{"name": "José'.encode()[:-1])
    with pytest.raises(SeasonBuildError, match=str(GAME + 1)):
        build_season("pbp", SEASON, base=tmp_path / "out", raw_root=raw)
    out = build_season("pbp", SEASON, base=tmp_path / "out", raw_root=raw, skip_games={GAME + 1})
    assert out["game_id"].unique().to_list() == [GAME]
    assert f"SKIPPING game {GAME + 1} by opt-in" in caplog.text


@pytest.mark.parametrize("http", [False, True], ids=["disk", "http"])
def test_an_unreadable_schedule_parquet_raises_the_documented_error(tmp_path, monkeypatch, http):
    """A cut or corrupt schedule that arrives intact (HTTP 200, or on disk) is a failed read."""
    from mbb_data_build import ingest

    junk = b"PAR1 not a parquet file"
    if http:
        monkeypatch.setattr(ingest, "_http_get_bytes", lambda url: junk)
        root = "https://example.invalid"
    else:
        sched = tmp_path / "mbb" / "schedules" / "parquet"
        sched.mkdir(parents=True)
        (sched / f"mbb_schedule_{SEASON}.parquet").write_bytes(junk)
        root = tmp_path
    with pytest.raises(SeasonBuildError, match="unreadable schedule parquet") as exc:
        build_season("pbp", SEASON, base=tmp_path / "out", raw_root=root)
    assert isinstance(exc.value.__cause__, ingest.RawFetchError)

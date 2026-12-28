"""wp_enrich is the pbp asset's only publisher; every assertion here is on the FILE it ships."""

import importlib
from pathlib import Path

import polars as pl
import pytest
from mbb_data_build import io, publish, wp_enrich
from mbb_data_build.config import REGISTRY

#: release metadata sidecars -- asserted separately, not a data asset
SIDECARS = ("timestamp.", "package_function.")


def _pbp():
    return pl.DataFrame(
        {
            "game_id": [1, 1, 2, 2],
            "game_play_number": [1, 2, 1, 2],
            "home_score": [0, 2, 0, 3],
            "away_score": [0, 0, 2, 2],
        }
    )


def _compile(pbp, schedule, team_box):
    return pbp.with_columns(
        pl.lit(0.6).alias("pregame_home_prob"), pl.lit(0.5).alias("home_win_prob")
    )


def _write_tree(tmp_path, *, aux=True):
    """The tree the driver leaves behind: pbp plus the two same-run WP inputs."""
    io.write_dataset(_pbp(), REGISTRY["pbp"], 2025, base=tmp_path)
    if aux:
        io.write_dataset(
            pl.DataFrame({"game_id": [1, 2]}), REGISTRY["schedules"], 2025, base=tmp_path
        )
        io.write_dataset(
            pl.DataFrame({"game_id": [1, 1]}), REGISTRY["team_box"], 2025, base=tmp_path
        )


def _stub_gh(monkeypatch):
    calls = []
    monkeypatch.setattr(publish, "_gh", lambda args: calls.append(args))
    monkeypatch.setattr(publish.publish_guard, "download_published", lambda *a: None)
    monkeypatch.setattr(publish, "_release_digests", lambda tag, repo: {})
    return calls


def test_enrich_rewrites_the_tree_pbp_with_wp_and_publishes_all_formats(tmp_path, monkeypatch):
    _write_tree(tmp_path)
    calls = _stub_gh(monkeypatch)

    assert wp_enrich.enrich_and_publish(2025, base=tmp_path, compile=_compile) is True

    pq = tmp_path / "pbp" / "parquet" / "play_by_play_2025.parquet"
    out = pl.read_parquet(pq)
    assert set(publish.WP_COLS) <= set(out.columns)
    assert out.height == 4 and out["home_win_prob"].null_count() == 0
    assert publish.assert_wp_enriched(pq) == {c: 1.0 for c in publish.WP_COLS}
    uploads = [
        c
        for c in calls
        if c[:2] == ["release", "upload"] and not Path(c[3]).name.startswith(SIDECARS)
    ]
    assert sorted(Path(c[3]).name for c in uploads) == [
        "play_by_play_2025.csv",
        "play_by_play_2025.parquet",
        "play_by_play_2025.rds",
    ]


def test_enrich_feeds_the_tree_schedule_and_team_box_to_the_compile(tmp_path, monkeypatch):
    io.write_dataset(_pbp(), REGISTRY["pbp"], 2025, base=tmp_path)
    io.write_dataset(
        pl.DataFrame({"game_id": [1, 2, 3]}), REGISTRY["schedules"], 2025, base=tmp_path
    )
    io.write_dataset(pl.DataFrame({"game_id": [1, 1]}), REGISTRY["team_box"], 2025, base=tmp_path)
    _stub_gh(monkeypatch)
    seen = {}

    def compile_(pbp, schedule, team_box):
        seen.update(pbp=pbp.height, schedule=schedule.height, team_box=team_box.height)
        return _compile(pbp, schedule, team_box)

    assert wp_enrich.enrich_and_publish(2025, base=tmp_path, compile=compile_) is True
    assert seen == {"pbp": 4, "schedule": 3, "team_box": 2}


def test_enrich_refuses_to_publish_when_the_compile_adds_no_wp(tmp_path, monkeypatch):
    _write_tree(tmp_path)
    calls = _stub_gh(monkeypatch)

    assert wp_enrich.enrich_and_publish(2025, base=tmp_path, compile=lambda p, s, t: p) is False

    assert calls == []
    tree = pl.read_parquet(tmp_path / "pbp" / "parquet" / "play_by_play_2025.parquet")
    assert not set(publish.WP_COLS) & set(tree.columns)  # tree untouched, still plain


def test_enrich_refuses_a_compile_that_changes_the_row_count(tmp_path, monkeypatch):
    _write_tree(tmp_path)
    calls = _stub_gh(monkeypatch)
    shorter = lambda p, s, t: _compile(p, s, t).head(3)  # noqa: E731
    assert wp_enrich.enrich_and_publish(2025, base=tmp_path, compile=shorter) is False
    assert calls == []


def test_enrich_refuses_a_compile_that_swaps_one_play_for_a_duplicate(tmp_path, monkeypatch):
    # The row count, the schema and the dtypes all survive a drop-plus-duplicate, so only
    # the play-identity multiset catches it.
    _write_tree(tmp_path)
    calls = _stub_gh(monkeypatch)

    def swapper(p, s, t):
        out = _compile(p, s, t)
        return pl.concat([out.head(3), out.head(1)])  # drops (2, 2), duplicates (1, 1)

    assert wp_enrich.enrich_and_publish(2025, base=tmp_path, compile=swapper) is False
    assert calls == []


def test_enrich_with_no_pbp_built_is_not_a_failure(tmp_path, monkeypatch):
    calls = _stub_gh(monkeypatch)
    assert wp_enrich.enrich_and_publish(2025, base=tmp_path, compile=_compile) is True
    assert calls == []


def test_main_exit_code_reflects_a_failed_season(tmp_path, monkeypatch):
    _write_tree(tmp_path)
    _stub_gh(monkeypatch)
    monkeypatch.setattr(wp_enrich, "_default_compile", lambda league, season: lambda p, s, t: p)
    assert wp_enrich.main(["-s", "2025", "-e", "2025", "--base", str(tmp_path)]) == 1


def test_enrich_refuses_when_a_same_run_input_is_missing(tmp_path, monkeypatch):
    # schedules/team_box are built minutes earlier in the same run; absent means the
    # build failed, and the HFA-only fallback would ship a flat prior as if fresh.
    _write_tree(tmp_path, aux=False)
    calls = _stub_gh(monkeypatch)
    assert wp_enrich.enrich_and_publish(2025, base=tmp_path, compile=_compile) is False
    assert calls == []


def test_publish_refuses_a_pbp_season_with_no_parquet_at_all(tmp_path):
    # a leftover rds/csv must never ship on its own
    with pytest.raises(publish.UnenrichedPbpError, match="no pbp parquet"):
        publish.publish_dataset(REGISTRY["pbp"], 2025, base=tmp_path, dry_run=True)


def test_enrich_refuses_a_compile_that_drops_an_input_column(tmp_path, monkeypatch):
    _write_tree(tmp_path)
    calls = _stub_gh(monkeypatch)
    dropper = lambda p, s, t: _compile(p, s, t).drop("away_score")  # noqa: E731
    assert wp_enrich.enrich_and_publish(2025, base=tmp_path, compile=dropper) is False
    assert calls == []


def test_a_season_the_publish_guard_refuses_fails_without_stopping_the_range(tmp_path, monkeypatch):
    _write_tree(tmp_path)
    calls = _stub_gh(monkeypatch)

    def refuse(*args, **kwargs):
        raise publish.publish_guard.PublishGuardError("pbp 2025: rows fell")

    monkeypatch.setattr(publish.publish_guard, "check", refuse)
    assert wp_enrich.enrich_and_publish(2025, base=tmp_path, compile=_compile) is False
    assert not [c for c in calls if c[:2] == ["release", "upload"]]


def test_the_mens_compile_repairs_a_quarters_clock_and_changes_nothing_else(monkeypatch):
    # NM-0527, on a real published 2012 game. Remove the repair from _default_compile and the first
    # assertion reads 2987 / 2391 / 884.
    fx = Path(__file__).parent / "fixtures" / "pbp_quarters_clock"
    pbp, schedule, team_box = (
        pl.read_parquet(fx / f"{n}.parquet") for n in ("pbp", "schedule", "team_box")
    )
    # Last season is read from the release; without one the rating rests on these games alone.
    win_prob = importlib.import_module("sportsdataverse.mbb.mbb_win_prob")
    monkeypatch.setattr(win_prob, "load_preseason_prior", lambda *a, **k: pl.DataFrame())
    out = wp_enrich._default_compile("mens", 2012)(pbp, schedule, team_box)
    top = out.group_by("period_number").agg(pl.col("start_game_seconds_remaining").max())
    top = dict(top.iter_rows())
    assert 2_300 < top[1] <= 2_400
    assert 1_100 < top[2] <= 1_200
    assert 200 < top[3] <= 300
    assert out.schema == pbp.schema and out.height == pbp.height
    changed = {c for c in pbp.columns if not out[c].equals(pbp[c])}
    assert changed <= {
        "start_half_seconds_remaining",
        "start_game_seconds_remaining",
        "end_quarter_seconds_remaining",
        "end_half_seconds_remaining",
        "end_game_seconds_remaining",
        "half",
        "game_half",
        "lag_game_half",
        "lead_game_half",
        "home_win_prob",
    }
    assert "home_win_prob" in changed


# ---- rescoring a published season (--from-release) ---------------------------------------


def _published(monkeypatch, frames):
    """Serve ``frames`` as the release's files; anything else was never published."""

    def download(tag, name, repo, into):
        for dataset, frame in frames.items():
            spec = REGISTRY[dataset]
            if (tag, name) == (spec.tag, f"{spec.stem}_2025.parquet"):
                frame.write_parquet(into / name)
                return into / name
        return None

    monkeypatch.setattr(publish.publish_guard, "download_published", download)
    monkeypatch.setattr(publish.publish_guard, "check", lambda *a, **k: None)


def _release():
    old = _pbp().with_columns(
        pl.lit(0.9).alias("pregame_home_prob"), pl.lit(0.8).alias("home_win_prob")
    )
    return {
        "pbp": old,
        "schedules": pl.DataFrame({"game_id": [1, 2, 3]}),
        "team_box": pl.DataFrame({"game_id": [1, 1]}),
    }


def test_from_release_scores_the_published_files_not_the_tree(tmp_path, monkeypatch):
    # The tree holds plays from before a correction that went to the release only.
    stale = _pbp().with_columns(pl.lit(0).alias("home_score"))
    io.write_dataset(stale, REGISTRY["pbp"], 2025, base=tmp_path)
    calls = _stub_gh(monkeypatch)
    _published(monkeypatch, _release())
    seen = {}

    def compile_(pbp, schedule, team_box):
        seen.update(schedule=schedule.height, team_box=team_box.height)
        return _compile(pbp, schedule, team_box)

    assert wp_enrich.enrich_and_publish(2025, base=tmp_path, compile=compile_, from_release=True)
    assert seen == {"schedule": 3, "team_box": 2}
    out = pl.read_parquet(tmp_path / "pbp" / "parquet" / "play_by_play_2025.parquet")
    assert out["home_score"].to_list() == [0, 2, 0, 3]
    assert out["pregame_home_prob"].to_list() == [0.6] * 4
    assert [c for c in calls if c[:2] == ["release", "upload"]]


def test_from_release_refuses_a_change_outside_the_wp_columns(tmp_path, monkeypatch):
    calls = _stub_gh(monkeypatch)
    _published(monkeypatch, _release())
    clock = lambda p, s, t: _compile(p, s, t).with_columns(pl.col("away_score") + 1)  # noqa: E731
    extra = lambda p, s, t: _compile(p, s, t).with_columns(new=pl.lit(1))  # noqa: E731
    order = lambda p, s, t: _compile(p, s, t).reverse()  # noqa: E731
    for compile_ in (clock, extra, order):
        assert not wp_enrich.enrich_and_publish(
            2025, base=tmp_path, compile=compile_, from_release=True
        )
    assert calls == [] and not list(tmp_path.rglob("*.parquet"))


def test_from_release_fails_a_season_that_was_never_published(tmp_path, monkeypatch):
    _write_tree(tmp_path)  # a tree build is not a published season
    calls = _stub_gh(monkeypatch)
    for missing in ("pbp", "schedules", "team_box"):
        _published(monkeypatch, {k: v for k, v in _release().items() if k != missing})
        assert not wp_enrich.enrich_and_publish(
            2025, base=tmp_path, compile=_compile, from_release=True
        )
    assert calls == []


def test_from_release_keeps_the_parquet_it_replaces(tmp_path, monkeypatch):
    _stub_gh(monkeypatch)
    _published(monkeypatch, _release())
    monkeypatch.setenv(wp_enrich.KEEP_ENV, str(tmp_path / "replaced"))
    assert wp_enrich.enrich_and_publish(2025, base=tmp_path, compile=_compile, from_release=True)
    kept = list((tmp_path / "replaced").iterdir())
    assert [f.name for f in kept] == ["play_by_play_2025.parquet"]  # not the schedule or the box
    assert pl.read_parquet(kept[0]).equals(_release()["pbp"])


def test_a_csv_over_the_asset_limit_goes_up_gzipped_and_the_parquet_last(tmp_path, monkeypatch):
    # 2026's plain csv is 2.6 GB and GitHub refuses an asset of 2 GiB, so a rescore stopped half way.
    _write_tree(tmp_path)
    calls = _stub_gh(monkeypatch)
    monkeypatch.setattr(publish, "ASSET_LIMIT", 10)
    assert wp_enrich.enrich_and_publish(2025, base=tmp_path, compile=_compile)
    sent = [Path(c[3]) for c in calls if c[:2] == ["release", "upload"]]
    sent = [f for f in sent if not f.name.startswith(SIDECARS)]
    assert sorted(f.name for f in sent) == [
        "play_by_play_2025.csv.gz",
        "play_by_play_2025.parquet",
        "play_by_play_2025.rds",
    ]
    assert sent[-1].suffix == ".parquet"
    gz = next(f for f in sent if f.suffix == ".gz")
    assert pl.read_csv(gz).to_dicts() == pl.read_parquet(sent[-1]).to_dicts()

"""The ESPN event-order switch (``SDV_PBP_EVENT_ORDER``) at the pbp call site, and what it gates.

Fixture: ``fixtures/order_repair_401581763.json.gz`` is the real raw payload of game 401581763
(2023-24, team 2449 vs team 2711), gzipped from ``hoopR-mbb-raw`` ``mbb/json/final/401581763.json``
(raw commit c680e54b309, 2024-03-28). ESPN's scores are rebuilt for this game, and sdv-py's R2 repair
moves one putback rebound (Joshua Streit, array position 358) before the layup it set up (357). The
four pbp oracle games under ``tests/fixtures/pbp_r_oracle/raw`` (2025) keep ESPN's own scores.
"""

from __future__ import annotations

import gzip
import json
from pathlib import Path

import polars as pl
import pytest
from mbb_data_build import reshapers
from mbb_data_build.reshapers import (
    EVENT_ORDER_ENV,
    pbp_reshaper,
    pbp_with_second_chance,
    player_box_reshaper,
    player_box_with_second_chance,
    team_box_with_second_chance,
)

FIXTURE = Path(__file__).parent / "fixtures" / "order_repair_401581763.json.gz"
GAME = 401581763
ORDER_COLS = ("order_index", "order_source", "order_repair")


def _final() -> dict:
    with gzip.open(FIXTURE, "rt", encoding="utf-8") as f:
        return json.load(f)


@pytest.fixture
def order_on(monkeypatch):
    monkeypatch.setenv(EVENT_ORDER_ENV, "1")


@pytest.fixture
def order_off(monkeypatch):
    monkeypatch.setenv(EVENT_ORDER_ENV, "0")


@pytest.mark.parametrize("value", ["0", " 0 ", "false", "OFF", "No", "off"])
def test_the_switch_turns_off_only_for_an_explicit_off_value(monkeypatch, value):
    monkeypatch.setenv(EVENT_ORDER_ENV, value)
    assert reshapers.event_order_enabled() is False


# None = unset; "" is what an unset repo variable reaches the workflow as
@pytest.mark.parametrize("value", [None, "", "1", "true", "TRUE", "yes"])
def test_the_switch_is_on_by_default(monkeypatch, value):
    if value is None:
        monkeypatch.delenv(EVENT_ORDER_ENV, raising=False)
    else:
        monkeypatch.setenv(EVENT_ORDER_ENV, value)
    assert reshapers.event_order_enabled() is True


def test_on_the_call_site_passes_order_repairs(order_on, monkeypatch):
    """Fails if ``order_repairs=True`` is dropped from the pbp call site."""
    seen = []
    real = reshapers.helper_mbb_play_by_play

    def spy(final, **kwargs):
        seen.append(kwargs)
        return real(final, **kwargs)

    monkeypatch.setattr(reshapers, "helper_mbb_play_by_play", spy)
    pbp_reshaper(_final(), season=2024, game_id=GAME)
    assert seen == [{"order_repairs": True}]


def test_off_the_call_site_is_todays(order_off, monkeypatch):
    seen = []
    real = reshapers.helper_mbb_play_by_play

    def spy(final, **kwargs):
        seen.append(kwargs)
        return real(final, **kwargs)

    monkeypatch.setattr(reshapers, "helper_mbb_play_by_play", spy)
    pbp_reshaper(_final(), season=2024, game_id=GAME)
    assert seen == [{}]


def test_off_the_frame_has_no_order_columns_and_array_order(order_off):
    pbp = pbp_reshaper(_final(), season=2024, game_id=GAME)
    assert not set(ORDER_COLS) & set(pbp.columns)
    assert pbp["game_play_number"].is_sorted()


def test_on_the_frame_is_in_the_repaired_order(order_on, monkeypatch):
    pbp = pbp_reshaper(_final(), season=2024, game_id=GAME)
    assert set(ORDER_COLS) <= set(pbp.columns)
    assert pbp["order_index"].to_list() == list(range(pbp.height))
    assert pbp["order_source"].unique().to_list() == ["espn_array+R1/R2"]
    moved = pbp.filter(pl.col("order_repair").is_not_null())
    assert moved.select("game_play_number", "order_repair").rows() == [
        (358, "putback_rebound_before_basket")
    ]
    # the athlete-name join kept the repaired order: the rebound precedes the layup it set up
    gpn = pbp["game_play_number"].to_list()
    assert gpn.index(358) == gpn.index(357) - 1
    # ESPN's array position is not rewritten: the same play numbers as the switch-off build
    monkeypatch.setenv(EVENT_ORDER_ENV, "0")
    off = pbp_reshaper(_final(), season=2024, game_id=GAME)
    assert sorted(gpn) == off["game_play_number"].to_list()


def test_second_chance_counts_the_putback_in_event_order(order_on):
    """The putback layup is a second-chance make once the rebound precedes it (team 2449: +2)."""
    pbp = pbp_reshaper(_final(), season=2024, game_id=GAME)
    flagged = pbp_with_second_chance(pbp)
    assert flagged.select(pbp.columns).equals(pbp)  # rows, order and game_play_number unchanged
    layup = flagged.filter(pl.col("game_play_number") == 357).row(0, named=True)
    assert layup["is_second_chance_play"] is True
    assert layup["sc_play_pts"] == 2
    pts = dict(flagged.group_by("offense_team_id").agg(pl.col("sc_play_pts").sum()).iter_rows())
    assert pts == {2449: 22, 2711: 12}
    box = pl.DataFrame({"game_id": [GAME, GAME], "team_id": [2449, 2711]}).cast(
        {"game_id": pbp.schema["game_id"], "team_id": pbp.schema["team_id"]}
    )
    team = team_box_with_second_chance(box, flagged)
    # every box row once, in its input order (a dict would hide a duplicated team row)
    assert team.height == box.height
    assert team.select("team_id", "sc_pts").rows() == [(2449, 22), (2711, 12)]


def test_second_chance_off_is_todays_array_order_count(order_off):
    pbp = pbp_reshaper(_final(), season=2024, game_id=GAME)
    flagged = pbp_with_second_chance(pbp)
    pts = dict(flagged.group_by("offense_team_id").agg(pl.col("sc_play_pts").sum()).iter_rows())
    assert pts == {2449: 20, 2711: 12}


def _sc_pts(flagged: pl.DataFrame) -> dict:
    return dict(flagged.group_by("offense_team_id").agg(pl.col("sc_play_pts").sum()).iter_rows())


def test_player_box_counts_the_putback_in_event_order(order_on, monkeypatch):
    """The putback scorer (4897274) gets the second-chance make once the rebound precedes it."""
    final = _final()
    pbp = pbp_reshaper(final, season=2024, game_id=GAME)
    box = player_box_reshaper(final, season=2024, game_id=GAME)
    on = player_box_with_second_chance(box, pbp)
    assert on.height == box.height
    assert on["athlete_id"].to_list() == box["athlete_id"].to_list()  # rows and order unchanged
    monkeypatch.setenv(EVENT_ORDER_ENV, "0")
    off = player_box_with_second_chance(box, pbp)
    pts = {"on": on, "off": off}
    got = {
        k: v.filter(pl.col("athlete_id") == 4897274).select("team_id", "sc_pts").rows()
        for k, v in pts.items()
    }
    assert got == {"on": [(2449, 2)], "off": [(2449, 0)]}
    # nobody else moves
    others = [
        v.filter(pl.col("athlete_id") != 4897274).select("athlete_id", "sc_pts") for v in (on, off)
    ]
    assert others[0].equals(others[1])


def test_switch_off_counts_a_leftover_order_index_in_array_order(order_on, monkeypatch):
    """A tree pbp built with the switch on, read after it is turned off: today's array-order count."""
    pbp = pbp_reshaper(_final(), season=2024, game_id=GAME)
    monkeypatch.setenv(EVENT_ORDER_ENV, "0")
    assert "order_index" in pbp.columns
    assert _sc_pts(pbp_with_second_chance(pbp)) == {2449: 20, 2711: 12}


@pytest.mark.parametrize("broken", ["null", "duplicate"])
def test_a_game_with_an_unusable_order_index_keeps_array_order(order_on, broken):
    """sdv-py's per-game rule (#1493): a partial or duplicated index cannot order its game."""
    pbp = pbp_reshaper(_final(), season=2024, game_id=GAME)
    bad = (
        pl.when(pl.int_range(pl.len()) == 0)
        .then(None if broken == "null" else 1)
        .otherwise(pl.col("order_index"))
    )
    pbp = pbp.with_columns(bad.cast(pbp.schema["order_index"]).alias("order_index"))
    assert _sc_pts(pbp_with_second_chance(pbp)) == {2449: 20, 2711: 12}


@pytest.mark.parametrize("dtype", [pl.Categorical, pl.String])
def test_a_categorical_or_string_order_index_is_read_by_its_value(order_on, dtype):
    """A Categorical index casts by its category code, not its text: sdv-py reads it through String."""
    pbp = pbp_reshaper(_final(), season=2024, game_id=GAME)
    pbp = pbp.with_columns(pl.col("order_index").cast(pl.String).cast(dtype))
    assert _sc_pts(pbp_with_second_chance(pbp)) == {2449: 22, 2711: 12}

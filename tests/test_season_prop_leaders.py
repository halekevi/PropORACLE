"""Season leader / consistency stamps."""
from __future__ import annotations

from utils.season_prop_leaders import (
    PlayerSeasonStat,
    _consistency,
    _fold,
    annotate_rows,
    leader_flag,
    strip_full_game_proxy_period_stats,
)


def test_fold_strips_diacritics_to_ascii_base():
    # Board names often keep accents; box logs are ASCII. Old fold dropped
    # the base letter (Dončić → lukadoni) and left Sea as n/a.
    assert _fold("Luka Dončić") == _fold("Luka Doncic") == "lukadoncic"
    assert _fold("Alperen Şengün") == _fold("Alperen Sengun") == "alperensengun"
    assert _fold("Alexis Lafrenière") == "alexislafreniere"
    assert _fold("Jonathan Lekkerimäki") == "jonathanlekkerimaki"


def test_leader_flag_bands():
    assert leader_flag(1) == "LEADER"
    assert leader_flag(3) == "LEADER"
    assert leader_flag(5) == "TOP5"
    assert leader_flag(10) == "TOP10"
    assert leader_flag(11) == ""
    assert leader_flag(None) == ""


def test_consistency_over_under():
    stat = PlayerSeasonStat(
        player_fold="x",
        player="X",
        n=5,
        avg=50.0,
        values=(40.0, 60.0, 55.0, 30.0, 70.0),
        dates=("2026-01-01",) * 5,
    )
    h, n, rate = _consistency(stat, line=50.0, side="OVER")
    assert (h, n) == (3, 5) and rate == 0.6
    h, n, rate = _consistency(stat, line=50.0, side="UNDER")
    assert (h, n) == (2, 5) and rate == 0.4


def test_annotate_skips_unknown_sport():
    rows = [{"sport": "GOLF", "player": "A", "prop": "Birdies", "line": 3.5, "side": "OVER"}]
    assert annotate_rows(rows, as_of="2026-11-21") == 0


def test_strip_full_game_proxy_period_stats_nfl1q():
    rows = [
        {
            "sport": "NFL1Q",
            "player": "Joe Burrow",
            "prop": "passing_yards",
            "line": 55.5,
            "l5_avg": 316.6,
            "projection": 316.6,
            "l5_over": 5.0,
            "l10_over": 10.0,
            "l10_under": 0.0,
            "edge": 100.0,
        },
        {
            "sport": "NFL",
            "player": "Joe Burrow",
            "prop": "passing_yards",
            "line": 250.5,
            "l5_avg": 316.6,
            "l10_over": 7.0,
        },
        {
            "sport": "NBA1Q",
            "player": "X",
            "prop": "points",
            "line": 6.5,
            "l5_avg": 7.2,
            "l10_over": 8.0,
        },
    ]
    n = strip_full_game_proxy_period_stats(rows)
    assert n == 1
    assert rows[0]["l5_avg"] is None
    assert rows[0]["projection"] is None
    assert rows[0]["l10_over"] is None
    assert rows[0]["line"] == 55.5
    assert rows[0]["history_scope"] == "period_pending"
    assert rows[1]["l5_avg"] == 316.6  # full-game NFL kept
    assert rows[2]["l5_avg"] == 7.2  # NBA1Q period tape kept

"""Season leader / consistency stamps."""
from __future__ import annotations

from utils.season_prop_leaders import (
    PlayerSeasonStat,
    _consistency,
    _fold,
    _has_nba_period_history,
    _nba1q_db_path,
    _norm_period_prop,
    _period_segment,
    annotate_rows,
    clear_caches,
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


def test_period_helpers_nba1q():
    assert _has_nba_period_history("NBA1Q")
    assert _has_nba_period_history("nba1h")
    assert not _has_nba_period_history("NFL1Q")
    assert _period_segment("NBA1Q") == "1Q"
    assert _period_segment("NBA1H") == "1H"
    assert _period_segment("NFL1Q") is None
    assert _norm_period_prop("Points") == "points"
    assert _norm_period_prop("Pts+Rebs") == "pts+rebs"
    assert _norm_period_prop("PRA") == "pts+rebs+asts"


def test_annotate_nba1q_stamps_sea_from_period_db():
    """NBA1Q Sea must come from segment history, not stay blank / full-game."""
    clear_caches()
    if _nba1q_db_path() is None:
        return  # CI without period sibling DB
    rows = [
        {
            "sport": "NBA1Q",
            "player": "Alperen Şengün",
            "prop": "Points",
            "line": 5.5,
            "side": "OVER",
            "game_date": "2026-12-10",
            # Poison full-game Sea so we prove period path replaces it.
            "season_n": 99,
            "intel_season_games": 99,
            "intel_season_hit_rate": 12.0,
        },
        {
            "sport": "NFL1Q",
            "player": "Joe Burrow",
            "prop": "passing_yards",
            "line": 55.5,
            "side": "OVER",
            "game_date": "2026-12-10",
            "season_n": 12,
            "intel_season_games": 12,
        },
    ]
    n = annotate_rows(rows, as_of="2026-12-10")
    assert n >= 1
    sea = rows[0]
    assert sea.get("season_n") not in (None, "", 99)
    assert int(sea["season_n"]) >= 5
    assert sea.get("intel_season_games") == sea["season_n"]
    assert sea.get("intel_season_hit_rate") is not None
    assert sea.get("season_hit_pct_over") is not None
    # Accented names previously got hits but not season_avg (UI field).
    assert sea.get("season_avg") not in (None, "")
    assert float(sea["season_avg"]) == float(sea["intel_season_avg"])
    assert round(float(sea["season_avg"]), 2) == float(sea["season_avg"])
    # Same period tape fills L5 when step4 accent join missed.
    assert sea.get("l5_avg") not in (None, "")
    assert sea.get("l5_over") not in (None, "")
    assert sea.get("l5_under") not in (None, "")
    # Other period boards without history stay cleared.
    assert "season_n" not in rows[1]
    assert "intel_season_games" not in rows[1]


def test_period_sea_kept_without_period_db(monkeypatch):
    import utils.season_prop_leaders as spl

    monkeypatch.setattr(spl, "_nba1q_db_path", lambda: None)
    clear_caches()
    stamped = {
        "sport": "NBA1H", "player": "A", "prop": "Points", "line": 4.5, "side": "UNDER",
        "season_scope": "period:1H", "season_n": 25, "season_hit_pct_over": 4.0, "games_played": 25,
    }
    proxy = {"sport": "NBA1H", "player": "B", "prop": "Points", "line": 4.5, "season_n": 30, "games_played": 30}
    annotate_rows([stamped, proxy], as_of="2026-12-21")
    clear_caches()
    assert stamped["season_n"] == 25 and stamped["season_hit_pct_over"] == 4.0
    assert "season_n" not in proxy and "games_played" not in proxy

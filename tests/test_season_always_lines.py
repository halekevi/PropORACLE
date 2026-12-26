"""Season always-over / always-under lines."""
from __future__ import annotations

from utils.season_prop_leaders import (
    PlayerSeasonStat,
    always_over_line,
    always_under_line,
    stamp_season_always_lines,
)
import utils.season_prop_leaders as spl


def test_always_lines_sit_just_outside_the_season_range():
    assert always_over_line(5) == 4.5
    assert always_over_line(12) == 11.5
    assert always_over_line(1) == 0.5
    assert always_over_line(0) is None
    assert always_under_line(25) == 25.5
    assert always_under_line(0) == 0.5
    assert always_under_line(18) == 18.5


def test_stamp_uses_season_values_and_skips_period_rows(monkeypatch):
    stat = PlayerSeasonStat(
        player_fold="ajdybantsa",
        player="AJ Dybantsa",
        n=3,
        avg=16.0,
        values=(5.0, 25.0, 18.0),
        dates=("2026-10-22", "2026-11-01", "2026-12-01"),
    )

    def fake_nba(as_of: str):
        return {"points": {"ajdybantsa": stat}}

    monkeypatch.setattr(spl, "_nba_always_index", fake_nba)
    rows = [
        {
            "sport": "NBA",
            "player": "AJ Dybantsa",
            "prop": "Points",
            "pick_type": "Standard",
            "line": 19.5,
            "game_date": "2026-12-26",
        },
        {
            "sport": "NBA1Q",
            "player": "AJ Dybantsa",
            "prop": "Points",
            "pick_type": "Goblin",
            "line": 4.5,
            "game_date": "2026-12-26",
        },
    ]
    n = stamp_season_always_lines(rows, as_of="2026-12-26")
    assert n == 1
    assert rows[0]["season_low"] == 5
    assert rows[0]["season_high"] == 25
    assert rows[0]["season_always_n"] == 3
    assert rows[0]["always_over_line"] == 4.5
    assert rows[0]["always_under_line"] == 25.5
    assert "always_over_line" not in rows[1]
    assert "season_low" not in rows[1]


def test_zero_season_low_has_no_always_over_line(monkeypatch):
    stat = PlayerSeasonStat(
        player_fold="jocklandale",
        player="Jock Landale",
        n=2,
        avg=0.5,
        values=(0.0, 1.0),
        dates=("2026-11-01", "2026-12-01"),
    )
    from utils.season_prop_leaders import _canon_for_family

    key = _canon_for_family("NBA", "3-PT Made")
    monkeypatch.setattr(spl, "_nba_always_index", lambda as_of: {key: {"jocklandale": stat}})
    rows = [
        {
            "sport": "NBA",
            "player": "Jock Landale",
            "prop": "3-PT Made",
            "pick_type": "Standard",
            "line": 0.5,
            "game_date": "2026-12-26",
        }
    ]
    stamp_season_always_lines(rows, as_of="2026-12-26")
    assert rows[0]["season_low"] == 0
    assert "always_over_line" not in rows[0]
    assert rows[0]["always_under_line"] == 1.5

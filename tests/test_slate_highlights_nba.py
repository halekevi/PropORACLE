"""Home highlights include NBA and stay slim."""
from __future__ import annotations

from ui_runner.app import (
    _HOME_HIGHLIGHT_SPORTS,
    _SLATE_HIGHLIGHT_KEYS,
    _slate_highlights_from_payload,
)
from ui_runner.routes.consistency import _slim_consistency_leaders_payload


def test_home_highlight_sports_include_nba():
    assert "nba" in _HOME_HIGHLIGHT_SPORTS
    assert "actual_series" not in _SLATE_HIGHLIGHT_KEYS
    assert "stat_g1" not in _SLATE_HIGHLIGHT_KEYS


def test_slate_highlights_include_nba_rows():
    payload = {
        "date": "2026-12-10",
        "generated_at": "now",
        "sports": {
            "nba": [
                {
                    "player": "Shai Gilgeous-Alexander",
                    "prop": "Points",
                    "pick_type": "Standard",
                    "dir": "OVER",
                    "line": 30.5,
                    "edge": 4.2,
                    "l5_over": 5,
                    "l5_under": 0,
                    "sport": "NBA",
                    "actual_series": [1, 2, 3, 4, 5],
                    "stat_g1": 40,
                }
            ],
            "soccer": [
                {
                    "player": "Someone",
                    "prop": "Shots",
                    "pick_type": "Standard",
                    "dir": "OVER",
                    "line": 2.5,
                    "edge": 1.0,
                    "l5_over": 4,
                    "l5_under": 1,
                    "sport": "SOCCER",
                }
            ],
        },
    }
    out = _slate_highlights_from_payload(payload)
    sports = {str(r.get("sport") or "").upper() for r in out["rows"]}
    assert "NBA" in sports
    assert "SOCCER" in sports
    nba = next(r for r in out["rows"] if str(r.get("sport")).upper() == "NBA")
    assert "actual_series" not in nba
    assert "stat_g1" not in nba
    assert nba.get("player") == "Shai Gilgeous-Alexander"


def test_consistency_leaders_api_slim():
    raw = {
        "generated_at": "t",
        "line_band": 0.5,
        "sports": {"WNBA": {"n": 1}, "NBA": {"n": 1}},
        "leaders": [
            {
                "player": "A",
                "sport": "WNBA",
                "prop": "Points",
                "prop_key": "points",
                "player_norm": "a",
                "pick_class": "standard_over",
                "direction": "OVER",
                "hit_rate": 0.8,
                "sample_n": 20,
                "score": 1.0,
                "line": 18.5,
                "reference_line": 18.5,
                "first_date": "2026-05-01",
                "last_date": "2026-12-01",
                "lines_seen": [18.5, 19.5],
                "window": "x",
                "hits": 16,
            }
        ],
        "match_index": [
            {
                "player": "A",
                "sport": "WNBA",
                "prop": "Points",
                "prop_key": "points",
                "player_norm": "a",
                "pick_class": "standard_over",
                "direction": "OVER",
                "hit_rate": 0.8,
                "sample_n": 20,
                "score": 1.0,
                "line": 18.5,
                "reference_line": 18.5,
                "badge_prefix": "STD",
                "first_date": "2026-05-01",
            }
        ],
    }
    slim = _slim_consistency_leaders_payload(raw)
    assert slim["leaders"] == []
    assert len(slim["match_index"]) == 1
    row = slim["match_index"][0]
    assert "first_date" not in row
    assert row["badge_prefix"] == "STD"
    assert "WNBA" in slim["sports"]

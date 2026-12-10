"""Home highlights include NBA and stay slim."""
from __future__ import annotations

from ui_runner.app import (
    _HOME_HIGHLIGHT_CELL_CAPS,
    _HOME_HIGHLIGHT_SPORTS,
    _SLATE_HIGHLIGHT_KEYS,
    _cap_highlight_sport_rows,
    _highlight_bucket_key,
    _highlight_is_scoring_prop,
    _highlight_rank_key,
    _slate_highlights_from_payload,
)
from ui_runner.routes.consistency import _slim_consistency_leaders_payload


def test_home_highlight_sports_include_nba():
    assert "nba" in _HOME_HIGHLIGHT_SPORTS
    assert "actual_series" not in _SLATE_HIGHLIGHT_KEYS
    assert "stat_g1" not in _SLATE_HIGHLIGHT_KEYS
    assert sum(_HOME_HIGHLIGHT_CELL_CAPS.values()) == 200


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


def test_highlight_scoring_prop_split():
    assert _highlight_is_scoring_prop({"prop": "Pts+Rebs+Asts"})
    assert _highlight_is_scoring_prop({"prop": "Points (Combo)"})
    assert _highlight_is_scoring_prop({"prop": "Points"})
    assert not _highlight_is_scoring_prop({"prop": "Rebounds"})
    assert not _highlight_is_scoring_prop({"prop": "Assists"})
    assert not _highlight_is_scoring_prop({"prop": "3-PT Made"})


def test_cap_keeps_standard_unders_and_non_scoring():
    """Raw |edge| would keep only Goblin PRA; stratified seats must save Unders."""
    rows: list[dict] = []
    # Huge-edge Goblin Points that would dominate a sport-wide |edge| cut.
    for i in range(180):
        rows.append(
            {
                "player": f"GobPts{i}",
                "prop": "Pts+Rebs+Asts",
                "pick_type": "Goblin",
                "dir": "OVER",
                "line": 19.5,
                "edge": 20.0 - (i * 0.01),
                "l5_avg": 35.0,
                "l5_over": 5,
                "l10_over": 9,
                "sport": "NBA",
            }
        )
    # Modest-edge Standard UNDER rebounds — must still get seats.
    for i in range(40):
        rows.append(
            {
                "player": f"StdReb{i}",
                "prop": "Rebounds",
                "pick_type": "Standard",
                "dir": "UNDER",
                "line": 8.5,
                "edge": -1.5,
                "l5_avg": 6.5,
                "l5_under": 5,
                "l10_under": 8,
                "sport": "NBA",
            }
        )
    for i in range(40):
        rows.append(
            {
                "player": f"StdAst{i}",
                "prop": "Assists",
                "pick_type": "Standard",
                "dir": "OVER",
                "line": 5.5,
                "edge": 1.2,
                "l5_avg": 7.0,
                "l5_over": 5,
                "l10_over": 9,
                "sport": "NBA",
            }
        )
    capped = _cap_highlight_sport_rows(rows)
    # Hard cell caps: empty Standard scoring seats stay empty (100 here, not 200).
    assert len(capped) == 100
    buckets = {}
    for r in capped:
        buckets.setdefault(_highlight_bucket_key(r), 0)
        buckets[_highlight_bucket_key(r)] += 1
    assert buckets.get(("standard", "UNDER", "other"), 0) == 35
    assert buckets.get(("standard", "OVER", "other"), 0) == 35
    assert buckets.get(("goblin", "OVER", "scoring"), 0) == 30
    assert buckets.get(("goblin", "OVER", "scoring"), 0) < 100
    props = {str(r.get("prop")) for r in capped}
    assert "Rebounds" in props
    assert "Assists" in props


def test_rank_prefers_l10_then_relative_gap_not_raw_edge():
    big_edge_points = {
        "prop": "Points",
        "dir": "OVER",
        "line": 30.5,
        "edge": 12.0,
        "l5_avg": 42.5,
        "l10_over": 6,
    }
    small_edge_reb = {
        "prop": "Rebounds",
        "dir": "OVER",
        "line": 5.5,
        "edge": 1.8,
        "l5_avg": 7.3,
        "l10_over": 9,
    }
    assert _highlight_rank_key(small_edge_reb) > _highlight_rank_key(big_edge_points)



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

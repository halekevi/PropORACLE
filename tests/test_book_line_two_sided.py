"""Two-sided book capture: FD/DK keep Under prices; PP join stays Over-only."""
from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

from utils.book_line_ladder import (  # noqa: E402
    FAIR_TWO_SIDED_COLUMNS,
    PP_SAME_LINE_COLUMNS,
    dk_frame_to_ladder,
    no_vig_over_prob,
    normalize_ladder,
    two_sided_pairs,
)


def _runner(name: str, line: float, odds: int) -> dict:
    return {
        "runnerName": name,
        "handicap": line,
        "winRunnerOdds": {"americanDisplayOdds": {"americanOdds": odds}},
    }


def test_fd_parse_markets_keeps_under_runner():
    from fetch_fanduel_player_props import parse_markets

    markets = {
        "1": {
            "marketType": "PLAYER_A_TOTAL_POINTS",
            "runners": [
                _runner("Jalen Brunson Over", 27.5, -115),
                _runner("Jalen Brunson Under", 27.5, -105),
            ],
        }
    }
    rows = parse_markets("nba", markets)
    sides = {(r["player"], r["side"], r["american_odds"]) for r in rows}
    assert ("Jalen Brunson", "OVER", -115) in sides
    assert ("Jalen Brunson", "UNDER", -105) in sides
    assert all(r["kind"] == "main" for r in rows)


def test_dk_frame_keeps_under_as_main():
    dk = pd.DataFrame(
        {
            "player": ["Josh Allen", "Josh Allen", "Josh Allen"],
            "prop_type": ["Pass Yards"] * 3,
            "line": [245.5, 245.5, 250.0],
            "board_sport": ["NFL"] * 3,
            "dk_selection_label": ["Over", "Under", "250+"],
            "dk_american_odds": ["-110", "-110", "+150"],
            "dk_event_id": ["e1"] * 3,
            "dk_subcategory": ["Passing Yards"] * 3,
        }
    )
    lad = dk_frame_to_ladder(dk)
    got = set(zip(lad["side"], lad["kind"], lad["line"]))
    assert got == {("OVER", "main", 245.5), ("UNDER", "main", 245.5), ("OVER", "alt", 250.0)}


def test_no_vig_over_prob():
    assert no_vig_over_prob(-110, -110) == pytest.approx(0.5)
    p = no_vig_over_prob(-150, 120)
    assert p == pytest.approx(0.6 / (0.6 + 100.0 / 220.0))
    assert pd.isna(no_vig_over_prob(-110, ""))


def test_two_sided_pairs_only_when_both_sides():
    raw = pd.DataFrame(
        {
            "sport": ["NBA", "NBA", "NBA"],
            "player": ["A", "A", "B"],
            "prop": ["Points"] * 3,
            "line": [20.5, 20.5, 10.5],
            "american_odds": ["-120", "+100", "-110"],
            "kind": ["main"] * 3,
            "side": ["OVER", "UNDER", "OVER"],
        }
    )
    lad = normalize_ladder(raw, book="fanduel", slate_date="2026-12-21", fetched_at="2026-12-21T12:00:00Z")
    pairs = two_sided_pairs(lad)
    assert list(pairs.columns) == FAIR_TWO_SIDED_COLUMNS
    assert len(pairs) == 1
    r = pairs.iloc[0]
    assert r["player"] == "A"
    assert r["overround"] > 0
    assert r["fair_over_p"] + r["fair_under_p"] == pytest.approx(1.0)
    assert r["fair_over_p"] > 0.5


def test_pp_join_uses_over_price_and_attaches_fair_p():
    import archive_book_line_history as abh

    raw = pd.DataFrame(
        {
            "sport": ["NBA", "NBA"],
            "player": ["Jalen Brunson", "Jalen Brunson"],
            "prop": ["Points", "Points"],
            "line": [27.5, 27.5],
            "american_odds": ["-115", "-200"],
            "kind": ["main", "main"],
            "side": ["OVER", "UNDER"],
        }
    )
    lad = normalize_ladder(raw, book="fanduel", slate_date="2026-12-21", fetched_at="2026-12-21T12:00:00Z")
    pp = abh._add_join_keys(
        pd.DataFrame({"sport": ["NBA"], "player": ["Jalen Brunson"], "prop": ["Points"], "line": [27.5], "pp_pick": ["Standard"]})
    )
    j = abh._join_same_line(pp, abh._add_join_keys(lad), pick="Standard", exact_only=True)
    assert list(j.columns) == PP_SAME_LINE_COLUMNS
    assert len(j) == 1
    row = j.iloc[0]
    # The cheaper Under price must not replace the Over price on the PP leg.
    assert str(row["american_odds"]) == "-115"
    assert str(row["book_under_american_odds"]) == "-200"
    assert row["book_fair_over_p"] == pytest.approx(no_vig_over_prob("-115", "-200"))

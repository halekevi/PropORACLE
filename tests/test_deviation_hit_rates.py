"""Deviation-level hit-rate helpers (Goblin -N / Demon +N)."""
from __future__ import annotations

import pandas as pd

from utils.deviation_hit_rates import (
    deviation_label,
    ensure_deviation_levels,
    summarize_deviation_hit_rates,
)


def test_deviation_label():
    assert deviation_label("Goblin", 2) == "Goblin -2"
    assert deviation_label("Demon", 1) == "Demon +1"
    assert deviation_label("Standard", 1) == ""
    assert deviation_label("Goblin", 0) == ""


def test_ensure_ranks_sibling_goblins():
    df = pd.DataFrame(
        [
            {"player": "A", "prop": "Pass Yards", "pick_type": "Standard", "line": 250.5},
            {"player": "A", "prop": "Pass Yards", "pick_type": "Goblin", "line": 199.5},
            {"player": "A", "prop": "Pass Yards", "pick_type": "Goblin", "line": 174.5},
            {"player": "A", "prop": "Pass Yards", "pick_type": "Goblin", "line": 149.5},
        ]
    )
    out = ensure_deviation_levels(df, sport="cfb")
    gob = out[out["pick_type"] == "Goblin"].sort_values("line", ascending=False)
    assert list(gob["deviation_level"]) == [1, 2, 3]


def test_summarize_deviation_hit_rates():
    df = pd.DataFrame(
        [
            {"player": "A", "prop": "Pass Yards", "pick_type": "Goblin", "line": 199.5, "deviation_level": 1, "result": "HIT"},
            {"player": "B", "prop": "Pass Yards", "pick_type": "Goblin", "line": 180.5, "deviation_level": 1, "result": "MISS"},
            {"player": "C", "prop": "Pass Yards", "pick_type": "Goblin", "line": 150.5, "deviation_level": 3, "result": "HIT"},
            {"player": "D", "prop": "Pass Yards", "pick_type": "Goblin", "line": 140.5, "deviation_level": 3, "result": "HIT"},
            {"player": "E", "prop": "Rush Yards", "pick_type": "Demon", "line": 90.5, "deviation_level": 1, "result": "MISS"},
            {"player": "F", "prop": "Rush Yards", "pick_type": "Standard", "line": 70.5, "deviation_level": 0, "result": "HIT"},
        ]
    )
    rows = summarize_deviation_hit_rates(df, sport="CFB", min_n=1)
    by_label = {r["label"]: r for r in rows}
    assert by_label["Goblin -1"]["decided"] == 2
    assert by_label["Goblin -1"]["hits"] == 1
    assert abs(by_label["Goblin -1"]["hit_rate"] - 0.5) < 1e-9
    assert by_label["Goblin -3"]["hits"] == 2
    assert by_label["Demon +1"]["hits"] == 0
    assert "Standard" not in {r["pick_type"] for r in rows}

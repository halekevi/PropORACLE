"""NFL Goblin/Demon standard_line comes from the same-game Standard sibling."""
from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from utils.pick_line_standard import attach_standard_line_and_deviation


def test_goblin_and_demon_take_same_game_standard_line():
    df = pd.DataFrame(
        [
            {"player_name": "A", "prop_type_normalized": "receiving_yards", "game_id": "g1", "pick_type": "Standard", "line": 40.5, "standard_line": 40.5},
            {"player_name": "A", "prop_type_normalized": "receiving_yards", "game_id": "g1", "pick_type": "Goblin", "line": 32.5, "standard_line": None},
            {"player_name": "A", "prop_type_normalized": "receiving_yards", "game_id": "g1", "pick_type": "Demon", "line": 48.5, "standard_line": None},
            {"player_name": "A", "prop_type_normalized": "receiving_yards", "game_id": "g2", "pick_type": "Goblin", "line": 20.5, "standard_line": None},
        ]
    )
    out = attach_standard_line_and_deviation(
        df,
        sport="nfl",
        player_col="player_name",
        prop_norm_col="prop_type_normalized",
        line_col="line",
        backfill_goblin=False,
        reclassify_discounts=False,
    )
    filled = pd.to_numeric(out["standard_line"], errors="coerce")
    assert float(filled.iloc[1]) == 40.5
    assert float(filled.iloc[2]) == 40.5
    # No Standard sibling on the other game -- stay blank, do not borrow g1.
    assert pd.isna(filled.iloc[3])

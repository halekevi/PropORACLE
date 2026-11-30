"""Possession-share blend into observe proj_mu."""
from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from utils.nba_proj_matchup_adj import adjust_projection  # noqa: E402
from utils.nba_proj_poss_blend import attach_poss_blend_to_proj_mu  # noqa: E402


def test_fga_uses_poss_share():
    df = pd.DataFrame(
        [
            {
                "prop": "FG Attempted",
                "proj_mu": 12.0,
                "projection": 11.0,
                "proj_player_fga": 15.5,
            }
        ]
    )
    out = attach_poss_blend_to_proj_mu(df).iloc[0]
    assert float(out["proj_mu"]) == 15.5
    assert out["proj_source_full"] == "poss_share"
    assert float(out["projection"]) == 11.0


def test_points_blends_fg_implied():
    df = pd.DataFrame(
        [
            {
                "prop": "Points",
                "proj_mu": 20.0,
                "projection": 19.0,
                "proj_player_fg2m": 5.0,
                "proj_player_fg3m": 2.0,
            }
        ]
    )
    out = attach_poss_blend_to_proj_mu(df).iloc[0]
    # FG pts = 10+6=16 / 0.8 = 20; blend 0.7*20 + 0.3*20 = 20
    assert abs(float(out["proj_mu"]) - 20.0) < 0.05
    assert out["proj_source_full"] == "rate_poss_blend"


def test_offense_tier_moves_matchup():
    weak_off = adjust_projection(
        20.0,
        {
            "prop": "Points",
            "stat_def_tier": "Avg",
            "team_off_tier": "Weak",
            "team_pace": 100.0,
            "opp_pace": 100.0,
        },
    )
    elite_off = adjust_projection(
        20.0,
        {
            "prop": "Points",
            "stat_def_tier": "Avg",
            "team_off_tier": "Elite",
            "team_pace": 100.0,
            "opp_pace": 100.0,
        },
    )
    assert elite_off["projection_with_matchup"] > weak_off["projection_with_matchup"]
    assert elite_off["proj_matchup_off_tier"] == "elite"

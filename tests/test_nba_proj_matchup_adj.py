"""Matchup-adjusted NBA projection helpers (observe-only)."""
from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from utils.nba_proj_matchup_adj import (  # noqa: E402
    OBSERVE_ONLY,
    adjust_projection,
    attach_matchup_adjusted_projection,
    matchup_multiplier,
    prop_takes_full_matchup,
)


def test_observe_only_flag():
    assert OBSERVE_ONLY is True


def test_scoring_props_take_matchup():
    assert prop_takes_full_matchup("Points")
    assert prop_takes_full_matchup("Pts+Rebs+Asts")
    assert prop_takes_full_matchup("3-PT Made")
    assert not prop_takes_full_matchup("Steals")


def test_elite_d_cuts_scoring_projection():
    row = {
        "prop": "Points",
        "stat_def_tier": "Elite",
        "team_pace": 100.0,
        "opp_pace": 100.0,
        "usage_pct": 0.20,
    }
    mult, tier, _off, _pace = matchup_multiplier(row)
    assert tier == "elite"
    assert mult < 1.0
    out = adjust_projection(20.0, row)
    # Mult (~0.96) plus half frozen Elite residual (~-1.145).
    assert out["projection_with_matchup"] < 20.0 * mult
    assert out["projection_with_matchup"] < 19.0


def test_weak_d_and_fast_pace_raise_projection():
    row = {
        "prop": "Points",
        "stat_def_tier": "Weak",
        "team_pace": 104.0,
        "opp_pace": 104.0,
        "usage_pct": 0.30,
    }
    out = adjust_projection(20.0, row)
    assert out["projection_with_matchup"] > 20.0


def test_steals_skip_full_matchup_bump():
    row = {
        "prop": "Steals",
        "stat_def_tier": "Weak",
        "team_pace": 104.0,
        "opp_pace": 104.0,
    }
    mult, _tier, _off, _pace = matchup_multiplier(row)
    assert mult == 1.0


def test_attach_keeps_base_projection():
    df = pd.DataFrame(
        [
            {
                "prop": "Points",
                "projection": 22.0,
                "stat_def_tier": "Elite",
                "team_pace": 98.0,
                "opp_pace": 98.0,
            },
            {
                "prop": "Steals",
                "projection": 1.5,
                "stat_def_tier": "Weak",
                "team_pace": 104.0,
                "opp_pace": 104.0,
            },
        ]
    )
    out = attach_matchup_adjusted_projection(df)
    assert list(out["projection"]) == [22.0, 1.5]
    assert out.loc[0, "projection_with_matchup"] < 22.0
    assert out.loc[1, "projection_with_matchup"] == 1.5
    assert out["proj_matchup_observe"].eq(1.0).all()


def test_matchup_prefers_proj_mu_base():
    df = pd.DataFrame(
        [
            {
                "prop": "Points",
                "projection": 20.0,
                "proj_mu": 28.0,
                "stat_def_tier": "Weak",
                "team_pace": 100.0,
                "opp_pace": 100.0,
            }
        ]
    )
    out = attach_matchup_adjusted_projection(df).iloc[0]
    # Weak D lifts base; if base were 20, adj stays near 20s; 28-base clears 24.
    assert float(out["projection_with_matchup"]) > 24.0
    assert float(out["projection"]) == 20.0

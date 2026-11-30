"""Unit tests for team possession → player attempt projections."""
from __future__ import annotations

from datetime import date, timedelta

import pandas as pd

from utils.nba_possession_share import (
    PlayerShotMix,
    TeamShotMix,
    project_player_attempts,
    team_shot_mix,
    player_shot_mix,
)


def _boxes() -> pd.DataFrame:
    """3 team games; player A takes ~30% of FGA, mostly 3s."""
    rows = []
    base = date(2026, 11, 20)
    for i in range(5):
        gd = base - timedelta(days=i)
        # teammates pad team totals
        rows.append(
            {
                "game_date": pd.Timestamp(gd),
                "player": "Star Shooter",
                "_pn": "star shooter",
                "team": "BOS",
                "window": "regular",
                "minutes": 34,
                "fga": 18,
                "fg2a": 6,
                "fg3a": 12,
                "fgm": 8,
                "fg2m": 3,
                "fg3m": 5,
                "fta": 4,
                "oreb": 1,
                "tov": 2,
            }
        )
        rows.append(
            {
                "game_date": pd.Timestamp(gd),
                "player": "Role Guy",
                "_pn": "role guy",
                "team": "BOS",
                "window": "regular",
                "minutes": 20,
                "fga": 8,
                "fg2a": 6,
                "fg3a": 2,
                "fgm": 3,
                "fg2m": 2,
                "fg3m": 1,
                "fta": 2,
                "oreb": 1,
                "tov": 1,
            }
        )
        rows.append(
            {
                "game_date": pd.Timestamp(gd),
                "player": "Big Man",
                "_pn": "big man",
                "team": "BOS",
                "window": "regular",
                "minutes": 28,
                "fga": 10,
                "fg2a": 9,
                "fg3a": 1,
                "fgm": 5,
                "fg2m": 5,
                "fg3m": 0,
                "fta": 4,
                "oreb": 3,
                "tov": 1,
            }
        )
    return pd.DataFrame(rows)


def test_team_and_player_mix():
    b = _boxes()
    before = date(2026, 11, 21)
    tm = team_shot_mix(b, "BOS", before)
    assert tm is not None
    assert tm.n >= 3
    assert tm.fga > 30  # ~36 FGA/g
    pm = player_shot_mix(b, "star shooter", "BOS", before)
    assert pm is not None
    assert pm.fga == 18 * pm.n
    assert abs((pm.three_par or 0) - (12 / 18)) < 1e-6


def test_project_allocates_share():
    team = TeamShotMix(n=5, poss=100.0, fga=90.0, fg2a=54.0, fg3a=36.0, fgm=40.0, fg2m=28.0, fg3m=12.0)
    # Player took 90 FGA over 5 games while team averaged 90 FGA → 20% share
    player = PlayerShotMix(n=5, fga=90.0, fg2a=30.0, fg3a=60.0, fgm=40.0, fg2m=15.0, fg3m=25.0, minutes=160.0)
    out = project_player_attempts(team=team, player=player, team_pace=102.0, opp_pace=98.0)
    assert out["proj_team_poss"] == 100.0
    assert out["player_fga_share"] == 0.2
    assert out["proj_player_fga"] == 18.0  # 100 poss * 0.9 fga/poss * 0.2
    assert out["proj_player_fg3a"] is not None
    assert out["proj_player_fg3m"] is not None
    assert out["poss_share_source"] == "pace_blend"
